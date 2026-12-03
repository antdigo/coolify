<?php

namespace App\Jobs;

use App\Actions\Shared\PruneVolumeBackups;
use App\Actions\Shared\RunIncrementalVolumeBackup;
use App\Actions\Shared\VolumeArchiveBaseline;
use App\Events\BackupCreated;
use App\Helpers\SshMultiplexingHelper;
use App\Helpers\SshRetryHandler;
use App\Models\LocalPersistentVolume;
use App\Models\NotificationThrottle;
use App\Models\S3Storage;
use App\Models\ScheduledVolumeBackup;
use App\Models\ScheduledVolumeBackupExecution;
use App\Models\Server;
use App\Models\Team;
use App\Models\VolumeBackupS3Replica;
use App\Notifications\ScheduledJobRecovered;
use App\Notifications\VolumeBackup\BackupFailed;
use App\Notifications\VolumeBackup\BackupSuccess;
use App\Services\HorizonNodeDrainer;
use App\Services\RcloneTransfer;
use App\Services\ScheduledJobDeliveryService;
use App\Services\Security\SensitiveDataRedactor;
use App\Support\BackupArchiveStream;
use App\Support\BackupCompression;
use Carbon\Carbon;
use Illuminate\Bus\Queueable;
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Bus\Dispatchable;
use Illuminate\Queue\InteractsWithQueue;
use Illuminate\Queue\SerializesModels;
use Illuminate\Support\Collection;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Log;
use Throwable;

class VolumeBackupJob implements ShouldBeEncrypted, ShouldQueue
{
    use Dispatchable, InteractsWithQueue, Queueable, SerializesModels;

    public int $maxExceptions = 1;

    public int $timeout = ScheduledVolumeBackup::DEFAULT_TIMEOUT;

    public ?int $retryExecutionId = null;

    public ?string $incrementalExecutionUuid = null;

    public ?string $archiveExecutionUuid = null;

    public bool $differentialArchive = false;

    private bool $remoteOnly = false;

    private ?ScheduledVolumeBackupExecution $execution = null;

    public function __construct(public ScheduledVolumeBackup $backup, public ?string $occurrenceUuid = null, ?int $retryExecutionId = null)
    {
        $this->retryExecutionId = $retryExecutionId;
        if ($retryExecutionId === null && $backup->backup_mode === ScheduledVolumeBackup::MODE_INCREMENTAL) {
            $this->remoteOnly = $backup->isRemoteOnlySnapshot();
            $this->incrementalExecutionUuid = $occurrenceUuid ?? new_public_id();
            $this->differentialArchive = true;
        } elseif ($retryExecutionId === null) {
            $this->archiveExecutionUuid = $occurrenceUuid ?? new_public_id();
        }
        $this->onQueue(crons_queue());
        $this->timeout = $backup->timeout ?? ScheduledVolumeBackup::DEFAULT_TIMEOUT;
        if ($backup->backup_mode === ScheduledVolumeBackup::MODE_INCREMENTAL || $this->retryExecutionId !== null) {
            $this->timeout += 150;
        }
    }

    public function middleware(): array
    {
        $lock = ScheduledJobDeliveryService::withoutOverlapping('volume-backup-'.$this->backup->id, $this->occurrenceUuid)
            ->shared()
            ->expireAfter($this->timeout + 60);

        return [$this->retryExecutionId === null ? $lock->dontRelease() : $lock->releaseAfter(20)];
    }

    public function retryUntil(): ?\DateTimeInterface
    {
        return $this->retryExecutionId === null ? null : now()->addSeconds($this->timeout + 60);
    }

    public static function lockKey(int $backupId): string
    {
        return 'laravel-queue-overlap:volume-backup-'.$backupId;
    }

    public function handle(): void
    {
        if ($this->occurrenceUuid && ! app(ScheduledJobDeliveryService::class)->claim($this->occurrenceUuid, $this->job?->uuid() ?? $this->occurrenceUuid)) {
            return;
        }

        $deadline = time() + $this->timeout;
        $failed = false;
        $this->backup->loadMissing(['backupable.resource', 'team', 's3']);
        $server = $this->backup->server();
        $target = $this->backup->backupable;
        $team = $this->backup->team;

        if (! $server || ! $target || ! $team) {
            throw new \RuntimeException('The storage backup resource, team, or server no longer exists.');
        }

        // Archive payloads queued before captures had a UUID also have no incremental marker.
        $queuedIncremental = $this->incrementalExecutionUuid !== null;
        $modeChanged = $queuedIncremental !== ($this->backup->backup_mode === ScheduledVolumeBackup::MODE_INCREMENTAL);
        $wouldWriteLocally = $this->remoteOnly && (! $this->backup->save_s3 || ! $this->backup->disable_local_backup);
        $missingDestination = $queuedIncremental && $this->backup->missingRemoteDestination();
        if ($this->retryExecutionId === null && ($modeChanged || $missingDestination || $wouldWriteLocally)) {
            $message = $missingDestination ? ScheduledVolumeBackup::MISSING_REMOTE_DESTINATION : 'The backup settings changed after this run was queued.';
            $this->backup->executions()->create([
                'uuid' => $this->incrementalExecutionUuid ?? $this->archiveExecutionUuid,
                'backup_mode' => $queuedIncremental && ! $this->differentialArchive ? ScheduledVolumeBackup::MODE_INCREMENTAL : ScheduledVolumeBackup::MODE_FULL,
                'local_storage_deleted' => true,
                'status' => 'failed', 'message' => $message, 'finished_at' => now(),
            ]);
            BackupCreated::dispatch($team->id);

            throw new \RuntimeException($message);
        }

        $backupDirectory = backup_dir().'/volumes/'.str($team->name)->slug().'-'.$team->id.'/'.$target->uuid;
        $destinations = $this->backup->save_s3 ? $this->backup->selectedS3Storages() : collect();
        if ($this->retryExecutionId !== null) {
            $retry = $this->backup->executions()->with(['s3Replicas.s3', 'archiveBase.s3Replicas.s3'])->find($this->retryExecutionId);
            if ($retry?->canRetryDelivery($destinations->pluck('id')->all())) {
                $this->execution = $retry;
                $retryDeadline = time() + ($this->backup->timeout ?? ScheduledVolumeBackup::DEFAULT_TIMEOUT);
                if ($retry->backup_mode === ScheduledVolumeBackup::MODE_FULL) {
                    $this->retryArchiveDelivery($server, $team, $destinations->pluck('id')->all(), $retryDeadline);
                } else {
                    $this->retrySnapshotDelivery($server, $team, $retryDeadline);
                }
            }

            return;
        }

        if ($queuedIncremental && ! $this->differentialArchive) {
            $this->handleIncremental($server, $team, $backupDirectory, $destinations);

            return;
        }

        $period = $this->differentialArchive ? VolumeArchiveBaseline::period($this->backup, $server) : null;
        $directOnly = $this->differentialArchive && $this->backup->disable_local_backup;
        $eligible = $directOnly ? $destinations->filter(fn (S3Storage $storage): bool => $storage->supportsVolumeArchiveStreaming()) : $destinations;
        [$base, $captureDestinations] = $period === null
            ? [null, $destinations]
            : VolumeArchiveBaseline::select($this->backup, $server, $period, $eligible);
        $this->execution = $this->backup->executions()->create([
            'uuid' => $this->archiveExecutionUuid ?? $this->incrementalExecutionUuid,
            's3_storage_id' => $captureDestinations->first()?->id,
            'archive_period' => $period,
            'archive_base_id' => $base?->id,
        ]);
        // The cURL fallback needs a known file size before it can upload.
        $streamToS3 = $this->backup->disable_local_backup && $captureDestinations->isNotEmpty()
            && $captureDestinations->every(fn (S3Storage $storage): bool => $storage->supportsVolumeArchiveStreaming());
        $streamToMultiple = $streamToS3 && ($this->differentialArchive || $captureDestinations->count() > 1);
        $archiveName = str($this->backup->targetType())->lower().'-'.str($this->backup->targetName())->slug().'-'.Carbon::now()->timestamp;
        $uniqueArchiveName = $archiveName.'-'.$this->execution->uuid;
        if ($base) {
            $uniqueArchiveName .= '-from-'.$base->uuid;
        }
        $backupLocation = $backupDirectory.'/'.($streamToMultiple || $period !== null ? $uniqueArchiveName : $archiveName).'.tar.gz';
        $this->execution->update(['filename' => $backupLocation, 'archive_streamed' => $streamToMultiple]);
        $replicaPaths = [];
        foreach ($destinations as $s3) {
            $replica = ['s3_storage_id' => $s3->id];
            $included = $captureDestinations->contains('id', $s3->id);
            $supported = $eligible->contains('id', $s3->id);
            if (($included && ! $streamToS3) || ($supported && $streamToMultiple)) {
                // A skipped differential can be delivered once this destination receives the full archive.
                $replicaPaths[$s3->id] = $backupDirectory.'/'.$uniqueArchiveName.'-'.$s3->id.'.tar.gz';
                $replica['object_path'] = $replicaPaths[$s3->id];
            }
            if (! $included) {
                $replica += [
                    's3_uploaded' => false,
                    's3_storage_deleted' => true,
                    'message' => $supported
                        ? 'The full archive is required at this destination before a differential backup can be stored.'
                        : 'This destination does not support direct archive streaming.',
                ];
            }
            $this->execution->s3Replicas()->create($replica);
        }
        BackupCreated::dispatch($team->id);

        try {
            if ($directOnly && ! $streamToS3) {
                throw new \RuntimeException('Remote-only differential backups require at least one destination that supports direct archive streaming.');
            }

            $source = $this->backup->sourcePath();
            $containerName = 'volume-backup-'.$this->execution->uuid;
            $image = coolifyHelperImage().':'.getHelperVersion();
            $compressionCpuPercentage = BackupCompression::cpuPercentage($server->settings->backup_compression_cpu_percentage);
            $this->logCompressorInDevelopment($image, $server, $compressionCpuPercentage);
            $verifySourceCommand = $target instanceof LocalPersistentVolume && blank($target->host_path)
                ? 'docker volume inspect '.escapeshellarg($source).' >/dev/null'
                : 'test -d '.escapeshellarg($source);

            $stateDirectory = ($this->differentialArchive || $streamToMultiple)
                ? VolumeBackupRecoveryJob::streamStateDirectory($this->execution) : null;
            if ($this->differentialArchive) {
                $this->prepareArchiveState($server, $stateDirectory, $base);
            }
            $containers = ! $this->differentialArchive && $this->backup->stop_during_backup ? $this->containersUsingVolume($source, $server) : [];
            $archiveScript = self::archiveScript($compressionCpuPercentage, $this->differentialArchive);
            try {
                if ($streamToS3) {
                    $this->execution->update(['local_storage_deleted' => true]);
                    if ($streamToMultiple) {
                        $this->execution->update(['s3_cleanup_pending' => true]);
                        $this->startStreamHelper($verifySourceCommand, $source, $containerName, $image, $server,
                            expiresIn: max(1, $deadline - time() + 10), stateDirectory: $stateDirectory);
                        $archiveCommand = $this->streamToMultipleS3Command($captureDestinations, $archiveScript, $replicaPaths, $containerName, $image, $server, $deadline, '/archive-state/result');
                    } else {
                        $streamS3 = $destinations->first();
                        $streamS3->testConnection(shouldSave: true, backupPrefix: $backupDirectory);
                        $streamResolveOptions = $streamS3->minioClientResolveOptions($server, $image);
                        $this->startStreamHelper($verifySourceCommand, $source, $containerName, $image, $server, $streamS3->minioClientEnvOptions());
                        $this->setMinioClientAlias($server, $containerName, $streamS3, $streamResolveOptions);
                        $archiveCommand = $this->streamToS3Command($streamS3, $archiveScript, $backupLocation, $containerName, $streamResolveOptions);
                    }
                    $this->execution->update(['s3_cleanup_pending' => true]);
                } else {
                    $archiveCommand = 'docker run --rm --name '.escapeshellarg($containerName)
                        .' -v '.escapeshellarg($source.':/volume:ro')
                        .($stateDirectory === null ? '' : ' '.$this->archiveStateMount($server, $stateDirectory))
                        .' '.escapeshellarg($image)
                        .' sh -c '.escapeshellarg($archiveScript)
                        .' > '.escapeshellarg($backupLocation);
                }

                if ($containers !== []) {
                    $this->execution->update(['stop_recovery_pending' => true]);
                    $archiveCommand = $this->archiveWithStoppedContainers(
                        $archiveCommand,
                        $containers,
                        VolumeBackupRecoveryJob::stateFile($this->execution),
                    );
                }

                $captureTimeout = $streamToMultiple ? $deadline - time() - 5 : $this->timeout;
                if ($captureTimeout < 1) {
                    throw new \RuntimeException('The volume backup reached its time limit.', 124);
                }

                $archiveOutput = instant_remote_process(array_filter([
                    $verifySourceCommand,
                    $streamToS3 ? null : 'mkdir -p '.escapeshellarg($backupDirectory),
                    $archiveCommand,
                ]), $server, timeout: $captureTimeout, disableMultiplexing: true, maxAttempts: $streamToMultiple || $this->differentialArchive ? 1 : null);
            } finally {
                if ($streamToS3) {
                    instant_remote_process(['docker rm -f '.escapeshellarg($containerName).' >/dev/null 2>&1 || true'], $server, throwError: false, disableMultiplexing: true);
                }
            }
            $this->execution->update([
                'stop_container_ids' => null,
                'stop_recovery_pending' => false,
            ]);

            $incomplete = $this->differentialArchive && VolumeBackupRecoveryJob::archiveSourceIncomplete($this->execution, $server);
            if ($incomplete) {
                $this->execution->update(['source_incomplete' => true]);
            }

            $streamResults = $streamToMultiple ? BackupArchiveStream::results((string) $archiveOutput) : [];
            $size = $streamToS3
                ? ($streamToMultiple ? ($streamResults['size'] ?? 0) : (int) str($archiveOutput)->trim()->afterLast("\n")->toString())
                : (int) instant_remote_process(
                    ['du -b '.escapeshellarg($backupLocation).' | cut -f1'],
                    $server,
                    disableMultiplexing: true,
                );

            if ($size <= 0) {
                throw new \RuntimeException('The storage backup archive is empty or was not created.');
            }
            $this->execution->update(['size' => $size]);

            $warning = null;
            $uploadFailed = false;
            $s3Uploaded = false;
            $s3CleanupPending = false;
            $localStorageDeleted = $streamToS3;
            $uploadErrors = [];

            if ($streamToMultiple) {
                $uploadErrors = $this->recordStreamResults($destinations, $streamResults, $size);
                $s3Uploaded = $uploadErrors === [];
            } elseif ($streamToS3) {
                $s3Uploaded = true;
                $this->execution->s3Replicas()->update(['s3_uploaded' => true]);
                $this->execution->refreshS3Summary();
            } elseif ($this->backup->save_s3 && $destinations->isEmpty()) {
                $uploadFailed = true;
                $warning = 'Storage upload failed: The selected backup storage no longer exists.';
            } elseif ($this->backup->save_s3) {
                $this->execution->update(['s3_cleanup_pending' => true]);
                $uploadErrors = $this->uploadToDestinations($backupLocation, $size, $server);
                $s3Uploaded = $uploadErrors === [];
            }

            if ($uploadErrors !== []) {
                $uploadFailed = true;
                $warning = 'Storage upload failed: '.implode(' ', $uploadErrors);
                if ($streamToMultiple && count($uploadErrors) === $destinations->count()) {
                    throw new \RuntimeException($warning);
                }

                try {
                    VolumeBackupRecoveryJob::cleanupS3Upload($this->execution);
                    $s3CleanupPending = $this->execution->s3_cleanup_pending;
                    if ($this->execution->s3_uploaded === true) {
                        $s3Uploaded = true;
                        $uploadFailed = false;
                        $warning = null;
                    }
                } catch (Throwable $cleanupException) {
                    $s3CleanupPending = true;
                    VolumeBackupRecoveryJob::dispatch($this->execution);
                    $warning .= ' Partial storage upload cleanup failed: '.$cleanupException->getMessage();
                }
            }

            if (! $streamToS3 && $s3Uploaded && $this->backup->disable_local_backup) {
                try {
                    VolumeBackupRecoveryJob::finishStagedDelivery($this->execution);
                    $localStorageDeleted = $this->execution->local_storage_deleted;
                    $s3CleanupPending = $this->execution->s3_cleanup_pending;
                } catch (Throwable $exception) {
                    $s3CleanupPending = true;
                    VolumeBackupRecoveryJob::dispatch($this->execution);
                    $warning = 'Storage upload succeeded, but the local archive could not be deleted: '.$exception->getMessage();
                }
            }

            if ($incomplete) {
                $warning = trim(($warning ?? '').' '.VolumeBackupRecoveryJob::SOURCE_CHANGED_WARNING);
            }
            $warning = $warning === null ? null : $this->redact($warning);
            $this->execution->update([
                'status' => 'success',
                'message' => $warning,
                'finished_at' => now(),
                'filename' => $backupLocation,
                's3_cleanup_pending' => $s3CleanupPending,
                'local_storage_deleted' => $localStorageDeleted,
            ]);

            try {
                $hasSnapshots = $this->backup->executions()->where('backup_mode', ScheduledVolumeBackup::MODE_INCREMENTAL)->exists();
                // Allow the restic helper to exit and the job to record completion before its queue timeout.
                $this->removeExpiredBackups($server, $hasSnapshots, $deadline - 15);
            } catch (Throwable $exception) {
                Log::channel('scheduled-errors')->warning('Volume backup retention cleanup failed', [
                    'backup_id' => $this->backup->id,
                    'execution_id' => $this->execution->id,
                    'error' => $this->redact($exception->getMessage()),
                ]);
            }
        } catch (Throwable $exception) {
            $failed = true;
            $recoveryError = $this->recoverIncompleteBackup($this->execution);
            if ($streamToS3 && $this->execution->hasLiveS3Copies()) {
                $warning = $this->redact('Archive delivery was interrupted. Confirmed copies remain available. '.$exception->getMessage().$recoveryError);
                if ($streamToMultiple && $this->execution->stop_recovery_pending) {
                    $this->execution->update(['message' => $warning]);

                    return;
                }
                $this->execution->update(['status' => 'success', 'message' => $warning]);
                $failed = false;
                $team->notify(new BackupSuccess($this->backup, $warning, $this->execution->s3_uploaded !== true));

                return;
            }

            $archiveDeleted = $streamToS3;

            if ($streamToS3) {
                $exception = new \RuntimeException(
                    'S3-only streaming backup failed: '.$exception->getMessage()
                    .'. The S3 destination may not support streaming uploads. Enable local backups to use the local archive upload method.',
                    previous: $exception,
                );
            }

            if (! $streamToS3) {
                try {
                    deleteBackupsLocally($backupLocation, $server, throwError: true);
                    $archiveDeleted = true;
                } catch (Throwable $cleanupException) {
                    $recoveryError .= ' Archive cleanup failed: '.$cleanupException->getMessage();
                }
            }

            $this->execution->s3Replicas()->whereNull('s3_uploaded')->update(['s3_uploaded' => false]);
            $this->execution->refreshS3Summary();
            $s3CleanupPending = $this->execution->fresh()->s3_cleanup_pending;

            $this->execution->update([
                'status' => 'failed',
                'message' => $this->redact($exception->getMessage().$recoveryError),
                'filename' => $streamToS3
                    ? ($s3CleanupPending ? $backupLocation : null)
                    : ($archiveDeleted && ! $s3CleanupPending ? null : $backupLocation),
                'local_storage_deleted' => $archiveDeleted,
            ]);

            if ($this->differentialArchive && ! $s3CleanupPending && $deadline - time() > 15) {
                VolumeBackupRecoveryJob::clearStreamState($this->execution, $server);
            }

            $safeMessage = $this->redact($exception->getMessage());
            throw $safeMessage === $exception->getMessage()
                ? $exception
                : new \RuntimeException($safeMessage, (int) $exception->getCode());
        } finally {
            if (! $failed && $this->occurrenceUuid) {
                app(ScheduledJobDeliveryService::class)->complete($this->occurrenceUuid, $this->job?->uuid() ?? $this->occurrenceUuid);
            }

            if ($this->execution->finished_at === null) {
                $this->execution->update(['finished_at' => now()]);
            }
            BackupCreated::dispatch($team->id);
        }

        $team->notify(new BackupSuccess($this->backup, $warning, $uploadFailed));
        if ($warning === null) {
            $this->notifyIfRecovered($team);
        }
        if (($this->differentialArchive || ($streamToMultiple && ! $uploadFailed))
            && ! $s3CleanupPending && $deadline - time() > 15) {
            VolumeBackupRecoveryJob::clearStreamState($this->execution, $server);
        }
    }

    private function retrySnapshotDelivery(Server $server, Team $team, int $deadline): void
    {
        $retry = $this->execution;
        $retry->forceFill(['status' => 'running', 'worker_host' => gethostname()])->save();
        $warning = $this->deliverIncremental(app(RunIncrementalVolumeBackup::class), $server, $retry, $deadline, $this->backup->resticPassword());
        $retry->update(['status' => 'success', 'message' => $warning]);
        BackupCreated::dispatch($team->id);
        $team->notify(new BackupSuccess($this->backup, $warning, $warning !== null, $retry->snapshot_id));
    }

    /** @param list<int> $destinationIds */
    private function retryArchiveDelivery(Server $server, Team $team, array $destinationIds, int $deadline): void
    {
        $entry = $this->execution;
        $errors = [];
        foreach ($entry->pendingArchiveDeliveries($destinationIds) as $replica) {
            $target = $replica->s3;
            $path = $entry->archiveDeliveryPath($replica);
            try {
                if ($entry->archive_base_id && (! $entry->archiveBase || ! VolumeArchiveBaseline::storedAt($entry->archiveBase, $target))) {
                    throw new \RuntimeException('The destination needs the full archive before receiving this differential.');
                }

                $transferring = ! $this->archiveAlreadyStored($target, $path);
                if ($transferring) {
                    VolumeBackupRecoveryJob::clearStreamState($entry, $server, throwError: true);
                    DB::transaction(function () use ($entry, $replica, $path): void {
                        $replica->update(['object_path' => $path, 's3_storage_deleted' => false]);
                        $entry->update(['s3_cleanup_pending' => true, 'recovery_last_attempt_at' => null]);
                    });
                    $this->streamSavedArchive($server, $team, $replica, $path, $deadline);
                }

                DB::transaction(function () use ($entry, $replica, $path): void {
                    $replica->update(['object_path' => $path, 's3_uploaded' => true, 's3_storage_deleted' => false, 'message' => null]);
                    $entry->refreshS3Summary();
                    $entry->update(['s3_cleanup_pending' => false]);
                });
                if ($transferring) {
                    VolumeBackupRecoveryJob::clearStreamState($entry, $server);
                }
            } catch (Throwable $exception) {
                $error = $this->redact($exception->getMessage());
                $entry->refresh();
                if ($entry->s3_cleanup_pending) {
                    $error .= $this->redact($this->recoverIncompleteBackup($entry));
                }
                if ($replica->refresh()->s3_uploaded === true) {
                    continue;
                }

                $replica->update(['message' => $error]);
                $errors[] = $target->name.': '.$error;
                if ($entry->s3_cleanup_pending) {
                    break;
                }
            }
        }

        $entry->refresh();
        $warning = $errors === [] ? null : 'Storage upload failed: '.implode(' ', $errors);
        if ($warning === null && $entry->s3_uploaded !== true) {
            $warning = 'Some destinations still have no copy of this archive.';
        }
        $entry->update(['message' => $warning]);
        BackupCreated::dispatch($team->id);
        $team->notify(new BackupSuccess($this->backup, $warning, $entry->s3_uploaded !== true));
    }

    private function archiveAlreadyStored(S3Storage $storage, string $path): bool
    {
        $storedSize = $storage->backupObjectSize($path);
        if ($storedSize !== null && $storedSize !== $this->execution->size) {
            throw new \RuntimeException('The destination already contains an object with a different size.');
        }

        return $storedSize !== null;
    }

    private function streamSavedArchive(Server $server, Team $team, VolumeBackupS3Replica $target, string $path, int $deadline): void
    {
        $failure = null;
        foreach ($this->execution->storedStreamedArchiveCopies() as $source) {
            if ($source->s3->team_id !== $team->id || ! VolumeArchiveBaseline::storedAt($this->execution, $source->s3)) {
                continue;
            }

            try {
                $this->streamArchiveCopy($server, $source, $target, $path, $deadline);

                return;
            } catch (Throwable $exception) {
                $failure = $exception;
                if ($this->archiveAlreadyStored($target->s3, $path)) {
                    return;
                }
            }
        }

        throw $failure ?? new \RuntimeException('No confirmed copy of the archive can be read.');
    }

    private function streamArchiveCopy(Server $server, VolumeBackupS3Replica $source, VolumeBackupS3Replica $target, string $path, int $deadline): void
    {
        $remaining = $deadline - time() - 5;
        if ($remaining < 1) {
            throw new \RuntimeException('The volume backup reached its time limit.', 124);
        }

        $name = 'volume-backup-'.$this->execution->uuid;
        $image = coolifyHelperImage().':'.getHelperVersion();
        try {
            $this->startStreamHelper('', null, $name, $image, $server, expiresIn: $remaining + 15,
                stateDirectory: VolumeBackupRecoveryJob::streamStateDirectory($this->execution), startupTimeout: min(15, $remaining));
            $resolve = $source->s3->minioClientResolveOptions($server, $image);
            $env = $source->s3->minioClientEnvOptions();
            $this->setMinioClientAlias($server, $name, $source->s3, $resolve, 'archive-source', $env, min(15, max(1, $deadline - time() - 5)));
            $object = escapeshellarg('archive-source/'.$source->s3->bucket.$source->object_path);
            $capture = 'MC_REGION='.escapeshellarg($source->s3->region ?: 'us-east-1').' mc cat'.$resolve.($source->s3->skip_tls_verification ? ' --insecure ' : ' ').$object;
            $command = $this->streamToMultipleS3Command(collect([$target->s3]), $capture,
                [$target->s3_storage_id => $path], $name, $image, $server, $deadline, '/archive-state/result', expectedSize: $this->execution->size);
            $remaining = $deadline - time() - 5;
            if ($remaining < 1) {
                throw new \RuntimeException('The volume backup reached its time limit.', 124);
            }
            $output = instant_remote_process([$command], $server, timeout: $remaining, disableMultiplexing: true, maxAttempts: 1);
            if ((BackupArchiveStream::results((string) $output)[$target->s3_storage_id] ?? null) !== $this->execution->size) {
                throw new \RuntimeException('Archive stream did not complete.');
            }
        } finally {
            instant_remote_process(['docker rm -f '.escapeshellarg($name).' >/dev/null 2>&1 || true'],
                $server, throwError: false, timeout: 10, disableMultiplexing: true, maxAttempts: 1);
        }
    }

    private function handleIncremental(Server $server, Team $team, string $backupDirectory, Collection $destinations): void
    {
        $deadline = time() + ($this->backup->timeout ?? ScheduledVolumeBackup::DEFAULT_TIMEOUT);
        $runner = app(RunIncrementalVolumeBackup::class);

        $local = ! $this->backup->save_s3 || ! $this->backup->disable_local_backup;
        $primary = $local ? null : $destinations->first();
        $this->execution = $this->backup->executions()->create([
            'uuid' => $this->incrementalExecutionUuid,
            'backup_mode' => ScheduledVolumeBackup::MODE_INCREMENTAL,
            's3_storage_id' => $primary?->id,
            'local_repository' => $local,
            'local_storage_deleted' => true,
        ]);
        BackupCreated::dispatch($team->id);

        $completed = false;
        try {
            if ($this->backup->save_s3 && $destinations->isEmpty()) {
                throw new \RuntimeException('The selected backup storage no longer exists.');
            }
            if ($destinations->contains(fn (S3Storage $storage) => $storage->team_id !== $team->id || ! $storage->supportsIncrementalVolumeBackup())) {
                throw new \RuntimeException('A selected destination does not support incremental backups.');
            }
            $timezone = $server->settings?->server_timezone ?? config('app.timezone');
            $started = now(validate_timezone($timezone) ? $timezone : config('app.timezone'));
            $period = match ($this->backup->full_backup_frequency ?? 'once') {
                'weekly' => $started->format('o-\WW'),
                'monthly' => $started->format('Y-m'),
                'once' => null,
                default => throw new \RuntimeException('Unknown full backup frequency.'),
            };
            $password = $this->backup->resticPassword();
            $path = RunIncrementalVolumeBackup::repositoryPath($backupDirectory, $this->backup->uuid, $primary?->uuid ?? 'local-'.$server->uuid, $password, $period);
            $this->execution->update(['repository_path' => $path]);
            foreach ($destinations as $storage) {
                $this->execution->s3Replicas()->create(['s3_storage_id' => $storage->id]);
            }

            $source = $this->backup->sourcePath();
            $target = $this->backup->backupable;
            $sudo = $server->isNonRoot() ? 'sudo ' : '';
            $verify = $target instanceof LocalPersistentVolume && blank($target->host_path)
                ? $sudo.'docker volume inspect '.escapeshellarg($source).' >/dev/null'
                : $sudo.'test -d '.escapeshellarg($source);
            $name = 'volume-backup-'.$this->execution->uuid;
            $runner->initialize($server, $primary, $path, $password, $name, $deadline, $source);
            // Capture can leave unreferenced packs even when no snapshot is saved.
            if ($primary) {
                $this->execution->s3Replicas()->where('s3_storage_id', $primary->id)->update(['prune_pending' => true]);
            } else {
                $this->execution->update(['local_prune_pending' => true]);
            }
            $capture = $runner->capture(
                $server, $primary, $path, $password, $name, $deadline,
                $source, $verify, $this->backup->uuid,
                function (string $command) use ($server, $source): string {
                    if (! $this->backup->stop_during_backup) {
                        return $command;
                    }
                    $containers = $this->containersUsingVolume($source, $server);
                    if ($containers === []) {
                        return $command;
                    }

                    $this->execution->update(['stop_recovery_pending' => true]);

                    return $this->archiveWithStoppedContainers($command, $containers, VolumeBackupRecoveryJob::stateFile($this->execution), $server->isNonRoot());
                },
            );

            $warning = $capture['partial'] ? 'Incomplete snapshot. Restic could not read some paths on the volume.' : null;
            // Commit the primary snapshot before copying so a killed worker leaves a retryable receipt.
            DB::transaction(function () use ($capture, $primary, $destinations, $warning): void {
                $this->execution->update([
                    'snapshot_id' => $capture['id'],
                    'size' => $capture['size'],
                    'source_incomplete' => $capture['partial'],
                    'local_storage_deleted' => $primary !== null,
                    'local_prune_pending' => false,
                    'message' => $warning ?? ($destinations->count() > ($primary ? 1 : 0) ? 'Snapshot delivery pending.' : null),
                ]);
                if ($primary) {
                    $this->execution->s3Replicas()->where('s3_storage_id', $primary->id)->update([
                        's3_uploaded' => ! $capture['partial'],
                        'prune_pending' => false,
                        'snapshot_id' => $capture['id'],
                    ]);
                }
                $this->execution->refreshS3Summary();
            });
            if ($this->execution->stop_recovery_pending) {
                VolumeBackupRecoveryJob::recover($this->execution);
            }

            if (! $capture['partial']) {
                $this->execution->load('s3Replicas.s3');
                $warning = $this->deliverIncremental($runner, $server, $this->execution, $deadline, $password);
            }

            try {
                $this->removeExpiredBackups($server, true, $deadline + 90);
            } catch (Throwable $exception) {
                $detail = $this->redact($exception->getMessage());
                Log::channel('scheduled-errors')->warning('Incremental volume backup retention failed', [
                    'backup_id' => $this->backup->id,
                    'error' => $detail,
                ]);
                $retentionWarning = 'Snapshot retention failed: '.$detail;
            }
            $uploadFailed = ! $capture['partial'] && $warning !== null;
            $warning = trim(($warning ?? '').' '.($retentionWarning ?? '')) ?: null;
            $this->execution->update([
                'status' => $capture['partial'] ? 'failed' : 'success',
                'message' => $warning,
            ]);
            $completed = true;

            if ($capture['partial']) {
                $team->notify(new BackupFailed($this->backup, $warning));
            } else {
                $team->notify(new BackupSuccess($this->backup, $warning, $uploadFailed, $this->execution->snapshot_id));
                if ($warning === null) {
                    $this->notifyIfRecovered($team);
                }
            }
        } finally {
            $this->execution->update(['finished_at' => now()]);
            if ($completed && $this->occurrenceUuid) {
                app(ScheduledJobDeliveryService::class)->complete($this->occurrenceUuid, $this->job?->uuid() ?? $this->occurrenceUuid);
            }
            BackupCreated::dispatch($team->id);
        }
    }

    private function deliverIncremental(
        RunIncrementalVolumeBackup $runner, Server $server, ScheduledVolumeBackupExecution $execution, int $deadline, string $password,
    ): ?string {
        $primary = $execution->s3Replicas->firstWhere('s3_storage_id', $execution->s3_storage_id)?->s3;
        $messages = [];
        foreach ($execution->pendingDeliveries() as $replica) {
            try {
                if ($execution->local_repository && ! str_contains($execution->repository_path, '/'.$this->backup->uuid.'/local-'.$server->uuid.'/')) {
                    throw new \RuntimeException('The server that holds the local snapshot has changed.');
                }
                if (! $execution->local_repository && (! $primary?->supportsIncrementalVolumeBackup() || $primary->team_id !== $this->backup->team_id)) {
                    throw new \RuntimeException('The primary backup storage is no longer available.');
                }
                if (! $replica->s3?->supportsIncrementalVolumeBackup() || $replica->s3->team_id !== $this->backup->team_id) {
                    throw new \RuntimeException('The backup destination is no longer available.');
                }
                $replica->update(['prune_pending' => true]);
                $id = $runner->copy(
                    $server, $primary, $replica->s3, $execution->repository_path,
                    'volume-backup-'.$execution->uuid, $deadline, $execution->snapshot_id, $password,
                );
                $replica->update(['s3_uploaded' => true, 'snapshot_id' => $id, 'prune_pending' => false, 'message' => null]);
            } catch (Throwable $exception) {
                $message = $this->redact($exception->getMessage());
                $replica->update(['s3_uploaded' => false, 'message' => $message]);
                $messages[] = $message;
            }
        }
        $execution->refreshS3Summary();

        return $messages === [] ? null : 'Snapshot delivery failed: '.implode(' ', array_unique($messages));
    }

    /**
     * After a run without warning, tell the team once that a backup that failed before works again.
     */
    private function notifyIfRecovered(Team $team): void
    {
        $wasFailing = NotificationThrottle::release($this->backup, BackupFailed::class);
        $hadWarning = NotificationThrottle::release($this->backup, BackupSuccess::class);
        if (! $wasFailing && ! $hadWarning) {
            return;
        }

        $team->notify(new ScheduledJobRecovered(
            failureEvent: 'backup_failure',
            title: 'Storage backup of '.$this->backup->targetType().' '.$this->backup->targetName().' works again.',
            webhookEvent: 'volume_backup_recovered',
            url: $this->backup->resourceUrl(),
            webhookData: ['backup_uuid' => $this->backup->uuid],
        ));
    }

    public function failed(?Throwable $exception): void
    {
        $claimToken = $this->job?->uuid() ?? $this->occurrenceUuid;
        $failureMessage = $exception?->getMessage() ?? 'Volume backup timed out or was terminated.';
        if ($this->retryExecutionId !== null) {
            $archive = $this->backup->executions()->whereKey($this->retryExecutionId)->where('archive_streamed', true)->first();
            if ($archive?->hasLiveS3Copies()) {
                if ($archive->s3_cleanup_pending) {
                    VolumeBackupRecoveryJob::dispatch($archive);
                }
                $archive->refreshS3Summary();
                $warning = $archive->s3_uploaded === true ? null : $this->redact('Archive delivery was interrupted. '.$failureMessage);
                $archive->update(['message' => $warning]);
                $this->backup->team?->notify(new BackupSuccess($this->backup, $warning, $archive->s3_uploaded !== true));

                return;
            }
        }

        $successfulArchive = false;
        $uploadFailed = false;
        $receiptUuid = $this->incrementalExecutionUuid ?? $this->archiveExecutionUuid;

        // Retention runs after the archive is committed and can outlast the worker.
        $completed = $receiptUuid === null ? null : $this->backup->executions()->where('uuid', $receiptUuid)
            ->where('backup_mode', ScheduledVolumeBackup::MODE_FULL)->where('status', 'success')->where('stop_recovery_pending', false)->first();
        if ($completed) {
            if ($completed->finished_at === null) {
                $completed->update(['finished_at' => now()]);
            }
            if ($this->occurrenceUuid) {
                app(ScheduledJobDeliveryService::class)->complete($this->occurrenceUuid, $claimToken);
            }

            return;
        }

        // The catch in handle() already recovered the stopped containers of a run that the drain stopped.
        if (HorizonNodeDrainer::wasMoved(HorizonNodeDrainer::VOLUME_BACKUP, $this->backup->id)) {
            if ($this->occurrenceUuid) {
                app(ScheduledJobDeliveryService::class)->fail($this->occurrenceUuid, $claimToken);
            }

            return;
        }

        $execution = $this->execution ?? $this->backup->executions()
            ->where(fn ($query) => $query->where('status', 'running')
                ->when($receiptUuid !== null, fn ($query) => $query->orWhere('stop_recovery_pending', true)))
            ->when($receiptUuid !== null, fn ($query) => $query->where('uuid', $receiptUuid))
            ->when($this->retryExecutionId !== null, fn ($query) => $query->whereKey($this->retryExecutionId))
            // Legacy archive jobs have no receipt UUID. Recover an archive only while the schedule still runs archives.
            ->when($receiptUuid === null && $this->retryExecutionId === null, fn ($query) => $query
                ->where('backup_mode', ScheduledVolumeBackup::MODE_FULL)
                ->whereHas('scheduledVolumeBackup', fn ($query) => $query->where('backup_mode', ScheduledVolumeBackup::MODE_FULL)))
            ->latest('id')->first();

        if ($execution) {
            $recoveryError = $this->recoverIncompleteBackup($execution);
            $execution->refresh();
            $server = $this->backup->server();
            $filename = $execution->filename;
            $localStorageDeleted = $execution->local_storage_deleted;
            $completedLocalArchive = $execution->backup_mode === ScheduledVolumeBackup::MODE_FULL
                && ! $localStorageDeleted && filled($filename) && $execution->size > 0;
            $keepLocalArchive = $completedLocalArchive
                && (! $this->backup->disable_local_backup || $execution->s3_uploaded !== true || $execution->s3_cleanup_pending);

            if ($server && filled($filename) && ! $localStorageDeleted && ! $keepLocalArchive) {
                try {
                    deleteBackupsLocally($filename, $server, throwError: true);
                    $localStorageDeleted = true;
                    if (! $execution->s3_cleanup_pending && ! $execution->hasLiveS3Copies()) {
                        $filename = null;
                    }
                } catch (Throwable $cleanupException) {
                    $recoveryError .= ' Archive cleanup failed: '.$cleanupException->getMessage();
                }
            }

            $successfulArchive = $execution->backup_mode === ScheduledVolumeBackup::MODE_FULL
                && ! $execution->stop_recovery_pending && ($keepLocalArchive || $execution->hasLiveS3Copies());
            $uploadFailed = $this->backup->save_s3 && $execution->s3_uploaded !== true;
            $execution->update([
                'status' => ($execution->hasUsablePrimarySnapshot() || $successfulArchive) ? 'success' : 'failed',
                'message' => $this->redact($failureMessage.$recoveryError),
                'finished_at' => $execution->finished_at ?? now(),
                'filename' => $filename,
                'local_storage_deleted' => $localStorageDeleted,
            ]);
            if ($server && $execution->archive_base_id !== null && $execution->archive_streamed === false && ! $execution->hasPendingRecovery()) {
                VolumeBackupRecoveryJob::clearStreamState($execution, $server);
            }
        }

        // A streamed commit can become visible after this worker stops.
        if (! $successfulArchive && $this->occurrenceUuid !== null && $this->occurrenceUuid === $receiptUuid
            && $execution?->usesArchiveStreamReceipt() && $execution->hasPendingRecovery()) {
            return;
        }

        if ($this->occurrenceUuid) {
            $delivery = app(ScheduledJobDeliveryService::class);
            if ($successfulArchive) {
                $delivery->complete($this->occurrenceUuid, $claimToken);
            } else {
                $delivery->fail($this->occurrenceUuid, $claimToken);
            }
        }

        $warning = $this->redact($failureMessage);
        $this->backup->team?->notify($successfulArchive
            ? new BackupSuccess($this->backup, $warning, $uploadFailed)
            : new BackupFailed($this->backup, $warning));
    }

    /**
     * GNU tar exits with 1 when a file changes while it is read (for example, an app that writes to the volume
     * during a live backup). The archive is still valid, so only exit codes above 1 fail the backup.
     */
    public static function archiveScript(int $compressionCpuPercentage, bool $differential = false): string
    {
        $compressorCommand = BackupCompression::compressorCommand($compressionCpuPercentage);
        $options = $differential ? ' --listed-incremental=/archive-state/archive.snar' : '';
        $markPartial = $differential ? '; touch /archive-state/incomplete' : '';

        return "compressor=\$({$compressorCommand}); { tar -I \"\$compressor\"{$options} -cf - -C /volume . || { status=\$?; [ \$status -eq 1 ] || exit \$status{$markPartial}; }; }";
    }

    private function prepareArchiveState(Server $server, string $directory, ?ScheduledVolumeBackupExecution $base): void
    {
        $commands = [$this->archiveStateSetup($directory)];
        if ($base) {
            $commands[] = 'install -m 666 '.escapeshellarg(VolumeArchiveBaseline::file($base)).' '.escapeshellarg($directory.'/archive.snar');
        }
        instant_remote_process($commands, $server, timeout: 10, disableMultiplexing: true, maxAttempts: 1);
    }

    private function archiveStateSetup(string $directory): string
    {
        // The parent blocks other host users; only the execution directory is mounted for a remapped Docker UID.
        return 'sh -c '.escapeshellarg('install -d -m 700 '.escapeshellarg(dirname($directory)).' && install -d -m 733 '.escapeshellarg($directory));
    }

    private function archiveStateMount(Server $server, string $directory): string
    {
        return '--mount '.escapeshellarg('type=bind,source='.devHostDockerPath($server, $directory).',target=/archive-state');
    }

    /**
     * Redact the key and secret of every S3 destination of the backup from text that is stored or sent in notifications.
     */
    private function redact(string $text): string
    {
        try {
            $s3 = $this->backup->s3;
            $lockedSecrets = [$s3?->key, $s3?->secret];
            foreach ($this->backup->selectedS3Storages() as $storage) {
                $lockedSecrets[] = $storage->key;
                $lockedSecrets[] = $storage->secret;
            }
        } catch (Throwable) {
            return SensitiveDataRedactor::FAILURE_MESSAGE;
        }

        return app(SensitiveDataRedactor::class)->redactText($text, lockedSecrets: array_filter($lockedSecrets, fn ($secret): bool => is_string($secret) && $secret !== ''));
    }

    /**
     * Containers can exit and be removed (e.g. `--rm` backup helpers) between `docker ps` and
     * `docker inspect`. Skip those, but still fail when an existing container cannot be inspected.
     *
     * @return array<int, string>
     */
    private function containersUsingVolume(string $source, Server $server): array
    {
        $output = instant_remote_process(
            ["containers=\$(docker ps -q) || exit 1; for container in \$containers; do mounts=\$(docker inspect --format '{{if not .State.Paused}}{{range .Mounts}}{{println .Source}}{{println .Name}}{{end}}{{end}}' \"\$container\" 2>/dev/null) || { remaining=\$(docker ps -aq --filter \"id=\$container\") || exit 1; [ -z \"\$remaining\" ] && continue; docker inspect \"\$container\" >/dev/null; exit 1; }; if printf '%s\\n' \"\$mounts\" | grep -Fqx -- ".escapeshellarg($source).'; then echo "$container"; fi; done'],
            $server,
            disableMultiplexing: true,
        );
        $containers = collect(preg_split('/\s+/', trim((string) $output)))
            ->filter(fn (string $container): bool => preg_match('/^[a-f0-9]{6,64}$/i', $container) === 1)
            ->values()
            ->all();

        return $containers;
    }

    /**
     * @param  array<int, string>  $containers
     */
    private function archiveWithStoppedContainers(string $archiveCommand, array $containers, string $stateFile, bool $sudo = false): string
    {
        if ($containers === []) {
            return $archiveCommand;
        }

        $containerList = implode(' ', $containers);
        $docker = $sudo ? 'sudo docker' : 'docker';
        $script = "set -eu\n"
            .'state_file='.escapeshellarg($stateFile)."\n"
            .": > \"\$state_file\"\n"
            ."cleanup() { status=\$?; trap - EXIT HUP INT TERM; while IFS= read -r container; do {$docker} start \"\$container\" >/dev/null || status=1; done < \"\$state_file\"; [ \$status -eq 0 ] && rm -f \"\$state_file\"; exit \$status; }\n"
            ."trap cleanup EXIT\n"
            ."trap 'exit 129' HUP\n"
            ."trap 'exit 130' INT\n"
            ."trap 'exit 143' TERM\n"
            ."for container in {$containerList}; do echo \"\$container\" >> \"\$state_file\"; {$docker} stop \"\$container\" >/dev/null; done\n"
            .$archiveCommand;

        return 'sh -c '.escapeshellarg($script);
    }

    private function recoverIncompleteBackup(ScheduledVolumeBackupExecution $execution): string
    {
        if (! $execution->stop_recovery_pending && ! $execution->s3_cleanup_pending) {
            return '';
        }

        try {
            VolumeBackupRecoveryJob::recover($execution);

            return '';
        } catch (Throwable $exception) {
            VolumeBackupRecoveryJob::dispatch($execution);

            return ' Container recovery failed: '.$exception->getMessage();
        }
    }

    /**
     * Uploads the local archive to every destination of the execution and records the result on each copy.
     *
     * @return array<int, string> One error message per failed destination.
     */
    private function uploadToDestinations(string $backupLocation, int $size, Server $server): array
    {
        $errors = [];

        foreach ($this->execution->s3Replicas()->with('s3')->get() as $replica) {
            /** @var VolumeBackupS3Replica $replica */
            if ($replica->s3_storage_deleted) {
                $errors[] = ($replica->s3?->name ?? 'Deleted storage').': '.$replica->message;

                continue;
            }

            try {
                if (! $replica->s3) {
                    throw new \RuntimeException('The selected backup storage no longer exists.');
                }

                $this->uploadToS3($replica->s3, $backupLocation, $size, $replica->object_path ?? $backupLocation, $server);
                $replica->update(['s3_uploaded' => true, 'message' => null]);
            } catch (Throwable $exception) {
                $message = $this->redact($exception->getMessage());
                $replica->update(['s3_uploaded' => false, 'message' => $message]);
                $errors[] = ($replica->s3?->name ?? 'Deleted storage').': '.$message;
            }
        }

        $this->execution->refreshS3Summary();

        return $errors;
    }

    private function uploadToS3(S3Storage $s3, string $backupLocation, int $size, string $remotePath, Server $server): void
    {
        $s3->testConnection(shouldSave: true, backupPrefix: dirname($remotePath));
        $containerName = 'volume-upload-'.$this->execution->uuid;
        if (! $s3->isS3()) {
            $transfer = new RcloneTransfer($s3, $server, $containerName);
            try {
                $transfer->start([$backupLocation => $backupLocation], timeout: $this->timeout);
                $transfer->upload($backupLocation, $remotePath, $this->timeout);
            } finally {
                instant_remote_process([$transfer->removeCommand()], $server, throwError: false, disableMultiplexing: true);
            }

            return;
        }
        $image = coolifyHelperImage().':'.getHelperVersion();

        try {
            instant_remote_process([
                'docker rm -f '.escapeshellarg($containerName).' >/dev/null 2>&1 || true',
                'docker run -d --name '.escapeshellarg($containerName).' --rm '.$s3->minioClientEnvOptions().' '
                    .dockerReadOnlyFileMountOption($backupLocation, $backupLocation).' '.escapeshellarg($image),
            ], $server, timeout: $this->timeout, disableMultiplexing: true);
            $key = ltrim($remotePath, '/');
            $isUploaded = fn (): bool => false;
            if ($s3->usesCurlTransfer()) {
                $curlUploadCommand = $s3->prepareCurlUpload($server, $containerName, $backupLocation, $key);
                $uploadCommand = fn (): string => $curlUploadCommand;
            } else {
                $resolveOptions = $s3->minioClientResolveOptions($server, $image);
                $this->setMinioClientAlias($server, $containerName, $s3, $resolveOptions);
                $uploadCommand = fn (string $checksumOption): string => 'docker exec '.S3Storage::minioClientPartSizeOption($size).' '.escapeshellarg($containerName)
                    .' mc cp'.$resolveOptions.$checksumOption.' '.escapeshellarg($backupLocation).' '.escapeshellarg('temporary/'.$s3->bucket.'/'.$key);
                $isUploaded = fn (): bool => $s3->minioClientObjectHasSize($server, $containerName, $key, $size, $resolveOptions);
            }
            S3Storage::retryMinioClientUpload(
                fn (string $checksumOption) => instant_remote_process([$uploadCommand($checksumOption)], $server, timeout: $this->timeout, disableMultiplexing: true),
                $isUploaded,
            );
        } finally {
            instant_remote_process(
                ['docker rm -f '.escapeshellarg($containerName)],
                $server,
                throwError: false,
                disableMultiplexing: true,
            );
        }
    }

    /**
     * Mounts the backup source read-only for a streaming capture.
     */
    private function startStreamHelper(string $verifySourceCommand, ?string $source, string $containerName, string $image, Server $server, string $environment = '', ?int $expiresIn = null, ?string $stateDirectory = null, ?int $startupTimeout = null): void
    {
        instant_remote_process(array_filter([
            $verifySourceCommand,
            $stateDirectory === null ? null : $this->archiveStateSetup($stateDirectory),
            'docker rm -f '.escapeshellarg($containerName).' >/dev/null 2>&1 || true',
            'docker run -d --rm --name '.escapeshellarg($containerName)
                .' '.$environment
                .($source === null ? '' : ' -v '.escapeshellarg($source.':/volume:ro'))
                .($stateDirectory === null ? '' : ' '.$this->archiveStateMount($server, $stateDirectory))
                .($expiresIn === null ? '' : ' --entrypoint sleep')
                .' '.escapeshellarg($image).($expiresIn === null ? '' : ' '.$expiresIn).' >/dev/null',
        ]), $server, timeout: $startupTimeout ?? $this->timeout, disableMultiplexing: true, maxAttempts: $startupTimeout === null ? null : 1);
    }

    /**
     * Sets an mc alias in a helper container. The S3 keys go to mc through the stdin of the
     * SSH process, so they are not in the arguments of any process on Coolify or on the server.
     */
    private function setMinioClientAlias(Server $server, string $container, S3Storage $s3, string $resolveOptions, string $alias = 'temporary', string $environment = '', ?int $maximumSeconds = null): void
    {
        $remoteCommand = ($server->isNonRoot() ? 'sudo ' : '').'docker exec -i'.($environment === '' ? '' : ' '.$environment).' '.escapeshellarg($container)
            .' mc alias set'.$resolveOptions.$s3->minioClientAliasOptions().' '.escapeshellarg($alias).' '.escapeshellarg($s3->endpoint).' >/dev/null';
        $timeout = min($maximumSeconds ?? PHP_INT_MAX, (int) config('constants.ssh.command_timeout'));

        SshRetryHandler::retry(
            function () use ($server, $remoteCommand, $s3, $timeout) {
                $sshCommand = SshMultiplexingHelper::generateSshStdinCommand($server, $remoteCommand, disableMultiplexing: true, commandTimeout: $timeout);
                $process = runSshProcess($sshCommand, $timeout, $s3->key."\n".$s3->secret."\n");

                if ($process->exitCode() !== 0) {
                    excludeCertainErrors($process->errorOutput(), $process->exitCode());
                }
            },
            [
                'server' => $server->ip,
                'function' => 'setMinioClientAlias',
            ],
            maxAttempts: $maximumSeconds === null ? null : 1,
        );
    }

    private function streamToMultipleS3Command(Collection $destinations, string $archive, array $locations, string $container, string $image, Server $server, int $deadline, ?string $state = null, ?int $expectedSize = null): string
    {
        $uploads = [];
        foreach ($destinations as $storage) {
            if ($deadline - time() <= 5) {
                throw new \RuntimeException('The volume backup reached its time limit.', 124);
            }

            try {
                $storage->testConnection(shouldSave: true, backupPrefix: dirname($locations[$storage->id]));
                $alias = 'destination'.$storage->id;
                $resolve = $storage->minioClientResolveOptions($server, $image);
                $remaining = $deadline - time() - 5;
                if ($remaining < 1) {
                    throw new \RuntimeException('The volume backup reached its time limit.', 124);
                }
                $this->setMinioClientAlias($server, $container, $storage, $resolve, $alias, $storage->minioClientEnvOptions(), min(15, $remaining));

                $object = escapeshellarg($alias.'/'.$storage->bucket.$locations[$storage->id]);
                $env = 'export MC_JSON=false MC_QUIET=false MC_NO_COLOR=true MC_REGION='.escapeshellarg($storage->region ?: 'us-east-1').'; '
                    .($storage->skip_tls_verification ? 'export MC_INSECURE=true; ' : '');
                $checksum = $storage->minioStreamChecksumOption();
                $reportedSize = escapeshellarg('s/^ *\([0-9][0-9]*\) bytes -> .*/\1/p');
                $statSize = escapeshellarg('s/.*"size":\([0-9][0-9]*\).*/\1/p');
                $uploads[$storage->id] = $env.'set -o pipefail; '
                    .'if receipt=$(mc pipe'.$resolve.$checksum.' '.$object.' 2>/dev/null); then '
                    .'bytes=$(printf "%s\n" "$receipt" | sed -n '.$reportedSize.'); '
                    .'if [ -n "$bytes" ]; then printf "%s\n" "$bytes"; exit 0; fi; '
                    .'else cat >/dev/null; fi; '
                    .'timeout -k 2 10s mc stat --json'.$resolve.' '.$object.' | sed -n '.$statSize;
            } catch (Throwable $exception) {
                $this->execution->s3Replicas()->where('s3_storage_id', $storage->id)->update([
                    's3_uploaded' => false,
                    's3_storage_deleted' => $expectedSize === null,
                    'message' => $this->redact($exception->getMessage()),
                ]);
            }
        }

        if ($uploads === []) {
            throw new \RuntimeException('None of the selected S3 storages could be reached.');
        }

        return 'docker exec '.escapeshellarg($container).' '.BackupArchiveStream::command($archive, $uploads, $state, expectedSize: $expectedSize);
    }

    /** @return list<string> */
    private function recordStreamResults(Collection $destinations, array $results, int $size): array
    {
        $errors = [];
        foreach ($this->execution->s3Replicas()->get() as $replica) {
            $uploaded = ($results[$replica->s3_storage_id] ?? null) === $size;
            $message = $uploaded ? null : ($replica->message ?: 'Archive stream did not complete.');
            $replica->update(['s3_uploaded' => $uploaded, 'message' => $message]);
            if (! $uploaded) {
                $errors[] = ($destinations->firstWhere('id', $replica->s3_storage_id)?->name ?? 'Deleted storage').': '.$message;
            }
        }

        $this->execution->refreshS3Summary();

        return $errors;
    }

    private function streamToS3Command(S3Storage $s3, string $archiveScript, string $backupLocation, string $containerName, string $resolveOptions): string
    {
        $destination = 'temporary/'.$s3->bucket.$backupLocation;
        // `mc pipe --quiet` panics in recent mc releases, so keep its progress bar out of the error output instead.
        // Each progress frame starts with "\r", so printing the last field per line keeps only the final frame and real errors.
        $mcPipeLog = '/tmp/mc-pipe.log';
        // Object Lock buckets need Content-MD5 on each upload. `mc cp` adds it when the bucket lock is enabled, `mc pipe` only with `--checksum=MD5`.
        // A key that cannot read the lock configuration hides the lock, so the upload runs again with the checksum when the bucket asks for it.
        $streamScript = 'set -o pipefail; lock=$(mc retention info --default --json'.$resolveOptions.' '.escapeshellarg('temporary/'.$s3->bucket).' 2>/dev/null || true)'
            .' && case "$lock" in *\'"enabled":"Enabled"\'*) checksum='.ltrim(S3Storage::MINIO_CLIENT_CHECKSUM_OPTION).' ;; *) checksum= ;; esac'
            .' && upload() { '.$archiveScript.' | mc pipe'.$resolveOptions.' "$@" '.escapeshellarg($destination).' >/dev/null 2>'.$mcPipeLog.'; }'
            .' && (upload $checksum || { status=$?;'
            .' if [ -z "$checksum" ] && grep -qi '.escapeshellarg(S3Storage::CHECKSUM_REQUIRED_ERROR).' '.$mcPipeLog.'; then upload'.S3Storage::MINIO_CLIENT_CHECKSUM_OPTION.'; status=$?; fi;'
            .' [ $status -eq 0 ] || { awk -F '.escapeshellarg('\r').' '.escapeshellarg('{ print $NF }').' '.$mcPipeLog.' >&2; exit $status; }; })'
            .' && mc stat --json'.$resolveOptions.' '.escapeshellarg($destination)
            .' | sed -n '.escapeshellarg('s/.*"size":\([0-9][0-9]*\).*/\1/p');

        return 'docker exec '.escapeshellarg($containerName).' sh -c '.escapeshellarg($streamScript);
    }

    private function logCompressorInDevelopment(string $image, Server $server, int $compressionCpuPercentage): void
    {
        if (! isDev()) {
            return;
        }

        $script = BackupCompression::compressorCommand($compressionCpuPercentage);
        $compressor = instant_remote_process(
            ['docker run --rm '.escapeshellarg($image).' sh -c '.escapeshellarg($script)],
            $server,
            timeout: 60,
            disableMultiplexing: true,
        );

        Log::info('Volume backup compressor selected', [
            'backup_id' => $this->backup->id,
            'execution_id' => $this->execution?->id,
            'compressor' => $compressor,
            'helper_image' => $image,
            'cpu_percentage' => $compressionCpuPercentage,
        ]);
    }

    private function removeExpiredBackups(Server $server, bool $includeSnapshots = false, ?int $deadline = null): void
    {
        app(PruneVolumeBackups::class)->handle(
            $this->backup, $server, 'volume-backup-'.($this->execution?->uuid ?? $this->backup->uuid),
            $deadline ?? time() + $this->timeout, includeSnapshots: $includeSnapshots,
        );

        $this->backup->executions()->where('backup_mode', ScheduledVolumeBackup::MODE_FULL)
            ->where('status', '!=', 'running')->where('local_storage_deleted', true)
            ->where('stop_recovery_pending', false)
            ->where('s3_cleanup_pending', false)
            ->withoutLiveS3Copies()
            ->withoutRetainedDifferentials()
            ->delete();
    }
}

<?php

namespace App\Jobs;

use App\Actions\Shared\RunIncrementalVolumeBackup;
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

    private ?ScheduledVolumeBackupExecution $execution = null;

    public function __construct(public ScheduledVolumeBackup $backup, public ?string $occurrenceUuid = null, ?int $retryExecutionId = null)
    {
        $this->retryExecutionId = $retryExecutionId;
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

        $failed = false;
        $this->backup->loadMissing(['backupable.resource', 'team', 's3']);
        $server = $this->backup->server();
        $target = $this->backup->backupable;
        $team = $this->backup->team;

        if (! $server || ! $target || ! $team) {
            throw new \RuntimeException('The storage backup resource, team, or server no longer exists.');
        }

        $destinations = $this->backup->save_s3 ? $this->backup->selectedS3Storages() : collect();
        if ($this->backup->backup_mode === ScheduledVolumeBackup::MODE_INCREMENTAL || $this->retryExecutionId !== null) {
            $this->handleIncremental($server, $team, $destinations);

            return;
        }

        $this->execution = $this->backup->executions()->create([
            's3_storage_id' => $destinations->first()?->id,
        ]);
        foreach ($destinations as $s3) {
            $this->execution->s3Replicas()->create(['s3_storage_id' => $s3->id]);
        }
        BackupCreated::dispatch($team->id);

        $backupDirectory = backup_dir().'/volumes/'.str($team->name)->slug().'-'.$team->id.'/'.$target->uuid;
        $filename = str($this->backup->targetType())->lower().'-'.str($this->backup->targetName())->slug().'-'.Carbon::now()->timestamp.'.tar.gz';
        $backupLocation = $backupDirectory.'/'.$filename;
        $this->execution->update(['filename' => $backupLocation]);
        // Streaming writes no local archive, so it can upload to one destination only. Only S3 storages stream, and a
        // curl upload needs the size of the file before it starts, so it cannot stream.
        $streamToS3 = $this->backup->disable_local_backup && $destinations->count() === 1
            && $destinations->first()->isS3() && ! $destinations->first()->usesCurlTransfer();

        try {
            $source = $this->backup->sourcePath();
            $containerName = 'volume-backup-'.$this->execution->uuid;
            $image = coolifyHelperImage().':'.getHelperVersion();
            $compressionCpuPercentage = BackupCompression::cpuPercentage($server->settings->backup_compression_cpu_percentage);
            $this->logCompressorInDevelopment($image, $server, $compressionCpuPercentage);
            $verifySourceCommand = $target instanceof LocalPersistentVolume && blank($target->host_path)
                ? 'docker volume inspect '.escapeshellarg($source).' >/dev/null'
                : 'test -d '.escapeshellarg($source);

            $archiveScript = self::archiveScript($compressionCpuPercentage);
            if ($streamToS3) {
                $this->execution->update(['local_storage_deleted' => true]);
                $streamS3 = $destinations->first();
                $streamS3->testConnection(shouldSave: true);
                $streamResolveOptions = $streamS3->minioClientResolveOptions($server, $image);
                $archiveCommand = $this->streamToS3Command($streamS3, $archiveScript, $backupLocation, $containerName, $streamResolveOptions);
                $this->execution->update(['s3_cleanup_pending' => true]);
            } else {
                $archiveCommand = 'docker run --rm --name '.escapeshellarg($containerName)
                    .' -v '.escapeshellarg($source.':/volume:ro')
                    .' '.escapeshellarg($image)
                    .' sh -c '.escapeshellarg($archiveScript)
                    .' > '.escapeshellarg($backupLocation);
            }

            if ($this->backup->stop_during_backup) {
                $containers = $this->containersUsingVolume($source, $server);
                if ($containers !== []) {
                    $this->execution->update(['stop_recovery_pending' => true]);
                    $archiveCommand = $this->archiveWithStoppedContainers(
                        $archiveCommand,
                        $containers,
                        VolumeBackupRecoveryJob::stateFile($this->execution),
                    );
                }
            }

            try {
                if ($streamToS3) {
                    $this->startStreamHelper($streamS3, $verifySourceCommand, $source, $containerName, $image, $server, $streamResolveOptions);
                }
                $archiveOutput = instant_remote_process(array_filter([
                    $verifySourceCommand,
                    $streamToS3 ? null : 'mkdir -p '.escapeshellarg($backupDirectory),
                    $archiveCommand,
                ]), $server, timeout: $this->timeout, disableMultiplexing: true);
            } finally {
                if ($streamToS3) {
                    instant_remote_process(['docker rm -f '.escapeshellarg($containerName).' >/dev/null 2>&1 || true'], $server, throwError: false, disableMultiplexing: true);
                }
            }
            $this->execution->update([
                'stop_container_ids' => null,
                'stop_recovery_pending' => false,
            ]);

            $size = $streamToS3
                ? (int) str($archiveOutput)->trim()->afterLast("\n")->toString()
                : (int) instant_remote_process(
                    ['du -b '.escapeshellarg($backupLocation).' | cut -f1'],
                    $server,
                    disableMultiplexing: true,
                );

            if ($size <= 0) {
                throw new \RuntimeException('The storage backup archive is empty or was not created.');
            }

            $warning = null;
            $uploadFailed = false;
            $s3Uploaded = false;
            $s3CleanupPending = false;
            $localStorageDeleted = $streamToS3;

            if ($streamToS3) {
                $s3Uploaded = true;
                $this->execution->s3Replicas()->update(['s3_uploaded' => true]);
                $this->execution->refreshS3Summary();
                $this->execution->update(['s3_cleanup_pending' => false]);
            } elseif ($this->backup->save_s3 && $destinations->isEmpty()) {
                $uploadFailed = true;
                $warning = 'Storage upload failed: The selected backup storage no longer exists.';
            } elseif ($this->backup->save_s3) {
                $s3CleanupPending = true;
                $this->execution->update(['s3_cleanup_pending' => true]);
                $uploadErrors = $this->uploadToDestinations($backupLocation, $size, $backupDirectory, $server);
                $s3Uploaded = $uploadErrors === [];

                if ($s3Uploaded) {
                    $s3CleanupPending = false;
                } else {
                    $uploadFailed = true;
                    $warning = 'Storage upload failed: '.implode(' ', $uploadErrors);

                    try {
                        VolumeBackupRecoveryJob::cleanupS3Upload($this->execution);
                        $s3CleanupPending = false;
                    } catch (Throwable $cleanupException) {
                        VolumeBackupRecoveryJob::dispatch($this->execution);
                        $warning .= ' Partial storage upload cleanup failed: '.$cleanupException->getMessage();
                    }
                }

                if ($s3Uploaded && $this->backup->disable_local_backup) {
                    try {
                        deleteBackupsLocally($backupLocation, $server, throwError: true);
                        $localStorageDeleted = true;
                    } catch (Throwable $exception) {
                        $warning = 'Storage upload succeeded, but the local archive could not be deleted: '.$exception->getMessage();
                    }
                }
            }

            $warning = $warning === null ? null : $this->redact($warning);
            $this->execution->update([
                'status' => 'success',
                'message' => $warning,
                'size' => $size,
                'filename' => $backupLocation,
                's3_cleanup_pending' => $s3CleanupPending,
                'local_storage_deleted' => $localStorageDeleted,
            ]);

            try {
                $this->removeExpiredBackups($server);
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

            $safeMessage = $this->redact($exception->getMessage());
            throw $safeMessage === $exception->getMessage()
                ? $exception
                : new \RuntimeException($safeMessage, (int) $exception->getCode());
        } finally {
            if (! $failed && $this->occurrenceUuid) {
                app(ScheduledJobDeliveryService::class)->complete($this->occurrenceUuid, $this->job?->uuid() ?? $this->occurrenceUuid);
            }

            $this->execution->update(['finished_at' => now()]);
            BackupCreated::dispatch($team->id);
        }

        $team->notify(new BackupSuccess($this->backup, $warning, $uploadFailed));
        if ($warning === null) {
            $this->notifyIfRecovered($team);
        }
    }

    private function handleIncremental(Server $server, Team $team, Collection $destinations): void
    {
        $deadline = time() + ($this->backup->timeout ?? ScheduledVolumeBackup::DEFAULT_TIMEOUT);
        $runner = app(RunIncrementalVolumeBackup::class);

        if ($this->retryExecutionId !== null) {
            $retry = $this->backup->executions()->with('s3Replicas.s3')->find($this->retryExecutionId);
            if ($retry?->canRetryDelivery()) {
                $this->execution = $retry;
                $retry->forceFill(['status' => 'running', 'worker_host' => gethostname()])->save();
                $warning = $this->deliverIncremental($runner, $server, $retry, $deadline);
                $retry->update(['status' => 'success', 'message' => $warning]);
                BackupCreated::dispatch($team->id);
                $team->notify(new BackupSuccess($this->backup, $warning, $warning !== null));
            }

            return;
        }

        $primary = $destinations->first();
        $this->execution = $this->backup->executions()->create([
            'backup_mode' => ScheduledVolumeBackup::MODE_INCREMENTAL,
            's3_storage_id' => $primary?->id,
            'local_storage_deleted' => true,
        ]);
        BackupCreated::dispatch($team->id);

        $completed = false;
        try {
            if (! $this->backup->save_s3 || ! $primary || $destinations->contains(fn (S3Storage $storage) => ! $storage->supportsIncrementalVolumeBackup() || $storage->team_id !== $team->id)) {
                throw new \RuntimeException('Incremental backups require team S3 destinations with a base endpoint and certificate verification enabled.');
            }
            $timezone = $server->settings?->server_timezone ?: config('app.timezone');
            $week = config('constants.coolify.restic_backup_weekly') ? now($timezone) : null;
            $password = $this->incrementalPassword();
            $path = RunIncrementalVolumeBackup::repositoryPath($this->backup->uuid, $primary->uuid, $password, $week);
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
            $runner->initialize($server, $primary, $path, $password, $name, $deadline);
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

            if ($this->execution->stop_recovery_pending) {
                VolumeBackupRecoveryJob::recover($this->execution);
            }

            $warning = $capture['partial'] ? 'Incomplete snapshot. Restic could not read some paths on the volume.' : null;
            // Commit the primary snapshot before copying so a killed worker leaves a retryable receipt.
            DB::transaction(function () use ($capture, $primary, $destinations, $warning): void {
                $this->execution->update([
                    'snapshot_id' => $capture['id'],
                    'size' => $capture['size'],
                    'source_incomplete' => $capture['partial'],
                    'message' => $warning ?? ($destinations->count() > 1 ? 'Snapshot delivery pending.' : null),
                ]);
                $this->execution->s3Replicas()->where('s3_storage_id', $primary->id)->update([
                    's3_uploaded' => ! $capture['partial'],
                    'snapshot_id' => $capture['id'],
                ]);
                $this->execution->refreshS3Summary();
            });
            if (! $capture['partial']) {
                $this->execution->load('s3Replicas.s3');
                $warning = $this->deliverIncremental($runner, $server, $this->execution, $deadline);
            }

            try {
                $this->expireIncremental($runner, $server, time() + 90, $week !== null);
            } catch (Throwable $exception) {
                $detail = $this->redact($exception->getMessage());
                Log::channel('scheduled-errors')->warning('Incremental volume backup retention failed', [
                    'backup_id' => $this->backup->id,
                    'error' => $detail,
                ]);
                $retentionWarning = 'Snapshot retention failed: '.$detail;
            }
            $this->execution->update([
                'status' => $capture['partial'] ? 'failed' : 'success',
                'message' => trim(($warning ?? '').' '.($retentionWarning ?? '')) ?: null,
            ]);
            $completed = true;

            if ($capture['partial']) {
                $team->notify(new BackupFailed($this->backup, $warning));
            } else {
                $team->notify(new BackupSuccess($this->backup, $warning, $warning !== null));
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
        RunIncrementalVolumeBackup $runner, Server $server, ScheduledVolumeBackupExecution $execution, int $deadline,
    ): ?string {
        $primary = $execution->s3Replicas->firstWhere('s3_storage_id', $execution->s3_storage_id)?->s3;
        $messages = [];
        foreach ($execution->s3Replicas as $replica) {
            if ($replica->s3_storage_id === $execution->s3_storage_id || $replica->s3_uploaded || $replica->s3_storage_deleted) {
                continue;
            }

            try {
                if ($execution->replicaPastLifecycle($replica)) {
                    throw new \RuntimeException('The destination repository may have expired.');
                }
                if (! $primary?->supportsIncrementalVolumeBackup() || ! $replica->s3?->supportsIncrementalVolumeBackup()
                    || $primary->team_id !== $this->backup->team_id || $replica->s3->team_id !== $this->backup->team_id) {
                    throw new \RuntimeException('The S3 destination is no longer available.');
                }
                $id = $runner->copy(
                    $server, $primary, $replica->s3, $execution->repository_path,
                    'volume-backup-'.$execution->uuid, $deadline, $execution->snapshot_id,
                );
                $replica->update(['s3_uploaded' => true, 'snapshot_id' => $id, 'message' => null]);
            } catch (Throwable $exception) {
                $message = $this->redact($exception->getMessage());
                $replica->update(['s3_uploaded' => false, 'message' => $message]);
                $messages[] = $message;
            }
        }
        $execution->refreshS3Summary();

        return $messages === [] ? null : 'Snapshot delivery failed: '.implode(' ', array_unique($messages));
    }

    private function incrementalPassword(): string
    {
        $secret = config('constants.coolify.restic_backup_password');
        if (! is_string($secret) || strlen($secret) < 32) {
            throw new \RuntimeException('Set RESTIC_BACKUP_PASSWORD to a strong instance secret before running incremental backups.');
        }

        return hash_hmac('sha256', $this->backup->uuid, $secret);
    }

    private function expireIncremental(RunIncrementalVolumeBackup $runner, Server $server, int $deadline, bool $weekly): void
    {
        $password = $this->incrementalPassword();
        $cutoff = $weekly
            ? now($server->settings?->server_timezone ?: config('app.timezone'))->startOfWeek()->subWeeks(4)->format('o-\WW')
            : null;
        $liveReplicas = fn ($query) => $query
            ->where('s3_storage_deleted', false)
            ->when(! $weekly, fn ($query) => $query->whereNotNull('snapshot_id'));
        $executions = $this->backup->executions()
            ->where('backup_mode', ScheduledVolumeBackup::MODE_INCREMENTAL)
            ->when(! $weekly, fn ($query) => $query->whereNotNull('snapshot_id')
                ->where(fn ($query) => $query->where('status', 'success')->orWhere('source_incomplete', true)
                    ->orWhere('id', $this->execution->id)))
            ->where('repository_path', 'like', '%/'.substr(hash('sha256', $password), 0, 16).($weekly ? '/%' : ''))
            ->when($weekly, fn ($query) => $query->whereRaw('substr(repository_path, length(repository_path) - 7) < ?', [$cutoff]))
            ->whereHas('s3Replicas', function ($query) use ($liveReplicas, $weekly) {
                $liveReplicas($query);
                if ($weekly) {
                    $query->whereColumn('volume_backup_s3_replicas.s3_storage_id', 'scheduled_volume_backup_executions.s3_storage_id');
                }
            })
            ->with(['s3Replicas' => fn ($query) => $liveReplicas($query)->with('s3')])
            ->orderByDesc('id')
            ->get();

        $replicas = $executions->flatMap(fn ($execution) => $execution->s3Replicas
            ->filter(fn ($replica) => $replica->s3?->team_id === $this->backup->team_id)
            ->map(fn ($replica) => ['replica' => $replica, 'execution' => $execution]));
        if ($weekly) {
            // Replicas have provider-managed lifecycle. Keep the current plus four completed weeks on the primary.
            $replicas = $replicas->filter(function (array $item) use ($cutoff): bool {
                $execution = $item['execution'];

                return $item['replica']->s3_storage_id === $execution->s3_storage_id
                    && preg_match('~/([0-9]{4}-W[0-9]{2})$~D', $execution->repository_path, $week)
                    && $week[1] < $cutoff;
            });
        } else {
            // A missing delivery must not evict the last usable copy at that destination.
            $replicas = $replicas->groupBy(fn (array $item) => $item['replica']->s3_storage_id)
                ->flatMap(function (Collection $items): Collection {
                    $runs = $items->pluck('execution');
                    $expired = $this->executionsOutsideRetention(
                        $runs->where('source_incomplete', false), $this->backup->retention_amount_s3, $this->backup->retention_days_s3, 0,
                    )->merge($this->executionsOutsideRetention(
                        $runs->where('source_incomplete', true), 1, $this->backup->retention_days_s3, 0,
                    ))->keyBy('id');

                    return $items->filter(fn (array $item) => $expired->has($item['execution']->id));
                });
        }

        $replicas = $replicas->groupBy(fn (array $item) => $item['replica']->s3_storage_id.'/'.$item['execution']->repository_path);
        $name = 'volume-backup-'.$this->execution->uuid;
        $errors = [];
        foreach ($replicas as $group) {
            $first = $group->first();
            $groupDeadline = min($deadline, time() + 30);
            try {
                if ($weekly) {
                    $runner->expireWeek($server, $first['replica']->s3, $first['execution']->repository_path, $name, $groupDeadline);
                } else {
                    $runner->forget(
                        $server, $first['replica']->s3, $first['execution']->repository_path, $password,
                        $name, $groupDeadline, $group->pluck('replica.snapshot_id')->all(),
                    );
                }
                DB::transaction(function () use ($group, $weekly): void {
                    foreach ($group as $item) {
                        $item['replica']->update(['s3_storage_deleted' => true, 'prune_pending' => ! $weekly]);
                        $item['execution']->refreshS3Summary();
                    }
                });
            } catch (Throwable $exception) {
                $errors[] = $exception->getMessage();
            }
        }

        if (! $weekly) {
            $pending = VolumeBackupS3Replica::query()
                ->where('prune_pending', true)
                ->whereHas('s3', fn ($query) => $query->where('team_id', $this->backup->team_id))
                ->whereHas('execution', fn ($query) => $query->where('scheduled_volume_backup_id', $this->backup->id)
                    ->where('repository_path', 'like', '%/'.substr(hash('sha256', $password), 0, 16)))
                ->with(['s3', 'execution'])
                ->get()
                ->groupBy(fn (VolumeBackupS3Replica $replica) => $replica->s3_storage_id.'/'.$replica->execution->repository_path);
            foreach ($pending as $group) {
                $replica = $group->first();
                try {
                    $runner->prune($server, $replica->s3, $replica->execution->repository_path, $password, $name, min($deadline, time() + 30));
                    VolumeBackupS3Replica::query()->whereKey($group->modelKeys())->update(['prune_pending' => false]);
                } catch (Throwable $exception) {
                    $errors[] = $exception->getMessage();
                }
            }
        }

        if ($errors !== []) {
            throw new \RuntimeException(implode(' ', array_unique($errors)));
        }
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
        if ($this->occurrenceUuid) {
            app(ScheduledJobDeliveryService::class)->fail($this->occurrenceUuid, $this->job?->uuid() ?? $this->occurrenceUuid);
        }

        // The catch in handle() already recovered the stopped containers of a run that the drain stopped.
        if (HorizonNodeDrainer::wasMoved(HorizonNodeDrainer::VOLUME_BACKUP, $this->backup->id)) {
            return;
        }

        $execution = $this->execution ?? $this->backup->executions()
            ->where('status', 'running')
            ->when($this->retryExecutionId !== null, fn ($query) => $query->whereKey($this->retryExecutionId))
            ->latest('id')->first();

        if ($execution) {
            $recoveryError = $this->recoverIncompleteBackup($execution);
            $server = $this->backup->server();
            $filename = $execution->filename;
            $localStorageDeleted = $execution->local_storage_deleted;

            if ($server && filled($filename)) {
                try {
                    deleteBackupsLocally($filename, $server, throwError: true);
                    $localStorageDeleted = true;
                    if (! $execution->fresh()->s3_cleanup_pending) {
                        $filename = null;
                    }
                } catch (Throwable $cleanupException) {
                    $recoveryError .= ' Archive cleanup failed: '.$cleanupException->getMessage();
                }
            }

            $execution->update([
                'status' => $execution->hasUsablePrimarySnapshot() ? 'success' : 'failed',
                'message' => $this->redact(($exception?->getMessage() ?? 'Volume backup timed out or was terminated.').$recoveryError),
                'finished_at' => $execution->finished_at ?? now(),
                'filename' => $filename,
                'local_storage_deleted' => $localStorageDeleted,
            ]);
        }

        $this->backup->team?->notify(new BackupFailed(
            $this->backup,
            $this->redact($exception?->getMessage() ?? 'Volume backup timed out or was terminated.'),
        ));
    }

    /**
     * GNU tar exits with 1 when a file changes while it is read (for example, an app that writes to the volume
     * during a live backup). The archive is still valid, so only exit codes above 1 fail the backup.
     */
    public static function archiveScript(int $compressionCpuPercentage): string
    {
        $compressorCommand = BackupCompression::compressorCommand($compressionCpuPercentage);

        return "compressor=\$({$compressorCommand}); { tar -I \"\$compressor\" -cf - -C /volume . || { status=\$?; [ \$status -eq 1 ] || exit \$status; }; }";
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
    private function uploadToDestinations(string $backupLocation, int $size, string $backupDirectory, Server $server): array
    {
        $errors = [];

        foreach ($this->execution->s3Replicas()->with('s3')->get() as $replica) {
            /** @var VolumeBackupS3Replica $replica */
            try {
                if (! $replica->s3) {
                    throw new \RuntimeException('The selected backup storage no longer exists.');
                }

                $this->uploadToS3($replica->s3, $backupLocation, $size, $backupDirectory, $server);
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

    private function uploadToS3(S3Storage $s3, string $backupLocation, int $size, string $backupDirectory, Server $server): void
    {
        $s3->testConnection(shouldSave: true);
        $containerName = 'volume-upload-'.$this->execution->uuid;
        if (! $s3->isS3()) {
            $transfer = new RcloneTransfer($s3, $server, $containerName);
            try {
                $transfer->start([$backupLocation => $backupLocation], timeout: $this->timeout);
                $transfer->upload($backupLocation, $backupLocation, $this->timeout);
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
            $key = ltrim($backupDirectory, '/').'/'.basename($backupLocation);
            $isUploaded = fn (): bool => false;
            if ($s3->usesCurlTransfer()) {
                $curlUploadCommand = $s3->prepareCurlUpload($server, $containerName, $backupLocation, $key);
                $uploadCommand = fn (): string => $curlUploadCommand;
            } else {
                $resolveOptions = $s3->minioClientResolveOptions($server, $image);
                $this->setMinioClientAlias($server, $containerName, $s3, $resolveOptions);
                $uploadCommand = fn (string $checksumOption): string => 'docker exec '.S3Storage::minioClientPartSizeOption($size).' '.escapeshellarg($containerName)
                    .' mc cp'.$resolveOptions.$checksumOption.' '.escapeshellarg($backupLocation).' '.escapeshellarg('temporary/'.$s3->bucket.$backupDirectory.'/');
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
     * Starts the helper container that streams the volume to S3 and sets its mc alias. The archive then
     * runs in it with `docker exec`, so the S3 keys are never part of a command line.
     */
    private function startStreamHelper(S3Storage $s3, string $verifySourceCommand, string $source, string $containerName, string $image, Server $server, string $resolveOptions): void
    {
        instant_remote_process([
            $verifySourceCommand,
            'docker rm -f '.escapeshellarg($containerName).' >/dev/null 2>&1 || true',
            'docker run -d --rm --name '.escapeshellarg($containerName)
                .' '.$s3->minioClientEnvOptions()
                .' -v '.escapeshellarg($source.':/volume:ro')
                .' '.escapeshellarg($image).' >/dev/null',
        ], $server, timeout: $this->timeout, disableMultiplexing: true);
        $this->setMinioClientAlias($server, $containerName, $s3, $resolveOptions);
    }

    /**
     * Sets the `temporary` mc alias in a helper container. The S3 keys go to mc through the stdin of the
     * SSH process, so they are not in the arguments of any process on Coolify or on the server.
     */
    private function setMinioClientAlias(Server $server, string $container, S3Storage $s3, string $resolveOptions): void
    {
        $remoteCommand = ($server->isNonRoot() ? 'sudo ' : '').'docker exec -i '.escapeshellarg($container)
            .' mc alias set'.$resolveOptions.$s3->minioClientAliasOptions().' temporary '.escapeshellarg($s3->endpoint).' >/dev/null';
        $timeout = (int) config('constants.ssh.command_timeout');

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
        );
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

    private function removeExpiredBackups(Server $server): void
    {
        if ($this->hasRetentionLimits(
            $this->backup->retention_amount_locally,
            $this->backup->retention_days_locally,
            $this->backup->retention_max_storage_locally,
        )) {
            $localExecutions = $this->backup->executions()->where('backup_mode', ScheduledVolumeBackup::MODE_FULL)
                ->where('status', 'success')
                ->where('local_storage_deleted', false)
                ->get();
            $localExecutions = $this->executionsOutsideRetention(
                $localExecutions,
                $this->backup->retention_amount_locally,
                $this->backup->retention_days_locally,
                $this->backup->retention_max_storage_locally,
            );

            $filenames = $localExecutions->pluck('filename')->filter()->all();
            if ($filenames !== []) {
                deleteBackupsLocally($filenames, $server, throwError: true);
                $this->backup->executions()->where('backup_mode', ScheduledVolumeBackup::MODE_FULL)->whereKey($localExecutions->pluck('id')->all())
                    ->update(['local_storage_deleted' => true]);
            }
        }

        if ($this->backup->save_s3 && $this->hasRetentionLimits(
            $this->backup->retention_amount_s3,
            $this->backup->retention_days_s3,
            $this->backup->retention_max_storage_s3,
        )) {
            $liveCopies = fn ($query) => $query->where('s3_uploaded', true)->where('s3_storage_deleted', false);
            $s3Executions = $this->backup->executions()->where('backup_mode', ScheduledVolumeBackup::MODE_FULL)
                ->with(['s3Replicas' => fn ($query) => $liveCopies($query)->with('s3')])
                ->where('status', 'success')
                ->whereHas('s3Replicas', $liveCopies)
                ->get();

            // Each destination keeps its own copies within the same retention settings.
            foreach ($s3Executions->flatMap->s3Replicas->pluck('s3_storage_id')->unique() as $storageId) {
                $executions = $this->executionsOutsideRetention(
                    $s3Executions->filter(fn (ScheduledVolumeBackupExecution $execution): bool => $execution->s3Replicas->contains('s3_storage_id', $storageId))->values(),
                    $this->backup->retention_amount_s3,
                    $this->backup->retention_days_s3,
                    $this->backup->retention_max_storage_s3,
                );
                if ($executions->isEmpty()) {
                    continue;
                }

                $replicas = $executions->map(fn (ScheduledVolumeBackupExecution $execution): VolumeBackupS3Replica => $execution->s3Replicas->firstWhere('s3_storage_id', $storageId));
                $s3 = $replicas->first()->s3;
                if (! $s3) {
                    VolumeBackupS3Replica::query()->whereKey($replicas->pluck('id')->all())->update(['s3_storage_deleted' => true]);
                    $executions->each(fn (ScheduledVolumeBackupExecution $execution) => $execution->refreshS3Summary());

                    continue;
                }

                $filenames = $executions->pluck('filename')->filter()->all();
                if ($filenames !== []) {
                    deleteBackupsS3($filenames, $s3);
                }
                VolumeBackupS3Replica::query()->whereKey($replicas->pluck('id')->all())->update(['s3_storage_deleted' => true]);
                $executions->each(fn (ScheduledVolumeBackupExecution $execution) => $execution->refreshS3Summary());
            }
        }

        $this->backup->executions()->where('backup_mode', ScheduledVolumeBackup::MODE_FULL)
            ->where('local_storage_deleted', true)
            ->where('stop_recovery_pending', false)
            ->where('s3_cleanup_pending', false)
            ->withoutLiveS3Copies()
            ->delete();
    }

    private function hasRetentionLimits(int $amount, int $days, float $maxStorageGb): bool
    {
        return $amount > 0 || $days > 0 || $maxStorageGb > 0;
    }

    private function executionsOutsideRetention(Collection $executions, int $amount, int $days, float $maxStorageGb): Collection
    {
        if ($amount === 0 && $days === 0 && $maxStorageGb == 0) {
            return collect();
        }

        $executionsToDelete = collect();

        if ($amount > 0) {
            $executionsToDelete = $executionsToDelete->merge($executions->skip($amount));
        }

        if ($days > 0) {
            $oldestAllowedDate = now()->subDays($days);
            $executionsToDelete = $executionsToDelete->merge(
                $executions->filter(fn (ScheduledVolumeBackupExecution $execution): bool => $execution->created_at->isBefore($oldestAllowedDate)),
            );
        }

        if ($maxStorageGb > 0) {
            $maxStorageBytes = $maxStorageGb * 1024 ** 3;
            $totalSize = 0;

            foreach ($executions as $index => $execution) {
                $totalSize += (int) $execution->size;

                if ($index > 0 && $totalSize > $maxStorageBytes) {
                    $executionsToDelete = $executionsToDelete->merge($executions->slice($index));

                    break;
                }
            }
        }

        return $executionsToDelete->unique('id')->values();
    }
}

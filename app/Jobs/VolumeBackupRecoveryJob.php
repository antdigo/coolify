<?php

namespace App\Jobs;

use App\Models\ScheduledJobDelivery;
use App\Models\ScheduledVolumeBackupExecution;
use App\Models\Server;
use App\Notifications\VolumeBackup\BackupFailed;
use App\Notifications\VolumeBackup\BackupSuccess;
use App\Notifications\VolumeBackup\RecoveryFailed;
use App\Services\ScheduledJobDeliveryService;
use App\Support\BackupArchiveStream;
use Aws\S3\Exception\S3Exception;
use Illuminate\Bus\Queueable;
use Illuminate\Contracts\Queue\ShouldBeEncrypted;
use Illuminate\Contracts\Queue\ShouldBeUnique;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Bus\Dispatchable;
use Illuminate\Queue\InteractsWithQueue;
use Illuminate\Queue\Middleware\WithoutOverlapping;
use Illuminate\Queue\SerializesModels;
use Illuminate\Support\Collection;
use Illuminate\Support\Facades\Log;
use RuntimeException;
use Throwable;

class VolumeBackupRecoveryJob implements ShouldBeEncrypted, ShouldBeUnique, ShouldQueue
{
    use Dispatchable, InteractsWithQueue, Queueable, SerializesModels;

    /**
     * ScheduledJobManager dispatches recovery again once an unreachable server is functional, so this job does not retry by itself.
     */
    public int $tries = 1;

    public int $timeout = 120;

    public int $uniqueFor = 300;

    public const CATEGORY_S3_AUTH = 's3_auth';

    public const CATEGORY_S3_BUCKET = 's3_bucket';

    public const CATEGORY_SERVER_UNREACHABLE = 'server_unreachable';

    public const CATEGORY_REMOTE_COMMAND = 'remote_command';

    public const CATEGORY_UNKNOWN = 'unknown';

    public const SOURCE_CHANGED_WARNING = 'The source changed while tar was reading the volume.';

    private const STREAM_COMMIT_GRACE_SECONDS = 600;

    private const SKIPPED_CONTAINERS_WARNING = 'Container recovery was skipped because the server or resource no longer exists.';

    private const UNREACHABLE_PATTERNS = [
        'ssh connection failed',
        'connection refused',
        'connection timed out',
        'operation timed out',
        'no route to host',
        'network is unreachable',
        'could not resolve hostname',
        'permission denied (publickey',
        'host key verification failed',
    ];

    public function __construct(public ScheduledVolumeBackupExecution $execution)
    {
        $this->onQueue(crons_queue());
    }

    public function uniqueId(): string
    {
        return (string) $this->execution->id;
    }

    public function middleware(): array
    {
        return [
            (new WithoutOverlapping('volume-backup-'.$this->execution->scheduled_volume_backup_id))
                ->shared()
                ->expireAfter(300)
                ->dontRelease(),
            (new WithoutOverlapping('volume-backup-recovery-'.$this->execution->id))
                ->expireAfter(300)
                ->dontRelease(),
        ];
    }

    public function handle(): void
    {
        self::recoverWithBounds($this->execution);
    }

    /**
     * Runs one recovery attempt and records its outcome instead of throwing. An unreachable server waits for the
     * server to be functional again; any other failure needs attention and notifies the team.
     */
    public static function recoverWithBounds(ScheduledVolumeBackupExecution $execution): void
    {
        $current = $execution->fresh();
        if (! $current) {
            return;
        }

        $execution->setRawAttributes($current->getAttributes(), true);

        if (! $execution->hasPendingRecovery() || $execution->recovery_needs_attention) {
            return;
        }

        try {
            $failure = self::runRecoverySteps($execution, settleScheduledArchive: true);
        } catch (Throwable $exception) {
            $failure = ['category' => self::CATEGORY_UNKNOWN, 'exception' => $exception];
        }

        if ($failure) {
            self::recordFailure($execution, $failure['category']);

            return;
        }

        self::recordSuccess($execution);
    }

    /**
     * Recovers stopped containers first, then cleans the partial S3 upload. Each step runs even when the other one
     * fails; the first failure is rethrown after both steps ran.
     */
    public static function recover(ScheduledVolumeBackupExecution $execution): void
    {
        $failure = self::runRecoverySteps($execution);

        if ($failure) {
            throw $failure['exception'];
        }
    }

    /**
     * @return array{category: string, exception: Throwable}|null The first failure, or null when every step succeeded.
     */
    private static function runRecoverySteps(ScheduledVolumeBackupExecution $execution, bool $settleScheduledArchive = false): ?array
    {
        $execution->loadMissing('scheduledVolumeBackup.backupable.resource');
        $failure = null;

        if ($execution->stop_recovery_pending) {
            try {
                self::recoverContainers($execution, $settleScheduledArchive);
            } catch (Throwable $exception) {
                $failure = ['category' => self::categorizeContainerFailure($exception), 'exception' => $exception];
            }
        }

        if ($execution->s3_cleanup_pending) {
            try {
                if ($execution->archive_streamed !== false || $execution->s3_uploaded !== true) {
                    self::cleanupS3Upload($execution, $settleScheduledArchive);
                }
                self::finishStagedDelivery($execution);
            } catch (Throwable $exception) {
                $failure ??= ['category' => self::categorizeS3Failure($exception), 'exception' => $exception];
            }
        }

        return $failure;
    }

    /** @param  array<string, mixed>  $attributes */
    private static function finishRecoveryStep(ScheduledVolumeBackupExecution $execution, array $attributes, bool $settleScheduledArchive = false): void
    {
        $execution->fill($attributes);
        $finishedStream = ! $execution->hasPendingRecovery() && $execution->usesArchiveStreamReceipt();
        if ($finishedStream && $execution->hasLiveS3Copies()) {
            $warnings = [];
            if ($execution->s3_uploaded !== true) {
                $warnings[] = 'Some destinations still have no copy of this archive.';
            }
            if ($execution->source_incomplete) {
                $warnings[] = self::SOURCE_CHANGED_WARNING;
            }
            if (str_contains($execution->message ?? '', self::SKIPPED_CONTAINERS_WARNING)) {
                $warnings[] = self::SKIPPED_CONTAINERS_WARNING;
            }
            $execution->status = 'success';
            $execution->message = $warnings === [] ? null : implode(' ', $warnings);
        }

        $occurrence = $settleScheduledArchive && $finishedStream ? self::scheduledArchiveOccurrence($execution) : null;
        if ($occurrence) {
            $execution->getConnection()->transaction(function () use ($execution, $occurrence): void {
                $execution->save();
                self::finishScheduledArchive($execution, $occurrence);
            });
        } else {
            $execution->save();
        }
    }

    private static function stagedRemovalPending(ScheduledVolumeBackupExecution $execution): bool
    {
        return $execution->archive_streamed === false
            && $execution->s3_uploaded === true && ! $execution->s3_storage_deleted
            && ! $execution->local_storage_deleted && filled($execution->filename)
            && $execution->scheduledVolumeBackup?->disable_local_backup;
    }

    public static function finishStagedDelivery(ScheduledVolumeBackupExecution $execution): void
    {
        if ($execution->archive_streamed !== false || $execution->s3_uploaded !== true) {
            return;
        }

        if (self::stagedRemovalPending($execution)) {
            $execution->update(['s3_cleanup_pending' => true]);
            $server = $execution->scheduledVolumeBackup?->server() ?? throw new RuntimeException('The server holding the staged archive is unavailable.');
            deleteBackupsLocally($execution->filename, $server, throwError: true);
            $execution->local_storage_deleted = true;
        }
        if (! $execution->s3_storage_deleted && ! $execution->source_incomplete && ! $execution->stop_recovery_pending) {
            $execution->message = null;
        }
        $execution->update(['s3_cleanup_pending' => false]);
    }

    public static function dispatchCacheKey(int $executionId): string
    {
        return "volume-backup-recovery-dispatched:{$executionId}";
    }

    private static function recordSuccess(ScheduledVolumeBackupExecution $execution): void
    {
        $execution->update([
            'recovery_last_attempt_at' => $execution->s3_cleanup_pending && $execution->usesArchiveStreamReceipt()
                ? $execution->recovery_last_attempt_at : null,
            'recovery_error' => null,
            'recovery_needs_attention' => false,
        ]);
    }

    private static function scheduledArchiveOccurrence(ScheduledVolumeBackupExecution $execution): ?ScheduledJobDelivery
    {
        return ScheduledJobDelivery::query()->where('uuid', $execution->uuid)
            ->where('job_type', 'volume-backup')->where('resource_id', $execution->scheduled_volume_backup_id)
            ->whereIn('status', $execution->status === 'success' ? ['claimed', 'failed'] : ['claimed'])
            ->whereNotNull('claim_token')->first();
    }

    private static function finishScheduledArchive(ScheduledVolumeBackupExecution $execution, ScheduledJobDelivery $occurrence): void
    {
        $delivery = app(ScheduledJobDeliveryService::class);
        $backup = $execution->scheduledVolumeBackup;
        if ($execution->status === 'success') {
            $delivery->complete($occurrence->uuid, $occurrence->claim_token);
        } else {
            $delivery->fail($occurrence->uuid, $occurrence->claim_token);
        }

        if ($backup?->team) {
            $notification = $execution->status === 'success'
                ? new BackupSuccess($backup, $execution->message, $execution->s3_uploaded !== true)
                : new BackupFailed($backup, $execution->message ?? 'No uploaded archive could be confirmed.');
            $execution->getConnection()->afterCommit(fn () => $backup->team->notify($notification));
        }
    }

    private static function recordFailure(ScheduledVolumeBackupExecution $execution, string $category): void
    {
        $needsAttention = $category !== self::CATEGORY_SERVER_UNREACHABLE;
        $enteredNeedsAttention = false;

        $recorded = $execution->getConnection()->transaction(function () use ($execution, $category, $needsAttention, &$enteredNeedsAttention): ?ScheduledVolumeBackupExecution {
            $current = ScheduledVolumeBackupExecution::query()->whereKey($execution->id)->lockForUpdate()->first();
            if (! $current) {
                return null;
            }

            $enteredNeedsAttention = $needsAttention && ! $current->recovery_needs_attention;
            $current->update([
                // Streamed archive reconciliation uses this time for the first check after an unacknowledged upload.
                'recovery_last_attempt_at' => $current->s3_cleanup_pending && $current->usesArchiveStreamReceipt()
                    ? $current->recovery_last_attempt_at : now(),
                'recovery_error' => $category,
                'recovery_needs_attention' => $needsAttention,
            ]);

            return $current;
        });

        if (! $recorded) {
            return;
        }

        $execution->setRawAttributes($recorded->getAttributes(), true);

        Log::channel('scheduled-errors')->warning('Volume backup recovery failed', [
            'execution_id' => $recorded->id,
            'execution_uuid' => $recorded->uuid,
            'category' => $category,
            'needs_attention' => $recorded->recovery_needs_attention,
        ]);

        if ($enteredNeedsAttention) {
            self::notifyTeam($recorded);
        }
    }

    private static function notifyTeam(ScheduledVolumeBackupExecution $execution): void
    {
        try {
            $execution->loadMissing('scheduledVolumeBackup.team');
            $execution->scheduledVolumeBackup?->team?->notify(new RecoveryFailed($execution));
        } catch (Throwable $exception) {
            Log::channel('scheduled-errors')->error('Failed to send volume backup recovery notification', [
                'execution_id' => $execution->id,
                'error' => $exception->getMessage(),
            ]);
        }
    }

    private static function categorizeS3Failure(Throwable $exception): string
    {
        for ($current = $exception; $current; $current = $current->getPrevious()) {
            if ($current instanceof S3Exception) {
                return match ($current->getAwsErrorCode()) {
                    'InvalidAccessKeyId', 'SignatureDoesNotMatch', 'AccessDenied' => self::CATEGORY_S3_AUTH,
                    'NoSuchBucket' => self::CATEGORY_S3_BUCKET,
                    default => self::CATEGORY_UNKNOWN,
                };
            }
        }

        return self::categorizeContainerFailure($exception) === self::CATEGORY_SERVER_UNREACHABLE
            ? self::CATEGORY_SERVER_UNREACHABLE : self::CATEGORY_UNKNOWN;
    }

    private static function categorizeContainerFailure(Throwable $exception): string
    {
        if ($exception->getCode() === 255) {
            return self::CATEGORY_SERVER_UNREACHABLE;
        }

        $message = strtolower($exception->getMessage());
        foreach (self::UNREACHABLE_PATTERNS as $pattern) {
            if (str_contains($message, $pattern)) {
                return self::CATEGORY_SERVER_UNREACHABLE;
            }
        }

        return $exception instanceof RuntimeException ? self::CATEGORY_REMOTE_COMMAND : self::CATEGORY_UNKNOWN;
    }

    private static function recoverContainers(ScheduledVolumeBackupExecution $execution, bool $settleScheduledArchive): void
    {
        $server = $execution->scheduledVolumeBackup?->server();

        if (! $server) {
            self::skipRecovery(
                $execution,
                ['stop_container_ids' => null, 'stop_recovery_pending' => false],
                self::SKIPPED_CONTAINERS_WARNING,
                $settleScheduledArchive,
            );

            return;
        }

        $stateFile = self::stateFile($execution);
        $output = instant_remote_process(
            ['cat '.escapeshellarg($stateFile).' 2>/dev/null || true'],
            $server,
            disableMultiplexing: true,
        );
        $containers = collect(preg_split('/\s+/', trim((string) $output)))
            ->filter(fn (string $container): bool => preg_match('/^[a-f0-9]{6,64}$/i', $container) === 1)
            ->values()
            ->all();
        $execution->update(['stop_container_ids' => $containers]);

        $remainingFile = $stateFile.'.remaining';
        // A container that no longer exists (for example after a redeploy) has nothing to restart; only
        // other inspect or start failures keep the container for another recovery attempt.
        $script = 'status=0; : > '.escapeshellarg($remainingFile).'; '
            .'if [ -f '.escapeshellarg($stateFile).' ]; then while IFS= read -r container; do '
            .'[ -z "$container" ] && continue; running=$(docker inspect --format \'{{.State.Running}}\' "$container" 2>&1) '
            .'|| { case "$running" in *"o such object"*|*"o such container"*) continue ;; esac; '
            .'echo "$container" >> '.escapeshellarg($remainingFile).'; status=1; continue; }; '
            .'if [ "$running" != true ] && ! docker start "$container" >/dev/null; then echo "$container" >> '
            .escapeshellarg($remainingFile).'; status=1; fi; done < '.escapeshellarg($stateFile).'; fi; '
            .'if [ -s '.escapeshellarg($remainingFile).' ]; then mv '.escapeshellarg($remainingFile).' '.escapeshellarg($stateFile)
            .'; else rm -f '.escapeshellarg($stateFile).' '.escapeshellarg($remainingFile).'; fi; exit $status';

        instant_remote_process(['sh -c '.escapeshellarg($script)], $server, disableMultiplexing: true);
        self::finishRecoveryStep($execution, [
            'stop_container_ids' => null,
            'stop_recovery_pending' => false,
        ], $settleScheduledArchive);
    }

    /**
     * Deletes the partial upload from every destination whose copy did not finish uploading. Every destination is
     * tried; the first failure is rethrown afterwards and keeps the cleanup pending.
     */
    public static function cleanupS3Upload(ScheduledVolumeBackupExecution $execution, bool $settleScheduledArchive = false): void
    {
        $replicas = $execution->s3Replicas()
            ->with('s3')
            ->where('s3_storage_deleted', false)
            ->where(fn ($query) => $query->whereNull('s3_uploaded')->orWhere('s3_uploaded', false))
            ->get();

        if ($execution->usesArchiveStreamReceipt()) {
            self::recoverStreamedArchive($execution, $replicas, $settleScheduledArchive);

            return;
        }

        if ($replicas->isEmpty()) {
            $execution->refreshS3Summary();
            if ($execution->s3_uploaded === true) {
                $execution->update(['s3_cleanup_pending' => self::stagedRemovalPending($execution)]);

                return;
            }
        }
        if ($replicas->isEmpty() || blank($execution->filename)) {
            self::skipRecovery(
                $execution,
                ['s3_cleanup_pending' => false],
                'S3 upload cleanup was skipped because the S3 storage or backup filename no longer exists.',
            );

            return;
        }

        $staged = $execution->archive_streamed === false && $execution->size > 0;
        $server = $execution->scheduledVolumeBackup?->server();
        if ($staged && $server && $replicas->whereNotNull('object_path')->isNotEmpty()) {
            $name = 'volume-upload-'.$execution->uuid;
            $stop = 'running=$(docker ps -aq --filter '.escapeshellarg('name=^/'.$name.'$').') || exit 1; '
                .'[ -z "$running" ] || docker rm -f '.escapeshellarg($name).' >/dev/null';
            instant_remote_process(['sh -c '.escapeshellarg($stop)], $server, timeout: 15, disableMultiplexing: true, maxAttempts: 1);
        }

        $failure = null;
        foreach ($replicas as $replica) {
            try {
                $path = $execution->archivePathForDeletion($replica);
                // Native single-destination streaming records its size after the object has committed.
                if ($staged && $replica->s3 && $path !== null && ($replica->object_path !== null || $execution->local_storage_deleted)) {
                    $size = $replica->s3->backupObjectSize($path);
                    if ($size === $execution->size) {
                        $replica->update(['s3_uploaded' => true, 'message' => null]);

                        continue;
                    }
                    if ($size === null) {
                        $path = null;
                    }
                }
                if ($replica->s3 && $path !== null) {
                    deleteBackupsS3($path, $replica->s3);
                }
                $replica->update(['s3_uploaded' => false, 's3_storage_deleted' => true]);
            } catch (Throwable $exception) {
                $failure ??= $exception;
            }
        }

        $execution->refreshS3Summary();

        if ($failure) {
            throw $failure;
        }

        $execution->update(['s3_cleanup_pending' => self::stagedRemovalPending($execution)]);
    }

    private static function recoverStreamedArchive(ScheduledVolumeBackupExecution $execution, Collection $replicas, bool $settleScheduledArchive): void
    {
        $server = $execution->scheduledVolumeBackup?->server();
        if (! $server) {
            throw new RuntimeException('The server holding the archive stream receipt is unavailable.');
        }

        $state = self::streamStateDirectory($execution).'/result';
        $container = escapeshellarg('volume-backup-'.$execution->uuid);
        $script = 'running=$(docker ps -aq --filter '.escapeshellarg('name=^/volume-backup-'.$execution->uuid.'$').') || exit 1; '
            .'[ -z "$running" ] || docker rm -f '.$container.' >/dev/null || exit 1; '
            .'if [ -f '.escapeshellarg($state).' ]; then cat '.escapeshellarg($state).'; fi; '
            .'printf "checked_at=%s\n" "$(date +%s)"';
        $output = instant_remote_process(['sh -c '.escapeshellarg($script)], $server, timeout: 15, disableMultiplexing: true, maxAttempts: 1);
        $results = BackupArchiveStream::results((string) $output);
        if ($execution->archive_period !== null && self::archiveSourceIncomplete($execution, $server)) {
            $execution->update(['source_incomplete' => true]);
        }
        $size = $results['size'] ?? $execution->size;
        $deferred = false;
        $commitAge = null;
        if (isset($results['captured_at'], $results['checked_at'])) {
            $commitAge = $results['checked_at'] - $results['captured_at'];
        } elseif ($size > 0 && $replicas->isNotEmpty()) {
            // Without a helper receipt, allow time after the first check, including for a long copy.
            if ($execution->recovery_last_attempt_at === null) {
                $execution->update(['recovery_last_attempt_at' => now()]);
            }
            $commitAge = now()->timestamp - $execution->recovery_last_attempt_at->timestamp;
        }
        // A stopped uploader can lose the response to a commit that S3 is still making visible.
        $canStillCommit = $commitAge !== null && $commitAge < self::STREAM_COMMIT_GRACE_SECONDS;
        $failure = null;

        foreach ($replicas as $replica) {
            try {
                $present = $size > 0 && $replica->s3 && $replica->object_path;
                $uploaded = $present && (($results[$replica->s3_storage_id] ?? null) === $size);
                if ($present && ! $uploaded) {
                    $storedSize = $replica->s3->backupObjectSize($replica->object_path);
                    if ($storedSize !== null && $storedSize !== $size) {
                        throw new RuntimeException('The S3 archive size does not match the capture receipt.');
                    }
                    $uploaded = $storedSize === $size;
                    if (! $uploaded && $canStillCommit) {
                        $deferred = true;

                        continue;
                    }
                }
                $replica->update(['s3_uploaded' => $uploaded, 's3_storage_deleted' => ! $uploaded, 'message' => $uploaded ? null : $replica->message]);
            } catch (Throwable $exception) {
                $failure ??= $exception;
            }
        }

        $execution->refreshS3Summary();
        if ($execution->hasLiveS3Copies()) {
            $execution->update([
                'status' => 'success',
                'size' => $size ?: $execution->size,
                'finished_at' => $execution->finished_at ?? now(),
            ]);
        } elseif ($failure === null && ! $deferred) {
            $execution->update(['status' => 'failed', 'finished_at' => $execution->finished_at ?? now()]);
        }

        if ($failure) {
            throw $failure;
        }

        if ($deferred) {
            return;
        }

        self::finishRecoveryStep($execution, ['s3_cleanup_pending' => false], $settleScheduledArchive);
        self::clearStreamState($execution, $server);
    }

    public static function streamStateDirectory(ScheduledVolumeBackupExecution $execution): string
    {
        return backup_dir().'/.streams/'.$execution->uuid;
    }

    public static function archiveSourceIncomplete(ScheduledVolumeBackupExecution $execution, Server $server): bool
    {
        $path = escapeshellarg(self::streamStateDirectory($execution).'/incomplete');
        $script = 'if [ -f '.$path.' ]; then echo incomplete; else echo complete; fi';

        return instant_remote_process(['sh -c '.escapeshellarg($script)], $server, timeout: 10, disableMultiplexing: true, maxAttempts: 1) === 'incomplete';
    }

    /** @param  ScheduledVolumeBackupExecution|Collection<int, ScheduledVolumeBackupExecution>  $execution */
    public static function clearStreamState(ScheduledVolumeBackupExecution|Collection $execution, Server $server, bool $removeBase = false, bool $throwError = false): void
    {
        $archives = $execution instanceof ScheduledVolumeBackupExecution ? [$execution] : $execution;
        $commands = [];
        foreach ($archives as $archive) {
            $directory = self::streamStateDirectory($archive);
            $files = [$directory.'/result', $directory.'/result.pending', $directory.'/incomplete'];
            if ($removeBase || $archive->archive_base_id || $archive->source_incomplete || $archive->status === 'failed') {
                $files[] = $directory.'/archive.snar';
            }
            $commands[] = 'rm -f '.implode(' ', array_map(escapeshellarg(...), $files));
            $commands[] = 'rmdir '.escapeshellarg($directory).' 2>/dev/null || true';
        }
        if ($commands !== []) {
            $script = "set -e\n".implode("\n", $commands);
            instant_remote_process(['sh -c '.escapeshellarg($script)], $server, $throwError, timeout: 10, disableMultiplexing: true, maxAttempts: 1);
        }
    }

    /**
     * Clears a pending recovery that cannot succeed, so it does not retry forever and block new backups.
     *
     * @param  array<string, mixed>  $attributes
     */
    private static function skipRecovery(ScheduledVolumeBackupExecution $execution, array $attributes, string $reason, bool $settleScheduledArchive = false): void
    {
        Log::channel('scheduled-errors')->warning($reason, ['execution_id' => $execution->id]);

        self::finishRecoveryStep($execution, [
            ...$attributes,
            'message' => trim(($execution->message ?? '').' '.$reason),
        ], $settleScheduledArchive);
    }

    public static function stateFile(ScheduledVolumeBackupExecution $execution): string
    {
        return '/tmp/coolify-volume-backup-'.$execution->uuid.'.stopped';
    }
}

<?php

namespace App\Actions\Shared;

use App\Jobs\VolumeBackupRecoveryJob;
use App\Models\S3Storage;
use App\Models\ScheduledVolumeBackup;
use App\Models\ScheduledVolumeBackupExecution;
use App\Models\Server;
use Illuminate\Support\Collection;
use Throwable;

final class VolumeArchiveBaseline
{
    public static function period(ScheduledVolumeBackup $backup, Server $server): string
    {
        $timezone = $server->settings?->server_timezone ?? config('app.timezone');
        $started = now(validate_timezone($timezone) ? $timezone : config('app.timezone'));

        return match ($backup->full_backup_frequency) {
            'weekly' => 'weekly-'.$started->format('o-\\WW'),
            'monthly' => 'monthly-'.$started->format('Y-m'),
            default => 'continuous',
        };
    }

    /** @param Collection<int, S3Storage> $destinations
     * @return array{?ScheduledVolumeBackupExecution, Collection<int, S3Storage>}
     */
    public static function select(ScheduledVolumeBackup $backup, Server $server, string $period, Collection $destinations): array
    {
        $base = $backup->executions()
            ->where('archive_period', $period)
            ->whereNull('archive_base_id')
            ->where('status', 'success')
            ->where('source_incomplete', false)
            ->with('s3Replicas.s3')
            ->orderByDesc('id')
            ->first();

        // When destinations are added, the next full serves the changed set.
        if (! $base || $destinations->pluck('id')->diff($base->s3Replicas->pluck('s3_storage_id'))->isNotEmpty()) {
            return [null, $destinations];
        }

        $local = ! $backup->disable_local_backup && ! $base->local_storage_deleted;
        $script = 'test -s '.escapeshellarg(self::file($base)).' || exit 1; ';
        if ($local) {
            $script .= 'size=$(stat -c %s -- '.escapeshellarg($base->filename).') && [ "$size" = '.escapeshellarg((string) $base->size).' ]'
                .' && echo local || echo missing';
        } else {
            $script .= 'echo remote';
        }
        $state = instant_remote_process(['sh -c '.escapeshellarg($script)], $server, throwError: false, timeout: 10, disableMultiplexing: true, maxAttempts: 1);
        if (! in_array($state, ['local', 'remote', 'missing'], true)) {
            return [null, $destinations];
        }

        // If a local copy was requested, it must have its own full archive.
        if (! $backup->disable_local_backup && $state !== 'local') {
            return [null, $destinations];
        }

        $available = $destinations->filter(fn (S3Storage $storage): bool => self::storedAt($base, $storage));

        return $state === 'local' || $available->isNotEmpty() ? [$base, $available] : [null, $destinations];
    }

    public static function storedAt(ScheduledVolumeBackupExecution $base, S3Storage $storage): bool
    {
        $copy = $base->s3Replicas->where('s3_uploaded', true)->where('s3_storage_deleted', false)
            ->firstWhere('s3_storage_id', $storage->id);
        if (! $copy || ! $copy->s3) {
            return false;
        }

        try {
            return $storage->backupObjectSize($copy->object_path ?? $base->filename) === $base->size;
        } catch (Throwable) {
            return false;
        }
    }

    public static function file(ScheduledVolumeBackupExecution $execution): string
    {
        return VolumeBackupRecoveryJob::streamStateDirectory($execution).'/archive.snar';
    }
}

<?php

namespace App\Models;

use App\Traits\HasS3Replicas;
use App\Traits\RecordsWorkerHost;
use Illuminate\Database\Eloquent\Builder;
use Illuminate\Database\Eloquent\Relations\BelongsTo;
use Illuminate\Database\Eloquent\Relations\HasMany;
use Illuminate\Support\Collection;

class ScheduledVolumeBackupExecution extends BaseModel
{
    use HasS3Replicas {
        isDownloadable as private isArchiveDownloadable;
    }
    use RecordsWorkerHost;

    protected $fillable = [
        'uuid',
        'scheduled_volume_backup_id',
        'backup_mode',
        'archive_period',
        'archive_streamed',
        'archive_base_id',
        'snapshot_id',
        'source_incomplete',
        'local_repository',
        'local_prune_pending',
        'repository_path',
        's3_storage_id',
        'status',
        'message',
        'size',
        'filename',
        'stop_container_ids',
        'stop_recovery_pending',
        's3_cleanup_pending',
        'finished_at',
        'local_storage_deleted',
        's3_storage_deleted',
        's3_uploaded',
        'recovery_last_attempt_at',
        'recovery_error',
        'recovery_needs_attention',
    ];

    protected function casts(): array
    {
        return [
            'source_incomplete' => 'boolean',
            'archive_streamed' => 'boolean',
            'local_repository' => 'boolean',
            'local_prune_pending' => 'boolean',
            'archive_base_id' => 'integer',
            'size' => 'integer',
            'finished_at' => 'datetime',
            'stop_container_ids' => 'array',
            'stop_recovery_pending' => 'boolean',
            's3_cleanup_pending' => 'boolean',
            'local_storage_deleted' => 'boolean',
            's3_storage_deleted' => 'boolean',
            's3_uploaded' => 'boolean',
            'recovery_last_attempt_at' => 'datetime',
            'recovery_needs_attention' => 'boolean',
        ];
    }

    public function usesArchiveStreamReceipt(): bool
    {
        // Before the flag was stored, only streamed archives had a replica-specific object path.
        return $this->archive_streamed ?? $this->s3Replicas()->whereNotNull('object_path')->exists();
    }

    public function archivePathForDeletion(VolumeBackupS3Replica $replica): ?string
    {
        $storage = $replica->s3;
        if ($this->archive_streamed !== null || $replica->object_path !== null || ! $storage) {
            return $replica->object_path ?? $this->filename;
        }

        // Older staged uploads can have several receipts for one object at the same storage location.
        $shared = $this->s3Replicas()->whereKeyNot($replica->id)->whereNull('object_path')
            ->where('s3_uploaded', true)->where('s3_storage_deleted', false)->with('s3')->get()
            ->contains(fn (VolumeBackupS3Replica $other) => $other->s3 && $storage->sharesBackupLocationWith($other->s3));

        return $shared ? null : $this->filename;
    }

    public function archiveBase(): BelongsTo
    {
        return $this->belongsTo(self::class, 'archive_base_id');
    }

    public function archiveDependents(): HasMany
    {
        return $this->hasMany(self::class, 'archive_base_id');
    }

    public function scopeWithoutRetainedDifferentials(Builder $query): Builder
    {
        return $query->whereDoesntHave('archiveDependents', fn (Builder $dependent) => $dependent
            ->where(fn (Builder $copy) => $copy->where('local_storage_deleted', false)
                ->orWhere('status', 'running')
                ->orWhere('s3_cleanup_pending', true)
                ->orWhereHas('s3Replicas', fn (Builder $remote) => $remote
                    ->where('s3_uploaded', true)->where('s3_storage_deleted', false))));
    }

    public function isDownloadable(): bool
    {
        return $this->backup_mode !== ScheduledVolumeBackup::MODE_INCREMENTAL && $this->isArchiveDownloadable();
    }

    public function hasUsablePrimarySnapshot(): bool
    {
        return ! $this->stop_recovery_pending && $this->hasCompletePrimarySnapshot();
    }

    public function hasCompletePrimarySnapshot(): bool
    {
        if ($this->backup_mode !== ScheduledVolumeBackup::MODE_INCREMENTAL || $this->source_incomplete || blank($this->snapshot_id)) {
            return false;
        }
        if ($this->local_repository) {
            return ! $this->local_storage_deleted;
        }

        return $this->s3_storage_id !== null && $this->s3Replicas->contains(fn (VolumeBackupS3Replica $replica): bool => $replica->s3_storage_id === $this->s3_storage_id
            && $replica->snapshot_id === $this->snapshot_id && $replica->s3_uploaded === true && ! $replica->s3_storage_deleted);
    }

    public function statusLabel(): string
    {
        return match (true) {
            $this->status === 'running' => 'In progress',
            $this->source_incomplete => 'Partial source',
            $this->status === 'success' && $this->s3_uploaded === false => $this->backup_mode === ScheduledVolumeBackup::MODE_INCREMENTAL ? 'Delivery warning' : 'S3 warning',
            default => str($this->status)->headline()->toString(),
        };
    }

    public function localSnapshotStatus(): string
    {
        return match (true) {
            $this->local_storage_deleted || blank($this->snapshot_id) => 'Unavailable',
            $this->source_incomplete => 'Partial',
            default => 'Available',
        };
    }

    public function replicaStatus(VolumeBackupS3Replica $replica): string
    {
        return match (true) {
            $replica->s3_storage_deleted => 'Deleted',
            $this->source_incomplete && $replica->s3_storage_id !== null && $replica->s3_storage_id === $this->s3_storage_id => 'Partial',
            $replica->s3_uploaded === true => 'Delivered',
            $replica->s3_uploaded === false => 'Failed',
            $this->status === 'running' => 'Pending',
            default => 'Not uploaded',
        };
    }

    /** @param list<int>|null $currentDestinationIds */
    public function canRetryDelivery(?array $currentDestinationIds = null): bool
    {
        if ($this->backup_mode === ScheduledVolumeBackup::MODE_INCREMENTAL) {
            return in_array($this->status, ['success', 'failed'], true) && $this->hasUsablePrimarySnapshot() && $this->hasPendingDeliveries($currentDestinationIds);
        }

        return $this->status === 'success' && $this->archive_streamed && $this->size > 0
            && ! $this->source_incomplete && ! $this->hasPendingRecovery()
            && $this->storedStreamedArchiveCopies()->isNotEmpty()
            && $this->pendingArchiveDeliveries($currentDestinationIds)->isNotEmpty();
    }

    /** @return Collection<int, VolumeBackupS3Replica> */
    public function storedStreamedArchiveCopies(): Collection
    {
        return $this->s3Replicas->where('s3_uploaded', true)->where('s3_storage_deleted', false)
            ->filter(fn (VolumeBackupS3Replica $replica): bool => filled($replica->object_path)
                && $replica->s3?->supportsVolumeArchiveStreaming());
    }

    public function archiveDeliveryPath(VolumeBackupS3Replica $replica): ?string
    {
        if ($replica->object_path !== null) {
            return $replica->object_path;
        }

        // Older differentials did not store the object key when a destination lacked the full archive.
        if ($this->archive_streamed && $this->archive_base_id && str_ends_with((string) $this->filename, '.tar.gz')) {
            return substr($this->filename, 0, -strlen('.tar.gz')).'-'.$replica->s3_storage_id.'.tar.gz';
        }

        return null;
    }

    /** @param list<int>|null $currentDestinationIds
     * @return Collection<int, VolumeBackupS3Replica>
     */
    public function pendingArchiveDeliveries(?array $currentDestinationIds = null): Collection
    {
        $currentDestinationIds ??= $this->scheduledVolumeBackup?->snapshotDestinationIds() ?? [];

        return $this->s3Replicas->whereInStrict('s3_storage_id', $currentDestinationIds)
            ->filter(fn (VolumeBackupS3Replica $replica): bool => $replica->s3_uploaded !== true
                && $replica->s3?->supportsVolumeArchiveStreaming() && $this->archiveDeliveryPath($replica) !== null);
    }

    /** @param list<int>|null $currentDestinationIds */
    public function hasPendingDeliveries(?array $currentDestinationIds = null): bool
    {
        return $this->pendingDeliveries($currentDestinationIds)->isNotEmpty();
    }

    /** @param list<int>|null $currentDestinationIds */
    public function pendingDeliveries(?array $currentDestinationIds = null): Collection
    {
        $pending = $this->s3Replicas->filter(fn (VolumeBackupS3Replica $replica): bool => $replica->s3_uploaded !== true
            && ! $replica->s3_storage_deleted && $replica->s3_storage_id !== null
            && ($this->local_repository || $replica->s3_storage_id !== $this->s3_storage_id));
        if ($pending->isEmpty()) {
            return $pending;
        }

        $currentDestinationIds ??= $this->scheduledVolumeBackup()->first()?->snapshotDestinationIds() ?? [];

        return $pending->whereInStrict('s3_storage_id', $currentDestinationIds);
    }

    public function hasPendingRecovery(): bool
    {
        return $this->stop_recovery_pending || $this->s3_cleanup_pending;
    }

    public function scheduledVolumeBackup(): BelongsTo
    {
        return $this->belongsTo(ScheduledVolumeBackup::class);
    }

    public function s3(): BelongsTo
    {
        return $this->belongsTo(S3Storage::class, 's3_storage_id');
    }

    public function s3Replicas(): HasMany
    {
        return $this->hasMany(VolumeBackupS3Replica::class, 'execution_id');
    }
}

<?php

namespace App\Models;

use App\Traits\HasS3Replicas;
use App\Traits\RecordsWorkerHost;
use Carbon\CarbonImmutable;
use Illuminate\Database\Eloquent\Relations\BelongsTo;
use Illuminate\Database\Eloquent\Relations\HasMany;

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
        'snapshot_id',
        'source_incomplete',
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

    public function isDownloadable(): bool
    {
        return $this->backup_mode !== ScheduledVolumeBackup::MODE_INCREMENTAL && $this->isArchiveDownloadable();
    }

    public function hasUsablePrimarySnapshot(): bool
    {
        return $this->backup_mode === ScheduledVolumeBackup::MODE_INCREMENTAL
            && ! $this->source_incomplete
            && filled($this->snapshot_id)
            && ! $this->stop_recovery_pending
            && $this->s3Replicas->contains(fn (VolumeBackupS3Replica $replica): bool => $replica->s3_uploaded === true && ! $replica->s3_storage_deleted && $replica->s3_storage_id === $this->s3_storage_id);
    }

    public function canRetryDelivery(): bool
    {
        return $this->status === 'success' && $this->hasUsablePrimarySnapshot()
            && $this->s3Replicas->contains(fn (VolumeBackupS3Replica $replica): bool => $replica->s3_uploaded !== true && ! $replica->s3_storage_deleted && $replica->s3_storage_id !== null && ! $this->replicaPastLifecycle($replica));
    }

    public function replicaPastLifecycle(VolumeBackupS3Replica $replica): bool
    {
        $days = config('constants.coolify.restic_backup_replica_lifetime_days');
        if ($days <= 0 || $replica->s3_storage_id === $this->s3_storage_id
            || ! preg_match('~/(\d{4})-W(\d{2})$~D', (string) $this->repository_path, $week)) {
            return false;
        }

        return CarbonImmutable::now('UTC')->setISODate((int) $week[1], (int) $week[2])
            ->startOfDay()->addDays($days)->isPast();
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

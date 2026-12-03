<?php

namespace App\Models;

use App\Traits\HasS3Destinations;
use Illuminate\Database\Eloquent\Builder;
use Illuminate\Database\Eloquent\Model;
use Illuminate\Database\Eloquent\Relations\BelongsTo;
use Illuminate\Database\Eloquent\Relations\BelongsToMany;
use Illuminate\Database\Eloquent\Relations\HasMany;
use Illuminate\Database\Eloquent\Relations\HasOne;
use Illuminate\Database\Eloquent\Relations\MorphTo;

class ScheduledVolumeBackup extends BaseModel
{
    use HasS3Destinations;

    public const string MODE_FULL = 'full';

    public const string MODE_INCREMENTAL = 'incremental';

    public const array FULL_BACKUP_FREQUENCIES = ['every_run', 'once', 'weekly', 'monthly'];

    public const string MISSING_REMOTE_DESTINATION = 'Select a remote backup destination or explicitly switch to local backups.';

    public const int DEFAULT_TIMEOUT = 36000;

    protected $fillable = [
        'uuid',
        'backupable_type',
        'backup_mode',
        'full_backup_frequency',
        'backupable_id',
        'team_id',
        's3_storage_id',
        'frequency',
        'enabled',
        'save_s3',
        'disable_local_backup',
        'stop_during_backup',
        'retention_amount_locally',
        'retention_days_locally',
        'retention_max_storage_locally',
        'retention_amount_s3',
        'retention_days_s3',
        'retention_max_storage_s3',
        'timeout',
        'missing_backup_notification_days',
    ];

    /** On input the cadence selects the format. Older clients only send backup_mode. */
    public static function formatSettings(array $settings): array
    {
        $period = $settings['full_backup_frequency']
            ?? (($settings['backup_mode'] ?? null) === self::MODE_INCREMENTAL ? 'once' : 'every_run');

        return [
            'backup_mode' => $period === 'every_run' ? self::MODE_FULL : self::MODE_INCREMENTAL,
            'full_backup_frequency' => $period,
        ];
    }

    /** Existing archive schedules can have the database default of "once". */
    public function fullBackupFrequency(): string
    {
        return $this->backup_mode === self::MODE_INCREMENTAL ? $this->full_backup_frequency : 'every_run';
    }

    protected function casts(): array
    {
        return [
            'enabled' => 'boolean',
            'save_s3' => 'boolean',
            'disable_local_backup' => 'boolean',
            'stop_during_backup' => 'boolean',
            'retention_amount_locally' => 'integer',
            'retention_days_locally' => 'integer',
            'retention_max_storage_locally' => 'float',
            'retention_amount_s3' => 'integer',
            'retention_days_s3' => 'integer',
            'retention_max_storage_s3' => 'float',
            'timeout' => 'integer',
            'missing_backup_notification_days' => 'integer',
        ];
    }

    public function scopeForApplication(Builder $query, Application $application): Builder
    {
        $volumeIds = $application->persistentStorages()->pluck('id');
        $directoryIds = $application->fileStorages()
            ->where('is_directory', true)
            ->where('is_host_file', false)
            ->pluck('id');

        return $query->where(function (Builder $query) use ($volumeIds, $directoryIds): void {
            $query->where(function (Builder $query) use ($volumeIds): void {
                $query->where('backupable_type', (new LocalPersistentVolume)->getMorphClass())
                    ->whereIn('backupable_id', $volumeIds);
            })->orWhere(function (Builder $query) use ($directoryIds): void {
                $query->where('backupable_type', (new LocalFileVolume)->getMorphClass())
                    ->whereIn('backupable_id', $directoryIds);
            });
        });
    }

    public function scopeForService(Builder $query, Service $service): Builder
    {
        $resources = $service->applications()->get()->concat($service->databases()->get());
        if ($resources->isEmpty()) {
            return $query->whereRaw('1 = 0');
        }
        $resourceIdsByType = $resources->groupBy(fn (Model $resource): string => $resource->getMorphClass());

        $volumeIds = LocalPersistentVolume::query()
            ->where(function (Builder $query) use ($resourceIdsByType): void {
                foreach ($resourceIdsByType as $type => $resources) {
                    $query->orWhere(fn (Builder $query) => $query
                        ->where('resource_type', $type)
                        ->whereIn('resource_id', $resources->pluck('id')));
                }
            })->pluck('id');
        $directoryIds = LocalFileVolume::query()
            ->where('is_directory', true)
            ->where('is_host_file', false)
            ->where(function (Builder $query) use ($resourceIdsByType): void {
                foreach ($resourceIdsByType as $type => $resources) {
                    $query->orWhere(fn (Builder $query) => $query
                        ->where('resource_type', $type)
                        ->whereIn('resource_id', $resources->pluck('id')));
                }
            })->pluck('id');

        return $query->where(function (Builder $query) use ($volumeIds, $directoryIds): void {
            $query->where(fn (Builder $query) => $query
                ->where('backupable_type', (new LocalPersistentVolume)->getMorphClass())
                ->whereIn('backupable_id', $volumeIds))
                ->orWhere(fn (Builder $query) => $query
                    ->where('backupable_type', (new LocalFileVolume)->getMorphClass())
                    ->whereIn('backupable_id', $directoryIds));
        });
    }

    public function backupable(): MorphTo
    {
        return $this->morphTo();
    }

    public function team(): BelongsTo
    {
        return $this->belongsTo(Team::class);
    }

    public function s3(): BelongsTo
    {
        return $this->belongsTo(S3Storage::class, 's3_storage_id');
    }

    public function s3Storages(): BelongsToMany
    {
        return $this->belongsToMany(S3Storage::class, 'scheduled_volume_backup_s3_storage')->withTimestamps();
    }

    public function isRemoteOnlySnapshot(): bool
    {
        return $this->backup_mode === self::MODE_INCREMENTAL && $this->save_s3 && $this->disable_local_backup;
    }

    public function missingRemoteDestination(): bool
    {
        return $this->isRemoteOnlySnapshot() && $this->s3_storage_id === null && ! $this->s3Storages()->exists();
    }

    /** @return list<int> */
    public function snapshotDestinationIds(): array
    {
        return $this->save_s3 ? $this->selectedS3Storages()->pluck('id')->all() : [];
    }

    public function executions(): HasMany
    {
        return $this->hasMany(ScheduledVolumeBackupExecution::class)->latest();
    }

    public function latestExecution(): HasOne
    {
        return $this->hasOne(ScheduledVolumeBackupExecution::class)->latestOfMany();
    }

    public function server(): ?Server
    {
        $resource = $this->targetResource();

        if ($resource instanceof ServiceApplication || $resource instanceof ServiceDatabase) {
            return $resource->service?->server?->fresh();
        }

        return $resource?->destination?->server?->fresh();
    }

    public function targetResource(): ?Model
    {
        return $this->backupable?->resource;
    }

    /**
     * Link to the resource in the Coolify UI. Built from base_url(), because queued notifications have no request and route() would use APP_URL.
     */
    public function resourceUrl(): ?string
    {
        $resource = $this->targetResource();
        $linkable = $resource instanceof ServiceApplication || $resource instanceof ServiceDatabase ? $resource->service : $resource;
        if (! $linkable || ! method_exists($linkable, 'link') || ! $link = $linkable->link()) {
            return null;
        }

        return rtrim(base_url(), '/').parse_url($link, PHP_URL_PATH);
    }

    public function targetType(): string
    {
        return $this->backupable instanceof LocalFileVolume ? 'Directory' : 'Volume';
    }

    public function targetName(): string
    {
        return match (true) {
            $this->backupable instanceof LocalFileVolume => $this->backupable->fs_path,
            $this->backupable instanceof LocalPersistentVolume => $this->backupable->name,
            default => 'Unknown storage',
        };
    }

    public function resticPassword(): string
    {
        $secret = config('constants.coolify.restic_backup_password');
        if ($secret !== null && $secret !== '') {
            if (! is_string($secret) || strlen($secret) < 32) {
                throw new \RuntimeException('RESTIC_BACKUP_PASSWORD must be at least 32 characters.');
            }

            return hash_hmac('sha256', $this->uuid, $secret);
        }

        $key = config('app.key');
        if (! is_string($key) || strlen($key) < 32 || blank($this->uuid)) {
            throw new \RuntimeException('A valid APP_KEY and backup schedule UUID are required for incremental backups.');
        }

        return hash_hmac('sha256', 'coolify:volume-backup:'.$this->uuid, $key);
    }

    public function sourcePath(): string
    {
        $target = $this->backupable;

        if ($target instanceof LocalPersistentVolume) {
            return filled($target->host_path) ? $target->host_path : $target->name;
        }

        if (! $target instanceof LocalFileVolume || ! $target->is_directory) {
            throw new \RuntimeException('The backup target is not a directory or persistent volume.');
        }

        $path = str($target->fs_path);
        if ($path->startsWith('.')) {
            $resource = $this->targetResource();
            if (! $resource || ! method_exists($resource, 'workdir')) {
                throw new \RuntimeException('The directory backup workdir is unavailable.');
            }

            return $resource->workdir().$path->after('.')->toString();
        }

        return $path->toString();
    }
}

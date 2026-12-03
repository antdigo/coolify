@php
    $incremental = $backupMode === \App\Models\ScheduledVolumeBackup::MODE_INCREMENTAL;
    $weekly = $incremental && config('constants.coolify.restic_backup_weekly');
    $description = match (true) {
        $weekly => 'Primary S3 keeps this week and four completed ISO weeks. Replica retention is managed by the storage provider.',
        $incremental => 'Keep snapshots by count or age. Use 0 for no limit on that setting.',
        default => 'The first reached limit removes the oldest archive. Use 0 for unlimited retention.',
    };
@endphp
<x-application.settings-section title="Retention"
    :description="$description">
    @unless ($incremental)
        <div>
            <h3 class="mb-3 text-sm font-semibold text-black dark:text-fg">Local backups</h3>
            <div class="grid gap-4 sm:grid-cols-2 lg:grid-cols-3">
                <x-forms.input label="Backups to keep" id="retentionAmountLocally" type="number"
                    min="0" canGate="manageBackups" :canResource="$resource"
                    helper="Maximum number of recent local backups." required />
                <x-forms.input label="Days to keep" id="retentionDaysLocally" type="number"
                    min="0" canGate="manageBackups" :canResource="$resource"
                    helper="Remove local backups older than this many days." required />
                <x-forms.input label="Maximum storage (GB)" id="retentionMaxStorageLocally" type="number"
                    min="0" step="any" canGate="manageBackups" :canResource="$resource"
                    helper="Remove the oldest local backups after this total size is reached." required />
            </div>
        </div>
    @endunless

    @unless ($weekly)
    <div @class(['mt-6 border-t border-neutral-200 pt-6 dark:border-white/[0.06]' => ! $incremental])>
        <h3 class="mb-3 text-sm font-semibold text-black dark:text-fg">S3 backups</h3>
        <div @class(['grid gap-4 sm:grid-cols-2', 'lg:grid-cols-3' => ! $incremental])>
            <x-forms.input label="Backups to keep" id="retentionAmountS3" type="number" min="0"
                canGate="manageBackups" :canResource="$resource" helper="Maximum number of recent S3 backups." required />
            <x-forms.input label="Days to keep" id="retentionDaysS3" type="number" min="0"
                canGate="manageBackups" :canResource="$resource"
                helper="Remove S3 backups older than this many days." required />
            @unless ($incremental)
                <x-forms.input label="Maximum storage (GB)" id="retentionMaxStorageS3" type="number"
                    min="0" step="any" canGate="manageBackups" :canResource="$resource"
                    helper="Remove the oldest S3 backups after this total size is reached." required />
            @endunless
        </div>
    </div>
    @endunless
</x-application.settings-section>

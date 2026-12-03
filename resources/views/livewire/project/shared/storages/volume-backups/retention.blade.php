@php($incremental = $fullBackupFrequency !== 'every_run')
<x-application.settings-section title="Retention"
    :description="$incremental ? 'Keep snapshots by count or age at each destination. Use 0 for no limit. Storage size limits apply only to full archives.' : 'The first reached limit removes the oldest archive. Use 0 for unlimited retention.'">
    <div>
        <h3 class="mb-3 text-sm font-semibold text-black dark:text-fg">Local backups</h3>
        <div @class(['grid gap-4 sm:grid-cols-2', 'lg:grid-cols-3' => ! $incremental])>
            <x-forms.input label="Backups to keep" id="retentionAmountLocally" type="number"
                min="0" canGate="manageBackups" :canResource="$resource"
                helper="Maximum number of recent local backups." required />
            <x-forms.input label="Days to keep" id="retentionDaysLocally" type="number"
                min="0" canGate="manageBackups" :canResource="$resource"
                helper="Remove local backups older than this many days." required />
            @unless ($incremental)
                <x-forms.input label="Maximum storage (GB)" id="retentionMaxStorageLocally" type="number"
                    min="0" step="any" canGate="manageBackups" :canResource="$resource"
                    helper="Remove the oldest local backups after this total size is reached." required />
            @endunless
        </div>
    </div>

    <div class="mt-6 border-t border-neutral-200 pt-6 dark:border-white/[0.06]">
        <h3 class="mb-3 text-sm font-semibold text-black dark:text-fg">{{ $incremental ? 'Remote backups' : 'S3 backups' }}</h3>
        <div @class(['grid gap-4 sm:grid-cols-2', 'lg:grid-cols-3' => ! $incremental])>
            <x-forms.input label="Backups to keep" id="retentionAmountS3" type="number" min="0"
                canGate="manageBackups" :canResource="$resource" helper="Maximum number of recent remote backups." required />
            <x-forms.input label="Days to keep" id="retentionDaysS3" type="number" min="0"
                canGate="manageBackups" :canResource="$resource"
                helper="Remove remote backups older than this many days." required />
            @unless ($incremental)
                <x-forms.input label="Maximum storage (GB)" id="retentionMaxStorageS3" type="number"
                    min="0" step="any" canGate="manageBackups" :canResource="$resource"
                    helper="Remove the oldest S3 backups after this total size is reached." required />
            @endunless
        </div>
    </div>
</x-application.settings-section>

<form wire:submit="save" class="application-settings-form flex flex-col gap-6">
    <x-unsaved-bar action="save" />

    <x-application.settings-section title="Backup schedule"
        description="Choose what kind of backup to run, when it runs, and its maximum runtime.">
        <x-slot:actions>
            {{-- Below xl the header bar is hidden, so keep the buttons here. --}}
            <div @class(['flex items-center gap-2', 'xl:hidden' => $actionsInHeader && $backup])>
                @if (!$enabled)
                    <x-forms.button type="button" wire:click="toggleEnabled" wire:loading.attr="disabled"
                        wire:target="toggleEnabled" isHighlighted>Enable backup</x-forms.button>
                @else
                    <x-forms.button type="button" wire:click="toggleEnabled" wire:loading.attr="disabled"
                        wire:target="toggleEnabled">Disable backup</x-forms.button>
                @endif
                <x-forms.button type="button" wire:click="backupNow">Back up now</x-forms.button>
            </div>
        </x-slot:actions>

        <div class="mb-4 flex items-center justify-between gap-3 rounded-lg bg-neutral-50 px-3 py-2.5 ring-1 ring-neutral-200 dark:bg-white/[0.05] dark:ring-white/[0.07]">
            <span class="text-[12px] text-neutral-500 dark:text-fg-dim">
                {{ $backup?->targetType() ?? ($storage instanceof \App\Models\LocalFileVolume ? 'Directory' : 'Volume') }}
            </span>
            <span class="truncate text-[12px] font-medium text-neutral-900 dark:text-fg">
                {{ $backup?->targetName() ?? ($storage instanceof \App\Models\LocalFileVolume ? $storage->fs_path : $storage->name) }}
            </span>
        </div>

        <x-callout type="warning" title="File-level consistency">
            Backups made while the application writes to this storage can be inconsistent. Stopping containers
            improves consistency and briefly interrupts the application.
            @if ($fullBackupFrequency === 'every_run')
                <div class="mt-3">
                    <x-forms.checkbox id="keepContainersRunning" label="Keep containers running" live
                        :checked="$keepContainersRunning" canGate="manageBackups" :canResource="$resource" />
                </div>
            @else
                <p class="mt-2">Differential backup schedules keep containers running.</p>
            @endif
        </x-callout>

        <div class="mt-4 max-w-md">
            <x-forms.listbox id="fullBackupFrequency" label="Full backup frequency" live onChange="instantSave"
                canGate="manageBackups" :canResource="$resource"
                helper="Every run creates a full archive. For weekly, monthly or one-time full backups, runs between full backups save files changed since the full archive."
                :options="[
                    ['value' => 'every_run', 'label' => 'Every run'],
                    ['value' => 'weekly', 'label' => 'Weekly'],
                    ['value' => 'monthly', 'label' => 'Monthly'],
                    ['value' => 'once', 'label' => 'Once'],
                ]" />
        </div>

        <div class="mt-4 grid gap-4 lg:grid-cols-2">
            <x-forms.input id="frequency" label="Backup frequency" required
                helper="Use every_minute, hourly, daily, weekly, monthly, yearly, or a cron expression." />
            <x-forms.input id="timezone" label="Timezone" disabled
                helper="Uses the backup server timezone, or the instance timezone when none is configured." required />
            <x-forms.input id="timeout" type="number" min="60" max="36000" label="Timeout"
                helper="Maximum backup runtime in seconds." required />
            <x-forms.input label="Missing backup alert after" id="missingBackupNotificationDays" type="number"
                min="0" max="365" suffix="days"
                helper="Notify through backup failure channels after this many days without an execution. Use 0 to disable." required />
        </div>
    </x-application.settings-section>

    @include('livewire.project.shared.storages.volume-backups.s3')
    @include('livewire.project.shared.storages.volume-backups.retention')
</form>

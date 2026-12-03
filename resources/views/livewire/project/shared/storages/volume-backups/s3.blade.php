@php
    $incremental = $backupMode === \App\Models\ScheduledVolumeBackup::MODE_INCREMENTAL;
    $destinations = $incremental ? $availableS3Storages->filter(fn ($storage) => $storage->supportsIncrementalVolumeBackup()) : $availableS3Storages;
@endphp

@if ($destinations->isEmpty())
    <x-application.settings-section title="S3 storage"
        description="Choose where volume backups are stored." flush>
        <x-empty :title="$incremental ? 'No compatible S3 storage' : 'No validated S3 storage'"
            :description="$incremental ? 'Add an S3 destination to use incremental backups.' : 'Add and validate an S3 storage destination before enabling remote backups.'"
            icon-name="storages">
            <x-slot:contents>
                <a class="button" {{ wireNavigate() }} href="{{ route('storage.index') }}">Open S3 storage</a>
            </x-slot:contents>
        </x-empty>
    </x-application.settings-section>
@else
    <x-application.settings-section title="S3 storage"
        :description="$incremental ? 'Incremental snapshots verify access inside the repository prefix at run time.' : 'Choose where remote copies are stored and whether local archives are retained.'">
        <x-slot:actions>
            @if (! $saveToS3)
                <x-forms.button type="button" wire:click="toggleS3" wire:loading.attr="disabled"
                    wire:target="toggleS3" isHighlighted canGate="manageBackups" :canResource="$resource">
                    Enable S3
                </x-forms.button>
            @elseif (! $incremental)
                <x-forms.button type="button" wire:click="toggleS3" wire:loading.attr="disabled"
                    wire:target="toggleS3" canGate="manageBackups" :canResource="$resource">
                    Disable S3
                </x-forms.button>
            @endif
        </x-slot:actions>
        @error('saveToS3')
            <p class="mb-3 text-xs text-red-500" role="alert">{{ $message }}</p>
        @enderror
        <div @class(['grid gap-4', 'sm:grid-cols-2' => ! $incremental])>
            <x-forms.listbox canGate="manageBackups" :canResource="$resource" id="s3StorageIds" label="S3 storages" multiple live portal
                helper="Each backup is copied to every selected storage. The first is the primary destination."
                placeholder="Select S3 storages"
                :options="$destinations->map(fn ($storage) => [
                    'value' => $storage->id,
                    'label' => $storage->name.($storage->is_usable ? '' : ($incremental ? ' (prefix checked at run time)' : ' (unavailable)')),
                ])->values()->all()" />
            @unless ($incremental)
                <x-forms.listbox canGate="manageBackups" :canResource="$resource" id="disableLocalBackup" label="Local copy"
                    :disabled="! $saveToS3 || ! auth()->user()?->can('manageBackups', $resource)" :options="[
                        ['value' => false, 'label' => 'Keep local backup'],
                        ['value' => true, 'label' => 'Delete after S3 upload'],
                    ]" />
            @endunless
        </div>
    </x-application.settings-section>
@endif

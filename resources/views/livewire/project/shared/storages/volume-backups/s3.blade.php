@php
    $incremental = $fullBackupFrequency !== 'every_run';
    $destinations = $incremental ? $availableS3Storages->filter(fn ($storage) => $storage->supportsIncrementalVolumeBackup()) : $availableS3Storages;
@endphp

@if ($destinations->isEmpty() && ! $saveToS3)
    <x-application.settings-section :title="$incremental ? 'Remote storage' : 'S3 storage'"
        description="Choose where volume backups are stored." flush>
        <x-empty :title="$incremental ? 'No compatible remote storage' : 'No validated S3 storage'"
            :description="$incremental ? 'Backups are stored locally. Add a remote destination to keep a copy elsewhere.' : 'Add and validate an S3 storage destination before enabling remote backups.'"
            icon-name="storages">
            <x-slot:contents>
                <a class="button" {{ wireNavigate() }} href="{{ route('storage.index') }}">{{ $incremental ? 'Open backup storages' : 'Open S3 storage' }}</a>
            </x-slot:contents>
        </x-empty>
    </x-application.settings-section>
@else
    <x-application.settings-section :title="$incremental ? 'Remote storage' : 'S3 storage'"
        :description="$incremental ? 'Choose where to store snapshots and whether to keep a local copy.' : 'Choose where remote copies are stored and whether local archives are retained.'">
        <x-slot:actions>
            @if (! $saveToS3)
                <x-forms.button type="button" wire:click="toggleS3" wire:loading.attr="disabled"
                    wire:target="toggleS3" isHighlighted canGate="manageBackups" :canResource="$resource">
                    {{ $incremental ? 'Enable remote backups' : 'Enable S3' }}
                </x-forms.button>
            @else
                <x-forms.button type="button" wire:click="toggleS3" wire:loading.attr="disabled"
                    wire:target="toggleS3" canGate="manageBackups" :canResource="$resource">
                    {{ $incremental ? 'Disable remote backups' : 'Disable S3' }}
                </x-forms.button>
            @endif
        </x-slot:actions>
        @error('saveToS3')
            <p class="mb-3 text-xs text-red-500" role="alert">{{ $message }}</p>
        @enderror
        <div class="grid gap-4 sm:grid-cols-2">
            <x-forms.listbox canGate="manageBackups" :canResource="$resource" id="s3StorageIds" :label="$incremental ? 'Remote storages' : 'S3 storages'" multiple live portal
                helper="Each backup is sent to every selected storage."
                placeholder="Select storages"
                :options="$destinations->map(fn ($storage) => [
                    'value' => $storage->id,
                    'label' => $storage->name.($storage->is_usable ? '' : ($incremental ? ' (prefix checked at run time)' : ' (unavailable)')),
                ])->values()->all()" />
            <x-forms.listbox canGate="manageBackups" :canResource="$resource" id="disableLocalBackup" label="Local copy"
                :disabled="! $saveToS3 || ! auth()->user()?->can('manageBackups', $resource)" :options="[
                    ['value' => false, 'label' => 'Keep local backup'],
                    ['value' => true, 'label' => $incremental ? 'Stream to remote storage' : 'Delete after S3 upload'],
                ]" />
        </div>
    </x-application.settings-section>
@endif

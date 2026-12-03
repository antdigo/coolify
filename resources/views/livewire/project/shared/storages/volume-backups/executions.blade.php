@if ($backup)
    @php
        $executionCount = method_exists($executions, 'total') ? $executions->total() : $executions->count();
        $currentPage = method_exists($executions, 'currentPage') ? $executions->currentPage() : 1;
        $lastPage = method_exists($executions, 'lastPage') ? $executions->lastPage() : 1;
        $server = $backup->server();
    @endphp

    <div wire:poll.5000ms="$refresh">
        <x-application.settings-section title="Executions"
            description="Review backup runs and availability at each destination." flush>
            @if ($executionCount > 0)
                <x-slot:actions>
                    <x-forms.button wire:click="cleanupFailed">Cleanup failed</x-forms.button>
                    <x-modal-confirmation title="Cleanup Deleted Backup Entries?" isErrorButton
                        submitAction="cleanupDeleted()"
                        :actions="['This permanently deletes backup execution entries whose local and S3 files have already been deleted.', 'This only removes database entries, not backup files.']"
                        confirmationText="cleanup deleted backups"
                        confirmationLabel="Please confirm by typing 'cleanup deleted backups' below"
                        shortConfirmationLabel="Confirmation">
                        <x-slot:trigger>
                            <x-forms.button isError>Cleanup deleted</x-forms.button>
                        </x-slot:trigger>
                    </x-modal-confirmation>
                </x-slot:actions>
            @endif

            @if ($executionCount > 0)
                <div class="data-table w-full overflow-x-auto">
                    <div
                        class="data-table-header volume-backup-executions-grid border-b border-neutral-200 bg-neutral-50 dark:border-white/[0.08] dark:bg-white/[0.05]">
                        <span>Status</span>
                        <span>Backup</span>
                        <span>Time</span>
                        <span>Size</span>
                        <span>Availability</span>
                        <span class="text-right">Actions</span>
                    </div>

                    @foreach ($executions as $execution)
                        @php
                            $incremental = $execution->backup_mode === \App\Models\ScheduledVolumeBackup::MODE_INCREMENTAL;
                            $finishedAt = $execution->finished_at ?? $execution->updated_at;
                            $statusType = match (true) {
                                $execution->source_incomplete, $execution->status === 'running' => 'warning',
                                $execution->status === 'success' => $execution->s3_uploaded === false ? 'warning' : 'success',
                                $execution->status === 'failed' => 'error',
                                default => 'neutral',
                            };
                            $s3Replicas = $execution->s3Replicas;
                            $hasLiveS3Copies = $s3Replicas->isNotEmpty()
                                ? $s3Replicas->contains(fn ($replica) => $replica->s3_uploaded === true && ! $replica->s3_storage_deleted)
                                : $execution->s3_uploaded === true && ! $execution->s3_storage_deleted;
                            $executionCheckboxes = [];
                            $deleteActions = [];
                            if (! $execution->local_storage_deleted || $execution->local_prune_pending) {
                                $deleteActions[] = 'This backup will be permanently deleted from local storage.';
                            }
                            if ($hasLiveS3Copies || ($incremental && $s3Replicas->contains(fn ($replica) => $replica->prune_pending || ($replica->snapshot_id && ! $replica->s3_storage_deleted)))) {
                                $executionCheckboxes[] = [
                                    'id' => 'delete_backup_s3',
                                    'label' => 'Delete the selected backup permanently from every remote storage',
                                ];
                            }
                            if (empty($deleteActions)) {
                                $deleteActions[] = 'This backup execution record will be deleted.';
                            }
                            $recoveryPending = $execution->status !== 'running' && $execution->hasPendingRecovery();
                            $recoveryErrorLabel = match ($execution->recovery_error) {
                                's3_auth' => 'S3 credentials',
                                's3_bucket' => 'S3 bucket missing',
                                'server_unreachable' => 'server unreachable',
                                'remote_command' => 'remote command failed',
                                default => 'unknown error',
                            };
                        @endphp

                        <div wire:key="volume-backup-execution-{{ $execution->id }}"
                            class="data-table-row volume-backup-executions-grid min-h-16 items-center gap-x-3 border-b border-neutral-200 text-[12px] last:border-b-0 dark:border-white/[0.07]">
                            <span>
                                <x-status-badge :status="$execution->statusLabel()" :type="$statusType" :pulse="$execution->status === 'running'" />
                            </span>

                            <span class="min-w-0">
                                @if ($incremental)
                                    <span class="block text-[11px] text-neutral-500 dark:text-fg-dim">Incremental snapshot</span>
                                    @if ($execution->snapshot_id)
                                        <x-forms.copy-input :text="$execution->snapshot_id" />
                                    @endif
                                    @if ($execution->repository_path)
                                        <span class="flex items-center gap-1 text-[11px] text-neutral-500 dark:text-fg-dim">
                                            <code class="min-w-0 truncate" title="{{ $execution->repository_path }}">{{ $execution->repository_path }}</code>
                                            <x-copy-button :value="$execution->repository_path" label="Copy repository path" />
                                        </span>
                                    @endif
                                @else
                                    <x-forms.copy-input :text="$execution->filename ?? 'No archive name'" />
                                    @if ($execution->archive_base_id)
                                        <span class="block text-[11px] text-neutral-500 dark:text-fg-dim">Differential archive</span>
                                        @if ($execution->archiveBase?->isDownloadable())
                                            @can('manageBackups', $resource)
                                                <button type="button" class="underline" wire:click="downloadBackup({{ $execution->archive_base_id }})">Download full archive</button>
                                            @endcan
                                        @else
                                            <span class="block text-[11px] text-neutral-500 dark:text-fg-dim">Full archive unavailable</span>
                                        @endif
                                    @endif
                                @endif
                            </span>

                            <span class="text-[11px] text-neutral-500 dark:text-fg-faint"
                                title="Started: {{ formatDateInServerTimezone($execution->created_at, $server) }}@if ($execution->status !== 'running')&#10;Ended: {{ formatDateInServerTimezone($finishedAt, $server) }}@endif">
                                @if ($execution->status === 'running')
                                    Running for {{ calculateDuration($execution->created_at, now()) }}
                                @else
                                    <span class="block text-black dark:text-fg">{{ formatDateInServerTimezone($finishedAt, $server) }}</span>
                                    {{ $finishedAt->diffForHumans() }} · {{ calculateDuration($execution->created_at, $finishedAt) }}
                                @endif
                            </span>

                            <span class="tabular-nums text-neutral-500 dark:text-fg-dim">
                                @if ($incremental && $execution->snapshot_id)
                                    {{ formatBytes($execution->size) }} added
                                @else
                                    {{ $execution->size > 0 ? formatBytes($execution->size) : '-' }}
                                @endif
                            </span>

                            <span class="flex flex-wrap gap-1">
                                @if ($incremental && $execution->local_repository)
                                    @php($localStatus = $execution->localSnapshotStatus())
                                    <x-status-badge label="Local repository" :status="$localStatus"
                                        :type="match ($localStatus) { 'Available' => 'success', 'Partial' => 'warning', default => 'neutral' }" />
                                @elseif (! $incremental)
                                    <x-status-badge :status="$execution->local_storage_deleted ? 'Local deleted' : 'Local'"
                                        :type="$execution->local_storage_deleted ? 'neutral' : 'success'" />
                                @endif
                                @foreach ($s3Replicas as $replica)
                                    @php($replicaStatus = $execution->replicaStatus($replica))
                                    <span wire:key="volume-backup-replica-{{ $replica->id }}" class="min-w-0 max-w-full">
                                        <x-status-badge
                                            :label="$replica->s3?->team_id === $backup->team_id ? $replica->s3->name : 'Unavailable'"
                                            :status="$incremental ? $replicaStatus : ($replicaStatus === 'Delivered' ? null : strtolower($replicaStatus))"
                                            :type="match ($replicaStatus) {
                                                'Delivered' => 'success', 'Partial' => 'warning', 'Failed' => 'error', default => 'neutral',
                                            }"
                                            :title="$replica->message" />
                                        @if ($incremental && $replica->snapshot_id)
                                            <x-forms.copy-input :text="$replica->snapshot_id" />
                                        @elseif ($replica->object_path && $replica->s3_uploaded && ! $replica->s3_storage_deleted)
                                            <x-copy-button :value="$replica->object_path" label="Copy archive key" />
                                        @endif
                                    </span>
                                @endforeach
                                @if ($s3Replicas->isEmpty() && $execution->s3_uploaded !== null)
                                    <x-status-badge
                                        :status="$execution->s3_storage_deleted
                                            ? 'S3 deleted'
                                            : ($execution->s3_uploaded ? 'S3' : 'S3 failed')"
                                        :type="$execution->s3_storage_deleted
                                            ? 'neutral'
                                            : ($execution->s3_uploaded ? 'success' : 'error')" />
                                @endif
                                @if ($recoveryPending)
                                    @if ($execution->recovery_needs_attention)
                                        <x-status-badge :status="'Needs attention ('.$recoveryErrorLabel.')'" type="error" />
                                    @else
                                        <x-status-badge status="Recovery pending" type="warning"
                                            :title="$execution->recovery_error ? 'Last attempt: '.$recoveryErrorLabel : null" />
                                    @endif
                                @endif
                            </span>

                            <span class="flex items-center justify-end gap-1">
                                @if (! $incremental && $execution->status === 'success' && $execution->isDownloadable())
                                    <button type="button" class="icon-button shrink-0"
                                        x-on:click="download_volume_backup_file('{{ $execution->id }}')"
                                        title="Download backup" aria-label="Download backup">
                                        <x-reicon name="upload" class="size-3.5 rotate-180" />
                                    </button>
                                @endif
                                @if ($recoveryPending && ! $incremental)
                                    <x-table.row-actions label="Backup actions">
                                        <x-table.row-action wire:click="retryRecovery({{ $execution->id }})"
                                            wire:loading.attr="disabled"
                                            wire:target="retryRecovery({{ $execution->id }})">Retry recovery</x-table.row-action>
                                        <x-slot:danger>
                                            <x-modal-confirmation title="Confirm Backup Deletion?" buttonFullWidth
                                                submitAction="deleteBackup({{ $execution->id }})"
                                                :checkboxes="$executionCheckboxes" :actions="$deleteActions"
                                                confirmationText="{{ $incremental ? ($execution->snapshot_id ?? $execution->uuid) : $execution->filename }}"
                                                confirmationLabel="{{ $incremental ? 'Enter the snapshot or execution ID to confirm.' : 'Enter the backup filename to confirm.' }}"
                                                shortConfirmationLabel="{{ $incremental ? 'Snapshot or execution ID' : 'Backup Filename' }}">
                                                <x-slot:trigger>
                                                    <x-table.row-action>Delete</x-table.row-action>
                                                </x-slot:trigger>
                                            </x-modal-confirmation>
                                        </x-slot:danger>
                                    </x-table.row-actions>
                                @elseif ($recoveryPending)
                                    <button type="button" class="icon-button shrink-0"
                                        wire:click="retryRecovery({{ $execution->id }})"
                                        wire:loading.attr="disabled" wire:target="retryRecovery({{ $execution->id }})"
                                        title="Retry recovery" aria-label="Retry recovery">
                                        <x-reicon name="refresh" class="size-3.5" />
                                    </button>
                                @elseif ($execution->status !== 'running')
                                    <x-modal-confirmation title="Confirm Backup Deletion?" isErrorButton
                                        submitAction="deleteBackup({{ $execution->id }})"
                                        :checkboxes="$executionCheckboxes" :actions="$deleteActions"
                                        confirmationText="{{ $incremental ? ($execution->snapshot_id ?? $execution->uuid) : $execution->filename }}"
                                        confirmationLabel="{{ $incremental ? 'Enter the snapshot or execution ID to confirm.' : 'Enter the backup filename to confirm.' }}"
                                        shortConfirmationLabel="{{ $incremental ? 'Snapshot or execution ID' : 'Backup Filename' }}">
                                        <x-slot:trigger>
                                            <button type="button"
                                                class="icon-button shrink-0 text-red-500 hover:text-red-600 dark:text-red-400 dark:hover:text-red-300"
                                                title="Delete backup" aria-label="Delete backup">
                                                <x-reicon name="trash" class="size-3.5" />
                                            </button>
                                        </x-slot:trigger>
                                    </x-modal-confirmation>
                                @endif
                                @if ($incremental && $execution->canRetryDelivery($currentDestinationIds))
                                    @can('manageBackups', $resource)
                                        <x-forms.button type="button" wire:click="retryDelivery({{ $execution->id }})"
                                            wire:loading.attr="disabled" wire:target="retryDelivery({{ $execution->id }})">Retry delivery</x-forms.button>
                                    @endcan
                                @endif
                            </span>

                            @if ($execution->message)
                                <pre
                                    class="volume-backup-execution-message col-span-6 min-w-0 max-w-full max-h-20 overflow-y-auto overflow-x-hidden bg-transparent py-2 text-[11px] break-words whitespace-pre-wrap text-neutral-600 dark:text-fg-dim">{{ $execution->message }}</pre>
                            @endif
                        </div>
                    @endforeach
                    <x-table-pagination :from="$executions->firstItem() ?? 0" :to="$executions->lastItem() ?? 0"
                        :total="$executionCount" :current-page="$currentPage" :last-page="$lastPage"
                        wire-target="previousPage,nextPage" previous-action="previousPage" next-action="nextPage">
                        <x-slot:pageSize>
                            <x-page-size-select model="perPage" livewire
                                storage-key="coolify.page-size.volume-backup-executions" />
                        </x-slot:pageSize>
                    </x-table-pagination>
                </div>
            @else
                <x-empty size="sm" title="No executions"
                    description="Run the backup schedule to create its first execution."
                    icon-name="storages" />
            @endif
        </x-application.settings-section>
    </div>
@endif

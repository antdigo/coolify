<?php

namespace App\Actions\Shared;

use App\Models\S3Storage;
use App\Models\ScheduledVolumeBackup;
use App\Models\ScheduledVolumeBackupExecution;
use App\Models\Server;
use App\Models\VolumeBackupS3Replica;
use Illuminate\Support\Collection;
use Illuminate\Support\Facades\DB;
use RuntimeException;
use Throwable;

class PruneVolumeBackups
{
    public function handle(
        ScheduledVolumeBackup $backup, Server $server, string $name, int $deadline,
        bool $deleteLocal = false, bool $deleteRemote = false, ?int $executionId = null,
        bool $includeSnapshots = true,
    ): void {
        $explicit = $deleteLocal || $deleteRemote;
        $local = $deleteLocal || ! $explicit;
        $remote = $deleteRemote || ! $explicit;
        $retainLocal = $deleteLocal || $backup->retention_amount_locally > 0 || $backup->retention_days_locally > 0;
        $retainRemote = $deleteRemote || $backup->retention_amount_s3 > 0 || $backup->retention_days_s3 > 0;
        $executions = $backup->executions()->where('backup_mode', ScheduledVolumeBackup::MODE_INCREMENTAL);
        if ($deleteRemote) {
            // Older releases kept cleanup pending after the operator removed the storage and its credentials.
            VolumeBackupS3Replica::query()->whereNull('s3_storage_id')->where('s3_storage_deleted', true)->where('prune_pending', true)
                ->whereIn('execution_id', (clone $executions)->select('id')->reorder())->update(['prune_pending' => false]);
        }
        if ($executionId !== null) {
            // Include sibling receipts referencing the same snapshot in this repository.
            $path = (clone $executions)->whereKey($executionId)->value('repository_path');
            $executions->where('repository_path', $path);
        }
        $executions = $executions->where(function ($query) use ($local, $remote, $retainLocal, $retainRemote) {
            if ($local) {
                $query->orWhere(fn ($query) => $query->where('local_repository', true)
                    ->where(fn ($query) => $query->where('local_prune_pending', true)
                        ->when($retainLocal, fn ($query) => $query->orWhere(fn ($query) => $query->whereNotNull('snapshot_id')->where('local_storage_deleted', false)))));
            }
            if ($remote) {
                $query->orWhereHas('s3Replicas', fn ($query) => $query->where('prune_pending', true)
                    ->when($retainRemote, fn ($query) => $query->orWhere(fn ($query) => $query->whereNotNull('snapshot_id')->where('s3_storage_deleted', false))));
            }
        })->with('s3Replicas.s3')->orderByDesc('id');
        $executions = $includeSnapshots ? $executions->get() : collect();

        $password = $executions->isEmpty() ? '' : $backup->resticPassword();
        $key = substr(hash('sha256', $password), 0, 16);
        $locations = $explicit ? [] : $this->archiveLocations($backup, $includeSnapshots);
        foreach ($executions as $execution) {
            $selected = $explicit && ($executionId === null || $executionId === $execution->id);
            if (! preg_match('~/'.preg_quote($backup->uuid, '~').'/[^/]+/'.$key.'(?:/[^/]+)?$~D', (string) $execution->repository_path)) {
                if ($selected) {
                    throw new RuntimeException('The original repository password is required to remove this snapshot.');
                }

                continue;
            }

            if ($local && $execution->local_repository && (! $execution->local_storage_deleted || $execution->local_prune_pending)) {
                if (str_contains($execution->repository_path, '/'.$backup->uuid.'/local-'.$server->uuid.'/')) {
                    $locations['local'][] = ['execution' => $execution, 'replica' => null];
                } elseif ($selected) {
                    throw new RuntimeException('The server that holds the local snapshot has changed.');
                }
            }
            if (! $remote) {
                continue;
            }

            foreach ($execution->s3Replicas as $replica) {
                if (! $replica->prune_pending && (! $replica->snapshot_id || $replica->s3_storage_deleted)) {
                    continue;
                }
                if (! $replica->s3 || $replica->s3->team_id !== $backup->team_id || ! $replica->s3->supportsIncrementalVolumeBackup()) {
                    if ($selected) {
                        throw new RuntimeException('The backup storage used by an existing snapshot is unavailable.');
                    }

                    continue;
                }
                $locations[$replica->s3_storage_id][] = ['execution' => $execution, 'replica' => $replica];
            }
        }

        $runner = app(RunIncrementalVolumeBackup::class);
        $errors = [];
        $destinationIds = $executions->isNotEmpty() && ! $explicit ? ($backup->fresh()?->snapshotDestinationIds() ?? []) : [];
        foreach ($locations as $receipts) {
            $location = collect($receipts)->sortBy([['execution.created_at', 'desc'], ['execution.id', 'desc']])->values();
            $replica = $location->first()['replica'];
            $storage = $replica?->s3;
            $live = $location->filter(function (array $copy): bool {
                $replica = $copy['replica'];
                $execution = $copy['execution'];
                if ($execution->backup_mode === ScheduledVolumeBackup::MODE_INCREMENTAL && ! ($replica ? $replica->snapshot_id : $execution->snapshot_id)) {
                    return false;
                }

                return ! ($replica?->s3_storage_deleted ?? $execution->local_storage_deleted);
            });
            $expired = $explicit
                ? $live->when($executionId !== null, fn ($live) => $live->where('execution.id', $executionId))
                : $this->outsideRetention($backup, $replica !== null, $live, $destinationIds);
            $archives = $expired->where('execution.backup_mode', ScheduledVolumeBackup::MODE_FULL);
            if ($archives->isNotEmpty()) {
                try {
                    $this->deleteArchives($server, $replica, $archives);
                } catch (Throwable $exception) {
                    $errors[] = $exception->getMessage();
                }
            }

            foreach ($location->where('execution.backup_mode', ScheduledVolumeBackup::MODE_INCREMENTAL)->groupBy('execution.repository_path') as $path => $repository) {
                try {
                    $this->pruneRepository($runner, $server, $storage, $path, $password, $name, $deadline,
                        $repository, $expired->pluck('execution')->keyBy('id'), $executionId, $backup->uuid, $destinationIds);
                } catch (Throwable $exception) {
                    $errors[] = $exception->getMessage();
                }
            }
        }

        if ($errors !== []) {
            throw new RuntimeException(implode(' ', array_unique($errors)));
        }
    }

    private function archiveLocations(ScheduledVolumeBackup $backup, bool $includeSnapshots): array
    {
        $local = $backup->retention_amount_locally || $backup->retention_days_locally || $backup->retention_max_storage_locally;
        $remote = ($backup->save_s3 || $includeSnapshots) && ($backup->retention_amount_s3 || $backup->retention_days_s3 || $backup->retention_max_storage_s3);
        if (! $local && ! $remote) {
            return [];
        }

        $live = fn ($query) => $query->where('s3_uploaded', true)->where('s3_storage_deleted', false);
        $archives = $backup->executions()->where('backup_mode', ScheduledVolumeBackup::MODE_FULL)->where('status', 'success')
            ->where(fn ($query) => $query->when($local, fn ($query) => $query->where('local_storage_deleted', false))
                ->when($remote, fn ($query) => $query->orWhereHas('s3Replicas', $live)))
            ->when($remote, fn ($query) => $query->with(['s3Replicas' => fn ($query) => $live($query)->with('s3')]))
            ->get();
        $locations = [];
        foreach ($archives as $execution) {
            if ($local && ! $execution->local_storage_deleted) {
                $locations['local'][] = ['execution' => $execution, 'replica' => null];
            }
            if ($remote) {
                foreach ($execution->s3Replicas as $replica) {
                    $locations[$replica->s3_storage_id][] = ['execution' => $execution, 'replica' => $replica];
                }
            }
        }

        return $locations;
    }

    private function deleteArchives(Server $server, ?VolumeBackupS3Replica $replica, Collection $copies): void
    {
        $executions = $copies->pluck('execution');
        $filenames = $executions->pluck('filename')->filter()->values()->all();
        if (! $replica) {
            if ($filenames !== []) {
                deleteBackupsLocally($filenames, $server, throwError: true);
                ScheduledVolumeBackupExecution::query()->whereKey($executions->pluck('id'))->update(['local_storage_deleted' => true]);
            }

            return;
        }
        if ($replica->s3 && $filenames !== []) {
            deleteBackupsS3($filenames, $replica->s3);
        }
        VolumeBackupS3Replica::query()->whereKey($copies->pluck('replica.id'))->update(['s3_storage_deleted' => true]);
        $executions->each(fn (ScheduledVolumeBackupExecution $execution) => $execution->refreshS3Summary());
    }

    private function outsideRetention(ScheduledVolumeBackup $backup, bool $remote, Collection $live, array $destinationIds): Collection
    {
        $amount = $remote ? $backup->retention_amount_s3 : $backup->retention_amount_locally;
        $days = $remote ? $backup->retention_days_s3 : $backup->retention_days_locally;
        $maxBytes = ($remote ? $backup->retention_max_storage_s3 : $backup->retention_max_storage_locally) * 1024 ** 3;
        $cutoff = $days ? now()->subDays($days) : null;

        // A partial capture cannot replace a complete copy; only archive sizes represent whole files on disk.
        return $live->groupBy('execution.source_incomplete')->flatMap(function (Collection $copies, $incomplete) use ($amount, $cutoff, $maxBytes, $destinationIds) {
            $limit = $incomplete && ($amount || $cutoff) ? 1 : $amount;
            $archiveCount = $archiveBytes = 0;

            return $copies->filter(function (array $copy, int $position) use ($limit, $cutoff, $maxBytes, $destinationIds, &$archiveCount, &$archiveBytes): bool {
                $execution = $copy['execution'];
                $replica = $copy['replica'];
                if ($execution->backup_mode === ScheduledVolumeBackup::MODE_FULL) {
                    $archiveCount++;
                    $archiveBytes += $execution->size;
                    if ($maxBytes > 0 && $archiveCount > 1 && $archiveBytes > $maxBytes) {
                        return true;
                    }
                } else {
                    $primary = ! $replica || (! $execution->local_repository && $replica->s3_storage_id === $execution->s3_storage_id);
                    if ($primary && ! $execution->source_incomplete && $execution->hasPendingDeliveries($destinationIds)) {
                        return false;
                    }
                }

                return ($limit > 0 && $position >= $limit) || ($cutoff && $execution->created_at->lt($cutoff));
            });
        });
    }

    private function pruneRepository(
        RunIncrementalVolumeBackup $runner, Server $server, ?S3Storage $storage, string $path, string $password,
        string $name, int $deadline, Collection $repository, Collection $expired, ?int $executionId, string $scheduleUuid, array $destinationIds,
    ): void {
        $selected = $repository->when($executionId !== null, fn ($copies) => $copies->where('execution.id', $executionId));
        $unfinished = $selected->filter(fn (array $copy) => $copy['replica']?->prune_pending && ! $copy['replica']->snapshot_id && $copy['execution']->snapshot_id);
        // Selected mirrors can reuse already transferred data when the same delivery is retried.
        $retryable = $unfinished->filter(fn (array $copy) => ! $copy['replica']->s3_storage_deleted
            && in_array($copy['replica']->s3_storage_id, $destinationIds, true) && $copy['execution']->hasCompletePrimarySnapshot());
        $selected = $selected->except($retryable->keys()->all());
        $abandoned = $unfinished->except($retryable->keys()->all());
        if ($abandoned->isNotEmpty() && ! $runner->mirrorHasBackupData($server, $storage, $path, $name, $deadline)) {
            foreach ($abandoned as $copy) {
                $copy['replica']->update(['s3_storage_deleted' => true, 'prune_pending' => false]);
            }
        }
        $abandoned = $abandoned->where('replica.s3_storage_deleted', false);
        $toForget = $selected->filter(fn (array $copy) => $expired->has($copy['execution']->id))->union($abandoned);
        if ($toForget->isNotEmpty()) {
            $snapshotId = fn (array $copy) => $copy['replica']?->snapshot_id ?? $copy['execution']->snapshot_id;
            $kept = $repository->except($toForget->keys()->all())
                ->reject(fn (array $copy) => $copy['replica']?->s3_storage_deleted ?? $copy['execution']->local_storage_deleted);
            $ids = $toForget->map($snapshotId)->diff($kept->map($snapshotId))->unique()->values();
            if ($abandoned->isNotEmpty() && $ids->isNotEmpty()) {
                // Unlimited retention need not load live siblings. Check their canonical IDs before deleting an unconfirmed copy.
                $referenced = VolumeBackupS3Replica::query()->where('s3_storage_id', $storage->id)->where('s3_storage_deleted', false)
                    ->whereNotIn('id', $toForget->pluck('replica.id'))->whereIn('snapshot_id', $ids)
                    ->whereHas('execution', fn ($query) => $query->where('repository_path', $path))
                    ->pluck('snapshot_id');
                $ids = $ids->diff($referenced);
            }
            $ids = $ids->values()->all();
            if ($ids !== []) {
                $runner->forget($server, $storage, $path, $password, $name, $deadline, $ids);
            }
            // Persist forget independently. A later run can finish reclaiming the packs after a failed prune.
            DB::transaction(function () use ($toForget): void {
                foreach ($toForget as ['execution' => $execution, 'replica' => $replica]) {
                    if ($replica) {
                        $replica->update(['s3_storage_deleted' => true, 'prune_pending' => true]);
                        $execution->refreshS3Summary();
                    } else {
                        $execution->update(['local_storage_deleted' => true, 'local_prune_pending' => true]);
                    }
                }
            });
        }

        $pending = $selected->filter(fn (array $copy) => $copy['replica']?->prune_pending ?? $copy['execution']->local_prune_pending);
        if ($pending->isEmpty()) {
            return;
        }
        // Restic may have saved the snapshot just before the worker died without recording its ID.
        foreach ($pending->whereNull('execution.snapshot_id') as $copy) {
            $runner->forgetInterruptedCapture($server, $storage, $path, $password, $name, $deadline, $scheduleUuid, $copy['execution']->uuid);
        }
        $runner->prune($server, $storage, $path, $password, $name, $deadline);
        if ($storage) {
            VolumeBackupS3Replica::query()->whereKey($pending->pluck('replica.id')->all())->update(['prune_pending' => false]);
        } else {
            ScheduledVolumeBackupExecution::query()->whereKey($pending->pluck('execution.id')->all())->update(['local_prune_pending' => false]);
        }
    }
}

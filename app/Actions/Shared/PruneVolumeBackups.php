<?php

namespace App\Actions\Shared;

use App\Jobs\VolumeBackupRecoveryJob;
use App\Models\S3Storage;
use App\Models\ScheduledVolumeBackup;
use App\Models\ScheduledVolumeBackupExecution;
use App\Models\Server;
use App\Models\VolumeBackupS3Replica;
use Illuminate\Database\Eloquent\Relations\HasMany;
use Illuminate\Support\Collection;
use Illuminate\Support\Facades\DB;
use RuntimeException;
use Throwable;

class PruneVolumeBackups
{
    public function handle(
        ScheduledVolumeBackup $backup, ?Server $server, string $name, int $deadline,
        bool $deleteLocal = false, bool $deleteRemote = false, ?int $executionId = null,
        bool $includeSnapshots = true,
    ): void {
        $explicit = $deleteLocal || $deleteRemote;
        $local = $deleteLocal || (! $explicit && ($backup->retention_amount_locally || $backup->retention_days_locally || $backup->retention_max_storage_locally));
        $remote = $deleteRemote || (! $explicit && ($backup->save_s3 || $includeSnapshots) && ($backup->retention_amount_s3 || $backup->retention_days_s3 || $backup->retention_max_storage_s3));
        $executions = $backup->executions()->where('backup_mode', ScheduledVolumeBackup::MODE_INCREMENTAL);
        if ($deleteRemote) {
            // Older releases kept cleanup pending after the operator removed the storage and its credentials.
            VolumeBackupS3Replica::query()->when($executionId !== null, fn ($query) => $query->where('execution_id', $executionId))
                ->whereNull('s3_storage_id')->where('s3_storage_deleted', true)->where('prune_pending', true)
                ->whereIn('execution_id', (clone $executions)->select('id')->reorder())->update(['prune_pending' => false]);
        }
        if ($executionId !== null) {
            // Include sibling receipts referencing the same snapshot in this repository.
            $path = (clone $executions)->whereKey($executionId)->value('repository_path');
            $executions->where('repository_path', $path);
        }
        $executions = $executions->where(function ($query) use ($local, $remote, $explicit) {
            if ($local || ! $explicit) {
                $query->orWhere(fn ($query) => $query->where('local_repository', true)
                    ->where(fn ($query) => $query->where('local_prune_pending', true)
                        ->when($local, fn ($query) => $query->orWhere(fn ($query) => $query->whereNotNull('snapshot_id')->where('local_storage_deleted', false)))));
            }
            if ($remote || ! $explicit) {
                $query->orWhereHas('s3Replicas', fn ($query) => $query->where('prune_pending', true)
                    ->when($remote, fn ($query) => $query->orWhere(fn ($query) => $query->whereNotNull('snapshot_id')->where('s3_storage_deleted', false))));
            }
        })->with('s3Replicas.s3')->orderByDesc('id');
        $executions = $includeSnapshots ? $executions->get() : collect();

        $password = $executions->isEmpty() ? '' : $backup->resticPassword();
        $key = substr(hash('sha256', $password), 0, 16);
        $baseSelected = $executionId !== null && $backup->executions()->whereKey($executionId)
            ->whereNotNull('archive_period')->whereNull('archive_base_id')->exists();
        $locations = $this->archiveLocations($backup, $local, $remote, $explicit, $baseSelected ? null : $executionId);
        $pendingBases = $remote ? $backup->executions()
            ->whereNotNull('archive_base_id')->where('s3_cleanup_pending', true)
            ->with(['s3Replicas' => fn ($query) => $query->where('s3_storage_deleted', false)])
            ->get()->flatMap(fn ($execution) => $execution->s3Replicas->map(fn ($replica) => [
                'storage' => $replica->s3_storage_id, 'base' => $execution->archive_base_id,
            ]))->groupBy('storage')->map(fn ($records) => $records->pluck('base')->unique()) : collect();
        if ($baseSelected) {
            foreach ($locations as $copies) {
                $replica = $copies[0]['replica'] ?? null;
                if (collect($copies)->contains('execution.archive_base_id', $executionId)
                    || ($replica && $pendingBases->get($replica->s3_storage_id, collect())->contains($executionId))) {
                    throw new RuntimeException('Remove the dependent differential archives before deleting their full archive.');
                }
            }
        }
        foreach ($executions as $execution) {
            $selected = $explicit && ($executionId === null || $executionId === $execution->id);
            if (! preg_match('~/'.preg_quote($backup->uuid, '~').'/[^/]+/'.$key.'(?:/[^/]+)?$~D', (string) $execution->repository_path)) {
                if ($selected) {
                    throw new RuntimeException('The original repository password is required to remove this snapshot.');
                }

                continue;
            }

            if (($local || ! $explicit) && $execution->local_repository && (! $execution->local_storage_deleted || $execution->local_prune_pending)) {
                if ($server && str_contains($execution->repository_path, '/'.$backup->uuid.'/local-'.$server->uuid.'/')) {
                    $locations['local'][] = ['execution' => $execution, 'replica' => null];
                } elseif ($selected) {
                    throw new RuntimeException('The server that holds the local snapshot has changed.');
                }
            }
            if ($explicit && ! $remote) {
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
            $deliveryBases = $replica ? $pendingBases->get($replica->s3_storage_id, collect()) : collect();
            $live = $location->filter(function (array $copy): bool {
                $replica = $copy['replica'];
                $execution = $copy['execution'];
                if ($execution->backup_mode === ScheduledVolumeBackup::MODE_INCREMENTAL && ! ($replica ? $replica->snapshot_id : $execution->snapshot_id)) {
                    return false;
                }

                return ! ($replica?->s3_storage_deleted ?? $execution->local_storage_deleted);
            })->keyBy('execution.id');
            $expired = $explicit
                ? $live->when($executionId !== null, fn ($live) => $live->where('execution.id', $executionId))
                : $this->outsideRetention($backup, $replica !== null, $live, $destinationIds);
            $repositories = $location->where('execution.backup_mode', ScheduledVolumeBackup::MODE_INCREMENTAL)->groupBy('execution.repository_path');
            try {
                if (! $explicit) {
                    $expired = $expired->except($this->requiredArchiveBases($live->diffKeys($expired))->merge($deliveryBases)->all());
                }
                $batches = $this->removalBatches($expired, $live, $explicit ? 0 : ($replica ? $backup->retention_max_storage_s3 : $backup->retention_max_storage_locally),
                    $destinationIds, $deliveryBases, fn (string $path) => $runner->repositoryBytes($server, $storage, $path, $name, $deadline));
                foreach ($batches as $pass => $batch) {
                    $archives = $batch->where('execution.backup_mode', ScheduledVolumeBackup::MODE_FULL);
                    if ($archives->isNotEmpty()) {
                        // A failed differential deletion must leave its full archive in place.
                        foreach ($archives->groupBy(fn (array $copy): int => (int) ($copy['execution']->archive_base_id === null))->sortKeys() as $sameType) {
                            $this->deleteArchives($server, $replica, $sameType, $explicit);
                        }
                    }
                    // The initial pass also resumes interrupted forget/prune operations.
                    $snapshot = $batch->firstWhere('execution.backup_mode', ScheduledVolumeBackup::MODE_INCREMENTAL);
                    $paths = $pass === 0 ? $repositories : $repositories->only($snapshot ? [$snapshot['execution']->repository_path] : []);
                    $ids = $batch->pluck('execution')->keyBy('id');
                    foreach ($paths as $path => $repository) {
                        $this->pruneRepository($runner, $server ?? throw new RuntimeException('The server is unavailable for snapshot removal.'),
                            $storage, $path, $password, $name, $deadline, $repository, $ids, $pass === 0 ? $executionId : $snapshot['execution']->id, $backup->uuid, $destinationIds);
                    }
                }
            } catch (Throwable $exception) {
                $errors[] = $exception->getMessage();
            }
        }

        $retired = $backup->executions()
            ->when($executionId !== null, fn ($query) => $query->whereKey($executionId))
            ->where('local_storage_deleted', true);
        self::clearRetiredArchiveState($retired, $server);

        if ($errors !== []) {
            throw new RuntimeException(implode(' ', array_unique($errors)));
        }
    }

    /** @param  HasMany<ScheduledVolumeBackupExecution, ScheduledVolumeBackup>  $retired */
    public static function clearRetiredArchiveState(HasMany $retired, ?Server $server): void
    {
        (clone $retired)->where('backup_mode', ScheduledVolumeBackup::MODE_FULL)->where('status', '!=', 'running')
            ->where(fn ($query) => $query->whereNotNull('archive_period')->orWhere('archive_streamed', true))
            ->where('s3_cleanup_pending', false)->where('stop_recovery_pending', false)
            ->withoutLiveS3Copies()->withoutRetainedDifferentials()
            ->reorder()->chunkById(100, function (Collection $archives) use ($server): void {
                VolumeBackupRecoveryJob::clearStreamState($archives,
                    $server ?? throw new RuntimeException('The server holding the backup state is unavailable.'),
                    removeBase: true, throwError: true);
            });
    }

    private function archiveLocations(ScheduledVolumeBackup $backup, bool $local, bool $remote, bool $explicit, ?int $executionId): array
    {
        if (! $local && ! $remote) {
            return [];
        }

        $live = fn ($query) => $query->where('s3_uploaded', true)->where('s3_storage_deleted', false);
        $archives = $backup->executions()->where('backup_mode', ScheduledVolumeBackup::MODE_FULL)
            ->when(! $explicit, fn ($query) => $query->where('status', 'success'))
            ->when($executionId !== null, fn ($query) => $query->whereKey($executionId))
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

    private function deleteArchives(?Server $server, ?VolumeBackupS3Replica $replica, Collection $copies, bool $explicit): void
    {
        $executions = $copies->pluck('execution');
        $filenames = $copies->map(fn (array $copy) => $replica
            ? $copy['execution']->archivePathForDeletion($copy['replica'])
            : $copy['execution']->filename)->filter()->values()->all();
        if (! $replica) {
            if ($filenames !== []) {
                deleteBackupsLocally($filenames, $server ?? throw new RuntimeException('The server is unavailable, so local backup archives cannot be deleted.'), throwError: true);
                ScheduledVolumeBackupExecution::query()->whereKey($executions->pluck('id'))->update(['local_storage_deleted' => true]);
            }

            return;
        }
        if (! $replica->s3 && $explicit) {
            throw new RuntimeException('The S3 storage used by an existing backup is unavailable.');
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
        $cutoff = $days ? now()->subDays($days) : null;

        // A partial capture cannot replace a complete copy.
        return $live->groupBy('execution.source_incomplete')->flatMap(function (Collection $copies, $incomplete) use ($amount, $cutoff, $destinationIds) {
            $limit = $incomplete && ($amount || $cutoff) ? 1 : $amount;

            return $copies->values()->filter(fn (array $copy, int $position) => (($limit > 0 && $position >= $limit) || ($cutoff && $copy['execution']->created_at->lt($cutoff)))
                && ! $this->awaitingDelivery($copy, $destinationIds));
        })->keyBy('execution.id');
    }

    private function awaitingDelivery(array $copy, array $destinationIds): bool
    {
        $execution = $copy['execution'];
        $replica = $copy['replica'];
        if ($execution->backup_mode === ScheduledVolumeBackup::MODE_FULL) {
            return ! $replica && $execution->archive_streamed === false && $execution->size > 0 && $execution->s3_cleanup_pending;
        }
        $primary = ! $replica || (! $execution->local_repository && $replica->s3_storage_id === $execution->s3_storage_id);

        return $primary && $execution->backup_mode === ScheduledVolumeBackup::MODE_INCREMENTAL
            && ! $execution->source_incomplete && $execution->hasPendingDeliveries($destinationIds);
    }

    private function requiredArchiveBases(Collection $copies): Collection
    {
        return $copies->pluck('execution.archive_base_id')->filter()->unique();
    }

    private function removalBatches(Collection $expired, Collection $live, float $maxGb, array $destinationIds, Collection $deliveryBases, callable $measure): \Generator
    {
        yield $expired;
        if ($maxGb <= 0) {
            return;
        }

        $maxBytes = $maxGb * 1024 ** 3;
        $kept = $live->except($expired->keys()->all());
        // Preserve the newest complete point, even when it alone exceeds the budget.
        $latest = $kept->firstWhere('execution.source_incomplete', false) ?? $kept->first();
        $baseUses = $kept->pluck('execution.archive_base_id')->filter()->countBy();
        $protected = [];
        $candidates = $kept->reverse()->reject(fn ($copy) => $copy === $latest
            || $deliveryBases->contains($copy['execution']->id) || $this->awaitingDelivery($copy, $destinationIds));
        if ($candidates->isEmpty()) {
            return;
        }

        $paths = $kept->pluck('execution.repository_path')->filter()->countBy();
        $bytes = $paths->map(fn ($count, $path) => $measure($path));
        $total = $bytes->sum() + $kept->where('execution.backup_mode', ScheduledVolumeBackup::MODE_FULL)->sum('execution.size');
        $archives = collect();
        foreach ($candidates as $id => $copy) {
            if ($total <= $maxBytes) {
                break;
            }
            if ($baseUses->get($id, 0) > 0) {
                $protected[$id] = $copy;

                continue;
            }
            $path = $copy['execution']->repository_path;
            if ($path === null) {
                $archives->put($id, $copy);
                $total -= $copy['execution']->size;
                $baseId = $copy['execution']->archive_base_id;
                if ($baseId !== null) {
                    $baseUses[$baseId] -= 1;
                    if ($total > $maxBytes && $baseUses[$baseId] === 0 && isset($protected[$baseId])) {
                        $archives->put($baseId, $protected[$baseId]);
                        $total -= $protected[$baseId]['execution']->size;
                    }
                }

                continue;
            }
            yield $archives->put($id, $copy);
            $archives = collect();
            // Shared packs may still be needed by another snapshot. Measure again after prune.
            $paths[$path] = $paths[$path] - 1;
            $remaining = $paths[$path] ? $measure($path) : 0;
            $total += $remaining - $bytes[$path];
            $bytes[$path] = $remaining;
        }
        if ($archives->isNotEmpty()) {
            yield $archives;
        }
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

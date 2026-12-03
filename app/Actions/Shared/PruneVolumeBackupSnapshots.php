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

class PruneVolumeBackupSnapshots
{
    public function handle(
        ScheduledVolumeBackup $backup, Server $server, string $name, int $deadline,
        bool $deleteLocal = false, bool $deleteRemote = false, ?int $executionId = null,
    ): void {
        $explicit = $deleteLocal || $deleteRemote;
        $local = $deleteLocal || ! $explicit;
        $remote = $deleteRemote || ! $explicit;
        $retainLocal = $deleteLocal || $backup->retention_amount_locally > 0 || $backup->retention_days_locally > 0;
        $retainRemote = $deleteRemote || $backup->retention_amount_s3 > 0 || $backup->retention_days_s3 > 0;
        $executions = $backup->executions()->where('backup_mode', ScheduledVolumeBackup::MODE_INCREMENTAL)->whereNotNull('snapshot_id');
        if ($executionId !== null) {
            // Include sibling receipts referencing the same snapshot in this repository.
            $path = (clone $executions)->whereKey($executionId)->value('repository_path');
            $executions->where('repository_path', $path);
        }
        $executions = $executions->where(function ($query) use ($local, $remote, $retainLocal, $retainRemote) {
            if ($local) {
                $query->orWhere(fn ($query) => $query->where('local_repository', true)
                    ->where(fn ($query) => $query->where('local_prune_pending', true)
                        ->when($retainLocal, fn ($query) => $query->orWhere('local_storage_deleted', false))));
            }
            if ($remote) {
                $query->orWhereHas('s3Replicas', fn ($query) => $query->whereNotNull('snapshot_id')
                    ->where(fn ($query) => $query->where('prune_pending', true)
                        ->when($retainRemote, fn ($query) => $query->orWhere('s3_storage_deleted', false))));
            }
        })->with('s3Replicas.s3')->orderByDesc('id')->get();
        if ($executions->isEmpty()) {
            return;
        }

        $password = $backup->resticPassword();
        $key = substr(hash('sha256', $password), 0, 16);
        $locations = [];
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
                if (! $replica->snapshot_id || ($replica->s3_storage_deleted && ! $replica->prune_pending)) {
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
        foreach ($locations as $receipts) {
            $location = collect($receipts);
            $storage = $location->first()['replica']?->s3;
            $live = $location->reject(fn (array $copy) => $copy['replica']?->s3_storage_deleted ?? $copy['execution']->local_storage_deleted);
            $expired = $explicit
                ? $live->when($executionId !== null, fn ($live) => $live->where('execution.id', $executionId))
                : $this->outsideRetention($backup, $storage, $live);

            foreach ($location->groupBy('execution.repository_path') as $path => $repository) {
                try {
                    $this->pruneRepository($runner, $server, $storage, $path, $password, $name, $deadline,
                        $repository, $expired->pluck('execution')->keyBy('id'), $executionId);
                } catch (Throwable $exception) {
                    $errors[] = $exception->getMessage();
                }
            }
        }

        if ($errors !== []) {
            throw new RuntimeException(implode(' ', array_unique($errors)));
        }
    }

    private function outsideRetention(ScheduledVolumeBackup $backup, ?S3Storage $storage, Collection $live): Collection
    {
        $amount = $storage ? $backup->retention_amount_s3 : $backup->retention_amount_locally;
        $days = $storage ? $backup->retention_days_s3 : $backup->retention_days_locally;
        $cutoff = $days ? now()->subDays($days) : null;

        // Count complete copies independently at each destination. A failed mirror or partial capture cannot replace one.
        return $live->groupBy('execution.source_incomplete')->flatMap(function (Collection $copies, $incomplete) use ($amount, $cutoff) {
            $limit = $incomplete && ($amount || $cutoff) ? 1 : $amount;

            return $copies->filter(function (array $copy, int $position) use ($limit, $cutoff): bool {
                $execution = $copy['execution'];
                $replica = $copy['replica'];
                $primary = ! $replica || (! $execution->local_repository && $replica->s3_storage_id === $execution->s3_storage_id);
                if ($primary && ! $execution->source_incomplete && $execution->hasPendingDeliveries()) {
                    return false;
                }

                return ($limit > 0 && $position >= $limit) || ($cutoff && $execution->created_at->lt($cutoff));
            });
        });
    }

    private function pruneRepository(
        RunIncrementalVolumeBackup $runner, Server $server, ?S3Storage $storage, string $path, string $password,
        string $name, int $deadline, Collection $repository, Collection $expired, ?int $executionId,
    ): void {
        $toForget = $repository->filter(fn (array $copy) => $expired->has($copy['execution']->id));
        if ($toForget->isNotEmpty()) {
            $snapshotId = fn (array $copy) => $copy['replica']?->snapshot_id ?? $copy['execution']->snapshot_id;
            $kept = $repository->except($toForget->keys()->all())
                ->reject(fn (array $copy) => $copy['replica']?->s3_storage_deleted ?? $copy['execution']->local_storage_deleted);
            $ids = $toForget->map($snapshotId)->diff($kept->map($snapshotId))->unique()->values()->all();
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

        $pending = $repository->when($executionId !== null, fn ($copies) => $copies->where('execution.id', $executionId))
            ->filter(fn (array $copy) => $copy['replica']?->prune_pending ?? $copy['execution']->local_prune_pending);
        if ($pending->isEmpty()) {
            return;
        }
        $runner->prune($server, $storage, $path, $password, $name, $deadline);
        if ($storage) {
            VolumeBackupS3Replica::query()->whereKey($pending->pluck('replica.id')->all())->update(['prune_pending' => false]);
        } else {
            ScheduledVolumeBackupExecution::query()->whereKey($pending->pluck('execution.id')->all())->update(['local_prune_pending' => false]);
        }
    }
}

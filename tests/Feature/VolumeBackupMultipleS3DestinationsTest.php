<?php

use App\Actions\Shared\DeleteScheduledVolumeBackup;
use App\Actions\Shared\RunIncrementalVolumeBackup;
use App\Jobs\VolumeBackupJob;
use App\Jobs\VolumeBackupRecoveryJob;
use App\Models\Application;
use App\Models\Environment;
use App\Models\InstanceSettings;
use App\Models\LocalPersistentVolume;
use App\Models\PrivateKey;
use App\Models\Project;
use App\Models\S3Storage;
use App\Models\ScheduledDatabaseBackup;
use App\Models\ScheduledVolumeBackup;
use App\Models\ScheduledVolumeBackupExecution;
use App\Models\Server;
use App\Models\StandaloneDocker;
use App\Models\Team;
use App\Notifications\Channels\DiscordChannel;
use App\Notifications\Dto\DiscordMessage;
use App\Notifications\VolumeBackup\BackupSuccess;
use App\Services\HorizonNodeDrainer;
use Illuminate\Filesystem\FilesystemAdapter;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Support\Facades\Bus;
use Illuminate\Support\Facades\Event;
use Illuminate\Support\Facades\Notification;
use Illuminate\Support\Facades\Process;
use Illuminate\Support\Facades\Storage;
use Illuminate\Support\Sleep;

uses(RefreshDatabase::class);

beforeEach(function () {
    Server::flushIdentityMap();
    Notification::fake();
    Sleep::fake();
    config(['broadcasting.default' => 'null']);
    defined('CURLOPT_RESOLVE') || define('CURLOPT_RESOLVE', 10203);
});

/**
 * @return array{0: ScheduledVolumeBackup, 1: S3Storage, 2: S3Storage, 3: Server}
 */
function createMultiDestinationVolumeBackup(array $backupAttributes = []): array
{
    InstanceSettings::unguarded(fn () => InstanceSettings::firstOrCreate(['id' => 0]));
    $team = Team::factory()->create();
    $privateKey = PrivateKey::factory()->create(['team_id' => $team->id]);
    $server = Server::factory()->create([
        'team_id' => $team->id,
        'private_key_id' => $privateKey->id,
        'ip' => '203.0.113.10',
    ]);
    $destination = StandaloneDocker::where('server_id', $server->id)->firstOrFail();
    $project = Project::factory()->create(['team_id' => $team->id]);
    $environment = Environment::factory()->create(['project_id' => $project->id]);
    $application = Application::factory()->create([
        'environment_id' => $environment->id,
        'destination_id' => $destination->id,
        'destination_type' => $destination->getMorphClass(),
    ]);
    $volume = LocalPersistentVolume::create([
        'name' => 'app-data',
        'mount_path' => '/data',
        'resource_id' => $application->id,
        'resource_type' => $application->getMorphClass(),
    ]);
    $storages = collect(['first', 'second'])->map(fn (string $name): S3Storage => S3Storage::create([
        'name' => "{$name} storage",
        'region' => 'us-east-1',
        'key' => "{$name}-key",
        'secret' => 'secret',
        'bucket' => "{$name}-bucket",
        'endpoint' => 'https://s3.amazonaws.com',
        'team_id' => $team->id,
        'is_usable' => true,
    ]));
    $backup = $volume->scheduledBackups()->create([
        'team_id' => $team->id,
        'frequency' => 'daily',
        'save_s3' => true,
        ...$backupAttributes,
    ]);
    $backup->syncS3Storages($storages->pluck('id')->all());

    return [$backup->fresh(), $storages[0], $storages[1], $server];
}

function fakeMultiDestinationS3Disks(): void
{
    $sshDisk = Storage::fake('ssh-keys');
    $disk = Mockery::mock(FilesystemAdapter::class);
    $disk->shouldReceive('files')->zeroOrMoreTimes()->andReturn([]);
    $disk->shouldReceive('delete')->zeroOrMoreTimes()->andReturnTrue();
    Storage::shouldReceive('disk')->with('ssh-keys')->andReturn($sshDisk);
    Storage::shouldReceive('build')->zeroOrMoreTimes()->andReturn($disk);
}

it('sizes the upload parts of a large archive for providers that allow only 1000 parts', function () {
    [$backup] = createMultiDestinationVolumeBackup();
    fakeMultiDestinationS3Disks();
    fakeRemoteProcesses([
        '*du -b*' => (string) (19 * 1024 * 1024 * 1024),
        '*' => '',
    ]);

    (new VolumeBackupJob($backup))->handle();

    expect(ScheduledVolumeBackupExecution::query()->sole()->s3_uploaded)->toBeTrue();
    foreach (['first-bucket', 'second-bucket'] as $bucket) {
        Process::assertRan(fn ($process) => str_contains(remoteProcessScript($process), 'docker exec -e MC_UPLOAD_MULTIPART_SIZE='.(20 * 1024 * 1024).' ')
            && str_contains(remoteProcessScript($process), ' mc cp ')
            && str_contains(remoteProcessScript($process), "temporary/{$bucket}/"));
    }
});

it('archives locally and uploads to every destination instead of streaming', function () {
    [$backup, $first, $second] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    fakeMultiDestinationS3Disks();
    fakeRemoteProcesses([
        '*du -b*' => '128',
        '*' => '',
    ]);

    (new VolumeBackupJob($backup))->handle();

    $execution = ScheduledVolumeBackupExecution::query()->sole();
    Process::assertNotRan(fn ($process) => str_contains(remoteProcessScript($process), 'mc pipe'));
    Process::assertRan(fn ($process) => str_contains(remoteProcessScript($process), 'tar -I') && str_contains(remoteProcessScript($process), ' > '));
    Process::assertRan(fn ($process) => str_contains(remoteProcessScript($process), 'mc cp') && str_contains(remoteProcessScript($process), 'temporary/first-bucket/'));
    Process::assertRan(fn ($process) => str_contains(remoteProcessScript($process), 'mc cp') && str_contains(remoteProcessScript($process), 'temporary/second-bucket/'));
    Process::assertRan(fn ($process) => preg_match("/rm -f '[^']+\\.tar\\.gz'/", remoteProcessScript($process)) === 1);
    expect($execution->status)->toBe('success')
        ->and($execution->s3_storage_id)->toBe($first->id)
        ->and($execution->s3_uploaded)->toBeTrue()
        ->and($execution->local_storage_deleted)->toBeTrue()
        ->and($execution->s3Replicas()->orderBy('s3_storage_id')->get()->map->only(['s3_storage_id', 's3_uploaded'])->all())->toBe([
            ['s3_storage_id' => $first->id, 's3_uploaded' => true],
            ['s3_storage_id' => $second->id, 's3_uploaded' => true],
        ]);
});

it('signs each upload with the region of its destination', function () {
    [$backup, $first] = createMultiDestinationVolumeBackup();
    $first->update(['region' => 'ru-central-1']);
    fakeMultiDestinationS3Disks();
    $commands = collect();
    Process::fake(function ($process) use ($commands) {
        $commands->push(remoteProcessScript($process));

        return Process::result(output: str_contains(remoteProcessScript($process), 'du -b') ? '128' : '');
    });

    (new VolumeBackupJob($backup))->handle();

    $regionOfBucket = [];
    $region = null;
    foreach ($commands as $command) {
        if (preg_match("/-e 'MC_REGION=([^']+)'/", $command, $match)) {
            $region = $match[1];
        }
        if (preg_match("#mc cp .*'temporary/([^/']+)/#", $command, $match)) {
            $regionOfBucket[$match[1]] = $region;
        }
    }
    expect($regionOfBucket)->toBe(['first-bucket' => 'ru-central-1', 'second-bucket' => 'us-east-1']);
});

it('keeps the local archive and cleans the partial upload when one destination fails', function () {
    [$backup, $first, $second] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $backup->team->discordNotificationSettings()->update(['discord_enabled' => true, 'backup_success_discord_notifications' => true, 'backup_failure_discord_notifications' => true]);
    fakeMultiDestinationS3Disks();
    fakeRemoteProcesses([
        '*du -b*' => '128',
        '*temporary/second-bucket/*' => Process::result(errorOutput: 'access denied', exitCode: 1),
        '*' => '',
    ]);

    (new VolumeBackupJob($backup))->handle();

    $execution = ScheduledVolumeBackupExecution::query()->sole();
    $firstReplica = $execution->s3Replicas()->where('s3_storage_id', $first->id)->sole();
    $secondReplica = $execution->s3Replicas()->where('s3_storage_id', $second->id)->sole();
    Process::assertNotRan(fn ($process) => preg_match("/rm -f '[^']+\\.tar\\.gz'/", remoteProcessScript($process)) === 1);
    expect($execution->status)->toBe('success')
        ->and($execution->message)->toContain('Storage upload failed: second storage:')
        ->and($execution->s3_uploaded)->toBeFalse()
        ->and($execution->s3_cleanup_pending)->toBeFalse()
        ->and($execution->local_storage_deleted)->toBeFalse()
        ->and($firstReplica->s3_uploaded)->toBeTrue()
        ->and($firstReplica->s3_storage_deleted)->toBeFalse()
        ->and($secondReplica->s3_uploaded)->toBeFalse()
        ->and($secondReplica->s3_storage_deleted)->toBeTrue()
        ->and($secondReplica->message)->not->toBeEmpty();
    Notification::assertSentTo($backup->team, BackupSuccess::class, function (BackupSuccess $notification): bool {
        $discord = $notification->toDiscord();

        return $notification->uploadFailed
            && $notification->via($notification->backup->team) === [DiscordChannel::class]
            && $discord->title === ':cross_mark: Storage backup upload failed'
            && $discord->color === DiscordMessage::errorColor()
            && str_contains($discord->description, 'the upload to the backup storage failed')
            && str_contains($discord->description, 'second storage: ')
            && ! str_contains($discord->description, 'was successful')
            && $notification->toWebhook()['upload_failed'] === true;
    });
});

it('uploads again when the first upload to a destination fails', function () {
    [$backup] = createMultiDestinationVolumeBackup();
    fakeMultiDestinationS3Disks();
    $firstBucketUploads = 0;
    Process::fake(function ($process) use (&$firstBucketUploads) {
        $script = remoteProcessScript($process);
        if (str_contains($script, 'mc cp') && str_contains($script, 'temporary/first-bucket/') && ++$firstBucketUploads === 1) {
            return Process::result(errorOutput: 'dial tcp: connect: network is unreachable', exitCode: 1);
        }

        return Process::result(output: str_contains($script, 'du -b') ? '128' : '');
    });

    (new VolumeBackupJob($backup))->handle();

    $execution = ScheduledVolumeBackupExecution::query()->sole();
    expect($firstBucketUploads)->toBe(2)
        ->and($execution->status)->toBe('success')
        ->and($execution->message)->toBeNull()
        ->and($execution->s3_uploaded)->toBeTrue();
});

it('applies S3 retention to each destination separately', function () {
    [$backup, $first, $second, $server] = createMultiDestinationVolumeBackup([
        'retention_amount_locally' => 0,
        'retention_days_locally' => 0,
        'retention_max_storage_locally' => 0,
        'retention_amount_s3' => 1,
        'retention_days_s3' => 0,
        'retention_max_storage_s3' => 0,
    ]);
    $createExecution = function (string $name, int $daysAgo, array $uploadedTo) use ($backup, $first, $second): ScheduledVolumeBackupExecution {
        $execution = ScheduledVolumeBackupExecution::create([
            'scheduled_volume_backup_id' => $backup->id,
            's3_storage_id' => $first->id,
            'status' => 'success',
            'filename' => "/data/coolify/backups/volumes/test/{$name}.tar.gz",
            'local_storage_deleted' => true,
            'created_at' => now()->subDays($daysAgo),
        ]);
        foreach ([$first, $second] as $storage) {
            $execution->s3Replicas()->create([
                's3_storage_id' => $storage->id,
                's3_uploaded' => in_array($storage->id, $uploadedTo, true),
            ]);
        }
        $execution->refreshS3Summary();

        return $execution;
    };
    $oldest = $createExecution('oldest', 3, [$first->id]);
    $older = $createExecution('older', 2, [$first->id, $second->id]);
    $latest = $createExecution('latest', 1, [$first->id]);
    $disk = Mockery::mock();
    $disk->shouldReceive('delete')
        ->once()
        ->with(['/data/coolify/backups/volumes/test/older.tar.gz', '/data/coolify/backups/volumes/test/oldest.tar.gz'])
        ->andReturnTrue();
    Storage::shouldReceive('build')
        ->once()
        ->with(Mockery::on(fn (array $config): bool => $config['key'] === 'first-key'))
        ->andReturn($disk);
    $job = new VolumeBackupJob($backup);

    (new ReflectionClass($job))->getMethod('removeExpiredBackups')->invoke($job, $server);

    expect($oldest->fresh())->toBeNull()
        ->and($older->fresh())->not->toBeNull()
        ->and($older->s3Replicas()->where('s3_storage_id', $first->id)->sole()->s3_storage_deleted)->toBeTrue()
        ->and($older->s3Replicas()->where('s3_storage_id', $second->id)->sole()->s3_storage_deleted)->toBeFalse()
        ->and($older->fresh()->s3_storage_deleted)->toBeFalse()
        ->and($latest->s3Replicas()->where('s3_storage_id', $first->id)->sole()->s3_storage_deleted)->toBeFalse();
});

it('continues retention and execution cleanup when a replica storage is missing', function () {
    $this->freezeTime();
    [$backup, , $second, $server] = createMultiDestinationVolumeBackup([
        'retention_amount_locally' => 0,
        'retention_days_locally' => 0,
        'retention_max_storage_locally' => 0,
        'retention_amount_s3' => 0,
        'retention_days_s3' => 7,
        'retention_max_storage_s3' => 0,
    ]);
    $executions = collect([false, true])->map(function (bool $localDeleted) use ($backup, $second): ScheduledVolumeBackupExecution {
        $execution = $backup->executions()->create([
            'status' => 'success',
            'filename' => '/data/coolify/backups/volumes/test/'.($localDeleted ? 'deleted' : 'local').'.tar.gz',
            'local_storage_deleted' => $localDeleted,
        ]);
        $execution->forceFill(['created_at' => now()->subDays(10)])->save();
        $execution->s3Replicas()->create(['s3_storage_id' => null, 's3_uploaded' => true]);
        $execution->s3Replicas()->create(['s3_storage_id' => $second->id, 's3_uploaded' => true]);
        $execution->refreshS3Summary();

        return $execution;
    });
    $disk = Mockery::mock();
    $disk->shouldReceive('delete')->once()->with(Mockery::on(
        fn (array $filenames): bool => count($filenames) === 2
            && in_array($executions[0]->filename, $filenames, true)
            && in_array($executions[1]->filename, $filenames, true),
    ))->andReturnTrue();
    Storage::shouldReceive('build')->once()
        ->with(Mockery::on(fn (array $config): bool => $config['key'] === 'second-key'))
        ->andReturn($disk);
    $job = new VolumeBackupJob($backup);

    (new ReflectionClass($job))->getMethod('removeExpiredBackups')->invoke($job, $server);

    expect($executions[0]->fresh()->s3_storage_deleted)->toBeTrue()
        ->and($executions[0]->s3Replicas()->where('s3_storage_deleted', false)->count())->toBe(0);
    $this->assertModelMissing($executions[1]);
});

it('cleans an interrupted upload from every destination whose copy did not finish', function () {
    [$backup, $first, $second] = createMultiDestinationVolumeBackup();
    $execution = ScheduledVolumeBackupExecution::create([
        'scheduled_volume_backup_id' => $backup->id,
        's3_storage_id' => $first->id,
        'status' => 'failed',
        'filename' => '/data/coolify/backups/volumes/test/interrupted.tar.gz',
        's3_cleanup_pending' => true,
    ]);
    $uploaded = $execution->s3Replicas()->create(['s3_storage_id' => $first->id, 's3_uploaded' => true]);
    $interrupted = $execution->s3Replicas()->create(['s3_storage_id' => $second->id]);
    $withoutStorage = $execution->s3Replicas()->create(['s3_storage_id' => null, 's3_uploaded' => false]);
    $disk = Mockery::mock();
    $disk->shouldReceive('delete')->once()->with(['/data/coolify/backups/volumes/test/interrupted.tar.gz'])->andReturnTrue();
    Storage::shouldReceive('build')
        ->once()
        ->with(Mockery::on(fn (array $config): bool => $config['key'] === 'second-key'))
        ->andReturn($disk);

    VolumeBackupRecoveryJob::cleanupS3Upload($execution);

    expect($execution->fresh()->s3_cleanup_pending)->toBeFalse()
        ->and($uploaded->fresh()->s3_storage_deleted)->toBeFalse()
        ->and($interrupted->fresh()->s3_storage_deleted)->toBeTrue()
        ->and($withoutStorage->fresh()->s3_storage_deleted)->toBeTrue();
});

it('keeps the cleanup pending when one destination cannot delete the partial upload', function () {
    [$backup, $first, $second] = createMultiDestinationVolumeBackup();
    $execution = ScheduledVolumeBackupExecution::create([
        'scheduled_volume_backup_id' => $backup->id,
        's3_storage_id' => $first->id,
        'status' => 'failed',
        'filename' => '/data/coolify/backups/volumes/test/interrupted.tar.gz',
        's3_cleanup_pending' => true,
    ]);
    $failing = $execution->s3Replicas()->create(['s3_storage_id' => $first->id, 's3_uploaded' => false]);
    $cleaned = $execution->s3Replicas()->create(['s3_storage_id' => $second->id, 's3_uploaded' => false]);
    $failingDisk = Mockery::mock();
    $failingDisk->shouldReceive('delete')->once()->andReturnFalse();
    $cleanedDisk = Mockery::mock();
    $cleanedDisk->shouldReceive('delete')->once()->andReturnTrue();
    Storage::shouldReceive('build')->with(Mockery::on(fn (array $config): bool => $config['key'] === 'first-key'))->andReturn($failingDisk);
    Storage::shouldReceive('build')->with(Mockery::on(fn (array $config): bool => $config['key'] === 'second-key'))->andReturn($cleanedDisk);

    expect(fn () => VolumeBackupRecoveryJob::cleanupS3Upload($execution))->toThrow(RuntimeException::class);

    expect($execution->fresh()->s3_cleanup_pending)->toBeTrue()
        ->and($failing->fresh()->s3_storage_deleted)->toBeFalse()
        ->and($cleaned->fresh()->s3_storage_deleted)->toBeTrue();
});

it('moves the primary destination to a remaining storage when the primary storage is deleted', function () {
    [$backup, $first, $second] = createMultiDestinationVolumeBackup();
    $execution = ScheduledVolumeBackupExecution::create([
        'scheduled_volume_backup_id' => $backup->id,
        's3_storage_id' => $first->id,
        'status' => 'success',
        'filename' => '/data/coolify/backups/volumes/test/archive.tar.gz',
    ]);
    $execution->s3Replicas()->create(['s3_storage_id' => $first->id, 's3_uploaded' => true]);
    $execution->s3Replicas()->create(['s3_storage_id' => $second->id, 's3_uploaded' => true]);
    $execution->refreshS3Summary();

    expect($backup->s3_storage_id)->toBe($first->id);

    $first->delete();

    $backup->refresh();
    expect($backup->save_s3)->toBeTrue()
        ->and($backup->s3_storage_id)->toBe($second->id)
        ->and($backup->s3Storages()->pluck('s3_storages.id')->all())->toBe([$second->id])
        ->and($execution->fresh()->s3_storage_deleted)->toBeFalse()
        ->and($execution->hasLiveS3Copies())->toBeTrue();
});

it('preserves the schedule and uploaded replica when its S3 storage is unavailable', function () {
    [$backup] = createMultiDestinationVolumeBackup();
    $execution = ScheduledVolumeBackupExecution::create([
        'scheduled_volume_backup_id' => $backup->id,
        'status' => 'success',
        'filename' => '/data/coolify/backups/volumes/test/archive.tar.gz',
        'local_storage_deleted' => true,
    ]);
    $replica = $execution->s3Replicas()->create([
        's3_storage_id' => null,
        's3_uploaded' => true,
        's3_storage_deleted' => false,
    ]);
    $execution->refreshS3Summary();

    expect(fn () => (new DeleteScheduledVolumeBackup)->handle($backup, deleteLocalArchives: false))
        ->toThrow(RuntimeException::class, 'The S3 storage used by an existing backup is unavailable.');

    expect($backup->fresh())->not->toBeNull();
    expect($replica->fresh()->s3_storage_deleted)->toBeFalse();
    expect($execution->fresh()->s3_storage_deleted)->toBeFalse();
    expect($execution->hasLiveS3Copies())->toBeTrue();
});

it('rolls back all backup detachment changes when an execution update fails', function () {
    [$backup, $storage] = createMultiDestinationVolumeBackup();
    $backup->syncS3Storages([$storage->id]);
    $databaseBackup = ScheduledDatabaseBackup::create([
        'frequency' => 'daily',
        'save_s3' => true,
        'database_type' => 'App\\Models\\StandalonePostgresql',
        'database_id' => 1,
        'team_id' => $storage->team_id,
    ]);
    $databaseBackup->syncS3Storages([$storage->id]);
    $databaseExecution = $databaseBackup->executions()->create([
        'uuid' => 'rollback-database',
        'database_name' => 'app',
        'status' => 'success',
        's3_uploaded' => true,
    ]);
    $databaseReplica = $databaseExecution->s3Replicas()->create([
        's3_storage_id' => $storage->id,
        's3_uploaded' => true,
    ]);
    $execution = ScheduledVolumeBackupExecution::create([
        'scheduled_volume_backup_id' => $backup->id,
        's3_storage_id' => $storage->id,
        'status' => 'failed',
        's3_cleanup_pending' => true,
    ]);
    $replica = $execution->s3Replicas()->create([
        's3_storage_id' => $storage->id,
        's3_uploaded' => false,
    ]);
    Event::listen('eloquent.updating: '.ScheduledVolumeBackupExecution::class, function (): void {
        throw new RuntimeException('Execution update failed');
    });

    expect(fn () => $storage->delete())->toThrow(RuntimeException::class, 'Execution update failed');

    $this->assertModelExists($storage);
    foreach ([$databaseBackup, $backup] as $schedule) {
        expect($schedule->fresh()->s3_storage_id)->toBe($storage->id)
            ->and((bool) $schedule->fresh()->save_s3)->toBeTrue()
            ->and($schedule->s3Storages()->pluck('s3_storages.id')->all())->toBe([$storage->id]);
    }
    expect($databaseReplica->fresh()->s3_storage_deleted)->toBeFalse()
        ->and($databaseExecution->fresh()->s3_storage_deleted)->toBeFalse()
        ->and($replica->fresh()->s3_storage_deleted)->toBeFalse()
        ->and($execution->fresh()->s3_cleanup_pending)->toBeTrue();
});

it('retries delivery of the saved incremental snapshot without capturing the volume twice', function () {
    [$backup, $primary, $secondary] = createMultiDestinationVolumeBackup(['backup_mode' => 'incremental']);
    config(['constants.coolify.restic_backup_password' => str_repeat('x', 64)]);
    $sourceId = str_repeat('a', 64);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    $runner->shouldReceive('initialize')->once();
    $runner->shouldReceive('capture')->once()->andReturn(['id' => $sourceId, 'size' => 123, 'partial' => false]);
    $runner->shouldReceive('copy')->once()->andThrow(new RuntimeException('S3 offline'));
    $runner->shouldReceive('copy')->once()->andReturn($sourceId);
    app()->instance(RunIncrementalVolumeBackup::class, $runner);

    (new VolumeBackupJob($backup))->handle();
    $entry = $backup->executions()->sole();
    expect($entry->canRetryDelivery())->toBeTrue()
        ->and($entry->filename)->toBeNull()
        ->and($entry->isDownloadable())->toBeFalse()
        ->and($entry->s3Replicas->firstWhere('s3_storage_id', $primary->id)->snapshot_id)->toBe($sourceId);

    (new VolumeBackupJob($backup->fresh(), null, $entry->id))->handle();

    $entry = $backup->executions()->sole();
    expect($entry->snapshot_id)->toBe($sourceId)
        ->and($entry->message)->toBeNull()
        ->and($entry->canRetryDelivery())->toBeFalse()
        ->and($entry->s3Replicas->firstWhere('s3_storage_id', $secondary->id)->snapshot_id)->toBe($sourceId);
});

it('records incomplete snapshots without reporting a usable delivery', function () {
    [$backup] = createMultiDestinationVolumeBackup(['backup_mode' => 'incremental']);
    config(['constants.coolify.restic_backup_password' => str_repeat('x', 64)]);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    $runner->shouldReceive('initialize')->once();
    $runner->shouldReceive('capture')->once()->andReturn(['id' => str_repeat('e', 64), 'size' => 123, 'partial' => true]);
    $runner->shouldNotReceive('copy');
    app()->instance(RunIncrementalVolumeBackup::class, $runner);

    (new VolumeBackupJob($backup))->handle();

    $entry = $backup->executions()->sole();
    expect($entry->status)->toBe('failed')
        ->and($entry->source_incomplete)->toBeTrue()
        ->and($entry->canRetryDelivery())->toBeFalse()
        ->and($entry->hasLiveS3Copies())->toBeFalse();
});

it('retains the last good snapshot when a new capture is incomplete', function () {
    [$backup] = createMultiDestinationVolumeBackup(['backup_mode' => 'incremental', 'retention_amount_s3' => 1]);
    config(['constants.coolify.restic_backup_password' => str_repeat('x', 64)]);
    $good = str_repeat('a', 64);
    $partial = str_repeat('b', 64);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    $runner->shouldReceive('initialize')->twice();
    $runner->shouldReceive('capture')->twice()->andReturn(
        ['id' => $good, 'size' => 123, 'partial' => false],
        ['id' => $partial, 'size' => 32, 'partial' => true],
    );
    $runner->shouldReceive('copy')->once()->andReturn($good);
    $runner->shouldNotReceive('forget');
    app()->instance(RunIncrementalVolumeBackup::class, $runner);

    (new VolumeBackupJob($backup))->handle();
    (new VolumeBackupJob($backup->fresh()))->handle();

    expect($backup->executions()->where('snapshot_id', $good)->sole()->hasLiveS3Copies())->toBeTrue();
});

it('retains the last good replica when the following delivery fails', function () {
    [$backup, $primary, $secondary] = createMultiDestinationVolumeBackup(['backup_mode' => 'incremental', 'retention_amount_s3' => 1]);
    config(['constants.coolify.restic_backup_password' => str_repeat('x', 64)]);
    $first = str_repeat('a', 64);
    $second = str_repeat('b', 64);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    $runner->shouldReceive('initialize')->twice();
    $runner->shouldReceive('capture')->twice()->andReturn(
        ['id' => $first, 'size' => 123, 'partial' => false],
        ['id' => $second, 'size' => 32, 'partial' => false],
    );
    $runner->shouldReceive('copy')->once()->andReturn($first);
    $runner->shouldReceive('copy')->once()->andThrow(new RuntimeException('S3 offline'));
    $runner->shouldReceive('prune')->once();
    $runner->shouldReceive('forget')->once()->withArgs(
        fn ($server, $storage, $path, $password, $name, $deadline, $ids) => $storage->id === $primary->id && $ids === [$first],
    );
    app()->instance(RunIncrementalVolumeBackup::class, $runner);

    (new VolumeBackupJob($backup))->handle();
    (new VolumeBackupJob($backup->fresh()))->handle();

    $firstRun = $backup->executions()->where('snapshot_id', $first)->sole();
    expect($firstRun->s3Replicas->firstWhere('s3_storage_id', $primary->id)->s3_storage_deleted)->toBeTrue()
        ->and($firstRun->s3Replicas->firstWhere('s3_storage_id', $secondary->id)->s3_storage_deleted)->toBeFalse();
});

it('expires an abandoned weekly primary repository that never reported a snapshot', function () {
    [$backup, $primary, $secondary] = createMultiDestinationVolumeBackup(['backup_mode' => 'incremental']);
    $master = str_repeat('x', 64);
    config(['constants.coolify.restic_backup_password' => $master, 'constants.coolify.restic_backup_weekly' => true]);
    $oldPath = RunIncrementalVolumeBackup::repositoryPath($backup->uuid, $primary->uuid, hash_hmac('sha256', $backup->uuid, $master), now()->subWeeks(6));
    $old = $backup->executions()->create([
        'backup_mode' => 'incremental', 'status' => 'failed', 'repository_path' => $oldPath, 's3_storage_id' => $primary->id,
    ]);
    $old->s3Replicas()->create(['s3_storage_id' => $primary->id]);
    $old->s3Replicas()->create(['s3_storage_id' => $secondary->id]);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    $runner->shouldReceive('initialize')->once();
    $runner->shouldReceive('capture')->once()->andReturn(['id' => str_repeat('a', 64), 'size' => 123, 'partial' => false]);
    $runner->shouldReceive('copy')->once()->andReturn(str_repeat('a', 64));
    $runner->shouldReceive('expireWeek')->once()->withArgs(
        fn ($server, $storage, $path) => $storage->id === $primary->id && $path === $oldPath,
    );
    app()->instance(RunIncrementalVolumeBackup::class, $runner);

    (new VolumeBackupJob($backup))->handle();

    expect($old->s3Replicas()->where('s3_storage_id', $primary->id)->sole()->s3_storage_deleted)->toBeTrue()
        ->and($old->s3Replicas()->where('s3_storage_id', $secondary->id)->sole()->s3_storage_deleted)->toBeFalse();
});

it('records forgotten snapshots before retrying pack reclamation', function () {
    [$backup, $primary] = createMultiDestinationVolumeBackup(['backup_mode' => 'incremental', 'retention_amount_s3' => 1]);
    $backup->syncS3Storages([$primary->id]);
    config(['constants.coolify.restic_backup_password' => str_repeat('x', 64)]);
    $first = str_repeat('a', 64);
    $second = str_repeat('b', 64);
    $third = str_repeat('c', 64);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    $runner->shouldReceive('initialize')->times(3);
    $runner->shouldReceive('capture')->times(3)->andReturn(
        ['id' => $first, 'size' => 123, 'partial' => false],
        ['id' => $second, 'size' => 32, 'partial' => false],
        ['id' => $third, 'size' => 32, 'partial' => false],
    );
    $runner->shouldReceive('forget')->once()->withArgs(fn (...$args) => end($args) === [$first]);
    $runner->shouldReceive('forget')->once()->withArgs(fn (...$args) => end($args) === [$second]);
    $runner->shouldReceive('prune')->once()->andThrow(new RuntimeException('deadline'));
    $runner->shouldReceive('prune')->once();
    app()->instance(RunIncrementalVolumeBackup::class, $runner);

    (new VolumeBackupJob($backup))->handle();
    (new VolumeBackupJob($backup->fresh()))->handle();

    $oldReplica = $backup->executions()->where('snapshot_id', $first)->sole()->s3Replicas()->sole();
    expect($oldReplica->s3_storage_deleted)->toBeTrue()
        ->and($oldReplica->prune_pending)->toBeTrue()
        ->and($backup->executions()->where('snapshot_id', $second)->sole()->message)->toContain('Snapshot retention failed');

    (new VolumeBackupJob($backup->fresh()))->handle();

    expect($oldReplica->fresh()->prune_pending)->toBeFalse();
});

it('recovers a usable primary receipt when the worker dies during delivery', function () {
    [$backup, $primary, $secondary] = createMultiDestinationVolumeBackup(['backup_mode' => 'incremental']);
    $id = str_repeat('5', 64);
    $entry = $backup->executions()->create([
        'backup_mode' => 'incremental', 'status' => 'running', 'snapshot_id' => $id,
        's3_storage_id' => $primary->id, 'local_storage_deleted' => true,
    ]);
    $entry->s3Replicas()->create(['s3_storage_id' => $primary->id, 'snapshot_id' => $id, 's3_uploaded' => true]);
    $entry->s3Replicas()->create(['s3_storage_id' => $secondary->id]);

    (new VolumeBackupJob($backup))->failed(new RuntimeException('worker timed out'));

    expect($entry->fresh()->canRetryDelivery())->toBeTrue();
});

it('reschedules only delivery of a saved snapshot when draining a Horizon worker', function () {
    Bus::fake();
    [$backup, $primary, $secondary] = createMultiDestinationVolumeBackup(['backup_mode' => 'incremental']);
    $id = str_repeat('5', 64);
    $entry = $backup->executions()->create([
        'backup_mode' => 'incremental', 'status' => 'running', 'snapshot_id' => $id,
        's3_storage_id' => $primary->id, 'local_storage_deleted' => true,
    ]);
    $entry->s3Replicas()->create(['s3_storage_id' => $primary->id, 'snapshot_id' => $id, 's3_uploaded' => true]);
    $entry->s3Replicas()->create(['s3_storage_id' => $secondary->id]);
    $drainer = app(HorizonNodeDrainer::class);
    $restart = new ReflectionMethod($drainer, 'restartCronRun');

    $restart->invoke($drainer, [
        'kind' => 'volume-backup', 'resource' => 'app-data', 'execution' => $entry,
        'restart' => fn () => throw new RuntimeException('An existing snapshot must not be captured again'),
    ]);

    Bus::assertDispatched(VolumeBackupJob::class, fn ($job) => $job->retryExecutionId === $entry->id);
    expect($entry->fresh()->canRetryDelivery())->toBeTrue();
});

<?php

use App\Actions\Shared\DeleteScheduledVolumeBackup;
use App\Actions\Shared\PruneVolumeBackups;
use App\Actions\Shared\RunIncrementalVolumeBackup;
use App\Jobs\VolumeBackupJob;
use App\Jobs\VolumeBackupRecoveryJob;
use App\Livewire\Project\Shared\Storages\VolumeBackups;
use App\Models\Application;
use App\Models\Environment;
use App\Models\InstanceSettings;
use App\Models\LocalPersistentVolume;
use App\Models\PrivateKey;
use App\Models\Project;
use App\Models\S3Storage;
use App\Models\ScheduledDatabaseBackup;
use App\Models\ScheduledJobDelivery;
use App\Models\ScheduledVolumeBackup;
use App\Models\ScheduledVolumeBackupExecution;
use App\Models\Server;
use App\Models\StandaloneDocker;
use App\Models\Team;
use App\Models\User;
use App\Models\VolumeBackupS3Replica;
use App\Notifications\Channels\DiscordChannel;
use App\Notifications\Dto\DiscordMessage;
use App\Notifications\VolumeBackup\BackupFailed;
use App\Notifications\VolumeBackup\BackupSuccess;
use App\Services\HorizonNodeDrainer;
use App\Services\ScheduledJobDeliveryService;
use Aws\Command;
use Aws\Exception\AwsException;
use Aws\Result;
use Aws\S3\S3Client;
use GuzzleHttp\Psr7\Response;
use Illuminate\Filesystem\AwsS3V3Adapter;
use Illuminate\Filesystem\FilesystemAdapter;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Support\Facades\Bus;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Event;
use Illuminate\Support\Facades\Notification;
use Illuminate\Support\Facades\Process;
use Illuminate\Support\Facades\Storage;
use Illuminate\Support\Sleep;
use Livewire\Livewire;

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

function fakeMultiDestinationS3Client(): S3Client
{
    $client = Mockery::mock(S3Client::class);
    $client->shouldReceive('getObjectLockConfiguration')->byDefault()->andReturn(new Result);
    $client->shouldReceive('listObjectsV2')->byDefault()->andReturn(new Result);

    return $client;
}

function fakeMultiDestinationS3Disks(): FilesystemAdapter
{
    $sshDisk = Storage::fake('ssh-keys');
    $disk = Mockery::mock(FilesystemAdapter::class);
    $disk->shouldReceive('getClient')->byDefault()->andReturn(fakeMultiDestinationS3Client());
    $disk->shouldReceive('delete')->zeroOrMoreTimes()->andReturnTrue();
    Storage::shouldReceive('disk')->with('ssh-keys')->andReturn($sshDisk);
    Storage::shouldReceive('build')->zeroOrMoreTimes()->andReturn($disk);

    return $disk;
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

it('streams one full archive directly to all eligible destinations when local copies are off', function () {
    [$backup, $first, $second] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    fakeMultiDestinationS3Disks();
    fakeRemoteProcesses([
        '*relay_archive*' => "size=128\n{$first->id}=128\n{$second->id}=128",
        '*' => '',
    ]);

    (new VolumeBackupJob($backup))->handle();

    $execution = ScheduledVolumeBackupExecution::query()->sole();
    Process::assertNotRan(fn ($process) => str_contains(remoteProcessScript($process), 'du -b')
        || str_contains(remoteProcessScript($process), 'mc cp'));
    Process::assertRan(fn ($process) => str_contains(remoteProcessScript($process), 'relay_archive')
        && substr_count(remoteProcessScript($process), 'tar -I') === 1
        && str_contains(remoteProcessScript($process), 'first-bucket')
        && str_contains(remoteProcessScript($process), 'second-bucket'));
    expect($execution->status)->toBe('success')
        ->and($execution->size)->toBe(128)
        ->and($execution->local_storage_deleted)->toBeTrue()
        ->and($execution->s3Replicas()->where('s3_uploaded', true)->count())->toBe(2);
});

it('retries delivery of the saved archive without mounting its source or replacing a confirmed object', function (bool $alreadyStored) {
    [$backup, $source, $target] = createMultiDestinationVolumeBackup(['disable_local_backup' => true, 'timeout' => 60]);
    $source->update(['endpoint' => 'https://8.8.8.8']);
    $target->update(['endpoint' => 'https://8.8.8.8']);
    $entry = $backup->executions()->create([
        'status' => 'success', 'filename' => '/data/coolify/backups/base.tar.gz', 'archive_period' => 'weekly-test',
        'archive_streamed' => true, 'local_storage_deleted' => true, 'size' => 128, 's3_uploaded' => false,
    ]);
    $from = 'data/coolify/backups/base-source.tar.gz';
    $to = 'data/coolify/backups/base-target.tar.gz';
    $entry->s3Replicas()->create(['s3_storage_id' => $source->id, 'object_path' => '/'.$from, 's3_uploaded' => true]);
    $missing = $entry->s3Replicas()->create([
        's3_storage_id' => $target->id, 'object_path' => '/'.$to, 's3_uploaded' => false, 's3_storage_deleted' => true,
    ]);
    $disk = fakeMultiDestinationS3Disks();
    $client = fakeMultiDestinationS3Client();
    $disk->shouldReceive('getClient')->andReturn($client);
    $client->shouldReceive('listObjectsV2')->once()
        ->with(['Bucket' => $target->bucket, 'Prefix' => $to, 'MaxKeys' => 1])
        ->andReturn(new Result($alreadyStored ? ['Contents' => [['Key' => $to, 'Size' => 128]]] : []));
    $client->shouldReceive('listObjectsV2')->times($alreadyStored ? 0 : 1)
        ->with(['Bucket' => $source->bucket, 'Prefix' => $from, 'MaxKeys' => 1])
        ->andReturn(new Result(['Contents' => [['Key' => $from, 'Size' => 128]]]));
    fakeRemoteProcesses([
        '*relay_archive*' => "size=128\n{$target->id}=128",
        '*' => '',
    ]);

    expect($entry->canRetryDelivery())->toBeTrue();
    (new VolumeBackupJob($backup, retryExecutionId: $entry->id))->handle();

    expect($backup->executions()->count())->toBe(1)
        ->and($entry->refresh()->canRetryDelivery())->toBeFalse()
        ->and($entry->s3_uploaded)->toBeTrue()
        ->and($missing->refresh()->s3_uploaded)->toBeTrue()
        ->and($missing->s3_storage_deleted)->toBeFalse();
    Process::assertNotRan(fn ($process) => str_contains(remoteProcessScript($process), ':/volume:ro')
        || str_contains(remoteProcessScript($process), 'tar -I'));
    if ($alreadyStored) {
        Process::assertNothingRan();
    } else {
        Process::assertRan(fn ($process) => $process->timeout <= 60 && str_contains(remoteProcessScript($process), 'mc cat')
            && str_contains(remoteProcessScript($process), $source->bucket.'/'.$from)
            && str_contains(remoteProcessScript($process), $target->bucket.'/'.$to));
    }
})->with(['missed upload' => [false], 'object committed before the previous worker stopped' => [true]]);

it('waits for the full archive in a destination before retrying its differential', function () {
    [$backup, $source, $target] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $base = $backup->executions()->create([
        'status' => 'success', 'filename' => '/data/coolify/backups/base.tar.gz', 'archive_period' => 'weekly-test',
        'archive_streamed' => true, 'local_storage_deleted' => true, 'size' => 128, 's3_uploaded' => false,
    ]);
    $entry = $backup->executions()->create([
        'status' => 'success', 'filename' => '/data/coolify/backups/delta.tar.gz', 'archive_period' => 'weekly-test',
        'archive_base_id' => $base->id, 'archive_streamed' => true, 'local_storage_deleted' => true, 'size' => 64, 's3_uploaded' => false,
    ]);
    $entry->s3Replicas()->create([
        's3_storage_id' => $source->id, 'object_path' => '/data/coolify/backups/delta-source.tar.gz', 's3_uploaded' => true,
    ]);
    $missing = $entry->s3Replicas()->create([
        's3_storage_id' => $target->id, 'object_path' => '/data/coolify/backups/delta-target.tar.gz', 's3_uploaded' => false,
    ]);
    fakeRemoteProcesses([]);

    (new VolumeBackupJob($backup, retryExecutionId: $entry->id))->handle();

    Process::assertNothingRan();
    expect($entry->refresh()->canRetryDelivery())->toBeTrue()
        ->and($missing->refresh()->message)->toContain('needs the full archive');
});

it('offers retry in an application history containing only archives', function () {
    [$backup, $source, $target] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $entry = $backup->executions()->create([
        'status' => 'success', 'filename' => '/data/coolify/backups/base.tar.gz',
        'archive_streamed' => true, 'local_storage_deleted' => true, 'size' => 128, 's3_uploaded' => false,
    ]);
    $entry->s3Replicas()->create([
        's3_storage_id' => $source->id, 'object_path' => '/data/coolify/backups/base-source.tar.gz', 's3_uploaded' => true,
    ]);
    $entry->s3Replicas()->create([
        's3_storage_id' => $target->id, 'object_path' => '/data/coolify/backups/base-target.tar.gz', 's3_uploaded' => false,
    ]);
    $user = User::factory()->create();
    $user->teams()->attach($backup->team, ['role' => 'owner']);
    $this->actingAs($user);
    session(['currentTeam' => $backup->team]);
    Bus::fake([VolumeBackupJob::class]);

    $history = Livewire::test(VolumeBackups::class, [
        'storage' => $backup->backupable, 'resource' => $backup->targetResource(), 'section' => 'executions',
    ]);
    $history->call('retryDelivery', $entry->id)->assertDispatched('success');
    Bus::assertDispatched(VolumeBackupJob::class, fn ($job) => $job->retryExecutionId === $entry->id);
    $history->assertSee('Retry delivery');
});

it('retries a skipped differential once its full copy is reconciled', function () {
    $this->freezeTime();
    [$backup, $source, $target] = createMultiDestinationVolumeBackup([
        'backup_mode' => 'incremental', 'full_backup_frequency' => 'weekly', 'disable_local_backup' => true,
    ]);
    $source->update(['endpoint' => 'https://8.8.8.8']);
    $target->update(['endpoint' => 'https://8.8.8.8']);
    $objects = [];
    $disk = fakeMultiDestinationS3Disks();
    $client = fakeMultiDestinationS3Client();
    $disk->shouldReceive('getClient')->andReturn($client);
    $client->shouldReceive('listObjectsV2')->andReturnUsing(function ($request) use (&$objects) {
        $size = $objects[$request['Bucket']][$request['Prefix']] ?? null;

        return new Result($size === null ? [] : ['Contents' => [['Key' => $request['Prefix'], 'Size' => $size]]]);
    });
    fakeRemoteProcesses([
        '*relay_archive*' => "size=128\n{$source->id}=128",
        '*cat */result*' => "size=128\ndone=1\ncaptured_at=100\nchecked_at=705",
        '*' => '',
    ]);
    (new VolumeBackupJob($backup))->handle();
    $base = $backup->executions()->sole();
    $sourceKey = ltrim($base->s3Replicas()->where('s3_storage_id', $source->id)->sole()->object_path, '/');
    $objects[$source->bucket][$sourceKey] = 128;

    fakeRemoteProcesses([
        '*echo remote*' => 'remote',
        '*relay_archive*' => "size=64\n{$source->id}=64",
        '*cat */result*' => "size=64\ndone=1\ncaptured_at=100\nchecked_at=705",
        '*' => '',
    ]);
    (new VolumeBackupJob($backup))->handle();
    $delta = $backup->executions()->whereKeyNot($base->id)->sole();
    $skipped = $delta->s3Replicas()->where('s3_storage_id', $target->id)->sole();
    expect($delta->archive_base_id)->toBe($base->id)
        ->and($skipped->message)->toContain('The full archive is required');

    $targetKey = ltrim($base->s3Replicas()->where('s3_storage_id', $target->id)->sole()->object_path, '/');
    $objects[$target->bucket][$targetKey] = 128;
    (new VolumeBackupJob($backup, retryExecutionId: $base->id))->handle();

    expect($base->fresh()->s3_uploaded)->toBeTrue();
    expect($delta->fresh()->canRetryDelivery())->toBeTrue();
});

it('keeps the retry receipt and its aggregate consistent if the worker stops', function () {
    [$backup, $source, $target] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $source->update(['endpoint' => 'https://8.8.8.8']);
    $target->update(['endpoint' => 'https://8.8.8.8']);
    $entry = $backup->executions()->create([
        'status' => 'success', 'filename' => '/data/coolify/backups/base.tar.gz', 'archive_period' => 'weekly-test',
        'archive_streamed' => true, 'local_storage_deleted' => true, 'size' => 128, 's3_uploaded' => false,
    ]);
    $from = 'data/coolify/backups/base-source.tar.gz';
    $to = 'data/coolify/backups/base-target.tar.gz';
    $entry->s3Replicas()->create(['s3_storage_id' => $source->id, 'object_path' => '/'.$from, 's3_uploaded' => true]);
    $missing = $entry->s3Replicas()->create([
        's3_storage_id' => $target->id, 'object_path' => '/'.$to, 's3_uploaded' => false, 's3_storage_deleted' => true,
    ]);
    $disk = fakeMultiDestinationS3Disks();
    $client = fakeMultiDestinationS3Client();
    $disk->shouldReceive('getClient')->andReturn($client);
    $client->shouldReceive('listObjectsV2')->twice()
        ->with(['Bucket' => $target->bucket, 'Prefix' => $to, 'MaxKeys' => 1])
        ->andReturn(new Result(['Contents' => [['Key' => $to, 'Size' => 128]]]));
    fakeRemoteProcesses([
        '*relay_archive*' => "size=128\n{$target->id}=128",
        '*' => '',
    ]);

    $once = true;
    Event::listen('eloquent.updating: '.ScheduledVolumeBackupExecution::class, function ($receipt) use (&$once) {
        if ($once && $receipt->isDirty('s3_uploaded') && $receipt->s3_uploaded) {
            $once = false;
            throw new RuntimeException('worker stopped before saving aggregate');
        }
    });
    $newJob = fn () => new VolumeBackupJob($backup->fresh(), retryExecutionId: $entry->id);
    $newJob()->handle();
    expect($missing->fresh()->s3_uploaded)->toBeFalse()
        ->and($entry->fresh()->s3_uploaded)->toBeFalse()
        ->and($entry->canRetryDelivery())->toBeTrue();
    $newJob()->handle();
    expect($missing->fresh()->s3_uploaded)->toBeTrue()
        ->and($entry->fresh()->s3_uploaded)->toBeTrue();
});

it('uses a readable copy when listing succeeds at an unreadable source', function () {
    [$backup, $source, $target] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $source->update(['endpoint' => 'https://8.8.8.8']);
    $target->update(['endpoint' => 'https://8.8.8.8']);
    $entry = $backup->executions()->create([
        'status' => 'success', 'filename' => '/data/coolify/backups/base.tar.gz', 'archive_period' => 'weekly-test',
        'archive_streamed' => true, 'local_storage_deleted' => true, 'size' => 128, 's3_uploaded' => false,
    ]);
    $from = 'data/coolify/backups/base-source.tar.gz';
    $to = 'data/coolify/backups/base-target.tar.gz';
    $entry->s3Replicas()->create(['s3_storage_id' => $source->id, 'object_path' => '/'.$from, 's3_uploaded' => true]);
    $missing = $entry->s3Replicas()->create([
        's3_storage_id' => $target->id, 'object_path' => '/'.$to, 's3_uploaded' => false, 's3_storage_deleted' => true,
    ]);
    $alternate = $source->replicate();
    $alternate->forceFill(['uuid' => new_public_id(), 'name' => 'readable source', 'bucket' => 'readable-bucket'])->save();
    $entry->s3Replicas()->create(['s3_storage_id' => $alternate->id, 'object_path' => '/alternate.tar.gz', 's3_uploaded' => true]);
    $disk = fakeMultiDestinationS3Disks();
    $client = fakeMultiDestinationS3Client();
    $disk->shouldReceive('getClient')->andReturn($client);
    $client->shouldReceive('listObjectsV2')->twice()
        ->with(['Bucket' => $target->bucket, 'Prefix' => $to, 'MaxKeys' => 1])
        ->andReturn(new Result);
    $client->shouldReceive('listObjectsV2')->times(1)
        ->with(['Bucket' => $source->bucket, 'Prefix' => $from, 'MaxKeys' => 1])
        ->andReturn(new Result(['Contents' => [['Key' => $from, 'Size' => 128]]]));
    $client->shouldReceive('listObjectsV2')->with(['Bucket' => $alternate->bucket, 'Prefix' => 'alternate.tar.gz', 'MaxKeys' => 1])
        ->andReturn(new Result(['Contents' => [['Key' => 'alternate.tar.gz', 'Size' => 128]]]));
    fakeRemoteProcesses([
        '*mc cat*first-bucket*' => Process::result(errorOutput: 'Access denied to GetObject', exitCode: 1),
        '*relay_archive*' => "size=128\n{$target->id}=128",
        '*' => '',
    ]);
    (new VolumeBackupJob($backup, retryExecutionId: $entry->id))->handle();
    expect($missing->fresh()->message)->toBeNull();
    expect($missing->fresh()->s3_uploaded)->toBeTrue();
});

it('retains a pending archive delivery until the late object can be confirmed', function (string $receiptState, bool $additionalDestination) {
    [$backup, $source, $target] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $source->update(['endpoint' => 'https://8.8.8.8']);
    $target->update(['endpoint' => 'https://8.8.8.8']);
    $entry = $backup->executions()->create([
        'status' => 'success', 'filename' => '/data/coolify/backups/base.tar.gz', 'archive_period' => 'weekly-test',
        'archive_streamed' => true, 'local_storage_deleted' => true, 'size' => 128, 's3_uploaded' => false,
    ]);
    $from = 'data/coolify/backups/base-source.tar.gz';
    $to = 'data/coolify/backups/base-target.tar.gz';
    $entry->s3Replicas()->create(['s3_storage_id' => $source->id, 'object_path' => '/'.$from, 's3_uploaded' => true]);
    $missing = $entry->s3Replicas()->create([
        's3_storage_id' => $target->id, 'object_path' => '/'.$to, 's3_uploaded' => false, 's3_storage_deleted' => true,
    ]);
    if ($additionalDestination) {
        $other = $target->replicate();
        $other->forceFill(['uuid' => new_public_id(), 'name' => 'third storage', 'bucket' => 'third-bucket'])->save();
        $backup->syncS3Storages([$source->id, $target->id, $other->id]);
        $entry->s3Replicas()->create([
            's3_storage_id' => $other->id, 'object_path' => '/third.tar.gz',
            's3_uploaded' => false, 's3_storage_deleted' => true,
        ]);
    }

    $disk = fakeMultiDestinationS3Disks();
    $client = fakeMultiDestinationS3Client();
    $disk->shouldReceive('getClient')->andReturn($client);
    $client->shouldReceive('listObjectsV2')->times(4)
        ->with(['Bucket' => $target->bucket, 'Prefix' => $to, 'MaxKeys' => 1])
        ->andReturn(new Result, new Result, new Result, new Result(['Contents' => [['Key' => $to, 'Size' => 128]]]));
    $client->shouldReceive('listObjectsV2')->times(1)
        ->with(['Bucket' => $source->bucket, 'Prefix' => $from, 'MaxKeys' => 1])
        ->andReturn(new Result(['Contents' => [['Key' => $from, 'Size' => 128]]]));
    $receipt = match ($receiptState) {
        'missing' => 'checked_at='.time(),
        'exited' => "size=128\ncaptured_at=100\nchecked_at=105\ndone=1",
        default => "size=128\ncaptured_at=100\nchecked_at=105",
    };
    $targetCommitted = false;
    fakeRemoteProcesses([
        '*relay_archive*' => function () use (&$targetCommitted, $entry, $receiptState) {
            $targetCommitted = true;
            if ($receiptState === 'missing') {
                DB::table($entry->getTable())->where('id', $entry->id)->update(['updated_at' => now()->subMinutes(20)]);
            }

            return Process::result(errorOutput: 'SSH connection lost after remote server committed', exitCode: 255);
        },
        '*cat */result*' => $receipt,
        '*' => '',
    ]);
    (new VolumeBackupJob($backup, retryExecutionId: $entry->id))->handle();
    expect($targetCommitted)->toBeTrue();
    Process::assertRan(fn ($process) => str_contains(remoteProcessScript($process), 'relay_archive'));
    expect($entry->refresh()->hasPendingRecovery())->toBeTrue();
    expect(fn () => (new DeleteScheduledVolumeBackup)->handle($backup->fresh(), deleteLocalArchives: true, deleteS3Archives: true))
        ->toThrow(RuntimeException::class, 'recovery operations');

    fakeRemoteProcesses(['*cat */result*' => $receipt, '*' => '']);
    VolumeBackupRecoveryJob::recoverWithBounds($entry);

    expect($entry->refresh()->hasPendingRecovery())->toBeFalse()
        ->and($missing->refresh()->s3_uploaded)->toBeTrue()
        ->and($entry->message)->toBe($additionalDestination ? 'Some destinations still have no copy of this archive.' : null);
    (new DeleteScheduledVolumeBackup)->handle($backup->fresh(), deleteLocalArchives: true, deleteS3Archives: true);
    expect($backup->fresh())->toBeNull();
    $disk->shouldHaveReceived('delete')->withArgs(fn ($paths) => in_array('/'.$to, $paths))->once();
})->with([
    'recorded receipt' => ['recorded', false],
    'missing receipt' => ['missing', false],
    'uploader exited without confirming' => ['exited', false],
    'another destination still needs delivery' => ['recorded', true],
]);

it('preserves the uncertain target after the fallback source cannot set its destination alias', function () {
    [$backup, $source, $target] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $source->update(['endpoint' => 'https://8.8.8.8']);
    $target->update(['endpoint' => 'https://8.8.8.8']);
    $entry = $backup->executions()->create([
        'status' => 'success', 'filename' => '/data/coolify/backups/base.tar.gz', 'archive_period' => 'weekly-test',
        'archive_streamed' => true, 'local_storage_deleted' => true, 'size' => 128, 's3_uploaded' => false,
    ]);
    $from = 'data/coolify/backups/base-source.tar.gz';
    $to = 'data/coolify/backups/base-target.tar.gz';
    $entry->s3Replicas()->create(['s3_storage_id' => $source->id, 'object_path' => '/'.$from, 's3_uploaded' => true]);
    $missing = $entry->s3Replicas()->create([
        's3_storage_id' => $target->id, 'object_path' => '/'.$to, 's3_uploaded' => false, 's3_storage_deleted' => true,
    ]);
    $alternate = $source->replicate();
    $alternate->forceFill(['uuid' => new_public_id(), 'name' => 'readable source', 'bucket' => 'readable-bucket'])->save();
    $entry->s3Replicas()->create(['s3_storage_id' => $alternate->id, 'object_path' => '/alternate.tar.gz', 's3_uploaded' => true]);
    $disk = fakeMultiDestinationS3Disks();
    $client = fakeMultiDestinationS3Client();
    $disk->shouldReceive('getClient')->andReturn($client);
    $firstRelay = false;
    $fallbackSetupFailed = false;
    $client->shouldReceive('listObjectsV2')->andReturnUsing(function ($request) use ($source, $from, $alternate) {
        $key = $request['Prefix'] ?? '';
        if (($request['Bucket'] === $source->bucket && $key === $from)
            || ($request['Bucket'] === $alternate->bucket && $key === 'alternate.tar.gz')) {
            return new Result(['Contents' => [['Key' => $key, 'Size' => 128]]]);
        }

        return new Result;
    });
    fakeRemoteProcesses([
        '*mc cat*first-bucket*' => function () use (&$firstRelay) {
            $firstRelay = true;

            return Process::result(errorOutput: 'SSH connection lost just after the complete object was submitted', exitCode: 255);
        },
        '*mc alias set*destination'.$target->id.'*' => function () use (&$firstRelay, &$fallbackSetupFailed) {
            if ($firstRelay) {
                $fallbackSetupFailed = true;

                return Process::result(errorOutput: 'SSH temporarily unavailable on second destination alias setup', exitCode: 255);
            }

            return Process::result();
        },
        '*cat */result*' => "size=128\ncaptured_at=100\nchecked_at=105",
        '*' => '',
    ]);
    (new VolumeBackupJob($backup, retryExecutionId: $entry->id))->handle();
    expect($firstRelay)->toBeTrue()->and($fallbackSetupFailed)->toBeTrue();
    if ($entry->refresh()->s3_cleanup_pending) {
        expect($missing->fresh()->s3_storage_deleted)->toBeFalse();

        return;
    }
    (new DeleteScheduledVolumeBackup)->handle($backup->fresh(), deleteLocalArchives: true, deleteS3Archives: true);
    expect($backup->fresh())->toBeNull();
    $disk->shouldHaveReceived('delete')->withArgs(fn ($paths) => in_array('/'.$to, $paths))->once();
});

it('keeps the only streamed archive if the worker stops after recording its size', function () {
    [$backup, $storage] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $storage->update(['endpoint' => 'https://8.8.8.8']);
    $backup->syncS3Storages([$storage->id]);
    $disk = fakeMultiDestinationS3Disks();
    $client = fakeMultiDestinationS3Client();
    $disk->shouldReceive('getClient')->andReturn($client);
    $client->shouldReceive('listObjectsV2')->once()
        ->withArgs(fn (array $request) => str_ends_with($request['Prefix'], '.tar.gz'))
        ->andReturnUsing(fn (array $request) => new Result(['Contents' => [['Key' => $request['Prefix'], 'Size' => 128]]]));
    fakeRemoteProcesses(['*mc pipe*' => '128', '*' => '']);
    $interrupted = false;
    Event::listen('eloquent.updated: '.ScheduledVolumeBackupExecution::class, function ($receipt) use (&$interrupted) {
        if (! $interrupted && $receipt->wasChanged('size') && $receipt->size === 128) {
            $interrupted = true;
            throw new RuntimeException('Worker interrupted after persisting the archive size.');
        }
    });

    try {
        (new VolumeBackupJob($backup->fresh()))->handle();
    } finally {
        $disk->shouldNotHaveReceived('delete');
    }

    $entry = $backup->executions()->sole();
    expect($interrupted)->toBeTrue()->and($entry->status)->toBe('success')->and($entry->s3_uploaded)->toBeTrue();
});

it('uses the database capture size if a host receipt disappears before the second database receipt', function () {
    [$backup, $a, $b] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    foreach ([$a, $b] as $storage) {
        $storage->update(['endpoint' => 'https://8.8.8.8']);
    }
    $disk = fakeMultiDestinationS3Disks();
    $client = fakeMultiDestinationS3Client();
    $disk->shouldReceive('getClient')->andReturn($client);
    $client->shouldReceive('listObjectsV2')->andReturnUsing(function ($request) {
        $key = $request['Prefix'] ?? '';

        return new Result(str_ends_with($key, '.tar.gz') ? ['Contents' => [['Key' => $key, 'Size' => 128]]] : []);
    });
    fakeRemoteProcesses([
        '*relay_archive*' => "size=128\n{$a->id}=128\n{$b->id}=128",
        '*cat */result*' => 'checked_at='.time(),
        '*' => '',
    ]);
    $interrupted = false;
    Event::listen('eloquent.updated: '.VolumeBackupS3Replica::class, function ($receipt) use (&$interrupted) {
        if (! $interrupted && $receipt->s3_uploaded) {
            $interrupted = true;
            throw new RuntimeException('worker stopped after first receipt');
        }
    });
    (new VolumeBackupJob($backup))->handle();
    $entry = $backup->executions()->sole();
    expect($interrupted)->toBeTrue()->and($entry->size)->toBe(128);
    $target = $entry->s3Replicas()->where('s3_storage_id', $b->id)->sole();
    $key = $target->object_path;
    if ($entry->hasPendingRecovery()) {
        VolumeBackupRecoveryJob::recoverWithBounds($entry);
    }
    (new DeleteScheduledVolumeBackup)->handle($backup->fresh(), deleteLocalArchives: true, deleteS3Archives: true);
    expect($backup->fresh())->toBeNull();
    $disk->shouldHaveReceived('delete')->withArgs(fn ($paths) => in_array($key, $paths))->once();
});

it('keeps an independently recorded skipped container recovery when delivery later succeeds', function () {
    [$backup, $a, $b] = createMultiDestinationVolumeBackup(['disable_local_backup' => true, 'stop_during_backup' => true]);
    $entry = $backup->executions()->create([
        'status' => 'success', 'filename' => '/archive.tar.gz', 'archive_streamed' => true, 'size' => 128,
        'local_storage_deleted' => true, 'stop_recovery_pending' => true, 's3_cleanup_pending' => true,
        'message' => 'Storage upload failed: awaiting confirmation.',
    ]);
    $entry->s3Replicas()->create(['s3_storage_id' => $a->id, 'object_path' => '/a.tar.gz', 's3_uploaded' => true]);
    $dest = $entry->s3Replicas()->create(['s3_storage_id' => $b->id, 'object_path' => '/b.tar.gz']);
    $application = $backup->targetResource();
    $originalDestination = $application->destination_id;
    DB::table($application->getTable())->where('id', $application->id)->update(['destination_id' => $originalDestination + 1000000]);
    expect(fn () => VolumeBackupRecoveryJob::recover($entry))->toThrow(RuntimeException::class, 'server holding the archive');
    expect($entry->fresh()->message)->toContain('Container recovery was skipped')
        ->and($entry->fresh()->stop_recovery_pending)->toBeFalse();
    DB::table($application->getTable())->where('id', $application->id)->update(['destination_id' => $originalDestination]);
    fakeRemoteProcesses(['*cat */result*' => "size=128\n{$b->id}=128", '*' => '']);
    VolumeBackupRecoveryJob::recoverWithBounds($entry->fresh());
    expect($dest->fresh()->s3_uploaded)->toBeTrue()
        ->and((string) $entry->fresh()->message)->toContain('Container recovery was skipped');
});

it('closes the missing-receipt grace after ten minutes and keeps a changing-source warning', function (bool $legacyArchive) {
    $this->freezeTime();
    [$backup, $a, $b] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $b->update(['endpoint' => 'https://8.8.8.8']);
    $entry = $backup->executions()->create([
        'status' => 'success', 'filename' => '/archive.tar.gz', 'archive_streamed' => $legacyArchive ? null : true, 'size' => 128,
        'local_storage_deleted' => true, 'source_incomplete' => true, 's3_cleanup_pending' => true,
        'message' => 'The source changed while tar was reading the volume.',
    ]);
    $entry->s3Replicas()->create(['s3_storage_id' => $a->id, 'object_path' => '/a.tar.gz', 's3_uploaded' => true]);
    $dest = $entry->s3Replicas()->create(['s3_storage_id' => $b->id, 'object_path' => '/b.tar.gz']);
    fakeMultiDestinationS3Disks();
    fakeRemoteProcesses(['*cat */result*' => 'checked_at=1400', '*' => '']);
    VolumeBackupRecoveryJob::recoverWithBounds($entry);
    expect($entry->fresh()->s3_cleanup_pending)->toBeTrue();
    $this->travel(599)->seconds();
    VolumeBackupRecoveryJob::recoverWithBounds($entry);
    expect($entry->fresh()->s3_cleanup_pending)->toBeTrue();
    $this->travel(1)->seconds();
    VolumeBackupRecoveryJob::recoverWithBounds($entry);
    expect($entry->fresh()->s3_cleanup_pending)->toBeFalse()
        ->and($dest->fresh()->s3_storage_deleted)->toBeTrue()
        ->and($entry->fresh()->message)->toContain('The source changed');
})->with(['streamed flag' => [false], 'older archive' => [true]]);

it('releases a missing object after grace even if an intervening SSH check failed', function (bool $legacyArchive) {
    $this->freezeTime();
    [$backup, $a, $b] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $b->update(['endpoint' => 'https://8.8.8.8']);
    $entry = $backup->executions()->create([
        'status' => 'success', 'filename' => '/archive.tar.gz', 'archive_streamed' => $legacyArchive ? null : true, 'size' => 128,
        'local_storage_deleted' => true, 'source_incomplete' => true, 's3_cleanup_pending' => true,
        'message' => 'The source changed while tar was reading the volume.',
    ]);
    $entry->s3Replicas()->create(['s3_storage_id' => $a->id, 'object_path' => '/a.tar.gz', 's3_uploaded' => true]);
    $dest = $entry->s3Replicas()->create(['s3_storage_id' => $b->id, 'object_path' => '/b.tar.gz']);
    fakeMultiDestinationS3Disks();
    fakeRemoteProcesses(['*cat */result*' => 'checked_at=1400', '*' => '']);
    VolumeBackupRecoveryJob::recoverWithBounds($entry);
    expect($entry->fresh()->s3_cleanup_pending)->toBeTrue();
    $this->travel(5)->minutes();
    fakeRemoteProcesses(['*cat */result*' => Process::result(errorOutput: 'SSH connection failed', exitCode: 255), '*' => '']);
    VolumeBackupRecoveryJob::recoverWithBounds($entry);
    expect($entry->fresh()->recovery_error)->toBe(VolumeBackupRecoveryJob::CATEGORY_SERVER_UNREACHABLE);
    $this->travel(6)->minutes();
    fakeRemoteProcesses(['*cat */result*' => 'checked_at=2060', '*' => '']);
    VolumeBackupRecoveryJob::recoverWithBounds($entry);
    expect($entry->fresh()->s3_cleanup_pending)->toBeFalse()
        ->and($dest->fresh()->s3_storage_deleted)->toBeTrue()
        ->and($entry->fresh()->message)->toContain('The source changed');
})->with(['streamed flag' => [false], 'older archive' => [true]]);

it('shows the source warning after all late copies arrive', function () {
    [$backup, $source, $target] = createMultiDestinationVolumeBackup([
        'backup_mode' => 'incremental', 'full_backup_frequency' => 'weekly', 'disable_local_backup' => true,
    ]);
    fakeMultiDestinationS3Disks();
    fakeRemoteProcesses([
        '*relay_archive*' => "size=128\n{$source->id}=128",
        '*cat */result*' => "size=128\ncaptured_at=100\nchecked_at=105",
        '*incomplete*' => 'incomplete',
        '*' => '',
    ]);
    (new VolumeBackupJob($backup))->handle();
    $entry = $backup->executions()->sole();
    expect($entry->source_incomplete)->toBeTrue()
        ->and($entry->s3_cleanup_pending)->toBeTrue()
        ->and($entry->message)->toContain('Storage upload failed', 'The source changed');

    fakeRemoteProcesses([
        '*cat */result*' => "size=128\n{$target->id}=128\ncaptured_at=100\nchecked_at=110",
        '*incomplete*' => 'incomplete',
        '*' => '',
    ]);
    VolumeBackupRecoveryJob::recoverWithBounds($entry);
    expect($entry->fresh()->s3_uploaded)->toBeTrue()
        ->and($entry->fresh()->s3_cleanup_pending)->toBeFalse();
    $user = User::factory()->create();
    $user->teams()->attach($backup->team, ['role' => 'owner']);
    $this->actingAs($user);
    session(['currentTeam' => $backup->team]);
    Livewire::test(VolumeBackups::class, [
        'storage' => $backup->backupable, 'resource' => $backup->targetResource(), 'section' => 'executions',
    ])->assertSee('Partial source')->assertSee('The source changed')->assertDontSee('Storage upload failed');
});

it('clears the worker error after S3 delivery and a later container restart', function (bool $immediateS3) {
    [$backup, $source, $target] = createMultiDestinationVolumeBackup([
        'disable_local_backup' => true, 'stop_during_backup' => true,
    ]);
    $occurrence = ScheduledJobDelivery::create([
        'schedule_key' => "scheduled-volume-backup:{$backup->id}", 'scheduled_for' => now(),
        'job_type' => 'volume-backup', 'resource_id' => $backup->id, 'status' => 'enqueued',
    ]);
    app(ScheduledJobDeliveryService::class)->claim($occurrence->uuid, $occurrence->uuid);
    $job = new VolumeBackupJob($backup, $occurrence->uuid);
    $entry = $backup->executions()->create([
        'uuid' => $job->archiveExecutionUuid, 'filename' => '/data/coolify/backups/full.tar.gz',
        'archive_streamed' => true, 'local_storage_deleted' => true, 'status' => 'running',
        'stop_recovery_pending' => true, 's3_cleanup_pending' => true,
    ]);
    $from = 'data/coolify/backups/source.tar.gz';
    $to = 'data/coolify/backups/target.tar.gz';
    $confirmed = $entry->s3Replicas()->create(['s3_storage_id' => $source->id, 'object_path' => '/'.$from]);
    $missing = $entry->s3Replicas()->create(['s3_storage_id' => $target->id, 'object_path' => '/'.$to]);
    $disk = fakeMultiDestinationS3Disks();
    $client = fakeMultiDestinationS3Client();
    $disk->shouldReceive('getClient')->andReturn($client);
    $client->shouldReceive('listObjectsV2')->times($immediateS3 ? 0 : 1)
        ->with(['Bucket' => $target->bucket, 'Prefix' => $to, 'MaxKeys' => 1])
        ->andReturn(new Result);
    Bus::fake([VolumeBackupRecoveryJob::class]);
    $targetReceipt = $immediateS3 ? "{$target->id}=128\n" : '';
    fakeRemoteProcesses([
        '*docker start*' => Process::result(errorOutput: 'SSH connection failed while restarting a container', exitCode: 255),
        '*cat */result*' => "size=128\n{$source->id}=128\n{$targetReceipt}captured_at=100\nchecked_at=105",
        '*' => '',
    ]);
    $job->failed(new RuntimeException('Worker stopped before the object was visible.'));
    expect($occurrence->refresh()->status)->toBe('claimed')
        ->and($entry->fresh()->s3_cleanup_pending)->toBe(! $immediateS3)
        ->and($entry->fresh()->stop_recovery_pending)->toBeTrue();

    fakeRemoteProcesses([
        '*docker start*' => Process::result(errorOutput: 'SSH connection failed while restarting a container', exitCode: 255),
        '*cat */result*' => "size=128\n{$source->id}=128\n{$target->id}=128\ncaptured_at=100\nchecked_at=110",
        '*' => '',
    ]);
    VolumeBackupRecoveryJob::recoverWithBounds($entry);
    expect($confirmed->fresh()->s3_uploaded)->toBeTrue()
        ->and($missing->fresh()->s3_uploaded)->toBeTrue()
        ->and($entry->fresh()->s3_cleanup_pending)->toBeFalse()
        ->and($entry->fresh()->stop_recovery_pending)->toBeTrue();

    fakeRemoteProcesses([]);
    VolumeBackupRecoveryJob::recoverWithBounds($entry);
    expect($entry->fresh()->status)->toBe('success')
        ->and($entry->fresh()->s3_uploaded)->toBeTrue()
        ->and($entry->fresh()->hasPendingRecovery())->toBeFalse();
    $this->assertModelMissing($occurrence);
    $user = User::factory()->create();
    $user->teams()->attach($backup->team, ['role' => 'owner']);
    $this->actingAs($user);
    session(['currentTeam' => $backup->team]);
    Livewire::test(VolumeBackups::class, [
        'storage' => $backup->backupable, 'resource' => $backup->targetResource(), 'section' => 'executions',
    ])->assertSee('Success')->assertDontSee('Worker stopped before the object was visible.');
})->with(['first check confirms S3' => [true], 'later check confirms S3' => [false]]);

it('reconciles history even when the worker is interrupted as the last recovery flag clears', function (bool $scheduled) {
    [$backup, $source, $target] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $occurrence = null;
    if ($scheduled) {
        $occurrence = ScheduledJobDelivery::create([
            'schedule_key' => "scheduled-volume-backup:{$backup->id}", 'scheduled_for' => now(),
            'job_type' => 'volume-backup', 'resource_id' => $backup->id, 'status' => 'enqueued',
        ]);
        app(ScheduledJobDeliveryService::class)->claim($occurrence->uuid, $occurrence->uuid);
    }
    $stale = 'Storage upload failed: awaiting confirmation.';
    $entry = $backup->executions()->create([
        'uuid' => $occurrence?->uuid ?? new_public_id(), 'filename' => '/archive.tar.gz', 'archive_streamed' => true, 'size' => 128,
        'status' => 'success', 'local_storage_deleted' => true, 's3_cleanup_pending' => true, 'message' => $stale,
    ]);
    $entry->s3Replicas()->create(['s3_storage_id' => $source->id, 'object_path' => '/source.tar.gz', 's3_uploaded' => true]);
    $missing = $entry->s3Replicas()->create(['s3_storage_id' => $target->id, 'object_path' => '/target.tar.gz']);
    fakeRemoteProcesses(['*cat */result*' => "size=128\n{$target->id}=128\ncaptured_at=100\nchecked_at=105", '*' => '']);
    $interrupted = false;
    Event::listen('eloquent.updated: '.ScheduledVolumeBackupExecution::class, function ($receipt) use (&$interrupted) {
        if (! $interrupted && $receipt->wasChanged('s3_cleanup_pending') && ! $receipt->s3_cleanup_pending) {
            $interrupted = true;
            throw new RuntimeException('worker interrupted after updating recovery flags', 255);
        }
    });
    VolumeBackupRecoveryJob::recoverWithBounds($entry);
    expect($interrupted)->toBeTrue();
    expect($missing->fresh()->s3_uploaded)->toBeTrue()->and($entry->fresh()->s3_uploaded)->toBeTrue();
    expect($entry->fresh()->hasPendingRecovery())->toBe($scheduled);
    VolumeBackupRecoveryJob::recoverWithBounds($entry);
    expect($entry->fresh()->hasPendingRecovery())->toBeFalse();
    if ($occurrence) {
        $this->assertModelMissing($occurrence);
    }
    $user = User::factory()->create();
    $user->teams()->attach($backup->team, ['role' => 'owner']);
    $this->actingAs($user);
    session(['currentTeam' => $backup->team]);
    Livewire::test(VolumeBackups::class, [
        'storage' => $backup->backupable, 'resource' => $backup->targetResource(), 'section' => 'executions',
    ])->assertSee('Success')->assertDontSee($stale);
})->with(['manual run' => [false], 'scheduled run' => [true]]);

it('clears stale status when confirming an older streamed archive with saved object paths', function () {
    [$backup, $source, $target] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $stale = 'Storage archive delivery interrupted.';
    $entry = $backup->executions()->create([
        'filename' => '/archive.tar.gz', 'archive_streamed' => null, 'size' => 128,
        'status' => 'success', 'local_storage_deleted' => true, 's3_cleanup_pending' => true, 'message' => $stale,
    ]);
    $entry->s3Replicas()->create(['s3_storage_id' => $source->id, 'object_path' => '/source.tar.gz', 's3_uploaded' => true]);
    $missing = $entry->s3Replicas()->create(['s3_storage_id' => $target->id, 'object_path' => '/target.tar.gz']);
    expect($entry->usesArchiveStreamReceipt())->toBeTrue();
    fakeRemoteProcesses(['*cat */result*' => "size=128\n{$target->id}=128\ncaptured_at=100\nchecked_at=105", '*' => '']);
    VolumeBackupRecoveryJob::recoverWithBounds($entry);
    expect($missing->fresh()->s3_uploaded)->toBeTrue()
        ->and($entry->fresh()->s3_uploaded)->toBeTrue()
        ->and($entry->fresh()->hasPendingRecovery())->toBeFalse()
        ->and($entry->fresh()->message)->toBeNull();
});

it('sends a checksum even when a streaming key cannot read the bucket lock configuration', function () {
    [$backup, $first, $second] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $disk = fakeMultiDestinationS3Disks();
    $client = fakeMultiDestinationS3Client();
    $disk->shouldReceive('getClient')->andReturn($client);
    $client->shouldReceive('getObjectLockConfiguration')->withArgs(fn (array $request) => $request['Bucket'] === $first->bucket)
        ->andReturn(new Result);
    $client->shouldReceive('getObjectLockConfiguration')->withArgs(fn (array $request) => $request['Bucket'] === $second->bucket)
        ->andThrow(new AwsException('Access denied', new Command('GetObjectLockConfiguration'), ['response' => new Response(403)]));
    fakeRemoteProcesses([
        '*relay_archive*' => "size=128\n{$first->id}=128\n{$second->id}=128",
        '*' => '',
    ]);

    (new VolumeBackupJob($backup))->handle();

    Process::assertRan(fn ($process) => str_contains(remoteProcessScript($process), 'relay_archive')
        && substr_count(remoteProcessScript($process), '--checksum=MD5') === 1
        && preg_match('~--checksum=MD5.{1,24}destination'.$second->id.'/'.preg_quote($second->bucket, '~').'/~', remoteProcessScript($process)) === 1);
});

it('keeps the usable copy when one direct recipient fails', function (bool $firstFailed) {
    [$backup, $first, $second] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $backup->team->discordNotificationSettings()->update(['discord_enabled' => true, 'backup_failure_discord_notifications' => true]);
    fakeMultiDestinationS3Disks();
    [$failed, $survived] = $firstFailed ? [$first, $second] : [$second, $first];
    fakeRemoteProcesses([
        '*relay_archive*' => "size=128\n{$survived->id}=128",
        '*' => '',
    ]);

    (new VolumeBackupJob($backup))->handle();

    $execution = ScheduledVolumeBackupExecution::query()->sole();
    expect($execution->status)->toBe('success')
        ->and($execution->message)->toContain($failed->name)
        ->and($execution->local_storage_deleted)->toBeTrue()
        ->and($execution->s3Replicas()->where('s3_storage_id', $failed->id)->sole()->s3_uploaded)->toBeFalse()
        ->and($execution->s3Replicas()->where('s3_storage_id', $survived->id)->sole()->s3_uploaded)->toBeTrue();
    Notification::assertSentTo($backup->team, BackupSuccess::class, fn ($notification) => $notification->toWebhook()['upload_failed'] === true
        && ! str_contains($notification->summary(), 'The local archive is kept.'));
})->with([true, false]);

it('keeps reconciliation pending when one streamed destination may still commit', function () {
    [$backup, $first, $second] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $disk = fakeMultiDestinationS3Disks();
    $client = fakeMultiDestinationS3Client();
    $disk->shouldReceive('getClient')->andReturn($client);
    $client->shouldReceive('listObjectsV2')->once()->withArgs(fn (array $query) => $query['Bucket'] === $second->bucket && ! isset($query['Delimiter']))
        ->andReturn(new Result);
    fakeRemoteProcesses([
        '*relay_archive*' => "size=128\n{$first->id}=128",
        '*cat */result*' => "size=128\ncaptured_at=100\nchecked_at=120\n{$first->id}=128",
        '*' => '',
    ]);

    (new VolumeBackupJob($backup))->handle();

    $execution = ScheduledVolumeBackupExecution::query()->sole();
    expect($execution->status)->toBe('success')
        ->and($execution->s3_cleanup_pending)->toBeTrue()
        ->and($execution->s3Replicas()->where('s3_storage_id', $second->id)->sole()->s3_storage_deleted)->toBeFalse();
});

it('uses independent object keys for two storage records pointing at the same bucket', function () {
    [$backup, $first, $second] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $second->update(['bucket' => $first->bucket, 'endpoint' => $first->endpoint]);
    $disk = fakeMultiDestinationS3Disks();
    fakeRemoteProcesses([
        '*relay_archive*' => "size=128\n{$first->id}=128",
        '*' => '',
    ]);

    (new VolumeBackupJob($backup))->handle();

    $execution = ScheduledVolumeBackupExecution::query()->sole();
    $live = $execution->s3Replicas()->where('s3_storage_id', $first->id)->sole();
    $failed = $execution->s3Replicas()->where('s3_storage_id', $second->id)->sole();
    expect($live->object_path)->toBeString()->not->toBe($failed->object_path)
        ->and($failed->object_path)->toBeString();
    Process::assertRan(fn ($process) => str_contains(remoteProcessScript($process), $live->object_path)
        && str_contains(remoteProcessScript($process), $failed->object_path));
    $disk->shouldNotHaveReceived('delete');

    $disk->shouldReceive('temporaryUrl')->once()->withArgs(fn (string $path) => $path === $live->object_path)
        ->andReturn('https://s3.amazonaws.com/healthy-copy');
    expect($execution->s3Download($backup->team_id, $first->id)?->getTargetUrl())->toBe('https://s3.amazonaws.com/healthy-copy');
});

it('cleans only the failed object when staged destinations share a bucket', function () {
    [$backup, $first, $second] = createMultiDestinationVolumeBackup();
    $second->update(['bucket' => $first->bucket, 'endpoint' => $first->endpoint]);
    $disk = fakeMultiDestinationS3Disks();
    $client = fakeMultiDestinationS3Client();
    $disk->shouldReceive('getClient')->andReturn($client);
    $client->shouldReceive('listObjectsV2')->once()
        ->withArgs(fn (array $query) => str_ends_with($query['Prefix'], '-'.$second->id.'.tar.gz'))
        ->andReturnUsing(fn (array $query) => new Result(['Contents' => [['Key' => $query['Prefix'], 'Size' => 64]]]));
    $attempts = 0;
    $captureSizes = [];
    fakeRemoteProcesses([
        '*du -b*' => '128',
        '*mc cp*' => function () use (&$attempts, &$captureSizes, $backup) {
            $captureSizes[] = $backup->executions()->sole()->size;

            return ++$attempts === 1 ? '' : Process::result(errorOutput: 'access denied', exitCode: 1);
        },
        '*' => '',
    ]);

    (new VolumeBackupJob($backup))->handle();

    expect($captureSizes)->not->toBeEmpty()->each->toBe(128);
    $execution = ScheduledVolumeBackupExecution::query()->sole();
    $live = $execution->s3Replicas()->where('s3_storage_id', $first->id)->sole();
    $failed = $execution->s3Replicas()->where('s3_storage_id', $second->id)->sole();
    expect($live->object_path)->toBeString()->not->toBe($failed->object_path)
        ->and($failed->object_path)->toBeString()
        ->and($live->s3_uploaded)->toBeTrue()
        ->and($failed->s3_storage_deleted)->toBeTrue();
    foreach ([$live, $failed] as $copy) {
        Process::assertRan(fn ($process) => str_contains(remoteProcessScript($process), 'mc cp')
            && str_contains(remoteProcessScript($process), $copy->object_path));
    }
    $disk->shouldHaveReceived('delete')->once()->with([$failed->object_path]);
});

it('can reapply the object path migration after retaining stored paths on rollback', function () {
    [$backup, $first] = createMultiDestinationVolumeBackup();
    $execution = $backup->executions()->create();
    $replica = $execution->s3Replicas()->create([
        's3_storage_id' => $first->id,
        'object_path' => '/data/coolify/backups/kept.tar.gz',
    ]);
    $migration = require database_path('migrations/2026_12_03_120000_add_object_path_to_volume_backup_s3_replicas.php');
    $migration->down();
    $migration->up();

    expect($replica->fresh()->object_path)->toBe('/data/coolify/backups/kept.tar.gz');
});

it('recovers a streamed object committed before the worker saved its database receipt', function () {
    [$backup, $first, $second] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $execution = $backup->executions()->create([
        'filename' => '/data/coolify/backups/recover.tar.gz',
        'local_storage_deleted' => true,
        's3_cleanup_pending' => true,
        'status' => 'running',
    ]);
    $live = $execution->s3Replicas()->create(['s3_storage_id' => $first->id, 'object_path' => '/data/coolify/backups/recover-1.tar.gz']);
    $missing = $execution->s3Replicas()->create(['s3_storage_id' => $second->id, 'object_path' => '/data/coolify/backups/recover-2.tar.gz']);
    fakeRemoteProcesses(['*cat */result*' => "size=128\ncaptured_at=100\nchecked_at=705", '*' => '']);
    $sshDisk = Storage::fake('ssh-keys');
    Storage::shouldReceive('disk')->with('ssh-keys')->andReturn($sshDisk);
    foreach ([$live, $missing] as $copy) {
        $client = fakeMultiDestinationS3Client();
        $key = ltrim($copy->object_path, '/');
        $client->shouldReceive('listObjectsV2')->once()
            ->with(['Bucket' => $copy->s3->bucket, 'Prefix' => $key, 'MaxKeys' => 1])
            ->andReturn(new Result($copy === $live ? ['Contents' => [['Key' => $key, 'Size' => 128]]] : []));
        $disk = Mockery::mock(AwsS3V3Adapter::class);
        $disk->shouldReceive('getClient')->once()->andReturn($client);
        $disk->shouldNotReceive('delete');
        Storage::shouldReceive('build')->once()->withArgs(fn (array $config) => $config['bucket'] === $copy->s3->bucket)->andReturn($disk);
    }

    VolumeBackupRecoveryJob::recover($execution);

    expect($live->refresh()->s3_uploaded)->toBeTrue()
        ->and($missing->refresh()->s3_storage_deleted)->toBeTrue()
        ->and($execution->refresh()->status)->toBe('success')
        ->and($execution->filename)->toBe('/data/coolify/backups/recover.tar.gz')
        ->and($execution->size)->toBe(128)
        ->and($execution->s3_cleanup_pending)->toBeFalse();
});

it('completes the scheduled occurrence if the archive was saved before the worker stopped', function () {
    [$backup, $storage] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $occurrence = ScheduledJobDelivery::create([
        'schedule_key' => "scheduled-volume-backup:{$backup->id}", 'scheduled_for' => now(),
        'job_type' => 'volume-backup', 'resource_id' => $backup->id, 'status' => 'enqueued',
    ]);
    app(ScheduledJobDeliveryService::class)->claim($occurrence->uuid, $occurrence->uuid);
    $job = new VolumeBackupJob($backup, $occurrence->uuid);
    $execution = $backup->executions()->create([
        'uuid' => $job->archiveExecutionUuid, 'filename' => '/data/coolify/backups/kept.tar.gz',
        'local_storage_deleted' => true, 'status' => 'success',
    ]);
    $execution->s3Replicas()->create(['s3_storage_id' => $storage->id, 's3_uploaded' => true]);
    Notification::fake();

    $job->failed(new RuntimeException('Worker stopped during retention.'));

    $this->assertModelMissing($occurrence);
    expect($execution->refresh()->status)->toBe('success')->and($execution->finished_at)->not->toBeNull();
    Notification::assertNothingSent();
});

it('keeps a completed local archive when the worker stops during replica delivery', function () {
    [$backup, $storage] = createMultiDestinationVolumeBackup();
    $backup->team->discordNotificationSettings()->update(['discord_enabled' => true, 'backup_failure_discord_notifications' => true]);
    $occurrence = ScheduledJobDelivery::create([
        'schedule_key' => "scheduled-volume-backup:{$backup->id}", 'scheduled_for' => now(),
        'job_type' => 'volume-backup', 'resource_id' => $backup->id, 'status' => 'enqueued',
    ]);
    app(ScheduledJobDeliveryService::class)->claim($occurrence->uuid, $occurrence->uuid);
    $job = new VolumeBackupJob($backup, $occurrence->uuid);
    $base = $backup->executions()->create(['status' => 'success', 'archive_period' => 'weekly-test']);
    $execution = $backup->executions()->create([
        'uuid' => $job->archiveExecutionUuid, 'filename' => '/data/coolify/backups/kept.tar.gz',
        'archive_streamed' => false, 'local_storage_deleted' => false, 'status' => 'running', 'size' => 128,
        'archive_period' => 'weekly-test', 'archive_base_id' => $base->id,
    ]);
    $execution->s3Replicas()->create(['s3_storage_id' => $storage->id, 's3_uploaded' => true]);
    fakeRemoteProcesses([]);
    Notification::fake();

    $job->failed(new RuntimeException('Worker stopped during replica delivery.'));

    $this->assertModelMissing($occurrence);
    expect($execution->refresh()->status)->toBe('success')->and($execution->local_storage_deleted)->toBeFalse();
    Process::assertNotRan(fn ($process) => str_contains(remoteProcessScript($process), 'kept.tar.gz'));
    Process::assertRan(fn ($process) => str_contains(remoteProcessScript($process), '.streams/'.$execution->uuid.'/archive.snar'));
    Notification::assertSentTo($backup->team, BackupSuccess::class);
});

it('reconciles an interrupted staged upload before removing the complete archive', function (bool $committed, bool $receipted) {
    [$backup, $storage] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $storage->update(['endpoint' => 'https://8.8.8.8/storage/v1/s3']);
    $job = new VolumeBackupJob($backup);
    $execution = $backup->executions()->create([
        'uuid' => $job->archiveExecutionUuid, 'filename' => '/data/coolify/backups/staged.tar.gz',
        'archive_streamed' => false, 'local_storage_deleted' => false, 'status' => 'running',
        's3_cleanup_pending' => true, 'size' => 128,
    ]);
    $replica = $execution->s3Replicas()->create([
        's3_storage_id' => $storage->id, 'object_path' => '/data/coolify/backups/staged-copy.tar.gz',
        's3_uploaded' => $receipted ? true : null,
    ]);
    $key = ltrim($replica->object_path, '/');
    $disk = fakeMultiDestinationS3Disks();
    $client = fakeMultiDestinationS3Client();
    $disk->shouldReceive('getClient')->andReturn($client);
    $client->shouldReceive('listObjectsV2')->times($receipted ? 0 : 1)
        ->with(['Bucket' => $storage->bucket, 'Prefix' => $key, 'MaxKeys' => 1])
        ->andReturn(new Result($committed ? ['Contents' => [['Key' => $key, 'Size' => 128]]] : []));
    fakeRemoteProcesses([]);

    $job->failed(new RuntimeException('Worker stopped during replica delivery.'));

    $disk->shouldNotHaveReceived('delete');
    expect($execution->refresh()->status)->toBe('success')
        ->and($execution->filename)->toBe('/data/coolify/backups/staged.tar.gz')
        ->and($execution->local_storage_deleted)->toBe($committed)
        ->and($replica->refresh()->s3_uploaded)->toBe($committed);
})->with([
    'committed' => [true, false],
    'receipt saved before the worker stopped' => [true, true],
    'missing' => [false, false],
]);

it('finishes deferred staged delivery even if the local archive has already been removed', function (bool $removeLocally) {
    [$backup, $storage, , $server] = createMultiDestinationVolumeBackup(['disable_local_backup' => true, 'retention_amount_locally' => 1]);
    $job = new VolumeBackupJob($backup);
    $execution = $backup->executions()->create([
        'uuid' => $job->archiveExecutionUuid, 'filename' => '/data/coolify/backups/staged.tar.gz',
        'archive_streamed' => false, 'local_storage_deleted' => false, 'status' => 'running',
        's3_cleanup_pending' => true, 'size' => 128,
    ]);
    $replica = $execution->s3Replicas()->create([
        's3_storage_id' => $storage->id, 'object_path' => '/data/coolify/backups/staged-copy.tar.gz',
    ]);
    $key = ltrim($replica->object_path, '/');
    $disk = fakeMultiDestinationS3Disks();
    $client = fakeMultiDestinationS3Client();
    $disk->shouldReceive('getClient')->andReturn($client);
    $client->shouldReceive('listObjectsV2')->twice()
        ->with(['Bucket' => $storage->bucket, 'Prefix' => $key, 'MaxKeys' => 1])
        ->andReturnUsing(
            fn () => throw new RuntimeException('Object storage is temporarily unavailable.'),
            fn () => new Result(['Contents' => [['Key' => $key, 'Size' => 128]]]),
        );
    Bus::fake([VolumeBackupRecoveryJob::class]);
    fakeRemoteProcesses([]);

    $job->failed(new RuntimeException('Worker stopped during replica delivery.'));
    $backup->executions()->create(['status' => 'success', 'filename' => '/data/coolify/backups/newer.tar.gz']);
    app(PruneVolumeBackups::class)->handle($backup, $server, 'volume-backup-test', time() + 30, includeSnapshots: false);
    expect($execution->refresh()->local_storage_deleted)->toBeFalse();
    if ($removeLocally) {
        $execution->update(['local_storage_deleted' => true]);
    }

    VolumeBackupRecoveryJob::recoverWithBounds($execution);

    $disk->shouldNotHaveReceived('delete');
    expect($execution->refresh()->s3_cleanup_pending)->toBeFalse()
        ->and($execution->local_storage_deleted)->toBeTrue()
        ->and($execution->message)->toBeNull()
        ->and($replica->refresh()->s3_uploaded)->toBeTrue();
    if (! $removeLocally) {
        Process::assertRan(fn ($process) => str_contains(remoteProcessScript($process), 'rm -f')
            && str_contains(remoteProcessScript($process), $execution->filename));
    }
})->with(['stage still present' => false, 'stage removed separately' => true]);

it('rechecks a multipart commit that is still becoming visible after the worker stops', function () {
    [$backup, $first] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $execution = $backup->executions()->create([
        'filename' => '/data/coolify/backups/recover.tar.gz',
        'local_storage_deleted' => true, 's3_cleanup_pending' => true, 'status' => 'failed',
    ]);
    $replica = $execution->s3Replicas()->create([
        's3_storage_id' => $first->id, 'object_path' => '/data/coolify/backups/recover-1.tar.gz',
    ]);
    $key = ltrim($replica->object_path, '/');
    $disk = fakeMultiDestinationS3Disks();
    $client = fakeMultiDestinationS3Client();
    $disk->shouldReceive('getClient')->andReturn($client);
    $client->shouldReceive('listObjectsV2')->twice()
        ->with(['Bucket' => $first->bucket, 'Prefix' => $key, 'MaxKeys' => 1])
        ->andReturn(new Result, new Result(['Contents' => [['Key' => $key, 'Size' => 128]]]));
    fakeRemoteProcesses(['*cat */result*' => "size=128\ncaptured_at=100\nchecked_at=104", '*' => '']);

    VolumeBackupRecoveryJob::recoverWithBounds($execution);

    expect($execution->refresh()->s3_cleanup_pending)->toBeTrue()
        ->and($replica->refresh()->s3_storage_deleted)->toBeFalse();

    VolumeBackupRecoveryJob::recoverWithBounds($execution);

    expect($execution->refresh()->s3_cleanup_pending)->toBeFalse()
        ->and($execution->status)->toBe('success')
        ->and($replica->refresh()->s3_uploaded)->toBeTrue();
});

it('preserves deferred stage cleanup across an interruption at the database write', function () {
    [$backup, $storage] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $storage->update(['endpoint' => 'https://8.8.8.8/storage/v1/s3']);
    $execution = $backup->executions()->create([
        'filename' => '/data/coolify/backups/staged.tar.gz', 'archive_streamed' => false,
        'local_storage_deleted' => false, 'status' => 'success', 's3_cleanup_pending' => true, 'size' => 128,
    ]);
    $replica = $execution->s3Replicas()->create([
        's3_storage_id' => $storage->id, 'object_path' => '/data/coolify/backups/staged-copy.tar.gz',
    ]);
    $key = ltrim($replica->object_path, '/');
    $disk = fakeMultiDestinationS3Disks();
    $client = fakeMultiDestinationS3Client();
    $disk->shouldReceive('getClient')->andReturn($client);
    $client->shouldReceive('listObjectsV2')->once()
        ->with(['Bucket' => $storage->bucket, 'Prefix' => $key, 'MaxKeys' => 1])
        ->andReturn(new Result(['Contents' => [['Key' => $key, 'Size' => 128]]]));
    fakeRemoteProcesses([]);
    Event::listen('eloquent.updated: '.ScheduledVolumeBackupExecution::class, function ($receipt) {
        if ($receipt->wasChanged('s3_cleanup_pending') && ! $receipt->s3_cleanup_pending && ! $receipt->local_storage_deleted) {
            throw new RuntimeException('Worker interrupted after persisting the receipt.');
        }
    });

    VolumeBackupRecoveryJob::recoverWithBounds($execution);

    expect($replica->refresh()->s3_uploaded)->toBeTrue();
    $execution->refresh();
    expect($execution->s3_cleanup_pending || $execution->local_storage_deleted)->toBeTrue();
});

it('keeps the staged archive when all confirmed remote copies have expired', function () {
    [$backup, $storage] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $execution = $backup->executions()->create([
        'filename' => '/data/coolify/backups/staged.tar.gz', 'archive_streamed' => false,
        'status' => 'success', 's3_cleanup_pending' => true, 'size' => 128,
        's3_uploaded' => true, 's3_storage_deleted' => true,
    ]);
    $execution->s3Replicas()->create([
        's3_storage_id' => $storage->id, 's3_uploaded' => true, 's3_storage_deleted' => true,
    ]);
    fakeRemoteProcesses([]);

    VolumeBackupRecoveryJob::recoverWithBounds($execution);

    expect($execution->refresh()->s3_cleanup_pending)->toBeFalse()
        ->and($execution->local_storage_deleted)->toBeFalse();
    Process::assertNothingRan();
});

it('settles the scheduled occurrence when a streamed archive is checked after the worker stops', function (bool $committed, bool $claimExpired, bool $partial) {
    [$backup, $storage, $other] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $backup->team->discordNotificationSettings()->update(['discord_enabled' => true, 'backup_failure_discord_notifications' => true, 'backup_success_discord_notifications' => true]);
    $occurrence = ScheduledJobDelivery::create([
        'schedule_key' => "scheduled-volume-backup:{$backup->id}", 'scheduled_for' => now(),
        'job_type' => 'volume-backup', 'resource_id' => $backup->id, 'status' => 'enqueued',
    ]);
    app(ScheduledJobDeliveryService::class)->claim($occurrence->uuid, $occurrence->uuid);
    $job = new VolumeBackupJob($backup, $occurrence->uuid);
    $execution = $backup->executions()->create([
        'uuid' => $job->archiveExecutionUuid, 'filename' => '/data/coolify/backups/recover.tar.gz',
        'archive_streamed' => true, 'local_storage_deleted' => true, 's3_cleanup_pending' => true, 'status' => 'running',
    ]);
    $replica = $execution->s3Replicas()->create([
        's3_storage_id' => $storage->id, 'object_path' => '/data/coolify/backups/recover-1.tar.gz',
    ]);
    if ($partial) {
        $execution->s3Replicas()->create([
            's3_storage_id' => $other->id, 'object_path' => '/data/coolify/backups/recover-2.tar.gz',
            's3_uploaded' => false, 's3_storage_deleted' => true,
        ]);
    }
    $key = ltrim($replica->object_path, '/');
    $disk = fakeMultiDestinationS3Disks();
    $client = fakeMultiDestinationS3Client();
    $disk->shouldReceive('getClient')->andReturn($client);
    $client->shouldReceive('listObjectsV2')->twice()
        ->with(['Bucket' => $storage->bucket, 'Prefix' => $key, 'MaxKeys' => 1])
        ->andReturn(new Result, new Result($committed ? ['Contents' => [['Key' => $key, 'Size' => 128]]] : []));
    fakeRemoteProcesses(['*cat */result*' => "size=128\ncaptured_at=100\nchecked_at=105", '*' => '']);

    $job->failed(new RuntimeException('Worker stopped before the object was visible.'));

    expect($occurrence->refresh()->status)->toBe('claimed')->and($execution->refresh()->s3_cleanup_pending)->toBeTrue();
    Notification::assertNothingSent();

    if ($claimExpired) {
        app(ScheduledJobDeliveryService::class)->fail($occurrence->uuid, $occurrence->uuid);
    }
    fakeRemoteProcesses(['*cat */result*' => "size=128\ncaptured_at=100\nchecked_at=705", '*' => '']);
    VolumeBackupRecoveryJob::recoverWithBounds($execution);

    if ($committed) {
        $this->assertModelMissing($occurrence);
        expect($execution->refresh()->status)->toBe('success')->and($replica->refresh()->s3_uploaded)->toBeTrue()
            ->and($execution->message)->toBe($partial ? 'Some destinations still have no copy of this archive.' : null);
        Notification::assertSentTo($backup->team, BackupSuccess::class, fn ($note) => $note->toWebhook()['upload_failed'] === $partial);
    } else {
        expect($occurrence->refresh()->status)->toBe('failed')
            ->and($execution->refresh()->status)->toBe('failed')
            ->and($replica->refresh()->s3_storage_deleted)->toBeTrue();
        Notification::assertSentTo($backup->team, BackupFailed::class);
    }
})->with([
    'committed' => [true, false, false],
    'partially committed' => [true, false, true],
    'committed after the ledger expired' => [true, true, false],
    'missing' => [false, false, false],
]);

it('can retry archive reconciliation after a source server disconnects', function () {
    [$backup, $first] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    $execution = $backup->executions()->create([
        'filename' => '/data/coolify/backups/recover.tar.gz',
        'local_storage_deleted' => true, 's3_cleanup_pending' => true, 'status' => 'failed',
    ]);
    $replica = $execution->s3Replicas()->create([
        's3_storage_id' => $first->id, 'object_path' => '/data/coolify/backups/recover-1.tar.gz',
    ]);
    fakeRemoteProcesses(['*cat */result*' => Process::result(errorOutput: 'SSH connection failed', exitCode: 255), '*' => '']);

    VolumeBackupRecoveryJob::recoverWithBounds($execution);

    expect($execution->refresh()->recovery_needs_attention)->toBeFalse()
        ->and($execution->recovery_error)->toBe(VolumeBackupRecoveryJob::CATEGORY_SERVER_UNREACHABLE)
        ->and($execution->s3_cleanup_pending)->toBeTrue();
    fakeRemoteProcesses(['*cat */result*' => "size=128\n{$first->id}=128", '*' => '']);

    VolumeBackupRecoveryJob::recoverWithBounds($execution);

    expect($replica->refresh()->s3_uploaded)->toBeTrue()
        ->and($execution->refresh()->s3_cleanup_pending)->toBeFalse()
        ->and($execution->status)->toBe('success');
});

it('records a failed execution when no direct recipient completes the archive', function () {
    [$backup] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    fakeMultiDestinationS3Disks();
    fakeRemoteProcesses([
        '*relay_archive*' => 'size=128',
        '*' => '',
    ]);

    expect(fn () => (new VolumeBackupJob($backup))->handle())->toThrow(RuntimeException::class, 'Storage upload failed');

    $execution = ScheduledVolumeBackupExecution::query()->sole();
    expect($execution->status)->toBe('failed')
        ->and($execution->local_storage_deleted)->toBeTrue()
        ->and($execution->s3Replicas()->where('s3_uploaded', true)->exists())->toBeFalse();
});

it('records the healthy stream when another destination is deleted during the upload', function () {
    [$backup, $first, $second] = createMultiDestinationVolumeBackup(['disable_local_backup' => true]);
    fakeMultiDestinationS3Disks();
    fakeRemoteProcesses([
        '*relay_archive*' => function () use ($first, $second) {
            $first->delete();

            return "size=128\n{$second->id}=128";
        },
        '*' => '',
    ]);

    (new VolumeBackupJob($backup))->handle();

    $execution = ScheduledVolumeBackupExecution::query()->sole();
    expect($execution->status)->toBe('success')
        ->and($execution->filename)->not->toBeNull()
        ->and($execution->s3Replicas()->where('s3_storage_id', $second->id)->sole()->s3_uploaded)->toBeTrue();
});

it('selects only workload containers before starting a streaming helper', function (bool $multiple) {
    [$backup, $first, $second] = createMultiDestinationVolumeBackup(['disable_local_backup' => true, 'stop_during_backup' => true]);
    if (! $multiple) {
        $backup->syncS3Storages([$first->id]);
    }
    fakeMultiDestinationS3Disks();
    $helperStarted = false;
    fakeRemoteProcesses([
        '*docker ps -q*' => function () use (&$helperStarted) {
            expect($helperStarted)->toBeFalse();

            return 'abc123';
        },
        '*docker run -d --rm --name*' => function () use (&$helperStarted) {
            $helperStarted = true;

            return '';
        },
        '*relay_archive*' => "size=128\n{$first->id}=128\n{$second->id}=128",
        '*mc pipe*' => '128',
        '*' => '',
    ]);

    (new VolumeBackupJob($backup))->handle();

    expect($helperStarted)->toBeTrue();
    Process::assertRan(fn ($process) => str_contains(remoteProcessScript($process), 'for container in abc123; do')
        && str_contains(remoteProcessScript($process), 'docker stop'));
})->with([true, false]);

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
    [$backup, $first, $second] = createMultiDestinationVolumeBackup();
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
    $older->s3Replicas()->where('s3_storage_id', $first->id)->update(['object_path' => '/data/coolify/backups/volumes/test/older-copy.tar.gz']);
    $latest = $createExecution('latest', 1, [$first->id]);
    $disk = Mockery::mock();
    $disk->shouldReceive('delete')
        ->once()
        ->with(['/data/coolify/backups/volumes/test/older-copy.tar.gz', '/data/coolify/backups/volumes/test/oldest.tar.gz'])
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

it('deletes a shared legacy archive only when its last remote receipt expires', function () {
    [$backup, $first, $second, $server] = createMultiDestinationVolumeBackup(['retention_amount_s3' => 1]);
    $second->update(['bucket' => $first->bucket, 'endpoint' => rtrim($first->endpoint, '/').'/']);
    $old = $backup->executions()->create([
        'status' => 'success', 'filename' => '/data/coolify/backups/legacy.tar.gz', 'local_storage_deleted' => true,
    ]);
    $firstOld = $old->s3Replicas()->create(['s3_storage_id' => $first->id, 's3_uploaded' => true]);
    $secondOld = $old->s3Replicas()->create(['s3_storage_id' => $second->id, 's3_uploaded' => true]);
    $new = $backup->executions()->create([
        'status' => 'success', 'filename' => '/data/coolify/backups/new.tar.gz', 'local_storage_deleted' => true,
    ]);
    $new->s3Replicas()->create(['s3_storage_id' => $first->id, 's3_uploaded' => true]);
    $disk = fakeMultiDestinationS3Disks();
    $prune = app(PruneVolumeBackups::class);

    $prune->handle($backup, $server, 'volume-backup-test', time() + 30, includeSnapshots: false);

    expect($firstOld->refresh()->s3_storage_deleted)->toBeTrue()
        ->and($secondOld->refresh()->s3_storage_deleted)->toBeFalse();
    $disk->shouldNotHaveReceived('delete');

    $new->s3Replicas()->create(['s3_storage_id' => $second->id, 's3_uploaded' => true]);
    $prune->handle($backup, $server, 'volume-backup-test', time() + 30, includeSnapshots: false);

    expect($secondOld->refresh()->s3_storage_deleted)->toBeTrue();
    $disk->shouldHaveReceived('delete')->once()->with([$old->filename]);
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

it('keeps an uploaded legacy object when an interrupted delivery shares its key', function (string $type, string $endpoint, string $alias) {
    [$backup, $first, $second] = createMultiDestinationVolumeBackup();
    $first->update(['type' => $type, 'endpoint' => $endpoint]);
    $second->update(['type' => $type, 'endpoint' => $alias, 'bucket' => $first->bucket, 'key' => $first->key]);
    $execution = $backup->executions()->create([
        'status' => 'success', 'filename' => '/data/coolify/backups/legacy.tar.gz', 's3_cleanup_pending' => true,
    ]);
    $uploaded = $execution->s3Replicas()->create(['s3_storage_id' => $first->id, 's3_uploaded' => true]);
    $interrupted = $execution->s3Replicas()->create(['s3_storage_id' => $second->id, 's3_uploaded' => false]);
    $disk = fakeMultiDestinationS3Disks();

    expect($execution->archivePathForDeletion($interrupted))->toBeNull();
    VolumeBackupRecoveryJob::cleanupS3Upload($execution);

    $disk->shouldNotHaveReceived('delete');
    expect($execution->refresh()->s3_cleanup_pending)->toBeFalse()
        ->and($uploaded->refresh()->s3_storage_deleted)->toBeFalse()
        ->and($interrupted->refresh()->s3_storage_deleted)->toBeTrue();
})->with([
    'identical S3 endpoints' => ['s3', 'https://s3.example.com', 'https://s3.example.com'],
    'S3 hostname and default port' => ['s3', 'https://s3.example.com', 'https://S3.EXAMPLE.COM:443/'],
    'WebDAV' => ['webdav', 'https://example.com/dav', 'https://EXAMPLE.com:443/dav/'],
    'SFTP' => ['sftp', 'sftp://example.com/home/backup', 'sftp://EXAMPLE.com:22/home/backup/'],
    'FTPS' => ['ftps', 'ftps://example.com/backup', 'ftps://example.com:21/backup/'],
]);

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

function queuedResticBackup(ScheduledVolumeBackup $backup, ?string $occurrenceUuid = null, ?int $retryExecutionId = null): VolumeBackupJob
{
    $job = new VolumeBackupJob($backup, $occurrenceUuid, $retryExecutionId);
    $job->differentialArchive = false;

    return $job;
}

it('uses the normal archive flow for a full baseline and the next differential archive', function () {
    $this->freezeTime();
    [$backup, , , $server] = createMultiDestinationVolumeBackup([
        'backup_mode' => 'incremental',
        'full_backup_frequency' => 'weekly',
        'save_s3' => false,
        'stop_during_backup' => true,
        'retention_amount_locally' => 1,
    ]);
    fakeRemoteProcesses([
        '*test -s *archive.snar*' => 'local',
        '*du -b*' => '128',
        '*' => '',
    ]);

    (new VolumeBackupJob($backup))->handle();
    $full = $backup->executions()->sole();
    (new VolumeBackupJob($backup->fresh()))->handle();
    $delta = $backup->executions()->whereKeyNot($full->id)->sole();

    expect($full->fresh()->local_storage_deleted)->toBeFalse()
        ->and($full->archive_period)->toStartWith('weekly-')
        ->and($full->archive_base_id)->toBeNull()
        ->and($delta->archive_base_id)->toBe($full->id)
        ->and($delta->filename)->not->toBe($full->filename)
        ->and($delta->status)->toBe('success');
    Process::assertRan(fn ($process) => str_contains(remoteProcessScript($process), 'install -m 666')
        && str_contains(remoteProcessScript($process), $full->uuid.'/archive.snar')
        && str_contains(remoteProcessScript($process), $delta->uuid.'/archive.snar'));
    Process::assertRan(fn ($process) => str_contains(remoteProcessScript($process), 'tar -I')
        && str_contains(remoteProcessScript($process), '--listed-incremental=/archive-state/archive.snar'));
    Process::assertNotRan(fn ($process) => str_contains(remoteProcessScript($process), 'docker stop'));
    expect(fn () => app(PruneVolumeBackups::class)->handle(
        $backup, $server, 'volume-backup-test', time() + 30, deleteLocal: true, executionId: $full->id
    ))->toThrow(RuntimeException::class, 'dependent differential archives');

    $this->travel(7)->days();
    (new VolumeBackupJob($backup->fresh()))->handle();
    $next = $backup->executions()->latest('id')->firstOrFail();
    expect($next->archive_period)->not->toBe($full->archive_period)
        ->and($next->archive_base_id)->toBeNull();
});

it('can retire an old full archive and its last differential in the same size pass', function () {
    [$backup, , , $server] = createMultiDestinationVolumeBackup([
        'save_s3' => false, 'retention_amount_locally' => 0, 'retention_days_locally' => 0,
        'retention_max_storage_locally' => 15,
    ]);
    $archive = fn (string $name, int $size, array $settings = []) => $backup->executions()->create([
        ...$settings, 'status' => 'success', 'filename' => '/data/coolify/backups/'.$name.'.tar.gz',
        'size' => $size * 1024 ** 3, 'local_storage_deleted' => false, 'archive_period' => 'weekly-test',
    ]);
    $old = $archive('old-base', 10);
    $delta = $archive('old-delta', 1, ['archive_base_id' => $old->id]);
    $latest = $archive('new-base', 10);
    fakeRemoteProcesses([]);

    app(PruneVolumeBackups::class)->handle($backup, $server, 'volume-backup-test', time() + 30, includeSnapshots: false);

    expect($old->refresh()->local_storage_deleted)->toBeTrue()
        ->and($delta->refresh()->local_storage_deleted)->toBeTrue()
        ->and($latest->refresh()->local_storage_deleted)->toBeFalse();
});

it('leaves the full archive in place when deleting its expired differential fails', function () {
    [$backup, , , $server] = createMultiDestinationVolumeBackup([
        'save_s3' => false, 'retention_amount_locally' => 1, 'retention_days_locally' => 0,
    ]);
    $archive = fn (string $name, array $settings = []) => $backup->executions()->create([
        ...$settings, 'status' => 'success', 'filename' => '/data/coolify/backups/'.$name.'.tar.gz',
        'size' => 1024, 'local_storage_deleted' => false, 'archive_period' => 'weekly-test',
    ]);
    $old = $archive('old-base');
    $archive('old-delta', ['archive_base_id' => $old->id]);
    $archive('new-base');
    fakeRemoteProcesses([
        '*old-delta.tar.gz*' => Process::result(errorOutput: 'Read-only file system', exitCode: 1),
        '*' => '',
    ]);

    expect(fn () => app(PruneVolumeBackups::class)->handle($backup, $server, 'volume-backup-test', time() + 30, includeSnapshots: false))
        ->toThrow(RuntimeException::class, 'Read-only file system');
    Process::assertNotRan(fn ($process) => str_contains(remoteProcessScript($process), 'old-base.tar.gz'));
    expect($old->refresh()->local_storage_deleted)->toBeFalse();
});

it('clears leftover tar state when the last copies of an expired differential are removed', function () {
    [$backup, , , $server] = createMultiDestinationVolumeBackup([
        'save_s3' => false, 'retention_amount_locally' => 1, 'retention_days_locally' => 0,
    ]);
    $base = $backup->executions()->create([
        'status' => 'success', 'filename' => '/data/coolify/backups/base.tar.gz', 'archive_period' => 'weekly-test',
    ]);
    $old = $backup->executions()->create([
        'status' => 'success', 'filename' => '/data/coolify/backups/expired.tar.gz',
        'archive_period' => 'weekly-test', 'archive_base_id' => $base->id,
    ]);
    $backup->executions()->create([
        'status' => 'success', 'filename' => '/data/coolify/backups/latest.tar.gz',
        'archive_period' => 'weekly-test', 'archive_base_id' => $base->id,
    ]);
    fakeRemoteProcesses([]);

    app(PruneVolumeBackups::class)->handle($backup, $server, 'volume-backup-test', time() + 30, includeSnapshots: false);

    expect($old->refresh()->local_storage_deleted)->toBeTrue()
        ->and($base->refresh()->local_storage_deleted)->toBeFalse();
    Process::assertRan(fn ($process) => str_contains(remoteProcessScript($process), '.streams/'.$old->uuid.'/archive.snar'));
    Process::assertNotRan(fn ($process) => str_contains(remoteProcessScript($process), '.streams/'.$base->uuid.'/archive.snar'));
});

it('retries retired tar state cleanup after the archive has already expired', function (bool $disableRetention) {
    [$backup, , , $server] = createMultiDestinationVolumeBackup([
        'save_s3' => false, 'retention_amount_locally' => 1, 'retention_days_locally' => 0,
    ]);
    $base = $backup->executions()->create([
        'status' => 'success', 'filename' => '/data/coolify/backups/base.tar.gz', 'archive_period' => 'weekly-test',
    ]);
    $old = $backup->executions()->create([
        'status' => 'success', 'filename' => '/data/coolify/backups/expired.tar.gz',
        'archive_period' => 'weekly-test', 'archive_base_id' => $base->id,
    ]);
    $backup->executions()->create([
        'status' => 'success', 'filename' => '/data/coolify/backups/latest.tar.gz',
        'archive_period' => 'weekly-test', 'archive_base_id' => $base->id,
    ]);
    $state = '.streams/'.$old->uuid.'/archive.snar';
    fakeRemoteProcesses([
        '*'.$state.'*' => Process::result(errorOutput: 'SSH connection failed', exitCode: 255),
        '*' => '',
    ]);
    $prune = app(PruneVolumeBackups::class);

    expect(fn () => $prune->handle($backup, $server, 'volume-backup-test', time() + 30, includeSnapshots: false))
        ->toThrow(RuntimeException::class, 'SSH connection failed');
    expect($old->refresh()->local_storage_deleted)->toBeTrue();

    if ($disableRetention) {
        $backup->update(['retention_amount_locally' => 0, 'retention_max_storage_locally' => 0]);
    }

    fakeRemoteProcesses([]);
    $prune->handle($backup, $server, 'volume-backup-test', time() + 30, includeSnapshots: false);

    Process::assertRanTimes(fn ($process) => str_contains(remoteProcessScript($process), $state), 2);
    Process::assertRanTimes(fn ($process) => str_contains(remoteProcessScript($process), $old->filename));
})->with(['retention enabled' => [false], 'retention disabled' => [true]]);

it('keeps the retiring full archive receipt while a replica may still commit', function () {
    [$backup, $first, $second, $server] = createMultiDestinationVolumeBackup([
        'disable_local_backup' => true, 'retention_amount_s3' => 1,
    ]);
    $base = $backup->executions()->create([
        'status' => 'success', 'filename' => '/data/coolify/backups/old-base.tar.gz', 'archive_period' => 'old',
        'local_storage_deleted' => true, 'archive_streamed' => true, 's3_cleanup_pending' => true, 'size' => 128,
    ]);
    $base->s3Replicas()->create(['s3_storage_id' => $first->id, 's3_uploaded' => true]);
    $pending = $base->s3Replicas()->create(['s3_storage_id' => $second->id, 'object_path' => '/data/coolify/backups/old-base-2.tar.gz']);
    $next = $backup->executions()->create([
        'status' => 'success', 'filename' => '/data/coolify/backups/new-base.tar.gz', 'archive_period' => 'new',
        'local_storage_deleted' => true,
    ]);
    $next->s3Replicas()->create(['s3_storage_id' => $first->id, 's3_uploaded' => true]);
    fakeMultiDestinationS3Disks();
    fakeRemoteProcesses([]);

    app(PruneVolumeBackups::class)->handle($backup, $server, 'volume-backup-test', time() + 30, includeSnapshots: false);

    expect($base->refresh()->hasLiveS3Copies())->toBeFalse()->and($pending->refresh()->s3_storage_deleted)->toBeFalse();
    Process::assertNotRan(fn ($process) => str_contains(remoteProcessScript($process), '.streams/'.$base->uuid.'/result'));
});

it('retains the full archive on a destination while its differential receipt is pending', function (array $retention) {
    [$backup, $storage, , $server] = createMultiDestinationVolumeBackup([
        'disable_local_backup' => true, 'retention_amount_s3' => 0, 'retention_days_s3' => 0, ...$retention,
    ]);
    $archive = fn (array $settings) => $backup->executions()->create([
        ...$settings, 'local_storage_deleted' => true, 'archive_period' => 'weekly-test',
        'filename' => '/data/coolify/backups/fixture.tar.gz', 'size' => 10 * 1024 ** 3,
    ]);
    $base = $archive(['status' => 'success']);
    $baseCopy = $base->s3Replicas()->create(['s3_storage_id' => $storage->id, 's3_uploaded' => true]);
    $delta = $archive(['status' => 'failed', 'archive_base_id' => $base->id, 's3_cleanup_pending' => true]);
    $delta->s3Replicas()->create(['s3_storage_id' => $storage->id]);
    $new = $archive(['status' => 'success']);
    $new->s3Replicas()->create(['s3_storage_id' => $storage->id, 's3_uploaded' => true]);
    fakeMultiDestinationS3Disks();
    fakeRemoteProcesses([]);

    app(PruneVolumeBackups::class)->handle($backup, $server, 'volume-backup-test', time() + 30, includeSnapshots: false);
    expect($baseCopy->refresh()->s3_storage_deleted)->toBeFalse()
        ->and($backup->executions()->whereKey($base->id)->withoutRetainedDifferentials()->exists())->toBeFalse();

    $delta->update(['s3_cleanup_pending' => false]);
    app(PruneVolumeBackups::class)->handle($backup, $server, 'volume-backup-test', time() + 30, includeSnapshots: false);
    expect($baseCopy->refresh()->s3_storage_deleted)->toBeTrue();
})->with([
    'backup count' => [['retention_amount_s3' => 1]],
    'storage budget' => [['retention_max_storage_s3' => 15]],
]);

it('streams a differential only to destinations that have a confirmed full archive', function () {
    [$backup, $first, $second] = createMultiDestinationVolumeBackup([
        'backup_mode' => 'incremental', 'full_backup_frequency' => 'weekly', 'disable_local_backup' => true,
    ]);
    $disk = fakeMultiDestinationS3Disks();
    $query = fakeMultiDestinationS3Client();
    $disk->shouldReceive('getClient')->andReturn($query);
    $captured = [];
    fakeRemoteProcesses([
        '*test -s *archive.snar*' => 'remote',
        '*relay_archive*' => function ($process) use ($first, $second, &$captured) {
            $captured[] = remoteProcessScript($process);

            return count($captured) === 1 ? "size=128\n{$first->id}=128\n{$second->id}=128" : "size=64\n{$first->id}=64";
        },
        '*' => '',
    ]);
    (new VolumeBackupJob($backup))->handle();
    $full = $backup->executions()->sole();
    $firstKey = ltrim($full->s3Replicas()->where('s3_storage_id', $first->id)->sole()->object_path, '/');
    $secondKey = ltrim($full->s3Replicas()->where('s3_storage_id', $second->id)->sole()->object_path, '/');
    $query->shouldReceive('listObjectsV2')->with(['Bucket' => $first->bucket, 'Prefix' => $firstKey, 'MaxKeys' => 1])
        ->once()->andReturn(new Result(['Contents' => [['Key' => $firstKey, 'Size' => 128]]]));
    $query->shouldReceive('listObjectsV2')->with(['Bucket' => $second->bucket, 'Prefix' => $secondKey, 'MaxKeys' => 1])
        ->once()->andReturn(new Result);

    (new VolumeBackupJob($backup->fresh()))->handle();
    $delta = $backup->executions()->whereKeyNot($full->id)->sole();
    expect($delta->archive_base_id)->toBe($full->id)
        ->and($delta->size)->toBe(64)
        ->and($delta->status)->toBe('success')
        ->and($delta->local_storage_deleted)->toBeTrue()
        ->and($captured[1])->toContain($first->bucket)->not->toContain($second->bucket)
        ->and($delta->s3Replicas()->where('s3_storage_id', $second->id)->sole()->message)->toContain('full archive');
});

it('retries delivery of the saved incremental snapshot without capturing the volume twice', function () {
    [$backup, $primary, $secondary] = createMultiDestinationVolumeBackup(['backup_mode' => 'incremental', 'disable_local_backup' => true]);
    config(['constants.coolify.restic_backup_password' => str_repeat('x', 64)]);
    $sourceId = str_repeat('a', 64);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    $runner->shouldReceive('initialize')->once();
    $runner->shouldReceive('capture')->once()->andReturn(['id' => $sourceId, 'size' => 123, 'partial' => false]);
    $runner->shouldReceive('copy')->once()->andThrow(new RuntimeException('S3 offline'));
    $runner->shouldReceive('copy')->once()->andReturn($sourceId);
    app()->instance(RunIncrementalVolumeBackup::class, $runner);

    (queuedResticBackup($backup))->handle();
    $entry = $backup->executions()->sole();
    expect($entry->canRetryDelivery())->toBeTrue()
        ->and($entry->filename)->toBeNull()
        ->and($entry->isDownloadable())->toBeFalse()
        ->and($entry->s3Replicas->firstWhere('s3_storage_id', $primary->id)->snapshot_id)->toBe($sourceId);

    (queuedResticBackup($backup->fresh(), null, $entry->id))->handle();

    $entry = $backup->executions()->sole();
    expect($entry->snapshot_id)->toBe($sourceId)
        ->and($entry->message)->toBeNull()
        ->and($entry->canRetryDelivery())->toBeFalse()
        ->and($entry->s3Replicas->firstWhere('s3_storage_id', $secondary->id)->snapshot_id)->toBe($sourceId);
});

it('records incomplete snapshots without reporting a usable delivery', function () {
    [$backup] = createMultiDestinationVolumeBackup(['backup_mode' => 'incremental', 'disable_local_backup' => true]);
    config(['constants.coolify.restic_backup_password' => str_repeat('x', 64)]);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    $runner->shouldReceive('initialize')->once();
    $runner->shouldReceive('capture')->once()->andReturn(['id' => str_repeat('e', 64), 'size' => 123, 'partial' => true]);
    $runner->shouldNotReceive('copy');
    app()->instance(RunIncrementalVolumeBackup::class, $runner);

    (queuedResticBackup($backup))->handle();

    $entry = $backup->executions()->sole();
    expect($entry->status)->toBe('failed')
        ->and($entry->source_incomplete)->toBeTrue()
        ->and($entry->canRetryDelivery())->toBeFalse()
        ->and($entry->hasLiveS3Copies())->toBeFalse();
});

it('retains the last good snapshot when a new capture is incomplete', function () {
    [$backup] = createMultiDestinationVolumeBackup(['backup_mode' => 'incremental', 'disable_local_backup' => true, 'retention_amount_s3' => 1]);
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

    (queuedResticBackup($backup))->handle();
    (queuedResticBackup($backup->fresh()))->handle();

    expect($backup->executions()->where('snapshot_id', $good)->sole()->hasLiveS3Copies())->toBeTrue();
});

it('retains the last good replica when the following delivery fails', function () {
    [$backup, $primary, $secondary] = createMultiDestinationVolumeBackup(['backup_mode' => 'incremental', 'disable_local_backup' => true, 'retention_amount_s3' => 1]);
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

    (queuedResticBackup($backup))->handle();
    (queuedResticBackup($backup->fresh()))->handle();

    $firstRun = $backup->executions()->where('snapshot_id', $first)->sole();
    expect($firstRun->s3Replicas->firstWhere('s3_storage_id', $primary->id)->s3_storage_deleted)->toBeTrue()
        ->and($firstRun->s3Replicas->firstWhere('s3_storage_id', $secondary->id)->s3_storage_deleted)->toBeFalse();
});

it('rotates local repositories on schedule in the timezone used to trigger the backup', function (string $cadence, array $suffixes) {
    [$backup, , , $server] = createMultiDestinationVolumeBackup([
        'backup_mode' => 'incremental', 'full_backup_frequency' => $cadence, 'save_s3' => false,
    ]);
    $server->settings->update(['server_timezone' => 'America/Los_Angeles']);
    config(['constants.coolify.restic_backup_password' => str_repeat('x', 64)]);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    $runner->shouldReceive('initialize')->twice()->withArgs(fn ($server, $storage) => $storage === null);
    $runner->shouldReceive('capture')->twice()->andReturn(['id' => str_repeat('a', 64), 'size' => 80, 'partial' => false]);
    $runner->shouldNotReceive('copy');
    app()->instance(RunIncrementalVolumeBackup::class, $runner);

    $paths = [];
    foreach (['2027-02-01 07:55:00 UTC', '2027-02-01 08:05:00 UTC'] as $date) {
        $this->travelTo(new DateTimeImmutable($date));
        (queuedResticBackup($backup->fresh()))->handle();
        $entry = $backup->executions()->latest('id')->first();
        expect($entry->status)->toBe('success')
            ->and($entry->local_storage_deleted)->toBeFalse()
            ->and($entry->hasUsablePrimarySnapshot())->toBeTrue()
            ->and($entry->s3Replicas)->toBeEmpty();
        $paths[] = $entry->repository_path;
    }

    $prefix = ltrim(backup_dir(), '/').'/volumes/'.str($backup->team->name)->slug().'-'.$backup->team_id.'/'.$backup->backupable->uuid.'/restic/'.$backup->uuid.'/local-'.$server->uuid.'/';
    expect($paths[0])->toStartWith($prefix);
    if ($cadence === 'once') {
        expect($paths[0])->toBe($paths[1])->toEndWith('/continuous');
    } else {
        expect($paths[0])->toEndWith($suffixes[0])
            ->and($paths[1])->toEndWith($suffixes[1]);
    }
})->with([
    'weekly' => ['weekly', ['/2027-W04', '/2027-W05']],
    'monthly' => ['monthly', ['/2027-01', '/2027-02']],
    'one baseline' => ['once', []],
]);

it('records a failed remote-only run when its queued settings would stage data on disk', function (bool $switchToArchive) {
    [$backup, $primary] = createMultiDestinationVolumeBackup(['backup_mode' => 'incremental', 'disable_local_backup' => true]);
    $unrelated = $backup->executions()->create(['status' => 'running']);
    $queued = serialize(queuedResticBackup($backup));
    if ($switchToArchive) {
        $backup->update(['backup_mode' => ScheduledVolumeBackup::MODE_FULL]);
    } else {
        $backup->syncS3Storages([$primary->id]);
        $primary->delete();
    }

    $message = $switchToArchive ? 'backup settings changed' : ScheduledVolumeBackup::MISSING_REMOTE_DESTINATION;
    expect(fn () => unserialize($queued)->handle())->toThrow(RuntimeException::class, $message);
    unserialize($queued)->failed(new RuntimeException('worker failed'));

    $entry = $backup->executions()->whereKeyNot($unrelated->id)->sole();
    expect($entry->status)->toBe('failed')
        ->and($entry->message)->toContain($message)
        ->and($entry->local_storage_deleted)->toBeTrue()
        ->and($entry->repository_path)->toBeNull()
        ->and($unrelated->fresh()->status)->toBe('running');
})->with(['switched to a multi-destination tar archive' => [true], 'last destination removed' => [false]]);

it('never runs an archive job as a snapshot after the queue reloads the schedule', function (bool $legacy) {
    [$backup] = createMultiDestinationVolumeBackup();
    $job = queuedResticBackup($backup);
    if ($legacy) {
        // Jobs queued before archives carried a receipt UUID have no archiveExecutionUuid in the payload.
        $job->archiveExecutionUuid = null;
    }
    $payload = serialize($job);
    $backup->update(['backup_mode' => 'incremental']);
    $unrelated = $backup->executions()->create(['backup_mode' => 'full', 'status' => 'running']);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    $runner->shouldNotReceive('initialize', 'capture');
    app()->instance(RunIncrementalVolumeBackup::class, $runner);

    $worker = unserialize($payload);
    expect($worker->backup->backup_mode)->toBe('incremental')
        ->and(fn () => $worker->handle())->toThrow(RuntimeException::class, 'backup settings changed');
    unserialize($payload)->failed(new RuntimeException('worker failed'));

    $receipt = $backup->executions()->whereKeyNot($unrelated->id)->sole();
    expect($receipt->backup_mode)->toBe('full')
        ->and($receipt->status)->toBe('failed')
        ->and($receipt->repository_path)->toBeNull()
        ->and($receipt->filename)->toBeNull()
        ->and($unrelated->fresh()->status)->toBe('running');
    if (! $legacy) {
        expect($receipt->uuid)->toBe($job->archiveExecutionUuid);
    }
})->with(['new archive job' => false, 'legacy archive job' => true]);

it('counts archives and snapshots together at each destination when switching formats', function () {
    [$backup, $first, $second] = createMultiDestinationVolumeBackup([
        'retention_amount_locally' => 1, 'retention_amount_s3' => 1,
    ]);
    fakeMultiDestinationS3Disks();
    fakeRemoteProcesses(['*du -b*' => '128', '*' => '']);
    (queuedResticBackup($backup))->handle();
    $archive = $backup->executions()->sole();
    $snapshot = str_repeat('a', 64);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    $runner->shouldReceive('initialize')->once();
    $runner->shouldReceive('capture')->once()->andReturn(['id' => $snapshot, 'size' => 15, 'partial' => false]);
    $runner->shouldReceive('copy')->once()->andReturn($snapshot);
    $runner->shouldReceive('copy')->once()->andThrow(new RuntimeException('Mirror offline'));
    $runner->shouldReceive('forget')->once()->withArgs(fn ($server, $storage, $path, $password, $name, $deadline, $ids) => $storage?->is($first) && $ids === [$snapshot]);
    $runner->shouldReceive('prune')->once();
    app()->instance(RunIncrementalVolumeBackup::class, $runner);

    $backup->update(['backup_mode' => ScheduledVolumeBackup::MODE_INCREMENTAL]);
    (queuedResticBackup($backup->fresh()))->handle();

    expect($archive->fresh()->local_storage_deleted)->toBeTrue()
        ->and($archive->s3Replicas()->where('s3_storage_id', $first->id)->sole()->s3_storage_deleted)->toBeTrue()
        ->and($archive->s3Replicas()->where('s3_storage_id', $second->id)->sole()->s3_storage_deleted)->toBeFalse();
    $entry = $backup->executions()->where('snapshot_id', $snapshot)->sole();
    $backup->update(['backup_mode' => ScheduledVolumeBackup::MODE_FULL]);
    $this->travel(1)->seconds();
    (queuedResticBackup($backup->fresh()))->handle();

    $this->assertModelMissing($archive);
    expect($entry->fresh()->canRetryDelivery())->toBeTrue()
        ->and($entry->s3Replicas()->where('s3_storage_id', $first->id)->sole()->s3_storage_deleted)->toBeTrue();
});

it('counts archive bytes and stored packs together across format changes', function () {
    [$backup] = createMultiDestinationVolumeBackup([
        'save_s3' => false, 'retention_amount_locally' => 0, 'retention_max_storage_locally' => 0.0000002,
        'backup_mode' => ScheduledVolumeBackup::MODE_INCREMENTAL,
    ]);
    $first = str_repeat('a', 64);
    $second = str_repeat('b', 64);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    $runner->shouldReceive('repositoryBytes')->twice()->andReturn(60);
    $runner->shouldReceive('initialize')->twice();
    $runner->shouldReceive('capture')->twice()->andReturn(
        ['id' => $first, 'size' => 1000000, 'partial' => false],
        ['id' => $second, 'size' => 1000000, 'partial' => false],
    );
    $runner->shouldReceive('forget')->once()->withArgs(fn ($server, $storage, $path, $password, $name, $deadline, $ids) => $storage === null && $ids === [$first]);
    $runner->shouldReceive('prune')->once();
    app()->instance(RunIncrementalVolumeBackup::class, $runner);
    fakeRemoteProcesses(['*du -b*' => '128', '*' => '']);

    (queuedResticBackup($backup))->handle();
    $this->travel(3)->days();
    $backup->update(['backup_mode' => ScheduledVolumeBackup::MODE_FULL, 'retention_days_locally' => 2]);
    (queuedResticBackup($backup->fresh()))->handle();
    expect($backup->executions()->where('snapshot_id', $first)->sole()->local_storage_deleted)->toBeTrue();
    $archive = $backup->executions()->where('backup_mode', ScheduledVolumeBackup::MODE_FULL)->sole();
    $backup->update(['backup_mode' => ScheduledVolumeBackup::MODE_INCREMENTAL]);
    (queuedResticBackup($backup->fresh()))->handle();
    expect($archive->fresh()->local_storage_deleted)->toBeFalse();

    $this->travel(1)->seconds();
    $backup->update(['backup_mode' => ScheduledVolumeBackup::MODE_FULL]);
    (queuedResticBackup($backup->fresh()))->handle();

    $this->assertModelMissing($archive);
    expect($backup->executions()->where('snapshot_id', $second)->sole()->local_storage_deleted)->toBeFalse();
});

it('remeasures shared packs after evicting the oldest point at each destination', function () {
    [$backup, $remote, , $server] = createMultiDestinationVolumeBackup([
        'backup_mode' => 'incremental', 'retention_amount_locally' => 0, 'retention_amount_s3' => 0,
        'retention_max_storage_locally' => 1, 'retention_max_storage_s3' => 1,
    ]);
    $backup->syncS3Storages([$remote->id]);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    app()->instance(RunIncrementalVolumeBackup::class, $runner);
    $path = RunIncrementalVolumeBackup::repositoryPath('/data/coolify/backups/volumes/test/volume', $backup->uuid, 'local-'.$server->uuid, $backup->resticPassword(), null);
    $points = collect(['a', 'b', 'c'])->map(function ($letter) use ($backup, $remote, $path) {
        $id = str_repeat($letter, 64);
        $point = $backup->executions()->create([
            'backup_mode' => 'incremental', 'status' => 'success', 'size' => 1,
            'repository_path' => $path, 'snapshot_id' => $id, 'local_repository' => true,
        ]);
        $point->s3Replicas()->create(['s3_storage_id' => $remote->id, 'snapshot_id' => $id, 's3_uploaded' => true]);

        return $point;
    });
    $gib = 1024 ** 3;
    $runner->shouldReceive('repositoryBytes')->withArgs(fn ($server, $storage) => $storage === null)
        ->times(3)->andReturn(2 * $gib, 2 * $gib, $gib);
    $runner->shouldReceive('repositoryBytes')->withArgs(fn ($server, $storage) => $storage?->is($remote))->once()->andReturn($gib);
    foreach ($points->take(2) as $point) {
        $runner->shouldReceive('forget')->once()->ordered()->withArgs(fn ($server, $storage, $path, $password, $name, $deadline, $ids) => $storage === null && $ids === [$point->snapshot_id]);
    }
    $runner->shouldReceive('prune')->twice();
    app(PruneVolumeBackups::class)->handle($backup, $server, 'helper', time() + 60);

    expect($points->map(fn ($point) => $point->fresh()->local_storage_deleted)->all())->toBe([true, true, false])
        ->and($points->every(fn ($point) => ! $point->s3Replicas()->sole()->s3_storage_deleted))->toBeTrue();
});

it('reclaims packs from an interrupted capture in its original repository', function (bool $remote) {
    [$backup, $primary] = createMultiDestinationVolumeBackup([
        'backup_mode' => ScheduledVolumeBackup::MODE_INCREMENTAL, 'save_s3' => $remote,
        'disable_local_backup' => $remote, 'full_backup_frequency' => 'monthly',
    ]);
    $backup->syncS3Storages([$primary->id]);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    $runner->shouldReceive('initialize')->twice();
    $runner->shouldReceive('capture')->once()->andThrow(new RuntimeException('Interrupted'));
    $runner->shouldReceive('capture')->once()->andReturn(['id' => str_repeat('b', 64), 'size' => 100, 'partial' => false]);
    $runner->shouldReceive('prune')->once()->withArgs(fn ($server, $storage, $path) => str_ends_with($path, '/2027-01')
        && ($remote ? $storage?->is($primary) : $storage === null));
    $runner->shouldNotReceive('forget');
    app()->instance(RunIncrementalVolumeBackup::class, $runner);

    $this->travelTo(new DateTimeImmutable('2027-01-03'));
    $job = queuedResticBackup($backup);
    expect(fn () => $job->handle())->toThrow(RuntimeException::class, 'Interrupted');
    $job->failed(new RuntimeException('Interrupted'));
    $failed = $backup->executions()->sole();
    expect($remote ? $failed->s3Replicas()->sole()->prune_pending : $failed->local_prune_pending)->toBeTrue();
    $runner->shouldReceive('forgetInterruptedCapture')->once()
        ->withArgs(fn ($server, $storage, $path, $password, $name, $deadline, $scheduleUuid, $executionUuid) => $scheduleUuid === $backup->uuid
            && $executionUuid === $failed->uuid && $path === $failed->repository_path);
    $this->travelTo(new DateTimeImmutable('2027-02-02'));
    (queuedResticBackup($backup->fresh()))->handle();

    expect($remote ? $failed->s3Replicas()->sole()->prune_pending : $failed->fresh()->local_prune_pending)->toBeFalse();
})->with(['local repository' => false, 'remote repository' => true]);

it('keeps a local snapshot past retention until its failed mirror can be retried', function () {
    [$backup, $mirror] = createMultiDestinationVolumeBackup([
        'backup_mode' => 'incremental', 'retention_amount_locally' => 1, 'retention_amount_s3' => 1,
    ]);
    $backup->syncS3Storages([$mirror->id]);
    config(['constants.coolify.restic_backup_password' => str_repeat('x', 64)]);
    $first = str_repeat('a', 64);
    $second = str_repeat('b', 64);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    $runner->shouldReceive('initialize')->twice();
    $runner->shouldReceive('capture')->twice()->andReturn(
        ['id' => $first, 'size' => 50, 'partial' => false],
        ['id' => $second, 'size' => 20, 'partial' => false],
    );
    $runner->shouldReceive('copy')->once()->withArgs(fn ($server, $primary, $s3, $path, $name, $deadline, $id) => ! $primary && $s3->is($mirror) && $id === $first)
        ->andThrow(new RuntimeException('Mirror offline'));
    $runner->shouldReceive('copy')->once()->andReturn($second);
    $runner->shouldReceive('copy')->once()
        ->withArgs(fn ($server, $primary, $s3, $path, $name, $deadline, $id, $password) => $id === $first && $password === $backup->resticPassword())
        ->andReturn($first);
    app()->instance(RunIncrementalVolumeBackup::class, $runner);

    (queuedResticBackup($backup))->handle();
    (queuedResticBackup($backup->fresh()))->handle();
    $entry = $backup->executions()->where('snapshot_id', $first)->sole();
    expect($entry->s3Replicas()->sole()->prune_pending)->toBeTrue()
        ->and($entry->canRetryDelivery())->toBeTrue()
        ->and($entry->local_storage_deleted)->toBeFalse();

    $delivery = serialize(queuedResticBackup($backup, null, $entry->id));
    $backup->update(['backup_mode' => ScheduledVolumeBackup::MODE_FULL, 'disable_local_backup' => true]);
    unserialize($delivery)->handle();

    expect($entry->fresh()->canRetryDelivery())->toBeFalse()
        ->and($entry->s3Replicas()->sole()->snapshot_id)->toBe($first)
        ->and($entry->s3Replicas()->sole()->prune_pending)->toBeFalse();
});

it('releases the local primary for retention when an in-flight mirror is removed', function (bool $disableRemote) {
    [$backup, $kept, $removed] = createMultiDestinationVolumeBackup([
        'backup_mode' => 'incremental', 'retention_amount_locally' => 1, 'retention_amount_s3' => 0,
    ]);
    $first = str_repeat('a', 64);
    $second = str_repeat('b', 64);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    $runner->shouldReceive('initialize')->twice();
    $runner->shouldReceive('capture')->twice()->andReturn(
        ['id' => $first, 'size' => 50, 'partial' => false],
        ['id' => $second, 'size' => 20, 'partial' => false],
    );
    $runner->shouldReceive('copy')->once()->withArgs(fn ($server, $primary, $dest, $path, $name, $deadline, $id) => $dest->is($kept) && $id === $first)->andReturn($first);
    $runner->shouldReceive('copy')->once()->withArgs(fn ($server, $primary, $dest) => $dest->is($removed))->andReturnUsing(function () use ($backup, $kept, $disableRemote) {
        $edited = $backup->fresh();
        if ($disableRemote) {
            $edited->update(['save_s3' => false]);
        } else {
            $edited->syncS3Storages([$kept->id]);
        }
        throw new RuntimeException('Mirror disconnected while the schedule was edited.');
    });
    if (! $disableRemote) {
        $runner->shouldReceive('copy')->once()->withArgs(fn ($server, $primary, $dest, $path, $name, $deadline, $id) => $dest->is($kept) && $id === $second)->andReturn($second);
    }
    $runner->shouldReceive('forget')->once()->withArgs(fn ($server, $storage, $path, $password, $name, $deadline, $ids) => $storage === null && $ids === [$first]);
    $runner->shouldReceive('mirrorHasBackupData')->once()->withArgs(fn ($server, $storage) => $storage->is($removed))->andReturn(! $disableRemote);
    if (! $disableRemote) {
        $runner->shouldReceive('forget')->once()->withArgs(fn ($server, $storage, $path, $password, $name, $deadline, $ids) => $storage?->is($removed) && $ids === [$first]);
    }
    $runner->shouldReceive('prune')->times($disableRemote ? 1 : 2);
    app()->instance(RunIncrementalVolumeBackup::class, $runner);

    (queuedResticBackup($backup))->handle();
    $old = $backup->executions()->where('snapshot_id', $first)->sole();
    $abandoned = $old->s3Replicas()->where('s3_storage_id', $removed->id)->sole();
    expect($old->canRetryDelivery())->toBeFalse()
        ->and($abandoned->s3_storage_deleted)->toBeTrue()
        ->and($abandoned->prune_pending)->toBeFalse();
    (queuedResticBackup($backup->fresh(), null, $old->id))->handle();
    (queuedResticBackup($backup->fresh()))->handle();

    expect($old->fresh()->local_storage_deleted)->toBeTrue()
        ->and($old->s3Replicas()->where('s3_storage_id', $kept->id)->sole()->s3_storage_deleted)->toBeFalse()
        ->and($old->s3Replicas()->where('s3_storage_id', $kept->id)->sole()->snapshot_id)->toBe($first);
})->with(['remove failed mirror' => false, 'disable remote with destinations still selected' => true]);

it('cleans an unfinished mirror while preserving another receipt for its canonical ID', function (string $cause) {
    [$backup, $mirror, , $server] = createMultiDestinationVolumeBackup([
        'backup_mode' => 'incremental', 'retention_amount_locally' => 0, 'retention_amount_s3' => 0, 'retention_days_s3' => 0,
    ]);
    $backup->syncS3Storages([$mirror->id]);
    $id = str_repeat('a', 64);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    $runner->shouldReceive('initialize')->twice();
    $runner->shouldReceive('capture')->twice()->andReturn(['id' => $id, 'size' => 50, 'partial' => false]);
    $runner->shouldReceive('copy')->once()->andReturn($id);
    $runner->shouldReceive('copy')->once()->andReturnUsing(function () use ($backup) {
        expect($backup->executions()->latest('id')->first()->s3Replicas()->sole()->prune_pending)->toBeTrue();

        throw new RuntimeException('Mirror published before the receipt could be recorded');
    });
    $runner->shouldReceive('mirrorHasBackupData')->once()->andReturnTrue();
    $runner->shouldNotReceive('forget');
    $runner->shouldReceive('prune')->once()->withArgs(fn ($server, $storage) => $storage?->is($mirror));
    app()->instance(RunIncrementalVolumeBackup::class, $runner);
    (queuedResticBackup($backup))->handle();
    $complete = $backup->executions()->sole();
    (queuedResticBackup($backup->fresh()))->handle();
    $unfinished = $backup->executions()->whereKeyNot($complete->id)->sole();

    if ($cause === 'destination removed') {
        $backup->update(['save_s3' => false]);
    }
    if ($cause === 'primary lost') {
        $unfinished->update(['stop_recovery_pending' => true]);
        app(PruneVolumeBackups::class)->handle($backup, $server, 'helper', time() + 60);
        expect($unfinished->s3Replicas()->sole()->prune_pending)->toBeTrue();
        $unfinished->update(['local_storage_deleted' => true]);
    }
    $explicit = $cause === 'requested deletion';
    app(PruneVolumeBackups::class)->handle($backup, $server, 'helper', time() + 60, deleteRemote: $explicit, executionId: $explicit ? $unfinished->id : null);

    expect($unfinished->s3Replicas()->sole()->s3_storage_deleted)->toBeTrue()
        ->and($unfinished->s3Replicas()->sole()->prune_pending)->toBeFalse()
        ->and($complete->hasLiveS3Copies())->toBeTrue();
})->with(['requested deletion', 'destination removed', 'primary lost']);

it('forgets expired snapshots from their original repository after a baseline rotates', function () {
    [$backup, $primary] = createMultiDestinationVolumeBackup([
        'backup_mode' => 'incremental', 'disable_local_backup' => true, 'full_backup_frequency' => 'monthly', 'retention_amount_s3' => 1,
    ]);
    $backup->syncS3Storages([$primary->id]);
    config(['constants.coolify.restic_backup_password' => str_repeat('x', 64)]);
    $old = str_repeat('a', 64);
    $new = str_repeat('b', 64);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    $runner->shouldReceive('initialize')->twice();
    $runner->shouldReceive('capture')->twice()->andReturn(
        ['id' => $old, 'size' => 100, 'partial' => false],
        ['id' => $new, 'size' => 100, 'partial' => false],
    );
    $runner->shouldReceive('forget')->once()->withArgs(fn ($server, $storage, $path, $password, $name, $deadline, $ids) => str_ends_with($path, '/2027-01') && $ids === [$old]);
    $runner->shouldReceive('prune')->once();
    app()->instance(RunIncrementalVolumeBackup::class, $runner);

    $this->travelTo(new DateTimeImmutable('2027-01-02'));
    (queuedResticBackup($backup))->handle();
    $this->travelTo(new DateTimeImmutable('2027-02-02'));
    (queuedResticBackup($backup->fresh()))->handle();

    expect($backup->executions()->where('snapshot_id', $old)->sole()->hasLiveS3Copies())->toBeFalse()
        ->and($backup->executions()->where('snapshot_id', $new)->sole()->hasLiveS3Copies())->toBeTrue();
});

it('applies local age independently from mirror count and retries local pack reclamation', function () {
    [$backup, $mirror] = createMultiDestinationVolumeBackup([
        'backup_mode' => 'incremental', 'retention_amount_locally' => 0, 'retention_days_locally' => 2, 'retention_amount_s3' => 2,
    ]);
    $backup->syncS3Storages([$mirror->id]);
    $first = str_repeat('a', 64);
    $second = str_repeat('b', 64);
    $third = str_repeat('c', 64);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    $runner->shouldReceive('initialize')->times(3);
    $runner->shouldReceive('capture')->times(3)->andReturn(
        ['id' => $first, 'size' => 100, 'partial' => false],
        ['id' => $second, 'size' => 50, 'partial' => false],
        ['id' => $third, 'size' => 10, 'partial' => false],
    );
    $runner->shouldReceive('copy')->times(3)->andReturn($first, $second, $third);
    $runner->shouldReceive('forget')->once()->withArgs(fn ($server, $storage, $path, $password, $name, $deadline, $ids) => $storage === null && $ids === [$first]);
    $runner->shouldReceive('forget')->once()->withArgs(fn ($server, $storage, $path, $password, $name, $deadline, $ids) => $storage?->is($mirror) && $ids === [$first]);
    $runner->shouldReceive('prune')->once()->withArgs(fn ($server, $storage) => $storage === null)->andThrow(new RuntimeException('worker stopped'));
    $runner->shouldReceive('prune')->once()->withArgs(fn ($server, $storage) => $storage === null);
    $runner->shouldReceive('prune')->once()->withArgs(fn ($server, $storage) => $storage?->is($mirror));
    app()->instance(RunIncrementalVolumeBackup::class, $runner);

    $this->travelTo(new DateTimeImmutable('2027-01-03'));
    (queuedResticBackup($backup))->handle();
    $entry = $backup->executions()->sole();
    $this->travelTo(new DateTimeImmutable('2027-01-06'));
    (queuedResticBackup($backup->fresh()))->handle();
    expect($entry->fresh()->local_storage_deleted)->toBeTrue()
        ->and($entry->fresh()->local_prune_pending)->toBeTrue()
        ->and($entry->hasLiveS3Copies())->toBeTrue();

    $backup->update(['retention_days_locally' => 0]);
    (queuedResticBackup($backup->fresh()))->handle();

    expect($entry->fresh()->local_prune_pending)->toBeFalse()
        ->and($entry->hasLiveS3Copies())->toBeFalse()
        ->and($backup->executions()->where('snapshot_id', $second)->sole()->hasUsablePrimarySnapshot())->toBeTrue();
});

it('removes only the requested remote receipt while a sibling still references that snapshot', function () {
    [$backup, $mirror, , $server] = createMultiDestinationVolumeBackup(['backup_mode' => 'incremental']);
    $backup->syncS3Storages([$mirror->id]);
    $id = str_repeat('d', 64);
    $runner = Mockery::mock(RunIncrementalVolumeBackup::class);
    $runner->shouldReceive('initialize')->twice();
    $runner->shouldReceive('capture')->twice()->andReturn(['id' => $id, 'size' => 80, 'partial' => false]);
    $runner->shouldReceive('copy')->twice()->andReturn($id);
    $runner->shouldNotReceive('forget');
    $runner->shouldReceive('prune')->once()->withArgs(fn ($server, $storage) => $storage?->is($mirror));
    app()->instance(RunIncrementalVolumeBackup::class, $runner);
    (queuedResticBackup($backup))->handle();
    $first = $backup->executions()->sole();
    (queuedResticBackup($backup->fresh()))->handle();

    app(PruneVolumeBackups::class)->handle($backup, $server, 'volume-backup-test', time() + 60, deleteRemote: true, executionId: $first->id);

    expect($first->hasLiveS3Copies())->toBeFalse()
        ->and($first->fresh()->local_storage_deleted)->toBeFalse()
        ->and($backup->executions()->whereKeyNot($first->id)->sole()->hasLiveS3Copies())->toBeTrue();
});

it('records forgotten snapshots before retrying pack reclamation', function () {
    [$backup, $primary] = createMultiDestinationVolumeBackup(['backup_mode' => 'incremental', 'disable_local_backup' => true, 'retention_amount_s3' => 1]);
    $backup->team->discordNotificationSettings()->update(['discord_enabled' => true, 'backup_failure_discord_notifications' => true]);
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

    (queuedResticBackup($backup))->handle();
    (queuedResticBackup($backup->fresh()))->handle();

    $oldReplica = $backup->executions()->where('snapshot_id', $first)->sole()->s3Replicas()->sole();
    expect($oldReplica->s3_storage_deleted)->toBeTrue()
        ->and($oldReplica->prune_pending)->toBeTrue()
        ->and($backup->executions()->where('snapshot_id', $second)->sole()->message)->toContain('Snapshot retention failed');
    Notification::assertSentTo($backup->team, BackupSuccess::class, fn ($notification) => ! $notification->uploadFailed
        && str_contains($notification->warning ?? '', 'Snapshot retention failed'));

    (queuedResticBackup($backup->fresh()))->handle();

    expect($oldReplica->fresh()->prune_pending)->toBeFalse();
});

it('recovers a usable primary receipt when the worker dies during delivery', function () {
    [$backup, $primary, $secondary] = createMultiDestinationVolumeBackup(['backup_mode' => 'incremental', 'disable_local_backup' => true]);
    $job = queuedResticBackup($backup);
    $id = str_repeat('5', 64);
    $entry = $backup->executions()->create([
        'uuid' => $job->incrementalExecutionUuid,
        'backup_mode' => 'incremental', 'status' => 'running', 'snapshot_id' => $id,
        's3_storage_id' => $primary->id, 'local_storage_deleted' => true,
    ]);
    $entry->s3Replicas()->create(['s3_storage_id' => $primary->id, 'snapshot_id' => $id, 's3_uploaded' => true]);
    $entry->s3Replicas()->create(['s3_storage_id' => $secondary->id]);

    unserialize(serialize($job))->failed(new RuntimeException('worker timed out'));

    expect($entry->fresh()->canRetryDelivery())->toBeTrue();
});

it('reschedules only delivery of a saved snapshot when draining a Horizon worker', function () {
    Bus::fake();
    [$backup, $primary, $secondary] = createMultiDestinationVolumeBackup(['backup_mode' => 'incremental', 'disable_local_backup' => true]);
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

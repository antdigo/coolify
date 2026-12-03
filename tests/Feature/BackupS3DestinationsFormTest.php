<?php

use App\Actions\Shared\PruneVolumeBackups;
use App\Jobs\VolumeBackupJob;
use App\Livewire\Project\Database\BackupEdit;
use App\Livewire\Project\Database\BackupExecutions;
use App\Livewire\Project\Shared\Storages\VolumeBackups;
use App\Livewire\Storage\Resources as StorageResources;
use App\Models\Application;
use App\Models\Environment;
use App\Models\InstanceSettings;
use App\Models\LocalPersistentVolume;
use App\Models\PrivateKey;
use App\Models\Project;
use App\Models\S3Storage;
use App\Models\ScheduledDatabaseBackup;
use App\Models\ScheduledDatabaseBackupExecution;
use App\Models\ScheduledVolumeBackup;
use App\Models\ScheduledVolumeBackupExecution;
use App\Models\Server;
use App\Models\StandaloneDocker;
use App\Models\StandalonePostgresql;
use App\Models\Team;
use App\Models\User;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Support\Facades\Bus;
use Livewire\Livewire;

uses(RefreshDatabase::class);

function createS3StorageForDestinationsFormTest(Team $team, string $name): S3Storage
{
    return S3Storage::create([
        'name' => $name,
        'region' => 'us-east-1',
        'key' => 'key',
        'secret' => 'secret',
        'bucket' => str($name)->slug()->toString(),
        'endpoint' => 'https://s3.example.com',
        'is_usable' => true,
        'team_id' => $team->id,
    ]);
}

/**
 * @return array{0: Application, 1: LocalPersistentVolume, 2: StandalonePostgresql}
 */
function createResourcesForDestinationsFormTest(Team $team): array
{
    $privateKey = PrivateKey::factory()->create(['team_id' => $team->id]);
    $server = Server::factory()->create(['team_id' => $team->id, 'private_key_id' => $privateKey->id]);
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
    $database = StandalonePostgresql::create([
        'name' => 'pg-destinations',
        'image' => 'postgres:16-alpine',
        'postgres_user' => 'postgres',
        'postgres_password' => 'password',
        'postgres_db' => 'postgres',
        'environment_id' => $environment->id,
        'destination_id' => $destination->id,
        'destination_type' => $destination->getMorphClass(),
    ]);

    return [$application, $volume, $database];
}

function createDatabaseBackupForDestinationsFormTest(StandalonePostgresql $database, array $overrides = []): ScheduledDatabaseBackup
{
    return ScheduledDatabaseBackup::create([
        'frequency' => '0 0 * * *',
        'save_s3' => false,
        'database_type' => $database->getMorphClass(),
        'database_id' => $database->id,
        'team_id' => $database->team()->id,
        ...$overrides,
    ]);
}

beforeEach(function () {
    Server::flushIdentityMap();
    InstanceSettings::unguarded(fn () => InstanceSettings::firstOrCreate(['id' => 0]));

    $this->team = Team::factory()->create();
    $this->otherTeam = Team::factory()->create();
    $this->user = User::factory()->create();
    $this->user->teams()->attach($this->team, ['role' => 'admin']);
    $this->user->teams()->attach($this->otherTeam, ['role' => 'owner']);
    $this->actingAs($this->user);
    session(['currentTeam' => $this->team]);

    [$this->application, $this->volume, $this->database] = createResourcesForDestinationsFormTest($this->team);
    $this->firstStorage = createS3StorageForDestinationsFormTest($this->team, 'First S3');
    $this->secondStorage = createS3StorageForDestinationsFormTest($this->team, 'Second S3');
    $this->foreignStorage = createS3StorageForDestinationsFormTest($this->otherTeam, 'Foreign S3');
});

it('saves two S3 destinations for a database backup schedule', function () {
    $backup = createDatabaseBackupForDestinationsFormTest($this->database);

    Livewire::test(BackupEdit::class, ['backup' => $backup->fresh(), 'availableS3Storages' => $this->team->s3s])
        ->assertSee('First S3')
        ->assertSee('Second S3')
        ->assertSet('s3StorageIds', [$this->firstStorage->id])
        ->set('saveS3', true)
        ->set('s3StorageIds', [(string) $this->firstStorage->id, (string) $this->secondStorage->id])
        ->call('submit')
        ->assertHasNoErrors()
        ->assertDispatched('success');

    $backup->refresh();
    expect($backup->save_s3)->toBeTruthy()
        ->and($backup->s3_storage_id)->toBe($this->firstStorage->id)
        ->and($backup->s3Storages()->pluck('s3_storages.id')->sort()->values()->all())
        ->toBe([$this->firstStorage->id, $this->secondStorage->id]);
});

it('saves two S3 destinations for a volume backup schedule', function () {
    Livewire::test(VolumeBackups::class, ['storage' => $this->volume, 'resource' => $this->application])
        ->set('frequency', 'daily')
        ->set('saveToS3', true)
        ->set('s3StorageIds', [(string) $this->secondStorage->id, (string) $this->firstStorage->id])
        ->assertHasNoErrors()
        ->assertDispatched('success');

    $backup = ScheduledVolumeBackup::query()->sole();
    expect($backup->save_s3)->toBeTrue()
        ->and($backup->s3_storage_id)->toBe($this->secondStorage->id)
        ->and($backup->s3Storages()->pluck('s3_storages.id')->sort()->values()->all())
        ->toBe([$this->firstStorage->id, $this->secondStorage->id]);
});

it('drops S3 storages of another team after a team switch', function () {
    $backup = createDatabaseBackupForDestinationsFormTest($this->database, [
        'save_s3' => true,
        's3_storage_id' => $this->firstStorage->id,
    ]);
    $backup->syncS3Storages([$this->firstStorage->id]);

    $databaseComponent = Livewire::test(BackupEdit::class, ['backup' => $backup->fresh(), 'availableS3Storages' => $this->team->s3s]);
    $volumeComponent = Livewire::test(VolumeBackups::class, ['storage' => $this->volume, 'resource' => $this->application]);
    session(['currentTeam' => $this->otherTeam]);

    $databaseComponent->set('s3StorageIds', [$this->foreignStorage->id])
        ->assertHasErrors('s3StorageIds');
    expect($backup->fresh()->s3Storages()->pluck('s3_storages.id')->all())->toBe([$this->firstStorage->id]);

    $databaseComponent->set('s3StorageIds', [$this->secondStorage->id, $this->foreignStorage->id])
        ->assertHasNoErrors();
    expect($backup->fresh()->s3_storage_id)->toBe($this->secondStorage->id)
        ->and($backup->fresh()->s3Storages()->pluck('s3_storages.id')->all())->toBe([$this->secondStorage->id]);

    $volumeComponent->set('frequency', 'daily')
        ->set('saveToS3', true)
        ->set('s3StorageIds', [$this->foreignStorage->id])
        ->assertHasErrors('s3StorageIds');
    expect(ScheduledVolumeBackup::query()->count())->toBe(0);

    $volumeComponent->set('s3StorageIds', [$this->firstStorage->id, $this->foreignStorage->id])
        ->assertHasNoErrors();
    expect(ScheduledVolumeBackup::query()->sole()->s3Storages()->pluck('s3_storages.id')->all())
        ->toBe([$this->firstStorage->id]);
});

it('rejects S3 backups without a destination', function () {
    $backup = createDatabaseBackupForDestinationsFormTest($this->database, [
        'save_s3' => true,
        's3_storage_id' => $this->firstStorage->id,
    ]);
    $backup->syncS3Storages([$this->firstStorage->id]);

    Livewire::test(BackupEdit::class, ['backup' => $backup->fresh(), 'availableS3Storages' => $this->team->s3s])
        ->set('s3StorageIds', [])
        ->call('submit')
        ->assertHasErrors('s3StorageIds')
        ->assertDispatched('error');

    expect($backup->fresh()->save_s3)->toBeTruthy()
        ->and($backup->fresh()->s3Storages()->pluck('s3_storages.id')->all())->toBe([$this->firstStorage->id]);

    Livewire::test(VolumeBackups::class, ['storage' => $this->volume, 'resource' => $this->application])
        ->set('frequency', 'daily')
        ->set('saveToS3', true)
        ->set('s3StorageIds', [])
        ->call('save')
        ->assertHasErrors('s3StorageIds');

    expect(ScheduledVolumeBackup::query()->count())->toBe(0);
});

it('moves and removes one destination of a multi-destination schedule from the storage page', function () {
    $thirdStorage = createS3StorageForDestinationsFormTest($this->team, 'Third S3');
    $databaseBackup = createDatabaseBackupForDestinationsFormTest($this->database, ['save_s3' => true]);
    $databaseBackup->syncS3Storages([$this->firstStorage->id, $this->secondStorage->id]);
    $volumeBackup = ScheduledVolumeBackup::create([
        'backupable_type' => $this->volume->getMorphClass(),
        'backupable_id' => $this->volume->id,
        'team_id' => $this->team->id,
        'frequency' => 'daily',
        'enabled' => true,
        'save_s3' => true,
    ]);
    $volumeBackup->syncS3Storages([$this->firstStorage->id, $this->secondStorage->id]);

    Livewire::test(StorageResources::class, ['storage' => $this->secondStorage])
        ->assertSet("selectedStorages.{$databaseBackup->id}", $this->secondStorage->id)
        ->assertSet("selectedVolumeStorages.{$volumeBackup->id}", $this->secondStorage->id)
        ->assertSee('pg-destinations')
        ->assertSee('app-data');

    Livewire::test(StorageResources::class, ['storage' => $this->firstStorage])
        ->set("selectedStorages.{$databaseBackup->id}", $thirdStorage->id)
        ->call('moveBackup', $databaseBackup->id)
        ->set("selectedVolumeStorages.{$volumeBackup->id}", $thirdStorage->id)
        ->call('moveVolumeBackup', $volumeBackup->id);

    foreach ([$databaseBackup, $volumeBackup] as $backup) {
        $backup->refresh();
        expect($backup->s3_storage_id)->toBe($thirdStorage->id)
            ->and($backup->s3Storages()->pluck('s3_storages.id')->sort()->values()->all())
            ->toBe([$this->secondStorage->id, $thirdStorage->id]);
    }

    Livewire::test(StorageResources::class, ['storage' => $this->secondStorage])
        ->call('disableS3', $databaseBackup->id)
        ->call('disableVolumeS3', $volumeBackup->id);

    foreach ([$databaseBackup, $volumeBackup] as $backup) {
        $backup->refresh();
        expect($backup->save_s3)->toBeTruthy()
            ->and($backup->s3_storage_id)->toBe($thirdStorage->id)
            ->and($backup->s3Storages()->pluck('s3_storages.id')->all())->toBe([$thirdStorage->id]);
    }

    Livewire::test(StorageResources::class, ['storage' => $thirdStorage])
        ->call('disableS3', $databaseBackup->id)
        ->call('disableVolumeS3', $volumeBackup->id);

    foreach ([$databaseBackup, $volumeBackup] as $backup) {
        $backup->refresh();
        expect($backup->save_s3)->toBeFalsy()
            ->and($backup->s3_storage_id)->toBeNull()
            ->and($backup->s3Storages()->count())->toBe(0);
    }
});

it('shows the copy status of each destination in the execution lists', function () {
    $databaseBackup = createDatabaseBackupForDestinationsFormTest($this->database, ['save_s3' => true]);
    $databaseBackup->syncS3Storages([$this->firstStorage->id, $this->secondStorage->id]);
    $databaseExecution = ScheduledDatabaseBackupExecution::create([
        'scheduled_database_backup_id' => $databaseBackup->id,
        'status' => 'success',
        'filename' => '/backups/dump.dmp',
        's3_uploaded' => false,
    ]);
    $volumeBackup = ScheduledVolumeBackup::create([
        'backupable_type' => $this->volume->getMorphClass(),
        'backupable_id' => $this->volume->id,
        'team_id' => $this->team->id,
        'frequency' => 'daily',
        'save_s3' => true,
    ]);
    $volumeBackup->syncS3Storages([$this->firstStorage->id, $this->secondStorage->id]);
    $volumeExecution = ScheduledVolumeBackupExecution::create([
        'scheduled_volume_backup_id' => $volumeBackup->id,
        'status' => 'success',
        'filename' => '/backups/volume.tar.gz',
        's3_uploaded' => false,
    ]);
    foreach ([$databaseExecution, $volumeExecution] as $execution) {
        $execution->s3Replicas()->create(['s3_storage_id' => $this->firstStorage->id, 's3_uploaded' => true]);
        $execution->s3Replicas()->create(['s3_storage_id' => $this->secondStorage->id, 's3_uploaded' => false, 'message' => 'Access denied']);
    }

    Livewire::test(BackupExecutions::class, ['backup' => $databaseBackup])
        ->assertSeeInOrder(['First S3', 'Second S3 failed'])
        ->assertSee('Access denied');

    Livewire::test(VolumeBackups::class, ['storage' => $this->volume, 'resource' => $this->application, 'section' => 'executions'])
        ->assertSeeInOrder(['First S3', 'Second S3 failed']);
});

it('keeps a selected destination that is unusable for a while when other settings are saved', function () {
    $databaseBackup = createDatabaseBackupForDestinationsFormTest($this->database, ['save_s3' => true]);
    $databaseBackup->syncS3Storages([$this->firstStorage->id, $this->secondStorage->id]);
    $volumeBackup = ScheduledVolumeBackup::create([
        'backupable_type' => $this->volume->getMorphClass(),
        'backupable_id' => $this->volume->id,
        'team_id' => $this->team->id,
        'frequency' => '0 0 * * *',
        'save_s3' => true,
    ]);
    $volumeBackup->syncS3Storages([$this->firstStorage->id, $this->secondStorage->id]);
    $this->secondStorage->update(['is_usable' => false]);

    Livewire::test(BackupEdit::class, ['backup' => $databaseBackup->fresh(), 'availableS3Storages' => $this->team->s3s])
        ->assertSee('Second S3 (unavailable)')
        ->set('timeout', 7200)
        ->call('submit')
        ->assertHasNoErrors();
    Livewire::test(VolumeBackups::class, ['storage' => $this->volume, 'resource' => $this->application])
        ->assertSee('Second S3 (unavailable)')
        ->set('keepContainersRunning', false)
        ->call('save')
        ->assertHasNoErrors();

    expect($databaseBackup->s3Storages()->pluck('s3_storages.id')->sort()->values()->all())
        ->toBe([$this->firstStorage->id, $this->secondStorage->id])
        ->and($volumeBackup->s3Storages()->pluck('s3_storages.id')->sort()->values()->all())
        ->toBe([$this->firstStorage->id, $this->secondStorage->id]);
});

it('can save local and remote incremental schedules and switch back to full archives', function () {
    $params = ['storage' => $this->volume, 'resource' => $this->application];
    $component = Livewire::test(VolumeBackups::class, $params)
        ->assertSet('fullBackupFrequency', 'every_run')
        ->set('fullBackupFrequency', 'monthly')
        ->call('save')->assertHasNoErrors();

    $backup = $this->volume->scheduledBackups()->sole();
    expect($backup->backup_mode)->toBe('incremental')
        ->and($backup->full_backup_frequency)->toBe('monthly')
        ->and($backup->save_s3)->toBeFalse();

    $component->call('toggleS3')->assertHasNoErrors()
        ->set('disableLocalBackup', true)
        ->set('keepContainersRunning', false)->assertHasNoErrors();
    expect($backup->refresh()->save_s3)->toBeTrue()
        ->and($backup->disable_local_backup)->toBeTrue();

    Livewire::test(VolumeBackups::class, $params)
        ->assertSet('keepContainersRunning', false)
        ->assertSet('fullBackupFrequency', 'monthly')
        ->call('toggleS3')->assertHasNoErrors()
        ->set('fullBackupFrequency', 'every_run')
        ->call('save')->assertHasNoErrors();
    expect($backup->refresh()->backup_mode)->toBe('full')
        ->and($backup->save_s3)->toBeFalse()
        ->and($backup->disable_local_backup)->toBeFalse();
});

it('shows each incremental snapshot ID and queues delivery retry only for a complete source snapshot', function () {
    Bus::fake([VolumeBackupJob::class]);
    $backup = $this->volume->scheduledBackups()->create([
        'team_id' => $this->team->id,
        'frequency' => 'daily',
        'backup_mode' => 'full',
        'save_s3' => true,
    ]);
    $backup->syncS3Storages([$this->firstStorage->id, $this->secondStorage->id]);
    $execution = $backup->executions()->create([
        'status' => 'success',
        'backup_mode' => 'incremental',
        'snapshot_id' => str_repeat('a', 64),
        's3_storage_id' => $this->firstStorage->id,
        'repository_path' => 'volume-backups/stable-repository',
        's3_uploaded' => false,
    ]);
    $primaryReceipt = $execution->s3Replicas()->create(['s3_storage_id' => $this->firstStorage->id, 's3_uploaded' => true, 'snapshot_id' => str_repeat('b', 64)]);
    $execution->s3Replicas()->create(['s3_storage_id' => $this->secondStorage->id, 's3_uploaded' => false]);

    $component = Livewire::test(VolumeBackups::class, ['storage' => $this->volume, 'resource' => $this->application, 'section' => 'executions'])
        ->assertSeeInOrder([str_repeat('a', 64), 'volume-backups/stable-repository', 'First S3', str_repeat('b', 64), 'Second S3 failed'])
        ->assertDontSee('Download backup')
        ->assertSee('Delete backup');

    $execution->update(['status' => 'failed', 'source_incomplete' => true]);
    $component->call('retryDelivery', $execution->id)->assertDispatched('error')->assertSee('Partial source');
    Bus::assertNotDispatched(VolumeBackupJob::class);

    $component->call('cleanupFailed');
    expect($execution->fresh())->not->toBeNull();

    $execution->update(['status' => 'success', 'source_incomplete' => false]);
    $component->call('retryDelivery', $execution->id)->assertDispatched('error');
    Bus::assertNotDispatched(VolumeBackupJob::class);
    $primaryReceipt->update(['snapshot_id' => $execution->snapshot_id]);
    $component->call('retryDelivery', $execution->id)->assertDispatched('success');
    Bus::assertDispatched(VolumeBackupJob::class, fn ($job) => $job->backup->is($backup) && $job->retryExecutionId === $execution->id);

    Livewire::test(VolumeBackups::class, ['storage' => $this->volume, 'resource' => $this->application, 'section' => 'danger'])
        ->assertSee('Choose which stored backups to remove.')
        ->assertSee('Delete schedule')
        ->assertSee('Delete all local backups');
});

it('can move incremental backups to a validated WebDAV destination or remove the last destination', function (bool $remoteOnly) {
    $this->secondStorage->forceFill(['type' => 'webdav'])->save();
    $backup = $this->volume->scheduledBackups()->create([
        'team_id' => $this->team->id,
        'frequency' => 'daily',
        'backup_mode' => 'incremental',
        'save_s3' => true,
        'disable_local_backup' => $remoteOnly,
        'enabled' => true,
    ]);
    $backup->syncS3Storages([$this->firstStorage->id]);

    Livewire::test(StorageResources::class, ['storage' => $this->firstStorage])
        ->set("selectedVolumeStorages.{$backup->id}", $this->secondStorage->id)
        ->call('moveVolumeBackup', $backup->id)
        ->assertDispatched('success');

    expect($backup->fresh()->selectedS3Storages()->pluck('id')->all())->toBe([$this->secondStorage->id]);
    Livewire::test(StorageResources::class, ['storage' => $this->secondStorage])
        ->call('disableVolumeS3', $backup->id)
        ->assertDispatched('success');
    expect($backup->refresh()->save_s3)->toBe($remoteOnly)
        ->and($backup->enabled)->toBe(! $remoteOnly)
        ->and($backup->disable_local_backup)->toBe($remoteOnly);
})->with([false, true]);

it('requires explicit reconfiguration after deleting the last remote-only snapshot destination', function () {
    Bus::fake([VolumeBackupJob::class]);
    $backup = $this->volume->scheduledBackups()->create([
        'team_id' => $this->team->id, 'frequency' => 'daily', 'enabled' => true,
        'backup_mode' => 'incremental', 'save_s3' => true, 'disable_local_backup' => true,
    ]);
    $backup->syncS3Storages([$this->firstStorage->id]);
    $this->firstStorage->delete();

    expect($backup->refresh()->enabled)->toBeFalse()
        ->and($backup->save_s3)->toBeTrue()
        ->and($backup->disable_local_backup)->toBeTrue();
    $component = Livewire::test(VolumeBackups::class, ['storage' => $this->volume, 'resource' => $this->application])
        ->assertSet('s3StorageIds', [])
        ->set('retentionAmountS3', 3)->call('save')->assertHasNoErrors()
        ->call('toggleEnabled')->assertHasErrors('s3StorageIds')
        ->call('backupNow')->assertHasErrors('s3StorageIds');
    expect($backup->fresh()->enabled)->toBeFalse();
    Bus::assertNotDispatched(VolumeBackupJob::class);

    $component->set('s3StorageIds', [$this->secondStorage->id])->assertHasNoErrors()
        ->call('toggleEnabled')->assertHasNoErrors()
        ->call('backupNow');
    expect($backup->refresh()->enabled)->toBeTrue()
        ->and($backup->s3_storage_id)->toBe($this->secondStorage->id)
        ->and($backup->disable_local_backup)->toBeTrue();
    Bus::assertDispatched(VolumeBackupJob::class);
});

it('derives a stable repository password per schedule from the installation key and honors the existing override', function () {
    $backup = $this->volume->scheduledBackups()->create(['team_id' => $this->team->id, 'frequency' => 'daily']);
    config(['constants.coolify.restic_backup_password' => null]);

    $password = $backup->resticPassword();
    expect($backup->fresh()->resticPassword())->toBe($password);
    $backup->uuid = 'another-schedule';
    expect($backup->resticPassword())->not->toBe($password);

    $secret = str_repeat('r', 32);
    config(['constants.coolify.restic_backup_password' => $secret]);
    expect($backup->resticPassword())->toBe(hash_hmac('sha256', $backup->uuid, $secret));
});

it('preserves the receipt when removing a stored snapshot fails', function (bool $interrupted) {
    InstanceSettings::get()->update(['disable_two_step_confirmation' => true]);
    $backup = $this->volume->scheduledBackups()->create(['team_id' => $this->team->id, 'frequency' => 'daily']);
    $execution = $backup->executions()->create([
        'backup_mode' => 'incremental', 'status' => $interrupted ? 'failed' : 'success', 'snapshot_id' => $interrupted ? null : str_repeat('a', 64),
        'local_prune_pending' => $interrupted, 'repository_path' => 'test/repository',
        'local_repository' => true, 'local_storage_deleted' => false,
    ]);
    $prune = Mockery::mock(PruneVolumeBackups::class);
    $prune->shouldReceive('handle')->once()->andThrow(new RuntimeException('repository offline'));
    app()->instance(PruneVolumeBackups::class, $prune);

    Livewire::test(VolumeBackups::class, ['storage' => $this->volume, 'resource' => $this->application])
        ->call('cleanupFailed')
        ->call('deleteBackup', $execution->id, '')->assertDispatched('error');
    expect($execution->fresh())->not->toBeNull();
})->with([false, true]);

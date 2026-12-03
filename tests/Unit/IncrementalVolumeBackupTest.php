<?php

use App\Actions\Shared\RunIncrementalVolumeBackup;
use App\Models\InstanceSettings;
use App\Models\PrivateKey;
use App\Models\S3Storage;
use App\Models\Server;
use App\Models\Team;
use App\Rules\SafeWebhookUrl;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Process\PendingProcess;
use Illuminate\Support\Facades\Process;
use Illuminate\Support\Facades\Storage;
use Symfony\Component\Process\Process as ShellProcess;
use Tests\TestCase;

uses(TestCase::class, RefreshDatabase::class);

beforeEach(fn () => SafeWebhookUrl::resolveHostsUsing(fn (string $host) => match ($host) {
    'storage.example', 'target.example' => ['8.8.8.8'],
    'backups.storage.example' => ['8.8.4.4'],
    default => [],
}));

afterEach(fn () => SafeWebhookUrl::resolveHostsUsing(null));

function incrementalRunnerServer(): Server
{
    Storage::fake('ssh-keys');
    $team = Team::factory()->create();

    return Server::factory()->create([
        'team_id' => $team->id,
        'user' => 'ubuntu',
        'private_key_id' => PrivateKey::factory()->create(['team_id' => $team->id])->id,
    ]);
}

function incrementalRunnerPath(): string
{
    return 'data/coolify/backups/volumes/team-1/target/restic/schedule/local/5e884898da280471/continuous';
}

it('separates repositories by schedule, primary, password and period under the native directory', function () {
    $directory = '/data/coolify/backups/volumes/team-1/target';
    $path = incrementalRunnerPath();

    expect(RunIncrementalVolumeBackup::repositoryPath($directory, 'schedule', 'local', 'password', null))->toBe($path)
        ->and(RunIncrementalVolumeBackup::repositoryPath($directory, 'schedule', 'local', 'password', '2026-W53'))->toBe(dirname($path).'/2026-W53')
        ->and(RunIncrementalVolumeBackup::repositoryPath($directory, 'schedule', 'local', 'password', '2027-01'))->toBe(dirname($path).'/2027-01')
        ->and(RunIncrementalVolumeBackup::repositoryPath($directory, 'schedule', 'remote', 'password', null))->not->toBe($path)
        ->and(RunIncrementalVolumeBackup::repositoryPath($directory, 'schedule', 'local', 'new password', null))->not->toBe($path);
});

it('refuses persisted local paths outside a single volume repository before SSH', function (string $path) {
    Process::fake();
    expect(fn () => (new RunIncrementalVolumeBackup)->prune(incrementalRunnerServer(), null, $path, 'password', 'helper', time() + 60))
        ->toThrow(RuntimeException::class, 'Invalid restic repository path');
    Process::assertNothingRan();
})->with([
    'root' => '/',
    'backup root' => 'data/coolify/backups',
    'traversal' => '../'.incrementalRunnerPath(),
    'mount options' => incrementalRunnerPath().',readonly',
    'parent of period repositories' => dirname(incrementalRunnerPath()),
]);

it('rejects a local repository within its source before SSH', function () {
    Process::fake();
    expect(fn () => (new RunIncrementalVolumeBackup)->initialize(incrementalRunnerServer(), null, incrementalRunnerPath(), 'password', 'helper', time() + 60, '/data/coolify'))
        ->toThrow(RuntimeException::class, 'inside the backup source');
    Process::assertNothingRan();
});

it('mounts only the local repository for maintenance and sends its password over stdin', function () {
    $server = incrementalRunnerServer();
    Process::fake();

    (new RunIncrementalVolumeBackup)->prune($server, null, incrementalRunnerPath(), 'repository-secret', 'helper', time() + 60);

    Process::assertRan(fn (PendingProcess $process) => str_contains($process->command, 'sudo docker')
        && str_contains($process->command, 'source=/'.incrementalRunnerPath().',target=/repository')
        && ! str_contains($process->command, 'repository-secret')
        && ! str_contains($process->command, '--cap-add')
        && str_contains($process->input, 'RESTIC_REPOSITORY=/repository')
        && ! str_contains($process->input, 'AWS_'));
});

it('uses the same schedule and execution tag to clean up an interrupted capture', function () {
    $server = incrementalRunnerServer();
    $runner = new RunIncrementalVolumeBackup;
    $path = incrementalRunnerPath();
    $deadline = time() + 60;
    $id = str_repeat('a', 64);
    Process::fake(fn () => Process::result(json_encode(['message_type' => 'summary', 'snapshot_id' => $id])));

    $runner->capture($server, null, $path, 'password', 'volume-backup-interrupted', $deadline, 'data', 'true', 'schedule', fn ($command) => $command);
    $runner->forgetInterruptedCapture($server, null, $path, 'password', 'current-helper', $deadline, 'schedule', 'interrupted');

    Process::assertRan(fn (PendingProcess $process) => preg_match('/--json.*?backup.*?--host.*?schedule.*?--tag.*?volume-backup-interrupted.*?\/volume/s', $process->command));
    Process::assertRan(fn (PendingProcess $process) => preg_match('/forget.*?--host.*?schedule.*?--tag.*?volume-backup-interrupted.*?--unsafe-allow-remove-all/s', $process->command));
});

it('recognizes mirrors with no backup data after an interrupted initialization', function (int $exitCode, string $directories, bool $hasData) {
    $server = incrementalRunnerServer();
    $storage = new S3Storage(['endpoint' => 'https://storage.example', 'bucket' => 'backup', 'key' => 'backup', 'secret' => 'secret']);
    Process::fake(fn () => Process::result(output: $directories, exitCode: $exitCode));

    expect((new RunIncrementalVolumeBackup)->mirrorHasBackupData($server, $storage, incrementalRunnerPath(), 'helper', time() + 60))->toBe($hasData);
    Process::assertRan(fn (PendingProcess $process) => str_contains($process->command, 'lsf') && str_contains($process->command, '--dirs-only')
        && str_contains($process->command, 'storage.example=8.8.8.8')
        && str_contains($process->input, 'RCLONE_CONFIG_STORAGE_NO_HEAD_OBJECT=true'));
})->with([
    'never created' => [3, '', false], 'config and keys only' => [0, "keys/\n", false],
    'interrupted pack transfer' => [0, "data/\nkeys/\n", true], 'published snapshot' => [0, "snapshots/\n", true],
]);

it('mirrors a local repository read-only and publishes the requested snapshot last', function () {
    $server = incrementalRunnerServer();
    $storage = new S3Storage(['type' => 'webdav', 'endpoint' => 'https://storage.example/dav', 'key' => 'backup', 'secret' => 'private-password']);
    $id = str_repeat('a', 64);
    Process::fake();

    expect((new RunIncrementalVolumeBackup)->copy($server, null, $storage, incrementalRunnerPath(), 'helper', time() + 60, $id, 'repository-secret'))->toBe($id);
    Process::assertRan(fn (PendingProcess $process) => str_contains($process->command, 'source=/'.incrementalRunnerPath().',target=/repository,readonly')
        && str_contains($process->command, 'restic --no-cache --no-lock copy')
        && ! str_contains($process->command, 'repository-secret')
        && str_contains($process->input, 'RESTIC_FROM_REPOSITORY=/repository')
        && str_contains($process->input, 'RESTIC_PASSWORD=repository-secret')
        && str_contains($process->command, 'check --download')
        && strpos($process->command, 'check --download') < strpos($process->command, '/repository/keys')
        && str_contains($process->command, '/repository/snapshots') && str_contains($process->command, $id)
        && ! str_contains($process->command, '/repository/data')
        && strpos($process->command, 'restic --no-cache --no-lock copy') < strpos($process->command, '/repository/snapshots')
        && str_contains($process->input, 'RCLONE_CONFIG_DESTINATION_TYPE=webdav')
        && ! str_contains($process->command, 'private-password'));
});

it('opens SFTP and FTPS primaries through rclone with their configured root and verification', function (string $type, string $config) {
    $server = incrementalRunnerServer();
    $key = 'ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAILhw/KsYTF9TQOwQX1EAM3gI5oxDS9Daz5nNuCixSRXT';
    $storage = new S3Storage(['type' => $type, 'endpoint' => $type.'://storage.example/root', 'key' => 'backup', 'secret' => 'private-password']);
    $storage->forceFill(['sftp_host_key' => $key]);
    Process::fake();
    (new RunIncrementalVolumeBackup)->initialize($server, $storage, incrementalRunnerPath(), 'repository-secret', 'helper', time() + 60);

    Process::assertRan(fn (PendingProcess $process) => str_contains($process->command, '--volumes-from')
        && ! str_contains($process->command, 'private-password')
        && str_contains($process->input, 'RESTIC_REPOSITORY=rclone:storage:/root/'.incrementalRunnerPath())
        && str_contains($process->input, $config)
        && str_contains($process->command, 'storage.example=8.8.8.8'));
})->with([
    'pinned SFTP' => ['sftp', 'RCLONE_CONFIG_STORAGE_HOST_KEYS=ssh-ed25519 AAAAC3'],
    'explicit FTPS' => ['ftps', 'RCLONE_CONFIG_STORAGE_EXPLICIT_TLS=true'],
]);

it('applies skipped TLS verification only to the configured endpoint in a mixed copy', function () {
    $server = incrementalRunnerServer();
    $source = new S3Storage(['endpoint' => 'https://storage.example/s3', 'bucket' => 'backup', 'key' => 'backup', 'secret' => 'source-secret', 'skip_tls_verification' => true]);
    $destination = new S3Storage(['type' => 'webdav', 'endpoint' => 'https://target.example', 'key' => 'backup', 'secret' => 'target-secret']);
    Process::fake();
    (new RunIncrementalVolumeBackup)->copy($server, $source, $destination, incrementalRunnerPath(), 'helper', time() + 60, str_repeat('b', 64), 'repository-secret');

    Process::assertRan(fn (PendingProcess $process) => str_contains($process->command, 'source,override.no_check_certificate=true:backup/')
        && str_contains($process->command, 'target.example=8.8.8.8')
        && str_contains($process->command, 'storage.example=8.8.8.8')
        && ! str_contains($process->input, 'destination,override')
        && ! str_contains($process->input, 'RCLONE_NO_CHECK_CERTIFICATE')
        && str_contains($process->input, 'RCLONE_CONFIG_SOURCE_ENDPOINT=https://storage.example/s3'));
});

it('refuses to open an SFTP repository without its saved host key', function () {
    $server = incrementalRunnerServer();
    $storage = new S3Storage(['type' => 'sftp', 'endpoint' => 'sftp://storage.example/root', 'key' => 'backup', 'secret' => 'private-password']);
    Process::fake();

    expect(fn () => (new RunIncrementalVolumeBackup)->initialize($server, $storage, incrementalRunnerPath(), 'repository-secret', 'helper', time() + 60))
        ->toThrow(RuntimeException::class, S3Storage::SFTP_HOST_KEY_MISSING_MESSAGE);
    Process::assertNothingRan();
});

it('uses the saved virtual-hosted addressing style on native S3', function () {
    $server = incrementalRunnerServer();
    $storage = new S3Storage(['endpoint' => 'https://storage.example', 'bucket' => 'backups', 'region' => 'us-east-1', 'key' => 'access', 'secret' => 'private', 'use_path_style_endpoint' => false]);
    Process::fake();
    (new RunIncrementalVolumeBackup)->initialize($server, $storage, incrementalRunnerPath(), 'repository-secret', 'helper', time() + 60);

    Process::assertRan(fn (PendingProcess $process) => str_contains($process->command, 's3.bucket-lookup=dns')
        && str_contains($process->command, 'storage.example=8.8.8.8')
        && str_contains($process->command, 'backups.storage.example=8.8.4.4')
        && str_contains($process->input, 'RESTIC_REPOSITORY=s3:https://storage.example/'));
});

it('passes every validated IPv4 and IPv6 address once for a shared storage hostname', function () {
    $server = incrementalRunnerServer();
    SafeWebhookUrl::resolveHostsUsing(fn () => ['2001:4860:4860::8888', '8.8.8.8', '8.8.8.8', '8.8.4.4']);
    $source = new S3Storage(['endpoint' => 'https://storage.example', 'bucket' => 'source', 'key' => 'backup', 'secret' => 'private']);
    $destination = new S3Storage(['endpoint' => 'https://storage.example', 'bucket' => 'mirror', 'key' => 'backup', 'secret' => 'private']);
    Process::fake();
    (new RunIncrementalVolumeBackup)->copy($server, $source, $destination, incrementalRunnerPath(), 'helper', time() + 60, str_repeat('b', 64), 'password');

    Process::assertRan(fn (PendingProcess $process) => substr_count($process->command, 'storage.example=2001:4860:4860::8888') === 1
        && substr_count($process->command, 'storage.example=8.8.8.8') === 1
        && substr_count($process->command, 'storage.example=8.8.4.4') === 1
        && substr_count($process->input, 'ENDPOINT=https://storage.example') === 2);
});

it('requires a permitted IP for the S3 bucket hostname before remote maintenance', function () {
    $server = incrementalRunnerServer();
    SafeWebhookUrl::resolveHostsUsing(fn (string $host) => $host === 'storage.example' ? ['8.8.8.8'] : ['10.0.0.4']);
    $storage = new S3Storage(['endpoint' => 'https://storage.example', 'bucket' => 'backups', 'use_path_style_endpoint' => false]);
    Process::fake();
    expect(fn () => (new RunIncrementalVolumeBackup)->prune($server, $storage, incrementalRunnerPath(), 'password', 'helper', time() + 60))
        ->toThrow(RuntimeException::class, 'unsafe IP');
    Process::assertNothingRan();
});

it('pins an administrator-allowed private endpoint when capturing', function () {
    $server = incrementalRunnerServer();
    InstanceSettings::unguarded(fn () => InstanceSettings::query()->updateOrCreate(['id' => 0], ['webhook_allowed_internal_hosts' => ['storage.example']]));
    SafeWebhookUrl::resolveHostsUsing(fn () => ['10.0.0.4']);
    $storage = new S3Storage(['endpoint' => 'https://storage.example', 'bucket' => 'backups', 'key' => 'backup', 'secret' => 'private']);
    Process::fake(fn () => Process::result(json_encode(['message_type' => 'summary', 'snapshot_id' => str_repeat('a', 64)])));

    (new RunIncrementalVolumeBackup)->capture($server, $storage, incrementalRunnerPath(), 'password', 'helper', time() + 60, 'data', 'true', 'schedule', fn ($command) => $command);

    Process::assertRan(fn (PendingProcess $process) => str_contains($process->command, 'storage.example=10.0.0.4'));
});

it('mounts a development bind path containing Docker CSV and POSIX punctuation', function () {
    $server = incrementalRunnerServer();
    $server->ip = Server::DEV_TESTING_HOST_IP;
    config(['app.env' => 'local', 'constants.coolify.dev_data_volume' => 'runner_test']);
    $source = '/data/coolify/media,archive:"backup"';
    $mount = dockerReadOnlyFileMountOption(devHostDockerPath($server, $source), '/volume');
    $argument = ShellProcess::fromShellCommandline('set -- '.$mount.'; printf %s "$2"')->mustRun()->getOutput();
    expect(str_getcsv($argument, escape: ''))->toBe(['type=bind', 'source=/var/lib/docker/volumes/runner_test/_data/media,archive:"backup"', 'target=/volume', 'readonly']);

    Process::fake(fn () => Process::result(json_encode(['message_type' => 'summary', 'snapshot_id' => str_repeat('a', 64)])));
    (new RunIncrementalVolumeBackup)->capture($server, null, incrementalRunnerPath(), 'password', 'helper', time() + 60, $source, 'true', 'schedule', fn ($command) => $command);
    Process::assertRan(fn (PendingProcess $process) => str_contains($process->command, 'source=/var/lib/docker/volumes/runner_test/_data/media,archive:""backup""'));
});

it('allows a symlinked backup root and rejects source overlap or a symlink below the root before creating a repository', function () {
    $fixture = Storage::fake('repository-preflight-'.getmypid());
    $temp = $fixture->path('');
    $fixture->makeDirectory('store/backups');
    $fixture->makeDirectory('source');
    $fixture->makeDirectory('other');
    symlink($temp.'store/backups', $temp.'root');
    $server = new Server(['user' => 'root']);
    $preflight = new ReflectionMethod(RunIncrementalVolumeBackup::class, 'localRepository');
    $run = function (string $source) use ($server, $preflight, $temp) {
        [, $command] = $preflight->invoke(new RunIncrementalVolumeBackup, $server, '/'.incrementalRunnerPath(), $source, true);

        return ShellProcess::fromShellCommandline(str_replace(backup_dir(), rtrim($temp, '/').'/root', $command))->run();
    };

    expect($run($temp.'store'))->not->toBe(0);
    $fixture->assertMissing('store/backups/volumes');
    symlink($temp.'other', $temp.'store/backups/volumes');
    expect($run($temp.'source'))->not->toBe(0);
    unlink($temp.'store/backups/volumes');
    expect($run($temp.'source'))->toBe(0);
    expect(is_dir($temp.'root/'.substr(incrementalRunnerPath(), strlen(ltrim(backup_dir(), '/')) + 1)))->toBeTrue();
});

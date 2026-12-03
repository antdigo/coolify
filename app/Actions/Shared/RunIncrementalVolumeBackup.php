<?php

namespace App\Actions\Shared;

use App\Helpers\SshMultiplexingHelper;
use App\Models\S3Storage;
use App\Models\Server;
use DateTimeInterface;
use Illuminate\Contracts\Process\ProcessResult;
use RuntimeException;

class RunIncrementalVolumeBackup
{
    public static function repositoryPath(string $scheduleUuid, string $primaryUuid, string $password, ?DateTimeInterface $week): string
    {
        return 'data/coolify/backups/volumes/restic/'.$scheduleUuid.'/'.$primaryUuid.'/'.substr(hash('sha256', $password), 0, 16).($week ? '/'.$week->format('o-\\WW') : '');
    }

    private static function validSnapshotId(mixed $id): bool
    {
        return is_string($id) && preg_match('/^[0-9a-f]{64}$/D', $id) === 1;
    }

    public function initialize(Server $server, S3Storage $storage, string $path, string $password, string $name, int $deadline): void
    {
        $opened = $this->run($server, $storage, $path, $password, $name, $deadline, ['cat', 'config']);
        if ($opened->exitCode() === 10) {
            $this->requireSuccess($this->run($server, $storage, $path, $password, $name, $deadline, ['init']));
        } else {
            $this->requireSuccess($opened);
        }
    }

    /**
     * @return array{id: string, size: int, partial: bool}
     */
    public function capture(
        Server $server, S3Storage $storage, string $path, string $password, string $name, int $deadline,
        string $source, string $verifySource, string $host, callable $wrap,
    ): array {
        $result = $this->run($server, $storage, $path, $password, $name, $deadline, [
            '--json', 'backup', '--host', $host, '/volume',
        ], volume: $source, verifySource: $verifySource, wrap: $wrap);
        if ($result->exitCode() !== 3) {
            $this->requireSuccess($result);
        }

        foreach (array_reverse(explode("\n", trim($result->output()))) as $line) {
            $record = json_decode($line, true);
            if (($record['message_type'] ?? null) === 'summary' && self::validSnapshotId($record['snapshot_id'] ?? null)) {
                return [
                    'id' => $record['snapshot_id'],
                    'size' => (int) ($record['data_added_packed'] ?? $record['data_added'] ?? 0),
                    'partial' => $result->exitCode() === 3,
                ];
            }
        }

        throw new RuntimeException('Restic did not report a saved snapshot.');
    }

    public function copy(
        Server $server, S3Storage $primary, S3Storage $destination, string $path,
        string $name, int $deadline, string $id,
    ): string {
        if (! self::validSnapshotId($id)) {
            throw new RuntimeException('Invalid restic snapshot identifier.');
        }

        $env = $this->rcloneCredentials('SOURCE', $primary) + $this->rcloneCredentials('DESTINATION', $destination);
        $source = 'source:'.$primary->bucket.'/'.$path;
        $target = 'destination:'.$destination->bucket.'/'.$path;
        $rclone = 'rclone --config=/dev/null --s3-no-check-bucket --immutable --checksum --transfers=4 --checkers=4'
            .' --buffer-size=4Mi --s3-upload-concurrency=2 --s3-chunk-size=8Mi --stats=0';
        $copy = fn (string $command, string $suffix): string => $rclone.' '.$command.' '
            .escapeshellarg($source.'/'.$suffix).' '.escapeshellarg($target.'/'.$suffix);
        $commands = [$copy('copyto', 'config')];
        foreach (['keys', 'data', 'index'] as $directory) {
            $commands[] = $copy('copy', $directory);
        }
        $commands[] = $copy('copyto', 'snapshots/'.$id);

        // Publish this snapshot only once its encrypted objects are available in the replica.
        $this->requireSuccess($this->runContainer(
            $server, $name, $deadline, $env,
            config('constants.coolify.rclone_image'), ['sh', '-ec', implode("\n", $commands)],
        ));

        return $id;
    }

    private function rcloneCredentials(string $remote, S3Storage $storage): array
    {
        $prefix = 'RCLONE_CONFIG_'.$remote.'_';

        return [
            $prefix.'TYPE' => 's3',
            $prefix.'PROVIDER' => 'Other',
            $prefix.'ENDPOINT' => $storage->endpoint,
            $prefix.'REGION' => $storage->region ?: 'us-east-1',
            $prefix.'ACCESS_KEY_ID' => $storage->key,
            $prefix.'SECRET_ACCESS_KEY' => $storage->secret,
            $prefix.'FORCE_PATH_STYLE' => $storage->usesPathStyleEndpoint() ? 'true' : 'false',
        ];
    }

    public function forget(
        Server $server, S3Storage $storage, string $path, string $password, string $name, int $deadline, array $ids,
    ): void {
        $listing = $this->run($server, $storage, $path, $password, $name, $deadline, ['snapshots', '--json']);
        $this->requireSuccess($listing);

        $existing = array_column(json_decode($listing->output(), true, flags: JSON_THROW_ON_ERROR), 'id');
        foreach (array_chunk(array_values(array_intersect($ids, $existing)), 200) as $batch) {
            $this->requireSuccess($this->run($server, $storage, $path, $password, $name, $deadline, ['forget', ...$batch]));
        }
    }

    public function prune(Server $server, S3Storage $storage, string $path, string $password, string $name, int $deadline): void
    {
        $this->requireSuccess($this->run($server, $storage, $path, $password, $name, $deadline, ['prune']));
    }

    public function expireWeek(Server $server, S3Storage $storage, string $path, string $name, int $deadline): void
    {
        if (! preg_match('~^data/coolify/backups/volumes/restic/[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}/[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}/[0-9a-f]{16}/[0-9]{4}-W[0-9]{2}$~D', $path)) {
            throw new RuntimeException('Invalid weekly restic repository path.');
        }

        $this->requireSuccess($this->runContainer(
            $server, $name, $deadline, $this->rcloneCredentials('SOURCE', $storage),
            config('constants.coolify.rclone_image'), [
                'rclone', '--config=/dev/null', '--s3-no-check-bucket', 'delete', 'source:'.$storage->bucket.'/'.$path,
            ],
        ));
    }

    private function repository(S3Storage $storage, string $path): string
    {
        if (! $storage->supportsIncrementalVolumeBackup()) {
            throw new RuntimeException('Incremental backups require a base S3 endpoint with certificate verification enabled.');
        }

        return 's3:'.rtrim($storage->endpoint, '/').'/'.$storage->bucket.'/'.$path;
    }

    private function credentials(S3Storage $storage): array
    {
        return [
            'AWS_ACCESS_KEY_ID' => $storage->key,
            'AWS_SECRET_ACCESS_KEY' => $storage->secret,
            'AWS_DEFAULT_REGION' => $storage->region ?: 'us-east-1',
        ];
    }

    private function run(
        Server $server, S3Storage $storage, string $path, string $password, string $name, int $deadline,
        array $arguments, ?string $volume = null,
        string $verifySource = '', ?callable $wrap = null,
    ): ProcessResult {
        $env = [
            ...$this->credentials($storage),
            'RESTIC_PASSWORD' => $password,
            'RESTIC_REPOSITORY' => $this->repository($storage, $path),
        ];
        $lookup = $storage->usesPathStyleEndpoint() ? 'path' : 'auto';

        return $this->runContainer(
            $server, $name, $deadline, $env, config('constants.coolify.restic_backup_image'),
            ['restic', '--no-cache', '-o', 's3.connections=4', '-o', 's3.bucket-lookup='.$lookup, ...$arguments],
            $volume, $verifySource, $wrap,
        );
    }

    private function runContainer(
        Server $server, string $name, int $deadline, array $env, string $image, array $arguments,
        ?string $volume = null, string $verifySource = '', ?callable $wrap = null,
    ): ProcessResult {
        $seconds = $deadline - time();
        if ($seconds < 1) {
            throw new RuntimeException('The volume backup reached its time limit.', 124);
        }

        $input = '';
        foreach ($env as $key => $value) {
            if (strpbrk($value, "\r\n\0") !== false) {
                throw new RuntimeException('An invalid newline was found in the repository configuration.');
            }
            $input .= $key.'='.$value."\n";
        }

        $docker = $server->isNonRoot() ? 'sudo docker' : 'docker';
        $name = escapeshellarg($name);
        $image = escapeshellarg($image);
        $mount = $volume === null ? '' : ' -v '.escapeshellarg($volume.':/volume:ro').' --cap-add=DAC_OVERRIDE';
        $entrypoint = escapeshellarg(array_shift($arguments));
        $command = implode(' ', array_map(escapeshellarg(...), $arguments));
        $run = "timeout -k 5s {$seconds}s {$docker} run --rm --name {$name} --read-only"
            .' --tmpfs /tmp:rw,noexec,nosuid,nodev,size=512m --cap-drop=ALL --security-opt=no-new-privileges'
            .' --env-file "$envfile"'.$mount." --entrypoint {$entrypoint} {$image} {$command}";
        if ($wrap) {
            $run = $wrap($run);
        }
        $script = <<<SH
            set -eu
            umask 077
            envfile=\$(mktemp)
            export envfile
            cleanup() { {$docker} rm -f {$name} >/dev/null 2>&1 || true; rm -f "\$envfile"; }
            trap cleanup EXIT
            trap 'exit 143' HUP INT TERM
            cat > "\$envfile"
            {$verifySource}
            {$run}
            SH;
        $ssh = SshMultiplexingHelper::generateSshStdinCommand(
            $server, 'sh -c '.escapeshellarg($script), disableMultiplexing: true, commandTimeout: $seconds + 12,
        );
        $result = runSshProcess($ssh, $seconds + 14, $input);
        SshMultiplexingHelper::noticeHostKeyMismatch($server, $result);

        return $result;
    }

    private function requireSuccess(ProcessResult $result): void
    {
        if ($result->failed()) {
            throw new RuntimeException('Restic failed with exit code '.$result->exitCode().'.', $result->exitCode());
        }
    }
}

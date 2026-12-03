<?php

namespace App\Actions\Shared;

use App\Helpers\SshMultiplexingHelper;
use App\Models\S3Storage;
use App\Models\Server;
use App\Rules\SafeWebhookUrl;
use App\Services\RcloneTransfer;
use App\Support\ValidationPatterns;
use GuzzleHttp\Psr7\Uri;
use Illuminate\Contracts\Process\ProcessResult;
use RuntimeException;

class RunIncrementalVolumeBackup
{
    public static function repositoryPath(string $backupDirectory, string $scheduleUuid, string $primaryUuid, string $password, ?string $period): string
    {
        if (! str_starts_with($backupDirectory, '/')) {
            throw new RuntimeException('Invalid restic repository path.');
        }
        $path = substr($backupDirectory, 1).'/restic/'.$scheduleUuid.'/'.$primaryUuid.'/'.substr(hash('sha256', $password), 0, 16);
        $path .= '/'.($period ?? 'continuous');
        self::validatePath($path);

        return $path;
    }

    private static function validatePath(string $path, bool $allowLegacy = false): void
    {
        $root = preg_quote(ltrim(backup_dir(), '/').'/volumes/', '~');
        $id = '[a-zA-Z0-9_-]+';
        $identity = "restic/$id/$id/[0-9a-f]{16}";
        $period = '(?:continuous|[0-9]{4}-(?:W[0-9]{2}|[0-9]{2}))';
        $pattern = "$id/$id/$identity/$period";
        if ($allowLegacy) {
            $pattern = "(?:$pattern|$identity(?:/[0-9]{4}-W[0-9]{2})?)";
        }
        if (! preg_match("~^{$root}{$pattern}$~D", $path)) {
            throw new RuntimeException('Invalid restic repository path.');
        }
    }

    private static function validSnapshotId(mixed $id): bool
    {
        return is_string($id) && preg_match('/^[0-9a-f]{64}$/D', $id) === 1;
    }

    public function initialize(Server $server, ?S3Storage $storage, string $path, string $password, string $name, int $deadline, ?string $source = null): void
    {
        $opened = $this->run($server, $storage, $path, $password, $name, $deadline, ['cat', 'config'], source: $source, createDirectory: true);
        if ($opened->exitCode() === 10) {
            $this->requireSuccess($this->run($server, $storage, $path, $password, $name, $deadline, ['init'], source: $source));
        } else {
            $this->requireSuccess($opened);
        }
    }

    /**
     * @return array{id: string, size: int, partial: bool}
     */
    public function capture(
        Server $server, ?S3Storage $storage, string $path, string $password, string $name, int $deadline,
        string $source, string $verifySource, string $host, callable $wrap,
    ): array {
        $result = $this->run($server, $storage, $path, $password, $name, $deadline, [
            '--json', 'backup', '--host', $host, '--tag', $name, '/volume',
        ], source: $source, capture: true, verifySource: $verifySource, wrap: $wrap);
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
        Server $server, ?S3Storage $primary, S3Storage $destination, string $path,
        string $name, int $deadline, string $id, string $password,
    ): string {
        if (! self::validSnapshotId($id)) {
            throw new RuntimeException('Invalid restic snapshot identifier.');
        }

        self::validatePath($path, allowLegacy: $primary !== null);
        $env = $this->rcloneCredentials('destination', $destination);
        $mount = $prepare = '';
        if ($primary === null) {
            $source = '/repository';
            [$mount, $prepare] = $this->localRepository($server, '/'.$path, readOnly: true);
        } else {
            $env += $this->rcloneCredentials('source', $primary);
            $source = $this->rclonePath('source', $primary, $path);
        }
        $mount .= $this->endpointHostOptions($primary, $destination);
        $target = $this->rclonePath('destination', $destination, $path);
        // All mirror operands are directories. A restricted S3 identity may get 403 probing a prefix as an object.
        if ($destination->isS3()) {
            $env['RCLONE_CONFIG_DESTINATION_NO_HEAD_OBJECT'] = 'true';
        }
        if ($primary?->isS3()) {
            $env['RCLONE_CONFIG_SOURCE_NO_HEAD_OBJECT'] = 'true';
        }
        $env += [
            'RESTIC_PASSWORD' => $password,
            'RESTIC_FROM_PASSWORD' => $password,
            'RESTIC_FROM_REPOSITORY' => $primary ? 'rclone:'.$source : $source,
            'RESTIC_REPOSITORY' => 'rclone:mirror:',
            'RCLONE_CONFIG' => '/dev/null',
            'RCLONE_CONFIG_REPLICA_TYPE' => 'alias',
            'RCLONE_CONFIG_REPLICA_REMOTE' => $target,
            // Copy reachable blobs directly into the real index and data directories. Restic's new snapshot ID
            // and lock are temporary. Only the canonical source snapshot is published to the physical replica.
            'RCLONE_CONFIG_OBJECTS_TYPE' => 'combine',
            'RCLONE_CONFIG_OBJECTS_UPSTREAMS' => 'keys=replica:keys data=replica:data index=replica:index locks=/tmp/locks snapshots=/tmp/snapshots',
            // Combine mounts directories only. The empty read-only upstream makes its absent root config
            // a file-not-found result for the outer union, which supplies the verified config file.
            'RCLONE_CONFIG_TREE_TYPE' => 'union',
            'RCLONE_CONFIG_TREE_UPSTREAMS' => '/tmp/empty:ro objects:',
            'RCLONE_CONFIG_TREE_CREATE_POLICY' => 'ff',
            'RCLONE_CONFIG_MIRROR_TYPE' => 'union',
            'RCLONE_CONFIG_MIRROR_UPSTREAMS' => '/tmp/metadata:ro tree:',
            'RCLONE_CONFIG_MIRROR_CREATE_POLICY' => 'ff',
        ];
        $rclone = 'rclone --s3-no-check-bucket --transfers=4 --checkers=4 --buffer-size=4Mi --s3-upload-concurrency=2 --s3-chunk-size=8Mi --stats=0';
        $script = implode("\n", [
            'mkdir -p /tmp/metadata /tmp/empty /tmp/snapshots /tmp/locks',
            $rclone.' copy --immutable --max-depth 1 --include /config '.escapeshellarg($source).' replica:',
            $rclone.' check --download --max-depth 1 --include /config '.escapeshellarg($source).' replica:',
            $rclone.' copy --max-depth 1 --include /config replica: /tmp/metadata',
            'test -s /tmp/metadata/config',
            $rclone.' copy --immutable '.escapeshellarg($source.'/keys').' replica:keys',
            'restic --no-cache --no-lock copy '.escapeshellarg($id),
            // Restic can skip a missing source snapshot. Require a completed copy before publishing the receipt.
            'set -- /tmp/snapshots/*; [ "$#" -eq 1 ] && [ -f "$1" ] || exit 1',
            'echo '.escapeshellarg($id).' > /tmp/snapshot-id',
            $rclone.' copy --immutable --files-from-raw /tmp/snapshot-id '.escapeshellarg($source.'/snapshots').' replica:snapshots',
            $rclone.' cat --files-from-raw /tmp/snapshot-id replica:snapshots > /tmp/receipt',
            'echo '.escapeshellarg($id.'  /tmp/receipt').' | sha256sum -c -',

        ]);

        $this->requireSuccess($this->runContainer(
            $server, $name, $deadline, $env, config('constants.coolify.restic_backup_image'),
            ['sh', '-ec', $script], $mount, $prepare, useRclone: true,
        ));

        return $id;
    }

    private function rcloneCredentials(string $remote, S3Storage $storage): array
    {
        $options = $storage->isS3() ? [
            'type' => 's3',
            'provider' => 'Other',
            'endpoint' => $storage->endpoint,
            'region' => $storage->region ?: 'us-east-1',
            'access_key_id' => $storage->key,
            'secret_access_key' => $storage->secret,
            'force_path_style' => $storage->usesPathStyleEndpoint() ? 'true' : 'false',
            'no_check_bucket' => 'true',
        ] : $storage->rcloneConfigOptions();
        $env = [];
        foreach ($options as $key => $value) {
            $env['RCLONE_CONFIG_'.strtoupper($remote.'_'.$key)] = $value;
        }

        return $env;
    }

    private function rclonePath(string $remote, S3Storage $storage, string $path): string
    {
        if (! $storage->isS3()) {
            return $remote.substr($storage->rcloneRemotePath($path), strlen(S3Storage::RCLONE_REMOTE));
        }

        return $remote.($storage->skip_tls_verification ? ',override.no_check_certificate=true' : '').':'.$storage->bucket.'/'.$path;
    }

    public function mirrorHasBackupData(Server $server, S3Storage $storage, string $path, string $name, int $deadline): bool
    {
        // A failed copy can leave packs without a valid config or key.
        $listing = $this->inspectRepository($server, $storage, $path, $name, $deadline, ['lsf', '--dirs-only']);
        if ($listing->exitCode() === 3) { // rclone's directory-not-found exit code
            return false;
        }
        $this->requireSuccess($listing);

        return array_intersect(['data/', 'index/', 'snapshots/'], explode("\n", trim($listing->output()))) !== [];
    }

    public function repositoryBytes(Server $server, ?S3Storage $storage, string $path, string $name, int $deadline): int
    {
        $size = $this->inspectRepository($server, $storage, $path, $name, $deadline, ['size', '--json', '--include', '/data/**']);
        $this->requireSuccess($size);
        $report = json_decode($size->output(), true, flags: JSON_THROW_ON_ERROR);
        if (! is_int($report['bytes'] ?? null) || $report['bytes'] < 0 || ($report['sizeless'] ?? 0) !== 0) {
            throw new RuntimeException('Cannot determine the size of the repository packs.');
        }

        return $report['bytes'];
    }

    private function inspectRepository(Server $server, ?S3Storage $storage, string $path, string $name, int $deadline, array $arguments): ProcessResult
    {
        self::validatePath($path, allowLegacy: $storage !== null);
        $env = [];
        $mount = $prepare = '';
        $target = '/repository';
        if ($storage) {
            $env = $this->rcloneCredentials('storage', $storage);
            if ($storage->isS3()) {
                $env['RCLONE_CONFIG_STORAGE_NO_HEAD_OBJECT'] = 'true';
            }
            $mount = $this->endpointHostOptions($storage);
            $target = $this->rclonePath('storage', $storage, $path);
        } else {
            [$mount, $prepare] = $this->localRepository($server, '/'.$path, readOnly: true);
            $mount .= ' --network none';
        }

        return $this->runContainer($server, $name, $deadline, $env, RcloneTransfer::image(),
            ['rclone', '--config=/dev/null', '--s3-no-check-bucket', ...$arguments, $target], $mount, $prepare);
    }

    public function forget(
        Server $server, ?S3Storage $storage, string $path, string $password, string $name, int $deadline, array $ids,
    ): void {
        $listing = $this->run($server, $storage, $path, $password, $name, $deadline, ['snapshots', '--json']);
        $this->requireSuccess($listing);

        $existing = array_column(json_decode($listing->output(), true, flags: JSON_THROW_ON_ERROR), 'id');
        foreach (array_chunk(array_values(array_intersect($ids, $existing)), 200) as $batch) {
            $this->requireSuccess($this->run($server, $storage, $path, $password, $name, $deadline, ['forget', ...$batch]));
        }
    }

    public function forgetInterruptedCapture(
        Server $server, ?S3Storage $storage, string $path, string $password, string $name, int $deadline,
        string $scheduleUuid, string $executionUuid,
    ): void {
        if (! preg_match('/^[a-zA-Z0-9_-]+$/D', $executionUuid)) {
            throw new RuntimeException('Invalid capture identifier.');
        }
        $this->requireSuccess($this->run($server, $storage, $path, $password, $name, $deadline, [
            'forget', '--host', $scheduleUuid, '--tag', 'volume-backup-'.$executionUuid, '--unsafe-allow-remove-all',
        ]));
    }

    public function prune(Server $server, ?S3Storage $storage, string $path, string $password, string $name, int $deadline): void
    {
        $this->requireSuccess($this->run($server, $storage, $path, $password, $name, $deadline, ['prune']));
    }

    private function run(
        Server $server, ?S3Storage $storage, string $path, string $password, string $name, int $deadline,
        array $arguments, ?string $source = null, bool $capture = false, string $verifySource = '',
        ?callable $wrap = null, bool $createDirectory = false,
    ): ProcessResult {
        self::validatePath($path, allowLegacy: $storage !== null);
        $env = ['RESTIC_PASSWORD' => $password, 'RESTIC_REPOSITORY' => '/repository'];
        $options = [];
        $mount = $prepare = '';
        $useRclone = false;
        if ($source !== null) {
            $this->validateSource($source);
        }
        if ($storage === null) {
            [$mount, $prepare] = $this->localRepository($server, '/'.$path, $source, $createDirectory);
            $mount .= ' --network none';
        } elseif ($storage->isS3() && ! $storage->usesCurlTransfer() && ! $storage->skip_tls_verification) {
            $env['RESTIC_REPOSITORY'] = 's3:'.rtrim($storage->endpoint, '/').'/'.$storage->bucket.'/'.$path;
            $env['AWS_ACCESS_KEY_ID'] = $storage->key;
            $env['AWS_SECRET_ACCESS_KEY'] = $storage->secret;
            $env['AWS_DEFAULT_REGION'] = $storage->region ?: 'us-east-1';
            $options = ['-o', 's3.connections=4', '-o', 's3.bucket-lookup='.($storage->usesPathStyleEndpoint() ? 'path' : 'dns')];
        } else {
            $useRclone = true;
            $env += $this->rcloneCredentials('storage', $storage);
            $env['RESTIC_REPOSITORY'] = 'rclone:'.$this->rclonePath('storage', $storage, $path);
            $env['RCLONE_CONFIG'] = '/dev/null';
        }

        $mount .= $this->endpointHostOptions($storage);
        if ($capture) {
            $mount .= str_starts_with($source, '/')
                ? ' '.dockerReadOnlyFileMountOption(devHostDockerPath($server, $source), '/volume')
                : ' --mount '.escapeshellarg("type=volume,source={$source},target=/volume,readonly,volume-nocopy");
            $mount .= ' --cap-add=DAC_READ_SEARCH';
        }

        return $this->runContainer(
            $server, $name, $deadline, $env, config('constants.coolify.restic_backup_image'),
            ['restic', '--no-cache', ...$options, ...$arguments],
            $mount, $verifySource."\n".$prepare, $wrap, $useRclone,
        );
    }

    private function runContainer(
        Server $server, string $name, int $deadline, array $env, string $image, array $arguments,
        string $mount, string $prepare, ?callable $wrap = null, bool $useRclone = false,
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
        $toolContainer = escapeshellarg($name.'-rclone');
        $name = escapeshellarg($name);
        $image = escapeshellarg($image);
        $cleanupTools = '';
        if ($useRclone) {
            // Docker seeds this anonymous volume with the pinned image's rclone binary at create time.
            $prepare .= "\n{$docker} create --name {$toolContainer} --network none --read-only --cap-drop=ALL -v /usr/local/bin "
                .escapeshellarg(RcloneTransfer::image()).' version >/dev/null';
            $mount .= " --volumes-from {$toolContainer}:ro";
            $cleanupTools = "{$docker} rm -fv {$toolContainer} >/dev/null 2>&1 || true;";
        }
        $entrypoint = escapeshellarg(array_shift($arguments));
        $command = implode(' ', array_map(escapeshellarg(...), $arguments));
        $run = "{$docker} run --rm --sig-proxy=false --name {$name} --read-only"
            .' --tmpfs /tmp:rw,noexec,nosuid,nodev,size=512m --cap-drop=ALL --security-opt=no-new-privileges'
            .' --env-file "$envfile"'.$mount." --entrypoint {$entrypoint} {$image} {$command}";
        // A stopped-container wrapper must get control back after a timed-out helper so it can restart the workload.
        $run = 'remaining=$((deadline - $(date +%s))); [ "$remaining" -gt 0 ] || exit 124; timeout -k 2s "${remaining}s" '.$run;
        if ($wrap) {
            $run = $wrap($run);
        }
        $prepare = escapeshellarg("set -eu\n".$prepare);
        $script = <<<SH
            set -eu
            umask 077
            envfile=\$(mktemp)
            export envfile
            cleanup() { {$docker} rm -f {$name} >/dev/null 2>&1 || true; {$cleanupTools} rm -f "\$envfile"; }
            trap cleanup EXIT
            trap 'exit 143' HUP INT TERM
            cat > "\$envfile"
            deadline=\$((\$(date +%s) + {$seconds}))
            export deadline
            timeout -k 2s {$seconds}s sh -c {$prepare}
            {$run}
            SH;
        $ssh = SshMultiplexingHelper::generateSshStdinCommand(
            $server, 'sh -c '.escapeshellarg($script), disableMultiplexing: true, commandTimeout: $seconds + 12,
        );
        $result = runSshProcess($ssh, $seconds + 14, $input);
        SshMultiplexingHelper::noticeHostKeyMismatch($server, $result);
        // GNU timeout reports 137 when the helper ignores TERM and the kill-after timer fires.
        if ($result->exitCode() === 124 || ($result->exitCode() === 137 && time() >= $deadline)) {
            throw new RuntimeException('The volume backup reached its time limit.', 124);
        }

        return $result;
    }

    /** Pin the validated addresses inside the helper while keeping the original TLS and SSH hostnames. */
    private function endpointHostOptions(?S3Storage ...$storages): string
    {
        $hosts = [];
        foreach (array_filter($storages) as $storage) {
            $endpoint = (string) $storage->endpoint;
            $endpoints = [$endpoint];
            if ($storage->isS3() && ! $storage->usesPathStyleEndpoint()) {
                if (! ValidationPatterns::isValidS3BucketName((string) $storage->bucket)) {
                    throw new RuntimeException('Invalid S3 bucket name.');
                }
                $uri = new Uri($endpoint);
                $endpoints[] = (string) $uri->withHost($storage->bucket.'.'.$uri->getHost());
            }
            foreach ($endpoints as $url) {
                $ips = SafeWebhookUrl::pinnedAddresses($url, $storage->storageType()->endpointSchemes(), $storage->trustedInternalHosts());
                $host = strtolower(trim((string) parse_url($url, PHP_URL_HOST), '[]'));
                if (filter_var($host, FILTER_VALIDATE_IP)) {
                    continue;
                }
                foreach ($ips as $ip) {
                    $hosts[] = $host.'='.$ip;
                }
            }
        }

        $options = '';
        foreach (array_unique($hosts) as $mapping) {
            $options .= ' --add-host '.escapeshellarg($mapping);
        }

        return $options;
    }

    private function validateSource(string $source): void
    {
        if (str_starts_with($source, '/')) {
            if (preg_match('~(?:^|/)(?:\.|\.\.)(?:/|$)|[\x00-\x1f\x7f]|//~', $source)) {
                throw new RuntimeException('Invalid backup source path.');
            }
        } elseif (! preg_match('~^[a-zA-Z0-9][a-zA-Z0-9._-]*$~D', $source)) {
            throw new RuntimeException('Invalid backup volume name.');
        }
    }

    /** @return array{string, string} Docker mount option and host-side preflight command. */
    private function localRepository(Server $server, string $repository, ?string $source = null, bool $create = false, bool $readOnly = false): array
    {
        $sudo = $server->isNonRoot() ? 'sudo ' : '';
        $repo = escapeshellarg($repository);
        $root = escapeshellarg(backup_dir());
        $hostPath = devHostDockerPath($server, $repository);
        $daemonRepo = escapeshellarg($hostPath);
        $check = '';
        if ($source !== null) {
            if (str_starts_with($source, '/')) {
                if (str_starts_with($repository.'/', rtrim($source, '/').'/')) {
                    throw new RuntimeException('Local repository is inside the backup source.');
                }
                $check = 'source_path=$(realpath '.escapeshellarg($source).')';
            } else {
                // For bind-backed named volumes the actual source is the driver's device, outside its mountpoint.
                $format = '{{if and .Options (index .Options "device")}}{{index .Options "device"}}{{else}}{{.Mountpoint}}{{end}}';
                $check = 'source_path=$(docker volume inspect --format '.escapeshellarg($format).' '.escapeshellarg($source).')';
            }
            $check .= <<<'SH'

                [ -n "$source_path" ]
                case "$source_path" in /*)
                    for path in "$repo" "$daemon_repo"; do
                        case "$path/" in "${source_path%/}/"*) exit 1 ;; esac
                    done
                esac
                SH;
        }
        $finish = $create ? 'umask 077; mkdir -p "$repo"' : 'test -d "$repo"';

        // A bind mount can hide the repository's real parents from realpath and inode comparisons.
        // On Linux, compare paths within their backing filesystem, including mounts nested inside the source.
        $overlap = <<<'SH'
            if [ -r /proc/self/mountinfo ] && [ -d "$source_path" ]; then
                SOURCE=$(realpath "$source_path") REPO="$physical_repo" awk '
                    function under(path, dir) { return path == dir || index(path, dir "/") == 1 }
                    function normal(path) { return path == "/" ? "" : path }
                    function decode(path) {
                        gsub(/\\040/, " ", path); gsub(/\\011/, "\t", path); gsub(/\\012/, "\n", path)
                        gsub(/\\134/, "\\\\", path); return normal(path)
                    }
                    function mountof(path) {
                        while (!(path in device) && path != "") sub("/[^/]*$", "", path)
                        return path
                    }
                    { mount = decode($5); device[mount] = $3; root[mount] = decode($4) }
                    END {
                        src = normal(ENVIRON["SOURCE"]); repo = normal(ENVIRON["REPO"])
                        sm = mountof(src); rm = mountof(repo)
                        if (!(sm in device) || !(rm in device)) exit 1
                        backing = root[rm] substr(repo, length(rm) + 1)
                        if (device[sm] == device[rm] && under(backing, root[sm] substr(src, length(sm) + 1))) exit 1
                        for (m in device) if (under(m, src) && device[m] == device[rm] && under(backing, root[m])) exit 1
                    }
                ' /proc/self/mountinfo
            fi
            SH;

        $script = <<<SH
            set -eu
            repo={$repo}
            daemon_repo={$daemonRepo}
            source_path=''
            {$check}
            ancestor="\$repo"
            while [ "\$ancestor" != {$root} ]; do
                [ ! -L "\$ancestor" ] || exit 1
                ancestor=\${ancestor%/*}
            done
            if [ -n "\$source_path" ]; then
                ancestor="\$repo"
                while [ ! -d "\$ancestor" ]; do
                    ancestor=\${ancestor%/*}
                    [ -n "\$ancestor" ] || ancestor=/
                done
                suffix=\${repo#"\$ancestor"}
                ancestor=\$(realpath "\$ancestor")
                physical_repo="\$ancestor"
                [ -z "\$suffix" ] || physical_repo="\${ancestor%/}/\${suffix#/}"
                {$overlap}
                while :; do
                    [ ! "\$source_path" -ef "\$ancestor" ] || exit 1
                    [ "\$ancestor" != / ] || break
                    ancestor=\${ancestor%/*}
                    [ -n "\$ancestor" ] || ancestor=/
                done
            fi
            {$finish}
            SH;

        return [
            ' --mount '.escapeshellarg("type=bind,source={$hostPath},target=/repository".($readOnly ? ',readonly' : '')),
            $sudo.'sh -c '.escapeshellarg($script),
        ];
    }

    private function requireSuccess(ProcessResult $result): void
    {
        if ($result->failed()) {
            throw new RuntimeException('Restic failed with exit code '.$result->exitCode().'.', $result->exitCode());
        }
    }
}

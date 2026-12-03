<?php

use App\Support\BackupArchiveStream;
use Symfony\Component\Process\Process;

it('continues delivering the same archive after either recipient stops reading', function (int $failedId) {
    $payload = 'head -c 2097152 /dev/zero';
    $broken = 'head -c 7 >/dev/null; exit 17';
    $commands = [11 => 'wc -c', 22 => 'wc -c'];
    $commands[$failedId] = $broken;

    $result = Process::fromShellCommandline(BackupArchiveStream::command($payload, $commands), timeout: 10)->mustRun();

    $successfulId = $failedId === 11 ? 22 : 11;
    expect($result->getOutput())->toBe("size=2097152\n{$successfulId}=2097152\n");
})->with([11, 22]);

it('does not let uploads commit when the archive producer fails after writing data', function () {
    $directory = sys_get_temp_dir().'/coolify-stream-test-'.bin2hex(random_bytes(6));
    mkdir($directory);
    $first = $directory.'/first';
    $second = $directory.'/second';
    $upload = fn (string $location) => 'bytes=$(wc -c); touch '.escapeshellarg($location).'; printf "%s\n" "$bytes"';
    $command = BackupArchiveStream::command('printf incomplete; exit 2', [11 => $upload($first), 22 => $upload($second)]);
    $process = Process::fromShellCommandline($command, timeout: 10);

    try {
        expect($process->run())->toBe(2)->and($process->getOutput())->toBeEmpty()
            ->and(file_exists($first))->toBeFalse()->and(file_exists($second))->toBeFalse();
    } finally {
        foreach (glob($directory.'/*') as $file) {
            unlink($file);
        }
        rmdir($directory);
    }
});

it('blocks commit if the source archive does not match the recorded size', function () {
    $location = tempnam(sys_get_temp_dir(), 'archive-commit-');
    unlink($location);
    $upload = 'cat >/dev/null; touch '.escapeshellarg($location);

    try {
        $command = BackupArchiveStream::command('printf archive', [11 => $upload], expectedSize: 8);
        $process = Process::fromShellCommandline($command, timeout: 10);
        expect($process->run())->not->toBe(0)->and(file_exists($location))->toBeFalse();
    } finally {
        if (file_exists($location)) {
            unlink($location);
        }
    }
});

it('does not count a recipient which acknowledges only a prefix', function () {
    $command = BackupArchiveStream::command('printf archive', [11 => 'head -c 2 | wc -c', 22 => 'wc -c']);
    $result = Process::fromShellCommandline($command, timeout: 10)->mustRun();

    expect($result->getOutput())->toBe("size=7\n22=7\n");
});

it('persists producer size before the recipient can finish and then records the verified bytes', function () {
    $directory = sys_get_temp_dir().'/coolify-stream-test-'.bin2hex(random_bytes(6));
    mkdir($directory);
    $receipt = $directory.'/result';
    $upload = 'bytes=$(wc -c); test "$(head -n 1 '.escapeshellarg($receipt).')" = size=7 || exit 1; printf "%s\n" "$bytes"';

    try {
        $command = BackupArchiveStream::command('printf archive', [11 => $upload], $receipt);
        Process::fromShellCommandline($command, timeout: 10)->mustRun();
        expect(BackupArchiveStream::results(file_get_contents($receipt)))
            ->toMatchArray(['size' => 7, 11 => 7, 'done' => 1]);
    } finally {
        foreach (glob($directory.'/*') as $file) {
            unlink($file);
        }
        rmdir($directory);
    }
});

it('drops a stalled recipient without losing bytes at a healthy recipient', function (int $stalledId) {
    $commands = [11 => 'wc -c', 22 => 'wc -c'];
    $commands[$stalledId] = 'sleep 20; wc -c';
    $command = BackupArchiveStream::command('head -c 2097152 /dev/zero', $commands, writeTimeout: 1);
    $process = Process::fromShellCommandline($command, timeout: 8)->mustRun();

    $successfulId = $stalledId === 11 ? 22 : 11;
    expect($process->getOutput())->toBe("size=2097152\n{$successfulId}=2097152\n");
})->with([11, 22]);

it('keeps a slow recipient while it continues reading the archive', function () {
    $reader = <<<'SH'
        { i=0; while [ "$i" -lt 32 ]; do dd iflag=fullblock bs=64K count=1 2>/dev/null; sleep 0.07; i=$((i + 1)); done; } | wc -c
        SH;
    $command = BackupArchiveStream::command('head -c 2097152 /dev/zero', [11 => $reader, 22 => 'wc -c'], writeTimeout: 1);
    $result = Process::fromShellCommandline($command, timeout: 12)->mustRun();

    expect($result->getOutput())->toBe("size=2097152\n11=2097152\n22=2097152\n");
})->skip(! is_readable('/proc/self/fdinfo/0'), 'The backup helper monitors write progress using Linux procfs.');

it('records a healthy upload while another recipient is still committing', function () {
    $directory = sys_get_temp_dir().'/coolify-stream-test-'.bin2hex(random_bytes(6));
    mkdir($directory);
    $receipt = $directory.'/result';
    $blocked = $directory.'/committing';
    $slow = 'wc -c; touch '.escapeshellarg($blocked).'; sleep 20';
    $process = Process::fromShellCommandline(BackupArchiveStream::command(
        'printf archive', [11 => $slow, 22 => 'wc -c'], $receipt, commitTimeout: 4,
    ), timeout: 8);

    try {
        $process->start();
        $end = microtime(true) + 2;
        do {
            $results = is_file($receipt) ? BackupArchiveStream::results(file_get_contents($receipt)) : [];
            if (is_file($blocked) && isset($results[22])) {
                break;
            }
            usleep(20_000);
        } while (microtime(true) < $end);

        expect($process->isRunning())->toBeTrue()
            ->and(is_file($blocked))->toBeTrue()
            ->and($results)->toMatchArray(['size' => 7, 22 => 7]);
        expect($process->wait())->toBe(0)
            ->and($process->getOutput())->toBe("size=7\n22=7\n")
            ->and(BackupArchiveStream::results(file_get_contents($receipt)))->not->toHaveKey('done');
    } finally {
        $process->stop();
        foreach (glob($directory.'/*') as $file) {
            unlink($file);
        }
        rmdir($directory);
    }
});

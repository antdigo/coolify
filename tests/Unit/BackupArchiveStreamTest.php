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

it('does not publish receipts when the archive producer fails after writing data', function () {
    $command = BackupArchiveStream::command('printf incomplete; exit 2', [11 => 'wc -c', 22 => 'wc -c']);
    $process = Process::fromShellCommandline($command, timeout: 10);

    expect($process->run())->toBe(2)->and($process->getOutput())->toBeEmpty();
});

it('does not count a recipient which acknowledges only a prefix', function () {
    $command = BackupArchiveStream::command('printf archive', [11 => 'head -c 2 | wc -c', 22 => 'wc -c']);
    $result = Process::fromShellCommandline($command, timeout: 10)->mustRun();

    expect($result->getOutput())->toBe("size=7\n22=7\n");
});

<?php

use App\Actions\Shared\RunIncrementalVolumeBackup;
use Carbon\CarbonImmutable;

it('uses independent repositories and ISO week years', function () {
    $path = 'data/coolify/backups/volumes/restic/schedule/primary/';

    expect(RunIncrementalVolumeBackup::repositoryPath('schedule', 'primary', 'password', null))
        ->toBe($path.'5e884898da280471')
        ->and(RunIncrementalVolumeBackup::repositoryPath('schedule', 'primary', 'password', CarbonImmutable::parse('2027-01-01')))
        ->toBe($path.'5e884898da280471/2026-W53')
        ->and(RunIncrementalVolumeBackup::repositoryPath('schedule', 'primary', 'other-password', null))
        ->not->toBe($path.'5e884898da280471');
});

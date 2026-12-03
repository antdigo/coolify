# Volume backup frequency

Open **Backups** on the application or service and select its volume or directory.

| Full backup frequency | What Coolify stores |
| --- | --- |
| Every run | A standard compressed full archive on each run. |
| Weekly | A full archive on the first successful run of each ISO week. The subsequent runs in that week store files changed since the full archive. |
| Monthly | A full archive at the start of each calendar month, followed by differential archives. |
| Once | A full archive followed by differential archives for the same base. A missing base or a changed set of destinations can require a new full archive. |

The schedule controls when Coolify runs. Period boundaries use the server timezone. Use `full_backup_frequency` in the API and Project Config with `every_run`, `weekly`, `monthly` or `once`. For example, `"frequency": "daily", "full_backup_frequency": "weekly"` runs once a day. `backup_mode` remains a compatibility selector when the frequency is omitted.

GNU tar records a snapshot file (`.snar`) with the full backup. On later runs it checks file modification and status-change times and directory metadata against a copy of that snapshot. It scans the tree and reads the contents of files selected for the differential, including each changed file in full. Directory metadata records removals for restore. The helper keeps the application running and mounts the source read-only. Files can change during the capture, so use a separate database backup for database consistency. Coolify marks a capture reported as incomplete by tar. It can only use a complete capture as the full archive for later runs.

Each destination needs its own full archive before receiving differentials for that base. With local copies disabled, compatible S3 destinations receive the same tar stream. The size of an archive is the number of compressed bytes. Retention keeps the full archive at each location while its retained differentials still need it. A storage provider can independently expire the full object, which will also make those differentials unusable. Set the lifecycle to cover the full retention window plus the period in which differentials share that base.

## S3 permissions

Coolify checks the connection with `ListObjectsV2` under its backup prefix (`data/coolify/backups/` by default), or the volume's backup directory when a job runs. Backup history comes from Coolify's database. To create and retrieve archives, grant prefix-scoped `s3:ListBucket` and `s3:PutObject` and `s3:GetObject` on the backup objects. Downloads use the saved object key. Grant `s3:DeleteObject` on the same objects for Coolify retention or manual remote deletion.

## Restore an archive

For a standalone **Every run** archive, use the usual tar extraction. For a differential, download the **full archive** shown next to it in backup history and the **selected differential**. Extract them in order using GNU tar into a new empty directory outside the live volume.

```sh
tar --extract --gzip --listed-incremental=/dev/null --file="$FULL_ARCHIVE" --directory="$EMPTY_RESTORE_DIRECTORY"
tar --extract --gzip --listed-incremental=/dev/null --file="$DIFFERENTIAL_ARCHIVE" --directory="$EMPTY_RESTORE_DIRECTORY"
```

Each differential is relative to that full archive, so this restore needs two files. GNU tar applies the directory metadata to remove files that disappeared between captures.

## Restore a legacy restic snapshot

Record the **repository path**, **snapshot ID**, **schedule UUID**, destination and instance secret outside the server. Coolify uses its existing `APP_KEY` by default. The schedule UUID is the path segment immediately following `restic/`. An optional `RESTIC_BACKUP_PASSWORD` of at least 32 characters overrides that key. Save the original secret before rotating it. A new secret starts a separate repository.

An administrator can derive the schedule password on a trusted host and give the restore operator just that password. Load the original secret into the environment and set `SCHEDULE_UUID`. Use the literal saved `APP_KEY`, including its `base64:` prefix when present. Derive the schedule password without passing the master secret as a command argument.

```sh
RESTIC_PASSWORD="$(php -r '
    $override = getenv("RESTIC_BACKUP_PASSWORD");
    $key = $override ?: getenv("APP_KEY");
    $uuid = getenv("SCHEDULE_UUID");
    if (!$uuid || !$key || strlen($key) < 32) { exit(1); }
    echo hash_hmac("sha256", $override ? $uuid : "coolify:volume-backup:".$uuid, $key);
')" || exit 1
export RESTIC_PASSWORD
```

Set `RESTIC_REPOSITORY` to the stored location. For local storage on the backup server, use `"/$REPOSITORY_PATH"`. For an S3 endpoint without a base path, use `"s3:$S3_ENDPOINT/$S3_BUCKET/$REPOSITORY_PATH"` with the full endpoint URL and the storage's region and credentials. Include `-o s3.bucket-lookup=path` in the restic commands for path-style storage or `-o s3.bucket-lookup=dns` for virtual-hosted storage. For an rclone remote, use `"rclone:$REMOTE:$REMOTE_PATH"` with the same base directory and endpoint settings used when writing the backup. For SFTP use the saved host key.

```sh
restic --no-lock snapshots
restic --no-lock restore "$SNAPSHOT_ID" --target "$EMPTY_RESTORE_DIRECTORY" --verify
restic --no-lock dump "$SNAPSHOT_ID" /volume/path/to/file > "$RESTORED_FILE"
unset RESTIC_PASSWORD
```

Restore into an empty directory outside the running application's mount. The captured files are under `volume/` inside the restore directory.

An object-age policy can expire the repository config or shared data while a newer snapshot still references them. To guarantee a recovery window, retire the entire closed repository together or keep objects for at least the repository period plus the desired recovery window. With weekly repositories and a 30-day object lifetime, allow for about 23 days of recoverable history. The oldest week can expire in pieces. Coolify retains its delivery receipts when the provider expires objects.

Administrators can override the pinned helper images through `RESTIC_BACKUP_IMAGE` and `RCLONE_IMAGE`.

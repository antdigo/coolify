# Incremental volume backups

Open **Backups** on the application or service and select its volume or directory. The schedule controls when Coolify runs. **Full backup frequency** controls how subsequent runs share data.

| Full backup frequency | What a run saves |
| --- | --- |
| Every run | The usual complete tar archive, with the existing compression, destination, retention and download settings. |
| Weekly | The first run of each ISO week starts an independent restic repository. Later runs in that week add changed data. |
| Monthly | The first run of each calendar month starts an independent repository. |
| Once | Runs share a single repository. Set all retention limits to zero for unlimited history. |

The API and Project Config accept the same four values in `full_backup_frequency`: `every_run`, `weekly`, `monthly` or `once`. For example, set `"frequency": "daily", "full_backup_frequency": "weekly"` for daily snapshots that share data within each week. An explicit cadence takes precedence over `backup_mode`. Older clients can still send `backup_mode` alone. Omitting both fields selects the standard archive.

Calendar boundaries use the server timezone. Every restic snapshot describes the full file tree visible to that capture and can be restored by ID. The **Size** column reports the packed data added by the capture. At each location, archives and snapshots share the same count, age and size limits, including after a frequency change. The size limit counts archive files and the actual size of restic data packs in active repositories. Shared packs count once. When the total exceeds the limit, Coolify removes the oldest eligible points and measures the remaining packs after pruning. The size limit preserves the newest complete point and a primary still needed for delivery. These can exceed the configured budget. Repository metadata and provider-side object versions are outside this calculation.

Choose destinations as for other backups. Local-only schedules write to the server. With a local copy enabled, the server holds the primary repository and copies the snapshot to the selected remote storages. With local copies disabled, the first remote receives the capture directly. Each destination reuses the data in its own repository. Coolify transfers the missing blobs referenced by the requested snapshot and publishes the original snapshot ID after the transfer completes. A failed delivery can be retried from **Executions** using the saved primary. The backup directory follows the same team and volume path as full archives. Each repository below it has a separate identity for the schedule, primary location, and encryption key.

Removing the last destination of a remote-only incremental schedule pauses it. To run it again, select a destination or explicitly enable local backups. Removing a failed destination also releases the primary snapshot for normal retention. Copies already delivered to that destination keep their recorded history.

A mirror needs list, read and write access within the repository prefix. Coolify also needs delete access to enforce retention there. Set the remote count, age and size limits to zero to leave retention to the storage provider. These limits apply to all remote destinations on the schedule.

The helper mounts the source read-only. Keeping containers running allows files to change during a capture. Coolify flags a snapshot if restic reports unreadable files. Use a separate database backup for live database consistency.

## Recovery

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

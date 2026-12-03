# Incremental volume backups

Open **Backups** on an application or service and select its volume or directory. Select **Incremental snapshots**, choose S3 destinations, then set the schedule. The first destination is the source repository. Each later destination receives the same encrypted snapshot ID after all its objects have been transferred. A secondary that fails can be retried from Executions while the original snapshot is retained. A snapshot with unreadable source files is shown as incomplete.

New schedules keep containers running by default. Files captured during a live backup can reflect different points in time. Use Database Backups for live databases. Clear **Keep containers running** only when application downtime during capture is acceptable.

## Instance configuration

Set `RESTIC_BACKUP_PASSWORD` to a stable, random instance secret of at least 32 characters and save an independent copy. Use the same value after restoring or transferring the instance if it should continue writing to the original repository. A different value starts a new repository. Keep the prior value for restoring its snapshots. Each schedule uses a different password derived from the master secret and its UUID.

`RESTIC_BACKUP_IMAGE` can override the pinned default image. The image must provide a compatible restic executable on PATH. The SSH deployment server runs restic and the existing rclone image in temporary containers. The source mount is read-only. Scratch space is bounded tmpfs and restic disk caching is disabled.

The destination needs access under `data/coolify/backups/volumes/restic/`. A root-listing failure in Test Connection does not prevent using a prefix-scoped S3 destination in incremental mode. Configure the correct bucket, region and addressing style and give the primary read, list, write and delete access within the prefix. A replica needs read, list and write access and also needs delete access if Coolify applies retention to it. Endpoints must have a base HTTP(S) URL. When using HTTPS, the tool images must trust the certificate.

Coolify applies the schedule's S3 count and age limits to complete copies at each destination. It keeps at most one incomplete snapshot until the age limit. For a provider that expires individual objects, use `RESTIC_BACKUP_WEEKLY=true`. That mode writes independent ISO-week repositories, keeps the current and four completed weeks at the primary, and delegates replica expiry to the provider. The weekly policy overrides schedule age and count settings for weekly repositories. Set `RESTIC_BACKUP_REPLICA_LIFETIME_DAYS` to the provider's age limit so Coolify flags old replicas whose availability is unverified. Keep all objects for the lifetime of every point within a repository. If switching between weekly and continuous modes, apply retention to the older repository separately.

## Restore a snapshot

Take the repository prefix and snapshot ID from the execution. Use read-only credentials for whichever destination you choose. Derive the restic password from the saved master secret and the schedule UUID (the segment immediately after `restic/` in the path). For example:

```sh
export RESTIC_PASSWORD="$(php -r 'echo hash_hmac("sha256", $argv[1], getenv("RESTIC_BACKUP_PASSWORD"));' "$SCHEDULE_UUID")"
export RESTIC_REPOSITORY="s3:https://$S3_ENDPOINT/$S3_BUCKET/$REPOSITORY_PREFIX"
restic --no-lock restore "$SNAPSHOT_ID" --target "$EMPTY_RESTORE_DIRECTORY" --verify
restic --no-lock dump "$SNAPSHOT_ID" /volume/path/to/file > "$RESTORED_FILE"
unset RESTIC_PASSWORD
```

The restore target must be separate from a running application's mount. Deleting a schedule leaves its snapshot repositories in S3. Keep the repository path, snapshot ID and instance secret outside Coolify if those snapshots should remain recoverable.

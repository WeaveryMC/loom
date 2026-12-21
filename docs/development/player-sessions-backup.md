# Player-session store backup, verification, and restore

This runbook covers the coordinator's independent player-session store
(`<player-session-store>/sessions.db`), which holds player-session ownership
records and the latest/previous replicated player-data snapshots. It does not
cover the coordinator metadata JSON, the Region authority store, or the
WorldStore journal; back those up separately.

## Deployment assumption and RPO

The current M2/M3 deployment uses node-b as the strong coordinator (no
automatic `sessions.db` HA/failover). The coordinator must stay online, so
scheduled backups are taken **inside the running coordinator** with a bbolt read
transaction; writers are not stopped. This gives:

- **Online backup RPO**: one backup interval (default `1h`, configurable).
  Loss of the coordinator disk loses at most the writes after the latest
  successfully completed backup.
- **Off-host RPO**: whatever interval copies the backup directory to another
  host/object store; copy both the `.db` file and its `.meta.json` sidecar as
  a pair. Copying only one of them is not a usable backup.
- **Offline backup RPO**: zero for writes completed before the coordinator is
  stopped; stopping is only for manual/forensic backups or restore.

A backup is a consistent bbolt snapshot, not a guarantee that world/player
state outside `sessions.db` is consistent. Keep WorldStore/journal, coordinator
metadata and authority state backups aligned to the same incident window.

## Online periodic backup (recommended while node-b stays up)

Enable on `loom-coordinator serve-region-authority`:

```sh
loom-coordinator serve-region-authority \
  --store <region-authority-dir> \
  --player-session-store <player-session-root> \
  --coordinator-metadata <metadata.json> \
  --player-session-backup-dir <backup-dir> \
  --player-session-backup-interval 1h \
  --player-session-backup-retention 24
  # ... existing flags ...
```

- The coordinator runs an initial backup at startup and then one per interval.
- The coordinator holds the store path lock `<player-session-root>/.sessions.lock`
  for its lifetime (`session.Open`); restore acquires the same lock before
  staging/installing, so a coordinator cannot start against a target being
  restored (even when the target file does not exist yet). The old target file
  and the staged snapshot inode are also exclusively flocked during install; the
  snapshot lock follows the inode across the atomic rename and remains held
  until restore returns.
- Each backup uses one bbolt read transaction (`Tx.WriteTo`) while the
  coordinator keeps serving writes. bbolt retains pages referenced by that read
  transaction; writers are not stopped, but the snapshot briefly uses extra disk
  space and backup I/O.
- Every backup is written to a temp file, fsynced, then atomically renamed as
  `<backup-dir>/sessions-<UTC timestamp>.db` with sidecar
  `sessions-<UTC timestamp>.db.meta.json`. Files and the backup directory are
  private (0600/0700).
- Retention keeps the newest `--player-session-backup-retention` backups
  (1..1000) and removes older `.db` + `.meta.json` pairs. Copying off-host is
  still an operator responsibility.
- Backup failures are logged to **stderr** and retried at the next interval;
  they do not stop the coordinator. A failed backup does not advance RPO.
- At startup the backup directory is probed; an unwritable/invalid directory is
  logged to stderr (`player-session online backup directory check failed`) while
  the coordinator still starts and retries.
- `--player-session-backup-dir` requires `--player-session-store`;
  `--player-session-backup-interval` must be positive and
  `--player-session-backup-retention` must be 1..1000.

For an off-host schedule, run copy/upload of the whole backup directory after
each backup (or periodically), verify at least the newest pair with
`verify-player-sessions`, and keep the remote copy under access control:
backups contain player-data snapshots.

## Offline backup (manual / before maintenance)

```sh
# 1. Stop the coordinator cleanly, then:
loom-coordinator backup-player-sessions \
  --store <player-session-root-or-sessions.db> \
  --output /var/backups/loom/sessions-manual.db
```

- `--store` accepts the store directory (resolves to `sessions.db`) or the
  `sessions.db` file.
- This command opens `sessions.db` with bbolt's **read-only shared lock**
  (`LOCK_SH`) and takes one read-transaction snapshot. A live coordinator holds
  the exclusive bbolt lock, so the command fails after the short lock timeout
  (about 1s) with a "coordinator must be stopped" error and leaves no output.
  There is no unsafe raw-file copy.
- Output defaults to no overwrite: `--output` and metadata sidecar must not
  exist unless `--overwrite` is passed. Prefer unique timestamped names.
- Backup online/offline reject output or metadata paths that equal, are relative
  aliases of, or are symlink/hard-link aliases of the live source database
  (absolute-path and `os.SameFile` checks), regardless of `--overwrite`.
- When `--overwrite` replaces an existing backup pair, both files are staged and
  the old pair is moved aside first; an install/metadata/fsync failure restores
  the old pair byte-for-byte instead of leaving a half-replaced or deleted
  backup.
- Success prints the metadata JSON to stdout and exits 0; errors go to stderr
  with exit code 1 (the CLI convention).

## Verify

```sh
# Verify a backup pair (checksum, size, bbolt readability, schema and records)
loom-coordinator verify-player-sessions --backup /var/backups/loom/sessions-manual.db

# Verify an offline sessions.db directly (coordinator must be stopped)
loom-coordinator verify-player-sessions --store <player-session-root-or-sessions.db>
```

`verify-player-sessions --backup` reads the sidecar (default
`<backup>.meta.json`, or `--metadata <file>`), opens the bbolt file read-only
and validates all required buckets/records, player-data snapshot checksums,
bucket key counts, and metadata `bolt_tx_id` against the snapshot transaction
id. It checks file size and SHA-256 while holding the read-only shared lock, so
a concurrent writer cannot mutate the file between schema validation and
hashing. `source` and `mode` are advisory provenance fields (not content
checks). It rejects truncated/corrupt files, missing/malformed metadata,
non-bbolt data, unknown schema versions and inconsistent records. Success prints
a JSON verification record and exits 0; any failure exits 1.

## Restore runbook (coordinator must be stopped)

Never run restore against a live `sessions.db`. The restore command enforces
this: it takes the coordinator-honored `<target-dir>/.sessions.lock` path lock
(required by `session.Open`) before touching anything, so a running coordinator
or another restore causes an immediate lock failure without modifying the
target. With `--replace` it also takes an exclusive lock on the existing target
file before moving it aside. Without `--replace`, an existing target is refused
outright. The restore source must differ from the target path and its
symlink/hard-link aliases.

```sh
# 1. Stop the coordinator (SIGTERM/console stop) and confirm the process is gone.
# 2. Preserve the failed store and evidence before touching anything.
cp -a <player-session-root>/sessions.db /var/backups/loom/sessions-failed-$(date -u +%Y%m%dT%H%M%SZ).db
# 3. Verify the chosen backup pair first.
loom-coordinator verify-player-sessions --backup <backup.db>
# 4. Restore into the existing store path. Restore verifies the backup again,
#    stages and validates a temp snapshot, moves the old file aside to
#    sessions.db.pre-restore-<timestamp>, then atomically installs the backup.
loom-coordinator restore-player-sessions \
  --backup <backup.db> \
  --store <player-session-root> \
  --replace
# 5. Verify the restored store offline.
loom-coordinator verify-player-sessions --store <player-session-root>
# 6. Start the coordinator with the same --player-session-store and
#    --coordinator-metadata, then confirm player login/Query/Claim/Takeover
#    behavior in a controlled test.
```

`restore-player-sessions` without `--replace` restores only to a new target
(useful for staging/forensics). The staged snapshot is validated before install,
its inode is exclusively flocked across the atomic rename, and both that inode
lock and the path lock remain held until restore returns; a coordinator started
against the target therefore fails on the path lock (or its bbolt/filesystem
lock for an older binary) rather than racing the final install. If the target
did not exist at start but appears during staging, restore refuses to overwrite
it. If the post-install directory fsync fails, restore attempts to remove the
new target and move the previous target back; the previous `.pre-restore-*`
file is also retained for manual rollback. The old file is never overwritten in
place.

Exit codes: 0 success (JSON result on stdout); 1 validation/lock/IO error
(stderr). A successful restore JSON includes `target_path`, `backup_path`,
`previous_target_path` (when replaced), `sha256`, `size_bytes`,
`bucket_records`, and the backup metadata.

### Rollback after restore

Stop the coordinator again, then either restore from the preserved
`sessions.db.pre-restore-<timestamp>` (following the same offline procedure) or
run restore again with a different verified backup. Do not overwrite a live
coordinator's database under any circumstance.

## Schema of the backup artifact

- Backup payload: a normal bbolt database snapshot (restorable as
  `sessions.db`); no custom wrapper/compression/encryption.
- Sidecar JSON: `format_version=1`, `created_at` (UTC RFC3339Nano), `source`,
  `mode` (`online_read_tx` or `offline_read_only`), `size_bytes`, `sha256`,
  `bolt_tx_id`, `session_record_format_version=1`,
  `player_data_format_version=2`, and `bucket_records` key counts for the six
  session buckets. `bolt_tx_id` is verified against the bbolt snapshot;
  `source`/`mode` are advisory provenance metadata.
- The checksum binds the exact backup bytes; verify both files together.
- Backups are not encrypted by this tool; protect files/directories with
  0600/0700 and encrypt/control access on off-host storage.

## Drill and monitoring checklist

- Alert on coordinator stderr lines containing `player-session online backup failed`
  or `player-session online backup directory check failed`; alert if the newest
  `.db` in the backup directory is older than 2× interval.
- Periodically copy the latest pair off-host and run `verify-player-sessions`.
- Quarterly restore drill on a non-production host: verify backup, restore to a
  temp directory, verify store, start a coordinator with the restored store in
  an isolated environment and run the player-session test suite.
- Record the restore result and the RPO actually achieved (latest backup
  timestamp vs incident time).

## Implementation status

The backup/verify/restore commands and the coordinator's periodic online backup
flags are implemented in this branch. The commands never contact a running
coordinator over the network and never modify a live database. The real NAS
node-b deployment is not changed by this task; the captain owns deployment and
CI verification.

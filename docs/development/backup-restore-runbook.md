# Multi-store backup, restore, and drill runbook (coordinator state and node worlds)

**English** | [简体中文](backup-restore-runbook.zh-CN.md)

This runbook covers every Loom state that must be backed up in the 4-node deployment
(node-a..node-d, with node-b running the single strong coordinator):

- the player-session store (`sessions.db`: player-session ownership records and
  player-data snapshots);
- coordinator metadata placements (`metadata.json`);
- the Region authority lease store (`leases/`);
- the WorldStore journal (`journal/worldstore.db`, holding chunk/entity/POI and the
  WorldData records for `level.dat` / SavedData);
- each node's local world directory (`level.dat`, `data/*.dat` SavedData, `region/`,
  `entities/`, `poi/`, `players/`, ...);
- node keys and configuration.

For `sessions.db`-specific tooling (flags, lock semantics, metadata schema, exit codes), see
[player-sessions-backup.md](player-sessions-backup.md) (PR #55, merged to main). This runbook
focuses on production backup frequency/retention, aligned cross-store archives, verification,
whole-set restore order, monitoring, and the executable 4-node NAS drill with its acceptance
criteria.

## Deployment assumptions and boundaries

- node-b is the only strong coordinator; there is no automatic HA, `sessions.db` failover, or
  WorldStore failover. Disk/host loss is recovered from backups. Only one coordinator process
  writes these stores at a time.
- The coordinator must stay online for players, so only `sessions.db` has an online periodic
  backup (an in-process bbolt read transaction). The other stores have no online backup tool
  and are archived offline in a maintenance window.
- An online `sessions.db` snapshot is internally consistent for bbolt only. It is not aligned
  with `journal/worldstore.db`, `leases/`, `metadata.json`, or node world directories; a
  consistent whole-set restore requires the offline full-set archive.
- `<root>` below is the operator-chosen runtime root. Example deployment layout:
  `<root>/leases/`, `<root>/journal/`, `<root>/player-sessions/`, `<root>/metadata.json`,
  `<root>/keys/`, and on each node `<root>/server-a..d/`. Binaries and jars can be
  redeployed, but their versions and sha256 must be recorded in the archive manifest.
- The backup destination must be a persistent volume, not `/tmp`, tmpfs, or a per-run temp
  directory that is wiped; preferably a different volume from `<root>`.

## 1. State inventory and backup method

| State | Location (example layout) | Role/authority | Backup method | Key constraint |
| --- | --- | --- | --- | --- |
| player-session store + player-data snapshots | node-b `<root>/player-sessions/sessions.db` (`.sessions.lock` while live) | player-session state machine, latest/previous player-data snapshots | online periodic (`--player-session-backup-dir`); offline `backup-player-sessions` in a maintenance window | open only through the tool; never raw-copy a live file |
| coordinator metadata | node-b `<root>/metadata.json` | Region placements (owner/generation/state); authority authorizes from it | full-set archive; `loom-coordinator backup --node-id <id> --store <metadata.json> --out <file>` | `restore` leaves it `standby`; `promote` returns it to `leader`; backups older than the current term are rejected |
| Region authority store | node-b `<root>/leases/` (`<world>/<x>_<z>/authority.json`, `.authority.lock`, `.world-store-binding.json`) | Region lease, epoch, write-fence authority | offline tar/`cp -a` in the full-set archive | must be restored paired with `journal/` from the same archive |
| WorldStore journal | node-b `<root>/journal/worldstore.db` (bbolt) | shared chunk/entity/POI and WorldData records; paired with `<root>/leases/.world-store-binding.json` (the binding file lives in the authority store root, not in `journal/`) | offline tar/`cp -a` in the full-set archive | copy only while the coordinator is stopped; restore paired with `leases/` from the same archive |
| node local world directories | each node `<root>/server-a..d/world/` (`level.dat`, `data/*.dat`, `region/`, `entities/`, `poi/`, `players/`, ...) | local world files and the player three-file set; with WorldData/online WorldStore some content is a local cache of the journal, but `level.dat`/SavedData/player files still need protection | tar after a graceful stop in the full-set archive | same window as coordinator state; never tar while the JVM is running |
| configuration | `<root>/server-*/{server.properties,shreddedpaper.yml,bukkit.yml}`, `config/paper-global.yml`, `start-*.sh` | startup/behavior config (WorldData, io-threads, batch commit) | full-set archive; record flags/sha256 separately | take a fresh full-set archive after config changes |
| keys/identities | node-b `<root>/keys/` (`coordinator.key`, `node-b-supervisor`, ...), relay/identity directories | libp2p identity, relay ACL, worker allowlist, SSH supervision | full-set archive; store encrypted separately | sensitive; losing `coordinator.key` changes the peer id and breaks relay ACL/allowlist entries |

## 2. Production backup policy (frequency, retention, RPO)

### 2.1 Online periodic `sessions.db` backup (recommended)

Enable it on the node-b coordinator (all existing flags unchanged):

```sh
loom-coordinator serve-region-authority \
  --store <root>/leases \
  --world-store <root>/journal \
  --player-session-store <root>/player-sessions \
  --coordinator-metadata <root>/metadata.json \
  --player-session-backup-dir <PERSISTENT_BACKUP_ROOT>/player-sessions \
  --player-session-backup-interval 1h \
  --player-session-backup-retention 24 \
  # ... existing --identity / --listen / --relay / --allow-worker flags ...
```

- `<PERSISTENT_BACKUP_ROOT>` is a persistent private directory (0700); never `/tmp` or a
  per-run temporary directory.
- The coordinator backs up immediately at startup and once per interval, writing
  `sessions-<UTC timestamp>.db` + `sessions-<UTC timestamp>.db.meta.json` (0600). It keeps
  the newest `retention` pairs (1..1000, default 24 ≈ 24 hours of online history).
- Writers are not stopped. During the read transaction bbolt retains referenced old pages,
  temporarily increasing disk usage and backup I/O.
- Failures are logged to stderr (`player-session online backup failed: ...`) and retried on
  the next interval; they do not stop the coordinator and do not advance RPO. A bad backup
  directory logs `player-session online backup directory check failed: ...`; the coordinator
  still starts and retries.
- Normal logs: `player-session online backup enabled dir=... interval=... retention=...` and
  `player-session online backup complete mode=online_read_tx size=... sha256=...`.

### 2.2 Off-host copy and retention

- Copy the whole backup directory (`.db` and `.meta.json` as a pair; one file alone is not a
  usable backup) to an independent host/object store after backups (at least hourly) or daily.
- Suggested off-host retention: 7 daily + 4 weekly (adjust for compliance). Backups contain
  player-data snapshots; the tool does not encrypt them, so encrypt and restrict access
  off-host.
- Verify the newest off-host pair daily and record the result:

```sh
loom-coordinator verify-player-sessions --backup <offhost>/sessions-<UTC>.db
```

- Do not keep the only copy on the same disk/volume as `<root>`.

### 2.3 Aligned full-set archive (maintenance window)

- **Frequency**: at least daily in a low-traffic window; additionally before any upgrade,
  placement change, migration drill, or configuration change.
- **Retention**: 7 daily + 4 weekly (or longer); every archive contains all state in §1 and a
  manifest.
- **Contents**: `leases/`, `journal/`, `metadata.json`, `keys/` (if present), the offline
  `sessions.db` backup pair from `backup-player-sessions`, all four nodes' `world/` and
  configurations, plus `VERSIONS.txt` and `MANIFEST.sha256`.
- All processes are stopped first (§3.1), so the archive is a single-point-in-time set.

### 2.4 RPO/RTO summary

| Scenario | What may be lost | RPO |
| --- | --- | --- |
| node-b `sessions.db` damaged/deleted (disk intact) | session/player-data writes after the last successful online backup | ≤ `--player-session-backup-interval` (default 1h) |
| node-b host/storage loss | everything after the last off-host full-set archive; `sessions.db` can additionally use the off-host online backup copy | ≤ max(full-set interval, off-host copy interval) |
| one node's local `world/` loss | local world file changes after the last full-set archive | ≤ full-set interval |
| failed backup | the failed run does not advance RPO; alert and retry on the next cycle | same as last successful backup |

RTO is measured by the drill (restore + verify + start + validate); a suggested drill target is
≤ 30–60 minutes, and every drill records the actual `rto_seconds` / `rpo_seconds`.

## 3. Aligned full-set backup procedure (coordinator must be stopped)

### 3.1 Stop order

1. node-b `loom-failover` supervisor (`failover.pid`);
2. each node's JVM: send `stop` on the console and wait for exit (graceful stop saves WorldData
   and players and flushes WorldStore);
3. each node's sidecar (SIGTERM, wait for exit);
4. the node-b coordinator (SIGTERM, wait for exit);
5. confirm no residual processes on all four nodes:
   `pgrep -af 'loom-coordinator|loom-sidecar|loom-failover|paperclip.jar'`.

Do not raw-copy `journal/worldstore.db` or `sessions.db` while the coordinator is running, and
do not tar `world/` while the JVM is running.

### 3.2 Collection (example)

```sh
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
BACKUP=/var/backups/loom/fullset-$STAMP   # persistent volume, 0700
ROOT=/path/to/root                          # deployment runtime root

# --- node-b ---
umask 077                                   # backup tree contains player data and world files
mkdir -p "$BACKUP/coordinator" "$BACKUP/player-sessions"
# Per-file list of coordinator state (baseline for the extracted staging check in D3):
( cd "$ROOT" && { find leases journal metadata.json -type f 2>/dev/null || true; } | sort \
    | while IFS= read -r f; do sha256sum "$f"; done ) > "$BACKUP/coordinator-state.files.sha256"
tar -C "$ROOT" -czf "$BACKUP/coordinator/coordinator-state.tar.gz" leases journal metadata.json
[ -d "$ROOT/keys" ] && cp -a "$ROOT/keys" "$BACKUP/coordinator/keys"
loom-coordinator backup-player-sessions \
  --store "$ROOT/player-sessions" \
  --output "$BACKUP/player-sessions/sessions.db"   # writes sessions.db + sessions.db.meta.json

# --- node-a .. node-d (run on each node; <x> is a/b/c/d) ---
umask 077
mkdir -p "$BACKUP"
# Per-file list of the node world/config files (baseline for the extracted staging check in D3):
( cd "$ROOT" && { find server-<x>/world server-<x>/server.properties server-<x>/shreddedpaper.yml \
    server-<x>/bukkit.yml server-<x>/config -type f 2>/dev/null || true; } | sort \
    | while IFS= read -r f; do sha256sum "$f"; done ) > "$BACKUP/world-node-<x>.files.sha256"
tar -C "$ROOT" -czf "$BACKUP/world-node-<x>.tar.gz" \
  server-<x>/world server-<x>/server.properties server-<x>/shreddedpaper.yml \
  server-<x>/bukkit.yml server-<x>/config
```

Notes:
- `backup-player-sessions` opens the store read-only and produces a snapshot with sidecar; if
  the coordinator is still running it fails on the lock and writes no output.
- `tar` preserves 0600 file modes; `keys/` is sensitive and must be encrypted in transit and
  at rest.
- `umask 077` (and `chmod -R go-rwx` at the archive root, §3.3) keeps the backup tree private:
  directories 0700 and files 0600. Apply `umask 077` (or `chmod -R go-rwx`) to staging/restore-room
  directories before extracting too, because they hold the same world/player data.
- `coordinator-state.files.sha256` and `world-node-<x>.files.sha256` list per-file checksums
  relative to `<root>`; they live inside `$BACKUP`, so `MANIFEST.sha256` covers them, and they
  are the baseline for verifying extracted staging files in the drill (D3-3).
- `loom-coordinator backup --node-id <id> --store <root>/metadata.json --out <file>` is an
  equivalent alternative to including `metadata.json` directly in `coordinator/`.

### 3.3 Version and checksum manifests

```sh
# VERSIONS.txt: UTC time, Loom commit, ShreddedPaper jar sha256, binary sha256,
# deployment flags, operator, and the matching run summary/evidence path.
# MANIFEST.sha256 at the archive root: run inside the final archive root after gathering
# every node's $BACKUP files. It covers archives, keys, the sessions pair, VERSIONS.txt and the
# per-file lists (not the extracted contents inside tarballs).
find . -type f ! -name MANIFEST.sha256 | sort | while IFS= read -r f; do sha256sum "$f"; done > MANIFEST.sha256
chmod -R go-rwx "$BACKUP"                    # private tree: directories 0700, files 0600
chmod 700 "$BACKUP"; chmod 600 "$BACKUP"/MANIFEST.sha256 "$BACKUP"/VERSIONS.txt
```

### 3.4 Off-host storage and verification

```sh
# After copying off-host:
sha256sum -c MANIFEST.sha256
loom-coordinator verify-player-sessions --backup player-sessions/sessions.db
```

- All `MANIFEST.sha256` entries must print `OK`; `verify-player-sessions --backup` must exit 0
  with `valid=true`.
- `MANIFEST.sha256` verifies the archive files themselves; the drill's extracted-file checks use
  `coordinator-state.files.sha256` and `world-node-<x>.files.sha256` (which are themselves
  covered by `MANIFEST.sha256`).
- `leases/` and `journal/` must come from the same archive/time and be restored together; the
  coordinator validates the pair via `.world-store-binding.json` (mismatch or missing journal
  refuses to start; verified locally).
- Encrypt and restrict access to off-host copies; record verification results and timestamps.

### 3.5 Restart (reverse order)

1. node-b coordinator with the original flags including the online backup flags; confirm
   `listen_addresses` on stdout and `player-session online backup enabled` plus at least one
   `online backup complete` on stderr;
2. each node's sidecar; 3. node-b failover supervisor; 4. each node's JVM (per deployment
   procedure);
5. confirm placements/leases/worlds are healthy and no `online backup failed` / `directory
   check failed` lines; run a controlled acceptance check as needed.

## 4. Verification

```sh
# Verify a backup pair (does not require stopping the coordinator; opens the backup file read-only)
loom-coordinator verify-player-sessions --backup <backup.db>
# Verify an offline store (coordinator must be stopped)
loom-coordinator verify-player-sessions --store <root>/player-sessions
# Metadata status (read-only):
loom-coordinator status --node-id <metadata node id> --store <root>/metadata.json
```

`verify-player-sessions --backup` checks: sidecar schema (`format_version=1`, `created_at`,
`mode`, `size_bytes`, `sha256`, `bolt_tx_id`, both format versions, six bucket counts), file
size and SHA-256, bbolt readability, the six required buckets, each session/player-data record
and snapshot checksum, bucket record counts, and `bolt_tx_id` against the snapshot transaction.
The schema checks and hashing run while holding the read-only shared lock. `source`/`mode` are
advisory provenance only. Truncated files, byte corruption, missing metadata, non-bbolt data,
and schema inconsistencies all exit 1.

Recommended: verify the newest off-host online backup daily; restore-verify a sampled full-set
archive weekly; run a complete drill quarterly (§7).

## 5. Restore procedures

### 5.1 Principles

- Only back up or restore a stopped coordinator/node offline; the tools refuse live operations
  via `.sessions.lock`/bbolt locks and exclusive flock. Do not bypass the locks.
- Preserve the incident state (failed database, logs, sha256) before restoring; restore keeps
  the old target as `sessions.db.pre-restore-<UTC>` for rollback.
- Verify the backup pair before restoring and verify the restored store afterwards; when
  restoring a whole set, take every component from the same full-set archive.
- Confirm the maintenance window and rollback path before any real restore; never run a second
  coordinator or concurrent restore against the same store.

### 5.2 Single-store `sessions.db` restore (coordinator stopped)

```sh
# 1) Stop the coordinator and confirm the process is gone.
# 2) Preserve the failed state:
mkdir -p /var/backups/loom/incident-<stamp>
cp -a <root>/player-sessions/sessions.db /var/backups/loom/incident-<stamp>/sessions-failed.db
sha256sum <root>/player-sessions/sessions.db > /var/backups/loom/incident-<stamp>/sha256.txt
# 3) Verify the chosen backup pair first:
loom-coordinator verify-player-sessions --backup <backup.db>
# 4) Restore into the original store path (re-verifies; moves the old file to .pre-restore-<UTC>):
loom-coordinator restore-player-sessions \
  --backup <backup.db> --store <root>/player-sessions --replace
# 5) Verify the restored store offline:
loom-coordinator verify-player-sessions --store <root>/player-sessions
# 6) Start the coordinator with its original flags; confirm online backup enabled/complete logs;
#    in a controlled window verify player login/Query/Claim/Takeover and restored data.
```

- Restore to a new target (forensics/staging, target absent): omit `--replace`. An existing
  target without `--replace` is rejected.
- Rollback: stop the coordinator again and restore either the `.pre-restore-*` file or another
  verified backup with the same procedure.

### 5.3 Whole coordinator-state restore (`leases` + `journal` + `metadata` + `keys`)

```sh
# 1) Stop all processes and preserve the incident state (§3.1).
# 2) Extract the same full-set archive into the original <root> or a staging directory:
tar -C <root-or-staging> -xzf fullset-<stamp>/coordinator/coordinator-state.tar.gz
[ -d fullset-<stamp>/coordinator/keys ] && cp -a fullset-<stamp>/coordinator/keys <root-or-staging>/keys
# 3) Restore sessions.db from the archive's offline backup pair (new dir or --replace):
loom-coordinator restore-player-sessions \
  --backup fullset-<stamp>/player-sessions/sessions.db \
  --store <root-or-staging>/player-sessions --replace
loom-coordinator verify-player-sessions --store <root-or-staging>/player-sessions
# 4) Start the coordinator with the original flags; confirm no binding error, listen_addresses on
#    stdout, and online backup enabled/complete on stderr.
```

- `leases/` and `journal/` have no dedicated restore command: extract both from the same
  archive. Restoring only one makes startup fail (`WorldStore does not match the Region
  authority's persisted binding`; a missing journal fails to open worldstore).
- Metadata CLI path: `loom-coordinator restore --node-id <id> --store <metadata.json> --in
  <backup.json>` leaves state `standby`, so run `loom-coordinator promote --node-id <id> --store
  <metadata.json>` afterwards; backups older than the current term are rejected.
- The metadata node id is fixed at deployment (`init --node-id`; the example deployment uses
  `coordinator`). Use that id for `backup`/`restore`/`promote`/`status`.

### 5.4 Node world directory and configuration restore

1. Confirm relevant node processes are stopped; extract `world-node-<x>.tar.gz` into `<root>/`
   (restores `server-<x>/world` and configs) and verify the extracted files against
   `world-node-<x>.files.sha256` with `sha256sum -c` (the list is covered by `MANIFEST.sha256`);
2. do not restore/overwrite binaries or jars; rebuild them via the deployment procedure and
   check sha256 against `VERSIONS.txt`;
3. start in §3.5 order; check JVM logs for WorldData restore markers (when enabled),
   placements/leases, and player login. If only a node's `world/` is restored while coordinator
   state is from another point, remember that journal chunk/WorldData is authoritative and
   local cache can be replaced.

### 5.5 Record RPO/RTO

```text
incident_started_at_utc=
backup_created_at_utc=
rpo_seconds=            # incident_started_at - backup_created_at
restore_started_at_utc=
service_restored_at_utc=
rto_seconds=            # service_restored_at - restore_started_at
backup_set=             # fullset-<stamp> or online backup file name
evidence=               # evidence directory / verification output
```

## 6. Monitoring and alerting

- Alert on stderr lines `player-session online backup failed` and `player-session online backup
  directory check failed`.
- Alert when the newest `sessions-*.db` mtime is older than 2× interval, when a `.db` and
  `.meta.json` are not paired, or when backup disk usage/inode usage is high (read-transaction
  page retention can raise usage temporarily).
- Alert when the newest off-host online backup is older than max(2× copy interval, 24h) or the
  full-set archive is older than its target interval.
- Archive daily/weekly verification results; alert on any `verify-player-sessions` failure.
- After retention the directory should hold exactly `retention` pairs; leftover
  `.pre-restore-*` files need operator review.
- This plan has no HA: node-b remains a single point; alerts support recovery, not availability.

## 7. 4-node NAS drill procedure (execute in an isolated window)

### 7.1 Objectives

- D1 offline tool drill on a real store (real session/player-data records):
  `backup-player-sessions` / `verify-player-sessions` / `restore-player-sessions`;
- D2 online periodic drill: coordinator flags produce `online_read_tx` backup pairs, retention
  works, lock semantics hold (offline tools refuse while live), off-host pair verifies;
- D3 aligned archive/restore: `leases/` + `journal/` + `metadata.json` + `keys/` + `sessions.db`
  + node `world/` archived together and started in restore order;
- D4 negatives, rollback, and records: truncated/tampered/missing-metadata rejected;
  `.pre-restore-*` rollback artifact usable; mismatched `leases/`+`journal/` refused; RPO/RTO
  recorded, evidence archived, residual processes cleaned up.

### 7.2 Coordination and window

- Before any real NAS action, confirm an idle window with captain and acceptance; do not
  contend with active acceptance runs (t1/t2/t3 etc.) for the same `<root>` or nodes/relay.
- Clean up drill processes, temp directories, and backups as agreed; do not modify acceptance
  scripts or product code.
- Store drill backups on a persistent path (e.g. under a node's home directory), not `/tmp`;
  copy evidence back to `logs/` and verify sha256 afterwards.

### 7.3 Prerequisites (read-only preflight)

- All four nodes reachable via the approved SSH path; no leftover Loom/Minecraft processes;
- the deployed `loom-coordinator` includes the PR #55 tooling (the no-argument usage lists
  `backup-player-sessions`, `verify-player-sessions`, `restore-player-sessions`) and
  `serve-region-authority` supports `--player-session-backup-dir/--player-session-backup-interval/
  --player-session-backup-retention`; otherwise rebuild from a build containing PR #55 (main
  `3db472d` or later) and redeploy the binary per the deployment procedure;
- record the baseline: Loom commit, ShreddedPaper jar sha256, per-node binary sha256,
  deployment flags, target disk free space (`df -h`), and whether `/tmp` is tmpfs (if so, never
  keep the only backup there);
- have real state available for the drill: prefer the `<root>` left by a finished acceptance
  run (processes stopped, data still present) or a persistent copy; otherwise run a short
  agreed acceptance run inside the window to generate state.

### 7.4 Steps

**D0 Freeze baseline (read-only)**

- Record the `<root>` file tree and sha256, run `verify-player-sessions --store
  <root>/player-sessions` (confirming the stopped state), `loom-coordinator status --node-id <id>
  --store <root>/metadata.json`, and confirm no processes via `pgrep`.

**D1 Offline tool drill (real store or its copy)**

On node-b with processes stopped, against the real state or its copy: `verify --store` →
`backup-player-sessions` → `verify --backup` → `restore` to a new directory → `verify --store` →
`restore --replace` to the original/copy store → `verify --store` → check the `.pre-restore-*`
file and verify it is readable → optional coordinator start self-check (see D2). Negatives:
existing target without `--replace` refused; truncated/byte-flipped/missing-meta copy returns
exit 1 on `verify`; restore from a tampered copy is refused and creates no target.

**D2 Online periodic backup drill**

Start a standalone coordinator against a drill copy directory (not the real `<root>`):

```sh
mkdir -p <drill>/coordinator <drill>/backups
cp -a <root>/leases <root>/journal <root>/metadata.json <root>/keys <drill>/coordinator/
mkdir -p <drill>/coordinator/player-sessions
cp -a <root>/player-sessions/sessions.db <drill>/coordinator/player-sessions/sessions.db
loom-coordinator serve-region-authority \
  --store <drill>/coordinator/leases \
  --world-store <drill>/coordinator/journal \
  --player-session-store <drill>/coordinator/player-sessions \
  --coordinator-metadata <drill>/coordinator/metadata.json \
  --identity <drill>/coordinator/keys/coordinator.key \
  --player-session-backup-dir <persistent>/loom-m4-drill/backups \
  --player-session-backup-interval 60s --player-session-backup-retention 3 \
  --allow-worker node-a=<peer-a> ... (same as deployment) \
  --listen /ip4/127.0.0.1/udp/0/quic-v1
```

- Wait ≥3 intervals: stderr has `online backup enabled` and ≥3 `online backup complete
  mode=online_read_tx` lines; the directory holds exactly 3 `.db` + `.meta.json` pairs;
- while live: `verify --store`, `backup-player-sessions`, `restore --replace` all exit 1 and the
  target sha256 is unchanged; `verify --backup <newest pair>` succeeds;
- stop the coordinator (SIGTERM, wait for exit); copy the newest pair off-host (workstation +
  persistent directory); run `verify-player-sessions --backup` off-host and record exit code and
  JSON;
- optional: on the drill copy, move `sessions.db` aside to simulate loss, `restore --replace` from
  the newest online backup, restart the coordinator, confirm startup and `verify --store`.

**D3 Aligned full-set archive/restore drill**

- Stop all four nodes in §3.1 order; collect the full-set archive per §3.2/§3.3 into a
  persistent directory with `MANIFEST.sha256`; copy off-host and verify;
- extract coordinator state into a clean staging directory (`umask 077` or `chmod -R go-rwx`),
  copy `coordinator/keys` from the archive to `<staging>/keys`, restore the `sessions.db` offline
  pair, run `verify --store`, then start the coordinator with
  the same deployment flags but every storage path pointed at the staging/drill directories:
  `--store`, `--world-store`, `--player-session-store`, `--coordinator-metadata`, `--identity`
  under `<staging>/...`; `--player-session-backup-dir` at a new persistent drill directory;
  `--listen /ip4/127.0.0.1/udp/0/quic-v1` (`--allow-worker` as in the deployment; add
  `--relay`/`--hole-punch` only if the window needs them). Never point these flags at the live
  `<root>`. Confirm the binding check passes, `listen_addresses` appears, and online backup works
  on the restored store;
- verify the extracted coordinator files with `( cd <staging> && sha256sum -c
  coordinator-state.files.sha256 )`; extract `world-node-*.tar.gz` into per-node staging
  directories (`umask 077`) and verify the extracted files against each node's
  `world-node-<x>.files.sha256` (`( cd <node-staging> && sha256sum -c world-node-<x>.files.sha256 )`;
  those lists are themselves covered by the archive `MANIFEST.sha256`); if the window allows,
  start all services in §3.5 order and confirm placements/leases/logs are healthy;
- negative: start with a mismatched `journal/worldstore.db` paired with `leases/` — must fail
  (`WorldStore does not match the Region authority's persisted binding`);
- record RPO/RTO (§5.5) in the drill report and `logs/`.

**D4 Cleanup and records**

- Stop every process started by the drill (re-check with `pgrep`);
- keep or remove `<drill>` and backup copies as agreed with captain/acceptance; do not leave
  drill state in the acceptance `<root>` to interfere with runs;
- archive evidence (command outputs, sha256, verification JSON, logs) under `logs/m4-...`,
  record RPO/RTO per §5.5, and state the conclusion in the report.

### 7.5 Drill acceptance criteria (each needs raw output/file evidence)

| ID | Check | Pass criterion | Evidence |
| --- | --- | --- | --- |
| D1-1 | offline `verify --store` (stopped) | exit 0, `valid=true`, plausible bucket counts | JSON output |
| D1-2 | offline `backup-player-sessions` | exit 0; metadata `mode=offline_read_only`, `format_version=1`; `.db` and `.meta.json` 0600 | metadata JSON + `ls -l` |
| D1-3 | `verify --backup` on the offline pair | exit 0, `valid=true`, `sha256` matches metadata | JSON |
| D1-4 | restore to new target + `verify --store` | exit 0, `restored=true`; restored store `valid=true` | JSON |
| D1-5 | restore `--replace` to original path | exit 0, `previous_target_path` is `.pre-restore-*` and verifies with `verify --store` | JSON + `ls` |
| D1-6 | existing target without `--replace` | exit 1, target unchanged | stderr + sha256 comparison |
| D1-7 | tampered/truncated/missing sidecar | `verify --backup` exit 1; `restore` exit 1 and no target created | stderr + `ls` |
| D2-1 | online backup logs | stderr has `online backup enabled` and ≥3 `complete mode=online_read_tx` | stderr log |
| D2-2 | retention=3 | exactly 3 `.db` + `.meta.json` pairs (no orphans) | `ls -l` |
| D2-3 | live lock semantics | live `verify --store` / offline backup / `restore --replace` all exit 1; target sha256 unchanged | command output + sha256 |
| D2-4 | off-host copy verification | copied off-host, `verify --backup` exit 0, `valid=true` | JSON + file sha256 |
| D3-1 | full-set archive completeness | contains `coordinator-state.tar.gz` + `coordinator-state.files.sha256`, `keys`, `player-sessions` backup pair, four `world-node-*.tar.gz` + `world-node-*.files.sha256`, `MANIFEST.sha256`; `sha256sum -c MANIFEST.sha256` all OK | manifest + check output |
| D3-2 | staging restore + coordinator start | binding passes; stdout has `listen_addresses`; `verify --store` passes; online backup produces `online_read_tx` on the restored store; all storage flags point at staging/restore-room, not the live `<root>` | logs + JSON |
| D3-3 | world directory restore | extracted files match `world-node-<x>.files.sha256` (covered by `MANIFEST.sha256`), including `level.dat`, `data/*.dat`, `world/players/...`; extracted coordinator state matches `coordinator-state.files.sha256` | `sha256sum -c` output |
| D3-4 | mismatched pair refused | mismatched `journal/worldstore.db` + `leases/` exits 1 with the binding-mismatch error | stderr |
| D4-1 | cleanup and records | no residual processes/listeners on four nodes; RPO/RTO recorded; evidence archived to `logs/` | `pgrep` output + report |

## 8. Limitations and out of scope

- No automatic HA/failover; node-b remains a single point. This runbook covers backup,
  restore, and drills only.
- No atomic cross-store online snapshot: the online window covers `sessions.db` only; `leases/`,
  `journal/worldstore.db`, `metadata.json`, and node world directories require a stopped
  archive.
- No incremental or point-in-time recovery; retention relies on
  `--player-session-backup-retention` plus external copy/archive policy.
- The tools do not encrypt backups; key material and off-host copies need operator-managed
  encryption and access control.
- Player-level functional validation after restore (login/Claim/Takeover/WorldData restore) is
  a controlled acceptance-window activity; drill acceptance here is tool/store verification,
  start self-check, and byte-level consistency. Full player regression is confirmed separately.
- Relay, VPS, and monitoring/object-store infrastructure backup/restore are out of scope.

## 9. Related docs

- [player-sessions-backup.md](player-sessions-backup.md): `sessions.db` backup/verify/restore tooling and lock semantics.
- [coordinator-migration.md](coordinator-migration.md): coordinator metadata backup/restore/promote and planned migration.
- [region-ownership.md](region-ownership.md), [region-checkpoint.md](region-checkpoint.md): Region lease and checkpoint experiment boundaries.

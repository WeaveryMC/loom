# ADR 0016: Shorten the multi-machine development loop without weakening evidence

**English** | [简体中文](0016-multimachine-development-loop.zh-CN.md)

- Status: Accepted
- Date: 2026-12-16

## Context

Normal player migration and target-JVM recovery already have real multi-machine acceptance. Rebuilding and running the complete path for every small change is unnecessarily slow. Faster iteration must not turn control-only checks into migration PASS, constant probe fields into negative-RPC evidence, or failed cleanup into success.

## Decision

### Layer the development loop

- `control-sidecars`: SSH, coordinator and both sidecars are up; no world setup, Minecraft JVM or real client. `lease_probe.status=not_run`.
- `control-lease-probe`: a real high-level acquire/renew/release probe completed once per node. `attempts` counts high-level calls, not individual RPCs. `probe_reported_epoch` is only a report value.
- `migration_acceptance`: normal real-player migration with scope `real-player-multimachine-migration`.
- `target_jvm_recovery`: the supported post-send B-JVM crash/restart path with scope `real-player-multimachine-target-jvm-recovery`.

Control evidence uses `control-preflight` scope and never enters the full migration summary branch.

### Pin reused artifacts

An explicit binary directory may replace a Go build only when all three executable artifacts exist. Each artifact records SHA-256 and size. Missing, non-executable, partial, mismatched or changed pins are rejected; a bad pin never silently falls back to rebuilding.

### Separate status and cleanup

`status` and `cleanup` are independent. `cleanup` contains exactly `remote_roots_removed` and `process_groups_stopped`. PASS requires both to be true after remote absence is verified and the local temporary directory has exited. Unknown removal is failure or possible leak, not proof of absence. JSON is encoded before PASS is printed, and old summaries are invalidated before a new run.

### Render strict evidence only

The renderer accepts canonical summary JSON or a log with exactly one `LOOM_EVIDENCE_JSON` record. It validates stage/scope, cleanup, artifacts, lease observations and full migration identity before creating output. It rejects malformed data, secret fields/values, missing negative control flags, source snapshot changes, invalid stage/scope pairs and replayed recovery records. A prose-only PASS is insufficient. Output directories must not already exist, preventing stale evidence reuse.

## Fault matrix

- **Artifact pin:** validation fails before remote work; no fallback build.
- **SSH/control:** wrong identity or port fails without lease or gameplay claims; authentication failure is not blindly retried.
- **control-sidecars:** no world setup, JVM, real client or migration; lease probe is `not_run`.
- **control-lease-probe:** real high-level acquire/renew/release per node; no fabricated retry counts, fencing claim or rejection observation.
- **Before transfer is sent:** ordinary LOGIN is not accepted as sent recovery; no automatic source takeover.
- **Durable TRANSFER_SENT then B JVM crash:** HOLD, source release, B restart, identical prepare-target, ordinary LOGIN, one recovery record, no replay and unchanged source files.
- **JoinComplete then ordinary reconnect:** ACTIVE target with no restore required, no second recovery record and no old snapshot replay.
- **Evidence invalidation:** unknown stage/scope, missing cleanup, secrets, truncation or an existing output directory is rejected.

Every case requires exact marked-PGID cleanup, verified removal of every created remote root, and deletion of local temporary files before PASS. A cleanup failure overrides functional success. Process cleanup is not a player-session rollback; persistent session state may require same-identity retry or operator action.

For the post-send case, HOLD is followed by A source release and player departure before only B's Minecraft JVM is killed. A crash before durable send, or before A releases its player, must not reuse that recovery chain. `TRANSFER_SENT` is a durable boolean marker plus the source barrier, not a new authority state; `ADMITTED` is a JoinComplete log, not an independent state.

`Connection.send` followed by a failed or lost `MarkTransferSent` response, and `JoinComplete` failure or a lost response, need separate tests. A response lost before persistence must not resend transfer. A response lost after persistence requires same-identity recovery, not another transfer. JoinComplete failure must disconnect and must not silently return to the source.

## Verification and limits

The implementation includes mock/unit tests for preflight, runner and evidence rendering, including negative cases. These tests establish code behavior only; a real control preflight is still an independent environment check and must not be inferred from them.

### Real control evidence

- The runner's `control-sidecars` stage returned exit code 0 with all three reused, hash-pinned static binaries. No world setup, Minecraft JVM or real client ran, and cleanup completed.
- The `control-lease-probe` stage returned exit code 0 on both A and B. Each node used its own JDK and a disposable Java classpath on its loopback sidecar for acquire/renew/release; no forwarded gRPC channel was used.
- Reused artifact SHA-256 values were coordinator `cf21efcd567d7e9f212f432b4f9e168ddc2071d7483dafa24552b6bb8e081c76`, sidecar `64333a9a14f904a6f43915fdfef211dce68fc18503e53b36b60042740fb45d0d`, and transport `6c5f4d1d4c57cd75806defdea95b06873790bb94135258008e8fc39759ebb865`.
- The final independently run focused suites contained 21 preflight tests, 92 runner tests, 14 evidence-renderer tests, 73 migration tests and 36 acceptance tests. The control result is still limited to `control-preflight`; `release_reject_check=not_run` remains explicit rather than claiming a negative RPC observation.

This development loop does not add shared world storage, production authentication, public NAT traversal, host failover or automatic HA.

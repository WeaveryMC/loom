# ADR 0019: Verify coordinator and sidecar process-restart recovery

**English** | [简体中文](0019-control-process-restart-recovery.zh-CN.md)

- Status: Accepted
- Date: 2026-12-17

## Context

[ADR 0018](0018-real-rpc-failure-window-verification.md) proved real RPC failure windows with a disposable proxy. Process restart is a different failure class: the coordinator or a sidecar may be stopped and relaunched while a player transfer is COMMITTED or ACTIVE. This must be distinguished from target-JVM crash recovery, RPC response loss, and automatic HA.

## Decision

- Restart exactly one recorded process group with `--restart-after-transfer-sent coordinator|sidecar-b`, preserving the disposable root, key/Peer ID, authority address and coordinator listen port or B-sidecar loopback gRPC port. The original PGID is stopped and a different replacement PGID is launched with bounded readiness retries; every failed attempt is cleaned before the next.
- The restart window is COMMITTED with `transferSent=true` and a retained snapshot, after source release and before target admission. After restart, query the authority again, then perform operator-assisted exact `prepare-target` (idempotent TargetReady in COMMITTED), followed by ordinary LOGIN. PrepareJoin must restore the retained snapshot and JoinComplete must become ACTIVE; there is no second source Commit or recovery Acquire.
- After JoinComplete, ordinary LOGIN must return `restore=false` with no snapshot replay. The second reconnect proves the ACTIVE path rather than another restore.
- Evidence uses stage `control_process_restart` and scope `real-player-multimachine-control-process-restart`, with `actual_process_restart=true`, original/replacement PGIDs, stable identity/ports, authority before/after/ACTIVE, `operator_assisted=true`, and `automatic_ha=false`. Cleanup must stop both the original and replacement groups and remove every disposable root.
- The existing player-session state machine is unchanged. bbolt persistence and gRPC reconnect supply the recovery; no automatic source takeover or HA is claimed. Repeating TargetReady is operator-assisted, not an automatic failover.

## Verification

- Go bbolt reopen tests: COMMITTED snapshot bytes survive restart, JoinComplete becomes ACTIVE, and a later reopen returns no snapshot for LOGIN.
- Go subprocess tests for coordinator and sidecar-b: stable coordinator key/Peer ID/QUIC port and B worker key/Peer ID/loopback gRPC port, bounded reconnect retries, no recovery Acquire or second source Commit.
- Runner lifecycle tests: exact PGID stop/relaunch, bounded readiness and authority reconnect retries, replacement cleanup before root removal, and both process groups stopped in final cleanup evidence.
- Independent suites passed: Go race and full tests (full suite with limited package parallelism to avoid load-induced lease timeouts), 41 Maven tests, 22 `LoomPlayerSessionTestSuite` tests, 6 real-client tests, 120 runner, 21 preflight, 74 migration, 36 acceptance and 18 evidence-renderer tests.
- Real coordinator restart: PASS, transfer `e0b3ebf493044a73a56d814cdc4b9cb3`. Coordinator PGID 2866295 was stopped and 2883968 started with the same key and listen port. `play_time` was 321/1244/3320; source player files stayed byte-identical.
- Real sidecar-b restart: PASS, transfer `42225aab951b423bbb6ff85b33e67ac3`. B-sidecar PGID 27516 was stopped and 17416 started with the same identity and loopback gRPC port. `play_time` was 270/2248/3849.
- Both runs restored the retained snapshot through ordinary LOGIN, placed the second gold block on B, then completed a post-JoinComplete session 3 with `restoreRequired=false` and no replay. Strict evidence rendering accepted both real logs and cleanup records.

## Consequences and limits

No production protocol or gameplay source changed. This proves process-level restart and reconnect with operator-assisted exact re-preparation, not physical host failure, coordinator/sidecar failover without the recorded restart, automatic HA, shared world-store, production authentication or public NAT traversal. The recovery timeline is intentionally the same shape as target-JVM recovery, but the restart evidence and scope are separate and must not be interchanged.

## Alternatives

Treating process restart as B-JVM crash recovery or as RPC response-loss was rejected. Automatic source takeover and synthetic restart claims were also rejected; only an exact recorded PGID stop/relaunch with stable identity and queried authority can produce this PASS.

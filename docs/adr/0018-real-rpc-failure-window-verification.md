# ADR 0018: Verify real RPC failure windows with a disposable gRPC proxy

**English** | [简体中文](0018-real-rpc-failure-window-verification.zh-CN.md)

- Status: Accepted
- Date: 2026-12-17

## Context

[ADR 0017](0017-transfer-failure-window-verification.md) added unit and synthetic evidence for MarkTransferSent and JoinComplete failures, but did not inject a real RPC failure through a running sidecar. The production protocol must remain unchanged, and synthetic witnesses must not be presented as real response-loss evidence.

## Decision

- Use the test-only `SessionFaultProxy` on each node's loopback. It delegates PlayerSession, Region, Checkpoint, Transport and WorldStore services. Only the selected PlayerSession RPC is injected once. `before-persistence` returns UNAVAILABLE without calling the backend; `after-response-loss` lets the backend commit successfully and replaces the successful response with UNAVAILABLE. Subsequent calls pass through.
- For MarkTransferSent, hold the first transfer, retry the exact commit, then resume the same client. Before persistence the authority is COMMITTED with `transferSent=false` and a retained snapshot. After a discarded response it is already `transferSent=true`. The retry must not enqueue another transfer.
- For JoinComplete, ADMIT_FAILED must disconnect. A pre-ACTIVE retry uses TRANSFER and restores the retained snapshot, then becomes ACTIVE. A post-ACTIVE lost response uses ordinary LOGIN with `restore=false`, no snapshot replay and no second placement; the expected spawn is the first target's spawn, not a client-local planned movement.
- Call the public, idempotent `Connection.handleDisconnection()` when the test client observes a closed channel, because this client does not call `Connection.tick()`. Keep the wait cursor after each matched client line so an earlier session cannot be reread indefinitely. `abort-join` is an explicit test-only command and does not change default client behavior.
- Require real proxy-group cleanup and remote-root cleanup. Evidence uses `rpc_fault_window` / `real-player-multimachine-rpc-fault-window`; these RPC windows are not process-crash validation.

## Verification

- Independent tests passed: Go race and full suites, 41 Maven tests, 22 `LoomPlayerSessionTestSuite` tests, 6 real-client tests, 112 runner, 21 preflight, 74 migration, 36 acceptance and 16 evidence-renderer tests.
- `mark-before-persistence`: PASS, transfer `c805a7948db74dfe848e65e1e9c7d0c1`; play_time 203/1598/3072; `transferSent=false` became true only on the exact retry.
- `mark-after-response-loss`: PASS, transfer `e79bb3888fce47f1b01794a932d7e433`; play_time 220/1927/3108; the failed response already had durable `transferSent=true`.
- `join-before-persistence`: PASS, transfer `3e5aeeea2b764f18abe5bc99935097b0`; play_time 165/1329/2833; retained snapshot restore changed COMMITTED to ACTIVE.
- `join-after-response-loss`: PASS, transfer `bfb883b8f4ba44be88734a032f1e614d`; play_time 162/1325/1489; ordinary LOGIN used `restore=false` with no snapshot or placement replay.
- Final normal migration: PASS, transfer `2844c3d804bb4fbd91ce8dc60fcbe07a`; play_time 170/1273/2429.
- Final B-JVM recovery: PASS, transfer `3ebacae3a06d4c1bbc7376116d2d4e72`; play_time 167/1203/2418. B was killed after durable send and recovered by ordinary LOGIN, followed by another ordinary reconnect.
- Strict evidence rendering accepted all six real logs and their cleanup records. The test client used a preloaded ByteBuddy agent where external Mockito attach was unreliable; this is test-runtime setup, not production configuration.

## Consequences and limits

No production protocol or gameplay source was changed. The evidence does not prove process failure during Mark/JoinComplete, host/coordinator/sidecar failure, automatic HA, shared world-store, production authentication or public NAT traversal. The separate B-JVM crash run is not evidence for those additional failure classes.

## Alternatives

Production fault hooks and synthetic-only claims were rejected. Silent source fallback remains forbidden. A controlled proxy and exact transfer identity are required before any real fault-window PASS is reported.

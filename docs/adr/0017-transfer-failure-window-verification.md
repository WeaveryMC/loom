# ADR 0017: Verify transfer failure windows without claiming process-crash coverage

**English** | [简体中文](0017-transfer-failure-window-verification.zh-CN.md)

- Status: Accepted
- Date: 2026-12-16

## Context

[ADR 0015](0015-real-multimachine-player-recovery.md) proves normal migration and the supported post-send target-JVM recovery. [ADR 0016](0016-multimachine-development-loop.md) identified two additional evidence gaps: `MarkTransferSent` failure or response loss, and `JoinComplete` failure or response loss. These are different from a process crash and must not be inferred from the existing crash run.

## Decision

- Keep the existing protocol and production behavior. Add focused Java/Go tests and a data-driven synthetic evidence matrix; do not add test-only production fault hooks.
- Separate `MarkTransferSent` before-persistence failure from success with a lost response. The source may already have sent one transfer packet and marked its local transfer-sent flag. An exact retry must not send a second packet. The pre-persistence case can issue the Mark RPC again; the post-persistence case uses the authority record and does not repeat the Mark.
- For `JoinComplete`, both failure before ACTIVE and a lost response after ACTIVE initially produce `ADMIT_FAILED` and disconnect. A pre-ACTIVE TRANSFER retry may restore the retained snapshot once more; this is recovery, not replay. A post-ACTIVE ordinary LOGIN must have `restore=false`, leave live files unchanged, and never replay the old snapshot.
- Require exact transfer identity, including player UUID, transfer ID, epoch, checksum and actor. Wrong identity must leave the authority record and snapshot unchanged.
- The runner matrix is explicitly `synthetic-contract-only`, with `real_cleanup_proven=false` and `process_crash_validated=false`. It validates expected/forbidden events, retry identity, authority/local state, snapshot lifetime and cleanup assertions; it is not a real RPC-loss or crash injection.
- SSH transport retries are bounded at six attempts with `min(attempt, 2)` seconds between attempts. Persistent failures still fail closed. This does not claim direct EasyTier connectivity or NAT traversal.

## Verification

- Java focused `LoomPlayerSessionTestSuite`: 22 tests passed, no failures. It covers both Mark windows and both JoinComplete windows, including no duplicate packet, correct quiescence/save barriers and the distinct pre-/post-ACTIVE reconnect behavior.
- Go `go test -race ./internal/session ./internal/sidecar -count=1` and `go test ./... -count=1` passed. Durable tests cover before-commit rollback, idempotent retry after a discarded response, wrong-player identity, snapshot retention/deletion and no restore after ACTIVE.
- Independently rerun Python suites: 97 runner, 73 migration, 36 acceptance, 21 preflight and 14 evidence-renderer tests passed.
- Real normal migration: PASS, transfer `8b93a9e277cd44ed91db8c769b574983`, epoch 2. Source/target-online/target-after-stop `play_time` was 203/1513/2752; source player NBT, stats and advancements remained byte-identical.
- Real B-JVM recovery: PASS, transfer `20517a0177e24824aaf7711ae986578f`, epoch 2. `play_time` was 195/1387/3384. B was killed after durable send, restarted and admitted the same player through ordinary LOGIN, with a later ordinary reconnect and no snapshot replay.
- Strict evidence rendering accepted both real logs and verified cleanup. The client test JVM used a preloaded ByteBuddy agent (`JAVA_TOOL_OPTIONS=-javaagent:<byte-buddy-agent>`) because external Mockito attach was unreliable; this is a test-runtime setting, not a production configuration change.

## Consequences and limits

The existing implementation already had the required idempotent behavior in these windows; no production protocol or gameplay change was needed. This record does not prove real RPC response loss, process failure during Mark/JoinComplete, host/coordinator/sidecar failure, automatic HA, shared world-store, production authentication or public NAT traversal. Those remain separate future fault-matrix work.

## Alternatives

Adding production fault hooks or treating synthetic witnesses as real PASS was rejected. Silently returning a failed target to the source was also rejected; recovery requires the exact transfer identity and the documented retained-snapshot or ACTIVE path.

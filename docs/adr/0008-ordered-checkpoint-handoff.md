# ADR 0008: Order a two-JVM Region handoff through immutable checkpoints

**English** | [简体中文](0008-ordered-checkpoint-handoff.zh-CN.md)

- Status: Accepted
- Date: 2026-12-09

## Context

The shared Region authority can fence ownership and persist a transfer plan, but it is metadata-only. A target that receives a leader lease still has no Minecraft Region state, and a lease is not data readiness. The first planned handoff needs a data path that is separate from lease metadata, does not turn the central authority into a world-data store or quorum, and fails closed until the target has restored the exact checkpoint. The source must stop before capture. Continuous WAL replication, player/plugin migration, and automatic failover are out of scope for this slice.

## Decision

Capture an immutable Region checkpoint at the source epoch `E`, then complete ownership at `E + 1` in a planned, stop-the-source order:

1. While holding the Region write lock, the source captures at `E` and drains Moonrise. `PrepareTransfer` then fences the source and persists the plan with its target, Region, and `E + 1`.
2. After preparation, the source JVM exports the checkpoint through its sidecar into a local store independent of the shared authority and the Region store, bound to source, target, Region, and `E = plan epoch - 1`. Each checkpoint receives a random ID, versioned metadata, a 256 MiB payload bound, and a SHA-256 checksum over the payload.
3. The target joins the plan, then pulls the checkpoint from the source sidecar over the authenticated `/loom/checkpoint/0.2.0` libp2p stream. The source address must match the allowlisted Peer ID for the plan source. The target verifies metadata, size, and checksum before persisting its own copy.
4. When `drain_until` passes, `ActivateTransfer` grants the target the plan epoch. The target JVM restores and commits the payload, then calls `ConfirmRestored` with the checksum. The target persists a separate receipt; the first confirmation verifies the local payload, and repeated confirmations return the persisted receipt without re-reading the payload.
5. The source JVM calls `CompleteTransfer` with the checkpoint ID. The source `RegionProxy` forwards it only when a persisted local receipt matches the checkpoint ID, plan source/target/Region, and `epoch = plan epoch - 1`. A missing or mismatched receipt fails closed.

The checkpoint store uses an exclusive directory lock and atomic no-clobber publication (temporary file, hard link, directory sync). Metadata and payload are immutable; receipts are separate. Use a local directory, not a network share. This is a local single-writer mechanism, not distributed consensus or replication.

The shared authority remains metadata-only. It stores no checkpoint bytes, needs no data quorum, and cannot prove that a remote JVM restored data. Source and target must stay in `--allow-worker` through completion; both the source proxy and coordinator recheck target membership. All sidecars in one handoff must use `/loom/checkpoint/0.2.0`. If the source loses its receipt, completion fails closed; repeated target confirmation is idempotent but does not recreate a missing source receipt.

Moonrise commit fencing is being implemented in the sibling ShreddedPaper fork. The required behavior is to discard stale queued writes and to authorize non-stale writes at the `finishWrite` boundary, failing them when the shared authority denies authorization. This server-side path is a required integration gate, not completed evidence.

Operational flags and the JVM call sequence are in the [Region control guide](../development/region-control.md).

## Consequences

- Checkpoint bytes travel directly between allowlisted sidecars, so the metadata authority does not become a world-data store or availability bottleneck.
- Completion is ordered after a checksum-bound target restore receipt. Activation alone cannot complete a handoff, and a receipt cannot be reused for different payload bytes or another plan.
- The source pauses while the Region is captured, transferred, and restored. Downtime scales with Region size; zero RPO/RTO, automatic failover, and continuous replication are not provided.
- Immutable checkpoints are never overwritten, so retention and garbage collection are operational work. Loss of the source checkpoint store or source-side receipt fails the handoff closed; a local directory lock does not make either side highly available.
- A receipt is an authenticated assertion by an allowlisted target, not Byzantine proof that Minecraft executed the restore and commit. Trust remains within the allowlist.
- The protocol does not by itself make the target ready to tick. Real two-JVM runtime behavior still depends on the ShreddedPaper integration and commit fencing.

## Alternatives

- Store checkpoint bytes in the shared authority: rejected; it would enlarge the trust and availability domain and turn metadata coordination into a data store.
- Source pushes bytes to the target: rejected for this slice; a target pull keeps write authority with the target and lets it verify and persist before issuing a receipt.
- Complete on target activation or on a bare checkpoint ID: rejected; control-plane activation is not data readiness.
- Make the checkpoint store a replicated or quorum store: out of scope; this requires a separate availability design and does not by itself fence Minecraft writes.

## Verification

Local evidence on 2026-12-09 passed locally: full Go race tests; `go vet` and builds; authenticated libp2p checkpoint transfer, including a regression payload above 4 MiB; a three-process coordinator plus two sidecar test where completion before the target receipt fails and completion after the receipt succeeds; and Java region-client tests.

Pending gates, not claimed: a full server build and paperclip of the integrated handoff path, a real two-JVM runtime handoff with Moonrise commit fencing, runtime corruption and negative-path tests, and public/NAT transport tests.

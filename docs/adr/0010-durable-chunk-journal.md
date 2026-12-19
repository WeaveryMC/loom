# ADR 0010: Commit chunk versions to a single-primary journal

**English** | [简体中文](0010-durable-chunk-journal.zh-CN.md)

- Status: Accepted
- Date: 2026-12-11

## Context

The ordered checkpoint handoff is still useful for moving a stopped Region. Neither it nor the tick guard makes a live chunk save recoverable on another worker. The development blob store writes the update log and its snapshot separately. A remote `AuthorizeWrite` also releases the authority lock before any disk write. Neither supplies a durable acknowledgment tied to current ownership.

## Decision

- Add an opt-in WorldStore that saves complete versions of `CHUNK_DATA`, limited to 4 MiB per version and 8×8-Region coordinates. In this pilot it runs in the same process as the Region lease authority but uses a separate directory. The two stores are paired on disk; the binding rejects an accidental empty replacement or a lease-only restart. Use disposable local directories, not a network share or the deployment coordinator's metadata store.
- Authenticate workers over a separate `/loom/worldstore/0.1.0` libp2p stream (extended to `/loom/worldstore/0.2.0` by ADR 0020). Reuse the existing Peer-ID allowlist and worker-to-sidecar loopback bridge. There is no development-store fallback. Reads also require the current owner's live lease, but may return a version written at an earlier epoch.
- Hold the same Region order boundary used for lease transitions while committing. Check the lease again after obtaining the database writer transaction. A write admitted before expiry can finish, but cannot cross the next owner's lease grant. The acknowledgment is a receipt for durable data, not permission for another write.
- Use a synchronous bbolt transaction to publish the chunk data, Region sequence, the chunk's latest pointer, and a durable operation index together. A request specifies its predecessor version and a stable operation ID. Under the same live lease epoch, an exact retry returns its original receipt; changed bytes under the same ID or an incorrect predecessor are refused. A timeout is an unknown outcome, not proof of rollback. Resolving a lost receipt after the epoch has changed is not part of this pilot.
- On restart, verify data digests, order, and indexes before accepting writes. A paired authority refuses to initialize a missing journal; an old but internally valid disk backup of the same instance is not detectable by this binding. The Minecraft pilot uses an explicit console probe in a no-player test world; ordinary tick and save behavior is unchanged.

## Consequences

The journal makes acknowledged versions recoverable after a **process** crash. It does not commit a whole Minecraft tick, player data, entities or POI, or guarantee that disk loss is recoverable. It is not a distributed transaction between the journal and a worker's `.mca` cache. One database writer and a complete integrity scan at startup are deliberate pilot limits. Slow storage can delay a lease renewal; the prototype may lose availability but must not extend an expired lease. Compaction, retention, renewal latency, and ordinary-save rollout require separate work and evidence.

## Alternatives

- Authorize remotely and then append locally: rejected because a grant can change between the check and the append.
- Extend the early JSONL update stream into an acknowledgment log: rejected because its tail, snapshot and deduplication index would not share a commit. Use a transactional engine rather than implementing crash-safe file framing from scratch.

## Verification

- Local Go `test -race ./...`, `vet ./...`, and command builds passed. Standalone tests killed a process before commit and reopened the journal, preserved the last acknowledged version, and proved that concurrent retries return one sequence. Corrupt data and missing operation indexes were refused without rewriting the database.
- The JVM bridge passed 21 tests and the previous server checkpoint/fence suite passed 40 focused tests. The damaged-checkpoint dual-JVM regression still returned `DATA_LOSS` without letting the old epoch write.
- The authenticated primary and two real sidecars passed an abrupt restart test. A deliberately dropped reply to sequence 1 was recovered by the exact retry after SIGKILL. The new owner read the 4 MiB version at sequence 2, the retired owner could not change it, and stopping the primary did not enable fallback reads or writes.
- A local Minecraft 26.3 Paperclip build passed the dual-JVM recovery run. A committed stone at epoch 1, sequence 1, then gold at sequence 2. After SIGKILL of A and the primary, the primary reopened the same journal. B had no preexisting target region file and verified the gold block twice at epoch 2, both times from the version written at epoch 1, sequence 2. B shut down cleanly and the runner removed both disposable worlds.

# ADR 0011: Commit complete Region snapshots atomically

**English** | [简体中文](0011-atomic-region-snapshots.zh-CN.md)

- Status: Accepted
- Date: 2026-12-11

## Context

ADR 0010 proved recovery of one complete `CHUNK_DATA` version. It does not cover entity and POI formats or make a whole Region atomic: independently committing all three types for 64 chunks could mix two world versions after a crash. The initial authority also held its Region row lock through bbolt commits and payload reads, so slow storage could unnecessarily delay renewal. A periodic pilot needs automatic capture, exact retry, semantic restoration, and a safe return to ordinary Moonrise writes.

## Decision

- Use `LoomRegionCheckpoint` as the canonical complete 8×8 Region payload, containing `Chunk`, `Entities`, and `POI` for all 64 chunks. `moonrise-region-checkpoint-v1` is limited to 64 MiB. Commit the payload, manifest, checksum, snapshot head, operation index, and Region sequence in one synchronous bbolt transaction. Snapshot predecessors have a separate chain; the commit sequence remains shared with chunk writes. Reject writer/epoch regression, changed bytes under one operation ID, wrong predecessors, missing indexes, and corruption.
- Add authenticated `CommitRegionSnapshot` and `ReadLatestRegionSnapshot` RPCs without a local fallback. Exact replay uses the original operation ID, predecessor, epoch, and bytes and must return the original receipt. Reads check the current owner's live lease at entry and reject versions from a future epoch.
- Split each authority Region into an order `RWMutex`, a record-writer mutex, and immutable atomic records. Data commits hold `order.RLock` through durable storage; ownership transitions use `order.Lock`. Renewal uses only the writer mutex, publishes only an extension of the same live lease before persistence, retains dirty state until that record is durable, and never shortens or revives a lease. Warm authorization reads an atomic record without file I/O or writer-lock waits inside bbolt. Reads do not retain the commit-order boundary while copying payloads.
- Keep automatic saving opt-in, fixed-delay, per-Region, and non-overlapping. Load chunks and POI and capture under the Region scheduler lock; encode and perform RPC outside it. A new operation must prove that its local materialized baseline is the latest remote snapshot. Empty or older targets must restore first. Retain exact bytes and predecessor after ambiguous failures. Shutdown stops admissions and waits for admitted cleanup before stopping the tick executor.
- Restore only at the exact next authority epoch. First materialization requires an empty target and uses Moonrise's real unload, ordered three-type writes, drain, flush, and reload. Verify all chunks plus the unique named entity, diamond chest, and HOME POI. Repeating the same version only verifies; another version cannot overwrite a materialized target. After controlled writes drain, remove only the operation's authorizer and return to open, unfenced epoch 0. Ownership loss still closes the fence. A cleanup failure remains fail-closed.

## Consequences

This is a periodic single-primary checkpoint journal, not continuous WAL or an atomic transaction between authority metadata, the journal, and a worker's `.mca` files. Its RPO is bounded by the interval and in-flight changes. Full payload storage, startup integrity scans, and one database writer are deliberate pilot limits. Dimensions and Regions have independent state; no cross-Region consistency is supplied.

Ordinary `save-all` is not uploaded as a batch. Player/plugin state, level metadata, public/NAT operation, automatic failover, quorum, HA, production performance, and zero RPO/RTO remain unprovided. Lost-receipt resolution after an epoch change is also outside this pilot. The renewal change supersedes ADR 0010's slow-storage lock limitation, not its single-chunk format or durability contract.

## Alternatives

- Committing 192 independent chunk/entity/POI writes: rejected because a crash can mix partial versions.
- Holding the Region lock during RPC, or renewal behind bbolt fsync: rejected because it couples ticking and availability to storage latency.
- Closing every Region after a snapshot or disarming before Moonrise drains: rejected because ordinary writes then fail or can be misclassified. Drain and owner-matched disarm are required.
- Treating an in-memory retry cache as proof of journal deduplication: rejected; explicit acceptance replays the operation over RPC.

## Verification

- Go `test -race ./...`, `vet ./...`, and all three command builds passed. The authenticated process test committed and read a snapshot larger than the 4 MiB chunk limit, shared Region sequence 3 after two chunk writes, returned sequence 3 on exact retry, rejected changed payloads, predecessors and stale owners, and provided no fallback after primary shutdown.
- The Java bridge passed 21 tests. ShreddedPaper passed 57 focused Loom tests, including exact replay and owner-matched disarm. The legacy single-chunk dual-JVM crash runner also passed.
- With Java 25 and paperclip SHA-256 `ec40554ec3f026a50f84296c3b600f9514bbf864fb4e61d0645350fb93540a5c`, A automatically saved epoch 1/sequence 1. After primary SIGKILL and same-endpoint restart, two RPC replays returned sequence 1. B restored all 64 chunks twice at epoch 2, verified the named entity, diamond chest and HOME POI, and produced exactly 64 occupied Overworld `.mca` slots. A's stale epoch was rejected without sequence growth. B saved epoch 2/sequence 2 and was killed; fresh A restored that snapshot twice at epoch 3 with no new sequence. Payload damage and database truncation were rejected at primary startup. All processes and temporary files were cleaned.
- Earlier candidates were not accepted: Java 21 could not run Minecraft 26.3, and initial cleanup left closed clients or closed Regions. Those implementation failures, plus harness path and stale-record parsing defects, were corrected before the successful complete run. These failures are not cited as passing evidence.

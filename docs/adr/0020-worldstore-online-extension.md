# ADR 0020: Extend the WorldStore for typed online chunk writes

**English** | [简体中文](0020-worldstore-online-extension.zh-CN.md)

- Status: Accepted
- Date: 2026-12-20

## Context

ADR 0010 defined a durable journal for `CHUNK_DATA` versions under protocol `/loom/worldstore/0.1.0`. Moving ordinary JVM saves onto that journal needs entity and POI chunk payloads, group commit for multiple dirty chunks, and read APIs that start recovery from a Region head. An old authority or sidecar would silently decode a non-zero chunk type as `CHUNK_DATA`.

## Decision

- Extend the WorldStore protocol to `/loom/worldstore/0.2.0`. Coordinator and all sidecars must be upgraded together; there is no mixed-version fallback. JVM loopback calls without the new RPC get `UNIMPLEMENTED` and fail closed.
- Identify chunk payloads by `(Region, x, z, type)` with `CHUNK_DATA`, `ENTITY_DATA`, and `POI_DATA`. `CHUNK_DATA` keeps the v1 chunk-index key layout; other types append a type byte. Chunk heads are independent per type, while Region sequence, snapshot order, and epoch/writer fencing remain shared.
- New entries use entry format v2, which adds the type byte. The decoder still accepts v1 entries as `CHUNK_DATA`. Existing journals remain readable and are upgraded only by appending v2 entries.
- Add `CommitBatch`: up to 64 entries for one Region, writer, and epoch, with at most 4 MiB total payload. The authority holds one Region order boundary, `Store.AppendBatch` uses one bbolt write transaction and one authorization callback, and any failure rolls back the whole batch. Duplicate chunks or operation IDs are rejected as invalid. An exact replay returns the original receipts; because an already committed entry is recognized by its operation scope, clients must correlate receipts by `(chunk, operation_id)` and check `written_epoch` rather than assume request order equals sequence order on mixed replays.
- Add `ReadRegionHead` and `ListRegionChunkHeads` for recovery. After a live lease check, they read the Region head, snapshot head, writer and epoch, and all chunk heads in one bbolt view transaction, and reject a journal head ahead of the caller's epoch.

## Consequences

The journal can now carry the three chunk payload kinds and accept grouped writes without changing per-chunk idempotency or fencing. Ordinary JVM save write-through, startup recovery, and the Java client wrapper are still follow-up work; the Minecraft server remains probe-gated until they land. Batch payloads are bounded at 4 MiB total, so a very large save-all set must use multiple batches. `regionShift`/dynamic Region geometry, compaction, log retention, and control-plane replication are not covered by this decision.

## Alternatives

- Keep one RPC per chunk: rejected for online saves because each dirty chunk would pay a separate transaction, fsync, and lease order boundary.
- Smuggle entity and POI payloads into `CHUNK_DATA`: rejected because recovery and fencing could not distinguish versions of the three payload kinds.
- Accept mixed-version peers: rejected because an old sidecar would silently collapse typed writes into the chunk-only journal.

## Verification

- Go full test suite passed, including atomic batch commit, rollback on a mid-batch conflict, duplicate chunk/operation rejection, exact replay across restart, entry/payload limits, denied authorization, context cancellation, legacy v1 decoding, and Region/chunk head reads.
- Sidecar authority/proxy batch parsing and the WorldStore primary-restart process test cover batch authentication, stale epoch rejection, and idempotent batch replay.
- `mvn -q -f java/region-client/pom.xml package` passed with the regenerated proto bindings.

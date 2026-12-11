# Region ownership and recovery

**English** | [简体中文](region-ownership.zh-CN.md)

The M2 foundation adds single-writer Region ownership, lease/epoch fencing, tick-boundary transfers, durable snapshots, ordered updates, and read-only chunk caching.

This page describes the early development blob store, not live Minecraft NBT or the current ShreddedPaper integration. For the shared authority, immutable checkpoint handoff, and ordinary online tick fencing, see [Region control](region-control.md), [Region checkpoint](region-checkpoint.md), and [ADR 0009](../adr/0009-online-region-tick-fencing.md).

## Invariants

- A Region has one authoritative owner at a time.
- A valid owner must hold a current lease and matching epoch.
- Starting a transfer stops the source immediately.
- The target joins as standby and activates with `epoch + 1`.
- The source completes as follower; old owners and old epochs cannot write.
- Abort is allowed only before activation.
- Snapshots are checksummed and atomically replaced. The development JSONL update log is appended separately and is not crash-replayable. The separate durable chunk journal is described in [ADR 0010](../adr/0010-durable-chunk-journal.md).
- Cache entries are valid only for their epoch and are invalidated on ownership changes.

This is a single-primary recovery mechanism, not a consensus protocol or zero-data-loss guarantee.

## Basic commands

Acquire and write on the source:

```sh
go run ./cmd/loom-region acquire \
  --node-id node-a --store /tmp/loom-a \
  --region overworld:2:-3 --lease 1m

go run ./cmd/loom-region write \
  --node-id node-a --store /tmp/loom-a \
  --region overworld:2:-3 --key chunk-a --data one
```

Begin and join a transfer:

```sh
go run ./cmd/loom-region begin-transfer \
  --node-id node-a --store /tmp/loom-a \
  --region overworld:2:-3 --target node-b \
  --out /tmp/region-transfer.json --lease 1m

go run ./cmd/loom-region join-transfer \
  --node-id node-b --store /tmp/loom-b \
  --region overworld:2:-3 --migration /tmp/region-transfer.json
```

Activate on the target and complete on the source:

```sh
go run ./cmd/loom-region activate-transfer \
  --node-id node-b --store /tmp/loom-b \
  --region overworld:2:-3 --migration /tmp/region-transfer.json

go run ./cmd/loom-region complete-transfer \
  --node-id node-a --store /tmp/loom-a \
  --region overworld:2:-3 --migration /tmp/region-transfer.json
```

The source must use the file updated by `activate`, which contains `activated: true`.

## Recovery

A `FileStore` persists `snapshot.json` and `updates.jsonl` per Region. `UpdatesSince` requires a contiguous sequence after a supplied point. `ApplyUpdate` replays only the current epoch and next sequence, so stale epochs and gaps are rejected.

The read-only `Cache` uses epoch and sequence validation. `Fetch` accepts snapshots only for the requested epoch; `InvalidateRegion` removes all cached chunks for that Region.

## Current limits

- The development blob store does not provide live Minecraft chunk/entity consistency or a shared world-store.
- No continuous P2P world-store replication, quorum, automatic failover, or zero-RPO guarantee is provided by this page's protocol.
- Production tick scheduling, cross-Region entity synchronization, player/plugin migration, NAT operation, and plugin compatibility remain separate work.

# Region P2P synchronization

**English** | [简体中文](region-sync.zh-CN.md)

The M2 transport now supports reliable application streams, request half-close, snapshot fetches, and ordered update synchronization.

This is the early development blob-synchronization protocol, not the live Minecraft NBT checkpoint protocol. The current ShreddedPaper integration and `/loom/checkpoint/0.2.0` handoff are documented in [Region control](region-control.md), [Region checkpoint](region-checkpoint.md), and [ADR 0009](../adr/0009-online-region-tick-fencing.md).

## Protocol

`/loom/region/0.1.0` supports:

- `snapshot`: fetch a complete Region snapshot for a requested epoch.
- `updates`: fetch contiguous updates after a sequence.

Snapshots must not be migrating, and old epochs or sequence gaps are rejected. Responses are JSON with bounded message sizes. Restores always enter standby before applying later updates.

## Start a Region server

First acquire and write a Region using `loom-region`, then run:

```sh
go run ./cmd/loom-region-sync serve \
  --node-id node-a --store /tmp/loom-a \
  --identity /tmp/loom-a/server.key \
  --listen /ip4/0.0.0.0/udp/45001/quic-v1
```

The output includes full peer multiaddresses ending in `/p2p/<node-id>`.

## Fetch a snapshot

```sh
go run ./cmd/loom-region-sync fetch \
  --identity /tmp/loom-b/client.key \
  --peer '<full-peer-multiaddress>' \
  --region overworld:2:-3 --operation snapshot --epoch 1
```

Use `--operation updates --sequence 1` to fetch only updates after sequence 1. `--key chunk-a` returns a single chunk when present.

## Restore and catch up

```sh
go run ./cmd/loom-region-sync restore \
  --node-id node-b --store /tmp/loom-b \
  --identity /tmp/loom-b/client.key \
  --peer '<full-peer-multiaddress>' \
  --region overworld:2:-3 --epoch 1
```

The restore command fetches the snapshot, enters standby, then applies all updates after the snapshot sequence. It does not grant leadership.

## Relay and hole punching

Both `serve` and `fetch` accept repeated `--relay` options and `--hole-punch`, using the same explicit static-relay reservation loop and DCUtR behavior as the existing transport.

## Current limits

- This development protocol does not itself integrate with ShreddedPaper/NMS or provide live world consistency; current NBT integration is separate.
- No automatic reconnect or subscription resume yet; `restore` is an explicit operation.
- No quorum or zero-RPO guarantee.
- Production tick scheduling, entity synchronization, and plugin compatibility remain separate work.

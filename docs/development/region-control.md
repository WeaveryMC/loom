# Region control bridge

**English** | [简体中文](region-control.zh-CN.md)

The versioned contract is `proto/loom/region/v1/region.proto`. The Java implementation is in `java/region-client`; Go protobuf files are committed and Java classes are generated during builds.

## Implemented

- Acquire, renew, and release a leader lease with a bounded RPC deadline.
- Serialize worker mutations and reject stale epochs, expired leases, and writes from standbys.
- Prepare, join, activate, complete, and abort control-plane transfers. Abort after activation is rejected.
- The local `--region-store` path carries transfer snapshots with integrity checksums and canonical UTC lease timestamps.
- Require leases for the complete 3×3 Region footprint of a ShreddedPaper tick. Network operations are performed off tick threads.
- Serve the same RPCs from a shared Region authority over authenticated libp2p streams, or from a local `--region-store` for single-node development only.

Run `bash scripts/test-region-control.sh` for the local single-node path; it requires Go, Java 21, Maven, and Python 3. `bash scripts/test-java-bridge.sh` separately exercises transport pings. `go test -race ./...` also runs the shared-authority state, authenticated QUIC, and three-process tests; these bind disposable loopback ports and clean up their temporary processes and files.

## Shared Region lease authority

`loom-coordinator serve-region-authority` runs one primary for cluster-wide Region leases. It authenticates each worker by its libp2p Peer ID, maps that identity to a logical node ID, and rejects an RPC whose `node_id` does not match the authenticated peer. It persists lease and handoff records only; it does not store or move world data.

- `--store` is required and must be a dedicated local directory, not the coordinator metadata store used by `init`, `backup`, and `restore`. It holds checksummed `authority.json` records and an exclusive `.authority.lock`; startup fails if another primary holds the lock. This local filesystem lock is not a quorum or cluster-wide primary election.
- `--allow-worker <node-id>=<peer-id>` is repeatable and required. Every worker, including a transfer target, must be listed; one Peer ID cannot represent two node IDs.
- `--listen` defaults to loopback QUIC on an ephemeral port. The process prints `node_id` and full `listen_addresses`; pass one printed address, including `/p2p/<peer-id>`, unchanged as `--authority`.
- Lease durations are 1s to 5m.

## Loopback setup

These commands use synthetic IDs and disposable paths, and bind loopback addresses only.

```sh
go build -o /tmp/loom-demo/bin/loom-coordinator ./cmd/loom-coordinator
go build -o /tmp/loom-demo/bin/loom-sidecar ./cmd/loom-sidecar
go build -o /tmp/loom-demo/bin/loom-transport ./cmd/loom-transport
mkdir -p /tmp/loom-demo/keys /tmp/loom-demo/authority
```

Discover each worker Peer ID with the same key the sidecar will load. `loom-transport id` creates the Ed25519 identity if needed and prints JSON:

```sh
/tmp/loom-demo/bin/loom-transport id --identity /tmp/loom-demo/keys/worker-a.key
/tmp/loom-demo/bin/loom-transport id --identity /tmp/loom-demo/keys/worker-b.key
```

Start the authority, mapping the synthetic logical IDs to those Peer IDs:

```sh
/tmp/loom-demo/bin/loom-coordinator serve-region-authority \
  --identity /tmp/loom-demo/keys/authority.key \
  --store /tmp/loom-demo/authority \
  --listen /ip4/127.0.0.1/udp/0/quic-v1 \
  --allow-worker node-a=<worker-a-peer-id> \
  --allow-worker node-b=<worker-b-peer-id>
```

Take one printed `listen_addresses` value, for example `/ip4/127.0.0.1/udp/54321/quic-v1/p2p/<authority-peer-id>`, and pass it unchanged. Start one sidecar per worker:

```sh
/tmp/loom-demo/bin/loom-sidecar \
  --identity /tmp/loom-demo/keys/worker-a.key \
  --node-id node-a \
  --authority '<authority-listen-address>' \
  --listen /ip4/127.0.0.1/udp/0/quic-v1 \
  --grpc 127.0.0.1:50051

/tmp/loom-demo/bin/loom-sidecar \
  --identity /tmp/loom-demo/keys/worker-b.key \
  --node-id node-b \
  --authority '<authority-listen-address>' \
  --listen /ip4/127.0.0.1/udp/0/quic-v1 \
  --grpc 127.0.0.1:50052
```

The JVM still connects to each sidecar's loopback gRPC address. The sidecar `--identity` must be the key whose Peer ID is in `--allow-worker`, and `--node-id` must be the matching logical ID. The sidecar startup JSON's `node_id` is the transport Peer ID, not the logical `--node-id`. `--authority` and `--region-store` are mutually exclusive, and `--node-id` is required with either. This loopback layout demonstrates two workers on one host; remote workers need a reachable authority address and the same allowlist.

## `--authority` versus `--region-store`

- `--authority <multiaddr>` forwards all Region RPCs to the configured shared authority. It does not open a local store and has no fallback to a local store or another authority: if the peer is not allowlisted, the authority is unreachable, or the upstream rejects the request, the RPC fails.
- `--region-store <directory>` embeds a single-node development authority in the sidecar. It accepts only its configured node ID and cannot fence another sidecar using a different directory. It is not a cluster authority.
- Independent stores cannot provide cluster-wide exclusion. Use one shared authority when two JVMs must exclude each other; world-data handoff remains separate.
- Both modes keep the JVM-facing gRPC listener loopback-only and expose no remote management API.

## Metadata-only handoff

A shared-authority transfer carries `Transfer.authority` with the Region and `drain_until`, not `Transfer.snapshot`; a handoff that includes a snapshot is rejected. The authority records a control-plane plan only. It does not make the target's world data current, so a lease is not a data-readiness proof.

From the JVM, call `prepareTransfer` through the source sidecar, pass the returned `Transfer` to `joinTransfer` and then `activateTransfer` through the target sidecar, and call `completeTransfer` through the source sidecar. `PrepareTransfer` fences the source immediately, advances the epoch, and persists the plan. `JoinTransfer` records the target as joined. `ActivateTransfer` succeeds only when the authority's clock reaches `drain_until`, then grants the target a leader lease at the same epoch. `CompleteTransfer` clears the plan without changing the target's lease. Abort is accepted only before activation.

The persisted plan governs transitions. `Activated` and `drain_until` values in the request are not trusted; editing transfer metadata cannot activate early.

`drain_until` is the latest expiry issued to the source. `Release` leaves that expiry in force: a later `Acquire`, including by another worker, fails as `FailedPrecondition` until it has passed, and a handoff target waits for the same deadline. While a leader lease is still valid, `Acquire` retries by its owner return the existing grant without extending it. Do not treat release as immediate availability.

## Scope and safety limits

- One primary authority per dedicated local store. There is no replication, quorum, automatic failover, or HA; if the authority stops, new leases and renewals fail, and outstanding grants expire. A stopped coordinator also stops the local sidecar's new-Region proxy, rather than leaving a long-lived reconnect attempt that could outlive a coordinator restart.
- An unfinished migration is fail-closed even after the source lease expires. Recover it with an exact `Prepare` retry or a stored matching plan, then abort or complete it; this slice has no independent migration recovery API or automatic owner selection.
- The store is not a backup or copy source. Copying or restoring it must not substitute for role metadata or create a second primary, and it must not be shared over a network or pointed at a Region data store.
- The authority trusts its host and uses its host wall clock for lease expiry and `drain_until`. Keep hosts time-synchronized; the Java guard also compares expiry with its local clock and a safety margin.
- The shared authority is metadata-only: it transfers no NBT, player, entity, or block-entity state and has no data restore path.
- Not a coordinator replica, remote administration API, or consensus protocol. It must not be used to tick the same world on two JVMs, and it is not production-ready.

A shared authority provides cluster-wide lease exclusion, not world-data synchronization. Independent Region stores cannot provide that exclusion; do not point two JVMs at separate stores and assume they exclude one another. The Java `LeaseTable` is a pre-tick guard, not a fence around Minecraft's asynchronous storage I/O. Current ShreddedPaper integration does not serialize or replicate live chunks, entities, block entities, players, or plugin state, and it must not be used to tick one world on two JVMs.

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
- Store and transfer immutable Region checkpoints separately from lease metadata, with a checksum-bound target restore receipt gating completion.

Run `bash scripts/test-region-control.sh` for the local single-node path; it requires Go, Java 21, Maven, and Python 3. `bash scripts/test-java-bridge.sh` separately exercises transport pings. `go test -race ./...` also runs the shared-authority state, authenticated QUIC, checkpoint transfer, receipt-gate, large-payload, and three-process tests; these bind disposable loopback ports and clean up their temporary processes and files.

## Shared Region lease authority

`loom-coordinator serve-region-authority` runs one primary for cluster-wide Region leases. It authenticates each worker by its libp2p Peer ID, maps that identity to a logical node ID, and rejects an RPC whose `node_id` does not match the authenticated peer. It persists lease and handoff records only; it stores no checkpoint bytes and does not move world data.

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
mkdir -p /tmp/loom-demo/keys /tmp/loom-demo/authority /tmp/loom-demo/checkpoints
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
  --checkpoint-store /tmp/loom-demo/checkpoints/a \
  --allow-worker node-a=<worker-a-peer-id> \
  --allow-worker node-b=<worker-b-peer-id> \
  --listen /ip4/127.0.0.1/udp/0/quic-v1 \
  --grpc 127.0.0.1:50051

/tmp/loom-demo/bin/loom-sidecar \
  --identity /tmp/loom-demo/keys/worker-b.key \
  --node-id node-b \
  --authority '<authority-listen-address>' \
  --checkpoint-store /tmp/loom-demo/checkpoints/b \
  --allow-worker node-a=<worker-a-peer-id> \
  --allow-worker node-b=<worker-b-peer-id> \
  --listen /ip4/127.0.0.1/udp/0/quic-v1 \
  --grpc 127.0.0.1:50052
```

The JVM still connects to each sidecar's loopback gRPC address. The sidecar `--identity` must be the key whose Peer ID is in `--allow-worker`, and `--node-id` must be the matching logical ID. The sidecar startup JSON's `node_id` is the transport Peer ID, not the logical `--node-id`. `--authority` and `--region-store` are mutually exclusive, and `--node-id` is required with either. A checkpoint store requires `--allow-worker`, including a mapping from the sidecar's own `--node-id` to its identity Peer ID. This loopback layout demonstrates two workers on one host; remote workers need a reachable authority address and the same allowlist.

## `--authority` versus `--region-store`

- `--authority <multiaddr>` forwards all Region RPCs to the configured shared authority. It does not open a local store and has no fallback to a local store or another authority: if the peer is not allowlisted, the authority is unreachable, or the upstream rejects the request, the RPC fails.
- `--region-store <directory>` embeds a single-node development authority in the sidecar. It accepts only its configured node ID and cannot fence another sidecar using a different directory. It is not a cluster authority.
- Independent stores cannot provide cluster-wide exclusion. Use one shared authority when two JVMs must exclude each other. World data moves separately through the checkpoint path below; the authority never stores or carries it.
- Both modes keep the JVM-facing gRPC listener loopback-only and expose no remote management API.

## Metadata-only transfer plan

A shared-authority transfer carries `Transfer.authority` with the Region and `drain_until`, not `Transfer.snapshot`; a handoff that includes a snapshot is rejected. The authority records a control-plane plan only. It does not make the target's world data current, so a lease is not a data-readiness proof.

From the JVM, call `prepareTransfer` through the source sidecar, pass the returned `Transfer` to `joinTransfer` and then `activateTransfer` through the target sidecar, and call `completeTransfer` with the checkpoint ID through the source sidecar. `PrepareTransfer` fences the source immediately, advances the epoch, and persists the plan. `JoinTransfer` records the target as joined. `ActivateTransfer` succeeds only when the authority's clock reaches `drain_until`, then grants the target a leader lease at the same epoch. `CompleteTransfer` clears the plan without changing the target's lease and is subject to the checkpoint completion gate below. Abort is accepted only before activation.

The persisted plan governs transitions. `Activated` and `drain_until` values in the request are not trusted; editing transfer metadata cannot activate early.

`drain_until` is the latest expiry issued to the source. `Release` leaves that expiry in force: a later `Acquire`, including by another worker, fails as `FailedPrecondition` until it has passed, and a handoff target waits for the same deadline. While a leader lease is still valid, `Acquire` retries by its owner return the existing grant without extending it. Do not treat release as immediate availability.

## Immutable checkpoint store

`--checkpoint-store <directory>` gives a sidecar a local store independent of the shared authority and the Region store. A checkpoint has a random ID, versioned metadata, a 256 MiB payload bound, and a SHA-256 checksum over the payload. Metadata and payload are immutable; a restore receipt is a separate file. The store takes an exclusive `.checkpoint.lock` and publishes the payload atomically without replacing an existing file. Use a local directory, not a network share. This is a local single-writer mechanism, not distributed consensus, replication, or quorum.

The flag is optional for lease-only operation; in shared-authority mode without it, `CompleteTransfer` fails `FailedPrecondition`.

The JVM-facing CheckpointService accepts writes only for the sidecar's configured node ID. The peer-facing service runs only on authenticated libp2p streams and admits only allowlisted Peer IDs.

## Ordered checkpoint handoff

Checkpoint-backed handoff is a planned, stop-the-source sequence:

1. While holding the Region write lock, the source captures at `epoch` and drains Moonrise. `prepareTransfer` then fences the source and persists the plan at `epoch + 1` with its target and Region.
2. After preparation, the source JVM exports the checkpoint bound to source, target, Region, and `epoch` (the plan epoch minus one). It keeps the checkpoint ID for completion.
3. The target joins the plan, then calls `getCheckpoint` through its own sidecar. That sidecar pulls the payload from the source sidecar over `/loom/checkpoint/0.2.0` after matching the source address's Peer ID to the allowlisted plan source. Metadata, size, and checksum are verified before the target persists its copy.
4. When `drain_until` passes, `activateTransfer` grants the target the plan epoch. The target restores and commits the checkpoint, then calls `confirmRestored` with its checksum. The target sidecar verifies the local payload and persists a receipt; later confirmations return that receipt without re-reading the payload.
5. The source calls `completeTransfer` with the checkpoint ID. The source `RegionProxy` requires a persisted receipt matching the checkpoint ID, plan source/target/Region, and `epoch = plan epoch - 1`; only then does it forward completion to the shared authority. Completion without the ID or receipt fails closed.

## Restore receipt and completion gate

The receipt binds the checkpoint ID, Region, source, target, epoch, payload checksum, creation time, and restore time. It cannot be reused for different payload bytes or another plan. Repeated target confirmation is idempotent and uses the target's persisted receipt. If the source loses its receipt, completion fails closed; target confirmation does not recreate a missing source receipt.

Both source and target must stay in `--allow-worker` through completion. Removing the target from the source's allowlist blocks status and completion; removing the source from the target's allowlist blocks the pull and new receipts. The coordinator also rechecks target membership at completion. The completion gate applies to the shared-authority `RegionProxy`; the local `--region-store` development path is not a cluster handoff. All sidecars in one handoff must use `/loom/checkpoint/0.2.0`; mixed checkpoint protocol versions are not accepted.

## Validation evidence

The loopback disposable harness has passed multiple independent normal two-JVM runs and a corruption run using a ShreddedPaper paperclip built from commit `f55dcb8` (CI run [48399501593](https://github.com/WeaveryMC/ShreddedPaper/actions/runs/48399501593)) and Loom `21617f2`. Normal runs restored 64 chunks with `fixture_verified=true` and `commit_outcome=COMMITTED` plus a disk marker, completed at owner `node-b` epoch 2, rejected the retired source write as `STALE_DISCARDED`, and after coordinator shutdown returned `AUTHORIZATION_FAILED` with `marker_absent=true` and `authorization_lease_expired=false`. The corruption run produced `DATA_LOSS` on a payload checksum mismatch, did not restore the target, failed source completion for the missing target receipt, rejected the old-epoch RPC as stale, and rejected the real source stale write; no restore, completion, or write success was reported. Earlier attempts exposed and fixed issues; only the final runs are claimed. Both worlds used one fixed seed because this Region-only slice does not migrate level metadata; structure NBT remains strict.

A later regression using the `85a859b` paperclip also passed A→B→A→B with epochs 2, 3, and 4, alternating owners, 64 restored chunks and real commit markers on every target, matching checkpoint checksums, and stale rejection on every retired source. The corresponding corruption run again rejected the payload with `DATA_LOSS`, produced no restore receipt or source completion, and rejected the real stale source write.

The online disjoint-tick runner on commit `80f3cd9` (CI [48572305237](https://github.com/WeaveryMC/ShreddedPaper/actions/runs/48572305237)) matched 24 post-admission tick pairs across Regions 100,100 and 104,100, confirmed overlap with a two-process barrier, extended both lease expiries at epoch 1, rejected contended and unassigned Regions without a chunk-system crash, and produced real `AUTHORIZATION_FAILED/REGION_CLOSED` Moonrise outcomes with no marker after sidecar/coordinator outages. The inherited suite reported 147 tests with 107 known failures; no Loom-focused test failed. Cleanup returned 0.

This evidence is local/loopback only. It does not establish public/NAT behavior, production readiness, continuous WAL, player or plugin migration, automatic failover, zero RPO/RTO, or Byzantine proof. The ShreddedPaper Test step still fails its inherited suite (114 tests, 107 known `minecraft:max_health` initialization failures); the `loom-control` tests ran, and the successful Build and Upload steps are not a test pass.

## Scope and safety limits

- One primary authority per dedicated local store. There is no replication, quorum, automatic failover, or HA; if the authority stops, new leases and renewals fail, and outstanding grants expire. A stopped coordinator also stops the local sidecar's new-Region proxy, rather than leaving a long-lived reconnect attempt that could outlive a coordinator restart.
- An unfinished migration is fail-closed even after the source lease expires. Recover it with an exact `Prepare` retry or a stored matching plan, then abort or complete it; this slice has no independent migration recovery API or automatic owner selection.
- The store is not a backup or copy source. Copying or restoring it must not substitute for role metadata or create a second primary, and it must not be shared over a network or pointed at a Region data store.
- The authority trusts its host and uses its host wall clock for lease expiry and `drain_until`. Keep hosts time-synchronized; the Java guard also compares expiry with its local clock and a safety margin.
- The shared authority is metadata-only: it transfers no NBT, player, entity, or block-entity state and has no data restore path. Checkpoint bytes travel between sidecars, not through the authority.
- Checkpoint handoff is planned and stop-the-source. It is not continuous WAL/world-store replication, automatic failover, player or plugin migration, or a zero-RPO/RTO guarantee. It provides no NAT proof and no Byzantine proof that a remote JVM executed the restore and commit.
- The checkpoint store is local and single-writer. Its directory lock and atomic publication do not provide consensus, replication, or quorum; losing the host or disk loses that copy. A target receipt is an authenticated assertion by an allowlisted node, not proof of Minecraft execution.
- Loopback two-JVM integration has been exercised with disposable worlds and a ShreddedPaper paperclip, including target restore, receipt gating, commit authorization, and corruption rejection. Public/NAT transport, production operation, continuous WAL, player/plugin migration, automatic failover, zero RPO/RTO, and Byzantine proof are not validated.
- Not a coordinator replica, remote administration API, or consensus protocol. Only disjoint Region footprints may tick concurrently; concurrent ticking of one Region or overlapping footprints is not supported, and the prototype is not production-ready.

A shared authority provides cluster-wide lease exclusion, not world-data synchronization. Independent Region stores cannot provide that exclusion; do not point two JVMs at separate stores and assume they exclude one another. The checkpoint path moves one stopped Region through an authenticated target pull and a restore receipt, and the loopback disposable harness has exercised that path including the commit boundary. Ordinary online ticks use the same authority with complete footprints, runtime-owned authorizers, close generations, and tick-pinned epochs at the Moonrise commit boundary. This is still not continuous replication, automatic failover, public/NAT proof, or production readiness. Independent world directories do not become a shared world-store, and cross-Region entity, player, level-metadata, or plugin consistency is not provided.

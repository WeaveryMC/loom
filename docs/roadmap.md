# Loom roadmap

**English** | [简体中文](roadmap.zh-CN.md)

Milestones are capability gates, not date commitments. Each requires observable test evidence.

## M0 — Research and environment baseline

- Compare existing distributed Minecraft implementations.
- Inspect the ShreddedPaper and MultiPaper implementations.
- Measure candidate nodes and network paths.
- Record the initial architecture, availability profiles, and licensing.

## M1 — Node and transport proof of concept

- Reconcile configurable roles through a node agent.
- Migrate coordinator and worker roles with generation fencing.
- Compare go-libp2p and iroh for direct connectivity and relay fallback.
- Measure RTT, jitter, loss, reconnection, and path selection.
- Keep node identity independent of changing IP addresses.

## M2 — Minimal distributed region

- Run two workers with one authoritative region owner.
- Transfer ownership at a tick boundary.
- Reject stale writers using leases and epochs.
- Pull read-only chunk snapshots from peers and subscribe to updates.
- Recover a worker from checkpoints and ordered updates.

## M3 — Playable multi-region cluster

- Synchronize players, entities, scheduled ticks, block entities, and cross-region interactions.
- Handle redstone, pistons, hoppers, dimensions, and portals.
- Provide limbo or reconnect recovery for affected players.
- Test CoreProtect event deduplication and rollback behavior.

## M4 — Performance and plugin compatibility

- Test EssentialsX, LuckPerms, CoreProtect, and Chunky behavior.
- Add ownership-aware pregeneration and representative plugin adapters.
- Benchmark single-node and multi-node TPS/MSPT, network traffic, and recovery.
- Test WorldGuard, WorldEdit, ProtocolLib, PlaceholderAPI, Vault, and spark.
- Validate an existing world using a disposable copy and independent backups.

## M5 — Deployment enhancements

- Support the optional three-voter coordinator profile and replicated storage policies.
- Evaluate warmer standby and lower-interruption recovery.
- Add the 1.21.8 server integration branch after 26.3 stabilizes.
- Expand optional compatibility tests for ViaVersion, ViaBackwards, TAB, BlueMap/dynmap, FAWE, and anti-cheat integrations.

## Initial acceptance invariants

- No two accepted writers for the same region and epoch.
- No stale writer accepted after an ownership change.
- No duplicated player items caused by migration or recovery.
- No world-store dependency on a worker's read-only cache.
- No claim of linear scaling for a concentrated dependency hotspot.

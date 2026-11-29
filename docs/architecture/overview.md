# Loom architecture overview

**English** | [简体中文](overview.zh-CN.md)

## Component model

```mermaid
flowchart LR
    Players --> Ingress
    Ingress --> Workers
    Bootstrap --> Transport
    Transport <--> Workers
    Coordinator --> Agents
    Agents --> Workers
    Workers <--> WorldStore
    Workers <--> Cache
```

Loom separates public ingress, coordination, durable storage, computation, recovery, discovery, and transport. A node may hold multiple roles, and role assignments are versioned rather than permanently tied to a machine.

## Roles

- **Bootstrap / relay:** discovery, NAT traversal coordination, and relay fallback.
- **Coordinator:** membership, role assignments, leases, epochs, and region scheduling.
- **World-store:** authoritative checkpoints, ordered updates, and player data.
- **Worker:** authoritative ticks for assigned regions.
- **Standby capacity:** logical reserve capacity, optionally shared with active workers.
- **Ingress:** player connections, limbo fallback, and backend handoff.
- **Observer:** metrics and diagnostics without authority over world state.

## Region consistency

Every region has one authoritative owner identified by a lease and an increasing epoch. Normal ticks run locally. Updates carry region, epoch, and sequence metadata. Storage and ingress reject stale epochs. Ownership migration uses a tick barrier; recovery loads a checkpoint and replays durable ordered updates before activation.

Interacting neighboring regions should be colocated when practical. Loom does not use synchronous central locking for each tick or block change.

## Chunk cache

Workers pull read-only full chunk snapshots from owners and subscribe to ordered updates. Cache entries are associated with region epoch, chunk version, sequence, and checksums. Missing sequences require a fresh snapshot. Old-epoch data cannot be used for authoritative logic after an ownership change.

Caches are disposable, not durable backups. The world-store remains the recovery source.

## Availability profiles

### Single-primary profile

- One coordinator and one authoritative world-store.
- Metadata and world backups.
- Shared warm standby capacity.
- A single public ingress may be accepted as a deployment single point of failure.

### Replicated profile

- Three coordinator voters with majority-based failover.
- Explicit world-store replication and recovery policies.
- Independent high-availability design for public ingress and relay capacity.

Two nodes alone cannot safely provide automatic split-brain-free coordinator failover. Coordinator replication does not by itself make ingress or world data highly available.

## Transport and identity

Stable cryptographic node identities are independent of IP addresses and discovery names. The transport abstraction supports encrypted streams, NAT traversal, relay fallback, path metrics, backpressure, and reconnect recovery. go-libp2p is the first candidate, with iroh as a comparison for difficult NAT cases.

## Repository boundary

`WeaveryMC/loom` contains version-independent infrastructure. `WeaveryMC/ShreddedPaper` contains version-specific Minecraft integration and remains GPLv3. The initial target is Minecraft Java 26.3, with a separate future 1.21.8 integration branch.

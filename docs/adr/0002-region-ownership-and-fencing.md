# ADR 0002: Region single-writer ownership with leases and epochs

**English** | [简体中文](0002-region-ownership-and-fencing.zh-CN.md)

- Status: Accepted
- Date: 2026-11-29

## Context

A shared world needs parallel execution without double ticks or split-brain writes. Candidate workers communicate over networks whose RTT can approach or exceed the 50 ms tick budget.

## Decision

Each region has exactly one authoritative owner. Ownership assignments carry a TTL lease and a monotonically increasing epoch. Updates carry region, epoch, and sequence information. Storage and ingress reject stale epochs. Normal ticks run locally and do not wait for a central lock. Ownership migration uses a tick barrier; interacting neighboring regions should be colocated when practical.

## Consequences

Loom can fence old writers during partitions and recovery, but cross-region interactions still require careful scheduling and synchronization. Concentrated dependency domains cannot scale linearly. Initial recovery may roll back updates that were not yet durable; zero RPO is not promised.

## Alternatives

- Central locking for every tick or block write: rejected because WAN latency would directly limit TPS.
- Multi-writer conflict resolution: rejected for authoritative Minecraft state and item-duplication risk.

## Verification

Inject worker death, hangs, network partitions, stale updates, and repeated recovery. Prove that two accepted writers never coexist for the same region and epoch.

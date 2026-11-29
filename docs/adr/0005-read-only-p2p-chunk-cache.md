# ADR 0005: Build a read-only P2P chunk cache into the first protocol

**English** | [简体中文](0005-read-only-p2p-chunk-cache.zh-CN.md)

- Status: Accepted
- Date: 2026-11-29

## Context

Sending every remote chunk read through the world-store would amplify central traffic and WAN latency. The cache must be designed with ownership and recovery rather than added later with ambiguous consistency.

## Decision

Support on-demand full chunk pulls from the current owner, local read-only caching, update subscriptions, and world-store fallback. Associate data with region epoch, chunk version, sequence, and checksums. Missing sequences require a new snapshot. Ownership changes invalidate authoritative use of old-epoch data. TTLs only control eviction, never correctness.

Caches are not durable backups and are never authoritative writers. Apply byte budgets, request deduplication, bounded in-flight requests, backpressure, and compression.

## Consequences

World-store traffic and duplicate transfers can decrease, but caching does not remove cross-region consistency costs or make remote per-tick locking cheap.

## Alternatives

- A generic multi-level CDN: deferred until the base protocol and workloads are understood.
- Serving stale data to authoritative game logic: rejected.

## Verification

Test cache hits, update gaps, owner death, ownership migration, stale updates, eviction, and fallback. Correctness must not depend on the cache being enabled.

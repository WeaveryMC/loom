# ADR 0013: Admit real players only into ready Regions

**English** | [简体中文](0013-real-player-region-admission.zh-CN.md)

- Status: Accepted
- Date: 2026-12-13

## Context

ADR 0009 protects ordinary Region ticks and Moonrise commits, but its original acceptance harness creates no players. Player join, quit, respawn, teleport, and entity-scheduler work also run through Region scheduling. If such a Region is not owned or loses its lease, silently skipping its tick can leave a connected player frozen and can strand the disconnect task itself. Initial chunk loads and the first world save can also precede the first on-demand tick admission.

The next gameplay slice is two JVMs ticking disjoint Region footprints with one real network player on each node. It still does not provide player migration, a shared player-data store, live Region restore, cross-Region entity consistency, or automatic failover.

## Decision

### Admission before readiness and join

When the ordinary Loom tick guard is enabled, initial Region admission completes after initial levels load and before POSTWORLD plugins, player connections, the first world save, and the ready announcement. In every initial dimension, the server admits its actual spawn center only when that center belongs to the local ownership allowlist; an unrestricted configuration admits every initial spawn center. Other configured centers remain on-demand and are not acquired early merely because a later probe or player might use them. Admission uses the existing atomic 3×3 lease and fence path. Failure prevents the server from becoming ready.

A player join resolves its actual spawn Region and waits for that complete footprint with the existing bounded acquisition path before scheduling `placeNewPlayer`. An unassigned target or failed acquisition disconnects the pending connection with an explicit reason; it must not leave a configuration-stage task queued behind a Region that cannot tick.

### Player-bearing Regions fail stop

Empty Regions retain ADR 0009's per-Region failure isolation. If a Region containing players is not assigned or loses tick admission, the node must not silently continue with frozen player and quit work. It records the ownership failure, marks the exit abnormal, and requests an orderly main-thread stop. The existing shutdown path then removes players and performs the final save while the shared fences remain fail-closed.

This is deliberately a fail-stop boundary, not transparent migration. A later player-migration protocol may replace it only after player data, position, inventory, vehicles, and plugin-visible state have an ordered ownership and recovery contract.

### Ordinary saves and evidence

The slice keeps normal Region ticking and normal `save-all flush`; it does not enable the no-player tick, checkpoint, migration, or WorldStore probes. Player statistics and player NBT remain local files outside the Region checkpoint and Moonrise commit-fence scope. Region chunk writes continue through the existing admitted-epoch Moonrise fence.

Acceptance must use independent TCP clients that complete the real handshake/login/configuration/play exchange and send real movement and item-use packets. Server-side mock players, direct `PlayerList` injection, and console-originated world mutations are not substitutes. The harness must check both players' tick statistics, player NBT, and the exact placed block in Anvil data after ordinary saves, rather than treating log messages as persistence evidence.

## Consequences

- A valid node can accept players only after its required Region footprints are leased and fenced. Invalid assignments fail before connections or produce an explicit join rejection.
- Losing admission for a player-bearing Region stops the node instead of preserving the appearance of availability with stuck players. Empty-Region outages remain isolated.
- Player data is saved locally and can be verified after restart on the same node, but it is not transferred or made consistent across nodes by this slice.
- Real-player acceptance demonstrates two disjoint writable partitions of the same seed. Independent world directories still do not constitute a replicated shared world-store.

## Alternatives

- Treat the existing no-player tick probe as gameplay evidence: rejected because it never exercises login, player ticking, item use, quit scheduling, or player-data saves.
- Inject `ServerPlayer` objects through an embedded channel: rejected for this acceptance goal because it bypasses the real network protocol and client lifecycle.
- Silently skip an unowned player-bearing Region or permit local epoch-0 writes: rejected because the first strands lifecycle work and the second can diverge local state.
- Combine this slice with live checkpoint restore or WorldStore auto-save: rejected because those probes intentionally require no players and use a different, isolated fencing lifecycle.

## Verification

Passed on 2026-12-14:

- Loom [#26](https://github.com/WeaveryMC/loom/pull/26) fixed synchronous tick-gate pending retries and merged as `aa4a9aff8c1339ccb3111d02a1fbf909868abe5a`. Loom [#28](https://github.com/WeaveryMC/loom/pull/28) increased the integration-only preflight lease window and merged as `dcbbd10cd3b61a0687a8e6f03da6d10a791dd668`; [#29](https://github.com/WeaveryMC/loom/pull/29) increased only that probe's per-RPC deadline and merged as `1bfe79d77ab6717fb6a4fc3236161b016be44f39`. Their Go race suite, vet, default-branch CI, and 23 region-client tests passed. The focused ShreddedPaper Loom suite passed 102 tests, and the full regression passed 10,394 server tests with 22 skipped and zero failures/errors. The 35 acceptance-harness regression tests passed, including strict quit evidence and process-group cleanup after launcher exit.
- The pre-existing two-JVM tick runner again passed 24 overlapping guarded tick pairs, renewal, contention rejection, and sidecar/coordinator fail-closed checks. The full startup-recovery runner also passed two recoveries, read-only reuse, divergent/partial rejection, and corrupt-journal fail-closed behavior.
- Both sidecars passed authenticated acquire/renew/release preflights. A and B announced epoch-1 Overworld readiness for `100,100` and `104,100` before `Done (`. Two independent TCP clients completed real login/configuration/PLAY and item use, placed gold, remained online during ordinary `save-all flush`, and disconnected normally.
- Read-only audits passed online and after normal stop. A's play time was 107/370 and B's was 149/402. Player NBT position/inventory and the exact persisted gold blocks matched. No authorization failure, stale discard, closed/unfenced write, off-main failure, tick probe, or WorldStore probe/auto-save occurred; all disposable processes and directories were removed.
- A separate single-JVM acceptance moved one real TCP player from `100,100` to `101,100`. Direct observation reported `fromCount=0` and `toCount=1`, both Regions were `node-a` epoch-1 LEADERs, player NBT Pos was in `101,100`, and chunk `808,800` contained exact gold. Exactly one post-disconnect quit record matched the player's UUID and destination and proved absence from both source and destination. Play time grew from 107 online to 1470 after normal stop, with no position correction, reverse/duplicate membership, transfer, ownership failure, or forbidden tick/storage condition.
- Both final gameplay acceptances ran sequentially on the same host; production lease and RPC deadlines were not relaxed. Acceptance paperclip SHA-256: `6aa6aed44b57c0d6284805376a8829baaccae8ddfd2b735abf13c5d80ca877a2`. Paperclip-compatible vanilla SHA-256: `d052f14d7a173734fba553711e5b570162e2f2a313267ee31a21b975a679be64`. This is evidence for the bounded real-player and adjacent same-JVM crossing slices only, not player migration, a replicated shared world-store, cross-Region consistency, production performance, public networking, or automatic failover.

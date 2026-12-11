# ADR 0009: Fence ordinary online Region ticks with atomic leases and epochs

**English** | [简体中文](0009-online-region-tick-fencing.zh-CN.md)

- Status: Accepted
- Date: 2026-12-10

## Context

ADR 0008 provides a repeatable, stop-the-source checkpoint handoff. It does not make ordinary Region ticking safe. A tick touches a 3×3 Region lock footprint, so independently acquired partial leases can deadlock or leave a node ticking without complete authority. A lease check without a Moonrise commit fence also cannot stop queued writes, and a JVM that loses its sidecar or coordinator must never fall back to local-only ticking or storage commits.

The next slice is deliberately narrow: two JVMs may tick non-overlapping Region footprints concurrently. It is not a shared world-store, continuous WAL, cross-Region entity protocol, player/plugin migration, automatic failover, or proof that every workload scales.

## Decision

### Atomic ownership and failure isolation

Acquire a tick's complete 3×3 footprint in deterministic order and publish all grants only after every acquisition succeeds. A failed request publishes no partial local footprint and cannot renew one. Existing valid grants in overlapping footprints are not revoked merely because another acquisition failed.

An optional `loom.owned-regions` allowlist restricts which Region centers a node may tick in every dimension. Ownership/acquisition failures are isolated to the affected Region instead of crashing the global chunk system. Unexpected tick-body failures retain the existing crash semantics. An enabled Loom configuration with no runtime is a failure, not permission to tick locally.

### Atomic fences with generations and provenance

Each Region has a fair read/write fence. Arming installs a Region-scoped authorizer and its epoch under the write fence. A close generation increments on every close; a runtime arm carries the generation observed before waiting and rechecks its exact lease under the write fence, so a stale arm cannot reopen a closed Region.

Authorizer registration records whether it belongs to the shared authority or an explicit standalone probe, and which runtime/control owner installed it. Ordinary ticks trust only the current runtime's shared authorizer. A local probe or a stale migration client cannot satisfy tick admission. Positive-epoch commits without an authorizer fail closed.

Runtime cleanup closes only the exact epoch and owner that it still owns, using an atomic conditional close. Foreign or newer migration fences are left alone. Fences close before their corresponding local leases are revoked, and revocation is epoch-aware. Actual Moonrise commits hold the Region read fence through authorization, `finishWrite`, optional Paper flush work, and outcome recording, closing the authorize-then-write race.

### One admitted epoch per tick

Immediately before the tick body, the runtime validates every locked Region's live lease, local epoch, close state, and authorizer owner, then pins those exact epochs in a thread-local scope. Moonrise writes created by that tick carry the admitted epochs even if another flow advances a local fence during the body. A write outside the admitted same-world footprint reaches the normal commit failure path as `AUTHORIZATION_FAILED`; it does not throw out of `scheduleSave` or become a stale discard. Cross-dimension saves use their own fence state rather than the current tick's scope. Ownership is revalidated before a successful tick is reported. Track/flush work resumes on the shared ShreddedPaper tick executor after asynchronous lease/tick futures. It must not inherit an arbitrary IO thread, and `managedBlock` must not run on `level.levelThread` itself while Region locks can create an executor/lock cycle.

Chunk loading starts on the ShreddedPaper Level executor because Moonrise's asynchronous load API is Level-main-thread-only. Admission precedes loading, and ticket release runs only if loading actually started; an unassigned Region must not need to be ticked in order to clean up a probe that never owned a ticket.

At shutdown, the server stops new tick/probe admissions and tick executors but keeps lease renewal and authorizers alive through the final save and `MoonriseRegionFileIO.flush`. Only after all RegionFile I/O has completed does it close Loom clients and fences. Shutdown is not an authorization bypass.

## Consequences

- Different JVMs can execute real ticks for disjoint Region footprints at the same time, with one authority owner per Region and stale/non-stale outcomes distinguished at the storage boundary.
- Ownership loss can wait for already active commit RPCs. Fair fences prevent reader starvation and RPC deadlines bound the wait, but this slice does not promise a bounded world-tick latency or production watchdog behavior during a multi-Region outage.
- Pinning epochs prevents an old tick from adopting a newer epoch mid-body. It does not make cross-Region entities, players, plugins, level metadata, or independent world files consistent. Those require later protocols and, where needed, explicit migration.
- A coordinator or sidecar outage rejects new acquisition and renewal; existing grants expire and storage authorization fails without a local fallback. No quorum, automatic failover, zero RPO, or zero RTO is implied.
- The test-only cross-process barrier proves overlap between post-admission tick intervals. It is synchronization evidence, not a throughput benchmark or a claim about natural production concurrency.

## Alternatives

- Acquire each Region independently and renew partial grants: rejected because a tick needs an all-or-nothing footprint.
- Treat any registered authorizer as sufficient: rejected because standalone probes and closed migration clients have different trust and lifecycles.
- Clear authorizers during shutdown and permit current-epoch local writes: rejected as a silent authorization downgrade.
- Log timestamps before lease/lock admission and call them concurrent ticks: rejected. Probe start/end records must surround the real guarded body, with a deterministic two-JVM rendezvous for repeatable overlap.
- Isolate every tick failure by crashing the chunk system or, conversely, swallowing every exception: rejected. Expected ownership failures are isolated; unexpected correctness failures remain visible.

## Verification

Passed on 2026-12-10:

- At Loom `a3fc554`, full Go race tests, `go vet`, and all command builds passed. Region-client tests passed 20/20 and transport-client tests 3/3. The focused epoch/fence/ownership suite passed 32/32 in each of five consecutive runs.
- ShreddedPaper CI run [48572305237](https://github.com/WeaveryMC/ShreddedPaper/actions/runs/48572305237), commit `80f3cd9`, completed Apply Patches, Build, and paperclip upload. The inherited suite reported 147 tests with 107 known registry initialization failures; no Loom-focused test failed, and this is not an inherited-suite pass.
- The disposable two-JVM runner used that exact paperclip (SHA-256 `a78da4942094ba89559e41908f11e9668052f7a0f48f472b6e4bbe7c2f788898`). It matched 24 started/completed baseline tick pairs across Regions `100,100` and `104,100`, with owners `node-a` and `node-b`. The two-process post-admission barrier confirmed overlapping guarded intervals. Both nodes renewed epoch 1: expiry advanced from 1796914726852 to 1796914735124 and from 1796914726800 to 1796914734934 respectively.
- A contended attempt on B's Region was rejected before loading or a start callback, and an unassigned Region was isolated without a chunk-system crash. After the B-sidecar outage and then the coordinator outage, explicit queued-epoch Moonrise writes at chunks 832,800 and 800,800 both returned `AUTHORIZATION_FAILED/REGION_CLOSED`, left no marker on disk, did not increment the stale metric, and did not report natural lease expiry.
- The run completed with no main-thread dispatch error, no pre-outage epoch-0 closed write, and `cleanup status=0`; disposable processes and files were removed. This proves only the bounded disjoint-Region prototype, not a shared world-store, production concurrency, public/NAT behavior, or automatic failover.
- Separate regressions on the `85a859b` paperclip passed A→B→A→B checkpoint handoff with epochs 2→3→4 and a corrupted-payload rejection, preserving the ADR 0008 evidence rather than replacing it with tick-only checks.

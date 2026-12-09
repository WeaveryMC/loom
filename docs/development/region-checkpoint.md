# Region checkpoint experiment

**English** | [简体中文](region-checkpoint.zh-CN.md)

ShreddedPaper contains an isolated, default-off experiment for real Minecraft 26.3 Region checkpoint/restore on the `m2/region-checkpoint` branch; the integrated two-JVM work is on `m2/jvm-checkpoint-handoff`. The experiment is separate from the shared Region lease authority in PR #18 and from the Fabric Loom Gradle plugin.

## Scope

- Capture a complete, fully loaded Region's `SerializableChunkData`, entity slices, and POI NBT under the Region lock.
- Persist a versioned, bounded, SHA-256-checksummed checkpoint file with world, Region, epoch, and coordinates validated on read.
- Restore through Moonrise's three-stage unload, `scheduleSave`, flush, and real chunk reload lifecycle rather than replacing live objects or `.mca` files directly.
- Attach an epoch to each queued Moonrise write and check it at the actual `finishWrite` boundary. Old writes are discarded after the epoch advances; non-stale writes in the cross-JVM path require shared-authority authorization and fail when it is denied.
- The explicit probe changes a chest/block entity, named entity, and POI after capture, then checks restored NBT and fixture values. It also injects an old-epoch write at the commit boundary.

The probe is console-only, requires no players, and uses its own load tickets. `loom.checkpoint-probe-enabled` is independent of `loom.enabled`; it does not enable tick leases or require a sidecar. `loom.enabled` remains off by default.

## Run

Build the fork's paperclip on a clean runner, then run:

```sh
scripts/test-checkpoint-probe.sh /path/to/shreddedpaper-paperclip.jar /path/to/java
```

The script creates and removes a disposable server directory and uses bounded waits. The console equivalent is:

```text
loom-checkpoint-probe restore 100 100
```

The two-JVM harness in the same fork is `scripts/test-migration-probe.sh <paperclip> <loom-repo> [java]`; `--corrupt-checkpoint` selects the negative path. It creates disposable worlds, loopback sidecars, and a shared coordinator, and never modifies an existing world or host network configuration.

## Limits and evidence

The isolated `loom-checkpoint-probe` is a local control/data-lifecycle experiment, not a cross-JVM handoff. It does not move players or plugin state, provide shared world-store linearization, or provide automatic failover. `LastUpdate` and `InhabitedTime` are intentionally excluded from restored chunk comparison because ticking can change them. Light caches (Starlight light arrays/state and light-only sections) are normalized because neighboring chunks and load order can recompute them; `Heightmaps`, block states, biomes, structures, and other non-light fields remain strict. Dynamic block-entity configuration is checked through the controlled chest fixture rather than bytewise across the whole Region; entity verification checks type/UUID identity sets, while the named-entity fixture checks its detailed state.

The inherited ShreddedPaper registry initialization failures remain visible in CI and are tracked separately as fork issue #2. A successful package or probe is not a claim that the inherited suite passes.

## Ordered cross-JVM handoff

Loom adds a planned two-JVM path around this experiment: an independent immutable checkpoint store, an authenticated target pull over `/loom/checkpoint/0.2.0`, and a checksum-bound target restore receipt that gates source completion. Loom sidecars treat the checkpoint payload as opaque bytes; the Minecraft payload format is validated by the JVM-side implementation. See [Region control](region-control.md) and [ADR 0008](../adr/0008-ordered-checkpoint-handoff.md).

The sequence stops the source, captures at source epoch `E`, transfers to the target, and completes ownership at `E + 1` only after the target restores and confirms. It is not continuous replication or automatic failover. Moonrise commit fencing is implemented in ShreddedPaper: stale queued writes are discarded at `finishWrite`, and non-stale writes must be authorized by the shared authority or fail. The loopback harness has exercised target restore with `COMMITTED` and a disk marker, retired-source and source stale probes, and `AUTHORIZATION_FAILED` after coordinator shutdown with `authorization_lease_expired=false`.

This Region-only slice does not migrate level metadata, so both disposable worlds require the same fixed seed; the final runs used `848269240`. Structure NBT remains strict. Public/NAT transport, production operation, continuous WAL, player/plugin migration, automatic failover, zero RPO/RTO, and Byzantine proof remain outside this evidence.

## Evidence (2026-12-09/10)

### Historical single-JVM checkpoint probe

Clean-runner [48215958605](https://github.com/WeaveryMC/ShreddedPaper/actions/runs/48215958605) completed Apply Patches, Java compilation, and paperclip packaging; its inherited suite reported 113 tests with 107 known registry initialization failures. Two independent disposable-world probe runs reported `chunks=64 epoch=2 fixture=verified staleWritesDiscarded=1`, covering chest/block contents, named entity, POI, stable chunk data, entity identity sets, and old-epoch write rejection at Moonrise's commit boundary. These are single-JVM results; that paperclip run covers this experiment branch and did not exercise the Loom handoff. They remain historical evidence and are not a cross-JVM claim.

### Two-JVM loopback handoff

ShreddedPaper [48399501593](https://github.com/WeaveryMC/ShreddedPaper/actions/runs/48399501593) at commit `f55dcb8` succeeded in Apply Patches, Build, and Upload Paperclip jar. The workflow's overall result and Test step failed: the inherited suite reported 114 tests completed with 107 failures from the known unbound `minecraft:max_health` registry initialization. The `loom-control` tests ran, but this is not an inherited-suite pass.

Using that paperclip and Loom `21617f2`, multiple independent normal two-JVM loopback runs succeeded with disposable worlds; the final runs used the same fixed seed `848269240` on both worlds (this Region-only slice does not migrate level metadata; structure NBT remains strict). The runs reported 64 chunks, `fixture_verified=true`, `commit_outcome=COMMITTED`, and `commit_marker_present=true`; source completion reported owner `node-b` at epoch 2; the retired source's `LOOM_MIGRATION_STALE_PROBE` reported `STALE_DISCARDED` with `marker_absent=true`; and after coordinator shutdown `LOOM_MIGRATION_COMMIT_PROBE` reported `AUTHORIZATION_FAILED` with `marker_absent=true` and `authorization_lease_expired=false`.

The corruption run corrupted the source payload after prepare, producing a checksum mismatch and `DATA_LOSS`. The target did not restore; source completion failed because the target receipt was missing; the old-epoch RPC failed stale; the real source stale probe reported `STALE_DISCARDED` with `marker_absent=true`. No restore, completion, or write success was reported.

Earlier attempts exposed defects that were fixed before these runs; earlier or intermediate runs are not claimed as passing. Not claimed: public/NAT transport proof, production readiness, continuous WAL replication, player/plugin migration, automatic failover, zero RPO/RTO, and Byzantine proof.

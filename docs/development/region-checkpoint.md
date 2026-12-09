# Region checkpoint experiment

**English** | [简体中文](region-checkpoint.zh-CN.md)

The ShreddedPaper `m2/region-checkpoint` branch contains an isolated, default-off experiment for real Minecraft 26.3 Region checkpoint/restore. It is separate from the shared Region lease authority in PR #18 and from the Fabric Loom Gradle plugin.

## Scope

- Capture a complete, fully loaded Region's `SerializableChunkData`, entity slices, and POI NBT under the Region lock.
- Persist a versioned, bounded, SHA-256-checksummed checkpoint file with world, Region, epoch, and coordinates validated on read.
- Restore through Moonrise's three-stage unload, `scheduleSave`, flush, and real chunk reload lifecycle rather than replacing live objects or `.mca` files directly.
- Attach an epoch to each queued Moonrise write and check it at the actual `finishWrite` boundary. Old writes are discarded after the epoch advances.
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

## Limits and evidence

The probe is a local control/data-lifecycle experiment, not a cross-JVM handoff. It does not move players or plugin state, provide shared world-store linearization, or provide automatic failover. `LastUpdate` and `InhabitedTime` are intentionally excluded from restored chunk comparison because ticking can change them. Dynamic block-entity configuration is checked through the controlled chest fixture rather than bytewise across the whole Region; entity verification checks type/UUID identity sets, while the named-entity fixture checks its detailed state.

The inherited ShreddedPaper registry initialization failures remain visible in CI and are tracked separately as fork issue #2. A successful package or probe is not a claim that the inherited suite passes.

## Ordered cross-JVM handoff

Loom adds a planned two-JVM path around this experiment: an independent immutable checkpoint store, an authenticated target pull over `/loom/checkpoint/0.2.0`, and a checksum-bound target restore receipt that gates source completion. Loom sidecars treat the checkpoint payload as opaque bytes; the Minecraft payload format is validated by the JVM-side implementation. See [Region control](region-control.md) and [ADR 0008](../adr/0008-ordered-checkpoint-handoff.md).

The sequence stops the source, captures at source epoch `E`, transfers to the target, and completes ownership at `E + 1` only after the target restores and confirms. It is not continuous replication or automatic failover. Moonrise commit fencing is being completed in ShreddedPaper; the required behavior is to discard stale queued writes and to authorize non-stale writes at `finishWrite`, failing them when the shared authority denies authorization. A real two-JVM runtime test and that authorization path are still validation gates.

## Evidence (2026-12-09)

Clean-runner [48215958605](https://github.com/WeaveryMC/ShreddedPaper/actions/runs/48215958605) completed Apply Patches, Java compilation, and paperclip packaging; its inherited suite reported 113 tests with 107 known registry initialization failures. Two independent disposable-world probe runs reported `chunks=64 epoch=2 fixture=verified staleWritesDiscarded=1`, covering chest/block contents, named entity, POI, stable chunk data, entity identity sets, and old-epoch write rejection at Moonrise's commit boundary. These are single-JVM results; the paperclip run covers this experiment branch, not the integrated Loom handoff. Loom's separate two-JVM protocol has not yet been exercised against this server integration. The probe covers stale-write discard, not the non-stale authorization failure path or a cross-JVM restore.

# ADR 0012: Gate server readiness on startup Region recovery

**English** | [简体中文](0012-startup-region-recovery.zh-CN.md)

- Status: Accepted
- Date: 2026-12-11

## Context

ADR 0011 made complete Region snapshots durable and recoverable through an explicit probe. That still leaves a dangerous gap for an operator: a fresh worker can finish startup without checking the journal, or periodic auto-save can start before a usable local baseline exists. Manual recovery commands are not a safe readiness contract. Startup also needs an explicit policy for empty journals, nonempty local data, lease contention and damaged targets.

## Decision

- Make startup recovery opt-in for the isolated, no-player WorldStore probe with `worldStoreAutoRestoreRegions` and a shared `worldStoreAutoRestoreTimeoutMillis`. Region centers use the same all-initial-dimensions semantics as auto-save. The default empty list disables the feature.
- Run recovery after initial levels load and before POSTWORLD plugins, player connections and ticking. Require the complete `STARTUP_COMPLETE` barrier before readiness. Auto-save may start only after the initial world save, and enabled auto-save targets must be the exact ServerLevel targets that passed the startup check. A target introduced later by a plugin is not silently admitted.
- When the primary journal and local target are both empty, permit first boot without a restore or journal append. An empty local target may materialize a verified checkpoint at exactly the snapshot writer epoch plus one, then verify all chunks and the controlled fixture through Moonrise. Lease contention is retryable only before a write begins, within the shared monotonic budget. A fresh target must not renew the old writer's epoch to bypass the required drain.
- A nonempty local target is never overwritten by startup recovery. It may continue only when direct, read-only inspection proves that all 64 chunks, entities and POI match the latest checkpoint, with the established light and time normalization. Only Bukkit's two world-UUID metadata fields and Spigot's runtime age are additionally ignored for entities; every gameplay field remains strict. Attribute and permanent-modifier lists are compared by ID rather than hash-map iteration order, with missing or duplicate IDs rejected. Missing, partial, divergent, nonregular or unreadable data fails closed. Read-only reuse requires an authorized epoch at least as new as the snapshot and establishes the local baseline without a journal append. Missing primary data cannot be seeded implicitly from existing local files.
- Use deadline-aware Region scheduling and per-call RPC deadlines. A deadline can reject queued work before it starts. Once storage work is admitted, no outer timeout claims to cancel it; ticket and fence cleanup is awaited. A failed startup sets an abnormal exit and never opens connections or auto-save admissions. Startup is not a multi-Region transaction: earlier targets may already be materialized when a later target fails, but the server does not become ready.
- Keep direct Anvil inspection separate from Moonrise loading APIs. Read-only inspection must not flush, generate or normalize data on disk. Persisted data is compared with the checkpoint using the existing semantic rules; a header or path alone is not evidence of valid content.

## Consequences

This is a startup safety barrier for a disposable probe, not general production recovery or a distributed world store. It does not continuously replicate ticks, migrate players or plugin state, provide cross-Region consistency, quorum, automatic failover, public/NAT connectivity, or zero RPO/RTO. Plugin-created levels need explicit startup handling rather than implicit auto-save admission. Initial Regions must avoid spawn and other preloaded areas. A nonempty divergent target requires operator recovery, not automatic overwrite.

A startup timeout prevents new work but cannot guarantee that native disk I/O stops at the deadline. A completed write can be followed by a failed readiness barrier, and a multi-target startup can be partially materialized on disk. The process still must not become ready or seed the journal from unverified local content.

## Alternatives

- Keep recovery as a console command: rejected because it cannot prevent ticking or auto-save before a valid baseline exists.
- Allow automatic restore to overwrite any existing local Region: rejected because stale or divergent local data could be silently replaced.
- Add an outer future timeout and treat it as storage cancellation: rejected because queued scheduling and admitted Moonrise I/O have different cancellation guarantees.
- Auto-save every configured target after POSTWORLD plugins without a startup target identity check: rejected because a plugin-added or replacement ServerLevel may not have been checked.

## Verification

- The complete generated NMS source tree and test sources compiled successfully with the startup hook and recovery implementation.
- The focused Loom suite passed **70 tests, zero failures and zero skips**, including startup policy, epoch/deadline guards, semantic chunk/entity/POI comparison, recursive passenger metadata and malformed/nonregular Anvil inputs. The final complete Java regression passed **10,362 server tests (22 skipped) and 22 client tests with zero failures/errors**.
- The merged registry baseline passed its GitHub build and paperclip packaging. Independent single-chunk and full-Region crash runners passed on that baseline. Loom PR 24's process-test timing fix passed the serial Go race suite and its GitHub checks.
- Real multi-dimension startup acceptance passed: A reported MISSING in all three dimensions and saved epoch 1/sequence 1; B drained A's grant, restored at epoch 2 and saved sequence 2; fresh A restored v2 at epoch 3; the same local world restarted with `reused=true` and no commit. Divergent and partial targets exited 70 without changing target `.mca` hashes. Payload and truncated-database copies were rejected by primary integrity checks, while Java startup with unavailable authority exited 70 with no `Done` or commits. The runner removed every process and temporary directory. Acceptance paperclip SHA-256: `860631b63d4ffa4e3be59b008053a77bbf36d3f7061c44f366d6be0dbe261d85`.

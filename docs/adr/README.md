# Architecture decision records

**English** | [简体中文](README.zh-CN.md)

ADRs record why Loom made significant decisions. Keep them short and link implementation issues rather than duplicating the whole design discussion.

| ADR | Decision | Status |
| --- | --- | --- |
| [0001](0001-shreddedpaper-server-base.md) | Use ShreddedPaper as the server base | Accepted |
| [0002](0002-region-ownership-and-fencing.md) | Region single-writer ownership with leases and epochs | Accepted |
| [0003](0003-pluggable-cluster-transport.md) | Use a pluggable application-layer transport without permanent EasyTier dependency | Accepted |
| [0004](0004-configurable-migratable-roles.md) | Make deployment roles configurable and migratable | Accepted |
| [0005](0005-read-only-p2p-chunk-cache.md) | Build a versioned read-only P2P chunk cache into the first playable protocol | Accepted |
| [0006](0006-optional-availability-profiles.md) | Support single-primary and replicated availability profiles | Accepted |
| [0007](0007-gpl-v3-license.md) | License the main repository and server fork under GPL-3.0 | Accepted |
| [0008](0008-ordered-checkpoint-handoff.md) | Order a two-JVM Region handoff through immutable checkpoints and restore receipts | Accepted |
| [0009](0009-online-region-tick-fencing.md) | Fence ordinary online Region ticks with atomic leases and epochs | Accepted |
| [0010](0010-durable-chunk-journal.md) | Commit chunk versions to a single-primary journal | Accepted |
| [0011](0011-atomic-region-snapshots.md) | Commit complete Region snapshots atomically | Accepted |
| [0012](0012-startup-region-recovery.md) | Gate server readiness on startup Region recovery | Accepted |
| [0013](0013-real-player-region-admission.md) | Admit real players only into ready Regions | Accepted |
| [0014](0014-player-session-handoff.md) | Order a player-only session handoff onto an already-owned target Region | Accepted |
| [0015](0015-real-multimachine-player-recovery.md) | Prove real multi-machine migration and target-JVM recovery | Accepted |
| [0016](0016-multimachine-development-loop.md) | Shorten the multi-machine development loop without weakening evidence | Accepted |
| [0017](0017-transfer-failure-window-verification.md) | Verify transfer failure windows without claiming process-crash coverage | Accepted |
| [0018](0018-real-rpc-failure-window-verification.md) | Verify real RPC failure windows with a disposable gRPC proxy | Accepted |
| [0019](0019-control-process-restart-recovery.md) | Verify coordinator and sidecar process-restart recovery | Accepted |
| [0020](0020-worldstore-online-extension.md) | Extend the WorldStore for typed online chunk writes | Accepted |

New ADRs should include context, decision, consequences, alternatives, and verification. Mark replaced decisions as superseded and link their replacements.

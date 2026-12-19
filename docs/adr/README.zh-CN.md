# 架构决策记录

[English](README.md) | **简体中文**

ADR 记录 Loom 做出重大决策的原因。内容保持简短，并链接实现 Issue，避免复制整段设计讨论。

| ADR | 决策 | 状态 |
| --- | --- | --- |
| [0001](0001-shreddedpaper-server-base.zh-CN.md) | 使用 ShreddedPaper 作为服务端基座 | Accepted |
| [0002](0002-region-ownership-and-fencing.zh-CN.md) | Region 单写者、租约和 epoch | Accepted |
| [0003](0003-pluggable-cluster-transport.zh-CN.md) | 可插拔应用层传输，不永久依赖 EasyTier | Accepted |
| [0004](0004-configurable-migratable-roles.zh-CN.md) | 部署角色可配置、可迁移 | Accepted |
| [0005](0005-read-only-p2p-chunk-cache.zh-CN.md) | 第一版协议即包含带版本的只读 P2P 区块缓存 | Accepted |
| [0006](0006-optional-availability-profiles.zh-CN.md) | 支持单主和多副本可用性配置 | Accepted |
| [0007](0007-gpl-v3-license.zh-CN.md) | 主仓库和服务端 fork 使用 GPL-3.0 | Accepted |
| [0008](0008-ordered-checkpoint-handoff.zh-CN.md) | 通过不可变 checkpoint 和恢复回执实现有序双 JVM Region 交接 | Accepted |
| [0009](0009-online-region-tick-fencing.zh-CN.md) | 使用原子租约和 epoch 保护普通在线 Region tick | Accepted |
| [0010](0010-durable-chunk-journal.zh-CN.md) | 使用单主日志提交区块版本 | Accepted |
| [0011](0011-atomic-region-snapshots.zh-CN.md) | 原子提交完整 Region 快照 | Accepted |
| [0012](0012-startup-region-recovery.zh-CN.md) | 以启动恢复作为服务端就绪屏障 | Accepted |
| [0013](0013-real-player-region-admission.zh-CN.md) | 只允许真实玩家进入已就绪的 Region | Accepted |
| [0014](0014-player-session-handoff.zh-CN.md) | 将玩家会话有序交接到已拥有的目标 Region | Accepted |
| [0015](0015-real-multimachine-player-recovery.zh-CN.md) | 验证真实多机迁移与目标 JVM 崩溃恢复 | Accepted |
| [0016](0016-multimachine-development-loop.zh-CN.md) | 在不削弱证据的前提下缩短多机开发回路 | Accepted |
| [0017](0017-transfer-failure-window-verification.zh-CN.md) | 验证 transfer 故障窗口，不冒称进程崩溃覆盖 | Accepted |
| [0018](0018-real-rpc-failure-window-verification.zh-CN.md) | 用一次性 gRPC 代理验证真实 RPC 故障窗口 | Accepted |
| [0019](0019-control-process-restart-recovery.zh-CN.md) | 验证 coordinator 与 sidecar 进程重启恢复 | Accepted |
| [0020](0020-worldstore-online-extension.zh-CN.md) | 扩展 WorldStore 以支持带类型的在线区块写入 | Accepted |

新 ADR 应包含背景、决策、影响、替代方案和验证方式。被替换的决策标记为 superseded，并链接替代它的 ADR。

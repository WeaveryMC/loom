# Loom

[English](README.md) | **简体中文**

**将多台机器织成同一个世界。**

Loom 是一个实验性的分布式 Minecraft 服务端。项目目标是让多台机器共同运行同一个世界，对外仍呈现为一个服务器，并在家宽等工作节点故障后恢复服务。

> **当前状态：** 早期设计与基础设施建设阶段，尚不可用于生产世界。
>
> Loom 与 [Fabric Loom](https://github.com/FabricMC/fabric-loom) Gradle 构建插件无关，也不是其发行版本。

## 项目目标

- 让多个 worker 共同运行一个 Minecraft 世界。
- 每个 Region 只有一个权威写者，并通过租约和 fencing epoch 隔离旧写者。
- 在 worker 故障后恢复，避免全局世界损坏或脑裂写入。
- 部署角色可配置、可迁移。
- 保留现有世界，尽可能兼容常见 Paper 插件。
- 提供可选的多副本控制面配置，同时不强制小型部署启用多副本。
- 通过可插拔的应用层传输，避免永久依赖 EasyTier。

Loom 不承诺所有负载都能线性扩容。玩家、实体或红石集中在同一个依赖域时，仍可能形成热点。

## 架构

Loom 使用单独维护的 [ShreddedPaper](https://github.com/MultiPaper/ShreddedPaper) fork 支持 Minecraft 26.3，并在外围构建版本无关组件：

- **Node agent：** 根据期望状态协调每台机器上的角色。
- **Coordinator：** 管理成员、角色分配、租约、epoch 和 Region 调度。
- **World store：** 保存权威检查点、有序更新和玩家数据。
- **Worker：** tick 分配的 Region，并与其他节点同步。
- **P2P 区块缓存：** 只读、带版本的区块快照和更新订阅。
- **Ingress：** 玩家代理、limbo 兜底和后端切换。
- **Transport：** 加密的应用层 P2P，支持 NAT 穿透和公网中继回退。

正常 tick 不等待中心锁。所有权变化和恢复使用明确的 epoch、tick 边界和持久化状态。

## 仓库

| 仓库 | 用途 | 许可证 |
| --- | --- | --- |
| `WeaveryMC/loom` | Agent、coordinator、transport、协议、部署、集成测试和设计记录 | GPL-3.0 |
| `WeaveryMC/ShreddedPaper` | Minecraft 服务端 fork 和版本相关集成 | GPLv3 |

参见[架构概览](docs/architecture/overview.zh-CN.md)、[Roadmap](docs/roadmap.zh-CN.md) 和[架构决策记录](docs/adr/README.zh-CN.md)。

## 开发

Loom 当前以 Minecraft Java 26.3 为目标。未来的 1.21.8 集成使用独立版本分支，不假定不同版本的 NMS 内部结构保持一致。

首批插件兼容测试包括 EssentialsX、CoreProtect、LuckPerms 和 Chunky。兼容性指真实行为通过测试，包括跨节点一致性和恢复，而不只是插件成功启动。

当前 go-libp2p 连接与基准原型参见[传输 PoC 指南](docs/development/transport-poc.zh-CN.md)。声明式角色分配与 generation fencing 参见[角色协调指南](docs/development/role-reconciliation.zh-CN.md)。备份与计划 leader 交接参见[Coordinator 迁移指南](docs/development/coordinator-migration.zh-CN.md)。Region 的 epoch fencing、检查点与恢复参见[Region 所有权指南](docs/development/region-ownership.zh-CN.md)，P2P 快照和有序更新参见[Region 同步指南](docs/development/region-sync.zh-CN.md)。Relay、NAT 穿透、JVM 集成和单节点 tick 控制原型分别参见[Relay 指南](docs/development/relay-poc.zh-CN.md)、[Java 桥接指南](docs/development/java-bridge.zh-CN.md)和 [Region 控制指南](docs/development/region-control.zh-CN.md)。

## 安全与运维

不要提交凭据、节点授权文件、生产部署配置、玩家数据或世界备份。公开示例只使用虚构的节点 ID 和地址。

评估 Loom 时必须使用现有世界的副本，并保留独立备份。

## 许可证

Loom 使用 [GNU General Public License v3.0](LICENSE)。ShreddedPaper fork 继续保持 GPLv3，第三方组件保留原始许可证和声明。

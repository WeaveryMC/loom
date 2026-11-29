# Loom Roadmap

[English](roadmap.md) | **简体中文**

Milestone 是能力验收门，不是日期承诺，每个阶段都需要可观察的测试证据。

## M0——调研与环境基线

- 比较现有分布式 Minecraft 实现。
- 阅读 ShreddedPaper 和 MultiPaper 实现。
- 测量候选节点和网络路径。
- 记录初始架构、可用性配置和许可证。

## M1——节点与传输概念验证

- 通过 node agent 协调可配置角色。
- 使用 generation fencing 迁移 coordinator 和 worker 角色。
- 对比 go-libp2p 与 iroh 的直连和中继回退。
- 测量 RTT、抖动、丢包、重连和路径选择。
- 节点身份不依赖变化的 IP 地址。

## M2——最小分布式 Region

- 运行两个 worker，每个 Region 只有一个权威 owner。
- 在 tick 边界迁移所有权。
- 使用租约和 epoch 拒绝旧写者。
- 从 peer 拉取只读区块快照并订阅更新。
- 从检查点和有序更新恢复 worker。

## M3——可玩的多 Region 集群

- 同步玩家、实体、计划刻、方块实体和跨 Region 交互。
- 处理红石、活塞、漏斗、维度和传送门。
- 为受影响玩家提供 limbo 或重连恢复。
- 测试 CoreProtect 的事件去重和回滚行为。

## M4——性能与插件兼容

- 测试 EssentialsX、LuckPerms、CoreProtect 和 Chunky 行为。
- 增加所有权感知的预生成和代表性插件适配。
- 对比单机与多机 TPS/MSPT、网络流量和恢复时间。
- 测试 WorldGuard、WorldEdit、ProtocolLib、PlaceholderAPI、Vault 和 spark。
- 使用一次性副本和独立备份验证现有世界。

## M5——部署增强

- 支持可选的三 voter coordinator 配置和复制存储策略。
- 评估更温暖的 standby 和更低中断的恢复。
- 26.3 稳定后增加 1.21.8 服务端集成分支。
- 增加 ViaVersion、ViaBackwards、TAB、BlueMap/dynmap、FAWE 和反作弊集成等可选兼容测试。

## 初始验收不变量

- 同一 Region、同一 epoch 不能存在两个被接受的写者。
- 所有权变化后不能接受旧写者的更新。
- 迁移或恢复不能复制玩家物品。
- world-store 不能依赖 worker 的只读缓存作为权威副本。
- 不对集中依赖热点宣称线性扩容。

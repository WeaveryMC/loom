# Loom 架构概览

[English](overview.md) | **简体中文**

## 组件模型

```mermaid
flowchart LR
    Players --> Ingress
    Ingress --> Workers
    Bootstrap --> Transport
    Transport <--> Workers
    Coordinator --> Agents
    Agents --> Workers
    Workers <--> WorldStore
    Workers <--> Cache
```

Loom 将公网入口、协调、持久化存储、计算、恢复、节点发现和传输分离。一个节点可以承担多个角色，角色分配带版本，不永久绑定某台机器。

## 角色

- **Bootstrap / relay：** 节点发现、NAT 穿透协调和中继回退。
- **Coordinator：** 成员、角色分配、租约、epoch 和 Region 调度。
- **World-store：** 权威检查点、有序更新和玩家数据。
- **Worker：** 对分配的 Region 执行权威 tick。
- **Standby capacity：** 逻辑备用容量，可以与活跃 worker 共享机器。
- **Ingress：** 玩家连接、limbo 兜底和后端切换。
- **Observer：** 指标与诊断，不拥有世界状态权限。

## Region 一致性

每个 Region 只有一个由租约和递增 epoch 标识的权威 owner。正常 tick 在本地执行。更新携带 Region、epoch 和 sequence 元数据，存储和入口拒绝旧 epoch。所有权迁移使用 tick 边界；恢复时先加载检查点并重放持久化的有序更新，再激活。

交互密集的相邻 Region 应尽量放在同一节点。Loom 不对每个 tick 或方块变化执行同步中心加锁。

## 区块缓存

Worker 从 owner 拉取只读全量区块快照，并订阅有序更新。缓存项关联 Region epoch、区块版本、sequence 和校验和。缺少序号时必须重新拉取快照。所有权变化后，旧 epoch 数据不能用于权威逻辑。

缓存可以随时丢弃，不是持久化备份，world-store 仍是恢复来源。

## 可用性配置

### 单主配置

- 一个 coordinator 和一个权威 world-store。
- 元数据和世界备份。
- 共享 warm standby 容量。
- 部署方可选择接受单公网入口作为单点。

### 多副本配置

- 三个 coordinator voter，通过多数派进行故障转移。
- 明确的 world-store 复制和恢复策略。
- 独立设计公网入口和 relay 的高可用。

只有两个节点时，无法安全地实现无脑裂的 coordinator 自动故障转移。仅复制 coordinator 并不能让入口或世界数据自动实现高可用。

## 传输与身份

稳定的加密节点身份独立于 IP 地址和发现名称。传输抽象支持加密流、NAT 穿透、中继回退、路径指标、背压和重连恢复。首个候选是 go-libp2p，并以 iroh 对比困难 NAT 场景。

## 仓库边界

`WeaveryMC/loom` 包含版本无关基础设施，`WeaveryMC/ShreddedPaper` 包含版本相关 Minecraft 集成并保持 GPLv3。当前目标是 Minecraft Java 26.3，未来使用独立的 1.21.8 集成分支。

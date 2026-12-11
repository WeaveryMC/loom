# Region checkpoint 实验

[English](region-checkpoint.md) | **简体中文**

ShreddedPaper 在 `m2/region-checkpoint` 分支包含一个默认关闭、隔离运行的 Minecraft 26.3 Region checkpoint/restore 实验；集成后的双 JVM 工作位于 `m2/jvm-checkpoint-handoff`。该实验与 PR #18 的共享 Region 租约权威相互独立，也与 Fabric Loom Gradle 插件无关。

## 范围

- 在 Region 锁内捕获完整已加载 Region 的 `SerializableChunkData`、实体切片和 POI NBT。
- 持久化带版本、大小上限和 SHA-256 校验的 checkpoint 文件，读回时验证世界、Region、epoch 和坐标。
- 通过 Moonrise 的三阶段卸载、`scheduleSave`、flush 和真实区块重载生命周期恢复，不直接替换活对象或 `.mca` 文件。
- 为每个 Moonrise 排队写入附带 epoch，并在真正的 `finishWrite` 边界检查。epoch 推进后丢弃旧写入；跨 JVM 路径中的非陈旧写入需要通过共享权威授权，授权被拒绝时写入失败。
- 显式 probe 在捕获后修改箱子/方块实体、命名实体和 POI，再检查恢复后的 NBT 与业务状态，同时在提交边界注入旧 epoch 写入。

probe 仅允许控制台执行，要求没有在线玩家，并使用自己的加载票据。`loom.checkpoint-probe-enabled` 独立于 `loom.enabled`，不会启用 tick 租约，也不需要 sidecar。`loom.enabled` 默认仍关闭。

## 运行

在干净 runner 构建 fork 的 paperclip 后执行：

```sh
scripts/test-checkpoint-probe.sh /path/to/shreddedpaper-paperclip.jar /path/to/java
```

脚本创建并清理一次性服务端目录，使用有界等待。控制台等价命令为：

```text
loom-checkpoint-probe restore 100 100
```

同一 fork 中的双 JVM harness 为 `scripts/test-migration-probe.sh <paperclip> <loom-repo> [java]`；`--corrupt-checkpoint` 选择负路径。它创建一次性世界、loopback sidecar 和共享 coordinator，不会修改已有世界或主机网络配置。

## 限制与证据

隔离的 `loom-checkpoint-probe` 是本地控制面/数据生命周期实验，本身不是跨 JVM 交接。它不会迁移玩家或插件状态，不提供共享 world-store 的线性化，也不提供自动故障转移。由于正常 tick 会改变 `LastUpdate` 和 `InhabitedTime`，区块比较有意排除这两个时间字段。Light 缓存（Starlight 光照数组/状态和仅包含光照的 section）会被规范化，因为相邻区块和加载顺序可能重新计算它们；`Heightmaps`、方块状态、biomes、结构和其他非光照字段仍严格比较。动态方块实体配置通过受控箱子 fixture 检查，而不是对整个 Region 做逐字节比较；实体验证检查类型/UUID 身份集合，命名实体 fixture 检查其详细状态。

ShreddedPaper 继承的注册表初始化失败仍会在 CI 中保留，并由 fork Issue #2 单独跟踪。打包成功或 probe 成功都不代表继承测试套件通过。

## 有序双 JVM 交接

Loom 在该实验之外增加了计划内双 JVM 路径：独立不可变 checkpoint 存储、经过认证的目标拉取（`/loom/checkpoint/0.2.0`），以及作为源完成门禁的 checksum 绑定目标恢复 receipt。Loom sidecar 把 checkpoint payload 视为不透明字节；Minecraft payload 格式由 JVM 侧实现验证。参见 [Region 控制](region-control.zh-CN.md) 和 [ADR 0008](../adr/0008-ordered-checkpoint-handoff.zh-CN.md)。

该顺序先停止源端，在源 epoch `E` 捕获，传输到目标，并且只有在目标恢复并确认后才在 `E + 1` 完成所有权交接。它不是持续复制或自动故障转移。Moonrise 提交 fencing 已在 ShreddedPaper 中实现：陈旧的排队写入在 `finishWrite` 被丢弃，非陈旧写入必须通过共享权威授权，否则失败。loopback harness 已执行目标恢复并得到 `COMMITTED` 和磁盘 marker、退役源和源侧陈旧 probe，以及 coordinator 停止后的 `AUTHORIZATION_FAILED`（`authorization_lease_expired=false`）。

该 Region-only 阶段不迁移 level metadata，因此两个一次性世界必须使用同一固定 seed；最终运行使用 `848269240`。结构 NBT 仍严格比较。公网/NAT 传输、生产运行、持续 WAL、玩家/插件迁移、自动故障转移、零 RPO/RTO 和拜占庭证明不在本证据范围内。

## 证据（2026-12-09/10）

### 历史单 JVM checkpoint probe

干净 runner [48215958605](https://github.com/WeaveryMC/ShreddedPaper/actions/runs/48215958605) 完成 Apply Patches、Java 编译和 paperclip 打包；继承测试报告 113 个测试中 107 个已知的注册表初始化失败。两次独立一次性世界 probe 均报告 `chunks=64 epoch=2 fixture=verified staleWritesDiscarded=1`，覆盖箱子/方块内容、命名实体、POI、稳定区块数据、实体身份集合，以及 Moonrise 提交边界的旧 epoch 写入拒绝。这些是单 JVM 结果；该 paperclip 运行覆盖本实验分支，没有执行 Loom 交接。它们作为历史证据保留，不构成跨 JVM 声明。

### 双 JVM loopback 交接

ShreddedPaper [48399501593](https://github.com/WeaveryMC/ShreddedPaper/actions/runs/48399501593)（提交 `f55dcb8`）的 Apply Patches、Build 和 Upload Paperclip jar 成功。工作流整体结果和 Test 步骤失败：继承测试套件报告 114 个测试完成、107 个失败，原因是已知的未绑定 `minecraft:max_health` 注册表初始化。`loom-control` 测试已运行，但这不是继承测试套件通过。

使用该 paperclip 和 Loom `21617f2`，多次独立正常双 JVM loopback 运行成功；最终运行的两个一次性世界使用同一固定 seed `848269240`（本 Region-only 阶段不迁移 level metadata；结构 NBT 仍严格比较）。运行结果包括 64 个 chunk、`fixture_verified=true`、`commit_outcome=COMMITTED`、`commit_marker_present=true`；源完成报告 owner `node-b`、epoch 2；退役源的 `LOOM_MIGRATION_STALE_PROBE` 报告 `STALE_DISCARDED`，且 `marker_absent=true`；coordinator 停止后 `LOOM_MIGRATION_COMMIT_PROBE` 报告 `AUTHORIZATION_FAILED`、`marker_absent=true`，且 `authorization_lease_expired=false`。

损坏运行在 prepare 后破坏源 payload，产生 checksum 不匹配和 `DATA_LOSS`。目标未恢复；源完成因目标 receipt 缺失而失败；旧 epoch RPC 以 stale 失败；真实源陈旧 probe 报告 `STALE_DISCARDED`，且 `marker_absent=true`。没有报告恢复、完成或写入成功。

更早的尝试暴露了缺陷，并在这些运行前修复；更早或中间运行不算通过证据。未声明：公网/NAT 传输证明、生产就绪、持续 WAL 复制、玩家/插件迁移、自动故障转移、零 RPO/RTO 和拜占庭证明。

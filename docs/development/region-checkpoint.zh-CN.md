# Region checkpoint 实验

[English](region-checkpoint.md) | **简体中文**

ShreddedPaper 的 `m2/region-checkpoint` 分支包含一个默认关闭、隔离运行的 Minecraft 26.3 Region checkpoint/restore 实验。它与 PR #18 的共享 Region 租约权威相互独立，也与 Fabric Loom Gradle 插件无关。

## 范围

- 在 Region 锁内捕获完整已加载 Region 的 `SerializableChunkData`、实体切片和 POI NBT。
- 持久化带版本、大小上限和 SHA-256 校验的 checkpoint 文件，读回时验证世界、Region、epoch 和坐标。
- 通过 Moonrise 的三阶段卸载、`scheduleSave`、flush 和真实区块重载生命周期恢复，不直接替换活对象或 `.mca` 文件。
- 为每个 Moonrise 排队写入附带 epoch，并在真正的 `finishWrite` 边界检查。epoch 推进后丢弃旧写入。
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

## 限制与证据

该 probe 是本地控制面/数据生命周期实验，本身不是跨 JVM 交接。它不会迁移玩家或插件状态，不提供共享 world-store 的线性化，也不提供自动故障转移。由于正常 tick 会改变 `LastUpdate` 和 `InhabitedTime`，区块比较有意排除这两个时间字段。动态方块实体配置通过受控箱子 fixture 检查，而不是对整个 Region 做逐字节比较；实体验证检查类型/UUID 身份集合，命名实体 fixture 检查其详细状态。

ShreddedPaper 继承的注册表初始化失败仍会在 CI 中保留，并由 fork Issue #2 单独跟踪。打包成功或 probe 成功都不代表继承测试套件通过。

## 有序双 JVM 交接

Loom 在该实验之外增加了计划内双 JVM 路径：独立不可变 checkpoint 存储、经过认证的目标拉取（`/loom/checkpoint/0.2.0`），以及作为源完成门禁的 checksum 绑定目标恢复 receipt。Loom sidecar 把 checkpoint payload 视为不透明字节；Minecraft payload 格式由 JVM 侧实现验证。参见 [Region 控制](region-control.zh-CN.md) 和 [ADR 0008](../adr/0008-ordered-checkpoint-handoff.zh-CN.md)。

该顺序先停止源端，在源 epoch `E` 捕获，传输到目标，并且只有在目标恢复并确认后才在 `E + 1` 完成所有权交接。它不是持续复制或自动故障转移。Moonrise 提交 fencing 正在 ShreddedPaper 中完成；目标行为是丢弃陈旧的排队写入，并在 `finishWrite` 边界对非陈旧写入执行共享权威授权，授权失败则写入失败。真实双 JVM 运行测试和该授权路径仍是验证门禁。

## 证据（2026-12-09）

干净 runner [48215958605](https://github.com/WeaveryMC/ShreddedPaper/actions/runs/48215958605) 完成 Apply Patches、Java 编译和 paperclip 打包；继承测试报告 113 个测试中 107 个已知的注册表初始化失败。两次独立一次性世界 probe 均报告 `chunks=64 epoch=2 fixture=verified staleWritesDiscarded=1`，覆盖箱子/方块内容、命名实体、POI、稳定区块数据、实体身份集合，以及 Moonrise 提交边界的旧 epoch 写入拒绝。这些是单 JVM 结果；paperclip 运行覆盖该实验分支，不是集成后的 Loom 交接。Loom 的独立双 JVM 协议尚未在该服务端集成上运行。probe 覆盖旧写入丢弃，不覆盖非陈旧授权失败路径或跨 JVM 恢复。

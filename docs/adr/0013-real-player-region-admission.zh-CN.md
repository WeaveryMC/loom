# ADR 0013：只允许真实玩家进入已就绪的 Region

[English](0013-real-player-region-admission.md) | **简体中文**

- 状态：Accepted
- 日期：2026-12-13

## 背景

ADR 0009 保护普通 Region tick 和 Moonrise 提交，但最初的验收脚本没有创建玩家。玩家加入、退出、重生、传送和实体调度任务同样经过 Region 调度。如果所在 Region 未被分配或失去租约，静默跳过 tick 可能让已连接玩家冻结，甚至让断线任务本身永远无法执行。初始区块加载和首次世界保存也可能早于第一次按需 tick 准入。

下一切片是：两个 JVM 在不相交的 Region 足迹上运行，每个节点接入一名真实网络玩家。它仍不提供玩家迁移、共享玩家数据存储、在线 Region 恢复、跨 Region 实体一致性或自动 failover。

## 决策

### 就绪和加入前完成准入

启用普通 Loom tick guard 时，初始 Region 准入在初始维度加载后执行，并先于 POSTWORLD 插件、玩家连接、首次世界保存和就绪公告。每个初始维度只在实际出生点中心属于本节点 ownership allowlist 时执行预准入；非受限配置准入所有初始出生点中心。其他配置中心仍按需获取，不会仅因后续探针或玩家可能使用就被提前占有。准入复用现有原子 3×3 租约和 fence 路径，失败时服务端不得进入就绪状态。

玩家加入时先解析实际出生 Region，在调度 `placeNewPlayer` 前通过现有有界获取路径等待完整足迹。目标未分配或获取失败时，必须明确断开正在加入的连接，不能把配置阶段任务排进一个无法 tick 的 Region 后静默等待。

### 有玩家的 Region 故障时停止节点

空 Region 保留 ADR 0009 的逐 Region 故障隔离。如果包含玩家的 Region 未分配或失去 tick 准入，节点不得表面上继续运行、实际上冻结玩家和退出任务。它记录所有权失败、标记异常退出，并请求主线程有序停服。现有关闭路径随后移除玩家并执行最终保存，共享 fence 始终保持失败关闭。

这是有意选择的 fail-stop 边界，不是透明迁移。只有未来的玩家迁移协议为玩家数据、位置、物品栏、载具和插件可见状态建立有序 ownership 与恢复契约后，才能替换该行为。

### 普通保存与证据

本切片使用普通 Region tick 和普通 `save-all flush`，不启用无玩家的 tick、checkpoint、migration 或 WorldStore 探针。玩家统计和玩家 NBT 仍是本地文件，不属于 Region checkpoint 或 Moonrise commit fence 的范围。Region 区块写入继续经过现有固定 epoch 的 Moonrise fence。

验收必须使用独立 TCP 客户端，完成真实 handshake/login/configuration/play 交换，并发送真实移动和物品使用数据包。服务端模拟玩家、直接注入 `PlayerList` 以及控制台产生的世界修改都不能替代。脚本必须在普通保存后检查两名玩家的 tick 统计、玩家 NBT 和 Anvil 中精确的放置方块，不能把日志文本当作落盘证据。

## 影响

- 有效节点只有在所需 Region 足迹完成租约和 fence 准入后才能接受玩家。无效分配会在开放连接前失败，或明确拒绝加入。
- 有玩家的 Region 失去准入会停止节点，而不是用冻结玩家维持虚假的可用性；空 Region 故障仍按 Region 隔离。
- 玩家数据可在同一节点本地保存并重启验证，但本切片不在节点间传输或保持一致。
- 真实玩家验收证明同一固定种子的两个不相交可写分区。独立世界目录仍不等于已复制的共享 world-store。

## 替代方案

- 把现有无玩家 tick 探针当作玩法证据：拒绝，因为它没有覆盖登录、玩家 tick、物品使用、退出调度或玩家数据保存。
- 通过 embedded channel 注入 `ServerPlayer`：不满足本次验收目标，因为它绕过真实网络协议和客户端生命周期。
- 静默跳过未拥有的有玩家 Region，或允许本地 epoch-0 写入：拒绝；前者会卡住生命周期任务，后者可能产生本地分叉。
- 将本切片与在线 checkpoint 恢复或 WorldStore 自动保存合并：拒绝，因为这些探针明确要求无玩家，并使用另一套隔离的 fencing 生命周期。

## 验证

以下验证于 2026-12-14 通过：

- Loom [#26](https://github.com/WeaveryMC/loom/pull/26) 修复 tick gate 同步完成时的 pending 重试，并以 `aa4a9aff8c1339ccb3111d02a1fbf909868abe5a` 合并。Loom [#28](https://github.com/WeaveryMC/loom/pull/28) 增大仅用于集成 preflight 的租约窗口，并以 `dcbbd10cd3b61a0687a8e6f03da6d10a791dd668` 合并；[#29](https://github.com/WeaveryMC/loom/pull/29) 只增大该探针的单次 RPC 截止时间，并以 `1bfe79d77ab6717fb6a4fc3236161b016be44f39` 合并。Go race 全套测试、vet、默认分支 CI 和 23 项 region-client 测试通过。ShreddedPaper 聚焦 Loom 套件通过 102 项测试，完整回归通过 10,394 个服务端测试（22 个跳过），零失败、零错误。35 项验收工具回归通过，覆盖严格 quit 证据和 launcher 退出后的进程组清理。
- 既有双 JVM tick runner 再次通过 24 组重叠受保护 tick、续租、冲突拒绝和 sidecar/coordinator 故障失败关闭检查。完整启动恢复 runner 也通过两次恢复、只读复用、分叉/部分目标拒绝和损坏 journal 失败关闭检查。
- 两个 sidecar 均通过带认证的 acquire/renew/release preflight。A、B 分别在 `Done (` 前完成 Overworld `100,100` 与 `104,100` 的 epoch-1 准入。两个独立 TCP 客户端完成真实 login/configuration/PLAY 和物品使用，放置金块，在普通 `save-all flush` 期间保持在线，并正常断开。
- 只读审计在线和正常停服后均通过。A 的 play_time 为 107/370，B 为 149/402。玩家 NBT 位置/物品栏与精确落盘的金块一致。没有授权失败、stale discard、closed/unfenced write、off-main 错误、tick 探针或 WorldStore 探针/自动保存；全部一次性进程和目录均已清理。
- 另一项单 JVM 验收让一名真实 TCP 玩家从 `100,100` 跨到 `101,100`。直接观察得到 `fromCount=0`、`toCount=1`，两个 Region 都是 `node-a` 的 epoch-1 LEADER，玩家 NBT Pos 属于 `101,100`，chunk `808,800` 精确为金块。主动断开后恰好一条 quit 记录匹配玩家 UUID 与目标 Region，并证明源、目标 Region 均无该玩家。play_time 从在线 107 增长到正常停服后的 1470，没有位置纠正、反向或重复 membership、transfer、ownership 失败或其他禁止的 tick/存储状态。
- 两项最终玩法验收在同一主机上顺序运行，未放宽正式租约或 RPC 截止时间。验收 paperclip SHA-256：`6aa6aed44b57c0d6284805376a8829baaccae8ddfd2b735abf13c5d80ca877a2`。匹配的原版 jar SHA-256：`d052f14d7a173734fba553711e5b570162e2f2a313267ee31a21b975a679be64`。该证据仅覆盖受限真实玩家和同一 JVM 相邻跨界切片，不证明玩家迁移、已复制的共享 world-store、跨 Region 一致性、生产性能、公网能力或自动 failover。

# ADR 0008：通过不可变 checkpoint 和恢复回执实现有序双 JVM Region 交接

[English](0008-ordered-checkpoint-handoff.md) | **简体中文**

- 状态：Accepted
- 日期：2026-12-09

## 背景

共享 Region 权威可以 fence 所有权并持久化交接计划，但它只处理元数据。目标即使获得 leader 租约，仍没有 Minecraft Region 状态，租约不是数据就绪证明。首个计划交接需要一条独立于租约元数据的数据路径：它不能让中心权威变成世界数据存储或 quorum，并且必须在目标恢复精确 checkpoint 之前保持 fail-closed。源必须先停止。本阶段不包括持续 WAL 复制、玩家/插件迁移和自动故障转移。

## 决策

在源 epoch `E` 捕获不可变 Region checkpoint，然后按计划、停止源端的顺序在 `E + 1` 完成所有权交接：

1. 源在 Region 写锁内以 `E` 捕获并排空 Moonrise，随后 `PrepareTransfer` fence 源，并持久化包含目标、Region 和 `E + 1` 的计划。
2. 准备完成后，源 JVM 通过自己的 sidecar 把绑定 source、target、Region 和 `E = plan epoch - 1` 的 checkpoint 导出到独立于共享权威和 Region 存储的本地存储。每个 checkpoint 获得随机 ID、版本化元数据、256 MiB payload 上限，以及覆盖 payload 的 SHA-256 checksum。
3. 目标加入计划，然后通过经过认证的 `/loom/checkpoint/0.2.0` libp2p stream 从源 sidecar 拉取 checkpoint。源地址必须匹配计划源在白名单中的 Peer ID。目标在持久化本地副本前验证元数据、大小和 checksum。
4. `drain_until` 到达后，`ActivateTransfer` 向目标发放计划 epoch。目标 JVM 恢复并提交 payload，然后携带 checksum 调用 `ConfirmRestored`。目标持久化独立 receipt；首次确认验证本地 payload，后续确认直接返回已持久化的 receipt，不重新读取 payload。
5. 源 JVM 携带 checkpoint ID 调用 `CompleteTransfer`。仅当源本地持久化的 receipt 与 checkpoint ID、计划的 source/target/Region 以及 `epoch = plan epoch - 1` 全部匹配时，源 `RegionProxy` 才转发它。receipt 缺失或不匹配时 fail-closed。

checkpoint 存储使用独占目录锁和原子不覆盖发布（临时文件、硬链接、目录同步）。元数据和 payload 不可变，receipt 单独存放。使用本地目录，不要使用网络共享。这是本地单写者机制，不是分布式共识或复制。

共享权威仍然只处理元数据：不保存 checkpoint 字节，不需要数据 quorum，也不能证明远程 JVM 已恢复数据。source 和 target 必须在完成前一直保留在 `--allow-worker` 中，源代理和 coordinator 都会重新检查 target 成员资格。同一次交接的所有 sidecar 必须使用 `/loom/checkpoint/0.2.0`。源丢失 receipt 时，完成操作保持 fail-closed；重复的目标确认是幂等的，但不会重建丢失的源侧 receipt。

Moonrise 提交 fencing 已在兄弟仓库 ShreddedPaper 中实现。在 `finishWrite` 边界，陈旧的排队写入会被丢弃，非陈旧写入需要通过共享权威授权；授权被拒绝时写入失败。默认关闭的一次性迁移 probe 会执行该路径，包括退役源的 `STALE_DISCARDED` 以及 coordinator 停止后的 `AUTHORIZATION_FAILED`。它是本阶段的集成路径，不是覆盖所有 Minecraft 异步存储 I/O 的通用 fence。

运维参数和 JVM 调用顺序见 [Region 控制指南](../development/region-control.zh-CN.md)。

## 影响

- checkpoint 字节只在白名单 sidecar 之间传输，元数据权威不会成为世界数据存储或可用性瓶颈。
- 完成顺序在目标给出 checksum 绑定的恢复 receipt 之后。仅激活不能完成交接，receipt 不能复用于不同 payload 字节或其他计划。
- 源在 Region 捕获、传输和恢复期间暂停。停机时间随 Region 大小增长；不提供零 RPO/RTO、自动故障转移或持续复制。
- 不可变 checkpoint 从不覆盖，保留和垃圾回收属于运维工作。源侧 checkpoint 存储或源侧 receipt 丢失会使交接 fail-closed；本地目录锁不提供任一侧的高可用。
- receipt 是白名单目标做出的经过认证的断言，不是 Minecraft 已正确执行恢复和提交的拜占庭证明。信任仍限于白名单。
- 该协议本身不会让任意目标进入可 tick 状态。一次性 loopback probe 只在测试条件下验证了一个已停止的 Region；该 Region 之外的行为、公网/NAT 运行和生产负载仍未验证。

## 替代方案

- 把 checkpoint 字节存入共享权威：否决；会扩大信任和可用性域，把元数据协调变成数据存储。
- 源向目标推送字节：本阶段否决；目标拉取把写入权留在目标侧，并让目标在出 receipt 前完成验证和持久化。
- 在目标激活或仅有 checkpoint ID 时完成：否决；控制面激活不是数据就绪证明。
- 把 checkpoint 存储做成复制或 quorum 存储：超出范围；需要独立的可用性设计，且本身不能 fence Minecraft 写入。

## 验证

已通过的本地和 loopback 门禁（2026-12-09/10）：

- 完整 Go race 测试、`go vet` 和构建；Java region-client 测试。
- 经过认证的 libp2p checkpoint 传输，包括超过 4 MiB 的回归 payload；三进程 coordinator 加两个 sidecar 测试，其中目标 receipt 之前完成会失败、receipt 之后完成会成功。
- ShreddedPaper CI 运行 [48399501593](https://github.com/WeaveryMC/ShreddedPaper/actions/runs/48399501593)（提交 `f55dcb8`）：Apply Patches、Build 和 Upload Paperclip jar 成功。工作流和 Test 步骤仍失败：继承测试套件报告 114 个测试、107 个失败，原因是已知的未绑定 `minecraft:max_health` 注册表初始化；`loom-control` 测试已运行，但这不是继承测试套件通过。
- 使用该 paperclip 和 Loom `21617f2` 的多次独立正常双 JVM loopback 运行成功。由于本 Region-only 阶段不迁移 level metadata，两个一次性世界必须使用同一固定 seed；最终运行使用 `848269240`，结构 NBT 仍严格比较。运行结果包括 64 个 chunk、`fixture_verified=true`、`commit_outcome=COMMITTED`、`commit_marker_present=true`；源完成报告 owner `node-b`、epoch 2；退役源的 `LOOM_MIGRATION_STALE_PROBE` 报告 `STALE_DISCARDED`，且 `marker_absent=true`；coordinator 停止后，`LOOM_MIGRATION_COMMIT_PROBE` 报告 `AUTHORIZATION_FAILED`、`marker_absent=true`，且 `authorization_lease_expired=false`。
- 一次 payload checksum 不匹配的损坏运行产生 `DATA_LOSS`。目标未恢复；源完成因目标 receipt 缺失而失败；旧 epoch RPC 以 stale 失败；真实源陈旧 probe 报告 `STALE_DISCARDED`，且 `marker_absent=true`；没有报告恢复、完成或写入成功。
- 更早的尝试暴露了缺陷，并在这些运行前修复；更早或中间运行不算通过证据。

仍未验证且不在上述证据内：公网/NAT 传输行为、生产就绪、持续 WAL 或 world-store 复制、玩家和插件迁移、自动故障转移、零 RPO/RTO，以及拜占庭证明。较早的单 JVM checkpoint probe 证据仍作为历史证据保留，不构成跨 JVM 证明。

# ADR 0009：使用原子租约和 epoch 保护普通在线 Region tick

[English](0009-online-region-tick-fencing.md) | **简体中文**

- 状态：Accepted
- 日期：2026-12-10

## 背景

ADR 0008 提供了可重复、停止源端的 checkpoint 交接，但它不能保证普通 Region tick 的安全。一次 tick 会接触 3×3 Region 锁范围，逐个独立获取租约可能留下残缺授权、互相等待，或让节点在授权不完整时继续 tick。只检查租约而没有 Moonrise 提交 fence，也无法阻止排队写入；节点失去 sidecar 或 coordinator 后，绝不能回退为纯本地 tick 或本地存储提交。

本切片刻意只验证一个窄目标：两个 JVM 可以并发 tick 不重叠的 Region 范围。它不是共享 world-store、持续 WAL、跨 Region 实体协议、玩家/插件迁移、自动故障转移，也不声称所有负载都能扩展。

## 决策

### 原子 ownership 与失败隔离

按确定顺序获取 tick 所需的完整 3×3 范围，并且只在全部获取成功后一次性发布授权。失败的请求不会在本地留下可续租的残缺范围。另一个获取请求失败时，不会因此撤销重叠范围内仍然有效的既有授权。

可选的 `loom.owned-regions` 白名单限制节点在所有维度中可以 tick 的 Region center。ownership/获取失败只隔离到受影响的 Region，不再直接崩溃全局 chunk system；非预期 tick-body 异常仍保留原有 crash 语义。配置启用了 Loom 但 runtime 不存在时，必须失败，不能视为允许本地 tick。

### 带 generation 和来源的 atomic fence

每个 Region 使用公平的读写 fence。arm 在写 fence 内安装 Region 级 authorizer 并激活对应 epoch。每次 close 都递增 close generation；runtime arm 携带等待前观察到的 generation，并在写 fence 内重新校验确切租约，因此旧 arm 不能重新打开已关闭的 Region。

authorizer 注册记录它属于共享权威还是显式独立 probe，以及安装它的 runtime/control owner。普通 tick 只信任当前 runtime 自己安装的共享 authorizer；本地 probe 或旧 migration client 不能满足 tick admission。正 epoch 提交缺少 authorizer 时 fail-closed。

runtime 清理只关闭仍然属于它的确切 epoch 和 owner，使用原子条件 close，不破坏较新的或 foreign migration fence。先关闭 fence，再按 epoch 撤销对应本地租约。真实 Moonrise 提交在授权、`finishWrite`、可选 Paper flush 以及结果记录期间一直持有 Region 读 fence，消除“授权后再写”之间的竞争窗口。

### 每次 tick 固定 admission epoch

tick body 开始前，runtime 校验所有锁定 Region 的有效租约、本地 epoch、关闭状态和 authorizer owner，再把这些确切 epoch 固定到线程本地 scope。即使其他流程在 tick 中途推进本地 fence，该 tick 创建的 Moonrise 写入仍携带 admission 时的 epoch。写出同一世界的 admission 范围时，进入正常提交失败路径并报告 `AUTHORIZATION_FAILED`，不会从 `scheduleSave` 直接抛异常，也不会被误当成 stale discard。跨维度保存使用目标维度自己的 fence 状态，不套用当前 tick 的 scope。报告 tick 成功前再次校验 ownership。track/flush 工作在异步 lease/tick future 后切回共享 ShreddedPaper tick executor，不能继承任意 IO 线程；在持有 Region 锁时也不能让 `managedBlock` 直接运行于 `level.levelThread`，避免 executor/lock 循环等待。

区块加载通过 ShreddedPaper Level executor 启动，因为 Moonrise 异步加载 API 要求 Level 主线程。先完成 admission 再加载；只有真正开始加载后才释放 ticket。未分配 Region 不应被迫执行一次 tick，才能清理一个从未持有 ticket 的 probe。

关闭服务端时，先停止新的 tick/probe admission 和 tick executor，但在最终保存和 `MoonriseRegionFileIO.flush` 期间继续保留续租与 authorizer。只有全部 RegionFile I/O 完成后才关闭 Loom client 和 fence。shutdown 不是授权旁路。

## 影响

- 不同 JVM 可以同时执行不重叠 Region 的真实 tick，每个 Region 在权威中只有一个 owner，存储边界能够区分 stale 与非 stale 结果。
- ownership 丢失时，关闭 fence 可能需要等待正在执行的提交 RPC。公平 fence 防止读侧饥饿，RPC deadline 限定等待，但本切片不承诺多 Region 故障下的世界 tick 延迟或生产 watchdog 行为。
- 固定 epoch 防止旧 tick 在中途采用新 epoch，但不能让跨 Region 实体、玩家、插件、level metadata 或独立世界文件自动一致；这些需要后续协议和显式迁移。
- coordinator 或 sidecar 故障会拒绝新获取和续租，已有授权到期，存储授权失败且没有本地回退。这不提供 quorum、自动故障转移、零 RPO 或零 RTO。
- 测试专用跨进程屏障证明 post-admission tick 时间区间确实重叠。它只是同步证据，不是吞吐量基准，也不代表生产环境中的自然并发性能。

## 替代方案

- 逐 Region 独立获取并续租残缺范围：否决，因为 tick 必须拥有全有或全无的完整范围。
- 把任意已注册 authorizer 都视为有效：否决，因为独立 probe 和已关闭的 migration client 具有不同信任与生命周期。
- shutdown 时清空 authorizer 并允许当前 epoch 本地写：否决，这是静默的授权降级。
- 在租约/锁 admission 前记录时间戳并声称并发 tick：否决。probe 开始/结束记录必须覆盖真实受保护 body，并用确定性的双 JVM rendezvous 保证可重复重叠。
- 对所有 tick 异常一律崩溃，或反过来全部吞掉：否决。预期 ownership 失败被隔离，非预期正确性异常仍必须可见。

## 验证

以下验证于 2026-12-10 通过：

- Loom `a3fc554` 的全量 Go race 测试、`go vet` 和全部命令构建通过；Region 客户端 20/20、Transport 客户端 3/3 通过。epoch/fence/ownership focused suite 连续 5 轮均为 32/32。
- ShreddedPaper CI 运行 [48572305237](https://github.com/WeaveryMC/ShreddedPaper/actions/runs/48572305237)（提交 `80f3cd9`）完成 Apply Patches、Build 和 paperclip 上传。继承测试为 147 个测试、107 个已知注册表初始化失败；没有 Loom focused 测试失败，但继承套件不能视为通过。
- 一次性双 JVM runner 使用该 paperclip（SHA-256 `a78da4942094ba89559e41908f11e9668052f7a0f48f472b6e4bbe7c2f788898`），在 Region `100,100` 和 `104,100` 上匹配了 24 组 baseline started/completed tick，owner 分别为 `node-a` 和 `node-b`。双进程 post-admission 屏障确认受保护时间区间确实重叠。两个节点都在 epoch 1 续租：expiry 分别从 1796914726852 延长到 1796914735124、从 1796914726800 延长到 1796914734934。
- 对 B 所属 Region 的竞争请求在加载或 started 回调之前被拒绝；未分配 Region 被隔离且没有 chunk-system crash。B sidecar 故障、随后 coordinator 故障后，区块 832,800 和 800,800 的显式 queued-epoch Moonrise 写入均返回 `AUTHORIZATION_FAILED/REGION_CLOSED`，磁盘没有 marker，stale 计数未增加，也没有把自然租约到期误报为故障证据。
- 运行没有主线程调度错误，没有故意 outage 前的 epoch-0 closed 写入，最终 `cleanup status=0`；一次性进程和文件均已清理。这只证明有界的不重叠 Region 原型，不证明共享 world-store、生产并发、公网/NAT 或自动故障转移。
- `85a859b` paperclip 上的独立回归还通过了 A→B→A→B checkpoint 交接（epoch 2→3→4）和损坏 payload 拒绝，保持 ADR 0008 证据，而不是用 tick 检查替代交接检查。

# ADR 0016：在不削弱证据的前提下缩短多机开发回路

[English](0016-multimachine-development-loop.md) | **简体中文**

- 状态：Accepted
- 日期：2026-12-16

## 背景

正常玩家迁移与目标 JVM 恢复已经通过真实多机验收。每次小改动都重复完整构建、世界 setup、JVM 启动和真实客户端流程，代价过高。提速不能把控制面检查冒充迁移 PASS，不能把 probe 常量字段冒充拒绝 RPC 证据，也不能掩盖清理失败。

## 决策

### 分层开发回路

- `control-sidecars`：SSH、coordinator 和两侧 sidecar 已启动；没有世界 setup、Minecraft JVM 或真实客户端，`lease_probe.status=not_run`。
- `control-lease-probe`：每个节点完成一次真实高层 acquire/renew/release 探针。`attempts` 表示高层调用次数，不是单个 RPC 次数；`probe_reported_epoch` 只是报告值，不是 fencing 证明。
- `migration_acceptance`：正常真实玩家迁移，scope 为 `real-player-multimachine-migration`。
- `target_jvm_recovery`：已支持的 transfer 已发送后 B JVM 崩溃/重启路径，scope 为 `real-player-multimachine-target-jvm-recovery`。

控制面证据使用 `control-preflight` scope，绝不能进入完整迁移摘要分支。

### 固定复用产物

显式二进制目录只有在三个可执行文件都存在时才能替代 Go 构建。每个产物记录 SHA-256 和大小。缺失、不可执行、部分 pin、不匹配或产物变化都拒绝继续，绝不静默回退重建。

### 功能状态与清理分离

`status` 与 `cleanup` 独立。`cleanup` 只包含 `remote_roots_removed` 和 `process_groups_stopped`。远端不存在性已核实且本地临时目录退出后，两个字段都为 true 才能 PASS。删除结果未知是失败或可能泄漏，不是没有残留。打印 PASS 前先完成 JSON 编码；新运行开始前使旧摘要失效，失败重跑不能复用旧 PASS。

### 只渲染严格证据

证据渲染器接受 canonical summary JSON，或恰好包含一条 `LOOM_EVIDENCE_JSON` 的日志。它先校验 stage/scope、清理、产物、lease 观测和完整迁移身份，再创建输出。畸形数据、秘密字段/值、缺失控制面负向标志、源端快照变化、非法 stage/scope 组合和重复恢复记录均拒绝。单行文字 PASS 不足以作为证据。输出目录必须不存在，避免复用旧证据。

## 故障矩阵

- **产物 pin：** 在远端工作前校验失败，不触发回退构建。
- **SSH/控制面：** 身份或端口错误不得产生 lease/玩法声明；认证失败不盲目重试。
- **control-sidecars：** 无世界 setup、JVM、真实客户端或迁移；lease 为 `not_run`。
- **control-lease-probe：** 每节点一次真实高层 acquire/renew/release；不捏造重试次数、fencing 声明或拒绝观测。
- **transfer 发送前：** 普通 LOGIN 不得冒充已发送恢复；不自动接管源端。
- **持久 TRANSFER_SENT 后 B JVM 崩溃：** HOLD、源释放、B 重启、相同 prepare-target、普通 LOGIN、一次恢复记录、无重放且源文件不变。
- **JoinComplete 后普通重连：** 目标 ACTIVE，无需恢复，无第二条恢复记录，不重放旧快照。
- **证据失效：** 未知 stage/scope、缺清理、秘密、截断或旧输出目录均拒绝。

每种场景都要求按运行标记的精确 PGID 清理、核实所有已建远端目录不存在，并在本地临时文件删除后才允许 PASS。清理失败覆盖功能成功。进程清理不是玩家会话回滚：持久会话可能需要同身份重试或操作者处理。

发送后场景中，必须先出现 HOLD、A 源端释放和玩家离开，再仅杀死 B 的 Minecraft JVM。持久发送之前或 A 尚未释放玩家时的崩溃，不能套用该恢复链。`TRANSFER_SENT` 是持久布尔标记加源端屏障，不是新的权威状态；`ADMITTED` 是 JoinComplete 日志，不是独立状态。

`Connection.send` 后 `MarkTransferSent` 失败或响应丢失，以及 `JoinComplete` 失败或响应丢失，需要分别测试。持久化前响应丢失不得重复发送 transfer；持久化后响应丢失必须走同身份恢复，不能再次 transfer。JoinComplete 失败必须断开，不能静默回源。

## 验证与限制

实现包含 preflight、runner 和证据渲染的 mock/unit 测试及负例。这些测试只证明代码行为；真实控制面 preflight 仍是独立环境检查，不能由本地测试推断成功。

### 真实控制面证据

- runner 的 `control-sidecars` 阶段使用三件哈希固定的静态二进制并返回退出码 0。没有执行世界 setup、Minecraft JVM 或真实客户端，清理已完成。
- `control-lease-probe` 阶段在 A、B 两节点均返回退出码 0。每个节点使用自己的 JDK 和一次性 Java classpath，在本机 loopback sidecar 上执行 acquire/renew/release，没有使用转发的 gRPC 通道。
- 复用产物 SHA-256 分别为 coordinator `cf21efcd567d7e9f212f432b4f9e168ddc2071d7483dafa24552b6bb8e081c76`、sidecar `64333a9a14f904a6f43915fdfef211dce68fc18503e53b36b60042740fb45d0d`、transport `6c5f4d1d4c57cd75806defdea95b06873790bb94135258008e8fc39759ebb865`。
- 最终独立运行的聚焦测试包括 21 项 preflight、92 项 runner、14 项证据渲染、73 项迁移和 36 项验收测试。控制面结果仍只覆盖 `control-preflight`；`release_reject_check=not_run` 明确表示没有观察到拒绝 RPC，不冒充负向证据。

本开发回路不增加共享 world-store、生产认证、公网 NAT 穿透、宿主机故障转移或自动 HA。

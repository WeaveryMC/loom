# ADR 0018：用一次性 gRPC 代理验证真实 RPC 故障窗口

[English](0018-real-rpc-failure-window-verification.md) | **简体中文**

- 状态：Accepted
- 日期：2026-12-17

## 背景

[ADR 0017](0017-transfer-failure-window-verification.zh-CN.md) 增加了 MarkTransferSent 和 JoinComplete 的单元/合成证据，但没有在运行中的 sidecar 上注入真实 RPC 故障。生产协议不能改变，合成 witness 不能冒称真实响应丢失证据。

## 决策

- 使用节点 loopback 上的测试专用 `SessionFaultProxy`，转发 PlayerSession、Region、Checkpoint、Transport 和 WorldStore 服务，只对选定的 PlayerSession RPC 注入一次。`before-persistence` 不调用后端就返回 UNAVAILABLE；`after-response-loss` 让后端成功提交后，把成功响应替换成 UNAVAILABLE。后续调用全部透传。
- MarkTransferSent 时保持第一次 transfer，精确重试 commit，再恢复同一个客户端。持久化前权威状态为 COMMITTED、`transferSent=false` 且快照保留；丢响应时已经是 `transferSent=true`。重试不得再次发送 transfer。
- JoinComplete 失败必须断开。ACTIVE 前的重试使用 TRANSFER 并恢复快照，随后进入 ACTIVE；ACTIVE 后丢响应使用普通 LOGIN，`restore=false`，不重放快照或第二次放置，期望位置是第一次目标的 spawn，而不是客户端本地计划移动的位置。
- 测试客户端观察到 channel 关闭时调用公开且幂等的 `Connection.handleDisconnection()`，因为该客户端不调用 `Connection.tick()`。等待游标在每次匹配后前进，避免无限重读旧 session。`abort-join` 是显式测试命令，不改变默认客户端行为。
- 必须验证代理进程组和远端一次性目录清理。证据使用 `rpc_fault_window` / `real-player-multimachine-rpc-fault-window`，这些 RPC 窗口不等同于进程崩溃验证。

## 验证

- 独立测试通过：Go race 与完整测试、Maven 41 项、`LoomPlayerSessionTestSuite` 22 项、真实客户端 6 项、runner 112、preflight 21、migration 74、acceptance 36、证据渲染 16 项。
- `mark-before-persistence`：PASS，transfer `c805a7948db74dfe848e65e1e9c7d0c1`；play_time 203/1598/3072；精确重试才把 `transferSent=false` 改为 true。
- `mark-after-response-loss`：PASS，transfer `e79bb3888fce47f1b01794a932d7e433`；play_time 220/1927/3108；失败响应之前已经持久化 `transferSent=true`。
- `join-before-persistence`：PASS，transfer `3e5aeeea2b764f18abe5bc99935097b0`；play_time 165/1329/2833；恢复快照后由 COMMITTED 进入 ACTIVE。
- `join-after-response-loss`：PASS，transfer `bfb883b8f4ba44be88734a032f1e614d`；play_time 162/1325/1489；普通 LOGIN 使用 `restore=false`，没有快照或放置重放。
- 最终正常迁移：PASS，transfer `2844c3d804bb4fbd91ce8dc60fcbe07a`；play_time 170/1273/2429。
- 最终 B JVM 恢复：PASS，transfer `3ebacae3a06d4c1bbc7376116d2d4e72`；play_time 167/1203/2418。B 在 durable send 后被杀，通过普通 LOGIN 恢复，随后再次普通重连。
- 严格证据渲染器接受全部六份真实日志及清理记录。当前环境的客户端测试 JVM 使用预加载 ByteBuddy agent，因为 Mockito 外部 attach 不稳定；这只是测试运行时设置，不是生产配置修改。

## 影响与边界

没有修改生产协议或玩法源代码。证据不证明 Mark/JoinComplete 期间进程故障、宿主机/coordinator/sidecar 故障、自动 HA、共享 world-store、生产认证或公网 NAT 穿透。单独的 B JVM 崩溃验收不能替代这些故障类别的验证。

## 替代方案

不采用生产故障 hook 或仅用合成 witness 冒充真实结果。仍然禁止静默回源；报告真实故障窗口 PASS 前，必须有受控代理、完整 transfer 身份和真实清理证据。

# ADR 0017：验证 transfer 故障窗口，不冒称进程崩溃覆盖

[English](0017-transfer-failure-window-verification.md) | **简体中文**

- 状态：Accepted
- 日期：2026-12-16

## 背景

[ADR 0015](0015-real-multimachine-player-recovery.zh-CN.md) 已证明正常迁移和 transfer 后目标 JVM 恢复。[ADR 0016](0016-multimachine-development-loop.zh-CN.md) 进一步指出两个证据缺口：`MarkTransferSent` 失败/响应丢失，以及 `JoinComplete` 失败/响应丢失。它们不同于进程崩溃，不能从现有崩溃验收推导出来。

## 决策

- 保持现有协议和生产行为，只增加聚焦 Java/Go 测试与数据驱动合成证据矩阵，不新增仅用于测试的生产故障 hook。
- 区分 `MarkTransferSent` 持久化前失败和已持久化但响应丢失。源端可能已经发送过一次 transfer，并设置本地 transfer-sent 标记。精确重试不得再次发送数据包；持久化前失败可以重发 Mark RPC，已持久化丢响应则依据权威记录继续，不重复 Mark。
- 对 `JoinComplete`，ACTIVE 前失败和 ACTIVE 后丢响应，首次都记录 `ADMIT_FAILED` 并断开。ACTIVE 前的 TRANSFER 重试可以再次恢复保留快照，这属于合法恢复，不是 replay；ACTIVE 后普通 LOGIN 必须 `restore=false`，保持现有文件不变，禁止重放旧快照。
- 要求完整 transfer 身份，包括玩家 UUID、transfer ID、epoch、checksum 和操作者。错误身份不得改变权威记录或快照。
- runner 矩阵明确标记为 `synthetic-contract-only`，并设置 `real_cleanup_proven=false`、`process_crash_validated=false`。它验证预期/禁止事件、重试身份、权威/本地状态、快照生命周期和清理断言，不是真实 RPC 丢包或崩溃注入。
- SSH 传输最多尝试 6 次，重试间隔为 `min(attempt, 2)` 秒，持续失败仍然失败关闭。这不宣称 EasyTier 直连或 NAT 穿透。

## 验证

- Java 聚焦 `LoomPlayerSessionTestSuite`：22 项通过、无失败。覆盖两个 Mark 窗口和两个 JoinComplete 窗口，验证不重复发送、正确的 quiescence/save barrier，以及 ACTIVE 前后不同的重连行为。
- Go `go test -race ./internal/session ./internal/sidecar -count=1` 和 `go test ./... -count=1` 通过。持久化测试覆盖提交前回滚、丢弃响应后的幂等重试、错误玩家身份、快照保留/删除和 ACTIVE 后不恢复。
- 主线独立复跑 Python：runner 97、migration 73、acceptance 36、preflight 21、证据渲染 14 项通过。
- 真实正常迁移：PASS，transfer `8b93a9e277cd44ed91db8c769b574983`，epoch 2。源端在线、目标在线、目标停止后的 `play_time` 为 203/1513/2752；源端玩家 NBT、stats、advancements 保持字节不变。
- 真实 B JVM 恢复：PASS，transfer `20517a0177e24824aaf7711ae986578f`，epoch 2。`play_time` 为 195/1387/3384。B 在 durable send 后被杀并重启，同一玩家通过普通 LOGIN 恢复，随后再次普通重连且没有重放旧快照。
- 严格证据渲染器接受两份真实日志并验证清理。当前环境的客户端测试 JVM 使用预加载 ByteBuddy agent（`JAVA_TOOL_OPTIONS=-javaagent:<byte-buddy-agent>`），因为 Mockito 外部 attach 不稳定；这只是测试运行时设置，不是生产配置修改。

## 影响与边界

现有实现已经具备这些窗口所需的幂等行为，本轮不需要修改生产协议或玩法逻辑。本记录不证明真实 RPC 响应丢失、Mark/JoinComplete 期间进程故障、宿主机/coordinator/sidecar 故障、自动 HA、共享 world-store、生产认证或公网 NAT 穿透。这些仍是后续故障矩阵工作。

## 替代方案

不采用新增生产故障 hook 或把合成 witness 当作真实 PASS。目标失败后也不允许静默回源；恢复必须使用完整 transfer 身份，并遵循保留快照或 ACTIVE 的既定路径。

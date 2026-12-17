# ADR 0019：验证 coordinator 与 sidecar 进程重启恢复

[English](0019-control-process-restart-recovery.md) | **简体中文**

- 状态：Accepted
- 日期：2026-12-17

## 背景

[ADR 0018](0018-real-rpc-failure-window-verification.zh-CN.md) 已用一次性代理证明真实 RPC 故障窗口。进程重启是另一类故障：coordinator 或 sidecar 可能在玩家 transfer 处于 COMMITTED 或 ACTIVE 时被停止并重启。这必须与目标 JVM 崩溃恢复、RPC 响应丢失和自动 HA 明确区分。

## 决策

- 使用 `--restart-after-transfer-sent coordinator|sidecar-b` 精确重启一个已记录的进程组，保持一次性目录、key/Peer ID、authority 地址以及 coordinator 监听端口或 B-sidecar loopback gRPC 端口不变。停止原 PGID 后启动不同的新 PGID，readiness 重试有界，每次失败尝试在下次启动前完成清理。
- 重启窗口是源端已释放、目标尚未准入的 COMMITTED 状态，`transferSent=true` 且快照保留。重启后重新查询 authority，再执行操作员辅助的精确 `prepare-target`（COMMITTED 中幂等的 TargetReady），随后普通 LOGIN。PrepareJoin 必须恢复快照，JoinComplete 必须进入 ACTIVE；不得再次 source Commit 或 recovery Acquire。
- JoinComplete 后普通 LOGIN 必须返回 `restore=false`，不得重放快照。第二次重连证明 ACTIVE 路径，而不是又一次恢复。
- 证据使用阶段 `control_process_restart` 和范围 `real-player-multimachine-control-process-restart`，记录 `actual_process_restart=true`、原/新 PGID、稳定身份/端口、重启前后及 ACTIVE 的 authority、`operator_assisted=true` 和 `automatic_ha=false`。清理必须停止原进程组与新进程组，并删除全部一次性目录。
- 不改变现有玩家会话状态机。bbolt 持久化与 gRPC 重连提供恢复；不宣称自动源端接管或 HA。重复 TargetReady 属于操作员辅助，不是自动故障转移。

## 验证

- Go bbolt reopen 测试：COMMITTED 快照字节在重启后保留，JoinComplete 进入 ACTIVE，随后 reopen 的 LOGIN 不返回快照。
- Go 子进程测试：coordinator 与 B-sidecar 的 key/Peer ID/QUIC 端口及 B worker 的 key/Peer ID/loopback gRPC 端口保持稳定，重连重试有界，没有 recovery Acquire 或第二次 source Commit。
- runner 生命周期测试：精确 PGID 停止/重启、readiness 与 authority 重连重试有界、replacement 在删除 root 前完成清理，最终证据覆盖原进程组与新进程组清理。
- 独立测试通过：Go race 与完整测试（完整测试限制包并行，避免负载导致的租约超时）、Maven 41 项、`LoomPlayerSessionTestSuite` 22 项、真实客户端 6 项、runner 120、preflight 21、migration 74、acceptance 36、证据渲染 18 项。
- 真实 coordinator 重启：PASS，transfer `e0b3ebf493044a73a56d814cdc4b9cb3`。coordinator PGID 2866295 停止，2883968 以相同 key 与监听端口启动。`play_time` 为 321/1244/3320，源端玩家文件字节不变。
- 真实 B-sidecar 重启：PASS，transfer `42225aab951b423bbb6ff85b33e67ac3`。B-sidecar PGID 27516 停止，17416 以相同身份与 loopback gRPC 端口启动。`play_time` 为 270/2248/3849。
- 两次运行都通过普通 LOGIN 恢复快照、在 B 放置第二块金块，随后完成 JoinComplete 后的 session 3，`restoreRequired=false` 且没有重放。严格证据渲染器接受两份真实日志及清理记录。

## 影响与边界

没有修改生产协议或玩法源代码。这证明进程级重启/重连与操作员辅助的精确重准备，不证明物理宿主机故障、没有记录重启的 coordinator/sidecar 故障转移、自动 HA、共享 world-store、生产认证或公网 NAT 穿透。恢复时间线形状与目标 JVM 恢复相同，但重启证据和范围独立，不能互相替代。

## 替代方案

不把进程重启冒充 B JVM 崩溃恢复或 RPC 响应丢失。拒绝自动源端接管和合成重启声明；只有精确记录 PGID 停止/重启、身份稳定且 authority 查询一致，才能给出此 PASS。

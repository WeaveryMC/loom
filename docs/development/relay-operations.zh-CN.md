# Relay 容量、观测与网络韧性运维

[English](relay-operations.md) | **简体中文**

本文覆盖 Loom 静态 relay 背后的 Circuit Relay v2 预约模型、在多次 4 节点验收出现 `wait for relay address: context deadline exceeded` 之后新增的可配置上限与健康输出、清理 runbook，以及 relay HA/重连、DCUtR/NAT 直连与 TCP+UDP 双栈的验证计划。relay 的基本用法仍见 [relay-poc.zh-CN.md](relay-poc.zh-CN.md)。

## 1. 预约模型（go-libp2p v0.52.0）

go-libp2p 的 `p2p/protocol/circuitv2/relay` 服务把所有预约保存在内存中，并执行三个预约约束加每连接资源限制。`relayv2.Resources` 的相关字段与默认值：

| 字段 | go-libp2p 默认 | Loom 默认 | 含义 |
| --- | --- | --- | --- |
| `MaxReservations` | 128 | 32 | 活跃预约总数（`--relay-reservations`） |
| `MaxReservationsPerIP` | 8 | 8 | 每客户端 IP 活跃预约数（`--relay-reservations-per-ip`） |
| `MaxReservationsPerASN` | 32 | 32 | 每客户端 ASN 活跃预约数（`--relay-reservations-per-asn`）；go-libp2p v0.52 **仅对 IPv6 peer 检查** |
| `MaxReservationsPerPeer` | 1（已废弃） | 配置 1 / 生效 1 | 同一 peer 的新预约会替换旧预约（`constraints.cleanupPeer`），因此一个 peer 永远不会持有超过 1 个预约 |
| `ReservationTTL` | 1h | 1h | 预约生命周期；每次成功预约会重置到期时间（`--relay-reservation-ttl`） |
| `MaxCircuits` | 16 | 16 | 每 peer 同时转发的连接腿数（`--relay-max-circuits`） |
| `Limit.Duration` / `Limit.Data` | 2m / 128KiB | 15m / 64MiB（每方向） | 每条 relayed 连接的限制（`--relay-duration`、`--relay-bytes`） |

Loom 保留 go-libp2p 的预约默认值（per-IP 8、per-ASN 32、per-peer 1、TTL 1h），使既有部署在显式调大之前保持原有准入行为。调大 `--relay-reservations` **不会**自动调大 per-IP/per-ASN；当多个已授权 peer 共享同一个 NAT/出口 IP 时必须显式设置。

库源码中的重要语义：

- 总数、per-IP 与 per-ASN 检查统一返回 `Status_RESERVATION_REFUSED`；客户端无法仅凭状态区分。ACL 拒绝返回 `Status_PERMISSION_DENIED`；资源耗尽返回 `Status_RESOURCE_LIMIT_EXCEEDED`。因此新增健康计数分别报告 `reservation_rejections_constraint`（三类限制合并）、`reservation_rejections_permission_denied` 与 `reservation_rejections_resource_limit`，但不会声称能区分总数/per-IP/per-ASN。
- per-IP 的键是预约 stream 的远端 IP。per-ASN 检查对 IPv4 跳过（`constraints.go`: `if ip.To4() == nil`），所以 IPv4 部署只受总数与 per-IP 约束。
- 预约以 peer ID 为键。同一 peer 刷新预约会替换旧条目；当该 peer 与 relay 不再有连接（`disconnected` notifiee）或预约到期时释放。过期条目由每分钟 GC 及下一次预约时的惰性清理移除，因此过期预约占用的 per-IP 槽位会在下一次预约尝试时被回收。
- relay 状态完全在进程内。重启 relay 会立即清空所有预约。
- 公网静态 relay 使用 go-libp2p AutoRelay。AutoRelay 仅在预约剩余寿命不超过 2 分钟时才刷新，且每分钟检查一次，因此 AutoRelay 客户端的 TTL 需明显高于 3 分钟（默认 1h 安全）。预约失败后 AutoRelay 会把该 relay 候选放入 per-candidate backoff，库默认 1 小时；Loom 对静态 relay 覆盖为 30s，避免一次瞬时拒绝或 relay 重启让节点一小时无法注册。
- 非公网静态 relay 使用 Loom 显式维护循环：失败后每 1s 重试，在 `remaining - min(30s, remaining/3)` 时刷新（长 TTL 即 `TTL - 30s`，TTL 低于 90s 时约 `2*TTL/3`）。本次改动中该循环不监听 relay 断连：成功预约后的下一个动作是刷新/到期检查，因此 relay 重启或断网只会在该刷新点才被发现（默认 1h TTL 下最长约 59m30s），期间已发布的 circuit 地址仍保持发布，即使 relay 已不再持有该预约（假可达）。请使用更短的 `--relay-reservation-ttl`（推荐 30m；共享 relay 可用 10m），并在 relay 重启后重启私有静态 relay 客户端；主动健康探测/撤销发布是后续工作。

为什么多次验收会失败：一次运行结束时可能留下未干净断连的 peer 或跨轮重启进程的预约；它们会保留到 TTL 到期或 relay 重启。按库默认 per-IP 8，同一 NAT/CGNAT 后的多个已授权节点（或单主机上重复本地测试）即使总数上限更大也会先撞 per-IP。被拒后，AutoRelay 的 1 小时 backoff 与 30s `--wait-for-relay` 启动等待叠加，就表现为 `logs/m2-jvm-worlddata-nas-run3`、`logs/m3-nas-4p-fullrelay-soak300-20261221-run7`、`logs/m3-nas-player-fencing-relay-evidence-20261220` 中的通用错误 `wait for relay address: context deadline exceeded`。仅凭这个客户端错误不能证明耗尽的是 per-IP 上限；直接证据是本次新增的 relay 侧拒绝计数/日志，以及本地复现 `TestRelayDefaultReservationLimitMatchesGoLibp2p`（第 8 个 loopback peer 成功、第 9 个以 `RESERVATION_REFUSED` 被拒）和 `TestRelayRaisedPerIPLimitAdmitsSharedNAT`（`--relay-reservations-per-ip 64` 时 9 个 peer 全部成功）。

## 2. 本次新增的配置与观测

`loom-transport relay` 参数（`transport.Config` 有同名字段）：

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `--relay-reservations` | 32 | 活跃预约总数 |
| `--relay-reservations-per-ip` | 8 | 每客户端 IP 活跃预约数；`0` 使用默认 8；多个已授权 peer 共享 NAT/出口 IP 时调大 |
| `--relay-reservations-per-asn` | 32 | 每客户端 ASN 活跃预约数（仅 IPv6）；`0` 使用默认 32 |
| `--relay-reservations-per-peer` | 1 | 配置的 per-peer 上限；`0` 使用 1。go-libp2p circuit relay v2 每 peer 最多保留 1 个预约，>1 会接受并打印启动 warning，但不会增加容量（生效值仍为 1） |
| `--relay-reservation-ttl` | 1h | 预约生命周期；`0` 使用 1h，<1s 拒绝，<3m 打印 warning（AutoRelay 仅在剩余 2m 内刷新） |
| `--relay-max-circuits` | 16 | 每 peer 同时转发的连接腿数；`0` 使用 16 |
| `--relay-duration`、`--relay-bytes` | 15m、64MiB | 每条 relayed 连接每方向限制 |
| `--relay-health-interval` | 1m | stderr 周期健康日志间隔；`0` 关闭周期 goroutine；负值拒绝 |

所有负值限制在启动时以明确错误拒绝；非法值在绑定端口前非零退出。参数只在启动时读取；修改后需重启 relay。

观测：

- 启动 stdout JSON（operator-only，本身已含可拨号地址）新增 `relay_limits`：`limit_duration`、`limit_bytes`、`reservation_ttl`、`max_reservations`、`max_reservations_per_ip`、`max_reservations_per_asn`、`max_reservations_per_peer_configured`、`max_reservations_per_peer_effective`、`max_circuits`、`buffer_size`，以及 `relay_health_interval`。限制立即上报；relay 服务本身在 libp2p 观察到公网可达后异步启用。
- stderr 启动时记录一次生效上限：`loom relay limits max_reservations=... max_reservations_per_ip=... max_reservations_per_asn=... max_reservations_per_peer_configured=... max_reservations_per_peer_effective=1 reservation_ttl=... max_circuits=... limit_duration=... limit_bytes=...`。配置 per-peer >1 或 TTL <3m 时打印 `loom relay warning ...`。
- 每 `--relay-health-interval` 输出一行无地址日志：`LOOM_RELAY_HEALTH event=status enabled=true active_reservations=... reservations_opened_total=... reservations_renewed_total=... reservations_closed_total=... reservation_requests_ok=... reservation_requests_rejected=... reservation_requests_error=... reservation_rejections_constraint=... reservation_rejections_resource_limit=... reservation_rejections_permission_denied=... reservation_rejections_other=... connections_opened_total=... connections_closed_total=... connection_requests_ok=... connection_requests_rejected=... connection_requests_error=... bytes_transferred_total=... limits{...}`。
- 预约被拒时输出 `LOOM_RELAY_HEALTH event=reservation_refused status=<STATUS> category=<constraint|resource_limit|permission_denied|...> active_reservations=... max_reservations=... max_reservations_per_ip=... max_reservations_per_asn=... max_reservations_per_peer_effective=1 reservation_ttl=... suppressed=<n>`。该日志限速为每 5s 一行；被抑制的拒绝次数在下一条日志的 `suppressed` 中体现，计数器仍逐次累加。`category=constraint` 同时覆盖总数、per-IP、per-ASN 拒绝（go-libp2p 对三者返回同一状态）。
- `active_reservations` 在新预约时递增（续期单独计入 `reservations_renewed_total`），在关闭/到期时递减。计数器在 relay 重启后清零。
- Go 代码可通过可选接口 `transport.RelayStatusReporter`（`RelayStatus() RelayStatus`）读取实时快照；只含计数与上限，绝不含 peer ID、IP 或多地址。
- 客户端诊断：私有静态 relay 循环记录最近失败类别，`WaitForRelayAddress` 超时错误现在以 `; last reservation failure=reservation_RESERVATION_REFUSED`（容量/约束）、`reservation_PERMISSION_DENIED`（ACL）或 `timeout`/`connect_failed` 结尾。公网 AutoRelay 路径的错误附带固定提示，要求检查可达性、白名单、预约上限/健康与陈旧预约；此时 relay 健康日志才是权威计数。错误字符串不含地址。

## 3. 清理与运维 runbook

诊断：

1. 查看 relay 日志：`grep 'LOOM_RELAY_HEALTH' relay.log | tail`。对比 `active_reservations` 与 `max_reservations`；`reservation_rejections_constraint` 持续上升表示容量不足（总数或 per-IP/ASN，共享 NAT 下最常见的是 per-IP）；`reservation_rejections_permission_denied` 表示缺少 `--allow-peer`；`reservation_requests_error`/连接失败指向网络可达性。
2. 在客户端查看 sidecar/coordinator stderr 的 `last reservation failure=...` 或固定提示。已经在等待中退出的进程必须由 supervisor 或运维重启。
3. 确认 relay 实际生效的上限（日志中的 `loom relay limits ...` 或启动 JSON 的 `relay_limits`），不要假设库默认值。

处置：

1. **扩容：** 调大 `--relay-reservations`，并显式设置 `--relay-reservations-per-ip`，按共享同一出口 IP 的已授权 peer 数加陈旧预约余量评估（4 节点验收拓扑：coordinator + 4 sidecar = 每轮 5 个预约进程；64 是安全值）。只调总数不会提高 per-IP。修改后重启 relay。
2. **清空陈旧预约：** 重启 relay。预约在内存中，重启立即清空；已有 relayed stream 会断开并由应用重连。公网 AutoRelay 客户端会在 relay 恢复后、30s backoff 内重试失败候选。私有静态 relay 客户端在本次改动中不做主动探测：它只会在下一个刷新点（最长 `TTL - min(30s, TTL/3)`；默认 1h TTL 约 59m30s）或刷新失败后（随后每 1s）重新预约，期间继续发布旧的 circuit 地址。重启被私有静态 relay 客户端使用的 relay 后，请同时重启这些客户端（或使用较短的 `--relay-reservation-ttl`，推荐 30m）。重启后的 relay 健康计数从零开始；确认新进程在运行并查看启动 limits 日志。
3. **缩短陈旧窗口 / 更快回收失联 peer：** 若 peer 经常未干净断连就消失，可缩短 `--relay-reservation-ttl`（推荐 30m，共享 relay 可用 10m）。使用 AutoRelay 客户端时保持 >=3m；私有循环客户端可适配到 1s TTL（仅测试用）。对私有静态 relay，TTL 也决定了失联 relay 的 circuit 地址最长还能被发布多久（见第 2 步）。
4. **修复 ACL 拒绝：** 将缺失的 peer ID 加入 `--allow-peer`（relay 同时校验 source 与 destination）并重启；ACL 不支持热更新。
5. **验收卫生：** 每轮运行前重启共享 relay（或使用足够大的上限与 TTL），确认各节点没有遗留的旧 sidecar/coordinator 进程仍持有预约，并在证据中记录 `relay_limits` 与周期健康采样。`max_reservations` 应大于已授权 peer 数并留出陈旧条目余量。

推荐的生产/验收 relay 命令（示例值；请替换身份、地址与容量）：

```sh
loom-transport relay --identity /var/lib/loom-relay/relay.key \
  --listen /ip4/0.0.0.0/tcp/443 --listen /ip4/0.0.0.0/udp/44001/quic-v1 \
  --advertise /dns4/relay.example.com/tcp/443 --advertise /dns4/relay.example.com/udp/44001/quic-v1 \
  --allow-peer '<coordinator-id>' --allow-peer '<node-a-id>' --allow-peer '<node-b-id>' \
  --allow-peer '<node-c-id>' --allow-peer '<node-d-id>' \
  --relay-reservations 256 --relay-reservations-per-ip 64 --relay-reservations-per-asn 256 \
  --relay-reservation-ttl 30m --relay-duration 24h --relay-bytes 8589934592 \
  --relay-health-interval 30s
```

推荐的 `--relay-reservation-ttl 30m`（AutoRelay 客户端至少 3m）把私有静态 relay 的陈旧地址窗口限制在每个刷新周期约 29m30s，`--relay-health-interval 30s` 提供较频繁的健康日志。本次改动未实现私有静态 relay 的主动预约探测（后续工作，见 §7）；relay 重启后请重启私有 relay 客户端。

生产环境请用 systemd 或等价 supervisor 运行 relay（自动重启 + journald/轮转日志）。由于没有内置管理接口，受支持的清理手段就是重启进程；不要在多个 relay 进程前放置 active-active 的 TCP/UDP 负载均衡器，因为预约状态只存在于单个进程内。

## 4. Relay HA 与重连：设计与验证计划

现状与缺口：

- 客户端（`loom-transport`、coordinator、sidecar、region-sync）支持可重复的 `--relay`。公网条目成为 AutoRelay 静态 relay 候选（每个 relay peer 一个预约；已预约 relay 的 circuit 地址都会发布）。非公网条目独立维护，其 circuit 地址全部发布。`WaitForRelayAddress` 与启动 `relay_address` 只返回第一个 circuit 地址。
- coordinator 的协议（Region authority、player-session、WorldStore）共享同一个 libp2p 节点，因此该节点上的每个 relay 预约都能承载它们。但 sidecar `--authority` 是单个 multiaddr，打印的 `relay_address` 只选一个 relay。若该 relay 故障，sidecar 无法在不改配置的情况下经另一个 relay 访问 coordinator：应用层 authority failover 尚未实现。
- 因此单个 relay 仍是单点故障；即使为预约配置了第二个 relay，relay 重启仍会造成 relayed 路径中断。对私有静态 relay 客户端，旧的 circuit 地址还可能一直发布到下一次刷新（见重连矩阵）。

建议的 HA 设计（本次未实现）：

1. 至少运行两个独立 relay（不同身份与白名单），位于不同进程、最好不同故障域。所有客户端与 coordinator 都配置全部 relay 地址。
2. 扩展 `--authority`（sidecar 与 region-sync）以接受同一 coordinator peer ID 经不同 relay 的多个 multiaddr，并让 `authority.Dial`、proxy 与 gRPC 重连在 relayed 路径失败时尝试下一个地址；或通过发现机制发布地址集合。这是 authority HA 缺失的关键部分。
3. 用 relay 健康计数（本次新增）与客户端连接状态驱动 failover/告警，并接入监控。
4. relay 进程无法共享预约状态，因此不要在 active-active relay 前放置普通 L4 负载均衡器（除非能保证同一 peer 的预约与后续 relayed 连接粘性）；独立 relay + 客户端多地址拨号更安全。

重连行为矩阵（供验证）：

| 事件 | 预期行为 |
| --- | --- |
| 客户端运行时 relay 重启（AutoRelay / 公网路径） | 已有 relayed stream 断开；客户端感知断连、删除该 relay 的预约，并在 relay 恢复后重新预约（静态候选间隔 30s + 失败 backoff 30s，通常 30–60s 内）。重启后 relay 的健康计数从零开始。 |
| 客户端运行时 relay 重启（私有静态 relay 路径） | 在下一个刷新点前不会发现：最长 `TTL - min(30s, TTL/3)`（默认 1h TTL 约 59m30s，推荐 30m TTL 约 29m30s），或刷新失败后（随后每 1s 重试）。期间旧 circuit 地址仍保持发布。请重启客户端或使用短 TTL；主动探测是后续工作。 |
| 客户端重启 | 同一 peer ID 的下一次预约替换旧预约；若旧进程未断连，则旧预约在 TTL 后过期；新进程等待新的 `relay_address` |
| 客户端断网 | AutoRelay 处理断连并在重连后重新预约。私有静态 relay 客户端只会在下一个刷新点发现（刷新失败后每 1s 重试），期间 circuit 地址可能仍保持发布；请使用短 TTL，必要时重启客户端。 |
| 多个 relay 之一故障 | 其他 relay 上的预约保留；coordinator/sidecar 仍需多地址 `--authority` 才能数据面 failover；各 relay 健康计数互相独立 |
| 因上限被拒 | AutoRelay 在槽位释放后 30s backoff 内重试；私有静态循环在预约失败后每 1s 重试；已启动等待失败的进程必须重启 |

验证计划（未来验收，本次未在真实节点执行）：

- **本地实验：** 启动两个 loopback relay R1/R2；coordinator 与 sidecar 用 `--relay R1 --relay R2`（加 `--hole-punch`），确认 `listen_addresses` 同时含两个 circuit 地址且两个 relay 的 `active_reservations` 正确；停掉 R1，确认 R2 仍持有预约，且在多地址 authority 拨号实现后 sidecar 可经 R2 访问 coordinator；重启 R1 并确认重预约与恢复。用健康日志记录耗时。
- **公网多 relay 验收：** 在两个主机（或不同端口/地址+不同身份）运行两个 relay 进程；所有节点配置两个 relay；执行 4 节点加入与 soak；在 soak 中杀掉主 relay，确认节点不退出、在备用 relay 上重连/重预约并在配置 authority failover 后恢复 RPC；测量重预约时间、RPC 恢复时间与失败写入（fencing/lease 必须继续防止脑裂）；重启主 relay 并确认注册回到基线。证据：summary JSON、两个 relay 的健康日志、客户端日志、时间戳。
- **通过标准：** 无静默 EasyTier 回退；恢复后所有已授权 peer 持有预期预约；健康计数回到基线；应用层 RPC 在约定 RTO 内恢复；除既有 fencing 保证外，无已确认写入丢失或重复。

## 5. DCUtR / NAT 直连验证计划

现状：`--hole-punch` 在两端启用 DCUtR；relayed 连接是 Circuit Relay v2 limited connection，Loom 应用 stream 通过 `network.WithAllowLimitedConn` 显式允许，因此 relay 回退可用。打洞成功会建立直连，后续 stream 优先使用；已有 relayed stream 不会迁移，必须由应用重新打开。本地测试只证明 relay 回退路径；真实 NAT 穿透尚未证明。

验证前提：两台位于不同真实 NAT 后的主机（公网 IP 不同，例如两个家庭网络）、双方可达的公网 relay、允许出站 UDP（测试 TCP 时还需 TCP）、独立身份密钥。不要用 loopback 或同主机双进程作为 NAT 穿透证据。

步骤：

1. 启动带 TCP 与 UDP 监听、且两种传输都有 `--advertise` 的公网 relay。
2. 在 NAT 主机 A 启动等待 relay 地址的 worker：`loom-transport listen --identity server.key --listen /ip4/0.0.0.0/udp/0/quic-v1 --listen /ip4/0.0.0.0/tcp/0 --relay '<relay-udp-or-tcp-address>' --hole-punch --wait-for-relay 60s`。记录启动 JSON 的 `relay_address`。
3. 在 NAT 主机 B 运行 `loom-transport ping --identity client.key --peer '<server relay_address>' --hole-punch --count 20 --interval 1s --timeout 5s`（仅当 B 也需要预约时才加 `--relay`；DCUtR 使用两端打洞支持与可达性）。首次交互后重复 ping 或打开新 stream，给 DCUtR 建立直连的机会。
4. 记录 `report` 与最终 `connection_paths`。出现 `direct` 表示打洞成功；只有 `relay` 表示回退（对称 NAT/CGNAT 下属预期）。仅在可接受原始错误时使用 `--error-details`；默认输出不含地址。

验收标准：relay-only 回退始终成功；至少一对 cone NAT 观察到直连（RTT 更低或相当）；对称 NAT 对回退 relay 且不失败；日志/报告不含私网地址；路径升级后长连接由应用重新打开。后续工作：逐次路径切换日志与 RTT 对比，以及 NAT 类型矩阵（家用路由器、CGNAT、对称 NAT、移动热点）成功率证据。

## 6. TCP + UDP 双栈验证计划

现状：Loom 默认监听地址包含 UDP/QUIC 与 TCP；relay 可同时绑定并发布两者。`TestRelayDualStackListenAddresses` 覆盖本地双栈绑定；既有 VPS 证据显示只配一个 `--relay` 地址的 sidecar 仍会为 relay 的 TCP 与 UDP 两种传输发布 circuit 地址（通过 identify 学习 relay 的发布地址）。

验证矩阵：

1. **Relay 启动：** 使用 `--listen /ip4/0.0.0.0/tcp/443 --listen /ip4/0.0.0.0/udp/44001/quic-v1` 与两个 `--advertise`；确认启动 JSON `listen_addresses` 含两种传输，`ss -lntup` 显示两个 socket。
2. **仅 TCP 客户端：** 只配置 relay TCP 地址；确认预约、`relay_address` 为 TCP、ping 成功且 `active_reservations` 增加。
3. **仅 UDP 客户端：** 用 relay UDP/QUIC 地址重复。
4. **双栈客户端：** 配置一个 `--relay` 地址，确认其 `listen_addresses` 含两种 relay 传输的 circuit 地址；在测试主机/VPS 上封禁 UDP（或 TCP），确认剩余传输仍可用且 `connection_paths` 仍为相应的 `relay`/`direct`。
5. **Relay 重启：** 重启双栈 relay；公网 AutoRelay 客户端会在 relay 恢复后重新预约。私有静态 relay 客户端只会在下一个刷新点重新预约，因此请使用较短的 `--relay-reservation-ttl`（例如 loopback 测试用 3s）或重启客户端；确认两个 circuit 地址消失后恢复，且重启后的 relay 健康计数反映关闭与重开。
6. **容量/soak：** 运行多个 peer（最好共享一个出口 IP），按配置间隔采样健康日志；确认在文档给出的上限下 `reservation_rejections_constraint` 保持为 0，且不再出现 `wait for relay address` 超时。

通过标准：封禁另一传输前后，各自传输上的 ping 均成功；两种 relay 传输均被发布并观察到；重启后健康计数回到预期基线；日志不含私网地址。在验收 summary 中记录 relay 启动 JSON、健康日志采样、客户端启动 JSON/地址与 ping 结果。

## 7. 限制与后续

- 观测目前是 stderr 计数加 Go 快照，尚无 Prometheus/HTTP 端点。`relayMetrics` tracer 已隔离，后续可加 exporter 而不改变 relay 行为。
- 预约拒绝只按状态类别计数与记录；go-libp2p v0.52 把总数、per-IP 与 per-ASN 拒绝合并为 `RESERVATION_REFUSED`，因此不改库就无法从日志区分具体命中哪条上限。
- 本次改动中私有静态 relay 客户端不做主动预约探测：relay 重启或断网只会在下一个刷新/到期检查时被发现（最长 `TTL - min(30s, TTL/3)`，默认 1h TTL 约 59m30s），期间 circuit 地址仍保持发布。当前缓解措施：`--relay-reservation-ttl 30m`（或更短），并在 relay 重启后重启私有 relay 客户端。后续工作：周期性探测，在 relay 不可达时撤销 circuit 地址（并每 1s 重试），恢复后重新发布。
- 多预约/多地址发布之外的 relay HA 尚未实现；多地址 authority 拨号是数据面 failover 的前提。
- 真实 NAT/DCUtR 矩阵与双栈防火墙矩阵仍是验证计划；本次只新增本地 loopback 的上限/观测/双栈绑定测试，双监听依赖既有 VPS 观察。
- 每个 relay 进程各自执行上限并占用内存；每个 relay 实例都需要单独做容量规划。

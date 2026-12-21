# 静态 Relay 概念验证

[English](relay-poc.md) | **简体中文**

传输层现在支持 Circuit Relay v2 服务、带显式预约维护循环的静态 relay 客户端、显式发布地址、Peer ID ACL，以及可独立开启的 DCUtR。

## 启动 Relay

必须使用客户端实际可达的公开地址，并替换示例 ID 和地址。

```sh
loom-transport relay \
  --identity /tmp/loom-relay/relay.key \
  --listen /ip4/0.0.0.0/udp/44001/quic-v1 \
  --advertise /dns4/relay.example.com/udp/44001/quic-v1 \
  --allow-peer '<server-node-id>' \
  --allow-peer '<client-node-id>'
```

白名单为空时 relay 拒绝启动。Reservation 和连接 ACL 要求源节点与目标节点都已授权。默认每条连接最多持续 15 分钟、每方向最多 64 MiB，最多 32 个 reservation；这些是开发限制，不是生产调优建议。

预约上限默认采用 go-libp2p circuit relay v2 的取值：总数 32、每客户端 IP 8、每客户端 ASN 32（仅 IPv6）、每 peer 1，预约 TTL 1h。调大 `--relay-reservations` 不会自动调大 per-IP；多个已授权 peer 共享同一 NAT/出口 IP 时请显式设置 `--relay-reservations-per-ip`。全部上限参数、启动 JSON 的 `relay_limits`、`LOOM_RELAY_HEALTH` 日志与清理 runbook 见 [relay-operations.zh-CN.md](relay-operations.zh-CN.md)。

## 启动 NAT 后的 Worker

```sh
loom-transport listen \
  --identity /tmp/loom-worker/worker.key \
  --listen /ip4/0.0.0.0/udp/0/quic-v1 \
  --relay '<完整-relay-multiaddress>'
```

使用 `--wait-for-relay 75s` 等待第一个 `/p2p-circuit` 地址，避免与预约过程竞争。`--hole-punch` 会额外启用 DCUtR。打洞成功后，后续 stream 可以使用直连；relay 上的长连接需要由应用代码重新建立。Ping 报告会逐次记录 `connection_paths`，只包含 `direct` 和/或 `relay`，不输出私有地址。

## Coordinator 与服务入口

`loom-coordinator serve-region-authority` 支持可重复的 `--relay` 与 `--hole-punch`。配置 `--relay` 时会等待第一个 relay 预约完成（`--wait-for-relay`，默认 30s），并在启动 JSON 中输出 `relay_address`（形如 `<relay-addr>/p2p-circuit/p2p/<coordinator-peer-id>`）；sidecar 的 `--authority` 可直接使用该地址。coordinator 的 Region authority、player-session 与 WorldStore 协议共享同一个 libp2p 节点和 relay circuit。等待超时或预约被拒会以非零状态退出，不会静默跳过 relay 可达性。启动 JSON 的 `relay_address`/`listen_addresses` 含可拨号的 circuit multiaddr，属于 operator-only 输出；Loom 的 stderr 日志会对私有/静态 relay 地址脱敏（预约日志只含 relay peer ID、失败类别与到期时间，不打印 relay multiaddr）。

`loom-sidecar` 与 `loom-region-sync serve` 同样支持可重复的 `--relay`、`--hole-punch` 与 `--wait-for-relay`，成功等待后也会在启动输出中给出 `relay_address`（例如 sidecar 的 checkpoint peer 协议需要被拨号时）。

## 监听地址与发布地址

`--listen` 控制本地绑定，`--advertise` 覆盖向 peer 发布的地址。当公网地址与绑定地址不同时，例如 DNS、NAT 映射或 EasyTier 主机名，应使用 `--advertise`。如果已有稳定的发现名称，不要写死会变化的 overlay IP。

每个配置的 `--relay` 地址（公网、loopback 或私网 LAN）都由 Loom 显式 Circuit Relay v2 预约循环维护：连接并预约成功后，仅在持有预约期间通过地址工厂发布 `<relay>/p2p/<relay-id>/p2p-circuit` 地址，到期前刷新，每 `RelayProbeInterval`（默认 30s）探测一次，失败后每秒重试（输出不含地址的失败类别日志），并在 relay 连接断开时立即撤销地址。解析到同一 relay peer ID 的多个条目（例如其 TCP 与 UDP/QUIC 地址）会合并为一个预约循环，所有配置地址都会发布为 circuit 地址；relay 广播的公网可达地址（通过 identify 学习）会在下一次刷新/探测时加入，未配置的私网/loopback 地址必须显式传入。Loom 不再把静态 relay 交给 go-libp2p AutoRelay：loopback POC 无需外部 relay 即可工作，公网 VPS relay 也不再受 AutoRelay 不透明的 per-candidate backoff 影响；这不等同于 NAT 场景可用的公网 VPS relay。公网部署必须使用可达的公网 DNS/IP 或合适的发现名称，relay 的 peer 白名单必须包含所有需要预约或通过它连接的 coordinator/sidecar peer（relay 同时校验 source 与 destination）。

## 安全与当前限制

- 身份文件是秘密，权限为 `0600`。
- Relay 不是开放公共中继，必须配置所有授权 Peer ID。
- ACL 目前只在启动时加载，不支持热更新。
- Relay 默认限制有界，但不是生产容量建议；请按 [relay-operations.zh-CN.md](relay-operations.zh-CN.md) 配置预约上限与健康日志。
- 路径变化后的 stream 级重连和迁移尚未实现。
- iroh 对照和 Java 桥接仍是独立的 M1 工作。

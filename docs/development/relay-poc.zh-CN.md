# 静态 Relay 概念验证

[English](relay-poc.md) | **简体中文**

传输层现在支持 Circuit Relay v2 服务、静态 AutoRelay 客户端、显式发布地址、Peer ID ACL，以及可独立开启的 DCUtR。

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

## 启动 NAT 后的 Worker

```sh
loom-transport listen \
  --identity /tmp/loom-worker/worker.key \
  --listen /ip4/0.0.0.0/udp/0/quic-v1 \
  --relay '<完整-relay-multiaddress>'
```

使用 `--wait-for-relay 75s` 等待第一个 `/p2p-circuit` 地址，避免与预约过程竞争。`--hole-punch` 会额外启用 DCUtR。打洞成功后，后续 stream 可以使用直连；relay 上的长连接需要由应用代码重新建立。Ping 报告会逐次记录 `connection_paths`，只包含 `direct` 和/或 `relay`，不输出私有地址。

## 监听地址与发布地址

`--listen` 控制本地绑定，`--advertise` 覆盖向 peer 发布的地址。当公网地址与绑定地址不同时，例如 DNS、NAT 映射或 EasyTier 主机名，应使用 `--advertise`。如果已有稳定的发现名称，不要写死会变化的 overlay IP。

AutoRelay 会过滤 relay 发布中的私网地址，因此本机测试使用 loopback 上的显式 Circuit Relay v2 预约。公网节点测试必须使用可达的公网 DNS/IP 或合适的发现名称。

## 安全与当前限制

- 身份文件是秘密，权限为 `0600`。
- Relay 不是开放公共中继，必须配置所有授权 Peer ID。
- ACL 目前只在启动时加载，不支持热更新。
- Relay 默认限制有界，但不是生产容量建议。
- 路径变化后的 stream 级重连和迁移尚未实现。
- iroh 对照和 Java 桥接仍是独立的 M1 工作。

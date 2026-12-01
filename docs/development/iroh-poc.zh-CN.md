# iroh 概念验证

[English](iroh-poc.md) | **简体中文**

Rust `loom-iroh` sidecar 提供稳定的 Ed25519 身份、自定义 RelayMap、应用层 ping/pong stream、逐次 direct/relay 路径、选中路径 RTT 和脱敏 JSON 摘要。当前使用 iroh 1.5.0，不依赖 n0 公共 relay 服务。

## 构建

CI 构建 Linux amd64 二进制和官方 `iroh-relay`。本地构建需要 Rust 1.91 或更新版本：

```sh
cargo test --manifest-path sidecars/iroh/Cargo.toml
cargo build --manifest-path sidecars/iroh/Cargo.toml --release
cargo install iroh-relay --version '=1.5.0' --features server --root /tmp/loom-iroh-install
```

## 启动官方 Relay

示例开发配置。Token 必须独立生成，不得提交到仓库。

```toml
enable_relay = true
http_bind_addr = "0.0.0.0:29902"
enable_metrics = false
access.shared_token = ["replace-with-a-random-token"]
```

执行：

```sh
iroh-relay --config-path /tmp/loom-relay.toml --dev
```

`--dev` 使用 HTTP 并关闭 QUIC 地址发现，只适合隔离测试 relay，不适合生产部署。

## 启动监听器

```sh
loom-iroh listen \
  --identity /tmp/loom-iroh/server.key \
  --relay-url http://relay.example.com:29902 \
  --relay-token '<random-token>'
```

输出包含 `node_id`、relay URL 和直连 IP 地址。连接前请等待 relay 就绪。

## Ping

```sh
loom-iroh ping \
  --identity /tmp/loom-iroh/client.key \
  --endpoint-id '<server-node-id>' \
  --relay-url http://relay.example.com:29902 \
  --relay-token '<random-token>' \
  --count 5 \
  --interval-ms 200 \
  --timeout-ms 5000
```

每次 attempt 包含应用 RTT、可用时的选中路径 RTT，以及 `direct`/`relay` 路径类型。`--error-details` 会输出原始错误，发布前必须检查并脱敏。

## 当前限制

- 尚未集成 Java/gRPC。
- 尚无应用层重连或长连接迁移。
- 尚无生产 relay 加固、token 轮换和容量调优。
- CI 同时运行 Rust direct 集成测试，公网节点结果单独报告。

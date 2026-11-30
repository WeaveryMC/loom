# 传输概念验证

[English](transport-poc.md) | **简体中文**

当前概念验证提供：

- 持久化的 Ed25519 节点身份。
- go-libp2p QUIC/TCP 监听。
- 使用包含节点 ID 的 multiaddress 建立直连。
- 有次数和超时上限的顺序 ping 测量。
- 输出丢包、nearest-rank P50/P95 RTT、均值和总体标准差的 JSON 摘要。
- 真实的本机双节点集成测试。

静态 relay 配置和可选 DCUtR 参见 [Relay PoC 指南](relay-poc.zh-CN.md)。iroh 对照和 Java 桥接仍是 M1 待办。

## 构建

需要 Go 1.26 或更新版本。

```sh
go build -o /tmp/loom-transport ./cmd/loom-transport
```

## 输出节点 ID

```sh
/tmp/loom-transport id --identity /tmp/loom-demo/server.key
```

身份文件以 `0600` 权限创建，不得提交或公开。

## 启动本机监听

```sh
/tmp/loom-transport listen \
  --identity /tmp/loom-demo/server.key \
  --listen /ip4/127.0.0.1/udp/0/quic-v1
```

命令会输出以 `/p2p/<node-id>` 结尾的完整监听 multiaddress。在另一个终端中使用其中一个作为 ping 目标。

## 测量节点

```sh
/tmp/loom-transport ping \
  --identity /tmp/loom-demo/client.key \
  --peer '<完整监听-multiaddress>' \
  --count 10 \
  --interval 200ms \
  --timeout 2s
```

报告不输出 target 字段。错误默认只归类为 `timeout`、`canceled` 或 `error`。`--error-details` 会为本地调试输出原始库错误，其中可能包含私有地址或其他敏感信息，发布前必须检查并脱敏。

## 测试

```sh
go test ./...
go vet ./...
go build ./cmd/loom-transport
```

使用 `go test -short ./...` 可跳过本机网络集成测试。

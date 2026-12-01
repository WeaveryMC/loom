# Java 桥接概念验证

[English](java-bridge.md) | **简体中文**

Java 桥接通过 `proto/loom/transport/v1/transport.proto` 中版本化的 gRPC 协议，向 JVM 暴露现有 Go 传输能力。

## 当前能力

- `NodeInfo`：返回稳定节点 ID 和监听地址。
- `Ping`：在有上限的超时内连接并测量节点，返回 direct/relay 路径类型。
- 一个 Go sidecar 和一个 Java gRPC 客户端。
- 用于本地开发的 loopback 明文 gRPC。

当前版本拒绝非 loopback 的 gRPC 绑定地址，不暴露远程管理 API。

## 集成测试

`bash scripts/test-java-bridge.sh` 构建 Go 命令和 Java 客户端，启动真实 QUIC 服务端和 Go sidecar，然后完成两次 Java 到 Go 的 ping 调用，并验证返回的节点 ID、正数 RTT 和 direct 路径。

测试在 GitHub Actions 中使用 Go 1.26 和 Java 21 执行，因此 CI 验证不要求本机安装 Maven。

如需本地运行，安装 Maven、Go 和 Python 3 后执行同一脚本。

## 当前限制

- 尚无远程 gRPC 认证或 TLS；当前版本只能使用 loopback。
- 尚未实现 Unix-domain socket。
- 尚无应用层 stream、Region 消息、重连协议或长连接迁移。
- Go protobuf 文件随仓库提交，Java 类由 Maven 在构建时生成。

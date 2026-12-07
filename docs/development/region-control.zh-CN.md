# Region 控制桥接

[English](region-control.md) | **简体中文**

版本化协议位于 `proto/loom/region/v1/region.proto`。Java 实现位于 `java/region-client`；Go protobuf 文件随仓库提交，Java 类在构建时生成。

## 已实现并测试

- 在有界 RPC 超时内获取、续期和释放 leader 租约。
- 串行化 worker 状态变更，拒绝旧 epoch、过期租约和 standby 写入。
- 准备、加入、激活、完成和中止控制面交接；激活后禁止中止。
- 交接快照包含完整性 checksum，租约时间使用 UTC 规范表示。
- 要求 ShreddedPaper tick 的完整 3×3 Region 范围均具有租约；网络操作不在 tick 线程执行。
- 真实 Go sidecar/Java 集成测试，覆盖九个租约的获取、续期、释放和释放后的 tick 拒绝。

安装 Go、Java 21、Maven 和 Python 3 后执行 `bash scripts/test-region-control.sh`。`bash scripts/test-java-bridge.sh` 单独验证传输 ping。

## 范围与安全限制

`loom-sidecar --node-id <id> --region-store <directory>` 显式启用**单节点开发权威**。它只接受配置节点 ID 的控制请求，gRPC 仅绑定 loopback；不是 coordinator 副本或远程管理 API。

独立 Region 存储无法提供集群范围的 fencing。不能让两个 JVM worker 指向各自的存储，就假定它们能互相排除。双副本 gRPC 交接测试仅验证协议和状态机行为；真正的跨 JVM 交接仍需要共享权威 coordinator 和世界数据同步。

Java `LeaseTable` 是 tick 前保护，不是 Minecraft 异步存储 I/O 的 fencing。当前 ShreddedPaper 接入尚未序列化或复制在线区块、实体、方块实体、玩家或插件状态，不得用于在两个 JVM 上 tick 同一个世界。

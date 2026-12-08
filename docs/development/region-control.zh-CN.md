# Region 控制桥接

[English](region-control.md) | **简体中文**

版本化协议位于 `proto/loom/region/v1/region.proto`。Java 实现位于 `java/region-client`；Go protobuf 文件随仓库提交，Java 类在构建时生成。

## 已实现

- 在有界 RPC 超时内获取、续期和释放 leader 租约。
- 串行化 worker 状态变更，拒绝旧 epoch、过期租约和 standby 写入。
- 准备、加入、激活、完成和中止控制面交接；激活后禁止中止。
- 本地 `--region-store` 路径的交接快照包含完整性 checksum，租约时间使用 UTC 规范表示。
- 要求 ShreddedPaper tick 的完整 3×3 Region 范围均具有租约；网络操作不在 tick 线程执行。
- 通过经过认证的 libp2p stream 由共享 Region 权威提供同一组 RPC；`--region-store` 仅用于单节点开发。

本地单节点路径可用 `bash scripts/test-region-control.sh` 执行，需要 Go、Java 21、Maven 和 Python 3。`bash scripts/test-java-bridge.sh` 单独验证传输 ping。`go test -race ./...` 还运行共享权威状态、认证 QUIC 和三进程测试；它们使用一次性 loopback 端口，并清理临时进程和文件。

## 共享 Region 租约权威

`loom-coordinator serve-region-authority` 启动一个 primary，为整个集群发放 Region 租约。它用 libp2p Peer ID 认证每个 worker，把该身份映射到逻辑 node ID，并拒绝 `node_id` 与认证 peer 不一致的 RPC。它只持久化租约和交接记录，不保存或移动世界数据。

- `--store` 是必需参数，且必须是专用本地目录，不是 `init`、`backup`、`restore` 使用的 coordinator 元数据存储。它保存带 checksum 的 `authority.json` 和独占的 `.authority.lock`；另一个 primary 持有锁时启动失败。这个本地文件锁不是 quorum，也不提供集群范围的 primary 选举。
- `--allow-worker <node-id>=<peer-id>` 可重复且必需。包括交接目标在内，每个 worker 都必须列出；一个 Peer ID 不能代表两个 node ID。
- `--listen` 默认绑定 loopback QUIC 的临时端口。进程输出 `node_id` 和完整的 `listen_addresses`；把其中带 `/p2p/<peer-id>` 的地址原样用作 `--authority`。
- 租约有效期为 1s 到 5m。

## Loopback 配置

以下命令使用合成 ID 和一次性路径，只绑定 loopback 地址。

```sh
go build -o /tmp/loom-demo/bin/loom-coordinator ./cmd/loom-coordinator
go build -o /tmp/loom-demo/bin/loom-sidecar ./cmd/loom-sidecar
go build -o /tmp/loom-demo/bin/loom-transport ./cmd/loom-transport
mkdir -p /tmp/loom-demo/keys /tmp/loom-demo/authority
```

用 sidecar 实际会加载的同一密钥发现每个 worker 的 Peer ID。`loom-transport id` 在需要时创建 Ed25519 身份并输出 JSON：

```sh
/tmp/loom-demo/bin/loom-transport id --identity /tmp/loom-demo/keys/worker-a.key
/tmp/loom-demo/bin/loom-transport id --identity /tmp/loom-demo/keys/worker-b.key
```

启动权威，把合成的逻辑 ID 映射到这些 Peer ID：

```sh
/tmp/loom-demo/bin/loom-coordinator serve-region-authority \
  --identity /tmp/loom-demo/keys/authority.key \
  --store /tmp/loom-demo/authority \
  --listen /ip4/127.0.0.1/udp/0/quic-v1 \
  --allow-worker node-a=<worker-a-peer-id> \
  --allow-worker node-b=<worker-b-peer-id>
```

取一条输出的 `listen_addresses`，例如 `/ip4/127.0.0.1/udp/54321/quic-v1/p2p/<authority-peer-id>`，原样传入。为每个 worker 启动一个 sidecar：

```sh
/tmp/loom-demo/bin/loom-sidecar \
  --identity /tmp/loom-demo/keys/worker-a.key \
  --node-id node-a \
  --authority '<authority-listen-address>' \
  --listen /ip4/127.0.0.1/udp/0/quic-v1 \
  --grpc 127.0.0.1:50051

/tmp/loom-demo/bin/loom-sidecar \
  --identity /tmp/loom-demo/keys/worker-b.key \
  --node-id node-b \
  --authority '<authority-listen-address>' \
  --listen /ip4/127.0.0.1/udp/0/quic-v1 \
  --grpc 127.0.0.1:50052
```

JVM 仍连接各 sidecar 的 loopback gRPC 地址。sidecar 的 `--identity` 必须是 Peer ID 已列入 `--allow-worker` 的密钥，`--node-id` 必须是对应的逻辑 ID。sidecar 启动 JSON 中的 `node_id` 是传输层 Peer ID，不是逻辑 `--node-id`。`--authority` 与 `--region-store` 互斥；使用任一参数时都必须提供 `--node-id`。该 loopback 布局只演示同一主机上的两个 worker；远程 worker 需要可达的权威地址和同一份白名单。

## `--authority` 与 `--region-store`

- `--authority <multiaddr>` 把全部 Region RPC 转发到配置的共享权威。此模式不打开本地存储，也不会回退到本地存储或另一个权威：peer 不在白名单、权威不可达或上游拒绝请求时，RPC 直接失败。
- `--region-store <directory>` 在 sidecar 内嵌单节点开发权威，只接受配置的 node ID，无法 fence 使用其他目录的 sidecar。它不是集群权威。
- 独立存储无法提供集群范围的互斥。两个 JVM 需要互相排除时使用一个共享权威；世界数据交接仍是独立工作。
- 两种模式都只把面向 JVM 的 gRPC 监听绑定到 loopback，都不暴露远程管理 API。

## 仅元数据交接

共享权威交接使用 `Transfer.authority` 携带 Region 和 `drain_until`，不使用 `Transfer.snapshot`；携带 snapshot 的交接会被拒绝。权威只记录控制面计划，不会让目标的世界数据变为最新，因此租约不是数据就绪证明。

在 JVM 侧，通过源 sidecar 调用 `prepareTransfer`，把返回的 `Transfer` 依次交给目标 sidecar 的 `joinTransfer` 和 `activateTransfer`，再通过源 sidecar 调用 `completeTransfer`。`PrepareTransfer` 立即 fence 源、推进 epoch 并持久化计划。`JoinTransfer` 记录目标已加入。只有权威主机的时钟到达 `drain_until`，`ActivateTransfer` 才成功，并在同一 epoch 向目标发放 leader 租约。`CompleteTransfer` 清除计划，不改变目标租约。只有激活前允许 abort。

状态转换由持久化计划决定，请求中的 `activated` 和 `drain_until` 不被信任；修改交接元数据不能提前激活。

`drain_until` 是发给源的最新到期时间。`Release` 不会使它失效：之后新的 `Acquire`（包括其他 worker）仍会以 `FailedPrecondition` 失败，直到该时间过去；交接目标也等待同一个截止时间。leader 租约仍有效时，其 owner 的 `Acquire` 重试会返回已有授权，不会延长它。不要把 release 当作立即可用。

## 范围与安全限制

- 每个专用本地存储只有一个 primary 权威。不存在复制、quorum、自动故障转移或 HA；权威停止后，新租约和续期都会失败，已有授权按到期时间失效。协调器停止后，本地 sidecar 也停止新 Region 的代理服务，避免长连接重连尝试跨越协调器重启。
- 未完成的迁移在源租约到期后也保持 fail-closed。需要精确重试 `Prepare`，或使用保存的匹配计划来 abort 或完成；本阶段没有独立的迁移恢复 API，也不会自动另选 owner。
- 该存储不是备份或复制来源。不得通过复制或恢复它来替代角色元数据或创建第二个 primary，也不得通过网络共享它或把它指向 Region 数据存储。
- 权威信任其主机，并使用主机墙钟计算租约到期和 `drain_until`。请保持各主机时间同步；Java 侧还会用本地时钟加安全余量校验到期时间。
- 共享权威只处理元数据：不传输 NBT、玩家、实体或方块实体状态，也没有数据恢复路径。
- 不是 coordinator 副本、远程管理 API 或共识协议；不得用于在两个 JVM 上 tick 同一个世界，也不适用于生产环境。

共享权威只提供集群范围的租约互斥，不提供世界数据同步。独立 Region 存储无法提供这种互斥；不能让两个 JVM 指向各自的存储，就假定它们能互相排除。Java `LeaseTable` 是 tick 前保护，不是 Minecraft 异步存储 I/O 的 fencing。当前 ShreddedPaper 接入尚未序列化或复制在线区块、实体、方块实体、玩家或插件状态，不得用于在两个 JVM 上 tick 同一个世界。

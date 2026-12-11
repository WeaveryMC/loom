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
- 独立于租约元数据存储和传输不可变 Region checkpoint，并用 checksum 绑定的目标恢复 receipt 作为完成门禁。

本地单节点路径可用 `bash scripts/test-region-control.sh` 执行，需要 Go、Java 21、Maven 和 Python 3。`bash scripts/test-java-bridge.sh` 单独验证传输 ping。`go test -race ./...` 还运行共享权威状态、认证 QUIC、checkpoint 传输、receipt 门禁、大 payload 和三进程测试；它们使用一次性 loopback 端口，并清理临时进程和文件。

## 共享 Region 租约权威

`loom-coordinator serve-region-authority` 启动一个 primary，为整个集群发放 Region 租约。它用 libp2p Peer ID 认证每个 worker，把该身份映射到逻辑 node ID，并拒绝 `node_id` 与认证 peer 不一致的 RPC。它只持久化租约和交接记录，不保存 checkpoint 字节，也不移动世界数据。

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
mkdir -p /tmp/loom-demo/keys /tmp/loom-demo/authority /tmp/loom-demo/checkpoints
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
  --checkpoint-store /tmp/loom-demo/checkpoints/a \
  --allow-worker node-a=<worker-a-peer-id> \
  --allow-worker node-b=<worker-b-peer-id> \
  --listen /ip4/127.0.0.1/udp/0/quic-v1 \
  --grpc 127.0.0.1:50051

/tmp/loom-demo/bin/loom-sidecar \
  --identity /tmp/loom-demo/keys/worker-b.key \
  --node-id node-b \
  --authority '<authority-listen-address>' \
  --checkpoint-store /tmp/loom-demo/checkpoints/b \
  --allow-worker node-a=<worker-a-peer-id> \
  --allow-worker node-b=<worker-b-peer-id> \
  --listen /ip4/127.0.0.1/udp/0/quic-v1 \
  --grpc 127.0.0.1:50052
```

JVM 仍连接各 sidecar 的 loopback gRPC 地址。sidecar 的 `--identity` 必须是 Peer ID 已列入 `--allow-worker` 的密钥，`--node-id` 必须是对应的逻辑 ID。sidecar 启动 JSON 中的 `node_id` 是传输层 Peer ID，不是逻辑 `--node-id`。`--authority` 与 `--region-store` 互斥；使用任一参数时都必须提供 `--node-id`。checkpoint 存储要求 `--allow-worker`，其中必须包含 sidecar 自身 `--node-id` 到其身份 Peer ID 的映射。该 loopback 布局只演示同一主机上的两个 worker；远程 worker 需要可达的权威地址和同一份白名单。

## `--authority` 与 `--region-store`

- `--authority <multiaddr>` 把全部 Region RPC 转发到配置的共享权威。此模式不打开本地存储，也不会回退到本地存储或另一个权威：peer 不在白名单、权威不可达或上游拒绝请求时，RPC 直接失败。
- `--region-store <directory>` 在 sidecar 内嵌单节点开发权威，只接受配置的 node ID，无法 fence 使用其他目录的 sidecar。它不是集群权威。
- 独立存储无法提供集群范围的互斥。两个 JVM 需要互相排除时使用一个共享权威。世界数据通过下文的 checkpoint 路径单独移动；权威从不存储或携带它。
- 两种模式都只把面向 JVM 的 gRPC 监听绑定到 loopback，都不暴露远程管理 API。

## 仅元数据交接计划

共享权威交接使用 `Transfer.authority` 携带 Region 和 `drain_until`，不使用 `Transfer.snapshot`；携带 snapshot 的交接会被拒绝。权威只记录控制面计划，不会让目标的世界数据变为最新，因此租约不是数据就绪证明。

在 JVM 侧，通过源 sidecar 调用 `prepareTransfer`，把返回的 `Transfer` 依次交给目标 sidecar 的 `joinTransfer` 和 `activateTransfer`，再携带 checkpoint ID 通过源 sidecar 调用 `completeTransfer`。`PrepareTransfer` 立即 fence 源、推进 epoch 并持久化计划。`JoinTransfer` 记录目标已加入。只有权威主机的时钟到达 `drain_until`，`ActivateTransfer` 才成功，并在同一 epoch 向目标发放 leader 租约。`CompleteTransfer` 清除计划，不改变目标租约，并受下文的 checkpoint 完成门禁约束。只有激活前允许 abort。

状态转换由持久化计划决定，请求中的 `activated` 和 `drain_until` 不被信任；修改交接元数据不能提前激活。

`drain_until` 是发给源的最新到期时间。`Release` 不会使它失效：之后新的 `Acquire`（包括其他 worker）仍会以 `FailedPrecondition` 失败，直到该时间过去；交接目标也等待同一个截止时间。leader 租约仍有效时，其 owner 的 `Acquire` 重试会返回已有授权，不会延长它。不要把 release 当作立即可用。

## 不可变 checkpoint 存储

`--checkpoint-store <directory>` 为 sidecar 提供独立于共享权威和 Region 存储的本地 checkpoint 存储。每个 checkpoint 具有随机 ID、版本化元数据、256 MiB payload 上限和覆盖 payload 的 SHA-256 checksum。元数据和 payload 不可变，恢复 receipt 单独存放。存储使用独占的 `.checkpoint.lock`，并以不覆盖现有文件的原子方式发布 payload。使用本地目录，不要使用网络共享。这是本地单写者机制，不是分布式共识、复制或 quorum。

仅租约操作可以省略该参数；在共享权威模式下，省略后 `CompleteTransfer` 会以 `FailedPrecondition` 失败。

面向 JVM 的 CheckpointService 只接受 sidecar 配置的 node ID 写入。面向 peer 的服务只在经过认证的 libp2p stream 上运行，并且只接纳白名单 Peer ID。

## 有序 checkpoint 交接

checkpoint 交接是计划内、停止源端的顺序：

1. 源在 Region 写锁内以 `epoch` 捕获并排空 Moonrise，随后 `prepareTransfer` fence 源，在 `epoch + 1` 持久化包含目标和 Region 的计划。
2. 准备完成后，源 JVM 导出绑定 source、target、Region 和 `epoch`（计划 epoch 减 1）的 checkpoint，并保留 checkpoint ID 供完成使用。
3. 目标加入计划，然后通过自己的 sidecar 调用 `getCheckpoint`。该 sidecar 先确认源地址的 Peer ID 与白名单中的计划源一致，再通过 `/loom/checkpoint/0.2.0` 从源 sidecar 拉取 payload。目标在持久化副本前验证元数据、大小和 checksum。
4. `drain_until` 到达后，`activateTransfer` 向目标发放计划 epoch。目标恢复并提交 checkpoint，然后携带 checksum 调用 `confirmRestored`。目标 sidecar 验证本地 payload 并持久化 receipt；后续确认直接返回该 receipt，不重新读取 payload。
5. 源携带 checkpoint ID 调用 `completeTransfer`。仅当持久化 receipt 与 checkpoint ID、计划的 source/target/Region 以及 `epoch = plan epoch - 1` 全部匹配时，源 `RegionProxy` 才向共享权威转发完成请求。缺少 ID 或 receipt 时 fail-closed。

## 恢复 receipt 与完成门禁

receipt 绑定 checkpoint ID、Region、source、target、epoch、payload checksum、创建时间和恢复时间，不能复用于不同 payload 字节或其他计划。重复的目标确认是幂等的，并使用目标持久化的 receipt。源丢失 receipt 时完成操作 fail-closed；目标确认不会重建丢失的源侧 receipt。

source 和 target 必须在完成前一直保留在 `--allow-worker` 中。从源白名单移除 target 会阻止状态查询和完成；从目标白名单移除 source 会阻止拉取和新 receipt。coordinator 在完成时也会重新检查 target 成员资格。完成门禁适用于共享权威模式的 `RegionProxy`；本地 `--region-store` 开发路径不是集群交接。同一次交接的所有 sidecar 必须使用 `/loom/checkpoint/0.2.0`，不接受混用 checkpoint 协议版本。

## 验证证据

loopback 一次性 harness 使用由提交 `f55dcb8` 构建的 ShreddedPaper paperclip（CI 运行 [48399501593](https://github.com/WeaveryMC/ShreddedPaper/actions/runs/48399501593)）和 Loom `21617f2`，已通过多次独立正常双 JVM 运行和一次损坏运行。正常运行的恢复结果为 64 个 chunk、`fixture_verified=true`、`commit_outcome=COMMITTED` 和磁盘 marker，源完成报告 owner `node-b`、epoch 2，退役源写入被 `STALE_DISCARDED` 拒绝；coordinator 停止后提交 probe 返回 `AUTHORIZATION_FAILED`、`marker_absent=true` 和 `authorization_lease_expired=false`。损坏运行在 payload checksum 不匹配时产生 `DATA_LOSS`，目标未恢复，源完成因目标 receipt 缺失而失败，旧 epoch RPC 以 stale 失败，真实源陈旧写入被拒绝；没有报告恢复、完成或写入成功。更早的尝试暴露并修复了问题；只声明上述最终运行。最终运行的两个世界使用同一固定 seed，因为本 Region-only 阶段不迁移 level metadata；结构 NBT 仍严格比较。

随后使用 `85a859b` paperclip 的回归还通过了 A→B→A→B：epoch 依次为 2、3、4，owner 交替，每个目标均恢复 64 个 chunk 并产生真实提交 marker，checkpoint checksum 匹配，每个退休源的写入均被 stale 拒绝。对应的损坏运行再次以 `DATA_LOSS` 拒绝 payload，没有恢复 receipt 或源完成，并拒绝了真实的源 stale 写入。

提交 `80f3cd9`（CI [48572305237](https://github.com/WeaveryMC/ShreddedPaper/actions/runs/48572305237)）上的在线不重叠 tick runner 匹配了 Region 100,100 与 104,100 的 24 组 post-admission tick，通过双进程屏障确认重叠，两个节点均在 epoch 1 延长 expiry，竞争和未分配 Region 被拒绝且没有 chunk-system crash，并在 sidecar/coordinator 故障后产生真实的 `AUTHORIZATION_FAILED/REGION_CLOSED` Moonrise 结果且没有磁盘 marker。继承套件为 147 个测试、107 个已知失败，没有 Loom focused 测试失败。cleanup 返回 0。

这些证据仅限本地/loopback。它不证明公网/NAT 行为、生产就绪、持续 WAL、玩家或插件迁移、自动故障转移、零 RPO/RTO 或拜占庭证明。ShreddedPaper 的 Test 步骤仍因继承测试套件失败（114 个测试、107 个已知 `minecraft:max_health` 初始化失败）；`loom-control` 测试任务已运行，Build 和 Upload 成功不代表测试通过。

## 范围与安全限制

- 每个专用本地存储只有一个 primary 权威。不存在复制、quorum、自动故障转移或 HA；权威停止后，新租约和续期都会失败，已有授权按到期时间失效。协调器停止后，本地 sidecar 也停止新 Region 的代理服务，避免长连接重连尝试跨越协调器重启。
- 未完成的迁移在源租约到期后也保持 fail-closed。需要精确重试 `Prepare`，或使用保存的匹配计划来 abort 或完成；本阶段没有独立的迁移恢复 API，也不会自动另选 owner。
- 该存储不是备份或复制来源。不得通过复制或恢复它来替代角色元数据或创建第二个 primary，也不得通过网络共享它或把它指向 Region 数据存储。
- 权威信任其主机，并使用主机墙钟计算租约到期和 `drain_until`。请保持各主机时间同步；Java 侧还会用本地时钟加安全余量校验到期时间。
- 共享权威只处理元数据：不传输 NBT、玩家、实体或方块实体状态，也没有数据恢复路径。checkpoint 字节只在 sidecar 之间传输，不经过权威。
- checkpoint 交接是计划内、停止源端的操作。它不是持续 WAL/world-store 复制、自动故障转移、玩家或插件迁移，也不承诺零 RPO/RTO。它不提供 NAT 证明，也不提供远程 JVM 已执行恢复和提交的拜占庭证明。
- checkpoint 存储是本地单写者。目录锁和原子发布不提供共识、复制或 quorum；主机或磁盘丢失会丢失该副本。目标 receipt 是白名单节点做出的经过认证的断言，不是 Minecraft 已执行的证明。
- 已在 loopback 上使用一次性世界和 ShreddedPaper paperclip 执行双 JVM 集成，包括目标恢复、receipt 门禁、提交授权和损坏拒绝。公网/NAT 传输、生产运行、持续 WAL、玩家/插件迁移、自动故障转移、零 RPO/RTO 和拜占庭证明仍未验证。
- 不是 coordinator 副本、远程管理 API 或共识协议。只有不重叠的 Region footprint 可以并发 tick；不支持并发 tick 同一 Region 或重叠 footprint，本原型也不适用于生产环境。

共享权威只提供集群范围的租约互斥，不提供世界数据同步。独立 Region 存储无法提供这种互斥；不能让两个 JVM 指向各自的存储，就假定它们能互相排除。checkpoint 路径通过经过认证的目标拉取和恢复 receipt 移动一个已停止的 Region，loopback 一次性 harness 已执行该路径（包括提交边界）。普通在线 tick 使用同一权威，并通过完整 footprint、runtime 自己的 authorizer、close generation 和 tick 固定 epoch 在 Moonrise 提交边界实施 fencing。它仍不是持续复制、自动故障转移、公网/NAT 证明或生产就绪。独立世界目录不会因此成为共享 world-store，也不提供跨 Region 实体、玩家、level metadata 或插件一致性。

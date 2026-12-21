# Region P2P 同步

[English](region-sync.md) | **简体中文**

M2 传输现在支持可靠的应用层 stream、请求半关闭、快照拉取和有序增量同步。

本页描述早期 development blob 同步协议，不是实时 Minecraft NBT checkpoint 协议。当前 ShreddedPaper 集成和 `/loom/checkpoint/0.2.0` 交接请参阅 [Region 控制桥接](region-control.zh-CN.md)、[Region checkpoint](region-checkpoint.zh-CN.md) 和 [ADR 0009](../adr/0009-online-region-tick-fencing.zh-CN.md)。

## 协议

`/loom/region/0.1.0` 支持：

- `snapshot`：获取指定 epoch 的完整 Region 快照。
- `updates`：获取指定 sequence 之后的连续更新。

迁移中的快照、旧 epoch 和序号缺口都会被拒绝。响应使用有大小上限的 JSON。恢复必须先进入 standby，再应用后续更新。

## 启动 Region 服务端

先使用 `loom-region` 获取 Region 并写入，再执行：

```sh
go run ./cmd/loom-region-sync serve \
  --node-id node-a --store /tmp/loom-a \
  --identity /tmp/loom-a/server.key \
  --listen /ip4/0.0.0.0/udp/45001/quic-v1
```

输出包含以 `/p2p/<node-id>` 结尾的完整 peer multiaddress。

## 获取快照

```sh
go run ./cmd/loom-region-sync fetch \
  --identity /tmp/loom-b/client.key \
  --peer '<完整-peer-multiaddress>' \
  --region overworld:2:-3 --operation snapshot --epoch 1
```

使用 `--operation updates --sequence 1` 只获取 sequence 1 之后的更新。`--key chunk-a` 可读取单个区块。

## 恢复并追赶

```sh
go run ./cmd/loom-region-sync restore \
  --node-id node-b --store /tmp/loom-b \
  --identity /tmp/loom-b/client.key \
  --peer '<完整-peer-multiaddress>' \
  --region overworld:2:-3 --epoch 1
```

`restore` 会先获取快照并进入 standby，再应用快照序号之后的全部更新，不授予 leader 权限。

## Relay 与打洞

`serve` 和 `fetch` 都支持重复的 `--relay` 参数和 `--hole-punch`，行为与现有静态 relay 预约循环/DCUtR 传输一致。

## 当前限制

- 本 development 协议本身不集成 ShreddedPaper/NMS，也不提供实时世界一致性；当前 NBT 集成是独立实现。
- 尚未实现自动重连和订阅恢复；`restore` 是显式操作。
- 不支持 quorum 或零 RPO。
- 生产 tick 调度、实体同步和插件兼容是后续独立工作。

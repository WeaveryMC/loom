# Region 所有权与恢复

[English](region-ownership.md) | **简体中文**

M2 基础实现了 Region 单写者、lease/epoch fencing、tick 边界交接、持久化快照、有序更新和只读区块缓存。

## 不变量

- 每个 Region 同时只有一个权威 owner。
- 有效 owner 必须持有未过期 lease 和匹配的 epoch。
- 开始交接后，源立即停止写入。
- 目标以 standby 加入，并以 `epoch + 1` 激活。
- 源完成后进入 follower，旧 owner 和旧 epoch 不能继续写入。
- 只有目标激活前才能 abort。
- 检查点和 JSONL 更新日志带 checksum，并原子替换。
- 缓存仅在 epoch 匹配时有效，所有权变化时失效。

这是单主恢复机制，不是共识协议或零数据丢失保证。

## 基本命令

在源上获取所有权并写入：

```sh
go run ./cmd/loom-region acquire \
  --node-id node-a --store /tmp/loom-a \
  --region overworld:2:-3 --lease 1m

go run ./cmd/loom-region write \
  --node-id node-a --store /tmp/loom-a \
  --region overworld:2:-3 --key chunk-a --data one
```

开始并加入交接：

```sh
go run ./cmd/loom-region begin-transfer \
  --node-id node-a --store /tmp/loom-a \
  --region overworld:2:-3 --target node-b \
  --out /tmp/region-transfer.json --lease 1m

go run ./cmd/loom-region join-transfer \
  --node-id node-b --store /tmp/loom-b \
  --region overworld:2:-3 --migration /tmp/region-transfer.json
```

在目标上激活，在源上完成：

```sh
go run ./cmd/loom-region activate-transfer \
  --node-id node-b --store /tmp/loom-b \
  --region overworld:2:-3 --migration /tmp/region-transfer.json

go run ./cmd/loom-region complete-transfer \
  --node-id node-a --store /tmp/loom-a \
  --region overworld:2:-3 --migration /tmp/region-transfer.json
```

源必须使用 `activate` 更新后的文件，其中包含 `activated: true`。

## 恢复

`FileStore` 为每个 Region 保存 `snapshot.json` 和 `updates.jsonl`。`UpdatesSince` 要求指定序号之后的数据连续。`ApplyUpdate` 只接受当前 epoch 和下一个 sequence，旧 epoch 和序号缺口都会被拒绝。

只读 `Cache` 使用 epoch 和 sequence 校验。`Fetch` 只接受请求 epoch 的快照，`InvalidateRegion` 清理该 Region 的全部缓存。

## 当前限制

- 尚未集成 ShreddedPaper/NMS。
- 尚未实现 P2P Region 同步协议，迁移文件由操作者传输。
- 不支持 quorum、自动故障转移或零 RPO。
- 生产 tick 调度、实体同步和插件兼容是后续独立工作。

# Coordinator 备份与迁移

[English](coordinator-migration.md) | **简体中文**

单主 coordinator 现在支持带 checksum 的元数据快照、原子备份恢复，以及带 term fencing 的计划 leader 迁移。

## 保证

- 源在迁移准备成功后立即停止写入。
- 目标以 standby 加入，并以 `term + 1` 激活为 leader。
- 目标激活后，源以 follower 完成迁移。
- 旧 leader 和旧 term 不能继续写入。
- 只有目标激活前才能 abort；激活后禁止回退出双主。
- 元数据和迁移文件经过校验，并以 `0600` 权限原子替换。

这不是共识协议或自动故障转移，而是显式的单主计划交接。

## 备份与恢复

```sh
go run ./cmd/loom-coordinator backup \
  --node-id node-a --store /tmp/loom-a.json \
  --out /tmp/loom-backup.json

go run ./cmd/loom-coordinator restore \
  --node-id node-b --store /tmp/loom-b.json \
  --in /tmp/loom-backup.json
```

早于当前 term 的备份会被拒绝。恢复后一律进入 standby，只有明确执行 `promote` 或迁移 `activate` 才能升级为 leader。

```sh
go run ./cmd/loom-coordinator promote --node-id node-b --store /tmp/loom-b.json
```

## 计划迁移

初始化源并按需应用角色配置：

```sh
go run ./cmd/loom-coordinator init --node-id node-a --store /tmp/loom-a.json
go run ./cmd/loom-coordinator update \
  --node-id node-a --store /tmp/loom-a.json \
  --config examples/coordinator/desired.json
```

在源上准备迁移：

```sh
go run ./cmd/loom-coordinator prepare \
  --node-id node-a --store /tmp/loom-a.json \
  --target node-b --out /tmp/migration.json
```

将 `/tmp/migration.json` 传到目标并执行：

```sh
go run ./cmd/loom-coordinator join \
  --node-id node-b --store /tmp/loom-b.json \
  --migration /tmp/migration.json

go run ./cmd/loom-coordinator activate \
  --node-id node-b --store /tmp/loom-b.json \
  --migration /tmp/migration.json
```

在源上使用激活后的迁移文件完成交接：

```sh
go run ./cmd/loom-coordinator complete \
  --node-id node-a --store /tmp/loom-a.json \
  --migration /tmp/migration.json
```

源必须使用 `activate` 更新后的文件，因为其中带有 `activated: true`。

## 激活前中止

```sh
go run ./cmd/loom-coordinator abort \
  --node-id node-a --store /tmp/loom-a.json \
  --migration /tmp/migration.json
```

目标激活后，abort 会被拒绝，新 leader 继续保持权威。

## 当前限制

- 迁移文件目前由操作者传输，认证传输是独立任务。
- 不支持多数派选举、quorum 存储或双节点自动故障转移。
- 元数据只保存在各 coordinator 本地，不代表已实现 world-store 复制协议。

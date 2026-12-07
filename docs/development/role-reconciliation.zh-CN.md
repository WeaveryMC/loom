# 角色协调概念验证

[English](role-reconciliation.md) | **简体中文**

角色协调器根据声明式配置计算角色计划，并将其应用到 dry-run executor，不会启动或停止真实服务。

## 支持的操作

- `start`：新的节点/角色分配。
- `stop`：期望状态中已删除的分配。
- `replace`：先停止旧 generation，再启动新 generation。
- `renew-lease`：续租而不重启角色。
- `keep`：分配保持不变。
- `reject`：拒绝旧数据或无效数据，不影响已接受的分配。

一个分配被拒绝时，无关角色仍会继续协调。替换时先停止旧 generation，再启动新 generation；如果新实例启动失败，不会把已停止的旧实例错误标记为活跃。

## 规则

- `config_version` 不能回退。
- 同一节点/角色的 generation 不能回退。
- epoch 不能回退，且不能在一个 generation 内变化。
- 租约到期时间只能向后延长，且必须晚于评估时间。
- 已接受角色如果租约到期，必须停止，除非由有效的新 generation 替换。
- 重复的节点/角色分配无效。

## 运行示例

```sh
go run ./cmd/loom-agent plan \
  --config examples/roles/desired.json \
  --current examples/roles/current.json \
  --at 2026-11-30T12:00:00Z
```

示例会替换 coordinator、启动 worker 和共享 standby 容量，并停止旧 observer。输出包含操作、结果快照和 dry-run 效果。

## 拒绝旧 generation

```sh
go run ./cmd/loom-agent plan \
  --config examples/roles/stale.json \
  --current examples/roles/stale-current.json \
  --at 2026-11-30T12:00:00Z
```

旧 coordinator 会被拒绝，但无关 worker 仍会启动。

## 当前限制

- 目前只有 dry-run executor。
- 尚无持久化快照后端或真实服务启动器。
- 本包不实现 coordinator 选举、Region 所有权或 world-store 复制。

# Player-session store 备份、校验与恢复 Runbook

本 Runbook 覆盖 coordinator 独立的 player-session store
（`<player-session-store>/sessions.db`），其中保存 player-session 归属记录与
latest/previous 玩家数据快照。它**不覆盖** coordinator metadata JSON、Region
authority store 或 WorldStore journal；这些状态需要单独备份并保持时间窗口一致。

## 部署假设与 RPO

当前 M2/M3 部署由 node-b 作为强 coordinator（没有自动的 `sessions.db` HA/
failover）。coordinator 需要保持在线，因此定时备份走 **运行中 coordinator 内部
的 bbolt 读事务**，不停止写入：

- **在线备份 RPO**：一个备份间隔（默认 `1h`，可配置）。coordinator 磁盘丢失时，
  最多丢失最近一次成功备份之后的写入。
- **异机 RPO**：备份目录复制到其他主机/对象存储的周期；必须成对复制 `.db` 与
  `.meta.json`，只复制其中一个不是可用备份。
- **离线备份 RPO**：停服前已完成的写入为零丢失；停服只用于人工/取证备份或恢复。

备份只保证 bbolt 快照内部一致，不保证 `sessions.db` 以外的世界/玩家数据一致；
WorldStore/journal、coordinator metadata 与 authority 状态应在同一事故窗口配合恢复。

## 在线定时备份（node-b 不停机推荐）

在 `loom-coordinator serve-region-authority` 上启用：

```sh
loom-coordinator serve-region-authority \
  --store <region-authority-dir> \
  --player-session-store <player-session-root> \
  --coordinator-metadata <metadata.json> \
  --player-session-backup-dir <backup-dir> \
  --player-session-backup-interval 1h \
  --player-session-backup-retention 24
  # ... 其他既有参数 ...
```

- coordinator 启动后立即备份一次，之后每个 interval 备份一次。
- coordinator 在生命周期内持有 store 路径锁 `<player-session-root>/.sessions.lock`
  （`session.Open`）；restore 在 staging/安装前获取同一把锁，因此 coordinator 无法
  对正在恢复的目标启动（即使目标文件尚不存在）。旧目标文件与 staged 快照 inode 在
  安装期间也分别持有排他 flock；快照 inode 的锁跟随原子 rename，并保持到 restore 返回。
- 每次备份在 **一个 bbolt 读事务**（`Tx.WriteTo`）内完成，coordinator 继续服务
  写入；bbolt 会保留该读事务引用的旧页，写入不被停止，但快照期间会额外占用少量
  磁盘空间与备份 I/O。
- 每次备份先写临时文件、fsync，再原子重命名为
  `<backup-dir>/sessions-<UTC timestamp>.db` 与 sidecar
  `sessions-<UTC timestamp>.db.meta.json`；文件/目录权限为 0600/0700。
- retention 保留最新 `--player-session-backup-retention` 份（1..1000），删除更旧的
  `.db`+ `.meta.json` 对。异机复制仍需运维执行。
- 备份失败写 **stderr** 日志并在下个 interval 重试，不会使 coordinator 退出；
  失败的备份不会推进 RPO。
- 启动时会探测备份目录；不可写/非法目录会写 stderr（`player-session online backup directory check failed`），
  coordinator 仍启动并按 interval 重试。
- `--player-session-backup-dir` 必须配合 `--player-session-store`；
  `--player-session-backup-interval` 必须为正数；
  `--player-session-backup-retention` 必须为 1..1000。

建议外部定时任务在每次备份后复制整个备份目录到异机/对象存储，并用
`verify-player-sessions` 校验最新一对备份；备份包含玩家数据快照，需加密/访问控制。

## 离线备份（人工/维护前）

```sh
# 1. 先优雅停止 coordinator，然后：
loom-coordinator backup-player-sessions \
  --store <player-session-root-or-sessions.db> \
  --output /var/backups/loom/sessions-manual.db
```

- `--store` 支持 store 目录（解析为 `sessions.db`）或 `sessions.db` 文件本身。
- 该命令以 bbolt **只读共享锁**（`LOCK_SH`）打开数据库，并在一个读事务内生成快照。
  运行中的 coordinator 持有 bbolt 排他写锁，因此命令会在约 1s 锁超时后失败并提示
  “coordinator must be stopped”，不会留下输出；不存在不安全的裸文件拷贝。
- 默认拒绝覆盖已有输出/metadata；只有显式 `--overwrite` 才允许。建议使用带时间戳
  的新文件名。
- online/offline backup 都会拒绝等于 live 源数据库、其相对路径别名、symlink/hard-link
  别名的 output/metadata 路径（绝对路径 + `os.SameFile` 检查），不受 `--overwrite` 影响。
- `--overwrite` 替换旧备份对时会先暂存新文件、把旧对移到临时路径；安装/metadata/fsync
  失败则按字节恢复旧备份对，避免半替换或丢失。
- 成功时 stdout 输出 metadata JSON、退出码 0；失败写 stderr、退出码 1（CLI 约定）。

## 校验

```sh
# 校验备份对（大小/checksum、bbolt 可读性、schema 与记录）
loom-coordinator verify-player-sessions --backup /var/backups/loom/sessions-manual.db

# 校验离线 sessions.db（coordinator 必须已停止）
loom-coordinator verify-player-sessions --store <player-session-root-or-sessions.db>
```

`verify-player-sessions --backup` 读取 sidecar（默认 `<backup>.meta.json`，或
`--metadata <file>`），只读打开 bbolt，验证六个必需 bucket、session 记录、
player-data 记录与快照 checksum、bucket 条目计数，并比对 metadata `bolt_tx_id` 与快照
事务 ID。文件大小与 SHA-256 在持有只读共享锁期间计算，避免 schema 校验与 hash 之间
被并发 writer 修改。`source`/`mode` 为辅助来源字段（不做内容校验）。截断/损坏、缺少或
非法 metadata、非 bbolt 文件、未知 schema 版本、记录不一致都会被拒绝。成功输出 JSON
verification 并退出 0；任何失败退出 1。

## 恢复 Runbook（coordinator 必须已停止）

严禁对运行中的 `sessions.db` 执行恢复。restore 会强制检查：先获取 coordinator 同样
遵守的 `<target-dir>/.sessions.lock` 路径锁（`session.Open` 要求），因此运行中的
coordinator 或另一个 restore 会使恢复立即失败且不修改目标。使用 `--replace` 时还会在
移走旧目标前对其文件取得排他 flock。不带 `--replace` 时，已存在的目标会被拒绝覆盖。
backup 路径不得等于 target 路径及其 symlink/hard-link 别名。

```sh
# 1. 停止 coordinator（SIGTERM/控制台 stop），确认进程消失。
# 2. 先保留故障库与证据。
cp -a <player-session-root>/sessions.db /var/backups/loom/sessions-failed-$(date -u +%Y%m%dT%H%M%SZ).db
# 3. 先校验选定的备份对。
loom-coordinator verify-player-sessions --backup <backup.db>
# 4. 恢复到原 store 路径。restore 会再次校验备份，验证临时快照，把旧库移到
#    sessions.db.pre-restore-<timestamp>，再原子安装备份。
loom-coordinator restore-player-sessions \
  --backup <backup.db> \
  --store <player-session-root> \
  --replace
# 5. 离线校验恢复后的 store。
loom-coordinator verify-player-sessions --store <player-session-root>
# 6. 用相同 --player-session-store / --coordinator-metadata 启动 coordinator，
#    在受控测试中确认玩家登录、Query/Claim/Takeover 行为。
```

不带 `--replace` 的 `restore-player-sessions` 只能恢复到新目标（适合 staging/取证）。
staged 快照在安装前已验证，其 inode 在原子 rename 期间持有排他 flock；该 inode 锁与
路径锁保持到 restore 返回，因此针对目标启动的 coordinator 会在路径锁（旧版二进制则在
bbolt/文件锁）上失败，不会与最终安装竞态。若目标开始时不存在但在 staging 期间出现，
restore 拒绝覆盖。安装后目录 fsync 失败时，restore 尝试删除新目标并移回 previous target；
`.pre-restore-*` 文件也保留用于人工回滚。旧文件不会被原地覆盖。

退出码：0 成功（stdout 输出 JSON 结果）；1 校验/锁/IO 错误（错误写 stderr）。
成功 restore JSON 包含 `target_path`、`backup_path`、`previous_target_path`（替换时）、
`sha256`、`size_bytes`、`bucket_records` 与备份 metadata。

### 恢复后回滚

再次停止 coordinator，然后用保留的 `sessions.db.pre-restore-<timestamp>` 按相同离线
流程恢复，或选择另一份已校验备份重新执行 restore。任何情况下都不要覆盖运行中
coordinator 的数据库。

## 备份产物格式

- 备份载荷：普通 bbolt 数据库快照（可直接作为 `sessions.db` 恢复）；不额外封装、
  不压缩、不加密。
- Sidecar JSON：`format_version=1`、`created_at`（UTC RFC3339Nano）、`source`、
  `mode`（`online_read_tx` 或 `offline_read_only`）、`size_bytes`、`sha256`、
  `bolt_tx_id`、`session_record_format_version=1`、
  `player_data_format_version=2`，以及六个 session bucket 的 `bucket_records` 条目计数。
  `bolt_tx_id` 会与 bbolt 快照事务 ID 交叉校验；`source`/`mode` 为辅助来源信息。
- checksum 绑定备份文件的精确字节；必须同时保管/校验 `.db` 与 `.meta.json`。
- 本工具不加密备份；请用 0600/0700 权限保护，并在异机存储加密/限制访问。

## 演练与监控清单

- 告警：coordinator stderr 出现 `player-session online backup failed` 或
  `player-session online backup directory check failed`；备份目录最新 `.db` 超过 2 倍
  interval 未更新。
- 定期把最新一对备份复制到异机并执行 `verify-player-sessions`。
- 每季度在非生产主机演练：校验备份 → 恢复到临时目录 → 校验 store → 用恢复后的
  store 在隔离环境启动 coordinator 并运行 player-session 测试。
- 记录恢复结果与实际达到的 RPO（最新备份时间与事故时间之差）。

## 实现状态

备份/校验/恢复子命令和 coordinator 的在线定时备份参数在本分支实现。命令不会联网
访问运行中的 coordinator，也不会修改 live 数据库。本任务不改变真实 NAS node-b
部署；部署、CI 与真实验收由 captain 负责。

# 多存储备份、恢复与演练 Runbook（coordinator 状态与节点世界数据）

**简体中文** | [English](backup-restore-runbook.md)

本 runbook 覆盖 4 节点部署（node-a..node-d，node-b 运行唯一的强 coordinator）中
需要备份的全部 Loom 状态：

- player-session store（`sessions.db`：玩家会话归属记录与玩家数据快照）；
- coordinator 元数据（placements，`metadata.json`）；
- Region authority 租约存储（`leases/`）；
- WorldStore journal（`journal/worldstore.db`，含 chunk/entity/POI 与 WorldData 的
  `level.dat` / SavedData 记录）；
- 各节点本地世界目录（`level.dat`、`data/*.dat` SavedData、`region/`、`entities/`、
  `poi/`、`players/` 等）；
- 节点密钥与配置。

`sessions.db` 单存储的备份/校验/恢复工具细节（flags、锁语义、metadata schema、退出码）
见 [player-sessions-backup.zh-CN.md](player-sessions-backup.zh-CN.md)（PR #55，已合入 main）。
本 runbook 关注：生产备份频率/保留、跨存储对齐归档、校验、整组恢复顺序、监控告警，以及
4 节点真实 NAS 演练步骤和验收标准。

## 部署假设与边界

- node-b 是唯一强 coordinator，没有自动 `sessions.db`/WorldStore HA 或自动 failover；
  磁盘/主机丢失后靠备份恢复。cluster 只有一个 coordinator 进程写这些存储。
- coordinator 必须保持在线（服务玩家），因此只有 `sessions.db` 提供在线定时备份
  （coordinator 进程内 bbolt 读事务）。其余存储没有在线备份工具，只能在维护窗口停服后
  做对齐的全量归档。
- 在线 `sessions.db` 快照只保证 bbolt 内部一致，不保证与 `journal/worldstore.db`、
  `leases/`、`metadata.json` 或节点世界目录处于同一时间点；整组一致恢复需要停机全量归档。
- 下文 `<root>` 表示部署方选定的运行根目录；示例部署布局：
  `<root>/leases/`、`<root>/journal/`、`<root>/player-sessions/`、`<root>/metadata.json`、
  `<root>/keys/`、各节点 `<root>/server-a..d/`。二进制、jar 可重新部署，但版本与 sha256
  必须记录在归档清单中。
- 备份目录不能放在会被清理/随重启丢失的路径（例如 `/tmp`、临时 run 目录、tmpfs）；
  必须放在持久卷，并与 `<root>` 不同卷优先。

## 1. 状态清单与备份方式

| 状态 | 位置（示例布局） | 作用/权威 | 备份方式 | 关键约束 |
| --- | --- | --- | --- | --- |
| player-session store + 玩家数据快照 | node-b `<root>/player-sessions/sessions.db`（运行中带 `.sessions.lock`） | 玩家会话状态机、latest/previous player-data 快照 | 在线周期（`--player-session-backup-dir`）；维护窗口离线 `backup-player-sessions` | 只能经工具打开；停服前禁止裸拷贝 live 文件 |
| coordinator 元数据 | node-b `<root>/metadata.json` | Region placement（owner/generation/state）；authority 据此授权 | 全量归档；`loom-coordinator backup --node-id <id> --store <metadata.json> --out <file>` | `restore` 后为 `standby`，需要 `promote` 才回 `leader`；旧于当前 term 的备份会被拒绝 |
| Region authority store | node-b `<root>/leases/`（`<world>/<x>_<z>/authority.json`、`.authority.lock`、`.world-store-binding.json`） | Region lease、epoch、写栅栏授权 | 停机后随全量归档 tar/`cp -a` | 必须与 `journal/` 同一归档成对恢复 |
| WorldStore journal | node-b `<root>/journal/worldstore.db`（bbolt） | 共享 chunk/entity/POI 及 WorldData 记录；与 `<root>/leases/.world-store-binding.json` 配对（该文件位于 authority store 根，不在 `journal/`） | 停机后随全量归档 tar/`cp -a` | 仅 coordinator 停止后可复制；恢复时与 `leases/` 同档成对 |
| 节点本地世界目录 | 各节点 `<root>/server-a..d/world/`（`level.dat`、`data/*.dat`、`region/`、`entities/`、`poi/`、`players/` …） | 本地世界文件与玩家三文件；启用 WorldData/在线 WorldStore 时部分内容是 journal 的本地缓存，但 `level.dat`/SavedData/玩家文件仍需保护 | 优雅停服后随全量归档 tar | 与 coordinator 状态同窗口；不要在 JVM 运行时打包 |
| 配置 | `<root>/server-*/{server.properties,shreddedpaper.yml,bukkit.yml}`、`config/paper-global.yml`、`start-*.sh` | 启动与行为配置（如 WorldData、io-threads、批量提交） | 随全量归档；另记录 flags/sha256 | 配置变更后新增一次全量归档 |
| 密钥/身份 | node-b `<root>/keys/`（`coordinator.key`、`node-b-supervisor` 等）、relay/identity 目录 | libp2p 身份、relay ACL、worker allowlist、SSH 监督 | 随全量归档；单独加密保管 | 属敏感材料；丢失 `coordinator.key` 会改变 peer id，relay ACL/allowlist 失效 |

## 2. 生产备份策略（频率、保留、RPO）

### 2.1 `sessions.db` 在线周期备份（推荐配置）

在 node-b 的 coordinator 启动参数中启用（保持原有 flags 不变）：

```sh
loom-coordinator serve-region-authority \
  --store <root>/leases \
  --world-store <root>/journal \
  --player-session-store <root>/player-sessions \
  --coordinator-metadata <root>/metadata.json \
  --player-session-backup-dir <PERSISTENT_BACKUP_ROOT>/player-sessions \
  --player-session-backup-interval 1h \
  --player-session-backup-retention 24 \
  # ... 原有 --identity / --listen / --relay / --allow-worker 等 flags ...
```

- `<PERSISTENT_BACKUP_ROOT>` 必须是持久卷上的私有目录（0700）；不要用 `/tmp` 或一次 run
  的临时目录。
- 启动后立即备份一次，此后每个 interval 一次；写成
  `sessions-<UTC timestamp>.db` + `sessions-<UTC timestamp>.db.meta.json` 文件对
  （0600）。只保留最新 `retention` 对（1..1000）；默认 24 对 ≈ 24 小时在线历史。
- 写入不被停止；备份读事务期间 bbolt 保留旧页，会临时多占磁盘与备份 I/O。
- 失败写 stderr（`player-session online backup failed: ...`）并在下个 interval 重试，
  **不会**终止 coordinator，也**不会**推进 RPO；备份目录检查失败写
  `player-session online backup directory check failed: ...`，coordinator 仍启动并重试。
- 正常日志：`player-session online backup enabled dir=... interval=... retention=...`、
  `player-session online backup complete mode=online_read_tx size=... sha256=...`。

### 2.2 异机复制与保留

- 复制整个备份目录（`.db` 与 `.meta.json` 必须成对；只复制一个文件不是可用备份）到
  独立主机/对象存储；频率：跟随在线备份（至少每小时）或每天一次。
- 建议异机保留：每日 7 份 + 每周 4 份（按合规要求调整）；备份含玩家数据快照，
  工具不加密，异机副本必须加密并限制访问。
- 每天在异机上执行一次校验并记录：

```sh
loom-coordinator verify-player-sessions --backup <offhost>/sessions-<UTC>.db
```

- 副本不要与 `<root>` 同盘同卷（node-b 磁盘故障时要能恢复）。

### 2.3 停机对齐全量归档（维护窗口）

- **频率**：至少每日一次低峰窗口；任何升级、placement 变更、迁移演练、配置变更前必须
  额外做一次。
- **保留**：每日 7 份 + 每周 4 份（或更长）；每份都包含 §1 全部状态和清单。
- **内容**：`leases/`、`journal/`、`metadata.json`、`keys/`（如有）、`sessions.db` 的
  离线备份对（`backup-player-sessions`）、四节点 `world/` 与配置；加 `VERSIONS.txt` 与
  `MANIFEST.sha256`。
- 归档时所有进程已停止（见 §3.1），因此是同一时间点的对齐快照。

### 2.4 RPO/RTO 汇总

| 场景 | 丢失范围 | RPO |
| --- | --- | --- |
| node-b `sessions.db` 损坏/误删（磁盘正常） | 最近一次成功在线备份之后的会话/玩家数据写入 | ≤ `--player-session-backup-interval`（默认 1h） |
| node-b 主机/存储整体丢失 | 最近一次异机全量归档之后的所有状态；`sessions.db` 可用异机在线备份副本补到最近一次成功在线备份 | ≤ max(全量归档间隔, 异机复制间隔) |
| 某节点本地 `world/` 丢失 | 最近一次全量归档之后的本地世界文件变化 | ≤ 全量归档间隔 |
| 备份失败 | 失败的那次不推进 RPO；需告警并在下个周期重试 | 同上次成功备份 |

RTO 以演练实测为准（恢复归档 + 校验 + 启动 + 验证）；建议演练目标 ≤ 30–60 分钟，
并在每次演练中记录实际 `rto_seconds` / `rpo_seconds`。

## 3. 对齐全量备份步骤（协调器必须停止）

### 3.1 停止顺序

1. node-b `loom-failover` supervisor（`failover.pid`）；
2. 各节点 JVM：经 console 发送 `stop`，等待进程退出（优雅停服会保存 WorldData/玩家并
   flush WorldStore）；超时才可考虑 kill，并在记录中标注；
3. 各节点 sidecar（SIGTERM，等待退出）；
4. node-b coordinator（SIGTERM，等待退出）；
5. 确认四节点无残留进程：`pgrep -af 'loom-coordinator|loom-sidecar|loom-failover|paperclip.jar'`。

不要在 coordinator 运行时复制 `journal/worldstore.db` 或 `sessions.db` 裸文件；不要在
JVM 运行时打包 `world/`。

### 3.2 采集（示例）

```sh
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
BACKUP=/var/backups/loom/fullset-$STAMP   # 持久卷、0700
ROOT=/path/to/root                          # 部署运行根目录

# --- node-b ---
umask 077                                   # 备份树含玩家数据/世界文件，必须私有
mkdir -p "$BACKUP/coordinator" "$BACKUP/player-sessions"
# coordinator 状态逐文件清单（供 D3 解包 staging 后逐文件比对）：
( cd "$ROOT" && { find leases journal metadata.json -type f 2>/dev/null || true; } | sort \
    | while IFS= read -r f; do sha256sum "$f"; done ) > "$BACKUP/coordinator-state.files.sha256"
tar -C "$ROOT" -czf "$BACKUP/coordinator/coordinator-state.tar.gz" leases journal metadata.json
[ -d "$ROOT/keys" ] && cp -a "$ROOT/keys" "$BACKUP/coordinator/keys"
loom-coordinator backup-player-sessions \
  --store "$ROOT/player-sessions" \
  --output "$BACKUP/player-sessions/sessions.db"   # 生成 sessions.db + sessions.db.meta.json

# --- node-a .. node-d（每台执行；<x> 为该节点角色 a/b/c/d）---
umask 077
mkdir -p "$BACKUP"
# 节点世界/配置逐文件清单（供 D3 解包 staging 后逐文件比对）：
( cd "$ROOT" && { find server-<x>/world server-<x>/server.properties server-<x>/shreddedpaper.yml \
    server-<x>/bukkit.yml server-<x>/config -type f 2>/dev/null || true; } | sort \
    | while IFS= read -r f; do sha256sum "$f"; done ) > "$BACKUP/world-node-<x>.files.sha256"
tar -C "$ROOT" -czf "$BACKUP/world-node-<x>.tar.gz" \
  server-<x>/world server-<x>/server.properties server-<x>/shreddedpaper.yml \
  server-<x>/bukkit.yml server-<x>/config
```

说明：
- `backup-player-sessions` 会再次以只读模式打开 store 并生成带 sidecar 的快照；若
  coordinator 未停会因锁失败且不产生输出。
- `tar` 内保持 0600 文件权限；`keys/` 属敏感数据，打包/传输需加密。
- 采集前 `umask 077`（并在归档根执行 §3.3 的 `chmod -R go-rwx`）使备份树私有：目录 0700、
  文件 0600；解包到 staging/restore-room 时同样先 `umask 077`（或 `chmod -R go-rwx`），因为其中
  同样是世界/玩家数据。
- `coordinator-state.files.sha256` 与 `world-node-<x>.files.sha256` 记录相对 `<root>` 的逐文件
  checksum；它们放在 `$BACKUP` 内（因此被 `MANIFEST.sha256` 覆盖），是演练 D3-3 校验解包后
  staging 文件的基线。
- 若使用 `loom-coordinator backup --node-id <id> --store <root>/metadata.json --out ...`
  生成元数据备份，也可放入 `coordinator/`（与直接归档 `metadata.json` 等价）。

### 3.3 版本与校验清单

```sh
# VERSIONS.txt：记录 UTC 时间、Loom commit、ShreddedPaper jar sha256、二进制 sha256、
# 部署 flags、操作者、对应运行 summary/证据路径。
# MANIFEST.sha256（在归档根目录；聚合所有节点 $BACKUP 文件后执行）：
# 覆盖归档文件、keys、sessions 备份对、VERSIONS.txt 与逐文件清单（不覆盖 tar 内解包内容）。
find . -type f ! -name MANIFEST.sha256 | sort | while IFS= read -r f; do sha256sum "$f"; done > MANIFEST.sha256
chmod -R go-rwx "$BACKUP"                    # 私有树：目录 0700 / 文件 0600（属主保持 rw）
chmod 700 "$BACKUP"; chmod 600 "$BACKUP"/MANIFEST.sha256 "$BACKUP"/VERSIONS.txt
```

### 3.4 异机保存与校验

```sh
# 复制到异机后：
sha256sum -c MANIFEST.sha256
loom-coordinator verify-player-sessions --backup player-sessions/sessions.db
```

- `MANIFEST.sha256` 全部 `OK`；`verify-player-sessions --backup` 退出 0 且 `valid=true`。
- `MANIFEST.sha256` 校验归档文件本身；演练中“解包文件”的比对基线是逐文件清单
  `coordinator-state.files.sha256` 与 `world-node-<x>.files.sha256`（它们本身已被
  `MANIFEST.sha256` 覆盖）。
- `leases/` 与 `journal/` 必须来自同一时刻且放在一起；coordinator 启动时会用
  `.world-store-binding.json` 校验这对存储（不匹配或 journal 缺失会拒绝启动，已本地验证）。
- 异机副本加密、访问控制，并记录校验结果与时间。

### 3.5 重启（反序）

1. node-b coordinator（使用与备份时一致的 flags，含在线备份 flags）；确认 stdout 有
   `listen_addresses`、stderr 有 `player-session online backup enabled` 与至少一次
   `online backup complete`；
2. 各节点 sidecar；3. node-b failover supervisor；4. 各节点 JVM（或按部署流程）；
5. 确认 placement/租约/世界正常、无 `online backup failed` / `directory check failed`；
   按需执行一次受控验收确认玩家行为。

## 4. 校验

```sh
# 备份对校验（不要求停服；只读打开备份文件及其 metadata sidecar）
loom-coordinator verify-player-sessions --backup <backup.db>
# 离线 store 校验（coordinator 必须已停止）
loom-coordinator verify-player-sessions --store <root>/player-sessions
# 元数据文件状态（只读）：
loom-coordinator status --node-id <metadata node id> --store <root>/metadata.json
```

`verify-player-sessions --backup` 检查：sidecar schema（`format_version=1`、`created_at`、
`mode`、`size_bytes`、`sha256`、`bolt_tx_id`、两个 format version、六个 bucket 计数）、
文件大小与 SHA-256、bbolt 可读性、六个必需 bucket、每条 session/player-data 记录与
snapshot checksum、bucket 条目计数，并比对 `bolt_tx_id`；schema+hash 在只读共享锁内完成。
`source`/`mode` 只作来源记录（advisory）。截断、字节损坏、缺 metadata、非 bbolt、
schema 不一致都会退出 1。

建议：每日校验异机最新在线备份对；每周至少抽样恢复校验一份全量归档；每季度做一次完整
演练（§7）。

## 5. 恢复步骤

### 5.1 原则

- 只对已停止的 coordinator/节点做离线备份与恢复；工具会用 `.sessions.lock` / bbolt 锁
  和排他 flock 拒绝 live 操作，不要绕过锁。
- 先保留现场（故障库、日志、sha256），再恢复；restore 会把旧目标保留为
  `sessions.db.pre-restore-<UTC>` 作为回滚依据。
- 恢复前先校验备份对；恢复后再校验；恢复整个状态时各组件必须来自同一全量归档。
- 任何真实恢复前确认维护窗口与回滚路径；不要并发启动第二个 coordinator/恢复进程。

### 5.2 `sessions.db` 单存储恢复（coordinator 已停止）

```sh
# 1) 停止 coordinator，确认进程退出。
# 2) 保留故障现场：
mkdir -p /var/backups/loom/incident-<stamp>
cp -a <root>/player-sessions/sessions.db /var/backups/loom/incident-<stamp>/sessions-failed.db
sha256sum <root>/player-sessions/sessions.db > /var/backups/loom/incident-<stamp>/sha256.txt
# 3) 先校验选定的备份对：
loom-coordinator verify-player-sessions --backup <backup.db>
# 4) 恢复到原 store 路径（再次校验，旧库移为 sessions.db.pre-restore-<UTC>）：
loom-coordinator restore-player-sessions \
  --backup <backup.db> --store <root>/player-sessions --replace
# 5) 离线校验恢复后的 store：
loom-coordinator verify-player-sessions --store <root>/player-sessions
# 6) 用原有 flags 启动 coordinator，确认 online backup enabled/complete 日志；
#    在受控窗口验证玩家登录/Query/Claim/Takeover 与恢复的数据。
```

- 恢复到新目录（取证/staging、目标不存在）：去掉 `--replace`。目标已存在且不带
  `--replace` 会被拒绝。
- 回滚：再次停止 coordinator，用 `.pre-restore-*` 或另一份已校验备份重新执行上述步骤。

### 5.3 协调器状态整组恢复（leases + journal + metadata + keys）

```sh
# 1) 停止全部进程并保留现场（§3.1）。
# 2) 解包同一份全量归档到原 <root> 或新的 staging 目录：
tar -C <root-or-staging> -xzf fullset-<stamp>/coordinator/coordinator-state.tar.gz
[ -d fullset-<stamp>/coordinator/keys ] && cp -a fullset-<stamp>/coordinator/keys <root-or-staging>/keys
# 3) 从全量归档的离线备份对恢复 sessions.db（新目录或 --replace）：
loom-coordinator restore-player-sessions \
  --backup fullset-<stamp>/player-sessions/sessions.db \
  --store <root-or-staging>/player-sessions --replace
loom-coordinator verify-player-sessions --store <root-or-staging>/player-sessions
# 4) 用原 flags 启动 coordinator；确认无 binding 错误、stdout 有 listen_addresses、
#    stderr 有 online backup enabled/complete。
```

- `leases/` 与 `journal/` 没有专用恢复命令：直接解包同一归档。只恢复其中一个会导致启动
  失败（`WorldStore does not match the Region authority's persisted binding`；journal
  缺失时打开 worldstore 失败）。
- 若只用元数据 CLI：`loom-coordinator restore --node-id <id> --store <metadata.json> --in
  <backup.json>` 之后必须 `loom-coordinator promote --node-id <id> --store <metadata.json>`
  （restore 后 state 为 `standby`）；早于当前 term 的备份会被拒绝。
- 原部署 metadata 的节点 id 由部署时 `init --node-id` 决定（示例部署为 `coordinator`）；
  使用该 id 调用 `backup`/`restore`/`promote`/`status`。

### 5.4 节点世界目录与配置恢复

1. 确认节点上相关进程已停止；解包 `world-node-<x>.tar.gz` 到 `<root>/`（恢复
   `server-<x>/world` 与配置），用 `world-node-<x>.files.sha256` 对解包文件执行 `sha256sum -c`
   （该清单被 `MANIFEST.sha256` 覆盖）；
2. 不恢复/不覆盖二进制与 jar；由部署流程重建并按 `VERSIONS.txt` 校验 sha256；
3. 按 §3.5 启动顺序启动；检查 JVM 日志中 WorldData 恢复标记（如启用）、placement/租约、
   玩家登录；若只恢复某节点 `world/` 而 coordinator 状态不同步，注意 journal 中的
   chunk/WorldData 仍是权威，节点本地缓存可能被覆盖。

### 5.5 恢复后记录（RPO/RTO）

```text
incident_started_at_utc=
backup_created_at_utc=
rpo_seconds=            # incident_started_at - backup_created_at
restore_started_at_utc=
service_restored_at_utc=
rto_seconds=            # service_restored_at - restore_started_at
backup_set=             # fullset-<stamp> 或在线备份文件名
evidence=               # 证据目录/校验输出
```

## 6. 监控与告警

- 告警（stderr 出现即报）：`player-session online backup failed`、
  `player-session online backup directory check failed`。
- 告警：备份目录最新 `sessions-*.db` 的 mtime 超过 2× interval；`.db` 与 `.meta.json`
  不成对；备份目录/磁盘使用率过高（读事务保留旧页会临时增加占用）。
- 告警：异机在线备份最新时间超过 max(2×复制间隔, 24h)；全量归档时间超过目标间隔。
- 每日/每周校验结果（`verify-player-sessions` 输出）需存档；校验失败立即告警。
- `retention` 后目录内应恰有 `retention` 对文件；出现 `.pre-restore-*` 残留需人工确认。
- 本方案不提供 HA：node-b 仍是单点；告警用于降级/恢复，不改变可用性边界。

## 7. 4 节点 NAS 演练步骤（隔离窗口执行）

### 7.1 目的

- D1 离线工具演练：`backup-player-sessions` / `verify-player-sessions` /
  `restore-player-sessions` 在真实 store（含真实 session/player-data 记录）上工作；
- D2 在线周期演练：coordinator flags 生成 `online_read_tx` 备份对、retention 生效、
  锁语义（live 时离线命令被拒绝）、异机副本可校验；
- D3 整组归档/恢复演练：`leases/` + `journal/` + `metadata.json` + `keys/` +
  `sessions.db` + 节点 `world/` 对齐备份并按恢复顺序启动；
- D4 负向、回滚与记录：截断/篡改/缺 metadata 被拒绝；`.pre-restore-*` 可回滚；错误成对
  （不匹配的 `leases/` 与 `journal/`）被拒绝；记录真实 RPO/RTO、归档证据并清理残留进程。

### 7.2 协调与窗口

- 真实 NAS 操作前必须与 captain 和 acceptance 确认空闲窗口；不得与正在运行的验收
  （t1/t2/t3 等）抢占同一 `<root>` 或同一组节点/relay。
- 演练产生的进程、临时目录与备份必须按约定清理；不修改验收脚本、不改产品代码。
- 使用持久目录保存演练备份（如节点 home 下的专用目录），不要放 `/tmp`；演练结束把
  证据拷回本地 `logs/` 并核对 sha256。

### 7.3 前置条件（只读预检）

- 四个节点可 SSH（经批准的入口/包装器）；无遗留 Loom/Minecraft 进程；
- 已部署的 `loom-coordinator` 包含 PR #55 工具（`loom-coordinator` 不带参数时的 usage 含
  `backup-player-sessions`、`verify-player-sessions`、`restore-player-sessions`），且
  `serve-region-authority` 支持 `--player-session-backup-dir/--player-session-backup-interval/
  --player-session-backup-retention`；否则先用包含 PR #55 的构建（main `3db472d` 之后）
  重建并按部署流程替换二进制；
- 记录基线：Loom commit、ShreddedPaper jar sha256、各节点二进制 sha256、部署 flags、
  目标目录磁盘余量（`df -h`）、`/tmp` 是否 tmpfs（若是，备份绝不能只留在 `/tmp`）；
- 存在可供演练的真实状态：优先复用最近一次已结束的验收运行留下的 `<root>`（进程已停，
  数据仍在）或其持久化副本；若没有，先在窗口内按约定运行一次短验收生成状态。

### 7.4 步骤

**D0 基线冻结（只读）**

- 记录 `<root>` 文件树与 sha256、`verify-player-sessions --store <root>/player-sessions`
  （确认已停服）、`loom-coordinator status --node-id <id> --store <root>/metadata.json`、
  `pgrep` 确认无进程。

**D1 离线工具演练（真实 store 或其副本）**

在 node-b（进程已停）对真实状态副本执行：`verify --store` → `backup-player-sessions`
→ `verify --backup` → `restore` 到新目录 → `verify --store` → `restore --replace`
到原/副本 store → `verify --store` → 检查 `.pre-restore-*` 并校验其可读 → 成功的
`restore --store` 后启动 coordinator 自检（可选，见 D3）。再做负向：已存在目标不带
`--replace` 被拒绝；截断/字节翻转/缺 `.meta.json` 的副本 `verify` 返回退出 1；从篡改
副本 `restore` 被拒绝且不产生目标目录。

**D2 在线周期备份演练**

用演练副本目录（不是真实 `<root>`；避免改动真实状态）启动独立 coordinator：

```sh
mkdir -p <drill>/coordinator <drill>/backups
cp -a <root>/leases <root>/journal <root>/metadata.json <root>/keys <drill>/coordinator/
mkdir -p <drill>/coordinator/player-sessions
cp -a <root>/player-sessions/sessions.db <drill>/coordinator/player-sessions/sessions.db
loom-coordinator serve-region-authority \
  --store <drill>/coordinator/leases \
  --world-store <drill>/coordinator/journal \
  --player-session-store <drill>/coordinator/player-sessions \
  --coordinator-metadata <drill>/coordinator/metadata.json \
  --identity <drill>/coordinator/keys/coordinator.key \
  --player-session-backup-dir <persistent>/loom-m4-drill/backups \
  --player-session-backup-interval 60s --player-session-backup-retention 3 \
  --allow-worker node-a=<peer-a> ... (与部署相同) \
  --listen /ip4/127.0.0.1/udp/0/quic-v1
```

- 等待 ≥3 个 interval：确认 stderr 有 `online backup enabled` 与 ≥3 条
  `online backup complete mode=online_read_tx`；目录内恰有 3 对 `.db` + `.meta.json`；
- live 期间执行负向：`verify --store`、`backup-player-sessions`、`restore --replace`
  应全部退出 1 且目标 sha 不变；`verify --backup <最新对>` 应成功；
- 停止 coordinator（SIGTERM，等退出）；把最新备份对复制到异机（本地工作站 + 持久目录），
  在异机执行 `verify-player-sessions --backup` 并记录退出码与 JSON；
- 可选：基于演练副本把 `sessions.db` 移走模拟丢失，用最新在线备份 `restore --replace`
  后重启 coordinator，确认启动成功与 `verify --store` 通过。

**D3 整组全量归档/恢复演练**

- 按 §3.1 停止顺序停掉四节点进程；按 §3.2/§3.3 采集全量归档到持久目录并生成
  `MANIFEST.sha256`；复制到异机并校验；
- 在 clean staging 目录（先 `umask 077` 或 `chmod -R go-rwx`）解包 coordinator 状态，
  并把归档中的 `coordinator/keys` 复制到 `<staging>/keys`，恢复 `sessions.db` 离线备份对，
  校验 `verify --store`，然后使用与部署相同的 flags 但
  所有存储路径指向 staging/演练目录：`--store`、`--world-store`、`--player-session-store`、
  `--coordinator-metadata`、`--identity` 均指向 `<staging>/...`；
  `--player-session-backup-dir` 指向新的持久演练目录；
  `--listen /ip4/127.0.0.1/udp/0/quic-v1`（`--allow-worker` 同部署；仅在窗口需要时加
  `--relay`/`--hole-punch`）。**不得**把这些 flags 指向真实 `<root>`。确认 binding 校验通过、
  有 `listen_addresses`、在线备份在恢复库上工作；
- 用 `( cd <staging> && sha256sum -c coordinator-state.files.sha256 )` 校验解包出的 coordinator
  文件；把 `world-node-*.tar.gz` 解包到各节点 staging 目录（先 `umask 077`），用各节点的
  `world-node-<x>.files.sha256` 校验解包文件（`( cd <node-staging> && sha256sum -c
  world-node-<x>.files.sha256 )`；这些清单本身已被归档 `MANIFEST.sha256` 覆盖）；若窗口
  允许，按 §3.5 启动全部服务确认 placement/租约/日志正常；
- 负向：把不匹配的 `journal/worldstore.db` 与 `leases/` 放一起启动，应失败
  （`WorldStore does not match the Region authority's persisted binding`）；
- 记录 RPO/RTO（§5.5）到演练报告与 `logs/`。

**D4 清理与记录**

- 停止演练启动的全部进程（`pgrep` 复核无残留）；
- 按与 captain/acceptance 的约定保留或清理 `<drill>` 与备份副本；不要把演练状态留在
  验收 `<root>` 中造成干扰；
- 归档证据（命令输出、sha256、校验 JSON、日志）到 `logs/m4-...`，按 §5.5 记录真实
  RPO/RTO，并在报告写明结论。

### 7.5 演练验收标准（每项都必须有原始输出/文件证据）

| ID | 检查项 | 通过标准 | 证据 |
| --- | --- | --- | --- |
| D1-1 | 离线 `verify --store`（停服） | exit 0，`valid=true`，bucket 计数合理 | JSON 输出 |
| D1-2 | 离线 `backup-player-sessions` | exit 0；stdout metadata `mode=offline_read_only`、`format_version=1`；`.db` 与 `.meta.json` 0600 | metadata JSON + `ls -l` |
| D1-3 | `verify --backup` 离线备份对 | exit 0，`valid=true`，`sha256` 与 metadata 一致 | JSON |
| D1-4 | restore 到新目标 + `verify --store` | exit 0，`restored=true`；恢复后 `valid=true` | JSON |
| D1-5 | restore `--replace` 到原路径 | exit 0，`previous_target_path` 为 `.pre-restore-*` 且该文件可 `verify --store` | JSON + `ls` |
| D1-6 | 已有目标不带 `--replace` | exit 1，目标未变化 | stderr + sha256 对比 |
| D1-7 | 篡改/截断/缺 sidecar | `verify --backup` exit 1；`restore` exit 1 且未创建目标 | stderr + `ls` |
| D2-1 | 在线备份日志 | stderr 出现 `online backup enabled` 与 ≥3 条 `complete mode=online_read_tx` | stderr 日志 |
| D2-2 | retention=3 | 目录恰有 3 对 `.db` + `.meta.json`（无 orphan） | `ls -l` |
| D2-3 | live 锁语义 | live 时 `verify --store` / 离线 backup / `restore --replace` 全部 exit 1；目标 sha 不变 | 命令输出 + sha256 |
| D2-4 | 异机副本校验 | 复制到异机后 `verify --backup` exit 0、`valid=true` | JSON + 文件 sha256 |
| D3-1 | 全量归档完整且可校验 | 含 `coordinator-state.tar.gz` + `coordinator-state.files.sha256`、`keys`、`player-sessions` 备份对、四个节点 `world-node-*.tar.gz` + `world-node-*.files.sha256`、`MANIFEST.sha256`；`sha256sum -c MANIFEST.sha256` 全 OK | 清单 + 校验输出 |
| D3-2 | staging 恢复 + coordinator 启动 | binding 校验通过；stdout 含 `listen_addresses`；`verify --store` 通过；在线备份在恢复库上产生 `online_read_tx`；全部存储 flags 指向 staging/restore-room（非真实 `<root>`） | 日志 + JSON |
| D3-3 | 世界目录恢复 | 解包文件与 `world-node-<x>.files.sha256`（被 `MANIFEST.sha256` 覆盖）逐一一致（含 `level.dat`、`data/*.dat`、`world/players/...`）；解包 coordinator 状态与 `coordinator-state.files.sha256` 一致 | `sha256sum -c` 输出 |
| D3-4 | 错误成对拒绝 | 不匹配 `journal/worldstore.db` + `leases/` 启动 exit 1 且错误为 binding mismatch | stderr |
| D4-1 | 清理与记录 | 四节点无残留进程/临时监听；RPO/RTO 记录完整；证据归档到 `logs/` | `pgrep` 输出 + 报告 |

## 8. 限制与未覆盖

- 不提供自动 HA / 自动 failover；node-b 仍是单点。本 runbook 只覆盖备份、恢复与演练。
- 无跨存储在线原子快照：在线窗口只覆盖 `sessions.db`；`leases/`、`journal/worldstore.db`、
  `metadata.json` 与节点世界目录只能停机归档。
- 无增量/时间点恢复；保留依赖 `--player-session-backup-retention` + 外部复制/归档策略。
- 工具不加密备份；密钥材料与异机副本需由运维做加密与访问控制。
- 恢复后的玩家级功能验收（登录/Claim/Takeover/WorldData 恢复）属于受控验收窗口活动；
  本 runbook 的演练验收以工具/存储校验、启动自检与字节级一致为主，完整玩家回归由
  验收流程单独确认。
- 不覆盖 relay、VPS、监控/对象存储基础设施本身的备份与恢复。

## 9. 相关文档

- [player-sessions-backup.zh-CN.md](player-sessions-backup.zh-CN.md)：`sessions.db` 备份/校验/恢复工具与锁语义。
- [coordinator-migration.zh-CN.md](coordinator-migration.zh-CN.md)：coordinator 元数据 backup/restore/promote 与计划迁移。
- [region-ownership.zh-CN.md](region-ownership.zh-CN.md)、[region-checkpoint.zh-CN.md](region-checkpoint.zh-CN.md)：Region 租约与 checkpoint 实验的边界。

# loom-failover 监督进程

`loom-failover`（`--config` JSON）监控 placement footprint，当前 owner 健康检查失败时把 footprint
迁到 standby。每个 footprint 中心 `(x, z)` 对应每个 world 的 3x3 Region footprint。

## extra_footprints

`extra_footprints` 是与主 footprint 一起迁移的额外 3x3 footprint（例如 Loom WorldData 的锚点
`(0, 0)`）。要求：

- extra footprint 必须已存在于 coordinator metadata，9 个 Region 都必须与主 footprint 同 owner；
  否则 `placementOwners` fail-closed，所有 unit 都不会 failover（不会自动初始化）。placement state
  不限制；迁移前状态（假定该 footprint 9 个 Region 一致）会被记录并在回滚时恢复。
- 同一 unit 内或共享至少一个 world 的 unit 之间，可独立迁移的 footprint 中心 Chebyshev 距离必须 ≥ 5
  （world 集合不相交的 unit 不会冲突）。coordinator 校验禁止不同 owner 出现在 3x3 footprint 加 2 格
  halo 内，距离过近会在迁移时失败并回滚；`validateConfig` 会在启动时拒绝这类配置。
- failover 时监督进程先逐个 world 迁移主 footprint 与全部 extra footprint，再执行 standby 的
  `start` 命令。迁移失败、start 失败或 readiness 超时会把已迁移项按逆序恢复为原 owner 与原
  placement 状态（planned/active/draining）。
- 多 footprint 迁移不是单个 coordinator 事务；回滚只能恢复已迁移项，失败的那一项因
  `MoveFootprint` 本身原子而未改变。

## 计时与健康检查日志

监督进程日志时间戳带微秒；failover 各阶段带显式毫秒耗时，便于不改用跨机 wall-clock 也能量测
产品侧接管。`unhealthy (n/threshold) check_ms=... since_first_ms=...` 给出健康检查耗时与自首次失败
检查起的单调时钟时长（检测时延须由这些行与失败锚点（如心跳/sidecar last-seen）单独推导，不能用
测试编排的 SSH kill 时间）；`move_unit_started`/`move_footprint_completed`/`move_unit_completed` 给出
placement 迁移耗时（每个 footprint 仍是原子 `MoveFootprint`）；`start_issued`/`start_returned` 给出
standby 启动命令耗时；`ready_observed` 给出就绪轮询耗时；`failed over ... total_ms/move_ms/start_ms/
ready_ms` 从“达到失败门限、决定 failover”起算，不含故障发现本身。这些字段只做观测，不改变健康
检查、placement 事务、回滚或就绪语义。

## standby 激活 token

当 standby 运行 Loom standby JVM（ShreddedPaper 的 `loom.standby-enabled`）时，supervisor 可在 placement 迁移**之后**、可选 `start` 命令**之前**、就绪轮询之前，为 standby 发放激活 token。在 failover 配置的节点项中设置：

- `activation_file`：本地激活 token 文件路径（临时文件 + fsync + rename + 目录 fsync 原子写入，权限 0600）。token 绑定 `protocol_version=1`、候选 `node_id`/`owner_node_id`、`unit`、迁移后的 unit main/extra footprints 最大 `placement_generation`、随机 `activation_nonce`、`issued_at_ms` 与 `ttl_ms`（配置 `activation_ttl_millis`，默认 30000；校验范围 1000..3600000）。`expected_lease_epoch=0` 表示 epoch 校验仍交给激活后的 authority。
- token 在 placement 迁移之后、`start` 命令**之前**发布，避免等待 standby 激活门的异步 start 死锁；`start` 命令必须在不等待就绪的情况下返回（预启动 standby 通常无 start）。start 失败或就绪失败时 supervisor 在回滚 placement 之前删除 token；切换成功后未被消费的 token 也会被删除。若预启动 standby 已消费 token 而随后的 `start` 命令失败，token 已消耗；authority 仍会在恢复路径强制 placement/epoch，并在 placement 回滚到旧 owner 时 fail-closed。
- token 只负责打开 standby 激活门；placement/lease 授权仍由激活后的 restore/acquire/ForceHandoff 路径强制。


### 签名的激活 token（Phase 2b，可选）

在 failover 配置中设置 `activation_signing_key`（文件内容为 base64 编码的 Ed25519 32 字节 seed 或 64 字节私钥）后，配置加载阶段即读取并校验 key 文件（缺失/非法会在启动时失败），随后 supervisor 写出 `protocol_version=2` token。`activation_signing_key_id` 必须匹配 `[A-Za-z0-9_.-]{1,64}`（默认 `default`），并应在 standby 信任 key 中登记；旧门对 v2 token 报 `protocol_version`。签名内容为域分隔串 `loom-standby-activation-v2`，随后按固定顺序拼接：`protocol_version`、`node_id`、`owner_node_id`、`unit`、`placement_generation`、`expected_lease_epoch`、`activation_nonce`、`issued_at_ms`、`ttl_ms`、`coordinator_node_id`、`placement_revision`（coordinator metadata checksum）、`authority_epoch`（当前为 `0`；激活后仍由 acquire/ForceHandoff 强制 authority）。token 文件在签名内容后追加 `key_id=<activation_signing_key_id>`（默认 `default`）与 `signature=<hex Ed25519 签名>`（不参与签名）。

standby 门必须配置对应公钥（ShreddedPaper `loom.standby-trust-keys`）并在激活前验签；v2 token 缺少可信 key 或签名错误会被拒绝。未设置 `activation_signing_key` 时 supervisor 仍写无签名 v1 token，仅被未要求签名的门接受（`loom.standby-require-signature: false`，原型默认）。
## WorldData 锚点前置步骤

在已有部署上启用 `extra_footprints: [{"x": 0, "z": 0}]` 前，必须先在 coordinator metadata 中
初始化该锚点 footprint 并分配给当前主 owner。仅有主 footprint 的 metadata 会导致每个 tick 以
`extra footprint 0,0 is not fully assigned` 失败（fail-closed），需先完成初始化。

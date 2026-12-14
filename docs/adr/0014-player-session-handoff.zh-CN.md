# ADR 0014：将仅玩家会话有序交接给已持有目标 Region 的节点

[English](0014-player-session-handoff.md) | **简体中文**

- 状态：Accepted
- 日期：2026-12-14

## 背景

ADR 0008–0012 在 JVM 之间建立有序 Region 交接、原子快照和启动恢复，ADR 0013 只允许真实玩家进入本节点已完成租约和 fence 的 Region。它们都不迁移玩家：玩家数据、统计和进度仍是节点本地文件，因此已连接玩家无法在另一节点继续，含玩家的节点失去 Region 时仍会自行停止。此前的真实玩家验收只证明两个不相交可写分区和一次同 JVM 跨界，没有把已连接玩家从 A 交给 B。

下一切片是：一名真实网络玩家从节点 A 的 Region `100,100` 跨到节点 B 的 Region `104,100`，而 B 已经持有完整的目标 tick 足迹（ADR 0009 与 0013 的原子 3×3 租约和 Moonrise fence）。这里只交接玩家。Region 归属不变，不移动任何区块、实体或 POI 数据，也不共享世界目录。

范围刻意保持狭窄。若把玩家交接与 Region 搬迁合并到同一切片，就会把两套独立权威（Region 租约/epoch 与玩家会话 epoch）、大型 Region checkpoint、world-store 恢复和 Minecraft transfer 握手放进一次验收。失败原因将无法区分：证据分不清是 Region epoch 错误还是玩家快照错误，也分不清是 Region 恢复不完整还是玩家仍有旧写入者。真实玩家跨 Region 边界进入一个 B 已经在 tick 的 Region，本就是正常玩法拓扑；把这个已就绪 Region 作为前提，只留下一个变量需要验证。

本切片仍不搬迁 Region 数据，不共享 world-store 或世界目录，不迁移插件私有状态，不提供自动 failover 或基于 TTL 的高可用，也不宣称具备生产认证、公网或 NAT 能力。

## 决策

### 仅玩家会话权威

- 新增 `loom.player.v1.PlayerSessionService`，包含 `Acquire`、`Query`、`Begin`、`Seal`、`TargetReady`、`Commit`、`PrepareJoin` 和 `JoinComplete`。它只为玩家会话交接定序，从不获取、转移或释放 Region 租约，也从不携带 Region 区块、实体或 POI。
- 会话持久化在 `--player-session-store` 指定的独立 bbolt 文件 `sessions.db`，使用独立的 `records` 和 `snapshots` bucket，格式版本 1。该存储与 Region 权威存储、checkpoint 存储及所有世界目录分离；不在权威之间共享，只有单写入者。记录更新与快照发布在同一 bbolt 事务中提交，因此持久状态与其字节不可能分叉。每次加载记录都会重新校验格式、UUID、节点 ID、传输 ID、epoch、状态、写入者和快照元数据；损坏或缺失的记录让调用失败，而不是重建近似状态。
- 每个玩家绑定一条按规范 UUID 键控的持久记录，包含 `session_epoch`、`owner_node_id`、`state`、`source_node_id`、`target_node_id`、`transfer_id`、`transfer_source_epoch` 以及快照校验和与大小。`session_epoch` 从 1 开始，每次传输只在 seal 时从源 epoch `E` 前进一次到 `E + 1`；`transfer_source_epoch` 保留 `E` 用于校验和诊断。`transfer_id` 是 32 个小写十六进制字符，每次尝试唯一。每个传输状态转移都以调用者、传输 ID 和预期 epoch 做比较并设置（compare-and-set），seal 之后还绑定精确的快照校验和，旧源、旧目标、重复请求和不同传输都不能静默覆盖记录。`Acquire` 只创建 epoch 1 的 `ACTIVE`，或重认同一个 `ACTIVE` 写入者。
- 使用显式的无写入者窗口：`ACTIVE`（写入者拥有）→ `SEALING`（源持有，尚无快照）→ `SEALED`（写入者为空，不可变快照已持久化，epoch 为 `E + 1`）→ `TARGET_READY`（目标已恢复，写入者仍为空）→ `COMMITTED`（写入者为目标，源已完成）→ `ACTIVE`（目标完成加入）。`SEALED` 和 `TARGET_READY` 有意没有写入者，因此在交接未决期间两个节点都不能保存该玩家。
- 精确重放必须幂等。用同一传输和预期 epoch 重复 `Begin` 返回已有的 `SEALING` 或更后状态记录；用同一 epoch 和校验和重复 `Seal` 返回已有的 `SEALED` 或更后状态记录；`TargetReady`、`Commit` 和 `JoinComplete` 返回已经推进的状态。校验和、epoch 或传输 ID 变化，源/目标调用者错误，或非所有者调用都会被拒绝。权威重启后会加载持久记录和快照，同样的重试看到同样的状态；不存在仅内存的权威，也不会回退到本地存储。

### 快照：三个玩家文件，有界且不可变

- 只捕获服务端为该玩家持久化的三个文件：`players/data/<uuid>.dat`（经 `PlayerDataStorage` 的玩家 NBT）、`players/stats/<uuid>.json`（`ServerStatsCounter`）和 `players/advancements/<uuid>.json`（`PlayerAdvancements`）。保存精确文件字节，不解码 NBT 或 JSON，因此捕获不执行版本转换，也不依赖源节点的 registry 状态。玩家数据是必需的；缺失的统计或进度文件被显式表示为不存在，恢复时删除目标端文件，而不是留下较旧本地文件。
- 一份完整编码快照总上限为 16 MiB，单文件上限 16 MiB；绝不截断或拆分。编码为带版本号的 `LPSN` 载荷：格式版本 1、存在标志、玩家 UUID、带长度前缀的文件字节，以及尾部 SHA-256 校验和。`Seal` 会重新计算快照字节的 SHA-256，拒绝与调用者校验和不符的载荷；权威最多保存 16 MiB 不可变字节。解码会校验 magic、版本、标志、UUID、校验和、单文件边界和尾部多余字节，并拒绝属于其他玩家的载荷。
- 把三个文件当作三次写入，而不是一个事务。捕获要求拥有该玩家的 Region 已冻结、该玩家没有其他保存在途、异步玩家保存已关闭（`optimizations.writePlayerSavesAsync=false`），且配置未禁用玩家、统计和进度保存。恢复时每个文件先写入临时同级文件、强制落盘、原子重命名覆盖目标、校验字节，删除缺失的可选文件和过期的 `.dat_old` 回退文件；恢复是重试收敛的：重复应用同一不可变快照会收敛到相同的三个文件。目标玩家在恢复正常返回前必须离线；部分恢复不构成准入。

### 目的地映射与源端重生点

- 在 B 上从目标 `ServerLevel`（世界 UUID、Bukkit 世界名、维度标识符）以及目标位置与旋转显式解析目标世界，不从源快照推断目的地。映射玩家数据 NBT：重写 `Pos`、`Rotation`、`Dimension`、`world`、`WorldUUIDMost` 和 `WorldUUIDLeast`，其余标签逐字节保留，包括物品栏和末影箱内容、生命、饥饿、能力、经验、分数、冷却、Bukkit/Paper 附加数据、属性、效果、数据版本以及未知的未来字段。统计和进度字节原样保留。
- 不保留源端重生点。删除 `respawn` 复合标签，并清除源世界反向引用（`LastDeathLocation`、`entered_nether_pos`、`Paper.Origin`、`Paper.OriginWorld`）。保留它们会成为过期的跨世界引用，而把它们改写到目标坐标则等于伪造可能并不存在的床或锚，因此 B 应用自己的默认重生行为。
- 对跨世界实体状态显式拒绝而不是静默丢弃。`RootVehicle` 或非空 `ender_pearls` 列表代表本切片没有的实体协议，因此映射以明确的 unsupported-field 错误失败；空珍珠列表保留。映射是“不可变源快照 + 目标身份”的纯函数：不接触活动 level 或文件，绝不修改源快照，重新计算目标校验和，并在返回前重新解码自检。映射成功不等于迁移完成，B 仍必须恢复并准入该玩家。

### 源端 quiesce、不保存与不断开

- 同一时间只 quiesce 一名玩家和一个源 Region 中心。JVM 本地屏障记录玩家和 Region，拒绝任一方发起第二次迁移，并暂停覆盖该 Region 的 tick，但不撤销该 Region 的普通租约。Region 仍归 A 所有，其他节点无法 tick 它；在交接未决期间它自己的 tick 停止。这是为一名玩家暂停整个 Region，而不是按玩家过滤 tick，属于试点限制。
- quiesce 期间在处理前丢弃玩法数据包，而不是排队或重放，因此移动、聊天、使用物品和其他变更无法到达冻结的 Region。但不要断开连接：keep-alive、pong、cookie response、client information、client tick end、accept teleportation 和 player-loaded 数据包继续通过，客户端保持连接，才能接收真正的 transfer 数据包。
- seal 持久化之前，源端可以安全失败：释放屏障、正常保存并报告失败。进入 `SEALED` 后，源端不得再写这三个已捕获文件。玩家数据保存、容器关闭和携带物品掉落被抑制，会话接入代码还必须抑制统计和进度保存；退出时的自动保存也不得覆盖已 seal 的状态。本地屏障保持到源玩家离开或 pre-seal 中止，并且只有在源端不再能写该玩家之后才移除。
- 源端操作顺序为获取会话、quiesce、捕获、`Begin`、`Seal`，然后发送 transfer，并让 `Begin` 与 `Seal` 相邻，使“已 fence 但尚未 seal”的窗口尽量短。`Begin` 是第一次权威写入，因此 `Begin` 之前的捕获失败不会留下传输记录。本切片没有 abort RPC：如果 `Begin` 已持久进入 `SEALING` 而 `Seal` 未成功，源端必须用同一不可变快照重试同一传输，不能当作尝试从未发生而让玩家恢复原状。解决被放弃的尝试需要运维介入。

### 目标端恢复与加入

- 只有 B 已经持有完整目标 Region 足迹且能 tick 它时，才接受目标端。目标从自己的 level 解析目的地身份，用源端的传输 ID、epoch `E + 1` 和校验和调用 `PrepareJoin`，然后才加载或放置玩家。
- `restoreRequired` 对目标端具有权威性。当记录处于 `SEALED`、`TARGET_READY` 或 `COMMITTED` 时，`PrepareJoin` 返回 `restoreRequired=true` 和不可变快照。目标用预期玩家 UUID 解码，映射到自己的目的地世界，幂等恢复三个文件，然后调用 `TargetReady`。该标志在同一目标的重试中保持为 true，直到 `JoinComplete`，因此目标在恢复后、`TargetReady` 后或准入前崩溃，都可以再次恢复而不会丢失或伪造状态。
- 只有真实玩家已在 B 准入并放置后，才调用 `JoinComplete`。它原子删除快照字节，并把记录从 `COMMITTED` 变为 B 拥有的 `ACTIVE`。记录保留已完成传输的源、目标、传输 ID、epoch、校验和与大小作为墓碑，但字节已删除。如果 `JoinComplete` 响应丢失，重试返回 `ACTIVE` 并且是安全的，因为快照已在同一事务中删除。
- 普通重连不得应用旧快照。记录进入 `ACTIVE` 后，同一传输的 `PrepareJoin` 返回 `restoreRequired=false` 且不带字节，已没有任何内容可重放。B 上的普通登录加载 B 的本地文件，不消费迁移状态；交接后 A 上的普通登录被拒绝，因为 A 不再是所有者。后续传输从 `ACTIVE` 墓碑开始新 epoch 和新传输 ID。

### 失败边界

- `Seal` 持久化之前，玩家仍可在 A 写入。quiesce 或捕获失败会释放本地屏障并正常保存；如果 `Begin` 已进入 `SEALING`，该传输只能以同一身份重试，不能回滚。
- `Seal` 持久化之后、`Commit` 之前，写入者为空，快照只持久存在于会话权威。即使 A 死亡，`PrepareJoin` 仍可在 B 恢复。此处的源端崩溃不是自动 failover：`Commit` 是源端动作，交接要等 A 恢复或运维介入。无法恢复的目标（不支持的载具或末影珍珠、目的地错误、存储失败）会让玩家在 A 处于已 seal 且不可保存、在 B 又无法加入；本切片没有自动回滚，也没有超时。
- `Commit` 持久化之后，归属已转到 B 且不能转回。A 随后只发送原版 transfer 数据包、观察玩家离开、释放本地屏障并记录日志。如果发送失败或客户端没有跟随，A 仍不得保存或重新准入该玩家；恢复只能在 B 侧（`JoinComplete` 之前 `PrepareJoin` 仍返回快照）或由运维介入。用同一身份重复 `Commit` 是幂等的；不同传输会冲突。
- `JoinComplete` 之后，B 是唯一写入者且快照已删除。之后的任何重连、回到 A，或重复 `PrepareJoin` 都无法重放旧字节。重复的 `JoinComplete` 幂等并返回 `ACTIVE`。
- 没有自动 failover、TTL、租约过期、快照垃圾回收或传输重新指派。`SEALED`、`TARGET_READY` 或 `COMMITTED` 记录会一直存在，直到 `JoinComplete` 或运维介入；没有任何过期机制会静默把玩家交还某节点或释放快照。

### 认证及其限制

- 面向 peer 的权威只运行在已认证的 libp2p 流上。每个工作节点身份是 Ed25519 Peer ID，通过 `--allow-worker <node-id>=<peer-id>` 映射到恰好一个逻辑节点 ID。权威会拒绝声称的节点 ID 与已认证 peer 不符的调用，并且 `Begin` 要求目标已在 allowlist 中。JVM 从不直接联系权威：它使用 loopback sidecar，sidecar 的玩家会话代理把请求中的节点 ID 绑定到自身，增加 RPC 超时和 16 MiB 快照报文上限，并且没有回退到本地权威的路径。loopback sidecar 的 gRPC 是明文，与现有 JVM 到 sidecar 边界一致。
- 这不是生产认证。loopback 客户端和 loopback 进程测试不证明双向 TLS 或公钥基础设施、令牌签发或轮换、公网或 NAT 穿透、多租户身份，也不证明拜占庭行为。allowlist 是协作节点之间的信任边界，不是加固的公网入口。

## 影响

- 真实玩家可以在已经 tick 目标 Region 的节点上继续，而不搬迁 Region、不共享世界目录，也不把会话权威变成 world-data 存储。权威确实会为每个未决交接最多持有一份有界的 16 MiB 快照；在 `JoinComplete` 时删除可保持存储很小，但它仍使权威成为短期的数据持有者，不同于仅保存元数据的 Region 权威。
- 交接期间源端无法继续服务该玩家，源 Region tick 暂停，因此停机时间随快照传输和目标恢复增长。本试点不提供零 RPO/RTO、无缝交接或有界的交接延迟。
- 已 seal 的交接是一个争用点：本切片没有 abort 或回滚，seal 之后目标失败或源端丢失，都可能让玩家在 A 不可保存、在 B 不可加入，直到运维处理会话存储和目标状态。
- 玩家实体状态、插件、聊天身份和其他节点本地状态都不迁移。带着载具或末影珍珠跨界的玩家会被拒绝，而不是被静默降级。运维必须接受重生点重置和无写入者窗口。
- 权威仍是单主。丢失其存储就丢失路由记录和快照，损坏的存储失败关闭。没有自动 failover、基于 TTL 的恢复、quorum 或复制。

## 替代方案

- 在首个切片把玩家所在 Region 与玩家一起搬迁：拒绝；它把两套独立状态机、大型 checkpoint 和玩家交接耦合进一次验收，使失败原因含糊，并且需要一套已有独立有序路径的 Region 搬迁。目标 Region 在预期拓扑中已经归属目标节点。
- 把玩家字节放进共享 Region 权威的现有记录，或共享世界/玩家数据目录：拒绝；这会把 Region 权威扩大为数据存储，让 Region 存储恢复影响玩家路由，并且没有单写入者玩家记录。
- 像 Region checkpoint 那样从源 sidecar 拉取玩家快照：本切片拒绝；已 seal 的源可能丢失，而把 16 MiB 玩家载荷经第二条点对点数据路径路由会增加恢复依赖。把有界快照保存在会话权威中，可以让目标在源失败后仍有唯一持久来源。
- 保留源端重生点，或把它复制到目标坐标：拒绝；前者是过期的跨世界引用，后者伪造世界状态。
- 静默丢弃 `RootVehicle`/`ender_pearls`，或没有实体协议就迁移它们：拒绝；静默删除会丢失玩家状态，伪造的实体交接会让验收失真。
- 把普通登录、重启客户端或代理重连当作迁移：拒绝；迁移必须遵循原版 transfer intent 并完成会话 epoch 转移，普通 LOGIN 不得消费快照。
- 增加基于 TTL 的接管、自动 failover 或“abort 并交还源端”：超出范围；它们需要一套该单主权威不具备的可用性和仲裁设计。

## 验证

以下于 2026-12-14 完成：

- Loom [#31](https://github.com/WeaveryMC/loom/pull/31) 以 `e25d9969101b5961c8163ad1b8c53ec0f24b1294` 合并。Go `go test -race ./...` 和 `go vet ./...` 通过，其中包括一个多进程测试：coordinator 向两个 allowlisted sidecar 提供玩家会话权威，完整状态机经 loopback 客户端运行；5 MiB 快照穿过 loopback 与已认证 libp2p 两跳，`PrepareJoin` 重试在 `Commit` 前后返回同一恢复字节，`JoinComplete` 之后 `PrepareJoin` 返回不带恢复字节的 `ACTIVE`，旧源重新获取被拒绝。Java bridge 通过 31 项测试，其中 8 项是玩家会话客户端测试。
- ShreddedPaper 已完成源端冻结/捕获/seal、目标目的地映射与恢复、原版 transfer、真实 TRANSFER intent 和 single-flight 登录检查、异步 `JoinComplete`，以及源端 no-save/no-drop 移除。一次真实失败暴露了冻结调度器无法执行 transfer 任务的问题；最终实现改为直接让 transfer 入队，只恢复退出调度，同时保持玩家保存封闭。第二会话客户端也只有在 registry/tags 精确一致时才复用它们，不再重复初始化进程全局 registry。
- 完整 Loom 套件通过 149 项测试，零失败、零错误、零跳过。36 项既有 harness 回归和 67 项迁移反伪装/顺序回归通过。最终构建也通过普通双 JVM 玩法验收。
- 真实双 JVM 验收使用 `LoomMigrateA`（`333126e9-7d55-3df5-bdc9-317937ed5bb8`）、迁移 `cb179e1eb5314431b60d2e6bab147c77` 和会话 epoch 2。同一客户端进程和 UUID 完成 `SEALED → TARGET_READY → COMMITTED → TRANSFER → ADMITTED`，从 A 的 `100,100` 迁移到 B 已拥有的 `104,100`，在两个节点都放置金块，但没有转移 Region。play_time 从 107 增长到在线 2397 和停服后的 2765。B 的物品栏和精确方块通过磁盘审计；A 没有迁移后的新方块，三个源玩家文件在迁移后与停服后逐字节一致。全部一次性进程和临时文件均已清理。验收 paperclip SHA-256：`3bb5cd938ae4995fc1a6ac95b05a45d0d9bba33d9ead374a0d197c6b370233db`。
- 范围仍是同一主机、离线模式、双 JVM 玩家会话交接。物理多机可用性、生产认证、公网/NAT、性能、自动 failover、任意 Region 迁移和共享 world-store 仍未验证。

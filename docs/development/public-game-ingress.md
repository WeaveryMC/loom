# 公网统一玩家入口 + 自有 libp2p 游戏流隧道（t61 设计草稿）

- 任务：t61（network；attempt ba390394-2088-46a4-9d82-79c39a15d69f）；日期：2026-12-22。
- 状态：设计 + 本地 P1 原型（代码/测试已落，见 §6.1）；未改 VPS/节点/现有构建，不建公共仓库。
- 关联：runtime 的接口评审稿 `logs/m4-game-ingress-loom-tunnel-interface.md`；A1 只读 route/readiness 控制面（PR #65 / t37/t42）；t3 验收继续，不阻塞。

## 0. 用户确认的目标与边界

- 玩家连接公网 VPS 的**唯一公网游戏入口**（目标 `25565/tcp`，或域名+端口）；客户端不再经 SSH/EasyTier 隧道进游戏。
- 游戏流量必须走 Loom 自己的 libp2p 隧道；EasyTier 只用于 SSH 管理/运维入口，不承载游戏流量。
- 后端节点的游戏端口（`25575/tcp`）只在本机 `127.0.0.1`/loopback 使用，不向公网暴露；入口节点通过节点主动建立的 libp2p 连接回开 stream，入口不要求节点公网入站。
- 先做 **B 路线**：同一公网地址，节点切换后新连接/重连路由到就绪备节点；已建立的玩家连接不中途换节点。A 路线（Velocity/协议感知代理，保持同 TCP 连接）后续复用同一 route 信息，不在本阶段实现。
- 复用 Loom 的 `internal/transport`（libp2p）与 route/readiness 语义；不新建公共仓库；先本地 P1 原型和安全评审，VPS 端口/防火墙/部署由 captain 协调窗口。

### 0.1 拓扑与常驻机更新（2026-12-22，captain/用户）

- 用户确认的拓扑：常驻机=本机（10.126.126.14，8C/31G），公网机=VPS（193.134.209.37），4 台 NAS 为可故障工作节点。常驻机可作为 coordinator / route / placement 投影来源；本设计不假设 node-b 或任何固定节点永久是 coordinator/常驻机。
- 入口与常驻机的通信/就绪投影：internal/gameingress 定义 PlacementSource 接口（View(ctx) (ingress.PlacementView, error)）。P1 使用 FilePlacementSource 读取 --placement-view-file；生产由常驻机上的只读 placement/route 投影提供，走我们自己的 Loom libp2p/relay（或经认证的私有通道），不走 EasyTier。ingress 只消费只读投影，不写 placement/lease/authority；未来 resident source 可在不改协议与 route selection 语义下注入同一接口。runtime 的常驻角色迁移设计也要求 placement view 在 coordinator 与 ingress 不同机后由 resident 认证推送或只读 RPC 提供；VPS 不能暴露 authority 写 API。具体推送/拉取协议在 P2 与 runtime 对齐，P1 仍用本地文件替身。
- 入口不按固定节点角色选择：route 到当前 placement unit 的 9 个 main region 必须同为 active 且同 owner；节点只提供 allowlist/peer 绑定与真实 readiness。常驻机若作为节点/route 来源，同样按 allowlist/placement/ready 规则参与；不把 node-b 写死。
- P1 仍用本机 file 作为常驻机投影的替身；P2 需在 captain 窗口内让常驻机提供只读投影（见 §0.2），并确定 VPS 到常驻机的 p2p/relay 路径；当前不部署。用户提出的强/弱节点角色调整未知，本入口实现不绑定角色。

### 0.2 常驻机 placement 只读投影（P2 协议提案，与 runtime 对齐中）

- P1 只用 --placement-view-file 的本地静态/fake 文件（测试 fixture），不读取 node-b metadata，也不代表生产数据来源；任何节点本地文件都不是生产 route 来源。
- P2 必须来自 resident coordinator 的认证只读投影，ingress 不写 authority，VPS 不暴露 authority 写 API。建议协议 /loom/ingress-placement/0.1.0：常驻机（无公网 IP）通过自身 libp2p/relay 出站连接到 VPS ingress 并维护一条只读快照流，发送 newline-delimited PlacementView JSON（schema_version=1、revision、observed_at_ms、stale_ms、units、placements）；ingress 以 resident peer allowlist 认证、ValidatePlacementView 校验新鲜度/结构并只缓存最新快照；流断开、过期、缺失一律 fail closed。NAT 下优先由 resident 出站；如用 ingress 向 allowlisted resident peer 只读查询，也需同一语义。节点注册 /loom/game-node/0.1.0 不变；常驻机与否不写死在 ingress。
- ingress 通过 PlacementSource 接入：P1 注入 FilePlacementSource；P2 注入 resident receiver（/loom/ingress-placement/0.1.0，见 §0.2.1；--resident-peer/--resident-key/--resident-require-signature/--placement-state-dir）；P1 文件源不会被生产部署当作真实来源。
- P1 文件源安全 guard（V68-2）：file/custom PlacementSource 模式下所有 --route 监听地址必须为 loopback（127.0.0.1/::1/localhost）；非 loopback 或公网 route 在 Validate/NewServer 直接拒绝，必须使用 --resident-peer。runbook 禁止生产公网使用 file fixture。
- 与 runtime 迁移设计一致：node-b 本地 metadata/co-located prototype 属于旧拓扑证据；新拓扑 P2 必须是常驻机认证只读投影（libp2p stream/签名快照或认证只读查询），通过 VPS relay/自有 p2p 通信，不走 EasyTier。

### 0.2.1 P2 resident placement 推送协议（captain 已确认；runtime publisher + 本 PR receiver 实现）

- 通道：resident 常驻机 -> VPS ingress，protocol /loom/ingress-placement/0.1.0；resident 主动出站建立 libp2p stream（优先复用现有 VPS relay 443/allowlist，让 resident 拨 ingress 的 circuit；不暴露常驻机入站；不新增 VPS 端口；若需专用 ingress p2p 监听端口先报 captain）。ingress 只接受 --resident-peer allowlist 中的 libp2p 对端身份。
- 线上格式：newline-delimited placementpublish.Snapshot（max 1MiB），字段为扁平 PlacementView + envelope：protocol_version=1、sequence、resident_peer、issued_at_ms、ttl_ms、schema_version、revision、observed_at_ms、stale_ms、units、placements、可选 key_id/signature。字段名使用 resident_peer（不是 resident_peer_id）；不是 nested placement。共享包 internal/placementpublish 提供 ReadSnapshot/WriteSnapshot/Validate/Verify/Sign。
- 签名：可选 Ed25519（生产启用），publisher 使用独立 --signing-key/--signing-key-id（不是 coordinator 私钥）；签名规范按 docs/development/loom-placement-publisher.md（domain loom-ingress-placement-v1、字段行、units_sha256/placements_sha256）。ingress 以 --resident-key key_id=base64-32B-pubkey 配置 trust key；--resident-require-signature 默认 true，启用时 snapshot 必须带已配置 key_id 的有效签名；未配置 key 时 fail closed。
- 库 API 默认 fail-closed（V68-3）：Options 的零值强制要求 resident 签名/trust key；显式 opt-out 仅通过 --resident-require-signature=false 对应的 ResidentAllowUnsigned 字段。
- 接收语义（本 PR 实现）：--placement-state-dir 持久保存 per-resident-peer last sequence（状态文件 resident-last-sequence.json，0600 + 原子 rename，启动加载；新流/断流不重置；sequence<=last 拒绝；验签/TTL/placement 校验通过后才持久化并更新缓存）。TTL = issued_at_ms+ttl_ms 且 embedded PlacementView 必须通过 ValidatePlacementView（observed_at_ms/stale_ms/9 region owner）；流断/缺失/畸形/签名失败/过期一律 fail-closed；断流立即清空当前可路由快照；新流先清空快照直到收到新有效 snapshot。ingress 只读，不写 authority/lease；VPS 不暴露 authority 写 API。
- 状态初始化（V68-6）：--placement-state-dir 首次初始化会写 resident-last-sequence.json(last=0) 与 resident-state-initialized 标记（均为 0600 原子写）；初始化后 sequence 文件缺失则启动 fail-closed，不静默归零。
- 参数（已实现，与 runtime 同步）：--resident-peer <peerid>（P2 MVP 单一常驻 peer；状态按 peer ID 校验，HA 多 peer 后续扩展）、--resident-key <key_id>=<base64 Ed25519 pub>（可重复）、--resident-require-signature（默认 true）、--placement-state-dir（resident 模式必填；状态文件 resident-last-sequence.json）、--placement-view-file 与 --resident-peer 互斥（P1 用文件，P2 用 resident）。
- P1 继续 FilePlacementSource fixture；P2 接收实现就在本 PR；真实部署/迁移窗口由 captain 决定。node-b 本地文件/旧 co-located prototype 不用于新拓扑；常驻机可为 coordinator/route 来源（当前默认不跑游戏 worker）。与 runtime 迁移设计对齐，publisher 无 authority 写 API、不暴露入站。

## 1. 组件与数据流

```
玩家 TCP (公网 VPS:25565)                    route=main-region
        │
        ▼
  loom-ingress (VPS)  ── libp2p /loom/game-tunnel/0.1.0 ──▶  loom-game-tunnel (节点)
  - 每个 route 一个玩家 TCP listener                         - 仅 dial 配置的 127.0.0.1:25575
  - 按 placement+ready 选当前 owner                          - 校验 ingress allowlist/header
  - 向节点打开一条 libp2p stream                               - 原始 TCP 双向转发/半关闭
  - 原始 TCP 双向 copy + 限流/审计                            - 原始 TCP 双向转发/半关闭
```

- 落点：`cmd/loom-ingress` + `internal/gameingress`（network）；`internal/gametunnel` + `cmd/loom-game-tunnel`（runtime）。共用协议常量/JSON 类型由 `internal/gametunnel` 导出。
- 独立分支：Loom `m4/game-ingress`（base `origin/main` 8239f5d；worktree `.worktrees/m4-game-ingress`）。

## 2. 协议

### 2.1 控制协议 `/loom/game-node/0.1.0`（节点 → ingress）

- 节点主动 `OpenStream` 到 ingress（出站）；ingress 用 `PeerStream.RemotePeerID()` 做 allowlist 绑定，`node_id` 必须匹配 `--node <node_id>=<peer_id>`。
- 节点发送 newline-delimited JSON registration/heartbeat；ingress 每条回复 newline-delimited ACK。
- Registration 字段（建议与 runtime 对齐）：
```json
{"protocol_version":1,"node_id":"node-a","unit":"main-region","route_ids":["main-region"],"ready":true,"sequence":42,"observed_at_ms":179788... ,"listen_addresses":["/ip4/.../tcp/.../p2p/<node>"],"relay_address":"/ip4/.../p2p-circuit/p2p/<node>"}
```
- ACK：`{"protocol_version":1,"ok":true,"accepted_route_ids":["main-region"],"reason":""}`；ACL/节点绑定错误直接关闭 control stream（不回显细节）。
- TTL：ingress 以收到 registration 的时间计 TTL（默认 15s，可配）；节点建议每 5s 心跳。`ready=false`、控制流断开、TTL 过期 ⇒ 节点不可路由（fail-closed）。
- Sequence：同一 control stream 内必须严格递增；新 control stream（节点重启/重连）可重置。旧 control stream 关闭不得清除新 stream 的 registration。
- Ingress 只接受注册表内的节点 peer；未知 peer/畸形超长 JSON/未知协议版本断开。节点 `ready=true` 的真实来源由 runtime 节点侧负责（真实 gameplay admission/READY；本地 P1 可用节点侧 `--ready-file`，明确标注非生产）；ingress 不把 TCP/HTTP liveness 自动当 ready。

### 2.2 数据协议 `/loom/game-tunnel/0.1.0`（ingress → 节点）

- Ingress 对每个玩家 TCP 连接，向当前 target node 调用 `transport.OpenStream(peerAddr, /loom/game-tunnel/0.1.0)`；首行 JSON header 后接原始 TCP 字节：
```json
{"protocol_version":1,"route_id":"main-region","node_id":"node-a","connection_id":"<random>","observed_at_ms":179788...}
```
- 节点校验：ingress peer ∈ 节点 `--allow-ingress` allowlist；`node_id == self`；`route_id` ∈ 本节点配置；header 行长有上限；之后只 dial 本节点配置的 loopback backend（route_id→`127.0.0.1:<port>`），**绝不接受 header 中的端口/地址**。
- 节点额外校验（V68-5）：header.observed_at_ms 必须 >0、不得超过节点时钟 +5s、不得早于 5 分钟；ReadReadinessFile 的 node_id/unit 必须非空且与期望完全匹配。
- 只做 TCP 字节流：不解析/改 Minecraft 协议、不代理 UDP/Query/RCON、不终止 Minecraft 加密、默认不注入 Proxy Protocol、不记录 payload。
- 双向 copy 保留半关闭：玩家 EOF→`stream.CloseWrite()`→节点 backend `CloseWrite`；反向 stream EOF→玩家 TCP `CloseWrite`。错误/超时关闭两端。
- 节点错误路径（V68-1）：proxyStream 在任一非 EOF copy error（player/ingress reset、backend RST、stream reset）时 once abort（close backend + stream.Reset），等待两个 copy 返回后由 handle defer 释放 sem；正常 EOF 才保留 CloseWrite 半关闭。

## 3. 路由选择与 B 路线切换

- `--route <route_id>=<listen_addr>` 可重复；每个公网 listener 固定绑定一个 route；MVP `route_id` 等于 placement unit id（如 `main-region`）。
- 每个**新玩家连接**独立评估：读取 `--placement-view-file`（复用 `internal/ingress.PlacementView` schema，t37/t42 语义）→ `ValidatePlacementView`（schema/新鲜度/结构）→ 找到 `unit.Unit == route_id` 的唯一 unit → 9 个 main region 必须全部存在、`state=active`、owner 相同且为合法 node id。
- 目标还必须是 `--node` allowlist 中的 peer、存在 live control registration、`ready=true`、TTL 未过期、`route_ids` 包含该 route；否则关闭玩家连接（fail-closed）。**placement owner 是权威**，节点自报 ready 或自报 route 不能把自己提升为 owner。
- B 切换：公网 listener 不变；placement view 更新到新 owner 后，新连接走新节点；已经建立的 stream 不迁移、不中途换节点，旧节点断开自然结束（MVP 不做 drain TTL/不主动迁移）；旧 owner 不再 ready 时新连接失败关闭。
- 本地 P1：placement view 文件由测试更新；P2：应由 coordinator/authority 的只读 placement projection 更新（t37/t42 的 production adapter 或等价只读投影），ingress 不自行写 placement。

## 4. 安全边界与限流/审计

- 玩家↔ingress：公网 TCP；ingress 不终止 Minecraft 登录加密；Minecraft 自身加密在 login 后 E2E。ingress 可见 TCP 元数据/帧大小，不记录 payload。默认不伪造客户端 IP（不注入 Proxy Protocol），后端看到的来源是 ingress/节点本机；客户端 IP 仅用于 ingress 自身限流/审计。
- ingress↔节点：libp2p 认证加密；节点主动出站到 ingress（P1 loopback；生产用 ingress 的 p2p listener 或 relay 路径）；双方独立 `game-tunnel.key` 身份和独立 allowlist。ingress 只向 allowlist 节点在已注册/ready 的 route 上开流；节点只接受 allowlisted ingress。
- 节点↔游戏：只 dial 配置的 loopback backend；不接受 header 指定端口；游戏端口不公网暴露；不代理 UDP/Query/RCON；tunnel 不提供 authority/lease 权限。
- Ingress 限流（MVP）：全局并发、每 IP 并发、每 route 并发、每 node 并发上限；stream open/header 超时；超限立即关闭。生产必要时再加每 IP accept rate/DDoS 防护（VPS firewall/fail2ban）。
- 审计：`LOOM_GAME_INGRESS event=connection ...` / `event=reject ...` / `event=node_registered ...`，字段仅 connection_id/route_id/node_id/peer_id/remote_addr/bytes_up/bytes_down/duration_ms/reason；不含 payload/token/密钥。
- Route/ready 未知/过期/不一致一律 fail-closed；ingress 崩溃/进程丢失→玩家断开；旧 stream 不绕过新 owner 校验之外的路由逻辑（不提供接管授权）。

## 5. 入口配置与部署前置

- Ingress flags（P1）：`--identity`、`--listen`（重复）/`--relay`（重复）/`--advertise`/`--wait-for-relay`、`--placement-view-file`、`--route route_id=list addr`（重复）、`--node node_id=peer_id`（重复）、`--ready-ttl`、`--stream-open-timeout`、`--max-connections`、`--max-connections-per-ip`、`--max-connections-per-route`、`--max-connections-per-node`。
- 节点侧（runtime）：`cmd/loom-game-tunnel` 复用 `internal/gametunnel`；独立 game-tunnel key；主动连接 ingress；注册/心跳；数据 handler 绑定 route→loopback backend；P1 可用 `--ready-file` 仅作本地实验并显式标 non-production。
- 生产 VPS 仍需 captain 窗口：① 开放/配置玩家入口 `25565/tcp`（仅此 route）；② 节点→ingress 的 libp2p 路径：推荐 ingress 作为 Loom relay 的 allowlisted peer 或开专用于 ingress 的 p2p 端口（例如 9443/tcp）；不能把 443/44001 与 relay 混用，不能把游戏流量走 EasyTier/SSH。当前不做任何 VPS/防火墙修改。
- P2 真实环境：VPS 只公网开放 25565（及经批准的 ingress p2p 路径）；节点 25575 仅 loopback/内网；测试服 online-mode/白名单等生产认证另行推进，不在本原型中放开。

## 6. 验收计划

### P1 本地（本任务交付）

- fake Minecraft-ish TCP echo backend 在 `127.0.0.1:25575`；ingress（loopback p2p listener + 玩家 route listener）与 runtime 节点 tunnel 两进程；`--placement-view-file` fixture。
- 用例：
  1. 正常：玩家连 ingress route→经 libp2p stream→node backend echo 字节一致；
  2. allowlist：未知节点 peer 发 control/数据流被拒；未知 ingress peer 尝试开数据流，node 拒绝；
  3. fail-closed：无 registration/ready=false/TTL 过期/placement stale/无 owner → 玩家连接被关闭；
  4. B 切换：placement view 从 node-a→node-b，node-b ready 后新连接走 node-b（同一公网 listener）；旧连接仍留在 node-a 但不迁移；
  5. 限流：超过每 IP/全局/route/node 并发上限的新连接被拒绝；
  6. 半关闭：客户端 `CloseWrite` 后 backend 仍能返回剩余数据（或等价 echo 协议测试）。
- 证据：startup JSON、审计日志、tcpdump/stream 结果、placement fixture 变更、测试命令退出码；无 VPS/节点/现有构建改动。

### P1 实现状态（2026-12-22）

- 分支 m4/game-ingress（worktree .worktrees/m4-game-ingress，base origin/main 8239f5d）：
  - runtime：internal/placementpublish + cmd/loom-placement-publisher（常驻机 placement emitter，本 PR 一并提交）；network 实现 ingress receiver/resident PlacementSource（§0.2.1）。
  - network：cmd/loom-ingress、internal/gameingress（route/target、control registration、limits、raw TCP proxy、PlacementSource 文件/可注入接口）。
  - runtime：internal/gametunnel（protocol 由 network 起草 + runtime node handler/register client/readiness file/registry）、cmd/loom-game-tunnel。
- 本地测试：go test ./internal/gameingress ./internal/gametunnel ./cmd/loom-ingress ./cmd/loom-game-tunnel（含 -race）通过；覆盖 forward、B switch、fail-closed、TTL/heartbeat、allowlist/node mismatch、half-close、limits、new-control-stream reset、protocol bounds、CLI parsing。
- P1 本机两进程联调（loopback，fake echo backend，node-a/node-b 两个 node tunnel 进程）：fail-closed（无节点 close）、node-a echo、placement 切 node-b 新连接、旧连接仍在 node-a、half-close（hello+DONE）、node-b ready=false close/恢复 B。日志与结果归档见 P1 evidence。
- 未改现有节点/VPS/验收脚本/t3；真实公网 P2 待 window。

### P2 真实公网（待 captain 窗口，t3 后）

- VPS 25565 → ingress → node-a/node-b；B 路线杀 node-a 后新连接/重连到 node-b；记录连接耗时/失败率；仅开放批准端口；snapshot 证据与 relay/health 日志（不记录 payload）。

## 7. 待确认/限制

- Runtime 待确认：RegistrationAck/DataHeader 字段与 framing；`listen_addresses`/`relay_address` 是否已含 `/p2p`；节点 `--ready-file` 仅本地；节点地址更新/重连语义；P1 交付时间/commit。
- Placement production adapter（coordinator/authority 只读投影）尚未实现；MVP 用本地文件，P2 需接真实投影。
- 旧 stream 在 owner 切换后的 drain/关闭策略：MVP 不迁移、不主动切；后续评估 drain TTL/断开策略。
- 玩家认证/online-mode/白名单、DDoS/连接速率、Proxy Protocol、UDP/Query/RCON、入口 HA 不在本原型范围；A 路线/Velocity keeper 后续复用同一 route 信息。

# ADR 0011：原子提交完整 Region 快照

[English](0011-atomic-region-snapshots.md) | **简体中文**

- 状态：Accepted
- 日期：2026-12-11

## 背景

ADR 0010 证明了一个完整 `CHUNK_DATA` 版本的恢复，但不覆盖实体和 POI 格式，也不能保证整个 Region 原子性：对 64 个区块分别提交三种数据，崩溃后可能混用两个世界版本。最初的权威实现还会在 bbolt 提交和 payload 读取期间持有 Region 行锁，慢存储因此可能不必要地拖延续租。周期试验需要自动捕获、精确重试、语义恢复，以及安全返回普通 Moonrise 写入。

## 决策

- 使用 `LoomRegionCheckpoint` 作为完整 8×8 Region 的唯一格式，包含全部 64 个区块的 `Chunk`、`Entities` 和 `POI`。`moonrise-region-checkpoint-v1` 上限为 64 MiB。一个同步 bbolt 事务同时提交 payload、清单、校验和、快照头、操作索引和 Region 序号。快照前序使用独立链，提交序号仍与单区块写入共享。writer/epoch 回退、同 operation ID 改字节、错误前序、索引缺失和损坏全部拒绝。
- 增加认证的 `CommitRegionSnapshot` 与 `ReadLatestRegionSnapshot` RPC，不提供本地回退。精确 replay 使用原 operation ID、前序、epoch 和字节，必须返回原回执。读取在入口检查当前 owner 的有效租约，并拒绝来自未来 epoch 的版本。
- 每个权威 Region 分离 order `RWMutex`、记录写锁和不可变原子记录。数据提交持 `order.RLock` 直到持久化完成，所有权变更使用 `order.Lock`。续租只使用记录写锁，先发布同一有效租约的延长部分再落盘，在记录持久化前保留 dirty 状态，绝不缩短或复活租约。热路径授权只读原子记录，不在 bbolt 内读文件或等待记录写锁。读取复制 payload 时不保留提交顺序边界。
- 自动保存显式启用，按 Region 固定延迟且不重叠。区块和 POI 加载及捕获在 Region 调度锁内进行，编码和 RPC 在锁外进行。新 operation 必须证明本地物化基线就是远端最新快照；空目标或旧目标先恢复。结果不确定时保留原始字节和前序。关服先停止 admission，并等待已进入任务的清理，再停止 tick 执行器。
- 只在精确的下一权威 epoch 恢复。首次物化要求空目标，使用真实 Moonrise unload、三类有序写入、drain、flush 和 reload。校验全部区块、唯一命名实体、含 diamond 的箱子和 HOME POI。重复同一版本只校验，不同版本不能覆盖已物化目标。受控写入 drain 后，只移除本操作的 authorizer，并恢复开放的 epoch-0 未 fencing 状态。所有权丢失仍 close fence；清理失败保持 fail-closed。

## 影响

这是单主周期 checkpoint journal，不是连续 WAL，也不是权威元数据、journal 和 worker `.mca` 之间的原子事务。RPO 受周期和进行中修改影响。完整 payload 存储、启动完整校验和单数据库写者是本次试验的明确限制。不同维度和 Region 的状态独立，不提供跨 Region 一致性。

普通 `save-all` 不会作为批次上传。玩家/插件状态、level 元数据、公网/NAT、自动 failover、quorum、HA、生产性能和零 RPO/RTO 仍未提供。换 epoch 后的丢失回执解析也不在本次范围内。续租变更取代 ADR 0010 的慢盘锁限制，但不改变其单区块格式和持久化契约。

## 替代方案

- 独立提交 192 次区块/实体/POI 写入：否决，崩溃可能混入部分版本。
- RPC 期间持 Region 锁，或续租等待 bbolt fsync：否决，会把 tick 和可用性绑定到存储延迟。
- 每次快照后关闭 Region，或在 Moonrise drain 前 disarm：否决，普通写入会失败或被误分类。必须先 drain，再按 owner 匹配 disarm。
- 把 JVM 内存重试缓存当成 journal 去重证据：否决，验收必须通过 RPC 显式 replay。

## 验证

- Go `test -race ./...`、`vet ./...` 和三个命令构建通过。认证进程测试提交并读取超过单区块 4 MiB 上限的快照，在两笔单区块写入后共享 Region 序号 3，精确重试仍返回序号 3，拒绝修改 payload、错误前序和旧 owner；主存储停止后没有回退。
- Java 桥接 21 项测试通过。ShreddedPaper 57 项 Loom 专项测试通过，覆盖精确 replay 和按 owner disarm。旧单区块双 JVM 崩溃脚本也通过。
- 使用 Java 25 和 SHA-256 为 `ec40554ec3f026a50f84296c3b600f9514bbf864fb4e61d0645350fb93540a5c` 的 paperclip，A 自动保存 epoch 1/序号 1。主存储 SIGKILL 并在原端点重启后，两次 RPC replay 都返回序号 1。B 在 epoch 2 两次恢复全部 64 个区块，验证命名实体、diamond 箱子和 HOME POI，Overworld `.mca` 恰好有 64 个占用槽位。A 的旧 epoch 被拒绝且序号不增长。B 保存 epoch 2/序号 2 后被强制结束；全新 A 在 epoch 3 两次恢复该快照，没有新增序号。payload 损坏和数据库截断都在主存储启动时被拒绝。全部进程与临时文件已清理。
- 早期候选实现未被接受：Java 21 无法运行 Minecraft 26.3，最初清理还遗留关闭客户端或 closed Region。这些实现失败以及脚本的 Region 路径和 stale 日志解析缺陷均在最终完整运行前修正，没有把失败结果当成通过证据。

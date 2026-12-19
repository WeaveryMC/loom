# ADR 0020：扩展 WorldStore 以支持带类型的在线区块写入

[English](0020-worldstore-online-extension.md) | **简体中文**

- 状态：Accepted
- 日期：2026-12-20

## 背景

ADR 0010 在协议 `/loom/worldstore/0.1.0` 下定义了仅保存 `CHUNK_DATA` 版本的持久化日志。要让普通 JVM 保存接入该日志，需要支持实体和 POI 区块负载、对多个脏区块批量提交，以及用于启动恢复的 Region 头读取。旧版 authority 或 sidecar 会把非零 chunk type 静默解码为 `CHUNK_DATA`。

## 决策

- 将 WorldStore 协议升级为 `/loom/worldstore/0.2.0`。coordinator 与所有 sidecar 必须一起升级，不支持混合版本回退。JVM 回环调用缺少新 RPC 会得到 `UNIMPLEMENTED`，保持 fail-closed。
- 区块负载以 `(Region, x, z, type)` 区分，type 为 `CHUNK_DATA`、`ENTITY_DATA`、`POI_DATA`。`CHUNK_DATA` 保持 v1 chunk 索引 key 布局，其他类型追加 type 字节。不同 type 的 chunk head 相互独立，但共享 Region sequence、快照顺序和 epoch/writer 围栏。
- 新条目使用带 type 字节的 entry format v2；解码器仍接受 v1 条目并视为 `CHUNK_DATA`。已有日志保持可读，只在追加新条目时升级。
- 增加 `CommitBatch`：同一 Region、writer、epoch 下最多 64 条，总 payload 不超过 4 MiB。authority 只持有一个 Region 顺序边界，`Store.AppendBatch` 使用一个 bbolt 写事务和一次授权回调，任一条失败则整批回滚。重复 chunk 或 operation ID 作为非法请求拒绝。完全相同的重试返回原回执；由于已提交条目按操作作用域识别，混合重放时客户端必须按 `(chunk, operation_id)` 关联回执并检查 `written_epoch`，不能假定请求顺序等于 sequence 顺序。
- 增加 `ReadRegionHead` 与 `ListRegionChunkHeads` 用于恢复：在有效租约检查后，于一个 bbolt 视图事务中读取 Region 头、快照头、writer/epoch 及所有 chunk head，并拒绝领先于调用者 epoch 的日志头。

## 影响

日志现在能承载三种区块负载并批量接受写入，同时保留逐区块幂等和围栏语义。普通 JVM 保存写穿、启动恢复和 Java 客户端封装仍属后续工作；在这些落地前 Minecraft 服务端仍受探针开关门禁。批次总 payload 限制为 4 MiB，超大 save-all 需要拆成多批。`regionShift`/动态 Region 几何、压缩、日志保留与控制面复制不在本决策范围内。

## 替代方案

- 每个区块继续单条 RPC：否决，在线保存会让每个脏区块各付一次事务、fsync 与租约顺序边界。
- 把实体/POI 负载塞进 `CHUNK_DATA`：否决，恢复与围栏无法区分三种负载的版本。
- 接受混合版本：否决，旧 sidecar 会把带类型写入静默折叠进只有 chunk 的日志。

## 验证

- Go 全量测试通过，覆盖批量原子提交、批内冲突整批回滚、重复 chunk/operation 拒绝、跨重启精确重放、条目与 payload 上限、授权拒绝、上下文取消、旧 v1 解码以及 Region/chunk head 读取。
- sidecar authority/proxy 的批量解析测试与 WorldStore 主进程重启测试覆盖批量认证、旧 epoch 拒绝与幂等批量重放。
- 使用重新生成的 proto 绑定执行 `mvn -q -f java/region-client/pom.xml package` 通过。

# ADR 0002：Region 单写者、租约和 epoch

[English](0002-region-ownership-and-fencing.md) | **简体中文**

- 状态：Accepted
- 日期：2026-11-29

## 背景

共享世界需要并行执行，同时避免重复 tick 和脑裂写入。候选 worker 之间的网络 RTT 可能接近甚至超过 50ms tick 预算。

## 决策

每个 Region 只有一个权威 owner。所有权分配包含 TTL 租约和单调递增 epoch，更新携带 Region、epoch 和 sequence。存储和入口拒绝旧 epoch。正常 tick 在本地运行，不等待中心锁。所有权迁移使用 tick 边界，交互密集的相邻 Region 尽量放在同一节点。

## 影响

Loom 可以在网络分区和恢复时隔离旧写者，但跨 Region 交互仍需要仔细调度与同步。集中依赖域不能线性扩容。初期恢复可能回退尚未持久化的更新，不承诺零 RPO。

## 替代方案

- 每 tick 或每次方块写入都进行中心加锁：WAN 延迟会直接限制 TPS，否决。
- 多写者冲突解决：不适合权威 Minecraft 状态和防物品复制要求，否决。

## 验证

注入 worker 死亡、hang、网络分区、陈旧更新和重复恢复，证明同一 Region、同一 epoch 不会存在两个被接受的写者。

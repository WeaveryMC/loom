# ADR 0001：使用 ShreddedPaper 作为服务端基座

[English](0001-shreddedpaper-server-base.md) | **简体中文**

- 状态：Accepted
- 日期：2026-11-29

## 背景

Loom 初期以 Minecraft Java 26.3、现有世界和尽可能兼容 Paper 插件为目标。MultiPaper 提供共享世界思路，但仍停留在 1.20.1，且缺少租约 fencing 和持久化恢复。ShreddedPaper 跟进 26.3，并提供集中的 Region 调度与锁入口，但没有跨进程传输。

## 决策

维护 ShreddedPaper `ver/26.3` fork 处理版本相关服务端集成。Coordinator、transport、部署和其他版本无关组件放在 Loom 主仓库。适当复用 MultiPaper 的 MIT 协议组件和同步思路，不整体移植旧服务端补丁。

## 影响

Loom 无需从零实现 vanilla Minecraft，并可以跟进 ShreddedPaper 上游。服务端 fork 保持 GPLv3，NMS 序列化和服务端集成需要按版本维护。

## 替代方案

- 直接移植 MultiPaper 1.20.1：因大规模 NMS rebase 和缺失故障语义而否决。
- Minestom 或全新引擎：不符合初期 Paper 兼容目标。
- 等待 MultiPaper 3.0：目前没有公开的多服实现，不作为依赖。

## 验证

先构建未修改的 26.3 基线，再在不重写基础 tick 引擎的情况下，验证两个 worker 可以分别持有一个权威 Region。

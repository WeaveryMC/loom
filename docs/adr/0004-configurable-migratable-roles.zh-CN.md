# ADR 0004：部署角色可配置、可迁移

[English](0004-configurable-migratable-roles.md) | **简体中文**

- 状态：Accepted
- 日期：2026-11-29

## 背景

不应把任何机器永久写死为 Master。公网入口、协调、持久化存储、计算和恢复具有不同的资源与可用性要求。

## 决策

通过 node agent 和声明式期望状态管理 coordinator、world-store、worker、standby capacity、ingress、relay 和 observer 角色。节点使用稳定的加密身份，不依赖 IP 或发现名称。角色分配包含配置版本、generation、租约和 epoch。

Coordinator 迁移使用成员变更和 leader term；world-store 迁移使用检查点、日志偏移和校验和；worker 迁移使用 tick 边界和 Region epoch。Standby 是逻辑容量，可以与活跃工作共享机器。

## 影响

角色可以随硬件和可用性变化而迁移。不同角色的迁移协议不能混为一谈。受支持的 DSM/Linux 节点通过容器获得一致的 worker 运行环境。

## 替代方案

- 固定 Master：会把部署和恢复永久绑定到一台机器。
- 强制专用空闲 standby 机器：不作为要求，初期使用共享备用容量。

## 验证

在虚构节点身份之间迁移各类角色，验证旧分配会被拒绝，且不需要手工逐台修改配置。

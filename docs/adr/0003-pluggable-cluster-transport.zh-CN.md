# ADR 0003：使用可插拔应用层传输

[English](0003-pluggable-cluster-transport.md) | **简体中文**

- 状态：Accepted
- 日期：2026-11-29

## 背景

Worker 当前使用 EasyTier，但 Loom 不应永久依赖它。Worker 地址会变化，存在多种 NAT 类型，而且部分不健康直连路径可能比中继更慢。

## 决策

定义基于稳定节点身份、加密流、路径指标和明确重连语义的传输抽象。优先评估 go-libp2p，并以 iroh 对比困难 NAT 场景。直连失败时使用公网静态 rendezvous/relay。权威状态先使用可靠 stream，再考虑为可丢弃更新引入不可靠 datagram。

Loom 不从零实现 QUIC、TLS、STUN、TURN、ICE 或 NAT 穿透基础组件。

## 影响

首个传输候选需要本地 Java 与 sidecar 桥接。路径策略、背压、集群消息和恢复仍由 Loom 负责。Relay 容量和物理 RTT 仍是部署约束。

## 替代方案

- 永久依赖 EasyTier：不作为项目要求，但可用于开发和对照。
- 直接使用纯 Netty QUIC 或 quic-go：首版还需要自研发现、穿透和 relay，暂不接受。

## 验证

在不同 NAT 类型下比较直连和 relay 的 RTT、丢包、抖动、建连、重连和故障恢复，同时保持集群协议不变。

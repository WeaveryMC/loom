# ADR 0015：验证真实多机迁移与目标 JVM 崩溃恢复

[English](0015-real-multimachine-player-recovery.md) | **简体中文**

- 状态：Accepted
- 日期：2026-12-16

## 背景

ADR 0014 建立了受限的玩家会话交接。本记录覆盖它在独立机器上的部署：VPS coordinator、资源较弱的 A 节点、独立的 B 节点，以及运行在操作者主机上的真实客户端进程。源端和目标端使用相互独立的一次性世界与身份。

## 网络与资源边界

- coordinator 只监听 VPS 回环地址；sidecar 和两个 Minecraft JVM 使用各自节点的本地地址。SSH 目的地使用魔法域名；每个家宽节点主动向 VPS 建立本地 SSH 转发用于控制面，客户端使用操作者提供的 VPS 转发。
- 这是 SSH 中转，不是 EasyTier 直连证明、公网 NAT 穿透或新开放的公网端口。没有修改 EasyTier、防火墙、systemd、Docker 或生产服务端配置。
- 每次运行使用新的 `mktemp` 目录、独立身份与端口、可验证的进程组和有界清理。凭据、真实玩家数据和生产配置不提交到仓库。

## 正常 A→B 验收

最终正常运行使用一个客户端进程和一个 UUID，依次完成 `SEALED -> TARGET_READY -> COMMITTED -> TRANSFER_SENT -> TRANSFER_CONNECT -> ADMITTED`，随后在 B 放置第二块金块。

- 测试 transferId：`7a63140458a241d7a801fd6bfd0417fc`；会话 epoch：`2`；快照 checksum：`e32238ea2ec2938b51a3ee86bf3d7640d6abe12f3f0d2d8fe068727cf1fa83b1`。
- 源端在线、目标在线、目标停止后的 `play_time` 分别为 `173`、`815`、`1374`。源端没有第二块金块，源端针对该方块的审计按要求失败。
- 源端玩家 NBT、stats、advancements 的摘要在迁移和正常停止前后保持字节一致。所有远端进程与一次性目录均已清理。

## 目标 JVM 崩溃与普通 LOGIN 恢复

故障运行使用 `--fault-after-transfer-sent`。在持久化 `TRANSFER_SENT` 后，客户端停在 `TRANSFER_HOLD`；A 释放源端玩家，随后仅向 B 的 Minecraft JVM 发送 SIGKILL。sidecar、coordinator、客户端和转发保持运行。

- B 原 JVM 的 PGID `4287` 被杀死；替换 JVM 的 PGID 为 `22526`。复用相同 world 和端口，但使用新的日志、PID 和 FIFO。
- 再次执行完全相同的 `prepare-target`。第二次 `TARGET_READY` 保留 transferId `41bec021580d45afa95a7a964bc39aa4`、epoch `2` 和 checksum `33f77d606ae1615005f2dbec2814773bed1c8ddefa5051e301dc870c3afc7fd5`。
- session 2 使用普通 `LOGIN`，产生一条 `RECOVERY_ADMITTED ... resumed=true`，并放置第二块金块。没有 `TRANSFER_CONNECT`，也没有第二条恢复记录。
- `JoinComplete` 后，session 3 再次使用普通 LOGIN。它进入放置后的当前位置 `(13319.5, 101.0, 12803.5)`，而不是封存出生点 `(13318.5, 101.0, 12804.5)`，证明旧快照没有重放。
- 源端在线、目标在线、目标停止后的 `play_time` 分别为 `211`、`859`、`1487`。源端摘要仍保持字节一致，源端第二块金块审计按要求失败。

## 验证

- Loom region-client Maven 测试：35 项通过，包括可配置提前续租测试。
- 迁移解析/时间线测试：73 项通过；多机 runner 测试：68 项通过；验收测试：36 项通过。
- ShreddedPaper `compileTestJava` 通过。最终运行使用的 paperclip SHA-256 为 `da6a2d31dbe40e5e1b0e33c8d7a61cf11dee0bb2e38fdc7abb9b0b7debea25e1`。
- 正常运行与故障恢复运行均以退出码 0 结束，并打印 PASS 和已验证的清理结果。完整日志在仓库外生成，不作为玩家数据交付物提交。

## 影响与限制

这里证明的是目标 Minecraft JVM 崩溃/重启后，由操作者重新准备相同目的地并完成恢复，不是物理宿主机故障、coordinator/sidecar 故障、自动故障转移或 HA。未声明 transfer 发送前失败或源端自动接管。没有共享 world-store、生产认证或 NAT 保证。

`LeaseCoordinator` 原有默认续租提前量仍为 2 秒。弱链路验收显式使用 60 秒提前量，使续租在 300 秒租约最后两秒之前开始；这不会关闭 fencing，也不会把租约变成 HA。

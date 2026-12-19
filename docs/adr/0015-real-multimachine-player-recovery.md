# ADR 0015: Prove real multi-machine migration and target-JVM recovery

**English** | [简体中文](0015-real-multimachine-player-recovery.zh-CN.md)

- Status: Accepted
- Date: 2026-12-16

## Context

ADR 0014 established a bounded player-only handoff. This record covers its deployment on separate machines: a VPS coordinator, a weak A node, a separate B node, and a real client process on the operator host. The source and target use independent disposable worlds and identities.

## Network and resource scope

- The coordinator listens on VPS loopback. Sidecars and both Minecraft JVMs use their own node-local addresses. Magic DNS names identify the SSH destinations; each home node makes an outbound SSH local forward to the VPS for the control plane, and the client uses operator-provided VPS forwards.
- This is an SSH relay, not a direct EasyTier connectivity proof, public NAT traversal, or a newly opened public port. No EasyTier, firewall, systemd, Docker, or production server configuration was changed.
- Every run uses fresh `mktemp` directories, independent identities and ports, verified process groups, and bounded cleanup. No credentials, real player data, or production configuration is committed.

## Normal A to B acceptance

The final normal run passed with one client process and one UUID. It required `SEALED -> TARGET_READY -> COMMITTED -> TRANSFER_SENT -> TRANSFER_CONNECT -> ADMITTED`, then a second gold block on B.

- Test transfer ID: `7a63140458a241d7a801fd6bfd0417fc`; session epoch: `2`; snapshot checksum: `e32238ea2ec2938b51a3ee86bf3d7640d6abe12f3f0d2d8fe068727cf1fa83b1`.
- The source online, target online, and target after-stop `play_time` values were `173`, `815`, and `1374`. The source had no second block, and the source audit for that block failed as required.
- Source player NBT, stats, and advancements digests were byte-identical before and after transfer and normal stop. All remote processes and one-time directories were removed.

## Target JVM crash and ordinary LOGIN recovery

The recovery run used `--fault-after-transfer-sent`. After durable `TRANSFER_SENT`, the client waited at `TRANSFER_HOLD`; A released its source player, and only B's Minecraft JVM was killed with SIGKILL. The sidecar, coordinator, client, and forwards stayed up.

- B's original JVM PGID `4287` was killed; the replacement JVM PGID was `22526`. The same world and port were reused with a new log/PID/FIFO set.
- The exact same `prepare-target` was issued again. The second `TARGET_READY` retained transfer ID `41bec021580d45afa95a7a964bc39aa4`, epoch `2`, and checksum `33f77d606ae1615005f2dbec2814773bed1c8ddefa5051e301dc870c3afc7fd5`.
- Session 2 used ordinary `LOGIN`, produced one `RECOVERY_ADMITTED ... resumed=true`, and placed the second gold block. There was no `TRANSFER_CONNECT` and no second recovery record.
- After `JoinComplete`, session 3 made another ordinary LOGIN. It joined at the current post-placement position `(13319.5, 101.0, 12803.5)`, not the sealed spawn `(13318.5, 101.0, 12804.5)`, proving that the old snapshot was not replayed.
- Source online, target online, and target after-stop `play_time` values were `211`, `859`, and `1487`. Source digests again remained byte-identical, and the source audit for the second block failed as required.

## Verification

- Loom region-client Maven tests: 35 passed, including the configurable early-renewal test.
- Migration parser/timeline tests: 73 passed; multi-machine runner tests: 68 passed; acceptance tests: 36 passed.
- ShreddedPaper `compileTestJava` passed. The paperclip used by the final runs has SHA-256 `da6a2d31dbe40e5e1b0e33c8d7a61cf11dee0bb2e38fdc7abb9b0b7debea25e1`.
- The normal run and the recovery run both returned exit code 0 and printed PASS plus verified cleanup. Full logs are generated outside the repository and are not player-data deliverables.

## Consequences and limits

This proves a target Minecraft JVM crash/restart with operator re-preparation of the same destination, not physical host failure, coordinator/sidecar failure, automatic failover, or HA. Failure before transfer was sent and automatic source takeover are not claimed. There is no shared world-store, production authentication, or NAT guarantee.

The legacy `LeaseCoordinator` default renewal margin remains 2 seconds. The weak-link acceptance explicitly uses a 60-second margin so renewal starts before the final two seconds of a 300-second lease; it does not disable fencing or turn the lease into HA.

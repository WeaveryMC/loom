# Region control bridge

**English** | [简体中文](region-control.zh-CN.md)

The versioned contract is `proto/loom/region/v1/region.proto`. The Java implementation is in `java/region-client`; Go protobuf files are committed and Java classes are generated during builds.

## Implemented and tested

- Acquire, renew, and release a leader lease with a bounded RPC deadline.
- Serialize worker mutations and reject stale epochs, expired leases, and writes from standbys.
- Prepare, join, activate, complete, and abort control-plane transfers. Abort after activation is rejected.
- Carry transfer snapshots with integrity checksums and canonical UTC lease timestamps.
- Require leases for the complete 3×3 Region footprint of a ShreddedPaper tick. Network operations are performed off tick threads.
- A real Go-sidecar/Java integration test covering nine lease acquisitions, renewals, releases, and post-release tick denial.

Run `bash scripts/test-region-control.sh` with Go, Java 21, Maven, and Python 3 available. `bash scripts/test-java-bridge.sh` separately verifies transport pings.

## Scope and safety limits

`loom-sidecar --node-id <id> --region-store <directory>` enables an explicitly **single-node development authority**. It accepts control requests only for the configured node ID and binds gRPC to loopback. It is not a coordinator replica or a remote administration API.

Independent Region stores cannot provide cluster-wide fencing. Do not point two JVM workers at separate stores and assume they exclude one another. The two-replica gRPC transfer test verifies protocol and state-machine behavior only; a shared authoritative coordinator and world-data synchronization are still required for real cross-JVM handoff.

The Java `LeaseTable` is a pre-tick guard, not a fence around Minecraft's asynchronous storage I/O. Current ShreddedPaper integration does not serialize or replicate live chunks, entities, block entities, players, or plugin state. It must not be used to tick the same world on two JVMs.

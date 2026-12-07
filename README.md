# Loom

**English** | [简体中文](README.zh-CN.md)

**Weaving machines into one world.**

Loom is an experimental distributed Minecraft server. Its goal is to let multiple machines run one shared world while preserving a single-player-facing server experience and recovering from worker failures.

> **Status:** early design and infrastructure work. Loom is not ready for production worlds.
>
> Loom is not affiliated with, or a distribution of, [Fabric Loom](https://github.com/FabricMC/fabric-loom), the Gradle build plugin.

## Goals

- Run one Minecraft world across multiple workers.
- Give each region exactly one authoritative writer, with leases and fencing epochs.
- Recover failed workers without global world corruption or split-brain writes.
- Keep deployment roles configurable and migratable.
- Preserve existing worlds and support common Paper plugins where practical.
- Provide optional replicated control-plane profiles without requiring them for small deployments.
- Avoid a permanent EasyTier dependency by using pluggable application-layer transports.

Loom does not promise linear scaling for every workload. Players, entities, or redstone concentrated in one dependency domain can remain a hotspot.

## Architecture

Loom uses a separately maintained [ShreddedPaper](https://github.com/MultiPaper/ShreddedPaper) fork for Minecraft 26.3 and adds version-independent infrastructure around it:

- **Node agent:** reconciles desired roles on each machine.
- **Coordinator:** membership, role assignments, leases, epochs, and region scheduling.
- **World store:** authoritative checkpoints, ordered updates, and player data.
- **Workers:** tick assigned regions and synchronize with peers.
- **P2P chunk cache:** read-only, versioned chunk snapshots and update subscriptions.
- **Ingress:** player proxy, limbo fallback, and backend handoff.
- **Transport:** encrypted application-layer P2P with NAT traversal and public relay fallback.

Normal ticks do not wait for a central lock. Ownership changes and recovery use explicit epochs, tick barriers, and durable state.

## Repositories

| Repository | Purpose | License |
| --- | --- | --- |
| `WeaveryMC/loom` | Agent, coordinator, transport, protocols, deployment, integration tests, and design records | GPL-3.0 |
| `WeaveryMC/ShreddedPaper` | Minecraft server fork and version-specific server integration | GPLv3 |

See [the architecture overview](docs/architecture/overview.md), [roadmap](docs/roadmap.md), and [architecture decision records](docs/adr/README.md).

## Development

Loom currently targets Minecraft Java 26.3. A future 1.21.8 integration will use a separate version-specific branch rather than pretending that NMS internals are stable across versions.

Initial plugin compatibility fixtures include EssentialsX, CoreProtect, LuckPerms, and Chunky. Compatibility means tested behavior, including cross-node consistency and recovery—not merely successful plugin startup.

For the current go-libp2p connectivity and benchmark prototype, see the [transport PoC guide](docs/development/transport-poc.md). The [role reconciliation guide](docs/development/role-reconciliation.md) covers declarative assignments and generation fencing. The [coordinator migration guide](docs/development/coordinator-migration.md) covers backups and planned leader handoff. The [Region ownership guide](docs/development/region-ownership.md) covers epoch fencing, checkpoints, and recovery. The [Region synchronization guide](docs/development/region-sync.md) covers P2P snapshots and ordered updates. The [relay guide](docs/development/relay-poc.md), [Java bridge guide](docs/development/java-bridge.md), and [Region control guide](docs/development/region-control.md) cover relay, NAT traversal, JVM integration, and the single-node tick-control prototype.

## Security and operations

Never commit credentials, node authorization files, production deployment settings, player data, or world backups. Public examples use synthetic node IDs and addresses.

Loom should be evaluated on copies of existing worlds with independent backups.

## License

Loom is licensed under [GNU General Public License v3.0](LICENSE). The ShreddedPaper fork remains GPLv3. Third-party components retain their original licenses and notices.

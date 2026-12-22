# Loom placement publisher (`loom-placement-publisher`)

This command runs on the **resident machine** (currently `10.126.126.14`) and publishes a
read-only placement snapshot to the VPS game ingress over an authenticated, outbound
libp2p stream. It is not an authority/placement write API and never exposes a public
listener. The VPS ingress keeps the authoritative placement owner and readiness checks;
this snapshot only replaces the co-located `loom-placement-view` file/HTTP projection
after coordinator/authority moved off node-b.

## Protocol

- Stream protocol: `/loom/ingress-placement/0.1.0` (resident opens the stream to the ingress).
- Newline-delimited JSON `placementpublish.Snapshot`; max line 1 MiB (`MaxSnapshotBytes`).
- Snapshot fields (flattened PlacementView fields plus envelope):
  `protocol_version` (1), `sequence` (positive, persistent monotonic), `resident_peer`
  (publisher libp2p peer ID), `issued_at_ms`, `ttl_ms`, `schema_version`, `revision`,
  `observed_at_ms`, `stale_ms`, `units` (UnitFootprint main/extra), `placements`
  (world/x/z/owner_node_id/generation/state), optional `key_id`, optional `signature`.
- `sequence` is persisted in `--state-dir/placement-sequence` (mode 0600, atomic rename) before
  each write so restarts continue monotonically. Keep the state directory on durable storage
  with the resident data; losing it can make the ingress reject the restarted stream.
- Snapshots are built from `--metadata-path` (coordinator metadata) and `--failover-config`
  using the existing `internal/placementview` projection (same revision hash as t37/t42).
  Invalid, missing or stale metadata is not sent; the ingress TTL then expires and it fails closed.
- TTL defaults: interval 5s, ttl 15s, stale_ms 10s. Interval must be at most half the TTL.
- The publisher only dials the configured `--ingress` multiaddr (direct VPS ingress or ingress
  relay circuit; `--static-relay` reuses the existing VPS relay). No new VPS port is required.

## Optional Ed25519 signature

- `--signing-key <file>` base64 Ed25519 seed (32 bytes) or private key (64 bytes);
  `--signing-key-id <id>` (default `default`).
- Signature = hex Ed25519 over:
  ```
  loom-ingress-placement-v1
  protocol_version=<n>
  schema_version=<n>
  sequence=<n>
  revision=<revision>
  resident_peer=<peer-id>
  issued_at_ms=<n>
  ttl_ms=<n>
  observed_at_ms=<n>
  stale_ms=<n>
  units_sha256=<sha256 of json.Marshal(units)>
  placements_sha256=<sha256 of json.Marshal(placements)>
  ```
- The ingress should require the signature in production with a configured key. The shared
  `internal/placementpublish` package exports `ReadSnapshot`, `Validate`, `Verify`, and the
  canonical constants; the ingress must still call `ingress.ValidatePlacementView` and enforce
  resident-peer allowlist + its own per-peer sequence monotonicity + TTL fail-closed.
- Peer authentication (libp2p peer ID allowlist) is mandatory even when a signature is used.

## Example

```
loom-placement-publisher \
  --identity /home/wuyi/loom-resident/keys/placement-publisher.key \
  --ingress /ip4/193.134.209.37/tcp/443/p2p/<ingress-peer-id> \
  --static-relay /ip4/193.134.209.37/tcp/443/p2p/<relay-peer-id> \
  --metadata-path /home/wuyi/loom-resident/metadata.json \
  --failover-config /home/wuyi/loom-resident/failover.json \
  --state-dir /home/wuyi/loom-resident/state/placement-publisher \
  --interval 5s --ttl 15s --stale-ms 10000 \
  --signing-key /home/wuyi/loom-resident/keys/placement-signing.key \
  --signing-key-id resident-2026
```

`--ingress` must be the ingress libp2p multiaddr (not the player TCP listener). The resident
publisher is outbound-only; ingress must allow the publisher peer ID with --resident-peer, trust its signing key with --resident-key (and --resident-require-signature=true in production), and persist last sequence with --placement-state-dir (resident-last-sequence.json, 0600 atomic); receiver implemented in PR #68.
network implementation). Do not add a public port on the resident host.

## Operational notes

- Run under systemd/restart supervision beside the resident coordinator; log lines include
  `LOOM_PLACEMENT_PUBLISHER_READY`, `LOOM_PLACEMENT_PUBLISHER_SNAPSHOT sequence=... revision=...`,
  and `_BUILD_ERROR`/`_WRITE_ERROR` without payload.
- Ingress must cache the last valid snapshot only while `now <= issued_at_ms + ttl_ms` and the
  embedded PlacementView is within `stale_ms`; disconnect/expiry/replay/lower sequence fails closed.
- This is a migration prerequisite for public game ingress after coordinator moves to the resident
  machine; core worker/authority acceptance can run before ingress wiring, but public routes must
  not be enabled without the authenticated placement feed.

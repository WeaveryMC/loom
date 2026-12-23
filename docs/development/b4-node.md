# B4 node data plane (runtime t210)

Status: lab only; no 25565, no deployment/VPS/NAS/production/old-evidence changes. This is the node side of the frozen B4 path:
`front -> B1 /admit -> grant -> bridge /v1/bridge/register -> bridge Revalidate + NodeGate -> one-time endpoint -> bridge opens /loom/game-tunnel/0.2.0 (M4 v2) -> node (this command) -> local SP backend`.

## Node responsibilities

- Accepts only the B-only libp2p protocol `/loom/game-tunnel/0.2.0`; it never registers the legacy v1 data protocol.
- Allows only configured `--allow-bridge` libp2p peer IDs (the bridge's peer ID; not a header/application claim).
- Reads one strict M4 v2 header (schema `loom.entry.b.tunnel.v2`, protocol_version 2, <=8192 bytes); rejects legacy/plaintext/malformed/duplicate/trailing/wrong-hash headers.
- Re-verifies the selection grant signature and bindings with the pinned B1 keyset (independent of the bridge).
- Calls B1 `POST /v1/entry/node-gate` over mTLS TLS1.3 + ALPN h2 with the node client cert (`--cert/--key/--ca`); verifies the signed NodeGate (schema `loom.entry.b.nodegate/v1`, domain `loom.entry.b.nodegate.v1`) and binds NodeGate to header/grant: node/owner/unit/route_version/worlds/mode/grant/nonce/player/control_epoch/ownership/authority/session/mapping, gate revision, ACTIVE session, NodeReady/PRAReady, PR A freshness, loopback backend, global anchor lease.
- Consumes grant/connection IDs exactly once (optional durable `--replay-store`, 0600, atomic); replay/expired/old owner/epoch/mode is rejected before any backend dial.
- Dials only the local configured `--backend` loopback SP backend (node-a 127.0.0.1:25603 / node-b 127.0.0.1:25604); it never dials `backend_server` from admit/NodeGate (that is the bridge entry, e.g. 127.0.0.1:18201).
- Emits identifier-only `LOOM_B4_NODE` JSON audit lines to stderr; no signed payload bodies, tokens, keys or raw headers.

## Keyset/root files

`--keyset` accepts either a raw B1 `SignedKeyset` JSON or a bundle:
```json
{"signed_keyset": { ...B1 SignedKeyset... }, "root_public_key_b64": "...", "root_key_id": "...", "min_revision": 1}
```
`--root-public-key` accepts a 32-byte Ed25519 root public key as base64 or hex, an Ed25519 PKIX PEM, or JSON with `root_public_key_b64`/`root_public_key_hex`/`public_key_b64` (the root key id comes from `--root-key-id` or the keyset bundle). `--root-key-id` is optional (computed if absent); `--keyset-min-revision` defaults to 1. The root key is pinned from the lab launcher; no environment/header/request value is trusted as a key or commit.

## Lab command

```sh
loom-b4-node \
  --identity /home/wuyi/b1-w8-lab/b4-lab/node-a/libp2p.key \
  --listen /ip4/127.0.0.1/tcp/18300 \
  --node-id node-a --unit U1 --backend 127.0.0.1:25603 \
  --entry-world w8-lab --pr-a-world w8-lab \
  --control-url https://127.0.0.1:18101 \
  --ca <lab-ca.pem> --cert <node-a-client.pem> --key <node-a-client.key> \
  --keyset <launcher-keyset.json> --root-public-key <launcher-root-public.b64> \
  --allow-bridge <bridge-libp2p-peer-id> --replay-store /home/wuyi/b1-w8-lab/b4-lab/node-a/replay.json
```

Startup prints one JSON line with `protocol=/loom/game-tunnel/0.2.0`, `logical_node_id`, libp2p `peer_id`, `unit_id`, `backend`, `control_url`, `entry_world`, `pr_a_world`, `listen_addresses` and `keyset_revision`. The bridge config must use the printed `listen_addresses`/`peer_id`; runtime lab ports are loopback only (node-a 18300, node-b 18301; bridge/launcher ports per network t207/t209: B1 control 18101, authority RPC 18103, bridge API/entry 18201; SP 25603/25604; PR A 18102; sidecar 50051; no 25565).

## Tests

`go test ./internal/gametunnel ./cmd/loom-b4-node` (mTLS TLS1.3/h2 NodeGate client, gate signature/owner/expiry/reject failures, legacy/plaintext header rejection, replay; CI runs full tests).

## Boundaries

NodeGate calls and M4 v2 are lab-only; final B4 requires network t207/t209 launcher+bridge, client-experience t208 front, this node, acceptance independent run and a new captain GO. No fake grant/status-file/global_save; no front-direct backend path.

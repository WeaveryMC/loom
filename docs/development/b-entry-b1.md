# Public Entry B — B1 control-plane lab interface

Status: **B1 lab implementation** (branch `b1/t189-b-admission`); not a deployment and not a Minecraft listener. No 25565, no VPS/NAS/production config or evidence changes. B2 owns the Velocity plugin / dynamic one-time endpoint; B3 owns bridge/node dialing and actual modern-forwarding verification.

## Components

- `internal/w6entry`: additive `EntryRouter.ResolvePrincipal(ctx, Principal, EntryRequest)` using the same read-only W1/W2/W5/mode/PR-A decision as `Resolve`; it also exposes fresh `SessionState`/`SessionOwnerNode` from the same W5 query. Existing `Resolve` semantics remain unchanged.
- `internal/bentry`: control AdmissionService, SelectionGrant/RouteView/NodeGate signing, raw PR A parsing, durable revision/replay store, identity-mode whitelist, source-IP/CIDR allowlist, explicit world/backend maps, mTLS HTTP/2 control listener, and lab fake-peer tests.
- `internal/gametunnel` (`protocol_b.go`): B-only `/loom/game-tunnel/0.2.0` header (`schema=loom.entry.b.tunnel.v2`, `protocol_version=2`). The existing v1 path is untouched and remains for A+/legacy only.

## Control API (private mTLS HTTP/2 JSON)

- Bind: `b-control-listen` must be a literal loopback/private/overlay IP; public/unspecified addresses and port 25565 are rejected (`ValidateControlBind`). `NewControlServer` enforces TLS 1.3, client-certificate auth against the configured CA, ALPN `h2` only, per-fingerprint rate limiting, JSON content type, body caps (16 KiB admit; 8 KiB revalidate/node-gate), query-free POST paths, and strict JSON (unknown/duplicate/missing/trailing rejected).
- Client identities are SHA-256 fingerprints of the raw mTLS client certificate; `front`/`bridge`/`node` allowlists are separate. The server never reads `X-Forwarded-For`, `Forwarded`, `X-Real-IP` or PROXY headers.
- Endpoints: `POST /v1/entry/admit`, `POST /v1/entry/revalidate`, `POST /v1/entry/node-gate` with the schemas in `internal/bentry/types.go`.
- `/admit` order: mTLS/role/front id → request schema/clock/TTL/protocol/offline UUID → source-IP allowlist cross-check → durable request-nonce replay → identity-mode whitelist → explicit world map → one raw PR A fetch → W6 ResolvePrincipal with that same raw snapshot → W2 route/node/backend checks → persistent-revision SelectionGrant.
- `/revalidate` re-checks the signed grant, current `control_epoch` (old-epoch grants are rejected even within TTL), whitelist, mode/world map, fresh raw PR A/W6/W1/W2/W5 state, current unit owner/session and backend binding, then signs a RouteView with a new persistent revision. `/node-gate` additionally requires `owner_node == node_id` and `node_ready` and signs a NodeGate.
- Caller `observed_at_ms` on revalidate/node-gate is informational and never used for authorization; signed `observed_at_ms`, TTL and expiry come from the control clock.

## Signing and byte encoding (frozen test-vector rules)

- B-only Ed25519 keys; `key_id` = lowercase hex SHA-256 of the raw 32-byte public key.
- Domain-separated signature input = `domain UTF-8 bytes || 0x00 || exact payload bytes`. No canonicalization/reserialization is performed or implied; verification uses the exact decoded payload bytes.
- Domains: `loom.entry.b.selection.v1`, `loom.entry.b.routeview.v1`, `loom.entry.b.nodegate.v1`, keyset root `loom.entry.b.keyset.v1`.
- Envelope: `schema`, `payload_b64`, `key_id`, `signature_b64`. `payload_b64`/`signature_b64` use canonical padded standard base64 (strict decode + re-encode equality); payload is the compact UTF-8 JSON object of the corresponding payload struct. Signature is 64 bytes.
- `grant_sha256` = lowercase hex SHA-256 over `base64decode(grant.payload_b64)`. `grant_nonce_hash` = lowercase hex SHA-256 over the UTF-8 bytes of `grant.nonce`. Known vector for `grant_nonce_hash("0123456789abcdef0123456789abcdef")` = `3eb1bd439947eb762998e566ccc2e099c791118b2f40579cc4f7da2b5061b7f9`.
- Keysets are root-signed payloads containing revision, issuance time and domain-tagged public keys; revoked keys stay listed but are never accepted. Equal revision is idempotent only for identical bytes; lower/conflicting revision fails. Private signing keys never leave the control side.

## Offline identity and security model C

- Default/first version is offline (`IdentityMode` empty/`offline`; online is optional and separately approved). Whitelist snapshots declare `identity_mode`; offline and online UUID namespaces never mix and no cross-mode fallback exists.
- Username canonicalization: exact ASCII bytes, length 1..16, `[A-Za-z0-9_]`; no trimming, lowercasing, case folding or Unicode normalization. Case variants are distinct. `OfflineUUID` = Java `UUID.nameUUIDFromBytes("OfflinePlayer:" + name)` (MD5, UUID v3, RFC 4122 variant, lowercase). Known vectors: `Notch`→`b50ad385-829d-3141-a216-7e7d7539ba7f`, `PlayerOne`→`9fcfeca6-a915-30ca-b4d5-90473e8e3017`, `Steve`→`5627dd98-e6be-3c21-b8a8-e92344183641`, `alice`→`40f5db53-a47a-33ee-b1f6-db0e20deded4`, `P1`→`99f7b67d-ff4a-3921-ab18-55d7abaafc82`, runtime B2 `SpikeP1`→`0f108f32-520e-349c-81c4-3784941977eb`.
- Security C = whitelist + source-IP/CIDR allowlist; no login password. `RequireLoginProof` is disabled/not required; if explicitly enabled without an approved vanilla-compatible proof flow, admissions reject rather than inventing one.
- The front/entry must enforce the allowlist on the **actual TCP socket remote address** before admission/backend selection; headers are never trusted. AdmissionService cross-checks the front-reported `peer_ip` as defense in depth. `IPAllowlist.AllowedRemoteAddr` uses only `*net.TCPAddr`; unknown/non-TCP addresses fail closed.
- Allowlist entries are strict literal IPv4/IPv6 or CIDR (no hostname/DNS, no whitespace/zone/list); IPv4-mapped entries are rejected explicitly, while socket-derived IPv4-mapped addresses normalize to IPv4. Empty/missing/malformed/duplicate/overlapping entries and reload failures fail closed; reload is atomic. Public scope rejects `/0`, loopback/private/CGNAT `100.64/10`/link-local/benchmark/documentation/test/multicast/unspecified/ULA/IPv4-mapped ranges; loopback/private/test entries belong to a separate lab scope. The actual public IP/CIDR list must come from the user before opening.
- Offline usernames are spoofable; IP allowlisting is a network boundary, not user authentication. Dynamic IP/NAT/CGNAT/IPv6 privacy/compromised host/trusted-proxy risks are documented; trusted-proxy designs require a separate approval (no header fallback).

## Backend and PR A bindings

- `backend_server` comes only from an explicit loopback `BackendMap` entry keyed by `(owner_node, unit_id)` and exact `(entry_world, pr_a_world, ownership_epoch, authority_version, route_version, mapping_revision)`; there are no wildcards/aliases. Missing/ambiguous/mismatched/tampered maps fail closed. Grant/RouteView/NodeGate carry the same resolved backend; revalidation resolves it fresh.
- PR A is the same-host loopback raw endpoint (`praglobal.Client.Raw` production adapter; status files/`global_save` never used). B independently validates all raw fields (pinned world/runtime_commit/node, observed/last_success freshness, startup READY, config flags, LEADER lease/margin, pending/redirty/unconfirmed, six queue counters, raw `last_success` semantics) and uses the **same one raw snapshot** for W6 and for `global_anchor` (`owner_node`, `owner_epoch`, `lease_term`, `lease_expires_at_ms`), separate from unit owner/epochs/authority/route version.
- Control epoch is a random 128-bit value per process; revision is a persistent uint64 in a bbolt store with an exclusive signer lock (second opener fails closed). Every signed grant/RouteView/NodeGate allocates a fresh revision. Admission nonce replay retention is 15s (>= max grant TTL 5s + 2s clock skew), durable across restart; nonce records survive store reopen. `Store.AcceptLastSeen` provides bridge/node persistent strictly-increasing revision fences.

## M4 v2 B header

- `/loom/game-tunnel/0.2.0`; header schema `loom.entry.b.tunnel.v2`, protocol_version 2, one compact JSON line terminated by `\n`, max 8192 bytes; exact fields only (missing/unknown/duplicate/wrong-type/trailing reject). Fields include `bridge_id`, `node_id`, 128-bit `connection_id`, `unit_id`, `route_version`, both worlds, `mode=unitized`, exact grant envelope, `grant_sha256`, informational `observed_at_ms`. No `route_id`.
- Structural validation checks grant envelope shape, `grant_sha256`, and header/grant binding. Signature/keyset/TTL/replay/NodeGate verification and backend dial are B3 node responsibilities; v1 accepts only A+/legacy and must not be accepted by B.

## Tests and lab observation fields (for B4/t191)

- `go test ./internal/bentry ./internal/gametunnel ./internal/w6entry`; full CI commands `gofmt -l .`, `go test ./...`, `go vet ./...`, `go build ./cmd/...`.
- Lab tests use generated mTLS CA/front/bridge/node/rogue certs, a loopback fake PR A raw endpoint, W6 fakes/wiring and an in-process non-terminating TCP relay. No 25565 listener is created; control listens on an ephemeral 127.0.0.1 port; port 25565 is rejected by bind validation.
- Read-only observation available from B1: HTTP status/response (`decision`, `reason`, IDs, `expires_at_ms`), full signed SelectionGrant/RouteView/NodeGate payloads (world/owner/epoch/route/session/backend/global_anchor/readiness/revision), optional `ServiceOptions.Audit` events with phase/decision/reason and IDs/control_epoch only (no payload bodies/secrets/passwords/IPs/usernames), and the source-IP allowlist result via the rejection reason `source_ip_denied`. The one-time endpoint lifecycle, backend-connect count and event ordering are B2/B3 runtime/plugin observations, not produced by B1.
- B1 uses a **lab** fake PR A endpoint because the current official ShreddedPaper artifact's `runtime_commit` is empty and `praglobal` must fail closed; B1 does not claim real approved-artifact or actual online/offline official-client verification.

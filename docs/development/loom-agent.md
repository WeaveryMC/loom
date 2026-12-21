# Loom standby agent (Phase 2b prototype)

`cmd/loom-agent serve` runs the per-node standby agent. It accepts signed coordinator commands over
the authenticated libp2p protocol `/loom/agent/0.1.0` and writes the standby activation token file
outside the Minecraft world directory. The ShreddedPaper standby gate still verifies the signed
token, enforces TTL/nonce/state monotonicity, and consumes it; the agent is not an authorization
authority and does not start, stop, or inspect Minecraft processes.

## Command envelope

Pojo (`standbyagent.Command`) JSON fields: `protocol_version` (1), `command_id`, `command_seq`, `type`,
`coordinator_node_id`, `issued_at_ms`, `expires_at_ms`, `payload` (compact JSON), `signature` (hex).
The Ed25519 signature covers:

```
loom-agent-command-v1
protocol_version=1
command_id=...
command_seq=...
type=...
coordinator_node_id=...
issued_at_ms=...
expires_at_ms=...
payload_sha256=<sha256 of compact payload>
```

Types: `activate_standby{unit,node_id,signed_token,placement_generation,placement_revision,authority_epoch,world_set_hash,nonce}`; `abort_standby{unit,nonce,reason}`; `health`; `status`.

## Agent behavior

- Peer allowlist (`--coordinator-peer`, repeatable) is checked from the libp2p handshake identity; every command is also Ed25519-verified with `--trust-key` (base64 raw 32-byte public key) and must name `--coordinator-node-id`.
- Ordering/idempotency: signature/coordinator/clock-checks happen before state; a previously recorded `command_id` returns its cached response; `command_seq` must be strictly greater than the durable `last_seq`; `issued_at_ms`/`expires_at_ms` must be within 5s clock skew and at most 5 minutes TTL; rejected commands do not advance sequence or write files.
- `activate_standby` validates payload unit/node, token `key=value` fields (`node_id`, `unit`, `activation_nonce`, optional generation/revision bindings), then atomically writes the token (`temp + fsync + rename + dir fsync`, mode 0600) to `--activation-file`; it refuses to start if that path is inside `--world-directory`.
- `abort_standby` removes an unconsumed token only when the optional nonce matches. An absent token reports `token_absent` or `already_consumed` (it cannot revoke a token already consumed by the gate).
- `health`/`status` are read-only and report only activation-file presence/size and `gate_state_unknown`; they do **not** claim standby readiness. Readiness must come from the product gate/READY state (future ShreddedPaper readiness-file emitter + route projection; see `logs/m3-standby-phase2b2-implementation-plan.md` §7).
- State (`agent-state.json`, 0600) lives in `--state-dir`; the agent keeps the last 512 command results for idempotent retries.

## Example

```
loom-agent serve \
  --identity /var/lib/loom/agent.key \
  --node-id node-b --unit main-region \
  --activation-file /var/lib/loom/standby/standby.activation \
  --world-directory /var/lib/loom/node-b/world \
  --state-dir /var/lib/loom/standby/agent-state \
  --coordinator-node-id coordinator \
  --coordinator-peer <coordinator-libp2p-peer-id> \
  --trust-key /etc/loom/standby-trust-default.pub \
  --static-relay <relay-multiaddr> --wait-for-relay 60s
```

## Limits (Phase 2b prototype)

- The coordinator-side sender (`SendCommand`) is a Go helper in `internal/standbyagent`; wiring `loom-failover`/coordinator to send over the agent instead of writing a local file is a later step (same-host local-file path remains for t33 and earlier deployments).
- No token verification/consumption in the agent (gate does it), no gate-state observation, no readiness report, no HA/leader election, no TLS beyond libp2p transport, no key rotation beyond multiple allowlisted peers/coordinator ID pinning.
- Multiple coordinator peers may be allowlisted, but one `coordinator_node_id`/trust key is pinned per agent; coordinator HA/dual-signer is later.
- Single command stream per connection; agent does not accept arbitrary shell/path commands.

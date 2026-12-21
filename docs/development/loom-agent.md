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
- Path boundary: `--world-directory`, `--activation-file`, `--state-dir` must be absolute; the world directory is required. Paths are canonicalized by resolving symlinks in the deepest existing ancestor (nonexistent tails preserved), then both the activation file and the agent state file (`<state-dir>/agent-state.json`) must be outside the world directory. Relative/empty world paths and symlinked-world escapes are rejected at startup.
- Ordering/idempotency: signature/coordinator checks happen first; a previously recorded `command_id` returns its cached response (even after its TTL expired, so retries are idempotent), and a reused `command_id` with a different canonical command is rejected with `command_id_conflict` (fingerprint retained with the result). New commands require `issued_at_ms`/`expires_at_ms` within 5s clock skew and at most 5 minutes TTL, and `command_seq` strictly greater than the durable `last_seq`. Envelope/signature/clock/sequence rejections do not advance state. A command accepted for execution is write-ahead persisted as `pending` (sequence reserved) **before** any token side effect, then its final result is persisted: if the initial persist fails the command returns `state_persist_failed` with no side effect; if the final persist fails the side effect may have happened, the response is `state_persist_failed`, and retrying the same command resumes the pending command idempotently only while it is still the latest accepted command (`state.last_seq == command.command_seq`); any later accepted command (for example `abort_standby`) supersedes an unfinished pending activation, and retrying the old pending command returns `stale_sequence` without re-executing. Signed commands that execute but fail handler-level checks (token/binding/unit mismatch) advance sequence and cache the failure response, so retries return that cached failure (and do not re-execute). A token write whose rename succeeded but whose directory fsync failed is reported as applied (`token_written` with `directory_sync_unconfirmed` detail), never cached as a failed write; the token may already be consumed, so applied is the safe semantics. The same applied-on-rename semantics applies to the durable state file.
- `activate_standby` validates payload unit/node and token `key=value` fields (`node_id`, `unit`, `activation_nonce`). For signed v2 tokens the command must carry a non-empty `placement_generation`, `placement_revision` and `world_set_hash`; token `placement_generation`/`placement_revision` must match, and token `authority_epoch` must exist and equal the command `authority_epoch`. Legacy unsigned v1 tokens have no authority epoch/revision binding (bindings are checked when supplied). The token is then written atomically (`temp + fsync + rename + dir fsync`, mode 0600) to `--activation-file`.
- `abort_standby` removes an unconsumed token only when the optional nonce matches. An absent token reports `token_absent` or `already_consumed` (it cannot revoke a token already consumed by the gate).
- `health`/`status` are read-only and report only activation-file presence/size and `gate_state_unknown`; a stat error or directory at the activation path returns `activation_stat_failed`; they do **not** claim standby readiness. Readiness must come from the product gate/READY state (future ShreddedPaper readiness-file emitter + route projection; see `logs/m3-standby-phase2b2-implementation-plan.md` §7).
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

- The coordinator-side sender (`SendCommand`) is a Go helper in `internal/standbyagent`; it checks the response `protocol_version` and `command_id` match the sent command. Wiring `loom-failover`/coordinator to send over the agent instead of writing a local file is a later step (same-host local-file path remains for t33 and earlier deployments).
- v2 command `world_set_hash` is signed but not yet cross-checked against a token field (merged v2 tokens do not carry `world_set_hash`); authority-side VerifyStandbyActivation (PR A) will validate it against placement. This agent validates non-empty presence and binding fields but is not an authority.
- No token verification/consumption in the agent (gate does it), no gate-state observation, no readiness report, no HA/leader election, no TLS beyond libp2p transport, no key rotation beyond multiple allowlisted peers/coordinator ID pinning.
- Multiple coordinator peers may be allowlisted, but one `coordinator_node_id`/trust key is pinned per agent; coordinator HA/dual-signer is later.
- Single command stream per connection; agent does not accept arbitrary shell/path commands.

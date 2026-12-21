// Package standbyagent implements the authenticated coordinator-to-standby command stream
// (protocol /loom/agent/0.1.0). It only writes the standby activation token file; the
// ShreddedPaper standby gate independently verifies and consumes that token.
package standbyagent

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WeaveryMC/loom/internal/transport"
)

const (
	CommandProtocol        = "/loom/agent/0.1.0"
	CommandProtocolVersion = 1
	commandSignatureDomain = "loom-agent-command-v1"
	TypeActivate           = "activate_standby"
	TypeAbort              = "abort_standby"
	TypeHealth             = "health"
	TypeStatus             = "status"
	maxCommandBytes        = 64 << 10
	maxResponseBytes       = 64 << 10
	maxTokenBytes          = 64 << 10
	maxCommandTTL          = 5 * time.Minute
	clockSkew              = 5 * time.Second
	maxStoredResults       = 512
	pendingReason          = "pending"
)

var (
	errSyncAfterRename = errors.New("directory sync failed after rename")
	commandIDPattern   = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	nodeIDPattern      = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)
	unitPattern        = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)
)

// Command is the signed coordinator command envelope. Payload is compact JSON.
type Command struct {
	ProtocolVersion   int             `json:"protocol_version"`
	CommandID         string          `json:"command_id"`
	CommandSeq        uint64          `json:"command_seq"`
	Type              string          `json:"type"`
	CoordinatorNodeID string          `json:"coordinator_node_id"`
	IssuedAtMS        int64           `json:"issued_at_ms"`
	ExpiresAtMS       int64           `json:"expires_at_ms"`
	Payload           json.RawMessage `json:"payload,omitempty"`
	Signature         string          `json:"signature"`
}

// ActivatePayload carries the signed standby token and its placement bindings.
type ActivatePayload struct {
	Unit                string `json:"unit"`
	NodeID              string `json:"node_id"`
	Token               string `json:"signed_token"`
	PlacementGeneration uint64 `json:"placement_generation"`
	PlacementRevision   string `json:"placement_revision"`
	AuthorityEpoch      uint64 `json:"authority_epoch"`
	WorldSetHash        string `json:"world_set_hash"`
	Nonce               string `json:"nonce"`
}

// AbortPayload asks the agent to remove an unconsumed activation token.
type AbortPayload struct {
	Unit   string `json:"unit"`
	Nonce  string `json:"nonce,omitempty"`
	Reason string `json:"reason,omitempty"`
}

// Response is the agent reply to one command.
type Response struct {
	ProtocolVersion       int    `json:"protocol_version"`
	CommandID             string `json:"command_id"`
	OK                    bool   `json:"ok"`
	Reason                string `json:"reason"`
	ObservedAtMS          int64  `json:"observed_at_ms"`
	ActivationFilePresent bool   `json:"activation_file_present"`
	ActivationFileSize    int64  `json:"activation_file_size,omitempty"`
	Detail                string `json:"detail,omitempty"`
}

// Config configures one standby agent.
type Config struct {
	NodeID                  string
	Unit                    string
	ActivationFile          string
	StateDir                string
	WorldDirectory          string
	CoordinatorNodeID       string
	TrustedPublicKey        ed25519.PublicKey
	AllowedCoordinatorPeers map[string]struct{}
	Now                     func() time.Time
}

// Agent validates signed commands and maintains durable sequence/idempotency state.
type Agent struct {
	config     Config
	mu         sync.Mutex
	writeState func(string, []byte) error
	writeToken func(string, []byte) error
}

type agentState struct {
	LastSeq      uint64              `json:"last_seq"`
	Results      map[string]Response `json:"results,omitempty"`
	Fingerprints map[string]string   `json:"fingerprints,omitempty"`
}

// New validates config and returns an agent. The activation file must be outside the
// configured world directory; it is never inside a Minecraft world.
func New(config Config) (*Agent, error) {
	if !nodeIDPattern.MatchString(config.NodeID) {
		return nil, errors.New("invalid agent node_id")
	}
	if !unitPattern.MatchString(config.Unit) {
		return nil, errors.New("invalid agent unit")
	}
	if config.CoordinatorNodeID == "" {
		return nil, errors.New("coordinator_node_id is required")
	}
	if len(config.TrustedPublicKey) != ed25519.PublicKeySize {
		return nil, errors.New("trusted coordinator public key must be 32 bytes")
	}
	if config.WorldDirectory == "" || !filepath.IsAbs(config.WorldDirectory) {
		return nil, errors.New("world directory is required and must be absolute")
	}
	if !filepath.IsAbs(config.ActivationFile) || !filepath.IsAbs(config.StateDir) {
		return nil, errors.New("activation file and state dir must be absolute paths")
	}
	world, err := canonicalPath(config.WorldDirectory)
	if err != nil {
		return nil, fmt.Errorf("resolve world directory: %w", err)
	}
	activation, err := canonicalPath(config.ActivationFile)
	if err != nil {
		return nil, fmt.Errorf("resolve activation file: %w", err)
	}
	stateDir, err := canonicalPath(config.StateDir)
	if err != nil {
		return nil, fmt.Errorf("resolve state dir: %w", err)
	}
	stateFile := filepath.Join(stateDir, "agent-state.json")
	if isWithinDirectory(world, activation) {
		return nil, fmt.Errorf("activation file %s must be outside world directory %s", activation, world)
	}
	if isWithinDirectory(world, stateFile) {
		return nil, fmt.Errorf("state file %s must be outside world directory %s", stateFile, world)
	}
	if activation == stateFile {
		return nil, errors.New("activation file and agent state file must differ")
	}
	if len(config.AllowedCoordinatorPeers) == 0 {
		return nil, errors.New("at least one coordinator peer must be allowlisted")
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	config.WorldDirectory = world
	config.ActivationFile = activation
	config.StateDir = stateDir
	agent := &Agent{config: config}
	agent.writeState = func(path string, data []byte) error {
		return writeFileAtomic(path, data, 0o600)
	}
	agent.writeToken = func(path string, data []byte) error {
		return writeFileAtomic(path, data, 0o600)
	}
	return agent, nil
}

// canonicalPath resolves symlinks in the deepest existing ancestor while preserving the
// remaining path components, so nonexistent files under symlinked directories are checked
// against their real location.
func canonicalPath(path string) (string, error) {
	path = filepath.Clean(path)
	existing := path
	var suffix []string
	for {
		resolved, err := filepath.EvalSymlinks(existing)
		if err == nil {
			for index := len(suffix) - 1; index >= 0; index-- {
				resolved = filepath.Join(resolved, suffix[index])
			}
			return resolved, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		parent := filepath.Dir(existing)
		if parent == existing {
			return "", err
		}
		suffix = append(suffix, filepath.Base(existing))
		existing = parent
	}
}

func isWithinDirectory(base, candidate string) bool {
	rel, err := filepath.Rel(base, candidate)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

// LoadTrustPublicKey reads a base64 raw 32-byte Ed25519 public key.
func LoadTrustPublicKey(path string) (ed25519.PublicKey, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read trust public key: %w", err)
	}
	text := strings.TrimSpace(string(raw))
	decoded, err := base64.StdEncoding.DecodeString(text)
	if err != nil {
		return nil, fmt.Errorf("decode trust public key: %w", err)
	}
	if len(decoded) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("trust public key must decode to 32 bytes, got %d", len(decoded))
	}
	return ed25519.PublicKey(decoded), nil
}

func compactPayload(payload json.RawMessage) ([]byte, error) {
	if len(payload) == 0 {
		return nil, nil
	}
	var generic any
	if err := json.Unmarshal(payload, &generic); err != nil {
		return nil, fmt.Errorf("payload is not valid JSON: %w", err)
	}
	return json.Marshal(generic)
}

func payloadHash(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

func canonicalCommand(command Command, compactedPayload []byte) []byte {
	return []byte(fmt.Sprintf("%s\nprotocol_version=%d\ncommand_id=%s\ncommand_seq=%d\ntype=%s\ncoordinator_node_id=%s\nissued_at_ms=%d\nexpires_at_ms=%d\npayload_sha256=%s\n",
		commandSignatureDomain, command.ProtocolVersion, command.CommandID, command.CommandSeq, command.Type,
		command.CoordinatorNodeID, command.IssuedAtMS, command.ExpiresAtMS, payloadHash(compactedPayload)))
}

// SignCommand compacts the payload and sets the Ed25519 signature.
func SignCommand(privateKey ed25519.PrivateKey, command *Command) error {
	if len(privateKey) != ed25519.PrivateKeySize {
		return errors.New("coordinator signing key must be 64 bytes")
	}
	compacted, err := compactPayload(command.Payload)
	if err != nil {
		return err
	}
	command.Payload = json.RawMessage(compacted)
	command.Signature = hex.EncodeToString(ed25519.Sign(privateKey, canonicalCommand(*command, compacted)))
	return nil
}

// VerifyCommand verifies envelope shape and the coordinator signature.
func VerifyCommand(publicKey ed25519.PublicKey, command Command) error {
	if reason := validateEnvelope(command); reason != "" {
		return errors.New(reason)
	}
	if len(publicKey) != ed25519.PublicKeySize {
		return errors.New("invalid public key")
	}
	compacted, err := compactPayload(command.Payload)
	if err != nil {
		return errors.New("payload_invalid")
	}
	signature, err := hex.DecodeString(command.Signature)
	if err != nil || len(signature) != ed25519.SignatureSize {
		return errors.New("signature_invalid")
	}
	if !ed25519.Verify(publicKey, canonicalCommand(command, compacted), signature) {
		return errors.New("signature_invalid")
	}
	return nil
}

func validateEnvelope(command Command) string {
	if command.ProtocolVersion != CommandProtocolVersion {
		return "protocol_version"
	}
	if !commandIDPattern.MatchString(command.CommandID) {
		return "command_id"
	}
	if command.CommandSeq == 0 {
		return "command_seq"
	}
	switch command.Type {
	case TypeActivate, TypeAbort, TypeHealth, TypeStatus:
	default:
		return "unsupported_command"
	}
	if command.CoordinatorNodeID == "" {
		return "coordinator_node_id"
	}
	if command.IssuedAtMS <= 0 || command.ExpiresAtMS <= 0 {
		return "ttl"
	}
	return ""
}

func (agent *Agent) now() time.Time { return agent.config.Now().UTC() }

// Handle validates and applies one command. Envelope, signature, clock and sequence
// rejections do not advance durable state; commands accepted for execution are
// idempotent by command_id, and handler-level failures are recorded with the sequence.
func (agent *Agent) Handle(command Command) Response {
	agent.mu.Lock()
	defer agent.mu.Unlock()
	now := agent.now()
	response := Response{ProtocolVersion: CommandProtocolVersion, CommandID: command.CommandID, ObservedAtMS: now.UnixMilli()}
	fail := func(reason string) Response {
		response.OK = false
		response.Reason = reason
		return response
	}
	if reason := validateEnvelope(command); reason != "" {
		return fail(reason)
	}
	if command.CoordinatorNodeID != agent.config.CoordinatorNodeID {
		return fail("coordinator_mismatch")
	}
	if err := VerifyCommand(agent.config.TrustedPublicKey, command); err != nil {
		reason := err.Error()
		if reason == "" {
			reason = "signature_invalid"
		}
		return fail(reason)
	}
	state, err := agent.loadState()
	if err != nil {
		return fail("state_read_failed")
	}
	persistFailure := func() Response {
		return Response{ProtocolVersion: CommandProtocolVersion, CommandID: command.CommandID, ObservedAtMS: now.UnixMilli(), OK: false, Reason: "state_persist_failed"}
	}
	fingerprint := commandFingerprint(command)
	if cached, ok := state.Results[command.CommandID]; ok {
		if recorded, ok := state.Fingerprints[command.CommandID]; ok && recorded != fingerprint {
			return fail("command_id_conflict")
		}
		if cached.Reason != pendingReason {
			return cached
		}
		// Only the latest accepted command may resume. A later accepted command (for
		// example abort_standby) supersedes an unfinished pending activation.
		if state.LastSeq != command.CommandSeq {
			return fail("stale_sequence")
		}
		response = Response{ProtocolVersion: CommandProtocolVersion, CommandID: command.CommandID, ObservedAtMS: now.UnixMilli()}
		switch command.Type {
		case TypeActivate:
			agent.executeActivate(command.Payload, &response)
		case TypeAbort:
			agent.executeAbort(command.Payload, &response)
		case TypeHealth, TypeStatus:
			agent.executeStatus(&response)
		}
		state.Results[command.CommandID] = response
		if err := agent.saveState(state); err != nil {
			return persistFailure()
		}
		return response
	}
	if command.IssuedAtMS > now.Add(clockSkew).UnixMilli() {
		return fail("not_yet_valid")
	}
	if command.ExpiresAtMS <= now.UnixMilli() {
		return fail("expired")
	}
	if command.ExpiresAtMS <= command.IssuedAtMS || time.Duration(command.ExpiresAtMS-command.IssuedAtMS)*time.Millisecond > maxCommandTTL {
		return fail("ttl_invalid")
	}
	if command.CommandSeq <= state.LastSeq {
		return fail("stale_sequence")
	}
	if state.Results == nil {
		state.Results = map[string]Response{}
	}
	if state.Fingerprints == nil {
		state.Fingerprints = map[string]string{}
	}
	// Write-ahead: reserve the sequence and mark the command pending before any file side effect.
	state.LastSeq = command.CommandSeq
	state.Results[command.CommandID] = Response{ProtocolVersion: CommandProtocolVersion, CommandID: command.CommandID, ObservedAtMS: now.UnixMilli(), OK: false, Reason: pendingReason}
	state.Fingerprints[command.CommandID] = fingerprint
	if err := agent.saveState(state); err != nil {
		return persistFailure()
	}
	switch command.Type {
	case TypeActivate:
		agent.executeActivate(command.Payload, &response)
	case TypeAbort:
		agent.executeAbort(command.Payload, &response)
	case TypeHealth, TypeStatus:
		agent.executeStatus(&response)
	}
	state.Results[command.CommandID] = response
	state.Fingerprints[command.CommandID] = fingerprint
	pruneResults(state)
	if err := agent.saveState(state); err != nil {
		return persistFailure()
	}
	return response
}

func commandFingerprint(command Command) string {
	compacted, err := compactPayload(command.Payload)
	if err != nil {
		compacted = command.Payload
	}
	sum := sha256.Sum256(canonicalCommand(command, compacted))
	return hex.EncodeToString(sum[:])
}

func pruneResults(state agentState) {
	for len(state.Results) > maxStoredResults {
		var oldestID string
		for id := range state.Results {
			if oldestID == "" || id < oldestID {
				oldestID = id
			}
		}
		delete(state.Results, oldestID)
		delete(state.Fingerprints, oldestID)
	}
}

func (agent *Agent) executeActivate(payload json.RawMessage, response *Response) {
	var activate ActivatePayload
	if err := json.Unmarshal(payload, &activate); err != nil {
		response.OK = false
		response.Reason = "payload_invalid"
		return
	}
	if activate.Unit != agent.config.Unit {
		response.OK = false
		response.Reason = "unit_mismatch"
		return
	}
	if activate.NodeID != agent.config.NodeID {
		response.OK = false
		response.Reason = "node_mismatch"
		return
	}
	if activate.Nonce == "" || activate.Token == "" || len(activate.Token) > maxTokenBytes {
		response.OK = false
		response.Reason = "token_invalid"
		return
	}
	fields, err := parseTokenFields(activate.Token)
	if err != nil {
		response.OK = false
		response.Reason = "token_invalid"
		return
	}
	if fields["node_id"] != agent.config.NodeID {
		response.OK = false
		response.Reason = "token_node_mismatch"
		return
	}
	if fields["unit"] != agent.config.Unit {
		response.OK = false
		response.Reason = "token_unit_mismatch"
		return
	}
	if fields["activation_nonce"] != activate.Nonce {
		response.OK = false
		response.Reason = "token_nonce_mismatch"
		return
	}
	protocol := fields["protocol_version"]
	if protocol != "1" && protocol != "2" {
		response.OK = false
		response.Reason = "token_invalid"
		return
	}
	if protocol == "2" {
		// Signed v2 tokens must carry the full placement/authority binding.
		if activate.PlacementGeneration == 0 || activate.PlacementRevision == "" || activate.WorldSetHash == "" {
			response.OK = false
			response.Reason = "binding_required"
			return
		}
		if value, err := strconv.ParseUint(fields["placement_generation"], 10, 64); err != nil || value != activate.PlacementGeneration {
			response.OK = false
			response.Reason = "token_generation_mismatch"
			return
		}
		if fields["placement_revision"] != activate.PlacementRevision {
			response.OK = false
			response.Reason = "token_revision_mismatch"
			return
		}
		rawEpoch, ok := fields["authority_epoch"]
		if !ok {
			response.OK = false
			response.Reason = "token_epoch_missing"
			return
		}
		if epoch, err := strconv.ParseUint(rawEpoch, 10, 64); err != nil || epoch != activate.AuthorityEpoch {
			response.OK = false
			response.Reason = "token_epoch_mismatch"
			return
		}
	} else {
		// Legacy unsigned v1 tokens have no authority_epoch/revision binding; bind when supplied.
		if activate.PlacementGeneration != 0 {
			if value, err := strconv.ParseUint(fields["placement_generation"], 10, 64); err != nil || value != activate.PlacementGeneration {
				response.OK = false
				response.Reason = "token_generation_mismatch"
				return
			}
		}
		if activate.PlacementRevision != "" && fields["placement_revision"] != "" && fields["placement_revision"] != activate.PlacementRevision {
			response.OK = false
			response.Reason = "token_revision_mismatch"
			return
		}
	}
	writer := agent.writeToken
	if writer == nil {
		writer = func(path string, data []byte) error { return writeFileAtomic(path, data, 0o600) }
	}
	writeErr := writer(agent.config.ActivationFile, []byte(activate.Token))
	if writeErr != nil && !errors.Is(writeErr, errSyncAfterRename) {
		response.OK = false
		response.Reason = "token_write_failed"
		return
	}
	response.ActivationFilePresent = true
	response.ActivationFileSize = int64(len(activate.Token))
	response.OK = true
	response.Reason = "token_written"
	sum := sha256.Sum256([]byte(activate.Token))
	response.Detail = "token_sha256=" + hex.EncodeToString(sum[:])
	if writeErr != nil {
		response.Detail += "; directory_sync_unconfirmed"
	}
}

func (agent *Agent) executeAbort(payload json.RawMessage, response *Response) {
	var abort AbortPayload
	if err := json.Unmarshal(payload, &abort); err != nil {
		response.OK = false
		response.Reason = "payload_invalid"
		return
	}
	if abort.Unit != agent.config.Unit {
		response.OK = false
		response.Reason = "unit_mismatch"
		return
	}
	raw, err := os.ReadFile(agent.config.ActivationFile)
	if errors.Is(err, os.ErrNotExist) {
		consumed, _ := filepath.Glob(agent.config.ActivationFile + ".consumed-*")
		response.OK = true
		response.ActivationFilePresent = false
		if len(consumed) > 0 {
			response.Reason = "already_consumed"
		} else {
			response.Reason = "token_absent"
		}
		return
	}
	if err != nil {
		response.OK = false
		response.Reason = "token_read_failed"
		return
	}
	if abort.Nonce != "" {
		fields, parseErr := parseTokenFields(string(raw))
		if parseErr != nil || fields["activation_nonce"] != abort.Nonce {
			response.OK = false
			response.Reason = "nonce_mismatch"
			return
		}
	}
	if err := os.Remove(agent.config.ActivationFile); err != nil {
		response.OK = false
		response.Reason = "token_remove_failed"
		return
	}
	_ = syncDirectory(filepath.Dir(agent.config.ActivationFile))
	response.OK = true
	response.Reason = "token_removed"
	response.ActivationFilePresent = false
	response.Detail = "reason=" + abort.Reason
}

func (agent *Agent) executeStatus(response *Response) {
	info, err := os.Stat(agent.config.ActivationFile)
	response.OK = true
	response.Reason = "ok"
	if err == nil {
		if info.IsDir() {
			response.OK = false
			response.Reason = "activation_stat_failed"
			response.Detail = "activation path is a directory"
			return
		}
		response.ActivationFilePresent = true
		response.ActivationFileSize = info.Size()
		response.Detail = "gate_state_unknown; activation_file_present"
		return
	}
	if !errors.Is(err, os.ErrNotExist) {
		response.OK = false
		response.Reason = "activation_stat_failed"
		response.Detail = "gate_state_unknown; activation_stat_error"
		return
	}
	response.ActivationFilePresent = false
	response.Detail = "gate_state_unknown; activation_file_absent"
}

func parseTokenFields(token string) (map[string]string, error) {
	if token == "" || len(token) > maxTokenBytes || strings.ContainsRune(token, 0) {
		return nil, errors.New("invalid token")
	}
	fields := map[string]string{}
	lines := strings.Split(strings.ReplaceAll(token, "\r\n", "\n"), "\n")
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok || key == "" || strings.ContainsAny(key, " \t") {
			return nil, errors.New("malformed token line")
		}
		if _, exists := fields[key]; exists {
			return nil, errors.New("duplicate token key")
		}
		fields[key] = value
	}
	if fields["protocol_version"] == "" || fields["node_id"] == "" || fields["unit"] == "" || fields["activation_nonce"] == "" {
		return nil, errors.New("token lacks required fields")
	}
	return fields, nil
}

func (agent *Agent) statePath() string {
	return filepath.Join(agent.config.StateDir, "agent-state.json")
}

func (agent *Agent) loadState() (agentState, error) {
	raw, err := os.ReadFile(agent.statePath())
	if errors.Is(err, os.ErrNotExist) {
		return agentState{Results: map[string]Response{}}, nil
	}
	if err != nil {
		return agentState{}, err
	}
	var state agentState
	if err := json.Unmarshal(raw, &state); err != nil {
		return agentState{}, err
	}
	if state.Results == nil {
		state.Results = map[string]Response{}
	}
	if state.Fingerprints == nil {
		state.Fingerprints = map[string]string{}
	}
	return state, nil
}

func (agent *Agent) saveState(state agentState) error {
	raw, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	writer := agent.writeState
	if writer == nil {
		writer = func(path string, data []byte) error { return writeFileAtomic(path, data, 0o600) }
	}
	if err := writer(agent.statePath(), append(raw, 10)); err != nil && !errors.Is(err, errSyncAfterRename) {
		return err
	}
	return nil
}

func writeFileAtomic(path string, data []byte, mode os.FileMode) error {
	directory := filepath.Dir(path)
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return err
	}
	temporary, err := os.CreateTemp(directory, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	name := temporary.Name()
	cleanup := func() { _ = os.Remove(name) }
	if err := temporary.Chmod(mode); err != nil {
		_ = temporary.Close()
		cleanup()
		return err
	}
	if _, err := temporary.Write(data); err != nil {
		_ = temporary.Close()
		cleanup()
		return err
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		cleanup()
		return err
	}
	if err := temporary.Close(); err != nil {
		cleanup()
		return err
	}
	if err := os.Rename(name, path); err != nil {
		cleanup()
		return err
	}
	if err := syncDirectory(directory); err != nil {
		return fmt.Errorf("%w: %v", errSyncAfterRename, err)
	}
	return nil
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

// Register installs the authenticated libp2p stream handler. Only allowlisted coordinator
// peers are admitted; every command is still independently signature-verified.
func (agent *Agent) Register(node transport.Transport) error {
	if node == nil || agent == nil {
		return errors.New("agent transport and agent are required")
	}
	node.SetStreamHandler(CommandProtocol, func(stream transport.Stream) {
		peer, ok := stream.(transport.PeerStream)
		if !ok {
			_ = stream.Reset()
			return
		}
		if _, allowed := agent.config.AllowedCoordinatorPeers[peer.RemotePeerID()]; !allowed {
			_ = stream.Reset()
			return
		}
		_ = peer.SetDeadline(time.Now().Add(10 * time.Second))
		var command Command
		if err := json.NewDecoder(io.LimitReader(stream, maxCommandBytes+1)).Decode(&command); err != nil {
			_ = stream.Reset()
			return
		}
		response := agent.Handle(command)
		if err := json.NewEncoder(stream).Encode(response); err != nil {
			_ = stream.Reset()
			return
		}
		_ = stream.Close()
	})
	return nil
}

// Serve registers the stream handler and blocks until ctx is cancelled.
func Serve(ctx context.Context, node transport.Transport, agent *Agent) error {
	if err := agent.Register(node); err != nil {
		return err
	}
	<-ctx.Done()
	return nil
}

// SendCommand opens one authenticated stream and sends a single command envelope.
func SendCommand(ctx context.Context, node transport.Transport, peerAddress string, command Command) (Response, error) {
	if node == nil || peerAddress == "" {
		return Response{}, errors.New("node and peer address are required")
	}
	stream, err := node.OpenStream(ctx, peerAddress, CommandProtocol)
	if err != nil {
		return Response{}, err
	}
	defer stream.Close()
	if peer, ok := stream.(transport.PeerStream); ok {
		_ = peer.SetDeadline(time.Now().Add(15 * time.Second))
	}
	if err := json.NewEncoder(stream).Encode(command); err != nil {
		return Response{}, err
	}
	if err := stream.CloseWrite(); err != nil {
		return Response{}, err
	}
	var response Response
	if err := json.NewDecoder(io.LimitReader(stream, maxResponseBytes+1)).Decode(&response); err != nil {
		return Response{}, err
	}
	if response.ProtocolVersion != CommandProtocolVersion || response.CommandID != command.CommandID {
		return Response{}, fmt.Errorf("agent response identity mismatch: command_id=%q protocol=%d", response.CommandID, response.ProtocolVersion)
	}
	return response, nil
}

package standbyagent

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/transport"
)

const testNowMS int64 = 1800000000000
const testNonce = "0123456789abcdef0123456789abcdef"

func testNow() time.Time { return time.UnixMilli(testNowMS).UTC() }

func testToken(node, unit, nonce string) string {
	return strings.Join([]string{
		"protocol_version=2",
		"node_id=" + node,
		"owner_node_id=" + node,
		"unit=" + unit,
		"placement_generation=5",
		"expected_lease_epoch=0",
		"activation_nonce=" + nonce,
		"issued_at_ms=1799999990000",
		"ttl_ms=30000",
		"coordinator_node_id=coordinator",
		"placement_revision=rev-1",
		"authority_epoch=1",
		"key_id=default",
		"signature=00",
	}, "\n") + "\n"
}

func newTestAgent(t *testing.T) (*Agent, ed25519.PrivateKey, string, string) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	activation := filepath.Join(directory, "run", "standby.activation")
	stateDir := filepath.Join(directory, "run", "state")
	agent, err := New(Config{
		NodeID: "node-b", Unit: "main-region", ActivationFile: activation, StateDir: stateDir,
		WorldDirectory: filepath.Join(directory, "node-b", "world"), CoordinatorNodeID: "coordinator",
		TrustedPublicKey: public, AllowedCoordinatorPeers: map[string]struct{}{"coordinator-peer": {}},
		Now: testNow,
	})
	if err != nil {
		t.Fatal(err)
	}
	return agent, private, activation, stateDir
}

func activateCommand(t *testing.T, private ed25519.PrivateKey, id string, seq uint64, issued, expires int64, token, nonce string) Command {
	t.Helper()
	payload, err := json.Marshal(ActivatePayload{Unit: "main-region", NodeID: "node-b", Token: token,
		PlacementGeneration: 5, PlacementRevision: "rev-1", AuthorityEpoch: 1, WorldSetHash: "hash-1", Nonce: nonce})
	if err != nil {
		t.Fatal(err)
	}
	command := Command{ProtocolVersion: 1, CommandID: id, CommandSeq: seq, Type: TypeActivate,
		CoordinatorNodeID: "coordinator", IssuedAtMS: issued, ExpiresAtMS: expires, Payload: payload}
	if err := SignCommand(private, &command); err != nil {
		t.Fatal(err)
	}
	return command
}

func abortCommand(t *testing.T, private ed25519.PrivateKey, id string, seq uint64, nonce, reason string) Command {
	t.Helper()
	payload, err := json.Marshal(AbortPayload{Unit: "main-region", Nonce: nonce, Reason: reason})
	if err != nil {
		t.Fatal(err)
	}
	command := Command{ProtocolVersion: 1, CommandID: id, CommandSeq: seq, Type: TypeAbort,
		CoordinatorNodeID: "coordinator", IssuedAtMS: testNow().Add(-time.Second).UnixMilli(),
		ExpiresAtMS: testNow().Add(30 * time.Second).UnixMilli(), Payload: payload}
	if err := SignCommand(private, &command); err != nil {
		t.Fatal(err)
	}
	return command
}

func TestActivateWritesTokenIsIdempotentAndPersistsAcrossRestart(t *testing.T) {
	agent, private, activation, stateDir := newTestAgent(t)
	token := testToken("node-b", "main-region", testNonce)
	issued := testNow().Add(-time.Second).UnixMilli()
	expires := testNow().Add(30 * time.Second).UnixMilli()
	command := activateCommand(t, private, "cmd-1", 1, issued, expires, token, testNonce)
	response := agent.Handle(command)
	if !response.OK || response.Reason != "token_written" {
		t.Fatalf("activate response = %+v", response)
	}
	raw, err := os.ReadFile(activation)
	if err != nil || string(raw) != token {
		t.Fatalf("activation token = %q, %v", raw, err)
	}
	info, err := os.Stat(activation)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("activation mode = %v, %v", info, err)
	}
	stateInfo, err := os.Stat(filepath.Join(stateDir, "agent-state.json"))
	if err != nil || stateInfo.Mode().Perm() != 0o600 {
		t.Fatalf("state mode = %v, %v", stateInfo, err)
	}
	if again := agent.Handle(command); !again.OK || again.Reason != "token_written" {
		t.Fatalf("idempotent replay response = %+v", again)
	}
	// A restarted agent must keep the durable sequence and cached command result.
	restarted, err := New(Config{NodeID: "node-b", Unit: "main-region", ActivationFile: activation, StateDir: stateDir,
		WorldDirectory: agent.config.WorldDirectory, CoordinatorNodeID: "coordinator", TrustedPublicKey: agent.config.TrustedPublicKey,
		AllowedCoordinatorPeers: map[string]struct{}{"coordinator-peer": {}}, Now: testNow})
	if err != nil {
		t.Fatal(err)
	}
	if cached := restarted.Handle(command); !cached.OK || cached.Reason != "token_written" {
		t.Fatalf("restart replay response = %+v", cached)
	}
	replay := activateCommand(t, private, "cmd-replay", 1, issued, expires, token, testNonce)
	if stale := restarted.Handle(replay); stale.OK || stale.Reason != "stale_sequence" {
		t.Fatalf("stale sequence response = %+v", stale)
	}
	abort := abortCommand(t, private, "cmd-2", 2, testNonce, "rollback")
	if removed := restarted.Handle(abort); !removed.OK || removed.Reason != "token_removed" {
		t.Fatalf("abort response = %+v", removed)
	}
	if _, err := os.Stat(activation); !os.IsNotExist(err) {
		t.Fatalf("activation file still exists: %v", err)
	}
}

func TestRejectsInvalidCommandsWithoutWriting(t *testing.T) {
	issued := testNow().Add(-time.Second).UnixMilli()
	expires := testNow().Add(30 * time.Second).UnixMilli()
	token := testToken("node-b", "main-region", testNonce)
	cases := []struct {
		name   string
		mutate func(t *testing.T, private ed25519.PrivateKey, command Command) Command
		reason string
	}{
		{"bad-signature", func(t *testing.T, private ed25519.PrivateKey, command Command) Command {
			command.Signature = strings.Repeat("00", ed25519.SignatureSize)
			return command
		}, "signature_invalid"},
		{"tampered-payload", func(t *testing.T, private ed25519.PrivateKey, command Command) Command {
			command.Payload = json.RawMessage(strings.ReplaceAll(string(command.Payload), "hash-1", "hash-2"))
			return command
		}, "signature_invalid"},
		{"expired", func(t *testing.T, private ed25519.PrivateKey, command Command) Command {
			command.IssuedAtMS = testNow().Add(-60 * time.Second).UnixMilli()
			command.ExpiresAtMS = testNow().Add(-10 * time.Second).UnixMilli()
			if err := SignCommand(private, &command); err != nil {
				t.Fatal(err)
			}
			return command
		}, "expired"},
		{"not-yet-valid", func(t *testing.T, private ed25519.PrivateKey, command Command) Command {
			command.IssuedAtMS = testNow().Add(60 * time.Second).UnixMilli()
			command.ExpiresAtMS = testNow().Add(90 * time.Second).UnixMilli()
			if err := SignCommand(private, &command); err != nil {
				t.Fatal(err)
			}
			return command
		}, "not_yet_valid"},
		{"coordinator-mismatch", func(t *testing.T, private ed25519.PrivateKey, command Command) Command {
			command.CoordinatorNodeID = "other-coordinator"
			if err := SignCommand(private, &command); err != nil {
				t.Fatal(err)
			}
			return command
		}, "coordinator_mismatch"},
		{"wrong-token-node", func(t *testing.T, private ed25519.PrivateKey, command Command) Command {
			payload := ActivatePayload{Unit: "main-region", NodeID: "node-b", Token: testToken("node-x", "main-region", testNonce),
				PlacementGeneration: 5, PlacementRevision: "rev-1", AuthorityEpoch: 1, WorldSetHash: "hash-1", Nonce: testNonce}
			raw, _ := json.Marshal(payload)
			command.Payload = raw
			if err := SignCommand(private, &command); err != nil {
				t.Fatal(err)
			}
			return command
		}, "token_node_mismatch"},
		{"wrong-token-unit", func(t *testing.T, private ed25519.PrivateKey, command Command) Command {
			payload := ActivatePayload{Unit: "main-region", NodeID: "node-b", Token: testToken("node-b", "other-unit", testNonce),
				PlacementGeneration: 5, PlacementRevision: "rev-1", AuthorityEpoch: 1, WorldSetHash: "hash-1", Nonce: testNonce}
			raw, _ := json.Marshal(payload)
			command.Payload = raw
			if err := SignCommand(private, &command); err != nil {
				t.Fatal(err)
			}
			return command
		}, "token_unit_mismatch"},
		{"nonce-mismatch", func(t *testing.T, private ed25519.PrivateKey, command Command) Command {
			payload := ActivatePayload{Unit: "main-region", NodeID: "node-b", Token: testToken("node-b", "main-region", testNonce),
				PlacementGeneration: 5, PlacementRevision: "rev-1", AuthorityEpoch: 1, WorldSetHash: "hash-1", Nonce: "ffffffffffffffffffffffffffffffff"}
			raw, _ := json.Marshal(payload)
			command.Payload = raw
			if err := SignCommand(private, &command); err != nil {
				t.Fatal(err)
			}
			return command
		}, "token_nonce_mismatch"},
		{"generation-mismatch", func(t *testing.T, private ed25519.PrivateKey, command Command) Command {
			payload := ActivatePayload{Unit: "main-region", NodeID: "node-b", Token: testToken("node-b", "main-region", testNonce),
				PlacementGeneration: 6, PlacementRevision: "rev-1", AuthorityEpoch: 1, WorldSetHash: "hash-1", Nonce: testNonce}
			raw, _ := json.Marshal(payload)
			command.Payload = raw
			if err := SignCommand(private, &command); err != nil {
				t.Fatal(err)
			}
			return command
		}, "token_generation_mismatch"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			agent, private, activation, _ := newTestAgent(t)
			command := activateCommand(t, private, "cmd-1", 1, issued, expires, token, testNonce)
			command = testCase.mutate(t, private, command)
			response := agent.Handle(command)
			if response.OK || response.Reason != testCase.reason {
				t.Fatalf("response = %+v, want reason %s", response, testCase.reason)
			}
			if _, err := os.Stat(activation); !os.IsNotExist(err) {
				t.Fatalf("activation file written for rejected command: %v", err)
			}
		})
	}
}

func TestAbortNonceMismatchAbsentAndAlreadyConsumed(t *testing.T) {
	agent, private, activation, _ := newTestAgent(t)
	issued := testNow().Add(-time.Second).UnixMilli()
	expires := testNow().Add(30 * time.Second).UnixMilli()
	token := testToken("node-b", "main-region", testNonce)
	if response := agent.Handle(activateCommand(t, private, "cmd-1", 1, issued, expires, token, testNonce)); !response.OK {
		t.Fatalf("activate response = %+v", response)
	}
	wrong := abortCommand(t, private, "cmd-2", 2, "ffffffffffffffffffffffffffffffff", "bad")
	if response := agent.Handle(wrong); response.OK || response.Reason != "nonce_mismatch" {
		t.Fatalf("wrong nonce abort response = %+v", response)
	}
	if _, err := os.Stat(activation); err != nil {
		t.Fatalf("activation removed by mismatched abort: %v", err)
	}
	if response := agent.Handle(abortCommand(t, private, "cmd-3", 3, testNonce, "rollback")); !response.OK || response.Reason != "token_removed" {
		t.Fatalf("abort response = %+v", response)
	}
	if response := agent.Handle(abortCommand(t, private, "cmd-4", 4, testNonce, "again")); !response.OK || response.Reason != "token_absent" {
		t.Fatalf("absent abort response = %+v", response)
	}
	if err := os.WriteFile(activation+".consumed-provider", []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if response := agent.Handle(abortCommand(t, private, "cmd-5", 5, testNonce, "after")); !response.OK || response.Reason != "already_consumed" {
		t.Fatalf("already-consumed abort response = %+v", response)
	}
}

func TestStatusCommandIsReadOnly(t *testing.T) {
	agent, private, activation, _ := newTestAgent(t)
	command := Command{ProtocolVersion: 1, CommandID: "health-1", CommandSeq: 1, Type: TypeHealth,
		CoordinatorNodeID: "coordinator", IssuedAtMS: testNow().Add(-time.Second).UnixMilli(),
		ExpiresAtMS: testNow().Add(30 * time.Second).UnixMilli(), Payload: json.RawMessage(`{}`)}
	if err := SignCommand(private, &command); err != nil {
		t.Fatal(err)
	}
	response := agent.Handle(command)
	if !response.OK || response.Reason != "ok" || response.ActivationFilePresent {
		t.Fatalf("health response = %+v", response)
	}
	if _, err := os.Stat(activation); !os.IsNotExist(err) {
		t.Fatalf("health created activation file: %v", err)
	}
}

func TestNewValidationAndLoadTrustKey(t *testing.T) {
	public, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	base := Config{NodeID: "node-b", Unit: "main-region", ActivationFile: filepath.Join(directory, "run", "activation"),
		StateDir: filepath.Join(directory, "run", "state"), CoordinatorNodeID: "coordinator", TrustedPublicKey: public,
		AllowedCoordinatorPeers: map[string]struct{}{"peer": {}}, WorldDirectory: filepath.Join(directory, "node-b", "world")}
	if _, err := New(base); err != nil {
		t.Fatalf("base config rejected: %v", err)
	}
	inside := base
	inside.ActivationFile = filepath.Join(base.WorldDirectory, "standby.activation")
	if _, err := New(inside); err == nil {
		t.Fatal("activation file inside world directory was accepted")
	}
	noPeers := base
	noPeers.AllowedCoordinatorPeers = nil
	if _, err := New(noPeers); err == nil {
		t.Fatal("missing coordinator allowlist was accepted")
	}
	relative := base
	relative.ActivationFile = "run/activation"
	if _, err := New(relative); err == nil {
		t.Fatal("relative activation file was accepted")
	}
	keyPath := filepath.Join(directory, "coordinator.pub")
	if err := os.WriteFile(keyPath, []byte("short"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadTrustPublicKey(keyPath); err == nil {
		t.Fatal("invalid trust public key was accepted")
	}
}

func TestServeAndSendCommandOverLibp2p(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping libp2p integration in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	coordinatorNode, err := transport.NewLibp2p(ctx, transport.Config{IdentityPath: filepath.Join(directory, "coordinator.key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer coordinatorNode.Close()
	agentNode, err := transport.NewLibp2p(ctx, transport.Config{IdentityPath: filepath.Join(directory, "agent.key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer agentNode.Close()
	activation := filepath.Join(directory, "run", "standby.activation")
	agent, err := New(Config{NodeID: "node-b", Unit: "main-region", ActivationFile: activation,
		StateDir: filepath.Join(directory, "run", "state"), WorldDirectory: filepath.Join(directory, "node-b", "world"),
		CoordinatorNodeID: "coordinator", TrustedPublicKey: public, Now: testNow,
		AllowedCoordinatorPeers: map[string]struct{}{coordinatorNode.NodeID(): {}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := agent.Register(agentNode); err != nil {
		t.Fatal(err)
	}
	command := activateCommand(t, private, "cmd-1", 1, testNow().Add(-time.Second).UnixMilli(),
		testNow().Add(30*time.Second).UnixMilli(), testToken("node-b", "main-region", testNonce), testNonce)
	response, err := SendCommand(ctx, coordinatorNode, agentNode.ListenAddresses()[0], command)
	if err != nil {
		t.Fatalf("send command: %v", err)
	}
	if !response.OK || response.Reason != "token_written" {
		t.Fatalf("agent response = %+v", response)
	}
	if raw, err := os.ReadFile(activation); err != nil || string(raw) != testToken("node-b", "main-region", testNonce) {
		t.Fatalf("activation token = %q, %v", raw, err)
	}
}

func tokenV1(node, unit, nonce string) string {
	return strings.Join([]string{
		"protocol_version=1",
		"node_id=" + node,
		"owner_node_id=" + node,
		"unit=" + unit,
		"placement_generation=5",
		"expected_lease_epoch=0",
		"activation_nonce=" + nonce,
		"issued_at_ms=1799999990000",
		"ttl_ms=30000",
	}, "\n") + "\n"
}

func customActivateCommand(t *testing.T, private ed25519.PrivateKey, id string, seq uint64, payload ActivatePayload) Command {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	command := Command{ProtocolVersion: 1, CommandID: id, CommandSeq: seq, Type: TypeActivate,
		CoordinatorNodeID: "coordinator", IssuedAtMS: testNow().Add(-time.Second).UnixMilli(),
		ExpiresAtMS: testNow().Add(30 * time.Second).UnixMilli(), Payload: raw}
	if err := SignCommand(private, &command); err != nil {
		t.Fatal(err)
	}
	return command
}

func TestV2BindingRequiredAndLegacyV1Exception(t *testing.T) {
	testCases := []struct {
		name    string
		payload ActivatePayload
		reason  string
	}{
		{"v2-missing-generation", ActivatePayload{Unit: "main-region", NodeID: "node-b", Token: testToken("node-b", "main-region", testNonce),
			PlacementRevision: "rev-1", AuthorityEpoch: 1, WorldSetHash: "hash-1", Nonce: testNonce}, "binding_required"},
		{"v2-missing-revision", ActivatePayload{Unit: "main-region", NodeID: "node-b", Token: testToken("node-b", "main-region", testNonce),
			PlacementGeneration: 5, AuthorityEpoch: 1, WorldSetHash: "hash-1", Nonce: testNonce}, "binding_required"},
		{"v2-missing-world-set-hash", ActivatePayload{Unit: "main-region", NodeID: "node-b", Token: testToken("node-b", "main-region", testNonce),
			PlacementGeneration: 5, PlacementRevision: "rev-1", AuthorityEpoch: 1, Nonce: testNonce}, "binding_required"},
		{"v2-epoch-mismatch", ActivatePayload{Unit: "main-region", NodeID: "node-b", Token: testToken("node-b", "main-region", testNonce),
			PlacementGeneration: 5, PlacementRevision: "rev-1", AuthorityEpoch: 2, WorldSetHash: "hash-1", Nonce: testNonce}, "token_epoch_mismatch"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			agent, private, activation, _ := newTestAgent(t)
			response := agent.Handle(customActivateCommand(t, private, "cmd-1", 1, testCase.payload))
			if response.OK || response.Reason != testCase.reason {
				t.Fatalf("response = %+v, want reason %s", response, testCase.reason)
			}
			if _, err := os.Stat(activation); !os.IsNotExist(err) {
				t.Fatalf("activation file written: %v", err)
			}
		})
	}
	t.Run("legacy-v1", func(t *testing.T) {
		agent, private, activation, _ := newTestAgent(t)
		payload := ActivatePayload{Unit: "main-region", NodeID: "node-b", Token: tokenV1("node-b", "main-region", testNonce),
			PlacementGeneration: 5, Nonce: testNonce}
		response := agent.Handle(customActivateCommand(t, private, "cmd-v1", 1, payload))
		if !response.OK || response.Reason != "token_written" {
			t.Fatalf("legacy v1 response = %+v", response)
		}
		if _, err := os.Stat(activation); err != nil {
			t.Fatalf("legacy v1 token missing: %v", err)
		}
	})
}

func TestWriteAheadFailureAndPendingResume(t *testing.T) {
	agent, private, activation, _ := newTestAgent(t)
	realWriter := func(path string, data []byte) error { return writeFileAtomic(path, data, 0o600) }
	calls := 0
	agent.writeState = func(path string, data []byte) error {
		calls++
		if calls == 2 {
			return errors.New("injected final state failure")
		}
		return realWriter(path, data)
	}
	command := activateCommand(t, private, "cmd-1", 1, testNow().Add(-time.Second).UnixMilli(),
		testNow().Add(30*time.Second).UnixMilli(), testToken("node-b", "main-region", testNonce), testNonce)
	response := agent.Handle(command)
	if response.OK || response.Reason != "state_persist_failed" {
		t.Fatalf("first response = %+v", response)
	}
	if _, err := os.Stat(activation); err != nil {
		t.Fatalf("expected token side effect before final persist failure: %v", err)
	}
	state, err := agent.loadState()
	if err != nil || state.LastSeq != 1 || state.Results["cmd-1"].Reason != pendingReason {
		t.Fatalf("pending state = %+v, %v", state, err)
	}
	retry := agent.Handle(command)
	if !retry.OK || retry.Reason != "token_written" {
		t.Fatalf("resume response = %+v", retry)
	}
	state, err = agent.loadState()
	if err != nil || state.Results["cmd-1"].Reason != "token_written" {
		t.Fatalf("final state = %+v, %v", state, err)
	}
}

func TestInitialStatePersistFailureHasNoSideEffect(t *testing.T) {
	agent, private, activation, _ := newTestAgent(t)
	agent.writeState = func(string, []byte) error { return errors.New("injected initial state failure") }
	command := activateCommand(t, private, "cmd-1", 1, testNow().Add(-time.Second).UnixMilli(),
		testNow().Add(30*time.Second).UnixMilli(), testToken("node-b", "main-region", testNonce), testNonce)
	response := agent.Handle(command)
	if response.OK || response.Reason != "state_persist_failed" {
		t.Fatalf("response = %+v", response)
	}
	if _, err := os.Stat(activation); !os.IsNotExist(err) {
		t.Fatalf("activation written despite initial state failure: %v", err)
	}
	state, _ := agent.loadState()
	if state.LastSeq != 0 {
		t.Fatalf("last seq advanced on initial persist failure: %+v", state)
	}
	agent.writeState = func(path string, data []byte) error { return writeFileAtomic(path, data, 0o600) }
	if retry := agent.Handle(command); !retry.OK || retry.Reason != "token_written" {
		t.Fatalf("retry response = %+v", retry)
	}
}

func TestIdempotentCachedResponseAfterExpiry(t *testing.T) {
	agent, private, activation, _ := newTestAgent(t)
	now := testNow()
	agent.config.Now = func() time.Time { return now }
	command := activateCommand(t, private, "cmd-1", 1, now.Add(-time.Second).UnixMilli(), now.Add(10*time.Second).UnixMilli(),
		testToken("node-b", "main-region", testNonce), testNonce)
	if response := agent.Handle(command); !response.OK {
		t.Fatalf("initial response = %+v", response)
	}
	now = now.Add(60 * time.Second)
	if cached := agent.Handle(command); !cached.OK || cached.Reason != "token_written" {
		t.Fatalf("expired retry returned = %+v", cached)
	}
	expired := activateCommand(t, private, "cmd-2", 2, testNow().Add(-60*time.Second).UnixMilli(),
		testNow().Add(-10*time.Second).UnixMilli(), testToken("node-b", "main-region", testNonce), testNonce)
	if response := agent.Handle(expired); response.OK || response.Reason != "expired" {
		t.Fatalf("new expired command = %+v", response)
	}
	if _, err := os.Stat(activation); err != nil {
		t.Fatalf("activation missing: %v", err)
	}
}

func TestNewRejectsStateInWorldAndSymlinkedWorld(t *testing.T) {
	public, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	realWorld := filepath.Join(directory, "real-world")
	if err := os.MkdirAll(realWorld, 0o700); err != nil {
		t.Fatal(err)
	}
	worldLink := filepath.Join(directory, "world-link")
	if err := os.Symlink(realWorld, worldLink); err != nil {
		t.Fatal(err)
	}
	base := Config{NodeID: "node-b", Unit: "main-region", ActivationFile: filepath.Join(directory, "run", "activation"),
		StateDir: filepath.Join(directory, "run", "state"), CoordinatorNodeID: "coordinator", TrustedPublicKey: public,
		AllowedCoordinatorPeers: map[string]struct{}{"peer": {}}, WorldDirectory: worldLink}
	if _, err := New(base); err != nil {
		t.Fatalf("base config rejected: %v", err)
	}
	viaSymlink := base
	viaSymlink.ActivationFile = filepath.Join(realWorld, "standby.activation")
	if _, err := New(viaSymlink); err == nil {
		t.Fatal("activation inside real world via symlinked world was accepted")
	}
	stateInside := base
	stateInside.StateDir = filepath.Join(realWorld, "state")
	if _, err := New(stateInside); err == nil {
		t.Fatal("state dir inside real world was accepted")
	}
	relativeWorld := base
	relativeWorld.WorldDirectory = "real-world"
	if _, err := New(relativeWorld); err == nil {
		t.Fatal("relative world directory was accepted")
	}
	noWorld := base
	noWorld.WorldDirectory = ""
	if _, err := New(noWorld); err == nil {
		t.Fatal("empty world directory was accepted")
	}
}

func TestStatusReportsDirectoryAsFailure(t *testing.T) {
	agent, private, activation, _ := newTestAgent(t)
	if err := os.MkdirAll(activation, 0o700); err != nil {
		t.Fatal(err)
	}
	command := Command{ProtocolVersion: 1, CommandID: "health-1", CommandSeq: 1, Type: TypeHealth,
		CoordinatorNodeID: "coordinator", IssuedAtMS: testNow().Add(-time.Second).UnixMilli(),
		ExpiresAtMS: testNow().Add(30 * time.Second).UnixMilli(), Payload: json.RawMessage(`{}`)}
	if err := SignCommand(private, &command); err != nil {
		t.Fatal(err)
	}
	response := agent.Handle(command)
	if response.OK || response.Reason != "activation_stat_failed" {
		t.Fatalf("directory status response = %+v", response)
	}
}

func TestPendingActivationSupersededByLaterAbort(t *testing.T) {
	agent, private, activation, _ := newTestAgent(t)
	realWriter := func(path string, data []byte) error { return writeFileAtomic(path, data, 0o600) }
	calls := 0
	agent.writeState = func(path string, data []byte) error {
		calls++
		if calls == 2 {
			return errors.New("injected final state failure")
		}
		return realWriter(path, data)
	}
	command := activateCommand(t, private, "cmd-1", 1, testNow().Add(-time.Second).UnixMilli(),
		testNow().Add(30*time.Second).UnixMilli(), testToken("node-b", "main-region", testNonce), testNonce)
	if response := agent.Handle(command); response.OK || response.Reason != "state_persist_failed" {
		t.Fatalf("pending activation response = %+v", response)
	}
	if _, err := os.Stat(activation); err != nil {
		t.Fatalf("pending activation token missing: %v", err)
	}
	agent.writeState = realWriter
	if response := agent.Handle(abortCommand(t, private, "cmd-2", 2, testNonce, "abort")); !response.OK || response.Reason != "token_removed" {
		t.Fatalf("abort after pending activation = %+v", response)
	}
	if response := agent.Handle(command); response.OK || response.Reason != "stale_sequence" {
		t.Fatalf("superseded pending retry = %+v", response)
	}
	if _, err := os.Stat(activation); !os.IsNotExist(err) {
		t.Fatalf("superseded pending retry rewrote token: %v", err)
	}
}

func TestCommandIDConflictRejected(t *testing.T) {
	agent, private, activation, _ := newTestAgent(t)
	command := activateCommand(t, private, "cmd-1", 1, testNow().Add(-time.Second).UnixMilli(),
		testNow().Add(30*time.Second).UnixMilli(), testToken("node-b", "main-region", testNonce), testNonce)
	if response := agent.Handle(command); !response.OK {
		t.Fatalf("activation response = %+v", response)
	}
	conflict := abortCommand(t, private, "cmd-1", 2, testNonce, "reuse-id")
	if response := agent.Handle(conflict); response.OK || response.Reason != "command_id_conflict" {
		t.Fatalf("reused command id response = %+v", response)
	}
	if _, err := os.Stat(activation); err != nil {
		t.Fatalf("command id conflict removed token: %v", err)
	}
}

func TestTokenWriteSyncFailureIsApplied(t *testing.T) {
	agent, private, activation, _ := newTestAgent(t)
	agent.writeToken = func(path string, data []byte) error {
		if err := writeFileAtomic(path, data, 0o600); err != nil {
			return err
		}
		return fmt.Errorf("%w: injected", errSyncAfterRename)
	}
	command := activateCommand(t, private, "cmd-1", 1, testNow().Add(-time.Second).UnixMilli(),
		testNow().Add(30*time.Second).UnixMilli(), testToken("node-b", "main-region", testNonce), testNonce)
	response := agent.Handle(command)
	if !response.OK || response.Reason != "token_written" || !strings.Contains(response.Detail, "directory_sync_unconfirmed") {
		t.Fatalf("sync-unconfirmed activation response = %+v", response)
	}
	if _, err := os.Stat(activation); err != nil {
		t.Fatalf("activation file missing: %v", err)
	}
	state, err := agent.loadState()
	if err != nil || state.Results["cmd-1"].Reason != "token_written" {
		t.Fatalf("state after sync-unconfirmed activation = %+v, %v", state, err)
	}
}

func TestTokenWriteFailureIsCachedAndNotReexecuted(t *testing.T) {
	agent, private, activation, _ := newTestAgent(t)
	calls := 0
	agent.writeToken = func(path string, data []byte) error {
		calls++
		return errors.New("injected token write failure")
	}
	command := activateCommand(t, private, "cmd-1", 1, testNow().Add(-time.Second).UnixMilli(),
		testNow().Add(30*time.Second).UnixMilli(), testToken("node-b", "main-region", testNonce), testNonce)
	response := agent.Handle(command)
	if response.OK || response.Reason != "token_write_failed" {
		t.Fatalf("token write failure response = %+v", response)
	}
	if _, err := os.Stat(activation); !os.IsNotExist(err) {
		t.Fatalf("activation written on failure: %v", err)
	}
	retry := agent.Handle(command)
	if retry.OK || retry.Reason != "token_write_failed" || calls != 1 {
		t.Fatalf("cached failure retry = %+v calls=%d", retry, calls)
	}
}

func TestStateSyncFailureAfterRenameIsApplied(t *testing.T) {
	agent, private, activation, _ := newTestAgent(t)
	agent.writeState = func(path string, data []byte) error {
		if err := writeFileAtomic(path, data, 0o600); err != nil {
			return err
		}
		return fmt.Errorf("%w: injected", errSyncAfterRename)
	}
	command := activateCommand(t, private, "cmd-1", 1, testNow().Add(-time.Second).UnixMilli(),
		testNow().Add(30*time.Second).UnixMilli(), testToken("node-b", "main-region", testNonce), testNonce)
	if response := agent.Handle(command); !response.OK || response.Reason != "token_written" {
		t.Fatalf("state sync-unconfirmed response = %+v", response)
	}
	if _, err := os.Stat(activation); err != nil {
		t.Fatalf("activation file missing: %v", err)
	}
}

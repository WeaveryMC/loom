package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestServeRejectsMissingFlagsAndBadTrustKey(t *testing.T) {
	if err := runServe(nil); err == nil || !strings.Contains(err.Error(), "serve requires") {
		t.Fatalf("empty flags error = %v", err)
	}
	directory := t.TempDir()
	base := []string{
		"--identity", filepath.Join(directory, "agent.key"),
		"--node-id", "node-b", "--unit", "main-region",
		"--activation-file", filepath.Join(directory, "run", "standby.activation"),
		"--state-dir", filepath.Join(directory, "run", "state"),
		"--world-directory", filepath.Join(directory, "node-b", "world"),
		"--coordinator-node-id", "coordinator",
		"--trust-key", filepath.Join(directory, "trust.pub"),
	}
	if err := runServe(base); err == nil || !strings.Contains(err.Error(), "coordinator-peer") {
		t.Fatalf("missing peer error = %v", err)
	}
	if err := os.WriteFile(filepath.Join(directory, "trust.pub"), []byte("not-base64!"), 0o600); err != nil {
		t.Fatal(err)
	}
	withPeer := append(append([]string{}, base...), "--coordinator-peer", "peer-1")
	if err := runServe(withPeer); err == nil || !strings.Contains(err.Error(), "decode trust public key") {
		t.Fatalf("bad trust key error = %v", err)
	}
}

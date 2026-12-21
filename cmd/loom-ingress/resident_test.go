package main

import (
	"encoding/base64"
	"testing"
)

func TestParseOptionsResidentMode(t *testing.T) {
	publicKey := base64.StdEncoding.EncodeToString(make([]byte, 32))
	parsed, err := parseOptions([]string{
		"--identity", "/tmp/ingress.key",
		"--route", "main-region=127.0.0.1:25565",
		"--node", "node-a=" + validPeerID,
		"--resident-peer", validPeerID,
		"--resident-key", "resident-test=" + publicKey,
		"--placement-state-dir", "/tmp/ingress-state",
	})
	if err != nil {
		t.Fatalf("parse resident options: %v", err)
	}
	if parsed.residentPeer != validPeerID || parsed.placementStateDir != "/tmp/ingress-state" || len(parsed.residentKeys) != 1 || !parsed.residentRequireSignature {
		t.Fatalf("unexpected resident parse: %+v", parsed)
	}
	if parsed.placementViewFile != "" {
		t.Fatalf("resident mode should not have placement file: %q", parsed.placementViewFile)
	}
}

func TestParseOptionsRejectsBadResidentFlags(t *testing.T) {
	publicKey := base64.StdEncoding.EncodeToString(make([]byte, 32))
	base := []string{
		"--identity", "/tmp/ingress.key",
		"--route", "main-region=127.0.0.1:25565",
		"--node", "node-a=" + validPeerID,
	}
	cases := []struct {
		name string
		args []string
	}{
		{name: "resident without state dir", args: append(append([]string{}, base...), "--resident-peer", validPeerID, "--resident-key", "resident-test="+publicKey)},
		{name: "resident signature without key", args: append(append([]string{}, base...), "--resident-peer", validPeerID, "--placement-state-dir", "/tmp/state")},
		{name: "resident plus file", args: append(append([]string{}, base...), "--resident-peer", validPeerID, "--resident-key", "resident-test="+publicKey, "--placement-state-dir", "/tmp/state", "--placement-view-file", "/tmp/view.json")},
		{name: "invalid resident key", args: append(append([]string{}, base...), "--resident-peer", validPeerID, "--resident-key", "resident-test=not-base64", "--placement-state-dir", "/tmp/state")},
		{name: "state dir without peer", args: append(append([]string{}, base...), "--placement-view-file", "/tmp/view.json", "--placement-state-dir", "/tmp/state")},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if _, err := parseOptions(testCase.args); err == nil {
				t.Fatalf("expected error for %s", testCase.name)
			}
		})
	}
}

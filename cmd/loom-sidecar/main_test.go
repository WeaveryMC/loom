package main

import (
	"strings"
	"testing"
	"time"
)

func TestCheckpointFlagValidation(t *testing.T) {
	cases := [][]string{
		{"--checkpoint-store", "/tmp/checkpoint"},
		{"--node-id", "node-a", "--allow-worker", "node-a=peer"},
		{"--node-id", "node-a", "--checkpoint-store", "/tmp/checkpoint", "--allow-worker", "bad"},
		{"--wait-for-relay", "-1s"},
		{"--authority-timeout", "0s"},
		{"--authority-timeout", "-1s"},
	}
	for _, arguments := range cases {
		if err := run(arguments); err == nil {
			t.Fatalf("invalid checkpoint arguments were accepted: %v", arguments)
		}
	}
}

func TestAuthorityTimeoutWarning(t *testing.T) {
	for _, timeout := range []time.Duration{time.Second, 5 * time.Second, 14 * time.Second} {
		warning := authorityTimeoutWarning(timeout)
		if !strings.Contains(warning, "WARNING") || !strings.Contains(warning, "15s") {
			t.Fatalf("warning for %s = %q, want WARNING mentioning 15s", timeout, warning)
		}
	}
	for _, timeout := range []time.Duration{15 * time.Second, 30 * time.Second} {
		if warning := authorityTimeoutWarning(timeout); warning != "" {
			t.Fatalf("unexpected warning for %s: %q", timeout, warning)
		}
	}
}

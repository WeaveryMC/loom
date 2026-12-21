package main

import (
	"os"
	"path/filepath"
	"testing"
)

func writeTestTokenFile(t *testing.T, directory, name, content string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(directory, name)
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatalf("write token file: %v", err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod token file: %v", err)
	}
	return path
}

func TestParseOptionsPlacementView(t *testing.T) {
	valid := []string{
		"--listen", "127.0.0.1:8092",
		"--metadata-path", "/tmp/metadata.json",
		"--failover-config", "/tmp/failover.json",
		"--token-file", "/tmp/view.token",
	}
	options, err := parseOptions(valid)
	if err != nil {
		t.Fatalf("parseOptions valid: %v", err)
	}
	if options.staleMillis != 10000 || options.maxWaitMillis != 5000 || options.allowNonLoopback {
		t.Fatalf("unexpected defaults: %+v", options)
	}
	nonLoopback := append([]string{"--listen", "0.0.0.0:8092"}, valid[2:]...)
	if _, err := parseOptions(nonLoopback); err == nil {
		t.Fatal("expected non-loopback listen to be rejected without opt-in")
	}
	if _, err := parseOptions(append([]string{"--allow-non-loopback"}, nonLoopback...)); err != nil {
		t.Fatalf("expected explicit non-loopback opt-in: %v", err)
	}
	for _, testCase := range []struct {
		name string
		args []string
	}{
		{"missing-token-file", []string{"--metadata-path", "/tmp/meta", "--failover-config", "/tmp/failover"}},
		{"bad-stale", append(append([]string{}, valid...), "--stale-ms", "100")},
		{"bad-wait", append(append([]string{}, valid...), "--max-wait-ms", "6000")},
		{"bad-listen", []string{"--listen", "not-an-address", "--metadata-path", "/tmp/meta", "--failover-config", "/tmp/failover", "--token-file", "/tmp/token"}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			if _, err := parseOptions(testCase.args); err == nil {
				t.Fatalf("expected %s to be rejected", testCase.name)
			}
		})
	}
}

func TestLoadPlacementViewTokenFileRequiresPrivatePermissions(t *testing.T) {
	directory := t.TempDir()
	path := writeTestTokenFile(t, directory, "view.token", "view-secret\n", 0o600)
	token, err := loadTokenFile(path)
	if err != nil || token != "view-secret" {
		t.Fatalf("loadTokenFile: %q err=%v", token, err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadTokenFile(path); err == nil {
		t.Fatal("expected group/world-readable token file to be rejected")
	}
	empty := writeTestTokenFile(t, directory, "empty.token", "\n", 0o600)
	if _, err := loadTokenFile(empty); err == nil {
		t.Fatal("expected empty token file to be rejected")
	}
	multi := writeTestTokenFile(t, directory, "multi.token", "one\ntwo\n", 0o600)
	if _, err := loadTokenFile(multi); err == nil {
		t.Fatal("expected multi-line token file to be rejected")
	}
}

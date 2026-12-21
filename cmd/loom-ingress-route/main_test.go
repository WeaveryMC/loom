package main

import (
	"os"
	"path/filepath"
	"testing"
)

func writeTokenFile(t *testing.T, directory, name, content string, mode os.FileMode) string {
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

func TestParseOptionsRequiresFilesURLsAndLoopback(t *testing.T) {
	valid := []string{
		"--listen", "127.0.0.1:8091",
		"--route-token-file", "/tmp/route.token",
		"--node-tokens-file", "/tmp/nodes.json",
		"--placement-url", "http://127.0.0.1:8092",
		"--placement-token-file", "/tmp/placement.token",
		"--player-projection-url", "http://127.0.0.1:8093",
		"--player-token-file", "/tmp/player.token",
	}
	options, err := parseOptions(valid)
	if err != nil {
		t.Fatalf("parseOptions valid: %v", err)
	}
	if options.maxWaitMillis != 5000 || options.placementRefreshMillis != 250 {
		t.Fatalf("unexpected defaults: %+v", options)
	}
	nonLoopback := append([]string{"--listen", "0.0.0.0:8091"}, valid[2:]...)
	if _, err := parseOptions(nonLoopback); err == nil {
		t.Fatal("expected non-loopback listen to be rejected without opt-in")
	}
	allowed := append([]string{"--allow-non-loopback"}, nonLoopback...)
	if _, err := parseOptions(allowed); err != nil {
		t.Fatalf("expected explicit non-loopback opt-in: %v", err)
	}
	badURL := append([]string{}, valid...)
	for index := range badURL {
		if badURL[index] == "http://127.0.0.1:8092" {
			badURL[index] = "file:///tmp/placement"
		}
	}
	if _, err := parseOptions(badURL); err == nil {
		t.Fatal("expected non-http placement URL to be rejected")
	}
	noToken := valid[:2]
	if _, err := parseOptions(noToken); err == nil {
		t.Fatal("expected missing required flags to be rejected")
	}
	oldPrototype := append(append([]string{}, valid...), "--prototype-local-files")
	if _, err := parseOptions(oldPrototype); err == nil {
		t.Fatal("prototype-local-files must not be accepted")
	}
}

func TestLoadTokenFilesRequirePrivatePermissions(t *testing.T) {
	directory := t.TempDir()
	tokenPath := writeTokenFile(t, directory, "route.token", "route-secret\n", 0o600)
	token, err := loadTokenFile(tokenPath)
	if err != nil || token != "route-secret" {
		t.Fatalf("loadTokenFile: %q err=%v", token, err)
	}
	if err := os.Chmod(tokenPath, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadTokenFile(tokenPath); err == nil {
		t.Fatal("expected group/world-readable token file to be rejected")
	}
	emptyPath := writeTokenFile(t, directory, "empty.token", "\n", 0o600)
	if _, err := loadTokenFile(emptyPath); err == nil {
		t.Fatal("expected empty token file to be rejected")
	}
	multiPath := writeTokenFile(t, directory, "multi.token", "one\ntwo\n", 0o600)
	if _, err := loadTokenFile(multiPath); err == nil {
		t.Fatal("expected multi-line token file to be rejected")
	}
	nodesPath := writeTokenFile(t, directory, "nodes.json", "{\"node-a\":\"token-a\",\"node-b\":\"token-b\"}\n", 0o600)
	nodes, err := loadNodeTokens(nodesPath)
	if err != nil || nodes["node-a"] != "token-a" || nodes["node-b"] != "token-b" {
		t.Fatalf("loadNodeTokens: %+v err=%v", nodes, err)
	}
	badNodes := writeTokenFile(t, directory, "bad-nodes.json", "{\"bad node\":\"token\"}\n", 0o600)
	if _, err := loadNodeTokens(badNodes); err == nil {
		t.Fatal("expected invalid node id in token map to be rejected")
	}
	if err := os.Chmod(nodesPath, 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := loadNodeTokens(nodesPath); err == nil {
		t.Fatal("expected group-readable node tokens file to be rejected")
	}
}

func TestValidateCredentialSeparationAcrossStartupTokens(t *testing.T) {
	nodes := map[string]string{"node-a": "node-a-token", "node-b": "node-b-token"}
	if err := validateCredentialSeparation("route-token", nodes, "placement-token", "player-token"); err != nil {
		t.Fatalf("valid startup credentials rejected: %v", err)
	}
	if err := validateCredentialSeparation("route-token", nodes, "route-token", "player-token"); err == nil {
		t.Fatal("expected placement token reused as route token to be rejected")
	}
	if err := validateCredentialSeparation("route-token", nodes, "placement-token", "node-a-token"); err == nil {
		t.Fatal("expected player token reused as node token to be rejected")
	}
	duplicateNodes := map[string]string{"node-a": "shared", "node-b": "shared"}
	if err := validateCredentialSeparation("route-token", duplicateNodes, "placement-token", "player-token"); err == nil {
		t.Fatal("expected duplicate node tokens to be rejected")
	}
}

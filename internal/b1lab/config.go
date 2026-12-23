// Package b1lab wires the B1 public-entry control plane into a runnable lab-only
// launcher. It uses real W8 lab authority (W1/W2/W5), real W6 ModeGuard and
// EntryRouter, the real loopback PR A praglobal client, and the bentry
// ControlServer. It never opens port 25565 and never writes production/NAS state.
package b1lab

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/WeaveryMC/loom/internal/bentry"
)

const maxConfigBytes = 1 << 20

type Config struct {
	StateDir         string          `json:"state_dir"`
	EntryWorld       string          `json:"entry_world"`
	PRAWorld         string          `json:"pr_a_world"`
	MappingRevision  uint64          `json:"mapping_revision"`
	BackendsRevision uint64          `json:"backends_revision"`
	Control          ControlConfig   `json:"control"`
	Authority        AuthorityConfig `json:"authority"`
	PRA              PRAConfig       `json:"pra"`
	TLS              TLSConfig       `json:"tls"`
	Players          []string        `json:"players"`
	SourceCIDRs      []string        `json:"source_cidrs"`
	AllowedProtocols []int           `json:"allowed_protocols"`
	WhitelistFile    string          `json:"whitelist_file"`
	IPAllowlistFile  string          `json:"ip_allowlist_file"`
	ModeFile         string          `json:"mode_file"`
	SigningFile      string          `json:"signing_file"`
	TrustFile        string          `json:"trust_file"`
	AuditFile        string          `json:"audit_file"`
	ReadyFile        string          `json:"ready_file"`
	GrantTTLMS       int64           `json:"grant_ttl_ms"`
	RouteTTLMS       int64           `json:"route_ttl_ms"`
	AdmissionTTLMS   int64           `json:"admission_ttl_ms"`
	RatePerSec       float64         `json:"rate_per_sec"`
	RateBurst        int             `json:"rate_burst"`

	paths *resolvedPaths
}

type ControlConfig struct {
	Listen string `json:"listen"`
}

type AuthorityConfig struct {
	Listen         string       `json:"listen"`
	SeedFile       string       `json:"seed_file"`
	LeaseTTLMS     int64        `json:"lease_ttl_ms"`
	SafetyMarginMS int64        `json:"safety_margin_ms"`
	Units          []UnitConfig `json:"units"`
}

type UnitConfig struct {
	UnitID    string            `json:"unit_id"`
	OwnerNode string            `json:"owner_node"`
	Players   []string          `json:"players"`
	Backends  map[string]string `json:"backends"`
}

type PRAConfig struct {
	URL            string `json:"url"`
	TokenFile      string `json:"token_file"`
	ExpectedWorld  string `json:"expected_world"`
	ExpectedCommit string `json:"expected_commit"`
	ExpectedNode   string `json:"expected_node"`
}

type TLSIdentityConfig struct {
	ID       string `json:"id"`
	CertFile string `json:"cert_file"`
	KeyFile  string `json:"key_file"`
}

type TLSConfig struct {
	CAFile     string              `json:"ca_file"`
	ServerCert string              `json:"server_cert"`
	ServerKey  string              `json:"server_key"`
	Fronts     []TLSIdentityConfig `json:"fronts"`
	Bridges    []TLSIdentityConfig `json:"bridges"`
	Nodes      []TLSIdentityConfig `json:"nodes"`
	RogueCert  string              `json:"rogue_cert"`
	RogueKey   string              `json:"rogue_key"`
}

type resolvedPaths struct {
	StateDir        string
	TLS             TLSConfig
	TLSGenerated    bool
	AuthorityDir    string
	SeedFile        string
	WhitelistFile   string
	IPAllowlistFile string
	ModeFile        string
	SigningFile     string
	TrustFile       string
	AuditFile       string
	ReadyFile       string
	TokenFile       string
}

func labStateAllowed(path string) bool {
	clean := filepath.Clean(path)
	if clean == "/" || clean == "/home" || clean == "/home/wuyi" {
		return false
	}
	for _, bad := range []string{"/home/wuyi/nas-chishi"} {
		if clean == bad || strings.HasPrefix(clean, bad+"/") {
			return false
		}
	}
	for _, prefix := range []string{"/home/wuyi/b1-w8-lab", filepath.Clean(os.TempDir())} {
		if clean == prefix || strings.HasPrefix(clean, prefix+"/") {
			return true
		}
	}
	return false
}

func resolvePath(base, value string) string {
	if value == "" {
		return ""
	}
	if filepath.IsAbs(value) {
		return filepath.Clean(value)
	}
	return filepath.Clean(filepath.Join(base, value))
}

func defaultTLSConfig(stateDir string, units []UnitConfig) TLSConfig {
	tlsDir := filepath.Join(stateDir, "tls")
	nodeSet := map[string]struct{}{}
	for _, unit := range units {
		if unit.OwnerNode != "" {
			nodeSet[unit.OwnerNode] = struct{}{}
		}
	}
	// Always provision node-a/node-b so B4 takeover tests have a node identity.
	nodeSet["node-a"] = struct{}{}
	nodeSet["node-b"] = struct{}{}
	var nodeIDs []string
	for id := range nodeSet {
		nodeIDs = append(nodeIDs, id)
	}
	sortStrings(nodeIDs)
	cfg := TLSConfig{
		CAFile: filepath.Join(tlsDir, "ca.crt"), ServerCert: filepath.Join(tlsDir, "server.crt"), ServerKey: filepath.Join(tlsDir, "server.key"),
		Fronts:    []TLSIdentityConfig{{ID: "front-1", CertFile: filepath.Join(tlsDir, "front-1.crt"), KeyFile: filepath.Join(tlsDir, "front-1.key")}},
		Bridges:   []TLSIdentityConfig{{ID: "bridge-1", CertFile: filepath.Join(tlsDir, "bridge-1.crt"), KeyFile: filepath.Join(tlsDir, "bridge-1.key")}},
		RogueCert: filepath.Join(tlsDir, "rogue.crt"), RogueKey: filepath.Join(tlsDir, "rogue.key"),
	}
	for _, id := range nodeIDs {
		cfg.Nodes = append(cfg.Nodes, TLSIdentityConfig{ID: id, CertFile: filepath.Join(tlsDir, id+".crt"), KeyFile: filepath.Join(tlsDir, id+".key")})
	}
	return cfg
}

func sortStrings(in []string) {
	for i := 1; i < len(in); i++ {
		for j := i; j > 0 && in[j] < in[j-1]; j-- {
			in[j], in[j-1] = in[j-1], in[j]
		}
	}
}

// LoadConfig reads and resolves a strict lab launcher config. Relative paths
// resolve against the config file directory; state_dir must be under the lab
// allowlist (/home/wuyi/b1-w8-lab or the OS temp dir).
func LoadConfig(path string) (*Config, error) {
	if path == "" {
		return nil, errors.New("b1lab: config path required")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(abs)
	if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > maxConfigBytes {
		return nil, errors.New("b1lab: config must be a regular file <= 1MiB")
	}
	raw, err := os.ReadFile(abs)
	if err != nil {
		return nil, err
	}
	var cfg Config
	if err := bentry.DecodeStrictJSON(raw, &cfg); err != nil {
		return nil, fmt.Errorf("b1lab: config: %w", err)
	}
	base := filepath.Dir(abs)
	cfg.StateDir = resolvePath(base, cfg.StateDir)
	if cfg.StateDir == "" || !labStateAllowed(cfg.StateDir) {
		return nil, fmt.Errorf("b1lab: state_dir must be under /home/wuyi/b1-w8-lab or temp: %q", cfg.StateDir)
	}
	if cfg.EntryWorld == "" || cfg.PRAWorld == "" {
		return nil, errors.New("b1lab: entry_world and pr_a_world required")
	}
	if cfg.MappingRevision == 0 {
		cfg.MappingRevision = 1
	}
	if cfg.BackendsRevision == 0 {
		cfg.BackendsRevision = 1
	}
	if cfg.Control.Listen == "" {
		return nil, errors.New("b1lab: control.listen required")
	}
	if err := bentry.ValidateControlBind(cfg.Control.Listen); err != nil {
		return nil, err
	}
	if cfg.Authority.Listen == "" {
		cfg.Authority.Listen = "127.0.0.1:0"
	}
	if err := bentry.ValidateControlBind(cfg.Authority.Listen); err != nil {
		return nil, err
	}
	if cfg.Authority.LeaseTTLMS == 0 {
		cfg.Authority.LeaseTTLMS = 30000
	}
	if cfg.Authority.LeaseTTLMS < 1000 {
		return nil, errors.New("b1lab: authority.lease_ttl_ms must be >= 1000")
	}
	if len(cfg.Authority.Units) == 0 {
		return nil, errors.New("b1lab: authority.units required")
	}
	for i := range cfg.Authority.Units {
		u := &cfg.Authority.Units[i]
		if u.UnitID != "U1" && u.UnitID != "U2" {
			return nil, fmt.Errorf("b1lab: lab unit must be U1 or U2: %q", u.UnitID)
		}
		if u.OwnerNode == "" || len(u.Backends) == 0 {
			return nil, fmt.Errorf("b1lab: unit %s requires owner_node and backends", u.UnitID)
		}
		for node, addr := range u.Backends {
			if err := bentry.ValidateLoopbackBackend(addr); err != nil {
				return nil, fmt.Errorf("b1lab: unit %s backend %s: %w", u.UnitID, node, err)
			}
		}
	}
	if cfg.PRAWorld == "" {
		cfg.PRAWorld = cfg.EntryWorld
	}
	if cfg.PRA.URL == "" || cfg.PRA.TokenFile == "" || cfg.PRA.ExpectedCommit == "" || cfg.PRA.ExpectedNode == "" {
		return nil, errors.New("b1lab: pra url/token_file/expected_commit/expected_node required")
	}
	if cfg.PRA.ExpectedWorld == "" {
		cfg.PRA.ExpectedWorld = cfg.PRAWorld
	}
	if cfg.PRA.ExpectedWorld != cfg.PRAWorld {
		return nil, errors.New("b1lab: pra.expected_world must equal pr_a_world")
	}
	if len(cfg.AllowedProtocols) == 0 {
		cfg.AllowedProtocols = []int{777}
	}
	if len(cfg.Players) == 0 {
		for _, u := range cfg.Authority.Units {
			cfg.Players = append(cfg.Players, u.Players...)
		}
	}
	if len(cfg.SourceCIDRs) > 0 {
		if _, err := bentry.NewIPAllowlist(bentry.IPScopeLab, cfg.SourceCIDRs); err != nil {
			return nil, fmt.Errorf("b1lab: source_cidrs: %w", err)
		}
	}
	paths := &resolvedPaths{
		StateDir:        cfg.StateDir,
		AuthorityDir:    filepath.Join(cfg.StateDir, "authority"),
		SeedFile:        resolvePath(base, valueOr(cfg.Authority.SeedFile, filepath.Join(cfg.StateDir, "authority", "seed"))),
		WhitelistFile:   resolvePath(base, valueOr(cfg.WhitelistFile, filepath.Join(cfg.StateDir, "whitelist.json"))),
		IPAllowlistFile: resolvePath(base, valueOr(cfg.IPAllowlistFile, filepath.Join(cfg.StateDir, "ip-allowlist.json"))),
		ModeFile:        resolvePath(base, valueOr(cfg.ModeFile, filepath.Join(cfg.StateDir, "mode.json"))),
		SigningFile:     resolvePath(base, valueOr(cfg.SigningFile, filepath.Join(cfg.StateDir, "keys", "signing.json"))),
		TrustFile:       resolvePath(base, valueOr(cfg.TrustFile, filepath.Join(cfg.StateDir, "keys", "trust.json"))),
		AuditFile:       resolvePath(base, valueOr(cfg.AuditFile, filepath.Join(cfg.StateDir, "audit.jsonl"))),
		ReadyFile:       resolvePath(base, valueOr(cfg.ReadyFile, filepath.Join(cfg.StateDir, "ready.json"))),
		TokenFile:       resolvePath(base, cfg.PRA.TokenFile),
	}
	if cfg.TLS.CAFile == "" {
		cfg.TLS = defaultTLSConfig(cfg.StateDir, cfg.Authority.Units)
		paths.TLSGenerated = true
	} else {
		cfg.TLS.CAFile = resolvePath(base, cfg.TLS.CAFile)
		cfg.TLS.ServerCert = resolvePath(base, cfg.TLS.ServerCert)
		cfg.TLS.ServerKey = resolvePath(base, cfg.TLS.ServerKey)
		if len(cfg.TLS.Fronts) == 0 || len(cfg.TLS.Bridges) == 0 || len(cfg.TLS.Nodes) == 0 {
			return nil, errors.New("b1lab: explicit TLS requires fronts/bridges/nodes")
		}
		for _, list := range [][]TLSIdentityConfig{cfg.TLS.Fronts, cfg.TLS.Bridges, cfg.TLS.Nodes} {
			for i := range list {
				list[i].CertFile = resolvePath(base, list[i].CertFile)
				list[i].KeyFile = resolvePath(base, list[i].KeyFile)
			}
		}
		cfg.TLS.RogueCert = resolvePath(base, cfg.TLS.RogueCert)
		cfg.TLS.RogueKey = resolvePath(base, cfg.TLS.RogueKey)
	}
	paths.TLS = cfg.TLS
	cfg.paths = paths
	return &cfg, nil
}

func valueOr(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

func (c *Config) resolved() (*resolvedPaths, error) {
	if c == nil || c.paths == nil {
		return nil, errors.New("b1lab: config not loaded")
	}
	return c.paths, nil
}

func (c *Config) marshalForInit() ([]byte, error) {
	type public struct {
		StateDir   string `json:"state_dir"`
		EntryWorld string `json:"entry_world"`
		PRAWorld   string `json:"pr_a_world"`
		Control    string `json:"control_listen"`
		Authority  string `json:"authority_listen"`
	}
	return json.Marshal(public{StateDir: c.StateDir, EntryWorld: c.EntryWorld, PRAWorld: c.PRAWorld, Control: c.Control.Listen, Authority: c.Authority.Listen})
}

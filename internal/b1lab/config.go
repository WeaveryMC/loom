// Package b1lab wires the B1 public-entry control plane into a runnable lab-only
// launcher. It uses real W8 lab authority (W1/W2/W5), real W6 ModeGuard and
// EntryRouter, the real loopback PR A praglobal client, and the bentry
// ControlServer. It never opens port 25565 and never writes production/NAS state.
package b1lab

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"

	"github.com/WeaveryMC/loom/internal/bentry"
)

const maxConfigBytes = 1 << 20

type Config struct {
	StateDir          string          `json:"state_dir"`
	EntryWorld        string          `json:"entry_world"`
	PRAWorld          string          `json:"pr_a_world"`
	MappingRevision   uint64          `json:"mapping_revision"`
	BackendsRevision  uint64          `json:"backends_revision"`
	Control           ControlConfig   `json:"control"`
	Authority         AuthorityConfig `json:"authority"`
	PRA               PRAConfig       `json:"pra"`
	TLS               TLSConfig       `json:"tls"`
	Players           []string        `json:"players"`
	SourceCIDRs       []string        `json:"source_cidrs"`
	AllowedProtocols  []int           `json:"allowed_protocols"`
	WhitelistFile     string          `json:"whitelist_file"`
	IPAllowlistFile   string          `json:"ip_allowlist_file"`
	ModeFile          string          `json:"mode_file"`
	WhitelistSHA256   string          `json:"whitelist_sha256"`
	IPAllowlistSHA256 string          `json:"ip_allowlist_sha256"`
	ModeSHA256        string          `json:"mode_sha256"`
	SigningFile       string          `json:"signing_file"`
	TrustFile         string          `json:"trust_file"`
	AuditFile         string          `json:"audit_file"`
	ReadyFile         string          `json:"ready_file"`
	GrantTTLMS        int64           `json:"grant_ttl_ms"`
	RouteTTLMS        int64           `json:"route_ttl_ms"`
	AdmissionTTLMS    int64           `json:"admission_ttl_ms"`
	RatePerSec        float64         `json:"rate_per_sec"`
	RateBurst         int             `json:"rate_burst"`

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

func allowedRoots() []string {
	roots := []string{"/home/wuyi/b1-w8-lab", os.TempDir()}
	out := make([]string, 0, len(roots))
	for _, root := range roots {
		real, err := filepath.EvalSymlinks(root)
		if err != nil {
			real = root
		}
		out = append(out, filepath.Clean(real))
	}
	return out
}

func pathUnderAnyRoot(path string, roots []string) bool {
	for _, root := range roots {
		if path == root || strings.HasPrefix(path, root+string(filepath.Separator)) {
			return true
		}
	}
	return false
}

func resolveExistingPath(abs string) (string, error) {
	cur := filepath.Clean(abs)
	var suffix []string
	for {
		if _, err := os.Lstat(cur); err == nil {
			real, err := filepath.EvalSymlinks(cur)
			if err != nil {
				return "", err
			}
			for i := len(suffix) - 1; i >= 0; i-- {
				real = filepath.Join(real, suffix[i])
			}
			return filepath.Clean(real), nil
		} else if !os.IsNotExist(err) {
			return "", err
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", fmt.Errorf("b1lab: no existing parent for %q", abs)
		}
		suffix = append(suffix, filepath.Base(cur))
		cur = parent
	}
}

// resolveLabPath resolves relative paths against the config directory, follows
// existing symlinks (including parent components), and requires the final path
// to remain under the lab root (/home/wuyi/b1-w8-lab) or the OS temp dir.
func resolveLabPath(base, value, label string) (string, error) {
	if value == "" {
		return "", fmt.Errorf("b1lab: %s path required", label)
	}
	abs := value
	if !filepath.IsAbs(abs) {
		abs = filepath.Join(base, abs)
	}
	resolved, err := resolveExistingPath(abs)
	if err != nil {
		return "", fmt.Errorf("b1lab: %s: %w", label, err)
	}
	if !pathUnderAnyRoot(resolved, allowedRoots()) {
		return "", fmt.Errorf("b1lab: %s writes outside approved lab/temp roots: %q (resolved %q)", label, value, resolved)
	}
	return resolved, nil
}

// resolveReadOnlyPath resolves a read-only input (the PR A token) without the
// write-root restriction. It is never created or modified by this launcher.
func resolveReadOnlyPath(base, value, label string) (string, error) {
	if value == "" {
		return "", fmt.Errorf("b1lab: %s path required", label)
	}
	abs := value
	if !filepath.IsAbs(abs) {
		abs = filepath.Join(base, abs)
	}
	resolved, err := resolveExistingPath(abs)
	if err != nil {
		// A missing token is reported later by the PR A client; preserve the clean path.
		if os.IsNotExist(errors.Unwrap(err)) || strings.Contains(err.Error(), "no such file") {
			return filepath.Clean(abs), nil
		}
		return "", fmt.Errorf("b1lab: %s: %w", label, err)
	}
	return resolved, nil
}

func validateSHA256Pin(value, label string) error {
	if value == "" {
		return nil
	}
	if len(value) != 64 || strings.Trim(strings.ToLower(value), "0123456789abcdef") != "" {
		return fmt.Errorf("b1lab: %s pin must be 64 lowercase hex characters", label)
	}
	return nil
}

func validateBridgeEntry(addr string) error {
	if err := bentry.ValidateLoopbackBackend(addr); err != nil {
		return err
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("b1lab: backend %q: %w", addr, err)
	}
	if port == "25565" {
		return fmt.Errorf("b1lab: backend %q must not use port 25565", addr)
	}
	return nil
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
	if cfg.StateDir == "" {
		return nil, errors.New("b1lab: state_dir required")
	}
	stateDir, err := resolveLabPath(base, cfg.StateDir, "state_dir")
	if err != nil {
		return nil, err
	}
	cfg.StateDir = stateDir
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
			if err := validateBridgeEntry(addr); err != nil {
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
	for label, pin := range map[string]string{
		"whitelist_sha256": cfg.WhitelistSHA256, "ip_allowlist_sha256": cfg.IPAllowlistSHA256, "mode_sha256": cfg.ModeSHA256,
	} {
		if err := validateSHA256Pin(pin, label); err != nil {
			return nil, err
		}
	}
	writePath := func(value, fallback, label string) (string, error) {
		return resolveLabPath(base, valueOr(value, fallback), label)
	}
	seedFile, err := writePath(cfg.Authority.SeedFile, filepath.Join(cfg.StateDir, "authority", "seed"), "authority.seed_file")
	if err != nil {
		return nil, err
	}
	whitelistFile, err := writePath(cfg.WhitelistFile, filepath.Join(cfg.StateDir, "whitelist.json"), "whitelist_file")
	if err != nil {
		return nil, err
	}
	ipAllowlistFile, err := writePath(cfg.IPAllowlistFile, filepath.Join(cfg.StateDir, "ip-allowlist.json"), "ip_allowlist_file")
	if err != nil {
		return nil, err
	}
	modeFile, err := writePath(cfg.ModeFile, filepath.Join(cfg.StateDir, "mode.json"), "mode_file")
	if err != nil {
		return nil, err
	}
	signingFile, err := writePath(cfg.SigningFile, filepath.Join(cfg.StateDir, "keys", "signing.json"), "signing_file")
	if err != nil {
		return nil, err
	}
	trustFile, err := writePath(cfg.TrustFile, filepath.Join(cfg.StateDir, "keys", "trust.json"), "trust_file")
	if err != nil {
		return nil, err
	}
	auditFile, err := writePath(cfg.AuditFile, filepath.Join(cfg.StateDir, "audit.jsonl"), "audit_file")
	if err != nil {
		return nil, err
	}
	readyFile, err := writePath(cfg.ReadyFile, filepath.Join(cfg.StateDir, "ready.json"), "ready_file")
	if err != nil {
		return nil, err
	}
	tokenFile, err := resolveReadOnlyPath(base, cfg.PRA.TokenFile, "pra.token_file")
	if err != nil {
		return nil, err
	}
	paths := &resolvedPaths{
		StateDir:        cfg.StateDir,
		AuthorityDir:    filepath.Join(cfg.StateDir, "authority"),
		SeedFile:        seedFile,
		WhitelistFile:   whitelistFile,
		IPAllowlistFile: ipAllowlistFile,
		ModeFile:        modeFile,
		SigningFile:     signingFile,
		TrustFile:       trustFile,
		AuditFile:       auditFile,
		ReadyFile:       readyFile,
		TokenFile:       tokenFile,
	}
	if cfg.TLS.CAFile == "" {
		cfg.TLS = defaultTLSConfig(cfg.StateDir, cfg.Authority.Units)
		paths.TLSGenerated = true
	} else if len(cfg.TLS.Fronts) == 0 || len(cfg.TLS.Bridges) == 0 || len(cfg.TLS.Nodes) == 0 {
		return nil, errors.New("b1lab: explicit TLS requires fronts/bridges/nodes")
	}
	resolveTLS := func(path, label string) (string, error) {
		if path == "" {
			return "", nil
		}
		return resolveLabPath(base, path, label)
	}
	if cfg.TLS.CAFile, err = resolveTLS(cfg.TLS.CAFile, "tls.ca_file"); err != nil {
		return nil, err
	}
	if cfg.TLS.ServerCert, err = resolveTLS(cfg.TLS.ServerCert, "tls.server_cert"); err != nil {
		return nil, err
	}
	if cfg.TLS.ServerKey, err = resolveTLS(cfg.TLS.ServerKey, "tls.server_key"); err != nil {
		return nil, err
	}
	for _, list := range []*[]TLSIdentityConfig{&cfg.TLS.Fronts, &cfg.TLS.Bridges, &cfg.TLS.Nodes} {
		for i := range *list {
			if (*list)[i].CertFile, err = resolveTLS((*list)[i].CertFile, "tls identity cert"); err != nil {
				return nil, err
			}
			if (*list)[i].KeyFile, err = resolveTLS((*list)[i].KeyFile, "tls identity key"); err != nil {
				return nil, err
			}
		}
	}
	if cfg.TLS.RogueCert, err = resolveTLS(cfg.TLS.RogueCert, "tls.rogue_cert"); err != nil {
		return nil, err
	}
	if cfg.TLS.RogueKey, err = resolveTLS(cfg.TLS.RogueKey, "tls.rogue_key"); err != nil {
		return nil, err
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

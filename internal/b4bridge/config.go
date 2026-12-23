// Package b4bridge is the lab-only B4 bridge reference. It accepts a front's
// bridge-register handoff after B1 admission, drives /v1/entry/revalidate and
// /v1/entry/node-gate, returns one one-time loopback endpoint, and opens the
// strict M4 v2 stream to the runtime node. It never opens port 25565 and never
// dials a node backend directly.
package b4bridge

import (
	"crypto/ecdsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/WeaveryMC/loom/internal/bentry"
	"github.com/WeaveryMC/loom/internal/gametunnel"
)

const (
	defaultEndpointTTLMS  = 1000
	defaultGateTimeoutMS  = 3000
	defaultRevalTimeoutMS = 2000
)

type Config struct {
	Listen              string        `json:"listen"`
	BridgeID            string        `json:"bridge_id"`
	ControlURL          string        `json:"control_url"`
	CAFile              string        `json:"ca_file"`
	ServerCert          string        `json:"server_cert"`
	ServerKey           string        `json:"server_key"`
	Fronts              []FrontConfig `json:"fronts"`
	BridgeCertFile      string        `json:"bridge_cert_file"`
	BridgeKeyFile       string        `json:"bridge_key_file"`
	TrustFile           string        `json:"trust_file"`
	Nodes               []NodeConfig  `json:"nodes"`
	IdentityFile        string        `json:"identity_file"`
	ReplayStore         string        `json:"replay_store"`
	AuditFile           string        `json:"audit_file"`
	ReadyFile           string        `json:"ready_file"`
	EntryWorld          string        `json:"entry_world"`
	PRAWorld            string        `json:"pr_a_world"`
	EndpointTTLMS       int64         `json:"endpoint_ttl_ms"`
	NodeGateTimeoutMS   int64         `json:"node_gate_timeout_ms"`
	RevalidateTimeoutMS int64         `json:"revalidate_timeout_ms"`
	TunnelOpenTimeoutMS int64         `json:"tunnel_open_timeout_ms"`
}

type FrontConfig struct {
	ID       string `json:"id"`
	CertFile string `json:"cert_file"`
}

type NodeConfig struct {
	NodeID        string `json:"node_id"`
	PeerID        string `json:"peer_id"`
	ListenAddress string `json:"listen_address"`
	CertFile      string `json:"cert_file"`
	KeyFile       string `json:"key_file"`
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

func validateLoopbackAddress(value, label string) error {
	host, port, err := net.SplitHostPort(value)
	if err != nil {
		return fmt.Errorf("%s must be literal host:port: %w", label, err)
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("%s must be a literal loopback address: %q", label, value)
	}
	num, err := strconv.Atoi(port)
	if err != nil || num < 1 || num > 65535 || num == 25565 {
		return fmt.Errorf("%s must use numeric port 1..65534, never 25565", label)
	}
	return nil
}

func validateControlURL(value string) error {
	u, err := url.Parse(value)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.RawQuery != "" || (u.Path != "" && u.Path != "/") {
		return errors.New("control_url must be https://loopback:port without path/query")
	}
	return validateLoopbackAddress(u.Host, "control_url")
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

func pathUnderRoots(path string, roots []string) bool {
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
			return "", fmt.Errorf("no existing parent for %q", abs)
		}
		suffix = append(suffix, filepath.Base(cur))
		cur = parent
	}
}

// resolveLabPath resolves relative paths against the config directory, follows
// existing symlink components, and requires the final path to stay under the
// lab root or OS temp. All bridge config file paths (read or write) use it.
func resolveLabPath(base, value, label string) (string, error) {
	if value == "" {
		return "", fmt.Errorf("b4bridge: %s path required", label)
	}
	abs := value
	if !filepath.IsAbs(abs) {
		abs = filepath.Join(base, abs)
	}
	resolved, err := resolveExistingPath(abs)
	if err != nil {
		return "", fmt.Errorf("b4bridge: %s: %w", label, err)
	}
	if !pathUnderRoots(resolved, allowedRoots()) {
		return "", fmt.Errorf("b4bridge: %s outside approved lab/temp roots: %q (resolved %q)", label, value, resolved)
	}
	return resolved, nil
}

// LoadConfig reads a strict lab-only bridge config. All relative paths resolve
// against the config file directory.
func LoadConfig(path string) (*Config, error) {
	if path == "" {
		return nil, errors.New("b4bridge: config path required")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(abs)
	if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > 1<<20 {
		return nil, errors.New("b4bridge: config must be regular <=1MiB")
	}
	raw, err := os.ReadFile(abs)
	if err != nil {
		return nil, err
	}
	var cfg Config
	if err := bentry.DecodeStrictJSON(raw, &cfg); err != nil {
		return nil, fmt.Errorf("b4bridge: config: %w", err)
	}
	base := filepath.Dir(abs)
	cfg.Listen = strings.TrimSpace(cfg.Listen)
	if err := validateLoopbackAddress(cfg.Listen, "listen"); err != nil {
		return nil, err
	}
	if !bentry.ValidControlID(cfg.BridgeID) {
		return nil, errors.New("b4bridge: bridge_id must be a valid control id")
	}
	cfg.ControlURL = strings.TrimRight(strings.TrimSpace(cfg.ControlURL), "/")
	if err := validateControlURL(cfg.ControlURL); err != nil {
		return nil, err
	}
	for _, item := range []struct {
		ptr   *string
		label string
	}{
		{&cfg.CAFile, "ca_file"}, {&cfg.ServerCert, "server_cert"}, {&cfg.ServerKey, "server_key"},
		{&cfg.BridgeCertFile, "bridge_cert_file"}, {&cfg.BridgeKeyFile, "bridge_key_file"},
		{&cfg.TrustFile, "trust_file"}, {&cfg.IdentityFile, "identity_file"}, {&cfg.ReplayStore, "replay_store"},
		{&cfg.AuditFile, "audit_file"}, {&cfg.ReadyFile, "ready_file"},
	} {
		if *item.ptr == "" {
			if item.label == "audit_file" || item.label == "ready_file" {
				continue
			}
			return nil, fmt.Errorf("b4bridge: %s required", item.label)
		}
		resolved, err := resolveLabPath(base, *item.ptr, item.label)
		if err != nil {
			return nil, err
		}
		*item.ptr = resolved
	}
	if cfg.CAFile == "" || cfg.ServerCert == "" || cfg.ServerKey == "" || cfg.BridgeCertFile == "" || cfg.BridgeKeyFile == "" || cfg.TrustFile == "" || cfg.IdentityFile == "" || cfg.ReplayStore == "" {
		return nil, errors.New("b4bridge: ca/server/bridge cert+key, trust_file, identity_file and replay_store are required")
	}
	if cfg.EntryWorld == "" {
		cfg.EntryWorld = "w8-lab"
	}
	if cfg.PRAWorld == "" {
		cfg.PRAWorld = cfg.EntryWorld
	}
	if !bentry.ValidWorldName(cfg.EntryWorld) || !bentry.ValidWorldName(cfg.PRAWorld) {
		return nil, errors.New("b4bridge: invalid entry/pr_a world")
	}
	if cfg.EndpointTTLMS == 0 {
		cfg.EndpointTTLMS = defaultEndpointTTLMS
	}
	if cfg.EndpointTTLMS < 100 || cfg.EndpointTTLMS > 1000 {
		return nil, errors.New("b4bridge: endpoint_ttl_ms must be 100..1000 (one-time endpoint <=1s)")
	}
	if cfg.NodeGateTimeoutMS == 0 {
		cfg.NodeGateTimeoutMS = defaultGateTimeoutMS
	}
	if cfg.RevalidateTimeoutMS == 0 {
		cfg.RevalidateTimeoutMS = defaultRevalTimeoutMS
	}
	if cfg.TunnelOpenTimeoutMS == 0 {
		cfg.TunnelOpenTimeoutMS = 5000
	}
	if len(cfg.Fronts) == 0 || len(cfg.Nodes) == 0 {
		return nil, errors.New("b4bridge: fronts and nodes required")
	}
	seenFronts := map[string]struct{}{}
	seenFrontFingerprints := map[string]struct{}{}
	for i := range cfg.Fronts {
		front := &cfg.Fronts[i]
		if !bentry.ValidControlID(front.ID) || front.CertFile == "" {
			return nil, errors.New("b4bridge: front requires valid id and cert_file")
		}
		if _, dup := seenFronts[front.ID]; dup {
			return nil, fmt.Errorf("b4bridge: duplicate front id %s", front.ID)
		}
		seenFronts[front.ID] = struct{}{}
		resolved, err := resolveLabPath(base, front.CertFile, "fronts.cert_file")
		if err != nil {
			return nil, err
		}
		front.CertFile = resolved
		fp, err := certFingerprintFile(front.CertFile)
		if err != nil {
			return nil, fmt.Errorf("b4bridge: front %s cert: %w", front.ID, err)
		}
		if _, dup := seenFrontFingerprints[fp]; dup {
			return nil, fmt.Errorf("b4bridge: duplicate front certificate fingerprint for %s", front.ID)
		}
		seenFrontFingerprints[fp] = struct{}{}
	}
	seenNodes := map[string]struct{}{}
	seenNodePeers := map[string]struct{}{}
	seenNodeListen := map[string]struct{}{}
	for i := range cfg.Nodes {
		node := &cfg.Nodes[i]
		if !bentry.ValidControlID(node.NodeID) || node.PeerID == "" || node.ListenAddress == "" || node.CertFile == "" || node.KeyFile == "" {
			return nil, errors.New("b4bridge: node requires node_id/peer_id/listen_address/cert_file/key_file")
		}
		if _, dup := seenNodes[node.NodeID]; dup {
			return nil, fmt.Errorf("b4bridge: duplicate node id %s", node.NodeID)
		}
		seenNodes[node.NodeID] = struct{}{}
		if _, err := peer.Decode(node.PeerID); err != nil {
			return nil, fmt.Errorf("b4bridge: node %s peer_id: %w", node.NodeID, err)
		}
		if _, dup := seenNodePeers[node.PeerID]; dup {
			return nil, fmt.Errorf("b4bridge: duplicate node peer_id for %s", node.NodeID)
		}
		seenNodePeers[node.PeerID] = struct{}{}
		listenBase := node.ListenAddress
		if before, after, found := strings.Cut(listenBase, "/p2p/"); found {
			if after != node.PeerID {
				return nil, fmt.Errorf("b4bridge: node %s listen_address peer id does not match peer_id", node.NodeID)
			}
			listenBase = before
		}
		if err := gametunnel.ValidateB4ListenAddress(listenBase); err != nil {
			return nil, fmt.Errorf("b4bridge: node %s listen_address: %w", node.NodeID, err)
		}
		if _, dup := seenNodeListen[strings.TrimRight(listenBase, "/")]; dup {
			return nil, fmt.Errorf("b4bridge: duplicate node listen_address for %s", node.NodeID)
		}
		seenNodeListen[strings.TrimRight(listenBase, "/")] = struct{}{}
		resolvedCert, err := resolveLabPath(base, node.CertFile, "nodes.cert_file")
		if err != nil {
			return nil, err
		}
		resolvedKey, err := resolveLabPath(base, node.KeyFile, "nodes.key_file")
		if err != nil {
			return nil, err
		}
		node.CertFile = resolvedCert
		node.KeyFile = resolvedKey
		if err := validateKeyPair(node.CertFile, node.KeyFile); err != nil {
			return nil, fmt.Errorf("b4bridge: node %s: %w", node.NodeID, err)
		}
	}
	if err := validateKeyPair(cfg.ServerCert, cfg.ServerKey); err != nil {
		return nil, fmt.Errorf("b4bridge: server TLS: %w", err)
	}
	if err := validateKeyPair(cfg.BridgeCertFile, cfg.BridgeKeyFile); err != nil {
		return nil, fmt.Errorf("b4bridge: bridge client TLS: %w", err)
	}
	if _, err := os.Stat(cfg.TrustFile); err != nil {
		return nil, fmt.Errorf("b4bridge: trust_file: %w", err)
	}
	if _, err := os.Stat(cfg.CAFile); err != nil {
		return nil, fmt.Errorf("b4bridge: ca_file: %w", err)
	}
	if _, err := os.Stat(cfg.IdentityFile); err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("b4bridge: identity_file: %w", err)
	}
	if err := ensurePrivate0600IfExists(cfg.ReplayStore, "replay_store"); err != nil {
		return nil, err
	}
	if err := ensurePrivate0600IfExists(cfg.IdentityFile, "identity_file"); err != nil {
		return nil, err
	}
	if err := ensurePrivate0600IfExists(cfg.AuditFile, "audit_file"); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func requirePrivate0600(path, label string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
		return fmt.Errorf("%s must be a regular non-symlink 0600 file: %s", label, path)
	}
	return nil
}

func ensurePrivate0600IfExists(path, label string) error {
	if path == "" {
		return nil
	}
	if _, err := os.Lstat(path); err == nil {
		return requirePrivate0600(path, label)
	} else if !os.IsNotExist(err) {
		return err
	}
	return nil
}

func loadCert(path string) (*x509.Certificate, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	block, _ := pem.Decode(raw)
	if block == nil || block.Type != "CERTIFICATE" {
		return nil, errors.New("not a PEM certificate")
	}
	return x509.ParseCertificate(block.Bytes)
}

func certFingerprintFile(path string) (string, error) {
	cert, err := loadCert(path)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(cert.Raw)
	return hex.EncodeToString(sum[:]), nil
}

func validateKeyPair(certPath, keyPath string) error {
	if err := requirePrivate0600(keyPath, "private key"); err != nil {
		return err
	}
	cert, err := loadCert(certPath)
	if err != nil {
		return fmt.Errorf("cert: %w", err)
	}
	raw, err := os.ReadFile(keyPath)
	if err != nil {
		return err
	}
	block, _ := pem.Decode(raw)
	if block == nil || block.Type != "EC PRIVATE KEY" {
		return errors.New("not an EC private key PEM")
	}
	key, err := x509.ParseECPrivateKey(block.Bytes)
	if err != nil {
		return err
	}
	pub, ok := cert.PublicKey.(*ecdsa.PublicKey)
	if !ok || !pub.Equal(&key.PublicKey) {
		return errors.New("certificate and private key do not match")
	}
	return nil
}

// endpointTTL computes the one-time endpoint lifetime, never exceeding 1s.
func endpointTTL(cfg *Config, now time.Time, grantExpires, routeExpires, gateExpires int64) time.Duration {
	ttlMS := cfg.EndpointTTLMS
	for _, exp := range []int64{grantExpires, routeExpires, gateExpires} {
		if remaining := exp - now.UnixMilli(); remaining < ttlMS {
			ttlMS = remaining
		}
	}
	if ttlMS <= 0 {
		return 0
	}
	return time.Duration(ttlMS) * time.Millisecond
}

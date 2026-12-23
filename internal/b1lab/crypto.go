package b1lab

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/WeaveryMC/loom/internal/bentry"
)

type TLSIdentityInfo struct {
	ID          string `json:"id"`
	CertFile    string `json:"cert_file"`
	KeyFile     string `json:"key_file"`
	Fingerprint string `json:"fingerprint"`
}

type InitInfo struct {
	StateDir        string            `json:"state_dir"`
	CAFile          string            `json:"ca_file"`
	ServerCert      string            `json:"server_cert"`
	ServerKey       string            `json:"server_key"`
	Fronts          []TLSIdentityInfo `json:"fronts"`
	Bridges         []TLSIdentityInfo `json:"bridges"`
	Nodes           []TLSIdentityInfo `json:"nodes"`
	RogueCert       string            `json:"rogue_cert"`
	RogueKey        string            `json:"rogue_key"`
	TrustFile       string            `json:"trust_file"`
	WhitelistFile   string            `json:"whitelist_file"`
	IPAllowlistFile string            `json:"ip_allowlist_file"`
	ModeFile        string            `json:"mode_file"`
	SeedFile        string            `json:"seed_file"`
	AuthorityDir    string            `json:"authority_dir"`
}

type signingMaterial struct {
	Schema        string              `json:"schema"`
	RootSeed      string              `json:"root_seed"`
	SelectionSeed string              `json:"selection_seed"`
	RouteViewSeed string              `json:"route_view_seed"`
	NodeGateSeed  string              `json:"node_gate_seed"`
	Keyset        bentry.SignedKeyset `json:"keyset"`
}

type TrustDocument struct {
	Schema           string              `json:"schema"`
	RootKeyID        string              `json:"root_key_id"`
	RootPublicKeyB64 string              `json:"root_public_key_b64"`
	Keyset           bentry.SignedKeyset `json:"keyset"`
}

type signingLoaded struct {
	Keys       bentry.SigningKeys
	Verifier   *bentry.Verifier
	Trust      bentry.TrustRoot
	Keyset     bentry.SignedKeyset
	RootPublic []byte
}

func ensureDir0700(path string) error {
	if err := os.MkdirAll(path, 0o700); err != nil {
		return err
	}
	return os.Chmod(path, 0o700)
}

func writeFileMode(path string, data []byte, mode os.FileMode) error {
	if path == "" {
		return errors.New("b1lab: empty file path")
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return err
	}
	tmp := filepath.Join(dir, "."+filepath.Base(path)+".tmp-"+hex.EncodeToString(suffix[:]))
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, mode)
	if err != nil {
		return err
	}
	cleanup := func() {
		_ = f.Close()
		_ = os.Remove(tmp)
	}
	if err := f.Chmod(mode); err != nil {
		cleanup()
		return err
	}
	if _, err := f.Write(data); err != nil {
		cleanup()
		return err
	}
	if err := f.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

func requireRegularFile(path, label string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return fmt.Errorf("b1lab: %s must be a regular non-symlink file: %s", label, path)
	}
	return nil
}

func requirePrivateFile(path, label string) error {
	if err := requireRegularFile(path, label); err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode().Perm() != 0o600 {
		return fmt.Errorf("b1lab: %s must be mode 0600 (got %o): %s", label, info.Mode().Perm(), path)
	}
	return nil
}

func validateKeyPairCert(certPath, keyPath, label string) error {
	if err := requireRegularFile(certPath, label+" certificate"); err != nil {
		return err
	}
	if err := requirePrivateFile(keyPath, label+" private key"); err != nil {
		return err
	}
	cert, err := loadCertFile(certPath)
	if err != nil {
		return err
	}
	key, err := loadKeyFile(keyPath)
	if err != nil {
		return err
	}
	pub, ok := cert.PublicKey.(*ecdsa.PublicKey)
	if !ok || !pub.Equal(&key.PublicKey) {
		return fmt.Errorf("b1lab: %s certificate and private key do not match", label)
	}
	return nil
}

func serialNumber() (*big.Int, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return nil, err
	}
	return new(big.Int).SetBytes(buf), nil
}

func encodeCertPEM(der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func encodeKeyPEM(key *ecdsa.PrivateKey) ([]byte, error) {
	der, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}), nil
}

func loadCertFile(path string) (*x509.Certificate, error) {
	if err := requireRegularFile(path, "certificate"); err != nil {
		return nil, err
	}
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

func loadKeyFile(path string) (*ecdsa.PrivateKey, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	block, _ := pem.Decode(raw)
	if block == nil || block.Type != "EC PRIVATE KEY" {
		return nil, errors.New("not an EC private key PEM")
	}
	return x509.ParseECPrivateKey(block.Bytes)
}

func certFingerprint(cert *x509.Certificate) string {
	sum := sha256.Sum256(cert.Raw)
	return hex.EncodeToString(sum[:])
}

func certFingerprintFile(path string) (string, error) {
	cert, err := loadCertFile(path)
	if err != nil {
		return "", err
	}
	return certFingerprint(cert), nil
}

func issueCert(caCert *x509.Certificate, caKey *ecdsa.PrivateKey, template *x509.Certificate) ([]byte, *ecdsa.PrivateKey, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	serial, err := serialNumber()
	if err != nil {
		return nil, nil, err
	}
	template.SerialNumber = serial
	template.NotBefore = time.Now().Add(-time.Hour)
	template.NotAfter = time.Now().Add(7 * 24 * time.Hour)
	template.KeyUsage = x509.KeyUsageDigitalSignature
	der, err := x509.CreateCertificate(rand.Reader, template, caCert, &key.PublicKey, caKey)
	if err != nil {
		return nil, nil, err
	}
	return der, key, nil
}

func ensureCA(caFile, caKeyFile string) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	if _, err := os.Stat(caFile); err == nil {
		if err := validateKeyPairCert(caFile, caKeyFile, "CA"); err != nil {
			return nil, nil, err
		}
		cert, err := loadCertFile(caFile)
		if err != nil {
			return nil, nil, fmt.Errorf("load CA cert: %w", err)
		}
		key, err := loadKeyFile(caKeyFile)
		if err != nil {
			return nil, nil, fmt.Errorf("load CA key: %w", err)
		}
		if !cert.IsCA {
			return nil, nil, errors.New("CA cert is not a CA")
		}
		return cert, key, nil
	}
	if _, err := os.Lstat(caKeyFile); err == nil {
		return nil, nil, errors.New("b1lab: CA key exists without CA certificate")
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	serial, err := serialNumber()
	if err != nil {
		return nil, nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial, Subject: pkix.Name{CommonName: "B1 Lab CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(30 * 24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature | x509.KeyUsageCRLSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, err
	}
	keyPEM, err := encodeKeyPEM(key)
	if err != nil {
		return nil, nil, err
	}
	if err := writeFileMode(caFile, encodeCertPEM(der), 0o644); err != nil {
		return nil, nil, err
	}
	if err := writeFileMode(caKeyFile, keyPEM, 0o600); err != nil {
		return nil, nil, err
	}
	return cert, key, nil
}

func ensureServerCert(path, keyPath string, caCert *x509.Certificate, caKey *ecdsa.PrivateKey) error {
	if _, err := os.Stat(path); err == nil {
		return validateKeyPairCert(path, keyPath, "server")
	}
	if _, err := os.Lstat(keyPath); err == nil {
		return errors.New("b1lab: server key exists without certificate")
	}
	tmpl := &x509.Certificate{
		Subject:     pkix.Name{CommonName: "b1-lab-control"},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
		DNSNames:    []string{"localhost"},
	}
	der, key, err := issueCert(caCert, caKey, tmpl)
	if err != nil {
		return err
	}
	keyPEM, err := encodeKeyPEM(key)
	if err != nil {
		return err
	}
	if err := writeFileMode(path, encodeCertPEM(der), 0o644); err != nil {
		return err
	}
	return writeFileMode(keyPath, keyPEM, 0o600)
}

func ensureClientCert(id, path, keyPath string, caCert *x509.Certificate, caKey *ecdsa.PrivateKey) error {
	if _, err := os.Stat(path); err == nil {
		return validateKeyPairCert(path, keyPath, "client "+id)
	}
	if _, err := os.Lstat(keyPath); err == nil {
		return fmt.Errorf("b1lab: client key %s exists without certificate", id)
	}
	tmpl := &x509.Certificate{Subject: pkix.Name{CommonName: id}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
	der, key, err := issueCert(caCert, caKey, tmpl)
	if err != nil {
		return err
	}
	keyPEM, err := encodeKeyPEM(key)
	if err != nil {
		return err
	}
	if err := writeFileMode(path, encodeCertPEM(der), 0o644); err != nil {
		return err
	}
	return writeFileMode(keyPath, keyPEM, 0o600)
}

func initTLS(cfg *Config) ([]TLSIdentityInfo, []TLSIdentityInfo, []TLSIdentityInfo, error) {
	paths := cfg.paths
	if !paths.TLSGenerated {
		for _, f := range []string{paths.TLS.CAFile, paths.TLS.ServerCert, paths.TLS.ServerKey} {
			if _, err := os.Stat(f); err != nil {
				return nil, nil, nil, fmt.Errorf("explicit TLS file missing: %w", err)
			}
		}
		if err := validateKeyPairCert(paths.TLS.ServerCert, paths.TLS.ServerKey, "server"); err != nil {
			return nil, nil, nil, err
		}
		build := func(list []TLSIdentityConfig) ([]TLSIdentityInfo, error) {
			out := make([]TLSIdentityInfo, 0, len(list))
			for _, id := range list {
				if err := validateKeyPairCert(id.CertFile, id.KeyFile, "client "+id.ID); err != nil {
					return nil, err
				}
				fp, err := certFingerprintFile(id.CertFile)
				if err != nil {
					return nil, err
				}
				out = append(out, TLSIdentityInfo{ID: id.ID, CertFile: id.CertFile, KeyFile: id.KeyFile, Fingerprint: fp})
			}
			return out, nil
		}
		fronts, err := build(paths.TLS.Fronts)
		if err != nil {
			return nil, nil, nil, err
		}
		bridges, err := build(paths.TLS.Bridges)
		if err != nil {
			return nil, nil, nil, err
		}
		nodes, err := build(paths.TLS.Nodes)
		if err != nil {
			return nil, nil, nil, err
		}
		return fronts, bridges, nodes, nil
	}
	if err := ensureDir0700(filepath.Dir(paths.TLS.CAFile)); err != nil {
		return nil, nil, nil, err
	}
	caCert, caKey, err := ensureCA(paths.TLS.CAFile, filepath.Join(filepath.Dir(paths.TLS.CAFile), "ca.key"))
	if err != nil {
		return nil, nil, nil, err
	}
	if err := ensureServerCert(paths.TLS.ServerCert, paths.TLS.ServerKey, caCert, caKey); err != nil {
		return nil, nil, nil, err
	}
	build := func(list []TLSIdentityConfig) ([]TLSIdentityInfo, error) {
		out := make([]TLSIdentityInfo, 0, len(list))
		for _, id := range list {
			if err := ensureClientCert(id.ID, id.CertFile, id.KeyFile, caCert, caKey); err != nil {
				return nil, err
			}
			fp, err := certFingerprintFile(id.CertFile)
			if err != nil {
				return nil, err
			}
			out = append(out, TLSIdentityInfo{ID: id.ID, CertFile: id.CertFile, KeyFile: id.KeyFile, Fingerprint: fp})
		}
		return out, nil
	}
	fronts, err := build(paths.TLS.Fronts)
	if err != nil {
		return nil, nil, nil, err
	}
	bridges, err := build(paths.TLS.Bridges)
	if err != nil {
		return nil, nil, nil, err
	}
	nodes, err := build(paths.TLS.Nodes)
	if err != nil {
		return nil, nil, nil, err
	}
	if paths.TLS.RogueCert != "" {
		if err := ensureClientCert("rogue", paths.TLS.RogueCert, paths.TLS.RogueKey, caCert, caKey); err != nil {
			return nil, nil, nil, err
		}
	}
	return fronts, bridges, nodes, nil
}

func initSigning(cfg *Config) (*signingLoaded, error) {
	paths := cfg.paths
	if err := ensureDir0700(filepath.Dir(paths.SigningFile)); err != nil {
		return nil, err
	}
	if _, err := os.Stat(paths.SigningFile); err != nil {
		rootSeed := make([]byte, 32)
		selSeed := make([]byte, 32)
		rvSeed := make([]byte, 32)
		ngSeed := make([]byte, 32)
		for _, buf := range [][]byte{rootSeed, selSeed, rvSeed, ngSeed} {
			if _, err := rand.Read(buf); err != nil {
				return nil, err
			}
		}
		root, err := bentry.NewRootKeyFromSeed(rootSeed)
		if err != nil {
			return nil, err
		}
		sel, err := bentry.NewSigningKeyFromSeed(bentry.DomainSelection, selSeed)
		if err != nil {
			return nil, err
		}
		rv, err := bentry.NewSigningKeyFromSeed(bentry.DomainRouteView, rvSeed)
		if err != nil {
			return nil, err
		}
		ng, err := bentry.NewSigningKeyFromSeed(bentry.DomainNodeGate, ngSeed)
		if err != nil {
			return nil, err
		}
		ks, err := bentry.SignKeyset(root, 1, time.Now().UTC().UnixMilli(), []bentry.KeysetKey{sel.Entry(), rv.Entry(), ng.Entry()})
		if err != nil {
			return nil, err
		}
		mat := signingMaterial{Schema: "loom.entry.b.b1lab.signing/v1", RootSeed: base64.StdEncoding.EncodeToString(rootSeed), SelectionSeed: base64.StdEncoding.EncodeToString(selSeed), RouteViewSeed: base64.StdEncoding.EncodeToString(rvSeed), NodeGateSeed: base64.StdEncoding.EncodeToString(ngSeed), Keyset: *ks}
		raw, err := json.Marshal(mat)
		if err != nil {
			return nil, err
		}
		if err := writeFileMode(paths.SigningFile, raw, 0o600); err != nil {
			return nil, err
		}
	}
	info, err := os.Lstat(paths.SigningFile)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
		return nil, errors.New("b1lab: signing material must be a regular 0600 non-symlink file")
	}
	raw, err := os.ReadFile(paths.SigningFile)
	if err != nil {
		return nil, err
	}
	var mat signingMaterial
	if err := bentry.DecodeStrictJSON(raw, &mat); err != nil {
		return nil, fmt.Errorf("b1lab: signing material: %w", err)
	}
	decodeSeed := func(value string) ([]byte, error) {
		b, err := base64.StdEncoding.DecodeString(value)
		if err != nil || len(b) != 32 {
			return nil, errors.New("invalid 32-byte seed")
		}
		return b, nil
	}
	rootSeed, err := decodeSeed(mat.RootSeed)
	if err != nil {
		return nil, err
	}
	selSeed, err := decodeSeed(mat.SelectionSeed)
	if err != nil {
		return nil, err
	}
	rvSeed, err := decodeSeed(mat.RouteViewSeed)
	if err != nil {
		return nil, err
	}
	ngSeed, err := decodeSeed(mat.NodeGateSeed)
	if err != nil {
		return nil, err
	}
	root, err := bentry.NewRootKeyFromSeed(rootSeed)
	if err != nil {
		return nil, err
	}
	sel, _ := bentry.NewSigningKeyFromSeed(bentry.DomainSelection, selSeed)
	rv, _ := bentry.NewSigningKeyFromSeed(bentry.DomainRouteView, rvSeed)
	ng, _ := bentry.NewSigningKeyFromSeed(bentry.DomainNodeGate, ngSeed)
	trust := bentry.TrustRoot{RootKeyID: root.KeyID, RootPublicKey: root.Public, MinRevision: 1}
	verifier, err := bentry.NewVerifier(trust, mat.Keyset, time.Now().UTC().UnixMilli())
	if err != nil {
		return nil, fmt.Errorf("b1lab: keyset verify: %w", err)
	}
	if _, err := verifier.KeyFor(sel.KeyID, bentry.DomainSelection); err != nil {
		return nil, err
	}
	if _, err := verifier.KeyFor(rv.KeyID, bentry.DomainRouteView); err != nil {
		return nil, err
	}
	if _, err := verifier.KeyFor(ng.KeyID, bentry.DomainNodeGate); err != nil {
		return nil, err
	}
	trustDoc := TrustDocument{Schema: "loom.entry.b.trust/v1", RootKeyID: root.KeyID, RootPublicKeyB64: base64.StdEncoding.EncodeToString(root.Public), Keyset: mat.Keyset}
	trustRaw, err := json.MarshalIndent(trustDoc, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := writeFileMode(paths.TrustFile, trustRaw, 0o644); err != nil {
		return nil, err
	}
	return &signingLoaded{Keys: bentry.SigningKeys{Selection: sel, RouteView: rv, NodeGate: ng}, Verifier: verifier, Trust: trust, Keyset: mat.Keyset, RootPublic: root.Public}, nil
}

func initSeed(cfg *Config) error {
	paths := cfg.paths
	if _, err := os.Stat(paths.SeedFile); err == nil {
		_, err := readSeedFile(paths.SeedFile)
		return err
	}
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return err
	}
	return writeFileMode(paths.SeedFile, []byte(hex.EncodeToString(buf)+"\n"), 0o600)
}

func readSeedFile(path string) ([]byte, error) {
	if err := requirePrivateFile(path, "authority seed"); err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	decoded, err := hex.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil || len(decoded) != 32 {
		return nil, errors.New("b1lab: authority seed must be 32-byte hex")
	}
	return decoded, nil
}

func verifyPinnedFile(path, pin, label string) error {
	if pin == "" {
		return nil
	}
	if err := validateSHA256Pin(pin, label); err != nil {
		return err
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("b1lab: %s fixture: %w", label, err)
	}
	sum := sha256.Sum256(raw)
	got := hex.EncodeToString(sum[:])
	if !strings.EqualFold(got, pin) {
		return fmt.Errorf("b1lab: %s fixture SHA-256 mismatch: want %s got %s", label, pin, got)
	}
	return nil
}

func initWhitelist(cfg *Config) error {
	paths := cfg.paths
	if _, err := os.Stat(paths.WhitelistFile); err == nil {
		w, err := bentry.LoadWhitelistFile(paths.WhitelistFile)
		if err != nil {
			return err
		}
		if w.Mode() != bentry.IdentityOffline {
			return errors.New("b1lab: whitelist identity_mode must be offline")
		}
		return nil
	}
	if len(cfg.Players) == 0 {
		return errors.New("b1lab: players required to create whitelist")
	}
	seen := map[string]struct{}{}
	entries := make([]bentry.WhitelistEntry, 0, len(cfg.Players))
	for _, name := range cfg.Players {
		uuid, err := bentry.OfflineUUID(name)
		if err != nil {
			return err
		}
		if _, dup := seen[uuid]; dup {
			continue
		}
		seen[uuid] = struct{}{}
		entries = append(entries, bentry.WhitelistEntry{PlayerUUID: uuid, EntryWorld: cfg.EntryWorld})
	}
	doc := struct {
		Schema       string                  `json:"schema"`
		IdentityMode string                  `json:"identity_mode"`
		Entries      []bentry.WhitelistEntry `json:"entries"`
	}{Schema: bentry.SchemaWhitelist, IdentityMode: string(bentry.IdentityOffline), Entries: entries}
	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	if err := writeFileMode(paths.WhitelistFile, raw, 0o600); err != nil {
		return err
	}
	_, err = bentry.LoadWhitelistFile(paths.WhitelistFile)
	return err
}

func initIPAllowlist(cfg *Config) error {
	paths := cfg.paths
	if _, err := os.Stat(paths.IPAllowlistFile); err == nil {
		a, err := bentry.LoadIPAllowlistFile(paths.IPAllowlistFile)
		if err != nil {
			return err
		}
		if a.Scope() != bentry.IPScopeLab {
			return errors.New("b1lab: IP allowlist scope must be lab")
		}
		return nil
	}
	if len(cfg.SourceCIDRs) == 0 {
		return errors.New("b1lab: source_cidrs required to create IP allowlist")
	}
	if _, err := bentry.NewIPAllowlist(bentry.IPScopeLab, cfg.SourceCIDRs); err != nil {
		return err
	}
	doc := struct {
		Schema string   `json:"schema"`
		Scope  string   `json:"scope"`
		CIDRs  []string `json:"cidrs"`
	}{Schema: bentry.SchemaIPAllowlist, Scope: string(bentry.IPScopeLab), CIDRs: cfg.SourceCIDRs}
	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	if err := writeFileMode(paths.IPAllowlistFile, raw, 0o600); err != nil {
		return err
	}
	_, err = bentry.LoadIPAllowlistFile(paths.IPAllowlistFile)
	return err
}

// Init creates/validates all lab-only material required by serve: CA/server/
// client certificates (unless explicit TLS was supplied), B signing keys/keyset/
// trust document, authority seed, offline whitelist, lab IP allowlist and mode.
func Init(cfg *Config) (*InitInfo, error) {
	paths, err := cfg.resolved()
	if err != nil {
		return nil, err
	}
	if err := ensureDir0700(paths.StateDir); err != nil {
		return nil, err
	}
	if err := ensureDir0700(filepath.Dir(paths.SigningFile)); err != nil {
		return nil, err
	}
	if err := ensureDir0700(paths.AuthorityDir); err != nil {
		return nil, err
	}
	fronts, bridges, nodes, err := initTLS(cfg)
	if err != nil {
		return nil, err
	}
	if _, err := initSigning(cfg); err != nil {
		return nil, err
	}
	if err := initSeed(cfg); err != nil {
		return nil, err
	}
	if err := initWhitelist(cfg); err != nil {
		return nil, err
	}
	if err := initIPAllowlist(cfg); err != nil {
		return nil, err
	}
	if err := ensureModeFile(paths.ModeFile, cfg.EntryWorld); err != nil {
		return nil, err
	}
	for _, pinned := range []struct{ path, pin, label string }{
		{paths.WhitelistFile, cfg.WhitelistSHA256, "whitelist"},
		{paths.IPAllowlistFile, cfg.IPAllowlistSHA256, "ip_allowlist"},
		{paths.ModeFile, cfg.ModeSHA256, "mode"},
	} {
		if err := verifyPinnedFile(pinned.path, pinned.pin, pinned.label); err != nil {
			return nil, err
		}
	}
	info := &InitInfo{
		StateDir: paths.StateDir, CAFile: paths.TLS.CAFile, ServerCert: paths.TLS.ServerCert, ServerKey: paths.TLS.ServerKey,
		Fronts: fronts, Bridges: bridges, Nodes: nodes, RogueCert: paths.TLS.RogueCert, RogueKey: paths.TLS.RogueKey,
		TrustFile: paths.TrustFile, WhitelistFile: paths.WhitelistFile,
		IPAllowlistFile: paths.IPAllowlistFile, ModeFile: paths.ModeFile, SeedFile: paths.SeedFile, AuthorityDir: paths.AuthorityDir,
	}
	return info, nil
}

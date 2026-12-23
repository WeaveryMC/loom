package b1lab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/WeaveryMC/loom/internal/bentry"
	"github.com/WeaveryMC/loom/internal/praglobal"
	"github.com/WeaveryMC/loom/internal/w6entry"
)

type UnitInfo struct {
	UnitID           string   `json:"unit_id"`
	OwnerNode        string   `json:"owner_node"`
	OwnershipEpoch   uint64   `json:"ownership_epoch"`
	AuthorityVersion uint64   `json:"authority_version"`
	RouteVersion     uint64   `json:"route_version"`
	BackendServer    string   `json:"backend_server"`
	Players          []string `json:"players"`
}

type ReadyInfo struct {
	Status           string            `json:"status"`
	StateDir         string            `json:"state_dir"`
	ControlURL       string            `json:"control_url"`
	AuthorityURL     string            `json:"authority_url"`
	ControlEpoch     string            `json:"control_epoch"`
	EntryWorld       string            `json:"entry_world"`
	PRAWorld         string            `json:"pr_a_world"`
	MappingRevision  uint64            `json:"mapping_revision"`
	BackendsRevision uint64            `json:"backends_revision"`
	CAFile           string            `json:"ca_file"`
	ServerCert       string            `json:"server_cert"`
	ServerKey        string            `json:"server_key"`
	Fronts           []TLSIdentityInfo `json:"fronts"`
	Bridges          []TLSIdentityInfo `json:"bridges"`
	Nodes            []TLSIdentityInfo `json:"nodes"`
	RogueCert        string            `json:"rogue_cert,omitempty"`
	RogueKey         string            `json:"rogue_key,omitempty"`
	TrustFile        string            `json:"trust_file"`
	SigningFile      string            `json:"signing_file"`
	WhitelistFile    string            `json:"whitelist_file"`
	IPAllowlistFile  string            `json:"ip_allowlist_file"`
	ModeFile         string            `json:"mode_file"`
	AuditFile        string            `json:"audit_file"`
	ReadyFile        string            `json:"ready_file"`
	Units            []UnitInfo        `json:"units"`
}

type auditWriter struct {
	mu       sync.Mutex
	f        *os.File
	writeErr error
}

type auditRecord struct {
	TS    int64             `json:"ts_ms"`
	Event bentry.AuditEvent `json:"event"`
}

func openAudit(path string) (*auditWriter, error) {
	if path == "" {
		return &auditWriter{}, nil
	}
	if err := ensureDir0700(filepath.Dir(path)); err != nil {
		return nil, err
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
			return nil, fmt.Errorf("b1lab: audit file must be a regular 0600 non-symlink file: %s", path)
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &auditWriter{f: f}, nil
}

func (w *auditWriter) write(event bentry.AuditEvent) {
	if w == nil || w.f == nil {
		return
	}
	raw, err := json.Marshal(auditRecord{TS: time.Now().UTC().UnixMilli(), Event: event})
	if err != nil {
		w.mu.Lock()
		w.writeErr = errors.Join(w.writeErr, err)
		w.mu.Unlock()
		fmt.Fprintf(os.Stderr, "B1_LAB_AUDIT_ERROR marshal=%q\n", err.Error())
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.f.Write(append(raw, '\n')); err != nil {
		w.writeErr = errors.Join(w.writeErr, err)
		fmt.Fprintf(os.Stderr, "B1_LAB_AUDIT_ERROR write=%q\n", err.Error())
	}
}

func (w *auditWriter) Close() error {
	if w == nil || w.f == nil {
		if w != nil {
			return w.writeErr
		}
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	err := w.f.Close()
	w.f = nil
	return errors.Join(err, w.writeErr)
}

type Launcher struct {
	cfg       *Config
	control   *bentry.ControlServer
	authority *authorityRuntime
	store     *bentry.Store
	whitelist *bentry.Whitelist
	allowlist *bentry.IPAllowlist
	audit     *auditWriter
	ready     ReadyInfo
	closeOnce sync.Once
	closeErr  error
}

func describeTLS(cfg *Config) ([]TLSIdentityInfo, []TLSIdentityInfo, []TLSIdentityInfo, error) {
	build := func(list []TLSIdentityConfig) ([]TLSIdentityInfo, error) {
		out := make([]TLSIdentityInfo, 0, len(list))
		for _, id := range list {
			if id.ID == "" || id.CertFile == "" || id.KeyFile == "" {
				return nil, errors.New("b1lab: TLS identity requires id/cert/key")
			}
			if err := validateKeyPairCert(id.CertFile, id.KeyFile, "client "+id.ID); err != nil {
				return nil, fmt.Errorf("b1lab: TLS identity %s: %w", id.ID, err)
			}
			fp, err := certFingerprintFile(id.CertFile)
			if err != nil {
				return nil, fmt.Errorf("b1lab: cert for %s: %w", id.ID, err)
			}
			out = append(out, TLSIdentityInfo{ID: id.ID, CertFile: id.CertFile, KeyFile: id.KeyFile, Fingerprint: fp})
		}
		return out, nil
	}
	fronts, err := build(cfg.TLS.Fronts)
	if err != nil {
		return nil, nil, nil, err
	}
	bridges, err := build(cfg.TLS.Bridges)
	if err != nil {
		return nil, nil, nil, err
	}
	nodes, err := build(cfg.TLS.Nodes)
	if err != nil {
		return nil, nil, nil, err
	}
	return fronts, bridges, nodes, nil
}

func identityMaps(items []TLSIdentityInfo) map[string]string {
	out := make(map[string]string, len(items))
	for _, item := range items {
		out[item.Fingerprint] = item.ID
	}
	return out
}

func buildBackendMap(cfg *Config, observed []observedUnit) (*bentry.BackendMap, error) {
	entries := make([]bentry.BackendEntry, 0, len(observed))
	for _, obs := range observed {
		if err := validateBridgeEntry(obs.BackendServer); err != nil {
			return nil, fmt.Errorf("unit %s bridge entry: %w", obs.Unit.UnitID, err)
		}
		entries = append(entries, bentry.BackendEntry{
			OwnerNode: obs.Unit.Owner, UnitID: obs.Unit.UnitID,
			EntryWorld: cfg.EntryWorld, PRAWorld: cfg.PRAWorld,
			OwnershipEpoch: obs.Unit.OwnershipEpoch, AuthorityVersion: obs.Unit.AuthorityVersion,
			RouteVersion: obs.Route.RouteVersion, MappingRevision: cfg.MappingRevision,
			BackendServer: obs.BackendServer,
		})
	}
	return bentry.NewBackendMap(cfg.BackendsRevision, entries)
}

// Start initializes any missing lab material, starts the embedded real W8
// authority (W1/W2/W5), bootstraps/observes units, and starts the B1 mTLS
// ControlServer. It returns only after the control listener is accepting.
func Start(cfg *Config) (*Launcher, error) {
	if cfg == nil {
		return nil, errors.New("b1lab: nil config")
	}
	if _, err := Init(cfg); err != nil {
		return nil, err
	}
	paths, err := cfg.resolved()
	if err != nil {
		return nil, err
	}
	fronts, bridges, nodes, err := describeTLS(cfg)
	if err != nil {
		return nil, err
	}
	authority, err := startAuthority(cfg)
	if err != nil {
		return nil, err
	}
	cleanupAuthority := true
	defer func() {
		if cleanupAuthority {
			_ = authority.Close()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	_, err = authority.bootstrap(ctx, cfg)
	cancel()
	if err != nil {
		return nil, err
	}
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	observed, err := authority.observeUnits(ctx, cfg)
	cancel()
	if err != nil {
		return nil, err
	}
	nodeAllowlist := make(map[string]struct{}, len(nodes))
	for _, node := range nodes {
		nodeAllowlist[node.ID] = struct{}{}
	}
	for _, obs := range observed {
		if _, ok := nodeAllowlist[obs.Unit.Owner]; !ok {
			return nil, fmt.Errorf("b1lab: observed unit %s owner %q is not in the configured TLS node allowlist; refusing to serve", obs.Unit.UnitID, obs.Unit.Owner)
		}
	}
	backends, err := buildBackendMap(cfg, observed)
	if err != nil {
		return nil, fmt.Errorf("b1lab: backend map: %w", err)
	}
	routeTracker := newRouteBackendTracker(cfg, observed, backends)
	signing, err := initSigning(cfg)
	if err != nil {
		return nil, err
	}
	whitelist, err := bentry.LoadWhitelistFile(paths.WhitelistFile)
	if err != nil {
		return nil, fmt.Errorf("b1lab: whitelist: %w", err)
	}
	if whitelist.Mode() != bentry.IdentityOffline {
		return nil, errors.New("b1lab: whitelist must be offline identity_mode")
	}
	allowlist, err := bentry.LoadIPAllowlistFile(paths.IPAllowlistFile)
	if err != nil {
		return nil, fmt.Errorf("b1lab: IP allowlist: %w", err)
	}
	if allowlist.Scope() != bentry.IPScopeLab {
		return nil, errors.New("b1lab: IP allowlist must be lab scope")
	}
	if _, err := os.Stat(paths.ModeFile); err != nil {
		return nil, fmt.Errorf("b1lab: mode file: %w", err)
	}
	// Validate mode file now so an invalid initial mode fails startup closed.
	mode := modeSource{path: paths.ModeFile}
	if _, err := mode.Mode(cfg.EntryWorld); err != nil {
		return nil, fmt.Errorf("b1lab: mode authority: %w", err)
	}
	if _, err := mode.ReadMarker(cfg.EntryWorld); err != nil {
		return nil, fmt.Errorf("b1lab: mode marker: %w", err)
	}
	pra, err := praglobal.New(praglobal.Options{
		URL: cfg.PRA.URL, TokenFile: paths.TokenFile, ExpectedWorld: cfg.PRA.ExpectedWorld,
		ExpectedCommit: cfg.PRA.ExpectedCommit, ExpectedNode: cfg.PRA.ExpectedNode,
		Timeout: 500 * time.Millisecond, Now: time.Now,
	})
	if err != nil {
		return nil, fmt.Errorf("b1lab: PR A client: %w", err)
	}
	worldMap, err := bentry.NewWorldMap(cfg.MappingRevision, map[string]string{cfg.EntryWorld: cfg.PRAWorld})
	if err != nil {
		return nil, err
	}
	storePath := filepath.Join(paths.StateDir, "control.db")
	store, err := bentry.OpenStore(storePath)
	if err != nil {
		return nil, fmt.Errorf("b1lab: control store: %w", err)
	}
	cleanupStore := true
	defer func() {
		if cleanupStore {
			_ = store.Close()
		}
	}()
	audit, err := openAudit(paths.AuditFile)
	if err != nil {
		return nil, fmt.Errorf("b1lab: audit: %w", err)
	}
	cleanupAudit := true
	defer func() {
		if cleanupAudit {
			_ = audit.Close()
		}
	}()
	router := &w6entry.EntryRouter{
		Units: rpcUnits{a: authority}, Routes: rpcRoutes{a: authority, onRoute: routeTracker.update}, Sessions: rpcSessions{a: authority},
		Global: pra, Auth: nil,
		Modes: &w6entry.ModeGuard{Authority: mode, Marker: mode}, Now: time.Now,
	}
	opts := bentry.ServiceOptions{
		Fronts: identityMaps(fronts), Bridges: identityMaps(bridges), Nodes: identityMaps(nodes),
		Whitelist: whitelist, WorldMap: worldMap, Backends: backends, Router: router, PRA: pra,
		PRAExpectedWorld: cfg.PRA.ExpectedWorld, PRAExpectedCommit: cfg.PRA.ExpectedCommit, PRAExpectedNode: cfg.PRA.ExpectedNode,
		Store: store, Keys: &signing.Keys, Verifier: signing.Verifier,
		AllowedProtocols: cfg.AllowedProtocols,
		IdentityMode:     string(bentry.IdentityOffline),
		PeerIPAllowlist:  allowlist, PeerIPScope: bentry.IPScopeLab,
		Now: time.Now, Audit: audit.write,
	}
	if cfg.GrantTTLMS > 0 {
		opts.GrantTTL = time.Duration(cfg.GrantTTLMS) * time.Millisecond
	}
	if cfg.RouteTTLMS > 0 {
		opts.RouteTTL = time.Duration(cfg.RouteTTLMS) * time.Millisecond
	}
	if cfg.AdmissionTTLMS > 0 {
		opts.AdmissionTTL = time.Duration(cfg.AdmissionTTLMS) * time.Millisecond
	}
	service, err := bentry.NewService(opts)
	if err != nil {
		return nil, fmt.Errorf("b1lab: service: %w", err)
	}
	tlsConfig, err := bentry.LoadControlTLSConfig(cfg.TLS.ServerCert, cfg.TLS.ServerKey, cfg.TLS.CAFile)
	if err != nil {
		return nil, fmt.Errorf("b1lab: control TLS: %w", err)
	}
	control, err := bentry.NewControlServer(bentry.ControlServerOptions{
		Service: service, ListenAddr: cfg.Control.Listen, TLSConfig: tlsConfig,
		RatePerSec: cfg.RatePerSec, RateBurst: cfg.RateBurst,
	})
	if err != nil {
		return nil, fmt.Errorf("b1lab: control server: %w", err)
	}
	control.Start()
	unitInfos := make([]UnitInfo, 0, len(observed))
	for _, obs := range observed {
		unitInfos = append(unitInfos, UnitInfo{
			UnitID: obs.Unit.UnitID, OwnerNode: obs.Unit.Owner, OwnershipEpoch: obs.Unit.OwnershipEpoch,
			AuthorityVersion: obs.Unit.AuthorityVersion, RouteVersion: obs.Route.RouteVersion,
			BackendServer: obs.BackendServer, Players: append([]string(nil), obs.Unit.Players...),
		})
	}
	ready := ReadyInfo{
		Status: "ready", StateDir: paths.StateDir, ControlURL: "https://" + control.Addr(), AuthorityURL: authority.url,
		ControlEpoch: service.ControlEpoch(), EntryWorld: cfg.EntryWorld, PRAWorld: cfg.PRAWorld,
		MappingRevision: cfg.MappingRevision, BackendsRevision: cfg.BackendsRevision,
		CAFile: cfg.TLS.CAFile, ServerCert: cfg.TLS.ServerCert, ServerKey: cfg.TLS.ServerKey,
		Fronts: fronts, Bridges: bridges, Nodes: nodes, RogueCert: cfg.TLS.RogueCert, RogueKey: cfg.TLS.RogueKey,
		TrustFile: paths.TrustFile, SigningFile: paths.SigningFile, WhitelistFile: paths.WhitelistFile,
		IPAllowlistFile: paths.IPAllowlistFile, ModeFile: paths.ModeFile, AuditFile: paths.AuditFile, ReadyFile: paths.ReadyFile,
		Units: unitInfos,
	}
	raw, err := json.MarshalIndent(ready, "", "  ")
	if err != nil {
		_ = control.Close()
		return nil, err
	}
	if err := writeFileMode(paths.ReadyFile, raw, 0o600); err != nil {
		_ = control.Close()
		return nil, fmt.Errorf("b1lab: ready file: %w", err)
	}
	authority.startLeaseKeepalive(cfg)
	cleanupAuthority = false
	cleanupStore = false
	cleanupAudit = false
	return &Launcher{cfg: cfg, control: control, authority: authority, store: store, whitelist: whitelist, allowlist: allowlist, audit: audit, ready: ready}, nil
}

func (l *Launcher) ServeError() <-chan error {
	if l == nil || l.control == nil {
		return nil
	}
	return l.control.ServeError()
}

func (l *Launcher) Ready() ReadyInfo {
	if l == nil {
		return ReadyInfo{}
	}
	return l.ready
}

// ReloadAllowlists atomically reloads whitelist and lab IP allowlist files. A
// failed reload invalidates the corresponding snapshot (fail closed); it never
// falls back to an old allow-all list. BackendMap is static and requires a
// launcher rebuild/restart after ownership/route changes.
func (l *Launcher) ReloadAllowlists() error {
	if l == nil {
		return errors.New("b1lab: nil launcher")
	}
	paths := l.cfg.paths
	if paths == nil {
		return errors.New("b1lab: config paths unavailable")
	}
	var errs []error
	// Published fixture pins are checked before reload; a modified pinned fixture
	// is refused (the operator must restore it or restart; startup re-checks pins).
	if err := verifyPinnedFile(paths.WhitelistFile, l.cfg.WhitelistSHA256, "whitelist"); err != nil {
		errs = append(errs, fmt.Errorf("whitelist reload refused: %w", err))
	} else if err := l.whitelist.Reload(); err != nil {
		errs = append(errs, fmt.Errorf("whitelist reload: %w", err))
	}
	if err := verifyPinnedFile(paths.IPAllowlistFile, l.cfg.IPAllowlistSHA256, "ip_allowlist"); err != nil {
		errs = append(errs, fmt.Errorf("IP allowlist reload refused: %w", err))
	} else if err := l.allowlist.Reload(); err != nil {
		errs = append(errs, fmt.Errorf("IP allowlist reload: %w", err))
	}
	return errors.Join(errs...)
}

func (l *Launcher) Close() error {
	if l == nil {
		return nil
	}
	l.closeOnce.Do(func() {
		var errs []error
		if l.control != nil {
			if err := l.control.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if l.authority != nil {
			if err := l.authority.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if l.store != nil {
			if err := l.store.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if l.audit != nil {
			if err := l.audit.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if l.cfg != nil && l.cfg.paths != nil {
			_ = os.Remove(l.cfg.paths.ReadyFile)
		}
		l.closeErr = errors.Join(errs...)
	})
	return l.closeErr
}

// Ensure the file mode constants are referenced for docs/observability.
var _ = os.FileMode(0o600)

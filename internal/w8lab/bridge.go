package w8lab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/WeaveryMC/loom/internal/praglobal"
	"github.com/WeaveryMC/loom/internal/unitauthority"
)

type BridgeOptions struct {
	LabRoot, RunID, WorldID, Scenario string
	AuthorityBinary, NodeBinary       string
	PRAStatusFile                     string
	PRAStatusMode, PRAStatusURL       string
	PRATokenFile                      string
	PRAExpectedWorld                  string
	PRAExpectedCommit                 string
	PRAExpectedNode                   string
	LeaseTTL, LeaseRenew, LeaseMargin time.Duration
	HMaxStaleness                     time.Duration
	CrashModel, ProcessMode           string
	AuthoritySeed                     string
}

type globalState struct {
	Owner            string `json:"owner"`
	Epoch            uint64 `json:"epoch"`
	LeaseExpiresAtMs int64  `json:"lease_expires_at_ms"`
	SavedSeq         uint64 `json:"saved_seq"`
	LastSuccessMs    int64  `json:"last_success_ms"`
}

// Bridge is the persistent product-side lab controller. It starts and owns real
// authority/node OS child processes under the lab root and exposes only raw
// observations/snapshots through the acceptance JSON-lines protocol.
type Bridge struct {
	opts                           BridgeOptions
	runDir, authorityDir, nodesDir string
	mu                             sync.Mutex
	authority                      *managedProcess
	nodes                          map[string]*managedProcess
	bridgePID                      int
	events                         []map[string]any
	snapshots                      []map[string]any
	seq, snapSeq                   int64
	fixtures                       map[string]fixtureUnit
	players                        map[string]string
	entities                       map[string]string
	payloads                       map[string]map[string]any
	faults                         map[string]bool
	global                         globalState
	started                        bool
	replicaObserver                bool
	vpsStarted                     bool
	pluginSeen                     map[string]bool
	leaseExpiry                    map[string]int64
	praClient                      *praglobal.Client
}

type fixtureUnit struct {
	UnitID, Owner string
	Core, Halo    [][2]int
}

func scenarioRequiresRuntimePRA(scenario string) bool {
	switch strings.ToUpper(strings.TrimSpace(scenario)) {
	case "W8-S10", "W8-S11", "W8-S13":
		return true
	default:
		return false
	}
}

func NewBridge(opts BridgeOptions) (*Bridge, error) {
	if opts.LabRoot == "" || opts.RunID == "" {
		return nil, errors.New("lab root and run id required")
	}
	if strings.Contains(opts.LabRoot, "25565") || strings.Contains(opts.RunID, "25565") {
		return nil, errors.New("forbidden port in lab root/run id")
	}
	if opts.CrashModel == "" {
		opts.CrashModel = "os_process_sigkill"
	}
	if opts.ProcessMode == "" {
		opts.ProcessMode = "os_processes"
	}
	if opts.Scenario == "" {
		opts.Scenario = "w8-lab"
	}
	if opts.WorldID == "" {
		opts.WorldID = "w8-lab"
	}
	if opts.LeaseTTL <= 0 {
		opts.LeaseTTL = 30 * time.Second
	}
	if opts.HMaxStaleness <= 0 {
		opts.HMaxStaleness = 250 * time.Millisecond
	}
	if opts.AuthoritySeed == "" {
		opts.AuthoritySeed = "w8-lab-seed-v1"
	}
	if opts.AuthorityBinary == "" {
		opts.AuthorityBinary = "loom-w8-authority"
	}
	if opts.NodeBinary == "" {
		opts.NodeBinary = "loom-w8-node"
	}
	cleanLab, err := validateLabRoot(opts.LabRoot)
	if err != nil {
		return nil, err
	}
	if err := validateRunID(opts.RunID); err != nil {
		return nil, err
	}
	if err := validateWorldID(opts.WorldID); err != nil {
		return nil, err
	}
	authorityBin, err := validateBinary("authority", opts.AuthorityBinary)
	if err != nil {
		return nil, err
	}
	nodeBin, err := validateBinary("node", opts.NodeBinary)
	if err != nil {
		return nil, err
	}
	if opts.PRAStatusMode == "" {
		if opts.PRAStatusURL != "" {
			opts.PRAStatusMode = "http"
		} else {
			opts.PRAStatusMode = "file"
		}
	}
	if opts.PRAStatusMode != "file" && opts.PRAStatusMode != "http" {
		return nil, fmt.Errorf("unsupported PR A status mode %q (file|http)", opts.PRAStatusMode)
	}
	if scenarioRequiresRuntimePRA(opts.Scenario) && opts.PRAStatusMode != "http" {
		return nil, fmt.Errorf("scenario %q requires real PR A runtime http mode (status-file/self-attestation rejected)", opts.Scenario)
	}
	var statusFile string
	var praClient *praglobal.Client
	if opts.PRAStatusMode == "http" {
		if opts.PRAStatusFile != "" {
			return nil, errors.New("PR A status file cannot be combined with runtime http mode")
		}
		if opts.PRAStatusURL == "" || opts.PRATokenFile == "" || opts.PRAExpectedWorld == "" || opts.PRAExpectedCommit == "" {
			return nil, errors.New("PR A http mode requires --pr-a-status-url, --pr-a-token-file, --pr-a-expected-world and --pr-a-expected-commit")
		}
		var err error
		praClient, err = praglobal.New(praglobal.Options{URL: opts.PRAStatusURL, TokenFile: opts.PRATokenFile, ExpectedWorld: opts.PRAExpectedWorld, ExpectedCommit: opts.PRAExpectedCommit, ExpectedNode: opts.PRAExpectedNode, Timeout: 500 * time.Millisecond})
		if err != nil {
			return nil, err
		}
	} else {
		var err error
		statusFile, err = validatePRAStatusFile(opts.PRAStatusFile)
		if err != nil {
			return nil, err
		}
	}
	opts.LabRoot, opts.AuthorityBinary, opts.NodeBinary, opts.PRAStatusFile = cleanLab, authorityBin, nodeBin, statusFile
	runDir := filepath.Join(cleanLab, opts.RunID)
	if rel, err := filepath.Rel(cleanLab, runDir); err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return nil, errors.New("run id escapes lab root")
	}
	if resolved, err := filepath.EvalSymlinks(runDir); err == nil {
		if !underPrefix(resolved, cleanLab) {
			return nil, fmt.Errorf("run directory symlink escapes lab root: %s -> %s", runDir, resolved)
		}
	}
	if err := os.MkdirAll(filepath.Join(runDir, "authority"), 0o700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(runDir, "nodes"), 0o700); err != nil {
		return nil, err
	}
	b := &Bridge{opts: opts, runDir: runDir, authorityDir: filepath.Join(runDir, "authority"), nodesDir: filepath.Join(runDir, "nodes"), nodes: map[string]*managedProcess{}, bridgePID: os.Getpid(), fixtures: map[string]fixtureUnit{}, players: map[string]string{}, entities: map[string]string{}, payloads: map[string]map[string]any{}, faults: map[string]bool{}, pluginSeen: map[string]bool{}, leaseExpiry: map[string]int64{}, praClient: praClient}
	b.fixtures["U1"] = fixtureUnit{UnitID: "U1", Owner: "node-A", Core: [][2]int{{0, 0}}, Halo: halo(0, 0)}
	b.fixtures["U2"] = fixtureUnit{UnitID: "U2", Owner: "node-B", Core: [][2]int{{3, 0}}, Halo: halo(3, 0)}
	b.fixtures["U3"] = fixtureUnit{UnitID: "U3", Owner: "node-A", Core: [][2]int{{2, 0}}, Halo: halo(2, 0)}
	b.global = globalState{Owner: "node-A", Epoch: 1, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli(), SavedSeq: 0, LastSuccessMs: time.Now().UnixMilli()}
	meta := map[string]any{"run_id": opts.RunID, "world_id": opts.WorldID, "lab_world": opts.WorldID, "scenario": opts.Scenario, "lab_root": opts.LabRoot, "lease_ttl_ms": opts.LeaseTTL.Milliseconds(), "lease_renew_ms": opts.LeaseRenew.Milliseconds(), "lease_margin_ms": opts.LeaseMargin.Milliseconds(), "h_max_staleness_ms": opts.HMaxStaleness.Milliseconds(), "crash_model": opts.CrashModel, "process_mode": opts.ProcessMode, "thresholds_frozen": false, "product_conclusion": false}
	if data, err := jsonMarshalIndent(meta); err == nil {
		_ = os.WriteFile(filepath.Join(runDir, "run.json"), data, 0o600)
	}
	return b, nil
}

func halo(cx, cz int) [][2]int {
	out := [][2]int{}
	for x := cx - 1; x <= cx+1; x++ {
		for z := cz - 1; z <= cz+1; z++ {
			out = append(out, [2]int{x, z})
		}
	}
	return out
}

func (b *Bridge) nowMs() int64 { return time.Now().UnixMilli() }

func (b *Bridge) emit(actor, event string, fields map[string]any) {
	b.seq++
	e := map[string]any{"seq": b.seq, "ts_ms": b.nowMs(), "run_id": b.opts.RunID, "scenario": b.opts.Scenario, "actor": actor, "event": event}
	for k, v := range fields {
		// The bridge-wide event envelope fields are reserved and must never be
		// overwritten by per-unit/per-target raw data (e.g. a unit data seq).
		switch k {
		case "seq", "ts_ms", "run_id", "scenario", "actor", "event":
			continue
		}
		e[k] = v
	}
	b.events = append(b.events, e)
}

func (b *Bridge) addSnapshot(scope string, data map[string]any) map[string]any {
	b.snapSeq++
	s := map[string]any{"snapshot_id": fmt.Sprintf("%s-snap-%d", b.opts.RunID, b.snapSeq), "scope": scope, "ts_ms": b.nowMs(), "data": data}
	b.snapshots = append(b.snapshots, s)
	return s
}

func (b *Bridge) Handle(ctx context.Context, req BridgeRequest) BridgeResponse {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.events = nil
	b.snapshots = nil
	res, err := b.dispatch(ctx, req)
	resp := BridgeResponse{RequestID: req.RequestID, Events: b.events, Snapshots: b.snapshots, Result: res}
	if resp.Events == nil {
		resp.Events = []map[string]any{}
	}
	if resp.Snapshots == nil {
		resp.Snapshots = []map[string]any{}
	}
	if err != nil {
		s := err.Error()
		resp.Error = &s
	}
	return resp
}

func (b *Bridge) authCall(ctx context.Context, op string, params any, out any) error {
	if b.authority == nil || !b.authority.Alive() {
		return errors.New("authority process is not running")
	}
	if err := b.authority.client.Call(ctx, op, params, out); err != nil {
		return err
	}
	return nil
}

func (b *Bridge) nodeProcess(name string) (*managedProcess, error) {
	p := b.nodes[name]
	if p == nil || !p.Alive() {
		return nil, fmt.Errorf("node process %s is not running", name)
	}
	return p, nil
}

func (b *Bridge) nodeCall(ctx context.Context, name, op string, params any, out any) error {
	p, err := b.nodeProcess(name)
	if err != nil {
		return err
	}
	return p.client.Call(ctx, op, params, out)
}

func (b *Bridge) getUnit(ctx context.Context, unitID string) (unitauthority.Unit, error) {
	var u unitauthority.Unit
	err := b.authCall(ctx, "get_unit", map[string]any{"unit_id": unitID}, &u)
	return u, err
}

func (b *Bridge) authoritySnapshot(ctx context.Context) (map[string]any, error) {
	var data map[string]any
	err := b.authCall(ctx, "snapshot_authority", map[string]any{}, &data)
	return data, err
}

func (b *Bridge) emitAuthoritySnapshot(ctx context.Context) {
	if data, err := b.authoritySnapshot(ctx); err == nil {
		b.addSnapshot("authority", data)
	}
}

func (b *Bridge) startAuthority(ctx context.Context, restart bool) error {
	if b.authority != nil && b.authority.Alive() {
		if !restart {
			return nil
		}
		_ = b.authority.Kill()
	}
	addr := ""
	if b.authority != nil && b.authority.addr != "" {
		addr = b.authority.addr
	} else {
		var err error
		addr, err = reserveLoopbackAddr()
		if err != nil {
			return err
		}
	}
	po, err := b.spawnProcess("authority", "authority", b.opts.AuthorityBinary, addr, b.authorityDir,
		"--seed", b.opts.AuthoritySeed, "--world-id", b.opts.WorldID, "--lease-ttl-ms", fmt.Sprintf("%d", b.opts.LeaseTTL.Milliseconds()), "--safety-margin-ms", fmt.Sprintf("%d", b.opts.LeaseMargin.Milliseconds()))
	if err != nil {
		return err
	}
	b.authority = po
	if restart {
		b.emit("authority", "AUTHORITY_RESTART", map[string]any{"crash_model": b.opts.CrashModel})
	} else {
		b.emit("authority", "AUTHORITY_START", map[string]any{})
	}
	var st map[string]any
	if err := b.authority.client.Status(ctx, &st); err != nil {
		return err
	}
	b.emit("authority", "AUTHORITY_READY", map[string]any{})
	_ = b.writeProcessManifest()
	return nil
}

func (b *Bridge) startNode(ctx context.Context, name string, restart bool) error {
	if restart && b.nodes[name] != nil && b.nodes[name].Alive() {
		_ = b.nodes[name].Kill()
	}
	if b.nodes[name] == nil || !b.nodes[name].Alive() {
		addr, err := reserveLoopbackAddr()
		if err != nil {
			return err
		}
		dir := filepath.Join(b.nodesDir, name)
		po, err := b.spawnProcess("node", name, b.opts.NodeBinary, addr, dir, "--node-id", name, "--world", b.opts.WorldID, "--authority-url", b.authority.clientURL())
		if err != nil {
			return err
		}
		b.nodes[name] = po
	}
	if restart {
		b.emit(name, "NODE_RESTART", map[string]any{"crash_model": b.opts.CrashModel})
	} else {
		b.emit(name, "NODE_START", map[string]any{})
	}
	if restart {
		var rec map[string]any
		if err := b.nodes[name].client.Call(ctx, "recover_all", map[string]any{}, &rec); err == nil {
			if list, ok := rec["recovered"].([]any); ok {
				for _, item := range list {
					if m, ok := item.(map[string]any); ok {
						b.emit(name, "RESTART_RECOVERED", map[string]any{"unit_id": m["unit_id"], "epoch": m["epoch"], "committed_seq": m["committed_seq"], "committed_checksum": m["committed_checksum"]})
					}
				}
			}
		}
	}
	_ = b.writeProcessManifest()
	return nil
}

func (b *Bridge) killNode(ctx context.Context, name string, reason string) error {
	p := b.nodes[name]
	if p == nil || !p.Alive() {
		return fmt.Errorf("node %s is not running", name)
	}
	b.emit(name, "NODE_KILL", map[string]any{"crash_model": b.opts.CrashModel, "reason": reason, "pid": p.PID()})
	return p.Kill()
}

func (b *Bridge) killAuthority(ctx context.Context, reason string) error {
	if b.authority == nil || !b.authority.Alive() {
		return errors.New("authority is not running")
	}
	b.emit("authority", "AUTHORITY_KILL", map[string]any{"crash_model": b.opts.CrashModel, "reason": reason, "pid": b.authority.PID()})
	return b.authority.Kill()
}

func (b *Bridge) stopAll(ctx context.Context) error {
	for _, name := range []string{"node-A", "node-B"} {
		if p := b.nodes[name]; p != nil && p.Alive() {
			b.emit(name, "NODE_STOP", map[string]any{"pid": p.PID()})
			_ = p.Terminate()
		}
	}
	if b.authority != nil && b.authority.Alive() {
		_ = b.authority.Terminate()
	}
	_ = b.writeProcessManifest()
	return nil
}

func (b *Bridge) Close(ctx context.Context) error { return b.stopAll(ctx) }

// JSON-lines bridge loop for cmd/loom-w8-bridge.
func (b *Bridge) Serve(ctx context.Context, in *json.Decoder, out interface{ Write([]byte) (int, error) }) error {
	for {
		var req BridgeRequest
		if err := in.Decode(&req); err != nil {
			return err
		}
		resp := b.Handle(ctx, req)
		line, err := json.Marshal(resp)
		if err != nil {
			return err
		}
		if _, err := out.Write(append(line, '\n')); err != nil {
			return err
		}
		if req.Op == "shutdown" {
			return nil
		}
	}
}

func (p *managedProcess) clientURL() string {
	if p == nil {
		return ""
	}
	if p.client == nil {
		return ""
	}
	return p.client.base
}

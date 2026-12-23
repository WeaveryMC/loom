package w8lab

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

var testBins struct{ authority, node, bridge string }

func TestMain(m *testing.M) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	dir, err := os.MkdirTemp("", "w8lab-bins-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer os.RemoveAll(dir)
	for _, x := range []struct {
		name, pkg string
		out       *string
	}{
		{"loom-w8-authority", "./cmd/loom-w8-authority", &testBins.authority},
		{"loom-w8-node", "./cmd/loom-w8-node", &testBins.node},
		{"loom-w8-bridge", "./cmd/loom-w8-bridge", &testBins.bridge},
	} {
		out := filepath.Join(dir, x.name)
		cmd := exec.Command("go", "build", "-o", out, x.pkg)
		cmd.Dir = root
		if b, err := cmd.CombinedOutput(); err != nil {
			fmt.Fprintf(os.Stderr, "build %s: %v\n%s", x.name, err, b)
			os.Exit(1)
		}
		*x.out = out
	}
	os.Exit(m.Run())
}

type bridgeSession struct {
	t       *testing.T
	cmd     *exec.Cmd
	in      *bufio.Writer
	out     *bufio.Reader
	seq     int
	labRoot string
}

func startBridge(t *testing.T, ttl string) *bridgeSession {
	return startBridgeOptions(t, ttl, "w8-lab-overworld-r1", true)
}

func startBridgeOptions(t *testing.T, ttl, world string, withPRA bool) *bridgeSession {
	var status map[string]any
	if withPRA {
		status = map[string]any{"ready": true, "config_ok": true, "startup_state": "READY", "owner_node": "node-A", "owner_epoch": 1, "lease_term": 1, "pending": 0, "redirty": 0, "unconfirmed": 0, "lease_expires_at_ms": time.Now().Add(time.Hour).UnixMilli(), "last_success_ms": time.Now().UnixMilli(), "source": "t152-test-pr-a-status"}
	}
	return startBridgeWithStatus(t, ttl, world, status)
}

func startBridgeWithStatus(t *testing.T, ttl, world string, status map[string]any) *bridgeSession {
	t.Helper()
	lab := filepath.Join(t.TempDir(), "lab")
	if err := os.MkdirAll(lab, 0o700); err != nil {
		t.Fatal(err)
	}
	args := []string{"--lab-root", lab, "--run-id", "r1", "--world-id", world}
	if status != nil {
		statusBytes, _ := json.Marshal(status)
		statusPath := filepath.Join(lab, "pr-a-status.json")
		if err := os.WriteFile(statusPath, statusBytes, 0o600); err != nil {
			t.Fatal(err)
		}
		args = append(args, "--pr-a-status-file", statusPath)
	}
	args = append(args, "--lease-ttl-ms", ttl, "--lease-margin-ms", "0", "--h-max-staleness-ms", "5000", "--authority-bin", testBins.authority, "--node-bin", testBins.node)
	cmd := exec.Command(testBins.bridge, args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	s := &bridgeSession{t: t, cmd: cmd, in: bufio.NewWriter(stdin), out: bufio.NewReader(stdout), labRoot: lab}
	t.Cleanup(func() {
		if cmd.Process != nil && cmd.ProcessState == nil {
			_ = s.callSoft("shutdown", map[string]any{})
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
	})
	return s
}

func (s *bridgeSession) callSoft(op string, params map[string]any) BridgeResponse {
	s.seq++
	req := map[string]any{"session_id": "w8-test", "request_id": fmt.Sprintf("req-%d", s.seq), "op": op, "params": params}
	line, _ := json.Marshal(req)
	_, _ = s.in.Write(append(line, '\n'))
	_ = s.in.Flush()
	respLine, err := s.out.ReadString('\n')
	if err != nil {
		return BridgeResponse{Error: ErrorString(err)}
	}
	var resp BridgeResponse
	_ = json.Unmarshal([]byte(respLine), &resp)
	return resp
}

func (s *bridgeSession) call(op string, params map[string]any) BridgeResponse {
	s.t.Helper()
	resp := s.callSoft(op, params)
	if resp.Error != nil {
		s.t.Fatalf("%s: %s", op, *resp.Error)
	}
	if resp.RequestID == "" {
		s.t.Fatalf("%s: missing request_id", op)
	}
	return resp
}

func eventNames(resp BridgeResponse) []string {
	out := []string{}
	for _, e := range resp.Events {
		if n, ok := e["event"].(string); ok {
			out = append(out, n)
		}
	}
	return out
}
func hasEvent(resp BridgeResponse, name string) bool {
	for _, n := range eventNames(resp) {
		if n == name {
			return true
		}
	}
	return false
}

func lastSnapshot(resp BridgeResponse, scope string) map[string]any {
	for i := len(resp.Snapshots) - 1; i >= 0; i-- {
		if s, _ := resp.Snapshots[i]["scope"].(string); s == scope {
			if d, ok := resp.Snapshots[i]["data"].(map[string]any); ok {
				return d
			}
		}
	}
	return nil
}

func pidAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil
}

func TestBridgeRealOSProcessesClusterTransferAndCleanup(t *testing.T) {
	s := startBridge(t, "30000")
	s.call("start_authority", nil)
	man := readManifest(t, s.labRoot)
	if len(man["processes"].([]any)) < 2 {
		t.Fatalf("authority manifest missing process: %v", man)
	}
	s.call("start_node", map[string]any{"node": "node-A"})
	s.call("start_node", map[string]any{"node": "node-B"})
	for _, u := range []struct{ id, owner string }{{"U1", "node-A"}, {"U2", "node-B"}} {
		resp := s.call("create_unit", map[string]any{"unit_id": u.id, "owner": u.owner})
		if !hasEvent(resp, "UNIT_CREATED") || !hasEvent(resp, "UNIT_OWNER") || !hasEvent(resp, "LEASE_GRANT") {
			t.Fatalf("create %s events=%v", u.id, eventNames(resp))
		}
		if !hasForbiddenFree(resp) {
			t.Fatalf("forbidden field in create response")
		}
	}
	if r := s.call("tick", map[string]any{"unit": "U1", "ticks": 2}); !hasEvent(r, "TICK_ACCEPTED") {
		t.Fatalf("tick U1: %v", eventNames(r))
	}
	if r := s.call("tick", map[string]any{"unit": "U2", "ticks": 2}); !hasEvent(r, "TICK_ACCEPTED") {
		t.Fatalf("tick U2")
	}
	if r := s.call("player_join", map[string]any{"player": "P1", "unit": "U1"}); !hasEvent(r, "SESSION") {
		t.Fatalf("join P1: %v", eventNames(r))
	}
	if r := s.call("entity_spawn", map[string]any{"entity": "E1", "unit": "U1"}); !hasEvent(r, "ENTITY") {
		t.Fatalf("spawn E1")
	}
	if r := s.call("write", map[string]any{"unit": "U1", "player": "P1"}); !hasEvent(r, "WRITE_ACCEPTED") {
		t.Fatalf("write U1: %v", eventNames(r))
	}
	if r := s.call("write", map[string]any{"unit": "U2", "player": "P1"}); !hasEvent(r, "WRITE_REJECTED") {
		t.Fatalf("cross-unit write should reject: %v", eventNames(r))
	}
	if r := s.call("begin_transfer", map[string]any{"transfer_id": "T1", "unit": "U1", "source": "node-A", "target": "node-B"}); !hasEvent(r, "TRANSFER_PREPARED") {
		t.Fatalf("begin transfer: %v", eventNames(r))
	}
	if r := s.call("join_transfer", map[string]any{"transfer_id": "T1", "unit": "U1", "target": "node-B"}); !hasEvent(r, "TRANSFER_JOINED") {
		t.Fatalf("join transfer: %v", eventNames(r))
	}
	if r := s.call("activate_transfer", map[string]any{"transfer_id": "T1", "unit": "U1", "target": "node-B"}); !hasEvent(r, "TRANSFER_ACTIVATED") || lastSnapshot(r, "authority") == nil {
		t.Fatalf("activate transfer: %v", eventNames(r))
	}
	if r := s.call("complete_transfer", map[string]any{"transfer_id": "T1", "unit": "U1", "target": "node-B"}); !hasEvent(r, "TRANSFER_COMPLETED") {
		t.Fatalf("complete transfer: %v", eventNames(r))
	}
	if r := s.call("tick", map[string]any{"unit": "U1", "ticks": 1}); !hasEvent(r, "TICK_ACCEPTED") {
		t.Fatalf("target tick after transfer: %v", eventNames(r))
	}
	auth := lastSnapshot(s.call("snapshot", map[string]any{"scope": "authority"}), "authority")
	units := auth["units"].(map[string]any)
	u1 := units["U1"].(map[string]any)
	if u1["owner"] != "node-B" || int(u1["epoch"].(float64)) != 2 {
		t.Fatalf("final authority U1=%v", u1)
	}
	// Overlap negative U3 rejected without accepted UNIT_CREATED.
	r := s.call("create_unit", map[string]any{"unit_id": "U3", "owner": "node-A"})
	if !hasEvent(r, "CREATE_REJECTED") || hasEvent(r, "UNIT_CREATED") {
		t.Fatalf("overlap U3: %v", eventNames(r))
	}
	pidA, pidB := man["processes"].([]any), 0
	_ = pidB
	_ = pidA
	// Real OS kill/restart: authority and a node.
	man = readManifest(t, s.labRoot)
	authPID := processPID(t, man, "authority")
	nodePID := processPID(t, man, "node-A")
	if !pidAlive(authPID) || !pidAlive(nodePID) {
		t.Fatalf("processes not alive auth=%d node=%d", authPID, nodePID)
	}
	s.call("kill_authority", nil)
	s.call("restart_authority", nil)
	man = readManifest(t, s.labRoot)
	newAuth := processPID(t, man, "authority")
	if newAuth == authPID || !pidAlive(newAuth) {
		t.Fatalf("authority not restarted old=%d new=%d", authPID, newAuth)
	}
	if d := lastSnapshot(s.call("snapshot", map[string]any{"scope": "authority"}), "authority"); d == nil {
		t.Fatalf("authority snapshot after restart missing")
	}
	s.call("kill_node", map[string]any{"node": "node-A"})
	s.call("restart_node", map[string]any{"node": "node-A"})
	man = readManifest(t, s.labRoot)
	newNode := processPID(t, man, "node-A")
	if newNode == nodePID || !pidAlive(newNode) {
		t.Fatalf("node not restarted old=%d new=%d", nodePID, newNode)
	}
	if !s.call("node_status", map[string]any{"node": "node-A"}).ErrorIsNil() {
		t.Fatalf("node status after restart failed")
	}
	s.call("stop_all", nil)
	s.call("shutdown", nil)
	_, _ = s.cmd.Process.Wait()
	s.cmd.ProcessState = &os.ProcessState{}
	t.Cleanup(func() { s.cmd.ProcessState = nil })
	man = readManifest(t, s.labRoot)
	for _, p := range man["processes"].([]any) {
		m := p.(map[string]any)
		if m["kind"] == "authority" || m["kind"] == "node" {
			if alive, _ := m["alive"].(bool); alive {
				t.Fatalf("lab process still alive after stop_all: %v", m)
			}
		}
	}
}

func (r BridgeResponse) ErrorIsNil() bool { return r.Error == nil }

func readManifest(t *testing.T, labRoot string) map[string]any {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(labRoot, "r1", "processes.json"))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func processPID(t *testing.T, man map[string]any, name string) int {
	t.Helper()
	for _, p := range man["processes"].([]any) {
		m := p.(map[string]any)
		if m["name"] == name {
			return int(m["pid"].(float64))
		}
	}
	t.Fatalf("process %s not found in manifest", name)
	return 0
}

func hasForbiddenFree(resp BridgeResponse) bool {
	data, _ := json.Marshal(resp)
	for _, k := range []string{"\"pass\"", "\"verdict\"", "\"expected\"", "\"assertion\"", "\"lease_expired\"", "\"catchup_ok\"", "\"boundary_ok\"", "\"executed\"", "\"leader\"", "\"baseline_expired\""} {
		if strings.Contains(string(data), k) {
			return false
		}
	}
	return true
}

func TestBridgeW6EntryModeAndGlobalEvidence(t *testing.T) {
	s := startBridge(t, "30000")
	s.call("start_authority", nil)
	s.call("start_node", map[string]any{"node": "node-A"})
	s.call("start_node", map[string]any{"node": "node-B"})
	s.call("create_unit", map[string]any{"unit_id": "U1", "owner": "node-A"})
	s.call("create_unit", map[string]any{"unit_id": "U2", "owner": "node-B"})
	if r := s.call("global_save", nil); !hasEvent(r, "GLOBAL_SAVE") || lastSnapshot(r, "global") == nil {
		t.Fatalf("global_save: %v", eventNames(r))
	}
	if g := lastSnapshot(s.call("snapshot", map[string]any{"scope": "global"}), "global"); g == nil || g["last_success_ms"] == nil {
		t.Fatalf("global snapshot fields: %v", g)
	}
	s.call("player_join", map[string]any{"player": "P1", "unit": "U1"})
	if r := s.call("entry_join", map[string]any{"player": "P1", "world": "w8-lab-overworld-r1"}); !hasEvent(r, "ROUTE") || !hasEvent(r, "SESSION") || lastSnapshot(r, "route") == nil {
		t.Fatalf("entry_join route evidence: %v", eventNames(r))
	}
	if r := s.call("entry_reconnect", map[string]any{"player": "P1"}); !hasEvent(r, "ROUTE") {
		t.Fatalf("entry_reconnect: %v", eventNames(r))
	}
	s.call("fault", map[string]any{"name": "W8-F12", "params": map[string]any{"kind": "legacy_grpc_mode_mismatch"}})
	r := s.call("legacy_grpc_probe", nil)
	if !hasEvent(r, "LEGACY_GRPC_REJECT") {
		t.Fatalf("legacy probe: %v", eventNames(r))
	}
	for _, e := range r.Events {
		if e["event"] == "LEGACY_GRPC_REJECT" && e["authority_version_before"] != e["authority_version_after"] {
			t.Fatalf("legacy reject changed authority: %v", e)
		}
	}
	r = s.call("mode_probe", nil)
	if !hasEvent(r, "MODE_REJECT") {
		t.Fatalf("mode probe: %v", eventNames(r))
	}
	for _, e := range r.Events {
		if e["event"] == "MODE_REJECT" && e["authority_version_before"] != e["authority_version_after"] {
			t.Fatalf("mode reject changed authority: %v", e)
		}
	}
	m := lastSnapshot(s.call("snapshot", map[string]any{"scope": "mode"}), "mode")
	for _, k := range []string{"world_id", "configured_mode", "authority_mode", "marker_mode"} {
		if m[k] == nil {
			t.Fatalf("mode snapshot missing %s: %v", k, m)
		}
	}
	s.call("shutdown", nil)
	_, _ = s.cmd.Process.Wait()
	s.cmd.ProcessState = &os.ProcessState{}
	t.Cleanup(func() { s.cmd.ProcessState = nil })
}

func TestBridgeHBaselineReplicaPluginAndOverlapFault(t *testing.T) {
	s := startBridge(t, "30000")
	s.call("start_authority", nil)
	s.call("start_node", map[string]any{"node": "node-A"})
	s.call("start_node", map[string]any{"node": "node-B"})
	s.call("create_unit", map[string]any{"unit_id": "U1", "owner": "node-A"})
	s.call("create_unit", map[string]any{"unit_id": "U2", "owner": "node-B"})
	s.call("tick", map[string]any{"unit": "U1", "ticks": 2})
	if r := s.call("h_read", map[string]any{"unit": "U1", "region": []int{-1, -1}}); !hasEvent(r, "H_READ") {
		t.Fatalf("h_read: %v", eventNames(r))
	}
	if r := s.call("write", map[string]any{"unit": "U1", "actor": "node-A", "scope": "H", "region": []int{-1, -1}}); !hasEvent(r, "H_WRITE_REJECTED") {
		t.Fatalf("H write should reject: %v", eventNames(r))
	}
	if r := s.call("fault", map[string]any{"name": "W8-F09", "params": map[string]any{"kind": "h_baseline_expired"}}); !hasEvent(r, "FAULT_INJECTED") {
		t.Fatalf("h fault")
	}
	if r := s.call("h_read", map[string]any{"unit": "U1", "region": []int{-1, -1}}); !hasEvent(r, "H_READ_REJECTED") {
		t.Fatalf("expired h_read: %v", eventNames(r))
	}
	if r := s.call("fault", map[string]any{"name": "W8-F10", "params": map[string]any{"unit_id": "U3", "core_regions": [][]int{{2, 0}}}}); !hasEvent(r, "CREATE_REJECTED") {
		t.Fatalf("F10 overlap: %v", eventNames(r))
	}
	if r := s.call("replica_read", map[string]any{"unit": "U1"}); !hasEvent(r, "REPLICA_READ") {
		t.Fatalf("replica_read: %v", eventNames(r))
	}
	s.call("fault", map[string]any{"name": "W8-F05", "params": map[string]any{"kind": "replica_gap_or_checksum"}})
	if r := s.call("replica_read", map[string]any{"unit": "U1"}); !hasEvent(r, "REPLICA_REJECT") {
		t.Fatalf("replica reject: %v", eventNames(r))
	}
	s.call("start_plugin_host", map[string]any{"node": "node-A"})
	s.call("plugin_register", map[string]any{"plugin": "testplugin", "node": "node-A"})
	s.call("plugin_leader", map[string]any{"plugin": "testplugin", "node": "node-A"})
	if r := s.call("plugin_deliver", map[string]any{"plugin": "testplugin", "delivery_id": "d1", "unit": "U1", "node": "node-A", "owner": "node-A"}); !hasEvent(r, "PLUGIN_DELIVERY") || !hasEvent(r, "PLUGIN_EFFECT") {
		t.Fatalf("plugin deliver: %v", eventNames(r))
	}
	if r := s.call("plugin_deliver", map[string]any{"plugin": "testplugin", "delivery_id": "d1", "unit": "U1", "node": "node-A", "owner": "node-A"}); hasEvent(r, "PLUGIN_EFFECT") {
		t.Fatalf("duplicate delivery executed effect: %v", eventNames(r))
	}
	if r := s.call("plugin_deliver", map[string]any{"plugin": "testplugin", "delivery_id": "d2", "unit": "U2", "node": "node-A", "owner": "node-A"}); !hasEvent(r, "PLUGIN_REJECTED") {
		t.Fatalf("cross-owner plugin should reject: %v", eventNames(r))
	}
	if p := lastSnapshot(s.call("snapshot", map[string]any{"scope": "plugin"}), "plugin"); p == nil || p["leader_node"] != "node-A" {
		t.Fatalf("plugin snapshot: %v", p)
	}
	s.call("shutdown", nil)
	_, _ = s.cmd.Process.Wait()
	s.cmd.ProcessState = &os.ProcessState{}
	t.Cleanup(func() { s.cmd.ProcessState = nil })
}

func readLines(path string) []string {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	var out []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		out = append(out, sc.Text())
	}
	return out
}

var _ = readLines
var _ = time.Second

func TestBridgeLeaseExpiryForceAndBoundaryFailClosed(t *testing.T) {
	s := startBridge(t, "700")
	s.call("start_authority", nil)
	s.call("start_node", map[string]any{"node": "node-A"})
	s.call("start_node", map[string]any{"node": "node-B"})
	s.call("create_unit", map[string]any{"unit_id": "U1", "owner": "node-A"})
	s.call("create_unit", map[string]any{"unit_id": "U2", "owner": "node-B"})
	s.call("player_join", map[string]any{"player": "P1", "unit": "U1"})
	s.call("entity_spawn", map[string]any{"entity": "E1", "unit": "U1"})
	s.call("tick", map[string]any{"unit": "U1", "ticks": 2})
	if r := s.call("turn_follower", map[string]any{"unit": "U1", "node": "node-B"}); !hasEvent(r, "FAULT_INJECTED") && lastSnapshot(r, "follower") == nil {
		t.Fatalf("turn_follower snapshot missing: %v", eventNames(r))
	}
	if r := s.call("fault", map[string]any{"name": "W8-F01", "params": map[string]any{"node": "node-A", "signal": "SIGKILL"}}); !hasEvent(r, "NODE_KILL") {
		t.Fatalf("kill A: %v", eventNames(r))
	}
	if r := s.call("wait_lease_expiry", map[string]any{"unit": "U1"}); !hasEvent(r, "LEASE_EXPIRE") {
		t.Fatalf("lease expiry: %v", eventNames(r))
	}
	if r := s.call("force_takeover", map[string]any{"unit": "U1", "target": "node-B"}); !hasEvent(r, "FORCE_ATTEMPT") || !hasEvent(r, "FORCE_COMMITTED") {
		t.Fatalf("force: %v", eventNames(r))
	}
	if r := s.call("tick", map[string]any{"unit": "U1", "ticks": 1}); !hasEvent(r, "TICK_ACCEPTED") {
		t.Fatalf("tick U1 after force: %v", eventNames(r))
	}
	auth := lastSnapshot(s.call("snapshot", map[string]any{"scope": "authority"}), "authority")
	u1 := auth["units"].(map[string]any)["U1"].(map[string]any)
	if u1["owner"] != "node-B" || int(u1["epoch"].(float64)) != 2 {
		t.Fatalf("force authority U1=%v", u1)
	}
	s.call("shutdown", nil)
	_, _ = s.cmd.Process.Wait()
	s.cmd.ProcessState = &os.ProcessState{}
	t.Cleanup(func() { s.cmd.ProcessState = nil })

	// Required boundary insufficient: no turn_follower/sealed boundary, force must reject.
	s2 := startBridge(t, "600")
	s2.call("start_authority", nil)
	s2.call("start_node", map[string]any{"node": "node-A"})
	s2.call("start_node", map[string]any{"node": "node-B"})
	s2.call("create_unit", map[string]any{"unit_id": "U1", "owner": "node-A"})
	s2.call("create_unit", map[string]any{"unit_id": "U2", "owner": "node-B"})
	s2.call("tick", map[string]any{"unit": "U1", "ticks": 2})
	s2.call("fault", map[string]any{"name": "W8-F04", "params": map[string]any{"kind": "pause_target_catchup"}})
	s2.call("fault", map[string]any{"name": "W8-F06", "params": map[string]any{"kind": "required_boundary_not_met"}})
	s2.call("fault", map[string]any{"name": "W8-F01", "params": map[string]any{"node": "node-A", "signal": "SIGKILL"}})
	s2.call("wait_lease_expiry", map[string]any{"unit": "U1"})
	if r := s2.call("force_takeover", map[string]any{"unit": "U1", "target": "node-B"}); !hasEvent(r, "FORCE_REJECTED") || hasEvent(r, "FORCE_COMMITTED") {
		t.Fatalf("insufficient boundary force: %v", eventNames(r))
	}
	auth2 := lastSnapshot(s2.call("snapshot", map[string]any{"scope": "authority"}), "authority")
	u12 := auth2["units"].(map[string]any)["U1"].(map[string]any)
	if u12["owner"] != "node-A" || int(u12["epoch"].(float64)) != 1 {
		t.Fatalf("force rejection mutated U1: %v", u12)
	}
	s2.call("shutdown", nil)
	_, _ = s2.cmd.Process.Wait()
	s2.cmd.ProcessState = &os.ProcessState{}
	t.Cleanup(func() { s2.cmd.ProcessState = nil })
}

func TestBridgeSessionEntitySnapshotFields(t *testing.T) {
	s := startBridge(t, "30000")
	s.call("start_authority", nil)
	s.call("start_node", map[string]any{"node": "node-A"})
	s.call("start_node", map[string]any{"node": "node-B"})
	s.call("create_unit", map[string]any{"unit_id": "U1", "owner": "node-A"})
	join := s.call("player_join", map[string]any{"player": "P1", "unit": "U1"})
	var sess map[string]any
	for _, snap := range join.Snapshots {
		if snap["scope"] == "session" {
			sess, _ = snap["data"].(map[string]any)
		}
	}
	if sess == nil {
		t.Fatalf("player_join did not emit session snapshot: %v", join.Snapshots)
	}
	if sess["player"] != "P1" || sess["unit_id"] != "U1" || sess["owner"] != "node-A" || int(sess["epoch"].(float64)) != 1 || sess["state"] != "ACTIVE" {
		t.Fatalf("session snapshot fields: %v", sess)
	}
	if _, ok := sess["checksum"]; !ok {
		t.Fatalf("session snapshot missing checksum field: %v", sess)
	}
	if r := s.call("snapshot", map[string]any{"scope": "session"}); len(r.Snapshots) == 0 || lastSnapshot(r, "session") == nil {
		t.Fatalf("snapshot session empty: %v", r.Snapshots)
	}
	// Bind twice: W1 fence version must advance to 2 (not fallback 1).
	s.call("entity_spawn", map[string]any{"entity": "E1", "unit": "U1"})
	es := s.call("entity_spawn", map[string]any{"entity": "E1", "unit": "U1"})
	var ent map[string]any
	for _, snap := range es.Snapshots {
		if snap["scope"] == "entity" {
			ent, _ = snap["data"].(map[string]any)
		}
	}
	if ent == nil || int(ent["fence"].(float64)) != 2 {
		t.Fatalf("entity snapshot fence: %v", ent)
	}
	got := s.call("get_entity", map[string]any{"unit_id": "U1", "entity": "E1"})
	gm, _ := got.Result.(map[string]any)
	if gm == nil || gm["version"] != float64(2) {
		t.Fatalf("get_entity version: %v", got.Result)
	}
	s.call("shutdown", nil)
	_, _ = s.cmd.Process.Wait()
	s.cmd.ProcessState = &os.ProcessState{}
	t.Cleanup(func() { s.cmd.ProcessState = nil })
}

func TestBridgeWorldIDIsolationAndWrongWorld(t *testing.T) {
	s := startBridgeOptions(t, "30000", "w8-lab-overworld-custom", true)
	s.call("start_authority", nil)
	s.call("start_node", map[string]any{"node": "node-A"})
	s.call("start_node", map[string]any{"node": "node-B"})
	s.call("create_unit", map[string]any{"unit_id": "U1", "owner": "node-A"})
	s.call("create_unit", map[string]any{"unit_id": "U2", "owner": "node-B"})
	u := s.call("get_unit", map[string]any{"unit_id": "U1"})
	um, _ := u.Result.(map[string]any)
	if um == nil || um["world"] != "w8-lab-overworld-custom" {
		t.Fatalf("unit world not propagated: %v", u.Result)
	}
	s.call("global_save", nil)
	s.call("player_join", map[string]any{"player": "P1", "unit": "U1"})
	mode := lastSnapshot(s.call("snapshot", map[string]any{"scope": "mode"}), "mode")
	if mode == nil || mode["world_id"] != "w8-lab-overworld-custom" {
		t.Fatalf("mode world: %v", mode)
	}
	wrong := s.call("entry_join", map[string]any{"player": "P1", "world": "wrong-world"})
	if !hasEvent(wrong, "ROUTE_REJECT") || !hasEvent(wrong, "MODE_REJECT") || hasEvent(wrong, "ROUTE") || hasEvent(wrong, "SESSION") {
		t.Fatalf("wrong-world entry not rejected: %v", eventNames(wrong))
	}
	for _, e := range wrong.Events {
		if e["event"] == "MODE_REJECT" && e["authority_version_before"] != e["authority_version_after"] {
			t.Fatalf("wrong-world reject wrote authority: %v", e)
		}
	}
	ok := s.call("entry_join", map[string]any{"player": "P1", "world": "w8-lab-overworld-custom"})
	if !hasEvent(ok, "ROUTE") || !hasEvent(ok, "SESSION") {
		t.Fatalf("correct-world entry failed: %v", eventNames(ok))
	}
	s.call("shutdown", nil)
	_, _ = s.cmd.Process.Wait()
	s.cmd.ProcessState = &os.ProcessState{}
	t.Cleanup(func() { s.cmd.ProcessState = nil })
}

func TestBridgeFaultsF08F11F13FailClosed(t *testing.T) {
	s := startBridge(t, "30000")
	s.call("start_authority", nil)
	s.call("start_node", map[string]any{"node": "node-A"})
	s.call("start_node", map[string]any{"node": "node-B"})
	s.call("create_unit", map[string]any{"unit_id": "U1", "owner": "node-A"})
	s.call("create_unit", map[string]any{"unit_id": "U2", "owner": "node-B"})
	s.call("tick", map[string]any{"unit": "U1", "ticks": 2})
	route := lastSnapshot(s.call("snapshot", map[string]any{"scope": "route"}), "route")
	if route == nil {
		t.Fatalf("route snapshot missing")
	}
	// Route snapshot is per-unit; find U1 via raw snapshots.
	r := s.call("snapshot", map[string]any{"scope": "route"})
	readyBefore := false
	for _, snap := range r.Snapshots {
		if d, ok := snap["data"].(map[string]any); ok && d["unit_id"] == "U1" && d["ready"] == true {
			readyBefore = true
		}
	}
	if !readyBefore {
		t.Fatalf("U1 route not ready before F08: %v", r.Snapshots)
	}
	if f := s.call("fault", map[string]any{"name": "W8-F08", "params": map[string]any{"kind": "stale_cache_route"}}); !hasEvent(f, "FAULT_INJECTED") {
		t.Fatalf("F08: %v", eventNames(f))
	}
	r = s.call("snapshot", map[string]any{"scope": "route"})
	readyAfter := false
	for _, snap := range r.Snapshots {
		if d, ok := snap["data"].(map[string]any); ok && d["unit_id"] == "U1" && d["ready"] == true {
			readyAfter = true
		}
	}
	if readyAfter {
		t.Fatalf("F08 route still ready after stale cache injection: %v", r.Snapshots)
	}
	// F11: W3 WAL/write failure rejects save/write without advancing seq.
	before := s.call("wal_scan", map[string]any{"unit": "U1", "node": "node-A"})
	bm, _ := before.Result.(map[string]any)
	seqBefore := bm["committed_seq"]
	f11 := s.call("fault", map[string]any{"name": "W8-F11", "params": map[string]any{"kind": "wal_tail_or_write_failure", "node": "node-A"}})
	if !hasEvent(f11, "FAULT_INJECTED") {
		t.Fatalf("F11")
	}
	save := s.call("save", map[string]any{"unit": "U1"})
	if !hasEvent(save, "SAVE_COMMIT") || !hasEvent(save, "WAL_TAIL_DROPPED") {
		t.Fatalf("F11 save should fail closed: %v", eventNames(save))
	}
	for _, e := range save.Events {
		if e["event"] == "SAVE_COMMIT" && e["accepted"] == true {
			t.Fatalf("F11 save accepted: %v", e)
		}
	}
	w := s.call("write", map[string]any{"unit": "U1"})
	if !hasEvent(w, "WRITE_REJECTED") {
		t.Fatalf("F11 write should reject: %v", eventNames(w))
	}
	after := s.call("wal_scan", map[string]any{"unit": "U1", "node": "node-A"})
	am, _ := after.Result.(map[string]any)
	if am["committed_seq"] != seqBefore {
		t.Fatalf("F11 changed committed seq %v -> %v", seqBefore, am["committed_seq"])
	}
	// F13: W7 duplicate/old-epoch injection.
	s.call("start_plugin_host", map[string]any{"node": "node-A"})
	s.call("plugin_register", map[string]any{"plugin": "testplugin", "node": "node-A"})
	s.call("plugin_leader", map[string]any{"plugin": "testplugin", "node": "node-A"})
	first := s.call("plugin_deliver", map[string]any{"plugin": "testplugin", "delivery_id": "d1", "unit": "U1", "node": "node-A", "owner": "node-A"})
	if !hasEvent(first, "PLUGIN_EFFECT") {
		t.Fatalf("first plugin delivery: %v", eventNames(first))
	}
	f13 := s.call("fault", map[string]any{"name": "W8-F13", "params": map[string]any{"kind": "plugin_duplicate_old_epoch", "node": "node-A"}})
	if !hasEvent(f13, "PLUGIN_DUPLICATE") || !hasEvent(f13, "PLUGIN_REJECTED") {
		t.Fatalf("F13 duplicate/old epoch evidence: %v", eventNames(f13))
	}
	if hasEvent(f13, "PLUGIN_EFFECT") {
		t.Fatalf("F13 duplicate executed effect: %v", eventNames(f13))
	}
	s.call("shutdown", nil)
	_, _ = s.cmd.Process.Wait()
	s.cmd.ProcessState = &os.ProcessState{}
	t.Cleanup(func() { s.cmd.ProcessState = nil })
}

func TestBridgeRejectsUnsafeLabPaths(t *testing.T) {
	base := BridgeOptions{RunID: "r1", AuthorityBinary: testBins.authority, NodeBinary: testBins.node}
	cases := []BridgeOptions{}
	for _, root := range []string{"/", "/home", "/home/wuyi", "/home/wuyi/nas-chishi/x", "/home/wuyi/b1-w8-evidence-x"} {
		o := base
		o.LabRoot = root
		cases = append(cases, o)
	}
	for _, id := range []string{"../escape", "a/b", "/abs", ".", "..", `bad\id`} {
		o := base
		o.LabRoot = filepath.Join(t.TempDir(), "lab")
		o.RunID = id
		cases = append(cases, o)
	}
	for _, o := range cases {
		if b, err := NewBridge(o); err == nil {
			_ = b.Close(context.Background())
			t.Fatalf("unsafe bridge options accepted: %+v", o)
		}
	}
	// Symlink running directory escape.
	lab := filepath.Join(t.TempDir(), "lab")
	if err := os.MkdirAll(lab, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/home/wuyi", filepath.Join(lab, "escape")); err != nil {
		t.Fatal(err)
	}
	o := base
	o.LabRoot = lab
	o.RunID = "escape"
	if b, err := NewBridge(o); err == nil {
		_ = b.Close(context.Background())
		t.Fatalf("symlink run dir accepted")
	}
	// Invalid binary path.
	o = base
	o.LabRoot = filepath.Join(t.TempDir(), "lab")
	o.RunID = "r1"
	o.AuthorityBinary = "/nonexistent/loom-w8-authority"
	if b, err := NewBridge(o); err == nil {
		_ = b.Close(context.Background())
		t.Fatalf("invalid authority binary accepted")
	}
	// Arbitrary system binary and unsafe PR A status path rejected.
	o = base
	o.LabRoot = filepath.Join(t.TempDir(), "lab")
	o.RunID = "r1"
	o.WorldID = "w8-lab-overworld-r1"
	o.AuthorityBinary = "/bin/true"
	if b, err := NewBridge(o); err == nil {
		_ = b.Close(context.Background())
		t.Fatalf("system binary /bin/true accepted")
	}
	o.AuthorityBinary = testBins.authority
	o.PRAStatusFile = "/home/wuyi/nas-chishi/status.json"
	if b, err := NewBridge(o); err == nil {
		_ = b.Close(context.Background())
		t.Fatalf("unsafe PR A status path accepted")
	}
	// Valid lab under temp root.
	o = base
	o.LabRoot = filepath.Join(t.TempDir(), "lab")
	o.RunID = "r1"
	o.WorldID = "w8-lab-overworld-r1"
	b, err := NewBridge(o)
	if err != nil {
		t.Fatalf("valid lab rejected: %v", err)
	}
	_ = b.Close(context.Background())
}

func TestBridgeEntryFailsClosedWithoutPRAStatus(t *testing.T) {
	s := startBridgeOptions(t, "30000", "w8-lab-overworld-r1", false)
	s.call("start_authority", nil)
	s.call("start_node", map[string]any{"node": "node-A"})
	s.call("start_node", map[string]any{"node": "node-B"})
	s.call("create_unit", map[string]any{"unit_id": "U1", "owner": "node-A"})
	s.call("create_unit", map[string]any{"unit_id": "U2", "owner": "node-B"})
	g := s.call("global_readiness", nil)
	if gm, _ := g.Result.(map[string]any); gm == nil {
		t.Fatalf("global_readiness result: %v", g.Result)
	} else {
		for _, k := range []string{"pr_a_ready", "lab_model"} {
			if _, ok := gm[k]; ok {
				t.Fatalf("control boolean %s in global_readiness: %v", k, gm)
			}
		}
	}
	s.call("global_save", nil)
	s.call("player_join", map[string]any{"player": "P1", "unit": "U1"})
	r := s.call("entry_join", map[string]any{"player": "P1", "world": "w8-lab-overworld-r1"})
	if !hasEvent(r, "ROUTE_REJECT") || hasEvent(r, "ROUTE") || hasEvent(r, "SESSION") {
		t.Fatalf("entry without PR A status must fail closed: %v", eventNames(r))
	}
	s.call("shutdown", nil)
	_, _ = s.cmd.Process.Wait()
	s.cmd.ProcessState = &os.ProcessState{}
	t.Cleanup(func() { s.cmd.ProcessState = nil })
}

func TestBridgeGlobalReadinessUsesPRAFields(t *testing.T) {
	last := time.Now().Add(-5 * time.Second).UnixMilli()
	status := map[string]any{"ready": true, "config_ok": true, "startup_state": "READY", "owner_node": "pr-a-owner-X", "owner_epoch": 7, "lease_term": 9, "pending": 0, "redirty": 0, "unconfirmed": 0, "lease_expires_at_ms": time.Now().Add(2 * time.Hour).UnixMilli(), "last_success_ms": last, "source": "pr-a-source-X"}
	s := startBridgeWithStatus(t, "30000", "w8-lab-overworld-r1", status)
	g := s.call("global_readiness", nil)
	gm, _ := g.Result.(map[string]any)
	if gm == nil {
		t.Fatalf("global_readiness result: %v", g.Result)
	}
	if gm["owner_node"] != "pr-a-owner-X" || int(gm["owner_epoch"].(float64)) != 7 || int(gm["lease_term"].(float64)) != 9 || int64(gm["last_success_ms"].(float64)) != last || gm["source"] != "pr-a-source-X" {
		t.Fatalf("global_readiness did not return real PR A fields: %v", gm)
	}
	for _, k := range []string{"pr_a_ready", "lab_model"} {
		if _, ok := gm[k]; ok {
			t.Fatalf("control boolean %s present: %v", k, gm)
		}
	}
	s.call("shutdown", nil)
	_, _ = s.cmd.Process.Wait()
	s.cmd.ProcessState = &os.ProcessState{}
	t.Cleanup(func() { s.cmd.ProcessState = nil })
}

func TestBridgeAcceptanceWorld(t *testing.T) {
	s := startBridgeOptions(t, "30000", "w8-lab", true)
	s.call("start_authority", nil)
	s.call("start_node", map[string]any{"node": "node-A"})
	s.call("start_node", map[string]any{"node": "node-B"})
	s.call("create_unit", map[string]any{"unit_id": "U1", "owner": "node-A"})
	s.call("create_unit", map[string]any{"unit_id": "U2", "owner": "node-B"})
	s.call("global_save", nil)
	s.call("player_join", map[string]any{"player": "P1", "unit": "U1"})
	if m := lastSnapshot(s.call("snapshot", map[string]any{"scope": "mode"}), "mode"); m == nil || m["world_id"] != "w8-lab" {
		t.Fatalf("mode world not w8-lab: %v", m)
	}
	if r := s.call("entry_join", map[string]any{"player": "P1", "world": "w8-lab"}); !hasEvent(r, "ROUTE") || !hasEvent(r, "SESSION") {
		t.Fatalf("acceptance world entry_join failed: %v", eventNames(r))
	}
	if r := s.call("entry_join", map[string]any{"player": "P1", "world": "wrong-world"}); !hasEvent(r, "ROUTE_REJECT") || hasEvent(r, "ROUTE") {
		t.Fatalf("wrong world accepted: %v", eventNames(r))
	}
	s.call("shutdown", nil)
	_, _ = s.cmd.Process.Wait()
	s.cmd.ProcessState = &os.ProcessState{}
	t.Cleanup(func() { s.cmd.ProcessState = nil })
}

func TestBridgeDefaultCanonicalWorld(t *testing.T) {
	lab := filepath.Join(t.TempDir(), "lab")
	b, err := NewBridge(BridgeOptions{LabRoot: lab, RunID: "r1", AuthorityBinary: testBins.authority, NodeBinary: testBins.node})
	if err != nil {
		t.Fatalf("NewBridge default: %v", err)
	}
	if b.opts.WorldID != "w8-lab" {
		t.Fatalf("default world=%q want w8-lab", b.opts.WorldID)
	}
	data, err := os.ReadFile(filepath.Join(lab, "r1", "run.json"))
	if err != nil {
		t.Fatal(err)
	}
	var meta map[string]any
	if err := json.Unmarshal(data, &meta); err != nil {
		t.Fatal(err)
	}
	if meta["lab_world"] != "w8-lab" || meta["world_id"] != "w8-lab" {
		t.Fatalf("run.json world metadata: %v", meta)
	}
	_ = b.Close(context.Background())
}

func TestBridgeEventSeqGlobalMonotonic(t *testing.T) {
	s := startBridge(t, "30000")
	var all []map[string]any
	call := func(op string, params map[string]any) BridgeResponse {
		r := s.call(op, params)
		all = append(all, r.Events...)
		return r
	}
	call("start_authority", nil)
	call("start_node", map[string]any{"node": "node-A"})
	call("start_node", map[string]any{"node": "node-B"})
	call("create_unit", map[string]any{"unit_id": "U1", "owner": "node-A"})
	call("create_unit", map[string]any{"unit_id": "U2", "owner": "node-B"})
	call("tick", map[string]any{"unit": "U1", "ticks": 1})
	call("tick", map[string]any{"unit": "U2", "ticks": 1})
	call("player_join", map[string]any{"player": "P1", "unit": "U1"})
	call("write", map[string]any{"unit": "U1", "player": "P1"})
	call("save", map[string]any{"unit": "U1"})
	call("checkpoint", map[string]any{"unit": "U1"})
	call("start_replica_observer", nil)
	call("replica_read", map[string]any{"unit": "U1"})
	if len(all) == 0 {
		t.Fatal("no events")
	}
	last := int64(0)
	actors := map[string]bool{}
	dataSeqEvents := map[string]bool{}
	for i, e := range all {
		seq, ok := e["seq"].(float64)
		if !ok || int64(seq) <= last {
			t.Fatalf("event[%d] seq=%v last=%d event=%v actor=%v", i, e["seq"], last, e["event"], e["actor"])
		}
		last = int64(seq)
		if a, ok := e["actor"].(string); ok {
			actors[a] = true
		}
		if ev, _ := e["event"].(string); ev == "TICK_ACCEPTED" || ev == "WRITE_ACCEPTED" || ev == "SAVE_COMMIT" || ev == "CHECKPOINT_COMMIT" || ev == "REPLICA_READ" {
			if _, ok := e["data_seq"]; !ok {
				t.Fatalf("event %s missing data_seq: %v", ev, e)
			}
			dataSeqEvents[ev] = true
		}
	}
	if !actors["authority"] || !actors["node-A"] || !actors["node-B"] || !actors["replica"] {
		t.Fatalf("expected authority/node-A/node-B/replica actors, got %v", actors)
	}
	for _, ev := range []string{"TICK_ACCEPTED", "WRITE_ACCEPTED", "SAVE_COMMIT", "CHECKPOINT_COMMIT", "REPLICA_READ"} {
		if !dataSeqEvents[ev] {
			t.Fatalf("missing event %s with data_seq", ev)
		}
	}
	s.call("shutdown", nil)
	_, _ = s.cmd.Process.Wait()
	s.cmd.ProcessState = &os.ProcessState{}
	t.Cleanup(func() { s.cmd.ProcessState = nil })
}

func startBridgePRAHTTP(t *testing.T, ttl, world, url, tokenPath, expectedWorld, commit string) *bridgeSession {
	t.Helper()
	lab := filepath.Join(t.TempDir(), "lab")
	if err := os.MkdirAll(lab, 0o700); err != nil {
		t.Fatal(err)
	}
	args := []string{"--lab-root", lab, "--run-id", "r1", "--world-id", world, "--pr-a-status-mode", "http", "--pr-a-status-url", url, "--pr-a-token-file", tokenPath, "--pr-a-expected-world", expectedWorld, "--pr-a-expected-commit", commit, "--lease-ttl-ms", ttl, "--lease-margin-ms", "0", "--h-max-staleness-ms", "5000", "--authority-bin", testBins.authority, "--node-bin", testBins.node}
	cmd := exec.Command(testBins.bridge, args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	s := &bridgeSession{t: t, cmd: cmd, in: bufio.NewWriter(stdin), out: bufio.NewReader(stdout), labRoot: lab}
	t.Cleanup(func() {
		if cmd.Process != nil && cmd.ProcessState == nil {
			_ = s.callSoft("shutdown", map[string]any{})
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
	})
	return s
}

func TestBridgePRAHTTPRuntimeMode(t *testing.T) {
	commit := "0123456789abcdef0123456789abcdef01234567"
	token := "0123456789abcdef0123456789abcdef0123456789abcdef"
	tokenPath := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenPath, []byte(token), 0o600); err != nil {
		t.Fatal(err)
	}
	status := map[string]any{"schema": "loom.pr-a.global-world-data-readiness/v1", "source": "shreddedpaper-runtime", "instance_id": "pr-a-test", "pid": 1234, "runtime_commit": commit, "world": "w8-lab-http", "node_id": "node-A", "observed_at_ms": time.Now().UnixMilli(), "ready": true, "config_ok": true, "startup_state": "READY", "startup_attempts": 1, "startup_error": "", "owner_node": "node-A", "owner_epoch": 7, "lease_term": 7, "lease_epoch": 7, "lease_sequence": 70, "lease_state": "LEADER", "lease_expires_at_ms": time.Now().Add(time.Hour).UnixMilli(), "lease_lost_count": 0, "pending": 0, "redirty": 0, "unconfirmed": 0, "queue_depth": 0, "pending_bytes": 0, "in_flight_publishes": 0, "queued_flush_publishes": 0, "rejected_publishes": 0, "coalesced_publishes": 0, "last_success_ms": time.Now().UnixMilli(), "last_error": "", "config": map[string]any{"world_data_enabled": true, "saveddata_enabled": true, "restore_fallback_enabled": false, "world_data_world": "w8-lab-http", "node_id": "node-A", "publish_threads": 4, "renewal_margin_ms": 2000}, "compat": map[string]any{"saveddata_enabled": true, "strict": true, "require_saved_data": true, "check_world_data": true, "parallel_publish": true, "batch_publish": true, "lease_fast_path": true, "startup_retry": true}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/loom/v1/global-world-data-readiness" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(401)
			return
		}
		status["observed_at_ms"] = time.Now().UnixMilli()
		status["last_success_ms"] = time.Now().UnixMilli()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(status)
	}))
	defer server.Close()
	s := startBridgePRAHTTP(t, "30000", "w8-lab-http", server.URL+"/loom/v1/global-world-data-readiness", tokenPath, "w8-lab-http", commit)
	s.call("start_authority", nil)
	s.call("start_node", map[string]any{"node": "node-A"})
	s.call("start_node", map[string]any{"node": "node-B"})
	s.call("create_unit", map[string]any{"unit_id": "U1", "owner": "node-A"})
	s.call("create_unit", map[string]any{"unit_id": "U2", "owner": "node-B"})
	g := s.call("global_readiness", nil)
	gm, _ := g.Result.(map[string]any)
	if gm == nil || gm["source"] != "shreddedpaper-runtime" || gm["owner_epoch"] != float64(7) || gm["runtime_commit"] != commit {
		t.Fatalf("global_readiness runtime raw fields: %v", g.Result)
	}
	for _, key := range []string{"queue_depth", "pending_bytes", "in_flight_publishes", "queued_flush_publishes", "rejected_publishes", "coalesced_publishes", "lease_term", "last_success_ms", "startup_state", "config", "compat"} {
		if _, ok := gm[key]; !ok {
			t.Fatalf("global_readiness raw field %s missing: %v", key, gm)
		}
	}
	s.call("global_save", nil)
	s.call("player_join", map[string]any{"player": "P1", "unit": "U1"})
	r := s.call("entry_join", map[string]any{"player": "P1", "world": "w8-lab-http"})
	if !hasEvent(r, "ROUTE") || !hasEvent(r, "SESSION") {
		t.Fatalf("entry with real PR A http source failed: %v", eventNames(r))
	}
	s.call("shutdown", nil)
	_, _ = s.cmd.Process.Wait()
	s.cmd.ProcessState = &os.ProcessState{}
	t.Cleanup(func() { s.cmd.ProcessState = nil })
}

func TestBridgePRAModeValidation(t *testing.T) {
	lab := filepath.Join(t.TempDir(), "lab")
	if err := os.MkdirAll(lab, 0o700); err != nil {
		t.Fatal(err)
	}
	base := BridgeOptions{LabRoot: lab, RunID: "r1", AuthorityBinary: testBins.authority, NodeBinary: testBins.node}
	bad := base
	bad.PRAStatusMode = "http"
	if _, err := NewBridge(bad); err == nil {
		t.Fatal("http mode without URL/token/world/commit accepted")
	}
	bad = base
	bad.PRAStatusURL = "http://0.0.0.0:1/loom/v1/global-world-data-readiness"
	bad.PRATokenFile = "/tmp/x"
	bad.PRAExpectedWorld = "w8-lab"
	bad.PRAExpectedCommit = "0123456789abcdef0123456789abcdef01234567"
	if _, err := NewBridge(bad); err == nil {
		t.Fatal("non-loopback PR A URL accepted")
	}
	bad = base
	bad.PRAStatusMode = "http"
	bad.PRAStatusFile = "/tmp/status"
	if _, err := NewBridge(bad); err == nil {
		t.Fatal("file+http mode accepted")
	}
	bad = base
	bad.PRAStatusMode = "bogus"
	if _, err := NewBridge(bad); err == nil {
		t.Fatal("unknown mode accepted")
	}
	for _, sc := range []string{"W8-S10", "W8-S11", "W8-S13"} {
		bad = base
		bad.Scenario = sc
		if _, err := NewBridge(bad); err == nil {
			t.Fatalf("file mode accepted for %s", sc)
		}
	}
	bad = base
	bad.Scenario = "W8-S12"
	if _, err := NewBridge(bad); err != nil {
		t.Fatalf("lab scenario W8-S12 should allow file mode: %v", err)
	}
}

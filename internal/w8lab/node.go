package w8lab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WeaveryMC/loom/internal/pluginhost"
	"github.com/WeaveryMC/loom/internal/unitauthority"
	"github.com/WeaveryMC/loom/internal/unitreplication"
	"github.com/WeaveryMC/loom/internal/unitstore"
)

type NodeOptions struct {
	Dir          string
	NodeID       string
	World        string
	AuthorityURL string
}

type nodeUnit struct {
	unit   unitstore.Identity
	dir    string
	store  *unitstore.Store
	source *unitreplication.Source
}

// NodeServer is one independent lab game-node OS process. It owns only its
// per-node/per-unit directories, WAL/checkpoints, followers and read-only
// replicas; W1 remains the authority for ownership/lease/fencing.
type NodeServer struct {
	opts            NodeOptions
	auth            *LoopbackClient
	mu              sync.Mutex
	units           map[string]*nodeUnit
	followers       map[string]*unitreplication.Follower
	replicas        map[string]*unitreplication.Replica
	followersPaused map[string]bool
	pluginHost      *pluginhost.Host
	plugin          *testPlugin
	leaders         *pluginhost.MemoryLeaderStore
	pluginResults   map[string]any
	walFault        bool
}

func OpenNode(opts NodeOptions) (*NodeServer, error) {
	if opts.Dir == "" || opts.NodeID == "" || opts.World == "" || opts.AuthorityURL == "" {
		return nil, errors.New("node dir, id, world and authority url required")
	}
	if err := os.MkdirAll(opts.Dir, 0o700); err != nil {
		return nil, err
	}
	return &NodeServer{opts: opts, auth: NewLoopbackClient(opts.AuthorityURL, 5*time.Second), units: map[string]*nodeUnit{}, followers: map[string]*unitreplication.Follower{}, replicas: map[string]*unitreplication.Replica{}, followersPaused: map[string]bool{}, pluginResults: map[string]any{}}, nil
}

func (n *NodeServer) Close() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, u := range n.units {
		if u.store != nil {
			_ = u.store.Close()
		}
	}
	for _, f := range n.followers {
		_ = f.Close()
	}
	n.units = map[string]*nodeUnit{}
	n.followers = map[string]*unitreplication.Follower{}
	n.replicas = map[string]*unitreplication.Replica{}
	return nil
}

func (n *NodeServer) getUnit(ctx context.Context, unitID string) (unitauthority.Unit, error) {
	var u unitauthority.Unit
	err := n.auth.Call(ctx, "get_unit", map[string]any{"unit_id": unitID}, &u)
	return u, err
}

func (n *NodeServer) nodeUnit(ctx context.Context, u unitauthority.Unit) (*nodeUnit, error) {
	key := fmt.Sprintf("%s:e%d", u.UnitID, u.OwnershipEpoch)
	n.mu.Lock()
	nu := n.units[key]
	n.mu.Unlock()
	if nu != nil {
		return nu, nil
	}
	dir := filepath.Join(n.opts.Dir, "units", u.UnitID, fmt.Sprintf("e%d", u.OwnershipEpoch))
	if err := os.MkdirAll(filepath.Dir(dir), 0o700); err != nil {
		return nil, err
	}
	st, err := unitstore.Open(dir, unitstore.Identity{UnitID: u.UnitID, World: u.World, OwnershipEpoch: u.OwnershipEpoch})
	if err != nil {
		return nil, err
	}
	src, err := unitreplication.NewSource(st, unitreplication.Identity{UnitID: u.UnitID, World: u.World, OwnershipEpoch: u.OwnershipEpoch, AuthorityVersion: u.AuthorityVersion})
	if err != nil {
		_ = st.Close()
		return nil, err
	}
	nu = &nodeUnit{unit: unitstore.Identity{UnitID: u.UnitID, World: u.World, OwnershipEpoch: u.OwnershipEpoch}, dir: dir, store: st, source: src}
	n.mu.Lock()
	if existing := n.units[key]; existing != nil {
		n.mu.Unlock()
		_ = st.Close()
		return existing, nil
	}
	n.units[key] = nu
	n.mu.Unlock()
	return nu, nil
}

func (n *NodeServer) authorize(ctx context.Context, u unitauthority.Unit) error {
	if u.Owner != n.opts.NodeID {
		return unitauthority.ErrNotOwner
	}
	if u.LeaseID == "" {
		return unitauthority.ErrLeaseExpired
	}
	return n.auth.Call(ctx, "authorize_write", map[string]any{"unit_id": u.UnitID, "node": n.opts.NodeID, "epoch": u.OwnershipEpoch, "lease_id": u.LeaseID}, nil)
}

func (n *NodeServer) commit(ctx context.Context, u unitauthority.Unit, records []unitstore.Record) (unitstore.CommitResult, *nodeUnit, error) {
	n.mu.Lock()
	walFault := n.walFault
	n.mu.Unlock()
	if walFault {
		return unitstore.CommitResult{}, nil, errors.New("injected WAL tail/write failure")
	}
	if err := n.authorize(ctx, u); err != nil {
		return unitstore.CommitResult{}, nil, err
	}
	nu, err := n.nodeUnit(ctx, u)
	if err != nil {
		return unitstore.CommitResult{}, nil, err
	}
	res, err := nu.source.Commit(records)
	return res, nu, err
}

func (n *NodeServer) Handle(ctx context.Context, req RPCRequest) (any, error) {
	switch req.Op {
	case "status":
		return map[string]any{"node_id": n.opts.NodeID, "pid": os.Getpid(), "dir": n.opts.Dir, "world": n.opts.World}, nil
	case "unit_status":
		var q struct {
			UnitID string `json:"unit_id"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		u, err := n.getUnit(ctx, q.UnitID)
		if err != nil {
			return nil, err
		}
		nu, err := n.nodeUnit(ctx, u)
		if err != nil {
			return nil, err
		}
		m := nu.store.Manifest()
		return map[string]any{"unit_id": u.UnitID, "epoch": u.OwnershipEpoch, "committed_seq": m.CommittedSeq, "checksum": m.CommittedChecksum, "checkpoint_seq": m.CheckpointSeq}, nil
	case "tick":
		var q struct {
			Unit  string `json:"unit"`
			Ticks int    `json:"ticks"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		if q.Ticks <= 0 {
			q.Ticks = 1
		}
		u, err := n.getUnit(ctx, q.Unit)
		if err != nil {
			return nil, err
		}
		var last unitstore.CommitResult
		var nu *nodeUnit
		for i := 0; i < q.Ticks; i++ {
			rec := unitstore.Record{Region: unitstore.Region{X: coreX(u), Z: coreZ(u)}, OpID: fmt.Sprintf("%s-tick-%d-%d", n.opts.NodeID, time.Now().UnixNano(), i), Type: "tick", Payload: []byte(fmt.Sprintf("tick:%s:%d", q.Unit, i))}
			last, nu, err = n.commit(ctx, u, []unitstore.Record{rec})
			if err != nil {
				return nil, err
			}
		}
		if nu == nil {
			return nil, errors.New("no tick commit")
		}
		return map[string]any{"unit_id": u.UnitID, "owner": u.Owner, "epoch": u.OwnershipEpoch, "ticks": q.Ticks, "seq": last.CommitSeq, "checksum": last.Checksum}, nil
	case "write":
		var q struct {
			Unit        string `json:"unit"`
			Scope       string `json:"scope"`
			Player      string `json:"player"`
			Entity      string `json:"entity"`
			RegionWorld string `json:"region_world"`
			Region      [2]int `json:"region"`
			Actor       string `json:"actor"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		if q.Scope == "H" {
			return nil, errors.New("H is read-only; writes are not allowed")
		}
		u, err := n.getUnit(ctx, q.Unit)
		if err != nil {
			return nil, err
		}
		reg := unitstore.Region{X: q.Region[0], Z: q.Region[1]}
		if q.Region[0] == 0 && q.Region[1] == 0 {
			reg = unitstore.Region{X: coreX(u), Z: coreZ(u)}
		}
		rec := unitstore.Record{Region: reg, OpID: fmt.Sprintf("%s-write-%d", n.opts.NodeID, time.Now().UnixNano()), Type: "write", Payload: []byte(fmt.Sprintf("write:%s:%s:%s", q.Unit, q.Player, q.Entity))}
		res, _, err := n.commit(ctx, u, []unitstore.Record{rec})
		if err != nil {
			return nil, err
		}
		return map[string]any{"unit_id": u.UnitID, "owner": u.Owner, "epoch": u.OwnershipEpoch, "seq": res.CommitSeq, "checksum": res.Checksum}, nil
	case "save":
		var q struct {
			Unit string `json:"unit"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		u, err := n.getUnit(ctx, q.Unit)
		if err != nil {
			return nil, err
		}
		res, nu, err := n.commit(ctx, u, []unitstore.Record{{Region: unitstore.Region{X: coreX(u), Z: coreZ(u)}, OpID: fmt.Sprintf("%s-save-%d", n.opts.NodeID, time.Now().UnixNano()), Type: "save", Payload: []byte("save:" + q.Unit)}})
		if err != nil {
			return nil, err
		}
		cp, err := nu.store.Checkpoint([]byte("checkpoint:" + q.Unit))
		if err != nil {
			return nil, err
		}
		return map[string]any{"unit_id": u.UnitID, "seq": res.CommitSeq, "checksum": res.Checksum, "checkpoint_seq": cp.Seq, "checkpoint_checksum": cp.Checksum}, nil
	case "checkpoint":
		var q struct {
			Unit string `json:"unit"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		n.mu.Lock()
		walFault := n.walFault
		n.mu.Unlock()
		if walFault {
			return nil, errors.New("injected WAL tail/write failure")
		}
		u, err := n.getUnit(ctx, q.Unit)
		if err != nil {
			return nil, err
		}
		nu, err := n.nodeUnit(ctx, u)
		if err != nil {
			return nil, err
		}
		cp, err := nu.store.Checkpoint([]byte("checkpoint:" + q.Unit))
		if err != nil {
			return nil, err
		}
		return map[string]any{"unit_id": u.UnitID, "seq": cp.Seq, "checksum": cp.Checksum}, nil
	case "wal_scan":
		var q struct {
			Unit string `json:"unit"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		u, err := n.getUnit(ctx, q.Unit)
		if err != nil {
			return nil, err
		}
		nu, err := n.nodeUnit(ctx, u)
		if err != nil {
			return nil, err
		}
		rc := nu.store.Recovery()
		return map[string]any{"unit_id": u.UnitID, "committed_seq": rc.CommittedSeq, "committed_checksum": rc.CommittedChecksum, "truncated_tail_bytes": rc.TruncatedTailBytes, "records": len(rc.Records)}, nil
	case "recover_all":
		n.mu.Lock()
		defer n.mu.Unlock()
		out := []map[string]any{}
		root := filepath.Join(n.opts.Dir, "units")
		entries, _ := os.ReadDir(root)
		for _, e := range entries {
			if !e.IsDir() {
				continue
			}
			uid := e.Name()
			epochs, _ := os.ReadDir(filepath.Join(root, uid))
			for _, ep := range epochs {
				if !ep.IsDir() || !strings.HasPrefix(ep.Name(), "e") {
					continue
				}
				epoch, _ := strconv.ParseUint(strings.TrimPrefix(ep.Name(), "e"), 10, 64)
				if epoch == 0 {
					continue
				}
				dir := filepath.Join(root, uid, ep.Name())
				st, err := unitstore.Open(dir, unitstore.Identity{UnitID: uid, World: n.opts.World, OwnershipEpoch: epoch})
				if err != nil {
					continue
				}
				rc := st.Recovery()
				out = append(out, map[string]any{"unit_id": uid, "epoch": epoch, "committed_seq": rc.CommittedSeq, "committed_checksum": rc.CommittedChecksum, "truncated_tail_bytes": rc.TruncatedTailBytes})
				_ = st.Close()
			}
		}
		return map[string]any{"node_id": n.opts.NodeID, "recovered": out}, nil
	case "delta":
		var q struct {
			Unit     string `json:"unit"`
			AfterSeq uint64 `json:"after_seq"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		u, err := n.getUnit(ctx, q.Unit)
		if err != nil {
			return nil, err
		}
		nu, err := n.nodeUnit(ctx, u)
		if err != nil {
			return nil, err
		}
		return nu.source.Delta(q.AfterSeq)
	case "follower_start":
		var q struct {
			Unit             string `json:"unit"`
			Epoch            uint64 `json:"epoch"`
			AuthorityVersion uint64 `json:"authority_version"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		id := unitreplication.Identity{UnitID: q.Unit, World: n.opts.World, OwnershipEpoch: q.Epoch, AuthorityVersion: q.AuthorityVersion}
		dir := filepath.Join(n.opts.Dir, "followers", q.Unit, fmt.Sprintf("e%d-v%d", q.Epoch, q.AuthorityVersion))
		n.mu.Lock()
		f := n.followers[q.Unit]
		n.mu.Unlock()
		if f != nil {
			if f.Identity() == id {
				return followerStatus(f), nil
			}
			_ = f.Close()
		}
		if err := os.MkdirAll(filepath.Dir(dir), 0o700); err != nil {
			return nil, err
		}
		f, err := unitreplication.OpenFollower(dir, id)
		if err != nil {
			return nil, err
		}
		n.mu.Lock()
		n.followers[q.Unit] = f
		n.mu.Unlock()
		return followerStatus(f), nil
	case "follower_apply":
		var q struct {
			Unit  string                `json:"unit"`
			Delta unitreplication.Delta `json:"delta"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		n.mu.Lock()
		paused := n.followersPaused[q.Unit]
		f := n.followers[q.Unit]
		n.mu.Unlock()
		if paused {
			return nil, errors.New("replication paused")
		}
		if f == nil {
			return nil, errors.New("follower not started")
		}
		ack, err := f.ApplyDelta(q.Delta)
		if err != nil {
			return nil, err
		}
		return ack, nil
	case "follower_status":
		var q struct {
			Unit string `json:"unit"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		n.mu.Lock()
		f := n.followers[q.Unit]
		n.mu.Unlock()
		if f == nil {
			return nil, errors.New("follower not started")
		}
		return followerStatus(f), nil
	case "replication_pause":
		var q struct {
			Unit string `json:"unit"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		n.mu.Lock()
		n.followersPaused[q.Unit] = true
		n.mu.Unlock()
		return map[string]any{"unit_id": q.Unit, "paused": true}, nil
	case "replication_resume":
		var q struct {
			Unit string `json:"unit"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		n.mu.Lock()
		delete(n.followersPaused, q.Unit)
		n.mu.Unlock()
		return map[string]any{"unit_id": q.Unit, "paused": false}, nil
	case "replica_apply":
		var q struct {
			Unit             string                `json:"unit"`
			Epoch            uint64                `json:"epoch"`
			AuthorityVersion uint64                `json:"authority_version"`
			Delta            unitreplication.Delta `json:"delta"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		n.mu.Lock()
		r := n.replicas[q.Unit]
		n.mu.Unlock()
		if r == nil {
			var err error
			r, err = unitreplication.NewReplica(unitreplication.Identity{UnitID: q.Unit, World: n.opts.World, OwnershipEpoch: q.Epoch, AuthorityVersion: q.AuthorityVersion})
			if err != nil {
				return nil, err
			}
			n.mu.Lock()
			n.replicas[q.Unit] = r
			n.mu.Unlock()
		}
		ack, err := r.ApplyDelta(q.Delta)
		if err != nil {
			return nil, err
		}
		return ack, nil
	case "replica_read":
		var q struct {
			Unit    string `json:"unit"`
			FromSeq uint64 `json:"from_seq"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		n.mu.Lock()
		r := n.replicas[q.Unit]
		n.mu.Unlock()
		if r == nil {
			return nil, errors.New("replica not initialized")
		}
		records, err := r.Read(q.FromSeq)
		if err != nil {
			return nil, err
		}
		return map[string]any{"unit_id": q.Unit, "seq": r.Seq(), "checksum": r.Checksum(), "records": len(records), "authoritative": r.Authoritative(), "durable": r.Durable()}, nil
	case "inject_wal_fault":
		var q struct {
			Enabled bool `json:"enabled"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		n.mu.Lock()
		n.walFault = q.Enabled
		n.mu.Unlock()
		return map[string]any{"node_id": n.opts.NodeID, "wal_fault": q.Enabled}, nil
	case "plugin_start", "plugin_deliver", "plugin_leader", "plugin_state", "plugin_cluster_config":
		return n.pluginHandle(ctx, req)
	case "shutdown":
		_ = n.Close()
		return map[string]any{"closed": true}, nil
	default:
		return nil, fmt.Errorf("unsupported node op %q", req.Op)
	}
}

func followerStatus(f *unitreplication.Follower) map[string]any {
	id := f.Identity()
	return map[string]any{"unit_id": id.UnitID, "node_epoch": id.OwnershipEpoch, "authority_version": id.AuthorityVersion, "last_seq": f.Seq(), "checksum": f.Checksum(), "failed": f.Failed()}
}

func coreX(u unitauthority.Unit) int {
	if len(u.CoreRegions) > 0 {
		return u.CoreRegions[0].X
	}
	return 0
}
func coreZ(u unitauthority.Unit) int {
	if len(u.CoreRegions) > 0 {
		return u.CoreRegions[0].Z
	}
	return 0
}

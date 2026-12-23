package pluginhost

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
)

type testClock struct{ t time.Time }

func (c *testClock) Now() time.Time          { return c.t }
func (c *testClock) Advance(d time.Duration) { c.t = c.t.Add(d) }

type fakeOwnership struct {
	mu       sync.Mutex
	regions  map[string]Owner
	players  map[string]Owner
	entities map[string]Owner
}

func newFakeOwnership() *fakeOwnership {
	return &fakeOwnership{regions: map[string]Owner{}, players: map[string]Owner{}, entities: map[string]Owner{}}
}

func regionKey(world string, r unitauthority.Region) string {
	return fmt.Sprintf("%s|%d,%d", world, r.X, r.Z)
}

func (f *fakeOwnership) SetRegion(world string, r unitauthority.Region, o Owner) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.regions[regionKey(world, r)] = o
}
func (f *fakeOwnership) SetPlayer(id string, o Owner) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.players[id] = o
}
func (f *fakeOwnership) SetEntity(id string, o Owner) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entities[id] = o
}

func (f *fakeOwnership) ResolveRegion(world string, r unitauthority.Region) (Owner, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	o, ok := f.regions[regionKey(world, r)]
	if !ok {
		return Owner{}, ErrNoOwner
	}
	return o, nil
}
func (f *fakeOwnership) ResolvePlayer(id string) (Owner, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	o, ok := f.players[id]
	if !ok {
		return Owner{}, ErrNoOwner
	}
	return o, nil
}
func (f *fakeOwnership) ResolveEntity(id string) (Owner, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	o, ok := f.entities[id]
	if !ok {
		return Owner{}, ErrNoOwner
	}
	return o, nil
}

func baseManifest() Manifest {
	return Manifest{
		Schema: ManifestSchemaV1, Name: "test-plugin", Version: "1.0.0", ArtifactSHA256: strings.Repeat("a", 64),
		UpstreamSupport: "folia", FoliaSupported: true, SchemaVersion: "1", ExternalStorage: "test-memory",
		Capabilities:   []string{CapabilityRegionEvents, CapabilityEntityEvents, CapabilityPlayerEvents, CapabilityCommands, CapabilityRegionScheduler, CapabilityEntityScheduler, CapabilityGlobalService, CapabilityExternalStorage},
		DeploymentMode: DeploymentAllNodes, GlobalServiceRole: "test-global",
		Events:        []string{"region.block", "entity.move", "player.join"},
		Commands:      []string{"region.cmd", "player.cmd"},
		GlobalActions: []string{"global.action"},
	}
}

type pluginCall struct {
	Kind, Name, DeliveryID string
	Owner                  Owner
	ReadOnly               bool
}

type testPlugin struct {
	manifest    Manifest
	mu          sync.Mutex
	calls       []pluginCall
	panicEvents bool
	panicRegion bool
}

func newTestPlugin(m Manifest) *testPlugin { return &testPlugin{manifest: m} }
func (p *testPlugin) Manifest() Manifest   { return p.manifest }

func (p *testPlugin) record(kind, name, deliveryID string, oc OwnerContext) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, pluginCall{Kind: kind, Name: name, DeliveryID: deliveryID, Owner: oc.Owner, ReadOnly: oc.ReadOnly})
}
func (p *testPlugin) Calls() []pluginCall {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]pluginCall(nil), p.calls...)
}
func (p *testPlugin) Count(kind string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, c := range p.calls {
		if c.Kind == kind {
			n++
		}
	}
	return n
}
func (p *testPlugin) HandleEvent(ctx context.Context, oc OwnerContext, ev Event) (string, error) {
	p.record("event", ev.Name, ev.DeliveryID, oc)
	p.mu.Lock()
	panicNow := p.panicEvents
	p.panicEvents = false
	p.mu.Unlock()
	if panicNow {
		panic("boom-event")
	}
	return "event:" + ev.Name, nil
}
func (p *testPlugin) HandleCommand(ctx context.Context, oc OwnerContext, cmd Command) (string, error) {
	p.record("command", cmd.Name, cmd.DeliveryID, oc)
	return "command:" + cmd.Name, nil
}
func (p *testPlugin) HandleRegionTask(ctx context.Context, oc OwnerContext, task SchedulerTask) (string, error) {
	p.record("region_task", task.Name, task.DeliveryID, oc)
	p.mu.Lock()
	panicNow := p.panicRegion
	p.panicRegion = false
	p.mu.Unlock()
	if panicNow {
		panic("boom-region")
	}
	return "region:" + task.Name, nil
}
func (p *testPlugin) HandleEntityTask(ctx context.Context, oc OwnerContext, task SchedulerTask) (string, error) {
	p.record("entity_task", task.Name, task.DeliveryID, oc)
	return "entity:" + task.Name, nil
}
func (p *testPlugin) HandleGlobal(ctx context.Context, gc GlobalContext, req GlobalRequest) (string, error) {
	p.mu.Lock()
	p.calls = append(p.calls, pluginCall{Kind: "global", Name: req.Action, DeliveryID: req.DeliveryID, Owner: Owner{NodeID: gc.NodeID}, ReadOnly: gc.ReadOnly})
	p.mu.Unlock()
	return fmt.Sprintf("global:%s:term%d", req.Action, gc.Term), nil
}

func newHost(t *testing.T, nodeID string, ownership OwnershipSource, ledger DeliveryLedger, leaders LeaderStore, plugins ...*testPlugin) *Host {
	t.Helper()
	h, err := NewHost(HostConfig{NodeID: nodeID, ConfigHash: "config-v1"}, ownership, ledger, leaders)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range plugins {
		if err := h.Register(p); err != nil {
			t.Fatalf("register on %s: %v", nodeID, err)
		}
	}
	return h
}

func ownerFor(nodeID, unitID string, epoch, auth uint64) Owner {
	return Owner{NodeID: nodeID, UnitID: unitID, World: "minecraft:overworld", OwnershipEpoch: epoch, AuthorityVersion: auth}
}

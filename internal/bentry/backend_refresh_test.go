package bentry

import "testing"

func TestBackendMapRefreshEntryVersionsSameBinding(t *testing.T) {
	base := BackendEntry{OwnerNode: "node-a", UnitID: "U1", EntryWorld: "w8-lab", PRAWorld: "w8-lab", OwnershipEpoch: 1, AuthorityVersion: 10, RouteVersion: 7, MappingRevision: 1, BackendServer: "127.0.0.1:25575"}
	m, err := NewBackendMap(1, []BackendEntry{base})
	if err != nil {
		t.Fatal(err)
	}
	q := BackendQuery{OwnerNode: "node-a", UnitID: "U1", EntryWorld: "w8-lab", PRAWorld: "w8-lab", OwnershipEpoch: 1, AuthorityVersion: 11, RouteVersion: 8, MappingRevision: 1}
	if _, err := m.Resolve(q); err == nil {
		t.Fatal("stale version resolved before refresh")
	}
	next := base
	next.AuthorityVersion = 11
	next.RouteVersion = 8
	if err := m.RefreshEntry(next); err != nil {
		t.Fatal(err)
	}
	if b, err := m.Resolve(q); err != nil || b.BackendServer != base.BackendServer {
		t.Fatalf("refreshed versions resolve: %+v err=%v", b, err)
	}
	stale := next
	stale.AuthorityVersion = 10
	stale.RouteVersion = 7
	if err := m.RefreshEntry(stale); err == nil {
		t.Fatal("stale refresh accepted")
	}
	changed := next
	changed.OwnershipEpoch = 2
	if err := m.RefreshEntry(changed); err == nil {
		t.Fatal("ownership epoch change accepted by version refresh")
	}
	changed = next
	changed.BackendServer = "127.0.0.1:25576"
	if err := m.RefreshEntry(changed); err == nil {
		t.Fatal("backend server change accepted by version refresh")
	}
	changed = next
	changed.OwnerNode = "node-b"
	if err := m.RefreshEntry(changed); err == nil {
		t.Fatal("owner change accepted by version refresh")
	}
}

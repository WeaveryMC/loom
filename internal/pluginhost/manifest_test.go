package pluginhost

import (
	"errors"
	"strings"
	"testing"
)

func TestW7ManifestValidation(t *testing.T) {
	if err := ValidateManifest(baseManifest()); err != nil {
		t.Fatalf("base manifest invalid: %v", err)
	}
	cases := []struct {
		name   string
		mutate func(*Manifest)
		want   error
	}{
		{"schema", func(m *Manifest) { m.Schema = "v2" }, ErrManifestInvalid},
		{"name", func(m *Manifest) { m.Name = "bad name" }, ErrManifestInvalid},
		{"hash", func(m *Manifest) { m.ArtifactSHA256 = "zz" }, ErrManifestInvalid},
		{"capability", func(m *Manifest) { m.Capabilities = append(m.Capabilities, "unknown") }, ErrManifestInvalid},
		{"deployment", func(m *Manifest) { m.DeploymentMode = "everywhere" }, ErrManifestInvalid},
		{"global-only-no-role", func(m *Manifest) { m.DeploymentMode = DeploymentGlobalServiceOnly; m.GlobalServiceRole = "" }, ErrManifestInvalid},
		{"global-role-no-capability", func(m *Manifest) {
			m.Capabilities = []string{CapabilityRegionEvents}
			m.GlobalServiceRole = "test-global"
		}, ErrManifestInvalid},
		{"single-owner-no-owner", func(m *Manifest) { m.DeploymentMode = DeploymentSingleOwner; m.AllowedOwner = "" }, ErrManifestInvalid},
		{"duplicate-event", func(m *Manifest) { m.Events = []string{"a", "a"} }, ErrManifestInvalid},
		{"invalid-dependency", func(m *Manifest) { m.Dependencies = []Dependency{{Name: "bad dep", Version: "1"}} }, ErrManifestInvalid},
		{"folia-false", func(m *Manifest) { m.FoliaSupported = false }, ErrUnsupportedInSync},
		{"sync-fallback", func(m *Manifest) { m.RunUnsupportedInSync = true }, ErrUnsupportedInSync},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := baseManifest()
			tc.mutate(&m)
			err := ValidateManifest(m)
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

func clusterNodes() []NodeManifest {
	return []NodeManifest{
		{NodeID: "node-a", ConfigHash: "config-v1", Plugins: []Manifest{baseManifest()}},
		{NodeID: "node-b", ConfigHash: "config-v1", Plugins: []Manifest{baseManifest()}},
	}
}

func TestW7ClusterConsistency(t *testing.T) {
	if err := ValidateCluster(clusterNodes()); err != nil {
		t.Fatalf("valid cluster rejected: %v", err)
	}
	// Plugin order is not semantically significant.
	n2 := clusterNodes()
	extra := baseManifest()
	extra.Name = "other-plugin"
	extra.ArtifactSHA256 = strings.Repeat("b", 64)
	n2[0].Plugins = []Manifest{extra, baseManifest()}
	n2[1].Plugins = []Manifest{baseManifest(), extra}
	if err := ValidateCluster(n2); err != nil {
		t.Fatalf("plugin order should not matter: %v", err)
	}

	mismatch := []struct {
		name   string
		mutate func([]NodeManifest)
	}{
		{"config-hash", func(n []NodeManifest) { n[1].ConfigHash = "config-v2" }},
		{"version", func(n []NodeManifest) { m := baseManifest(); m.Version = "1.0.1"; n[1].Plugins[0] = m }},
		{"artifact", func(n []NodeManifest) {
			m := baseManifest()
			m.ArtifactSHA256 = strings.Repeat("c", 64)
			n[1].Plugins[0] = m
		}},
		{"schema", func(n []NodeManifest) { m := baseManifest(); m.SchemaVersion = "2"; n[1].Plugins[0] = m }},
		{"missing-plugin", func(n []NodeManifest) { n[1].Plugins = nil }},
		{"global-role", func(n []NodeManifest) { m := baseManifest(); m.GlobalServiceRole = "other-global"; n[1].Plugins[0] = m }},
		{"duplicate-node", func(n []NodeManifest) { n[1].NodeID = "node-a" }},
		{"empty-node", func(n []NodeManifest) { n[1].NodeID = "" }},
	}
	for _, tc := range mismatch {
		t.Run(tc.name, func(t *testing.T) {
			nodes := clusterNodes()
			tc.mutate(nodes)
			if err := ValidateCluster(nodes); !errors.Is(err, ErrManifestMismatch) && !errors.Is(err, ErrManifestInvalid) {
				t.Fatalf("got %v, want manifest mismatch/invalid", err)
			}
		})
	}
}

package pluginhost

import (
	"encoding/hex"
	"fmt"
	"reflect"
	"sort"
	"strings"
)

var knownCapabilities = map[string]bool{
	CapabilityRegionEvents: true, CapabilityEntityEvents: true, CapabilityPlayerEvents: true, CapabilityCommands: true,
	CapabilityRegionScheduler: true, CapabilityEntityScheduler: true, CapabilityGlobalService: true,
	CapabilityExternalStorage: true,
}

func validIdentifier(s string) bool {
	if s == "" || len(s) > 128 {
		return false
	}
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			continue
		}
		return false
	}
	return true
}

func validSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != 32 {
		return false
	}
	return hex.EncodeToString(b) == s
}

func validList(values []string, allowed map[string]bool) error {
	seen := map[string]bool{}
	for _, v := range values {
		if v == "" {
			return fmt.Errorf("%w: empty list entry", ErrManifestInvalid)
		}
		if allowed != nil && !allowed[v] {
			return fmt.Errorf("%w: unknown capability %q", ErrManifestInvalid, v)
		}
		if seen[v] {
			return fmt.Errorf("%w: duplicate entry %q", ErrManifestInvalid, v)
		}
		seen[v] = true
	}
	return nil
}

// ValidateManifest enforces the W7 multi-node plugin manifest contract. W7 has
// no legacy single-node sync execution path: Folia-unsupported plugins and
// run_unsupported_in_sync=true are rejected explicitly.
func ValidateManifest(m Manifest) error {
	if m.Schema != ManifestSchemaV1 {
		return fmt.Errorf("%w: schema must be %s", ErrManifestInvalid, ManifestSchemaV1)
	}
	if !validIdentifier(m.Name) {
		return fmt.Errorf("%w: invalid name", ErrManifestInvalid)
	}
	if strings.TrimSpace(m.Version) == "" || strings.ContainsAny(m.Version, " \t\r\n") {
		return fmt.Errorf("%w: invalid version", ErrManifestInvalid)
	}
	if !validSHA256(m.ArtifactSHA256) {
		return fmt.Errorf("%w: artifact_sha256 must be lowercase hex sha256", ErrManifestInvalid)
	}
	if m.UpstreamSupport == "" {
		return fmt.Errorf("%w: upstream_support missing", ErrManifestInvalid)
	}
	if m.SchemaVersion == "" {
		return fmt.Errorf("%w: schema_version missing", ErrManifestInvalid)
	}
	if m.ExternalStorage == "" {
		return fmt.Errorf("%w: external_storage declaration missing", ErrManifestInvalid)
	}
	if m.RunUnsupportedInSync || !m.FoliaSupported {
		return fmt.Errorf("%w: folia_supported must be true and run_unsupported_in_sync false", ErrUnsupportedInSync)
	}
	if err := validList(m.Capabilities, knownCapabilities); err != nil {
		return err
	}
	if len(m.Capabilities) == 0 {
		return fmt.Errorf("%w: capabilities required", ErrManifestInvalid)
	}
	switch m.DeploymentMode {
	case DeploymentAllNodes, DeploymentGlobalServiceOnly, DeploymentSingleOwner:
	default:
		return fmt.Errorf("%w: unknown deployment_mode %q", ErrManifestInvalid, m.DeploymentMode)
	}
	if m.DeploymentMode == DeploymentSingleOwner && m.AllowedOwner == "" {
		return fmt.Errorf("%w: single-owner-restricted requires allowed_owner", ErrManifestInvalid)
	}
	if m.DeploymentMode == DeploymentSingleOwner && m.AllowedOwner != "" && !validIdentifier(m.AllowedOwner) {
		return fmt.Errorf("%w: invalid allowed_owner", ErrManifestInvalid)
	}
	if m.DeploymentMode == DeploymentGlobalServiceOnly && m.GlobalServiceRole == "" {
		return fmt.Errorf("%w: global-service-only requires global_service_role", ErrManifestInvalid)
	}
	if m.GlobalServiceRole != "" {
		if !validIdentifier(m.GlobalServiceRole) {
			return fmt.Errorf("%w: invalid global_service_role", ErrManifestInvalid)
		}
		if !contains(m.Capabilities, CapabilityGlobalService) {
			return fmt.Errorf("%w: global_service_role requires global-service capability", ErrManifestInvalid)
		}
	}
	if err := validList(m.Events, nil); err != nil {
		return err
	}
	if err := validList(m.Commands, nil); err != nil {
		return err
	}
	if err := validList(m.GlobalActions, nil); err != nil {
		return err
	}
	if err := validList(m.Network, nil); err != nil {
		return err
	}
	seenDeps := map[string]bool{}
	for _, d := range m.Dependencies {
		if !validIdentifier(d.Name) || d.Version == "" || strings.ContainsAny(d.Version, " \t\r\n") {
			return fmt.Errorf("%w: invalid dependency", ErrManifestInvalid)
		}
		if seenDeps[d.Name] {
			return fmt.Errorf("%w: duplicate dependency %q", ErrManifestInvalid, d.Name)
		}
		seenDeps[d.Name] = true
	}
	return nil
}

func contains(values []string, want string) bool {
	for _, v := range values {
		if v == want {
			return true
		}
	}
	return false
}

func canonicalManifest(m Manifest) Manifest {
	out := m
	out.Dependencies = append([]Dependency(nil), m.Dependencies...)
	sort.Slice(out.Dependencies, func(i, j int) bool {
		if out.Dependencies[i].Name != out.Dependencies[j].Name {
			return out.Dependencies[i].Name < out.Dependencies[j].Name
		}
		return out.Dependencies[i].Version < out.Dependencies[j].Version
	})
	for _, p := range []*[]string{&out.Capabilities, &out.Events, &out.Commands, &out.GlobalActions, &out.Network} {
		cp := append([]string(nil), (*p)...)
		sort.Strings(cp)
		*p = cp
	}
	return out
}

// ValidateCluster requires every node to have the same plugin set, versions,
// artifact hashes, dependencies, schema, deployment modes, global roles and
// config hash. Only NodeID may differ between nodes.
func ValidateCluster(nodes []NodeManifest) error {
	if len(nodes) == 0 {
		return fmt.Errorf("%w: no nodes", ErrManifestMismatch)
	}
	seenNodes := map[string]bool{}
	configHash := ""
	var baseline []Manifest
	for i, n := range nodes {
		if n.NodeID == "" || !validIdentifier(n.NodeID) {
			return fmt.Errorf("%w: invalid node id", ErrManifestMismatch)
		}
		if seenNodes[n.NodeID] {
			return fmt.Errorf("%w: duplicate node id %q", ErrManifestMismatch, n.NodeID)
		}
		seenNodes[n.NodeID] = true
		if n.ConfigHash == "" {
			return fmt.Errorf("%w: node %s config_hash missing", ErrManifestMismatch, n.NodeID)
		}
		if i == 0 {
			configHash = n.ConfigHash
		} else if n.ConfigHash != configHash {
			return fmt.Errorf("%w: config hash differs on node %s", ErrManifestMismatch, n.NodeID)
		}
		sorted := append([]Manifest(nil), n.Plugins...)
		sort.Slice(sorted, func(a, b int) bool { return sorted[a].Name < sorted[b].Name })
		for _, m := range sorted {
			if err := ValidateManifest(m); err != nil {
				return err
			}
		}
		for a := 1; a < len(sorted); a++ {
			if sorted[a].Name == sorted[a-1].Name {
				return fmt.Errorf("%w: duplicate plugin %q on node %s", ErrManifestMismatch, sorted[a].Name, n.NodeID)
			}
		}
		normalized := make([]Manifest, len(sorted))
		for a := range sorted {
			normalized[a] = canonicalManifest(sorted[a])
		}
		if i == 0 {
			baseline = normalized
			continue
		}
		if len(normalized) != len(baseline) {
			return fmt.Errorf("%w: plugin count differs on node %s", ErrManifestMismatch, n.NodeID)
		}
		for a := range normalized {
			if !reflect.DeepEqual(normalized[a], baseline[a]) {
				return fmt.Errorf("%w: plugin %q differs on node %s", ErrManifestMismatch, normalized[a].Name, n.NodeID)
			}
		}
	}
	return nil
}

func manifestHas(m Manifest, capName string) bool { return contains(m.Capabilities, capName) }

package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/WeaveryMC/loom/internal/coordinator"
)

const (
	defaultCheckIntervalMillis  = 2000
	defaultFailureThreshold     = 2
	defaultReadyTimeoutMillis   = 180000
	defaultCommandTimeoutMillis = 5000
	defaultActivationTtlMillis  = 30000
)

type NodeConfig struct {
	ID             string   `json:"id"`
	Check          []string `json:"check"`
	Start          []string `json:"start,omitempty"`
	ActivationFile string   `json:"activation_file,omitempty"`
}

type ExtraFootprint struct {
	X int `json:"x"`
	Z int `json:"z"`
}

type UnitConfig struct {
	Name            string           `json:"name"`
	Worlds          []string         `json:"worlds"`
	X               int              `json:"x"`
	Z               int              `json:"z"`
	ExtraFootprints []ExtraFootprint `json:"extra_footprints,omitempty"`
	Nodes           []NodeConfig     `json:"nodes"`
}

// Config describes one standby-managed Region footprint across worlds. Check
// commands must exit zero while the node is healthy; Start commands should
// launch the target server in the background and return once it is launched.
// Both accept argv arrays and may invoke remote commands (for example ssh).
type Config struct {
	MetadataPath           string       `json:"metadata_path"`
	CoordinatorNodeID      string       `json:"coordinator_node_id"`
	CheckIntervalMillis    int          `json:"check_interval_millis"`
	FailureThreshold       int          `json:"failure_threshold"`
	ReadyTimeoutMillis     int          `json:"ready_timeout_millis"`
	CommandTimeoutMillis   int          `json:"command_timeout_millis"`
	ActivationTtlMillis    int          `json:"activation_ttl_millis,omitempty"`
	ActivationSigningKey   string       `json:"activation_signing_key,omitempty"`
	ActivationSigningKeyID string       `json:"activation_signing_key_id,omitempty"`
	Units                  []UnitConfig `json:"units"`
}

type Supervisor struct {
	config        Config
	coordinator   *coordinator.Coordinator
	commandRunner func(context.Context, []string, time.Duration) error
	sleep         func(context.Context, time.Duration) error
	logf          func(string, ...any)
	failures      map[string]int
	firstFailure  map[string]time.Time
}

var activationSigningKeyIDPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)

// validateActivationSigning fails fast at startup when a configured signing key cannot be
// loaded or the key ID cannot be represented in the key=value token line.
func validateActivationSigning(config Config) error {
	if config.ActivationSigningKey != "" {
		if _, err := loadActivationSigningKey(config.ActivationSigningKey); err != nil {
			return err
		}
	}
	if config.ActivationSigningKeyID != "" && !activationSigningKeyIDPattern.MatchString(config.ActivationSigningKeyID) {
		return fmt.Errorf("activation_signing_key_id must match [A-Za-z0-9_.-]{1,64}")
	}
	return nil
}

func loadConfig(path string) (Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var config Config
	if err := decoder.Decode(&config); err != nil {
		return Config{}, fmt.Errorf("decode %s: %w", path, err)
	}
	applyDefaults(&config)
	if err := validateConfig(config); err != nil {
		return Config{}, err
	}
	if err := validateActivationSigning(config); err != nil {
		return Config{}, err
	}
	return config, nil
}

func applyDefaults(config *Config) {
	if config.CheckIntervalMillis <= 0 {
		config.CheckIntervalMillis = defaultCheckIntervalMillis
	}
	if config.FailureThreshold <= 0 {
		config.FailureThreshold = defaultFailureThreshold
	}
	if config.ReadyTimeoutMillis <= 0 {
		config.ReadyTimeoutMillis = defaultReadyTimeoutMillis
	}
	if config.CommandTimeoutMillis <= 0 {
		config.CommandTimeoutMillis = defaultCommandTimeoutMillis
	}
	if config.ActivationTtlMillis == 0 {
		config.ActivationTtlMillis = defaultActivationTtlMillis
	}
}

// configuredFootprints returns every footprint center (the unit footprint followed by
// its extra footprints) in the order they are moved during failover.
func configuredFootprints(unit UnitConfig) []ExtraFootprint {
	footprints := make([]ExtraFootprint, 0, 1+len(unit.ExtraFootprints))
	footprints = append(footprints, ExtraFootprint{X: unit.X, Z: unit.Z})
	footprints = append(footprints, unit.ExtraFootprints...)
	return footprints
}

// chebyshev returns the L-infinity distance between two footprint centers. Coordinator
// placements forbid different owners inside a 3x3 footprint plus a two-Region halo, so
// two separately movable 3x3 footprints need a center distance of at least five.
func chebyshev(first, second ExtraFootprint) int {
	dx := first.X - second.X
	if dx < 0 {
		dx = -dx
	}
	dz := first.Z - second.Z
	if dz < 0 {
		dz = -dz
	}
	if dx > dz {
		return dx
	}
	return dz
}

func worldsOverlap(first, second map[string]struct{}) bool {
	for world := range first {
		if _, exists := second[world]; exists {
			return true
		}
	}
	return false
}

func validateConfig(config Config) error {
	if strings.TrimSpace(config.MetadataPath) == "" {
		return errors.New("metadata_path is required")
	}
	if strings.TrimSpace(config.CoordinatorNodeID) == "" {
		return errors.New("coordinator_node_id is required")
	}
	if len(config.Units) == 0 {
		return errors.New("at least one failover unit is required")
	}
	if config.ActivationTtlMillis != 0 && (config.ActivationTtlMillis < 1000 || config.ActivationTtlMillis > 3600000) {
		return fmt.Errorf("activation_ttl_millis must be 1000..3600000 (got %d)", config.ActivationTtlMillis)
	}
	names := make(map[string]struct{}, len(config.Units))
	var configurations []struct {
		unit      string
		footprint ExtraFootprint
		worlds    map[string]struct{}
	}
	for _, unit := range config.Units {
		if strings.TrimSpace(unit.Name) == "" {
			return errors.New("unit name is required")
		}
		if _, exists := names[unit.Name]; exists {
			return fmt.Errorf("duplicate unit %q", unit.Name)
		}
		names[unit.Name] = struct{}{}
		if len(unit.Worlds) == 0 {
			return fmt.Errorf("unit %s requires at least one world", unit.Name)
		}
		worldSet := make(map[string]struct{}, len(unit.Worlds))
		for _, world := range unit.Worlds {
			worldSet[world] = struct{}{}
		}
		for _, footprint := range configuredFootprints(unit) {
			for _, existing := range configurations {
				// Placements are validated per world: units that never share a world cannot
				// collide even when they use the same footprint coordinates.
				if existing.unit != unit.Name && !worldsOverlap(existing.worlds, worldSet) {
					continue
				}
				if chebyshev(footprint, existing.footprint) < 5 {
					return fmt.Errorf("unit %s footprint %d,%d overlaps unit %s footprint %d,%d: "+
						"footprints of separately moving pieces must be at least five Regions apart",
						unit.Name, footprint.X, footprint.Z, existing.unit, existing.footprint.X, existing.footprint.Z)
				}
			}
			configurations = append(configurations, struct {
				unit      string
				footprint ExtraFootprint
				worlds    map[string]struct{}
			}{unit: unit.Name, footprint: footprint, worlds: worldSet})
		}
		if len(unit.Nodes) == 0 {
			return fmt.Errorf("unit %s requires at least one node", unit.Name)
		}
		ids := make(map[string]struct{}, len(unit.Nodes))
		for _, node := range unit.Nodes {
			if strings.TrimSpace(node.ID) == "" {
				return fmt.Errorf("unit %s has a node without an id", unit.Name)
			}
			if _, exists := ids[node.ID]; exists {
				return fmt.Errorf("unit %s has duplicate node %q", unit.Name, node.ID)
			}
			ids[node.ID] = struct{}{}
			if len(node.Check) == 0 {
				return fmt.Errorf("unit %s node %s requires a check command", unit.Name, node.ID)
			}
		}
	}
	return nil
}

func newSupervisor(ctx context.Context, config Config) (*Supervisor, error) {
	if err := validateConfig(config); err != nil {
		return nil, err
	}
	if err := validateActivationSigning(config); err != nil {
		return nil, err
	}
	store, err := coordinator.NewFileStore(config.MetadataPath)
	if err != nil {
		return nil, err
	}
	node, err := coordinator.Open(config.CoordinatorNodeID, store)
	if err != nil {
		return nil, err
	}
	metadata, err := store.Load(ctx)
	if err != nil {
		return nil, fmt.Errorf("load coordinator metadata: %w", err)
	}
	if metadata.State != coordinator.Leader || metadata.Leader != config.CoordinatorNodeID {
		return nil, fmt.Errorf("node %s is not the coordinator leader", config.CoordinatorNodeID)
	}
	return &Supervisor{
		config:        config,
		coordinator:   node,
		commandRunner: runCommand,
		sleep:         sleepContext,
		logf:          log.Printf,
		failures:      make(map[string]int),
		firstFailure:  make(map[string]time.Time),
	}, nil
}

func (supervisor *Supervisor) placementOwners(ctx context.Context) (map[string]string, error) {
	metadata, err := coordinator.LoadMetadata(supervisor.config.MetadataPath)
	if err != nil {
		return nil, err
	}
	if metadata.State != coordinator.Leader || metadata.Leader != supervisor.config.CoordinatorNodeID {
		return nil, fmt.Errorf("node %s is no longer the coordinator leader", supervisor.config.CoordinatorNodeID)
	}
	owners := make(map[string]string, len(supervisor.config.Units))
	for _, unit := range supervisor.config.Units {
		owner := ""
		for _, world := range unit.Worlds {
			worldOwner, ok := coordinator.FootprintOwner(metadata.Placements, world, unit.X, unit.Z)
			if !ok {
				return nil, fmt.Errorf("unit %s world %s footprint is not fully assigned", unit.Name, world)
			}
			if owner == "" {
				owner = worldOwner
			} else if owner != worldOwner {
				return nil, fmt.Errorf("unit %s has inconsistent owners across worlds", unit.Name)
			}
			for _, extra := range unit.ExtraFootprints {
				extraOwner, ok := coordinator.FootprintOwner(metadata.Placements, world, extra.X, extra.Z)
				if !ok {
					return nil, fmt.Errorf("unit %s world %s extra footprint %d,%d is not fully assigned",
						unit.Name, world, extra.X, extra.Z)
				}
				if extraOwner != worldOwner {
					return nil, fmt.Errorf("unit %s world %s extra footprint %d,%d is owned by %s, not %s",
						unit.Name, world, extra.X, extra.Z, extraOwner, worldOwner)
				}
			}
		}
		if _, _, err := unitNode(unit, owner); err != nil {
			return nil, err
		}
		owners[unit.Name] = owner
	}
	return owners, nil
}

func unitNode(unit UnitConfig, nodeID string) (NodeConfig, int, error) {
	for index, node := range unit.Nodes {
		if node.ID == nodeID {
			return node, index, nil
		}
	}
	return NodeConfig{}, -1, fmt.Errorf("placement owner %s is not configured for unit %s", nodeID, unit.Name)
}

type movedPlacement struct {
	world     string
	footprint ExtraFootprint
	state     coordinator.PlacementState
}

// rollbackMoved restores previously moved footprints in reverse order, including each
// footprint's pre-failover placement state.
func (supervisor *Supervisor) rollbackMoved(ctx context.Context, unit UnitConfig, previousOwner string,
	moved []movedPlacement) error {
	var failures []string
	for index := len(moved) - 1; index >= 0; index-- {
		rollbackState := moved[index].state
		if rollbackState == "" {
			rollbackState = coordinator.PlacementActive
		}
		if _, err := supervisor.coordinator.MoveFootprint(ctx, moved[index].world, moved[index].footprint.X,
			moved[index].footprint.Z, previousOwner, rollbackState); err != nil {
			supervisor.logf("rollback of unit %s world %s footprint %d,%d to %s failed: %v", unit.Name,
				moved[index].world, moved[index].footprint.X, moved[index].footprint.Z, previousOwner, err)
			failures = append(failures, err.Error())
		}
	}
	if len(failures) > 0 {
		return fmt.Errorf("rollback unit %s to %s failed: %s", unit.Name, previousOwner, strings.Join(failures, "; "))
	}
	return nil
}

// moveUnit moves every configured footprint of the unit to targetOwner and returns the
// pre-move state of each moved footprint so a later start/readiness failure can roll the
// whole unit back without losing planned/draining state. A failure while moving rolls back
// everything moved so far.
func (supervisor *Supervisor) moveUnit(ctx context.Context, unit UnitConfig, targetOwner,
	previousOwner string) ([]movedPlacement, error) {
	footprints := configuredFootprints(unit)
	started := time.Now()
	supervisor.logf("unit %s: move_unit_started target=%s footprints=%d", unit.Name, targetOwner, len(unit.Worlds)*len(footprints))
	previousStates := make(map[string]coordinator.PlacementState)
	if metadata, err := coordinator.LoadMetadata(supervisor.config.MetadataPath); err == nil {
		for _, world := range unit.Worlds {
			for _, current := range footprints {
				state := coordinator.PlacementActive
				for _, placement := range metadata.Placements {
					if placement.World == world && placement.X == current.X && placement.Z == current.Z {
						state = placement.State
						break
					}
				}
				previousStates[fmt.Sprintf("%s/%d/%d", world, current.X, current.Z)] = state
			}
		}
	}
	moved := make([]movedPlacement, 0, len(unit.Worlds)*len(footprints))
	for _, world := range unit.Worlds {
		for _, current := range footprints {
			previousState := previousStates[fmt.Sprintf("%s/%d/%d", world, current.X, current.Z)]
			if previousState == "" {
				previousState = coordinator.PlacementActive
			}
			footprintStarted := time.Now()
			if _, err := supervisor.coordinator.MoveFootprint(ctx, world, current.X, current.Z, targetOwner,
				coordinator.PlacementActive); err != nil {
				supervisor.logf("unit %s: move_footprint_failed world=%s footprint=%d,%d target=%s duration_ms=%d: %v",
					unit.Name, world, current.X, current.Z, targetOwner, time.Since(footprintStarted).Milliseconds(), err)
				if rollbackErr := supervisor.rollbackMoved(ctx, unit, previousOwner, moved); rollbackErr != nil {
					supervisor.logf("unit %s: %v", unit.Name, rollbackErr)
				}
				return nil, fmt.Errorf("move unit %s world %s footprint %d,%d to %s: %w", unit.Name, world,
					current.X, current.Z, targetOwner, err)
			}
			moved = append(moved, movedPlacement{world: world, footprint: current, state: previousState})
			supervisor.logf("unit %s: move_footprint_completed world=%s footprint=%d,%d target=%s duration_ms=%d",
				unit.Name, world, current.X, current.Z, targetOwner, time.Since(footprintStarted).Milliseconds())
		}
	}
	supervisor.logf("unit %s: move_unit_completed target=%s footprints=%d duration_ms=%d", unit.Name, targetOwner, len(moved), time.Since(started).Milliseconds())
	return moved, nil
}

func (supervisor *Supervisor) checkNode(ctx context.Context, node NodeConfig) error {
	timeout := time.Duration(supervisor.config.CommandTimeoutMillis) * time.Millisecond
	return supervisor.commandRunner(ctx, node.Check, timeout)
}

func (supervisor *Supervisor) waitReady(ctx context.Context, node NodeConfig) error {
	deadline := time.Now().Add(time.Duration(supervisor.config.ReadyTimeoutMillis) * time.Millisecond)
	poll := time.Duration(supervisor.config.CheckIntervalMillis) * time.Millisecond
	if poll <= 0 {
		poll = 500 * time.Millisecond
	}
	var lastErr error
	for {
		if err := supervisor.checkNode(ctx, node); err == nil {
			return nil
		} else {
			lastErr = err
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("node %s did not become healthy within %dms: %w", node.ID,
				supervisor.config.ReadyTimeoutMillis, lastErr)
		}
		if err := supervisor.sleep(ctx, poll); err != nil {
			return err
		}
	}
}

func (supervisor *Supervisor) failover(ctx context.Context, unit UnitConfig, currentIndex int, currentID string) error {
	failoverStarted := time.Now()
	for step := 1; step < len(unit.Nodes); step++ {
		candidate := unit.Nodes[(currentIndex+step)%len(unit.Nodes)]
		supervisor.logf("unit %s: trying standby %s (current %s)", unit.Name, candidate.ID, currentID)
		moveStarted := time.Now()
		moved, err := supervisor.moveUnit(ctx, unit, candidate.ID, currentID)
		moveDuration := time.Since(moveStarted).Milliseconds()
		if err != nil {
			supervisor.logf("unit %s: placement move to %s failed duration_ms=%d: %v", unit.Name, candidate.ID, moveDuration, err)
			continue
		}
		timeout := time.Duration(supervisor.config.CommandTimeoutMillis) * time.Millisecond
		activationFile := ""
		if candidate.ActivationFile != "" {
			written, writeErr := supervisor.writeActivationToken(unit, candidate)
			if writeErr != nil {
				supervisor.logf("unit %s: activation_token_failed node=%s: %v", unit.Name, candidate.ID, writeErr)
				if rollbackErr := supervisor.rollbackMoved(ctx, unit, currentID, moved); rollbackErr != nil {
					supervisor.logf("unit %s: rollback to %s failed: %v", unit.Name, currentID, rollbackErr)
				}
				continue
			}
			activationFile = written
			supervisor.logf("unit %s: activation_token_written node=%s file=%s", unit.Name, candidate.ID, activationFile)
		}
		// The token is published before the start command so an asynchronous start that waits
		// for the standby gate cannot deadlock; the gate waits independently for readiness.
		startDuration := int64(0)
		if len(candidate.Start) > 0 {
			startStarted := time.Now()
			supervisor.logf("unit %s: start_issued node=%s", unit.Name, candidate.ID)
			err := supervisor.commandRunner(ctx, candidate.Start, timeout)
			startDuration = time.Since(startStarted).Milliseconds()
			if err != nil {
				supervisor.logf("unit %s: start_returned node=%s ok=false duration_ms=%d", unit.Name, candidate.ID, startDuration)
				supervisor.logf("unit %s: start command for %s failed: %v", unit.Name, candidate.ID, err)
				supervisor.removeActivationToken(unit, candidate, activationFile)
				if rollbackErr := supervisor.rollbackMoved(ctx, unit, currentID, moved); rollbackErr != nil {
					supervisor.logf("unit %s: rollback to %s failed: %v", unit.Name, currentID, rollbackErr)
				}
				continue
			}
			supervisor.logf("unit %s: start_returned node=%s ok=true duration_ms=%d", unit.Name, candidate.ID, startDuration)
		}
		readyStarted := time.Now()
		if err := supervisor.waitReady(ctx, candidate); err != nil {
			supervisor.removeActivationToken(unit, candidate, activationFile)
			supervisor.logf("unit %s: ready_observed node=%s ok=false duration_ms=%d", unit.Name, candidate.ID, time.Since(readyStarted).Milliseconds())
			supervisor.logf("unit %s: standby %s not ready: %v", unit.Name, candidate.ID, err)
			if rollbackErr := supervisor.rollbackMoved(ctx, unit, currentID, moved); rollbackErr != nil {
				supervisor.logf("unit %s: rollback to %s failed: %v", unit.Name, currentID, rollbackErr)
			}
			continue
		}
		readyDuration := time.Since(readyStarted).Milliseconds()
		supervisor.logf("unit %s: ready_observed node=%s ok=true duration_ms=%d", unit.Name, candidate.ID, readyDuration)
		supervisor.logf("unit %s: failed over from %s to %s total_ms=%d move_ms=%d start_ms=%d ready_ms=%d",
			unit.Name, currentID, candidate.ID, time.Since(failoverStarted).Milliseconds(), moveDuration, startDuration, readyDuration)
		supervisor.removeActivationToken(unit, candidate, activationFile)
		return nil
	}
	return fmt.Errorf("unit %s: no standby became ready", unit.Name)
}

// removeActivationToken deletes an unused activation token before rollback or after a standby
// became ready. A token already consumed by the standby gate is already gone (no error).
func (supervisor *Supervisor) removeActivationToken(unit UnitConfig, candidate NodeConfig, path string) {
	if path == "" {
		return
	}
	if err := os.Remove(path); err == nil {
		supervisor.logf("unit %s: activation_token_removed node=%s file=%s", unit.Name, candidate.ID, path)
	} else if !os.IsNotExist(err) {
		supervisor.logf("unit %s: activation_token_remove_failed node=%s file=%s: %v", unit.Name, candidate.ID, path, err)
	}
}

// writeActivationToken publishes a one-time standby activation token after placement has been
// moved to the candidate and its start command (if any) succeeded. It is written atomically
// next to the path configured on the standby node and is consumed by LoomStandbyGate. The
// token binds the candidate node ID, unit, the current maximum placement generation of the
// unit main/extra footprints, a random nonce and a short TTL; placement/lease authority is
// still enforced by the standby restore path after activation (expected_lease_epoch is left
// to the authority). On readiness failure the token is removed before rollback.
func (supervisor *Supervisor) writeActivationToken(unit UnitConfig, candidate NodeConfig) (string, error) {
	metadata, err := coordinator.LoadMetadata(supervisor.config.MetadataPath)
	if err != nil {
		return "", fmt.Errorf("load metadata for activation token: %w", err)
	}
	var generation uint64
	for _, world := range unit.Worlds {
		for _, center := range configuredFootprints(unit) {
			for dx := -1; dx <= 1; dx++ {
				for dz := -1; dz <= 1; dz++ {
					found := false
					for _, placement := range metadata.Placements {
						if placement.World == world && placement.X == center.X+dx && placement.Z == center.Z+dz {
							if placement.OwnerNodeID != candidate.ID {
								return "", fmt.Errorf("activation placement %s/%d/%d owner=%s, want %s",
									world, placement.X, placement.Z, placement.OwnerNodeID, candidate.ID)
							}
							if placement.Generation > generation {
								generation = placement.Generation
							}
							found = true
							break
						}
					}
					if !found {
						return "", fmt.Errorf("activation placement %s/%d/%d missing", world, center.X+dx, center.Z+dz)
					}
				}
			}
		}
	}
	if generation == 0 {
		return "", errors.New("activation token requires a moved placement generation")
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", fmt.Errorf("activation nonce: %w", err)
	}
	ttl := supervisor.config.ActivationTtlMillis
	if ttl <= 0 {
		ttl = defaultActivationTtlMillis
	}
	issuedAt := time.Now().UnixMilli()
	var content string
	if supervisor.config.ActivationSigningKey != "" {
		key, err := loadActivationSigningKey(supervisor.config.ActivationSigningKey)
		if err != nil {
			return "", err
		}
		keyID := supervisor.config.ActivationSigningKeyID
		if keyID == "" {
			keyID = "default"
		}
		// The canonical signed payload is exactly these fields, in this order, prefixed
		// by the domain separator; key_id/signature are appended outside the signature.
		signedFields := fmt.Sprintf("protocol_version=2\nnode_id=%s\nowner_node_id=%s\nunit=%s\nplacement_generation=%d\nexpected_lease_epoch=0\nactivation_nonce=%x\nissued_at_ms=%d\nttl_ms=%d\ncoordinator_node_id=%s\nplacement_revision=%s\nauthority_epoch=0\n",
			candidate.ID, candidate.ID, unit.Name, generation, nonce, issuedAt, ttl,
			supervisor.config.CoordinatorNodeID, metadata.Checksum)
		signature := ed25519.Sign(key, []byte("loom-standby-activation-v2\n"+signedFields))
		content = signedFields + fmt.Sprintf("key_id=%s\nsignature=%x\n", keyID, signature)
	} else {
		// Legacy unsigned prototype token (v1); keep for deployments that have not
		// enabled activation_signing_key yet.
		content = fmt.Sprintf("protocol_version=1\nnode_id=%s\nowner_node_id=%s\nunit=%s\nplacement_generation=%d\nexpected_lease_epoch=0\nactivation_nonce=%x\nissued_at_ms=%d\nttl_ms=%d\n",
			candidate.ID, candidate.ID, unit.Name, generation, nonce, issuedAt, ttl)
	}
	directory := filepath.Dir(candidate.ActivationFile)
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return "", fmt.Errorf("create activation token directory: %w", err)
	}
	temporary, err := os.CreateTemp(directory, ".loom-activation-*")
	if err != nil {
		return "", fmt.Errorf("create activation token: %w", err)
	}
	temporaryName := temporary.Name()
	defer os.Remove(temporaryName)
	if err := temporary.Chmod(0o600); err != nil {
		_ = temporary.Close()
		return "", fmt.Errorf("chmod activation token: %w", err)
	}
	if _, err := temporary.WriteString(content); err != nil {
		_ = temporary.Close()
		return "", fmt.Errorf("write activation token: %w", err)
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return "", fmt.Errorf("sync activation token: %w", err)
	}
	if err := temporary.Close(); err != nil {
		return "", fmt.Errorf("close activation token: %w", err)
	}
	if err := os.Rename(temporaryName, candidate.ActivationFile); err != nil {
		return "", fmt.Errorf("publish activation token: %w", err)
	}
	if directoryHandle, err := os.Open(directory); err == nil {
		_ = directoryHandle.Sync()
		_ = directoryHandle.Close()
	}
	return candidate.ActivationFile, nil
}

// loadActivationSigningKey reads a base64-encoded Ed25519 seed (32 bytes) or private key
// (64 bytes) used to sign v2 standby activation tokens.
func loadActivationSigningKey(path string) (ed25519.PrivateKey, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read activation signing key: %w", err)
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil {
		return nil, fmt.Errorf("decode activation signing key: %w", err)
	}
	switch len(decoded) {
	case ed25519.SeedSize:
		return ed25519.NewKeyFromSeed(decoded), nil
	case ed25519.PrivateKeySize:
		return ed25519.PrivateKey(decoded), nil
	default:
		return nil, fmt.Errorf("activation signing key must be base64 of a %d-byte seed or %d-byte private key, got %d bytes",
			ed25519.SeedSize, ed25519.PrivateKeySize, len(decoded))
	}
}

func (supervisor *Supervisor) tick(ctx context.Context) error {
	owners, err := supervisor.placementOwners(ctx)
	if err != nil {
		return err
	}
	for _, unit := range supervisor.config.Units {
		currentID := owners[unit.Name]
		node, currentIndex, err := unitNode(unit, currentID)
		if err != nil {
			return err
		}
		// Measure the health-check latency separately from the failure window. A
		// healthy check has no failure onset to report; failures record how long
		// the check took and how long it has been since the first failed check, so
		// detection latency is not confused with the fixed check interval.
		checkStarted := time.Now()
		checkErr := supervisor.checkNode(ctx, node)
		checkDuration := time.Since(checkStarted).Milliseconds()
		if checkErr == nil {
			supervisor.failures[unit.Name] = 0
			delete(supervisor.firstFailure, unit.Name)
			continue
		}
		supervisor.failures[unit.Name]++
		if supervisor.firstFailure == nil {
			supervisor.firstFailure = make(map[string]time.Time)
		}
		first, seen := supervisor.firstFailure[unit.Name]
		if !seen {
			first = checkStarted
			supervisor.firstFailure[unit.Name] = first
		}
		sinceFirst := time.Since(first).Milliseconds()
		threshold := supervisor.config.FailureThreshold
		if supervisor.failures[unit.Name] < threshold {
			supervisor.logf("unit %s: owner %s unhealthy (%d/%d) check_ms=%d since_first_ms=%d: %v",
				unit.Name, currentID, supervisor.failures[unit.Name], threshold, checkDuration, sinceFirst, checkErr)
			continue
		}
		supervisor.logf("unit %s: owner %s unhealthy (%d/%d); starting failover check_ms=%d since_first_ms=%d: %v",
			unit.Name, currentID, supervisor.failures[unit.Name], threshold, checkDuration, sinceFirst, checkErr)
		failoverStarted := time.Now()
		if err := supervisor.failover(ctx, unit, currentIndex, currentID); err != nil {
			supervisor.logf("unit %s: failover failed total_ms=%d: %v", unit.Name, time.Since(failoverStarted).Milliseconds(), err)
		}
		supervisor.failures[unit.Name] = 0
		delete(supervisor.firstFailure, unit.Name)
	}
	return nil
}

func (supervisor *Supervisor) loop(ctx context.Context) error {
	interval := time.Duration(supervisor.config.CheckIntervalMillis) * time.Millisecond
	for {
		if err := supervisor.tick(ctx); err != nil {
			supervisor.logf("monitor tick failed: %v", err)
		}
		if err := supervisor.sleep(ctx, interval); err != nil {
			return err
		}
	}
}

func runCommand(ctx context.Context, argv []string, timeout time.Duration) error {
	if len(argv) == 0 {
		return nil
	}
	commandContext, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	command := exec.CommandContext(commandContext, argv[0], argv[1:]...)
	var output limitedBuffer
	command.Stdout = &output
	command.Stderr = &output
	if err := command.Run(); err != nil {
		if commandContext.Err() != nil {
			return fmt.Errorf("command %q: %w", strings.Join(argv, " "), commandContext.Err())
		}
		return fmt.Errorf("command %q: %w: %s", strings.Join(argv, " "), err, strings.TrimSpace(output.String()))
	}
	return nil
}

type limitedBuffer struct {
	bytes.Buffer
}

func (buffer *limitedBuffer) Write(data []byte) (int, error) {
	const limit = 4096
	if buffer.Len() < limit {
		remaining := limit - buffer.Len()
		if len(data) > remaining {
			data = data[:remaining]
		}
		_, _ = buffer.Buffer.Write(data)
	}
	return len(data), nil
}

func sleepContext(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	configPath := flag.String("config", "", "failover supervisor JSON config")
	once := flag.Bool("once", false, "run one monitoring pass and exit")
	flag.Parse()
	if *configPath == "" {
		log.Fatal("--config is required")
	}
	if flag.NArg() != 0 {
		log.Fatal("loom-failover accepts flags only")
	}
	if absolute, err := filepath.Abs(*configPath); err == nil {
		*configPath = absolute
	}
	config, err := loadConfig(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	supervisor, err := newSupervisor(ctx, config)
	if err != nil {
		log.Fatal(err)
	}
	if *once {
		if err := supervisor.tick(ctx); err != nil {
			log.Fatal(err)
		}
		return
	}
	if err := supervisor.loop(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

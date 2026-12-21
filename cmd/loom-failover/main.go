package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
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
)

type NodeConfig struct {
	ID    string   `json:"id"`
	Check []string `json:"check"`
	Start []string `json:"start,omitempty"`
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
	MetadataPath         string       `json:"metadata_path"`
	CoordinatorNodeID    string       `json:"coordinator_node_id"`
	CheckIntervalMillis  int          `json:"check_interval_millis"`
	FailureThreshold     int          `json:"failure_threshold"`
	ReadyTimeoutMillis   int          `json:"ready_timeout_millis"`
	CommandTimeoutMillis int          `json:"command_timeout_millis"`
	Units                []UnitConfig `json:"units"`
}

type Supervisor struct {
	config        Config
	coordinator   *coordinator.Coordinator
	commandRunner func(context.Context, []string, time.Duration) error
	sleep         func(context.Context, time.Duration) error
	logf          func(string, ...any)
	failures      map[string]int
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
	names := make(map[string]struct{}, len(config.Units))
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
		seenFootprints := map[ExtraFootprint]struct{}{{X: unit.X, Z: unit.Z}: {}}
		for _, extra := range unit.ExtraFootprints {
			if _, exists := seenFootprints[extra]; exists {
				return fmt.Errorf("unit %s has duplicate footprint %d,%d", unit.Name, extra.X, extra.Z)
			}
			seenFootprints[extra] = struct{}{}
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

func (supervisor *Supervisor) moveUnit(ctx context.Context, unit UnitConfig, targetOwner, previousOwner string) error {
	type footprint struct {
		x int
		z int
	}
	footprints := make([]footprint, 0, 1+len(unit.ExtraFootprints))
	footprints = append(footprints, footprint{x: unit.X, z: unit.Z})
	for _, extra := range unit.ExtraFootprints {
		footprints = append(footprints, footprint{x: extra.X, z: extra.Z})
	}
	type movedFootprint struct {
		world string
		footprint
	}
	moved := make([]movedFootprint, 0, len(unit.Worlds)*len(footprints))
	for _, world := range unit.Worlds {
		for _, current := range footprints {
			if _, err := supervisor.coordinator.MoveFootprint(ctx, world, current.x, current.z, targetOwner,
				coordinator.PlacementActive); err != nil {
				for index := len(moved) - 1; index >= 0; index-- {
					if _, rollbackErr := supervisor.coordinator.MoveFootprint(ctx, moved[index].world,
						moved[index].x, moved[index].z, previousOwner, coordinator.PlacementActive); rollbackErr != nil {
						supervisor.logf("rollback of unit %s world %s footprint %d,%d to %s failed: %v", unit.Name,
							moved[index].world, moved[index].x, moved[index].z, previousOwner, rollbackErr)
					}
				}
				return fmt.Errorf("move unit %s world %s footprint %d,%d to %s: %w", unit.Name, world,
					current.x, current.z, targetOwner, err)
			}
			moved = append(moved, movedFootprint{world: world, footprint: current})
		}
	}
	return nil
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
	for step := 1; step < len(unit.Nodes); step++ {
		candidate := unit.Nodes[(currentIndex+step)%len(unit.Nodes)]
		supervisor.logf("unit %s: trying standby %s (current %s)", unit.Name, candidate.ID, currentID)
		if err := supervisor.moveUnit(ctx, unit, candidate.ID, currentID); err != nil {
			supervisor.logf("unit %s: placement move to %s failed: %v", unit.Name, candidate.ID, err)
			continue
		}
		timeout := time.Duration(supervisor.config.CommandTimeoutMillis) * time.Millisecond
		if len(candidate.Start) > 0 {
			if err := supervisor.commandRunner(ctx, candidate.Start, timeout); err != nil {
				supervisor.logf("unit %s: start command for %s failed: %v", unit.Name, candidate.ID, err)
				if rollbackErr := supervisor.moveUnit(ctx, unit, currentID, candidate.ID); rollbackErr != nil {
					supervisor.logf("unit %s: rollback to %s failed: %v", unit.Name, currentID, rollbackErr)
				}
				continue
			}
		}
		if err := supervisor.waitReady(ctx, candidate); err != nil {
			supervisor.logf("unit %s: standby %s not ready: %v", unit.Name, candidate.ID, err)
			if rollbackErr := supervisor.moveUnit(ctx, unit, currentID, candidate.ID); rollbackErr != nil {
				supervisor.logf("unit %s: rollback to %s failed: %v", unit.Name, currentID, rollbackErr)
			}
			continue
		}
		supervisor.logf("unit %s: failed over from %s to %s", unit.Name, currentID, candidate.ID)
		return nil
	}
	return fmt.Errorf("unit %s: no standby became ready", unit.Name)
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
		if err := supervisor.checkNode(ctx, node); err == nil {
			supervisor.failures[unit.Name] = 0
			continue
		} else {
			supervisor.failures[unit.Name]++
			threshold := supervisor.config.FailureThreshold
			if supervisor.failures[unit.Name] < threshold {
				supervisor.logf("unit %s: owner %s unhealthy (%d/%d): %v", unit.Name, currentID,
					supervisor.failures[unit.Name], threshold, err)
				continue
			}
			supervisor.logf("unit %s: owner %s unhealthy (%d/%d); starting failover: %v", unit.Name,
				currentID, supervisor.failures[unit.Name], threshold, err)
			if err := supervisor.failover(ctx, unit, currentIndex, currentID); err != nil {
				supervisor.logf("unit %s: failover failed: %v", unit.Name, err)
			}
			supervisor.failures[unit.Name] = 0
		}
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

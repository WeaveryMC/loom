package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"

	"github.com/WeaveryMC/loom/internal/coordinator"
	"github.com/WeaveryMC/loom/internal/roles"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(arguments []string) error {
	if len(arguments) == 0 {
		return errors.New("usage: loom-coordinator <init|status|update|set-placement|move-footprint|backup|restore|promote|prepare|join|activate|complete|abort|serve-region-authority|backup-player-sessions|verify-player-sessions|restore-player-sessions> [options]")
	}
	command := arguments[0]
	switch command {
	case "serve-region-authority":
		return runRegionAuthority(arguments[1:])
	case "backup-player-sessions":
		return runBackupPlayerSessions(arguments[1:])
	case "verify-player-sessions":
		return runVerifyPlayerSessions(arguments[1:])
	case "restore-player-sessions":
		return runRestorePlayerSessions(arguments[1:])
	}
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	nodeID := flags.String("node-id", "", "stable node ID")
	storePath := flags.String("store", "", "metadata store path")
	configPath := flags.String("config", "", "desired role configuration")
	backupPath := flags.String("out", "", "backup or migration output path")
	restorePath := flags.String("in", "", "backup input path")
	target := flags.String("target", "", "migration target node ID")
	migrationPath := flags.String("migration", "", "migration file path")
	placementWorld := flags.String("world", "", "placement world")
	placementX := flags.Int("x", 0, "placement Region X")
	placementZ := flags.Int("z", 0, "placement Region Z")
	placementOwner := flags.String("owner", "", "placement owner node ID")
	placementGeneration := flags.Uint64("generation", 0, "placement generation")
	placementState := flags.String("state", string(coordinator.PlacementPlanned), "placement state")
	if err := flags.Parse(arguments[1:]); err != nil {
		return err
	}
	if *nodeID == "" || *storePath == "" {
		return errors.New("--node-id and --store are required")
	}
	store, err := coordinator.NewFileStore(*storePath)
	if err != nil {
		return err
	}
	var node *coordinator.Coordinator
	if command == "init" {
		node, err = coordinator.Initialize(*nodeID, store)
	} else {
		node, err = coordinator.Open(*nodeID, store)
	}
	if err != nil {
		return err
	}
	ctx := context.Background()

	switch command {
	case "init", "status":
		return writeStatus(node)
	case "update":
		if *configPath == "" {
			return errors.New("--config is required")
		}
		desired, err := roles.LoadDesiredState(*configPath)
		if err != nil {
			return err
		}
		if err := node.Update(ctx, desired); err != nil {
			return err
		}
		return writeStatus(node)
	case "set-placement":
		if *placementWorld == "" || *placementOwner == "" {
			return errors.New("--world and --owner are required")
		}
		if _, err := node.UpdatePlacement(ctx, coordinator.Placement{
			World: *placementWorld, X: *placementX, Z: *placementZ, OwnerNodeID: *placementOwner,
			Generation: *placementGeneration, State: coordinator.PlacementState(*placementState),
		}); err != nil {
			return err
		}
		return writeStatus(node)
	case "move-footprint":
		if *placementWorld == "" || *placementOwner == "" {
			return errors.New("--world and --owner are required")
		}
		if _, err := node.MoveFootprint(ctx, *placementWorld, *placementX, *placementZ, *placementOwner,
			coordinator.PlacementState(*placementState)); err != nil {
			return err
		}
		return writeStatus(node)
	case "backup":
		if *backupPath == "" {
			return errors.New("--out is required")
		}
		return node.Backup(ctx, *backupPath)
	case "restore":
		if *restorePath == "" {
			return errors.New("--in is required")
		}
		if err := node.Restore(ctx, *restorePath); err != nil {
			return err
		}
		return writeStatus(node)
	case "promote":
		if err := node.Promote(ctx); err != nil {
			return err
		}
		return writeStatus(node)
	case "prepare":
		if *target == "" || *backupPath == "" {
			return errors.New("--target and --out are required")
		}
		migration, err := node.PrepareMigration(ctx, *target)
		if err != nil {
			return err
		}
		if err := coordinator.WriteMigration(*backupPath, migration); err != nil {
			return err
		}
		return writeJSON(migration)
	case "join":
		migration, err := coordinator.ReadMigration(*migrationPath)
		if err != nil {
			return err
		}
		if err := node.JoinMigration(ctx, migration); err != nil {
			return err
		}
		return writeStatus(node)
	case "activate":
		migration, err := coordinator.ReadMigration(*migrationPath)
		if err != nil {
			return err
		}
		migration, err = node.ActivateMigration(ctx, migration)
		if err != nil {
			return err
		}
		if err := coordinator.WriteMigration(*migrationPath, migration); err != nil {
			return err
		}
		return writeJSON(migration)
	case "complete":
		migration, err := coordinator.ReadMigration(*migrationPath)
		if err != nil {
			return err
		}
		if err := node.CompleteMigration(ctx, migration); err != nil {
			return err
		}
		return writeStatus(node)
	case "abort":
		migration, err := coordinator.ReadMigration(*migrationPath)
		if err != nil {
			return err
		}
		if err := node.AbortMigration(ctx, migration); err != nil {
			return err
		}
		return writeStatus(node)
	default:
		return fmt.Errorf("unknown command %q", command)
	}
}

func writeStatus(node *coordinator.Coordinator) error {
	status, err := node.Status(context.Background())
	if err != nil {
		return err
	}
	return writeJSON(status)
}

func writeJSON(value any) error {
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

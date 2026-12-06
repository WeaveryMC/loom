package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(arguments []string) error {
	if len(arguments) == 0 {
		return errors.New("usage: loom-region <acquire|write|read|begin-transfer|join-transfer|activate-transfer|complete-transfer|abort-transfer|status> --node-id <id> --store <dir> --region <world:x:z> [options]")
	}
	command := arguments[0]
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	nodeID := flags.String("node-id", "", "stable node ID")
	storePath := flags.String("store", "", "region store directory")
	regionText := flags.String("region", "", "region in world:x:z form")
	lease := flags.Duration("lease", time.Minute, "ownership lease duration")
	key := flags.String("key", "", "chunk key")
	data := flags.String("data", "", "chunk data")
	target := flags.String("target", "", "transfer target node ID")
	migrationPath := flags.String("migration", "", "transfer file path")
	out := flags.String("out", "", "transfer output path")
	if err := flags.Parse(arguments[1:]); err != nil {
		return err
	}
	if *nodeID == "" || *storePath == "" || *regionText == "" {
		return errors.New("--node-id, --store and --region are required")
	}
	id, err := parseRegion(*regionText)
	if err != nil {
		return err
	}
	store, err := region.NewFileStore(*storePath)
	if err != nil {
		return err
	}
	worker, err := region.NewWorker(*nodeID, store)
	if err != nil {
		return err
	}
	ctx := context.Background()

	switch command {
	case "acquire":
		snapshot, err := worker.Acquire(ctx, id, *lease)
		if err != nil {
			return err
		}
		return writeJSON(snapshot)
	case "write":
		update, err := worker.Write(ctx, id, *key, []byte(*data))
		if err != nil {
			return err
		}
		return writeJSON(update)
	case "read":
		data, err := worker.ReadChunk(ctx, id, *key)
		if err != nil {
			return err
		}
		return writeJSON(map[string]any{"key": *key, "data": string(data)})
	case "begin-transfer":
		if *target == "" || *out == "" {
			return errors.New("--target and --out are required")
		}
		transfer, err := worker.BeginTransfer(ctx, id, *target, *lease)
		if err != nil {
			return err
		}
		if err := region.WriteTransfer(*out, transfer); err != nil {
			return err
		}
		return writeJSON(transfer)
	case "join-transfer":
		transfer, err := region.ReadTransfer(*migrationPath)
		if err != nil {
			return err
		}
		if err := worker.JoinTransfer(ctx, transfer); err != nil {
			return err
		}
		return writeStatus(worker, id)
	case "activate-transfer":
		transfer, err := region.ReadTransfer(*migrationPath)
		if err != nil {
			return err
		}
		transfer, err = worker.ActivateTransfer(ctx, transfer)
		if err != nil {
			return err
		}
		if err := region.WriteTransfer(*migrationPath, transfer); err != nil {
			return err
		}
		return writeJSON(transfer)
	case "complete-transfer":
		transfer, err := region.ReadTransfer(*migrationPath)
		if err != nil {
			return err
		}
		if err := worker.CompleteTransfer(ctx, transfer); err != nil {
			return err
		}
		return writeStatus(worker, id)
	case "abort-transfer":
		transfer, err := region.ReadTransfer(*migrationPath)
		if err != nil {
			return err
		}
		if err := worker.AbortTransfer(ctx, transfer); err != nil {
			return err
		}
		return writeStatus(worker, id)
	case "status":
		return writeStatus(worker, id)
	default:
		return fmt.Errorf("unknown command %q", command)
	}
}

func parseRegion(value string) (region.ID, error) {
	parts := strings.Split(value, ":")
	if len(parts) != 3 {
		return region.ID{}, errors.New("region must be in world:x:z form")
	}
	x, err := strconv.Atoi(parts[1])
	if err != nil {
		return region.ID{}, fmt.Errorf("parse region x: %w", err)
	}
	z, err := strconv.Atoi(parts[2])
	if err != nil {
		return region.ID{}, fmt.Errorf("parse region z: %w", err)
	}
	return region.ID{World: parts[0], X: x, Z: z}, nil
}

func writeStatus(worker *region.Worker, id region.ID) error {
	snapshot, err := worker.Snapshot(context.Background(), id)
	if err != nil {
		return err
	}
	return writeJSON(snapshot)
}

func writeJSON(value any) error {
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

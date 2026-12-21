package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/WeaveryMC/loom/internal/roles"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(arguments []string) error {
	if len(arguments) > 0 && arguments[0] == "serve" {
		return runServe(arguments[1:])
	}
	if len(arguments) == 0 || arguments[0] != "plan" {
		return errors.New("usage: loom-agent plan --config <desired.json> [--current <snapshot.json>] [--at <RFC3339>] | loom-agent serve --identity ... --node-id ... --unit ... --activation-file ... --state-dir ... --coordinator-node-id ... --trust-key ... --coordinator-peer ...")
	}
	flags := flag.NewFlagSet("plan", flag.ContinueOnError)
	configPath := flags.String("config", "", "desired role configuration")
	currentPath := flags.String("current", "", "optional accepted snapshot")
	at := flags.String("at", "", "evaluation time in RFC3339 format")
	if err := flags.Parse(arguments[1:]); err != nil {
		return err
	}
	if *configPath == "" {
		return errors.New("--config is required")
	}

	now := time.Now()
	if *at != "" {
		parsed, err := time.Parse(time.RFC3339, *at)
		if err != nil {
			return fmt.Errorf("parse --at: %w", err)
		}
		now = parsed
	}
	desired, err := roles.LoadDesiredState(*configPath)
	if err != nil {
		return err
	}
	current := roles.Snapshot{}
	if *currentPath != "" {
		current, err = roles.LoadSnapshot(*currentPath)
		if err != nil {
			return err
		}
	}

	executor := new(roles.DryRunExecutor)
	reconciler, err := roles.NewReconciler(current, executor)
	if err != nil {
		return err
	}
	operations, err := reconciler.Reconcile(context.Background(), desired, now)
	if err != nil {
		return err
	}
	return writeJSON(map[string]any{
		"dry_run":            true,
		"evaluated_at":       now.UTC(),
		"operations":         operations,
		"resulting_snapshot": reconciler.Snapshot(),
		"effects": map[string]any{
			"started": executor.Started,
			"stopped": executor.Stopped,
		},
	})
}

func writeJSON(value any) error {
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

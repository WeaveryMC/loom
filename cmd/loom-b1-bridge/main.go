package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/WeaveryMC/loom/internal/b4bridge"
)

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: loom-b1-bridge serve --config <path> | peer-id --identity <path>")
	}
	switch args[0] {
	case "peer-id":
		fs := flag.NewFlagSet("loom-b1-bridge peer-id", flag.ContinueOnError)
		fs.SetOutput(stderr)
		identity := fs.String("identity", "", "bridge libp2p identity key path")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if *identity == "" {
			return errors.New("peer-id requires --identity")
		}
		id, err := b4bridge.LoadPeerID(*identity)
		if err != nil {
			return err
		}
		fmt.Fprintf(stdout, "B1_BRIDGE_PEER %s\n", id)
		return nil
	case "serve":
		fs := flag.NewFlagSet("loom-b1-bridge serve", flag.ContinueOnError)
		fs.SetOutput(stderr)
		configPath := fs.String("config", "", "lab bridge JSON config")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		cfg, err := b4bridge.LoadConfig(*configPath)
		if err != nil {
			return err
		}
		bridge, err := b4bridge.Start(cfg)
		if err != nil {
			return err
		}
		defer func() { _ = bridge.Close() }()
		raw, err := json.Marshal(bridge.Ready())
		if err != nil {
			return err
		}
		fmt.Fprintf(stdout, "B1_BRIDGE_READY %s\n", raw)
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		select {
		case <-ctx.Done():
			return nil
		case err := <-bridge.ServeError():
			if err != nil {
				return fmt.Errorf("b4bridge server: %w", err)
			}
			return nil
		}
	default:
		return errors.New("usage: loom-b1-bridge serve --config <path> | peer-id --identity <path>")
	}
}

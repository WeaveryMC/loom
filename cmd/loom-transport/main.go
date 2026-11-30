package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/WeaveryMC/loom/internal/benchmark"
	"github.com/WeaveryMC/loom/internal/transport"
)

type addressFlags []string

func (addresses *addressFlags) String() string {
	return strings.Join(*addresses, ",")
}

func (addresses *addressFlags) Set(value string) error {
	if value == "" {
		return errors.New("listen address cannot be empty")
	}
	*addresses = append(*addresses, value)
	return nil
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(arguments []string) error {
	if len(arguments) == 0 {
		return errors.New("usage: loom-transport <id|listen|ping> [options]")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	switch arguments[0] {
	case "id":
		flags := flag.NewFlagSet("id", flag.ContinueOnError)
		identity := flags.String("identity", ".loom/identity.key", "identity key path")
		if err := flags.Parse(arguments[1:]); err != nil {
			return err
		}
		key, err := transport.LoadOrCreateIdentity(*identity)
		if err != nil {
			return err
		}
		id, err := transport.NodeIDFromIdentity(key)
		if err != nil {
			return err
		}
		return writeJSON(map[string]string{"node_id": id})

	case "listen":
		flags := flag.NewFlagSet("listen", flag.ContinueOnError)
		identity := flags.String("identity", ".loom/identity.key", "identity key path")
		var addresses addressFlags
		flags.Var(&addresses, "listen", "multiaddress to listen on; repeat for multiple addresses")
		if err := flags.Parse(arguments[1:]); err != nil {
			return err
		}
		node, err := transport.NewLibp2p(ctx, transport.Config{
			IdentityPath: *identity, ListenAddresses: addresses,
		})
		if err != nil {
			return err
		}
		defer node.Close()
		if err := writeJSON(map[string]any{
			"node_id": node.NodeID(), "listen_addresses": node.ListenAddresses(),
		}); err != nil {
			return err
		}
		<-ctx.Done()
		return nil

	case "ping":
		flags := flag.NewFlagSet("ping", flag.ContinueOnError)
		identity := flags.String("identity", ".loom/ping.key", "identity key path")
		target := flags.String("peer", "", "full peer multiaddress including /p2p/<node-id>")
		count := flags.Int("count", 10, "number of pings, from 1 to 1000")
		interval := flags.Duration("interval", 500*time.Millisecond, "delay between pings")
		timeout := flags.Duration("timeout", 3*time.Second, "timeout per ping")
		errorDetails := flags.Bool("error-details", false, "include raw errors that may contain private addresses")
		if err := flags.Parse(arguments[1:]); err != nil {
			return err
		}
		node, err := transport.NewLibp2p(ctx, transport.Config{IdentityPath: *identity})
		if err != nil {
			return err
		}
		defer node.Close()
		report, err := benchmark.Measure(ctx, node, benchmark.Options{
			Target: *target, Count: *count, Interval: *interval, Timeout: *timeout,
			IncludeErrorDetails: *errorDetails,
		})
		if err != nil {
			return err
		}
		return writeJSON(map[string]any{"node_id": node.NodeID(), "report": report})

	default:
		return fmt.Errorf("unknown command %q", arguments[0])
	}
}

func writeJSON(value any) error {
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

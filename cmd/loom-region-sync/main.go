package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/subscription"
	regionsync "github.com/WeaveryMC/loom/internal/sync"
	"github.com/WeaveryMC/loom/internal/transport"
)

type addressFlags []string

func (addresses *addressFlags) String() string { return strings.Join(*addresses, ",") }
func (addresses *addressFlags) Set(value string) error {
	if value == "" {
		return errors.New("address cannot be empty")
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
		return errors.New("usage: loom-region-sync <serve|fetch|restore|subscribe> --region <world:x:z> [options]")
	}
	command := arguments[0]
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	nodeID := flags.String("node-id", "", "stable node ID")
	storePath := flags.String("store", "", "region store directory")
	regionText := flags.String("region", "", "region in world:x:z form")
	identity := flags.String("identity", ".loom/sync.key", "identity key path")
	peerAddress := flags.String("peer", "", "full peer multiaddress")
	operation := flags.String("operation", "snapshot", "snapshot or updates")
	epoch := flags.Uint64("epoch", 1, "requested epoch")
	sequence := flags.Uint64("sequence", 0, "sequence to start after")
	key := flags.String("key", "", "chunk key")
	holePunch := flags.Bool("hole-punch", false, "enable DCUtR hole punching")
	waitForRelay := flags.Duration("wait-for-relay", 30*time.Second, "maximum time to wait for the first relay address in serve when --relay is set; 0 skips waiting")
	var listen addressFlags
	var relays addressFlags
	flags.Var(&listen, "listen", "multiaddress to listen on; repeat for multiple addresses")
	flags.Var(&relays, "relay", "static relay multiaddress; repeat for multiple relays")
	if err := flags.Parse(arguments[1:]); err != nil {
		return err
	}
	if *nodeID == "" || *regionText == "" {
		return errors.New("--node-id and --region are required")
	}
	if *waitForRelay < 0 {
		return errors.New("--wait-for-relay cannot be negative")
	}
	id, err := parseRegion(*regionText)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	node, err := transport.NewLibp2p(ctx, transport.Config{
		IdentityPath:       *identity,
		ListenAddresses:    listen,
		StaticRelays:       relays,
		ForcePrivate:       len(relays) > 0,
		EnableHolePunching: *holePunch,
	})
	if err != nil {
		return err
	}
	defer node.Close()

	switch command {
	case "serve":
		store, err := region.NewFileStore(*storePath)
		if err != nil {
			return err
		}
		worker, err := region.NewWorker(*nodeID, store)
		if err != nil {
			return err
		}
		server := &regionsync.Server{Worker: worker}
		node.SetStreamHandler(regionsync.Protocol, server.Handle)
		subscriptionServer := &subscription.Server{Worker: worker}
		node.SetStreamHandler(subscription.Protocol, subscriptionServer.Handle)
		output := map[string]any{"node_id": node.NodeID(), "listen_addresses": node.ListenAddresses()}
		if len(relays) > 0 && *waitForRelay > 0 {
			waitCtx, cancel := context.WithTimeout(ctx, *waitForRelay)
			relayAddress, err := node.WaitForRelayAddress(waitCtx)
			cancel()
			if err != nil {
				return fmt.Errorf("wait for relay address: %w", err)
			}
			output["relay_address"] = relayAddress
			output["listen_addresses"] = node.ListenAddresses()
			fmt.Fprintf(os.Stderr, "relay address: %s\n", relayAddress)
		}
		if err := writeJSON(output); err != nil {
			return err
		}
		<-ctx.Done()
		return nil
	case "fetch":
		if *peerAddress == "" {
			return errors.New("--peer is required")
		}
		client := regionsync.Client{Transport: node}
		switch *operation {
		case "snapshot":
			snapshot, err := client.FetchSnapshot(ctx, *peerAddress, id, *epoch)
			if err != nil {
				return err
			}
			if *key != "" {
				data, ok := snapshot.Chunks[*key]
				if !ok {
					return errors.New("chunk is not present")
				}
				return writeJSON(map[string]any{"key": *key, "data": string(data)})
			}
			return writeJSON(snapshot)
		case "updates":
			updates, err := client.FetchUpdates(ctx, *peerAddress, id, *epoch, *sequence)
			if err != nil {
				return err
			}
			return writeJSON(updates)
		default:
			return fmt.Errorf("unknown operation %q", *operation)
		}
	case "restore":
		if *peerAddress == "" {
			return errors.New("--peer is required")
		}
		client := regionsync.Client{Transport: node}
		snapshot, err := client.FetchSnapshot(ctx, *peerAddress, id, *epoch)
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
		if err := worker.RestoreSnapshot(ctx, snapshot); err != nil {
			return err
		}
		updates, err := client.FetchUpdates(ctx, *peerAddress, id, *epoch, snapshot.Sequence)
		if err != nil {
			return err
		}
		for _, update := range updates {
			if err := worker.ApplyUpdate(ctx, update); err != nil {
				return err
			}
		}
		return writeStatus(worker, id)
	case "subscribe":
		if *peerAddress == "" {
			return errors.New("--peer is required")
		}
		store, err := region.NewFileStore(*storePath)
		if err != nil {
			return err
		}
		worker, err := region.NewWorker(*nodeID, store)
		if err != nil {
			return err
		}
		subscriber := &subscription.Subscriber{Transport: node, Worker: worker, Address: *peerAddress, Region: id, Epoch: *epoch}
		if err := subscriber.Subscribe(ctx); err != nil {
			return err
		}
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
		return region.ID{}, err
	}
	z, err := strconv.Atoi(parts[2])
	if err != nil {
		return region.ID{}, err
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

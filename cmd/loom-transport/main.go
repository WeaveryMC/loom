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
		return errors.New("address cannot be empty")
	}
	*addresses = append(*addresses, value)
	return nil
}

type commonFlags struct {
	identity  *string
	listen    *addressFlags
	advertise *addressFlags
	relays    *addressFlags
	holePunch *bool
}

func addCommonFlags(flags *flag.FlagSet) commonFlags {
	common := commonFlags{
		identity:  flags.String("identity", ".loom/identity.key", "identity key path"),
		listen:    new(addressFlags),
		advertise: new(addressFlags),
		relays:    new(addressFlags),
		holePunch: flags.Bool("hole-punch", false, "enable DCUtR hole punching"),
	}
	flags.Var(common.listen, "listen", "multiaddress to listen on; repeat for multiple addresses")
	flags.Var(common.advertise, "advertise", "public multiaddress to advertise; repeat for multiple addresses")
	flags.Var(common.relays, "relay", "static relay multiaddress; repeat for multiple relays")
	return common
}

func (common commonFlags) config() transport.Config {
	return transport.Config{
		IdentityPath:       *common.identity,
		ListenAddresses:    *common.listen,
		AdvertiseAddresses: *common.advertise,
		StaticRelays:       *common.relays,
		ForcePrivate:       len(*common.relays) > 0,
		EnableHolePunching: *common.holePunch,
	}
}

type relayOptions struct {
	config         transport.Config
	healthInterval time.Duration
}

// parseRelayOptions parses the relay subcommand flags into a transport config
// and the relay health log interval. Reservation limits default to the
// go-libp2p circuit relay v2 values so existing deployments keep their
// previous admission behaviour until a limit is explicitly raised.
func parseRelayOptions(arguments []string) (relayOptions, error) {
	flags := flag.NewFlagSet("relay", flag.ContinueOnError)
	common := addCommonFlags(flags)
	var allowedPeers addressFlags
	flags.Var(&allowedPeers, "allow-peer", "allowed peer node ID; repeat for every authorized peer")
	duration := flags.Duration("relay-duration", 15*time.Minute, "maximum duration per relayed connection")
	bytes := flags.Int64("relay-bytes", 64<<20, "maximum bytes per direction per relayed connection")
	reservations := flags.Int("relay-reservations", 32, "maximum active relay reservations")
	reservationsPerIP := flags.Int("relay-reservations-per-ip", 8, "maximum active relay reservations per client IP; raise when approved peers share one NAT; 0 uses the default 8")
	reservationsPerASN := flags.Int("relay-reservations-per-asn", 32, "maximum active relay reservations per client ASN (IPv6 only); 0 uses the default 32")
	reservationsPerPeer := flags.Int("relay-reservations-per-peer", 1, "maximum reservations per peer; go-libp2p circuit relay v2 keeps at most one reservation per peer, so values above 1 are accepted with a warning but add no capacity")
	reservationTTL := flags.Duration("relay-reservation-ttl", time.Hour, "reservation lifetime before refresh/expiry; keep >= 3m when non-Loom AutoRelay clients share the relay (shorter values log a warning); 0 uses 1h")
	maxCircuits := flags.Int("relay-max-circuits", 16, "maximum simultaneous relayed connections per peer; 0 uses 16")
	healthInterval := flags.Duration("relay-health-interval", time.Minute, "interval between address-free relay health log lines on stderr; 0 disables")
	if err := flags.Parse(arguments); err != nil {
		return relayOptions{}, err
	}
	config := common.config()
	config.ForcePrivate = false
	config.ForcePublic = true
	config.RelayService = true
	config.NATService = true
	config.AllowedPeers = allowedPeers
	config.RelayConnectionDuration = *duration
	config.RelayConnectionBytes = *bytes
	config.MaxRelayReservations = *reservations
	config.MaxRelayReservationsPerIP = *reservationsPerIP
	config.MaxRelayReservationsPerASN = *reservationsPerASN
	config.MaxRelayReservationsPerPeer = *reservationsPerPeer
	config.RelayReservationTTL = *reservationTTL
	config.RelayMaxCircuits = *maxCircuits
	config.RelayHealthInterval = *healthInterval
	return relayOptions{config: config, healthInterval: *healthInterval}, nil
}

// relayStartupOutput builds the startup JSON for the relay subcommand. It
// reports address-free limits and the operator-required listen addresses.
func relayStartupOutput(node transport.Transport, healthInterval time.Duration) map[string]any {
	output := map[string]any{
		"node_id": node.NodeID(), "listen_addresses": node.ListenAddresses(), "role": "relay",
		"relay_health_interval": healthInterval.String(),
	}
	if reporter, ok := node.(transport.RelayStatusReporter); ok {
		// The relay service becomes enabled asynchronously once libp2p observes
		// public reachability, so report the effective limits immediately
		// instead of racing the Enabled flag.
		output["relay_limits"] = reporter.RelayStatus().Limits
	}
	return output
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(arguments []string) error {
	if len(arguments) == 0 {
		return errors.New("usage: loom-transport <id|listen|relay|ping> [options]")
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
		common := addCommonFlags(flags)
		relayWait := flags.Duration("wait-for-relay", 0, "maximum time to wait for the first relay address")
		if err := flags.Parse(arguments[1:]); err != nil {
			return err
		}
		node, err := transport.NewLibp2p(ctx, common.config())
		if err != nil {
			return err
		}
		defer node.Close()
		output := map[string]any{
			"node_id": node.NodeID(), "listen_addresses": node.ListenAddresses(),
		}
		if *relayWait > 0 {
			waitCtx, cancel := context.WithTimeout(ctx, *relayWait)
			address, err := node.WaitForRelayAddress(waitCtx)
			cancel()
			if err != nil {
				return err
			}
			output["relay_address"] = address
			output["listen_addresses"] = node.ListenAddresses()
		}
		if err := writeJSON(output); err != nil {
			return err
		}
		<-ctx.Done()
		return nil

	case "relay":
		options, err := parseRelayOptions(arguments[1:])
		if err != nil {
			return err
		}
		node, err := transport.NewLibp2p(ctx, options.config)
		if err != nil {
			return err
		}
		defer node.Close()
		if err := writeJSON(relayStartupOutput(node, options.healthInterval)); err != nil {
			return err
		}
		<-ctx.Done()
		return nil

	case "ping":
		flags := flag.NewFlagSet("ping", flag.ContinueOnError)
		common := addCommonFlags(flags)
		target := flags.String("peer", "", "full peer multiaddress including /p2p/<node-id>")
		count := flags.Int("count", 10, "number of pings, from 1 to 1000")
		interval := flags.Duration("interval", 500*time.Millisecond, "delay between pings")
		timeout := flags.Duration("timeout", 3*time.Second, "timeout per ping")
		errorDetails := flags.Bool("error-details", false, "include raw errors that may contain private addresses")
		if err := flags.Parse(arguments[1:]); err != nil {
			return err
		}
		node, err := transport.NewLibp2p(ctx, common.config())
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
		paths, err := node.ConnectionPaths(*target)
		if err != nil {
			return err
		}
		return writeJSON(map[string]any{
			"node_id": node.NodeID(), "report": report, "connection_paths": paths,
		})

	default:
		return fmt.Errorf("unknown command %q", arguments[0])
	}
}

func writeJSON(value any) error {
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

// Command loom-ingress-route serves a read-only route/readiness projection for
// the Velocity keeper. This prototype uses local coordinator metadata and
// player-session files behind an explicit --prototype-local-files flag;
// production must replace those adapters with coordinator/authority read RPCs
// or an authenticated read-only projection stream (see
// docs/development/ingress-route-control-plane.md).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/WeaveryMC/loom/internal/coordinator"
	"github.com/WeaveryMC/loom/internal/ingress"
	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/session"
)

const usage = "loom-ingress-route --listen host:port --token <bearer> --metadata-path <coordinator-metadata> --player-session-store <dir> --prototype-local-files [--max-wait-ms 5000]"

type metadataPlacements struct{ path string }

func (source metadataPlacements) Placements(_ context.Context) (map[region.ID]ingress.Placement, error) {
	metadata, err := coordinator.LoadMetadata(source.path)
	if err != nil {
		return nil, err
	}
	placements := make(map[region.ID]ingress.Placement, len(metadata.Placements))
	for _, placement := range metadata.Placements {
		placements[region.ID{World: placement.World, X: placement.X, Z: placement.Z}] = ingress.Placement{
			OwnerNodeID: placement.OwnerNodeID,
			Generation:  placement.Generation,
			State:       string(placement.State),
		}
	}
	return placements, nil
}

type localPlayerData struct{ store *session.Store }

func (reader localPlayerData) QueryPlayerData(ctx context.Context, playerUUID string) (session.PlayerDataQuery, error) {
	// The route service is a read-only identity. QueryPlayerData never returns
	// snapshot bytes and does not mutate the session record.
	return reader.store.QueryPlayerData(ctx, "loom-ingress", playerUUID)
}

type options struct {
	listen             string
	token              string
	metadataPath       string
	playerSessionStore string
	maxWaitMillis      int
	prototypeLocal     bool
}

func parseOptions(arguments []string) (options, error) {
	flags := flag.NewFlagSet("loom-ingress-route", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	var options options
	flags.StringVar(&options.listen, "listen", "", "HTTP listen address, for example 127.0.0.1:8091")
	flags.StringVar(&options.token, "token", "", "required bearer token for routes and readiness reports")
	flags.StringVar(&options.metadataPath, "metadata-path", "", "local coordinator metadata path (prototype adapter)")
	flags.StringVar(&options.playerSessionStore, "player-session-store", "", "local player-session store directory (prototype adapter)")
	flags.IntVar(&options.maxWaitMillis, "max-wait-ms", int(ingress.DefaultMaxWaitMillis), "maximum route long-poll wait in milliseconds")
	flags.BoolVar(&options.prototypeLocal, "prototype-local-files", false, "acknowledge that local metadata/session files are prototype-only adapters")
	if err := flags.Parse(arguments); err != nil {
		return options, err
	}
	if flags.NArg() != 0 {
		return options, errors.New("loom-ingress-route takes flags only")
	}
	if strings.TrimSpace(options.listen) == "" {
		return options, errors.New("--listen is required")
	}
	if strings.TrimSpace(options.token) == "" {
		return options, errors.New("--token is required")
	}
	if strings.TrimSpace(options.metadataPath) == "" || strings.TrimSpace(options.playerSessionStore) == "" {
		return options, errors.New("--metadata-path and --player-session-store are required for the local prototype adapter")
	}
	if !options.prototypeLocal {
		return options, errors.New("--prototype-local-files is required: production read RPC/projection adapters are not implemented yet")
	}
	if options.maxWaitMillis < 1 || options.maxWaitMillis > int(ingress.MaxRouteRequestMillis) {
		return options, fmt.Errorf("--max-wait-ms must be 1..%d", ingress.MaxRouteRequestMillis)
	}
	return options, nil
}

func run(arguments []string) error {
	options, err := parseOptions(arguments)
	if err != nil {
		return fmt.Errorf("%v; usage: %s", err, usage)
	}
	if _, err := coordinator.LoadMetadata(options.metadataPath); err != nil {
		return fmt.Errorf("load coordinator metadata: %w", err)
	}
	sessionStore, err := session.Open(options.playerSessionStore)
	if err != nil {
		return fmt.Errorf("open player session store (prototype adapter): %w", err)
	}
	defer sessionStore.Close()

	readiness := ingress.NewMemoryReadiness()
	engine := ingress.NewEngine(metadataPlacements{path: options.metadataPath}, localPlayerData{store: sessionStore}, readiness)
	handler, err := ingress.NewHTTPHandler(engine, readiness, options.token, time.Duration(options.maxWaitMillis)*time.Millisecond)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", options.listen)
	if err != nil {
		return fmt.Errorf("listen %s: %w", options.listen, err)
	}
	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      time.Duration(options.maxWaitMillis)*time.Millisecond + 5*time.Second,
		IdleTimeout:       30 * time.Second,
	}
	log.Printf("LOOM_INGRESS_ROUTE_LISTEN address=%s schema_version=%d adapter=prototype-local-files max_wait_ms=%d",
		listener.Addr().String(), ingress.SchemaVersion, options.maxWaitMillis)
	log.Printf("LOOM_INGRESS_ROUTE_WARNING local metadata/player-session file adapters are prototype-only; production must use authenticated coordinator/authority read projection/RPC")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	serveResult := make(chan error, 1)
	go func() { serveResult <- server.Serve(listener) }()
	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			_ = server.Close()
		}
		if err := <-serveResult; err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	case err := <-serveResult:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

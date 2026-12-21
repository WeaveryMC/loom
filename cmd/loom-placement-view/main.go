// Command loom-placement-view serves a read-only, revisioned coordinator
// placement view (placements + failover unit main/extra footprints) for the
// ingress route service. It is a local/co-located projection over coordinator
// metadata and the loom-failover unit config; it is not an authority or write
// API. Production can host the same view inside/behind the coordinator with an
// authenticated read-only identity.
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

	"github.com/WeaveryMC/loom/internal/placementview"
)

const usage = "loom-placement-view --listen 127.0.0.1:8092 --metadata-path <coordinator-metadata> --failover-config <loom-failover-config> --token-file <file> [--stale-ms 10000] [--max-wait-ms 5000] [--allow-non-loopback]"

type options struct {
	listen           string
	metadataPath     string
	failoverConfig   string
	tokenFile        string
	staleMillis      int64
	maxWaitMillis    int64
	allowNonLoopback bool
}

func parseOptions(arguments []string) (options, error) {
	flags := flag.NewFlagSet("loom-placement-view", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	var options options
	flags.StringVar(&options.listen, "listen", "127.0.0.1:8092", "HTTP listen address; loopback required unless --allow-non-loopback is explicit")
	flags.StringVar(&options.metadataPath, "metadata-path", "", "coordinator metadata path (read-only)")
	flags.StringVar(&options.failoverConfig, "failover-config", "", "loom-failover JSON config providing unit main/extra footprints")
	flags.StringVar(&options.tokenFile, "token-file", "", "file containing the read-only bearer token (mode 0600)")
	flags.Int64Var(&options.staleMillis, "stale-ms", 10000, "projection freshness bound in milliseconds")
	flags.Int64Var(&options.maxWaitMillis, "max-wait-ms", 5000, "maximum long-poll watch wait in milliseconds")
	flags.BoolVar(&options.allowNonLoopback, "allow-non-loopback", false, "allow a non-loopback listen address (prototype opt-in)")
	if err := flags.Parse(arguments); err != nil {
		return options, err
	}
	if flags.NArg() != 0 {
		return options, errors.New("loom-placement-view takes flags only")
	}
	if strings.TrimSpace(options.metadataPath) == "" || strings.TrimSpace(options.failoverConfig) == "" {
		return options, errors.New("--metadata-path and --failover-config are required")
	}
	if strings.TrimSpace(options.tokenFile) == "" {
		return options, errors.New("--token-file is required")
	}
	if options.staleMillis < 1000 || options.staleMillis > 3600000 {
		return options, errors.New("--stale-ms must be 1000..3600000")
	}
	if options.maxWaitMillis < 1 || options.maxWaitMillis > 5000 {
		return options, errors.New("--max-wait-ms must be 1..5000")
	}
	host, _, err := net.SplitHostPort(options.listen)
	if err != nil {
		return options, fmt.Errorf("--listen must be host:port: %w", err)
	}
	if !options.allowNonLoopback && host != "127.0.0.1" && host != "::1" && host != "localhost" {
		return options, errors.New("--listen must be loopback unless --allow-non-loopback is explicit")
	}
	return options, nil
}

func loadTokenFile(path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if info.Mode().Perm()&0o077 != 0 {
		return "", errors.New("token file must not be accessible by group/other (chmod 600)")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(data))
	if token == "" || strings.ContainsAny(token, "\r\n") {
		return "", errors.New("token file must contain exactly one non-empty token")
	}
	return token, nil
}

func run(arguments []string) error {
	options, err := parseOptions(arguments)
	if err != nil {
		return fmt.Errorf("%v; usage: %s", err, usage)
	}
	token, err := loadTokenFile(options.tokenFile)
	if err != nil {
		return fmt.Errorf("token file: %w", err)
	}
	config := placementview.Config{MetadataPath: options.metadataPath,
		FailoverConfigPath: options.failoverConfig, StaleMillis: options.staleMillis}
	if _, err := placementview.Build(config); err != nil {
		return fmt.Errorf("load placement view: %w", err)
	}
	handler, err := placementview.NewHandler(config, token, time.Duration(options.maxWaitMillis)*time.Millisecond)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", options.listen)
	if err != nil {
		return fmt.Errorf("listen %s: %w", options.listen, err)
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second}
	log.Printf("LOOM_PLACEMENT_VIEW_LISTEN address=%s schema_version=1 stale_ms=%d max_wait_ms=%d",
		listener.Addr().String(), options.staleMillis, options.maxWaitMillis)
	log.Printf("LOOM_PLACEMENT_VIEW_WARNING co-located read-only projection over coordinator metadata + failover config; token loaded from file and never logged")
	if options.allowNonLoopback {
		log.Printf("LOOM_PLACEMENT_VIEW_WARNING non-loopback listen explicitly allowed; use a private/TLS control plane")
	}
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

// Command loom-ingress-route serves a read-only route/readiness projection for
// the Velocity keeper. Placement comes from a coordinator placement view over
// HTTP, player/session metadata from the authority's read-only player
// projection over HTTP, and readiness from per-node authenticated reports.
// This command never opens the coordinator metadata or player-session bbolt
// files and never authorizes Takeover/Claim or world writes.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/WeaveryMC/loom/internal/ingress"
)

const usage = "loom-ingress-route --listen 127.0.0.1:8091 --route-token-file <file> --node-tokens-file <file> --placement-url <url> --placement-token-file <file> --player-projection-url <url> --player-token-file <file> [--max-wait-ms 5000] [--placement-refresh-ms 250] [--allow-non-loopback]"

type options struct {
	listen                 string
	routeTokenFile         string
	nodeTokensFile         string
	placementURL           string
	placementTokenFile     string
	playerProjectionURL    string
	playerTokenFile        string
	maxWaitMillis          int
	placementRefreshMillis int
	allowNonLoopback       bool
}

func parseOptions(arguments []string) (options, error) {
	flags := flag.NewFlagSet("loom-ingress-route", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	var options options
	flags.StringVar(&options.listen, "listen", "127.0.0.1:8091", "HTTP listen address; loopback required unless --allow-non-loopback is explicit")
	flags.StringVar(&options.routeTokenFile, "route-token-file", "", "file containing the read-only route bearer token (mode 0600)")
	flags.StringVar(&options.nodeTokensFile, "node-tokens-file", "", "JSON file mapping node_id to per-node readiness bearer token (mode 0600)")
	flags.StringVar(&options.placementURL, "placement-url", "", "read-only coordinator placement view base URL")
	flags.StringVar(&options.placementTokenFile, "placement-token-file", "", "file containing the read-only placement view bearer token (mode 0600)")
	flags.StringVar(&options.playerProjectionURL, "player-projection-url", "", "read-only authority player/session projection base URL")
	flags.StringVar(&options.playerTokenFile, "player-token-file", "", "file containing the read-only player projection bearer token (mode 0600)")
	flags.IntVar(&options.maxWaitMillis, "max-wait-ms", int(ingress.DefaultMaxWaitMillis), "maximum route long-poll wait in milliseconds")
	flags.IntVar(&options.placementRefreshMillis, "placement-refresh-ms", 250, "placement view cache refresh interval in milliseconds")
	flags.BoolVar(&options.allowNonLoopback, "allow-non-loopback", false, "allow a non-loopback listen address (prototype opt-in; use a private/TLS control plane)")
	if err := flags.Parse(arguments); err != nil {
		return options, err
	}
	if flags.NArg() != 0 {
		return options, errors.New("loom-ingress-route takes flags only")
	}
	required := map[string]string{
		"--listen": options.listen, "--route-token-file": options.routeTokenFile,
		"--node-tokens-file": options.nodeTokensFile, "--placement-url": options.placementURL,
		"--placement-token-file":  options.placementTokenFile,
		"--player-projection-url": options.playerProjectionURL,
		"--player-token-file":     options.playerTokenFile,
	}
	for name, value := range required {
		if strings.TrimSpace(value) == "" {
			return options, fmt.Errorf("%s is required", name)
		}
	}
	if options.maxWaitMillis < 1 || options.maxWaitMillis > int(ingress.MaxRouteRequestMillis) {
		return options, fmt.Errorf("--max-wait-ms must be 1..%d", ingress.MaxRouteRequestMillis)
	}
	if options.placementRefreshMillis < 10 || options.placementRefreshMillis > 5000 {
		return options, errors.New("--placement-refresh-ms must be 10..5000")
	}
	for name, raw := range map[string]string{"--placement-url": options.placementURL, "--player-projection-url": options.playerProjectionURL} {
		parsed, err := url.Parse(raw)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return options, fmt.Errorf("%s must be an http(s) URL with a host", name)
		}
	}
	if err := validateListenAddress(options.listen, options.allowNonLoopback); err != nil {
		return options, err
	}
	return options, nil
}

func validateListenAddress(address string, allowNonLoopback bool) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("--listen must be host:port: %w", err)
	}
	if allowNonLoopback {
		return nil
	}
	switch host {
	case "127.0.0.1", "::1", "localhost":
		return nil
	default:
		return errors.New("--listen must be loopback unless --allow-non-loopback is explicit")
	}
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
	if token == "" {
		return "", errors.New("token file is empty")
	}
	if strings.ContainsAny(token, "\r\n") {
		return "", errors.New("token file must contain one token")
	}
	return token, nil
}

func loadNodeTokens(path string) (map[string]string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode().Perm()&0o077 != 0 {
		return nil, errors.New("node tokens file must not be accessible by group/other (chmod 600)")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	var tokens map[string]string
	if err := decoder.Decode(&tokens); err != nil {
		return nil, fmt.Errorf("decode node tokens: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, errors.New("node tokens file must contain one JSON object")
	}
	if len(tokens) == 0 {
		return nil, errors.New("node tokens file must contain at least one node")
	}
	for nodeID, token := range tokens {
		if !ingress.IsNodeID(nodeID) {
			return nil, fmt.Errorf("invalid node id %q", nodeID)
		}
		if strings.TrimSpace(token) == "" {
			return nil, fmt.Errorf("empty token for node %q", nodeID)
		}
	}
	return tokens, nil
}

func validateCredentialSeparation(routeToken string, nodeTokens map[string]string, placementToken, playerToken string) error {
	return ingress.ValidateTokenSeparation(routeToken, nodeTokens, placementToken, playerToken)
}

func run(arguments []string) error {
	options, err := parseOptions(arguments)
	if err != nil {
		return fmt.Errorf("%v; usage: %s", err, usage)
	}
	routeToken, err := loadTokenFile(options.routeTokenFile)
	if err != nil {
		return fmt.Errorf("route token file: %w", err)
	}
	nodeTokens, err := loadNodeTokens(options.nodeTokensFile)
	if err != nil {
		return fmt.Errorf("node tokens file: %w", err)
	}
	placementToken, err := loadTokenFile(options.placementTokenFile)
	if err != nil {
		return fmt.Errorf("placement token file: %w", err)
	}
	playerToken, err := loadTokenFile(options.playerTokenFile)
	if err != nil {
		return fmt.Errorf("player token file: %w", err)
	}
	if err := validateCredentialSeparation(routeToken, nodeTokens, placementToken, playerToken); err != nil {
		return fmt.Errorf("credential separation: %w", err)
	}
	placementSource, err := ingress.NewHTTPPlacementSource(options.placementURL, placementToken, nil,
		time.Duration(options.placementRefreshMillis)*time.Millisecond)
	if err != nil {
		return err
	}
	playerReader, err := ingress.NewHTTPPlayerDataReader(options.playerProjectionURL, playerToken, nil)
	if err != nil {
		return err
	}
	readiness := ingress.NewMemoryReadiness()
	engine := ingress.NewEngine(placementSource, playerReader, readiness)
	handler, err := ingress.NewHTTPHandler(engine, readiness, routeToken, nodeTokens,
		time.Duration(options.maxWaitMillis)*time.Millisecond)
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
	log.Printf("LOOM_INGRESS_ROUTE_LISTEN address=%s schema_version=%d adapter=http-projection max_wait_ms=%d placement_refresh_ms=%d",
		listener.Addr().String(), ingress.SchemaVersion, options.maxWaitMillis, options.placementRefreshMillis)
	log.Printf("LOOM_INGRESS_ROUTE_WARNING tokens are loaded from files and never logged; production must use a private/TLS control plane and authenticated per-node identities")
	if options.allowNonLoopback {
		log.Printf("LOOM_INGRESS_ROUTE_WARNING non-loopback listen explicitly allowed; use a private/TLS control plane")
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

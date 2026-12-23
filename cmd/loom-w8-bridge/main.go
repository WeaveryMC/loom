package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"time"

	"github.com/WeaveryMC/loom/internal/w8lab"
)

func main() {
	var opts w8lab.BridgeOptions
	var ttlMs, renewMs, marginMs, hMs int64
	flag.StringVar(&opts.LabRoot, "lab-root", "", "allowlisted lab root")
	flag.StringVar(&opts.RunID, "run-id", "", "lab run id")
	flag.StringVar(&opts.WorldID, "world-id", "", "lab world id")
	flag.StringVar(&opts.Scenario, "scenario", "w8-lab", "scenario label")
	flag.StringVar(&opts.AuthorityBinary, "authority-bin", "loom-w8-authority", "authority lab binary")
	flag.StringVar(&opts.NodeBinary, "node-bin", "loom-w8-node", "node lab binary")
	flag.StringVar(&opts.ProcessMode, "process-mode", "os_processes", "lab process mode")
	flag.StringVar(&opts.CrashModel, "crash-model", "os_process_sigkill", "crash model")
	flag.StringVar(&opts.PRAStatusFile, "pr-a-status-file", "", "PR A global readiness status JSON file")
	flag.Int64Var(&ttlMs, "lease-ttl-ms", 30000, "lab lease ttl")
	flag.Int64Var(&renewMs, "lease-renew-ms", 10000, "lab lease renew interval")
	flag.Int64Var(&marginMs, "lease-margin-ms", 5000, "lab lease safety margin")
	flag.Int64Var(&hMs, "h-max-staleness-ms", 250, "lab H baseline max staleness")
	flag.Parse()
	opts.LeaseTTL = time.Duration(ttlMs) * time.Millisecond
	opts.LeaseRenew = time.Duration(renewMs) * time.Millisecond
	opts.LeaseMargin = time.Duration(marginMs) * time.Millisecond
	opts.HMaxStaleness = time.Duration(hMs) * time.Millisecond
	bridge, err := w8lab.NewBridge(opts)
	if err != nil {
		log.Fatalf("init w8 bridge: %v", err)
	}
	dec := json.NewDecoder(os.Stdin)
	if err := bridge.Serve(context.Background(), dec, os.Stdout); err != nil {
		log.Fatalf("bridge session: %v", err)
	}
}

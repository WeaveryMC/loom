package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/WeaveryMC/loom/internal/w8lab"
)

func main() {
	var listen, dir, seed, worldID string
	var ttlMs, marginMs int64
	flag.StringVar(&listen, "listen", "127.0.0.1:0", "loopback address")
	flag.StringVar(&dir, "dir", "", "lab authority directory")
	flag.StringVar(&seed, "seed", "w8-lab-seed-v1", "lab authority seed")
	flag.StringVar(&worldID, "world-id", "", "lab fixture world id")
	flag.Int64Var(&ttlMs, "lease-ttl-ms", 30000, "lab lease ttl")
	flag.Int64Var(&marginMs, "safety-margin-ms", 0, "lab safety margin")
	flag.Parse()
	server, err := w8lab.OpenAuthority(w8lab.AuthorityOptions{Dir: dir, Seed: []byte(seed), WorldID: worldID, LeaseTTL: time.Duration(ttlMs) * time.Millisecond, SafetyMargin: time.Duration(marginMs) * time.Millisecond})
	if err != nil {
		log.Fatalf("open lab authority: %v", err)
	}
	rpc, err := w8lab.ServeRPCAt(server.Handle, listen)
	if err != nil {
		_ = server.Close()
		log.Fatalf("serve lab authority: %v", err)
	}
	_ = rpc
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	<-sig
	_ = server.Close()
	_ = context.Background()
}

package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/WeaveryMC/loom/internal/w8lab"
)

func main() {
	var listen, dir, nodeID, world, authorityURL string
	flag.StringVar(&listen, "listen", "127.0.0.1:0", "loopback address")
	flag.StringVar(&dir, "dir", "", "node lab directory")
	flag.StringVar(&nodeID, "node-id", "", "lab node id")
	flag.StringVar(&world, "world", "minecraft:overworld", "lab world")
	flag.StringVar(&authorityURL, "authority-url", "", "lab authority URL")
	flag.Parse()
	server, err := w8lab.OpenNode(w8lab.NodeOptions{Dir: dir, NodeID: nodeID, World: world, AuthorityURL: authorityURL})
	if err != nil {
		log.Fatalf("open lab node: %v", err)
	}
	if _, err := w8lab.ServeRPCAt(server.Handle, listen); err != nil {
		_ = server.Close()
		log.Fatalf("serve lab node: %v", err)
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	<-sig
	_ = server.Close()
}

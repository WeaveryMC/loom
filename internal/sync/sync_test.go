package sync

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/transport"
)

func TestRegionSnapshotAndOrderedUpdates(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping libp2p integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	directory := t.TempDir()
	sourceStore, _ := region.NewFileStore(filepath.Join(directory, "source"))
	sourceWorker, _ := region.NewWorker("node-a", sourceStore)
	id := region.ID{World: "overworld", X: 2, Z: -3}
	if _, err := sourceWorker.Acquire(ctx, id, time.Hour); err != nil {
		t.Fatal(err)
	}
	if _, err := sourceWorker.Write(ctx, id, "chunk-a", []byte("one")); err != nil {
		t.Fatal(err)
	}
	serverTransport, err := transport.NewLibp2p(ctx, transport.Config{
		IdentityPath:    filepath.Join(directory, "server.key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer serverTransport.Close()
	server := &Server{Worker: sourceWorker}
	serverTransport.SetStreamHandler(Protocol, server.Handle)

	clientTransport, err := transport.NewLibp2p(ctx, transport.Config{
		IdentityPath:    filepath.Join(directory, "client.key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer clientTransport.Close()
	client := Client{Transport: clientTransport}
	serverAddress := serverTransport.ListenAddresses()[0]
	snapshot, err := client.FetchSnapshot(ctx, serverAddress, id, 1)
	if err != nil {
		t.Fatal(err)
	}
	targetStore, _ := region.NewFileStore(filepath.Join(directory, "target"))
	targetWorker, _ := region.NewWorker("node-b", targetStore)
	if err := targetWorker.RestoreSnapshot(ctx, snapshot); err != nil {
		t.Fatal(err)
	}
	if _, err := sourceWorker.Write(ctx, id, "chunk-b", []byte("two")); err != nil {
		t.Fatal(err)
	}
	updates, err := client.FetchUpdates(ctx, serverAddress, id, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(updates) != 1 || updates[0].Key != "chunk-b" {
		t.Fatalf("unexpected updates: %+v", updates)
	}
	if err := targetWorker.ApplyUpdate(ctx, updates[0]); err != nil {
		t.Fatal(err)
	}
	data, err := targetWorker.ReadChunk(ctx, id, "chunk-b")
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "two" {
		t.Fatalf("unexpected synced chunk: %q", data)
	}
	cache := region.NewCache()
	peer := &RemotePeer{Transport: clientTransport, Address: serverAddress, Epoch: 1}
	data, err = cache.Fetch(ctx, peer, id, "chunk-b", 1)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "two" {
		t.Fatalf("unexpected cached chunk: %q", data)
	}
	transfer, err := sourceWorker.BeginTransfer(ctx, id, "node-c", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.FetchSnapshot(ctx, serverAddress, id, 1); err == nil {
		t.Fatal("expected old epoch snapshot to be rejected")
	}
	newTargetWorker, _ := region.NewWorker("node-c", targetStore)
	if err := newTargetWorker.JoinTransfer(ctx, transfer); err != nil {
		t.Fatal(err)
	}
	transfer, err = newTargetWorker.ActivateTransfer(ctx, transfer)
	if err != nil {
		t.Fatal(err)
	}
	if err := sourceWorker.CompleteTransfer(ctx, transfer); err != nil {
		t.Fatal(err)
	}
	newServerTransport, err := transport.NewLibp2p(ctx, transport.Config{
		IdentityPath:    filepath.Join(directory, "new-server.key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer newServerTransport.Close()
	newServer := &Server{Worker: newTargetWorker}
	newServerTransport.SetStreamHandler(Protocol, newServer.Handle)
	newServerAddress := newServerTransport.ListenAddresses()[0]
	if _, err := newTargetWorker.Write(ctx, id, "chunk-c", []byte("three")); err != nil {
		t.Fatal(err)
	}
	updates, err = client.FetchUpdates(ctx, newServerAddress, id, 2, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(updates) != 1 || updates[0].Key != "chunk-c" || updates[0].Epoch != 2 {
		t.Fatalf("unexpected updates after epoch change: %+v", updates)
	}
	if _, err := client.FetchUpdates(ctx, serverAddress, id, 99, 0); err == nil {
		t.Fatal("expected stale epoch updates to be rejected")
	}
}

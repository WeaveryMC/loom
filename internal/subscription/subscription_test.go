package subscription

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/transport"
)

func TestSubscribeAndResume(t *testing.T) {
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
	targetStore, _ := region.NewFileStore(filepath.Join(directory, "target"))
	targetWorker, _ := region.NewWorker("node-b", targetStore)
	initial, err := sourceWorker.Snapshot(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if err := targetWorker.RestoreSnapshot(ctx, initial); err != nil {
		t.Fatal(err)
	}
	subscriber := &Subscriber{Transport: clientTransport, Worker: targetWorker, Address: serverTransport.ListenAddresses()[0], Region: id, Epoch: 1}
	if err := subscriber.Subscribe(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := sourceWorker.Write(ctx, id, "chunk-a", []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := subscriber.Subscribe(ctx); err != nil {
		t.Fatal(err)
	}
	data, err := targetWorker.ReadChunk(ctx, id, "chunk-a")
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "one" {
		t.Fatalf("unexpected synced chunk: %q", data)
	}
	if _, err := sourceWorker.Write(ctx, id, "chunk-b", []byte("two")); err != nil {
		t.Fatal(err)
	}
	if err := subscriber.Subscribe(ctx); err != nil {
		t.Fatal(err)
	}
	data, err = targetWorker.ReadChunk(ctx, id, "chunk-b")
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "two" {
		t.Fatalf("unexpected resumed chunk: %q", data)
	}
}

func TestSubscribeRejectsEpochMismatch(t *testing.T) {
	store, _ := region.NewFileStore(t.TempDir())
	worker, _ := region.NewWorker("node-b", store)
	id := region.ID{World: "overworld", X: 2, Z: -3}
	if _, err := worker.Acquire(context.Background(), id, time.Hour); err != nil {
		t.Fatal(err)
	}
	subscriber := &Subscriber{Worker: worker, Region: id, Epoch: 2}
	if err := subscriber.Subscribe(context.Background()); err == nil {
		t.Fatal("expected epoch mismatch")
	}
}

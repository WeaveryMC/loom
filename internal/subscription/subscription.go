// Package subscription implements Region subscriptions with ordered delivery and resume.
package subscription

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/transport"
)

const Protocol = "/loom/region/subscribe/0.1.0"

type Message struct {
	Operation string         `json:"operation"`
	Region    region.ID      `json:"region"`
	Epoch     uint64         `json:"epoch"`
	Sequence  uint64         `json:"sequence"`
	Update    *region.Update `json:"update,omitempty"`
	Error     string         `json:"error,omitempty"`
}

type Server struct {
	Worker *region.Worker
	mu     sync.Mutex
}

func (server *Server) Handle(stream transport.Stream) {
	defer stream.Close()
	var message Message
	decoder := json.NewDecoder(io.LimitReader(stream, 1<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&message); err != nil {
		_ = stream.Reset()
		return
	}
	if message.Operation != "subscribe" {
		_ = stream.Reset()
		return
	}
	if server.Worker == nil {
		_ = stream.Reset()
		return
	}
	if message.Region.World == "" || message.Epoch == 0 {
		_ = stream.Reset()
		return
	}
	updates, err := server.Worker.UpdatesSince(context.Background(), message.Region, message.Epoch, message.Sequence)
	if err != nil {
		_ = json.NewEncoder(stream).Encode(Message{Operation: "error", Error: err.Error()})
		_ = stream.CloseWrite()
		return
	}
	for _, update := range updates {
		if err := json.NewEncoder(stream).Encode(Message{Operation: "update", Update: &update}); err != nil {
			_ = stream.Reset()
			return
		}
	}
	_ = stream.CloseWrite()
}

type Subscriber struct {
	Transport transport.Transport
	Worker    *region.Worker
	Address   string
	Region    region.ID
	Epoch     uint64
}

func (subscriber *Subscriber) Subscribe(ctx context.Context) error {
	if subscriber.Transport == nil || subscriber.Worker == nil {
		return errors.New("transport and worker are required")
	}
	snapshot, err := subscriber.Worker.Snapshot(ctx, subscriber.Region)
	if err != nil {
		return err
	}
	if snapshot.Epoch != subscriber.Epoch {
		return errors.New("snapshot epoch mismatch")
	}
	stream, err := subscriber.Transport.OpenStream(ctx, subscriber.Address, Protocol)
	if err != nil {
		return err
	}
	defer stream.Close()
	request := Message{Operation: "subscribe", Region: subscriber.Region, Epoch: subscriber.Epoch, Sequence: snapshot.Sequence}
	if err := json.NewEncoder(stream).Encode(request); err != nil {
		return fmt.Errorf("encode subscription: %w", err)
	}
	if err := stream.CloseWrite(); err != nil {
		return fmt.Errorf("close subscription request: %w", err)
	}
	decoder := json.NewDecoder(io.LimitReader(stream, 1<<20))
	for {
		var message Message
		if err := decoder.Decode(&message); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("decode update: %w", err)
		}
		if message.Error != "" {
			return errors.New(message.Error)
		}
		if message.Update == nil {
			return errors.New("update is required")
		}
		if err := subscriber.Worker.ApplyUpdate(ctx, *message.Update); err != nil {
			return err
		}
	}
}

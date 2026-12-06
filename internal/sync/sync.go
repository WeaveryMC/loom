// Package sync implements Region snapshot and ordered update synchronization.
package sync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/transport"
)

const (
	Protocol        = "/loom/region/0.1.0"
	MaxMessageBytes = 16 << 20
)

type Request struct {
	Operation string    `json:"operation"`
	Region    region.ID `json:"region"`
	Epoch     uint64    `json:"epoch"`
	Sequence  uint64    `json:"sequence"`
}

type Response struct {
	Snapshot region.Snapshot `json:"snapshot"`
	Updates  []region.Update `json:"updates"`
	Error    string          `json:"error,omitempty"`
}

type Server struct {
	Worker *region.Worker
}

func (server *Server) Handle(stream transport.Stream) {
	defer stream.Close()
	var request Request
	decoder := json.NewDecoder(io.LimitReader(stream, MaxMessageBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		_ = stream.Reset()
		return
	}
	response := server.process(request)
	if err := json.NewEncoder(stream).Encode(response); err != nil {
		_ = stream.Reset()
		return
	}
	_ = stream.CloseWrite()
}

func (server *Server) process(request Request) Response {
	if server.Worker == nil {
		return Response{Error: "worker is required"}
	}
	if request.Region.World == "" {
		return Response{Error: "region is required"}
	}
	switch request.Operation {
	case "snapshot":
		snapshot, err := server.Worker.Snapshot(context.Background(), request.Region)
		if err != nil {
			return Response{Error: err.Error()}
		}
		if snapshot.State == region.Migrating {
			return Response{Error: "region is migrating"}
		}
		if request.Epoch != 0 && snapshot.Epoch != request.Epoch {
			return Response{Error: "snapshot epoch mismatch"}
		}
		return Response{Snapshot: snapshot}
	case "updates":
		if request.Epoch == 0 {
			return Response{Error: "epoch is required"}
		}
		updates, err := server.Worker.UpdatesSince(context.Background(), request.Region, request.Epoch, request.Sequence)
		if err != nil {
			return Response{Error: err.Error()}
		}
		return Response{Updates: updates}
	default:
		return Response{Error: "unknown operation"}
	}
}

type Client struct {
	Transport transport.Transport
}

func (client *Client) FetchSnapshot(ctx context.Context, peerAddress string, id region.ID, epoch uint64) (region.Snapshot, error) {
	response, err := client.roundTrip(ctx, peerAddress, Request{Operation: "snapshot", Region: id, Epoch: epoch})
	if err != nil {
		return region.Snapshot{}, err
	}
	if response.Error != "" {
		return region.Snapshot{}, errors.New(response.Error)
	}
	if response.Snapshot.Region != id {
		return region.Snapshot{}, errors.New("snapshot region mismatch")
	}
	if epoch != 0 && response.Snapshot.Epoch != epoch {
		return region.Snapshot{}, errors.New("snapshot epoch mismatch")
	}
	if response.Snapshot.State == region.Migrating {
		return region.Snapshot{}, errors.New("cannot fetch a migrating region")
	}
	return response.Snapshot, nil
}

func (client *Client) FetchUpdates(ctx context.Context, peerAddress string, id region.ID, epoch, sequence uint64) ([]region.Update, error) {
	response, err := client.roundTrip(ctx, peerAddress, Request{Operation: "updates", Region: id, Epoch: epoch, Sequence: sequence})
	if err != nil {
		return nil, err
	}
	if response.Error != "" {
		return nil, errors.New(response.Error)
	}
	for index, update := range response.Updates {
		if update.Region != id || update.Epoch != epoch {
			return nil, errors.New("update region or epoch mismatch")
		}
		if index > 0 && update.Sequence != response.Updates[index-1].Sequence+1 {
			return nil, errors.New("update sequence is not contiguous")
		}
	}
	return response.Updates, nil
}

func (client *Client) roundTrip(ctx context.Context, peerAddress string, request Request) (Response, error) {
	if client.Transport == nil {
		return Response{}, errors.New("transport is required")
	}
	stream, err := client.Transport.OpenStream(ctx, peerAddress, Protocol)
	if err != nil {
		return Response{}, err
	}
	defer stream.Close()
	if err := json.NewEncoder(stream).Encode(request); err != nil {
		return Response{}, fmt.Errorf("encode request: %w", err)
	}
	if err := stream.CloseWrite(); err != nil {
		return Response{}, fmt.Errorf("close request stream: %w", err)
	}
	var response Response
	decoder := json.NewDecoder(io.LimitReader(stream, MaxMessageBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&response); err != nil {
		return Response{}, fmt.Errorf("decode response: %w", err)
	}
	return response, nil
}

type RemotePeer struct {
	Transport transport.Transport
	Address   string
	Epoch     uint64
}

func (peer *RemotePeer) Snapshot(ctx context.Context, id region.ID) (region.Snapshot, error) {
	client := Client{Transport: peer.Transport}
	return client.FetchSnapshot(ctx, peer.Address, id, peer.Epoch)
}

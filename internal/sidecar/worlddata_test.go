package sidecar

import (
	"context"
	"testing"

	"github.com/WeaveryMC/loom/internal/worldstore"
	worldstorev1 "github.com/WeaveryMC/loom/proto/loom/worldstore/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestParseWorldDataWriteValidationAndLimit(t *testing.T) {
	payload := make([]byte, worldstore.MaxWorldDataBytes)
	operation := make([]byte, 16)
	operation[0] = 1
	request := &worldstorev1.CommitWorldDataRequest{
		NodeId: "node-a", World: "minecraft:overworld", Name: "level.dat", Epoch: 1,
		OperationId: operation, Payload: payload,
	}
	write, err := parseWorldDataWrite("node-a", request)
	if err != nil || write.World != request.GetWorld() || write.Name != request.GetName() || len(write.Payload) != len(payload) {
		t.Fatalf("maximum world-data write: %+v, %v", write, err)
	}
	invalid := []*worldstorev1.CommitWorldDataRequest{
		{NodeId: "node-a", World: "bad world", Name: "level.dat", Epoch: 1, OperationId: operation, Payload: []byte("x")},
		{NodeId: "node-a", World: "minecraft:overworld", Name: "../level.dat", Epoch: 1, OperationId: operation, Payload: []byte("x")},
		{NodeId: "node-a", World: "minecraft:overworld", Name: "level.dat", Epoch: 0, OperationId: operation, Payload: []byte("x")},
		{NodeId: "node-a", World: "minecraft:overworld", Name: "level.dat", Epoch: 1, OperationId: []byte{1}, Payload: []byte("x")},
		{NodeId: "node-a", World: "minecraft:overworld", Name: "level.dat", Epoch: 1, OperationId: operation, Payload: make([]byte, worldstore.MaxWorldDataBytes+1)},
	}
	for index, candidate := range invalid {
		if _, err := parseWorldDataWrite("node-a", candidate); err == nil {
			t.Fatalf("invalid world-data write %d was accepted", index)
		}
	}
}

type recordingWorldDataClient struct {
	worldstorev1.WorldStoreServiceClient
	lastHead *worldstorev1.ReadWorldHeadRequest
}

func (client *recordingWorldDataClient) CommitWorldData(context.Context, *worldstorev1.CommitWorldDataRequest, ...grpc.CallOption) (*worldstorev1.WorldDataReceipt, error) {
	return nil, status.Error(codes.Unimplemented, "not used")
}

func (client *recordingWorldDataClient) ReadWorldData(context.Context, *worldstorev1.ReadWorldDataRequest, ...grpc.CallOption) (*worldstorev1.StoredWorldData, error) {
	return nil, status.Error(codes.Unimplemented, "not used")
}

func (client *recordingWorldDataClient) ReadWorldHead(_ context.Context, request *worldstorev1.ReadWorldHeadRequest, _ ...grpc.CallOption) (*worldstorev1.WorldHead, error) {
	client.lastHead = request
	return &worldstorev1.WorldHead{World: request.GetWorld()}, nil
}

func TestWorldStoreProxyValidatesWorldDataRequests(t *testing.T) {
	client := &recordingWorldDataClient{}
	proxy, err := NewWorldStoreProxy("node-a", client)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := proxy.ReadWorldData(context.Background(), &worldstorev1.ReadWorldDataRequest{
		NodeId: "node-b", World: "minecraft:overworld", Name: "level.dat", Epoch: 1,
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("forged world-data read node: %v", err)
	}
	if _, err := proxy.ReadWorldHead(context.Background(), &worldstorev1.ReadWorldHeadRequest{
		NodeId: "node-a", World: "minecraft:overworld", Epoch: 0,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("world-data head with epoch zero: %v", err)
	}
	if _, err := proxy.ReadWorldHead(context.Background(), &worldstorev1.ReadWorldHeadRequest{
		NodeId: "node-a", World: "minecraft:overworld", Epoch: 1,
	}); err != nil || client.lastHead == nil || client.lastHead.GetEpoch() != 1 {
		t.Fatalf("valid world-data head proxy call: %+v, %v", client.lastHead, err)
	}
}

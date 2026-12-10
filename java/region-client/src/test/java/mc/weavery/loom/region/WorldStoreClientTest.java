package mc.weavery.loom.region;

import com.google.protobuf.ByteString;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import mc.weavery.loom.worldstore.v1.ChunkReceipt;
import mc.weavery.loom.worldstore.v1.CommitChunkRequest;
import mc.weavery.loom.worldstore.v1.ReadChunkRequest;
import mc.weavery.loom.worldstore.v1.StoredChunk;
import mc.weavery.loom.worldstore.v1.WorldStoreServiceGrpc;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class WorldStoreClientTest {
    @Test
    void checksCommitReceiptsAndValidatesReadsAcrossEpochs() throws Exception {
        byte[] payload = {1, 2, 3};
        ByteString checksum = ByteString.copyFrom(MessageDigest.getInstance("SHA-256").digest(payload));
        AtomicReference<CommitChunkRequest> committed = new AtomicReference<>();
        Server server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(new WorldStoreServiceGrpc.WorldStoreServiceImplBase() {
                    @Override
                    public void commitChunk(CommitChunkRequest request, StreamObserver<ChunkReceipt> observer) {
                        CommitChunkRequest original = committed.updateAndGet(existing -> existing == null ? request : existing);
                        observer.onNext(ChunkReceipt.newBuilder().setSequence(1).setChecksum(checksum)
                                .setChunk(original.getChunk()).setWrittenEpoch(original.getEpoch())
                                .setOperationId(original.getOperationId()).build());
                        observer.onCompleted();
                    }

                    @Override
                    public void readChunk(ReadChunkRequest request, StreamObserver<StoredChunk> observer) {
                        observer.onNext(StoredChunk.newBuilder().setReceipt(ChunkReceipt.newBuilder().setSequence(1)
                                        .setChecksum(checksum).setChunk(request.getChunk()).setWrittenEpoch(1)
                                        .setOperationId(committed.get().getOperationId()))
                                .setPayload(request.getEpoch() == 3 ? ByteString.copyFrom(new byte[]{4})
                                        : ByteString.copyFrom(payload)).build());
                        observer.onCompleted();
                    }
                }).build().start();
        try (WorldStoreClient client = new WorldStoreClient("127.0.0.1:" + server.getPort(), "node-a", Duration.ofSeconds(5))) {
            RegionId region = new RegionId("minecraft:overworld", -1, 0);
            UUID operation = new UUID(1, 2);
            assertEquals(1L, client.commitChunk(region, -1, 0, 1, operation, 0, payload));
            assertEquals(1L, client.commitChunk(region, -1, 0, 1, operation, 0, payload));
            assertEquals("node-a", committed.get().getNodeId());
            assertThrows(IllegalStateException.class, () -> client.commitChunk(region, -1, 0, 1, new UUID(1, 3), 0, payload));
            WorldStoreClient.StoredChunk loaded = client.readChunk(region, -1, 0, 2);
            assertEquals(1L, loaded.sequence());
            assertEquals(1L, loaded.writtenEpoch());
            loaded.payload()[0] = 4;
            assertArrayEquals(payload, loaded.payload());
            assertThrows(IllegalStateException.class, () -> client.readChunk(region, -1, 0, 3));
            assertThrows(IllegalArgumentException.class, () -> client.readChunk(region, 0, 0, 2));
        } finally {
            server.shutdownNow();
            server.awaitTermination(5, TimeUnit.SECONDS);
        }
    }
}

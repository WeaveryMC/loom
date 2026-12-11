package mc.weavery.loom.region;

import com.google.protobuf.ByteString;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import mc.weavery.loom.worldstore.v1.CommitRegionSnapshotRequest;
import mc.weavery.loom.worldstore.v1.ReadLatestRegionSnapshotRequest;
import mc.weavery.loom.worldstore.v1.RegionSnapshotReceipt;
import mc.weavery.loom.worldstore.v1.StoredRegionSnapshot;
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

class WorldStoreRegionSnapshotClientTest {
    @Test
    void checksSnapshotReceiptsPayloadsAndEpochs() throws Exception {
        byte[] payload = {1, 2, 3};
        ByteString checksum = ByteString.copyFrom(MessageDigest.getInstance("SHA-256").digest(payload));
        AtomicReference<CommitRegionSnapshotRequest> committed = new AtomicReference<>();
        Server server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(new WorldStoreServiceGrpc.WorldStoreServiceImplBase() {
                    @Override
                    public void commitRegionSnapshot(CommitRegionSnapshotRequest request,
                                                     StreamObserver<RegionSnapshotReceipt> observer) {
                        CommitRegionSnapshotRequest original = committed.updateAndGet(
                                existing -> existing == null ? request : existing);
                        observer.onNext(receipt(original.getRegion(), 1, original.getEpoch(),
                                original.getOperationId(), checksum));
                        observer.onCompleted();
                    }

                    @Override
                    public void readLatestRegionSnapshot(ReadLatestRegionSnapshotRequest request,
                                                         StreamObserver<StoredRegionSnapshot> observer) {
                        long writtenEpoch = request.getEpoch() == 4 ? 5 : 1;
                        ByteString storedChecksum = request.getEpoch() == 3
                                ? ByteString.copyFrom(new byte[32]) : checksum;
                        observer.onNext(StoredRegionSnapshot.newBuilder()
                                .setReceipt(receipt(request.getRegion(), 1, writtenEpoch,
                                        committed.get().getOperationId(), storedChecksum))
                                .setPayload(ByteString.copyFrom(payload)).build());
                        observer.onCompleted();
                    }

                    private RegionSnapshotReceipt receipt(mc.weavery.loom.region.v1.Region region, long sequence,
                                                          long epoch, ByteString operation, ByteString digest) {
                        return RegionSnapshotReceipt.newBuilder().setRegion(region).setSequence(sequence)
                                .setWrittenEpoch(epoch).setOperationId(operation).setChecksum(digest)
                                .setWriterNodeId("node-a").setChunkCount(64).build();
                    }
                }).build().start();
        try (WorldStoreClient client = new WorldStoreClient(
                "127.0.0.1:" + server.getPort(), "node-a", Duration.ofSeconds(5))) {
            RegionId region = new RegionId("minecraft:overworld", 100, 100);
            UUID operation = new UUID(1, 2);
            assertEquals(1L, client.commitRegionSnapshot(region, 1, operation, 0, 64,
                    "moonrise-region-checkpoint-v1", payload));
            assertEquals(1L, client.commitRegionSnapshot(region, 1, operation, 0, 64,
                    "moonrise-region-checkpoint-v1", payload));
            assertEquals("node-a", committed.get().getNodeId());
            assertThrows(IllegalStateException.class, () -> client.commitRegionSnapshot(region, 1,
                    new UUID(1, 3), 0, 64, "moonrise-region-checkpoint-v1", payload));

            WorldStoreClient.StoredRegionSnapshot loaded = client.readLatestRegionSnapshot(region, 2);
            assertEquals(1L, loaded.sequence());
            assertEquals(1L, loaded.writtenEpoch());
            assertEquals(operation, loaded.operationId());
            assertEquals("node-a", loaded.writerNodeId());
            assertEquals(64, loaded.chunkCount());
            loaded.payload()[0] = 4;
            assertArrayEquals(payload, loaded.payload());
            assertThrows(IllegalStateException.class, () -> client.readLatestRegionSnapshot(region, 3));
            assertThrows(IllegalStateException.class, () -> client.readLatestRegionSnapshot(region, 4));
            assertThrows(IllegalArgumentException.class, () -> client.commitRegionSnapshot(region, 1,
                    operation, 0, 63, "moonrise-region-checkpoint-v1", payload));
            assertThrows(IllegalArgumentException.class, () -> client.commitRegionSnapshot(region, 1,
                    operation, 0, 64, "unknown-format", payload));
        } finally {
            server.shutdownNow();
            server.awaitTermination(5, TimeUnit.SECONDS);
        }
    }
}

package mc.weavery.loom.region;

import com.google.protobuf.ByteString;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import mc.weavery.loom.worldstore.v1.Chunk;
import mc.weavery.loom.worldstore.v1.ChunkHead;
import mc.weavery.loom.worldstore.v1.ChunkReceipt;
import mc.weavery.loom.worldstore.v1.CommitBatchEntry;
import mc.weavery.loom.worldstore.v1.CommitBatchRequest;
import mc.weavery.loom.worldstore.v1.CommitBatchResponse;
import mc.weavery.loom.worldstore.v1.CommitChunkRequest;
import mc.weavery.loom.worldstore.v1.ListRegionChunkHeadsRequest;
import mc.weavery.loom.worldstore.v1.ListRegionChunkHeadsResponse;
import mc.weavery.loom.worldstore.v1.ReadChunkRequest;
import mc.weavery.loom.worldstore.v1.ReadRegionHeadRequest;
import mc.weavery.loom.worldstore.v1.StoredChunk;
import mc.weavery.loom.worldstore.v1.WorldStoreServiceGrpc;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class WorldStoreClientExtensionTest {
    @Test
    void checksTypedChunkBatchAndRegionHeadReads() throws Exception {
        byte[] chunkPayload = {1, 2, 3};
        byte[] entityPayload = {4, 5};
        byte[] poiPayload = {6};
        AtomicReference<CommitChunkRequest> chunkRequest = new AtomicReference<>();
        AtomicReference<CommitBatchRequest> batchRequest = new AtomicReference<>();
        AtomicReference<ReadRegionHeadRequest> headRequest = new AtomicReference<>();
        AtomicReference<ListRegionChunkHeadsRequest> listRequest = new AtomicReference<>();
        Server server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(new WorldStoreServiceGrpc.WorldStoreServiceImplBase() {
                    @Override
                    public void commitChunk(CommitChunkRequest request, StreamObserver<ChunkReceipt> observer) {
                        chunkRequest.set(request);
                        observer.onNext(receipt(request.getChunk(), 5, request.getEpoch(),
                                request.getOperationId(), request.getPayload()));
                        observer.onCompleted();
                    }

                    @Override
                    public void commitBatch(CommitBatchRequest request, StreamObserver<CommitBatchResponse> observer) {
                        batchRequest.set(request);
                        CommitBatchResponse.Builder response = CommitBatchResponse.newBuilder();
                        for (int i = 0; i < request.getEntriesCount(); i++) {
                            CommitBatchEntry entry = request.getEntries(i);
                            response.addReceipts(receipt(entry.getChunk(), 6 + i, request.getEpoch(),
                                    entry.getOperationId(), entry.getPayload()));
                        }
                        observer.onNext(response.build());
                        observer.onCompleted();
                    }

                    @Override
                    public void readChunk(ReadChunkRequest request, StreamObserver<StoredChunk> observer) {
                        observer.onNext(StoredChunk.newBuilder()
                                .setReceipt(receipt(request.getChunk(), 5, request.getEpoch(),
                                        ByteString.copyFrom(new byte[16]), ByteString.copyFrom(entityPayload)))
                                .setPayload(ByteString.copyFrom(entityPayload)).build());
                        observer.onCompleted();
                    }

                    @Override
                    public void readRegionHead(ReadRegionHeadRequest request, StreamObserver<mc.weavery.loom.worldstore.v1.RegionHead> observer) {
                        headRequest.set(request);
                        observer.onNext(mc.weavery.loom.worldstore.v1.RegionHead.newBuilder()
                                .setRegion(request.getRegion()).setRegionSequence(10).setSnapshotSequence(7)
                                .setWrittenEpoch(2).setWriterNodeId("node-a").build());
                        observer.onCompleted();
                    }

                    @Override
                    public void listRegionChunkHeads(ListRegionChunkHeadsRequest request,
                                                     StreamObserver<ListRegionChunkHeadsResponse> observer) {
                        listRequest.set(request);
                        observer.onNext(ListRegionChunkHeadsResponse.newBuilder()
                                .setRegion(request.getRegion()).setRegionSequence(10).setSnapshotSequence(7)
                                .setWrittenEpoch(2).setWriterNodeId("node-a")
                                .addChunks(ChunkHead.newBuilder().setChunk(Chunk.newBuilder()
                                        .setRegion(request.getRegion()).setX(8).setZ(-8)
                                        .setType(mc.weavery.loom.worldstore.v1.ChunkType.CHUNK_DATA))
                                        .setSequence(9).setWrittenEpoch(2))
                                .addChunks(ChunkHead.newBuilder().setChunk(Chunk.newBuilder()
                                        .setRegion(request.getRegion()).setX(8).setZ(-8)
                                        .setType(mc.weavery.loom.worldstore.v1.ChunkType.ENTITY_DATA))
                                        .setSequence(8).setWrittenEpoch(2))
                                .addChunks(ChunkHead.newBuilder().setChunk(Chunk.newBuilder()
                                        .setRegion(request.getRegion()).setX(9).setZ(-8)
                                        .setType(mc.weavery.loom.worldstore.v1.ChunkType.POI_DATA))
                                        .setSequence(10).setWrittenEpoch(2))
                                .build());
                        observer.onCompleted();
                    }
                }).build().start();
        try (WorldStoreClient client = new WorldStoreClient("127.0.0.1:" + server.getPort(), "node-a",
                Duration.ofSeconds(5))) {
            RegionId region = new RegionId("minecraft:overworld", 1, -1);
            UUID entityOperation = new UUID(1, 2);
            assertEquals(5L, client.commitChunk(region, 8, -8, WorldStoreClient.ChunkType.ENTITY_DATA, 2,
                    entityOperation, 0, entityPayload));
            assertEquals(mc.weavery.loom.worldstore.v1.ChunkType.ENTITY_DATA,
                    chunkRequest.get().getChunk().getType());
            WorldStoreClient.StoredChunk read = client.readChunk(region, 8, -8,
                    WorldStoreClient.ChunkType.ENTITY_DATA, 2);
            assertEquals(5L, read.sequence());
            assertArrayEquals(entityPayload, read.payload());

            List<Long> sequences = client.commitBatch(region, 2, List.of(
                    new WorldStoreClient.BatchWrite(8, -8, WorldStoreClient.ChunkType.CHUNK_DATA,
                            new UUID(3, 4), 0, chunkPayload),
                    new WorldStoreClient.BatchWrite(9, -8, WorldStoreClient.ChunkType.POI_DATA,
                            new UUID(5, 6), 0, poiPayload)));
            assertEquals(List.of(6L, 7L), sequences);
            assertEquals("node-a", batchRequest.get().getNodeId());
            assertEquals(2, batchRequest.get().getEntriesCount());
            assertEquals(mc.weavery.loom.worldstore.v1.ChunkType.CHUNK_DATA,
                    batchRequest.get().getEntries(0).getChunk().getType());
            assertEquals(mc.weavery.loom.worldstore.v1.ChunkType.POI_DATA,
                    batchRequest.get().getEntries(1).getChunk().getType());

            WorldStoreClient.RegionHead head = client.readRegionHead(region, 2);
            assertEquals(10L, head.regionSequence());
            assertEquals(7L, head.snapshotSequence());
            assertEquals(2L, head.writtenEpoch());
            assertEquals("node-a", head.writerNodeId());
            assertEquals(2L, headRequest.get().getEpoch());
            WorldStoreClient.RegionChunkHeads listed = client.listRegionChunkHeads(region, 2);
            assertEquals(10L, listed.regionSequence());
            assertEquals(3, listed.chunks().size());
            assertEquals(WorldStoreClient.ChunkType.ENTITY_DATA, listed.chunks().get(1).type());
            assertEquals(8L, listed.chunks().get(1).sequence());
            assertEquals(2L, listRequest.get().getEpoch());
            assertThrows(IllegalArgumentException.class, () -> client.commitBatch(region, 2, List.of(
                    new WorldStoreClient.BatchWrite(8, -8, WorldStoreClient.ChunkType.ENTITY_DATA,
                            new UUID(7, 8), 0, entityPayload),
                    new WorldStoreClient.BatchWrite(8, -8, WorldStoreClient.ChunkType.ENTITY_DATA,
                            new UUID(9, 10), 0, entityPayload))));
            assertThrows(IllegalArgumentException.class, () -> client.commitBatch(region, 2, List.of(
                    new WorldStoreClient.BatchWrite(8, -8, WorldStoreClient.ChunkType.CHUNK_DATA,
                            new UUID(7, 8), 0, chunkPayload),
                    new WorldStoreClient.BatchWrite(9, -8, WorldStoreClient.ChunkType.POI_DATA,
                            new UUID(7, 8), 0, poiPayload))));
            List<WorldStoreClient.BatchWrite> tooMany = new ArrayList<>();
            for (int i = 0; i < 65; i++) {
                tooMany.add(new WorldStoreClient.BatchWrite(8, -8, WorldStoreClient.ChunkType.CHUNK_DATA,
                        new UUID(100 + i, 200 + i), 0, chunkPayload));
            }
            assertThrows(IllegalArgumentException.class, () -> client.commitBatch(region, 2, tooMany));
        } finally {
            server.shutdownNow();
            server.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private static ChunkReceipt receipt(Chunk chunk, long sequence, long epoch, ByteString operation, ByteString payload) {
        return ChunkReceipt.newBuilder().setSequence(sequence).setChecksum(checksum(payload))
                .setChunk(chunk).setWrittenEpoch(epoch).setOperationId(operation).build();
    }

    private static ByteString checksum(ByteString data) {
        try {
            return ByteString.copyFrom(MessageDigest.getInstance("SHA-256").digest(data.toByteArray()));
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }
}

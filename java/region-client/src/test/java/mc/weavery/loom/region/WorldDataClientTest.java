package mc.weavery.loom.region;

import com.google.protobuf.ByteString;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import mc.weavery.loom.worldstore.v1.CommitWorldDataRequest;
import mc.weavery.loom.worldstore.v1.ReadWorldDataRequest;
import mc.weavery.loom.worldstore.v1.ReadWorldHeadRequest;
import mc.weavery.loom.worldstore.v1.StoredWorldData;
import mc.weavery.loom.worldstore.v1.WorldDataHeadEntry;
import mc.weavery.loom.worldstore.v1.WorldDataReceipt;
import mc.weavery.loom.worldstore.v1.WorldHead;
import mc.weavery.loom.worldstore.v1.WorldStoreServiceGrpc;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class WorldDataClientTest {
    @Test
    void commitsReadsHeadsAndValidatesWorldData() throws Exception {
        String world = "minecraft:overworld";
        long epoch = 7;
        ConcurrentHashMap<String, StoredWorldData> stored = new ConcurrentHashMap<>();
        AtomicLong worldVersion = new AtomicLong();
        AtomicReference<CommitWorldDataRequest> commitRequest = new AtomicReference<>();
        AtomicReference<ReadWorldDataRequest> readRequest = new AtomicReference<>();
        AtomicReference<ReadWorldHeadRequest> headRequest = new AtomicReference<>();
        AtomicBoolean corruptReceipt = new AtomicBoolean();
        AtomicBoolean corruptReadReceipt = new AtomicBoolean();
        AtomicReference<UnaryOperator<WorldHead>> headTransform = new AtomicReference<>();
        Server server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .maxInboundMessageSize(32 * 1024 * 1024)
                .addService(new WorldStoreServiceGrpc.WorldStoreServiceImplBase() {
                    @Override
                    public void commitWorldData(CommitWorldDataRequest request, StreamObserver<WorldDataReceipt> observer) {
                        commitRequest.set(request);
                        String key = request.getWorld() + "\u0000" + request.getName();
                        StoredWorldData previous = stored.get(key);
                        long sequence = previous == null ? 1 : previous.getReceipt().getSequence() + 1;
                        WorldDataReceipt receipt = WorldDataReceipt.newBuilder()
                                .setWorld(request.getWorld()).setName(request.getName()).setSequence(sequence)
                                .setVersion(worldVersion.incrementAndGet()).setWrittenEpoch(request.getEpoch())
                                .setOperationId(request.getOperationId()).setWriterNodeId(request.getNodeId())
                                .setChecksum(corruptReceipt.get() ? ByteString.copyFrom(new byte[32])
                                        : checksum(request.getPayload()))
                                .build();
                        stored.put(key, StoredWorldData.newBuilder().setReceipt(receipt)
                                .setPayload(request.getPayload()).build());
                        observer.onNext(receipt);
                        observer.onCompleted();
                    }

                    @Override
                    public void readWorldData(ReadWorldDataRequest request, StreamObserver<StoredWorldData> observer) {
                        readRequest.set(request);
                        StoredWorldData value = stored.get(request.getWorld() + "\u0000" + request.getName());
                        if (value == null) {
                            observer.onError(Status.NOT_FOUND.asRuntimeException());
                            return;
                        }
                        StoredWorldData response = value;
                        if (corruptReadReceipt.get()) {
                            response = StoredWorldData.newBuilder(value).setReceipt(
                                    value.getReceipt().toBuilder().setChecksum(ByteString.copyFrom(new byte[32]))).build();
                        }
                        observer.onNext(response);
                        observer.onCompleted();
                    }

                    @Override
                    public void readWorldHead(ReadWorldHeadRequest request, StreamObserver<WorldHead> observer) {
                        headRequest.set(request);
                        WorldHead.Builder head = WorldHead.newBuilder().setWorld(request.getWorld());
                        List<StoredWorldData> entries = new ArrayList<>();
                        for (StoredWorldData value : stored.values()) {
                            if (value.getReceipt().getWorld().equals(request.getWorld())) {
                                entries.add(value);
                            }
                        }
                        entries.sort(Comparator.comparing(value -> value.getReceipt().getName()));
                        StoredWorldData latest = null;
                        for (StoredWorldData value : entries) {
                            WorldDataReceipt receipt = value.getReceipt();
                            head.addEntries(WorldDataHeadEntry.newBuilder().setName(receipt.getName())
                                    .setSequence(receipt.getSequence()).setVersion(receipt.getVersion())
                                    .setWrittenEpoch(receipt.getWrittenEpoch())
                                    .setWriterNodeId(receipt.getWriterNodeId())
                                    .setChecksum(receipt.getChecksum()).build());
                            if (latest == null || receipt.getVersion() > latest.getReceipt().getVersion()) {
                                latest = value;
                            }
                        }
                        if (latest != null) {
                            head.setVersion(latest.getReceipt().getVersion())
                                    .setWrittenEpoch(latest.getReceipt().getWrittenEpoch())
                                    .setWriterNodeId(latest.getReceipt().getWriterNodeId());
                        }
                        WorldHead response = head.build();
                        UnaryOperator<WorldHead> transform = headTransform.get();
                        if (transform != null) {
                            response = transform.apply(response);
                        }
                        observer.onNext(response);
                        observer.onCompleted();
                    }
                }).build().start();
        try (WorldStoreClient client = new WorldStoreClient("127.0.0.1:" + server.getPort(), "node-a",
                Duration.ofSeconds(5))) {
            byte[] level = "level-data".getBytes();
            byte[] chunks = "chunks-data".getBytes();
            UUID op1 = new UUID(1, 2);
            WorldStoreClient.WorldDataCommit first = client.commitWorldData(world, "level.dat", epoch, op1, 0, level);
            assertEquals(1L, first.sequence());
            assertEquals(1L, first.version());
            assertEquals(epoch, first.writtenEpoch());
            assertEquals(op1, first.operationId());
            assertEquals("node-a", first.writerNodeId());
            assertArrayEquals(MessageDigest.getInstance("SHA-256").digest(level), first.checksum());
            assertEquals("node-a", commitRequest.get().getNodeId());
            assertEquals(world, commitRequest.get().getWorld());
            assertEquals("level.dat", commitRequest.get().getName());
            assertEquals(0L, commitRequest.get().getPreviousSequence());
            assertArrayEquals(level, commitRequest.get().getPayload().toByteArray());

            assertEquals(2L, client.commitWorldData(world, "data/chunks.dat", epoch, new UUID(3, 4), 0, chunks).version());
            WorldStoreClient.WorldDataCommit secondLevel = client.commitWorldData(world, "level.dat", epoch,
                    new UUID(5, 6), 1, "level-data-2".getBytes());
            assertEquals(2L, secondLevel.sequence());
            assertEquals(3L, secondLevel.version());

            WorldStoreClient.WorldDataSnapshot read = client.readWorldData(world, "level.dat", epoch);
            assertArrayEquals("level-data-2".getBytes(), read.payload());
            assertEquals(2L, read.receipt().sequence());
            assertEquals(3L, read.receipt().version());
            assertEquals("node-a", read.receipt().writerNodeId());
            assertEquals("level.dat", readRequest.get().getName());

            WorldStoreClient.WorldDataHead head = client.readWorldHead(world, epoch);
            assertEquals(3L, head.version());
            assertEquals(epoch, head.writtenEpoch());
            assertEquals("node-a", head.writerNodeId());
            assertEquals(2, head.entries().size());
            assertEquals("data/chunks.dat", head.entries().get(0).name());
            assertEquals(1L, head.entries().get(0).sequence());
            assertEquals(2L, head.entries().get(0).version());
            assertEquals("level.dat", head.entries().get(1).name());
            assertEquals(2L, head.entries().get(1).sequence());
            assertEquals(3L, head.entries().get(1).version());
            assertEquals("node-a", headRequest.get().getNodeId());
            assertEquals(epoch, headRequest.get().getEpoch());

            WorldStoreClient.WorldDataHead empty = client.readWorldHead("minecraft:the_end", epoch);
            assertEquals(0L, empty.version());
            assertEquals(0L, empty.writtenEpoch());
            assertEquals("", empty.writerNodeId());
            assertEquals(List.of(), empty.entries());

            headTransform.set(value -> value.toBuilder().setVersion(4).build());
            assertThrows(IllegalStateException.class, () -> client.readWorldHead(world, epoch));
            headTransform.set(value -> {
                WorldHead.Builder builder = value.toBuilder();
                builder.setEntries(0, builder.getEntries(0).toBuilder().setVersion(3).build());
                return builder.build();
            });
            assertThrows(IllegalStateException.class, () -> client.readWorldHead(world, epoch));
            headTransform.set(value -> {
                WorldHead.Builder builder = value.toBuilder();
                builder.setEntries(0, builder.getEntries(0).toBuilder().setWrittenEpoch(epoch + 1).build());
                return builder.build();
            });
            assertThrows(IllegalStateException.class, () -> client.readWorldHead(world, epoch));
            headTransform.set(value -> value.toBuilder().setWriterNodeId("node-b").build());
            assertThrows(IllegalStateException.class, () -> client.readWorldHead(world, epoch));
            headTransform.set(value -> value.toBuilder().setVersion(1).build());
            assertThrows(IllegalStateException.class, () -> client.readWorldHead("minecraft:the_end", epoch));
            headTransform.set(null);

            corruptReadReceipt.set(true);
            assertThrows(IllegalStateException.class, () -> client.readWorldData(world, "level.dat", epoch));
            corruptReadReceipt.set(false);

            byte[] large = new byte[16 * 1024 * 1024];
            assertEquals(4L, client.commitWorldData(world, "data/large.dat", epoch, new UUID(11, 12), 0, large).version());
            assertArrayEquals(large, client.readWorldData(world, "data/large.dat", epoch).payload());

            corruptReceipt.set(true);
            assertThrows(IllegalStateException.class, () -> client.commitWorldData(world, "data/raids.dat", epoch,
                    new UUID(7, 8), 0, "raids".getBytes()));

            assertThrows(IllegalArgumentException.class, () -> client.commitWorldData("bad world", "level.dat",
                    epoch, new UUID(9, 10), 0, level));
            assertThrows(IllegalArgumentException.class, () -> client.commitWorldData(world, "../level.dat",
                    epoch, new UUID(9, 10), 0, level));
            assertThrows(IllegalArgumentException.class, () -> client.commitWorldData(world, "data//chunks.dat",
                    epoch, new UUID(9, 10), 0, level));
            assertThrows(IllegalArgumentException.class, () -> client.commitWorldData(world, "level.dat", 0,
                    new UUID(9, 10), 0, level));
            assertThrows(IllegalArgumentException.class, () -> client.commitWorldData(world, "level.dat", epoch,
                    new UUID(0, 0), 0, level));
            assertThrows(IllegalArgumentException.class, () -> client.commitWorldData(world, "level.dat", epoch,
                    new UUID(9, 10), 0, new byte[0]));
            assertThrows(IllegalArgumentException.class, () -> client.commitWorldData(world, "level.dat", epoch,
                    new UUID(9, 10), 0, new byte[16 * 1024 * 1024 + 1]));
            assertThrows(IllegalArgumentException.class, () -> client.readWorldHead("bad world", epoch));
        } finally {
            server.shutdownNow();
            server.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private static ByteString checksum(ByteString data) {
        try {
            return ByteString.copyFrom(MessageDigest.getInstance("SHA-256").digest(data.toByteArray()));
        } catch (Exception impossible) {
            throw new AssertionError(impossible);
        }
    }
}

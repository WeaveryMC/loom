package mc.weavery.loom.region;

import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import mc.weavery.loom.region.v1.AuthorizeWriteRequest;
import mc.weavery.loom.region.v1.CheckpointMetadata;
import mc.weavery.loom.region.v1.CheckpointPayload;
import mc.weavery.loom.region.v1.CheckpointServiceGrpc;
import mc.weavery.loom.region.v1.GetCheckpointRequest;
import mc.weavery.loom.region.v1.LeaseResponse;
import mc.weavery.loom.region.v1.PutCheckpointRequest;
import mc.weavery.loom.region.v1.RegionServiceGrpc;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class CheckpointControlClientTest {
    private static final String ID = "0123456789abcdef0123456789abcdef";
    private static final RegionId REGION = new RegionId("minecraft:overworld", 2, -3);
    private static final byte[] PAYLOAD = {1, 2, 3, 4};
    private Server server;
    private CheckpointControlClient checkpointClient;
    private CheckpointControlClient sourceClient;
    private RegionControlClient regionClient;
    private boolean badChecksum;
    private String owner = "node-a";

    @BeforeEach
    void start() throws Exception {
        CheckpointServiceGrpc.CheckpointServiceImplBase checkpointService = new CheckpointServiceGrpc.CheckpointServiceImplBase() {
            @Override
            public void putCheckpoint(PutCheckpointRequest request, StreamObserver<CheckpointMetadata> observer) {
                observer.onNext(metadata());
                observer.onCompleted();
            }

            @Override
            public void getCheckpoint(GetCheckpointRequest request, StreamObserver<CheckpointPayload> observer) {
                observer.onNext(CheckpointPayload.newBuilder().setMetadata(metadata()).setPayload(ByteString.copyFrom(PAYLOAD)).build());
                observer.onCompleted();
            }
        };
        RegionServiceGrpc.RegionServiceImplBase regionService = new RegionServiceGrpc.RegionServiceImplBase() {
            @Override
            public void authorizeWrite(AuthorizeWriteRequest request, StreamObserver<LeaseResponse> observer) {
                observer.onNext(LeaseResponse.newBuilder().setEpoch(1).setOwner(owner).setState("leader")
                        .setLeaseExpiresAt(Timestamp.newBuilder().setSeconds(Instant.now().plusSeconds(30).getEpochSecond()).build()).build());
                observer.onCompleted();
            }
        };
        server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(checkpointService).addService(regionService).build().start();
        String target = "127.0.0.1:" + server.getPort();
        checkpointClient = new CheckpointControlClient(target, "node-b", Duration.ofSeconds(2));
        sourceClient = new CheckpointControlClient(target, "node-a", Duration.ofSeconds(2));
        regionClient = new RegionControlClient(target, "node-a", Duration.ofSeconds(10), Duration.ofSeconds(2));
    }

    @AfterEach
    void stop() {
        if (checkpointClient != null) checkpointClient.close();
        if (sourceClient != null) sourceClient.close();
        if (regionClient != null) regionClient.close();
        if (server != null) server.shutdownNow();
    }

    @Test
    void validatesCheckpointAndCurrentWriter() {
        CheckpointMetadata metadata = sourceClient.putCheckpoint(REGION, 1, "node-b", PAYLOAD);
        assertEquals(ID, metadata.getId());
        CheckpointPayload response = checkpointClient.getCheckpoint(ID, "node-a", "loopback", REGION, 1);
        assertArrayEquals(PAYLOAD, response.getPayload().toByteArray());
        assertEquals(1, regionClient.authorizeWrite(REGION, 1).epoch());
    }

    @Test
    void rejectsWrongSourceAndChecksum() {
        assertThrows(IllegalStateException.class,
                () -> checkpointClient.getCheckpoint(ID, "node-b", "loopback", REGION, 1));
        badChecksum = true;
        assertThrows(IllegalStateException.class,
                () -> checkpointClient.getCheckpoint(ID, "node-a", "loopback", REGION, 1));
    }

    @Test
    void rejectsMismatchedWriter() {
        owner = "node-b";
        assertThrows(IllegalStateException.class, () -> regionClient.authorizeWrite(REGION, 1));
    }

    private CheckpointMetadata metadata() {
        return CheckpointMetadata.newBuilder().setId(ID).setRegion(REGION.toProto()).setEpoch(1)
                .setSourceNodeId("node-a").setTargetNodeId("node-b").setSize(PAYLOAD.length)
                .setChecksum(badChecksum ? "0".repeat(64) : digest()).setCreatedAt(Timestamp.getDefaultInstance()).build();
    }

    private static String digest() {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(PAYLOAD));
        } catch (Exception exception) {
            throw new AssertionError(exception);
        }
    }
}

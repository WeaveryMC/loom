package mc.weavery.loom.region;

import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import mc.weavery.loom.region.v1.AuthorizeWriteRequest;
import mc.weavery.loom.region.v1.CheckpointMetadata;
import mc.weavery.loom.region.v1.CheckpointPayload;
import mc.weavery.loom.region.v1.CheckpointReceiptRequest;
import mc.weavery.loom.region.v1.CheckpointServiceGrpc;
import mc.weavery.loom.region.v1.GetCheckpointRequest;
import mc.weavery.loom.region.v1.LeaseResponse;
import mc.weavery.loom.region.v1.PutCheckpointRequest;
import mc.weavery.loom.region.v1.RegionServiceGrpc;
import mc.weavery.loom.region.v1.Transfer;
import mc.weavery.loom.region.v1.TransferResponse;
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
import static org.junit.jupiter.api.Assertions.assertTrue;

final class CheckpointControlClientTest {
    private static final String ID = "0123456789abcdef0123456789abcdef";
    private static final RegionId REGION = new RegionId("minecraft:overworld", 2, -3);
    private static final byte[] PAYLOAD = new byte[5 * 1024 * 1024];
    private Server server;
    private CheckpointControlClient checkpointClient;
    private CheckpointControlClient sourceClient;
    private RegionControlClient regionClient;
    private boolean badChecksum;
    private boolean restoreConfirmed;
    private boolean omitReceipt;
    private Timestamp restoredAt;
    private CheckpointReceiptRequest lastReceiptRequest;
    private TransferResponse lastCompletion;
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

            @Override
            public void confirmRestored(CheckpointReceiptRequest request, StreamObserver<CheckpointMetadata> observer) {
                lastReceiptRequest = request;
                if (!omitReceipt) {
                    if (!restoreConfirmed) {
                        restoredAt = timestamp();
                    }
                    restoreConfirmed = true;
                }
                observer.onNext(metadata());
                observer.onCompleted();
            }

            @Override
            public void checkpointStatus(CheckpointReceiptRequest request, StreamObserver<CheckpointMetadata> observer) {
                lastReceiptRequest = request;
                if (!restoreConfirmed) {
                    observer.onError(Status.FAILED_PRECONDITION.withDescription("restore is not confirmed").asRuntimeException());
                    return;
                }
                observer.onNext(metadata());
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

            @Override
            public void completeTransfer(TransferResponse request, StreamObserver<LeaseResponse> observer) {
                lastCompletion = request;
                observer.onNext(LeaseResponse.newBuilder().setEpoch(2).setOwner("node-b").setState("leader")
                        .setLeaseExpiresAt(Timestamp.newBuilder().setSeconds(Instant.now().plusSeconds(30).getEpochSecond()).build()).build());
                observer.onCompleted();
            }
        };
        server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .maxInboundMessageSize(256 * 1024 * 1024 + 64 * 1024)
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
        assertThrows(StatusRuntimeException.class, () -> sourceClient.checkpointStatus(ID, "node-b", REGION, 1));
        CheckpointMetadata confirmed = checkpointClient.confirmRestored(response.getMetadata(), "loopback");
        assertTrue(confirmed.getRestored());
        assertEquals("node-b", lastReceiptRequest.getNodeId());
        assertEquals("loopback", lastReceiptRequest.getSourceAddress());
        assertEquals(response.getMetadata().getChecksum(), lastReceiptRequest.getChecksum());
        CheckpointMetadata status = sourceClient.checkpointStatus(ID, "node-b", REGION, 1);
        assertEquals(confirmed.getRestoredAt(), status.getRestoredAt());
        assertEquals("node-a", lastReceiptRequest.getNodeId());
        assertEquals("node-b", lastReceiptRequest.getTargetNodeId());
        assertEquals(1, regionClient.authorizeWrite(REGION, 1).epoch());
    }

    @Test
    void rejectsWrongSourceAndChecksum() {
        assertThrows(IllegalArgumentException.class,
                () -> checkpointClient.getCheckpoint(ID, "node-b", "loopback", REGION, 1));
        assertThrows(IllegalStateException.class,
                () -> checkpointClient.getCheckpoint(ID, "node-c", "loopback", REGION, 1));
        badChecksum = true;
        assertThrows(IllegalStateException.class,
                () -> checkpointClient.getCheckpoint(ID, "node-a", "loopback", REGION, 1));
    }

    @Test
    void rejectsDefaultReceiptTimestamps() {
        CheckpointMetadata invalid = metadata().toBuilder().setCreatedAt(Timestamp.getDefaultInstance()).build();
        assertThrows(IllegalStateException.class, () -> checkpointClient.confirmRestored(invalid, "loopback"));
    }

    @Test
    void rejectsMissingRestoreReceipt() {
        omitReceipt = true;
        assertThrows(IllegalStateException.class,
                () -> checkpointClient.confirmRestored(metadata(), "loopback"));
    }

    @Test
    void completionCarriesCheckpointID() {
        Transfer plan = Transfer.newBuilder().setEpoch(2).setSource("node-a").setTarget("node-b").build();
        assertEquals(2, regionClient.completeTransfer(plan, ID).epoch());
        assertEquals(ID, lastCompletion.getCheckpointId());
        regionClient.completeTransfer(plan);
        assertEquals("", lastCompletion.getCheckpointId());
        assertThrows(IllegalArgumentException.class, () -> regionClient.completeTransfer(plan, ""));
        assertThrows(IllegalArgumentException.class, () -> regionClient.completeTransfer(plan, "not-a-checkpoint"));
    }

    @Test
    void rejectsMismatchedWriter() {
        owner = "node-b";
        assertThrows(IllegalStateException.class, () -> regionClient.authorizeWrite(REGION, 1));
    }

    private CheckpointMetadata metadata() {
        CheckpointMetadata.Builder metadata = CheckpointMetadata.newBuilder().setId(ID).setRegion(REGION.toProto()).setEpoch(1)
                .setSourceNodeId("node-a").setTargetNodeId("node-b").setSize(PAYLOAD.length)
                .setChecksum(badChecksum ? "0".repeat(64) : digest()).setCreatedAt(timestamp());
        if (restoreConfirmed) {
            metadata.setRestored(true).setRestoredAt(restoredAt);
        }
        return metadata.build();
    }

    private static Timestamp timestamp() {
        Instant now = Instant.now();
        return Timestamp.newBuilder().setSeconds(now.getEpochSecond()).setNanos(now.getNano()).build();
    }

    private static String digest() {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(PAYLOAD));
        } catch (Exception exception) {
            throw new AssertionError(exception);
        }
    }
}

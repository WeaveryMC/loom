package mc.weavery.loom.region;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import mc.weavery.loom.region.v1.CheckpointMetadata;
import mc.weavery.loom.region.v1.CheckpointPayload;
import mc.weavery.loom.region.v1.CheckpointServiceGrpc;
import mc.weavery.loom.region.v1.GetCheckpointRequest;
import mc.weavery.loom.region.v1.PutCheckpointRequest;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/** Bounded loopback client for immutable checkpoint transfer. */
public final class CheckpointControlClient implements AutoCloseable {
    private static final int MAX_PAYLOAD_BYTES = 256 * 1024 * 1024;
    private static final Pattern NODE_ID = Pattern.compile("[A-Za-z0-9_.-]{1,64}");
    private static final Pattern CHECKPOINT_ID = Pattern.compile("[0-9a-f]{32}");
    private final String nodeId;
    private final Duration timeout;
    private final ManagedChannel channel;
    private final CheckpointServiceGrpc.CheckpointServiceBlockingStub stub;

    public CheckpointControlClient(String target, String nodeId, Duration timeout) {
        if (!target.startsWith("127.0.0.1:") && !target.startsWith("[::1]:") && !target.startsWith("localhost:")) {
            throw new IllegalArgumentException("checkpoint sidecar target must be loopback");
        }
        if (nodeId == null || !NODE_ID.matcher(nodeId).matches() || timeout == null || timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("invalid checkpoint node ID or timeout");
        }
        this.nodeId = nodeId;
        this.timeout = timeout;
        this.channel = ManagedChannelBuilder.forTarget(target).usePlaintext()
                .maxInboundMessageSize(MAX_PAYLOAD_BYTES + 64 * 1024).maxInboundMetadataSize(64 * 1024).build();
        this.stub = CheckpointServiceGrpc.newBlockingStub(channel);
    }

    public CheckpointMetadata putCheckpoint(RegionId region, long epoch, String targetNodeId, byte[] payload) {
        requireEpoch(epoch);
        if (targetNodeId == null || !NODE_ID.matcher(targetNodeId).matches() || targetNodeId.equals(nodeId)) {
            throw new IllegalArgumentException("invalid checkpoint target");
        }
        if (payload == null || payload.length == 0 || payload.length > MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("invalid checkpoint payload size");
        }
        CheckpointMetadata metadata = stub().putCheckpoint(PutCheckpointRequest.newBuilder()
                .setNodeId(nodeId).setRegion(region.toProto()).setEpoch(epoch)
                .setTargetNodeId(targetNodeId).setPayload(com.google.protobuf.ByteString.copyFrom(payload)).build());
        validateMetadata(metadata, region, epoch, nodeId, targetNodeId);
        if (metadata.getSize() != payload.length || !metadata.getChecksum().equals(digest(payload))) {
            throw new IllegalStateException("checkpoint response does not match the payload");
        }
        return metadata;
    }

    public CheckpointPayload getCheckpoint(String checkpointId, String sourceNodeId, String sourceAddress,
                                           RegionId region, long epoch) {
        requireEpoch(epoch);
        if (checkpointId == null || !CHECKPOINT_ID.matcher(checkpointId).matches()
                || sourceNodeId == null || !NODE_ID.matcher(sourceNodeId).matches()
                || sourceAddress == null || sourceAddress.isBlank()) {
            throw new IllegalArgumentException("invalid checkpoint request");
        }
        CheckpointPayload response = stub().getCheckpoint(GetCheckpointRequest.newBuilder()
                .setNodeId(nodeId).setCheckpointId(checkpointId).setSourceNodeId(sourceNodeId)
                .setSourceAddress(sourceAddress).setRegion(region.toProto()).setEpoch(epoch).build());
        if (response == null || !response.hasMetadata()) {
            throw new IllegalStateException("checkpoint metadata is required");
        }
        CheckpointMetadata metadata = response.getMetadata();
        if (!metadata.getId().equals(checkpointId)) {
            throw new IllegalStateException("checkpoint ID mismatch");
        }
        validateMetadata(metadata, region, epoch, sourceNodeId, nodeId);
        byte[] payload = response.getPayload().toByteArray();
        if (payload.length == 0 || payload.length > MAX_PAYLOAD_BYTES || metadata.getSize() != payload.length
                || !metadata.getChecksum().equals(digest(payload))) {
            throw new IllegalStateException("checkpoint payload validation failed");
        }
        return response;
    }

    private static void validateMetadata(CheckpointMetadata metadata, RegionId region, long epoch,
                                         String source, String target) {
        if (metadata == null || !CHECKPOINT_ID.matcher(metadata.getId()).matches()
                || metadata.getEpoch() != epoch || !metadata.getSourceNodeId().equals(source)
                || !metadata.getTargetNodeId().equals(target) || !metadata.hasCreatedAt()
                || metadata.getRegion().getWorld().equals(region.world())
                == false || metadata.getRegion().getX() != region.x() || metadata.getRegion().getZ() != region.z()
                || metadata.getSize() <= 0 || metadata.getSize() > MAX_PAYLOAD_BYTES
                || !metadata.getChecksum().matches("[0-9a-f]{64}")) {
            throw new IllegalStateException("checkpoint metadata validation failed");
        }
    }

    private static void requireEpoch(long epoch) {
        if (epoch <= 0) {
            throw new IllegalArgumentException("epoch must be positive");
        }
    }

    private static String digest(byte[] payload) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(payload));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    private CheckpointServiceGrpc.CheckpointServiceBlockingStub stub() {
        return stub.withDeadlineAfter(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    @Override
    public void close() {
        channel.shutdownNow();
        try {
            if (!channel.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new IllegalStateException("checkpoint sidecar channel did not stop before the timeout");
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while stopping checkpoint sidecar channel", exception);
        }
    }
}

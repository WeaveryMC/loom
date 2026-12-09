package mc.weavery.loom.region;

import com.google.protobuf.Timestamp;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import mc.weavery.loom.region.v1.CheckpointMetadata;
import mc.weavery.loom.region.v1.CheckpointPayload;
import mc.weavery.loom.region.v1.CheckpointReceiptRequest;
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
    private static final Pattern CHECKSUM = Pattern.compile("[0-9a-f]{64}");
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
                || sourceNodeId == null || !NODE_ID.matcher(sourceNodeId).matches() || sourceNodeId.equals(nodeId)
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

    /**
     * Called by the target only after the exact checkpoint returned by getCheckpoint
     * has been restored, verified, and committed at the new epoch.
     */
    public CheckpointMetadata confirmRestored(CheckpointMetadata checkpoint, String sourceAddress) {
        if (checkpoint == null) {
            throw new IllegalArgumentException("checkpoint metadata is required");
        }
        RegionId region = new RegionId(checkpoint.getRegion().getWorld(), checkpoint.getRegion().getX(), checkpoint.getRegion().getZ());
        long epoch = checkpoint.getEpoch();
        String source = checkpoint.getSourceNodeId();
        validateMetadata(checkpoint, region, epoch, source, nodeId);
        if (source.equals(nodeId)) {
            throw new IllegalArgumentException("checkpoint source and target must differ");
        }
        CheckpointReceiptRequest request = receiptRequest(checkpoint.getId(), source, nodeId, region, epoch)
                .setNodeId(nodeId).setSourceAddress(requireSourceAddress(sourceAddress))
                .setChecksum(checkpoint.getChecksum()).build();
        CheckpointMetadata metadata = stub().confirmRestored(request);
        validateReceipt(metadata, checkpoint.getId(), region, epoch, source, nodeId);
        if (!metadata.getChecksum().equals(checkpoint.getChecksum())) {
            throw new IllegalStateException("checkpoint restore receipt checksum mismatch");
        }
        return metadata;
    }

    /** Called by the source before completing the authority handoff. */
    public CheckpointMetadata checkpointStatus(String checkpointId, String targetNodeId, RegionId region, long epoch) {
        if (targetNodeId == null || !NODE_ID.matcher(targetNodeId).matches() || targetNodeId.equals(nodeId)) {
            throw new IllegalArgumentException("invalid checkpoint target");
        }
        CheckpointReceiptRequest request = receiptRequest(checkpointId, nodeId, targetNodeId, region, epoch)
                .setNodeId(nodeId).build();
        CheckpointMetadata metadata = stub().checkpointStatus(request);
        validateReceipt(metadata, checkpointId, region, epoch, nodeId, targetNodeId);
        return metadata;
    }

    private static CheckpointReceiptRequest.Builder receiptRequest(String checkpointId, String sourceNodeId,
                                                                    String targetNodeId, RegionId region, long epoch) {
        requireEpoch(epoch);
        if (checkpointId == null || !CHECKPOINT_ID.matcher(checkpointId).matches()
                || sourceNodeId == null || !NODE_ID.matcher(sourceNodeId).matches()
                || targetNodeId == null || !NODE_ID.matcher(targetNodeId).matches() || sourceNodeId.equals(targetNodeId)) {
            throw new IllegalArgumentException("invalid checkpoint receipt request");
        }
        return CheckpointReceiptRequest.newBuilder().setCheckpointId(checkpointId)
                .setSourceNodeId(sourceNodeId).setTargetNodeId(targetNodeId).setRegion(region.toProto()).setEpoch(epoch);
    }

    private static String requireSourceAddress(String sourceAddress) {
        if (sourceAddress == null || sourceAddress.isBlank()) {
            throw new IllegalArgumentException("checkpoint source address is required");
        }
        return sourceAddress;
    }

    private static void validateReceipt(CheckpointMetadata metadata, String checkpointId, RegionId region, long epoch,
                                        String source, String target) {
        validateMetadata(metadata, region, epoch, source, target);
        if (!metadata.getId().equals(checkpointId) || !metadata.getRestored() || !metadata.hasRestoredAt()) {
            throw new IllegalStateException("checkpoint restore receipt validation failed");
        }
    }

    private static void validateMetadata(CheckpointMetadata metadata, RegionId region, long epoch,
                                         String source, String target) {
        if (metadata == null || !CHECKPOINT_ID.matcher(metadata.getId()).matches()
                || metadata.getEpoch() != epoch || !metadata.getSourceNodeId().equals(source)
                || !metadata.getTargetNodeId().equals(target) || !metadata.hasCreatedAt()
                || !validTimestamp(metadata.getCreatedAt()) || !metadata.getRegion().equals(region.toProto())
                || metadata.getSize() <= 0 || metadata.getSize() > MAX_PAYLOAD_BYTES
                || !CHECKSUM.matcher(metadata.getChecksum()).matches()
                || metadata.getRestored() != metadata.hasRestoredAt()
                || metadata.hasRestoredAt() && !validTimestamp(metadata.getRestoredAt())) {
            throw new IllegalStateException("checkpoint metadata validation failed");
        }
    }

    private static boolean validTimestamp(Timestamp timestamp) {
        return timestamp.getSeconds() != 0 && timestamp.getSeconds() >= -62_135_596_800L
                && timestamp.getSeconds() <= 253_402_300_799L
                && timestamp.getNanos() >= 0 && timestamp.getNanos() <= 999_999_999;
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

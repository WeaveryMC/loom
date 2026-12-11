package mc.weavery.loom.region;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import mc.weavery.loom.worldstore.v1.Chunk;
import mc.weavery.loom.worldstore.v1.ChunkReceipt;
import mc.weavery.loom.worldstore.v1.CommitChunkRequest;
import mc.weavery.loom.worldstore.v1.CommitRegionSnapshotRequest;
import mc.weavery.loom.worldstore.v1.ReadChunkRequest;
import mc.weavery.loom.worldstore.v1.ReadLatestRegionSnapshotRequest;
import mc.weavery.loom.worldstore.v1.RegionSnapshotReceipt;
import mc.weavery.loom.worldstore.v1.StoredRegionSnapshot;
import mc.weavery.loom.worldstore.v1.WorldStoreServiceGrpc;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/** Loopback client for complete chunk versions in the experimental WorldStore. */
public final class WorldStoreClient implements AutoCloseable {
    private static final int MAX_PAYLOAD_BYTES = 4 * 1024 * 1024;
    private static final int MAX_SNAPSHOT_BYTES = 64 * 1024 * 1024;
    private static final int REGION_SHIFT = 3;
    private static final int OPERATION_ID_BYTES = 16;
    private static final UUID ZERO_UUID = new UUID(0, 0);
    private static final Pattern NODE_ID = Pattern.compile("[A-Za-z0-9_.-]{1,64}");

    private final String nodeId;
    private final long timeoutNanos;
    private final ManagedChannel channel;
    private final WorldStoreServiceGrpc.WorldStoreServiceBlockingStub stub;

    public WorldStoreClient(String target, String nodeId, Duration timeout) {
        if (target == null || !target.startsWith("127.0.0.1:") && !target.startsWith("[::1]:")
                && !target.startsWith("localhost:")) {
            throw new IllegalArgumentException("WorldStore sidecar target must be loopback");
        }
        if (nodeId == null || !NODE_ID.matcher(nodeId).matches() || timeout == null
                || timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("invalid WorldStore node ID or timeout");
        }
        this.nodeId = nodeId;
        this.timeoutNanos = timeout.toNanos();
        this.channel = ManagedChannelBuilder.forTarget(target).usePlaintext().disableRetry()
                .maxInboundMessageSize(MAX_SNAPSHOT_BYTES + 64 * 1024).maxInboundMetadataSize(64 * 1024).build();
        this.stub = WorldStoreServiceGrpc.newBlockingStub(this.channel);
    }

    /** On an ambiguous failure retry with the same ID, previous sequence, and exact payload. */
    public long commitChunk(RegionId region, int chunkX, int chunkZ, long epoch, UUID operationId,
                            long previousSequence, byte[] payload) {
        Chunk chunk = chunk(region, chunkX, chunkZ, epoch);
        if (operationId == null || ZERO_UUID.equals(operationId) || previousSequence < 0) {
            throw new IllegalArgumentException("invalid WorldStore operation ID or previous sequence");
        }
        requirePayload(payload);
        ByteString id = ByteString.copyFrom(ByteBuffer.allocate(OPERATION_ID_BYTES)
                .putLong(operationId.getMostSignificantBits()).putLong(operationId.getLeastSignificantBits()).array());
        ByteString data = ByteString.copyFrom(payload);
        ChunkReceipt receipt = this.stub().commitChunk(CommitChunkRequest.newBuilder()
                .setNodeId(this.nodeId).setChunk(chunk).setEpoch(epoch).setOperationId(id)
                .setPreviousSequence(previousSequence).setPayload(data).build());
        requireReceipt(receipt, chunk, data);
        if (receipt.getWrittenEpoch() != epoch || !receipt.getOperationId().equals(id)
                || receipt.getSequence() <= previousSequence) {
            throw new IllegalStateException("WorldStore receipt does not match the committed operation");
        }
        return receipt.getSequence();
    }

    public StoredChunk readChunk(RegionId region, int chunkX, int chunkZ, long epoch) {
        Chunk chunk = chunk(region, chunkX, chunkZ, epoch);
        var result = this.stub().readChunk(ReadChunkRequest.newBuilder()
                .setNodeId(this.nodeId).setChunk(chunk).setEpoch(epoch).build());
        if (!result.hasReceipt()) {
            throw new IllegalStateException("WorldStore read omitted the receipt");
        }
        ByteString data = result.getPayload();
        if (data.isEmpty() || data.size() > MAX_PAYLOAD_BYTES) {
            throw new IllegalStateException("invalid WorldStore read payload size");
        }
        ChunkReceipt receipt = result.getReceipt();
        requireReceipt(receipt, chunk, data);
        if (receipt.getWrittenEpoch() > epoch) {
            throw new IllegalStateException("WorldStore returned a version from a newer epoch");
        }
        return new StoredChunk(receipt.getSequence(), receipt.getWrittenEpoch(), data.toByteArray());
    }

    /** Commits one complete Region checkpoint, never a series of independent chunk writes. */
    public long commitRegionSnapshot(RegionId region, long epoch, UUID operationId, long previousSequence,
                                     int chunkCount, String payloadFormat, byte[] payload) {
        if (region == null || epoch <= 0 || operationId == null || ZERO_UUID.equals(operationId)
                || previousSequence < 0 || chunkCount != 64 || !"moonrise-region-checkpoint-v1".equals(payloadFormat)) {
            throw new IllegalArgumentException("invalid Region snapshot metadata");
        }
        if (payload == null || payload.length == 0 || payload.length > MAX_SNAPSHOT_BYTES) {
            throw new IllegalArgumentException("invalid Region snapshot payload size");
        }
        ByteString id = operationId(operationId);
        ByteString data = ByteString.copyFrom(payload);
        var request = CommitRegionSnapshotRequest.newBuilder().setNodeId(this.nodeId).setRegion(region.toProto())
                .setEpoch(epoch).setOperationId(id).setPreviousSequence(previousSequence)
                .setChunkCount(chunkCount).setPayloadFormat(payloadFormat).setPayload(data).build();
        RegionSnapshotReceipt receipt = this.stub().commitRegionSnapshot(request);
        requireSnapshotReceipt(receipt, region, data);
        if (receipt.getWrittenEpoch() != epoch || !receipt.getOperationId().equals(id)
                || receipt.getSequence() <= previousSequence || receipt.getChunkCount() != chunkCount) {
            throw new IllegalStateException("WorldStore snapshot receipt does not match the operation");
        }
        return receipt.getSequence();
    }

    public StoredRegionSnapshot readLatestRegionSnapshot(RegionId region, long epoch) {
        if (region == null || epoch <= 0) {
            throw new IllegalArgumentException("invalid Region or reader epoch");
        }
        var result = this.stub().readLatestRegionSnapshot(ReadLatestRegionSnapshotRequest.newBuilder()
                .setNodeId(this.nodeId).setRegion(region.toProto()).setEpoch(epoch).build());
        if (!result.hasReceipt()) {
            throw new IllegalStateException("WorldStore snapshot read omitted the receipt");
        }
        ByteString data = result.getPayload();
        if (data.isEmpty() || data.size() > MAX_SNAPSHOT_BYTES) {
            throw new IllegalStateException("invalid WorldStore snapshot payload size");
        }
        RegionSnapshotReceipt receipt = result.getReceipt();
        requireSnapshotReceipt(receipt, region, data);
        if (receipt.getWrittenEpoch() > epoch) {
            throw new IllegalStateException("WorldStore returned a snapshot from a newer epoch");
        }
        return new StoredRegionSnapshot(receipt.getSequence(), receipt.getWrittenEpoch(),
                uuid(receipt.getOperationId()), receipt.getWriterNodeId(), receipt.getChunkCount(), data.toByteArray());
    }

    @Override
    public void close() {
        this.channel.shutdownNow();
    }

    private WorldStoreServiceGrpc.WorldStoreServiceBlockingStub stub() {
        return this.stub.withDeadlineAfter(this.timeoutNanos, TimeUnit.NANOSECONDS);
    }

    private static Chunk chunk(RegionId region, int x, int z, long epoch) {
        if (region == null || epoch <= 0 || region.world().length() > 128 || region.world().equals(".")
                || region.world().equals("..") || (x >> REGION_SHIFT) != region.x() || (z >> REGION_SHIFT) != region.z()) {
            throw new IllegalArgumentException("invalid chunk, Region or lease epoch");
        }
        return Chunk.newBuilder().setRegion(region.toProto()).setX(x).setZ(z).build();
    }

    private static void requirePayload(byte[] payload) {
        if (payload == null || payload.length == 0 || payload.length > MAX_PAYLOAD_BYTES) {
            throw new IllegalArgumentException("invalid WorldStore payload size");
        }
    }

    private static void requireReceipt(ChunkReceipt receipt, Chunk chunk, ByteString payload) {
        if (!receipt.hasChunk() || !chunk.equals(receipt.getChunk()) || receipt.getSequence() <= 0
                || receipt.getWrittenEpoch() <= 0 || receipt.getOperationId().size() != OPERATION_ID_BYTES
                || !MessageDigest.isEqual(receipt.getChecksum().toByteArray(), checksum(payload))) {
            throw new IllegalStateException("invalid WorldStore receipt or payload checksum");
        }
    }

    private static ByteString operationId(UUID id) {
        return ByteString.copyFrom(ByteBuffer.allocate(OPERATION_ID_BYTES)
                .putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits()).array());
    }

    private static UUID uuid(ByteString id) {
        if (id.size() != OPERATION_ID_BYTES) {
            throw new IllegalStateException("WorldStore operation ID must contain 16 bytes");
        }
        ByteBuffer buffer = id.asReadOnlyByteBuffer();
        return new UUID(buffer.getLong(), buffer.getLong());
    }

    private static void requireSnapshotReceipt(RegionSnapshotReceipt receipt, RegionId region, ByteString payload) {
        if (!receipt.hasRegion() || !region.toProto().equals(receipt.getRegion()) || receipt.getSequence() <= 0
                || receipt.getWrittenEpoch() <= 0 || receipt.getOperationId().size() != OPERATION_ID_BYTES
                || receipt.getChunkCount() != 64 || !NODE_ID.matcher(receipt.getWriterNodeId()).matches()
                || !MessageDigest.isEqual(receipt.getChecksum().toByteArray(), checksum(payload))) {
            throw new IllegalStateException("invalid WorldStore snapshot receipt or payload checksum");
        }
    }

    private static byte[] checksum(ByteString data) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update(data.asReadOnlyByteBuffer());
            return digest.digest();
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    public record StoredChunk(long sequence, long writtenEpoch, byte[] payload) {
        public StoredChunk {
            payload = Objects.requireNonNull(payload, "payload").clone();
        }

        @Override
        public byte[] payload() {
            return this.payload.clone();
        }
    }

    public record StoredRegionSnapshot(long sequence, long writtenEpoch, UUID operationId,
                                       String writerNodeId, int chunkCount, byte[] payload) {
        public StoredRegionSnapshot {
            operationId = Objects.requireNonNull(operationId, "operationId");
            writerNodeId = Objects.requireNonNull(writerNodeId, "writerNodeId");
            payload = Objects.requireNonNull(payload, "payload").clone();
        }

        @Override
        public byte[] payload() {
            return this.payload.clone();
        }
    }
}

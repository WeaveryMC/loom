package mc.weavery.loom.region;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import mc.weavery.loom.worldstore.v1.Chunk;
import mc.weavery.loom.worldstore.v1.ChunkHead;
import mc.weavery.loom.worldstore.v1.ChunkReceipt;
import mc.weavery.loom.worldstore.v1.CommitBatchEntry;
import mc.weavery.loom.worldstore.v1.CommitBatchRequest;
import mc.weavery.loom.worldstore.v1.CommitChunkRequest;
import mc.weavery.loom.worldstore.v1.CommitRegionSnapshotRequest;
import mc.weavery.loom.worldstore.v1.ListRegionChunkHeadsRequest;
import mc.weavery.loom.worldstore.v1.ReadChunkRequest;
import mc.weavery.loom.worldstore.v1.ReadLatestRegionSnapshotRequest;
import mc.weavery.loom.worldstore.v1.ReadRegionHeadRequest;
import mc.weavery.loom.worldstore.v1.RegionSnapshotReceipt;
import mc.weavery.loom.worldstore.v1.StoredRegionSnapshot;
import mc.weavery.loom.worldstore.v1.WorldStoreServiceGrpc;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/** Loopback client for complete chunk versions in the experimental WorldStore. */
public final class WorldStoreClient implements AutoCloseable {
    private static final int MAX_PAYLOAD_BYTES = 4 * 1024 * 1024;
    private static final int MAX_BATCH_ENTRIES = 64;
    private static final int MAX_BATCH_PAYLOAD_BYTES = MAX_PAYLOAD_BYTES;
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
        return commitChunk(region, chunkX, chunkZ, ChunkType.CHUNK_DATA, epoch, operationId, previousSequence, payload);
    }

    public long commitChunk(RegionId region, int chunkX, int chunkZ, ChunkType type, long epoch, UUID operationId,
                            long previousSequence, byte[] payload) {
        Chunk chunk = chunk(region, chunkX, chunkZ, type, epoch);
        if (operationId == null || ZERO_UUID.equals(operationId) || previousSequence < 0) {
            throw new IllegalArgumentException("invalid WorldStore operation ID or previous sequence");
        }
        requirePayload(payload);
        ByteString id = operationId(operationId);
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

    /**
     * Commits up to 64 same-Region writes atomically and returns their sequences in request order.
     * On an ambiguous failure retry each entry with its original operation ID, previous sequence,
     * and exact payload. A successful receipt confirms durable admission, not that the entry is
     * still the current chunk head; read the head again before deriving a successor write.
     */
    public List<Long> commitBatch(RegionId region, long epoch, List<BatchWrite> writes) {
        if (region == null || epoch <= 0 || writes == null || writes.isEmpty() || writes.size() > MAX_BATCH_ENTRIES) {
            throw new IllegalArgumentException("invalid WorldStore batch metadata or entry count");
        }
        CommitBatchRequest.Builder request = CommitBatchRequest.newBuilder().setNodeId(this.nodeId)
                .setRegion(region.toProto()).setEpoch(epoch);
        List<Chunk> chunks = new ArrayList<>(writes.size());
        List<ByteString> payloads = new ArrayList<>(writes.size());
        Set<BatchChunkKey> seen = new HashSet<>();
        Set<UUID> seenOperations = new HashSet<>();
        int totalPayload = 0;
        for (BatchWrite write : writes) {
            if (write == null || write.type == null || write.operationId == null || ZERO_UUID.equals(write.operationId)
                    || write.previousSequence < 0) {
                throw new IllegalArgumentException("invalid WorldStore batch entry");
            }
            requirePayload(write.payload);
            if (!seen.add(new BatchChunkKey(write.chunkX, write.chunkZ, write.type))) {
                throw new IllegalArgumentException("WorldStore batch contains a duplicate chunk");
            }
            if (!seenOperations.add(write.operationId)) {
                throw new IllegalArgumentException("WorldStore batch contains a duplicate operation ID");
            }
            totalPayload += write.payload.length;
            if (totalPayload > MAX_BATCH_PAYLOAD_BYTES) {
                throw new IllegalArgumentException("WorldStore batch payload exceeds the limit");
            }
            Chunk chunk = chunk(region, write.chunkX, write.chunkZ, write.type, epoch);
            ByteString data = ByteString.copyFrom(write.payload);
            chunks.add(chunk);
            payloads.add(data);
            request.addEntries(CommitBatchEntry.newBuilder().setChunk(chunk)
                    .setOperationId(operationId(write.operationId))
                    .setPreviousSequence(write.previousSequence).setPayload(data).build());
        }
        var response = this.stub().commitBatch(request.build());
        if (response.getReceiptsCount() != writes.size()) {
            throw new IllegalStateException("WorldStore batch returned the wrong receipt count");
        }
        List<Long> sequences = new ArrayList<>(writes.size());
        for (int i = 0; i < writes.size(); i++) {
            BatchWrite write = writes.get(i);
            ChunkReceipt receipt = response.getReceipts(i);
            requireReceipt(receipt, chunks.get(i), payloads.get(i));
            if (receipt.getWrittenEpoch() != epoch || !receipt.getOperationId().equals(operationId(write.operationId))
                    || receipt.getSequence() <= write.previousSequence) {
                throw new IllegalStateException("WorldStore batch receipt does not match the committed entry");
            }
            sequences.add(receipt.getSequence());
        }
        return List.copyOf(sequences);
    }

    public StoredChunk readChunk(RegionId region, int chunkX, int chunkZ, long epoch) {
        return readChunk(region, chunkX, chunkZ, ChunkType.CHUNK_DATA, epoch);
    }

    public StoredChunk readChunk(RegionId region, int chunkX, int chunkZ, ChunkType type, long epoch) {
        Chunk chunk = chunk(region, chunkX, chunkZ, type, epoch);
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

    /** Reads current Region/snapshot heads; zero sequences describe an empty Region. */
    public RegionHead readRegionHead(RegionId region, long epoch) {
        requireRegionEpoch(region, epoch);
        var head = this.stub().readRegionHead(ReadRegionHeadRequest.newBuilder()
                .setNodeId(this.nodeId).setRegion(region.toProto()).setEpoch(epoch).build());
        requireRegionHead(head, region, epoch);
        return new RegionHead(head.getRegionSequence(), head.getSnapshotSequence(),
                head.getWrittenEpoch(), head.getWriterNodeId());
    }

    /** Lists every chunk payload head in the Region at one consistent Region sequence. */
    public RegionChunkHeads listRegionChunkHeads(RegionId region, long epoch) {
        requireRegionEpoch(region, epoch);
        var response = this.stub().listRegionChunkHeads(ListRegionChunkHeadsRequest.newBuilder()
                .setNodeId(this.nodeId).setRegion(region.toProto()).setEpoch(epoch).build());
        if (!response.hasRegion() || !region.toProto().equals(response.getRegion())
                || response.getRegionSequence() < 0 || response.getSnapshotSequence() < 0
                || response.getSnapshotSequence() > response.getRegionSequence()
                || response.getWrittenEpoch() > epoch) {
            throw new IllegalStateException("invalid WorldStore Region chunk-head response");
        }
        boolean empty = response.getRegionSequence() == 0;
        if (response.getWrittenEpoch() < 0 || (empty
                ? response.getWrittenEpoch() != 0 || !response.getWriterNodeId().isEmpty()
                : response.getWrittenEpoch() <= 0 || !NODE_ID.matcher(response.getWriterNodeId()).matches())) {
            throw new IllegalStateException("inconsistent WorldStore Region chunk-head metadata");
        }
        List<ChunkHeadInfo> chunks = new ArrayList<>(response.getChunksCount());
        Set<BatchChunkKey> seen = new HashSet<>();
        for (ChunkHead head : response.getChunksList()) {
            if (head == null || !head.hasChunk() || !region.toProto().equals(head.getChunk().getRegion())
                    || head.getSequence() <= 0 || head.getSequence() > response.getRegionSequence()
                    || head.getWrittenEpoch() <= 0 || head.getWrittenEpoch() > epoch) {
                throw new IllegalStateException("invalid WorldStore chunk head");
            }
            ChunkType type = chunkType(head.getChunk().getType());
            int x = head.getChunk().getX();
            int z = head.getChunk().getZ();
            if ((x >> REGION_SHIFT) != region.x() || (z >> REGION_SHIFT) != region.z()
                    || !seen.add(new BatchChunkKey(x, z, type))) {
                throw new IllegalStateException("WorldStore chunk head is outside or duplicated in the Region");
            }
            chunks.add(new ChunkHeadInfo(x, z, type, head.getSequence(), head.getWrittenEpoch()));
        }
        return new RegionChunkHeads(response.getRegionSequence(), response.getSnapshotSequence(),
                response.getWrittenEpoch(), response.getWriterNodeId(), chunks);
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
        return chunk(region, x, z, ChunkType.CHUNK_DATA, epoch);
    }

    private static Chunk chunk(RegionId region, int x, int z, ChunkType type, long epoch) {
        if (region == null || epoch <= 0 || type == null || region.world().length() > 128 || region.world().equals(".")
                || region.world().equals("..") || (x >> REGION_SHIFT) != region.x() || (z >> REGION_SHIFT) != region.z()) {
            throw new IllegalArgumentException("invalid chunk, Region, chunk type or lease epoch");
        }
        return Chunk.newBuilder().setRegion(region.toProto()).setX(x).setZ(z).setType(chunkType(type)).build();
    }

    private static void requireRegionEpoch(RegionId region, long epoch) {
        if (region == null || epoch <= 0 || region.world().length() > 128 || region.world().equals(".")
                || region.world().equals("..")) {
            throw new IllegalArgumentException("invalid Region or lease epoch");
        }
    }

    private static void requireRegionHead(mc.weavery.loom.worldstore.v1.RegionHead head, RegionId region, long epoch) {
        if (!head.hasRegion() || !region.toProto().equals(head.getRegion())
                || head.getRegionSequence() < 0 || head.getSnapshotSequence() < 0
                || head.getSnapshotSequence() > head.getRegionSequence() || head.getWrittenEpoch() > epoch) {
            throw new IllegalStateException("invalid WorldStore Region head response");
        }
        boolean empty = head.getRegionSequence() == 0;
        if (head.getWrittenEpoch() < 0 || (empty
                ? head.getWrittenEpoch() != 0 || !head.getWriterNodeId().isEmpty()
                : head.getWrittenEpoch() <= 0 || !NODE_ID.matcher(head.getWriterNodeId()).matches())) {
            throw new IllegalStateException("inconsistent WorldStore Region head metadata");
        }
    }

    private static mc.weavery.loom.worldstore.v1.ChunkType chunkType(ChunkType type) {
        return switch (type) {
            case CHUNK_DATA -> mc.weavery.loom.worldstore.v1.ChunkType.CHUNK_DATA;
            case ENTITY_DATA -> mc.weavery.loom.worldstore.v1.ChunkType.ENTITY_DATA;
            case POI_DATA -> mc.weavery.loom.worldstore.v1.ChunkType.POI_DATA;
        };
    }

    private static ChunkType chunkType(mc.weavery.loom.worldstore.v1.ChunkType type) {
        return switch (type) {
            case CHUNK_DATA -> ChunkType.CHUNK_DATA;
            case ENTITY_DATA -> ChunkType.ENTITY_DATA;
            case POI_DATA -> ChunkType.POI_DATA;
            default -> throw new IllegalStateException("unsupported WorldStore chunk type: " + type);
        };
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

    public enum ChunkType {
        CHUNK_DATA,
        ENTITY_DATA,
        POI_DATA
    }

    public record BatchWrite(int chunkX, int chunkZ, ChunkType type, UUID operationId, long previousSequence,
                             byte[] payload) {
        public BatchWrite {
            type = Objects.requireNonNull(type, "type");
            operationId = Objects.requireNonNull(operationId, "operationId");
            payload = Objects.requireNonNull(payload, "payload").clone();
        }

        public byte[] payload() {
            return this.payload.clone();
        }
    }

    public record RegionHead(long regionSequence, long snapshotSequence, long writtenEpoch, String writerNodeId) {
        public RegionHead {
            writerNodeId = Objects.requireNonNull(writerNodeId, "writerNodeId");
        }
    }

    public record ChunkHeadInfo(int chunkX, int chunkZ, ChunkType type, long sequence, long writtenEpoch) {
        public ChunkHeadInfo {
            type = Objects.requireNonNull(type, "type");
        }
    }

    public record RegionChunkHeads(long regionSequence, long snapshotSequence, long writtenEpoch,
                                   String writerNodeId, List<ChunkHeadInfo> chunks) {
        public RegionChunkHeads {
            writerNodeId = Objects.requireNonNull(writerNodeId, "writerNodeId");
            chunks = List.copyOf(Objects.requireNonNull(chunks, "chunks"));
        }
    }

    private record BatchChunkKey(int chunkX, int chunkZ, ChunkType type) {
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

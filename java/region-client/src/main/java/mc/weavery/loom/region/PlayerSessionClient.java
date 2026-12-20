package mc.weavery.loom.region;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import mc.weavery.loom.player.v1.PlayerSession;
import mc.weavery.loom.player.v1.PlayerDataGetRequest;
import mc.weavery.loom.player.v1.PlayerDataGetResponse;
import mc.weavery.loom.player.v1.PlayerDataPutRequest;
import mc.weavery.loom.player.v1.PlayerDataPutResponse;
import mc.weavery.loom.player.v1.PlayerDataQueryRequest;
import mc.weavery.loom.player.v1.PlayerDataQueryResponse;
import mc.weavery.loom.player.v1.PlayerDataRecord;
import mc.weavery.loom.player.v1.PlayerSessionAcquireRequest;
import mc.weavery.loom.player.v1.PlayerSessionBeginRequest;
import mc.weavery.loom.player.v1.PlayerSessionClaimRequest;
import mc.weavery.loom.player.v1.PlayerSessionJoinIntent;
import mc.weavery.loom.player.v1.PlayerSessionJoinResponse;
import mc.weavery.loom.player.v1.PlayerSessionQueryRequest;
import mc.weavery.loom.player.v1.PlayerSessionResponse;
import mc.weavery.loom.player.v1.PlayerSessionSealRequest;
import mc.weavery.loom.player.v1.PlayerSessionServiceGrpc;
import mc.weavery.loom.player.v1.PlayerSessionState;
import mc.weavery.loom.player.v1.PlayerSessionTakeoverRequest;
import mc.weavery.loom.player.v1.PlayerSessionTransitionRequest;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/** Bounded loopback player-session client. Call blocking methods off server tick threads. */
public final class PlayerSessionClient implements AutoCloseable {
    private static final int MAX_SNAPSHOT_BYTES = 16 * 1024 * 1024;
    private static final Pattern NODE_ID = Pattern.compile("[A-Za-z0-9_.-]{1,64}");
    private static final Pattern TRANSFER_ID = Pattern.compile("[0-9a-f]{32}");
    private static final Pattern CHECKSUM = Pattern.compile("[0-9a-f]{64}");
    private static final Pattern CANONICAL_UUID = Pattern.compile(
            "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");
    private static final Pattern REGION_WORLD = Pattern.compile("[A-Za-z0-9_.:-]+");

    private final String nodeId;
    private final long timeoutNanos;
    private final ManagedChannel channel;
    private final PlayerSessionServiceGrpc.PlayerSessionServiceBlockingStub stub;
    private final ConcurrentMap<UUID, Long> observedEpochs = new ConcurrentHashMap<>();

    public PlayerSessionClient(String target, String nodeId, Duration timeout) {
        requireLoopbackTarget(target);
        if (nodeId == null || !NODE_ID.matcher(nodeId).matches() || timeout == null
                || timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("invalid player-session node ID or timeout");
        }
        try {
            this.timeoutNanos = timeout.toNanos();
        } catch (ArithmeticException exception) {
            throw new IllegalArgumentException("player-session RPC timeout is too large", exception);
        }
        this.nodeId = nodeId;
        this.channel = ManagedChannelBuilder.forTarget(target).usePlaintext().disableRetry()
                .maxInboundMessageSize(MAX_SNAPSHOT_BYTES + 64 * 1024)
                .maxInboundMetadataSize(64 * 1024).build();
        this.stub = PlayerSessionServiceGrpc.newBlockingStub(channel);
    }

    public PlayerSessionView acquire(UUID playerUuid) {
        String player = requirePlayer(playerUuid);
        PlayerSessionView session = session(stub().acquire(PlayerSessionAcquireRequest.newBuilder()
                .setNodeId(nodeId).setPlayerUuid(player).build()), playerUuid);
        require(session.state() == PlayerSessionView.State.ACTIVE
                        && session.ownerNodeId().equals(nodeId),
                "Acquire returned a non-ACTIVE session or the wrong owner");
        return observe(session);
    }

    public PlayerSessionView query(UUID playerUuid) {
        String player = requirePlayer(playerUuid);
        return observe(session(stub().query(PlayerSessionQueryRequest.newBuilder()
                .setNodeId(nodeId).setPlayerUuid(player).build()), playerUuid));
    }

    /**
     * Publishes a complete player-data snapshot fenced by the ACTIVE owner session
     * epoch and an expected-version compare-and-set. The player Region is stored
     * with the record so a later takeover can be fenced by Region placement or
     * lease ownership. The player Region is required and the coordinator verifies
     * that this node holds its placement and live leader lease.
     */
    public PlayerDataView putPlayerData(UUID playerUuid, long sessionEpoch, long expectedVersion,
                                        byte[] snapshot, String snapshotChecksum,
                                        String regionWorld, int regionX, int regionZ) {
        String player = requirePlayer(playerUuid);
        requireEpoch(sessionEpoch);
        if (expectedVersion < 0) {
            throw new IllegalArgumentException("expected version must not be negative");
        }
        requireSnapshot(snapshot);
        requireChecksum(snapshotChecksum);
        requirePlayerRegion(regionWorld, regionX, regionZ, true);
        if (!MessageDigest.isEqual(HexFormat.of().parseHex(snapshotChecksum), sha256(snapshot))) {
            throw new IllegalArgumentException("player data checksum does not match snapshot bytes");
        }
        PlayerDataPutResponse response = stub().putPlayerData(PlayerDataPutRequest.newBuilder()
                .setNodeId(nodeId).setPlayerUuid(player).setSnapshot(ByteString.copyFrom(snapshot))
                .setSnapshotChecksum(snapshotChecksum).setSessionEpoch(sessionEpoch)
                .setExpectedVersion(expectedVersion).setRegionWorld(regionWorld)
                .setRegionX(regionX).setRegionZ(regionZ).build());
        PlayerDataView view = playerData(response.getRecord(), playerUuid, snapshot);
        require(view.sourceNodeId().equals(nodeId), "PutPlayerData returned a different source node");
        require(view.ownerNodeId().equals(nodeId) && view.sessionEpoch() == sessionEpoch,
                "PutPlayerData returned a different owner or session epoch");
        return view;
    }

    /**
     * Fetches and verifies the latest replicated player-data snapshot. The caller must
     * be the ACTIVE session owner at sessionEpoch; stale writers are rejected with
     * FAILED_PRECONDITION (PlayerDataFence details) and version conflicts with ABORTED.
     */
    public PlayerDataView getPlayerData(UUID playerUuid, long sessionEpoch) {
        String player = requirePlayer(playerUuid);
        requireEpoch(sessionEpoch);
        PlayerDataGetResponse response = stub().getPlayerData(PlayerDataGetRequest.newBuilder()
                .setNodeId(nodeId).setPlayerUuid(player).setSessionEpoch(sessionEpoch).build());
        return playerData(response.getRecord(), playerUuid, response.getSnapshot().toByteArray());
    }

    /** Fetches the retained previous version for rollback or inspection under the same owner fence. */
    public PlayerDataView getPreviousPlayerData(UUID playerUuid, long sessionEpoch) {
        String player = requirePlayer(playerUuid);
        requireEpoch(sessionEpoch);
        PlayerDataGetResponse response = stub().getPreviousPlayerData(PlayerDataGetRequest.newBuilder()
                .setNodeId(nodeId).setPlayerUuid(player).setSessionEpoch(sessionEpoch).build());
        return playerData(response.getRecord(), playerUuid, response.getSnapshot().toByteArray());
    }

    /**
     * Reads record metadata (no snapshot bytes) together with the current session
     * owner, epoch, and state. The record's ownerNodeId/sessionEpoch identify the
     * version's publisher; the current fields describe the live session and
     * sessionState is null when no session record exists.
     */
    public PlayerDataQueryView queryPlayerData(UUID playerUuid) {
        String player = requirePlayer(playerUuid);
        PlayerDataQueryResponse response = stub().queryPlayerData(PlayerDataQueryRequest.newBuilder()
                .setNodeId(nodeId).setPlayerUuid(player).build());
        if (response == null || !response.hasRecord()) {
            throw new IllegalStateException("queryPlayerData response omitted the record");
        }
        PlayerDataRecordView record = playerDataRecord(response.getRecord(), playerUuid);
        PlayerSessionView.State state = sessionState(response.getSessionState());
        if (state == null) {
            require(response.getCurrentOwnerNodeId().isEmpty() && response.getCurrentSessionEpoch() == 0,
                    "QueryPlayerData without a session reported a current owner or epoch");
            return new PlayerDataQueryView(record, "", 0, null);
        }
        require(validOptionalNode(response.getCurrentOwnerNodeId()) && response.getCurrentSessionEpoch() > 0,
                "QueryPlayerData returned invalid current session metadata");
        require(switch (state) {
                    case ACTIVE, SEALING, COMMITTED -> !response.getCurrentOwnerNodeId().isEmpty();
                    case SEALED, TARGET_READY -> response.getCurrentOwnerNodeId().isEmpty();
                },
                "QueryPlayerData current owner does not match the session state");
        return new PlayerDataQueryView(record, response.getCurrentOwnerNodeId(),
                response.getCurrentSessionEpoch(), state);
    }

    /**
     * Takes over a pristine ACTIVE session after the authority verifies that this node
     * owns the player's recorded Region (placement/lease). The previous owner's epoch
     * becomes stale and its player-data writes are fenced.
     */
    public PlayerSessionView takeover(UUID playerUuid, long expectedSessionEpoch,
                                      String regionWorld, int regionX, int regionZ) {
        String player = requirePlayer(playerUuid);
        requireEpoch(expectedSessionEpoch);
        requirePlayerRegion(regionWorld, regionX, regionZ, true);
        PlayerSessionView session = session(stub().takeover(PlayerSessionTakeoverRequest.newBuilder()
                .setNodeId(nodeId).setPlayerUuid(player).setExpectedSessionEpoch(expectedSessionEpoch)
                .setRegionWorld(regionWorld).setRegionX(regionX).setRegionZ(regionZ).build()), playerUuid);
        require(session.state() == PlayerSessionView.State.ACTIVE && session.ownerNodeId().equals(nodeId)
                        && (session.sessionEpoch() == expectedSessionEpoch + 1
                        || session.sessionEpoch() == expectedSessionEpoch)
                        && session.transferId().isEmpty(),
                "Takeover did not return a pristine ACTIVE session owned by this node");
        return observe(session);
    }

    /**
     * Claims a player whose published player data exists without a session record
     * (for example after a partial restore). The caller must present the recorded
     * Region and be authorized for it; the coordinator creates a pristine ACTIVE
     * session at epoch 1 owned by this node. Ordinary Acquire fails closed for the
     * same state. The per-client observed epoch is reset because a Claim recovers
     * a lost session record rather than advancing an existing epoch.
     */
    public PlayerSessionView claim(UUID playerUuid, String regionWorld, int regionX, int regionZ) {
        String player = requirePlayer(playerUuid);
        requirePlayerRegion(regionWorld, regionX, regionZ, true);
        PlayerSessionView session = session(stub().claim(PlayerSessionClaimRequest.newBuilder()
                .setNodeId(nodeId).setPlayerUuid(player).setRegionWorld(regionWorld)
                .setRegionX(regionX).setRegionZ(regionZ).build()), playerUuid);
        require(session.state() == PlayerSessionView.State.ACTIVE && session.ownerNodeId().equals(nodeId)
                        && session.sessionEpoch() == 1 && session.sourceNodeId().isEmpty()
                        && session.targetNodeId().isEmpty() && session.transferId().isEmpty()
                        && session.transferSourceEpoch() == 0 && session.snapshotChecksum().isEmpty(),
                "Claim did not return a pristine ACTIVE epoch 1 session owned by this node");
        observedEpochs.put(playerUuid, session.sessionEpoch());
        return session;
    }

    private static PlayerDataView playerData(PlayerDataRecord record, UUID playerUuid, byte[] snapshot) {
        PlayerDataRecordView metadata = playerDataRecord(record, playerUuid);
        require(metadata.snapshotSize() == snapshot.length && snapshot.length > 0
                        && snapshot.length <= MAX_SNAPSHOT_BYTES,
                "player data snapshot size does not match the record");
        if (!MessageDigest.isEqual(HexFormat.of().parseHex(metadata.snapshotChecksum()), sha256(snapshot))) {
            throw new IllegalStateException("player data snapshot checksum mismatch");
        }
        return new PlayerDataView(metadata.formatVersion(), metadata.playerUuid(), metadata.version(),
                metadata.sourceNodeId(), metadata.ownerNodeId(), metadata.sessionEpoch(), metadata.snapshotChecksum(),
                metadata.snapshotSize(), metadata.previousVersion(), metadata.previousChecksum(),
                metadata.regionWorld(), metadata.regionX(), metadata.regionZ(), snapshot);
    }

    private static PlayerDataRecordView playerDataRecord(PlayerDataRecord record, UUID playerUuid) {
        require(record != null && record.getPlayerUuid().equals(playerUuid.toString()),
                "player data record returned a different player");
        require(record.getFormatVersion() == 2 && record.getVersion() > 0,
                "player data record has an unsupported format or version");
        require(validOptionalNode(record.getSourceNodeId()) && !record.getSourceNodeId().isEmpty(),
                "player data record has an invalid source node");
        require(validOptionalNode(record.getOwnerNodeId()) && !record.getOwnerNodeId().isEmpty(),
                "player data record has an invalid owner node");
        require(record.getSessionEpoch() > 0, "player data record has an invalid session epoch");
        require(CHECKSUM.matcher(record.getSnapshotChecksum()).matches(),
                "player data record has an invalid checksum");
        require(record.getSnapshotSize() > 0 && record.getSnapshotSize() <= MAX_SNAPSHOT_BYTES,
                "player data record has an invalid snapshot size");
        boolean hasPrevious = record.getVersion() > 1;
        require(hasPrevious == (record.getPreviousVersion() > 0),
                "player data record has an inconsistent previous version");
        if (hasPrevious) {
            require(record.getPreviousVersion() == record.getVersion() - 1
                            && CHECKSUM.matcher(record.getPreviousChecksum()).matches(),
                    "player data record has an invalid previous checksum");
        } else {
            require(record.getPreviousChecksum().isEmpty(), "first player data record has a previous checksum");
        }
        boolean hasRegion = !record.getRegionWorld().isEmpty();
        require(hasRegion || (record.getRegionX() == 0 && record.getRegionZ() == 0),
                "player data record has region coordinates without a world");
        if (hasRegion) {
            require(REGION_WORLD.matcher(record.getRegionWorld()).matches(),
                    "player data record has an invalid Region");
        }
        return new PlayerDataRecordView(record.getFormatVersion(), playerUuid, record.getVersion(),
                record.getSourceNodeId(), record.getOwnerNodeId(), record.getSessionEpoch(),
                record.getSnapshotChecksum(), record.getSnapshotSize(), record.getPreviousVersion(),
                record.getPreviousChecksum(), record.getRegionWorld(), record.getRegionX(), record.getRegionZ());
    }

    private static void requirePlayerRegion(String regionWorld, int regionX, int regionZ, boolean required) {
        if (regionWorld == null) {
            throw new IllegalArgumentException("regionWorld is required");
        }
        if (regionWorld.isEmpty()) {
            if (required) {
                throw new IllegalArgumentException("a player Region is required");
            }
            if (regionX != 0 || regionZ != 0) {
                throw new IllegalArgumentException("region coordinates require a world");
            }
            return;
        }
        if (!REGION_WORLD.matcher(regionWorld).matches()) {
            throw new IllegalArgumentException("player Region world is invalid");
        }
    }

    public PlayerSessionView begin(UUID playerUuid, long expectedSessionEpoch,
                                   String targetNodeId, String transferId) {
        String player = requirePlayer(playerUuid);
        requireEpoch(expectedSessionEpoch);
        requireNode(targetNodeId, "targetNodeId");
        if (targetNodeId.equals(nodeId)) {
            throw new IllegalArgumentException("source and target nodes must differ");
        }
        requireTransferId(transferId);
        PlayerSessionView session = session(stub().begin(PlayerSessionBeginRequest.newBuilder()
                .setNodeId(nodeId).setPlayerUuid(player).setExpectedSessionEpoch(expectedSessionEpoch)
                .setTargetNodeId(targetNodeId).setTransferId(transferId).build()), playerUuid);
        boolean sealing = session.state() == PlayerSessionView.State.SEALING;
        boolean later = !sealing && expectedSessionEpoch < Long.MAX_VALUE
                && session.sessionEpoch() == expectedSessionEpoch + 1;
        require((sealing && session.sessionEpoch() == expectedSessionEpoch || later)
                        && session.sourceNodeId().equals(nodeId)
                        && session.targetNodeId().equals(targetNodeId) && session.transferId().equals(transferId)
                        && session.transferSourceEpoch() == expectedSessionEpoch,
                "Begin response does not match the requested transfer or its current state");
        return observe(session);
    }

    public PlayerSessionView seal(UUID playerUuid, String transferId, long expectedSessionEpoch,
                                  byte[] snapshot, String snapshotChecksum) {
        String player = requirePlayer(playerUuid);
        requireTransferId(transferId);
        requireEpoch(expectedSessionEpoch);
        requireSnapshot(snapshot);
        requireChecksum(snapshotChecksum);
        if (!MessageDigest.isEqual(HexFormat.of().parseHex(snapshotChecksum), sha256(snapshot))) {
            throw new IllegalArgumentException("snapshot checksum does not match snapshot bytes");
        }
        final long sealedEpoch;
        try {
            sealedEpoch = Math.addExact(expectedSessionEpoch, 1);
        } catch (ArithmeticException exception) {
            throw new IllegalArgumentException("sealed session epoch overflows uint64 Java range", exception);
        }
        PlayerSessionView session = session(stub().seal(PlayerSessionSealRequest.newBuilder()
                .setNodeId(nodeId).setPlayerUuid(player).setTransferId(transferId)
                .setExpectedSessionEpoch(expectedSessionEpoch).setSnapshot(ByteString.copyFrom(snapshot))
                .setSnapshotChecksum(snapshotChecksum).build()), playerUuid);
        require(session.state() != PlayerSessionView.State.SEALING
                        && session.sourceNodeId().equals(nodeId) && !session.targetNodeId().equals(nodeId)
                        && session.transferId().equals(transferId) && session.sessionEpoch() == sealedEpoch
                        && session.transferSourceEpoch() == expectedSessionEpoch
                        && session.snapshotChecksum().equals(snapshotChecksum)
                        && session.snapshotSize() == snapshot.length,
                "Seal response does not match the requested transfer epoch or snapshot");
        return observe(session);
    }

    public PlayerSessionView targetReady(UUID playerUuid, String transferId, long expectedSessionEpoch,
                                         String snapshotChecksum) {
        PlayerSessionTransitionRequest request = transitionRequest(
                playerUuid, transferId, expectedSessionEpoch, snapshotChecksum);
        PlayerSessionView session = session(stub().targetReady(request), playerUuid);
        require((session.state() == PlayerSessionView.State.TARGET_READY
                        || session.state() == PlayerSessionView.State.COMMITTED
                        || session.state() == PlayerSessionView.State.ACTIVE)
                        && session.targetNodeId().equals(nodeId) && !session.sourceNodeId().equals(nodeId)
                        && session.transferId().equals(transferId) && session.sessionEpoch() == expectedSessionEpoch
                        && session.snapshotChecksum().equals(snapshotChecksum),
                "TargetReady response does not match the target session");
        return observe(session);
    }

    /** Called by the source after the target is ready; ownership must move to the target. */
    public PlayerSessionView commit(UUID playerUuid, String transferId, long expectedSessionEpoch,
                                    String snapshotChecksum) {
        PlayerSessionTransitionRequest request = transitionRequest(
                playerUuid, transferId, expectedSessionEpoch, snapshotChecksum);
        PlayerSessionView session = session(stub().commit(request), playerUuid);
        require((session.state() == PlayerSessionView.State.COMMITTED
                        || session.state() == PlayerSessionView.State.ACTIVE)
                        && session.sourceNodeId().equals(nodeId) && !session.targetNodeId().equals(nodeId)
                        && session.ownerNodeId().equals(session.targetNodeId())
                        && session.transferId().equals(transferId) && session.sessionEpoch() == expectedSessionEpoch
                        && session.snapshotChecksum().equals(snapshotChecksum),
                "Commit response does not commit the requested transfer to a different target");
        return observe(session);
    }

    /** Called by the source only after the transfer packet has been queued by Connection.send. */
    public PlayerSessionView markTransferSent(UUID playerUuid, String transferId, long expectedSessionEpoch,
                                              String snapshotChecksum) {
        PlayerSessionTransitionRequest request = transitionRequest(
                playerUuid, transferId, expectedSessionEpoch, snapshotChecksum);
        PlayerSessionView session = session(stub().markTransferSent(request), playerUuid);
        require(session.transferSent()
                        && (session.state() == PlayerSessionView.State.COMMITTED
                        || session.state() == PlayerSessionView.State.ACTIVE)
                        && session.sourceNodeId().equals(nodeId) && !session.targetNodeId().equals(nodeId)
                        && session.ownerNodeId().equals(session.targetNodeId())
                        && session.transferId().equals(transferId) && session.sessionEpoch() == expectedSessionEpoch
                        && session.transferSourceEpoch() == expectedSessionEpoch - 1
                        && session.snapshotChecksum().equals(snapshotChecksum) && session.snapshotSize() > 0,
                "MarkTransferSent response changed the source transfer identity, ownership, or snapshot");
        return observe(session);
    }

    public PrepareJoinResult prepareJoin(UUID playerUuid, String transferId, long expectedSessionEpoch,
                                         String snapshotChecksum) {
        return prepareJoin(playerUuid, transferId, expectedSessionEpoch, snapshotChecksum, true);
    }

    public PrepareJoinResult prepareJoin(UUID playerUuid, String transferId, long expectedSessionEpoch,
                                         String snapshotChecksum, boolean transferredIntent) {
        PlayerSessionTransitionRequest request = transitionRequest(
                playerUuid, transferId, expectedSessionEpoch, snapshotChecksum).toBuilder()
                .setJoinIntent(transferredIntent
                        ? PlayerSessionJoinIntent.PLAYER_SESSION_JOIN_INTENT_TRANSFER
                        : PlayerSessionJoinIntent.PLAYER_SESSION_JOIN_INTENT_LOGIN)
                .build();
        PlayerSessionJoinResponse response = stub().prepareJoin(request);
        if (response == null || !response.hasSession()) {
            throw new IllegalStateException("PrepareJoin response omitted the player session");
        }
        PlayerSessionView session = session(response.getSession(), playerUuid);
        boolean active = session.state() == PlayerSessionView.State.ACTIVE;
        boolean restorable = session.state() == PlayerSessionView.State.SEALED
                || session.state() == PlayerSessionView.State.TARGET_READY
                || session.state() == PlayerSessionView.State.COMMITTED;
        require(transferredIntent || active || session.state() == PlayerSessionView.State.COMMITTED
                        && session.transferSent(),
                "PrepareJoin ordinary LOGIN requires an ACTIVE session or a sent COMMITTED transfer");
        require((active || restorable) && session.targetNodeId().equals(nodeId)
                        && !session.sourceNodeId().equals(nodeId)
                        && (!active || session.ownerNodeId().equals(nodeId))
                        && session.transferId().equals(transferId) && session.sessionEpoch() == expectedSessionEpoch
                        && session.transferSourceEpoch() == expectedSessionEpoch - 1
                        && session.snapshotChecksum().equals(snapshotChecksum)
                        && session.snapshotSize() > 0
                        && response.getRestoreRequired() != active,
                "PrepareJoin response does not match a valid target transfer state");
        ByteString bytes = response.getSnapshot();
        if (response.getRestoreRequired()) {
            require(!bytes.isEmpty() && bytes.size() <= MAX_SNAPSHOT_BYTES
                            && session.snapshotSize() == bytes.size()
                            && MessageDigest.isEqual(HexFormat.of().parseHex(snapshotChecksum), sha256(bytes)),
                    "PrepareJoin snapshot size or checksum is invalid");
        } else {
            require(bytes.isEmpty(), "PrepareJoin returned a snapshot when restoreRequired was false");
        }
        observe(session);
        return new PrepareJoinResult(session, response.getRestoreRequired(), bytes.toByteArray());
    }

    public PlayerSessionView joinComplete(UUID playerUuid, String transferId, long expectedSessionEpoch,
                                          String snapshotChecksum) {
        PlayerSessionTransitionRequest request = transitionRequest(
                playerUuid, transferId, expectedSessionEpoch, snapshotChecksum);
        PlayerSessionView session = session(stub().joinComplete(request), playerUuid);
        require(session.state() == PlayerSessionView.State.ACTIVE
                        && session.ownerNodeId().equals(nodeId) && session.targetNodeId().equals(nodeId)
                        && !session.sourceNodeId().equals(nodeId) && session.transferId().equals(transferId)
                        && session.sessionEpoch() == expectedSessionEpoch
                        && session.transferSourceEpoch() == expectedSessionEpoch - 1
                        && session.snapshotChecksum().equals(snapshotChecksum) && session.snapshotSize() > 0,
                "JoinComplete response does not match the completed target session");
        return observe(session);
    }

    private PlayerSessionTransitionRequest transitionRequest(UUID playerUuid, String transferId,
                                                               long expectedSessionEpoch, String snapshotChecksum) {
        String player = requirePlayer(playerUuid);
        requireTransferId(transferId);
        requireEpoch(expectedSessionEpoch);
        requireChecksum(snapshotChecksum);
        return PlayerSessionTransitionRequest.newBuilder().setNodeId(nodeId).setPlayerUuid(player)
                .setTransferId(transferId).setExpectedSessionEpoch(expectedSessionEpoch)
                .setSnapshotChecksum(snapshotChecksum).build();
    }

    private PlayerSessionView session(PlayerSessionResponse response, UUID playerUuid) {
        if (response == null || !response.hasSession()) {
            throw new IllegalStateException("player-session response omitted the session");
        }
        return session(response.getSession(), playerUuid);
    }

    private static PlayerSessionView session(PlayerSession session, UUID expectedPlayer) {
        String player = session.getPlayerUuid();
        if (session.getFormatVersion() != 1 || !CANONICAL_UUID.matcher(player).matches()
                || !UUID.fromString(player).equals(expectedPlayer) || session.getSessionEpoch() <= 0
                || session.getTransferSourceEpoch() < 0 || session.getSnapshotSize() < 0
                || session.getSnapshotSize() > MAX_SNAPSHOT_BYTES
                || !validOptionalNode(session.getOwnerNodeId())
                || !validOptionalNode(session.getSourceNodeId())
                || !validOptionalNode(session.getTargetNodeId())
                || !session.getTransferId().isEmpty() && !TRANSFER_ID.matcher(session.getTransferId()).matches()
                || !session.getSnapshotChecksum().isEmpty()
                && !CHECKSUM.matcher(session.getSnapshotChecksum()).matches()
                || session.getSnapshotChecksum().isEmpty() != (session.getSnapshotSize() == 0)) {
            throw new IllegalStateException("invalid player-session identity, epoch, or snapshot metadata");
        }
        PlayerSessionView.State state = sessionState(session.getState());
        if (state == null) {
            throw new IllegalStateException("player-session response has an unknown state");
        }
        PlayerSessionView view = new PlayerSessionView(session.getFormatVersion(), UUID.fromString(player),
                session.getSessionEpoch(), session.getOwnerNodeId(), state, session.getSourceNodeId(),
                session.getTargetNodeId(), session.getTransferId(), session.getTransferSourceEpoch(),
                session.getSnapshotChecksum(), session.getSnapshotSize(), session.getTransferSent());
        validateState(view);
        return view;
    }

    private static PlayerSessionView.State sessionState(PlayerSessionState state) {
        return switch (state) {
            case PLAYER_SESSION_STATE_UNSPECIFIED -> null;
            case PLAYER_SESSION_STATE_ACTIVE -> PlayerSessionView.State.ACTIVE;
            case PLAYER_SESSION_STATE_SEALING -> PlayerSessionView.State.SEALING;
            case PLAYER_SESSION_STATE_SEALED -> PlayerSessionView.State.SEALED;
            case PLAYER_SESSION_STATE_TARGET_READY -> PlayerSessionView.State.TARGET_READY;
            case PLAYER_SESSION_STATE_COMMITTED -> PlayerSessionView.State.COMMITTED;
            case UNRECOGNIZED -> throw new IllegalStateException("player-session response has an unknown state");
        };
    }

    private static void validateState(PlayerSessionView session) {
        require(!session.transferSent() || !session.transferId().isEmpty()
                        && (session.state() == PlayerSessionView.State.COMMITTED
                        || session.state() == PlayerSessionView.State.ACTIVE),
                "transferSent is only valid on a COMMITTED or transferred ACTIVE tombstone");
        if (session.state() == PlayerSessionView.State.ACTIVE) {
            require(!session.ownerNodeId().isEmpty(), "ACTIVE session must have a writer");
            if (session.transferId().isEmpty()) {
                require(session.sourceNodeId().isEmpty() && session.targetNodeId().isEmpty()
                                && session.transferSourceEpoch() == 0 && session.snapshotChecksum().isEmpty(),
                        "pristine ACTIVE session contains transfer metadata");
            } else {
                validateTransfer(session);
                require(session.ownerNodeId().equals(session.targetNodeId())
                                && session.transferSourceEpoch() == session.sessionEpoch() - 1,
                        "completed ACTIVE session has the wrong owner or a regressed source epoch");
            }
            return;
        }
        validateTransfer(session);
        switch (session.state()) {
            case SEALING -> {
                require(session.ownerNodeId().equals(session.sourceNodeId())
                                && session.transferSourceEpoch() == session.sessionEpoch()
                                && session.snapshotChecksum().isEmpty(),
                        "SEALING owner, epoch, or snapshot metadata is invalid");
            }
            case SEALED -> {
                require(session.ownerNodeId().isEmpty()
                                && session.transferSourceEpoch() == session.sessionEpoch() - 1
                                && !session.snapshotChecksum().isEmpty(),
                        "SEALED owner, epoch, or snapshot metadata is invalid");
            }
            case TARGET_READY -> {
                require(session.ownerNodeId().isEmpty()
                                && session.transferSourceEpoch() == session.sessionEpoch() - 1
                                && !session.snapshotChecksum().isEmpty(),
                        "TARGET_READY owner, epoch, or snapshot metadata is invalid");
            }
            case COMMITTED -> {
                require(session.ownerNodeId().equals(session.targetNodeId())
                                && session.transferSourceEpoch() == session.sessionEpoch() - 1
                                && !session.snapshotChecksum().isEmpty(),
                        "COMMITTED owner, epoch, or snapshot metadata is invalid");
            }
            case ACTIVE -> throw new AssertionError("handled above");
        }
    }

    private static void validateTransfer(PlayerSessionView session) {
        require(!session.sourceNodeId().isEmpty() && !session.targetNodeId().isEmpty()
                        && !session.sourceNodeId().equals(session.targetNodeId())
                        && TRANSFER_ID.matcher(session.transferId()).matches()
                        && session.transferSourceEpoch() > 0,
                "session has incomplete transfer metadata");
    }

    private PlayerSessionView observe(PlayerSessionView session) {
        observedEpochs.compute(session.playerUuid(), (player, previous) -> {
            if (previous != null && session.sessionEpoch() < previous) {
                throw new IllegalStateException("player session epoch moved backwards");
            }
            return previous == null ? session.sessionEpoch() : Math.max(previous, session.sessionEpoch());
        });
        return session;
    }

    private static boolean validOptionalNode(String value) {
        return value.isEmpty() || NODE_ID.matcher(value).matches();
    }

    private static String requirePlayer(UUID playerUuid) {
        if (playerUuid == null) {
            throw new IllegalArgumentException("playerUuid is required");
        }
        return playerUuid.toString();
    }

    private static void requireNode(String value, String name) {
        if (value == null || !NODE_ID.matcher(value).matches()) {
            throw new IllegalArgumentException(name + " must match " + NODE_ID.pattern());
        }
    }

    private static void requireTransferId(String transferId) {
        if (transferId == null || !TRANSFER_ID.matcher(transferId).matches()) {
            throw new IllegalArgumentException("transferId must be 32 lowercase hex characters");
        }
    }

    private static void requireChecksum(String checksum) {
        if (checksum == null || !CHECKSUM.matcher(checksum).matches()) {
            throw new IllegalArgumentException("snapshot checksum must be 64 lowercase hex characters");
        }
    }

    private static void requireEpoch(long epoch) {
        if (epoch <= 0) {
            throw new IllegalArgumentException("session epoch must be positive and fit in a signed long");
        }
    }

    private static void requireSnapshot(byte[] snapshot) {
        if (snapshot == null || snapshot.length == 0 || snapshot.length > MAX_SNAPSHOT_BYTES) {
            throw new IllegalArgumentException("snapshot must contain between 1 and 16 MiB");
        }
    }

    private static void requireLoopbackTarget(String target) {
        if (target == null) {
            throw new IllegalArgumentException("player-session sidecar target must be loopback");
        }
        String port;
        if (target.startsWith("127.0.0.1:") || target.startsWith("localhost:")) {
            port = target.substring(target.lastIndexOf(':') + 1);
        } else if (target.startsWith("[::1]:")) {
            port = target.substring("[::1]:".length());
        } else {
            throw new IllegalArgumentException("player-session sidecar target must be loopback");
        }
        try {
            int parsed = Integer.parseInt(port);
            if (parsed < 1 || parsed > 65_535 || !port.equals(Integer.toString(parsed))) {
                throw new IllegalArgumentException("player-session sidecar port is invalid");
            }
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("player-session sidecar port is invalid", exception);
        }
    }

    private PlayerSessionServiceGrpc.PlayerSessionServiceBlockingStub stub() {
        return stub.withDeadlineAfter(timeoutNanos, TimeUnit.NANOSECONDS);
    }

    private static byte[] sha256(byte[] bytes) {
        return sha256(ByteString.copyFrom(bytes));
    }

    private static byte[] sha256(ByteString bytes) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update(bytes.asReadOnlyByteBuffer());
            return digest.digest();
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }

    @Override
    public void close() {
        channel.shutdownNow();
        try {
            if (!channel.awaitTermination(timeoutNanos, TimeUnit.NANOSECONDS)) {
                throw new IllegalStateException("player-session sidecar channel did not stop before the timeout");
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while stopping player-session sidecar channel", exception);
        }
    }
}

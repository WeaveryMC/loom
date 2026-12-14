package mc.weavery.loom.region;

import com.google.protobuf.ByteString;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import mc.weavery.loom.player.v1.PlayerSession;
import mc.weavery.loom.player.v1.PlayerSessionAcquireRequest;
import mc.weavery.loom.player.v1.PlayerSessionBeginRequest;
import mc.weavery.loom.player.v1.PlayerSessionJoinIntent;
import mc.weavery.loom.player.v1.PlayerSessionJoinResponse;
import mc.weavery.loom.player.v1.PlayerSessionQueryRequest;
import mc.weavery.loom.player.v1.PlayerSessionResponse;
import mc.weavery.loom.player.v1.PlayerSessionSealRequest;
import mc.weavery.loom.player.v1.PlayerSessionServiceGrpc;
import mc.weavery.loom.player.v1.PlayerSessionState;
import mc.weavery.loom.player.v1.PlayerSessionTransitionRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class PlayerSessionClientTest {
    private static final int MAX_SNAPSHOT = 16 * 1024 * 1024;
    private static final UUID PLAYER = UUID.fromString("123e4567-e89b-42d3-a456-426614174000");
    private static final String TRANSFER = "0123456789abcdef0123456789abcdef";
    private static final String OTHER_TRANSFER = "fedcba9876543210fedcba9876543210";
    private static final byte[] SNAPSHOT = {1, 3, 3, 7};
    private static final String CHECKSUM = digest(SNAPSHOT);

    private final List<String> calls = new CopyOnWriteArrayList<>();
    private Server server;
    private PlayerSessionClient source;
    private PlayerSessionClient target;
    private PlayerSession nextSession;
    private byte[] joinSnapshot = SNAPSHOT.clone();
    private boolean restoreRequired = true;
    private boolean includeSnapshotWhenNotRequired;
    private PlayerSessionAcquireRequest acquireRequest;
    private PlayerSessionQueryRequest queryRequest;
    private PlayerSessionBeginRequest beginRequest;
    private PlayerSessionSealRequest sealRequest;
    private PlayerSessionTransitionRequest targetReadyRequest;
    private PlayerSessionTransitionRequest commitRequest;
    private PlayerSessionTransitionRequest markTransferSentRequest;
    private PlayerSessionTransitionRequest joinCompleteRequest;
    private final List<PlayerSessionTransitionRequest> prepareJoinRequests = new CopyOnWriteArrayList<>();

    @BeforeEach
    void start() throws Exception {
        nextSession = active("node-a", 1);
        PlayerSessionServiceGrpc.PlayerSessionServiceImplBase service =
                new PlayerSessionServiceGrpc.PlayerSessionServiceImplBase() {
                    @Override
                    public void acquire(PlayerSessionAcquireRequest request,
                                        StreamObserver<PlayerSessionResponse> observer) {
                        calls.add("acquire");
                        acquireRequest = request;
                        reply(observer);
                    }

                    @Override
                    public void query(PlayerSessionQueryRequest request,
                                      StreamObserver<PlayerSessionResponse> observer) {
                        calls.add("query");
                        queryRequest = request;
                        reply(observer);
                    }

                    @Override
                    public void begin(PlayerSessionBeginRequest request,
                                      StreamObserver<PlayerSessionResponse> observer) {
                        calls.add("begin");
                        beginRequest = request;
                        reply(observer);
                    }

                    @Override
                    public void seal(PlayerSessionSealRequest request,
                                     StreamObserver<PlayerSessionResponse> observer) {
                        calls.add("seal");
                        sealRequest = request;
                        reply(observer);
                    }

                    @Override
                    public void targetReady(PlayerSessionTransitionRequest request,
                                            StreamObserver<PlayerSessionResponse> observer) {
                        calls.add("targetReady");
                        targetReadyRequest = request;
                        reply(observer);
                    }

                    @Override
                    public void commit(PlayerSessionTransitionRequest request,
                                       StreamObserver<PlayerSessionResponse> observer) {
                        calls.add("commit");
                        commitRequest = request;
                        reply(observer);
                    }

                    @Override
                    public void markTransferSent(PlayerSessionTransitionRequest request,
                                                 StreamObserver<PlayerSessionResponse> observer) {
                        calls.add("markTransferSent");
                        markTransferSentRequest = request;
                        reply(observer);
                    }

                    @Override
                    public void prepareJoin(PlayerSessionTransitionRequest request,
                                            StreamObserver<PlayerSessionJoinResponse> observer) {
                        calls.add("prepareJoin");
                        prepareJoinRequests.add(request);
                        PlayerSessionJoinResponse.Builder response = PlayerSessionJoinResponse.newBuilder()
                                .setRestoreRequired(restoreRequired);
                        if (nextSession != null) response.setSession(nextSession);
                        if (restoreRequired || includeSnapshotWhenNotRequired) {
                            response.setSnapshot(ByteString.copyFrom(joinSnapshot));
                        }
                        observer.onNext(response.build());
                        observer.onCompleted();
                    }

                    @Override
                    public void joinComplete(PlayerSessionTransitionRequest request,
                                             StreamObserver<PlayerSessionResponse> observer) {
                        calls.add("joinComplete");
                        joinCompleteRequest = request;
                        reply(observer);
                    }

                    private void reply(StreamObserver<PlayerSessionResponse> observer) {
                        PlayerSessionResponse.Builder response = PlayerSessionResponse.newBuilder();
                        if (nextSession != null) response.setSession(nextSession);
                        observer.onNext(response.build());
                        observer.onCompleted();
                    }
                };
        server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .maxInboundMessageSize(MAX_SNAPSHOT + 64 * 1024).addService(service).build().start();
        String endpoint = "127.0.0.1:" + server.getPort();
        source = new PlayerSessionClient(endpoint, "node-a", Duration.ofSeconds(3));
        target = new PlayerSessionClient(endpoint, "node-b", Duration.ofSeconds(3));
    }

    @AfterEach
    void stop() throws Exception {
        if (source != null) source.close();
        if (target != null) target.close();
        if (server != null) {
            server.shutdownNow();
            assertTrue(server.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void completesSourceToTargetOrderAndChecksEveryRequest() {
        assertEquals(PlayerSessionView.State.ACTIVE, source.acquire(PLAYER).state());
        assertIdentity(acquireRequest.getNodeId(), acquireRequest.getPlayerUuid(), "node-a");
        assertEquals(1, source.query(PLAYER).sessionEpoch());
        assertIdentity(queryRequest.getNodeId(), queryRequest.getPlayerUuid(), "node-a");

        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_SEALING, 1, "node-a",
                "", 0);
        PlayerSessionView sealing = source.begin(PLAYER, 1, "node-b", TRANSFER);
        assertEquals(PlayerSessionView.State.SEALING, sealing.state());
        assertIdentity(beginRequest.getNodeId(), beginRequest.getPlayerUuid(), "node-a");
        assertEquals(1, beginRequest.getExpectedSessionEpoch());
        assertEquals("node-b", beginRequest.getTargetNodeId());
        assertEquals(TRANSFER, beginRequest.getTransferId());

        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_SEALED, 2, "",
                CHECKSUM, SNAPSHOT.length);
        PlayerSessionView sealed = source.seal(PLAYER, TRANSFER, 1, SNAPSHOT, CHECKSUM);
        assertEquals(2, sealed.sessionEpoch());
        assertTrue(sealed.ownerNodeId().isEmpty());
        assertIdentity(sealRequest.getNodeId(), sealRequest.getPlayerUuid(), "node-a");
        assertEquals(TRANSFER, sealRequest.getTransferId());
        assertEquals(1, sealRequest.getExpectedSessionEpoch());
        assertEquals(CHECKSUM, sealRequest.getSnapshotChecksum());
        assertArrayEquals(SNAPSHOT, sealRequest.getSnapshot().toByteArray());

        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_TARGET_READY, 2, "",
                CHECKSUM, SNAPSHOT.length);
        assertEquals(PlayerSessionView.State.TARGET_READY,
                target.targetReady(PLAYER, TRANSFER, 2, CHECKSUM).state());
        assertTransition(targetReadyRequest, "node-b");

        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED, 2, "node-b",
                CHECKSUM, SNAPSHOT.length);
        assertEquals("node-b", source.commit(PLAYER, TRANSFER, 2, CHECKSUM).ownerNodeId());
        assertTransition(commitRequest, "node-a");

        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED, 2, "node-b",
                CHECKSUM, SNAPSHOT.length).toBuilder().setTransferSent(true).build();
        PlayerSessionView marked = source.markTransferSent(PLAYER, TRANSFER, 2, CHECKSUM);
        assertTrue(marked.transferSent());
        assertTransition(markTransferSentRequest, "node-a");
        assertEquals(PlayerSessionJoinIntent.PLAYER_SESSION_JOIN_INTENT_UNSPECIFIED,
                markTransferSentRequest.getJoinIntent());

        PrepareJoinResult first = target.prepareJoin(PLAYER, TRANSFER, 2, CHECKSUM);
        PrepareJoinResult retry = target.prepareJoin(PLAYER, TRANSFER, 2, CHECKSUM);
        assertTrue(first.restoreRequired());
        assertTrue(retry.restoreRequired());
        assertArrayEquals(SNAPSHOT, first.snapshot());
        assertArrayEquals(first.snapshot(), retry.snapshot());
        assertEquals(2, prepareJoinRequests.size());
        prepareJoinRequests.forEach(request -> {
            assertTransition(request, "node-b");
            assertEquals(PlayerSessionJoinIntent.PLAYER_SESSION_JOIN_INTENT_TRANSFER,
                    request.getJoinIntent());
        });
        byte[] exposed = first.snapshot();
        exposed[0] = 99;
        assertArrayEquals(SNAPSHOT, first.snapshot());

        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_ACTIVE, 2, "node-b",
                CHECKSUM, SNAPSHOT.length).toBuilder().setTransferSent(true).build();
        PlayerSessionView active = target.joinComplete(PLAYER, TRANSFER, 2, CHECKSUM);
        assertEquals(PlayerSessionView.State.ACTIVE, active.state());
        assertEquals("node-b", active.ownerNodeId());
        assertTransition(joinCompleteRequest, "node-b");
        assertEquals(List.of("acquire", "query", "begin", "seal", "targetReady", "commit",
                "markTransferSent", "prepareJoin", "prepareJoin", "joinComplete"), calls);
    }

    @Test
    void ordinaryLoginUsesLoginIntentAndRequiresSentCommitUnlessAlreadyActive() {
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED, 2, "node-b",
                CHECKSUM, SNAPSHOT.length);
        assertThrows(IllegalStateException.class,
                () -> target.prepareJoin(PLAYER, TRANSFER, 2, CHECKSUM, false));

        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED, 2, "node-b",
                CHECKSUM, SNAPSHOT.length).toBuilder().setTransferSent(true).build();
        PrepareJoinResult recovered = target.prepareJoin(PLAYER, TRANSFER, 2, CHECKSUM, false);
        assertTrue(recovered.restoreRequired());
        assertTrue(recovered.session().transferSent());
        assertArrayEquals(SNAPSHOT, recovered.snapshot());

        restoreRequired = false;
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_ACTIVE, 2, "node-b",
                CHECKSUM, SNAPSHOT.length);
        PrepareJoinResult reconnected = target.prepareJoin(PLAYER, TRANSFER, 2, CHECKSUM, false);
        assertFalse(reconnected.restoreRequired());
        assertEquals(0, reconnected.snapshot().length);

        assertEquals(3, prepareJoinRequests.size());
        prepareJoinRequests.forEach(request -> {
            assertTransition(request, "node-b");
            assertEquals(PlayerSessionJoinIntent.PLAYER_SESSION_JOIN_INTENT_LOGIN,
                    request.getJoinIntent());
        });
    }

    @Test
    void transferSentMappingRejectsNonTombstonesAndLegacyConstructorDefaultsFalse() {
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_SEALING, 1, "node-a",
                "", 0).toBuilder().setTransferSent(true).build();
        assertThrows(IllegalStateException.class, () -> source.query(PLAYER));
        for (PlayerSessionState state : List.of(PlayerSessionState.PLAYER_SESSION_STATE_SEALED,
                PlayerSessionState.PLAYER_SESSION_STATE_TARGET_READY)) {
            nextSession = transferred(state, 2, "", CHECKSUM, SNAPSHOT.length)
                    .toBuilder().setTransferSent(true).build();
            assertThrows(IllegalStateException.class, () -> source.query(PLAYER));
        }
        nextSession = active("node-a", 1).toBuilder().setTransferSent(true).build();
        assertThrows(IllegalStateException.class, () -> source.query(PLAYER));

        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED, 2, "node-b",
                CHECKSUM, SNAPSHOT.length).toBuilder().setTransferSent(true).build();
        assertTrue(source.query(PLAYER).transferSent());
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_ACTIVE, 2, "node-b",
                CHECKSUM, SNAPSHOT.length).toBuilder().setTransferSent(true).build();
        assertTrue(source.query(PLAYER).transferSent());

        PlayerSessionView legacy = new PlayerSessionView(1, PLAYER, 1, "node-a",
                PlayerSessionView.State.ACTIVE, "", "", "", 0, "", 0);
        assertFalse(legacy.transferSent());
    }

    @Test
    void markTransferSentRejectsTargetCallerFlagStateAndResponseMismatches() {
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED, 2, "node-b",
                CHECKSUM, SNAPSHOT.length).toBuilder().setTransferSent(true).build();
        assertThrows(IllegalStateException.class,
                () -> target.markTransferSent(PLAYER, TRANSFER, 2, CHECKSUM));
        assertTransition(markTransferSentRequest, "node-b");

        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED, 2, "node-b",
                CHECKSUM, SNAPSHOT.length);
        assertThrows(IllegalStateException.class,
                () -> source.markTransferSent(PLAYER, TRANSFER, 2, CHECKSUM));
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_TARGET_READY, 2, "",
                CHECKSUM, SNAPSHOT.length);
        assertThrows(IllegalStateException.class,
                () -> source.markTransferSent(PLAYER, TRANSFER, 2, CHECKSUM));
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED, 2, "node-b",
                CHECKSUM, SNAPSHOT.length).toBuilder().setTransferSent(true)
                .setTransferId(OTHER_TRANSFER).build();
        assertThrows(IllegalStateException.class,
                () -> source.markTransferSent(PLAYER, TRANSFER, 2, CHECKSUM));
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED, 3, "node-b",
                CHECKSUM, SNAPSHOT.length).toBuilder().setTransferSent(true).build();
        assertThrows(IllegalStateException.class,
                () -> source.markTransferSent(PLAYER, TRANSFER, 2, CHECKSUM));
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED, 2, "node-b",
                "0".repeat(64), SNAPSHOT.length).toBuilder().setTransferSent(true).build();
        assertThrows(IllegalStateException.class,
                () -> source.markTransferSent(PLAYER, TRANSFER, 2, CHECKSUM));
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED, 2, "node-b",
                CHECKSUM, SNAPSHOT.length).toBuilder().setTransferSent(true)
                .setOwnerNodeId("node-a").build();
        assertThrows(IllegalStateException.class,
                () -> source.markTransferSent(PLAYER, TRANSFER, 2, CHECKSUM));
    }

    @Test
    void prepareJoinRequiresSnapshotOnlyWhenRestoreIsRequired() {
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED, 2, "node-b",
                CHECKSUM, SNAPSHOT.length);
        joinSnapshot = new byte[0];
        assertThrows(IllegalStateException.class,
                () -> target.prepareJoin(PLAYER, TRANSFER, 2, CHECKSUM));

        restoreRequired = false;
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_ACTIVE, 2, "node-b",
                CHECKSUM, SNAPSHOT.length);
        PrepareJoinResult noRestore = target.prepareJoin(PLAYER, TRANSFER, 2, CHECKSUM);
        assertFalse(noRestore.restoreRequired());
        assertEquals(0, noRestore.snapshot().length);

        includeSnapshotWhenNotRequired = true;
        joinSnapshot = SNAPSHOT.clone();
        assertThrows(IllegalStateException.class,
                () -> target.prepareJoin(PLAYER, TRANSFER, 2, CHECKSUM));
    }

    @Test
    void rejectsBadJoinHashSizeChecksumAndOversizeMetadata() {
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED, 2, "node-b",
                CHECKSUM, SNAPSHOT.length);
        joinSnapshot = new byte[]{9, 9, 9, 9};
        assertThrows(IllegalStateException.class,
                () -> target.prepareJoin(PLAYER, TRANSFER, 2, CHECKSUM));

        joinSnapshot = SNAPSHOT.clone();
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED, 2, "node-b",
                CHECKSUM, SNAPSHOT.length + 1);
        assertThrows(IllegalStateException.class,
                () -> target.prepareJoin(PLAYER, TRANSFER, 2, CHECKSUM));

        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED, 2, "node-b",
                "0".repeat(64), SNAPSHOT.length);
        assertThrows(IllegalStateException.class,
                () -> target.prepareJoin(PLAYER, TRANSFER, 2, CHECKSUM));

        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED, 2, "node-b",
                CHECKSUM, MAX_SNAPSHOT + 1L);
        assertThrows(IllegalStateException.class,
                () -> target.prepareJoin(PLAYER, TRANSFER, 2, CHECKSUM));
    }

    @Test
    void rejectsMissingUnknownWrongStateOwnerTransferAndEpoch() {
        nextSession = null;
        assertThrows(IllegalStateException.class, () -> source.acquire(PLAYER));
        nextSession = active("node-a", 1).toBuilder().setStateValue(99).build();
        assertThrows(IllegalStateException.class, () -> source.acquire(PLAYER));
        nextSession = active("node-a", 1).toBuilder().setFormatVersion(0).build();
        assertThrows(IllegalStateException.class, () -> source.acquire(PLAYER));
        nextSession = active("node-a", 1).toBuilder().setPlayerUuid(PLAYER.toString().toUpperCase()).build();
        assertThrows(IllegalStateException.class, () -> source.acquire(PLAYER));
        nextSession = active("node-b", 1);
        assertThrows(IllegalStateException.class, () -> source.acquire(PLAYER));

        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_ACTIVE, 2, "node-a",
                CHECKSUM, SNAPSHOT.length);
        assertThrows(IllegalStateException.class, () -> source.begin(PLAYER, 1, "node-b", TRANSFER));
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_SEALING, 1, "node-a",
                "", 0).toBuilder().setTransferId(OTHER_TRANSFER).build();
        assertThrows(IllegalStateException.class, () -> source.begin(PLAYER, 1, "node-b", TRANSFER));
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_SEALING, 2, "node-a",
                "", 0);
        assertThrows(IllegalStateException.class, () -> source.begin(PLAYER, 1, "node-b", TRANSFER));

        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_TARGET_READY, 2, "node-b",
                CHECKSUM, SNAPSHOT.length);
        assertThrows(IllegalStateException.class,
                () -> target.targetReady(PLAYER, TRANSFER, 2, CHECKSUM));
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_SEALED, 2, "node-a",
                CHECKSUM, SNAPSHOT.length);
        assertThrows(IllegalStateException.class, () -> source.seal(PLAYER, TRANSFER, 1, SNAPSHOT, CHECKSUM));

        nextSession = active("node-a", 3);
        assertEquals(3, source.query(PLAYER).sessionEpoch());
        nextSession = active("node-a", 2);
        assertThrows(IllegalStateException.class, () -> source.query(PLAYER));
    }

    @Test
    void acceptsExactSixteenMiBSnapshotForSealAndJoin() {
        byte[] maximum = new byte[MAX_SNAPSHOT];
        maximum[MAX_SNAPSHOT - 1] = 1;
        String checksum = digest(maximum);
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_SEALED, 2, "",
                checksum, maximum.length);
        assertEquals(MAX_SNAPSHOT, source.seal(PLAYER, TRANSFER, 1, maximum, checksum).snapshotSize());
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED, 2, "node-b",
                checksum, maximum.length);
        joinSnapshot = maximum;
        PrepareJoinResult result = target.prepareJoin(PLAYER, TRANSFER, 2, checksum);
        assertEquals(MAX_SNAPSHOT, result.snapshot().length);
        assertArrayEquals(maximum, result.snapshot());
    }

    @Test
    void acceptsLateRetriesOnlyAtTheSameTransfersCurrentState() {
        for (PlayerSessionState state : List.of(
                PlayerSessionState.PLAYER_SESSION_STATE_SEALED,
                PlayerSessionState.PLAYER_SESSION_STATE_TARGET_READY,
                PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED,
                PlayerSessionState.PLAYER_SESSION_STATE_ACTIVE)) {
            String owner = state == PlayerSessionState.PLAYER_SESSION_STATE_SEALED
                    || state == PlayerSessionState.PLAYER_SESSION_STATE_TARGET_READY ? "" : "node-b";
            nextSession = transferred(state, 2, owner, CHECKSUM, SNAPSHOT.length);
            assertEquals(2, source.begin(PLAYER, 1, "node-b", TRANSFER).sessionEpoch());
            assertEquals(2, source.seal(PLAYER, TRANSFER, 1, SNAPSHOT, CHECKSUM).sessionEpoch());
        }

        for (PlayerSessionState state : List.of(PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED,
                PlayerSessionState.PLAYER_SESSION_STATE_ACTIVE)) {
            nextSession = transferred(state, 2, "node-b", CHECKSUM, SNAPSHOT.length);
            PlayerSessionView.State expected = state == PlayerSessionState.PLAYER_SESSION_STATE_ACTIVE
                    ? PlayerSessionView.State.ACTIVE : PlayerSessionView.State.COMMITTED;
            assertEquals(expected, target.targetReady(PLAYER, TRANSFER, 2, CHECKSUM).state());
            assertEquals("node-b", source.commit(PLAYER, TRANSFER, 2, CHECKSUM).ownerNodeId());
        }

        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_ACTIVE, 2, "node-b",
                CHECKSUM, SNAPSHOT.length).toBuilder().setTransferId(OTHER_TRANSFER).build();
        assertThrows(IllegalStateException.class, () -> source.begin(PLAYER, 1, "node-b", TRANSFER));
        assertThrows(IllegalStateException.class,
                () -> target.targetReady(PLAYER, TRANSFER, 2, CHECKSUM));
        assertThrows(IllegalStateException.class, () -> source.commit(PLAYER, TRANSFER, 2, CHECKSUM));
        nextSession = transferred(PlayerSessionState.PLAYER_SESSION_STATE_ACTIVE, 3, "node-b",
                CHECKSUM, SNAPSHOT.length).toBuilder().setTransferSourceEpoch(2).build();
        assertThrows(IllegalStateException.class, () -> source.begin(PLAYER, 1, "node-b", TRANSFER));
        assertThrows(IllegalStateException.class, () -> source.seal(PLAYER, TRANSFER, 1, SNAPSHOT, CHECKSUM));
    }

    @Test
    void invalidInputsNeverSendRpcs() {
        int before = calls.size();
        assertThrows(IllegalArgumentException.class, () -> source.acquire(null));
        assertThrows(IllegalArgumentException.class, () -> source.query(null));
        assertThrows(IllegalArgumentException.class, () -> source.begin(null, 1, "node-b", TRANSFER));
        assertThrows(IllegalArgumentException.class, () -> source.begin(PLAYER, 0, "node-b", TRANSFER));
        assertThrows(IllegalArgumentException.class, () -> source.begin(PLAYER, 1, "node-a", TRANSFER));
        assertThrows(IllegalArgumentException.class, () -> source.begin(PLAYER, 1, "bad node", TRANSFER));
        assertThrows(IllegalArgumentException.class,
                () -> source.begin(PLAYER, 1, "node-b", TRANSFER.toUpperCase()));
        assertThrows(IllegalArgumentException.class, () -> source.seal(PLAYER, TRANSFER, 1, null, CHECKSUM));
        assertThrows(IllegalArgumentException.class, () -> source.seal(PLAYER, TRANSFER, 1, new byte[0], CHECKSUM));
        assertThrows(IllegalArgumentException.class,
                () -> source.seal(PLAYER, TRANSFER, 1, new byte[MAX_SNAPSHOT + 1], CHECKSUM));
        assertThrows(IllegalArgumentException.class,
                () -> source.seal(PLAYER, TRANSFER, 1, SNAPSHOT, "0".repeat(64)));
        assertThrows(IllegalArgumentException.class,
                () -> source.seal(PLAYER, TRANSFER, Long.MAX_VALUE, SNAPSHOT, CHECKSUM));
        assertThrows(IllegalArgumentException.class,
                () -> target.targetReady(PLAYER, TRANSFER, -1, CHECKSUM));
        assertThrows(IllegalArgumentException.class, () -> source.commit(PLAYER, "bad", 2, CHECKSUM));
        assertThrows(IllegalArgumentException.class,
                () -> source.markTransferSent(PLAYER, TRANSFER, 0, CHECKSUM));
        assertThrows(IllegalArgumentException.class,
                () -> target.prepareJoin(PLAYER, TRANSFER, 2, CHECKSUM.toUpperCase()));
        assertThrows(IllegalArgumentException.class, () -> target.joinComplete(null, TRANSFER, 2, CHECKSUM));
        assertEquals(before, calls.size());
    }

    @Test
    void constructorRejectsNonLoopbackAndInvalidLimits() {
        assertThrows(IllegalArgumentException.class,
                () -> new PlayerSessionClient("192.0.2.1:9000", "node-a", Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class,
                () -> new PlayerSessionClient("127.0.0.1:not-a-port", "node-a", Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class,
                () -> new PlayerSessionClient("127.0.0.1:9000", "bad node", Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class,
                () -> new PlayerSessionClient("127.0.0.1:9000", "a".repeat(65), Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class,
                () -> new PlayerSessionClient("127.0.0.1:9000", "node-a", Duration.ZERO));
        assertThrows(IllegalArgumentException.class,
                () -> new PlayerSessionClient("127.0.0.1:9000", "node-a", null));
    }

    private static void assertIdentity(String actualNode, String actualPlayer, String expectedNode) {
        assertEquals(expectedNode, actualNode);
        assertEquals(PLAYER.toString(), actualPlayer);
    }

    private static void assertTransition(PlayerSessionTransitionRequest request, String expectedNode) {
        assertIdentity(request.getNodeId(), request.getPlayerUuid(), expectedNode);
        assertEquals(TRANSFER, request.getTransferId());
        assertEquals(2, request.getExpectedSessionEpoch());
        assertEquals(CHECKSUM, request.getSnapshotChecksum());
    }

    private static PlayerSession active(String owner, long epoch) {
        return PlayerSession.newBuilder().setFormatVersion(1).setPlayerUuid(PLAYER.toString())
                .setSessionEpoch(epoch).setOwnerNodeId(owner)
                .setState(PlayerSessionState.PLAYER_SESSION_STATE_ACTIVE).build();
    }

    private static PlayerSession transferred(PlayerSessionState state, long epoch, String owner,
                                             String checksum, long size) {
        boolean sealing = state == PlayerSessionState.PLAYER_SESSION_STATE_SEALING;
        return PlayerSession.newBuilder().setFormatVersion(1).setPlayerUuid(PLAYER.toString())
                .setSessionEpoch(epoch).setOwnerNodeId(owner).setState(state)
                .setSourceNodeId("node-a").setTargetNodeId("node-b").setTransferId(TRANSFER)
                .setTransferSourceEpoch(sealing ? epoch : epoch - 1)
                .setSnapshotChecksum(sealing ? "" : checksum).setSnapshotSize(sealing ? 0 : size).build();
    }

    private static String digest(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception exception) {
            throw new AssertionError(exception);
        }
    }
}

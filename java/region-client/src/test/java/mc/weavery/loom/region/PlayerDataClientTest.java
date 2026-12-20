package mc.weavery.loom.region;

import com.google.protobuf.ByteString;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import mc.weavery.loom.player.v1.PlayerDataGetRequest;
import mc.weavery.loom.player.v1.PlayerDataGetResponse;
import mc.weavery.loom.player.v1.PlayerDataPutRequest;
import mc.weavery.loom.player.v1.PlayerDataPutResponse;
import mc.weavery.loom.player.v1.PlayerDataQueryRequest;
import mc.weavery.loom.player.v1.PlayerDataQueryResponse;
import mc.weavery.loom.player.v1.PlayerDataRecord;
import mc.weavery.loom.player.v1.PlayerSession;
import mc.weavery.loom.player.v1.PlayerSessionClaimRequest;
import mc.weavery.loom.player.v1.PlayerSessionResponse;
import mc.weavery.loom.player.v1.PlayerSessionServiceGrpc;
import mc.weavery.loom.player.v1.PlayerSessionState;
import mc.weavery.loom.player.v1.PlayerSessionTakeoverRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class PlayerDataClientTest {
    private static final int MAX_SNAPSHOT = 16 * 1024 * 1024;
    private static final UUID PLAYER = UUID.fromString("123e4567-e89b-42d3-a456-426614174000");
    private static final byte[] SNAPSHOT = {1, 3, 3, 7};
    private static final String CHECKSUM = digest(SNAPSHOT);
    private static final String REGION_WORLD = "minecraft:overworld";

    private Server server;
    private PlayerSessionClient client;
    private PlayerDataRecord nextRecord;
    private byte[] nextSnapshot = SNAPSHOT.clone();
    private PlayerSession nextSession;
    private Status nextError;
    private PlayerDataPutRequest putRequest;
    private PlayerDataGetRequest getRequest;
    private PlayerDataGetRequest previousRequest;
    private PlayerDataQueryRequest queryRequest;
    private PlayerSessionTakeoverRequest takeoverRequest;
    private PlayerSessionClaimRequest claimRequest;
    private String queryOwner = "node-a";
    private long queryEpoch = 2;
    private PlayerSessionState queryState = PlayerSessionState.PLAYER_SESSION_STATE_ACTIVE;

    @BeforeEach
    void start() throws Exception {
        nextRecord = record(2, 1, "node-a", "node-a", 2, CHECKSUM, SNAPSHOT.length, 0, "", REGION_WORLD, 100, 100);
        nextSession = active("node-a", 2);
        PlayerSessionServiceGrpc.PlayerSessionServiceImplBase service =
                new PlayerSessionServiceGrpc.PlayerSessionServiceImplBase() {
                    @Override
                    public void putPlayerData(PlayerDataPutRequest request,
                                             StreamObserver<PlayerDataPutResponse> observer) {
                        putRequest = request;
                        if (nextError != null) {
                            observer.onError(nextError.asRuntimeException());
                            return;
                        }
                        observer.onNext(PlayerDataPutResponse.newBuilder().setRecord(nextRecord).build());
                        observer.onCompleted();
                    }

                    @Override
                    public void getPlayerData(PlayerDataGetRequest request,
                                              StreamObserver<PlayerDataGetResponse> observer) {
                        getRequest = request;
                        replyGet(observer);
                    }

                    @Override
                    public void getPreviousPlayerData(PlayerDataGetRequest request,
                                                      StreamObserver<PlayerDataGetResponse> observer) {
                        previousRequest = request;
                        replyGet(observer);
                    }

                    @Override
                    public void queryPlayerData(PlayerDataQueryRequest request,
                                                StreamObserver<PlayerDataQueryResponse> observer) {
                        queryRequest = request;
                        if (nextError != null) {
                            observer.onError(nextError.asRuntimeException());
                            return;
                        }
                        observer.onNext(PlayerDataQueryResponse.newBuilder().setRecord(nextRecord)
                                .setCurrentOwnerNodeId(queryOwner).setCurrentSessionEpoch(queryEpoch)
                                .setSessionState(queryState).build());
                        observer.onCompleted();
                    }

                    @Override
                    public void takeover(PlayerSessionTakeoverRequest request,
                                         StreamObserver<PlayerSessionResponse> observer) {
                        takeoverRequest = request;
                        if (nextError != null) {
                            observer.onError(nextError.asRuntimeException());
                            return;
                        }
                        observer.onNext(PlayerSessionResponse.newBuilder().setSession(nextSession).build());
                        observer.onCompleted();
                    }

                    @Override
                    public void claim(PlayerSessionClaimRequest request,
                                      StreamObserver<PlayerSessionResponse> observer) {
                        claimRequest = request;
                        if (nextError != null) {
                            observer.onError(nextError.asRuntimeException());
                            return;
                        }
                        observer.onNext(PlayerSessionResponse.newBuilder().setSession(nextSession).build());
                        observer.onCompleted();
                    }
                };
        server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .maxInboundMessageSize(MAX_SNAPSHOT + 64 * 1024).addService(service).build().start();
        client = new PlayerSessionClient("127.0.0.1:" + server.getPort(), "node-a", Duration.ofSeconds(3));
    }

    @AfterEach
    void stop() throws Exception {
        if (client != null) {
            client.close();
        }
        if (server != null) {
            server.shutdownNow();
            assertTrue(server.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void putSendsFenceFieldsAndValidatesResponse() {
        PlayerDataView view = client.putPlayerData(PLAYER, 2, 5, SNAPSHOT, CHECKSUM, REGION_WORLD, 100, 100);
        assertEquals("node-a", putRequest.getNodeId());
        assertEquals(PLAYER.toString(), putRequest.getPlayerUuid());
        assertEquals(2, putRequest.getSessionEpoch());
        assertEquals(5, putRequest.getExpectedVersion());
        assertEquals(REGION_WORLD, putRequest.getRegionWorld());
        assertEquals(100, putRequest.getRegionX());
        assertEquals(100, putRequest.getRegionZ());
        assertArrayEquals(SNAPSHOT, putRequest.getSnapshot().toByteArray());
        assertEquals(CHECKSUM, putRequest.getSnapshotChecksum());
        assertEquals(1, view.version());
        assertEquals("node-a", view.ownerNodeId());
        assertEquals(2, view.sessionEpoch());
        assertEquals(REGION_WORLD, view.regionWorld());
        assertEquals(100, view.regionX());
        assertEquals(100, view.regionZ());
        assertEquals(0, view.previousVersion());
        assertArrayEquals(SNAPSHOT, view.snapshot());
        int before = 0;
        assertThrows(IllegalArgumentException.class,
                () -> client.putPlayerData(PLAYER, 0, 0, SNAPSHOT, CHECKSUM, REGION_WORLD, 100, 100));
        assertThrows(IllegalArgumentException.class,
                () -> client.putPlayerData(PLAYER, 2, -1, SNAPSHOT, CHECKSUM, REGION_WORLD, 100, 100));
        assertThrows(IllegalArgumentException.class,
                () -> client.putPlayerData(PLAYER, 2, 0, SNAPSHOT, CHECKSUM, "bad world!", 100, 100));
        assertThrows(IllegalArgumentException.class,
                () -> client.putPlayerData(PLAYER, 2, 0, SNAPSHOT, CHECKSUM, "", 100, 100));
        assertThrows(IllegalArgumentException.class,
                () -> client.putPlayerData(PLAYER, 2, 0, SNAPSHOT, CHECKSUM, null, 0, 0));
        assertEquals("node-a", putRequest.getNodeId());
        nextRecord = record(2, 1, "node-a", "node-b", 2, CHECKSUM, SNAPSHOT.length, 0, "", REGION_WORLD, 100, 100);
        assertThrows(IllegalStateException.class,
                () -> client.putPlayerData(PLAYER, 2, 0, SNAPSHOT, CHECKSUM, REGION_WORLD, 100, 100));
        nextRecord = record(2, 2, "node-a", "node-a", 2, CHECKSUM, SNAPSHOT.length, 1, CHECKSUM, REGION_WORLD, 100, 100);
        PlayerDataView second = client.putPlayerData(PLAYER, 2, 1, SNAPSHOT, CHECKSUM, REGION_WORLD, 100, 100);
        assertEquals(2, second.version());
        assertEquals(1, second.previousVersion());
        assertEquals(CHECKSUM, second.previousChecksum());
    }

    @Test
    void getAndPreviousPropagateFencesAndValidateSnapshots() {
        PlayerDataView latest = client.getPlayerData(PLAYER, 2);
        assertEquals("node-a", getRequest.getNodeId());
        assertEquals(PLAYER.toString(), getRequest.getPlayerUuid());
        assertEquals(2, getRequest.getSessionEpoch());
        assertArrayEquals(SNAPSHOT, latest.snapshot());
        PlayerDataView previous = client.getPreviousPlayerData(PLAYER, 2);
        assertEquals(2, previousRequest.getSessionEpoch());
        assertArrayEquals(SNAPSHOT, previous.snapshot());
        nextError = Status.FAILED_PRECONDITION.withDescription("not owner");
        StatusRuntimeException fence = assertThrows(StatusRuntimeException.class,
                () -> client.getPlayerData(PLAYER, 2));
        assertEquals(Status.Code.FAILED_PRECONDITION, fence.getStatus().getCode());
        nextError = Status.ABORTED.withDescription("version conflict");
        StatusRuntimeException conflict = assertThrows(StatusRuntimeException.class,
                () -> client.getPreviousPlayerData(PLAYER, 2));
        assertEquals(Status.Code.ABORTED, conflict.getStatus().getCode());
        nextError = null;
        nextSnapshot = new byte[] {9};
        assertThrows(IllegalStateException.class, () -> client.getPlayerData(PLAYER, 2));
        assertThrows(IllegalArgumentException.class, () -> client.getPlayerData(PLAYER, 0));
        assertThrows(IllegalArgumentException.class, () -> client.getPreviousPlayerData(PLAYER, 0));
    }

    @Test
    void queryAndTakeoverValidateRecordAndResponse() {
        PlayerDataQueryView query = client.queryPlayerData(PLAYER);
        assertEquals("node-a", queryRequest.getNodeId());
        assertEquals(PLAYER.toString(), queryRequest.getPlayerUuid());
        PlayerDataRecordView metadata = query.record();
        assertEquals(1, metadata.version());
        assertEquals("node-a", metadata.ownerNodeId());
        assertEquals(2, metadata.sessionEpoch());
        assertTrue(metadata.hasRegion());
        assertEquals(REGION_WORLD, metadata.regionWorld());
        assertEquals("node-a", query.currentOwnerNodeId());
        assertEquals(2, query.currentSessionEpoch());
        assertEquals(PlayerSessionView.State.ACTIVE, query.sessionState());
        assertTrue(query.hasSession());
        queryOwner = "";
        queryEpoch = 0;
        queryState = PlayerSessionState.PLAYER_SESSION_STATE_UNSPECIFIED;
        PlayerDataQueryView missingSession = client.queryPlayerData(PLAYER);
        assertEquals("", missingSession.currentOwnerNodeId());
        assertEquals(0, missingSession.currentSessionEpoch());
        assertTrue(missingSession.sessionState() == null && !missingSession.hasSession());
        queryOwner = "node-a";
        assertThrows(IllegalStateException.class, () -> client.queryPlayerData(PLAYER));
        queryOwner = "node-a";
        queryEpoch = 2;
        queryState = PlayerSessionState.PLAYER_SESSION_STATE_ACTIVE;
        PlayerSessionView taken = client.takeover(PLAYER, 1, REGION_WORLD, 100, 100);
        assertEquals(1, takeoverRequest.getExpectedSessionEpoch());
        assertEquals(REGION_WORLD, takeoverRequest.getRegionWorld());
        assertEquals(100, takeoverRequest.getRegionX());
        assertEquals(100, takeoverRequest.getRegionZ());
        assertEquals(2, taken.sessionEpoch());
        assertEquals("node-a", taken.ownerNodeId());
        assertThrows(IllegalArgumentException.class, () -> client.takeover(PLAYER, 1, "", 0, 0));
        assertThrows(IllegalArgumentException.class, () -> client.takeover(PLAYER, 0, REGION_WORLD, 1, 1));
        nextSession = active("node-b", 2);
        assertThrows(IllegalStateException.class, () -> client.takeover(PLAYER, 1, REGION_WORLD, 100, 100));
        nextSession = active("node-a", 3);
        assertThrows(IllegalStateException.class, () -> client.takeover(PLAYER, 1, REGION_WORLD, 100, 100));
        nextError = Status.PERMISSION_DENIED.withDescription("takeover denied");
        StatusRuntimeException denied = assertThrows(StatusRuntimeException.class,
                () -> client.takeover(PLAYER, 1, REGION_WORLD, 100, 100));
        assertEquals(Status.Code.PERMISSION_DENIED, denied.getStatus().getCode());
        nextError = null;
        nextRecord = record(1, 1, "node-a", "node-a", 1, CHECKSUM, SNAPSHOT.length, 0, "", REGION_WORLD, 100, 100);
        assertThrows(IllegalStateException.class, () -> client.queryPlayerData(PLAYER));
        nextRecord = record(2, 2, "node-a", "node-a", 1, CHECKSUM, SNAPSHOT.length, 0, "", REGION_WORLD, 100, 100);
        assertThrows(IllegalStateException.class, () -> client.queryPlayerData(PLAYER));
        nextRecord = record(2, 1, "node-a", "node-a", 1, CHECKSUM, SNAPSHOT.length, 0, "", "", 1, 0);
        assertThrows(IllegalStateException.class, () -> client.queryPlayerData(PLAYER));
    }

    @Test
    void claimSendsRecordedRegionAndValidatesPristineEpochOne() {
        nextSession = active("node-a", 1);
        PlayerSessionView claimed = client.claim(PLAYER, REGION_WORLD, 100, 100);
        assertEquals("node-a", claimRequest.getNodeId());
        assertEquals(PLAYER.toString(), claimRequest.getPlayerUuid());
        assertEquals(REGION_WORLD, claimRequest.getRegionWorld());
        assertEquals(100, claimRequest.getRegionX());
        assertEquals(100, claimRequest.getRegionZ());
        assertEquals(1, claimed.sessionEpoch());
        assertEquals("node-a", claimed.ownerNodeId());
        assertEquals(PlayerSessionView.State.ACTIVE, claimed.state());
        assertThrows(IllegalArgumentException.class, () -> client.claim(PLAYER, "", 0, 0));
        assertThrows(IllegalArgumentException.class, () -> client.claim(PLAYER, "bad world!", 0, 0));
        nextSession = active("node-a", 2);
        assertThrows(IllegalStateException.class, () -> client.claim(PLAYER, REGION_WORLD, 100, 100));
        nextSession = active("node-b", 1);
        assertThrows(IllegalStateException.class, () -> client.claim(PLAYER, REGION_WORLD, 100, 100));
        nextError = Status.PERMISSION_DENIED.withDescription("claim denied");
        StatusRuntimeException denied = assertThrows(StatusRuntimeException.class,
                () -> client.claim(PLAYER, REGION_WORLD, 100, 100));
        assertEquals(Status.Code.PERMISSION_DENIED, denied.getStatus().getCode());
    }

    private void replyGet(StreamObserver<PlayerDataGetResponse> observer) {
        if (nextError != null) {
            observer.onError(nextError.asRuntimeException());
            return;
        }
        observer.onNext(PlayerDataGetResponse.newBuilder().setRecord(nextRecord)
                .setSnapshot(ByteString.copyFrom(nextSnapshot)).build());
        observer.onCompleted();
    }

    private static PlayerDataRecord record(long formatVersion, long version, String sourceNode, String ownerNode,
                                           long sessionEpoch, String checksum, long size,
                                           long previousVersion, String previousChecksum,
                                           String regionWorld, int regionX, int regionZ) {
        return PlayerDataRecord.newBuilder().setFormatVersion(formatVersion).setPlayerUuid(PLAYER.toString())
                .setVersion(version).setSourceNodeId(sourceNode).setOwnerNodeId(ownerNode)
                .setSessionEpoch(sessionEpoch).setSnapshotChecksum(checksum).setSnapshotSize(size)
                .setPreviousVersion(previousVersion).setPreviousChecksum(previousChecksum)
                .setRegionWorld(regionWorld).setRegionX(regionX).setRegionZ(regionZ).build();
    }

    private static PlayerSession active(String owner, long epoch) {
        return PlayerSession.newBuilder().setFormatVersion(1).setPlayerUuid(PLAYER.toString())
                .setSessionEpoch(epoch).setOwnerNodeId(owner)
                .setState(PlayerSessionState.PLAYER_SESSION_STATE_ACTIVE).build();
    }

    private static String digest(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception exception) {
            throw new AssertionError(exception);
        }
    }
}

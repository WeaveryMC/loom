package mc.weavery.loom.region;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import mc.weavery.loom.player.v1.PlayerSession;
import mc.weavery.loom.player.v1.PlayerSessionResponse;
import mc.weavery.loom.player.v1.PlayerSessionServiceGrpc;
import mc.weavery.loom.player.v1.PlayerSessionState;
import mc.weavery.loom.player.v1.PlayerSessionTransitionRequest;
import mc.weavery.loom.region.v1.AcquireRequest;
import mc.weavery.loom.region.v1.LeaseResponse;
import mc.weavery.loom.region.v1.Region;
import mc.weavery.loom.region.v1.RegionServiceGrpc;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class SessionFaultProxyTest {
    private Server backend;
    private SessionFaultProxy proxy;
    private ManagedChannel channel;
    private PlayerSessionServiceGrpc.PlayerSessionServiceBlockingStub stub;
    private RegionServiceGrpc.RegionServiceBlockingStub regionStub;
    private FakeBackend backendService;
    private RegionBackend regionBackend;
    private ByteArrayOutputStream eventBytes;

    @AfterEach
    void closeResources() throws Exception {
        if (proxy != null) proxy.close();
        if (channel != null) {
            channel.shutdownNow();
            assertTrue(channel.awaitTermination(5, TimeUnit.SECONDS));
        }
        if (backend != null) {
            backend.shutdownNow();
            assertTrue(backend.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"MarkTransferSent", "JoinComplete"})
    void beforePersistenceSkipsBackendAndPassesExactRetry(String rpc) throws Exception {
        start(rpc, "before-persistence");

        StatusRuntimeException failure = assertThrows(StatusRuntimeException.class,
                () -> call(rpc, request("first")));
        assertEquals(Status.Code.UNAVAILABLE, failure.getStatus().getCode());
        assertEquals(0, backendService.calls(rpc));

        PlayerSessionResponse response = call(rpc, request("retry"));
        assertEquals("retry", response.getSession().getPlayerUuid());
        assertEquals(1, backendService.calls(rpc));
        assertEquals(1, occurrences("LOOM_FAULT_PROXY_INJECTED"));
        assertTrue(events().contains("rpc=" + rpc + " mode=before-persistence"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"MarkTransferSent", "JoinComplete"})
    void afterResponseLossPersistsOnceAndPassesExactRetry(String rpc) throws Exception {
        start(rpc, "after-response-loss");

        StatusRuntimeException failure = assertThrows(StatusRuntimeException.class,
                () -> call(rpc, request("first")));
        assertEquals(Status.Code.UNAVAILABLE, failure.getStatus().getCode());
        assertEquals(1, backendService.calls(rpc));

        PlayerSessionResponse response = call(rpc, request("retry"));
        assertEquals("retry", response.getSession().getPlayerUuid());
        assertEquals(2, backendService.calls(rpc));
        assertEquals(1, occurrences("LOOM_FAULT_PROXY_INJECTED"));
        assertTrue(events().contains("rpc=" + rpc + " mode=after-response-loss"));
    }

    @Test
    void nonSelectedRpcDelegatesAndCloseIsIdempotent() throws Exception {
        start("MarkTransferSent", "before-persistence");

        PlayerSessionResponse response = stub.query(mc.weavery.loom.player.v1.PlayerSessionQueryRequest.newBuilder()
                .setNodeId("node-a").setPlayerUuid("delegated").build());
        assertEquals("delegated", response.getSession().getPlayerUuid());
        assertEquals(1, backendService.queries.get());
        LeaseResponse lease = regionStub.acquire(AcquireRequest.newBuilder()
                .setNodeId("node-a")
                .setRegion(Region.newBuilder().setWorld("minecraft:overworld").setX(100).setZ(100))
                .setLeaseDurationMs(300_000)
                .build());
        assertEquals(1, lease.getEpoch());
        assertEquals("node-a", lease.getOwner());
        assertEquals(1, regionBackend.acquires.get());
        assertEquals(0, backendService.marks.get());
        assertEquals(0, occurrences("LOOM_FAULT_PROXY_INJECTED"));
        assertTrue(events().contains("LOOM_FAULT_PROXY_READY port=" + proxy.port()));

        proxy.close();
        proxy.close();
        assertTrue(proxy.isTerminated());
        assertFalse(backendService.marks.get() != 0);
    }

    @Test
    void rejectsNonLoopbackTargetAndUnknownSelection() {
        assertThrows(IllegalArgumentException.class, () -> SessionFaultProxy.start(
                "127.0.0.2:1234", "MarkTransferSent", "before-persistence", 0, System.out));
        assertThrows(IllegalArgumentException.class, () -> SessionFaultProxy.start(
                "127.0.0.1:1234", "Unknown", "before-persistence", 0, System.out));
        assertThrows(IllegalArgumentException.class, () -> SessionFaultProxy.start(
                "127.0.0.1:1234", "MarkTransferSent", "unknown", 0, System.out));
    }

    private void start(String rpc, String mode) throws Exception {
        backendService = new FakeBackend();
        regionBackend = new RegionBackend();
        backend = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(backendService).addService(regionBackend).build().start();
        eventBytes = new ByteArrayOutputStream();
        proxy = SessionFaultProxy.start("127.0.0.1:" + backend.getPort(), rpc, mode, 0,
                new PrintStream(eventBytes, true, StandardCharsets.UTF_8));
        channel = ManagedChannelBuilder.forAddress("127.0.0.1", proxy.port()).usePlaintext().build();
        stub = PlayerSessionServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS);
        regionStub = RegionServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS);
    }

    private PlayerSessionResponse call(String rpc, PlayerSessionTransitionRequest request) {
        return rpc.equals("MarkTransferSent") ? stub.markTransferSent(request) : stub.joinComplete(request);
    }

    private int occurrences(String token) {
        String text = events();
        int count = 0;
        for (int index = 0; (index = text.indexOf(token, index)) >= 0; index += token.length()) count++;
        return count;
    }

    private String events() {
        return eventBytes.toString(StandardCharsets.UTF_8);
    }

    private static PlayerSessionTransitionRequest request(String player) {
        return PlayerSessionTransitionRequest.newBuilder()
                .setNodeId("node-a")
                .setPlayerUuid(player)
                .setTransferId("transfer-" + player)
                .setExpectedSessionEpoch(2)
                .setSnapshotChecksum("a".repeat(64))
                .build();
    }

    private static PlayerSessionResponse response(String player, String transfer) {
        return PlayerSessionResponse.newBuilder().setSession(PlayerSession.newBuilder()
                .setFormatVersion(1)
                .setPlayerUuid(player)
                .setSessionEpoch(2)
                .setOwnerNodeId("node-b")
                .setState(PlayerSessionState.PLAYER_SESSION_STATE_COMMITTED)
                .setSourceNodeId("node-a")
                .setTargetNodeId("node-b")
                .setTransferId(transfer)
                .setTransferSourceEpoch(1)
                .setSnapshotChecksum("a".repeat(64))
                .setSnapshotSize(1)
                .setTransferSent(true)
                ).build();
    }

    private static final class RegionBackend extends RegionServiceGrpc.RegionServiceImplBase {
        private final AtomicInteger acquires = new AtomicInteger();

        @Override
        public void acquire(AcquireRequest request, StreamObserver<LeaseResponse> observer) {
            acquires.incrementAndGet();
            observer.onNext(LeaseResponse.newBuilder().setEpoch(1).setOwner("node-a").setState("ACTIVE").build());
            observer.onCompleted();
        }
    }

    private static final class FakeBackend extends PlayerSessionServiceGrpc.PlayerSessionServiceImplBase {
        private final AtomicInteger marks = new AtomicInteger();
        private final AtomicInteger joins = new AtomicInteger();
        private final AtomicInteger queries = new AtomicInteger();

        @Override
        public void markTransferSent(PlayerSessionTransitionRequest request, StreamObserver<PlayerSessionResponse> observer) {
            marks.incrementAndGet();
            observer.onNext(response(request.getPlayerUuid(), request.getTransferId()));
            observer.onCompleted();
        }

        @Override
        public void joinComplete(PlayerSessionTransitionRequest request, StreamObserver<PlayerSessionResponse> observer) {
            joins.incrementAndGet();
            observer.onNext(response(request.getPlayerUuid(), request.getTransferId()));
            observer.onCompleted();
        }

        @Override
        public void query(mc.weavery.loom.player.v1.PlayerSessionQueryRequest request,
                          StreamObserver<PlayerSessionResponse> observer) {
            queries.incrementAndGet();
            observer.onNext(response(request.getPlayerUuid(), "query-transfer"));
            observer.onCompleted();
        }

        private int calls(String rpc) {
            return rpc.equals("MarkTransferSent") ? marks.get() : joins.get();
        }
    }
}

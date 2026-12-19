package mc.weavery.loom.region;

import com.google.protobuf.Timestamp;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import mc.weavery.loom.region.v1.AcquireRequest;
import mc.weavery.loom.region.v1.LeaseResponse;
import mc.weavery.loom.region.v1.Region;
import mc.weavery.loom.region.v1.RegionServiceGrpc;
import mc.weavery.loom.region.v1.ReleaseRequest;
import mc.weavery.loom.region.v1.RenewRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

final class LeaseCoordinatorTest {
    private static final String NODE = "node-a";
    private static final RegionId CENTER = new RegionId("minecraft:overworld", 12, -4);
    private static final Comparator<RegionId> REGION_ORDER = Comparator
            .comparing(RegionId::world)
            .thenComparingInt(RegionId::x)
            .thenComparingInt(RegionId::z);

    private FakeAuthority authority;
    private Server server;
    private RegionControlClient client;
    private LeaseCoordinator coordinator;
    private LeaseTable leases;

    @BeforeEach
    void start() throws IOException {
        authority = new FakeAuthority();
        server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(authority).build().start();
        client = new RegionControlClient("127.0.0.1:" + server.getPort(), NODE,
                Duration.ofSeconds(30), Duration.ofSeconds(5));
        leases = new LeaseTable(NODE, Duration.ofMillis(250));
    }

    @AfterEach
    void stop() {
        authority.unblockAcquisitions();
        if (coordinator != null) {
            coordinator.close();
        } else if (client != null) {
            client.close();
        }
        if (server != null) {
            server.shutdownNow();
        }
    }

    @Test
    void acquiresMissingFootprintInDeterministicOrder() {
        coordinator = coordinator(Duration.ofHours(1));

        coordinator.acquire(CENTER.lockFootprint()).join();

        assertTrue(leases.canTick(CENTER));
        assertEquals(9, leases.regions().size());
        assertEquals(9, authority.acquireCalls.get());
        List<String> expected = CENTER.lockFootprint().stream()
                .sorted(REGION_ORDER).map(RegionId::toString).toList();
        assertEquals(expected, List.copyOf(authority.acquireOrder));
    }

    @Test
    void coalescesConcurrentCallersForTheSameFootprint() {
        coordinator = coordinator(Duration.ofHours(1));

        CompletableFuture<Void> first = coordinator.acquire(CENTER.lockFootprint());
        CompletableFuture<Void> second = coordinator.acquire(CENTER.lockFootprint());
        CompletableFuture.allOf(first, second).join();

        assertTrue(leases.canTick(CENTER));
        assertEquals(9, authority.acquireCalls.get());
        coordinator.acquire(CENTER.lockFootprint()).join();
        assertEquals(9, authority.acquireCalls.get(), "covered Regions must not be acquired again");
    }

    @Test
    @Timeout(10)
    void tickGateRetriesAfterSynchronouslyCompletedFailure() {
        coordinator = coordinator(Duration.ofHours(1));
        Instant expired = Instant.now().minusSeconds(1);
        for (RegionId region : CENTER.lockFootprint()) {
            leases.update(region, new Lease(1, NODE, Lease.State.LEADER, expired, 1));
        }
        TickLeaseGate gate = new TickLeaseGate(coordinator, leases, Duration.ofSeconds(1), warning -> { });

        // No Region is missing from the table, so the coordinator completes synchronously while the
        // expired leases make the gate's final validation fail. This must not poison the pending map.
        assertThrows(CompletionException.class, () -> gate.awaitWritable(CENTER).join());
        assertEquals(0, authority.acquireCalls.get());

        Instant valid = Instant.now().plusSeconds(60);
        for (RegionId region : CENTER.lockFootprint()) {
            leases.update(region, new Lease(2, NODE, Lease.State.LEADER, valid, 2));
        }
        gate.awaitWritable(CENTER).join();
        RegionId revoked = CENTER.lockFootprint().iterator().next();
        leases.revoke(revoked, 2);

        gate.awaitWritable(CENTER).join();

        assertTrue(leases.canTick(CENTER));
        assertEquals(1, authority.acquireCalls.get(), "the retry must acquire the newly missing Region");
    }

    @Test
    @Timeout(10)
    void failedAcquisitionLeavesNoPartialFootprintAndRenewsNothing() throws Exception {
        coordinator = coordinator(Duration.ofMillis(50));
        authority.leaseSeconds = 1;
        RegionId failing = new RegionId(CENTER.world(), CENTER.x() + 1, CENTER.z() + 1);
        authority.failAcquires.add(failing.toString());

        assertThrows(CompletionException.class, () -> coordinator.acquire(CENTER.lockFootprint()).join());

        assertEquals(9, authority.acquireCalls.get());
        assertTrue(leases.regions().isEmpty(), "successful Regions from a failed footprint must not remain");

        Thread.sleep(250);
        assertEquals(0, authority.renewCalls.get(), "partial acquisitions must never be renewed");
        assertTrue(leases.regions().isEmpty());

        authority.failAcquires.clear();
        coordinator.acquire(CENTER.lockFootprint()).join();
        assertTrue(leases.canTick(CENTER));
        assertEquals(18, authority.acquireCalls.get());
    }

    @Test
    void keepsPreexistingValidLeasesWhenAnotherRegionFails() {
        coordinator = coordinator(Duration.ofHours(1));
        Instant expiry = Instant.now().plusSeconds(60);
        RegionId heldA = new RegionId(CENTER.world(), CENTER.x() - 1, CENTER.z() - 1);
        RegionId heldB = new RegionId(CENTER.world(), CENTER.x(), CENTER.z());
        Lease heldLeaseA = new Lease(20, NODE, Lease.State.LEADER, expiry, 20);
        Lease heldLeaseB = new Lease(21, NODE, Lease.State.LEADER, expiry, 21);
        leases.update(heldA, heldLeaseA);
        leases.update(heldB, heldLeaseB);
        RegionId failing = new RegionId(CENTER.world(), CENTER.x() + 1, CENTER.z() + 1);
        authority.failAcquires.add(failing.toString());

        assertThrows(CompletionException.class, () -> coordinator.acquire(CENTER.lockFootprint()).join());

        assertEquals(2, leases.regions().size());
        assertEquals(heldLeaseA, leases.snapshot().get(heldA));
        assertEquals(heldLeaseB, leases.snapshot().get(heldB));
        assertEquals(7, authority.acquireCalls.get());
        assertFalse(authority.acquireOrder.contains(heldA.toString()));
        assertFalse(authority.acquireOrder.contains(heldB.toString()));

        authority.failAcquires.clear();
        coordinator.acquire(CENTER.lockFootprint()).join();

        assertTrue(leases.canTick(CENTER));
        assertEquals(9, leases.regions().size());
        assertEquals(heldLeaseA, leases.snapshot().get(heldA));
        assertEquals(heldLeaseB, leases.snapshot().get(heldB));
        assertEquals(14, authority.acquireCalls.get());
    }

    @Test
    @Timeout(10)
    void customRenewalMarginRenewsBeforeExpiry() throws Exception {
        coordinator = new LeaseCoordinator(client, leases, Duration.ofMillis(20), Duration.ofMinutes(1));
        RegionId region = CENTER;
        leases.update(region, new Lease(1, NODE, Lease.State.LEADER,
                Instant.now().plusSeconds(30), 1));

        await(Duration.ofSeconds(2), () -> authority.renewCalls.get() > 0);

        assertTrue(authority.renewCalls.get() > 0);
        assertTrue(leases.regions().contains(region));
        assertTrue(leases.get(region).expiresAt().isAfter(Instant.now().plusSeconds(10)));
    }

    @Test
    @Timeout(10)
    void renewalFailureRevokesAffectedLeaseAndBlocksWrites() {
        coordinator = coordinator(Duration.ofMillis(50));
        authority.leaseSeconds = 1;
        coordinator.acquire(CENTER.lockFootprint()).join();
        assertTrue(leases.canTick(CENTER));

        RegionId failing = new RegionId(CENTER.world(), CENTER.x() + 1, CENTER.z() + 1);
        authority.failRenewals.add(failing.toString());

        await(Duration.ofSeconds(5), () -> !leases.regions().contains(failing));

        assertFalse(leases.canTick(CENTER));
        assertEquals(8, leases.regions().size());
        TickLeaseGate gate = new TickLeaseGate(coordinator, leases, Duration.ofSeconds(1), warning -> { });
        assertThrows(IllegalStateException.class, () -> gate.requireWritable(CENTER.lockFootprint()));
    }

    @Test
    @Timeout(10)
    void shutdownCancelsInFlightAcquisitionAndRejectsNewWork() throws Exception {
        coordinator = coordinator(Duration.ofHours(1));
        authority.blockAcquisitions();
        CompletableFuture<Void> pending = coordinator.acquire(CENTER.lockFootprint());
        assertTrue(authority.firstAcquire.await(5, TimeUnit.SECONDS));

        try {
            coordinator.close();
        } finally {
            authority.unblockAcquisitions();
        }

        assertTrue(pending.isDone());
        assertTrue(pending.isCompletedExceptionally());
        assertTrue(leases.regions().isEmpty());

        CompletableFuture<Void> rejected = coordinator.acquire(CENTER.lockFootprint());
        assertTrue(rejected.isCompletedExceptionally());
        assertThrows(CompletionException.class, rejected::join);
    }

    @Test
    void releaseFencesLocallyByEpochAndPreservesNewerOwnership() {
        coordinator = coordinator(Duration.ofHours(1));
        RegionId region = new RegionId(CENTER.world(), 3, 3);
        coordinator.acquire(Set.of(region)).join();
        Lease current = leases.snapshot().get(region);

        coordinator.release(region).join();

        assertEquals(current.epoch(), authority.lastReleaseEpoch.get());
        assertEquals(region.toString(), authority.lastReleaseRegion);
        assertFalse(leases.regions().contains(region));

        Lease newer = new Lease(current.epoch() + 1, NODE, Lease.State.LEADER,
                Instant.now().plusSeconds(60), current.sequence() + 1);
        leases.update(region, newer);
        coordinator.invalidate(region, current.epoch());
        assertEquals(newer, leases.snapshot().get(region));

        coordinator.invalidate(region);
        assertFalse(leases.regions().contains(region));
    }

    @Test
    void releaseFailureStillFencesLocally() {
        coordinator = coordinator(Duration.ofHours(1));
        RegionId region = new RegionId(CENTER.world(), 4, 4);
        coordinator.acquire(Set.of(region)).join();
        authority.failReleases.add(region.toString());

        CompletableFuture<Void> release = coordinator.release(region);

        assertThrows(CompletionException.class, release::join);
        assertFalse(leases.regions().contains(region));
    }

    @Test
    void refreshNeverRecreatesARevokedLease() {
        Instant now = Instant.now();
        RegionId region = new RegionId("world", 0, 0);
        Lease current = new Lease(5, NODE, Lease.State.LEADER, now.plusSeconds(60), 5);
        Lease renewed = new Lease(5, NODE, Lease.State.LEADER, now.plusSeconds(120), 6);
        leases.update(region, current);
        leases.revoke(region, 5);

        assertFalse(leases.refresh(region, 5, renewed));
        assertFalse(leases.regions().contains(region));
    }

    private LeaseCoordinator coordinator(Duration renewalInterval) {
        return new LeaseCoordinator(client, leases, renewalInterval);
    }

    private static void await(Duration timeout, BooleanSupplier condition) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) {
                fail("condition was not met within " + timeout);
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                fail("interrupted while waiting for condition");
            }
        }
    }

    private static final class FakeAuthority extends RegionServiceGrpc.RegionServiceImplBase {
        private final AtomicInteger acquireCalls = new AtomicInteger();
        private final AtomicInteger renewCalls = new AtomicInteger();
        private final List<String> acquireOrder = new CopyOnWriteArrayList<>();
        private final Set<String> failAcquires = ConcurrentHashMap.newKeySet();
        private final Set<String> failRenewals = ConcurrentHashMap.newKeySet();
        private final Set<String> failReleases = ConcurrentHashMap.newKeySet();
        private final Map<String, Long> epochs = new ConcurrentHashMap<>();
        private final AtomicLong nextEpoch = new AtomicLong(1);
        private final AtomicLong lastReleaseEpoch = new AtomicLong(-1);
        private final CountDownLatch firstAcquire = new CountDownLatch(1);
        private volatile String lastReleaseRegion;
        private volatile long leaseSeconds = 60;
        private volatile CountDownLatch acquireBlock = new CountDownLatch(0);

        void blockAcquisitions() {
            acquireBlock = new CountDownLatch(1);
        }

        void unblockAcquisitions() {
            acquireBlock.countDown();
        }

        @Override
        public void acquire(AcquireRequest request, StreamObserver<LeaseResponse> observer) {
            String region = regionKey(request.getRegion());
            acquireCalls.incrementAndGet();
            acquireOrder.add(region);
            firstAcquire.countDown();
            CountDownLatch block = acquireBlock;
            if (block.getCount() > 0) {
                try {
                    if (!block.await(10, TimeUnit.SECONDS)) {
                        observer.onError(Status.DEADLINE_EXCEEDED.withDescription("test barrier timed out").asRuntimeException());
                        return;
                    }
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                    observer.onError(Status.CANCELLED.withCause(exception).asRuntimeException());
                    return;
                }
            }
            if (failAcquires.contains(region)) {
                observer.onError(Status.FAILED_PRECONDITION.withDescription("injected acquire failure").asRuntimeException());
                return;
            }
            long epoch = epochs.computeIfAbsent(region, ignored -> nextEpoch.getAndIncrement());
            observer.onNext(lease(epoch, request.getNodeId(), "leader"));
            observer.onCompleted();
        }

        @Override
        public void renew(RenewRequest request, StreamObserver<LeaseResponse> observer) {
            renewCalls.incrementAndGet();
            String region = regionKey(request.getRegion());
            if (failRenewals.contains(region)) {
                observer.onError(Status.UNAVAILABLE.withDescription("injected renewal failure").asRuntimeException());
                return;
            }
            observer.onNext(lease(request.getEpoch(), request.getNodeId(), "leader"));
            observer.onCompleted();
        }

        @Override
        public void release(ReleaseRequest request, StreamObserver<LeaseResponse> observer) {
            String region = regionKey(request.getRegion());
            lastReleaseEpoch.set(request.getEpoch());
            lastReleaseRegion = region;
            if (failReleases.contains(region)) {
                observer.onError(Status.UNAVAILABLE.withDescription("injected release failure").asRuntimeException());
                return;
            }
            // A shared authority keeps the old expiry in force; the client must
            // not infer immediate availability from a successful release.
            observer.onNext(lease(request.getEpoch(), request.getNodeId(), "follower"));
            observer.onCompleted();
        }

        private LeaseResponse lease(long epoch, String owner, String state) {
            Instant expiresAt = Instant.now().plusSeconds(leaseSeconds);
            Timestamp timestamp = Timestamp.newBuilder()
                    .setSeconds(expiresAt.getEpochSecond()).setNanos(expiresAt.getNano()).build();
            return LeaseResponse.newBuilder()
                    .setEpoch(epoch).setOwner(owner).setState(state)
                    .setLeaseExpiresAt(timestamp).setSequence(epoch).build();
        }

        private static String regionKey(Region region) {
            return new RegionId(region.getWorld(), region.getX(), region.getZ()).toString();
        }
    }
}

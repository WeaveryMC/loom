package mc.weavery.loom.region;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * Delays a tick before ShreddedPaper locks are taken. The exact locked set must
 * still be checked by requireWritable() inside the lock, before any mutation.
 */
public final class TickLeaseGate {
    private final LeaseCoordinator coordinator;
    private final LeaseTable leases;
    private final Duration acquisitionTimeout;
    private final ConcurrentHashMap<RegionId, CompletableFuture<Void>> waiting = new ConcurrentHashMap<>();
    private final Consumer<String> warningSink;

    public TickLeaseGate(LeaseCoordinator coordinator, LeaseTable leases, Duration acquisitionTimeout, Consumer<String> warningSink) {
        if (acquisitionTimeout.isNegative() || acquisitionTimeout.isZero()) {
            throw new IllegalArgumentException("acquisition timeout must be positive");
        }
        this.coordinator = coordinator;
        this.leases = leases;
        this.acquisitionTimeout = acquisitionTimeout;
        this.warningSink = warningSink;
    }

    public CompletableFuture<Void> awaitWritable(RegionId center) {
        if (leases.canTick(center)) {
            return CompletableFuture.completedFuture(null);
        }
        return waiting.computeIfAbsent(center, this::startAcquire);
    }

    private CompletableFuture<Void> startAcquire(RegionId center) {
        Set<RegionId> footprint = center.lockFootprint();
        CompletableFuture<Void> acquisition = coordinator.acquire(footprint)
                .orTimeout(acquisitionTimeout.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
        return acquisition.whenComplete((ignored, error) -> {
            waiting.remove(center);
            if (error != null) {
                warningSink.accept("Unable to acquire complete tick lease footprint for " + center + ": " + error);
                return;
            }
            if (!leases.canTick(footprint)) {
                throw new CompletionException(new IllegalStateException("authority did not grant the complete tick footprint for " + center));
            }
        });
    }

    public void requireWritable(Set<RegionId> lockedRegions) {
        if (!leases.canTick(lockedRegions)) {
            throw new IllegalStateException("Loom ownership or lease was lost before the Region tick");
        }
    }
}

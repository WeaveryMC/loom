package mc.weavery.loom.region;

import java.time.Duration;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Supplier;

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
        return sharePending(waiting, center, () -> startAcquire(center));
    }

    private CompletableFuture<Void> startAcquire(RegionId center) {
        Set<RegionId> footprint = center.lockFootprint();
        CompletableFuture<Void> acquisition = coordinator.acquire(footprint)
                .orTimeout(acquisitionTimeout.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
        return acquisition.whenComplete((ignored, error) -> {
            if (error != null) {
                warningSink.accept("Unable to acquire complete tick lease footprint for " + center + ": " + error);
                return;
            }
            if (!leases.canTick(footprint)) {
                throw new CompletionException(new IllegalStateException("authority did not grant the complete tick footprint for " + center));
            }
        });
    }

    /**
     * Installs the placeholder before acquisition starts. Even a synchronously completed footprint
     * removes its own pending entry instead of leaving a stale success behind for a later retry.
     */
    private static <K, T> CompletableFuture<T> sharePending(
            ConcurrentHashMap<K, CompletableFuture<T>> pending, K key,
            Supplier<CompletableFuture<T>> start) {
        CompletableFuture<T> future = new CompletableFuture<>();
        CompletableFuture<T> existing = pending.putIfAbsent(key, future);
        if (existing != null) {
            return existing;
        }
        final CompletableFuture<T> launched;
        try {
            launched = Objects.requireNonNull(start.get());
        } catch (RuntimeException | Error error) {
            pending.remove(key, future);
            future.completeExceptionally(error);
            return future;
        }
        launched.whenComplete((value, error) -> {
            pending.remove(key, future);
            if (error != null) {
                future.completeExceptionally(error);
            } else {
                future.complete(value);
            }
        });
        return future;
    }

    public void requireWritable(Set<RegionId> lockedRegions) {
        if (!leases.canTick(lockedRegions)) {
            throw new IllegalStateException("Loom ownership or lease was lost before the Region tick");
        }
    }
}

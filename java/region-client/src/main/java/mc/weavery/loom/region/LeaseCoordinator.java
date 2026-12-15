package mc.weavery.loom.region;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Keeps the local lease table current without performing network I/O on ticks.
 *
 * <p>A footprint acquisition is transactional. Every Region that is missing from
 * {@link LeaseTable} is acquired in deterministic order, and the completed grants
 * are published only after every Region in the request succeeded. A partial
 * failure therefore leaves no partially usable footprint in the table and never
 * makes partially acquired leases eligible for background renewal. Concurrent
 * callers for the same footprint share one acquisition, and Regions already in
 * the table are not acquired again.</p>
 */
public final class LeaseCoordinator implements AutoCloseable {
    private static final Comparator<RegionId> REGION_ORDER = Comparator
            .comparing(RegionId::world)
            .thenComparingInt(RegionId::x)
            .thenComparingInt(RegionId::z);
    private static final Duration RENEWAL_MARGIN = Duration.ofSeconds(2);
    private static final long SHUTDOWN_WAIT_SECONDS = 10;

    private final RegionControlClient client;
    private final LeaseTable leases;
    private final Duration renewalMargin;
    private final ExecutorService ioExecutor;
    private final ScheduledExecutorService renewalExecutor;
    private final ConcurrentHashMap<RegionId, CompletableFuture<Lease>> pendingAcquisitions = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Set<RegionId>, CompletableFuture<Void>> pendingFootprints = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<RegionId, CompletableFuture<Void>> pendingRenewals = new ConcurrentHashMap<>();
    private final Object lifecycle = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();

    public LeaseCoordinator(RegionControlClient client, LeaseTable leases, Duration renewalInterval) {
        this(client, leases, renewalInterval, RENEWAL_MARGIN);
    }

    /** Uses an explicit early-renewal window for slow links while retaining the legacy default. */
    public LeaseCoordinator(RegionControlClient client, LeaseTable leases, Duration renewalInterval,
                            Duration renewalMargin) {
        if (renewalInterval.isNegative() || renewalInterval.isZero()) {
            throw new IllegalArgumentException("renewal interval must be positive");
        }
        if (Objects.requireNonNull(renewalMargin).isNegative()) {
            throw new IllegalArgumentException("renewal margin must not be negative");
        }
        this.client = Objects.requireNonNull(client);
        this.leases = Objects.requireNonNull(leases);
        this.renewalMargin = renewalMargin;
        this.ioExecutor = Executors.newCachedThreadPool(runnable -> daemon(runnable, "loom-region-io"));
        this.renewalExecutor = Executors.newSingleThreadScheduledExecutor(runnable -> daemon(runnable, "loom-region-renewal"));
        renewalExecutor.scheduleWithFixedDelay(this::renewDueLeases,
                renewalInterval.toMillis(), renewalInterval.toMillis(), TimeUnit.MILLISECONDS);
    }

    /**
     * Acquires every requested Region that is absent from the lease table. Grants
     * are published together only after the complete request succeeds, so a
     * failure cannot leave a partial footprint behind. The returned future may be
     * cancelled without cancelling an acquisition shared with another caller.
     */
    public CompletableFuture<Void> acquire(Set<RegionId> regions) {
        Objects.requireNonNull(regions, "regions");
        if (closed.get()) {
            return CompletableFuture.failedFuture(new IllegalStateException("lease coordinator is closed"));
        }
        Set<RegionId> requested = Set.copyOf(regions);
        if (requested.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        return sharePending(pendingFootprints, requested, () -> startFootprintAcquire(requested)).copy();
    }

    private CompletableFuture<Void> startFootprintAcquire(Set<RegionId> requested) {
        List<RegionId> missing = missingRegions(requested);
        if (missing.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        List<Grant> grants = new ArrayList<>(missing.size());
        CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);
        for (RegionId region : missing) {
            // Strictly sequential RPCs keep the authority-facing acquisition
            // order identical to the deterministic order above.
            chain = chain.thenCompose(ignored -> acquireOne(region)
                    .thenAccept(lease -> grants.add(new Grant(region, lease))));
        }
        return chain.thenRun(() -> publish(grants));
    }

    private List<RegionId> missingRegions(Set<RegionId> requested) {
        Set<RegionId> held = leases.regions();
        return requested.stream()
                .filter(region -> !held.contains(region))
                .sorted(REGION_ORDER)
                .toList();
    }

    private CompletableFuture<Lease> acquireOne(RegionId region) {
        Lease current = leases.get(region);
        if (current != null) {
            // Another overlapping acquisition may have published this Region while
            // this request was waiting for an earlier Region in its ordered chain.
            return CompletableFuture.completedFuture(current);
        }
        return sharePending(pendingAcquisitions, region, () -> startAcquire(region));
    }

    private CompletableFuture<Lease> startAcquire(RegionId region) {
        CompletableFuture<Lease> launched;
        try {
            launched = CompletableFuture.supplyAsync(() -> {
                if (closed.get()) {
                    throw new IllegalStateException("lease coordinator is closed");
                }
                return client.acquire(region);
            }, ioExecutor);
        } catch (RejectedExecutionException exception) {
            return CompletableFuture.failedFuture(exception);
        }
        return launched;
    }

    private void publish(List<Grant> grants) {
        synchronized (lifecycle) {
            if (closed.get()) {
                throw new IllegalStateException("lease coordinator is closed");
            }
            // All grants are committed only after the complete ordered request
            // succeeded. A failed request never reaches this method, so no rollback
            // window and no partially renewable footprint exists. Holding the
            // lifecycle lock keeps shutdown from observing or causing a partial
            // publication.
            for (Grant grant : grants) {
                leases.update(grant.region(), grant.lease());
            }
        }
    }

    private void renewDueLeases() {
        if (closed.get()) {
            return;
        }
        Instant now = Instant.now();
        for (var entry : leases.snapshot().entrySet()) {
            Lease lease = entry.getValue();
            if (lease.expiresAt().isAfter(now.plus(this.renewalMargin))) {
                continue;
            }
            // Keep a still-valid lease while renewing in the background. Its
            // existing expiry remains authoritative; a slow sidecar must not
            // create a self-inflicted gap before the lease actually expires.
            RegionId region = entry.getKey();
            long epoch = lease.epoch();
            sharePending(pendingRenewals, region, () -> startRenewal(region, epoch));
        }
    }

    private CompletableFuture<Void> startRenewal(RegionId region, long epoch) {
        CompletableFuture<Void> launched;
        try {
            launched = CompletableFuture.runAsync(() -> {
                try {
                    Lease renewed = client.renew(region, epoch);
                    if (renewed.epoch() != epoch) {
                        throw new IllegalStateException("authority changed the epoch during renewal");
                    }
                    // A release or a newer ownership response may have replaced this
                    // entry while the RPC was in flight. Never resurrect a lease that
                    // is no longer current.
                    leases.refresh(region, epoch, renewed);
                } catch (RuntimeException exception) {
                    leases.revoke(region, epoch);
                    throw new CompletionException(exception);
                }
            }, ioExecutor);
        } catch (RejectedExecutionException exception) {
            launched = CompletableFuture.failedFuture(exception);
        }
        return launched;
    }

    /** Called by the tick path when the complete lock footprint is unavailable. */
    public void invalidate(RegionId region) {
        Objects.requireNonNull(region, "region");
        Lease current = leases.get(region);
        if (current != null) {
            leases.revoke(region, current.epoch());
        }
    }

    /** Revokes only the named epoch, preserving an already activated newer ownership. */
    public void invalidate(RegionId region, long epoch) {
        Objects.requireNonNull(region, "region");
        if (epoch <= 0) {
            throw new IllegalArgumentException("epoch must be positive");
        }
        leases.revoke(region, epoch);
    }

    /**
     * Stops local writes for the current lease and asks the authority to release
     * it. Local invalidation happens before the RPC and does not depend on its
     * outcome. A shared authority keeps the old expiry as a drain window, so a
     * successful release does not make the Region immediately acquirable
     * elsewhere; the returned future reports only the authority notification.
     */
    public CompletableFuture<Void> release(RegionId region) {
        Objects.requireNonNull(region, "region");
        Lease current = leases.get(region);
        if (current == null) {
            return CompletableFuture.completedFuture(null);
        }
        return release(region, current.epoch());
    }

    /** Epoch-aware variant for a drain path that already captured the lease. */
    public CompletableFuture<Void> release(RegionId region, long epoch) {
        Objects.requireNonNull(region, "region");
        if (epoch <= 0) {
            throw new IllegalArgumentException("epoch must be positive");
        }
        leases.revoke(region, epoch);
        if (closed.get()) {
            return CompletableFuture.failedFuture(new IllegalStateException("lease coordinator is closed"));
        }
        try {
            return CompletableFuture.runAsync(() -> {
                try {
                    client.release(region, epoch);
                } catch (RuntimeException exception) {
                    throw new CompletionException(exception);
                }
            }, ioExecutor);
        } catch (RejectedExecutionException exception) {
            return CompletableFuture.failedFuture(exception);
        }
    }

    @Override
    public void close() {
        synchronized (lifecycle) {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
        }
        renewalExecutor.shutdownNow();
        pendingAcquisitions.values().forEach(future -> future.cancel(true));
        pendingRenewals.values().forEach(future -> future.cancel(true));
        pendingFootprints.values().forEach(future -> future.cancel(true));
        ioExecutor.shutdownNow();
        try {
            client.close();
        } finally {
            try {
                if (!ioExecutor.awaitTermination(SHUTDOWN_WAIT_SECONDS, TimeUnit.SECONDS)) {
                    ioExecutor.shutdownNow();
                }
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                ioExecutor.shutdownNow();
            }
        }
    }

    /**
     * Shares one in-flight operation without exposing its completion before the pending entry is
     * removed. The placeholder is installed before work starts, so even an immediately completing
     * client cannot leave a stale entry behind for the next acquisition or renewal.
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

    private static Thread daemon(Runnable runnable, String name) {
        Thread thread = new Thread(runnable, name);
        thread.setDaemon(true);
        return thread;
    }

    private record Grant(RegionId region, Lease lease) {
    }
}

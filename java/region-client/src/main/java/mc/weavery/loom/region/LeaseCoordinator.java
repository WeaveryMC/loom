package mc.weavery.loom.region;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Keeps a local lease table current without performing network I/O on ticks. */
public final class LeaseCoordinator implements AutoCloseable {
    private final RegionControlClient client;
    private final LeaseTable leases;
    private final ExecutorService ioExecutor;
    private final ScheduledExecutorService renewalExecutor;
    private final ConcurrentHashMap<RegionId, CompletableFuture<Void>> pending = new ConcurrentHashMap<>();
    private final AtomicBoolean closed = new AtomicBoolean();

    public LeaseCoordinator(RegionControlClient client, LeaseTable leases, Duration renewalInterval) {
        if (renewalInterval.isNegative() || renewalInterval.isZero()) {
            throw new IllegalArgumentException("renewal interval must be positive");
        }
        this.client = client;
        this.leases = leases;
        this.ioExecutor = Executors.newCachedThreadPool(runnable -> daemon(runnable, "loom-region-io"));
        this.renewalExecutor = Executors.newSingleThreadScheduledExecutor(runnable -> daemon(runnable, "loom-region-renewal"));
        renewalExecutor.scheduleWithFixedDelay(this::renewDueLeases,
                renewalInterval.toMillis(), renewalInterval.toMillis(), TimeUnit.MILLISECONDS);
    }

    /** Coalesces concurrent callers; no retry loop spins on a tick thread. */
    public CompletableFuture<Void> acquire(Set<RegionId> regions) {
        if (closed.get()) {
            return CompletableFuture.failedFuture(new IllegalStateException("lease coordinator is closed"));
        }
        List<CompletableFuture<Void>> futures = new ArrayList<>(regions.size());
        for (RegionId region : regions) {
            futures.add(pending.computeIfAbsent(region, this::startAcquire));
        }
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new));
    }

    private CompletableFuture<Void> startAcquire(RegionId region) {
        return CompletableFuture.runAsync(() -> {
            try {
                if (closed.get()) {
                    throw new IllegalStateException("lease coordinator is closed");
                }
                Lease lease = client.acquire(region);
                if (!closed.get()) {
                    leases.update(region, lease);
                }
            } finally {
                pending.remove(region);
            }
        }, ioExecutor);
    }

    private void renewDueLeases() {
        if (closed.get()) {
            return;
        }
        Instant now = Instant.now();
        for (var entry : leases.snapshot().entrySet()) {
            if (entry.getValue().expiresAt().isAfter(now.plus(Duration.ofSeconds(2)))) {
                continue;
            }
            // Keep a still-valid lease while renewing in the background. Its
            // existing expiry remains authoritative; a slow sidecar must not
            // create a self-inflicted gap before the lease actually expires.
            RegionId region = entry.getKey();
            long epoch = entry.getValue().epoch();
            pending.computeIfAbsent(region, ignored -> CompletableFuture.runAsync(() -> {
                try {
                    Lease renewed = client.renew(region, epoch);
                    if (!closed.get()) {
                        leases.update(region, renewed);
                    }
                } catch (RuntimeException exception) {
                    leases.revoke(region, epoch);
                    throw new CompletionException(exception);
                } finally {
                    pending.remove(region);
                }
            }, ioExecutor).whenComplete((result, error) -> {
                if (error != null) {
                    leases.revoke(region, epoch);
                }
            }));
        }
    }

    /** Called by the tick path when the complete lock footprint is unavailable. */
    public void invalidate(RegionId region) {
        leases.revoke(region);
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        renewalExecutor.shutdownNow();
        ioExecutor.shutdown();
        pending.values().forEach(future -> future.cancel(true));
        try {
            if (!ioExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
                ioExecutor.shutdownNow();
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            ioExecutor.shutdownNow();
        } finally {
            client.close();
        }
    }

    private static Thread daemon(Runnable runnable, String name) {
        Thread thread = new Thread(runnable, name);
        thread.setDaemon(true);
        return thread;
    }
}

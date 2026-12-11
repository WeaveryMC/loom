package mc.weavery.loom.region;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/** Thread-safe local ownership view. This is a guard, not a storage fence. */
public final class LeaseTable {
    private final String nodeId;
    private final Clock clock;
    private final Duration safetyMargin;
    private final ConcurrentHashMap<RegionId, Lease> leases = new ConcurrentHashMap<>();

    public LeaseTable(String nodeId, Duration safetyMargin) {
        this(nodeId, safetyMargin, Clock.systemUTC());
    }

    LeaseTable(String nodeId, Duration safetyMargin, Clock clock) {
        if (nodeId == null || nodeId.isBlank() || safetyMargin.isNegative()) {
            throw new IllegalArgumentException("node ID and a non-negative safety margin are required");
        }
        this.nodeId = nodeId;
        this.safetyMargin = safetyMargin;
        this.clock = Objects.requireNonNull(clock);
    }

    /** Only an equal or newer response from the authority may replace a lease. */
    public void update(RegionId id, Lease lease) {
        leases.compute(id, (ignored, current) -> {
            if (current != null && current.epoch() > lease.epoch()) {
                return current;
            }
            return lease;
        });
    }

    public void revoke(RegionId id) {
        leases.remove(id);
    }

    /**
     * Applies a renewal only while the expected epoch is still current. A
     * delayed renewal response must never resurrect a lease that was released,
     * invalidated, or replaced by a newer epoch while the RPC was in flight.
     *
     * @return true when the renewal was applied
     */
    public boolean refresh(RegionId id, long epoch, Lease lease) {
        AtomicBoolean applied = new AtomicBoolean();
        leases.computeIfPresent(id, (ignored, current) -> {
            if (current.epoch() != epoch || lease.epoch() != epoch) {
                return current;
            }
            applied.set(true);
            return lease;
        });
        return applied.get();
    }

    /** Revoke a stale response without removing an already activated newer epoch. */
    public void revoke(RegionId id, long epoch) {
        leases.computeIfPresent(id, (ignored, current) -> current.epoch() <= epoch ? null : current);
    }

    public boolean canTick(RegionId center) {
        return canTick(center.lockFootprint());
    }

    /** Check the exact locked set again after acquiring ShreddedPaper's locks. */
    public boolean canTick(Set<RegionId> lockedRegions) {
        if (lockedRegions.isEmpty()) {
            return false;
        }
        Instant deadline = clock.instant().plus(safetyMargin);
        for (RegionId id : lockedRegions) {
            Lease lease = leases.get(id);
            if (lease == null || lease.epoch() <= 0 || !nodeId.equals(lease.owner())
                    || lease.state() != Lease.State.LEADER || !lease.expiresAt().isAfter(deadline)) {
                return false;
            }
        }
        return true;
    }

    /** Returns the current local lease for {@code id}, or {@code null} when none is present. */
    public Lease get(RegionId id) {
        return leases.get(Objects.requireNonNull(id, "region id"));
    }

    /** Test and observation hook; ownership is still decided by the authority. */
    public Map<RegionId, Lease> snapshot() {
        return Map.copyOf(leases);
    }

    public Set<RegionId> regions() {
        return Set.copyOf(leases.keySet());
    }
}

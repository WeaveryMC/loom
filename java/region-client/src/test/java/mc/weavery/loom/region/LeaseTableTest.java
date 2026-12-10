package mc.weavery.loom.region;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class LeaseTableTest {
    private final Instant now = Instant.parse("2026-12-07T08:00:00Z");
    private final RegionId center = new RegionId("world", 0, 0);
    private final Lease lease = new Lease(7, "node-a", Lease.State.LEADER, now.plusSeconds(30), 10);

    @Test
    void requiresEveryRegionInTheTickFootprint() {
        LeaseTable table = new LeaseTable("node-a", Duration.ofMillis(250), fixedClock());
        assertFalse(table.canTick(center));
        for (RegionId id : center.lockFootprint()) {
            table.update(id, lease);
        }
        assertEquals(9, center.lockFootprint().size());
        assertTrue(table.canTick(center));
        table.update(new RegionId("world", 1, -1), new Lease(7, "node-b", Lease.State.LEADER, now.plusSeconds(30), 10));
        assertFalse(table.canTick(center));
    }

    @Test
    void rejectsExpiryStandbyAndStaleUpdates() {
        LeaseTable table = new LeaseTable("node-a", Duration.ofSeconds(1), fixedClock());
        table.update(center, lease);
        table.update(center, new Lease(6, "node-a", Lease.State.LEADER, now.plusSeconds(10), 9));
        assertEquals(7, table.snapshot().get(center).epoch());
        assertEquals(7, table.get(center).epoch());
        assertNull(table.get(new RegionId("world", 99, 99)));
        table.update(center, new Lease(7, "node-a", Lease.State.STANDBY, now.plusSeconds(30), 10));
        assertFalse(table.canTick(center));
        table.update(center, new Lease(7, "node-a", Lease.State.LEADER, now.plusMillis(900), 10));
        assertFalse(table.canTick(center));
        table.revoke(center);
        assertTrue(table.snapshot().isEmpty());
    }

    @Test
    void staleRevocationCannotDeleteActivatedEpoch() {
        LeaseTable table = new LeaseTable("node-a", Duration.ZERO, fixedClock());
        table.update(center, new Lease(8, "node-a", Lease.State.LEADER, now.plusSeconds(30), 20));
        table.revoke(center, 7);
        assertEquals(8, table.snapshot().get(center).epoch());
        assertTrue(table.canTick(Set.of(center)));
        assertFalse(table.canTick(Set.of()));
    }

    @Test
    void footprintCannotOverflowCoordinates() {
        assertThrows(ArithmeticException.class, () -> new RegionId("world", Integer.MAX_VALUE, 0).lockFootprint());
        assertThrows(IllegalArgumentException.class, () -> new RegionId("../world", 0, 0));
        assertThrows(IllegalArgumentException.class, () -> new RegionId("minecraft:../world", 0, 0));
        assertEquals("minecraft:overworld", new RegionId("minecraft:overworld", 0, 0).world());
    }

    @Test
    void footprintsAreDistinctAndStable() {
        Set<String> ids = center.lockFootprint().stream().map(RegionId::toString).collect(Collectors.toSet());
        assertEquals(Set.of("world:-1:-1", "world:-1:0", "world:-1:1", "world:0:-1", "world:0:0",
                "world:0:1", "world:1:-1", "world:1:0", "world:1:1"), ids);
    }

    private Clock fixedClock() {
        return Clock.fixed(now, ZoneOffset.UTC);
    }
}

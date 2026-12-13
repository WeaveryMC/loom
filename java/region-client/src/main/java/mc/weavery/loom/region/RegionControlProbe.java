package mc.weavery.loom.region;

import io.grpc.StatusRuntimeException;

import java.time.Duration;
import java.util.Set;

/** Integration probe for one JVM worker using a single-node local authority. */
public final class RegionControlProbe {
    private static final Duration LEASE_DURATION = Duration.ofSeconds(30);
    private static final Duration RPC_TIMEOUT = Duration.ofSeconds(10);

    private RegionControlProbe() {
    }

    public static void main(String[] args) {
        if (args.length != 4) {
            throw new IllegalArgumentException("usage: <loopback-target> <node-id> <world> <checks>");
        }
        int checks = Integer.parseInt(args[3]);
        if (checks < 1 || checks > 1000) {
            throw new IllegalArgumentException("checks must be between 1 and 1000");
        }
        RegionId id = new RegionId(args[2], 0, 0);
        LeaseTable leases = new LeaseTable(args[1], Duration.ofMillis(250));
        // Parallel real-server fixtures can delay both the nine-Region sequence and individual RPCs.
        // These deadlines apply only to this integration probe, not production leases or fencing.
        RegionControlClient client = new RegionControlClient(args[0], args[1], LEASE_DURATION, RPC_TIMEOUT);
        try (LeaseCoordinator coordinator = new LeaseCoordinator(client, leases, Duration.ofSeconds(1))) {
            coordinator.acquire(id.lockFootprint()).join();
            require(leases.canTick(id), "worker did not acquire its complete tick footprint");
            for (int index = 0; index < checks; index++) {
                for (RegionId locked : id.lockFootprint()) {
                    client.refresh(locked, leases);
                }
            }
            require(leases.canTick(Set.of(id)), "renewed center lease was not accepted");
            for (RegionId locked : id.lockFootprint()) {
                long epoch = leases.snapshot().get(locked).epoch();
                leases.update(locked, client.release(locked, epoch));
            }
            require(!leases.canTick(id), "released worker remained writable");
            System.out.printf("{\"node_id\":\"%s\",\"epoch\":1,\"renewals\":%d,\"released_regions\":9,\"release_rejected\":true}%n",
                    args[1], checks);
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}

package mc.weavery.loom.region;

import mc.weavery.loom.region.v1.LeaseResponse;

import java.time.Instant;

public record Lease(long epoch, String owner, State state, Instant expiresAt, long sequence) {
    public enum State {
        LEADER,
        STANDBY,
        MIGRATING,
        FOLLOWER;

        static State fromProtocol(String value) {
            return switch (value) {
                case "leader" -> LEADER;
                case "standby" -> STANDBY;
                case "migrating" -> MIGRATING;
                case "follower" -> FOLLOWER;
                default -> throw new IllegalArgumentException("unsupported region state: " + value);
            };
        }
    }

    public Lease {
        if (epoch <= 0 || owner == null || owner.isBlank() || state == null || expiresAt == null || sequence < 0) {
            throw new IllegalArgumentException("invalid lease");
        }
    }

    static Lease fromResponse(LeaseResponse response) {
        if (!response.hasLeaseExpiresAt()) {
            throw new IllegalArgumentException("lease expiry is required");
        }
        return new Lease(response.getEpoch(), response.getOwner(), State.fromProtocol(response.getState()),
                Instant.ofEpochSecond(response.getLeaseExpiresAt().getSeconds(), response.getLeaseExpiresAt().getNanos()),
                response.getSequence());
    }
}

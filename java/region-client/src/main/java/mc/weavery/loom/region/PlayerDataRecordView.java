package mc.weavery.loom.region;

import java.util.Objects;
import java.util.UUID;

/** Immutable metadata-only view of the latest replicated player-data record. */
public record PlayerDataRecordView(
        long formatVersion,
        UUID playerUuid,
        long version,
        String sourceNodeId,
        String ownerNodeId,
        long sessionEpoch,
        String snapshotChecksum,
        long snapshotSize,
        long previousVersion,
        String previousChecksum,
        String regionWorld,
        int regionX,
        int regionZ) {

    public PlayerDataRecordView {
        Objects.requireNonNull(playerUuid, "playerUuid");
        Objects.requireNonNull(sourceNodeId, "sourceNodeId");
        Objects.requireNonNull(ownerNodeId, "ownerNodeId");
        Objects.requireNonNull(snapshotChecksum, "snapshotChecksum");
        Objects.requireNonNull(previousChecksum, "previousChecksum");
        Objects.requireNonNull(regionWorld, "regionWorld");
    }

    /** True when the record carries the player Region required for a takeover. */
    public boolean hasRegion() {
        return !regionWorld.isEmpty();
    }
}

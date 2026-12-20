package mc.weavery.loom.region;

import java.util.Objects;
import java.util.UUID;

/** Immutable Java view of a replicated player-data snapshot and its fencing metadata. */
public record PlayerDataView(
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
        int regionZ,
        byte[] snapshot) {

    public PlayerDataView {
        Objects.requireNonNull(playerUuid, "playerUuid");
        Objects.requireNonNull(sourceNodeId, "sourceNodeId");
        Objects.requireNonNull(ownerNodeId, "ownerNodeId");
        Objects.requireNonNull(snapshotChecksum, "snapshotChecksum");
        Objects.requireNonNull(previousChecksum, "previousChecksum");
        Objects.requireNonNull(regionWorld, "regionWorld");
        snapshot = snapshot == null ? new byte[0] : snapshot.clone();
    }

    @Override
    public byte[] snapshot() {
        return snapshot.clone();
    }
}

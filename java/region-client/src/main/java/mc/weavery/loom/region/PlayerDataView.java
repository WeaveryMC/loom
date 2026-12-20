package mc.weavery.loom.region;

import java.util.Objects;
import java.util.UUID;

/** Immutable Java view of the latest replicated player-data snapshot. */
public record PlayerDataView(
        long formatVersion,
        UUID playerUuid,
        long version,
        String sourceNodeId,
        String snapshotChecksum,
        long snapshotSize,
        byte[] snapshot) {

    public PlayerDataView {
        Objects.requireNonNull(playerUuid, "playerUuid");
        Objects.requireNonNull(sourceNodeId, "sourceNodeId");
        Objects.requireNonNull(snapshotChecksum, "snapshotChecksum");
        snapshot = snapshot == null ? new byte[0] : snapshot.clone();
    }

    @Override
    public byte[] snapshot() {
        return snapshot.clone();
    }
}

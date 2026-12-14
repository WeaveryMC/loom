package mc.weavery.loom.region;

import java.util.Objects;
import java.util.UUID;

/** Immutable Java view of a player session, independent of generated protobuf classes. */
public record PlayerSessionView(
        long formatVersion,
        UUID playerUuid,
        long sessionEpoch,
        String ownerNodeId,
        State state,
        String sourceNodeId,
        String targetNodeId,
        String transferId,
        long transferSourceEpoch,
        String snapshotChecksum,
        long snapshotSize,
        boolean transferSent) {

    public PlayerSessionView(long formatVersion, UUID playerUuid, long sessionEpoch, String ownerNodeId,
                             State state, String sourceNodeId, String targetNodeId, String transferId,
                             long transferSourceEpoch, String snapshotChecksum, long snapshotSize) {
        this(formatVersion, playerUuid, sessionEpoch, ownerNodeId, state, sourceNodeId, targetNodeId,
                transferId, transferSourceEpoch, snapshotChecksum, snapshotSize, false);
    }

    public PlayerSessionView {
        Objects.requireNonNull(playerUuid, "playerUuid");
        Objects.requireNonNull(ownerNodeId, "ownerNodeId");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(sourceNodeId, "sourceNodeId");
        Objects.requireNonNull(targetNodeId, "targetNodeId");
        Objects.requireNonNull(transferId, "transferId");
        Objects.requireNonNull(snapshotChecksum, "snapshotChecksum");
    }

    public enum State {
        ACTIVE,
        SEALING,
        SEALED,
        TARGET_READY,
        COMMITTED
    }
}

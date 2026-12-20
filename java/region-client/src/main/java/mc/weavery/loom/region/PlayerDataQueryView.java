package mc.weavery.loom.region;

import java.util.Objects;

/**
 * Immutable view of QueryPlayerData: the latest published record metadata paired
 * with the live player-session ownership. The record's ownerNodeId/sessionEpoch
 * identify the version's publisher; currentOwnerNodeId/currentSessionEpoch and
 * sessionState come from the session record. sessionState is null when no
 * session record exists.
 */
public record PlayerDataQueryView(
        PlayerDataRecordView record,
        String currentOwnerNodeId,
        long currentSessionEpoch,
        PlayerSessionView.State sessionState) {

    public PlayerDataQueryView {
        Objects.requireNonNull(record, "record");
        Objects.requireNonNull(currentOwnerNodeId, "currentOwnerNodeId");
        if (sessionState == null) {
            if (!currentOwnerNodeId.isEmpty() || currentSessionEpoch != 0) {
                throw new IllegalArgumentException("missing session must not report an owner or epoch");
            }
        } else if (currentSessionEpoch <= 0) {
            throw new IllegalArgumentException("current session epoch must be positive");
        }
    }

    /** True when the coordinator returned a live player-session record. */
    public boolean hasSession() {
        return sessionState != null;
    }
}

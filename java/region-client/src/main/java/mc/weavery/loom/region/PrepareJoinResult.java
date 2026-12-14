package mc.weavery.loom.region;

import java.util.Objects;

/** Immutable PrepareJoin result; an empty snapshot means restoration is not required. */
public record PrepareJoinResult(PlayerSessionView session, boolean restoreRequired, byte[] snapshot) {
    public PrepareJoinResult {
        Objects.requireNonNull(session, "session");
        snapshot = snapshot == null ? new byte[0] : snapshot.clone();
        if (restoreRequired == (snapshot.length == 0)) {
            throw new IllegalArgumentException("restoreRequired and snapshot presence disagree");
        }
    }

    @Override
    public byte[] snapshot() {
        return snapshot.clone();
    }
}

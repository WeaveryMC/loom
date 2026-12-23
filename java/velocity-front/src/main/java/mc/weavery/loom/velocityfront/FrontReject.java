package mc.weavery.loom.velocityfront;

/** A fail-closed, log-safe rejection reason. Never include secrets or payload bodies. */
final class FrontReject extends RuntimeException {
    final String reason;

    FrontReject(String reason) {
        super(reason);
        this.reason = reason;
    }
}

package mc.weavery.loom.region;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import mc.weavery.loom.region.v1.AcquireRequest;
import mc.weavery.loom.region.v1.AuthorizeWriteRequest;
import mc.weavery.loom.region.v1.ForceHandoffRequest;
import mc.weavery.loom.region.v1.RegionServiceGrpc;
import mc.weavery.loom.region.v1.ReleaseRequest;
import mc.weavery.loom.region.v1.RenewRequest;
import mc.weavery.loom.region.v1.Transfer;
import mc.weavery.loom.region.v1.TransferRequest;
import mc.weavery.loom.region.v1.TransferResponse;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/** Local control-plane client. Call blocking methods off server tick threads. */
public final class RegionControlClient implements AutoCloseable {
    private static final Pattern CHECKPOINT_ID = Pattern.compile("[0-9a-f]{32}");
    private final String nodeId;
    private final Duration leaseDuration;
    private final Duration timeout;
    private final ManagedChannel channel;
    private final RegionServiceGrpc.RegionServiceBlockingStub stub;

    public RegionControlClient(String target, String nodeId, Duration leaseDuration, Duration timeout) {
        if (!target.startsWith("127.0.0.1:") && !target.startsWith("[::1]:") && !target.startsWith("localhost:")) {
            throw new IllegalArgumentException("sidecar target must be loopback");
        }
        if (nodeId == null || nodeId.isBlank() || leaseDuration.compareTo(Duration.ofSeconds(1)) < 0
                || leaseDuration.compareTo(Duration.ofMinutes(5)) > 0 || timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("invalid node ID, lease duration, or RPC timeout");
        }
        this.nodeId = nodeId;
        this.leaseDuration = leaseDuration;
        this.timeout = timeout;
        this.channel = ManagedChannelBuilder.forTarget(target).usePlaintext().build();
        this.stub = RegionServiceGrpc.newBlockingStub(channel);
    }

    public Lease acquire(RegionId id) {
        return Lease.fromResponse(stub().acquire(AcquireRequest.newBuilder()
                .setNodeId(nodeId).setRegion(id.toProto()).setLeaseDurationMs(leaseDuration.toMillis()).build()));
    }

    /** Placement-authorized immediate takeover; the old owner is fenced by the new epoch. */
    public Lease forceHandoff(RegionId id) {
        return Lease.fromResponse(stub().forceHandoff(ForceHandoffRequest.newBuilder()
                .setNodeId(nodeId).setRegion(id.toProto()).setLeaseDurationMs(leaseDuration.toMillis()).build()));
    }

    public Lease renew(RegionId id, long epoch) {
        return Lease.fromResponse(stub().renew(RenewRequest.newBuilder()
                .setNodeId(nodeId).setRegion(id.toProto()).setEpoch(epoch)
                .setLeaseDurationMs(leaseDuration.toMillis()).build()));
    }

    /** Validates the current lease at a storage commit boundary. */
    public Lease authorizeWrite(RegionId id, long epoch) {
        if (epoch <= 0) {
            throw new IllegalArgumentException("epoch must be positive");
        }
        Lease lease = Lease.fromResponse(stub().authorizeWrite(AuthorizeWriteRequest.newBuilder()
                .setNodeId(nodeId).setRegion(id.toProto()).setEpoch(epoch).build()));
        if (lease.epoch() != epoch || !lease.owner().equals(nodeId) || lease.state() != Lease.State.LEADER
                || !lease.expiresAt().isAfter(java.time.Instant.now())) {
            throw new IllegalStateException("shared authority rejected the write epoch");
        }
        return lease;
    }

    public Lease release(RegionId id, long epoch) {
        return Lease.fromResponse(stub().release(ReleaseRequest.newBuilder()
                .setNodeId(nodeId).setRegion(id.toProto()).setEpoch(epoch).build()));
    }

    /** Stops the source in the control plane before a target may activate. */
    public Transfer prepareTransfer(RegionId id, long epoch, String targetNodeId) {
        return stub().prepareTransfer(TransferRequest.newBuilder()
                .setNodeId(nodeId).setRegion(id.toProto()).setEpoch(epoch)
                .setTargetNodeId(targetNodeId).setLeaseDurationMs(leaseDuration.toMillis()).build()).getTransfer();
    }

    public Transfer joinTransfer(Transfer transfer) {
        return stub().joinTransfer(TransferResponse.newBuilder().setNodeId(nodeId).setTransfer(transfer).build()).getTransfer();
    }

    public Transfer activateTransfer(Transfer transfer) {
        return stub().activateTransfer(TransferResponse.newBuilder().setNodeId(nodeId).setTransfer(transfer).build()).getTransfer();
    }

    /** Local snapshot-mode completion. Shared-authority sidecars reject this without a receipt. */
    public Lease completeTransfer(Transfer transfer) {
        return completeTransfer(transfer, null);
    }

    /** Shared-authority completion bound to a verified target restore receipt. */
    public Lease completeTransfer(Transfer transfer, String checkpointId) {
        if (checkpointId != null && !CHECKPOINT_ID.matcher(checkpointId).matches()) {
            throw new IllegalArgumentException("checkpoint ID must be 32 lowercase hex characters");
        }
        TransferResponse.Builder request = TransferResponse.newBuilder().setNodeId(nodeId).setTransfer(transfer);
        if (checkpointId != null) {
            request.setCheckpointId(checkpointId);
        }
        return Lease.fromResponse(stub().completeTransfer(request.build()));
    }

    public Lease abortTransfer(Transfer transfer) {
        return Lease.fromResponse(stub().abortTransfer(TransferResponse.newBuilder().setNodeId(nodeId).setTransfer(transfer).build()));
    }

    /** Bounded background helper used by a server's lease coordinator. */
    public void refresh(RegionId id, LeaseTable table) {
        Lease current = table.snapshot().get(id);
        try {
            Lease next = current == null ? acquire(id) : renew(id, current.epoch());
            table.update(id, next);
        } catch (StatusRuntimeException | IllegalArgumentException exception) {
            // Never keep using an unconfirmed lease after a failed refresh.
            table.revoke(id);
            throw exception;
        }
    }

    private RegionServiceGrpc.RegionServiceBlockingStub stub() {
        return stub.withDeadlineAfter(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    @Override
    public void close() {
        channel.shutdownNow();
        try {
            if (!channel.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new IllegalStateException("sidecar channel did not stop before the timeout");
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while stopping sidecar channel", exception);
        }
    }

    @Override
    public String toString() {
        return "RegionControlClient{nodeId=" + Objects.requireNonNull(nodeId) + "}";
    }
}

package mc.weavery.loom.bridge;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import mc.weavery.loom.transport.v1.NodeInfoRequest;
import mc.weavery.loom.transport.v1.NodeInfoResponse;
import mc.weavery.loom.transport.v1.PingRequest;
import mc.weavery.loom.transport.v1.PingResponse;
import mc.weavery.loom.transport.v1.TransportServiceGrpc;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public final class TransportClient {
    private static final ObjectMapper JSON = new ObjectMapper();

    private TransportClient() {
    }

    public static void main(String[] args) throws Exception {
        Options options = Options.parse(args);
        ManagedChannel channel = ManagedChannelBuilder.forTarget(options.target()).usePlaintext().build();
        try {
            TransportServiceGrpc.TransportServiceBlockingStub stub = TransportServiceGrpc.newBlockingStub(channel);
            NodeInfoResponse info = stub.nodeInfo(NodeInfoRequest.getDefaultInstance());
            for (int index = 1; index <= options.count(); index++) {
                PingResponse response = stub.ping(PingRequest.newBuilder()
                        .setPeer(options.peer())
                        .setTimeoutMs(options.timeoutMs())
                        .build());
                if (response.getRttMs() <= 0) {
                    throw new IllegalStateException("sidecar returned a non-positive RTT");
                }
                Map<String, Object> result = new LinkedHashMap<>();
                result.put("node_id", info.getNodeId());
                result.put("index", index);
                result.put("rtt_ms", response.getRttMs());
                result.put("connection_paths", response.getConnectionPathsList());
                System.out.println(JSON.writeValueAsString(result));
            }
        } finally {
            channel.shutdownNow();
            channel.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    record Options(String target, String peer, int count, long timeoutMs) {
        static Options parse(String[] args) {
            String target = "127.0.0.1:50051";
            String peer = null;
            int count = 1;
            long timeoutMs = 3000;
            for (int index = 0; index < args.length; index++) {
                if (index + 1 >= args.length) {
                    throw new IllegalArgumentException("missing value for " + args[index]);
                }
                String value = args[++index];
                switch (args[index - 1]) {
                    case "--target" -> target = value;
                    case "--peer" -> peer = value;
                    case "--count" -> count = Integer.parseInt(value);
                    case "--timeout-ms" -> timeoutMs = Long.parseLong(value);
                    default -> throw new IllegalArgumentException("unknown option " + args[index - 1]);
                }
            }
            if (peer == null || peer.isBlank()) {
                throw new IllegalArgumentException("--peer is required");
            }
            if (count < 1 || count > 1000) {
                throw new IllegalArgumentException("count must be between 1 and 1000");
            }
            if (timeoutMs < 1 || timeoutMs > 300000) {
                throw new IllegalArgumentException("timeout-ms must be between 1 and 300000");
            }
            return new Options(target, peer, count, timeoutMs);
        }
    }
}

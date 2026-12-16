package mc.weavery.loom.region;

import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerServiceDefinition;
import io.grpc.ServiceDescriptor;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import mc.weavery.loom.player.v1.PlayerSessionServiceGrpc;
import mc.weavery.loom.region.v1.CheckpointServiceGrpc;
import mc.weavery.loom.region.v1.RegionServiceGrpc;
import mc.weavery.loom.transport.v1.TransportServiceGrpc;
import mc.weavery.loom.worldstore.v1.WorldStoreServiceGrpc;

import java.io.IOException;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Test-only loopback proxy which loses one selected player-session RPC. */
public final class SessionFaultProxy implements AutoCloseable {
    private static final long SHUTDOWN_SECONDS = 5;
    private static final String USAGE = "Usage: SessionFaultProxy --target=127.0.0.1:PORT "
            + "--rpc=MarkTransferSent|JoinComplete "
            + "--mode=before-persistence|after-response-loss [--port=0]";

    private enum Rpc {
        MarkTransferSent(PlayerSessionServiceGrpc.getMarkTransferSentMethod().getFullMethodName()),
        JoinComplete(PlayerSessionServiceGrpc.getJoinCompleteMethod().getFullMethodName());

        private final String fullMethodName;

        Rpc(String fullMethodName) {
            this.fullMethodName = fullMethodName;
        }
    }

    private enum Mode {
        BEFORE_PERSISTENCE("before-persistence"),
        AFTER_RESPONSE_LOSS("after-response-loss");

        private final String cliName;

        Mode(String cliName) {
            this.cliName = cliName;
        }

        private static Mode parse(String value) {
            for (Mode mode : values()) {
                if (mode.cliName.equals(value)) return mode;
            }
            throw new IllegalArgumentException("Unknown --mode=" + value + "\n" + USAGE);
        }
    }

    private record Config(String target, String rpc, String mode, int port) {
    }

    private final ManagedChannel channel;
    private final Server server;
    private final Rpc rpc;
    private final Mode mode;
    private final PrintStream events;
    private final AtomicBoolean injected = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();

    private SessionFaultProxy(Config config, Rpc rpc, Mode mode, PrintStream events) {
        this.rpc = rpc;
        this.mode = mode;
        this.events = events;
        this.channel = ManagedChannelBuilder.forTarget(config.target()).usePlaintext().build();
        NettyServerBuilder serverBuilder = NettyServerBuilder
                .forAddress(new InetSocketAddress("127.0.0.1", config.port()));
        for (ServiceDescriptor descriptor : List.of(
                PlayerSessionServiceGrpc.getServiceDescriptor(),
                RegionServiceGrpc.getServiceDescriptor(),
                CheckpointServiceGrpc.getServiceDescriptor(),
                TransportServiceGrpc.getServiceDescriptor(),
                WorldStoreServiceGrpc.getServiceDescriptor())) {
            ServerServiceDefinition.Builder service = ServerServiceDefinition.builder(descriptor.getName());
            for (MethodDescriptor<?, ?> method : descriptor.getMethods()) addMethod(service, method);
            serverBuilder.addService(service.build());
        }
        this.server = serverBuilder.build();
    }

    static SessionFaultProxy start(String target, String rpcName, String modeName, int port,
                                   PrintStream events) throws IOException {
        Config config = new Config(target, rpcName, modeName, port);
        validate(config);
        Rpc rpc;
        try {
            rpc = Rpc.valueOf(rpcName);
        } catch (IllegalArgumentException | NullPointerException exception) {
            throw new IllegalArgumentException("Unknown --rpc=" + rpcName + "\n" + USAGE, exception);
        }
        SessionFaultProxy proxy = new SessionFaultProxy(config, rpc, Mode.parse(modeName), events);
        try {
            proxy.server.start();
        } catch (IOException | RuntimeException exception) {
            proxy.close();
            throw exception;
        }
        proxy.events.println("LOOM_FAULT_PROXY_READY port=" + proxy.server.getPort());
        proxy.events.flush();
        return proxy;
    }

    private <ReqT, RespT> void addMethod(ServerServiceDefinition.Builder service,
                                        MethodDescriptor<ReqT, RespT> method) {
        ServerCalls.UnaryMethod<ReqT, RespT> unaryMethod =
                (request, responseObserver) -> invoke(method, request, responseObserver);
        service.addMethod(method, ServerCalls.asyncUnaryCall(unaryMethod));
    }

    private <ReqT, RespT> void invoke(MethodDescriptor<ReqT, RespT> method, ReqT request,
                                      StreamObserver<RespT> responseObserver) {
        if (!method.getFullMethodName().equals(rpc.fullMethodName) || injected.get()) {
            forward(method, request, responseObserver);
            return;
        }
        if (mode == Mode.BEFORE_PERSISTENCE) {
            if (injected.compareAndSet(false, true)) {
                inject(responseObserver);
            } else {
                forward(method, request, responseObserver);
            }
            return;
        }
        forward(method, request, new StreamObserver<>() {
            private RespT response;

            @Override
            public void onNext(RespT value) {
                response = value;
            }

            @Override
            public void onError(Throwable throwable) {
                responseObserver.onError(throwable);
            }

            @Override
            public void onCompleted() {
                if (response != null && injected.compareAndSet(false, true)) {
                    inject(responseObserver);
                    return;
                }
                if (response != null) responseObserver.onNext(response);
                responseObserver.onCompleted();
            }
        });
    }

    private <ReqT, RespT> void forward(MethodDescriptor<ReqT, RespT> method, ReqT request,
                                       StreamObserver<RespT> responseObserver) {
        ClientCalls.asyncUnaryCall(channel.newCall(method, CallOptions.DEFAULT), request, responseObserver);
    }

    private void inject(StreamObserver<?> responseObserver) {
        events.println("LOOM_FAULT_PROXY_INJECTED rpc=" + rpc.name() + " mode=" + mode.cliName + " count=1");
        events.flush();
        responseObserver.onError(Status.UNAVAILABLE
                .withDescription("LOOM fault proxy injected rpc=" + rpc.name() + " mode=" + mode.cliName)
                .asRuntimeException());
    }

    int port() {
        return server.getPort();
    }

    boolean isTerminated() {
        return server.isTerminated() && channel.isTerminated();
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            server.shutdownNow();
            channel.shutdownNow();
        }
        try {
            if (!server.awaitTermination(SHUTDOWN_SECONDS, TimeUnit.SECONDS)
                    || !channel.awaitTermination(SHUTDOWN_SECONDS, TimeUnit.SECONDS)) {
                throw new IllegalStateException("gRPC fault proxy did not stop before the timeout");
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while stopping gRPC fault proxy", exception);
        }
    }

    public static void main(String[] args) throws Exception {
        Config config = parseArgs(args);
        SessionFaultProxy proxy = start(config.target(), config.rpc(), config.mode(), config.port(), System.out);
        Runtime.getRuntime().addShutdownHook(new Thread(proxy::close, "loom-fault-proxy-shutdown"));
        try {
            proxy.server.awaitTermination();
        } finally {
            proxy.close();
        }
    }

    private static Config parseArgs(String[] args) {
        String target = null;
        String rpc = null;
        String mode = null;
        int port = 0;
        for (String arg : args) {
            if (arg.startsWith("--target=")) target = arg.substring("--target=".length());
            else if (arg.startsWith("--rpc=")) rpc = arg.substring("--rpc=".length());
            else if (arg.startsWith("--mode=")) mode = arg.substring("--mode=".length());
            else if (arg.startsWith("--port=")) port = parsePort(arg.substring("--port=".length()));
            else throw new IllegalArgumentException("Unknown argument: " + arg + "\n" + USAGE);
        }
        if (target == null || rpc == null || mode == null) {
            throw new IllegalArgumentException("Missing required argument\n" + USAGE);
        }
        return new Config(target, rpc, mode, port);
    }

    private static void validate(Config config) {
        requireLoopbackTarget(config.target());
        if (config.port() < 0 || config.port() > 65_535) {
            throw new IllegalArgumentException("--port must be between 0 and 65535");
        }
    }

    private static void requireLoopbackTarget(String target) {
        if (target == null) throw new IllegalArgumentException("--target is required");
        String host;
        String port;
        if (target.startsWith("[")) {
            int bracket = target.indexOf(']');
            if (bracket < 0 || bracket + 1 >= target.length() || target.charAt(bracket + 1) != ':') {
                throw new IllegalArgumentException("--target must be a loopback host:port");
            }
            host = target.substring(1, bracket);
            port = target.substring(bracket + 2);
        } else {
            int colon = target.lastIndexOf(':');
            if (colon <= 0 || colon != target.indexOf(':')) {
                throw new IllegalArgumentException("--target must be a loopback host:port");
            }
            host = target.substring(0, colon);
            port = target.substring(colon + 1);
        }
        if (!host.equals("127.0.0.1") && !host.equals("localhost") && !host.equals("::1")) {
            throw new IllegalArgumentException("--target must be loopback");
        }
        int targetPort = parsePort(port);
        if (targetPort < 1 || targetPort > 65_535) {
            throw new IllegalArgumentException("--target port must be between 1 and 65535");
        }
    }

    private static int parsePort(String value) {
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("Invalid port: " + value, exception);
        }
    }
}

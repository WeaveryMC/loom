package mc.weavery.loom.velocityfront;

import com.velocitypowered.api.event.EventTask;
import com.velocitypowered.api.event.Subscribe;
import com.velocitypowered.api.event.connection.DisconnectEvent;
import com.velocitypowered.api.event.player.PlayerChooseInitialServerEvent;
import com.velocitypowered.api.event.proxy.ProxyInitializeEvent;
import com.velocitypowered.api.event.proxy.ProxyShutdownEvent;
import com.velocitypowered.api.plugin.Plugin;
import com.velocitypowered.api.plugin.annotation.DataDirectory;
import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.ProxyServer;
import com.velocitypowered.api.proxy.server.RegisteredServer;
import com.velocitypowered.api.proxy.server.ServerInfo;
import com.google.inject.Inject;
import net.kyori.adventure.text.Component;
import org.slf4j.Logger;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Real B vault front door: strict mTLS/h2 admission, bridge registration, dynamic one-time endpoint. */
@Plugin(id = "loom-velocity-front", name = "Loom Velocity Front", version = "0.1.0",
        description = "B front admission and one-time bridge endpoint", authors = {"WeaveryMC"})
public final class LoomVelocityFront {
    private final ProxyServer server;
    private final Logger logger;
    private final Path dataDirectory;
    private final AtomicBoolean ready = new AtomicBoolean(false);
    private final Object endpointLock = new Object();
    private final Map<UUID, ActiveEndpoint> endpoints = new ConcurrentHashMap<>();
    private final Map<UUID, RouteToken> inflight = new ConcurrentHashMap<>();
    private volatile FrontConfig config;
    private volatile B1ControlClient client;
    private volatile ExecutorService executor;
    private volatile ScheduledExecutorService expiry;

    @Inject
    public LoomVelocityFront(ProxyServer server, Logger logger, @DataDirectory Path dataDirectory) {
        this.server = server; this.logger = logger; this.dataDirectory = dataDirectory;
    }

    @Subscribe
    public void onProxyInitialize(ProxyInitializeEvent event) {
        try {
            FrontConfig cfg = FrontConfig.load(dataDirectory);
            if (!server.getAllServers().isEmpty()) {
                throw new FrontReject("static_servers_present");
            }
            B1ControlClient control = new B1ControlClient(cfg);
            ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
            ScheduledExecutorService scheduled = Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "loom-front-expiry");
                thread.setDaemon(true);
                return thread;
            });
            this.config = cfg; this.client = control; this.executor = workers; this.expiry = scheduled;
            this.ready.set(true);
            logger.info("LOOM_FRONT_INIT front_id={} bridge_id={} entry_world={} mode={} protocol={} identity_mode={} source_scope={} source_cidr_count={} control=https://{} ready=true",
                    cfg.frontId, cfg.bridgeId, cfg.entryWorld, cfg.mode, cfg.clientProtocol, cfg.identityMode,
                    cfg.sourceIpScope, cfg.sourceAllowlist.size(), HostPort.parseLoopback(cfg.controlUri.getRawAuthority()).authority());
        } catch (FrontReject e) {
            ready.set(false);
            logger.error("LOOM_FRONT_INIT_FAILED reason={}", e.reason);
        } catch (Exception e) {
            ready.set(false);
            logger.error("LOOM_FRONT_INIT_FAILED reason={}", e.getClass().getSimpleName());
        }
    }

    @Subscribe
    public EventTask onChooseInitialServer(PlayerChooseInitialServerEvent event) {
        final Player player = event.getPlayer();
        if (!ready.get()) {
            reject(player, "front_not_ready", null);
            return done();
        }
        if (event.getInitialServer().isPresent()) {
            logger.warn("LOOM_FRONT_REJECT player={} uuid={} reason=initial_server_present", player.getUsername(), player.getUniqueId());
            disconnect(player);
            return done();
        }
        final InetSocketAddress socket = player.getRemoteAddress() instanceof InetSocketAddress address ? address : null;
        final InetAddress remote = socket == null ? null : socket.getAddress();
        if (remote == null || !config.sourceAllowlist.allowed(remote)) {
            logger.warn("LOOM_FRONT_SOURCE_REJECT player={} uuid={} remote={} source_scope={} source_cidrs_count={}",
                    player.getUsername(), player.getUniqueId(), remote == null ? "unknown" : remote.getHostAddress(),
                    config.sourceIpScope, config.sourceAllowlist.size());
            disconnect(player);
            return done();
        }
        final String playerName = player.getUsername();
        if (!OfflineIdentity.validName(playerName)) {
            reject(player, "invalid_offline_player_name", null);
            return done();
        }
        final String playerUuid = OfflineIdentity.uuid(playerName);
        if (!playerUuid.equals(player.getUniqueId().toString())) {
            reject(player, "offline_uuid_mismatch", null);
            return done();
        }
        final int protocol = player.getProtocolVersion().getProtocol();
        if (protocol != config.clientProtocol) {
            logger.warn("LOOM_FRONT_REJECT player={} uuid={} reason=client_protocol_mismatch protocol={}", playerName, playerUuid, protocol);
            disconnect(player);
            return done();
        }
        final String peerIp = remote.getHostAddress();
        if (peerIp.contains("%") || peerIp.isEmpty()) {
            reject(player, "invalid_peer_ip", null);
            return done();
        }
        logger.info("LOOM_FRONT_EVENT player={} uuid={} protocol={} remote={} initial_present=false source_cidr_allowed=true",
                playerName, playerUuid, protocol, peerIp);
        final String requestPeerIp = peerIp;
        final RouteToken routeToken = new RouteToken();
        RouteToken previous = inflight.put(player.getUniqueId(), routeToken);
        if (previous != null) previous.cancelled.set(true);
        final CompletableFuture<Void> future = new CompletableFuture<>();
        try {
            executor.execute(() -> {
                try {
                    route(player, event, playerUuid, playerName, requestPeerIp, protocol, routeToken);
                } catch (FrontReject e) {
                    logger.warn("LOOM_FRONT_REJECT player={} uuid={} protocol={} remote={} reason={}", playerName, playerUuid, protocol, requestPeerIp, e.reason);
                    disconnect(player);
                } catch (Throwable e) {
                    logger.warn("LOOM_FRONT_ERROR player={} uuid={} reason={}", playerName, playerUuid, e.getClass().getSimpleName());
                    disconnect(player);
                } finally {
                    inflight.remove(player.getUniqueId(), routeToken);
                    future.complete(null);
                }
            });
        } catch (RejectedExecutionException e) {
            inflight.remove(player.getUniqueId(), routeToken);
            reject(player, "executor_unavailable", null);
            future.complete(null);
        }
        return EventTask.resumeWhenComplete(future);
    }

    private void route(Player player, PlayerChooseInitialServerEvent event, String playerUuid, String playerName,
                       String peerIp, int protocol, RouteToken token) {
        final FrontConfig cfg = config;
        final B1ControlClient control = client;
        final long now = System.currentTimeMillis();
        if (!ready.get() || token.cancelled.get()) throw new FrontReject("route_cancelled");
        Protocol.AdmitResult admit = control.admit(playerUuid, playerName, peerIp, now);
        logger.info("LOOM_FRONT_ADMIT player={} uuid={} protocol={} request_id={} decision={} reason={} grant_id={} nonce_hash={} control_epoch={} revision={} owner={} unit={} session_epoch={} backend_server={}",
                playerName, playerUuid, protocol, admit.requestId(), admit.decision(), safeReason(admit.reason()),
                admit.grant().grantId(), nonceHash(admit.grant().nonce()), admit.grant().controlEpoch(), admit.grant().revision(),
                admit.ownerNode(), admit.unitId(), admit.sessionEpoch(), admit.backendServer());
        Protocol.BridgeEndpoint bridge = control.registerBridge(admit, peerIp, System.currentTimeMillis());
        logger.info("LOOM_FRONT_BRIDGE_REGISTER player={} uuid={} bridge_id={} node_id={} connection_id={} grant_id={} endpoint={} expires_at_ms={}",
                playerName, playerUuid, bridge.bridgeId(), bridge.nodeId(), bridge.connectionId(), bridge.grantId(),
                bridge.endpointAddress().authority(), bridge.expiresAtMs());
        if (!ready.get() || token.cancelled.get()) throw new FrontReject("route_cancelled");
        synchronized (endpointLock) {
            if (!ready.get() || token.cancelled.get()) throw new FrontReject("route_cancelled");
            cleanupLocked(player.getUniqueId(), "replaced");
            String serverName = "loom-grant-" + admit.grant().grantId();
            if (server.getServer(serverName).isPresent()) throw new FrontReject("dynamic_server_name_conflict");
            ServerInfo info = new ServerInfo(serverName, bridge.endpointAddress().socketAddress());
            RegisteredServer registered = server.registerServer(info);
            ActiveEndpoint active = new ActiveEndpoint(player.getUniqueId(), serverName, info, bridge.expiresAtMs(), bridge.connectionId(), admit.grant().grantId());
            endpoints.put(player.getUniqueId(), active);
            if (!ready.get() || token.cancelled.get()) {
                endpoints.remove(player.getUniqueId(), active);
                server.unregisterServer(info);
                throw new FrontReject("route_cancelled");
            }
            try {
                event.setInitialServer(registered);
            } catch (RuntimeException e) {
                endpoints.remove(player.getUniqueId(), active);
                server.unregisterServer(info);
                throw new FrontReject("initial_server_failed");
            }
            long delay = Math.max(100L, bridge.expiresAtMs() - System.currentTimeMillis() + 250L);
            try {
                expiry.schedule(() -> expireEndpoint(player.getUniqueId(), serverName), delay, TimeUnit.MILLISECONDS);
            } catch (RejectedExecutionException ignored) {
            }
            logger.info("LOOM_FRONT_ROUTE player={} uuid={} grant_id={} server_name={} endpoint={} endpoint_lifecycle=registered one_time=true backend_connect_policy=no_front_backend_dial backend_connects_before_grant=code_asserted_zero",
                    playerName, playerUuid, admit.grant().grantId(), serverName, bridge.endpointAddress().authority());
        }
    }

    @Subscribe
    public void onDisconnect(DisconnectEvent event) {
        RouteToken token = inflight.remove(event.getPlayer().getUniqueId());
        if (token != null) token.cancelled.set(true);
        if (ready.get()) cleanup(event.getPlayer().getUniqueId(), "disconnect");
    }

    @Subscribe
    public void onProxyShutdown(ProxyShutdownEvent event) {
        ready.set(false);
        for (RouteToken token : inflight.values()) token.cancelled.set(true);
        inflight.clear();
        synchronized (endpointLock) {
            for (UUID uuid : endpoints.keySet().toArray(UUID[]::new)) cleanupLocked(uuid, "proxy_shutdown");
        }
        ExecutorService workers = executor;
        if (workers != null) workers.shutdownNow();
        ScheduledExecutorService scheduled = expiry;
        if (scheduled != null) scheduled.shutdownNow();
    }

    private void expireEndpoint(UUID uuid, String serverName) {
        ActiveEndpoint active = endpoints.get(uuid);
        if (active == null || !active.serverName().equals(serverName)) return;
        cleanup(uuid, "endpoint_expired");
    }

    private void cleanup(UUID uuid, String reason) {
        synchronized (endpointLock) { cleanupLocked(uuid, reason); }
    }

    private void cleanupLocked(UUID uuid, String reason) {
        ActiveEndpoint active = endpoints.remove(uuid);
        if (active == null) return;
        try {
            server.unregisterServer(active.info());
        } catch (RuntimeException ignored) {
        }
        logger.info("LOOM_FRONT_ENDPOINT_UNREGISTER uuid={} grant_id={} connection_id={} server_name={} reason={}",
                uuid, active.grantId(), active.connectionId(), active.serverName(), reason);
    }

    private void reject(Player player, String reason, String detail) {
        logger.warn("LOOM_FRONT_REJECT player={} uuid={} reason={} detail={}", player.getUsername(), player.getUniqueId(), reason,
                detail == null ? "" : detail);
        disconnect(player);
    }

    private void disconnect(Player player) {
        try {
            player.disconnect(Component.text("Loom entry rejected"));
        } catch (RuntimeException ignored) {
        }
    }

    private static EventTask done() { return EventTask.resumeWhenComplete(CompletableFuture.completedFuture(null)); }

    private static String safeReason(String value) {
        if (value == null) return "unknown";
        return value.matches("[A-Za-z0-9._:-]{1,64}") ? value : "invalid";
    }

    private static String nonceHash(String nonce) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(nonce.getBytes(StandardCharsets.UTF_8));
            return java.util.HexFormat.of().formatHex(digest);
        } catch (Exception e) {
            return "unavailable";
        }
    }

    private record ActiveEndpoint(UUID playerUuid, String serverName, ServerInfo info, long expiresAtMs,
                                  String connectionId, String grantId) {}

    private static final class RouteToken {
        final AtomicBoolean cancelled = new AtomicBoolean(false);
    }

    /** Canonical offline UUID and strict offline username rule (B1-compatible). */
    static final class OfflineIdentity {
        private OfflineIdentity() {}
        static boolean validName(String name) {
            if (name == null || name.isEmpty() || name.length() > 16) return false;
            for (int i = 0; i < name.length(); i++) {
                char c = name.charAt(i);
                if (!((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_')) return false;
            }
            return true;
        }
        static String uuid(String name) {
            if (!validName(name)) throw new FrontReject("invalid_offline_player_name");
            return UUID.nameUUIDFromBytes(("OfflinePlayer:" + name).getBytes(StandardCharsets.US_ASCII)).toString();
        }
    }
}

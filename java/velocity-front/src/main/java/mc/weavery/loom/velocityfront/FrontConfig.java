package mc.weavery.loom.velocityfront;

import java.io.InputStream;
import java.net.InetAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Pattern;

final class FrontConfig {
    static final int PROTOCOL_26_3 = 777;
    static final String ENTRY_WORLD = "w8-lab";
    static final String MODE = "unitized";
    static final String CHART_PATH = "front.properties";
    private static final Pattern ID = Pattern.compile("[A-Za-z0-9._:-]{1,128}");
    private static final Pattern WORLD = Pattern.compile("[A-Za-z0-9_-]{1,128}");
    private static final Set<String> KEYS = Set.of("control-url", "front-id", "bridge-id", "entry-world", "mode",
            "client-protocol", "identity-mode", "request-ttl-ms", "timeout-ms", "bridge-timeout-ms",
            "source-ip-scope", "source-cidrs", "client-cert", "client-key", "ca-cert");

    final URI controlUri;
    final String frontId;
    final String bridgeId;
    final String entryWorld;
    final String mode;
    final int clientProtocol;
    final String identityMode;
    final long requestTtlMs;
    final int timeoutMs;
    final int bridgeTimeoutMs;
    final String sourceIpScope;
    final SourceIpAllowlist sourceAllowlist;
    final Path clientCert;
    final Path clientKey;
    final Path caCert;

    FrontConfig(URI controlUri, String frontId, String bridgeId, String entryWorld, String mode,
                        int clientProtocol, String identityMode, long requestTtlMs, int timeoutMs,
                        int bridgeTimeoutMs, String sourceIpScope, SourceIpAllowlist sourceAllowlist,
                        Path clientCert, Path clientKey, Path caCert) {
        this.controlUri = controlUri; this.frontId = frontId; this.bridgeId = bridgeId;
        this.entryWorld = entryWorld; this.mode = mode; this.clientProtocol = clientProtocol;
        this.identityMode = identityMode; this.requestTtlMs = requestTtlMs; this.timeoutMs = timeoutMs;
        this.bridgeTimeoutMs = bridgeTimeoutMs; this.sourceIpScope = sourceIpScope;
        this.sourceAllowlist = sourceAllowlist; this.clientCert = clientCert; this.clientKey = clientKey; this.caCert = caCert;
    }

    static FrontConfig load(Path dataDirectory) throws Exception {
        Path file = dataDirectory.resolve(CHART_PATH);
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) throw new FrontReject("config_missing");
        rejectDuplicateKeys(file);
        Properties p = new Properties();
        try (InputStream in = Files.newInputStream(file)) { p.load(in); }
        for (String key : p.stringPropertyNames()) {
            if (!KEYS.contains(key)) throw new FrontReject("unknown_config_key");
            if (p.getProperty(key) == null) throw new FrontReject("invalid_config");
        }
        URI control = parseControlUri(required(p, "control-url"));
        String frontId = required(p, "front-id");
        if (!ID.matcher(frontId).matches()) throw new FrontReject("invalid_front_id");
        String bridgeId = required(p, "bridge-id");
        if (!ID.matcher(bridgeId).matches()) throw new FrontReject("invalid_bridge_id");
        String entryWorld = required(p, "entry-world");
        if (!WORLD.matcher(entryWorld).matches()) throw new FrontReject("invalid_entry_world");
        if (!ENTRY_WORLD.equals(entryWorld)) throw new FrontReject("entry_world_must_be_w8_lab");
        String mode = required(p, "mode");
        if (!MODE.equals(mode)) throw new FrontReject("mode_must_be_unitized");
        int protocol = integer(p, "client-protocol", PROTOCOL_26_3, 2000);
        if (protocol != PROTOCOL_26_3) throw new FrontReject("client_protocol_must_be_777");
        String identity = required(p, "identity-mode");
        if (!"offline".equals(identity)) throw new FrontReject("identity_mode_must_be_offline");
        long ttl = integer(p, "request-ttl-ms", 1500, 2000);
        if (ttl <= 0 || ttl > 2000) throw new FrontReject("request_ttl_out_of_range");
        int timeout = integer(p, "timeout-ms", 1500, 2000);
        int bridgeTimeout = integer(p, "bridge-timeout-ms", 1500, 2000);
        String scope = required(p, "source-ip-scope");
        SourceIpAllowlist allowlist = SourceIpAllowlist.parse(required(p, "source-cidrs"), scope);
        Path clientCert = resolve(dataDirectory, required(p, "client-cert"));
        Path clientKey = resolve(dataDirectory, required(p, "client-key"));
        Path caCert = resolve(dataDirectory, required(p, "ca-cert"));
        requireReadableFile(clientCert, "client_cert_missing");
        requireReadableFile(caCert, "ca_cert_missing");
        requireReadableFile(clientKey, "client_key_missing");
        if (Files.isSymbolicLink(clientKey) || !Files.isRegularFile(clientKey, LinkOption.NOFOLLOW_LINKS)) {
            throw new FrontReject("client_key_must_be_regular_non_symlink");
        }
        try {
            Set<PosixFilePermission> perms = Files.getPosixFilePermissions(clientKey);
            if (!perms.equals(Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE))) {
                throw new FrontReject("client_key_must_be_0600");
            }
        } catch (UnsupportedOperationException ignored) {
            throw new FrontReject("client_key_posix_permissions_required");
        }
        return new FrontConfig(control, frontId, bridgeId, entryWorld, mode, protocol, identity, ttl, timeout,
                bridgeTimeout, scope, allowlist, clientCert, clientKey, caCert);
    }

    private static String required(Properties p, String key) {
        String value = p.getProperty(key);
        if (value == null || value.isEmpty()) throw new FrontReject("missing_config_" + key);
        return value;
    }

    private static void rejectDuplicateKeys(Path file) throws Exception {
        List<String> lines = Files.readAllLines(file, java.nio.charset.StandardCharsets.ISO_8859_1);
        List<String> logical = new ArrayList<>();
        StringBuilder current = null;
        for (String raw : lines) {
            String line = raw.stripLeading();
            if (current == null) {
                if (line.isEmpty() || line.startsWith("#") || line.startsWith("!") || line.startsWith("\uFEFF")) continue;
                current = new StringBuilder(line);
            } else {
                current.append(line);
            }
            if (endsWithOddBackslash(current)) {
                current.setLength(current.length() - 1);
            } else {
                logical.add(current.toString());
                current = null;
            }
        }
        if (current != null && endsWithOddBackslash(current)) current.setLength(current.length() - 1);
        if (current != null) logical.add(current.toString());
        Set<String> seen = new HashSet<>();
        for (String line : logical) {
            int end = 0;
            while (end < line.length()) {
                char c = line.charAt(end);
                if (c == '\\') {
                    end += 2;
                    continue;
                }
                if (c == '=' || c == ':' || Character.isWhitespace(c)) break;
                end++;
            }
            if (end > line.length()) end = line.length();
            String key = line.substring(0, end);
            if (!seen.add(key)) throw new FrontReject("duplicate_config_key");
        }
    }

    private static boolean endsWithOddBackslash(CharSequence value) {
        int count = 0;
        for (int i = value.length() - 1; i >= 0 && value.charAt(i) == '\\'; i--) count++;
        return (count & 1) == 1;
    }

    private static int integer(Properties p, String key, int defaultValue, int max) {
        String value = p.getProperty(key);
        if (value == null) return defaultValue;
        if (!value.matches("[0-9]+")) throw new FrontReject("invalid_config_" + key);
        int parsed;
        try { parsed = Integer.parseInt(value); } catch (NumberFormatException e) { throw new FrontReject("invalid_config_" + key); }
        if (parsed < 1 || parsed > max) throw new FrontReject("invalid_config_" + key);
        return parsed;
    }

    private static Path resolve(Path base, String value) {
        Path path = Path.of(value);
        return path.isAbsolute() ? path : base.resolve(path).normalize();
    }

    private static void requireReadableFile(Path path, String reason) {
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) || !Files.isReadable(path)) throw new FrontReject(reason);
    }

    private static URI parseControlUri(String value) {
        URI uri;
        try { uri = URI.create(value); } catch (IllegalArgumentException e) { throw new FrontReject("invalid_control_url"); }
        if (!"https".equalsIgnoreCase(uri.getScheme()) || uri.getRawUserInfo() != null || uri.getRawQuery() != null
                || uri.getRawFragment() != null || !"/v1/entry/admit".equals(uri.getRawPath())) {
            throw new FrontReject("invalid_control_url");
        }
        HostPort hostPort = HostPort.parseLoopback(uri.getRawAuthority());
        if (hostPort.port() == 25565) throw new FrontReject("control_port_25565");
        try {
            return new URI("https", null, hostPort.host(), hostPort.port(), "/v1/entry/admit", null, null);
        } catch (Exception e) {
            throw new FrontReject("invalid_control_url");
        }
    }

    Duration requestTimeout() { return Duration.ofMillis(timeoutMs); }
    Duration bridgeTimeout() { return Duration.ofMillis(bridgeTimeoutMs); }
}

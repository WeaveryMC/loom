package mc.weavery.loom.velocityfront;

import java.net.InetAddress;
import java.net.InetSocketAddress;

/** Literal loopback host:port parser; hostnames, zones, schemes, paths and 25565 are rejected. */
final class HostPort {
    private final String host;
    private final int port;
    private final InetAddress address;

    private HostPort(String host, int port, InetAddress address) {
        this.host = host; this.port = port; this.address = address;
    }

    static HostPort parseLoopback(String raw) {
        if (raw == null || raw.isEmpty() || raw.indexOf('@') >= 0 || raw.indexOf('/') >= 0 || raw.indexOf('?') >= 0 || raw.indexOf('#') >= 0)
            throw new FrontReject("invalid_loopback_endpoint");
        String hostPart;
        String portPart;
        if (raw.startsWith("[")) {
            int close = raw.indexOf(']');
            if (close < 0 || close + 2 > raw.length() || raw.charAt(close + 1) != ':') throw new FrontReject("invalid_loopback_endpoint");
            hostPart = raw.substring(1, close);
            portPart = raw.substring(close + 2);
        } else {
            int colon = raw.lastIndexOf(':');
            if (colon <= 0 || raw.indexOf(':') != colon) throw new FrontReject("invalid_loopback_endpoint");
            hostPart = raw.substring(0, colon);
            portPart = raw.substring(colon + 1);
        }
        if (portPart.isEmpty() || !portPart.matches("[0-9]+") || (portPart.length() > 1 && portPart.charAt(0) == '0'))
            throw new FrontReject("invalid_loopback_endpoint");
        int port;
        try { port = Integer.parseInt(portPart); } catch (NumberFormatException e) { throw new FrontReject("invalid_loopback_endpoint"); }
        if (port < 1 || port > 65535 || port == 25565) throw new FrontReject("invalid_loopback_endpoint");
        InetAddress address = SourceIpAllowlist.parseLiteralAddress(hostPart);
        if (!address.isLoopbackAddress()) throw new FrontReject("loopback_required");
        return new HostPort(address.getHostAddress(), port, address);
    }

    String host() { return host; }
    int port() { return port; }
    InetAddress address() { return address; }
    InetSocketAddress socketAddress() { return new InetSocketAddress(address, port); }
    String authority() { return (host.indexOf(':') >= 0 ? "[" + host + "]" : host) + ":" + port; }
}

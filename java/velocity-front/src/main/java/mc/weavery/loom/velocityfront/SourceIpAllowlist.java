package mc.weavery.loom.velocityfront;

import java.math.BigInteger;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;

/** Strict, fail-closed literal IPv4/IPv6/CIDR allowlist for the real player socket. */
final class SourceIpAllowlist {
    record Range(byte[] network, int prefix) {
        int bits() { return network.length * 8; }
        BigInteger value() { return new BigInteger(1, network); }
        BigInteger start() { BigInteger v = value(); return v.shiftRight(bits() - prefix).shiftLeft(bits() - prefix); }
        BigInteger end() { return start().add(BigInteger.ONE.shiftLeft(bits() - prefix).subtract(BigInteger.ONE)); }
    }

    private static final List<Range> BLOCKED_V4 = buildBlocked(new String[]{
            "0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8", "169.254.0.0/16",
            "172.16.0.0/12", "192.0.0.0/24", "192.0.2.0/24", "192.168.0.0/16", "198.18.0.0/15",
            "198.51.100.0/24", "203.0.113.0/24", "192.88.99.0/24", "224.0.0.0/4", "240.0.0.0/4", "255.255.255.255/32"});
    private static final List<Range> BLOCKED_V6 = buildBlocked(new String[]{
            "::/128", "::1/128", "64:ff9b::/96", "100::/64",
            "2001::/32", "2001:2::/48", "2001:10::/28", "2001:20::/28", "2001:30::/28", "2002::/16", "3ffe::/16",
            "2001:db8::/32", "fc00::/7", "fe80::/10", "ff00::/8"});

    private final List<Range> ranges;
    private final String scope;

    private SourceIpAllowlist(List<Range> ranges, String scope) {
        this.ranges = List.copyOf(ranges);
        this.scope = scope;
    }

    static SourceIpAllowlist parse(String value, String scope) {
        if (!"lab".equals(scope) && !"public".equals(scope)) {
            throw new FrontReject("invalid_source_ip_scope");
        }
        if (value == null || value.isBlank()) {
            throw new FrontReject("empty_source_cidrs");
        }
        List<Range> ranges = new ArrayList<>();
        for (String raw : value.split(",", -1)) {
            if (raw.isEmpty() || !raw.equals(raw.trim())) {
                throw new FrontReject("invalid_source_cidrs");
            }
            Range candidate = parseRange(raw);
            if ("public".equals(scope)) {
                for (Range blocked : candidate.bits() == 32 ? BLOCKED_V4 : BLOCKED_V6) {
                    if (overlaps(candidate, blocked)) {
                        throw new FrontReject("non_public_source_cidr");
                    }
                }
            }
            for (Range existing : ranges) {
                if (overlaps(candidate, existing)) {
                    throw new FrontReject("duplicate_or_overlapping_source_cidr");
                }
            }
            ranges.add(candidate);
        }
        if (ranges.isEmpty()) {
            throw new FrontReject("empty_source_cidrs");
        }
        return new SourceIpAllowlist(ranges, scope);
    }

    boolean allowed(InetAddress remote) {
        if (remote == null) return false;
        InetAddress normalized;
        try {
            normalized = normalize(remote);
        } catch (UnknownHostException e) {
            return false;
        }
        for (Range range : ranges) {
            if (range.bits() != normalized.getAddress().length * 8) continue;
            if (startsWith(normalized.getAddress(), range.network(), range.prefix())) return true;
        }
        return false;
    }

    int size() { return ranges.size(); }
    String scope() { return scope; }

    static InetAddress parseLiteralAddress(String text) {
        if (text == null || text.isEmpty() || text.contains("%")) {
            throw new FrontReject("invalid_ip_literal");
        }
        if (text.indexOf(':') >= 0) {
            if (!text.matches("[0-9a-fA-F:]+") || text.contains(".")) {
                throw new FrontReject("invalid_ip_literal");
            }
            try {
                InetAddress address = InetAddress.getByName(text);
                if (!(address instanceof Inet6Address) || isV4Mapped(address.getAddress())) {
                    throw new FrontReject("ipv4_mapped_address");
                }
                return address;
            } catch (UnknownHostException e) {
                throw new FrontReject("invalid_ip_literal");
            }
        }
        String[] parts = text.split("\\.", -1);
        if (parts.length != 4) throw new FrontReject("invalid_ip_literal");
        byte[] bytes = new byte[4];
        for (int i = 0; i < 4; i++) {
            String part = parts[i];
            if (part.isEmpty() || !part.matches("[0-9]+") || (part.length() > 1 && part.charAt(0) == '0')) {
                throw new FrontReject("invalid_ip_literal");
            }
            int value;
            try { value = Integer.parseInt(part); } catch (NumberFormatException e) { throw new FrontReject("invalid_ip_literal"); }
            if (value > 255) throw new FrontReject("invalid_ip_literal");
            bytes[i] = (byte) value;
        }
        try {
            return InetAddress.getByAddress(bytes);
        } catch (UnknownHostException e) {
            throw new FrontReject("invalid_ip_literal");
        }
    }

    private static Range parseRange(String raw) {
        String[] split = raw.split("/", -1);
        if (split.length > 2) throw new FrontReject("invalid_source_cidrs");
        InetAddress address = parseLiteralAddress(split[0]);
        byte[] bytes = address.getAddress();
        int bits = bytes.length * 8;
        int prefix = bits;
        if (split.length == 2) {
            String p = split[1];
            if (p.isEmpty() || !p.matches("[0-9]+") || (p.length() > 1 && p.charAt(0) == '0')) {
                throw new FrontReject("invalid_source_cidrs");
            }
            try { prefix = Integer.parseInt(p); } catch (NumberFormatException e) { throw new FrontReject("invalid_source_cidrs"); }
            if (prefix < 0 || prefix > bits) throw new FrontReject("invalid_source_cidrs");
        }
        byte[] network = new byte[bytes.length];
        int full = prefix / 8, rem = prefix % 8;
        System.arraycopy(bytes, 0, network, 0, full);
        if (rem != 0) network[full] = (byte) (bytes[full] & (0xff << (8 - rem)));
        return new Range(network, prefix);
    }

    private static List<Range> buildBlocked(String[] values) {
        List<Range> list = new ArrayList<>();
        for (String value : values) list.add(parseRange(value));
        return List.copyOf(list);
    }

    private static boolean overlaps(Range a, Range b) {
        if (a.bits() != b.bits()) return false;
        return a.start().compareTo(b.end()) <= 0 && b.start().compareTo(a.end()) <= 0;
    }

    private static InetAddress normalize(InetAddress address) throws UnknownHostException {
        byte[] bytes = address.getAddress();
        if (bytes.length == 16 && isV4Mapped(bytes)) {
            return InetAddress.getByAddress(new byte[]{bytes[12], bytes[13], bytes[14], bytes[15]});
        }
        return address;
    }

    private static boolean isV4Mapped(byte[] bytes) {
        if (bytes.length != 16) return false;
        for (int i = 0; i < 10; i++) if (bytes[i] != 0) return false;
        return bytes[10] == (byte) 0xff && bytes[11] == (byte) 0xff;
    }

    private static boolean startsWith(byte[] address, byte[] network, int prefix) {
        int full = prefix / 8, rem = prefix % 8;
        for (int i = 0; i < full; i++) if (address[i] != network[i]) return false;
        if (rem != 0) {
            int mask = 0xff << (8 - rem);
            if ((address[full] & mask) != (network[full] & mask)) return false;
        }
        return true;
    }
}

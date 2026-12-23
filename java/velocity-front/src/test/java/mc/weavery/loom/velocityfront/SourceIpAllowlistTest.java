package mc.weavery.loom.velocityfront;

import org.junit.jupiter.api.Test;
import java.net.InetAddress;
import static org.junit.jupiter.api.Assertions.*;

class SourceIpAllowlistTest {
    @Test void labAllowAndDenyUseRealAddresses() throws Exception {
        SourceIpAllowlist allow = SourceIpAllowlist.parse("127.0.0.0/8,::1/128", "lab");
        assertTrue(allow.allowed(InetAddress.getByName("127.0.0.1")));
        assertTrue(allow.allowed(InetAddress.getByName("::1")));
        assertFalse(allow.allowed(InetAddress.getByName("10.0.0.1")));
        assertFalse(allow.allowed((InetAddress) null));
    }

    @Test void strictRejections() {
        assertThrows(FrontReject.class, () -> SourceIpAllowlist.parse("", "lab"));
        assertThrows(FrontReject.class, () -> SourceIpAllowlist.parse("127.0.0.1/-1", "lab"));
        assertThrows(FrontReject.class, () -> SourceIpAllowlist.parse("localhost/32", "lab"));
        assertThrows(FrontReject.class, () -> SourceIpAllowlist.parse("127.0.0.0/8,127.0.0.1/32", "lab"));
        assertThrows(FrontReject.class, () -> SourceIpAllowlist.parse("127.0.0.1/33", "lab"));
        assertThrows(FrontReject.class, () -> SourceIpAllowlist.parse("127.0.0.0/8, ::1/128", "lab"));
        assertThrows(FrontReject.class, () -> SourceIpAllowlist.parse("::ffff:127.0.0.1/128", "lab"));
        assertThrows(FrontReject.class, () -> SourceIpAllowlist.parse("127.0.0.1/129", "lab"));
    }

    @Test void publicScopeRejectsNonPublicAndAcceptsGlobal() throws Exception {
        SourceIpAllowlist allow = SourceIpAllowlist.parse("8.8.8.8/32,2606:4700:4700::1111/128", "public");
        assertTrue(allow.allowed(InetAddress.getByName("8.8.8.8")));
        assertTrue(allow.allowed(InetAddress.getByName("2606:4700:4700::1111")));
        assertFalse(allow.allowed(InetAddress.getByName("127.0.0.1")));
        for (String cidr : new String[]{"127.0.0.1/32", "10.0.0.0/8", "100.64.0.0/10", "192.168.1.0/24", "192.88.99.0/24", "::1/128", "fc00::/7", "fe80::/10", "2001:db8::/32", "2001::/32", "2002::/16", "3ffe::/16", "0.0.0.0/0"}) {
            assertThrows(FrontReject.class, () -> SourceIpAllowlist.parse(cidr, "public"), cidr);
        }
    }

    @Test void hostPortStrictLoopback() {
        HostPort p = HostPort.parseLoopback("127.0.0.1:18201");
        assertEquals("127.0.0.1", p.host()); assertEquals(18201, p.port());
        assertThrows(FrontReject.class, () -> HostPort.parseLoopback("localhost:18201"));
        assertThrows(FrontReject.class, () -> HostPort.parseLoopback("10.0.0.1:18201"));
        assertThrows(FrontReject.class, () -> HostPort.parseLoopback("127.0.0.1:25565"));
        assertThrows(FrontReject.class, () -> HostPort.parseLoopback("https://127.0.0.1:18201"));
    }
}

package mc.weavery.loom.velocityfront;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.Set;
import static org.junit.jupiter.api.Assertions.*;

class FrontConfigTest {
    @TempDir Path temp;

    private Path cert(String name) throws Exception {
        Path p = temp.resolve(name);
        Files.writeString(p, "dummy");
        return p;
    }

    private Path writeConfig(String body) throws Exception {
        Path p = temp.resolve(FrontConfig.CHART_PATH);
        Files.writeString(p, body);
        return p;
    }

    private String valid(String control, String defaultKey, String extra) throws Exception {
        return "control-url=" + control + "\n" +
                "front-id=front-1\nbridge-id=bridge-1\nentry-world=w8-lab\nmode=unitized\nclient-protocol=777\nidentity-mode=offline\n" +
                "request-ttl-ms=1500\ntimeout-ms=1500\nbridge-timeout-ms=1500\nsource-ip-scope=lab\nsource-cidrs=127.0.0.0/8,::1/128\n" +
                "client-cert=" + temp.resolve("front.crt") + "\nclient-key=" + temp.resolve("front.key") + "\nca-cert=" + temp.resolve("ca.crt") + "\n" + extra;
    }

    private Path setupKey(String body) throws Exception {
        cert("front.crt"); cert("ca.crt");
        Path key = cert("front.key");
        Files.setPosixFilePermissions(key, Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE));
        return writeConfig(body);
    }

    @Test void validConfigLoadsAndIsStrict() throws Exception {
        setupKey(valid("https://127.0.0.1:18101/v1/entry/admit", "x", ""));
        FrontConfig cfg = FrontConfig.load(temp);
        assertEquals("front-1", cfg.frontId); assertEquals("bridge-1", cfg.bridgeId);
        assertEquals("w8-lab", cfg.entryWorld); assertEquals(777, cfg.clientProtocol); assertEquals(1500, cfg.requestTtlMs);
        assertTrue(cfg.sourceAllowlist.allowed(java.net.InetAddress.getByName("127.0.0.1")));
    }

    @Test void rejectsDuplicateAndUnknownAndBadKeyPerms() throws Exception {
        setupKey(valid("https://127.0.0.1:18101/v1/entry/admit", "x", "front-id=front-2\n"));
        assertEquals("duplicate_config_key", assertThrows(FrontReject.class, () -> FrontConfig.load(temp)).reason);
        setupKey(valid("https://127.0.0.1:18101/v1/entry/admit", "x", "unknown-key=x\n"));
        assertEquals("unknown_config_key", assertThrows(FrontReject.class, () -> FrontConfig.load(temp)).reason);
        setupKey(valid("https://127.0.0.1:18101/v1/entry/admit", "x", ""));
        Files.setPosixFilePermissions(temp.resolve("front.key"), Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE, PosixFilePermission.OWNER_EXECUTE));
        assertEquals("client_key_must_be_0600", assertThrows(FrontReject.class, () -> FrontConfig.load(temp)).reason);
    }

    @Test void rejectsNonHttpsAndNonW8LabAndBadCidr() throws Exception {
        setupKey(valid("http://127.0.0.1:18101/v1/entry/admit", "x", ""));
        assertEquals("invalid_control_url", assertThrows(FrontReject.class, () -> FrontConfig.load(temp)).reason);
        setupKey(valid("https://127.0.0.1:18101/v1/entry/admit", "x", "").replace("entry-world=w8-lab", "entry-world=other"));
        assertEquals("entry_world_must_be_w8_lab", assertThrows(FrontReject.class, () -> FrontConfig.load(temp)).reason);
        setupKey(valid("https://127.0.0.1:18101/v1/entry/admit", "x", "").replace("source-cidrs=127.0.0.0/8,::1/128", "source-cidrs=127.0.0.0/8,127.0.0.1/32"));
        assertEquals("duplicate_or_overlapping_source_cidr", assertThrows(FrontReject.class, () -> FrontConfig.load(temp)).reason);
    }
}

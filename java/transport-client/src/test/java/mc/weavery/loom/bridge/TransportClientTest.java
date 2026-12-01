package mc.weavery.loom.bridge;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class TransportClientTest {
    @Test
    void parsesValidOptions() {
        TransportClient.Options options = TransportClient.Options.parse(new String[]{
                "--peer", "peer-a", "--count", "3", "--timeout-ms", "1500"
        });
        assertEquals("127.0.0.1:50051", options.target());
        assertEquals("peer-a", options.peer());
        assertEquals(3, options.count());
        assertEquals(1500, options.timeoutMs());
    }

    @Test
    void requiresPeer() {
        assertThrows(IllegalArgumentException.class, () -> TransportClient.Options.parse(new String[]{}));
    }

    @Test
    void rejectsInvalidCountAndTimeout() {
        assertThrows(IllegalArgumentException.class, () -> TransportClient.Options.parse(new String[]{"--peer", "a", "--count", "0"}));
        assertThrows(IllegalArgumentException.class, () -> TransportClient.Options.parse(new String[]{"--peer", "a", "--timeout-ms", "300001"}));
    }
}

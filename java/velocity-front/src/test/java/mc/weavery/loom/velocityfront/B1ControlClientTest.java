package mc.weavery.loom.velocityfront;

import org.junit.jupiter.api.Test;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import static org.junit.jupiter.api.Assertions.*;

class B1ControlClientTest {
    @Test void readBoundedRejectsOversizeWithoutBufferingWholeBody() throws Exception {
        byte[] four = "abcd".getBytes(StandardCharsets.UTF_8);
        assertArrayEquals(four, B1ControlClient.readBounded(new ByteArrayInputStream(four), 4));
        FrontReject reject = assertThrows(FrontReject.class, () -> B1ControlClient.readBounded(new ByteArrayInputStream("abcde".getBytes(StandardCharsets.UTF_8)), 4));
        assertEquals("body_too_large", reject.reason);
    }
}

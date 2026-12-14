import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Key expiry with SET ... PX")
class ExpiryTest {

    static TestServer server;
    static RespClient redis;

    @BeforeAll
    static void start() throws Exception {
        server = TestServer.start();
        redis = server.client();
    }

    @AfterAll
    static void stop() throws Exception {
        redis.close();
        server.close();
    }

    @Test
    @DisplayName("A key set with PX 200 is there right away and gone after 200ms")
    void keyExpires() throws Exception {
        assertEquals("OK", redis.call("SET", "session", "abc", "PX", "200"));
        assertEquals("abc", redis.call("GET", "session"));

        Thread.sleep(400);

        assertNull(redis.call("GET", "session"));
    }

    @Test
    @DisplayName("A key without PX does not expire")
    void keyWithoutExpiryStays() throws Exception {
        redis.call("SET", "forever", "yes");
        Thread.sleep(300);
        assertEquals("yes", redis.call("GET", "forever"));
    }

    @Test
    @DisplayName("SET without PX on an expiring key removes the expiry")
    void overwriteClearsExpiry() throws Exception {
        redis.call("SET", "temp", "1", "PX", "200");
        redis.call("SET", "temp", "2");
        Thread.sleep(400);
        assertEquals("2", redis.call("GET", "temp"));
    }
}

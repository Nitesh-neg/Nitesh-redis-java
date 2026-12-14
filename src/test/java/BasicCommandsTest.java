import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Basic commands: PING, ECHO, SET/GET, INCR, TYPE, KEYS, INFO")
class BasicCommandsTest {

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
    @DisplayName("PING replies PONG")
    void ping() throws Exception {
        assertEquals("PONG", redis.call("PING"));
    }

    @Test
    @DisplayName("ECHO sends the message back")
    void echo() throws Exception {
        assertEquals("hello world", redis.call("ECHO", "hello world"));
    }

    @Test
    @DisplayName("SET then GET returns the value")
    void setThenGet() throws Exception {
        assertEquals("OK", redis.call("SET", "fruit", "mango"));
        assertEquals("mango", redis.call("GET", "fruit"));
    }

    @Test
    @DisplayName("SET on an existing key overwrites it")
    void setOverwrites() throws Exception {
        redis.call("SET", "city", "Delhi");
        redis.call("SET", "city", "Pune");
        assertEquals("Pune", redis.call("GET", "city"));
    }

    @Test
    @DisplayName("GET on a missing key returns nil")
    void getMissing() throws Exception {
        assertNull(redis.call("GET", "no-such-key"));
    }

    @Test
    @DisplayName("INCR creates a missing key at 1 and counts up")
    void incr() throws Exception {
        assertEquals(1L, redis.call("INCR", "visits"));
        assertEquals(2L, redis.call("INCR", "visits"));
        assertEquals(3L, redis.call("INCR", "visits"));
        assertEquals("3", redis.call("GET", "visits"));
    }

    @Test
    @DisplayName("INCR on an existing number adds one")
    void incrExisting() throws Exception {
        redis.call("SET", "counter", "41");
        assertEquals(42L, redis.call("INCR", "counter"));
    }

    @Test
    @DisplayName("INCR on a non-number returns an error")
    void incrNotANumber() throws Exception {
        redis.call("SET", "name", "neg");
        Object reply = redis.call("INCR", "name");
        assertInstanceOf(RespClient.Error.class, reply);
        assertTrue(reply.toString().contains("not an integer"));
    }

    @Test
    @DisplayName("TYPE reports string, stream or none")
    void type() throws Exception {
        redis.call("SET", "t-string", "x");
        redis.call("XADD", "t-stream", "1-1", "a", "b");
        assertEquals("string", redis.call("TYPE", "t-string"));
        assertEquals("stream", redis.call("TYPE", "t-stream"));
        assertEquals("none", redis.call("TYPE", "t-nothing"));
    }

    @Test
    @DisplayName("KEYS * lists keys that were set")
    void keys() throws Exception {
        redis.call("SET", "k-one", "1");
        redis.call("SET", "k-two", "2");
        List<?> keys = (List<?>) redis.call("KEYS", "*");
        assertTrue(keys.contains("k-one"));
        assertTrue(keys.contains("k-two"));
    }

    @Test
    @DisplayName("INFO replication says this server is a master")
    void infoReplication() throws Exception {
        String info = (String) redis.call("INFO", "replication");
        assertTrue(info.contains("role:master"), info);
    }

    @Test
    @DisplayName("Unknown commands get an error, and the connection keeps working")
    void unknownCommand() throws Exception {
        assertInstanceOf(RespClient.Error.class, redis.call("FLYTOTHEMOON"));
        assertEquals("PONG", redis.call("PING"));
    }
}

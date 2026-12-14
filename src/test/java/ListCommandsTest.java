import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Lists: RPUSH, LPUSH, LRANGE, LLEN, LPOP")
class ListCommandsTest {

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
    @DisplayName("RPUSH appends and returns the new length")
    void rpush() throws Exception {
        assertEquals(1L, redis.call("RPUSH", "queue", "a"));
        assertEquals(3L, redis.call("RPUSH", "queue", "b", "c"));
        assertEquals(List.of("a", "b", "c"), redis.call("LRANGE", "queue", "0", "-1"));
    }

    @Test
    @DisplayName("LPUSH adds to the front, one at a time (so a b c ends up c b a)")
    void lpush() throws Exception {
        assertEquals(3L, redis.call("LPUSH", "stack", "a", "b", "c"));
        assertEquals(List.of("c", "b", "a"), redis.call("LRANGE", "stack", "0", "-1"));
    }

    @Test
    @DisplayName("LRANGE handles positive, negative and out-of-range indexes")
    void lrange() throws Exception {
        redis.call("RPUSH", "nums", "0", "1", "2", "3", "4");
        assertEquals(List.of("1", "2"), redis.call("LRANGE", "nums", "1", "2"));
        assertEquals(List.of("3", "4"), redis.call("LRANGE", "nums", "-2", "-1"));
        assertEquals(List.of("0", "1", "2", "3", "4"), redis.call("LRANGE", "nums", "0", "100"));
        assertEquals(List.of(), redis.call("LRANGE", "nums", "10", "20"));
        assertEquals(List.of(), redis.call("LRANGE", "missing-list", "0", "-1"));
    }

    @Test
    @DisplayName("LLEN returns the length, 0 for a missing list")
    void llen() throws Exception {
        redis.call("RPUSH", "len-list", "x", "y");
        assertEquals(2L, redis.call("LLEN", "len-list"));
        assertEquals(0L, redis.call("LLEN", "missing-list"));
    }

    @Test
    @DisplayName("LPOP removes from the front, LPOP with a count removes several")
    void lpop() throws Exception {
        redis.call("RPUSH", "pop-list", "a", "b", "c", "d");
        assertEquals("a", redis.call("LPOP", "pop-list"));
        assertEquals(List.of("b", "c"), redis.call("LPOP", "pop-list", "2"));
        assertEquals(List.of("d"), redis.call("LRANGE", "pop-list", "0", "-1"));
    }

    @Test
    @DisplayName("LPOP on an empty or missing list returns nil")
    void lpopEmpty() throws Exception {
        assertNull(redis.call("LPOP", "missing-list"));
    }
}

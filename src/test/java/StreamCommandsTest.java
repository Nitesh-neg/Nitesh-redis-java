import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Streams: XADD, XRANGE, XREAD")
class StreamCommandsTest {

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
    @DisplayName("XADD with an explicit ID returns that ID")
    void xaddExplicitId() throws Exception {
        assertEquals("1-1", redis.call("XADD", "s1", "1-1", "temp", "36"));
        assertEquals("1-2", redis.call("XADD", "s1", "1-2", "temp", "37"));
    }

    @Test
    @DisplayName("XADD with ts-* picks the next sequence number")
    void xaddAutoSequence() throws Exception {
        assertEquals("5-0", redis.call("XADD", "s2", "5-*", "a", "1"));
        assertEquals("5-1", redis.call("XADD", "s2", "5-*", "a", "2"));
        assertEquals("6-0", redis.call("XADD", "s2", "6-*", "a", "3"));
    }

    @Test
    @DisplayName("XADD with * generates a time-based ID")
    void xaddFullAuto() throws Exception {
        String id = (String) redis.call("XADD", "s3", "*", "a", "1");
        assertTrue(id.matches("\\d+-0"), id);
    }

    @Test
    @DisplayName("XADD rejects 0-0 and IDs that don't go up")
    void xaddRejectsBadIds() throws Exception {
        Object zero = redis.call("XADD", "s4", "0-0", "a", "1");
        assertInstanceOf(RespClient.Error.class, zero);
        assertTrue(zero.toString().contains("greater than 0-0"));

        redis.call("XADD", "s4", "2-2", "a", "1");
        Object smaller = redis.call("XADD", "s4", "2-1", "a", "1");
        assertInstanceOf(RespClient.Error.class, smaller);
        Object same = redis.call("XADD", "s4", "2-2", "a", "1");
        assertInstanceOf(RespClient.Error.class, same);
    }

    @Test
    @DisplayName("XRANGE returns entries in an inclusive range, with - and +")
    void xrange() throws Exception {
        redis.call("XADD", "s5", "1-0", "n", "one");
        redis.call("XADD", "s5", "2-0", "n", "two");
        redis.call("XADD", "s5", "3-0", "n", "three");

        assertEquals(List.of(
                List.of("2-0", List.of("n", "two")),
                List.of("3-0", List.of("n", "three"))),
                redis.call("XRANGE", "s5", "2-0", "3-0"));

        assertEquals(3, ((List<?>) redis.call("XRANGE", "s5", "-", "+")).size());
        assertEquals(List.of(), redis.call("XRANGE", "missing-stream", "-", "+"));
    }

    @Test
    @DisplayName("XREAD returns entries strictly after the given ID")
    void xread() throws Exception {
        redis.call("XADD", "s6", "1-0", "n", "one");
        redis.call("XADD", "s6", "2-0", "n", "two");

        assertEquals(List.of(
                List.of("s6", List.of(List.of("2-0", List.of("n", "two"))))),
                redis.call("XREAD", "streams", "s6", "1-0"));
    }

    @Test
    @DisplayName("XREAD can read two streams at once")
    void xreadTwoStreams() throws Exception {
        redis.call("XADD", "s7a", "1-0", "k", "a");
        redis.call("XADD", "s7b", "1-0", "k", "b");

        List<?> reply = (List<?>) redis.call("XREAD", "streams", "s7a", "s7b", "0-0", "0-0");
        assertEquals(2, reply.size());
        assertEquals("s7a", ((List<?>) reply.get(0)).get(0));
        assertEquals("s7b", ((List<?>) reply.get(1)).get(0));
    }
}

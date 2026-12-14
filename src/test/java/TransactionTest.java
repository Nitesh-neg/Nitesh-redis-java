import static org.junit.jupiter.api.Assertions.*;

import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Transactions: MULTI, EXEC, DISCARD")
class TransactionTest {

    static TestServer server;

    @BeforeAll
    static void start() throws Exception {
        server = TestServer.start();
    }

    @AfterAll
    static void stop() {
        server.close();
    }

    @Test
    @DisplayName("Commands after MULTI are QUEUED and run together on EXEC")
    void multiExec() throws Exception {
        try (RespClient redis = server.client()) {
            assertEquals("OK", redis.call("MULTI"));
            assertEquals("QUEUED", redis.call("SET", "tx-a", "10"));
            assertEquals("QUEUED", redis.call("INCR", "tx-a"));
            assertEquals("QUEUED", redis.call("GET", "tx-a"));

            assertEquals(Arrays.asList("OK", 11L, "11"), redis.call("EXEC"));
        }
    }

    @Test
    @DisplayName("Queued writes are invisible to other clients until EXEC")
    void queuedWritesAreNotVisibleYet() throws Exception {
        try (RespClient a = server.client(); RespClient b = server.client()) {
            a.call("MULTI");
            a.call("SET", "tx-hidden", "secret");

            assertNull(b.call("GET", "tx-hidden"));

            a.call("EXEC");
            assertEquals("secret", b.call("GET", "tx-hidden"));
        }
    }

    @Test
    @DisplayName("EXEC with nothing queued returns an empty list")
    void emptyExec() throws Exception {
        try (RespClient redis = server.client()) {
            redis.call("MULTI");
            assertEquals(List.of(), redis.call("EXEC"));
        }
    }

    @Test
    @DisplayName("EXEC without MULTI is an error")
    void execWithoutMulti() throws Exception {
        try (RespClient redis = server.client()) {
            Object reply = redis.call("EXEC");
            assertInstanceOf(RespClient.Error.class, reply);
            assertTrue(reply.toString().contains("EXEC without MULTI"));
        }
    }

    @Test
    @DisplayName("DISCARD throws away the queued commands")
    void discard() throws Exception {
        try (RespClient redis = server.client()) {
            redis.call("SET", "tx-d", "before");
            redis.call("MULTI");
            redis.call("SET", "tx-d", "after");
            assertEquals("OK", redis.call("DISCARD"));
            assertEquals("before", redis.call("GET", "tx-d"));
        }
    }

    @Test
    @DisplayName("DISCARD without MULTI is an error")
    void discardWithoutMulti() throws Exception {
        try (RespClient redis = server.client()) {
            assertInstanceOf(RespClient.Error.class, redis.call("DISCARD"));
        }
    }

    @Test
    @DisplayName("A failing command inside EXEC doesn't stop the others")
    void errorInsideTransaction() throws Exception {
        try (RespClient redis = server.client()) {
            redis.call("SET", "tx-word", "hello");
            redis.call("MULTI");
            redis.call("INCR", "tx-word");
            redis.call("SET", "tx-after", "ran");
            List<?> results = (List<?>) redis.call("EXEC");

            assertInstanceOf(RespClient.Error.class, results.get(0));
            assertEquals("OK", results.get(1));
            assertEquals("ran", redis.call("GET", "tx-after"));
        }
    }
}

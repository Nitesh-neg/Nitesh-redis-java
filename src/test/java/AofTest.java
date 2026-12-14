import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Starts a server with --appendonly yes, writes some data, stops the server,
 * starts a new one on the same folder and checks the data came back.
 *
 * Stopping is process.destroy(), so the server gets no chance to clean up.
 * That's on purpose: whatever survives has to already be in the file.
 */
@DisplayName("AOF persistence: data survives a restart")
class AofTest {

    @TempDir
    Path dir;

    private TestServer startWithAof(String... extra) throws Exception {
        String[] base = {"--dir", dir.toString(), "--appendonly", "yes"};
        String[] all = new String[base.length + extra.length];
        System.arraycopy(base, 0, all, 0, base.length);
        System.arraycopy(extra, 0, all, base.length, extra.length);
        return TestServer.start(all);
    }

    private String aofText() throws Exception {
        return Files.readString(dir.resolve("appendonly.aof"), StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("Strings and INCR counters come back after a restart")
    void stringsSurvive() throws Exception {
        try (TestServer server = startWithAof(); RespClient redis = server.client()) {
            redis.call("SET", "name", "nitesh");
            redis.call("SET", "name", "neg"); // the last write wins on replay too
            redis.call("INCR", "visits");
            redis.call("INCR", "visits");
            redis.call("INCR", "visits");
            assertTrue(redis.call("INCR", "name") instanceof RespClient.Error); // failed write, not logged
        }

        try (TestServer server = startWithAof(); RespClient redis = server.client()) {
            assertEquals("neg", redis.call("GET", "name"));
            assertEquals("3", redis.call("GET", "visits"));
            assertEquals(4L, redis.call("INCR", "visits"));
        }
    }

    @Test
    @DisplayName("Lists come back in the same order, pops included")
    void listsSurvive() throws Exception {
        try (TestServer server = startWithAof(); RespClient redis = server.client()) {
            redis.call("RPUSH", "queue", "a", "b", "c", "d");
            redis.call("LPUSH", "queue", "z");          // z a b c d
            redis.call("LPOP", "queue");                // a b c d
            redis.call("LPOP", "queue", "2");           // c d
            redis.call("BLPOP", "queue", "0");          // d
            redis.call("LPOP", "empty");                // nothing to pop, nothing logged
        }

        try (TestServer server = startWithAof(); RespClient redis = server.client()) {
            assertEquals(List.of("d"), redis.call("LRANGE", "queue", "0", "-1"));
            assertEquals(0L, redis.call("LLEN", "empty"));
        }
    }

    @Test
    @DisplayName("Stream entries keep their IDs, even ones the server generated")
    void streamsSurvive() throws Exception {
        String generatedId;
        try (TestServer server = startWithAof(); RespClient redis = server.client()) {
            redis.call("XADD", "sensor", "1-1", "temp", "36");
            redis.call("XADD", "sensor", "1-*", "temp", "37");
            generatedId = (String) redis.call("XADD", "sensor", "*", "temp", "38");
        }

        try (TestServer server = startWithAof(); RespClient redis = server.client()) {
            List<?> entries = (List<?>) redis.call("XRANGE", "sensor", "-", "+");
            assertEquals(3, entries.size());
            assertEquals("1-1", ((List<?>) entries.get(0)).get(0));
            assertEquals("1-2", ((List<?>) entries.get(1)).get(0));
            assertEquals(generatedId, ((List<?>) entries.get(2)).get(0));
            assertEquals(List.of("temp", "38"), ((List<?>) entries.get(2)).get(1));
            assertEquals("stream", redis.call("TYPE", "sensor"));
        }
    }

    @Test
    @DisplayName("PX is saved as an absolute time, so the countdown doesn't restart")
    void expiryIsAbsolute() throws Exception {
        long setAt;
        try (TestServer server = startWithAof(); RespClient redis = server.client()) {
            setAt = System.currentTimeMillis();
            redis.call("SET", "short", "x", "PX", "1500");
            redis.call("SET", "long", "y", "PX", "600000");
        }
        assertTrue(aofText().contains("PXAT"), "AOF should store PXAT, not PX");

        try (TestServer server = startWithAof(); RespClient redis = server.client()) {
            assertEquals("y", redis.call("GET", "long"));

            // Wait until 1.5s after the original SET (plus a little slack).
            // If the replay had restarted the timer, "short" would still be here.
            long wait = setAt + 1800 - System.currentTimeMillis();
            if (wait > 0) Thread.sleep(wait);
            assertNull(redis.call("GET", "short"));
        }
    }

    @Test
    @DisplayName("Keys that expired while the server was down don't come back")
    void expiredWhileDown() throws Exception {
        try (TestServer server = startWithAof(); RespClient redis = server.client()) {
            redis.call("SET", "temp", "x", "PX", "200");
        }
        Thread.sleep(300);
        try (TestServer server = startWithAof(); RespClient redis = server.client()) {
            assertNull(redis.call("GET", "temp"));
            assertEquals(List.of(), redis.call("KEYS", "*"));
        }
    }

    @Test
    @DisplayName("Writes inside MULTI/EXEC are saved, wrapped in MULTI and EXEC")
    void transactionsSurvive() throws Exception {
        try (TestServer server = startWithAof(); RespClient redis = server.client()) {
            redis.call("MULTI");
            redis.call("SET", "a", "1");
            redis.call("INCR", "a");
            redis.call("GET", "a");
            redis.call("EXEC");
        }
        String aof = aofText();
        assertTrue(aof.startsWith("*1\r\n$5\r\nMULTI\r\n"), aof);
        assertTrue(aof.endsWith("*1\r\n$4\r\nEXEC\r\n"), aof);

        try (TestServer server = startWithAof(); RespClient redis = server.client()) {
            assertEquals("2", redis.call("GET", "a"));
        }
    }

    @Test
    @DisplayName("A half-written command at the end of the file is dropped, the rest loads")
    void truncatedTail() throws Exception {
        // One complete SET, then a SET that was cut off halfway (as if the server died mid-write),
        // then a transaction that never got its EXEC.
        String good = "*3\r\n$3\r\nSET\r\n$4\r\nkept\r\n$3\r\nyes\r\n";
        String cut = "*3\r\n$3\r\nSET\r\n$4\r\nlost\r\n$3\r\nn";
        Files.writeString(dir.resolve("appendonly.aof"), good + cut);

        try (TestServer server = startWithAof(); RespClient redis = server.client()) {
            assertEquals("yes", redis.call("GET", "kept"));
            assertNull(redis.call("GET", "lost"));
            redis.call("SET", "after", "ok");
        }
        // The broken bytes were cut off, so the new write follows the good one cleanly.
        assertEquals(good + "*3\r\n$3\r\nSET\r\n$5\r\nafter\r\n$2\r\nok\r\n", aofText());

        try (TestServer server = startWithAof(); RespClient redis = server.client()) {
            assertEquals("yes", redis.call("GET", "kept"));
            assertEquals("ok", redis.call("GET", "after"));
        }
    }

    @Test
    @DisplayName("A transaction with no EXEC at the end of the file is skipped")
    void unfinishedTransaction() throws Exception {
        String good = "*3\r\n$3\r\nSET\r\n$4\r\nkept\r\n$3\r\nyes\r\n";
        String openTx = "*1\r\n$5\r\nMULTI\r\n*3\r\n$3\r\nSET\r\n$4\r\nhalf\r\n$4\r\ndone\r\n";
        Files.writeString(dir.resolve("appendonly.aof"), good + openTx);

        try (TestServer server = startWithAof(); RespClient redis = server.client()) {
            assertEquals("yes", redis.call("GET", "kept"));
            assertNull(redis.call("GET", "half"));
        }
        assertEquals(good, aofText());
    }

    @Test
    @DisplayName("appendfsync always and a custom appendfilename work too")
    void fsyncAlwaysAndCustomName() throws Exception {
        String[] args = {"--appendfsync", "always", "--appendfilename", "mydata.aof"};
        try (TestServer server = startWithAof(args); RespClient redis = server.client()) {
            redis.call("SET", "k", "v");
        }
        assertTrue(Files.exists(dir.resolve("mydata.aof")));
        assertFalse(Files.exists(dir.resolve("appendonly.aof")));

        try (TestServer server = startWithAof(args); RespClient redis = server.client()) {
            assertEquals("v", redis.call("GET", "k"));
        }
    }

    @Test
    @DisplayName("CONFIG GET returns appendonly, appendfilename and appendfsync")
    void configGet() throws Exception {
        try (TestServer server = startWithAof("--appendfsync", "no"); RespClient redis = server.client()) {
            assertEquals(List.of("appendonly", "yes"), redis.call("CONFIG", "GET", "appendonly"));
            assertEquals(List.of("appendfilename", "appendonly.aof"), redis.call("CONFIG", "GET", "appendfilename"));
            assertEquals(List.of("appendfsync", "no"), redis.call("CONFIG", "GET", "appendfsync"));
        }
    }

    @Test
    @DisplayName("With appendonly off (the default) nothing is written and data is gone after a restart")
    void offByDefault() throws Exception {
        try (TestServer server = TestServer.start("--dir", dir.toString()); RespClient redis = server.client()) {
            assertEquals(List.of("appendonly", "no"), redis.call("CONFIG", "GET", "appendonly"));
            redis.call("SET", "k", "v");
        }
        assertFalse(Files.exists(dir.resolve("appendonly.aof")));

        try (TestServer server = TestServer.start("--dir", dir.toString()); RespClient redis = server.client()) {
            assertNull(redis.call("GET", "k"));
        }
    }
}

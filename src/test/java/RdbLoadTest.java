import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Writes a small RDB file by hand, starts the server with --dir/--dbfilename
 * pointing at it, and checks the keys were loaded.
 */
@DisplayName("Loading keys from an RDB file on startup")
class RdbLoadTest {

    @TempDir
    static Path dir;

    static TestServer server;

    @BeforeAll
    static void start() throws Exception {
        long farFuture = System.currentTimeMillis() + 3_600_000; // 1 hour from now
        long past = System.currentTimeMillis() - 60_000;         // 1 minute ago

        ByteArrayOutputStream rdb = new ByteArrayOutputStream();
        rdb.write("REDIS0011".getBytes(StandardCharsets.US_ASCII));
        rdb.write(new byte[] {(byte) 0xFE, 0x00});       // select db 0
        rdb.write(new byte[] {(byte) 0xFB, 0x04, 0x02}); // hash table sizes: 4 keys, 2 with expiry
        writeString(rdb, "fruit", "mango");
        writeString(rdb, "color", "blue");
        writeExpiring(rdb, "fresh", "still-here", farFuture);
        writeExpiring(rdb, "stale", "too-old", past);
        rdb.write(0xFF);                                 // end of file
        rdb.write(new byte[8]);                          // checksum (not checked)

        Files.write(dir.resolve("dump.rdb"), rdb.toByteArray());

        server = TestServer.start("--dir", dir.toString(), "--dbfilename", "dump.rdb");
    }

    @AfterAll
    static void stop() {
        server.close();
    }

    @Test
    @DisplayName("GET returns values that were in the RDB file")
    void loadsValues() throws Exception {
        try (RespClient redis = server.client()) {
            assertEquals("mango", redis.call("GET", "fruit"));
            assertEquals("blue", redis.call("GET", "color"));
        }
    }

    @Test
    @DisplayName("Keys with an expiry in the future load fine")
    void loadsFutureExpiry() throws Exception {
        try (RespClient redis = server.client()) {
            assertEquals("still-here", redis.call("GET", "fresh"));
        }
    }

    @Test
    @DisplayName("Keys whose expiry already passed come back as nil")
    void expiredKeysAreGone() throws Exception {
        try (RespClient redis = server.client()) {
            assertNull(redis.call("GET", "stale"));
        }
    }

    @Test
    @DisplayName("KEYS * lists the loaded keys")
    void keysListsLoadedKeys() throws Exception {
        try (RespClient redis = server.client()) {
            List<?> keys = (List<?>) redis.call("KEYS", "*");
            assertTrue(keys.containsAll(List.of("fruit", "color", "fresh")), keys.toString());
        }
    }

    @Test
    @DisplayName("CONFIG GET returns the dir and dbfilename the server was started with")
    void configGet() throws Exception {
        try (RespClient redis = server.client()) {
            assertEquals(List.of("dir", dir.toString()), redis.call("CONFIG", "GET", "dir"));
            assertEquals(List.of("dbfilename", "dump.rdb"), redis.call("CONFIG", "GET", "dbfilename"));
        }
    }

    // value type 0x00 = string, then length-prefixed key and value
    private static void writeString(ByteArrayOutputStream out, String key, String value) {
        out.write(0x00);
        writeLenPrefixed(out, key);
        writeLenPrefixed(out, value);
    }

    // 0xFC + 8-byte little-endian unix time in ms, then the key/value
    private static void writeExpiring(ByteArrayOutputStream out, String key, String value, long expiresAtMs) {
        out.write(0xFC);
        out.writeBytes(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(expiresAtMs).array());
        writeString(out, key, value);
    }

    private static void writeLenPrefixed(ByteArrayOutputStream out, String s) {
        byte[] bytes = s.getBytes(StandardCharsets.US_ASCII);
        out.write(bytes.length);
        out.writeBytes(bytes);
    }
}

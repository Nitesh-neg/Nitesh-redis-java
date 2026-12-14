import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * BLPOP and XREAD BLOCK. Each test gets a fresh server because BLPOP keeps some
 * global state about who is waiting (see the known issue at the bottom).
 */
@DisplayName("Blocking commands: BLPOP and XREAD BLOCK")
class BlockingCommandsTest {

    TestServer server;
    ExecutorService pool = Executors.newCachedThreadPool();

    @BeforeEach
    void start() throws Exception {
        server = TestServer.start();
    }

    @AfterEach
    void stop() {
        pool.shutdownNow();
        server.close();
    }

    @Test
    @DisplayName("BLPOP returns right away when the list already has items")
    void blpopImmediate() throws Exception {
        try (RespClient redis = server.client()) {
            redis.call("RPUSH", "jobs", "job-1");
            assertEquals(List.of("jobs", "job-1"), redis.call("BLPOP", "jobs", "0"));
        }
    }

    @Test
    @DisplayName("BLPOP waits, then wakes up when another client pushes")
    void blpopWakesOnPush() throws Exception {
        try (RespClient waiter = server.client(); RespClient pusher = server.client()) {
            Future<Object> blpop = pool.submit(() -> waiter.call("BLPOP", "jobs", "0"));

            Thread.sleep(300);
            assertFalse(blpop.isDone(), "BLPOP should still be waiting");

            // The pusher must not get stuck behind the waiting client.
            assertEquals("PONG", pusher.call("PING"));
            pusher.call("RPUSH", "jobs", "job-42");

            assertEquals(List.of("jobs", "job-42"), blpop.get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    @DisplayName("BLPOP with a timeout returns nil when nothing arrives")
    void blpopTimesOut() throws Exception {
        try (RespClient redis = server.client()) {
            long started = System.currentTimeMillis();
            assertNull(redis.call("BLPOP", "empty", "0.3"));
            long took = System.currentTimeMillis() - started;
            assertTrue(took >= 250, "returned too early: " + took + "ms");
        }
    }

    @Test
    @DisplayName("XREAD BLOCK waits, then returns the new entry when someone XADDs")
    void xreadBlockWakesOnXadd() throws Exception {
        try (RespClient reader = server.client(); RespClient writer = server.client()) {
            writer.call("XADD", "events", "1-0", "type", "start");

            Future<Object> read = pool.submit(() ->
                    reader.call("XREAD", "block", "0", "streams", "events", "1-0"));

            Thread.sleep(300);
            assertFalse(read.isDone(), "XREAD should still be waiting");

            writer.call("XADD", "events", "2-0", "type", "click");

            assertEquals(List.of(
                    List.of("events", List.of(List.of("2-0", List.of("type", "click"))))),
                    read.get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    @DisplayName("XREAD BLOCK with $ only returns entries added after the call")
    void xreadBlockDollar() throws Exception {
        try (RespClient reader = server.client(); RespClient writer = server.client()) {
            writer.call("XADD", "feed", "1-0", "msg", "old");

            Future<Object> read = pool.submit(() ->
                    reader.call("XREAD", "block", "0", "streams", "feed", "$"));
            Thread.sleep(300);
            writer.call("XADD", "feed", "2-0", "msg", "new");

            List<?> reply = (List<?>) read.get(5, TimeUnit.SECONDS);
            assertTrue(reply.toString().contains("new"));
            assertFalse(reply.toString().contains("old"));
        }
    }

    @Test
    @DisplayName("XREAD BLOCK with a timeout returns nil when nothing arrives")
    void xreadBlockTimesOut() throws Exception {
        try (RespClient redis = server.client()) {
            redis.call("XADD", "quiet", "1-0", "a", "b");
            assertNull(redis.call("XREAD", "block", "300", "streams", "quiet", "1-0"));
        }
    }

    @Test
    @Disabled("Known issue: BLPOP always replies to the first client in the waiting list "
            + "(blocked.get(0)) and never removes it after a successful pop, so with two "
            + "waiters the second one can get the first one's reply. Not fixed yet.")
    @DisplayName("Known issue: two clients waiting in BLPOP each get one item")
    void twoBlpopWaiters() throws Exception {
        try (RespClient first = server.client();
             RespClient second = server.client();
             RespClient pusher = server.client()) {

            CompletableFuture<Object> a = CompletableFuture.supplyAsync(() -> call(first, "BLPOP", "q", "0"), pool);
            Thread.sleep(200);
            CompletableFuture<Object> b = CompletableFuture.supplyAsync(() -> call(second, "BLPOP", "q", "0"), pool);
            Thread.sleep(200);

            pusher.call("RPUSH", "q", "one");
            pusher.call("RPUSH", "q", "two");

            assertEquals(List.of("q", "one"), a.get(5, TimeUnit.SECONDS));
            assertEquals(List.of("q", "two"), b.get(5, TimeUnit.SECONDS));
        }
    }

    private static Object call(RespClient c, String... args) {
        try {
            return c.call(args);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}

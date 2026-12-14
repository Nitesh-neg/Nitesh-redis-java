import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Many clients hitting the same keys at the same time. Before the global lock
 * these lost updates (two INCRs reading the same old value) or crashed with
 * ConcurrentModificationException.
 */
@DisplayName("Concurrency: many clients writing the same keys at once")
class ConcurrencyTest {

    static final int CLIENTS = 16;
    static final int OPS_PER_CLIENT = 1000;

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
    @DisplayName("16 clients x 1000 INCR on one key ends at exactly 16000")
    void parallelIncr() throws Exception {
        runInParallel(redis -> {
            for (int i = 0; i < OPS_PER_CLIENT; i++) {
                Object r = redis.call("INCR", "hits");
                assertInstanceOf(Long.class, r);
            }
        });

        try (RespClient redis = server.client()) {
            assertEquals(String.valueOf(CLIENTS * OPS_PER_CLIENT), redis.call("GET", "hits"));
        }
    }

    @Test
    @DisplayName("16 clients x 1000 RPUSH on one list ends with 16000 items")
    void parallelRpush() throws Exception {
        runInParallel(redis -> {
            for (int i = 0; i < OPS_PER_CLIENT; i++) {
                redis.call("RPUSH", "log", "x");
            }
        });

        try (RespClient redis = server.client()) {
            assertEquals((long) CLIENTS * OPS_PER_CLIENT, redis.call("LLEN", "log"));
        }
    }

    @Test
    @DisplayName("Readers and writers running together don't crash the server")
    void mixedReadsAndWrites() throws Exception {
        runInParallel(redis -> {
            for (int i = 0; i < OPS_PER_CLIENT; i++) {
                redis.call("SET", "k" + (i % 50), String.valueOf(i));
                redis.call("KEYS", "*");
                redis.call("RPUSH", "mixed", "v");
                redis.call("LRANGE", "mixed", "0", "5");
            }
        });

        try (RespClient redis = server.client()) {
            assertEquals("PONG", redis.call("PING"));
        }
    }

    interface ClientWork {
        void run(RespClient redis) throws Exception;
    }

    /** Opens CLIENTS connections, starts them all at the same moment, waits for all to finish. */
    private void runInParallel(ClientWork work) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(CLIENTS);
        CountDownLatch go = new CountDownLatch(1);
        List<Future<?>> results = new ArrayList<>();
        try {
            for (int c = 0; c < CLIENTS; c++) {
                results.add(pool.submit(() -> {
                    try (RespClient redis = server.client()) {
                        go.await();
                        work.run(redis);
                    }
                    return null;
                }));
            }
            go.countDown();
            for (Future<?> f : results) {
                f.get(60, TimeUnit.SECONDS); // rethrows any assertion failure from a client
            }
        } finally {
            pool.shutdownNow();
        }
    }
}

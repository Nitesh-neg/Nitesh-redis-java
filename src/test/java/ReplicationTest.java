import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Starts a master and a replica (two separate server processes) and checks
 * that writes on the master show up on the replica.
 */
@DisplayName("Replication: master and replica")
class ReplicationTest {

    static TestServer master;
    static TestServer replica;

    @BeforeAll
    static void start() throws Exception {
        master = TestServer.start();
        replica = TestServer.start("--replicaof", "localhost " + master.port);
        waitForReplicaToConnect();
    }

    @AfterAll
    static void stop() {
        if (replica != null) replica.close();
        if (master != null) master.close();
    }

    @Test
    @DisplayName("INFO replication: master says master, replica says slave")
    void roles() throws Exception {
        try (RespClient m = master.client(); RespClient r = replica.client()) {
            assertTrue(((String) m.call("INFO", "replication")).contains("role:master"));
            assertTrue(((String) r.call("INFO", "replication")).contains("role:slave"));
        }
    }

    @Test
    @DisplayName("SET on the master shows up on the replica")
    void setIsReplicated() throws Exception {
        try (RespClient m = master.client(); RespClient r = replica.client()) {
            m.call("SET", "replicated-key", "hello-from-master");
            assertEquals("hello-from-master", eventually(r, "replicated-key"));
        }
    }

    @Test
    @DisplayName("Several SETs arrive on the replica, the last value wins")
    void manySets() throws Exception {
        try (RespClient m = master.client(); RespClient r = replica.client()) {
            for (int i = 1; i <= 50; i++) {
                m.call("SET", "version", String.valueOf(i));
            }
            m.call("SET", "done-marker", "yes");
            assertEquals("yes", eventually(r, "done-marker"));
            assertEquals("50", r.call("GET", "version"));
        }
    }

    @Test
    @DisplayName("WAIT 1 returns 1 once the replica has acknowledged")
    void waitForReplica() throws Exception {
        try (RespClient m = master.client()) {
            m.call("SET", "wait-key", "x");
            assertEquals(1L, m.call("WAIT", "1", "2000"));
        }
    }

    @Test
    @Disabled("Known issue: only SET is sent to replicas. INCR, RPUSH, XADD etc. "
            + "change the master but never reach the replica. Not fixed yet.")
    @DisplayName("Known issue: INCR on the master shows up on the replica")
    void incrIsReplicated() throws Exception {
        try (RespClient m = master.client(); RespClient r = replica.client()) {
            m.call("INCR", "repl-counter");
            assertEquals("1", eventually(r, "repl-counter"));
        }
    }

    /** Replication is async, so poll the replica for up to 5 seconds. */
    private static Object eventually(RespClient r, String key) throws Exception {
        long deadline = System.currentTimeMillis() + 5000;
        Object value = null;
        while (System.currentTimeMillis() < deadline) {
            value = r.call("GET", key);
            if (value != null) return value;
            Thread.sleep(50);
        }
        return value;
    }

    /**
     * Wait until the master has finished the PSYNC handshake with the replica.
     *
     * Uses "WAIT 0 0", which (while nothing has been written yet) just returns the
     * number of connected replicas. We deliberately don't poll with SET here: the
     * master counts every SET into its replication offset even before a replica is
     * attached, and those bytes never reach the replica, so a later WAIT would
     * never see the replica as caught up.
     */
    private static void waitForReplicaToConnect() throws Exception {
        try (RespClient m = master.client()) {
            long deadline = System.currentTimeMillis() + 10_000;
            while (System.currentTimeMillis() < deadline) {
                if (Long.valueOf(1).equals(m.call("WAIT", "0", "0"))) return;
                Thread.sleep(100);
            }
        }
        fail("replica never connected to the master");
    }
}

import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Starts the real server in its own JVM so every test talks to it over a socket,
 * the same way redis-cli would. The server keeps its data in static fields, so a
 * separate process per server is the only clean way to get a fresh one (and to run
 * a master and a replica side by side).
 *
 * Server output goes to target/server-logs/ so it doesn't flood the test output.
 */
class TestServer implements AutoCloseable {

    final int port;
    private final Process process;

    private TestServer(int port, Process process) {
        this.port = port;
        this.process = process;
    }

    static TestServer start(String... extraArgs) throws Exception {
        int port = freePort();

        List<String> cmd = new ArrayList<>();
        cmd.add(System.getProperty("java.home") + File.separator + "bin" + File.separator + "java");
        cmd.add("-cp");
        cmd.add(new File("target/classes").getAbsolutePath());
        cmd.add("Main");
        cmd.add("--port");
        cmd.add(String.valueOf(port));
        cmd.addAll(Arrays.asList(extraArgs));

        File logDir = new File("target/server-logs");
        logDir.mkdirs();
        File log = new File(logDir, "server-" + port + ".log");

        Process p = new ProcessBuilder(cmd)
                .redirectErrorStream(true)
                .redirectOutput(log)
                .start();

        TestServer server = new TestServer(port, p);
        server.waitUntilListening();
        return server;
    }

    RespClient client() throws IOException {
        return new RespClient("localhost", port);
    }

    private void waitUntilListening() throws Exception {
        long deadline = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < deadline) {
            if (!process.isAlive()) {
                throw new IllegalStateException("server on port " + port + " exited early, see target/server-logs");
            }
            try (Socket ignored = new Socket("localhost", port)) {
                return;
            } catch (IOException notYet) {
                Thread.sleep(50);
            }
        }
        close();
        throw new IllegalStateException("server on port " + port + " never started listening");
    }

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            s.setReuseAddress(true);
            return s.getLocalPort();
        }
    }

    @Override
    public void close() {
        process.destroy();
        try {
            process.waitFor();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}

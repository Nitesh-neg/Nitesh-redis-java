import java.io.*;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Append-only file persistence.
 *
 * Every command that changes data is appended to the file as a RESP array,
 * the same bytes a client would send. On startup the file is read back and
 * each command is applied again, which rebuilds the data.
 *
 * A few commands are written in a slightly different form so replaying them
 * gives exactly the same result no matter when the replay happens:
 *   SET k v PX 5000   -> SET k v PXAT <absolute unix ms>
 *   XADD s * f v      -> XADD s <the id that was generated> f v
 *   BLPOP k 0         -> LPOP k
 * Writes made inside EXEC are wrapped in MULTI ... EXEC, so a transaction cut
 * in half by a crash is skipped on replay instead of being half applied.
 *
 * Every method here must be called while holding Main.LOCK.
 */
public class Aof {

    private static FileOutputStream out;
    private static FileChannel channel;
    private static String fsyncPolicy = "everysec";

    // non-null while EXEC is running; the transaction's writes collect here
    private static ByteArrayOutputStream txBuffer;

    // set when something was written but not fsynced yet (for everysec)
    private static volatile boolean dirty = false;

    public static boolean enabled() {
        return out != null;
    }

    public static Path path() {
        String dir = Main.config.getOrDefault("dir", ".");
        return Paths.get(dir, Main.config.get("appendfilename"));
    }

    /**
     * Called once from Main before the server starts accepting clients.
     * Replays the existing file (if any) and opens it for appending.
     */
    public static void start() throws IOException {
        if (!"yes".equalsIgnoreCase(Main.config.get("appendonly"))) {
            return;
        }
        fsyncPolicy = Main.config.get("appendfsync").toLowerCase();
        if (!fsyncPolicy.equals("always") && !fsyncPolicy.equals("everysec") && !fsyncPolicy.equals("no")) {
            System.out.println("AOF: unknown appendfsync '" + fsyncPolicy + "', using everysec");
            fsyncPolicy = "everysec";
            Main.config.put("appendfsync", fsyncPolicy);
        }
        Path file = path();

        if (Files.exists(file)) {
            long goodBytes = replay(file);
            long size = Files.size(file);
            if (goodBytes < size) {
                // The last command was only partly written (the server died mid-write).
                // Cut it off, otherwise new commands would be appended after garbage.
                System.out.println("AOF: dropping " + (size - goodBytes) + " bytes of incomplete data at the end of " + file);
                try (FileChannel ch = FileChannel.open(file, StandardOpenOption.WRITE)) {
                    ch.truncate(goodBytes);
                }
            }
        }

        out = new FileOutputStream(file.toFile(), true);
        channel = out.getChannel();

        if (fsyncPolicy.equals("everysec")) {
            Thread syncer = new Thread(Aof::fsyncEverySecond, "aof-fsync");
            syncer.setDaemon(true);
            syncer.start();
        }
        System.out.println("AOF: enabled, writing to " + file + " (appendfsync " + fsyncPolicy + ")");
    }

    /** Append one write command. Does nothing if AOF is off. */
    public static void log(String... args) {
        if (out == null) return;
        byte[] bytes = encode(args);
        if (txBuffer != null) {
            txBuffer.writeBytes(bytes);
            return;
        }
        write(bytes);
    }

    /** Called at the start of EXEC. */
    public static void beginTransaction() {
        if (out == null) return;
        txBuffer = new ByteArrayOutputStream();
    }

    /** Called at the end of EXEC. Writes MULTI, the queued writes and EXEC in one go. */
    public static void endTransaction() {
        if (out == null || txBuffer == null) return;
        ByteArrayOutputStream tx = txBuffer;
        txBuffer = null;
        if (tx.size() == 0) return; // only reads, nothing to save

        ByteArrayOutputStream all = new ByteArrayOutputStream();
        all.writeBytes(encode("MULTI"));
        all.writeBytes(tx.toByteArray());
        all.writeBytes(encode("EXEC"));
        write(all.toByteArray());
    }

    private static void write(byte[] bytes) {
        try {
            out.write(bytes);
            if (fsyncPolicy.equals("always")) {
                channel.force(false);
            } else {
                dirty = true;
            }
        } catch (IOException e) {
            System.out.println("AOF: write failed: " + e.getMessage());
        }
    }

    private static void fsyncEverySecond() {
        while (true) {
            try {
                Thread.sleep(1000);
                if (dirty) {
                    dirty = false;
                    // force() is safe to call while another thread writes to the file
                    channel.force(false);
                }
            } catch (InterruptedException e) {
                return;
            } catch (IOException e) {
                System.out.println("AOF: fsync failed: " + e.getMessage());
            }
        }
    }

    static byte[] encode(String... args) {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        buf.writeBytes(("*" + args.length + "\r\n").getBytes(StandardCharsets.UTF_8));
        for (String arg : args) {
            byte[] b = arg.getBytes(StandardCharsets.UTF_8);
            buf.writeBytes(("$" + b.length + "\r\n").getBytes(StandardCharsets.UTF_8));
            buf.writeBytes(b);
            buf.writeBytes("\r\n".getBytes(StandardCharsets.UTF_8));
        }
        return buf.toByteArray();
    }

    // ---------------------------------------------------------------- replay

    /**
     * Reads the file and applies every complete command.
     * Returns how many bytes from the start of the file were good.
     */
    private static long replay(Path file) throws IOException {
        long good = 0;
        long pos = 0;
        int applied = 0;
        List<List<String>> pendingTx = null;

        try (InputStream in = new BufferedInputStream(Files.newInputStream(file))) {
            while (true) {
                List<String> command;
                try {
                    command = readCommand(in);
                } catch (EOFException | NumberFormatException | IllegalStateException e) {
                    break; // incomplete or broken tail
                }
                if (command == null) break; // clean end of file
                pos += lastCommandBytes;

                String cmd = command.get(0).toUpperCase();
                if (cmd.equals("MULTI")) {
                    pendingTx = new ArrayList<>();
                    continue;
                }
                if (cmd.equals("EXEC")) {
                    if (pendingTx != null) {
                        for (List<String> c : pendingTx) apply(c);
                        applied += pendingTx.size();
                        pendingTx = null;
                    }
                    good = pos;
                    continue;
                }
                if (pendingTx != null) {
                    pendingTx.add(command);
                    continue;
                }
                apply(command);
                applied++;
                good = pos;
            }
        }
        System.out.println("AOF: replayed " + applied + " commands from " + file);
        return good;
    }

    private static long lastCommandBytes;

    // Reads one RESP array. Returns null at a clean end of file.
    private static List<String> readCommand(InputStream in) throws IOException {
        lastCommandBytes = 0;
        int first = in.read();
        if (first == -1) return null;
        lastCommandBytes++;
        if (first != '*') throw new IllegalStateException("expected '*'");
        int n = Integer.parseInt(readLine(in));
        List<String> args = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            int prefix = in.read();
            if (prefix == -1) throw new EOFException();
            lastCommandBytes++;
            if (prefix != '$') throw new IllegalStateException("expected '$'");
            int len = Integer.parseInt(readLine(in));
            byte[] data = in.readNBytes(len);
            if (data.length < len) throw new EOFException();
            lastCommandBytes += len;
            if (!readLine(in).isEmpty()) throw new IllegalStateException("bad bulk string");
            args.add(new String(data, StandardCharsets.UTF_8));
        }
        return args;
    }

    private static String readLine(InputStream in) throws IOException {
        StringBuilder sb = new StringBuilder();
        while (true) {
            int c = in.read();
            if (c == -1) throw new EOFException();
            lastCommandBytes++;
            if (c == '\r') {
                int next = in.read();
                if (next == -1) throw new EOFException();
                lastCommandBytes++;
                if (next != '\n') throw new IllegalStateException("expected \\n");
                return sb.toString();
            }
            sb.append((char) c);
        }
    }

    // Applies one logged command straight to the data maps. Nothing here is
    // logged again or sent to replicas.
    private static void apply(List<String> c) {
        String cmd = c.get(0).toUpperCase();
        String key = c.get(1);
        switch (cmd) {
            case "SET": {
                long expiry = Long.MAX_VALUE;
                if (c.size() >= 5 && c.get(3).equalsIgnoreCase("PXAT")) {
                    expiry = Long.parseLong(c.get(4));
                } else if (c.size() >= 5 && c.get(3).equalsIgnoreCase("PX")) {
                    expiry = System.currentTimeMillis() + Long.parseLong(c.get(4));
                }
                if (expiry <= System.currentTimeMillis()) {
                    Main.map.remove(key); // already expired while the server was down
                } else {
                    Main.map.put(key, new Main.ValueWithExpiry(c.get(2), expiry));
                }
                break;
            }
            case "INCR": {
                Main.ValueWithExpiry v = Main.map.get(key);
                if (v == null) {
                    Main.map.put(key, new Main.ValueWithExpiry("1", Long.MAX_VALUE));
                } else {
                    v.value = String.valueOf(Long.parseLong(v.value) + 1);
                }
                break;
            }
            case "RPUSH": {
                List<String> list = Utils.rpushMap.computeIfAbsent(key, k -> new ArrayList<>());
                list.addAll(c.subList(2, c.size()));
                break;
            }
            case "LPUSH": {
                List<String> list = Utils.rpushMap.computeIfAbsent(key, k -> new ArrayList<>());
                for (int i = 2; i < c.size(); i++) list.add(0, c.get(i));
                break;
            }
            case "LPOP": {
                List<String> list = Utils.rpushMap.get(key);
                int count = c.size() >= 3 ? Integer.parseInt(c.get(2)) : 1;
                for (int i = 0; i < count && list != null && !list.isEmpty(); i++) list.remove(0);
                break;
            }
            case "XADD": {
                Map<String, String> fields = new LinkedHashMap<>();
                for (int i = 3; i + 1 < c.size(); i += 2) fields.put(c.get(i), c.get(i + 1));
                Main.streamMap.computeIfAbsent(key, k -> new ArrayList<>())
                        .add(new Main.StreamEntry(c.get(2), fields));
                break;
            }
            default:
                System.out.println("AOF: skipping unknown command " + cmd);
        }
    }
}

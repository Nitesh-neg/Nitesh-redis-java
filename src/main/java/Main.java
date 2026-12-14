import java.io.*;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

public class Main {

    // Class to hold key-value pairs with expiry time

    static class ValueWithExpiry {
        String value;
        long expiryTimeMillis;

        ValueWithExpiry(String value, long expiryTimeMillis) {
            this.value = value;
            this.expiryTimeMillis = expiryTimeMillis;
        }
    }

    // Class that holds the command and the number of bytes consumed while parsing the RESP
    // This is used to keep track of how many bytes were read from the input stream
    // and to update the offset of the replica connection .

     static class ParseResult {
        List<String> command;
        int bytesConsumed;

        ParseResult(List<String> command, int bytesConsumed) {
            this.command = command;
            this.bytesConsumed = bytesConsumed;
        }
    }

    // class to hold the stream entries

    public static class StreamEntry {
        public String id;
        public Map<String, String> fields;

        public StreamEntry(String id, Map<String, String> fields) {
            this.id = id;
            this.fields = fields;
        }
    }



    public static long offset = 0;
    public static int replicaReadyForCommands = 0;

    // Every client runs on its own thread. All reads and writes of the keyspace
    // (map, streamMap, Utils.rpushMap and the values inside them) must happen
    // while holding this lock, so commands execute one at a time.
    // Blocking commands (BLPOP, XREAD BLOCK) wait on it with LOCK.wait(), and
    // every command calls LOCK.notifyAll() when it finishes.
    public static final Object LOCK = new Object();

    // for storing replica connections output stream
    // (copy-on-write: added by PSYNC, iterated by SET and WAIT on other threads)
    public static final List<ReplicaConnection> replicaConnections = new CopyOnWriteArrayList<>();

    // for storing the key-value pairs with expiry time (guarded by LOCK)
    public static final Map<String, ValueWithExpiry> map = new HashMap<>();

    // for storing the stream entries (guarded by LOCK)
    public static final Map<String, List<StreamEntry>> streamMap = new HashMap<>();

    // replica that is connected to the master and received the command
    public static final Map<String, String> config = new ConcurrentHashMap<>();

    public static void main(String[] args) throws IOException {
        // AOF defaults, same as real Redis. Override with --appendonly yes etc.
        config.put("appendonly", "no");
        config.put("appendfilename", "appendonly.aof");
        config.put("appendfsync", "everysec");

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--appendonly":
                case "--appendfilename":
                case "--appendfsync":
                    if (i + 1 < args.length) {
                        config.put(args[i].substring(2), args[i + 1]);
                        i++;
                    }
                    break;
                case "--dir":
                    if (i + 1 < args.length) {
                        config.put("dir", args[i + 1]);
                        i++;
                    }
                    break;
                case "--dbfilename":
                    if (i + 1 < args.length) {
                        config.put("dbfilename", args[i + 1]);
                        i++;
                    }
                    break;
                case "--port":
                    if (i + 1 < args.length) {
                        config.put("port", args[i + 1]);
                        i++;
                    }
                    break;
                case "--replicaof":
                    if (i + 1 < args.length) {
                        config.put("replicaof", args[i + 1]);
                        i++;
                    }
                    break;
                default:
                    break;
            }
        }

        int port = 6379;
        if (config.get("port") != null) {
            port = Integer.parseInt(config.get("port"));
            new Thread(ReplicaClient::connectToMaster).start();
        }

        if (config.get("dir") != null && config.get("dbfilename") != null) {
            final Path path = Paths.get(config.get("dir") + '/' + config.get("dbfilename"));
            final byte[] bytes;

            // Loading the RDB file if it exists
            try {
                bytes = Files.readAllBytes(path);
                int databaseSectionOffset = -1;
                for (int i = 0; i < bytes.length; i++) {
                    // using 0xfe as a marker for the start of the database section
                    if (bytes[i] == (byte) 0xfe) {  
                        databaseSectionOffset = i;
                        break;
                    }
                }

                for (int i = databaseSectionOffset + 4; i < bytes.length; i++) {
                    long expiryTime = Long.MAX_VALUE;
                    if (bytes[i] == (byte) 0xfc && i + 8 < bytes.length) {
                        final byte[] exp_byte = new byte[8];
                        for (int j = 0; j < 8; j++) {
                            exp_byte[j] = bytes[j + i + 1];
                        }
                        // Using ByteBuffer to read the expiry time in little-endian order --> not in big-endian order
                        // This is used to read the expiry time of the key-value pair
                        ByteBuffer buffer = ByteBuffer.wrap(exp_byte).order(ByteOrder.LITTLE_ENDIAN);
                        expiryTime = buffer.getLong();
                        i += 9;
                    }

                    // using 0x00 as a marker for the start of the key-value pair

                    if (bytes[i] == (byte) 0x00 && i + 1 < bytes.length) {
                        final int keyStrLen = bytes[i + 1] & 0xFF;
                        if (keyStrLen <= 0) continue;
                        final byte[] keyBytes = new byte[keyStrLen];
                        for (int j = i + 2; j < i + 2 + keyStrLen; j++) {
                            keyBytes[j - (i + 2)] = bytes[j];
                        }
                        i += 2 + keyStrLen;
                        if (i >= bytes.length) break;
                        final int valueStrLen = bytes[i] & 0xFF;
                        if (valueStrLen <= 0) continue;

                        final byte[] valueBytes = new byte[valueStrLen];
                        for (int j = i + 1; j < i + 1 + valueStrLen; j++) {
                            valueBytes[j - (i + 1)] = bytes[j];
                        }
                        synchronized (LOCK) {
                            map.put(new String(keyBytes), new ValueWithExpiry(new String(valueBytes), expiryTime));
                        }
                    }
                }
            } catch (IOException e) {
                System.out.println("RDB file not found or error reading it: " + e);
            }
        }

        // Replay the append-only file (if appendonly is yes). This runs after the
        // RDB load, so the AOF's writes land on top of whatever the RDB had.
        synchronized (LOCK) {
            Aof.start();
        }

        // server socket accepting connections

        try (ServerSocket serverSocket = new ServerSocket(port)) {
            serverSocket.setReuseAddress(true);
            while (true) {
                Socket clientSocket = serverSocket.accept();
                System.out.println("New client connected");
                new Thread(() -> Utils.handleClient(clientSocket)).start();
            }
        } catch (IOException e) {
            System.out.println("Server error: " + e.getMessage());
        }
    }
  }
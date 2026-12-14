# nitesh-redis-java

This is a small Redis server I wrote from scratch in Java. It speaks the real Redis protocol (RESP), so you can point the normal `redis-cli` at it and use it like Redis. It started as the CodeCrafters "Build your own Redis" challenge and I kept going after that.

There are no libraries in the server itself. It's plain Java 17: a `ServerSocket`, one thread per client, a hand-written RESP parser, and some HashMaps for the data. The whole thing is about 1,400 lines.

I built it to understand how Redis actually works under the hood: how the protocol is framed, how blocking commands wait, how a replica syncs with a master, what an RDB file looks like on disk. It's not meant to replace Redis.

## What works

**Strings**
`SET` (with `PX` for expiry in milliseconds), `GET`, `INCR`

**Lists**
`RPUSH`, `LPUSH`, `LRANGE` (negative indexes work), `LLEN`, `LPOP` (with an optional count), `BLPOP` (blocks until something is pushed, with or without a timeout)

**Streams**
`XADD` (explicit IDs, `ts-*` and `*`), `XRANGE` (with `-` and `+`), `XREAD` (one or two streams), `XREAD BLOCK` (with `$` and timeouts)

**Transactions**
`MULTI`, `EXEC`, `DISCARD`. Commands get queued per connection and run together on `EXEC`.

**Other**
`PING`, `ECHO`, `TYPE`, `KEYS *`, `CONFIG GET dir|dbfilename`, `INFO replication`

**Replication**
You can start a second server as a replica of the first. It does the real handshake (`PING`, `REPLCONF`, `PSYNC`), gets an empty RDB snapshot, and then the master streams writes to it. `WAIT` works too: the master sends `REPLCONF GETACK` and counts how many replicas have caught up.

**RDB loading**
If you start it with `--dir` and `--dbfilename` it reads that RDB file on startup and loads the string keys from it, including their expiry times.

## Running it

You need Java 17+ and Maven.

```bash
git clone https://github.com/Nitesh-neg/Nitesh-redis-java.git
cd Nitesh-redis-java
./your_program.sh
```

That builds the jar and starts the server on port 6379. If you already have real Redis running on 6379, use another port:

```bash
./your_program.sh --port 6390
```

Then in another terminal:

```bash
redis-cli -p 6390
```

## Trying it with redis-cli

Some things worth trying:

```
127.0.0.1:6390> SET name nitesh
OK
127.0.0.1:6390> GET name
"nitesh"
127.0.0.1:6390> SET temp hello PX 3000
OK
127.0.0.1:6390> GET temp
"hello"
127.0.0.1:6390> INCR visits
(integer) 1
127.0.0.1:6390> RPUSH queue a b c
(integer) 3
127.0.0.1:6390> LRANGE queue 0 -1
1) "a"
2) "b"
3) "c"
127.0.0.1:6390> XADD sensor 1-1 temp 36
"1-1"
127.0.0.1:6390> MULTI
OK
127.0.0.1:6390(TX)> INCR visits
QUEUED
127.0.0.1:6390(TX)> INCR visits
QUEUED
127.0.0.1:6390(TX)> EXEC
1) (integer) 2
2) (integer) 3
```

If you `GET temp` again after 3 seconds it comes back as `(nil)`.

The fun one is blocking. Open two redis-cli windows. In the first:

```
BLPOP jobs 0
```

It just sits there. In the second:

```
RPUSH jobs hello
```

and the first window immediately prints `jobs` / `hello`.

### Running a replica

Start the master on one port and a replica on another. Note the quotes, `--replicaof` takes host and port as one argument:

```bash
./your_program.sh --port 6390
./your_program.sh --port 6391 --replicaof "localhost 6390"
```

Now `SET` something on 6390 and `GET` it on 6391.

### Loading an RDB file

```bash
./your_program.sh --port 6390 --dir /path/to/folder --dbfilename dump.rdb
```

You can make a `dump.rdb` with real Redis (`SET` a few keys, run `SAVE`) and load it here.

## Tests

There are 55 end-to-end tests. Each test class starts the actual server as a separate process on a random free port and talks to it over a TCP socket with RESP, the same way redis-cli does. Nothing is mocked.

```bash
mvn test
```

It takes around 20 seconds. Every test prints one line, so you can see what is being checked:

```
[INFO] Running Concurrency: many clients writing the same keys at once
  [PASS] 16 clients x 1000 INCR on one key ends at exactly 16000 (491 ms)
  [PASS] Readers and writers running together don't crash the server (1390 ms)
  [PASS] 16 clients x 1000 RPUSH on one list ends with 16000 items (315 ms)
```

You should see `Tests run: 55, Failures: 0, Errors: 0, Skipped: 2`. The 2 skipped tests are bugs I know about and haven't fixed yet (see below). They're written already, so they turn into real tests the moment I fix the bug.

To run one group or one test:

```bash
mvn test -Dtest=ConcurrencyTest
mvn test -Dtest='ReplicationTest#setIsReplicated'
```

[TESTING.md](TESTING.md) goes through every test group and what it checks.

## How it's built

Everything is in `src/main/java`:

- `Main.java` parses the command line flags, loads the RDB file, and accepts connections. Each client gets its own thread.
- `RESPParser.java` reads one RESP array off the socket and also returns how many bytes it consumed. The byte count matters for replication, because replicas report their offset in bytes.
- `Utils.java` is where the commands live. It's one big `switch` on the command name. Not pretty, but easy to follow.
- `ReplicaClient.java` is the replica side: the handshake with the master and then applying whatever the master sends.
- `ReplicaConnection.java` and `ReplicaAckWaiter.java` are the master side of replication and `WAIT`.

### One lock for everything

Every client has its own thread, but all of them share the same maps. Early on I didn't protect those maps at all. It worked fine with one client and fell apart with many: two `INCR`s at the same moment would both read 5 and both write 6, and lists threw `ConcurrentModificationException`.

The fix I went with is one global lock (`Main.LOCK`). A command takes the lock, does its work, builds its reply into a buffer, and releases the lock. The reply is written to the socket after that, so a slow client can't hold up everyone else.

This is basically the same model as real Redis, which runs all commands on a single thread. Commands are tiny (a map lookup, a list append), so running them one at a time is fast, and it means every command is atomic without any extra effort. `MULTI/EXEC` runs the whole queued batch while holding the lock, so a transaction is atomic too.

Blocking commands (`BLPOP`, `XREAD BLOCK`) wait using `LOCK.wait()`, which releases the lock while they sleep, and every command calls `LOCK.notifyAll()` when it's done. So a waiting client wakes up as soon as someone writes, and it doesn't burn CPU while it waits.

The concurrency test (16 clients doing 1000 `INCR`s each on the same key) is how I check this. Without the lock it ends up a few dozen short of 16000. With it, it's exactly 16000 every time.

`WAIT` is the one command that runs outside the lock, because it can wait for seconds for replicas to reply and doesn't touch any data.

## Known gaps

Things that are missing or that I know are wrong:

- **BLPOP with several waiting clients.** If two clients are blocked on the same list, the pushed item can be sent to the wrong one. The server always replies to the first client in its waiting list and doesn't remove it after a successful pop. One waiter at a time works fine. There's a skipped test for this.
- **Only SET is replicated.** `INCR`, `RPUSH`, `XADD` and the rest change the master but never reach the replica. There's a skipped test for this too.
- **WAIT busy-loops.** While waiting for replicas it spins on the CPU instead of sleeping.
- **The WAIT offset counts writes made before any replica connected**, so if you `SET` things first and attach a replica later, `WAIT` may never see that replica as caught up.
- **Each data type has its own map.** A key can exist as a string and a list at the same time, and you never get a `WRONGTYPE` error.
- **No DEL, EXPIRE, TTL, hashes, sets or pub/sub.**
- **Nothing is ever written to disk.** It can read an RDB file but never saves one, so data is gone when the server stops.
- **Expired keys are only removed when you GET them.** There's no background cleanup.
- **The RDB loader only understands short string keys and values.** It doesn't handle other types or the longer length encodings.
- **One thread per client** won't scale to thousands of connections. Real Redis uses an event loop.

If I keep working on it, the first things I'd do are fix BLPOP with multiple waiters, replicate every write command, and add `DEL`/`EXPIRE`/`TTL`.

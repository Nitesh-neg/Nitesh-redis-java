# Tests

All the tests are end-to-end. Each test class starts the real server as its own Java process on a random free port, connects to it over TCP, and sends RESP commands, exactly like redis-cli would. Then it checks the replies. Nothing inside the server is mocked or called directly.

I start a separate process (instead of calling `Main.main` in the test JVM) because the server keeps its data in static fields. A fresh process per test class means every group starts with an empty database, and it lets the replication test run a master and a replica side by side.

Server logs from test runs go to `target/server-logs/` so they don't clutter the output.

## Running them

```bash
mvn test                                        # everything, about 30 seconds
mvn test -Dtest=ConcurrencyTest                 # one group
mvn test -Dtest='ReplicationTest#setIsReplicated'   # one test
mvn -q test                                     # only the PASS/SKIP lines (no summary at the end)
```

The end of a full run looks like this:

```
[WARNING] Tests run: 66, Failures: 0, Errors: 0, Skipped: 2
[INFO] BUILD SUCCESS
```

Maven prints `WARNING` instead of `INFO` only because 2 tests are skipped on purpose (they're the known bugs listed at the bottom).

## What each group checks

### BasicCommandsTest (12 tests)
The everyday stuff. `PING` and `ECHO`, `SET` then `GET`, overwriting a key, `GET` on a missing key returning nil, `INCR` creating a key at 1 and counting up, `INCR` on a word like "neg" returning an error, `TYPE` telling strings and streams apart, `KEYS *`, `INFO replication` saying "master", and an unknown command returning an error without killing the connection.

### ExpiryTest (3 tests)
`SET session abc PX 200` is readable straight away and gone after 400ms. A key without `PX` is still there later. Setting a key again without `PX` removes its old expiry.

### ListCommandsTest (6 tests)
`RPUSH` returns the new length, `LPUSH a b c` gives `c b a` (same as real Redis), `LRANGE` with normal, negative and out-of-range indexes, `LLEN` (0 for a list that doesn't exist), `LPOP` with and without a count, and `LPOP` on an empty list returning nil.

### StreamCommandsTest (7 tests)
`XADD` with an explicit ID, with `5-*` (server picks the sequence number), and with `*` (server generates the whole ID). `XADD` rejecting `0-0` and IDs that are equal to or lower than the last one. `XRANGE` with a range and with `-`/`+`. `XREAD` returning only entries after the given ID, and reading two streams in one call.

### TransactionTest (7 tests)
After `MULTI`, commands reply `QUEUED` and `EXEC` runs them all and returns every result. While one client has a transaction open, a second client can't see its queued `SET` until `EXEC`. Empty `EXEC`, `EXEC` and `DISCARD` without `MULTI` (errors), `DISCARD` throwing the queue away, and one failing command inside `EXEC` not stopping the rest.

### BlockingCommandsTest (6 tests + 1 known issue)
Each test gets its own fresh server here.
- `BLPOP` returns at once if the list already has something.
- `BLPOP` on an empty list waits. The test checks it's still waiting after 300ms, checks another client can still `PING` (so the waiting client isn't holding up the server), then pushes, and the waiter gets the item.
- `BLPOP` with a 0.3 second timeout returns nil, and not too early.
- `XREAD BLOCK 0` waits until another client does `XADD`, then returns that entry.
- `XREAD BLOCK` with `$` only returns entries added after the call started.
- `XREAD BLOCK 300` returns nil when nothing comes in.

### ConcurrencyTest (3 tests)
This is the one I'd show first. 16 clients connect at the same time and all start together.
- Each one runs `INCR hits` 1000 times. The final value has to be exactly 16000. If any two `INCR`s ever overlapped you'd lose updates and end up short.
- Each one runs `RPUSH` 1000 times. The list has to end with exactly 16000 items.
- A mix of `SET`, `KEYS *`, `RPUSH` and `LRANGE` from all 16 at once. The server must not crash or drop a connection.

Before the global lock was added, these failed: INCR ended at 15920 instead of 16000, RPUSH at 15940, and the mixed test crashed a connection. Now they pass every time.

### ReplicationTest (4 tests + 1 known issue)
Starts a master and a replica (`--replicaof "localhost <port>"`) as two processes.
- `INFO replication` says `role:master` on one and `role:slave` on the other.
- `SET` on the master shows up on the replica.
- 50 `SET`s in a row on the master, and the replica ends up with the last value.
- `WAIT 1 2000` on the master returns 1, meaning the replica confirmed it caught up.

### RdbLoadTest (5 tests)
The test writes a small RDB file byte by byte (header, database selector, two plain keys, one key that expires in an hour, one that expired a minute ago), then starts the server with `--dir` and `--dbfilename` pointing at it. It checks the plain keys load, the future-expiry key loads, the already-expired key comes back nil, `KEYS *` lists them, and `CONFIG GET dir` / `CONFIG GET dbfilename` return what the server was started with.

### AofTest (11 tests)
Every test here starts a server with `--appendonly yes` in its own temp folder, writes some data, kills the server, starts a new one on the same folder, and checks the data is back. Killing is `process.destroy()`, with no clean shutdown, so whatever survives really had to be in the file already.
- Strings and `INCR` counters come back, the last `SET` wins, and a failed `INCR` isn't saved.
- Lists come back in the right order after `RPUSH`, `LPUSH`, `LPOP`, `LPOP` with a count, and `BLPOP`.
- Stream entries keep their IDs, including `1-*` and `*` where the server picked the ID.
- `SET ... PX 1500` is saved as `PXAT`. The test waits until 1.5 seconds after the original `SET` (not after the restart) and checks the key is gone, which proves the countdown didn't start over.
- A key that expired while the server was down doesn't come back.
- A `MULTI`/`EXEC` with writes is saved wrapped in `MULTI` and `EXEC`, and comes back.
- The test writes a file by hand that ends in a half-written `SET`. The server loads the good part, skips the broken one, trims the file, and the next write lands cleanly after the good part.
- Same idea with a `MULTI` that never got its `EXEC`: that transaction is skipped.
- `--appendfsync always` and a custom `--appendfilename` work.
- `CONFIG GET` returns the three AOF settings.
- With `appendonly` off (the default) no file is created and data is gone after a restart.

## The 2 skipped tests

These are real bugs. I wrote the tests anyway and marked them `@Disabled` with the reason, so they show up as SKIP with an explanation instead of failing. When I fix the bug I delete the `@Disabled` line and the test becomes a normal one.

- **Two clients waiting in BLPOP each get one item** (BlockingCommandsTest). The server replies to whichever client is first in its waiting list, so with two waiters the wrong one can get the item.
- **INCR on the master shows up on the replica** (ReplicationTest). Only `SET` is sent to replicas right now.

## Showing it to someone

What I'd do, about 6 minutes:

1. Run `mvn test` and let it go. Each group starts with a `Running ...` line and every test prints one sentence saying what it checked, so it reads well on screen. Point at the summary at the end: 66 run, 0 failures, 2 skipped, BUILD SUCCESS.
2. Open `ConcurrencyTest.java` and explain the 16 x 1000 INCR test, then the "How it's built" part of the README for why one lock fixes it.
3. Run the blocking demo live with two redis-cli windows (it's in the README).
4. Show persistence live: start with `--appendonly yes`, `SET` a few things, Ctrl+C, start again, `GET` them. Then `cat appendonly.aof` so they can see it's just the commands.
5. Mention the 2 skipped tests and what they are. Being upfront about known bugs is better than hiding them.

If someone wants proof the concurrency test actually catches the bug, check out the commit before the thread-safety fix, copy `src/test` and `pom.xml` over, and run `mvn test -Dtest=ConcurrencyTest`. It fails.

# Redis Server in Java

A lightweight, Redis-compatible server implemented from scratch using **Java 17**, without external dependencies.

The goal of this project is to understand how Redis works internally by building its core functionality, including client-server communication, the RESP protocol, data storage, transactions, blocking commands, persistence, and primary-replica replication.

Rather than relying on an existing Redis library, the server handles incoming commands, parses the Redis Serialization Protocol (RESP), manages data in memory, and generates protocol-compliant responses.

## Overview

The server follows a simple client-server architecture:

- Accepts client connections over TCP.
- Parses incoming requests using the RESP protocol.
- Executes commands against shared in-memory data structures.
- Returns responses encoded in RESP.
- Supports primary-replica communication.
- Loads an RDB file during startup when configured.

Each client connection is handled by a separate thread, allowing multiple clients to interact with the server.

## Tech Stack

| Technology | Purpose |
|---|---|
| Java 17 | Core implementation |
| TCP Sockets | Client-server communication |
| RESP | Redis communication protocol |
| Maven | Project build and packaging |
| Redis CLI | Manual testing and interaction |

**Dependencies:** None. The implementation uses Java's standard library.

## Architecture

The application is organized around a straightforward request-processing pipeline.

### High-Level Architecture

```text
                 Redis Clients
                       |
                       | TCP Connection
                       |
                       v
                +--------------+
                |     Main     |
                |              |
                | Parse Config |
                | Load RDB     |
                | Accept       |
                | Connections  |
                +--------------+
                       |
                       v
                +--------------+
                | Client Thread|
                |              |
                | Utils        |
                | .handleClient|
                +--------------+
                       |
                       v
                +--------------+
                | RESPParser   |
                |              |
                | Parse Request|
                +--------------+
                       |
                       v
                +--------------+
                | Command      |
                | Dispatcher   |
                |              |
                | Switch       |
                +--------------+
                       |
                       v
                +--------------+
                | Shared State |
                |              |
                | Strings      |
                | Lists        |
                | Streams      |
                +--------------+
                       |
                       v
                +--------------+
                | RESP Response|
                +--------------+
                       |
                       v
                  Redis Client
```

### How a Request Is Processed

1. **Server startup:** `Main` reads the command-line arguments and initializes the server configuration.
2. **Connection handling:** The server accepts incoming TCP connections and creates a separate thread for each client.
3. **Request parsing:** `RESPParser.parseRESP` reads the incoming request and converts it into a structured representation.
4. **Command execution:** `Utils.handleClient` dispatches the parsed command using a switch statement.
5. **Data access:** The command interacts with the appropriate in-memory data structure.
6. **Response generation:** The server constructs a RESP response and writes it directly to the client's socket.

This process continues in a loop until the client connection is closed.

## Core Components

### 1. RESP Protocol

Redis uses the Redis Serialization Protocol (RESP) to communicate between clients and servers.

This implementation includes a RESP parser that reads client requests and extracts the command and its arguments.

The server also constructs RESP responses manually before sending them through the socket.

The parser tracks the number of bytes consumed while processing a request. This is particularly important for replication because the master uses byte offsets to track the replication stream.

### 2. In-Memory Data Storage

The server maintains its data using shared static data structures.

Currently, the implementation has three independent keyspaces:

| Data Type | Storage | Description |
|---|---|---|
| Strings | `Main.map` | Stores string values and their expiration timestamps |
| Lists | `Utils.rpushMap` | Stores list elements |
| Streams | `Main.streamMap` | Stores stream data |

**String expiration**

String entries contain an absolute expiration timestamp.

- `Long.MAX_VALUE` represents a key without an expiration.
- Expired keys are removed when accessed through `GET`.

**Important:** These keyspaces are currently independent. For example, `KEYS` only examines string keys, and `TYPE` does not currently recognize lists.

### 3. Command Processing

Command execution happens inside `Utils.handleClient`.

The incoming command name is converted to uppercase and dispatched through a switch statement.

Command-specific logic can also be extracted into dedicated handlers, such as `handleSetCommand`.

This makes it possible to reuse command execution logic across normal requests, transactions, and other parts of the server.

To introduce a new command:

1. Parse the incoming request.
2. Add its command name to the dispatcher.
3. Implement the command's execution logic.
4. Access or modify the appropriate data structure.
5. Construct the corresponding RESP response.

### 4. Transactions

The server implements basic transaction handling using client-specific state inside `handleClient`.

A transaction begins with `MULTI` and is executed using `EXEC`.

Currently, the transaction queue supports:

- `SET`
- `GET`
- `INCR`

After `MULTI`, supported commands are queued rather than executed immediately.

When `EXEC` is received, the queued commands are processed.

Other commands are not currently queued and execute immediately.

The command handlers are designed to be reusable. To add transaction support for another command, its handler must be integrated into both the transaction queueing logic and the `EXEC` execution logic.

### 5. Blocking Commands

The implementation includes blocking functionality for:

- `BLPOP`
- `XREAD BLOCK`

These commands wait for data to become available.

Currently, blocking is implemented through polling. The client thread periodically checks the shared data structures instead of waiting for a notification from another thread.

For `BLPOP`, waiting clients are tracked through a global `Utils.blocked` list.

When a list element becomes available, the implementation responds to the first registered waiter.

This is a basic implementation and still has limitations in waiter management and concurrency.

### 6. Primary-Replica Replication

The server supports a basic primary-replica architecture.

Replication is implemented across four main components:

- `ReplicaClient`
- `ReplicaConnection`
- `ReplicaAckWaiter`
- `Utils.handleClient`

**Replication workflow**

```text
             MASTER
                |
                |
         Replica Handshake
                |
                v
             REPLICA
                |
                | PING
                | REPLCONF
                | PSYNC
                |
                v
         Initial RDB Transfer
                |
                v
          Replication Stream
                |
                v
         Command Synchronization
                |
                v
          Replica State Update
```

**Replica initialization**

`ReplicaClient.connectToMaster` establishes a connection with the master and performs the following handshake:

1. `PING`
2. `REPLCONF`
3. `PSYNC`

After receiving the initial synchronization response, the replica skips the RDB payload by scanning for the first RESP array marker (`*`).

It then processes subsequent replication commands.

**Write propagation**

When a `SET` command executes on the master, `handleSetCommand` propagates the write to connected replicas.

The replica processes the incoming command using its own command dispatcher.

Currently, the replica-side dispatcher supports:

- `PING`
- `SET`
- `REPLCONF`

**Replication acknowledgments**

The implementation also includes `WAIT` and acknowledgment tracking.

The master sends `GETACK` requests to replicas and waits for their acknowledgment offsets.

`ReplicaAckWaiter` handles this process by checking the replica's tracked offsets and acknowledgment values.

The master maintains a replication offset using `Utils.master_offset`.

The offsets are calculated using `ParseResult.bytesConsumed`, making accurate RESP byte counting essential.

**Current replication limitations**

- Initial synchronization sends a hard-coded empty RDB file.
- Existing master data is not transferred during synchronization.
- Only `SET` writes are propagated.
- `PX` expiration information is not propagated.
- Additional replicated commands require changes to both the master-side propagation logic and replica-side command dispatcher.

### 7. RDB Persistence

The server accepts directory and database filename arguments during startup.

These arguments configure the location of the RDB file to load.

Example:

```bash
./your_program.sh --dir /path/to/dir --dbfilename dump.rdb
```

The RDB loading process is initiated during server startup.

## Getting Started

### Prerequisites

Make sure you have the following installed:

- Java 17 or later
- Maven
- Redis CLI (for testing)

### Clone the Repository

```bash
git clone https://github.com/Nitesh-neg/Nitesh-redis-java.git
cd Nitesh-redis-java
```

### Run as a Master

```bash
./your_program.sh --port 6379
```

The server starts listening on port `6379`.

### Run as a Replica

Start a master first:

```bash
./your_program.sh --port 6379
```

Then open another terminal and start a replica:

```bash
./your_program.sh --port 6380 --replicaof "localhost 6379"
```

**Note:** The host and port for `--replicaof` must be provided as a single quoted argument.

The replica must also receive its own `--port` argument.

### Load an RDB File

```bash
./your_program.sh --dir /path/to/dir --dbfilename dump.rdb
```

### Build Without Running

```bash
mvn -q -B package -Ddir=/tmp/codecrafters-build-redis-java
```

The build generates:

```text
/tmp/codecrafters-build-redis-java/codecrafters-redis.jar
```

**Note:** The `-Ddir` argument is required. The build configuration uses it as the output directory.

## Testing

There is currently no automated test suite or configured linter.

The implementation is tested manually by running the server and sending Redis commands through `redis-cli` or raw RESP requests using `nc`.

### Connect Using Redis CLI

For a master running on port `6379`:

```bash
redis-cli -p 6379
```

You can then interact with the server using supported Redis commands.

For example:

```redis
PING
SET name "Redis in Java"
GET name
INCR counter
```

For raw TCP testing:

```bash
nc localhost 6379
```

Commands can also be sent using manually constructed RESP requests.

### Build Validation

Run the Maven build to verify compilation:

```bash
mvn -q -B package -Ddir=/tmp/codecrafters-build-redis-java
```

## Known Limitations

This project is an ongoing implementation, and some behaviors are intentionally simplified.

| Area | Current Limitation |
|---|---|
| Thread safety | Shared static data structures have no synchronization or locking. |
| Key expiration | Expired string keys are removed only when accessed through `GET`. |
| Keyspaces | Strings, lists, and streams are stored independently. |
| `KEYS` | Only recognizes string keys. |
| `TYPE` | Does not recognize lists. |
| Transactions | Only `SET`, `GET`, and `INCR` are queued. |
| Blocking commands | Implemented using polling rather than notifications. |
| `BLPOP` | Successful waiters are not removed from `Utils.blocked`, potentially causing subsequent responses to reach the wrong client. |
| Replication | Initial synchronization does not transfer existing master data. |
| Replication | Only `SET` writes are propagated, and `PX` expiration is dropped. |
| RESP responses | Bulk-string lengths use Java's `String.length()` instead of UTF-8 byte length, causing invalid responses for non-ASCII values. |

These limitations are useful areas for further development, particularly around concurrency, protocol correctness, replication consistency, and data management.

## Project Structure

The implementation is organized around a small number of Java classes.

The main responsibilities are:

| Component | Responsibility |
|---|---|
| `Main` | Parses configuration, loads the RDB file, and initializes the server. |
| `Utils` | Handles client requests, dispatches commands, and manages shared utilities. |
| `RESPParser` | Parses incoming RESP requests. |
| `ReplicaClient` | Connects to the master and processes replication commands. |
| `ReplicaConnection` | Represents a connected replica on the master side. |
| `ReplicaAckWaiter` | Handles replication acknowledgment tracking for `WAIT`. |

## Design Decisions

A few implementation choices are worth highlighting:

**1. No external Redis libraries**

The protocol handling, command execution, and replication mechanisms are implemented directly in Java. This keeps the project focused on understanding the underlying concepts.

**2. Thread-per-client model**

Each client connection is handled by a separate thread. This provides a straightforward approach to handling multiple connections, although shared-state synchronization remains an area for improvement.

**3. RESP-based communication**

The server communicates using RESP rather than inventing a custom request-response format. This allows Redis-compatible clients and tools to communicate with the implementation.

**4. Shared in-memory state**

The current implementation uses static data structures to maintain state across client connections. This keeps data accessible to all client threads but introduces concurrency concerns.

**5. Replication through command propagation**

The master propagates supported writes to connected replicas. Replication offsets and acknowledgment tracking are used to support synchronization and the `WAIT` command.

## Future Improvements

Potential areas for further development include:

- Improve thread safety using appropriate synchronization mechanisms.
- Implement a unified keyspace across Redis data types.
- Improve key expiration and cleanup.
- Replace polling-based blocking commands with notification-based mechanisms.
- Fix blocking-client waiter management.
- Improve RESP handling for UTF-8 and binary-safe data.
- Implement complete initial synchronization with actual RDB data.
- Extend replication to support more write commands and preserve expiration information.
- Expand transaction support.
- Introduce automated tests for protocol parsing, command execution, and replication.

## What I Learned

Building this project has been an opportunity to explore several concepts that are important in backend and distributed systems development:

- TCP socket programming and client-server communication.
- Redis Serialization Protocol (RESP).
- Request parsing and command dispatching.
- In-memory data structures and key expiration.
- Multithreading and shared-state management.
- Transaction execution and command queuing.
- Blocking operations and concurrency.
- Primary-replica replication.
- Replication offsets and acknowledgment tracking.
- RDB-based data loading.

The main takeaway is understanding how a system like Redis works beyond its command-line interface, from receiving a network request to processing it and returning a response.

---

**Built with Java 17 | Redis-Compatible Server**

Built as part of the [CodeCrafters "Build Your Own Redis" challenge](https://codecrafters.io/challenges/redis).

# Java Redis

A Redis-inspired in-memory data store built from scratch using **Java**. This project focuses on understanding how Redis works internally, including TCP networking, RESP protocol parsing, command execution, data structures, concurrency, and persistence.

## Overview

Java Redis is a custom implementation of a Redis-compatible server that communicates with clients over TCP connections.

Instead of relying on an existing Redis server, the project implements core database functionality from scratch, covering the journey of a client command from network input to execution and response generation.

## Features

- **TCP Server:** Client-server communication using Java Socket API.
- **RESP Protocol:** Parsing and handling Redis Serialization Protocol messages.
- **Command Processing:** Modular command execution architecture.
- **Key-Value Storage:** In-memory data storage using Java collections.
- **Expiration & TTL:** Key expiration and time-to-live management.
- **Lists:** Redis-style list operations and blocking commands.
- **Streams:** Stream data structure with entry IDs and read operations.
- **Transactions:** Transaction command handling and command queuing.
- **RDB Persistence:** Snapshot-based database persistence.
- **AOF Persistence:** Append-only file based write persistence.
- **Concurrent Clients:** Handling multiple client connections.

## Tech Stack

| Technology | Purpose |
|---|---|
| Java 25 | Core implementation |
| Maven | Build and dependency management |
| Java Socket API | TCP networking |
| RESP | Client-server communication protocol |
| Java Collections | In-memory data structures |
| Multithreading | Concurrent client handling |

## Architecture

The server follows a modular architecture:

```text
Client
  |
  | TCP Connection
  v
Redis Server
  |
  v
RESP Parser
  |
  v
Command Handler
  |
  v
Data Store
  |
  +---- Key-Value Storage
  |
  +---- Lists
  |
  +---- Streams
  |
  +---- Expiration Management
  |
  +---- Persistence
         |
         +---- RDB
         |
         +---- AOF
```

## Getting Started

### Prerequisites

- Java 25 or later
- Maven
- Git

### Installation

Clone the repository:

```bash
git clone https://github.com/SudarshanAg31/java-redis.git
```

Navigate to the project directory:

```bash
cd java-redis
```

### Build the Project

```bash
mvn clean package
```

### Run the Server

Run the project using its launcher:

```bash
./your_program.sh
```

On Windows, use Git Bash to execute the shell script.

## Testing

The repository includes client-side testing utilities for testing server behavior.

You can use a Redis-compatible client such as `redis-cli` to interact with the server:

```bash
redis-cli -p 6379
```

Example commands:

```redis
PING
SET name Sudarshan
GET name
```

## Key Learning Outcomes

Through this project, I explored:

- TCP/IP networking and socket programming.
- Redis Serialization Protocol (RESP).
- Designing command-driven server architecture.
- Implementing data structures from scratch.
- Managing concurrent client connections.
- Key expiration and TTL mechanisms.
- Database persistence using RDB and AOF.
- Transaction and stream processing.
- Backend system design and memory management.

## Author

**Sudarshan Agrawal**

- GitHub: [@SudarshanAg31](https://github.com/SudarshanAg31)
- Project: [Java Redis](https://github.com/SudarshanAg31/java-redis)

---

*Built as a hands-on exploration of Redis internals and backend systems engineering.*

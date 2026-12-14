# RippleKV

A small Rust database that speaks a subset of Redis RESP2. It pairs an asynchronous TCP server with atomic transaction visibility and a checksummed append-only journal. Use it to explore what happens between receiving a command and acknowledging a durable write.

## Quick start

```sh
docker compose up --build -d
python smoke.py
```

The service listens on 127.0.0.1:6379. Use Python 3 for the included checks or open one interactive `redis-cli -2` connection and run these commands in sequence.

```text
MULTI
SET visits 40 EX 120
INCR visits
INCR visits
EXEC
GET visits
TTL visits
```

EXEC returns OK, 41 and 42 in order. GET returns 42 and the counter retains its expiry. Run `docker compose down` to stop. The named journal volume survives.

## Request path

```mermaid
flowchart LR
    A[TCP client] --> B[Tokio and RESP2 decoder]
    B --> C[Per-connection queue]
    C --> D[Blocking worker]
    D --> E[Shared read or exclusive commit]
    E --> F[DashMap]
    F --> G[Journal sync on writes]
    G --> H[Release lock and reply]
```

- **Wire format** — arrays of binary bulk strings. A buffered reader handles fragmented frames and pipelining. Invalid framing closes the connection. Unknown commands return errors.
- **Concurrency** — up to 128 active sockets. Multiple readers can proceed together. A writer holds an exclusive barrier through journal sync. This simplifies ordering and limits write throughput. No socket await holds the database lock.
- **Transactions** — MULTI queues commands per connection. DISCARD drops them. Invalid command names and arity poison the queue. EXEC applies valid commands without interleaving. Runtime errors appear in the reply array and other commands still run. Oversized batches restore prior values.
- **Persistence** — Compose sets AOF_PATH. Each write batch records final values and tombstones for affected keys in one length-prefixed JSON record with CRC32. Absolute expiry timestamps include downtime. Sync precedes acknowledgment. On a write failure the process exits, so a lost reply does not prove a write failed.
- **Recovery** — replay complete records, trim a short final frame, refuse bad checksums. The journal stores values in plaintext. Keep the volume private. One process per journal. Without AOF_PATH the server runs in memory.

## Commands

| Group | Supported |
| --- | --- |
| Connection | PING [message], ECHO message |
| Strings | SET key value [EX seconds or PX milliseconds], GET, INCR |
| Lifecycle | DEL, EXISTS, EXPIRE, TTL, PTTL |
| Transactions | MULTI, EXEC, DISCARD |

64 arguments and 1 MiB of payload per request. Transactions allow 128 commands and 1 MiB of queued payload. Replies are capped at 8 MiB per batch and durable changes at 4 MiB before serialization. Read timeout 60 s, write timeout 10 s.

## Reproduce the checks

```sh
docker build --progress=plain .
python smoke.py
python restart_test.py
python benchmark.py --clients 8 --count 250
```

The image build runs parser, TCP, contention, expiry, transaction and journal recovery tests. The restart test briefly interrupts the Compose service. The benchmark sends one outstanding INCR per client on distinct keys and verifies every reply.

A local Docker Desktop run with journal sync enabled verified **2,000 increments in 2.31 s** (865 ops/s, median 8.86 ms, p95 10.23 ms). Wall time includes setup and cleanup. These figures describe one loopback run with a Python client and depend heavily on storage and scheduling.

## Scope

For local development only. No authentication, TLS, replication, compaction, eviction, RESP3 or full Redis compatibility. The journal grows until manually managed and the 256 MiB Compose memory ceiling can terminate the service. Do not store sensitive data.

Design references include [CodeCrafters persistence](https://forum.codecrafters.io/t/new-extension-aof-persistence-redis/16029) and [Redis persistence policies](https://redis.io/docs/latest/operate/rc/databases/configuration/data-persistence/). This implementation journals state changes in its own format.

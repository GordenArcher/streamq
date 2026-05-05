# streamq

A lightweight, in-memory message broker with real-time WebSocket and SSE delivery, built in Go.

Built as a learning project to deeply understand pub/sub internals, Go concurrency primitives, and streaming protocols — not as a Kafka replacement.

---

## What it does

- **Topics** — create named channels that producers publish to and consumers subscribe from
- **Producers** — HTTP POST to publish a message; get back an offset and timestamp
- **Consumers** — subscribe via WebSocket or SSE; choose between broadcast or consumer group delivery
- **Consumer groups** — multiple consumers in a group split the message load (one message → one consumer); independent groups each get every message
- **Replay** — reconnecting consumers can resume from any retained offset
- **Retention** — configurable per-process message retention cap with ring-buffer eviction

---

## Architecture

```
                    ┌──────────────────────────────────────┐
                    │              Broker                  │
                    │                                      │
  POST /publish ───►│  topic.Publish(msg)                  │
                    │       │                              │
                    │       ├── append to MemoryLog        │
                    │       │       (assigns offset)       │
                    │       │                              │
                    │       └── fan-out to subscribers     │
                    │               │                      │
                    │     ┌─────────┴─────────┐            │
                    │     │                   │            │
                    │  ungrouped           grouped         │
                    │  (broadcast)      (round-robin       │
                    │  → ALL subs       → ONE sub          │
                    │                    per group)        │
                    └──────────────────────────────────────┘
                               │              │
                         WebSocket           SSE
                         delivery           delivery
                         goroutine          goroutine
```

### Package layout

| Package | Responsibility |
|---------|---------------|
| `config` | Load `.env` via godenv, validate at startup |
| `broker` | Topic registry, publish, fan-out, consumer group state |
| `store` | Append-only in-memory log with offset tracking and ring-buffer eviction |
| `delivery` | WebSocket and SSE long-lived connection handlers |
| `api` | HTTP handlers, route registration, JSON envelope |
| `middleware` | Request logger |

---

## Key design decisions

### Why channels for fan-out instead of callbacks?

Each subscriber is represented by a **buffered channel** (`chan Message`). When a message is published, the broker sends it into each subscriber's channel. The delivery goroutine (one per connection) is blocked in a `select` reading from that channel.

This means:
- The broker never waits for a slow network write, the channel buffer absorbs bursts
- Closing a channel is the clean signal to a delivery goroutine to stop, no extra signalling mechanism needed
- The broker and delivery layer share zero mutable state

### Why SSE and WebSocket instead of just one?

- **SSE** is unidirectional (server → client), works through HTTP proxies, and has built-in browser reconnect via `Last-Event-ID`. Best for read-only consumers: dashboards, analytics, log tails.
- **WebSocket** is full-duplex. When you add explicit acknowledgements or client-side flow control, you need it. Supporting both now means consumers can choose the right protocol for their use case.

### Why `net/http` stdlib instead of Gin?

Go 1.22 added method-based routing and path parameters to `ServeMux`, which covers everything streamq needs. Using the stdlib means one fewer dependency and a deeper understanding of how middleware chains and handler registration actually work which every Go web framework builds on anyway.

### Why base64-encoded payloads?

`Message.Payload` is `[]byte`. When marshalled to JSON, Go automatically encodes `[]byte` as base64. This means:
- Producers can send arbitrary binary data (Protobuf, images) through a JSON API
- The broker never inspects or transforms payload bytes
- A future binary protocol (WebSocket binary frames) can carry the same bytes without re-encoding

### Backpressure: drop vs block

When a subscriber's channel buffer fills (slow consumer), the broker **drops the message for that subscriber** rather than blocking. This is an explicit tradeoff:

- **Blocking** would make one slow consumer degrade the entire fan-out, all other subscribers would stop receiving until the slow one drains.
- **Dropping** keeps the broker responsive. Slow subscribers are a consumer-side problem; the broker signals this via metrics (not yet implemented in v1).

### Consumer group offsets: commit-only-forward

`ConsumerGroupRegistry.Commit()` silently ignores commits that would lower the stored offset. A consumer could send a stale offset due to a bug or race; ignoring it prevents accidentally re-delivering messages that were already processed.

---

## Getting started

### Run locally (Go installed)

```bash
git clone https://github.com/GordenArcher/streamq
cd streamq
go mod tidy
go run main.go
```

### Run with Docker

```bash
docker compose up --build
```

### Run with demo producer (publishes a message every 2s)

```bash
docker compose --profile demo up --build
```

---

## API reference

### Topics

| Method | Route | Description |
|--------|-------|-------------|
| `POST` | `/topics` | Create a topic |
| `GET` | `/topics` | List all topics with stats |
| `GET` | `/topics/:name` | Get a single topic's stats |
| `DELETE` | `/topics/:name` | Delete a topic, disconnect all subscribers |

**Create a topic**
```bash
curl -X POST localhost:8080/topics \
  -H 'Content-Type: application/json' \
  -d '{"name": "payments"}'
```

### Publishing

| Method | Route | Description |
|--------|-------|-------------|
| `POST` | `/topics/:name/publish` | Publish a message |

Payload must be base64-encoded. Returns the assigned offset.

```bash
# Encode your payload first
PAYLOAD=$(echo -n '{"amount":100,"currency":"GHS"}' | base64)

curl -X POST localhost:8080/topics/payments/publish \
  -H 'Content-Type: application/json' \
  -d "{\"payload\": \"$PAYLOAD\"}"

# Response
{
  "status": "success",
  "data": {
    "offset": 0,
    "topic": "payments",
    "timestamp": "2025-01-01T00:00:00Z"
  }
}
```

### Subscribing

| Method | Route | Description |
|--------|-------|-------------|
| `GET` | `/topics/:name/subscribe/sse` | SSE subscription |
| `GET` | `/topics/:name/subscribe/ws` | WebSocket subscription |

**Query parameters**

| Param | Default | Description |
|-------|---------|-------------|
| `group` | _(none)_ | Consumer group ID. Omit for broadcast. |
| `from_offset` | _(tail)_ | Replay from this absolute offset. Pass `0` for full history. |

**SSE — browser or curl**
```bash
# Subscribe from tail (live messages only)
curl -N localhost:8080/topics/payments/subscribe/sse

# Subscribe from beginning of retained history
curl -N "localhost:8080/topics/payments/subscribe/sse?from_offset=0"

# Subscribe as part of a consumer group
curl -N "localhost:8080/topics/payments/subscribe/sse?group=billing&from_offset=0"
```

**SSE event format**
```
id: 42
data: {"id":"42","offset":42,"topic":"payments","payload":"eyJhbW91bnQiOjEwMH0=","timestamp":"..."}

```

**WebSocket — wscat**
```bash
npm install -g wscat

# Connect
wscat -c "ws://localhost:8080/topics/payments/subscribe/ws?group=billing"

# Messages arrive as JSON frames — same structure as SSE data field
```

---

## Running tests

```bash
# All tests
go test ./...

# With race detector (recommended — tests concurrency logic)
go test ./... -race

# Verbose output
go test ./... -race -v

# Specific package
go test ./store/... -race -v
go test ./broker/... -race -v
```

### What's tested

| Package | Test coverage |
|---------|--------------|
| `store` | Sequential offsets, ring-buffer eviction, offset accounting after eviction, Since() edge cases, concurrent reads/writes |
| `broker/topic` | Subscribe replay, tail start, Unsubscribe channel close, broadcast fan-out, consumer group delivery, group + ungrouped coexistence, concurrent publish/subscribe |
| `broker/consumer_group` | Unknown group sentinel, commit/read, monotonic advance, topic isolation, PurgeTopic, concurrent access |

---

## Configuration

All config is loaded from `.env` via [godenv](https://github.com/GordenArcher/godenv).

| Variable | Default | Description |
|----------|---------|-------------|
| `SERVER_PORT` | `8080` | TCP port to listen on |
| `MAX_MESSAGE_RETENTION` | `1000` | Max messages per topic before eviction |
| `LOG_LEVEL` | `info` | Log verbosity: `debug`, `info`, `warn`, `error` |

---

## Roadmap

- [ ] Disk-backed message log (WAL / BoltDB)
- [ ] Explicit consumer acknowledgements over WebSocket
- [ ] Per-topic retention policies (TTL-based, not just count-based)
- [ ] Prometheus metrics endpoint (`/metrics`)
- [ ] Partitions + parallel consumer groups
- [ ] Go SDK, Python SDK, JavaScript SDK

---

## Built with

- [Go 1.22](https://go.dev) — stdlib `net/http` for routing
- [gorilla/websocket](https://github.com/gorilla/websocket) — WebSocket upgrade and framing
- [godenv](https://github.com/GordenArcher/godenv) — zero-dependency env loader

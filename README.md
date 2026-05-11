# qstream

A persistent message queue with SQS-inspired semantics, built on a Write-Ahead Log.

```
  Producers                    qstream                       Consumers
  ─────────                    ───────                       ─────────

  ┌──────────┐                                             ┌──────────┐
  │ service A│─── send(msg, priority=9) ──────────────►   │worker-1  │
  └──────────┘                                             └──────────┘
                    ┌─────────────────────────────┐
  ┌──────────┐      │   Priority Heap             │        ┌──────────┐
  │ service B│─────►│                             │───────►│worker-2  │
  └──────────┘      │   [p=9] ──► [p=7] ──► [p=5]│        └──────────┘
                    │                             │
  ┌──────────┐      │   Inflight (visibility      │        ┌──────────┐
  │ service C│─────►│   timeout window)           │───────►│worker-3  │
  └──────────┘      │   ┌──────────────────────┐  │        └──────────┘
                    │   │msg_A  visible_at=T+30 │  │
                    │   │msg_B  visible_at=T+30 │  │   ack(receipt_handle)
                    │   └──────────────────────┘  │   nack() -> requeue / DLQ
                    └─────────────┬───────────────┘
                                  │
                    ┌─────────────▼───────────────┐
                    │   Write-Ahead Log (WAL)      │
                    │                             │
                    │   seg_000000.wal            │
                    │   [MAGIC][CRC32][TS][LEN]   │
                    │   [ENQUEUE {"op":"ENQUEUE"} ]│
                    │   [ACK    {"op":"ACK"}      ]│
                    │   [REQUEUE{"op":"REQUEUE"}  ]│
                    │                             │
                    │   On crash: replay WAL      │
                    │   to restore all unacked    │
                    │   messages                  │
                    └─────────────────────────────┘
```

## What it implements

- **At-least-once delivery** — messages not acked within the visibility window are redelivered
- **Visibility timeouts** — message hidden from other consumers while being processed (like SQS)
- **Dead-letter queue** — after `max_receive_count` failures, message is promoted to a DLQ for inspection
- **Priority queues** — 0–9 priority levels; higher-priority messages are always delivered first
- **Message deduplication** — 5-minute idempotency window prevents duplicate enqueues
- **Delay queues** — messages become visible only after a specified delay
- **Batch operations** — receive up to N messages in a single call
- **Long polling** — blocks up to `wait_seconds` before returning an empty response
- **WAL durability** — all mutations are fsync'd before returning; crash recovery replays the log
- **Segment rotation** — WAL automatically rotates to new segments at 64 MiB

## Quick start

```bash
pip install -r requirements.txt

# Run server
python server.py

# Run tests
pytest tests/ --asyncio-mode=auto -v
```

## HTTP API

```
POST   /queues                  Create a queue
GET    /queues                  List queues + metrics
GET    /queues/{name}/metrics   Queue depth, inflight, counters

POST   /queues/{name}/messages           Send message(s)
GET    /queues/{name}/messages           Receive (long poll)
DELETE /queues/{name}/messages/{receipt} ACK
POST   /queues/{name}/messages/{receipt}/nack
PATCH  /queues/{name}/messages/{receipt} Change visibility timeout
```

### Create a queue with DLQ

```json
POST /queues
{
  "name": "orders",
  "visibility_timeout": 30,
  "max_receive_count": 5,
  "dlq": "orders-dlq"
}
```

### Send a priority message

```json
POST /queues/orders/messages
{
  "body": { "order_id": "abc123", "total": 49.99 },
  "priority": 9,
  "delay_seconds": 0,
  "dedup_id": "order-abc123"
}
```

### Receive and ack

```
GET /queues/orders/messages?max_messages=5&wait_seconds=5&consumer=worker-1

DELETE /queues/orders/messages/{receipt_handle}
```

## Delivery semantics

| Scenario | Behavior |
|----------|----------|
| Worker crashes mid-processing | Visibility timeout expires; message requeued |
| Worker finishes successfully | `ack()` permanently removes message |
| Worker determines message is bad | `nack(requeue=True)` — requeue with optional delay |
| Message fails N times | Promoted to DLQ after `max_receive_count` |
| Duplicate producer send | `dedup_id` prevents re-enqueue within 5 min |
| Server crash | WAL replay restores all unacked messages on restart |

## WAL record format

```
┌────────┬────────┬────────────────────┬────────────────┬─────────────────┐
│ MAGIC  │ CRC32  │ timestamp_ns (8B)  │ payload_len    │ payload (JSON)  │
│ "QWAL" │ (4B)   │                    │ (4B)           │                 │
└────────┴────────┴────────────────────┴────────────────┴─────────────────┘
```

Each record is CRC32-verified on replay. Partial records at the tail (from a crash mid-write) are detected and discarded.

## Architecture

| Component | File | Responsibility |
|-----------|------|---------------|
| `WAL` / `WALSegment` | `wal.py` | Durable append-only log with CRC32, segmentation |
| `Queue` | `queue.py` | Priority heap, visibility, DLQ, dedup, WAL integration |
| `QStreamServer` | `server.py` | HTTP API, queue registry |

## Comparison with Amazon SQS

| Feature | qstream | SQS Standard |
|---------|---------|--------------|
| At-least-once delivery | Yes | Yes |
| Visibility timeout | Yes | Yes |
| Dead-letter queue | Yes | Yes |
| Message deduplication | Yes (5 min) | Yes (FIFO only, 5 min) |
| Priority queues | Yes (0-9) | No |
| Long polling | Yes | Yes (up to 20s) |
| Delay queues | Yes | Yes |
| Persistence | WAL (local) | Multi-AZ replicated |
| Max message size | RAM-limited | 256 KB |

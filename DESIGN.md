# litemq design sketch

The target is an embedded, at-least-once queue with the useful part of the
SQS/pgmq model: delayed sends, visibility timeouts, acknowledgements, retries,
archiving, and basic metrics.

## Three viable storage shapes

### 1. One shared messages table (implemented in this spike)

All logical queues share one indexed table. Queue creation is just the first
insert of a new queue name. A claim is one atomic statement:

```sql
UPDATE litemq_messages
SET visible_at = ?, read_count = read_count + 1
WHERE id = (
  SELECT id FROM litemq_messages
  WHERE queue = ? AND archived_at IS NULL AND visible_at <= ?
  ORDER BY id LIMIT 1
)
RETURNING *;
```

This is the best default for an embedded library. It avoids table-name quoting,
runtime DDL, and schema growth. The tradeoff is that all queues share the same
SQLite writer lock and B-tree.

### 2. A table per queue (closest to pgmq)

This gives each queue its own indexes and makes dropping/purging one queue very
cheap. It also creates runtime DDL coordination, unbounded schema objects, and
more migration work. Crucially, it does **not** provide parallel writers:
SQLite still has one writer per database file. It is mainly attractive when
queues have very different retention policies.

### 3. A database file per queue

This is the only shape here that allows truly independent SQLite writers. It
also makes moving, backing up, or deleting a queue simple. In exchange, global
metrics and transactions disappear, connection/file counts grow, and dynamic
queue discovery becomes an application concern. This is worth considering for
a broker process with a small, bounded number of hot queues.

## WAL and concurrency

WAL mode is enabled whenever `LiteMq` opens the database. It allows readers to
continue while a writer commits, but SQLite still serializes writers. A busy
timeout absorbs short writer contention; short, single-statement queue
operations keep that contention bounded. `synchronous=NORMAL` is the default
and can be changed to `FULL` when surviving power loss matters more than write
latency.

`UPDATE ... RETURNING` makes claiming atomic without a read-then-write race.
Every claim increments `read_count`; `(message_id, read_count)` is the receipt.
That means an acknowledgement from an expired lease cannot delete a newer
worker's delivery.

## Semantics and next experiments

- Delivery is at-least-once; handlers must be idempotent.
- `nack` accepts a new visibility timeout, leaving retry and exponential
  backoff policy in userland. A zero timeout makes the retry immediate.
- Ordering is oldest *visible* message first, not strict FIFO across delays.
- Archiving currently leaves rows in the main table behind a partial index.
  High-volume deployments should move archived rows to a separate table or
  periodically export and delete them.
- A broker process could add long polling via an in-process `Notify`, while
  cross-process producers would still require polling or a side-channel.
- Batch sends and receipt mutations use short transactions, amortizing WAL
  commits without hitting SQLite's parameter limit. Batch reads claim all rows
  in one `UPDATE ... RETURNING`; callers should keep batches modest so the sole
  writer remains available to other consumers and producers.
- Production hardening should add schema versioning, retention/purge APIs,
  queue-name limits, payload limits, and WAL checkpoint observability.

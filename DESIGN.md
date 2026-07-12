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
  ORDER BY visible_at, id LIMIT 1
)
RETURNING *;
```

This is the best default for an embedded library. It avoids table-name quoting,
runtime DDL, and schema growth. The tradeoff is that all queues share the same
SQLite writer lock and B-tree.

### 2. A table per queue (closest to pgmq)

This gives each queue its own indexes and makes dropping/purging one queue very
cheap. It also creates runtime DDL coordination, unbounded schema objects, and
more schema-management work. Crucially, it does **not** provide parallel writers:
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
latency. Automatic checkpoint cadence is configurable, and callers can request
a passive checkpoint to observe WAL progress without waiting on readers.
The default pool has four connections: enough for read-only overlap without
encouraging excessive writer contention. Writer-heavy users should scale batch
size before increasing the pool.

`UPDATE ... RETURNING` makes claiming atomic without a read-then-write race.
Every claim increments `read_count`; `(message_id, read_count)` is the receipt.
That means an acknowledgement from an expired lease cannot delete a newer
worker's delivery.

## Semantics and next experiments

- Delivery is at-least-once; handlers must be idempotent.
- Sends may carry an idempotency key scoped to their logical queue. The first
  accepted send records its message ID for `Config::idempotency_window` (24
  hours by default); duplicates are no-ops that return that original ID. The
  window does not slide on duplicates, acknowledged messages remain suppressed
  until it expires, and an expired key may enqueue a new message. Expired
  ledger entries are removed by subsequent keyed sends.
- `nack` accepts a new visibility timeout, leaving retry and exponential
  backoff policy in userland. A zero timeout makes the retry immediate.
- Ordering is earliest scheduled *visible* message first, with `id` breaking
  ties. This matches the `(queue, visible_at, id)` active index exactly and
  avoids sorting the visible backlog during every claim. It is not strict FIFO
  across delays or retries.
- Archived rows have a small partial queue index, so metrics never scan
  unrelated queues.
- Archiving leaves rows in the main table but removes them from the active
  indexes. High-volume deployments should periodically export and delete them;
  `storage_metrics` reports allocated and reusable pages.
- A broker process could add long polling via an in-process `Notify`, while
  cross-process producers would still require polling or a side-channel.
- Batch sends and receipt mutations use set-based statements inside one short
  transaction. Internally they are chunked below SQLite's portable parameter
  limit. `Config::max_batch_size` bounds every public batch operation so one
  caller cannot monopolize the sole writer; 100-1,000 is the useful range for
  small payloads in the included benchmark.
- `metrics` uses three indexable scalar counts rather than aggregating over the
  full table. This keeps a cold queue cheap even when other queues are large.
- Further hardening should add retention/purge APIs, queue-name limits, and
  payload limits.

## Performance smoke test

Run `cargo run --release --example benchmark` to measure single and batched
sends, batch-size scaling, and metrics selectivity on the current machine. The
numbers are intentionally informational rather than assertions: filesystem,
SQLite build, durability mode, and payload size all materially affect them.

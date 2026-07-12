//! A small, WAL-backed, SQS-like message queue for SQLite.
//!
//! Delivery is at-least-once. Reading a message leases it for a visibility
//! timeout; failure to acknowledge it makes it eligible for delivery again.

use std::{
    fmt,
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use sqlx::{
    Row, SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
};

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS litemq_messages (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    queue       TEXT NOT NULL,
    payload     TEXT NOT NULL,
    enqueued_at INTEGER NOT NULL,
    visible_at  INTEGER NOT NULL,
    read_count  INTEGER NOT NULL DEFAULT 0 CHECK (read_count >= 0),
    archived_at INTEGER
) STRICT;

CREATE INDEX IF NOT EXISTS litemq_visible
    ON litemq_messages(queue, visible_at, id)
    WHERE archived_at IS NULL;
"#;

/// Connection and durability settings for a queue database.
#[derive(Clone, Debug)]
pub struct Config {
    /// Maximum number of SQLite connections. SQLite still permits one writer.
    pub max_connections: u32,
    /// How long SQLite waits for the WAL writer lock instead of returning busy.
    pub busy_timeout: Duration,
    /// `NORMAL` is the usual WAL tradeoff: durable across process crashes, but
    /// the most recent transaction may be lost on an OS/power failure.
    pub synchronous: SqliteSynchronous,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_connections: 8,
            busy_timeout: Duration::from_secs(5),
            synchronous: SqliteSynchronous::Normal,
        }
    }
}

/// A message and the receipt for its current lease.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Message {
    pub id: i64,
    pub queue: String,
    pub payload: String,
    pub enqueued_at_ms: i64,
    pub visible_at_ms: i64,
    pub read_count: i64,
}

impl Message {
    /// The lease generation used to reject stale acknowledgements.
    pub fn receipt(&self) -> Receipt {
        Receipt {
            message_id: self.id,
            read_count: self.read_count,
        }
    }
}

/// Identifies one particular delivery attempt, not just a message.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Receipt {
    pub message_id: i64,
    pub read_count: i64,
}

#[derive(Debug)]
pub enum Error {
    Sqlx(sqlx::Error),
    DurationOutOfRange,
    BatchSizeOutOfRange,
    ClockBeforeUnixEpoch,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sqlx(error) => write!(f, "SQLite error: {error}"),
            Self::DurationOutOfRange => f.write_str("duration does not fit in SQLite milliseconds"),
            Self::BatchSizeOutOfRange => f.write_str("batch size does not fit in SQLite"),
            Self::ClockBeforeUnixEpoch => f.write_str("system clock is before the Unix epoch"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sqlx(error) => Some(error),
            _ => None,
        }
    }
}

impl From<sqlx::Error> for Error {
    fn from(value: sqlx::Error) -> Self {
        Self::Sqlx(value)
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// A cloneable handle to a SQLite-backed queue database.
#[derive(Clone, Debug)]
pub struct LiteMq {
    pool: SqlitePool,
}

impl LiteMq {
    pub async fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_config(path, Config::default()).await
    }

    pub async fn open_with_config(path: impl AsRef<Path>, config: Config) -> Result<Self> {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(config.synchronous)
            .busy_timeout(config.busy_timeout)
            .foreign_keys(true);

        let pool = SqlitePoolOptions::new()
            .max_connections(config.max_connections)
            .connect_with(options)
            .await?;

        // WAL mode is persistent for a database file. Running schema setup as
        // one batch also makes two racing initializers safe and idempotent.
        sqlx::raw_sql(SCHEMA).execute(&pool).await?;
        Ok(Self { pool })
    }

    /// Enqueue a payload, optionally delaying its first delivery.
    pub async fn send(&self, queue: &str, payload: &str, delay: Duration) -> Result<i64> {
        let now = now_ms()?;
        let visible_at = add_duration(now, delay)?;
        let result = sqlx::query(
            "INSERT INTO litemq_messages(queue, payload, enqueued_at, visible_at) \
             VALUES (?, ?, ?, ?)",
        )
        .bind(queue)
        .bind(payload)
        .bind(now)
        .bind(visible_at)
        .execute(&self.pool)
        .await?;
        Ok(result.last_insert_rowid())
    }

    /// Enqueue payloads atomically with one WAL commit.
    ///
    /// Every message receives the same delay and enqueue timestamp. An empty
    /// slice is a no-op. Returned IDs correspond to `payloads` in order.
    pub async fn send_batch<S>(
        &self,
        queue: &str,
        payloads: &[S],
        delay: Duration,
    ) -> Result<Vec<i64>>
    where
        S: AsRef<str>,
    {
        if payloads.is_empty() {
            return Ok(Vec::new());
        }

        let now = now_ms()?;
        let visible_at = add_duration(now, delay)?;
        let mut transaction = self.pool.begin().await?;
        let mut ids = Vec::with_capacity(payloads.len());

        // SQLx caches this statement on the connection. Separate inserts avoid
        // SQLite's variable limit while the transaction provides the important
        // batching win: one WAL commit/sync.
        for payload in payloads {
            let result = sqlx::query(
                "INSERT INTO litemq_messages(queue, payload, enqueued_at, visible_at) \
                 VALUES (?, ?, ?, ?)",
            )
            .bind(queue)
            .bind(payload.as_ref())
            .bind(now)
            .bind(visible_at)
            .execute(&mut *transaction)
            .await?;
            ids.push(result.last_insert_rowid());
        }

        transaction.commit().await?;
        Ok(ids)
    }

    /// Atomically claim the oldest currently visible message.
    ///
    /// The single `UPDATE ... RETURNING` statement is the transaction boundary.
    /// Concurrent writers serialize in SQLite, then re-evaluate the subquery,
    /// so they cannot receive the same delivery generation.
    pub async fn read(&self, queue: &str, visibility_timeout: Duration) -> Result<Option<Message>> {
        Ok(self.read_batch(queue, visibility_timeout, 1).await?.pop())
    }

    /// Atomically claim up to `max_messages` of the oldest visible messages.
    ///
    /// SQLite does not guarantee `RETURNING` order, so results are explicitly
    /// sorted by message ID.
    pub async fn read_batch(
        &self,
        queue: &str,
        visibility_timeout: Duration,
        max_messages: usize,
    ) -> Result<Vec<Message>> {
        if max_messages == 0 {
            return Ok(Vec::new());
        }

        let now = now_ms()?;
        let next_visible_at = add_duration(now, visibility_timeout)?;
        let limit = i64::try_from(max_messages).map_err(|_| Error::BatchSizeOutOfRange)?;
        let rows = sqlx::query(
            r#"
            UPDATE litemq_messages
               SET visible_at = ?, read_count = read_count + 1
             WHERE id IN (
                 SELECT id
                   FROM litemq_messages
                  WHERE queue = ? AND archived_at IS NULL AND visible_at <= ?
                  ORDER BY id
                  LIMIT ?
             )
            RETURNING id, queue, payload, enqueued_at, visible_at, read_count
            "#,
        )
        .bind(next_visible_at)
        .bind(queue)
        .bind(now)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;

        let mut messages: Vec<_> = rows.into_iter().map(message_from_row).collect();
        messages.sort_unstable_by_key(|message| message.id);
        Ok(messages)
    }

    /// Delete a message only if the receipt still owns its current lease.
    pub async fn ack(&self, receipt: Receipt) -> Result<bool> {
        Ok(self.ack_batch(&[receipt]).await? == 1)
    }

    /// Acknowledge receipts atomically with one WAL commit.
    ///
    /// The count can be smaller than the input when receipts are stale or
    /// duplicated.
    pub async fn ack_batch(&self, receipts: &[Receipt]) -> Result<usize> {
        if receipts.is_empty() {
            return Ok(0);
        }

        let mut transaction = self.pool.begin().await?;
        let mut acknowledged = 0;
        for receipt in receipts {
            let result = sqlx::query(
                "DELETE FROM litemq_messages \
                 WHERE id = ? AND read_count = ? AND archived_at IS NULL",
            )
            .bind(receipt.message_id)
            .bind(receipt.read_count)
            .execute(&mut *transaction)
            .await?;
            acknowledged += result.rows_affected() as usize;
        }
        transaction.commit().await?;
        Ok(acknowledged)
    }

    /// Release a currently leased message after a new visibility timeout.
    ///
    /// Pass [`Duration::ZERO`] for an immediate retry, or compute a delay in
    /// userland to implement policies such as exponential backoff.
    pub async fn nack(&self, receipt: Receipt, visibility_timeout: Duration) -> Result<bool> {
        Ok(self.nack_batch(&[receipt], visibility_timeout).await? == 1)
    }

    /// Release receipts after a shared visibility timeout with one WAL commit.
    pub async fn nack_batch(
        &self,
        receipts: &[Receipt],
        visibility_timeout: Duration,
    ) -> Result<usize> {
        if receipts.is_empty() {
            return Ok(0);
        }

        let visible_at = add_duration(now_ms()?, visibility_timeout)?;
        let mut transaction = self.pool.begin().await?;
        let mut released = 0;
        for receipt in receipts {
            let result = sqlx::query(
                "UPDATE litemq_messages SET visible_at = ? \
                 WHERE id = ? AND read_count = ? AND archived_at IS NULL",
            )
            .bind(visible_at)
            .bind(receipt.message_id)
            .bind(receipt.read_count)
            .execute(&mut *transaction)
            .await?;
            released += result.rows_affected() as usize;
        }
        transaction.commit().await?;
        Ok(released)
    }

    /// Retain a message for inspection while removing it from delivery.
    pub async fn archive(&self, receipt: Receipt) -> Result<bool> {
        Ok(self.archive_batch(&[receipt]).await? == 1)
    }

    /// Archive receipts atomically with one WAL commit.
    pub async fn archive_batch(&self, receipts: &[Receipt]) -> Result<usize> {
        if receipts.is_empty() {
            return Ok(0);
        }

        let archived_at = now_ms()?;
        let mut transaction = self.pool.begin().await?;
        let mut archived = 0;
        for receipt in receipts {
            let result = sqlx::query(
                "UPDATE litemq_messages SET archived_at = ? \
                 WHERE id = ? AND read_count = ? AND archived_at IS NULL",
            )
            .bind(archived_at)
            .bind(receipt.message_id)
            .bind(receipt.read_count)
            .execute(&mut *transaction)
            .await?;
            archived += result.rows_affected() as usize;
        }
        transaction.commit().await?;
        Ok(archived)
    }

    /// Number of visible, delayed/leased, and archived rows for a queue.
    pub async fn metrics(&self, queue: &str) -> Result<Metrics> {
        let now = now_ms()?;
        let row = sqlx::query(
            r#"
            SELECT
                count(*) FILTER (WHERE archived_at IS NULL AND visible_at <= ?) AS visible,
                count(*) FILTER (WHERE archived_at IS NULL AND visible_at > ?) AS hidden,
                count(*) FILTER (WHERE archived_at IS NOT NULL) AS archived
              FROM litemq_messages
             WHERE queue = ?
            "#,
        )
        .bind(now)
        .bind(now)
        .bind(queue)
        .fetch_one(&self.pool)
        .await?;
        Ok(Metrics {
            visible: row.get("visible"),
            hidden: row.get("hidden"),
            archived: row.get("archived"),
        })
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Metrics {
    pub visible: i64,
    pub hidden: i64,
    pub archived: i64,
}

fn message_from_row(row: sqlx::sqlite::SqliteRow) -> Message {
    Message {
        id: row.get("id"),
        queue: row.get("queue"),
        payload: row.get("payload"),
        enqueued_at_ms: row.get("enqueued_at"),
        visible_at_ms: row.get("visible_at"),
        read_count: row.get("read_count"),
    }
}

fn now_ms() -> Result<i64> {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::ClockBeforeUnixEpoch)?
        .as_millis();
    i64::try_from(millis).map_err(|_| Error::DurationOutOfRange)
}

fn add_duration(timestamp_ms: i64, duration: Duration) -> Result<i64> {
    let millis = i64::try_from(duration.as_millis()).map_err(|_| Error::DurationOutOfRange)?;
    timestamp_ms
        .checked_add(millis)
        .ok_or(Error::DurationOutOfRange)
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, sync::Arc};

    use tempfile::TempDir;
    use tokio::sync::Mutex;

    use super::*;

    async fn queue() -> (TempDir, LiteMq) {
        let dir = tempfile::tempdir().unwrap();
        let queue = LiteMq::open(dir.path().join("queue.db")).await.unwrap();
        (dir, queue)
    }

    #[tokio::test]
    async fn enables_wal_mode() {
        let (_dir, mq) = queue().await;
        let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(mq.pool())
            .await
            .unwrap();
        assert_eq!(mode, "wal");
    }

    #[tokio::test]
    async fn send_read_and_ack() {
        let (_dir, mq) = queue().await;
        let id = mq
            .send("jobs", r#"{"task":"email"}"#, Duration::ZERO)
            .await
            .unwrap();

        let message = mq
            .read("jobs", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(message.id, id);
        assert_eq!(message.read_count, 1);
        assert!(
            mq.read("jobs", Duration::from_secs(30))
                .await
                .unwrap()
                .is_none()
        );
        assert!(mq.ack(message.receipt()).await.unwrap());
        assert_eq!(mq.metrics("jobs").await.unwrap().visible, 0);
    }

    #[tokio::test]
    async fn stale_receipt_cannot_ack_a_new_delivery() {
        let (_dir, mq) = queue().await;
        mq.send("jobs", "payload", Duration::ZERO).await.unwrap();

        let first = mq.read("jobs", Duration::ZERO).await.unwrap().unwrap();
        let second = mq
            .read("jobs", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.id, second.id);
        assert_eq!(second.read_count, 2);
        assert!(!mq.ack(first.receipt()).await.unwrap());
        assert!(mq.ack(second.receipt()).await.unwrap());
    }

    #[tokio::test]
    async fn nack_sets_a_new_visibility_timeout() {
        let (_dir, mq) = queue().await;
        mq.send("jobs", "retry me", Duration::ZERO).await.unwrap();

        let message = mq
            .read("jobs", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert!(
            mq.nack(message.receipt(), Duration::from_secs(60))
                .await
                .unwrap()
        );

        assert!(mq.read("jobs", Duration::ZERO).await.unwrap().is_none());
        assert_eq!(
            mq.metrics("jobs").await.unwrap(),
            Metrics {
                visible: 0,
                hidden: 1,
                archived: 0
            }
        );
    }

    #[tokio::test]
    async fn batch_send_read_and_ack_preserve_order() {
        let (_dir, mq) = queue().await;
        let ids = mq
            .send_batch("jobs", &["a", "b", "c", "d"], Duration::ZERO)
            .await
            .unwrap();

        let messages = mq
            .read_batch("jobs", Duration::from_secs(30), 3)
            .await
            .unwrap();
        assert_eq!(
            messages
                .iter()
                .map(|message| message.id)
                .collect::<Vec<_>>(),
            ids[..3]
        );
        assert_eq!(
            messages
                .iter()
                .map(|message| message.payload.as_str())
                .collect::<Vec<_>>(),
            ["a", "b", "c"]
        );

        let receipts: Vec<_> = messages.iter().map(Message::receipt).collect();
        assert_eq!(mq.ack_batch(&receipts).await.unwrap(), 3);

        let remaining = mq
            .read_batch("jobs", Duration::from_secs(30), 10)
            .await
            .unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].id, ids[3]);
    }

    #[tokio::test]
    async fn batch_nack_and_archive_apply_to_current_receipts() {
        let (_dir, mq) = queue().await;
        mq.send_batch("jobs", &["a", "b", "c", "d"], Duration::ZERO)
            .await
            .unwrap();
        let messages = mq
            .read_batch("jobs", Duration::from_secs(30), 4)
            .await
            .unwrap();
        let receipts: Vec<_> = messages.iter().map(Message::receipt).collect();

        assert_eq!(
            mq.nack_batch(&receipts[..2], Duration::from_secs(60))
                .await
                .unwrap(),
            2
        );
        assert_eq!(mq.archive_batch(&receipts[2..]).await.unwrap(), 2);
        assert_eq!(
            mq.metrics("jobs").await.unwrap(),
            Metrics {
                visible: 0,
                hidden: 2,
                archived: 2
            }
        );
    }

    #[tokio::test]
    async fn empty_batches_are_noops() {
        let (_dir, mq) = queue().await;
        let payloads: [&str; 0] = [];
        assert!(
            mq.send_batch("jobs", &payloads, Duration::ZERO)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            mq.read_batch("jobs", Duration::ZERO, 0)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(mq.ack_batch(&[]).await.unwrap(), 0);
        assert_eq!(mq.nack_batch(&[], Duration::ZERO).await.unwrap(), 0);
        assert_eq!(mq.archive_batch(&[]).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn delayed_and_archived_messages_are_not_delivered() {
        let (_dir, mq) = queue().await;
        mq.send("jobs", "later", Duration::from_secs(60))
            .await
            .unwrap();
        assert!(mq.read("jobs", Duration::ZERO).await.unwrap().is_none());

        mq.send("jobs", "now", Duration::ZERO).await.unwrap();
        let message = mq
            .read("jobs", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert!(mq.archive(message.receipt()).await.unwrap());
        assert_eq!(
            mq.metrics("jobs").await.unwrap(),
            Metrics {
                visible: 0,
                hidden: 1,
                archived: 1
            }
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_consumers_claim_each_message_once() {
        let (_dir, mq) = queue().await;
        let payloads: Vec<_> = (0..40).map(|n| n.to_string()).collect();
        mq.send_batch("jobs", &payloads, Duration::ZERO)
            .await
            .unwrap();

        let claimed = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let mq = mq.clone();
            let claimed = claimed.clone();
            tasks.push(tokio::spawn(async move {
                loop {
                    let messages = mq
                        .read_batch("jobs", Duration::from_secs(60), 4)
                        .await
                        .unwrap();
                    if messages.is_empty() {
                        break;
                    }
                    claimed
                        .lock()
                        .await
                        .extend(messages.iter().map(|message| message.id));
                    let receipts: Vec<_> = messages.iter().map(Message::receipt).collect();
                    assert_eq!(mq.ack_batch(&receipts).await.unwrap(), messages.len());
                }
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }

        let claimed = claimed.lock().await;
        assert_eq!(claimed.len(), 40);
        assert_eq!(claimed.iter().copied().collect::<HashSet<_>>().len(), 40);
    }
}

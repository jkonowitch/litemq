//! Small, dependency-free performance smoke test.
//!
//! Run with: `cargo run --release --example benchmark`

use std::time::{Duration, Instant};

use litemq::{LiteMq, Message, SendPayload};

fn rate(count: usize, elapsed: Duration) -> f64 {
    count as f64 / elapsed.as_secs_f64()
}

async fn queue() -> (tempfile::TempDir, LiteMq) {
    let dir = tempfile::tempdir().unwrap();
    let mq = LiteMq::open(dir.path().join("queue.db")).await.unwrap();
    (dir, mq)
}

async fn fill(mq: &LiteMq, queue: &str, count: usize) {
    fill_with_delay(mq, queue, count, Duration::ZERO).await;
}

async fn fill_with_delay(mq: &LiteMq, queue: &str, count: usize, delay: Duration) {
    let payloads = vec![SendPayload::new("x"); 1_000];
    for chunk in (0..count).step_by(payloads.len()) {
        let length = (count - chunk).min(payloads.len());
        mq.send_batch(queue, &payloads[..length], delay)
            .await
            .unwrap();
    }
}

async fn drain(batch_size: usize) {
    let (_dir, mq) = queue().await;
    fill(&mq, "jobs", 10_000).await;
    let start = Instant::now();
    let mut count = 0;
    loop {
        let messages = mq
            .read_batch("jobs", Duration::from_secs(60), batch_size)
            .await
            .unwrap();
        if messages.is_empty() {
            break;
        }
        let receipts: Vec<_> = messages.iter().map(Message::receipt).collect();
        mq.ack_batch(&receipts).await.unwrap();
        count += messages.len();
    }
    let elapsed = start.elapsed();
    println!(
        "drain batch={batch_size:4}: {count:5} in {elapsed:?} ({:.0} msg/s)",
        rate(count, elapsed)
    );
}

async fn claim_distribution(label: &str, delayed_first: usize, visible: usize) {
    let (_dir, mq) = queue().await;
    fill_with_delay(&mq, "jobs", delayed_first, Duration::from_secs(3_600)).await;
    fill(&mq, "jobs", visible).await;

    let start = Instant::now();
    for _ in 0..100 {
        mq.read("jobs", Duration::from_secs(3_600))
            .await
            .unwrap()
            .unwrap();
    }
    let elapsed = start.elapsed();
    println!(
        "claim {label:13}: 100 calls over {} rows in {elapsed:?} ({:.1} us/call)",
        delayed_first + visible,
        elapsed.as_secs_f64() * 1e6 / 100.0
    );
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let (_dir, mq) = queue().await;
    let start = Instant::now();
    for _ in 0..1_000 {
        mq.send("jobs", SendPayload::new("x"), Duration::ZERO)
            .await
            .unwrap();
    }
    let elapsed = start.elapsed();
    println!(
        "send single: 1000 in {elapsed:?} ({:.0} msg/s)",
        rate(1_000, elapsed)
    );

    let (_dir, mq) = queue().await;
    let payloads = vec![SendPayload::new("x"); 1_000];
    let start = Instant::now();
    for _ in 0..10 {
        mq.send_batch("jobs", &payloads, Duration::ZERO)
            .await
            .unwrap();
    }
    let elapsed = start.elapsed();
    println!(
        "send batch : 10000 in {elapsed:?} ({:.0} msg/s)",
        rate(10_000, elapsed)
    );

    let (_dir, mq) = queue().await;
    let bodies = vec!["x".repeat(1_024); 1_000];
    let payloads: Vec<_> = bodies.iter().map(|body| SendPayload::new(body)).collect();
    let start = Instant::now();
    mq.send_batch("jobs", &payloads, Duration::ZERO)
        .await
        .unwrap();
    let elapsed = start.elapsed();
    println!(
        "send 1 KiB  : 1000 in {elapsed:?} ({:.0} msg/s, {:.1} MiB/s)",
        rate(1_000, elapsed),
        1_000.0 / elapsed.as_secs_f64() / 1_024.0
    );

    let (_dir, mq) = queue().await;
    let keys: Vec<_> = (0..10_000).map(|index| format!("key-{index}")).collect();
    let payloads: Vec<_> = keys
        .iter()
        .map(|key| SendPayload::idempotent("x", key))
        .collect();
    let start = Instant::now();
    for payloads in payloads.chunks(1_000) {
        mq.send_batch("jobs", payloads, Duration::ZERO)
            .await
            .unwrap();
    }
    let elapsed = start.elapsed();
    println!(
        "send keyed : 10000 in {elapsed:?} ({:.0} msg/s)",
        rate(10_000, elapsed)
    );

    let start = Instant::now();
    for payloads in payloads.chunks(1_000) {
        mq.send_batch("jobs", payloads, Duration::ZERO)
            .await
            .unwrap();
    }
    let elapsed = start.elapsed();
    println!(
        "keyed no-op: 10000 in {elapsed:?} ({:.0} msg/s)",
        rate(10_000, elapsed)
    );

    for batch_size in [1, 10, 100, 1_000] {
        drain(batch_size).await;
    }

    claim_distribution("all visible", 0, 100_000).await;
    claim_distribution("oldest delayed", 50_000, 50_000).await;

    let (_dir, mq) = queue().await;
    fill(&mq, "other", 200_000).await;
    fill(&mq, "target", 100).await;
    let start = Instant::now();
    for _ in 0..50 {
        mq.metrics("target").await.unwrap();
    }
    let elapsed = start.elapsed();
    println!(
        "metrics    : 50 calls over 200100 rows in {elapsed:?} ({:.1} us/call)",
        elapsed.as_secs_f64() * 1e6 / 50.0
    );
}

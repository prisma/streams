//! The write tier of a server that sets none of the pump's settings,
//! measured on one shard engine built from the default command line as
//! `run` builds every engine (`shard_config` for the engine,
//! `shard_settings` for its shard log), over an in-memory store whose every
//! WAL write takes [`WAL_PUT`].
//!
//! The group-commit pump flushes when a commit waits. It starts a flush no
//! sooner than the gap after the previous flush STARTED, and 1 ms after it
//! decides to (the herd-settle of a non-zero gather), so two flushes start
//! at least gap + 1 ms apart. An append that finds no flush started within
//! the last gap therefore waits for the herd-settle and one WAL write; an
//! append that follows a flush started `t` ago waits `gap - t` more, then
//! the herd-settle and its WAL write. A WAL write shorter than the gap
//! overlaps it: a producer with one append in flight is acknowledged once
//! per gap + 1 ms, not once per gap + 1 ms + WAL write.
//!
//! SlateDB's own flush timer, the pump's failsafe, writes whatever the WAL
//! buffer holds when it fires, including commits that wait out the gap. At
//! the default it fires once a minute (and once at open), so never inside
//! these measurements: every WAL object after the warm-up is a pump flush.
#![cfg(test)]

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::time::Instant;

use crate::dst::{FaultPlan, FaultProfile, FaultStore, ObjClass, Outcome, StoreOp, Workload};

/// The binary's default `WAL_FLUSH_GAP_MS`: the sustained unfunded ceiling.
const GAP: Duration = Duration::from_millis(100);
/// The pump's herd-settle before every flush while the gather is on.
const SETTLE: Duration = Duration::from_millis(1);
/// What one WAL write costs in this rig (Tigris: about 40 ms).
const WAL_PUT: Duration = Duration::from_millis(50);
/// Unfunded interactive burst depth (matches `shard::pump::WAL_BURST_TOKENS`).
const BURST: u32 = 8;
/// Back-to-back 50 ms appends needed to drain both the initial 8-token burst
/// and the tokens refilled while those WAL PUTs run (~8 / (1 - 0.54) ≈ 18).
const BURST_DRAIN: u32 = 18;
/// Sustained unfunded appends sent after exhausting the burst budget.
const SUSTAINED: u32 = 4;
/// Self-funding byte threshold (matches `shard::pump::WAL_SELF_FUND_BYTES`).
const SELF_FUND_BYTES: usize = 128 * 1024;
/// A busy shard's offered load: one append every this often, none waiting
/// for another's acknowledgement.
const OFFER_EVERY: Duration = Duration::from_millis(5);
/// How long that load is offered: longer than any period SlateDB's timer
/// had before the 60 s failsafe (1 s plus a per-shard offset below 0.5 s),
/// so at least one of its ticks would fall inside.
const BUSY: Duration = Duration::from_secs(2);

/// One default shard engine and the store that times its WAL writes.
struct Rig {
    store: Arc<FaultStore>,
    engine: Arc<crate::shard::ShardEngine>,
    workload: Workload,
}

impl Rig {
    async fn open() -> Self {
        let put_ms = u64::try_from(WAL_PUT.as_millis()).expect("a WAL write in milliseconds");
        let every_wal_put = FaultPlan {
            error_pct: 0,
            lost_response_pct: 0,
            latency_pct: 100,
            latency_ms: (put_ms, put_ms),
        };
        let store = FaultStore::new(
            Arc::new(object_store::memory::InMemory::new()),
            1,
            FaultProfile::clean().with_op_class(StoreOp::Put, ObjClass::Wal, every_wal_put),
        );
        let config = crate::config::ServerConfig::load(
            crate::config::CliArgs::deterministic(),
            &crate::config::MapEnvironment::empty(),
        );
        let settings = crate::config::validation::shard_settings(&config.cli, &config.engine);
        let shard = super::shard_config(&config.cli);
        let db = crate::keyspace::db_builder("write-tier", store.clone())
            .with_settings(settings)
            .build()
            .await
            .expect("open the shard log");
        let maintenance = crate::shard::load_or_rebuild_maintenance(&db)
            .await
            .expect("load maintenance");
        let engine = crate::shard::ShardEngine::start(
            "write-tier".to_string(),
            Arc::new(db),
            store.clone(),
            shard,
            None,
            maintenance,
        );
        // The sealer's open seals whatever it finds unsealed (pages a
        // previous owner left): wait for it before any append, so the WAL
        // tier this rig measures carries no seal's forced flushes.
        tokio::time::timeout(Duration::from_secs(10), engine.seal_ready())
            .await
            .expect("the sealer opened within 10 s")
            .expect("the sealer's open");
        let workload = Workload::new(store.coverage());
        Rig {
            store,
            engine,
            workload,
        }
    }

    /// One acknowledged append, and how long its producer waited for it.
    async fn append(&self, body: &str) -> Duration {
        let sent = Instant::now();
        let attempt = self.workload.attempt_with_deadline(
            &self.engine,
            [9u8; 16],
            &crate::crypto::StreamKey([7u8; 32]),
            "tier",
            body,
            None,
            None,
        );
        // An append here takes a gap and a WAL write at most; one that
        // waits on SlateDB's own flush timer (no pump) fails at once.
        let outcome = tokio::time::timeout(Duration::from_secs(5), attempt)
            .await
            .unwrap_or_else(|_| panic!("{body}: no ack within 5 s"));
        assert!(
            matches!(
                outcome,
                Outcome::Acked {
                    duplicate: false,
                    ..
                }
            ),
            "{body}: {outcome:?}"
        );
        sent.elapsed()
    }

    /// (WAL objects written, pump flushes) so far.
    fn ledger(&self) -> (u64, u64) {
        (
            self.store.count(StoreOp::Put, ObjClass::Wal),
            self.engine.pump_flushes.load(Ordering::Relaxed),
        )
    }

    /// The ledger once the pump has counted its last flush. The acker
    /// releases an acknowledgement on the same watermark change that ends
    /// the pump's flush, so the producer can hold its last acknowledgement
    /// before the pump has counted the flush that made it durable; with no
    /// commit pending, a gap later the pump is idle.
    async fn settled_ledger(&self) -> (u64, u64) {
        tokio::time::sleep(GAP).await;
        self.ledger()
    }
}

/// Interactive bursts (up to 8 tokens) flush immediately at WAL PUT RTT
/// without paying the 100 ms gap; sustained unfunded writes past the burst
/// remain strictly capped at one flush per `GAP` start-to-start; and a
/// self-funding payload (`>= 128 KiB`) bypasses an empty bucket immediately
/// at WAL PUT RTT.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn an_isolated_append_waits_for_one_wal_write_and_the_rest_of_the_gap() {
    let rig = Rig::open().await;
    // The engine's open leaves its maintenance row in the WAL buffer: one
    // append makes it durable, then the shard rests a gap to top up its burst.
    rig.append("warm-up").await;
    tokio::time::sleep(GAP).await;
    let (wal_before, flushes_before) = rig.ledger();

    let burst_start = Instant::now();
    let mut burst_waits = Vec::new();
    for n in 0..BURST_DRAIN {
        burst_waits.push(rig.append(&format!("burst-{n}")).await);
    }
    let burst_elapsed = burst_start.elapsed();

    let sustained_start = Instant::now();
    let mut sustained_waits = Vec::new();
    for n in 0..SUSTAINED {
        sustained_waits.push(rig.append(&format!("sustained-{n}")).await);
    }
    let sustained_elapsed = sustained_start.elapsed();

    // Bucket is now empty; a 128 KiB self-funding append must bypass the gap.
    let big_payload = "x".repeat(SELF_FUND_BYTES);
    let self_funded_wait = rig.append(&big_payload).await;

    eprintln!(
        "write tier at 100 ms gap, WAL write {WAL_PUT:?}: burst(first {BURST}) {:?} \
         (drain {BURST_DRAIN} total {burst_elapsed:?}); sustained({SUSTAINED}) {sustained_waits:?} \
         (total {sustained_elapsed:?}); self-funded 128 KiB {self_funded_wait:?}",
        &burst_waits[..BURST as usize]
    );
    for (idx, wait) in burst_waits[..BURST as usize].iter().enumerate() {
        assert!(
            *wait >= SETTLE + WAL_PUT && *wait < GAP,
            "burst append #{idx} must flush at WAL RTT without paying the gap: waited {wait:?}"
        );
    }
    let sustained_floor = SUSTAINED * GAP - Duration::from_millis(20);
    let sustained_ceil = SUSTAINED * (GAP + WAL_PUT) + Duration::from_millis(100);
    assert!(
        sustained_elapsed >= sustained_floor && sustained_elapsed < sustained_ceil,
        "{SUSTAINED} sustained unfunded appends after exhausting burst must stay capped at \
         1/gap start-to-start ({sustained_floor:?}..{sustained_ceil:?}): took {sustained_elapsed:?}"
    );
    assert!(
        self_funded_wait >= SETTLE + WAL_PUT && self_funded_wait < GAP,
        "128 KiB self-funding append must bypass empty token bucket: waited {self_funded_wait:?}"
    );
    let appends = u64::from(BURST_DRAIN + SUSTAINED) + 1;
    assert_eq!(
        rig.settled_ledger().await,
        (wal_before + appends, flushes_before + appends),
        "every append is one WAL object and one pump flush"
    );
    rig.engine
        .await_terminated(Duration::from_secs(30))
        .await
        .expect("terminate");
}

/// A busy shard writes one WAL object per pump flush and no other. With an
/// append offered every 5 ms for 2 s, none waiting for another, commits
/// wait out the gap in the WAL buffer for most of every cycle, and the pump
/// flushes them about once per gap + 1 ms. SlateDB's own timer, the
/// failsafe, fires once a minute and so not in these 2 s; when it fired
/// every second, each tick found such commits in the buffer and wrote them
/// as a WAL object of its own, one object more per tick than the pump
/// flushed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_busy_shard_writes_one_wal_object_per_pump_flush() {
    let rig = Rig::open().await;
    // The open leaves the maintenance row in the WAL buffer: one append
    // makes it durable before the ledger is read.
    rig.append("warm-up").await;
    tokio::time::sleep(GAP).await;
    let (wal_before, flushes_before) = rig.ledger();

    let offers =
        u32::try_from(BUSY.as_millis() / OFFER_EVERY.as_millis()).expect("the offers fit a u32");
    let shard = &rig;
    let waits = futures_util::future::join_all((0..offers).map(|n| async move {
        tokio::time::sleep(OFFER_EVERY * n).await;
        shard.append(&format!("busy-{n}")).await
    }))
    .await;
    let (wal, flushes) = rig.settled_ledger().await;
    let (written, flushed) = (wal - wal_before, flushes - flushes_before);

    eprintln!(
        "busy shard, one append every {OFFER_EVERY:?} for {BUSY:?}: {} acked, {written} \
         WAL objects, {flushed} pump flushes, slowest ack {:?}",
        waits.len(),
        waits.iter().max(),
    );
    assert_eq!(
        written,
        flushed,
        "every WAL object a busy shard writes is a pump flush; SlateDB's failsafe timer \
         wrote {} of them",
        written.saturating_sub(flushed)
    );
    let busiest_cycle = GAP + SETTLE + WAL_PUT;
    assert!(
        u128::from(flushed) >= BUSY.as_millis() / busiest_cycle.as_millis(),
        "the pump flushed throughout the load, at least once per gap, settle and WAL \
         write: {flushed} flushes in {BUSY:?}"
    );
    rig.engine
        .await_terminated(Duration::from_secs(30))
        .await
        .expect("terminate");
}

//! Bounded waits on the usage drain and the billing clock. A drain wait
//! checks every round it takes against the ledger, since `drain_once`
//! answers exactly the envelopes its round appended to `_usage`, and fails as
//! soon as the drain stops emitting while the rows it waits on stay dirty. A
//! drain that misreports its rounds (answering a constant 0 or 1, as
//! cargo-mutants' replacements of `drain_once` do) fails the waiting scenario
//! within a few rounds instead of polling out the wait's whole budget, so the
//! billing filter ends long before its mutation timeout. A wait on the
//! billing clock is bounded by the wall clock the same way: a clock that
//! stands still (cargo-mutants' constant `billing_now_ms`) fails the scenario
//! 2 s past the instant it waits for, releasing the locks it holds.

use crate::billing::project_usage::{ProjectUsage, StoredUsage};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

type State = Arc<crate::http::AppState>;
type Engine = Arc<crate::shard::ShardEngine>;

/// One wait on the drain: where `_usage` ended after its last round, what
/// that round appended, and how many rounds in a row appended nothing while
/// the rows it waits on stayed unsent.
#[derive(Default)]
pub(super) struct DrainWait {
    ledger: Ledger,
    last: Option<usize>,
    empty: usize,
}

/// Where a wait last read `_usage` to end: not yet (before its first
/// round), or at a position (`None`: its start).
#[derive(Default)]
enum Ledger {
    #[default]
    Unread,
    EndsAt(Option<String>),
}

impl DrainWait {
    /// One drain round, checked against the ledger. The ledger's end is read
    /// before the wait's first round, not when the wait starts, so a wait
    /// that never drains reads nothing and opens no shard.
    pub(super) async fn round(&mut self, state: &State) -> usize {
        let from = match std::mem::take(&mut self.ledger) {
            Ledger::EndsAt(end) => end,
            Ledger::Unread => ledger_after(state, None).await.1,
        };
        let answered = crate::billing::drain_once(state).await.expect("drain");
        let (appended, end) = ledger_after(state, from).await;
        assert_eq!(
            answered, appended,
            "drain_once answered {answered} envelopes; its round appended {appended} to `_usage`"
        );
        self.ledger = Ledger::EndsAt(end);
        self.last = Some(answered);
        answered
    }

    /// The ledger still lacks the rows the wait drains for after its last
    /// round. A round visits at least one open shard, in rotation, so more
    /// rounds in a row that append nothing than twice the open shards (plus
    /// two, for a row written between a probe and a round) mean the drain is
    /// not emitting what the wait needs.
    pub(super) fn still_unsent(&mut self, state: &State, what: &str) {
        match self.last.take() {
            None => return,
            Some(0) => self.empty += 1,
            Some(_) => self.empty = 0,
        }
        let limit = 2 * state.shards.engines().len() + 2;
        assert!(
            self.empty <= limit,
            "{what} stayed unsent through {} drain rounds in a row that appended nothing to `_usage`",
            self.empty
        );
    }
}

/// How long a drain wait gives the rows it drains for to clear, by the wall
/// clock.
pub(super) const DRAINED_WITHIN: Duration = Duration::from_secs(30);

/// The envelopes `_usage` holds after `from` (from its start for `None`),
/// and where it ends. A read at the end answers an empty page (`[]`), and
/// every page before it holds at least one envelope, so the loop ends.
async fn ledger_after(state: &State, from: Option<String>) -> (usize, Option<String>) {
    let key = state.billing.usage_key().expect("the rig meters usage");
    let (mut envelopes, mut at) = (0, from);
    while let Some((body, next)) =
        crate::billing::system_read(state, crate::billing::USAGE_STREAM, &key, at.clone())
            .await
            .expect("`_usage` reads")
    {
        let page: Vec<serde_json::Value> = if body.is_empty() {
            Vec::new()
        } else {
            serde_json::from_slice(&body).expect("ledger page")
        };
        if page.is_empty() {
            break;
        }
        assert_ne!(
            at.as_deref(),
            Some(next.as_str()),
            "`_usage` cursor stalled at {next:?} after a non-empty page"
        );
        envelopes += page.len();
        at = Some(next);
    }
    (envelopes, at)
}

/// Waits until the billing clock reads past `at`. The bound is the wall
/// clock, not a count of rounds, so a target seconds ahead (a TTL lapse)
/// waits as long as it needs: the wait fails only once the wall clock is
/// 2 s past `at` and the billing clock, read after it, still is not.
pub(super) async fn billing_clock_past(at: i64) {
    loop {
        let wall = crate::shard::now_ms();
        let billing = crate::billing::billing_now_ms();
        if billing > at {
            return;
        }
        assert!(
            wall <= at + 2_000,
            "the billing clock read {billing} when the wall clock read {wall}, more than 2 s past {at}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Drains until the ledger holds every usage row of `engine`'s log.
pub(super) async fn drain_log(state: &State, engine: &Engine) {
    let mut wait = DrainWait::default();
    let deadline = tokio::time::Instant::now() + DRAINED_WITHIN;
    let mut prev_progress = None;
    let mut stalled = 0usize;
    loop {
        let emitted = wait.round(state).await;
        let acked = state.billing.usage_acks().through(engine.home());
        if !engine.owes_usage(acked).await.expect("usage rows") {
            return;
        }
        wait.still_unsent(state, "the log's usage rows");
        let unsent = engine.unsent_rows(acked).await.expect("unsent rows");
        let progress = (acked, unsent);
        if emitted > 0 && prev_progress == Some(progress) {
            stalled += 1;
            let limit = 2 * state.shards.engines().len() + 2;
            assert!(
                stalled <= limit,
                "the log's usage acks stalled at acked={acked} unsent={unsent} through {stalled} non-empty drain rounds"
            );
        } else {
            stalled = 0;
            prev_progress = Some(progress);
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the ledger never took the log's usage rows"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The counters `engine`'s own log stores for `project`.
pub(super) async fn project_row(engine: &Engine, project: &str) -> Option<ProjectUsage> {
    let rows = crate::shard::stored_usage(&engine.db).await;
    rows.into_iter().find_map(|row| match row {
        StoredUsage::Project {
            home,
            project: named,
            usage,
        } if home == engine.home() && named.as_str() == project => Some(usage),
        _ => None,
    })
}

/// The stored bytes `project`'s streams own across every open shard.
pub(super) async fn owned_bytes(state: &State, project: &str) -> i64 {
    let mut owned = 0;
    for engine in state.shards.engines() {
        let row = project_row(&engine, project).await;
        owned += row.map_or(0, |usage| usage.owned_bytes());
    }
    owned
}

/// The stored bytes the first segment of the stream `sref` owns, by its tail.
pub(super) async fn stream_owned(state: &State, sref: &crate::tenant::TenantStreamRef) -> u64 {
    let desc = super::billing_closure_debts::stored(state, sref).await;
    let engine = super::billing_closure_debts::engine_of(state, &desc, 0).await;
    let key = crate::shard::tail_key(&desc.dynamic_segment_identity(0));
    let raw = engine.db.get(key).await.unwrap().expect("a tail");
    let tail = crate::shard::decode_tail_for_tests(&raw).unwrap();
    tail.usage.map_or(0, |usage| usage.owned_bytes)
}

/// Rolls the `_usage` ledger up to its end: the envelopes applied.
pub(super) async fn roll_up(state: &State) -> usize {
    let mut applied = 0;
    for _ in 0..50 {
        match crate::billing::rollup_step(state).await.expect("rollup") {
            0 => return applied,
            n => applied += n,
        }
    }
    panic!("the rollup never reached the end of the ledger");
}

/// Every open log drained, then the ledger rolled up to its end.
pub(super) async fn settle_usage(state: &State) {
    for engine in state.shards.engines() {
        drain_log(state, &engine).await;
    }
    roll_up(state).await;
}

/// `project`'s usage answer for the current month.
pub(super) async fn container_usage(addr: std::net::SocketAddr, project: &str) -> Value {
    let path = format!("/v1/containers/{project}/usage");
    let (st, _, body) = super::fixture_requests::preq(addr, "GET", &path, &[], b"").await;
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body));
    serde_json::from_slice(&body).unwrap()
}

/// Sets the billing clock (zero: the real one). The caller holds the
/// clock's exclusive side.
pub(super) fn set_clock(ms: i64) {
    crate::billing::BILLING_CLOCK_OVERRIDE.store(ms, std::sync::atomic::Ordering::Relaxed);
}

/// Resets the injected billing clock, even on panic.
pub(super) struct ClockReset;
impl Drop for ClockReset {
    fn drop(&mut self) {
        set_clock(0);
    }
}

/// Moves the billing clock to `at` and closes every month due there.
pub(super) async fn closed_months(state: &State, at: i64) -> Vec<String> {
    set_clock(at);
    let rollup = state.rollup.get().expect("the rig's rollup");
    let grace = state.config.billing.month_close_grace_ms;
    let closed = rollup.close_months_due(grace).await.unwrap();
    closed.into_iter().map(|(month, _)| month).collect()
}

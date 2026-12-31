#![cfg(test)]

use super::MonthClose;
use crate::billing::month_start_ms;
use crate::rollup::tests::ClockGuard;
use crate::rollup::{
    AggRow, FrozenTotals, K_OLDEST_UNCLOSED, MonthRow, ShardMonth, ShardState, UsageRollup, k_shard,
};
use slatedb::{Db, WriteBatch};
use std::sync::Arc;
use std::time::Duration;

const DAY_MS: i64 = 86_400_000;
const GRACE_MS: i64 = 2 * 3_600_000;
const CARRY_CURSOR: &[u8] = b"meta/close-carry-cursor/2026-07";

#[tokio::test(crate = "crate::test_rt")]
async fn byte_bound_pages_resume_exclusively_and_always_make_progress() {
    let db = Arc::new(
        Db::builder(
            "close-byte-cap",
            Arc::new(object_store::memory::InMemory::new()),
        )
        .build()
        .await
        .unwrap(),
    );
    let mut batch = WriteBatch::new();
    let state = AggRow {
        storage_byte_ms: "0".repeat(600_000),
        ..Default::default()
    };
    let value = serde_json::to_vec(&state).unwrap();
    for key in [b"row/a", b"row/b", b"row/c"] {
        batch.put(key, value.clone());
    }
    db.write(batch).await.unwrap();
    let rollup = UsageRollup::over(db.clone());
    let close = MonthClose {
        rollup: &rollup,
        month: "2026-07".into(),
        start: 0,
        boundary: 1,
        now: 2,
    };
    let first = close.read_page::<AggRow>(b"row/", None).await.unwrap();
    assert_eq!(
        first.len(),
        2,
        "the byte cap must stop before the third row"
    );
    assert_eq!(first[1].0, b"row/b");
    let last = close
        .read_page::<AggRow>(b"row/", Some(&first[1].0))
        .await
        .unwrap();
    assert_eq!(last.len(), 1);
    assert_eq!(last[0].0, b"row/c");
    assert!(
        close
            .read_page::<AggRow>(b"row/", Some(&last[0].0))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(rollup.close_rows_visited(), 3);
    let oversized = AggRow {
        storage_byte_ms: "0".repeat(1_100_000),
        ..Default::default()
    };
    db.put(b"row/z", serde_json::to_vec(&oversized).unwrap())
        .await
        .unwrap();
    let oversized_page = close
        .read_page::<AggRow>(b"row/", Some(&last[0].0))
        .await
        .unwrap();
    assert_eq!(
        oversized_page.len(),
        1,
        "a single oversized row must still advance"
    );
    assert_eq!(oversized_page[0].0, b"row/z");
    db.close().await.unwrap();
}

/// A rollup on its own in-memory store whose writes turn durable within about
/// a millisecond: a month walk costs its work, not a flush tick per write, so
/// a walk that strays back through the centuries fails its assertion quickly.
async fn quick_rollup(path: &str) -> UsageRollup {
    let settings = slatedb::config::Settings {
        flush_interval: Some(Duration::from_millis(1)),
        ..Default::default()
    };
    let db = Db::builder(path, Arc::new(object_store::memory::InMemory::new()))
        .with_settings(settings)
        .build()
        .await
        .unwrap();
    UsageRollup::over(Arc::new(db))
}

/// July 2026's close as `close_month` builds it, read at `now`.
fn july_close(rollup: &UsageRollup, now: i64) -> MonthClose<'_> {
    MonthClose {
        rollup,
        month: "2026-07".into(),
        start: month_start_ms(2026, 7),
        boundary: month_start_ms(2026, 8),
        now,
    }
}

fn json(value: &impl serde::Serialize) -> serde_json::Value {
    serde_json::to_value(value).unwrap()
}

/// Each month segment's (id, recorded byte-ms, accounted through, final) in
/// id order: the storage a failed assertion prints legibly, before the whole
/// row is compared.
fn storage_view(row: &MonthRow) -> Vec<(u32, String, i64, bool)> {
    let mut view: Vec<_> = row
        .shards
        .iter()
        .map(|(id, s)| {
            (
                *id,
                s.storage_byte_ms.clone(),
                s.accounted_through_ms,
                s.final_seen,
            )
        })
        .collect();
    view.sort_unstable();
    view
}

/// The month row `month_row` reads back, which the test requires to exist.
async fn stored_month(rollup: &UsageRollup) -> MonthRow {
    let row = rollup.month_row("2026-07", "proj").await;
    row.unwrap().expect("the close wrote the month row")
}

/// Every live key in the rollup, in key order.
async fn keys(rollup: &UsageRollup) -> Vec<String> {
    let mut iter = rollup.db.scan(..).await.unwrap();
    let mut keys = Vec::new();
    while let Some(row) = iter.next().await.unwrap() {
        keys.push(String::from_utf8(row.key.to_vec()).unwrap());
    }
    keys
}

async fn oldest_unclosed(rollup: &UsageRollup) -> Option<String> {
    let raw = rollup.db.get(K_OLDEST_UNCLOSED).await.unwrap()?;
    Some(String::from_utf8(raw.to_vec()).unwrap())
}

/// An open invoice row of `proj` in `month`, with no figures.
async fn put_open_row(rollup: &UsageRollup, month: &str) {
    let row = MonthRow::default();
    rollup
        .db
        .put(
            format!("month/{month}/proj"),
            serde_json::to_vec(&row).unwrap(),
        )
        .await
        .unwrap();
}

async fn finalized_at(rollup: &UsageRollup, month: &str) -> Option<i64> {
    let row = rollup.month_row(month, "proj").await.unwrap();
    row.unwrap().finalized_at_ms
}

/// A month segment as page apply leaves it: storage accounted `through`, with
/// `stored` byte-ms recorded so far; its ingest scales with the gauge.
fn month_shard(gauge: u64, through: i64, stored: &str, final_seen: bool) -> ShardMonth {
    ShardMonth {
        usage_version: 1,
        ingest_bytes: gauge * 10,
        ingest_records: gauge,
        storage_byte_ms: stored.into(),
        gauge_bytes: gauge,
        accounted_through_ms: through,
        final_seen,
    }
}

/// The month segment carry synthesizes: closed at the boundary.
fn carried(gauge: u64, stored: &str) -> ShardMonth {
    ShardMonth {
        storage_byte_ms: stored.into(),
        gauge_bytes: gauge,
        accounted_through_ms: month_start_ms(2026, 8),
        final_seen: true,
        ..Default::default()
    }
}

/// The durable state of a segment retaining `gauge` bytes,
/// its storage accounted `through`.
fn retained(gauge: u64, through: i64) -> ShardState {
    ShardState {
        usage_version: 1,
        owned_frame_bytes_current: gauge,
        storage_accounted_through_ms: through,
    }
}

async fn put_shard(rollup: &UsageRollup, container: &str, home: u32, state: &ShardState) {
    let row = serde_json::to_vec(state).unwrap();
    let key = k_shard(container, home);
    rollup.db.put(key, row).await.unwrap();
}

/// A first walk over an empty rollup has neither a marker nor a month index
/// to start from, so it starts at the month before the clock's own. In
/// mid-year that is the previous month of the same year, closed alone.
#[tokio::test(crate = "crate::test_rt")]
async fn a_first_walk_without_data_closes_only_the_previous_month_in_mid_year() {
    let _clock = ClockGuard::at(month_start_ms(2026, 7) + 3 * DAY_MS).await;
    let rollup = quick_rollup("walk-mid-year").await;
    assert_eq!(
        rollup.close_months_due(0).await.unwrap(),
        [("2026-06".to_owned(), 0)]
    );
    assert_eq!(oldest_unclosed(&rollup).await.as_deref(), Some("2026-07"));
}

/// In January the month before the clock's is December of the year before.
#[tokio::test(crate = "crate::test_rt")]
async fn a_first_walk_without_data_in_january_closes_december_of_the_year_before() {
    let _clock = ClockGuard::at(month_start_ms(2027, 1) + 3 * DAY_MS).await;
    let rollup = quick_rollup("walk-january").await;
    assert_eq!(
        rollup.close_months_due(0).await.unwrap(),
        [("2026-12".to_owned(), 0)]
    );
    assert_eq!(oldest_unclosed(&rollup).await.as_deref(), Some("2027-01"));
}

/// The walk closes a month only once the grace after its boundary has run
/// out. A millisecond short it closes nothing and writes nothing, not even
/// the marker; at the grace exactly it freezes the row, stages its artifact
/// and moves the marker to the next month.
#[tokio::test(crate = "crate::test_rt")]
async fn the_walk_closes_a_month_only_after_the_grace_past_its_boundary() {
    let boundary = month_start_ms(2026, 7);
    let clock = ClockGuard::at(boundary + GRACE_MS - 1).await;
    let rollup = quick_rollup("walk-grace").await;
    put_open_row(&rollup, "2026-06").await;
    assert_eq!(
        rollup.close_months_due(GRACE_MS).await.unwrap(),
        Vec::<(String, usize)>::new()
    );
    assert_eq!(keys(&rollup).await, ["month/2026-06/proj"]);
    assert_eq!(finalized_at(&rollup, "2026-06").await, None);
    clock.set(boundary + GRACE_MS);
    assert_eq!(
        rollup.close_months_due(GRACE_MS).await.unwrap(),
        [("2026-06".to_owned(), 1)]
    );
    assert_eq!(
        keys(&rollup).await,
        [
            "artifact-pending/2026-06/proj",
            "meta/oldest-unclosed-month",
            "month/2026-06/proj",
        ]
    );
    assert_eq!(oldest_unclosed(&rollup).await.as_deref(), Some("2026-07"));
    assert_eq!(
        finalized_at(&rollup, "2026-06").await,
        Some(boundary + GRACE_MS)
    );
}

/// `close_month` itself refuses a month inside its grace, whoever calls it: a
/// millisecond short it reports nothing closed and writes nothing; at the
/// grace exactly it freezes the row and stages its artifact.
#[tokio::test(crate = "crate::test_rt")]
async fn close_month_refuses_a_month_still_inside_its_grace() {
    let boundary = month_start_ms(2026, 7);
    let clock = ClockGuard::at(boundary + GRACE_MS - 1).await;
    let rollup = quick_rollup("close-grace").await;
    put_open_row(&rollup, "2026-06").await;
    assert_eq!(rollup.close_month(2026, 6, GRACE_MS).await.unwrap(), 0);
    assert_eq!(keys(&rollup).await, ["month/2026-06/proj"]);
    assert_eq!(finalized_at(&rollup, "2026-06").await, None);
    clock.set(boundary + GRACE_MS);
    assert_eq!(rollup.close_month(2026, 6, GRACE_MS).await.unwrap(), 1);
    assert_eq!(
        keys(&rollup).await,
        ["artifact-pending/2026-06/proj", "month/2026-06/proj",]
    );
    assert_eq!(
        finalized_at(&rollup, "2026-06").await,
        Some(boundary + GRACE_MS)
    );
}

/// Finalizing extends only the segments still open short of the boundary: a
/// final segment, and one already accounted through the boundary, keep what
/// they recorded. An open one adds its gauge times the time from where it was
/// accounted (or the month's start, if earlier) to the boundary onto what it
/// had. The frozen totals sum every segment; the outbox holds the same bytes.
#[tokio::test(crate = "crate::test_rt")]
async fn finalize_extends_only_open_shards_to_the_boundary_and_freezes_the_sums() {
    let rollup = quick_rollup("finalize-row").await;
    let (start, boundary) = (month_start_ms(2026, 7), month_start_ms(2026, 8));
    let now = boundary + 5;
    let row = MonthRow {
        shards: [
            (0, month_shard(7, boundary - 1_000, "11", true)),
            (1, month_shard(9, boundary, "13", false)),
            (2, month_shard(3, start + 1_000, "1000000000000", false)),
            (3, month_shard(2, start - 1_000, "", false)),
        ]
        .into(),
        read_payload_bytes: 21,
        read_records: 22,
        read_operations: 23,
        queue_operations: 24,
        append_requests: 25,
        ..Default::default()
    };
    let mut expected = row.clone();
    let key = b"month/2026-07/proj";
    let mut batch = WriteBatch::new();
    let close = july_close(&rollup, now);
    assert_eq!(close.finalize_row(&mut batch, key, row).await.unwrap(), 1);
    rollup.db.write(batch).await.unwrap();

    // July is 2,678,400,000 ms. Segment 2: 10^12 + 3 B x (July less 1 s);
    // segment 3: 2 B x all of July, from the month's start.
    for (home, stored) in [(2, "1008035197000"), (3, "5356800000")] {
        let segment = expected.shards.get_mut(&home).unwrap();
        segment.storage_byte_ms = stored.into();
        segment.accounted_through_ms = boundary;
        segment.final_seen = true;
    }
    expected.finalized_at_ms = Some(now);
    expected.frozen = Some(FrozenTotals {
        ingest_bytes: 210,
        ingest_records: 21,
        // 11 + 13 + 1,008,035,197,000 + 5,356,800,000
        storage_byte_ms: "1013391997024".into(),
        read_payload_bytes: 21,
        read_records: 22,
        read_operations: 23,
        queue_operations: 24,
        append_requests: 25,
    });
    let stored = rollup.db.get(key).await.unwrap().unwrap();
    let row: MonthRow = serde_json::from_slice(&stored).unwrap();
    assert_eq!(storage_view(&row), storage_view(&expected));
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&stored).unwrap(),
        json(&expected)
    );
    let outbox = rollup.db.get(b"artifact-pending/2026-07/proj");
    assert_eq!(outbox.await.unwrap(), Some(stored));
}

/// Carry bills each retained gauge from where its storage was
/// accounted (or the month's start, if earlier) to the boundary, closes the
/// month there, and adds the same byte-ms to the container's aggregate.
#[tokio::test(crate = "crate::test_rt")]
async fn carry_bills_retained_gauges_to_the_boundary() {
    let rollup = quick_rollup("carry-retained").await;
    let (start, boundary) = (month_start_ms(2026, 7), month_start_ms(2026, 8));
    let now = boundary + 5;
    let states = [retained(100, start + 1_000), retained(50, start - 1_000)];
    put_shard(&rollup, "proj", 0, &states[0]).await;
    put_shard(&rollup, "proj", 1, &states[1]).await;
    july_close(&rollup, now).carry(CARRY_CURSOR).await.unwrap();

    // 100 B x (July less its first second) + 50 B x all of July.
    let (first, second, total) = ("267839900000", "133920000000", "401759900000");
    let month = MonthRow {
        shards: [(0, carried(100, first)), (1, carried(50, second))].into(),
        updated_ms: now,
        ..Default::default()
    };
    let stored = stored_month(&rollup).await;
    assert_eq!(storage_view(&stored), storage_view(&month));
    assert_eq!(json(&stored), json(&month));
    let project = AggRow {
        storage_byte_ms: total.into(),
        ..Default::default()
    };
    let stored = rollup.container_row("2026-07", "proj").await;
    assert_eq!(json(&stored.unwrap()), json(&Some(project)));
    let carried_states = states.map(|state| ShardState {
        storage_accounted_through_ms: boundary,
        ..state
    });
    let stored = crate::rollup::tests::shard_states(&rollup, "proj").await;
    assert_eq!(json(&stored), json(&carried_states));
}

/// A log that retains no bytes still closes its month at the
/// boundary (gauge zero, final), but bills nothing: no byte-ms is recorded,
/// not even zero, and no aggregate is written for it.
#[tokio::test(crate = "crate::test_rt")]
async fn carry_closes_an_empty_shard_without_billing_it() {
    let rollup = quick_rollup("carry-empty").await;
    let (start, boundary) = (month_start_ms(2026, 7), month_start_ms(2026, 8));
    let now = boundary + 5;
    put_shard(&rollup, "proj", 0, &retained(0, start + 1_000)).await;
    july_close(&rollup, now).carry(CARRY_CURSOR).await.unwrap();

    let month = MonthRow {
        shards: [(0, carried(0, ""))].into(),
        updated_ms: now,
        ..Default::default()
    };
    let stored = stored_month(&rollup).await;
    assert_eq!(storage_view(&stored), storage_view(&month));
    assert_eq!(json(&stored), json(&month));
    assert_eq!(
        keys(&rollup).await,
        [
            "meta/close-carry-cursor/2026-07",
            "month/2026-07/proj",
            "shard-proj/proj/0",
        ]
    );
}

/// A log whose storage is already accounted through the boundary is left
/// alone: carry writes no month row and no aggregate for it and keeps its
/// state's bytes; only the phase's resume cursor is written.
#[tokio::test(crate = "crate::test_rt")]
async fn carry_leaves_a_shard_accounted_through_the_boundary_alone() {
    let rollup = quick_rollup("carry-accounted").await;
    let boundary = month_start_ms(2026, 8);
    put_shard(&rollup, "proj", 0, &retained(100, boundary)).await;
    let key = k_shard("proj", 0);
    let before = rollup.db.get(&key).await.unwrap();
    july_close(&rollup, boundary + 5)
        .carry(CARRY_CURSOR)
        .await
        .unwrap();
    assert_eq!(
        keys(&rollup).await,
        ["meta/close-carry-cursor/2026-07", "shard-proj/proj/0"]
    );
    assert_eq!(rollup.db.get(&key).await.unwrap(), before);
}

/// Regression test for CARBON-2 (rollup side): when `MonthClose::finalize_row`
/// extrapolates storage for an open shard to the month boundary, it must also
/// add the same `added` byte-ms to `AggRow` (`container/{month}/{project}`) in
/// the same batch so `GET /usage` matches the frozen invoice, and must write no
/// `container/` row when `added == 0`.
#[tokio::test(crate = "crate::test_rt")]
async fn finalize_row_adds_extrapolated_storage_to_agg_row_when_nonzero() {
    let rollup = quick_rollup("finalize-agg").await;
    let (start, boundary) = (month_start_ms(2026, 7), month_start_ms(2026, 8));
    let now = boundary + 10;

    let open_row = MonthRow {
        shards: [
            (
                2,
                ShardMonth {
                    storage_byte_ms: "100000".into(),
                    gauge_bytes: 100,
                    accounted_through_ms: start + 1_000,
                    final_seen: false,
                    ..Default::default()
                },
            ),
            (
                3,
                ShardMonth {
                    storage_byte_ms: "0".into(),
                    gauge_bytes: 2,
                    accounted_through_ms: start,
                    final_seen: false,
                    ..Default::default()
                },
            ),
        ]
        .into(),
        ..Default::default()
    };
    let mut seed = WriteBatch::new();
    let mut agg_seed = AggRow::default();
    agg_seed.add_storage(100_000);
    let agg_key = crate::rollup::k_container("2026-07", "proj-open");
    seed.put(&agg_key, serde_json::to_vec(&agg_seed).unwrap());
    seed.put(
        b"month/2026-07/proj-open",
        serde_json::to_vec(&open_row).unwrap(),
    );
    let closed_row = MonthRow {
        shards: [(
            0,
            ShardMonth {
                storage_byte_ms: "500".into(),
                gauge_bytes: 10,
                accounted_through_ms: boundary,
                final_seen: true,
                ..Default::default()
            },
        )]
        .into(),
        ..Default::default()
    };
    seed.put(
        b"month/2026-07/proj-closed",
        serde_json::to_vec(&closed_row).unwrap(),
    );
    rollup.db.write(seed).await.unwrap();

    let close = july_close(&rollup, now);
    assert_eq!(close.finalize(b"test-finalize-cursor-1").await.unwrap(), 2);
    assert_eq!(close.finalize(b"test-finalize-cursor-2").await.unwrap(), 0);

    let month_bytes = rollup
        .db
        .get(b"month/2026-07/proj-open")
        .await
        .unwrap()
        .unwrap();
    let month: MonthRow = serde_json::from_slice(&month_bytes).unwrap();
    let frozen_storage = month.frozen.as_ref().unwrap().storage_byte_ms.clone();
    let agg: AggRow =
        serde_json::from_slice(&rollup.db.get(&agg_key).await.unwrap().unwrap()).unwrap();
    assert_eq!(
        agg.storage_byte_ms, frozen_storage,
        "CARBON-2: AggRow storage_byte_ms must match MonthRow.frozen.storage_byte_ms"
    );
    assert!(
        rollup
            .db
            .get(&crate::rollup::k_container("2026-07", "proj-closed"))
            .await
            .unwrap()
            .is_none(),
        "already-closed month with added == 0 must not write an empty container row"
    );
}

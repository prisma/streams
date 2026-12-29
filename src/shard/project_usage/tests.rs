#![cfg(test)]

use super::UsageAcks;
use crate::billing::project_usage::{self, ProjectUsage, StoredUsage};
use crate::billing::{
    BILLING_CLOCK_OVERRIDE, BillingIdentity, ShardProjectSnapshot, month_start_ms,
};
use crate::shard::test_support::{fail_usage_read, seed_billed, stored_usage};
use crate::shard::{
    AppendAck, AppendErr, AppendFinish, AppendReq, CommitOp, ShardConfig, ShardEngine, TailFields,
    stored_tail, tail_key,
};
use bytes::Bytes;
use slatedb::Db;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

/// The billing clock at one instant, mid-month, until dropped.
struct Clock {
    _held: tokio::sync::RwLockWriteGuard<'static, ()>,
}

impl Clock {
    async fn at(now_ms: i64) -> Self {
        let held = crate::billing::billing_clock_lock().write().await;
        BILLING_CLOCK_OVERRIDE.store(now_ms, std::sync::atomic::Ordering::Relaxed);
        Self { _held: held }
    }
}

impl Drop for Clock {
    fn drop(&mut self) {
        BILLING_CLOCK_OVERRIDE.store(0, std::sync::atomic::Ordering::Relaxed);
    }
}

struct Rig {
    engine: Arc<ShardEngine>,
    db: Arc<Db>,
}

type Reply = oneshot::Receiver<Result<AppendAck, AppendErr>>;

fn store() -> Arc<dyn object_store::ObjectStore> {
    Arc::new(object_store::memory::InMemory::new())
}

impl Rig {
    async fn start(prefix: &str) -> Self {
        Self::over(prefix, store(), Vec::new()).await
    }

    /// The engine of the log `prefix` of `store`, which holds `rows` first.
    async fn over(
        prefix: &str,
        store: Arc<dyn object_store::ObjectStore>,
        rows: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Self {
        let db = crate::keyspace::db_builder(prefix, store.clone()).build();
        let db = Arc::new(db.await.unwrap());
        for (key, value) in &rows {
            db.put(key, value).await.unwrap();
        }
        if !rows.is_empty() {
            db.flush().await.unwrap();
        }
        let config = ShardConfig::default();
        let engine = ShardEngine::start(
            prefix.into(),
            db.clone(),
            store,
            config,
            None,
            Default::default(),
        );
        Self { engine, db }
    }

    async fn group(&self, ops: Vec<CommitOp>) {
        tokio::time::timeout(Duration::from_secs(5), self.engine.commit_group(ops))
            .await
            .expect("commit_group must not stall on held dispatch");
    }

    /// One append to `hash` billed to `project`, as its own group.
    async fn append(&self, hash: [u8; 16], project: &str, payload: &'static [u8]) {
        let (op, reply) = billed(hash, Some(project), payload);
        self.group(vec![op]).await;
        reply.await.unwrap().unwrap();
    }

    /// The stored bytes `hash`'s records take, and the project its tail
    /// names with the bytes it owns.
    async fn tail(&self, hash: [u8; 16]) -> (u64, String, u64) {
        let raw = self.db.get(tail_key(&hash)).await.unwrap().unwrap();
        let tail = stored_tail(&raw).unwrap();
        let usage = tail.usage.unwrap();
        (
            tail.unabsorbed_bytes,
            usage.project.to_string(),
            usage.owned_bytes,
        )
    }

    /// (project, version, records, bytes, owned) of each row past `acked`,
    /// and what the ledger holds once it took them.
    async fn sent(&self, acked: u64, max: usize) -> (Vec<Sent>, u64) {
        match self.engine.unsent_usage(acked, max).await.unwrap() {
            Some(page) => (page.snapshots.iter().map(figures).collect(), page.through),
            None => (Vec::new(), acked),
        }
    }

    async fn stop(self) {
        self.engine.begin_close();
        let wait = Duration::from_secs(5);
        self.engine.await_terminated(wait).await.unwrap();
    }
}

type Sent = (String, u64, u64, u64, u64);

fn figures(snapshot: &ShardProjectSnapshot) -> Sent {
    let BillingIdentity { container_id } = &snapshot.identity;
    (
        container_id.clone(),
        snapshot.usage_version,
        snapshot.ingest_records_month,
        snapshot.ingest_payload_bytes_month,
        snapshot.owned_frame_bytes_current,
    )
}

fn billed(hash: [u8; 16], project: Option<&str>, payload: &'static [u8]) -> (CommitOp, Reply) {
    let (resp, reply) = oneshot::channel();
    let request = AppendReq {
        hash,
        route: hash,
        enqueued_at: std::time::Instant::now(),
        entries: vec![Bytes::from_static(payload)],
        routing_key: String::new(),
        key_hash: [7; 16],
        producer_lineage: vec![],
        key_version: 1,
        subkey: [1; 32],
        ts_hint_ms: Some(77),
        seq: None,
        bytes: payload.len(),
        finish: AppendFinish::Open,
        billing: project.map(crate::shard::project),
        seal_gen: None,
        producer: None,
        deferred_error: None,
        sealed_reject_new: None,
        touch: None,
        usage: Arc::new(Default::default()),
        resp,
    };
    (CommitOp::Append(request), reply)
}

const A: [u8; 16] = [1; 16];
const B: [u8; 16] = [2; 16];
const C: [u8; 16] = [3; 16];

/// A group writes one row a project beside the records, whatever number of
/// the project's streams it appends to; each stream's tail names its project
/// and the stored bytes it owns, and the rows own their sum. A drain that
/// holds a row sends it again only once it changed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_group_writes_one_row_a_project_beside_its_records() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let rig = Rig::start("usage-rows").await;
    let of = [(A, "p", &b"four"[..]), (B, "p", b"sixsix"), (C, "q", b"x")];
    let (ops, replies): (Vec<_>, Vec<_>) = of
        .iter()
        .map(|(hash, project, payload)| billed(*hash, Some(project), payload))
        .unzip();
    rig.group(ops).await;
    for reply in replies {
        reply.await.unwrap().unwrap();
    }
    let mut owned = Vec::new();
    for (hash, project, _) in &of {
        let (stored, names, owns) = rig.tail(*hash).await;
        assert!(stored > 0);
        assert_eq!((names.as_str(), owns), (*project, stored));
        owned.push(owns);
    }
    let p = ("p".to_owned(), 1, 2, 10, owned[0] + owned[1]);
    let q = ("q".to_owned(), 2, 1, 1, owned[2]);
    assert_eq!(rig.sent(0, 10).await, (vec![p.clone(), q.clone()], 2));
    assert_eq!(rig.sent(1, 10).await, (vec![q.clone()], 2));
    assert_eq!(
        rig.sent(0, 1).await,
        (vec![p], 1),
        "a page stops at its bound"
    );
    assert_eq!(rig.sent(2, 10).await, (vec![], 2));
    assert_eq!(rig.engine.unsent_rows(1).await.unwrap(), 1);
    assert!(rig.engine.owes_usage(1).await.unwrap());
    assert!(!rig.engine.owes_usage(2).await.unwrap());

    rig.append(A, "p", b"more").await;
    let more = rig.tail(A).await.2;
    let p = ("p".to_owned(), 3, 3, 14, more + owned[1]);
    assert_eq!(
        rig.sent(0, 10).await,
        (vec![q, p.clone()], 3),
        "in the order they changed"
    );
    assert_eq!(rig.sent(2, 10).await, (vec![p], 3));
    assert_eq!(stored_usage(&rig.db).await.len(), 2);
    rig.stop().await;
}

/// R13: a group whose usage rows cannot be read is refused whole, staging
/// nothing, and the next one commits on the rows as they were. A group that
/// changes no usage reads none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn r13_a_failed_usage_read_refuses_its_group_and_leaves_the_rows() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let log = store();
    let rig = Rig::over("usage-fault", log.clone(), Vec::new()).await;
    rig.append(A, "p", b"one").await;
    let before = rig.sent(0, 10).await;
    rig.db.flush().await.unwrap();
    rig.stop().await;

    let rig = Rig::over("usage-fault", log, Vec::new()).await;
    fail_usage_read("usage-fault");
    let (unbilled, fine) = billed(B, None, b"free");
    rig.group(vec![unbilled]).await;
    assert_eq!(
        fine.await.unwrap().unwrap().next_offset,
        1,
        "no usage row read"
    );
    let (first, refused) = billed(A, Some("p"), b"two");
    let (beside, also) = billed(C, None, b"three");
    rig.group(vec![first, beside]).await;
    for reply in [refused, also] {
        let error = reply.await.unwrap().unwrap_err();
        assert!(format!("{error:?}").contains("injected usage read failure"));
    }
    assert_eq!(rig.sent(0, 10).await, before);
    rig.append(A, "p", b"two").await;
    let (rows, through) = rig.sent(before.1, 10).await;
    assert_eq!((rows[0].1, rows[0].2, rows[0].3, through), (2, 2, 6, 2));
    rig.stop().await;
}

/// A purge gives the stream's bytes back in the group that deletes its tail,
/// and the project's ingest stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_purged_streams_bytes_leave_its_project_with_its_tail() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let rig = Rig::start("usage-purge").await;
    rig.append(A, "p", b"kept").await;
    rig.append(B, "p", b"gone!").await;
    let kept = rig.tail(A).await.2;
    rig.engine.request_purge(B, 0).await.unwrap();
    rig.engine.purge_stream(B).await.unwrap();
    assert_eq!(rig.db.get(tail_key(&B)).await.unwrap(), None);
    let p = ("p".to_owned(), 3, 2, 9, kept);
    assert_eq!(rig.sent(2, 10).await, (vec![p], 3));
    rig.stop().await;
}

/// Only durable rows are sent: with the log's flushes held back, a group's
/// row is applied and owed, and no page carries it until it is durable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_row_is_sent_once_it_is_durable() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let log = store();
    let settings = slatedb::config::Settings {
        flush_interval: None,
        ..Default::default()
    };
    let db = crate::keyspace::db_builder("usage-durable", log.clone()).with_settings(settings);
    let db = Arc::new(db.build().await.unwrap());
    let config = ShardConfig::default();
    let maintenance = Default::default();
    let engine = ShardEngine::start(
        "usage-durable".into(),
        db.clone(),
        log,
        config,
        None,
        maintenance,
    );
    let gate = engine.test_hold_dispatch().await;
    let rig = Rig {
        engine: engine.clone(),
        db,
    };
    let (op, reply) = billed(A, Some("p"), b"one");
    rig.group(vec![op]).await;
    assert_eq!(rig.engine.unsent_rows(0).await.unwrap(), 1);
    assert_eq!(rig.sent(0, 10).await, (vec![], 0), "not durable");
    drop(gate);
    reply.await.unwrap().unwrap();
    rig.db.flush().await.unwrap();
    let (rows, through) = rig.sent(0, 10).await;
    assert_eq!((rows.len(), through), (1, 1));
    rig.stop().await;
}

/// What a split gives a child: its streams' tails, the parent's rows closed
/// (one of its own, and one the parent was handed itself), and the mark. The
/// handed rows are sent under their own homes, no more at once than a page
/// holds, and then deleted; the child's own are not sent until its streams
/// are counted, and then own every stream's bytes since the split, one purged
/// before the count included in none of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_split_child_counts_its_streams_and_sends_the_parents_rows() {
    let now = month_start_ms(2026, 5) + 1_000_000;
    let _clock = Clock::at(now).await;
    let split = now - 60_000;
    let mut parent = ProjectUsage::opened(split);
    parent.own(split, 1_000);
    parent.stamp(4);
    let handed = [8, 9].map(|home| project_usage::key(home, "p"));
    let mut rows = vec![project_usage::mark_row(split)];
    rows.extend(handed.iter().map(|key| (key.clone(), parent.encode())));
    let rig = Rig::over("usage-child", store(), rows).await;
    let mut tails = slatedb::WriteBatch::new();
    for (hash, project, owned) in [(A, "p", 300), (B, "p", 500), (C, "q", 7)] {
        seed_billed(&mut tails, &hash, (project, owned), &TailFields::default());
    }
    rig.db.write(tails).await.unwrap();

    rig.append(A, "p", b"after").await;
    let (_, _, owned) = rig.tail(A).await;
    rig.engine.request_purge(B, 0).await.unwrap();
    rig.engine.purge_stream(B).await.unwrap();
    // The child's own row changed, and two were handed over.
    assert_eq!(rig.engine.unsent_rows(0).await.unwrap(), 3);
    let page = async |max| rig.engine.unsent_usage(0, max).await.unwrap().unwrap();
    let of = |page: &super::UsagePage| page.snapshots.iter().map(figures).collect::<Vec<_>>();
    let inherited = ("p".to_owned(), 4, 0, 0, 1_000);
    let one = page(1).await;
    assert_eq!((of(&one), one.through), (vec![inherited.clone()], 0));
    assert_eq!(one.handed_over, handed[..1]);
    let both = page(10).await;
    assert_eq!(of(&both), [inherited.clone(), inherited.clone()]);
    assert_eq!(both.snapshots[1].shard_home, 9);

    rig.engine.count_project_usage().await.unwrap();
    rig.engine.count_project_usage().await.unwrap();
    let counted = page(10).await;
    assert_eq!(counted.handed_over, handed);
    let p = ("p".to_owned(), 3, 1, 5, owned);
    let q = ("q".to_owned(), 4, 0, 0, 7);
    assert_eq!(of(&counted), [inherited.clone(), inherited, p, q]);
    let own = counted.snapshots[2..].iter();
    let storage: Vec<_> = own.map(|s| s.storage_byte_ms_month.as_str()).collect();
    assert_eq!(storage, ["48000000", "420000"], "since the split");
    let marked = |row: &StoredUsage| matches!(row, StoredUsage::Uncounted { .. });
    assert!(!stored_usage(&rig.db).await.iter().any(marked));

    assert!(rig.engine.owes_usage(counted.through).await.unwrap());
    let forgotten = rig.engine.forget_handed_over(&counted.handed_over).await;
    forgotten.unwrap();
    assert!(!rig.engine.owes_usage(counted.through).await.unwrap());
    assert_eq!(stored_usage(&rig.db).await.len(), 2, "its own two rows");
    rig.stop().await;
}

/// Waits until exactly `n` operations wait in the committer's queue.
async fn queued(rig: &Rig, n: usize) {
    let wait = async {
        while rig.engine.queued_ops() != n {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    let bound = Duration::from_secs(5);
    tokio::time::timeout(bound, wait).await.expect("the queue");
}

/// Until a child's streams are counted it owes the ledger, whatever the
/// ledger holds of it; a count its engine closed under is not one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_count_the_engine_closed_under_is_refused() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let rows = vec![project_usage::mark_row(1)];
    let rig = Rig::over("usage-uncounted", store(), rows).await;
    assert!(rig.engine.owes_usage(u64::MAX).await.unwrap());
    assert_eq!(rig.engine.unsent_rows(u64::MAX).await.unwrap(), 0);
    // The committer parks behind an earlier operation, so the count waits in
    // its queue when the engine closes.
    let held = rig.engine.test_hold_commit().await;
    let (first, _reply) = billed(A, None, b"first");
    rig.engine.tx.try_send(first).unwrap();
    queued(&rig, 0).await;
    let count = rig.engine.count_project_usage();
    let close = async {
        queued(&rig, 1).await;
        rig.engine.begin_close();
        drop(held);
    };
    let (counted, ()) = futures_util::future::join(count, close).await;
    let refused = counted.unwrap_err().to_string();
    assert_eq!(refused, "the engine closed");
    let wait = Duration::from_secs(5);
    rig.engine.await_terminated(wait).await.unwrap();
}

/// What the ledger holds of a log only grows, each log on its own.
#[test]
fn acknowledged_changes_only_grow() {
    let acks = UsageAcks::default();
    acks.note(1, 5);
    acks.note(2, 9);
    acks.note(1, 3);
    assert_eq!([1, 2, 3].map(|home| acks.through(home)), [5, 9, 0]);
    acks.note(1, 6);
    assert_eq!(acks.through(1), 6);
}

/// Two concurrent `count_project_usage` callers (for instance the usage
/// drainer racing a split or merge prepare) count the inherited streams
/// strictly once: neither `owned_bytes` nor `storage_byte_ms_month` doubles.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn concurrent_count_project_usage_counts_once() {
    let now = month_start_ms(2026, 5) + 1_000_000;
    let _clock = Clock::at(now).await;
    let split = now - 60_000;
    let rows = vec![project_usage::mark_row(split)];
    let rig = Rig::over("usage-concurrent-count", store(), rows).await;
    let mut tails = slatedb::WriteBatch::new();
    seed_billed(&mut tails, &A, ("p", 400), &TailFields::default());
    rig.db.write(tails).await.unwrap();

    let held = rig.engine.test_hold_commit().await;
    let (first, _reply) = billed(B, None, b"first");
    rig.engine.tx.try_send(first).unwrap();
    queued(&rig, 0).await;
    let release = async {
        queued(&rig, 1).await;
        drop(held);
    };
    let ((a, b), ()) = futures_util::future::join(
        futures_util::future::join(
            rig.engine.count_project_usage(),
            rig.engine.count_project_usage(),
        ),
        release,
    )
    .await;
    a.unwrap();
    b.unwrap();
    let page = rig.engine.unsent_usage(0, 10).await.unwrap().unwrap();
    let p = page
        .snapshots
        .iter()
        .find(|s| s.identity.container_id == "p")
        .unwrap();
    assert_eq!(
        (figures(p).4, p.storage_byte_ms_month.as_str()),
        (400, "24000000")
    );
    rig.stop().await;
}

/// Duplicate `CountStep` operations arriving in one commit group or after the
/// count has already published are ignored by `GroupUsage::count`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn duplicate_count_steps_in_one_or_later_group_are_ignored() {
    use super::CountStep;
    use crate::shard::seal::SealCommit;
    use crate::tenant::ProjectId;
    use std::collections::HashMap;

    let now = month_start_ms(2026, 5) + 1_000_000;
    let _clock = Clock::at(now).await;
    let split = now - 60_000;
    let rig = Rig::over(
        "usage-dup-step",
        store(),
        vec![project_usage::mark_row(split)],
    )
    .await;
    rig.engine.read_usage().await.unwrap();
    let make = || {
        let (resp, rx) = tokio::sync::oneshot::channel();
        let mut owned = HashMap::new();
        owned.insert(ProjectId::new("p").unwrap(), 500);
        (
            CommitOp::Seal(Box::new(SealCommit::Count(CountStep {
                since_ms: split,
                owned,
                resp,
            }))),
            rx,
        )
    };
    // Two CountSteps in one group (hits `self.counted == true`).
    let ((op1, rx1), (op2, rx2)) = (make(), make());
    rig.group(vec![op1, op2]).await;
    assert!(
        rx1.await.is_err() && rx2.await.is_err(),
        "group 1 committed"
    );
    // A third CountStep after `since_ms` is cleared (hits `since_ms.is_none()`).
    let (op3, rx3) = make();
    rig.group(vec![op3]).await;
    assert!(rx3.await.is_err(), "group 2 committed without error");
    assert!(
        !rig.engine.is_closed(),
        "engine stays open after duplicate count"
    );
    rig.db.flush().await.unwrap();
    let page = rig.engine.unsent_usage(0, 10).await.unwrap().unwrap();
    let p = page
        .snapshots
        .iter()
        .find(|s| s.identity.container_id == "p")
        .unwrap();
    assert_eq!(
        (figures(p).4, p.storage_byte_ms_month.as_str()),
        (500, "30000000")
    );
    rig.stop().await;
}

/// A `SealCommit::Count` arriving as the first group on a fresh engine loads
/// stored usage rows via `changes_usage` before staging, preserving prior
/// ingest counters and adding the counted bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn first_group_seal_count_loads_stored_usage_rows() {
    use super::CountStep;
    use crate::shard::seal::SealCommit;
    use crate::tenant::ProjectId;
    use std::collections::HashMap;

    let now = month_start_ms(2026, 5) + 1_000_000;
    let _clock = Clock::at(now).await;
    let split = now - 60_000;
    let rig = Rig::start("usage-fresh-count").await;
    let home = rig.engine.home();
    let mut existing = ProjectUsage::opened(split);
    existing.own(split, 1_000);
    existing.ingest(5, 70);
    existing.stamp(1);
    rig.db
        .put(project_usage::key(home, "p"), existing.encode())
        .await
        .unwrap();
    let (mark_k, mark_v) = project_usage::mark_row(split);
    rig.db.put(mark_k, mark_v).await.unwrap();
    rig.db.flush().await.unwrap();
    // Do NOT call `rig.engine.read_usage()` here: `prepare` must load usage
    // rows because `changes_usage` recognizes `CommitOp::Seal(Count)`.
    let (resp, rx) = oneshot::channel();
    let owned = HashMap::from([(ProjectId::new("p").unwrap(), 500)]);
    let op = CommitOp::Seal(Box::new(SealCommit::Count(CountStep {
        since_ms: split,
        owned,
        resp,
    })));
    rig.group(vec![op]).await;
    assert!(rx.await.is_err(), "count group committed");
    rig.db.flush().await.unwrap();
    let page = rig.engine.unsent_usage(1, 10).await.unwrap().unwrap();
    let p = page
        .snapshots
        .iter()
        .find(|s| s.identity.container_id == "p")
        .expect("updated project snapshot past seq 1");
    assert_eq!(
        (
            p.ingest_records_month,
            p.ingest_payload_bytes_month,
            p.owned_frame_bytes_current
        ),
        (5, 70, 1_500)
    );
    rig.stop().await;
}

/// Pins `LayoutState::{set_retry_sweep_cursor, take_retry_sweep_cursor}` inside
/// the `shard_layout` mutation owner's test slice (`Q-8A`).
#[test]
fn retry_sweep_cursor_round_trips_and_clears_on_take() {
    use crate::shard::layout::{LayoutState, RetrySweepCursor};
    let layout = LayoutState::default();
    let hash = [0x42u8; 16];
    let cursor = RetrySweepCursor {
        after: (123_456, 7),
        min_floor: 999_000,
    };
    assert_eq!(layout.take_retry_sweep_cursor(&hash), None);
    layout.set_retry_sweep_cursor(hash, cursor);
    assert_eq!(layout.take_retry_sweep_cursor(&hash), Some(cursor));
    assert_eq!(layout.take_retry_sweep_cursor(&hash), None);
}

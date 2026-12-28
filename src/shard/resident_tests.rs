//! What a group's cold streams load before it stages, and what stays on a
//! resident handle for the next group: a native queue's hot rows (`HotRows`)
//! among it. A group refused before its write leaves nothing behind.
#![cfg(test)]
use super::*;

const SEGMENT: [u8; 16] = [0x5e; 16];

struct Rig {
    engine: Arc<ShardEngine>,
}

impl Rig {
    async fn start(prefix: &str) -> Self {
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let db = Arc::new(
            crate::keyspace::db_builder(prefix, store.clone())
                .build()
                .await
                .unwrap(),
        );
        let maintenance = load_or_rebuild_maintenance(&db).await.unwrap();
        let engine = ShardEngine::start(
            prefix.into(),
            db,
            store,
            ShardConfig::default(),
            None,
            maintenance,
        );
        Self { engine }
    }

    /// One billed append of `payload` to `SEGMENT` as its own group; its reply.
    async fn append(&self, payload: &'static [u8]) -> Result<AppendAck, AppendErr> {
        let (append, reply) = append_op(payload);
        self.engine.commit_group(vec![append]).await;
        tokio::time::timeout(std::time::Duration::from_secs(5), reply)
            .await
            .unwrap()
            .unwrap()
    }

    /// The usage of the one project the rig's appends are billed to: its
    /// records and the bytes it owns.
    async fn billed(&self) -> (u64, u64) {
        let page = self.engine.unsent_usage(0, 10).await.unwrap().unwrap();
        let usage = &page.snapshots[0];
        (usage.ingest_records_month, usage.owned_frame_bytes_current)
    }

    async fn stop(self) {
        self.engine.begin_close();
        self.engine
            .await_terminated(std::time::Duration::from_secs(5))
            .await
            .unwrap();
    }
}

type AppendReply = oneshot::Receiver<Result<AppendAck, AppendErr>>;

/// A billed append of `payload` to `SEGMENT`, and its reply.
fn append_op(payload: &'static [u8]) -> (CommitOp, AppendReply) {
    append_op_to(SEGMENT, payload)
}

/// A billed append of `payload` to `hash`, and its reply.
fn append_op_to(hash: [u8; 16], payload: &'static [u8]) -> (CommitOp, AppendReply) {
    let (resp, reply) = oneshot::channel();
    let request = AppendReq {
        hash,
        route: [9; 16],
        enqueued_at: std::time::Instant::now(),
        entries: vec![Bytes::from_static(payload)],
        routing_key: "lane".into(),
        key_hash: [7; 16],
        producer_lineage: vec![],
        key_version: 1,
        subkey: [1; 32],
        ts_hint_ms: Some(77),
        seq: None,
        bytes: payload.len(),
        finish: AppendFinish::Open,
        billing: Some(project("proj")),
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

/// A seal fence on `SEGMENT`, which bills nothing, and its reply.
fn fence_op() -> (CommitOp, AppendReply) {
    let (resp, reply) = oneshot::channel();
    let fence = SealFenceReq {
        hash: SEGMENT,
        generation: 1,
        resp,
    };
    (CommitOp::SealFence(fence), reply)
}

/// A group refused before its write leaves the handle and the project's usage
/// as the last written group left them: the next group stages at the same
/// offset and bills two appends, not three.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_refused_group_leaves_nothing_on_the_handle() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let rig = Rig::start("resident-refused").await;
    rig.append(b"payload").await.unwrap();
    assert_eq!(
        rig.engine
            .evict_idle_handles(std::time::Duration::from_secs(600), 0),
        0,
        "a handle a group just used is not idle"
    );
    assert_eq!(rig.engine.resident_streams(), 1);
    let first = rig.billed().await;
    rig.engine.fail_next_group_for(SEGMENT);
    let (append, appended) = append_op(b"payload");
    let (fence, fenced) = fence_op();
    rig.engine.commit_group(vec![append, fence]).await;
    assert!(appended.await.unwrap().is_err(), "the group is refused");
    assert!(fenced.await.unwrap().is_err(), "with all its ops");
    assert_eq!(rig.billed().await, first);
    assert_eq!(rig.append(b"payload").await.unwrap().next_offset, 2);
    assert_eq!(rig.billed().await, (2, 2 * first.1));
    rig.stop().await;
}

/// A group of cold streams loads their handles together, not one after
/// another on the serial commit path: with every load held, all eight are in
/// flight at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_group_loads_its_cold_streams_together() {
    const STREAMS: u8 = 8;
    let rig = Rig::start("resident-cold").await;
    let hashes: Vec<[u8; 16]> = (0..STREAMS).map(|n| [0x60 + n; 16]).collect();
    for hash in &hashes {
        rig.engine.seed_fork_tail(*hash, *hash, 0).await.unwrap();
    }
    let load = super::seal::test_hooks::Hold::new();
    *rig.engine.layout.seal.hooks.load_hold.lock().unwrap() = Some(load.clone());
    let (ops, replies): (Vec<_>, Vec<_>) = hashes
        .iter()
        .map(|hash| append_op_to(*hash, b"payload"))
        .unzip();
    let group = rig.engine.commit_group(ops);
    let watch = async {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while load.entered.load(Ordering::Acquire) < u64::from(STREAMS)
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let together = load.entered.load(Ordering::Acquire);
        load.release();
        together
    };
    let ((), together) = futures_util::future::join(group, watch).await;
    assert_eq!(together, u64::from(STREAMS), "every load in flight at once");
    assert_eq!(rig.engine.resident_streams(), usize::from(STREAMS));
    for reply in replies {
        assert_eq!(reply.await.unwrap().unwrap().next_offset, 1);
    }
    rig.stop().await;
}

/// A group that appends notes how many records it adds to each stream, once a
/// beat has asked, and a group that only reads or refuses notes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_group_notes_the_records_it_adds_to_each_stream() {
    let rig = Rig::start("resident-growth").await;
    let other = [0x5f; 16];
    let taken = || {
        let growth = rig.engine.take_append_growth()?;
        Some([SEGMENT, other].map(|hash| {
            let stream = crate::keyspace::EntityHash::from_stored(hash);
            growth.get(&stream).copied()
        }))
    };
    assert_eq!(rig.append(b"before").await.unwrap().next_offset, 1);
    assert_eq!(taken(), None, "no beat had asked");
    let (ops, replies): (Vec<_>, Vec<_>) = [SEGMENT, other, SEGMENT]
        .map(|hash| append_op_to(hash, b"one"))
        .into_iter()
        .unzip();
    rig.engine.commit_group(ops).await;
    for reply in replies {
        reply.await.unwrap().unwrap();
    }
    assert_eq!(taken(), Some([Some(2), Some(1)]), "one group");
    rig.engine.fail_next_group_for(SEGMENT);
    assert!(rig.append(b"refused").await.is_err());
    assert_eq!(taken(), Some([None, None]), "a read and a refused group");
    rig.stop().await;
}

async fn native_group(
    engine: &ShardEngine,
    hash: [u8; 16],
    op: crate::native_queue::NqOp,
) -> crate::native_queue::NqResult {
    let (resp, reply) = oneshot::channel();
    engine
        .commit_group(vec![CommitOp::NativeQueue { hash, op, resp }])
        .await;
    tokio::time::timeout(std::time::Duration::from_secs(5), reply)
        .await
        .unwrap()
        .unwrap()
}

/// The queue's state row as a group that changes nothing leaves it resident.
async fn touched_state(rig: &Rig, hash: [u8; 16]) -> crate::native_queue::rows::StateRow {
    let again = crate::native_queue::NqOp::Create {
        cfg: Default::default(),
        project: project("p"),
    };
    native_group(&rig.engine, hash, again).await.unwrap();
    rig.engine.hot_native_state(&hash).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn native_queue_hot_rows_skip_store_reads_and_drop_on_reject() {
    use crate::native_queue::{
        NqOp, NqOut, QueueConfig, SendMessage, SettleItem, SettleKind, Token,
    };
    let rig = Rig::start("resident-native-hot").await;
    let hash = [0x6a; 16];
    let send = |body: &[u8]| NqOp::Send {
        messages: vec![SendMessage {
            envelope: bytes::Bytes::copy_from_slice(body),
            deliver_at: None,
            dedup_tag: None,
        }],
        subkey: [0x11; 32],
        key_version: 0,
    };
    let claim = || NqOp::Claim {
        settle: Vec::new(),
        max: 1,
        max_bytes: 1 << 20,
        lease_ms: Some(30_000),
        prepared: Vec::new(),
    };
    // Prime the queue and resident handle.
    let created = native_group(
        &rig.engine,
        hash,
        NqOp::Create {
            cfg: QueueConfig::default(),
            project: project("p"),
        },
    )
    .await;
    assert!(matches!(created, Ok(NqOut::Config { created: true, .. })));

    let state_reads = super::test_support::hold_native_state_reads("resident-native-hot");
    let row_reads = super::test_support::hold_native_row_reads("resident-native-hot");
    state_reads.release();
    row_reads.release();

    // Full send -> claim -> ack across 3 separate commit groups on the hot handle:
    // zero store reads and gauges settled in memory after each commit.
    assert!(matches!(
        native_group(&rig.engine, hash, send(b"m1")).await,
        Ok(NqOut::Sent(ref v)) if v.len() == 1
    ));
    assert_eq!(
        rig.engine.layout.queue_gauges.staged_generation(),
        None,
        "committed group must settle staged queue gauges in memory"
    );
    let NqOut::Claimed { deliveries, .. } = native_group(&rig.engine, hash, claim()).await.unwrap()
    else {
        panic!("expected claimed");
    };
    assert_eq!(deliveries.len(), 1);
    assert_eq!(rig.engine.layout.queue_gauges.staged_generation(), None);
    let tok = Token {
        offset: deliveries[0].offset,
        lease_gen: deliveries[0].lease_gen,
    };
    let ack = NqOp::Settle {
        items: vec![SettleItem {
            token: tok,
            kind: SettleKind::Ack,
            code: None,
        }],
    };
    assert!(matches!(
        native_group(&rig.engine, hash, ack).await,
        Ok(NqOut::Settled { results: ref v, .. }) if v.len() == 1
    ));
    assert_eq!(rig.engine.layout.queue_gauges.staged_generation(), None);
    assert_eq!(
        (state_reads.total(), row_reads.total()),
        (0, 0),
        "hot resident native queue must execute send+claim+ack with 0 store reads"
    );

    // A rejected group (failpoint) must not publish provisional state to HotRows.
    rig.engine.fail_next_group_for(SEGMENT);
    let (trip, trip_reply) = append_op(b"trip");
    let (nq_resp, nq_reply) = oneshot::channel();
    rig.engine
        .commit_group(vec![
            CommitOp::NativeQueue {
                hash,
                op: send(b"dropped"),
                resp: nq_resp,
            },
            trip,
        ])
        .await;
    assert!(trip_reply.await.unwrap().is_err());
    assert!(nq_reply.await.unwrap().is_err());
    let stats = touched_state(&rig, hash).await;
    assert_eq!(stats.counters.sent, 1);
    assert_eq!(stats.counters.acked, 1);
    assert_eq!(stats.queued_messages, 0);
    // Clearing hot native rows forces a clean reload from SlateDB.
    rig.engine.clear_hot_native();
    assert_eq!(touched_state(&rig, hash).await, stats);
    assert!(state_reads.total() >= 1);
    assert_pressure_binding(&rig.engine, &hash);
    rig.stop().await;
}

fn assert_pressure_binding(engine: &ShardEngine, hash: &[u8; 16]) {
    let handle = engine.resident_handle(hash).unwrap();
    assert!(!handle.has_pressure());
    let quotas = crate::quota::QuotaRegistry::default();
    let pid = crate::tenant::ProjectId::new("proj_hot").unwrap();
    let _guard = quotas
        .admit(&pid, &crate::project_policy::ProjectQuotas::default(), 0)
        .unwrap();
    handle.bind_pressure(quotas.pressure_handle(&pid).unwrap());
    assert!(handle.has_pressure());
}

#[test]
fn native_hot_cache_bounds_key_parsing_and_row_lookup() {
    use super::resident::{HotRow, HotRows, NativeHot, parse_native_offset_key};
    use crate::native_queue::keys;
    use crate::native_queue::rows::StateRow;
    use std::collections::BTreeMap;

    let hash = [0x42u8; 16];
    let dkey = keys::by_offset(&hash, keys::DELIVERY, 7);
    let rkey = keys::by_offset(&hash, keys::RANGE, 3);
    assert_eq!(parse_native_offset_key(&dkey), Some((keys::DELIVERY, 7)));
    assert_eq!(parse_native_offset_key(&rkey), Some((keys::RANGE, 3)));
    assert_eq!(parse_native_offset_key(&dkey[..25]), None);
    let mut bad_tag = dkey;
    bad_tag[16] = b'S';
    assert_eq!(parse_native_offset_key(&bad_tag), None);

    let mut hot = NativeHot::new(StateRow {
        range_bytes: 64,
        ..StateRow::default()
    });
    assert!(!hot.has_delivery(0));
    assert!(!hot.has_range(0));
    for i in 0..256u64 {
        hot.seed_delivery(i, vec![1]);
    }
    assert!(hot.has_delivery(0) && hot.has_delivery(255));
    // Updating an existing delivery at exact cap must not wipe sibling entries.
    hot.seed_delivery(0, vec![5]);
    assert!(hot.has_delivery(0) && hot.has_delivery(255));
    // 257th distinct insert evicts only the oldest (lowest-offset) entry so
    // hot sibling entries survive without cyclic cold reloads.
    hot.seed_delivery(256, vec![9]);
    assert!(
        !hot.has_delivery(0)
            && hot.has_delivery(1)
            && hot.has_delivery(255)
            && hot.has_delivery(256)
    );

    for i in 0..32u64 {
        hot.seed_range(i, Some(vec![2]));
    }
    assert!(hot.has_range(0) && hot.has_range(31));
    // Updating an existing range at exact cap must not wipe sibling entries.
    hot.seed_range(0, Some(vec![6]));
    assert!(hot.has_range(0) && hot.has_range(31));
    hot.seed_range(32, None);
    assert!(!hot.has_range(0) && hot.has_range(1) && hot.has_range(31) && hot.has_range(32));

    let mut rows = HotRows::default();
    assert!(rows.native_mut().is_none());
    assert!(matches!(rows.native_row(keys::DELIVERY, 1), HotRow::Miss));
    rows.seed_native_if_absent(None);
    assert!(matches!(rows.take_native_state(), HotRow::Hit(None)));
    assert!(matches!(rows.take_native_state(), HotRow::Miss));
    rows.seed_native_if_absent(Some(hot));
    assert!(rows.native().is_some());
    assert!(rows.native_mut().is_some());
    // Second seed_native_if_absent does not overwrite an already-resident cache.
    let other = StateRow {
        frontier: 99,
        ..StateRow::default()
    };
    rows.seed_native_if_absent(Some(NativeHot::new(other)));
    assert_eq!(rows.native().unwrap().state.frontier, 0);
    assert!(matches!(
        rows.native_row(keys::DELIVERY, 256),
        HotRow::Hit(Some(ref v)) if v == &[9]
    ));
    assert!(matches!(
        rows.native_row(keys::RANGE, 32),
        HotRow::Hit(None)
    ));
    assert!(matches!(rows.native_row(keys::LEASES, 0), HotRow::Miss));

    // Applying a stage updates deliveries/ranges, clears on delete, and drops when !exists.
    let mut staged = BTreeMap::new();
    staged.insert(keys::by_offset(&hash, keys::DELIVERY, 256), None);
    staged.insert(keys::by_offset(&hash, keys::DELIVERY, 10), Some(vec![7]));
    staged.insert(keys::by_offset(&hash, keys::RANGE, 5), Some(vec![8]));
    let mut st = StateRow {
        range_bytes: 10,
        ..StateRow::default()
    };
    rows.keep_native(st.clone(), true, staged);
    assert!(matches!(rows.native_row(keys::DELIVERY, 256), HotRow::Miss));
    assert!(matches!(
        rows.native_row(keys::DELIVERY, 10),
        HotRow::Hit(Some(ref v)) if v == &[7]
    ));
    assert!(matches!(
        rows.native_row(keys::RANGE, 5),
        HotRow::Hit(Some(ref v)) if v == &[8]
    ));
    st.deleting = true;
    rows.keep_native(st.clone(), true, BTreeMap::new());
    assert!(matches!(rows.native_row(keys::DELIVERY, 10), HotRow::Miss));
    rows.keep_native(st, false, BTreeMap::new());
    assert!(rows.native().is_none());
}

async fn claim_and_ack(rig: &Rig, hash: [u8; 16]) -> crate::native_queue::rows::StateRow {
    use crate::native_queue::{NqOp, NqOut, SettleItem, SettleKind, Token};
    let claimed = rig
        .engine
        .submit_native_queue(
            hash,
            NqOp::Claim {
                settle: Vec::new(),
                max: 1,
                max_bytes: 1 << 20,
                lease_ms: None,
                prepared: Vec::new(),
            },
        )
        .await
        .unwrap();
    let NqOut::Claimed { deliveries, .. } = claimed else {
        panic!("expected claimed delivery");
    };
    let tok = Token {
        offset: deliveries[0].offset,
        lease_gen: deliveries[0].lease_gen,
    };
    rig.engine
        .submit_native_queue(
            hash,
            NqOp::Settle {
                items: vec![SettleItem {
                    token: tok,
                    kind: SettleKind::Ack,
                    code: None,
                }],
            },
        )
        .await
        .unwrap();
    rig.engine.hot_native_state(&hash).expect("hot state")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn keep_hot_rows_tracks_staged_native_queue_debt_deltas_and_clears_prev() {
    use crate::native_queue::{NqOp, QueueConfig, SendMessage};

    let rig = Rig::start("res-queue-debt").await;
    let hash = [0x99; 16];
    let create = NqOp::Create {
        cfg: QueueConfig::default(),
        project: project("p"),
    };
    rig.engine.submit_native_queue(hash, create).await.unwrap();

    // Seed summary at (0, None) before any debt is staged.
    let epoch = rig.engine.layout.queue_debt.begin_capture();
    rig.engine.layout.queue_debt.finish_capture(epoch, 0, None);
    assert_eq!(rig.engine.layout.queue_debt.bound(), Some((0, None)));

    let msg = |body: &'static [u8]| SendMessage {
        envelope: bytes::Bytes::from_static(body),
        deliver_at: None,
        dedup_tag: None,
    };
    let send = NqOp::Send {
        messages: vec![msg(b"alpha"), msg(b"beta")],
        subkey: [0u8; 32],
        key_version: 0,
    };
    rig.engine.submit_native_queue(hash, send).await.unwrap();

    let state1 = claim_and_ack(&rig, hash).await;
    assert!(state1.debt_bytes > 0, "ack creates deletion debt");
    assert_eq!(
        rig.engine.layout.queue_debt.bound(),
        Some((state1.debt_bytes, Some(state1.debt_oldest_at)))
    );

    // Second claim+ack adds only the delta (state2 - state1), not state2 again.
    let state2 = claim_and_ack(&rig, hash).await;
    assert!(state2.debt_bytes > state1.debt_bytes);
    assert_eq!(
        rig.engine.layout.queue_debt.bound(),
        Some((state2.debt_bytes, Some(state2.debt_oldest_at)))
    );

    // A non-debt group (stream append) clears `prev` so a fresh capture seeing 0 yields (0, None).
    rig.append(b"clear-prev").await.unwrap();
    let epoch = rig.engine.layout.queue_debt.begin_capture();
    rig.engine.layout.queue_debt.finish_capture(epoch, 0, None);
    assert_eq!(rig.engine.layout.queue_debt.bound(), Some((0, None)));

    rig.stop().await;
}

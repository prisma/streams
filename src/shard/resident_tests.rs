//! A stream's billing meta and consumer records stay on its resident
//! handle once a commit group read or staged them: the next group takes
//! them from there, not from the store (the billing meta on the applied
//! tail, layout 6 f3; the records in `HotRows`). A group refused before its
//! write leaves nothing behind.
#![cfg(test)]
use super::*;
use crate::queue::{ConsumerConfig, ConsumerLifecycle, ConsumerRecord, QueueOp, QueueOut};

const SEGMENT: [u8; 16] = [0x5e; 16];

struct Rig {
    engine: Arc<ShardEngine>,
    db: Arc<Db>,
    /// The static-row reads already counted at this log's address when the
    /// rig opened it: the counters are keyed by the `Db`'s address, which a
    /// log another test freed may have used before.
    reads_before: u64,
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
            db.clone(),
            store,
            ShardConfig::default(),
            None,
            maintenance,
        );
        let reads_before = super::test_support::billing_row_io_on(&db).1;
        Self {
            engine,
            db,
            reads_before,
        }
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

    /// One queue op on `SEGMENT` as its own group; its reply.
    async fn queue(&self, op: QueueOp) -> Result<QueueOut, String> {
        let (op, reply) = queue_op(op);
        self.engine.commit_group(vec![op]).await;
        tokio::time::timeout(std::time::Duration::from_secs(5), reply)
            .await
            .unwrap()
            .unwrap()
    }

    /// `consumer`'s record as a config read answers it.
    async fn config(&self, consumer: &str) -> Option<ConsumerRecord> {
        match self
            .queue(QueueOp::ConfigGet {
                consumer: consumer.into(),
            })
            .await
        {
            Ok(QueueOut::Config { rec, .. }) => rec,
            other => panic!("a config read answers its record: {other:?}"),
        }
    }

    /// The stored billing meta of `hash`: its static row with the usage
    /// counters its tail carries (layout 6, f3).
    async fn billing_of(&self, hash: &[u8; 16]) -> crate::billing::SegmentBillingMetaV1 {
        super::test_support::stored_billing(&self.db, hash)
            .await
            .expect("a stored billing row")
    }

    /// The stored billing meta of `SEGMENT`.
    async fn billing_row(&self) -> crate::billing::SegmentBillingMetaV1 {
        self.billing_of(&SEGMENT).await
    }

    /// How many static billing rows the engine read from the store since
    /// the rig opened its log.
    fn static_reads(&self) -> u64 {
        super::test_support::billing_row_io_on(&self.db).1 - self.reads_before
    }

    /// Store `planted_row()` as `hash`'s billing meta, before any engine
    /// group touches the stream: its static row and a tail carrying its
    /// counters.
    async fn plant(&self, hash: &[u8; 16]) {
        let mut batch = WriteBatch::new();
        super::test_support::seed_billing(&mut batch, hash, &planted_row(), &TailFields::default());
        self.db.write(batch).await.unwrap();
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
        billing: Some(Arc::new(crate::billing::BillingRef {
            identity: crate::billing::BillingIdentity {
                container_id: "proj".into(),
                stream_id: "epoch-1".into(),
                stream_name: "orders".into(),
            },
            segment_id: 0,
        })),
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

/// A queue op on `SEGMENT`, and its reply.
fn queue_op(op: QueueOp) -> (CommitOp, oneshot::Receiver<Result<QueueOut, String>>) {
    let (resp, reply) = oneshot::channel();
    (
        CommitOp::Queue {
            hash: SEGMENT,
            op,
            resp,
        },
        reply,
    )
}

/// A valid stored billing row of `SEGMENT`: five records, version 8.
fn planted_row() -> crate::billing::SegmentBillingMetaV1 {
    crate::billing::SegmentBillingMetaV1 {
        v: 1,
        project_id: "proj".into(),
        stream_id: "epoch-1".into(),
        stream_name: "orders".into(),
        usage_version: 8,
        ingest_payload_bytes_total: 35,
        ingest_records_total: 5,
        ..Default::default()
    }
}

fn config() -> ConsumerConfig {
    ConsumerConfig {
        visibility_timeout_ms: 30_000,
        max_attempts: 5,
        dead_letter_stream: None,
        dead_letter_epoch: None,
        max_batch_records: 10,
    }
}

/// The second billed group never reads the row the first one staged, nor
/// does a group between them that bills nothing let go of it: the engine
/// reads the stream's static row from the store once, and the second
/// group's counters carry both appends' totals. Its month counter needs
/// both appends in one billing month, so it holds the billing clock
/// against the tests that inject one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_group_bills_on_the_row_its_predecessor_left_on_the_handle() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let rig = Rig::start("resident-billing").await;
    assert_eq!(rig.append(b"payload").await.unwrap().next_offset, 1);
    let first = rig.billing_row().await;
    assert_eq!(
        (first.ingest_records_total, first.usage_version),
        (1, 1),
        "the first group staged the row"
    );
    let reads = rig.static_reads();
    assert_eq!(rig.config("x").await, None, "a group that bills nothing");
    assert_eq!(rig.append(b"payload").await.unwrap().next_offset, 2);
    assert_eq!(rig.static_reads(), reads, "the second group read no row");
    let second = rig.billing_row().await;
    assert_eq!(
        (
            second.ingest_records_total,
            second.ingest_payload_bytes_total,
            second.month_ingest_records,
            second.usage_version,
            second.stream_id.as_str(),
        ),
        (2, 14, 2, 2, "epoch-1")
    );
    rig.stop().await;
}

/// A group refused before its write leaves the handle's rows as the last
/// written group left them: the next group bills two appends, not three,
/// and the consumer the refused group created does not exist.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_refused_group_leaves_no_billing_row_on_the_handle() {
    let rig = Rig::start("resident-billing-refused").await;
    rig.append(b"payload").await.unwrap();
    assert_eq!(
        rig.engine
            .evict_idle_handles(std::time::Duration::from_secs(600), 0),
        0,
        "a handle a group just used is not idle"
    );
    assert_eq!(rig.engine.resident_streams(), 1);
    rig.engine.fail_next_group_for(SEGMENT);
    let (append, appended) = append_op(b"payload");
    let (put, created) = queue_op(QueueOp::ConfigPut {
        consumer: "c".into(),
        cfg: config(),
    });
    rig.engine.commit_group(vec![append, put]).await;
    assert!(appended.await.unwrap().is_err(), "the group is refused");
    assert!(created.await.unwrap().is_err(), "with all its ops");
    assert_eq!(rig.billing_row().await.ingest_records_total, 1);
    assert_eq!(rig.config("c").await, None, "the refused put is not held");
    assert_eq!(rig.append(b"payload").await.unwrap().next_offset, 2);
    let row = rig.billing_row().await;
    assert_eq!((row.ingest_records_total, row.usage_version), (2, 2));
    rig.stop().await;
}

/// A record a config read loaded, and one a group wrote, are answered from
/// the handle afterwards; a lifecycle change replaces the held record, and
/// a deleted one is let go of.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_consumer_record_stays_on_the_handle_after_its_group() {
    let rig = Rig::start("resident-config").await;
    let stored = ConsumerRecord {
        generation: 3,
        state: ConsumerLifecycle::Active,
        config: config(),
    };
    let key = crate::queue::config_key(&SEGMENT, "loaded");
    rig.db
        .put(&key, serde_json::to_vec(&stored).unwrap())
        .await
        .unwrap();
    assert_eq!(rig.config("loaded").await, Some(stored.clone()));
    rig.db.delete(&key).await.unwrap();
    assert_eq!(
        rig.config("loaded").await,
        Some(stored),
        "the loaded record is held"
    );
    let created = match rig
        .queue(QueueOp::ConfigPut {
            consumer: "c".into(),
            cfg: config(),
        })
        .await
    {
        Ok(QueueOut::Config {
            rec: Some(rec),
            created: true,
            ..
        }) => rec,
        other => panic!("the put creates generation 1: {other:?}"),
    };
    let key = crate::queue::config_key(&SEGMENT, "c");
    rig.db.delete(&key).await.unwrap();
    assert_eq!(
        rig.config("c").await,
        Some(created.clone()),
        "written, held"
    );
    rig.queue(QueueOp::ConfigLifecycle {
        consumer: "c".into(),
        expect_gen: 1,
        deleting: true,
    })
    .await
    .unwrap();
    let deleting = ConsumerRecord {
        state: ConsumerLifecycle::Deleting,
        ..created
    };
    assert_eq!(rig.config("c").await, Some(deleting.clone()));
    let raw = rig.db.get(&key).await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<ConsumerRecord>(&raw).unwrap(),
        deleting
    );
    rig.queue(QueueOp::ConfigLifecycle {
        consumer: "c".into(),
        expect_gen: 1,
        deleting: false,
    })
    .await
    .unwrap();
    rig.db.delete(&key).await.unwrap();
    assert_eq!(rig.config("c").await, None, "a deleted record is not held");
    rig.stop().await;
}

/// A consumer with no record is not held: a record that appears in the store
/// afterwards is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_consumer_without_a_record_is_read_again() {
    let rig = Rig::start("resident-config-absent").await;
    assert_eq!(rig.config("c").await, None);
    let stored = ConsumerRecord {
        generation: 1,
        state: ConsumerLifecycle::Active,
        config: config(),
    };
    rig.db
        .put(
            crate::queue::config_key(&SEGMENT, "c"),
            serde_json::to_vec(&stored).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rig.config("c").await, Some(stored));
    rig.stop().await;
}

/// A group that writes nothing still leaves the row it read on the handle:
/// the next group reads no row and bills on the planted totals.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_group_that_writes_nothing_leaves_its_billing_row_on_the_handle() {
    let rig = Rig::start("resident-billing-no-write").await;
    rig.plant(&SEGMENT).await;
    rig.engine
        .commit_group(vec![CommitOp::UsageAck {
            hash: SEGMENT,
            scope: UsageAckScope::ThroughVersion(7),
            month_final_keys: vec![],
        }])
        .await;
    assert_eq!(rig.billing_row().await.usage_version, 8, "nothing written");
    let reads = rig.static_reads();
    assert_eq!(reads, 1, "the acknowledgement read the row");
    rig.append(b"payload").await.unwrap();
    assert_eq!(rig.static_reads(), reads, "the append read no row");
    let row = rig.billing_row().await;
    assert_eq!((row.ingest_records_total, row.usage_version), (6, 9));
    rig.stop().await;
}

/// A handle made resident by a group that bills nothing holds no billing
/// meta: the first billed group reads the stream's static row, once, and
/// bills from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_resident_handle_without_a_billing_row_reads_the_store() {
    let rig = Rig::start("resident-billing-unheld").await;
    rig.plant(&SEGMENT).await;
    assert_eq!(rig.config("c").await, None);
    assert_eq!(rig.engine.resident_streams(), 1);
    assert_eq!(rig.static_reads(), 0, "the config read read no billing row");
    rig.append(b"payload").await.unwrap();
    rig.append(b"payload").await.unwrap();
    assert_eq!(rig.static_reads(), 1, "read once, then held");
    let row = rig.billing_row().await;
    assert_eq!(
        (
            row.ingest_records_total,
            row.ingest_payload_bytes_total,
            row.usage_version
        ),
        (7, 49, 10)
    );
    rig.stop().await;
}

/// A group of cold streams reads their billing rows together, not one
/// after another on the serial commit path: with every read held open,
/// all eight are in flight at once, and each stream bills on its own row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_group_reads_its_cold_streams_billing_rows_together() {
    const STREAMS: u8 = 8;
    let rig = Rig::start("resident-cold").await;
    let hashes: Vec<[u8; 16]> = (0..STREAMS).map(|n| [0x60 + n; 16]).collect();
    for hash in &hashes {
        rig.plant(hash).await;
    }
    let held = super::test_support::hold_billing_reads("resident-cold");
    let (ops, replies): (Vec<_>, Vec<_>) = hashes
        .iter()
        .map(|hash| append_op_to(*hash, b"payload"))
        .unzip();
    let group = rig.engine.commit_group(ops);
    let watch = async {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while held.in_flight() < usize::from(STREAMS) && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let together = held.most_in_flight();
        held.release();
        together
    };
    let ((), together) = tokio::join!(group, watch);
    assert_eq!(
        together,
        usize::from(STREAMS),
        "every cold row in flight at once"
    );
    assert_eq!(
        rig.engine.resident_streams(),
        usize::from(STREAMS),
        "each cold stream's handle is resident"
    );
    for reply in replies {
        assert_eq!(reply.await.unwrap().unwrap().next_offset, 1);
    }
    for hash in &hashes {
        let row = rig.billing_of(hash).await;
        assert_eq!((row.ingest_records_total, row.usage_version), (6, 9));
    }
    rig.stop().await;
}

/// **A cold billed stream's billing row is read beside its tail**, not after
/// it: with the tail's read held, the row's is already in flight. It is read
/// once, and the group bills on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_cold_streams_billing_row_is_read_beside_its_tail() {
    let rig = Rig::start("resident-beside").await;
    rig.plant(&SEGMENT).await;
    let load = super::seal::test_hooks::Hold::new();
    *rig.engine.layout.seal.hooks.load_hold.lock().unwrap() = Some(load.clone());
    let rows = super::test_support::hold_billing_reads("resident-beside");
    let (append, reply) = append_op(b"payload");
    let group = rig.engine.commit_group(vec![append]);
    let watch = async {
        load.wait_entered().await;
        let beside = released_at(&rows, 1).await;
        load.release();
        beside
    };
    let ((), beside) = futures_util::future::join(group, watch).await;
    assert_eq!(beside, 1, "billing rows read while the tail's read is held");
    assert_eq!(reply.await.unwrap().unwrap().next_offset, 1);
    assert_eq!(rows.total(), 1, "billing rows read");
    let row = rig.billing_of(&SEGMENT).await;
    assert_eq!((row.ingest_records_total, row.usage_version), (6, 9));
    rig.stop().await;
}

/// A cold billed stream whose billing row fails to read refuses its group on
/// that one read, and the stream bills once the row reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_cold_streams_failed_billing_read_refuses_its_group() {
    let rig = Rig::start("resident-beside-fault").await;
    rig.plant(&SEGMENT).await;
    let fault = ("resident-beside-fault".to_owned(), ());
    billing_read_faults().lock().unwrap().extend([fault]);
    assert!(rig.append(b"refused").await.is_err());
    assert_eq!(rig.static_reads(), 0, "no second read");
    assert_eq!(rig.append(b"payload").await.unwrap().next_offset, 1);
    assert_eq!(rig.static_reads(), 1);
    rig.stop().await;
}

/// A group reads no billing row for a stream it does not bill: with every
/// read held open, an unbilled append and a config read still complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_group_reads_no_billing_row_for_a_stream_it_does_not_bill() {
    let rig = Rig::start("resident-unbilled").await;
    let held = super::test_support::hold_billing_reads("resident-unbilled");
    let (mut append, appended) = append_op(b"payload");
    if let CommitOp::Append(request) = &mut append {
        request.billing = None;
    }
    let (get, got) = queue_op(QueueOp::ConfigGet {
        consumer: "c".into(),
    });
    let group = rig.engine.commit_group(vec![append, get]);
    tokio::time::timeout(std::time::Duration::from_secs(2), group)
        .await
        .expect("no billing read held the group");
    assert_eq!(appended.await.unwrap().unwrap().next_offset, 1);
    assert!(matches!(
        got.await.unwrap(),
        Ok(QueueOut::Config { rec: None, .. })
    ));
    assert_eq!(held.most_in_flight(), 0);
    held.release();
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
    assert!(rig.config("c").await.is_none());
    rig.engine.fail_next_group_for(SEGMENT);
    assert!(rig.append(b"refused").await.is_err());
    assert_eq!(taken(), Some([None, None]), "a read and a refused group");
    rig.stop().await;
}

/// A group's cold consumer-group streams load their queue state and the
/// records of the consumers their ops name together, each once: with every
/// queue scan and record read held open, all eight streams' are in flight
/// at once, two config reads of one consumer on a stream read its record
/// once, and each answers the stored record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_group_loads_its_cold_streams_queue_state_together() {
    const STREAMS: u8 = 8;
    let rig = Rig::start("resident-cold-queue").await;
    let hashes: Vec<[u8; 16]> = (0..STREAMS).map(|n| [0x70 + n; 16]).collect();
    let stored = ConsumerRecord {
        generation: 1,
        state: crate::queue::ConsumerLifecycle::Active,
        config: config(),
    };
    for hash in &hashes {
        rig.db
            .put(
                crate::queue::config_key(hash, "c"),
                serde_json::to_vec(&stored).unwrap(),
            )
            .await
            .unwrap();
    }
    let scans = super::test_support::hold_queue_reads("resident-cold-queue");
    let records = super::test_support::hold_config_reads("resident-cold-queue");
    let (ops, replies): (Vec<_>, Vec<_>) = hashes
        .iter()
        .flat_map(|hash| [*hash, *hash])
        .map(|hash| {
            let (resp, reply) = oneshot::channel();
            let op = CommitOp::Queue {
                hash,
                op: QueueOp::ConfigGet {
                    consumer: "c".into(),
                },
                resp,
            };
            (op, reply)
        })
        .unzip();
    let group = rig.engine.commit_group(ops);
    let watch = async {
        let mut together = Vec::new();
        for held in [&scans, &records] {
            together.push(released_at(held, usize::from(STREAMS)).await);
        }
        together
    };
    let ((), together) = tokio::join!(group, watch);
    let streams = usize::from(STREAMS);
    assert_eq!(
        together,
        [streams, streams],
        "every cold stream's reads in flight at once"
    );
    assert_eq!(
        (scans.total(), records.total()),
        (3 * streams, streams),
        "three scans and one record read a stream"
    );
    for reply in replies {
        assert!(matches!(
            reply.await.unwrap(),
            Ok(QueueOut::Config { rec: Some(rec), .. }) if rec == stored
        ));
    }
    rig.stop().await;
}

/// Once `n` reads are held, or after 2 s, the most held at once; then every
/// held read goes through.
async fn released_at(held: &super::test_support::HeldReads, n: usize) -> usize {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while held.in_flight() < n && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let most = held.most_in_flight();
    held.release();
    most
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
            container: [0xaa; 16],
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
        Ok(NqOut::Settled(ref v)) if v.len() == 1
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
    let NqOut::Stats(stats) = native_group(&rig.engine, hash, NqOp::Get).await.unwrap() else {
        panic!("expected stats");
    };
    assert_eq!(stats.counters.sent, 1);
    assert_eq!(stats.counters.acked, 1);
    assert_eq!(stats.queued_messages, 0);
    // Clearing hot native rows forces a clean reload from SlateDB.
    rig.engine.clear_hot_native();
    let NqOut::Stats(reloaded) = native_group(&rig.engine, hash, NqOp::Get).await.unwrap() else {
        panic!("expected stats after reload");
    };
    assert_eq!(reloaded, stats);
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
        container: [7; 16],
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn cold_billed_load_still_rejects_corrupt_billing_month() {
    let rig = Rig::start("resident-bad-month").await;
    let mut bad = planted_row();
    bad.storage_accounted_through_ms = 1_000;
    bad.month_month = 13;
    let mut batch = WriteBatch::new();
    super::test_support::seed_billing(&mut batch, &SEGMENT, &bad, &TailFields::default());
    rig.db.write(batch).await.unwrap();
    let err1 = rig.append(b"first").await.unwrap_err();
    assert!(
        format!("{err1:?}").contains("invalid billing month"),
        "{err1:?}"
    );
    let err2 = rig.append(b"second").await.unwrap_err();
    assert!(
        format!("{err2:?}").contains("invalid billing month"),
        "{err2:?}"
    );
    let err3 = rig.engine.load_billing_meta(SEGMENT).await.unwrap_err();
    assert!(err3.to_string().contains("invalid billing month"), "{err3}");
    rig.stop().await;
}

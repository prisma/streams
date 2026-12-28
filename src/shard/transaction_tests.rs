#![cfg(test)]
//! R03-A: every row and batch-dependent effect of one mixed transaction.
use super::*;
use crate::consumer_cursor::{ConsumerCursor, CursorOp, CursorOut};
use std::{collections::BTreeMap, time::Duration};
const HASH: [u8; 16] = [103; 16];
const FINAL: [u8; 16] = [104; 16];
const KEY: [u8; 16] = [7; 16];
type Reply = oneshot::Receiver<Result<AppendAck, AppendErr>>;
type CursorReply = test_support::CursorAnswer;

/// The row `test_support::first_checkpoint` leaves.
fn first_row() -> ConsumerCursor {
    ConsumerCursor {
        epoch: [0; 16],
        updated_at_ms: 5,
        routing_key: None,
        cursor: crate::consumer_cursor::BEGINNING.into(),
    }
}

struct Fixture {
    engine: Arc<ShardEngine>,
    usage: Arc<crate::usage::Counters>,
}
impl Fixture {
    async fn new() -> Self {
        Self::named("r03a-mixed").await
    }
    /// A fixture on a shard of its own name: a fault armed for one test's shard
    /// (`test_support::fail_usage_read`) is not another's.
    async fn named(prefix: &str) -> Self {
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let db = Arc::new(
            crate::keyspace::db_builder(prefix, store.clone())
                .build()
                .await
                .unwrap(),
        );
        let cfg = ShardConfig {
            tail_ring_bytes: 1 << 20,
            ..Default::default()
        };
        let engine = ShardEngine::start(prefix.into(), db, store, cfg, None, Default::default());
        Self {
            engine,
            usage: Arc::new(Default::default()),
        }
    }
    fn append(&self, hash: [u8; 16], sequence: u64, finish: AppendFinish) -> (CommitOp, Reply) {
        let (resp, reply) = oneshot::channel();
        (
            CommitOp::Append(AppendReq {
                hash,
                route: [9; 16],
                enqueued_at: std::time::Instant::now(),
                entries: vec![Bytes::from_static(b"payload")],
                routing_key: "lane".into(),
                key_hash: KEY,
                producer_lineage: vec![],
                key_version: 1,
                subkey: [1; 32],
                ts_hint_ms: Some(77),
                seq: Some("alpha".into()),
                bytes: 7,
                finish,
                billing: Some(project("p")),
                seal_gen: Some(10),
                producer: Some(ProducerReq {
                    id: "writer".into(),
                    epoch: 1,
                    seq: sequence,
                    request_hash: Some([5; 16]),
                }),
                deferred_error: None,
                sealed_reject_new: None,
                touch: None,
                usage: self.usage.clone(),
                resp,
            }),
            reply,
        )
    }
    fn group(&self) -> (Vec<CommitOp>, Vec<Reply>, Vec<CursorReply>) {
        let (append, reply) = self.append(HASH, 0, AppendFinish::Open);
        let (last, last_reply) = self.append(FINAL, 0, AppendFinish::Close);
        let (duplicate, dup_reply) = self.append(HASH, 0, AppendFinish::Close);
        let (refused, refused_reply) = self.append(HASH, 1, AppendFinish::Open);
        let (close, closed) = oneshot::channel();
        let (fence, fenced) = oneshot::channel();
        let (create, created) =
            test_support::cursor_request(HASH, "c", test_support::first_checkpoint());
        let other = CursorOp::Delete { epoch: [1; 16] };
        let (conflict, conflicted) = test_support::cursor_request(HASH, "c", other);
        (
            vec![
                append,
                CommitOp::Close(CloseReq {
                    hash: HASH,
                    generation: Some(10),
                    resp: close,
                }),
                CommitOp::SealFence(SealFenceReq {
                    hash: HASH,
                    generation: 8,
                    resp: fence,
                }),
                duplicate,
                refused,
                last,
                create,
                conflict,
            ],
            vec![reply, closed, fenced, dup_reply, refused_reply, last_reply],
            vec![created, conflicted],
        )
    }
    /// Commits `ops` as one group. Staging, refusing and writing never wait
    /// on dispatch, so a held dispatch gate cannot hold the group itself.
    async fn commit(&self, ops: Vec<CommitOp>) {
        let group = self.engine.commit_group(ops);
        tokio::time::timeout(Duration::from_secs(10), group)
            .await
            .expect("the group waited on the held dispatch");
    }
    async fn rows(&self) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let mut out = BTreeMap::new();
        let mut rows = self.engine.db.scan(..).await.unwrap();
        while let Some(row) = rows.next().await.unwrap() {
            out.insert(row.key.to_vec(), row.value.to_vec());
        }
        out
    }
    async fn assert_quiet(&self) {
        assert_eq!(self.usage.plaintext_bytes.load(Ordering::SeqCst), 0);
        assert_eq!(self.usage.frame_bytes.load(Ordering::SeqCst), 0);
        for hash in [HASH, FINAL] {
            let handle = self.engine.stream_handle(hash).await.unwrap();
            assert_eq!(handle.state.lock().unwrap().durable.next, 0);
            assert_eq!(handle.ring.lock().unwrap().bytes, 0);
        }
    }
    async fn assert_rows(&self, mut expected: BTreeMap<Vec<u8>, Vec<u8>>, start: i64) -> u64 {
        let actual = self.rows().await;
        let mut total = 0;
        for hash in [HASH, FINAL] {
            // The group's page of the stream, as the one operand on its
            // pending row.
            let key = crate::spill::pending::pending_key(&hash);
            let frame = actual[&key].clone();
            let page =
                crate::crypto_page::CheckedPage::admit(Bytes::from(frame.clone()), 0).unwrap();
            let opened = crate::crypto_page::PageCipher::new(&[1; 32], &hash)
                .open(&page)
                .unwrap();
            let records: Vec<_> = opened
                .records()
                .map(|record| (record.offset, record.ts_ms, record.payload.to_vec()))
                .collect();
            assert_eq!(
                (page.routing_key(), records),
                ("lane", vec![(0, 77, b"payload".to_vec())])
            );
            let bytes = frame.len() as u64;
            total += bytes;
            expected.insert(key, frame);
            let tail = TailFields {
                next: 1,
                logical: 7,
                ts: 77,
                closed: true,
                seq: Some("alpha".into()),
                route: [9; 16],
                unabsorbed_bytes: bytes,
                usage: Some(crate::billing::tail_usage::TailUsage {
                    project: project("p"),
                    owned_bytes: bytes,
                }),
                ..Default::default()
            };
            expected.insert(tail_key(&hash), encode_tail(&tail));
            // The stream now holds an unsealed page: its unsealed-index row (S3a §4.1).
            expected.insert(crate::shard::open_index::unsealed_key(&hash), Vec::new());
            expected.insert(seq_key(&hash, &KEY), b"alpha".to_vec());
            let mut producer = Vec::new();
            for value in [1u64, 0, 0] {
                producer.extend(value.to_le_bytes());
            }
            producer.extend([5; 16]);
            expected.insert(producer_key(&hash, &KEY, "writer"), producer);
        }
        // The generation-8 seal fence persists its own row (TLA-002-F1).
        expected.insert(seal_fence_key(&HASH), 8u64.to_le_bytes().to_vec());
        expected.insert(
            crate::consumer_cursor::key(&HASH, "c"),
            first_row().encode(),
        );
        // One usage row for both streams' project: two records, both pages.
        let usage = crate::billing::project_usage::key(0, "p");
        let row = crate::billing::project_usage::ProjectUsage::decode(&actual[&usage]).unwrap();
        assert_eq!(
            (row.seq(), row.owned_bytes()),
            (1, i64::try_from(total).unwrap())
        );
        expected.insert(usage.clone(), actual[&usage].clone());
        let maintenance = self.engine.maintenance_snapshot();
        assert_eq!(maintenance.unabsorbed_frame_bytes, total);
        assert!((start..=now_ms()).contains(&maintenance.backlog_started_ms));
        assert!((start..=now_ms()).contains(&maintenance.last_progress_ms));
        assert_eq!(
            actual, expected,
            "complete key/value set, including unchanged accounting and absence of extra writes"
        );
        total
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "r03a_mixed_transaction_preserves_every_row_reply_and_publication; the fixture stages every op kind in one group so their replies and publication are judged together; splitting it would separate the ops from the group they share"
)]
#[expect(
    clippy::excessive_nesting,
    reason = "r03a_mixed_transaction_preserves_every_row_reply_and_publication; the fixture nests the per-reply and per-stream assertions inside the retired and applied phases it stages; flattening them would separate the assertions from the phase they judge"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn r03a_mixed_transaction_preserves_every_row_reply_and_publication() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let fixture = Fixture::new().await;
    let mut seed = WriteBatch::new();
    seed.put(seq_key(&[0xee; 16], &KEY), b"untouched");
    fixture.engine.db.write(seed).await.unwrap();
    let before = fixture.rows().await;
    for failure in [Some("required-read"), Some("write"), None] {
        let (ops, mut replies, mut queue) = fixture.group();
        if failure == Some("required-read") {
            test_support::fail_usage_read("r03a-mixed");
        }
        if failure == Some("write") {
            fixture.engine.fail_next_group_for(HASH);
        }
        let engine = fixture.engine.clone();
        let dispatch = engine.test_hold_dispatch().await;
        let start = now_ms();
        fixture.commit(ops).await;
        fixture.assert_quiet().await;
        if let Some(failure) = failure {
            assert_eq!(
                fixture.rows().await,
                before,
                "failed {failure} changes no stored row"
            );
            assert!(
                fixture
                    .engine
                    .in_flight
                    .lock()
                    .unwrap()
                    .pending()
                    .is_empty()
            );
            for reply in replies {
                assert!(matches!(reply.await.unwrap(), Err(AppendErr::Internal(_))));
            }
            for reply in queue {
                assert!(reply.await.unwrap().is_err());
            }
            for hash in [HASH, FINAL] {
                let handle = fixture.engine.stream_handle(hash).await.unwrap();
                let state = handle.state.lock().unwrap();
                assert_eq!(state.applied.next, 0);
                assert!(!state.applied.closed);
                assert!(state.producers.is_empty());
                assert!(state.seqs.is_empty());
            }
            assert_eq!(
                engine.seal_fences.lock().unwrap().get(&HASH).copied(),
                None,
                "a failed group leaves no cached fence that no row backs (TLA-002-F2)"
            );
            assert_eq!(
                fixture.engine.maintenance_snapshot(),
                ShardMaintenance::default()
            );
            drop(dispatch);
            continue;
        }
        let total = fixture.assert_rows(before.clone(), start).await;
        for reply in &mut replies {
            assert!(matches!(
                reply.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
        }
        for reply in &mut queue {
            assert!(matches!(
                reply.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
        }
        {
            let inflight = fixture.engine.in_flight.lock().unwrap();
            let effects = &inflight.pending().last().unwrap().effects;
            assert_eq!(
                (
                    effects.acks.len(),
                    effects.cursor_acks.len(),
                    effects.tails.len(),
                    effects.ring_pub.len(),
                    effects.usage.len()
                ),
                (6, 2, 2, 2, 2)
            );
        }
        drop(dispatch);
        for (index, reply) in replies.into_iter().enumerate() {
            let result = tokio::time::timeout(Duration::from_secs(5), reply)
                .await
                .unwrap()
                .unwrap();
            if index == 4 {
                assert!(matches!(result, Err(AppendErr::Closed { next_offset: 1 })));
            } else {
                let ack = result.unwrap();
                assert_eq!(
                    (ack.last_offset, ack.next_offset, ack.duplicate),
                    (0, 1, index == 3)
                );
                assert_eq!(ack.closed, index != 0);
            }
        }
        let other_incarnation = queue.pop().unwrap().await.unwrap().unwrap();
        assert_eq!(other_incarnation, CursorOut::Missing);
        let (row, created) = (first_row(), true);
        assert_eq!(
            queue.pop().unwrap().await.unwrap().unwrap(),
            CursorOut::Written { row, created }
        );
        let _dispatch_finished = engine.test_hold_dispatch().await;
        assert_eq!(fixture.usage.plaintext_bytes.load(Ordering::SeqCst), 14);
        assert_eq!(fixture.usage.frame_bytes.load(Ordering::SeqCst), total);
        for hash in [HASH, FINAL] {
            let handle = fixture.engine.stream_handle(hash).await.unwrap();
            let state = handle.state.lock().unwrap();
            assert_eq!((state.durable.next, state.durable.closed), (1, true));
            assert_eq!(state.producers[&(KEY, "writer".into())], (1, 0, 0, [5; 16]));
            assert_eq!(state.seqs[&KEY], "alpha");
            let ring = handle.ring.lock().unwrap();
            assert_eq!(ring.batches.len(), 1);
            assert_eq!(ring.batches[0].frames[0].0, 0);
        }
    }
    fixture.engine.begin_close();
    fixture
        .engine
        .await_terminated(Duration::from_secs(5))
        .await
        .unwrap();
}

/// Plant one lane row the way storage corruption would leave it, offer the
/// fixture's producer append over it, and report the answer and whether any
/// row changed.
async fn append_over_planted_row(
    row: Vec<u8>,
    value: &[u8],
) -> (Result<AppendAck, AppendErr>, bool) {
    let fixture = Fixture::named("planted-row").await;
    let mut seed = WriteBatch::new();
    seed.put(&row, value);
    fixture.engine.db.write(seed).await.unwrap();
    let before = fixture.rows().await;
    let (append, reply) = fixture.append(HASH, 0, AppendFinish::Open);
    fixture.engine.commit_group(vec![append]).await;
    let result = tokio::time::timeout(Duration::from_secs(5), reply)
        .await
        .unwrap()
        .unwrap();
    let unchanged = fixture.rows().await == before;
    fixture.engine.begin_close();
    fixture
        .engine
        .await_terminated(Duration::from_secs(5))
        .await
        .unwrap();
    (result, unchanged)
}

/// Review item 55: an undecodable producer row refuses the append as
/// internal and writes nothing: no offset is consumed, and no ack claims a
/// lane state the store does not hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn r12_an_undecodable_producer_row_refuses_the_append_and_writes_nothing() {
    let (result, unchanged) =
        append_over_planted_row(producer_key(&HASH, &KEY, "writer"), &[1u8; 15]).await;
    assert!(
        matches!(result, Err(AppendErr::Internal(_))),
        "a 15-byte producer row must refuse the append, got {result:?}"
    );
    assert!(unchanged, "a refused append writes no row");
}

/// The same for a Stream-Seq row that is not UTF-8.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn r12_an_undecodable_stream_seq_row_refuses_the_append_and_writes_nothing() {
    let (result, unchanged) = append_over_planted_row(seq_key(&HASH, &KEY), &[0xffu8]).await;
    assert!(
        matches!(result, Err(AppendErr::Internal(_))),
        "a non-UTF-8 Stream-Seq row must refuse the append, got {result:?}"
    );
    assert!(unchanged, "a refused append writes no row");
}

/// Review item 53: the tail row keeps a copy of the lane's last Stream-Seq
/// behind a u16 length. A longer header wrapped that length, and every
/// later load of the stream refused the row for good; the lane's own row
/// still holds the whole sequence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn r53_a_stream_seq_past_the_tail_rows_u16_leaves_the_stream_openable() {
    let fixture = Fixture::named("r53-long-seq").await;
    let long = "s".repeat(usize::from(u16::MAX) + 1);
    let (mut append, reply) = fixture.append(HASH, 0, AppendFinish::Open);
    if let CommitOp::Append(req) = &mut append {
        req.seq = Some(long.clone());
    }
    fixture.engine.commit_group(vec![append]).await;
    let acked = tokio::time::timeout(Duration::from_secs(5), reply)
        .await
        .unwrap()
        .unwrap();
    assert!(acked.is_ok(), "the append itself commits, got {acked:?}");
    let stored = fixture
        .engine
        .db
        .get(tail_key(&HASH))
        .await
        .map_err(|e| e.to_string())
        .and_then(|row| {
            row.map(|raw| stored_tail(&raw).map(|tail| tail.next))
                .transpose()
                .map_err(|e| e.to_string())
        });
    assert_eq!(
        stored,
        Ok(Some(1)),
        "a Stream-Seq one byte past the tail row's u16 length must leave the stored tail decodable"
    );
    let lane = fixture
        .engine
        .load_seq_chain(&HASH, &[], &KEY)
        .await
        .unwrap();
    assert_eq!(
        lane.map(|seq| seq.len()),
        Some(long.len()),
        "the lane row holds the whole sequence"
    );
    fixture.engine.begin_close();
    fixture
        .engine
        .await_terminated(Duration::from_secs(5))
        .await
        .unwrap();
}

#[tokio::test(crate = "crate::test_rt")]
async fn zero_record_close_only_commit_keeps_lane_pinned_until_later_record() {
    let fixture = Fixture::named("close-only-lane").await;
    let (mut close_only, reply) = fixture.append(HASH, 0, AppendFinish::Close);
    if let CommitOp::Append(req) = &mut close_only {
        req.entries.clear();
        req.bytes = 0;
        req.producer = Some(crate::shard::ProducerReq {
            id: "p-close".into(),
            epoch: 1,
            seq: 0,
            request_hash: Some([0xAB; 16]),
        });
    }
    fixture.engine.commit_group(vec![close_only]).await;
    let acked = tokio::time::timeout(Duration::from_secs(5), reply)
        .await
        .unwrap()
        .unwrap();
    assert!(acked.is_ok(), "close-only producer commit: {acked:?}");
    let handle = fixture.engine.stream_handle(HASH).await.unwrap();
    let pinned = handle.state.lock().unwrap().hot.lanes.pinned();
    assert!(
        pinned > 0,
        "a zero-record group (next == base.next) keeps its lane pinned at durable.next == 0"
    );
    fixture.engine.begin_close();
    fixture
        .engine
        .await_terminated(Duration::from_secs(5))
        .await
        .unwrap();
}

/// The requests a written group counts, which pay for its WAL PUT
/// (`pump::WAL_SELF_FUND_REQS`), and its bytes: `ops` committed as one group
/// while the dispatch is held.
async fn paid_by(engine: &ShardEngine, ops: Vec<CommitOp>) -> (u32, u64) {
    let _dispatch = engine.test_hold_dispatch().await;
    engine.commit_group(ops).await;
    let inflight = engine.in_flight.lock().unwrap();
    let group = inflight.pending().last().expect("the group wrote");
    (group.reqs, group.bytes)
}

/// **A group counts the requests that staged a write, no others.** Beside one
/// send, ten claims of a queue with nothing due, ten sweeps with nothing to
/// move, ten claims of a queue that does not exist and ten appends already
/// stored are 41 operations and one request: they cost the shard no WAL byte,
/// so they do not pay for its PUT, and the pump still waits out the gap. Every
/// operation that does write counts once, whatever else it is: an append, a
/// close, a fence, a consumer's checkpoint, a settle.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_group_counts_only_the_requests_that_staged_a_write() {
    use crate::native_queue::{NqOp, NqOut, QueueConfig, SendMessage, SettleItem};
    use crate::native_queue::{NqResult, SettleKind};
    const QUEUE: [u8; 16] = [105; 16];
    let fixture = Fixture::named("written-requests").await;
    let engine = &fixture.engine;
    let queue = |hash, op| {
        let (resp, reply) = oneshot::channel::<NqResult>();
        (CommitOp::NativeQueue { hash, op, resp }, reply)
    };
    let claim = || NqOp::Claim {
        settle: Vec::new(),
        max: 1,
        max_bytes: 1 << 20,
        lease_ms: Some(30_000),
        prepared: Vec::new(),
    };
    let cfg = QueueConfig::default();
    let project = project("p");
    let create = NqOp::Create { cfg, project };
    engine.submit_native_queue(QUEUE, create).await.unwrap();
    let (first, first_reply) = fixture.append(HASH, 0, AppendFinish::Open);
    fixture.commit(vec![first]).await;
    first_reply.await.unwrap().unwrap();

    let mut ops = Vec::new();
    for _ in 0..10 {
        let prepared = Vec::new();
        ops.push(queue(QUEUE, claim()).0);
        ops.push(queue(QUEUE, NqOp::Sweep { prepared }).0);
        ops.push(queue([106; 16], claim()).0);
        ops.push(fixture.append(HASH, 0, AppendFinish::Open).0);
    }
    let send = NqOp::Send {
        messages: vec![SendMessage {
            envelope: Bytes::from_static(b"message"),
            deliver_at: None,
            dedup_tag: None,
        }],
        subkey: [3; 32],
        key_version: 1,
    };
    ops.push(queue(QUEUE, send).0);
    assert_eq!(ops.len(), 41);
    let (reqs, bytes) = paid_by(engine, ops).await;
    assert_eq!(reqs, 1, "one of 41 operations wrote");
    assert!(!pump::WalFlushPacer::is_self_funded(reqs, bytes));

    // The mixed group of this module. Its append is stored already, twice in
    // it; another comes past the close, and the consumer it deletes is not
    // there. The close, the fence, the last append and the checkpoint write.
    let (group, _replies, _cursors) = fixture.group();
    assert_eq!(group.len(), 8);
    assert_eq!(paid_by(engine, group).await.0, 4);

    let NqOut::Claimed { deliveries, .. } =
        engine.submit_native_queue(QUEUE, claim()).await.unwrap()
    else {
        panic!("a claim answers deliveries")
    };
    let lease = &deliveries[0];
    let token = lease.token();
    let item = |token| SettleItem {
        token,
        kind: SettleKind::Ack,
        code: None,
    };
    let ack = NqOp::Settle {
        items: vec![item(token)],
    };
    let (ack_op, ack_reply) = queue(QUEUE, ack);
    let group = vec![ack_op, queue(QUEUE, claim()).0];
    assert_eq!(paid_by(engine, group).await.0, 1, "the ack, not the claim");
    ack_reply.await.unwrap().unwrap();
    assert_eq!(
        engine.queue_state(QUEUE).await.unwrap().leased,
        0,
        "the ack persisted beside the empty claim"
    );
    engine.begin_close();
}

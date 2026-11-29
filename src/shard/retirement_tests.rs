#![cfg(test)]
//! R17-B: stop a real transaction after staging/write, with its WAL held.
use super::*;
use crate::queue::QueueOp;
use crate::spill::pending::{parse_pages, pending_key};
use slatedb::config::{DurabilityLevel, ReadOptions};
use std::time::Duration;
use tokio::sync::Semaphore;

const HASH: [u8; 16] = [117; 16];
const SECOND: [u8; 16] = [118; 16];
type Reply = oneshot::Receiver<Result<AppendAck, AppendErr>>;

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum CompletionPhase {
    NoWrite,
    Written,
    Durable,
}
pub(crate) struct CompletionPause {
    phase: CompletionPhase,
    entered: Semaphore,
    resume: Semaphore,
}
impl CompletionPause {
    pub(crate) async fn entered(&self) {
        tokio::time::timeout(Duration::from_secs(10), self.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
    pub(crate) fn release(&self) {
        self.resume.add_permits(1);
    }
}
impl ShardEngine {
    /// Tests outside the shard: pause the next group with a write between its write and its
    /// publication (`CompletionPhase::Written`).
    pub(crate) fn pause_written_for_tests(&self) -> Arc<CompletionPause> {
        self.pause_completion(CompletionPhase::Written)
    }
    /// Tests outside the shard: the maintenance ledger's progress stamp set `secs` back, and
    /// nothing else (GATE-DECISION-s22-join-2026-11-20 Addendum 92): the stall reads the wall
    /// clock (`now_ms`), so this is how a test advances a quiet engine's clock.
    pub(crate) fn age_progress_for_tests(&self, secs: i64) {
        let m = self.maintenance_snapshot();
        self.publish_maintenance(crate::shard::ShardMaintenance {
            last_progress_ms: m.last_progress_ms - secs * 1_000,
            ..m
        });
    }
    /// Tests outside the shard: a seal's release of `hash` (`release_sealed`, its step 8).
    pub(crate) fn release_sealed_for_tests(&self, hash: &[u8; 16]) {
        self.layout.release_sealed(hash);
    }
    pub(super) fn pause_completion(&self, phase: CompletionPhase) -> Arc<CompletionPause> {
        let pause = Arc::new(CompletionPause {
            phase,
            entered: Semaphore::new(0),
            resume: Semaphore::new(0),
        });
        *self.completion_pause.lock().unwrap() = Some(pause.clone());
        pause
    }
    pub(super) async fn completion_checkpoint(&self, phase: CompletionPhase) {
        let pause = {
            let mut slot = self.completion_pause.lock().unwrap();
            if slot.as_ref().is_some_and(|p| p.phase == phase) {
                slot.take()
            } else {
                None
            }
        };
        if let Some(pause) = pause {
            pause.entered.add_permits(1);
            pause.resume.acquire().await.unwrap().forget();
        }
    }
}

struct Fixture {
    engine: Arc<ShardEngine>,
    store: Arc<crate::dst::FaultStore>,
    usage: Arc<crate::usage::Counters>,
    journal: Arc<crate::touch::TouchJournal>,
}
impl Fixture {
    async fn new(name: &str) -> Self {
        Self::with_failpoints(name, Default::default()).await
    }
    async fn with_failpoints(
        name: &str,
        failpoints: Arc<fail_parallel::FailPointRegistry>,
    ) -> Self {
        let store = crate::dst::FaultStore::new(
            Arc::new(object_store::memory::InMemory::new()),
            1718,
            crate::dst::FaultProfile::clean(),
        );
        let db = Arc::new(
            crate::keyspace::db_builder(name, store.clone())
                .with_settings(slatedb::config::Settings {
                    flush_interval: Some(Duration::from_millis(5)),
                    ..Default::default()
                })
                .with_fp_registry(failpoints)
                .build()
                .await
                .unwrap(),
        );
        let engine = ShardEngine::start(
            name.into(),
            db,
            store.clone(),
            ShardConfig {
                tail_ring_bytes: 1 << 20,
                wal_group_commit: false,
                ..Default::default()
            },
            None,
            Default::default(),
        );
        Self {
            engine,
            store,
            usage: Arc::new(Default::default()),
            journal: crate::touch::TouchJournal::start(&crate::runtime::OsEntropy),
        }
    }
    fn append(&self) -> (AppendReq, Reply) {
        let (resp, result) = oneshot::channel();
        (
            AppendReq {
                hash: HASH,
                route: [9; 16],
                enqueued_at: std::time::Instant::now(),
                entries: vec![Bytes::from_static(b"payload")],
                routing_key: "lane".into(),
                key_hash: [7; 16],
                producer_lineage: vec![],
                key_version: 1,
                subkey: [1; 32],
                ts_hint_ms: Some(77),
                seq: None,
                bytes: 7,
                finish: AppendFinish::Open,
                billing: None,
                seal_gen: Some(1),
                producer: Some(ProducerReq {
                    id: "writer".into(),
                    epoch: 1,
                    seq: 0,
                    request_hash: Some([5; 16]),
                }),
                deferred_error: None,
                sealed_reject_new: None,
                touch: Some(TouchFeed {
                    journal: self.journal.clone(),
                    key_ids: vec![3],
                    next_offset: 0,
                }),
                usage: self.usage.clone(),
                resp,
            },
            result,
        )
    }
    async fn remote_missing(&self) {
        assert!(
            self.engine
                .db
                .get_with_options(
                    tail_key(&HASH),
                    &ReadOptions {
                        durability_filter: DurabilityLevel::Remote,
                        ..Default::default()
                    }
                )
                .await
                .unwrap()
                .is_none(),
            "real remote WAL barrier is still held"
        );
    }
    async fn finish(&self) {
        self.store.release_hold();
        self.engine
            .await_terminated(Duration::from_secs(10))
            .await
            .unwrap();
        self.engine
            .await_terminated(Duration::from_secs(1))
            .await
            .unwrap();
    }
}
async fn until(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
fn assert_moved(result: Result<AppendAck, AppendErr>) {
    let error = result.expect_err("retirement cannot acknowledge applied-only truth");
    assert!(matches!(error, AppendErr::Moved));
    let failure = crate::application::append::AppendFailure::from_commit(0, false, error);
    assert!(
        !failure.definitively_rejected(),
        "late writes have an unknown outcome"
    );
    assert_eq!(
        failure.code,
        crate::application::append::AppendCode::ShardMoving
    );
    let response = crate::http::render_append(Err(failure));
    assert_eq!(
        response.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(response.headers()["retry-after"], "1");
    assert!(!response.headers().contains_key("stream-next-offset"));
}

#[expect(
    clippy::fn_params_excessive_bools,
    reason = "duplicate_order; the fixture toggles retirement and attachment order as two independent switches; an enum would restate two booleans"
)]
async fn duplicate_order(retire: bool, attach_first: bool) {
    let fixture = Fixture::new(if attach_first {
        "r17b-attached"
    } else {
        "r17b-staged"
    })
    .await;
    let engine = &fixture.engine;
    let handle = engine.stream_handle(HASH).await.unwrap();
    let status = engine.db.subscribe();
    let durable_before = status.borrow().durable_seq;
    let entered = fixture
        .store
        .hold_class(crate::dst::StoreOp::Put, crate::dst::ObjClass::Wal, 1);
    let (request, mut first) = fixture.append();
    engine.try_enqueue(request).unwrap();
    until(|| entered.load(Ordering::SeqCst) > 0 && handle.state.lock().unwrap().applied.next == 1)
        .await;
    fixture.remote_missing().await;
    let pause = engine.pause_completion(CompletionPhase::NoWrite);
    let commit = engine.test_hold_commit().await;
    let (request, mut retry) = fixture.append();
    let (tx, mut config) = oneshot::channel();
    engine.try_enqueue(request).unwrap();
    engine
        .tx
        .try_send(CommitOp::Queue {
            hash: HASH,
            op: QueueOp::ConfigGet {
                consumer: "c".into(),
            },
            resp: tx,
        })
        .unwrap();
    drop(commit);
    pause.entered().await;
    if attach_first {
        pause.release();
        until(|| {
            engine
                .in_flight
                .lock()
                .unwrap()
                .pending()
                .last()
                .is_some_and(|g| g.effects.acks.len() == 2 && g.effects.queue_acks.len() == 1)
        })
        .await;
    }
    assert!(first.try_recv().is_err() && retry.try_recv().is_err() && config.try_recv().is_err());
    if retire {
        engine.begin_close();
    }
    if !attach_first {
        pause.release();
    }
    if !retire {
        until(|| {
            engine
                .in_flight
                .lock()
                .unwrap()
                .pending()
                .last()
                .is_some_and(|g| g.effects.acks.len() == 2)
        })
        .await;
        assert!(matches!(
            retry.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
    }
    // Close can already be awaiting its held WAL flush, at which point
    // ordinary Db reads correctly refuse Closed(Clean). The retained status
    // remains observable and proves retirement did not advance durability.
    assert_eq!(status.borrow().durable_seq, durable_before);
    if !retire {
        fixture.remote_missing().await;
        fixture.store.release_hold();
    }
    let first = tokio::time::timeout(Duration::from_secs(1), first).await;
    let retry = tokio::time::timeout(Duration::from_secs(1), retry).await;
    let config = tokio::time::timeout(Duration::from_secs(1), config).await;
    let empty = engine.in_flight.lock().unwrap().pending().is_empty();
    fixture.finish().await;
    let first = first.unwrap().unwrap();
    let retry = retry.unwrap().unwrap();
    let config = config.unwrap().unwrap();
    assert!(empty, "no sender survives its terminal handoff");
    if retire {
        assert_moved(first);
        assert_moved(retry);
        assert!(config.is_err());
    } else {
        assert!(!first.unwrap().duplicate);
        assert!(retry.unwrap().duplicate);
        assert!(config.is_ok());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn r17b_retirement_before_duplicate_attachment_cannot_erase_remote_dependency() {
    duplicate_order(true, false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn r17b_retirement_after_duplicate_attachment_owns_every_reply() {
    duplicate_order(true, true).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn r17b_live_duplicate_waits_for_actual_remote_durability() {
    duplicate_order(false, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn r17b_durable_dispatch_claim_before_retirement_keeps_its_completion() {
    let fixture = Fixture::new("r17b-durable-claim").await;
    let engine = &fixture.engine;
    let handle = engine.stream_handle(HASH).await.unwrap();
    let pause = engine.pause_completion(CompletionPhase::Durable);
    let entered = fixture
        .store
        .hold_class(crate::dst::StoreOp::Put, crate::dst::ObjClass::Wal, 1);
    let (request, mut result) = fixture.append();
    engine.try_enqueue(request).unwrap();
    until(|| entered.load(Ordering::SeqCst) > 0).await;
    fixture.remote_missing().await;
    fixture.store.release_hold();
    pause.entered().await;
    assert!(matches!(
        result.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert!(
        engine
            .db
            .get_with_options(
                tail_key(&HASH),
                &ReadOptions {
                    durability_filter: DurabilityLevel::Remote,
                    ..Default::default()
                }
            )
            .await
            .unwrap()
            .is_some()
    );
    engine.begin_close();
    pause.release();
    let result = tokio::time::timeout(Duration::from_secs(1), result)
        .await
        .unwrap()
        .unwrap();
    fixture.finish().await;
    assert_eq!(result.unwrap().next_offset, 1);
    assert_eq!(handle.state.lock().unwrap().durable.next, 1);
    assert!(handle.ring.lock().unwrap().bytes > 0);
    assert_eq!(fixture.usage.plaintext_bytes.load(Ordering::SeqCst), 7);
    assert!(matches!(
        fixture
            .journal
            .wait(
                &format!("{}:0", fixture.journal.epoch),
                vec![3],
                Duration::from_secs(1)
            )
            .await,
        crate::touch::WaitOutcome::Touched { end_offset: 1, .. }
    ));
}

#[expect(
    clippy::too_many_lines,
    reason = "r17b_late_successful_write_settles_without_publishing_retired_effects; the fixture stages the retirement, the late write and the settlement in the order the race requires; splitting it would separate the stages from the race they set up"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn r17b_late_successful_write_settles_without_publishing_retired_effects() {
    let fixture = Fixture::new("r17b-late-write").await;
    let engine = fixture.engine.clone();
    let handle = engine.stream_handle(HASH).await.unwrap();
    let secondary = engine.stream_handle(SECOND).await.unwrap();
    let quotas = crate::quota::QuotaRegistry::default();
    let project = crate::tenant::ProjectId::new("r17b-pressure").unwrap();
    drop(
        quotas
            .admit(&project, &Default::default(), now_ms())
            .unwrap(),
    );
    let pressure = quotas.pressure_handle(&project).unwrap();
    handle.bind_pressure(pressure.clone());
    let status = engine.db.subscribe();
    let durable_before = status.borrow().durable_seq;
    let pause = engine.pause_completion(CompletionPhase::Written);
    let entered = fixture
        .store
        .hold_class(crate::dst::StoreOp::Put, crate::dst::ObjClass::Wal, 1);
    let commit = engine.test_hold_commit().await;
    let (mut request, result) = fixture.append();
    request.billing = Some(Arc::new(crate::billing::BillingRef {
        identity: crate::billing::BillingIdentity {
            container_id: "project".into(),
            stream_id: "incarnation".into(),
            stream_name: "stream".into(),
        },
        segment_id: 0,
    }));
    let (config_tx, config) = oneshot::channel();
    let (close_tx, closed) = oneshot::channel();
    engine.try_enqueue(request).unwrap();
    engine
        .tx
        .try_send(CommitOp::Queue {
            hash: HASH,
            op: QueueOp::ConfigPut {
                consumer: "c".into(),
                cfg: Default::default(),
            },
            resp: config_tx,
        })
        .unwrap();
    engine
        .try_close(CloseReq {
            hash: SECOND,
            generation: Some(1),
            resp: close_tx,
        })
        .unwrap();
    drop(commit);
    pause.entered().await;
    until(|| entered.load(Ordering::SeqCst) > 0).await;
    fixture.remote_missing().await;
    assert!(
        engine
            .db
            .get_with_options(
                tail_key(&HASH),
                &ReadOptions {
                    durability_filter: DurabilityLevel::Memory,
                    ..Default::default()
                }
            )
            .await
            .unwrap()
            .is_some()
    );
    let acker = engine.tasks.task_handle_for_test("acker");
    let mut cancelled = Box::pin(engine.await_terminated(Duration::from_secs(30)));
    assert!(futures_util::poll!(cancelled.as_mut()).is_pending());
    drop(cancelled);
    until(|| acker.is_finished()).await;
    pause.release();
    let result = tokio::time::timeout(Duration::from_millis(500), result).await;
    let config = tokio::time::timeout(Duration::from_millis(500), config).await;
    let closed = tokio::time::timeout(Duration::from_millis(500), closed).await;
    engine.await_workers(Duration::from_secs(2)).await.unwrap();
    // The backend publishes Closed before awaiting its held final WAL flush.
    // Its retained watch remains observable after ordinary reads are refused.
    assert_eq!(status.borrow().durable_seq, durable_before);
    let empty = engine.in_flight.lock().unwrap().pending().is_empty();
    eprintln!(
        "R17B late write: append={result:?}, queue={config:?}, close={closed:?}, pending_after_workers={}",
        !empty
    );
    fixture.finish().await;
    assert!(
        empty,
        "late successful write stranded acknowledgements after dispatcher exit"
    );
    assert_moved(result.expect("append settles promptly").unwrap());
    assert_moved(closed.expect("close settles promptly").unwrap());
    assert!(config.expect("queue settles promptly").unwrap().is_err());
    {
        let state = handle.state.lock().unwrap();
        assert_eq!(state.applied.next, 0);
        assert_eq!(state.durable.next, 0);
        assert!(state.producers.is_empty());
    }
    assert!(!secondary.state.lock().unwrap().applied.closed);
    assert_eq!(handle.ring.lock().unwrap().bytes, 0);
    assert_eq!(pressure.unabsorbed_frame_bytes_now(), 0);
    assert_eq!(pressure.dirty_streams_now(), 0);
    assert_eq!(engine.stats_appended.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.usage.plaintext_bytes.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.usage.frame_bytes.load(Ordering::SeqCst), 0);
    assert_eq!(engine.maintenance_snapshot().unabsorbed_frame_bytes, 0);
    assert!(matches!(
        fixture
            .journal
            .wait(
                &format!("{}:0", fixture.journal.epoch),
                vec![3],
                Duration::ZERO
            )
            .await,
        crate::touch::WaitOutcome::Timeout { end_offset: 0, .. }
    ));
    // An unknown result is not an absence claim: a replacement recovers the
    // complete successful storage transaction, but never the old live mirrors.
    let replacement = crate::keyspace::db_builder(engine.prefix.as_str(), fixture.store.clone())
        .build()
        .await
        .unwrap();
    assert_eq!(
        stored_tail(&replacement.get(tail_key(&HASH)).await.unwrap().unwrap())
            .unwrap()
            .next,
        1
    );
    assert!(
        replacement
            .get(crate::queue::config_key(&HASH, "c"))
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        stored_tail(&replacement.get(tail_key(&SECOND)).await.unwrap().unwrap())
            .unwrap()
            .closed
    );
    let billing = stored_billing(&replacement, &HASH).await.unwrap();
    assert_eq!(
        (
            billing.usage_version,
            billing.ingest_records_total,
            billing.ingest_payload_bytes_total
        ),
        (1, 1, 7)
    );
    let pending = replacement.get(pending_key(&HASH)).await.unwrap().unwrap();
    let pages = parse_pages(&pending).unwrap();
    assert_eq!(pages.iter().map(|(last, _)| *last).collect::<Vec<_>>(), [0]);
    assert_eq!(billing.owned_frame_bytes_current, pending.len() as u64);
    replacement.close().await.unwrap();
}

/// TLA-005-F5 window. After SlateDB's batch writer answers a failed write,
/// `run_lifecycle` logs the task's exit and only then records `closed_result`
/// (slatedb 0717cc1 dispatcher.rs:337-358). The executor's own failpoint
/// registry is private, so that log call is the one point of the window a
/// caller can reach; production writes it through the tracing subscriber's
/// synchronous writer. Parking it holds the window open.
type ExitSlot = Arc<std::sync::Mutex<Option<(Arc<Semaphore>, std::sync::mpsc::Receiver<()>)>>>;
struct WriterExit(ExitSlot);
impl log::Log for WriterExit {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.level() == log::Level::Error
    }
    fn log(&self, record: &log::Record<'_>) {
        let text = record.args().to_string();
        if !text.contains("task_name=writer") || !text.contains("oops") {
            return;
        }
        let Some((entered, resume)) = self.0.lock().unwrap().take() else {
            return;
        };
        entered.add_permits(1);
        // The test closes the window by dropping its sender.
        let parked = tokio::task::block_in_place(|| resume.recv_timeout(Duration::from_secs(30)));
        if parked == Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
            eprintln!("TLA-005-F5: the batch-writer exit window timed out");
        }
    }
    fn flush(&self) {}
}
struct ExitWindow {
    entered: Arc<Semaphore>,
    slot: ExitSlot,
    _resume: std::sync::mpsc::Sender<()>,
}
impl ExitWindow {
    fn arm(slot: &ExitSlot) -> Self {
        let entered = Arc::new(Semaphore::new(0));
        let (resume, parked) = std::sync::mpsc::channel();
        *slot.lock().unwrap() = Some((entered.clone(), parked));
        Self {
            entered,
            slot: slot.clone(),
            _resume: resume,
        }
    }
    async fn entered(&self) {
        tokio::time::timeout(Duration::from_secs(10), self.entered.acquire())
            .await
            .expect("SlateDB's batch writer never logged its exit")
            .unwrap()
            .forget();
    }
}
impl Drop for ExitWindow {
    fn drop(&mut self) {
        self.slot.lock().unwrap_or_else(|e| e.into_inner()).take();
    }
}

/// TLA-005-F5: the first append's `db.write` fails after SlateDB applied the
/// batch and made it visible to default reads. The retry (the same producer
/// tuple, carrying `retry_hash`) arrives after that failure was answered and
/// before the Db reports closed. Nothing durable justifies a duplicate success
/// or a reused-sequence refusal for it.
async fn post_apply_write_error(
    name: &str,
    exit: &ExitSlot,
    retry_hash: [u8; 16],
) -> Result<(), String> {
    let failpoints = Arc::new(fail_parallel::FailPointRegistry::new());
    let fixture = Fixture::with_failpoints(name, failpoints.clone()).await;
    let engine = &fixture.engine;
    let handle = engine.stream_handle(HASH).await.unwrap();
    let status = engine.db.subscribe();
    let durable_before = status.borrow().durable_seq;
    let (put, wal) = (crate::dst::StoreOp::Put, crate::dst::ObjClass::Wal);
    let wal_parked = fixture.store.hold_class(put, wal, 1);
    let window = ExitWindow::arm(exit);
    fail_parallel::cfg(failpoints, "write-batch-post-commit", "1*return").unwrap();
    let (request, first) = fixture.append();
    engine.try_enqueue(request).unwrap();
    let first = tokio::time::timeout(Duration::from_secs(10), first)
        .await
        .unwrap()
        .unwrap();
    window.entered().await;
    let row = producer_key(&HASH, &[7; 16], "writer");
    let applied = engine.db.get(&row).await.map(|row| row.is_some());
    let (mut request, retry) = fixture.append();
    request.producer.as_mut().unwrap().request_hash = Some(retry_hash);
    let admitted = engine.try_enqueue(request);
    let retry = match admitted {
        Ok(()) => Some(tokio::time::timeout(Duration::from_secs(2), retry).await),
        Err(_) => None,
    };
    let durable_at_reply = status.borrow().durable_seq;
    let remote = engine
        .db
        .get_with_options(
            &row,
            &ReadOptions {
                durability_filter: DurabilityLevel::Remote,
                ..Default::default()
            },
        )
        .await
        .map(|row| row.is_some());
    eprintln!(
        "TLA-005-F5 {name}: first={first:?} failed_row_readable={applied:?} \
         retry_admitted={} retry={retry:?} durable_seq={durable_before}->{durable_at_reply} \
         original_remote={remote:?} wal_puts_parked={} handle_applied_next={}",
        retry.is_some(),
        wal_parked.load(Ordering::SeqCst),
        handle.state.lock().unwrap().applied.next,
    );
    // The engine retired at the failed write, so its storage close runs while
    // the writer's exit is parked. SlateDB's close reads the status and then
    // records its result; the writer records its result and then publishes
    // the status. A close that lands between the writer's two steps returns
    // the writer's error, so the close records its result before the writer
    // resumes: parked, the writer records nothing.
    if engine.is_closed() {
        until(|| status.borrow().close_reason.is_some()).await;
        assert_eq!(
            status.borrow().close_reason,
            Some(slatedb::CloseReason::Clean),
            "only the engine's close records a result while the writer is parked"
        );
    }
    drop(window);
    fixture.finish().await;
    assert!(
        matches!(&first, Err(AppendErr::Internal(message)) if message.contains("oops")),
        "the post-apply failpoint answers the original: {first:?}"
    );
    let verdict = retry.and_then(Result::ok).and_then(Result::ok);
    let from_failed_batch = matches!(&verdict, Some(Ok(ack)) if ack.duplicate)
        || matches!(&verdict, Some(Err(AppendErr::ProducerSeqReused)));
    if from_failed_batch && !matches!(remote, Ok(true)) {
        return Err(format!(
            "{name}: the retry was decided from a failed batch that is not durable: \
             {verdict:?} (durable_seq {durable_before}->{durable_at_reply}, \
             original_remote={remote:?})"
        ));
    }
    Ok(())
}

/// One test owns the process log facade, and runs both forms through it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn tla005_f5_a_failed_write_answers_nothing_from_its_batch() {
    let exit = ExitSlot::default();
    log::set_boxed_logger(Box::new(WriterExit(exit.clone())))
        .expect("the lib tests install no other logger");
    log::set_max_level(log::LevelFilter::Error);
    // D2: the exact retry. D4: the same producer tuple with another body.
    let duplicate = post_apply_write_error("tla005-f5-duplicate", &exit, [5; 16]).await;
    let reuse = post_apply_write_error("tla005-f5-reuse", &exit, [6; 16]).await;
    assert!(
        duplicate.is_ok() && reuse.is_ok(),
        "TLA-005-F5: {duplicate:?} {reuse:?}"
    );
}

/// An append queued behind a parked committer when its engine closes, and its answer. With
/// `retired` the gate is set as a published split, or a planned move, sets it before the close
/// (`MaintenanceGate::set_retired`), with no child for the append's route.
async fn queued_at_the_close(retired: bool) -> Result<AppendAck, AppendErr> {
    let fixture = Fixture::new(if retired {
        "drain-retired"
    } else {
        "drain-live"
    })
    .await;
    let engine = &fixture.engine;
    let parked = engine.barrier().await.unwrap();
    if retired {
        let nowhere: crate::topology::gate::Reroute =
            Arc::new(|_| Box::pin(futures_util::future::ready(None)));
        engine.gc_state().gate.set_retired(nowhere);
    }
    let (request, reply) = fixture.append();
    engine.try_enqueue(request).unwrap();
    until(|| engine.queued_ops() == 1).await;
    engine.begin_close();
    let answer = tokio::time::timeout(Duration::from_secs(10), reply)
        .await
        .expect("the queued append is answered")
        .expect("its reply is sent");
    parked.resume();
    fixture.finish().await;
    answer
}

/// **An operation still queued when a retired engine closes is answered as held, never as outcome
/// unknown** (F6 H2, GATE-DECISION-f6-h2-shard-drain-2026-11-17 S3). It was never offered to a
/// group, so `Splitting`: the append path re-resolves it to the new owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_operation_queued_at_a_retired_engines_close_is_answered_as_held() {
    let answer = queued_at_the_close(true).await;
    assert!(matches!(answer, Err(AppendErr::Splitting)), "{answer:?}");
}

/// **Without a reroute the close still answers its queue `Moved`** (S1's narrow scope): a fenced
/// or failed engine keeps today's answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_operation_queued_at_a_live_engines_close_stays_moved() {
    let answer = queued_at_the_close(false).await;
    assert!(matches!(answer, Err(AppendErr::Moved)), "{answer:?}");
}

/// An append queued behind a parked committer when its engine closes, the engine retired to the
/// live engine of `child` for every route (a published split's reroute); the append's answer.
async fn queued_at_a_rerouted_close(round: u32) -> Result<AppendAck, AppendErr> {
    let parent = Fixture::new(&format!("drain-parent-{round}")).await;
    let child = Fixture::new(&format!("drain-child-{round}")).await;
    let engine = &parent.engine;
    let parked = engine.barrier().await.unwrap();
    let to = child.engine.clone();
    let reroute: crate::topology::gate::Reroute = Arc::new(move |_| {
        let to = to.clone();
        Box::pin(async move { Some(to) })
    });
    engine.gc_state().gate.set_retired(reroute);
    let (request, reply) = parent.append();
    engine.try_enqueue(request).unwrap();
    until(|| engine.queued_ops() == 1).await;
    engine.begin_close();
    let answer = tokio::time::timeout(Duration::from_secs(10), reply)
        .await
        .expect("the queued append is answered")
        .expect("its reply is sent");
    parked.resume();
    parent.finish().await;
    child.finish().await;
    answer
}

/// **An operation the committer takes after its retired engine closed is drained, never served**
/// (the guard of `committer_loop`'s `Some(op) if !self.is_closed()`). Once the engine is closed
/// both of the committer's select arms are ready and tokio picks one at random; when the queue's
/// arm wins, the guard still sends the op to the drain. With a reroute to a live child the two
/// differ: served, the child would ack the op through the closed parent; drained, it is answered
/// `Splitting` and its client re-resolves. 32 rounds let the queue's arm win at least once, short
/// of a chance of 2^-32.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_operation_taken_after_a_retired_close_is_drained_not_served() {
    for round in 0..32 {
        let answer = queued_at_a_rerouted_close(round).await;
        assert!(
            matches!(answer, Err(AppendErr::Splitting)),
            "round {round}: {answer:?}"
        );
    }
}

#![cfg(test)]
//! What a group reads ahead for a cold queue (`warm`), counted at the store:
//! a queue's rows are written to tables, the log is opened again with
//! nothing cached, and once the group's read-ahead is done its operations
//! stage without one more table read.
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as StoreResult,
};
use tokio::sync::oneshot;

use super::{NativeReads, Row};
use crate::native_queue::{
    DeliveryView, NqOp, NqOut, NqResult, QueueConfig, SendMessage, SettleItem, SettleKind, Token,
};
use crate::shard::test_support::hold_native_row_reads;
use crate::shard::transaction::CommitTransaction;
use crate::shard::{CommitOp, ShardConfig, ShardEngine, now_ms};

const HASH: [u8; 16] = [0x5a; 16];
/// Messages a case names: many times what a read-ahead keeps in flight.
const MESSAGES: usize = 300;
/// Row reads of one queue a read-ahead keeps in flight.
const AT_ONCE: usize = 16;

/// A store that counts the reads of the log's tables.
#[derive(Debug)]
struct Counted {
    inner: object_store::memory::InMemory,
    tables: AtomicUsize,
}

impl fmt::Display for Counted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Counted")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Counted {
    async fn put_opts(
        &self,
        at: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> StoreResult<PutResult> {
        self.inner.put_opts(at, payload, options).await
    }
    async fn put_multipart_opts(
        &self,
        at: &Path,
        options: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(at, options).await
    }
    async fn get_opts(&self, at: &Path, options: GetOptions) -> StoreResult<GetResult> {
        if at.as_ref().contains("/compacted/") {
            self.tables.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.get_opts(at, options).await
    }
    fn delete_stream(
        &self,
        at: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        self.inner.delete_stream(at)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> StoreResult<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

async fn open(name: &str, store: &Arc<Counted>) -> Arc<ShardEngine> {
    let store: Arc<dyn ObjectStore> = store.clone();
    let db = crate::keyspace::db_builder(name, store.clone())
        .build()
        .await;
    ShardEngine::start(
        name.to_owned(),
        Arc::new(db.unwrap()),
        store,
        ShardConfig::default(),
        None,
        Default::default(),
    )
}

async fn on(e: &ShardEngine, op: NqOp) -> NqOut {
    let answer = tokio::time::timeout(Duration::from_secs(20), e.submit_native_queue(HASH, op));
    answer.await.expect("answered").expect("served")
}

/// How a case leaves its messages before the log is opened again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Left {
    /// Each sent under its own dedup tag.
    Tagged,
    Leased,
    Failed,
    /// A third leased, a third scheduled, a third untaken.
    Mixed,
}

/// Message `n`; a scheduled one is too large for its entry, so the stream holds
/// its page as it does every other's.
fn message(n: usize, tagged: bool, deliver_at: Option<i64>) -> SendMessage {
    use rand::{RngCore, SeedableRng};
    let mut envelope = format!("message {n}").into_bytes();
    if deliver_at.is_some() {
        envelope.resize(4_096, 0);
        rand::rngs::StdRng::seed_from_u64(n as u64).fill_bytes(&mut envelope);
    }
    SendMessage {
        envelope: envelope.into(),
        deliver_at,
        dedup_tag: tagged.then(|| u128::try_from(n).unwrap_or(0).to_be_bytes()),
    }
}

fn send(messages: Vec<SendMessage>) -> NqOp {
    NqOp::Send {
        messages,
        subkey: [3; 32],
        key_version: 1,
    }
}

async fn lease(e: &ShardEngine, max: usize) -> Vec<DeliveryView> {
    let claim = NqOp::Claim {
        settle: Vec::new(),
        max,
        max_bytes: 1 << 20,
        lease_ms: Some(600_000),
        prepared: Vec::new(),
    };
    match on(e, claim).await {
        NqOut::Claimed { deliveries, .. } => deliveries,
        other => panic!("claim answered {other:?}"),
    }
}

fn settled(leases: &[DeliveryView], kind: SettleKind) -> NqOp {
    let item = |d: &DeliveryView| SettleItem {
        token: d.token(),
        kind,
        code: None,
    };
    NqOp::Settle {
        items: leases.iter().map(item).collect(),
    }
}

/// `MESSAGES` messages left as `left`, on tables, in a log opened again with
/// nothing cached; and the leases handed out before, for a settle.
async fn cold(name: &str, left: Left) -> (Arc<ShardEngine>, Arc<Counted>, Vec<DeliveryView>) {
    let store = Arc::new(Counted {
        inner: object_store::memory::InMemory::new(),
        tables: AtomicUsize::new(0),
    });
    let e = open(name, &store).await;
    let mut cfg = QueueConfig::default();
    cfg.group.max_batch = 1_000;
    let project = crate::shard::project("p");
    on(&e, NqOp::Create { cfg, project }).await;
    let third = MESSAGES / 3;
    let later = Some(now_ms() + 3_600_000);
    let leases = if left == Left::Mixed {
        let first = (0..third).map(|n| message(n, false, None));
        on(&e, send(first.collect())).await;
        let leases = lease(&e, third).await;
        let rest = (third..MESSAGES).map(|n| message(n, false, later.filter(|_| n < 2 * third)));
        on(&e, send(rest.collect())).await;
        leases
    } else {
        let all = (0..MESSAGES).map(|n| message(n, left == Left::Tagged, None));
        on(&e, send(all.collect())).await;
        match left {
            Left::Tagged | Left::Mixed => Vec::new(),
            Left::Leased | Left::Failed => lease(&e, MESSAGES).await,
        }
    };
    if left == Left::Failed {
        on(&e, settled(&leases, SettleKind::Fail)).await;
    }
    let memtable = slatedb::config::FlushOptions {
        flush_type: slatedb::config::FlushType::MemTable,
    };
    e.db.flush_with_options(memtable).await.unwrap();
    e.await_terminated(Duration::from_secs(10)).await.unwrap();
    (open(name, &store).await, store, leases)
}

/// One group of `op` alone: the table reads of its read-ahead, those its
/// operation then made while it staged, and its answer.
async fn staged(e: &ShardEngine, store: &Counted, op: NqOp) -> ((usize, usize), NqResult) {
    let (resp, reply) = oneshot::channel();
    let hash = HASH;
    let ops = vec![CommitOp::NativeQueue { hash, op, resp }];
    let start = store.tables.load(Ordering::SeqCst);
    CommitTransaction::group_rows(e, &ops).await.unwrap();
    let ahead = store.tables.load(Ordering::SeqCst);
    // The group reads ahead again, from what the first read-ahead cached.
    e.commit_group(ops).await;
    let after = store.tables.load(Ordering::SeqCst);
    let answer = tokio::time::timeout(Duration::from_secs(20), reply).await;
    let answer = answer.expect("answered").expect("not dropped");
    ((ahead - start, after - ahead), answer)
}

/// **A cold operation stages from memory.** A dedup send, a settle, a
/// cancel, a discard and a redrive (by id, and of all) of 300 messages whose
/// rows are on tables only: every table block they need is read before the
/// group stages, and none while it does. Before: a send's dedup rows and
/// every row a cancel, a discard or a redrive reads were read while the group
/// staged, one store round trip after another on the shard's one serial
/// commit path.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_cold_operation_reads_no_table_while_it_stages() {
    let offsets = || (0..MESSAGES as u64).collect::<Vec<_>>();
    let redrive = |offsets, all| NqOp::Redrive {
        offsets,
        all,
        limit: MESSAGES,
    };
    let again = (0..MESSAGES).map(|n| message(n, true, None)).collect();
    let cases = [
        ("send", Left::Tagged, Some(send(again))),
        ("settle", Left::Leased, None),
        (
            "cancel",
            Left::Mixed,
            Some(NqOp::Cancel { offsets: offsets() }),
        ),
        (
            "discard",
            Left::Failed,
            Some(NqOp::Discard { offsets: offsets() }),
        ),
        ("redrive", Left::Failed, Some(redrive(offsets(), false))),
        ("redrive-all", Left::Failed, Some(redrive(Vec::new(), true))),
    ];
    let mut reads = Vec::new();
    for (name, left, op) in cases {
        let (e, store, leases) = cold(&format!("nq-warm-{name}"), left).await;
        let op = op.unwrap_or_else(|| settled(&leases, SettleKind::Ack));
        let ((ahead, staging), answer) = staged(&e, &store, op).await;
        let done = match answer.unwrap() {
            NqOut::Sent(sent) => sent.iter().filter(|s| s.duplicate).count(),
            NqOut::Settled { results, .. } => results.len(),
            NqOut::Ended { messages: n, .. } | NqOut::Redriven { redriven: n, .. } => {
                usize::try_from(n).unwrap()
            }
            other => panic!("{name} answered {other:?}"),
        };
        assert_eq!(done, MESSAGES, "{name} acted on every message");
        assert!(ahead > 0, "{name}: its rows were cold");
        reads.push((name, staging));
        e.await_terminated(Duration::from_secs(10)).await.unwrap();
    }
    assert_eq!(
        reads,
        cases_without_reads(),
        "table reads while each group staged"
    );
}

fn cases_without_reads() -> Vec<(&'static str, usize)> {
    [
        "send",
        "settle",
        "cancel",
        "discard",
        "redrive",
        "redrive-all",
    ]
    .map(|name| (name, 0))
    .to_vec()
}

/// A queue's rows are read ahead sixteen at a time, not one by one: with
/// every row read held open, a cancel's read-ahead of 300 messages has
/// sixteen in flight and no more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_queues_rows_are_read_ahead_sixteen_at_a_time() {
    let name = "nq-warm-at-once";
    let (e, _store, _) = cold(name, Left::Mixed).await;
    let held = hold_native_row_reads(name);
    let (resp, _reply) = oneshot::channel();
    let offsets = (0..MESSAGES as u64).collect();
    let op = NqOp::Cancel { offsets };
    let ops = [CommitOp::NativeQueue {
        hash: HASH,
        op,
        resp,
    }];
    let watch = async {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while held.in_flight() < AT_ONCE && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Time for one more than sixteen to show itself.
        tokio::time::sleep(Duration::from_millis(50)).await;
        held.release();
    };
    let rows = CommitTransaction::group_rows(&e, &ops);
    let (rows, ()) = futures_util::future::join(rows, watch).await;
    assert!(rows.is_ok());
    assert_eq!(held.most_in_flight(), AT_ONCE);
}

/// `redrive-all` read-ahead stops at `limit` failed rows rather than warming an
/// extra row past the limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_redrive_all_read_ahead_stops_at_its_limit() {
    let name = "nq-warm-redrive-limit";
    let (e, _store, _) = cold(name, Left::Failed).await;
    let held = hold_native_row_reads(name);
    held.release();
    let (resp, _reply) = oneshot::channel();
    let op = NqOp::Redrive {
        offsets: Vec::new(),
        all: true,
        limit: 2,
    };
    let ops = [CommitOp::NativeQueue {
        hash: HASH,
        op,
        resp,
    }];
    CommitTransaction::group_rows(&e, &ops).await.unwrap();
    assert_eq!(held.total(), 2, "only `limit` delivery rows warmed");
    e.await_terminated(Duration::from_secs(10)).await.unwrap();
}

/// A claim that settles reads its settles' rows ahead beside its own walk.
#[test]
fn a_claims_settles_are_read_ahead_with_it() {
    let mut reads = NativeReads::default();
    let item = |offset| SettleItem {
        token: Token {
            offset,
            lease_gen: 1,
            initial_deadline: 30,
        },
        kind: SettleKind::Ack,
        code: None,
    };
    reads.add(&NqOp::Claim {
        settle: vec![item(7), item(12)],
        max: 5,
        max_bytes: 1024,
        lease_ms: None,
        prepared: Vec::new(),
    });
    assert_eq!((reads.claim, reads.sweep), (5, false));
    let rows = [Row::Lease(7, 30), Row::Lease(12, 30)];
    assert!(reads.rows.iter().eq(&rows));
}

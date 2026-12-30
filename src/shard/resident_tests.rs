//! What a group's cold streams load before it stages, and what stays on a
//! resident handle for the next group: a native queue's frontier among it. A
//! group refused before its write leaves nothing behind.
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

/// A group leaves its queue's frontier on the handle, for the queue's seals and
/// its claims' preparations, and settles the gauges it moved. One refused
/// before its write leaves what the one before it left, and a deleted queue's
/// leaves none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_group_leaves_its_queues_frontier_on_the_handle() {
    use crate::native_queue::{NqOp, NqOut, QueueConfig, SendMessage};
    let rig = Rig::start("resident-native-frontier").await;
    let hash = [0x6a; 16];
    let message = |body: &'static [u8]| SendMessage {
        envelope: bytes::Bytes::from_static(body),
        deliver_at: None,
        dedup_tag: None,
    };
    let claim = || NqOp::Claim {
        settle: Vec::new(),
        max: 1,
        max_bytes: 1 << 20,
        lease_ms: Some(30_000),
        prepared: Vec::new(),
    };
    let create = NqOp::Create {
        cfg: QueueConfig::default(),
        project: project("p"),
    };
    let send = NqOp::Send {
        messages: vec![message(b"m1"), message(b"m2"), message(b"m3")],
        subkey: [0x11; 32],
        key_version: 0,
    };
    let handle = rig.engine.stream_handle(hash).await.unwrap();
    let staged = || rig.engine.layout.queue_gauges.staged_generation();
    assert_eq!(handle.native_frontier(), None, "no group staged it");
    for (op, frontier) in [(create, 0), (send, 0), (claim(), 1), (claim(), 2)] {
        native_group(&rig.engine, hash, op).await.unwrap();
        assert_eq!((handle.native_frontier(), staged()), (Some(frontier), None));
    }
    rig.engine.fail_next_group_for(SEGMENT);
    let (trip, trip_reply) = append_op(b"trip");
    let (resp, reply) = oneshot::channel();
    let op = claim();
    let refused = CommitOp::NativeQueue { hash, op, resp };
    rig.engine.commit_group(vec![refused, trip]).await;
    assert!(trip_reply.await.unwrap().is_err());
    assert!(reply.await.unwrap().is_err());
    assert_eq!(handle.native_frontier(), Some(2), "a refused group");
    native_group(&rig.engine, hash, NqOp::BeginDelete)
        .await
        .unwrap();
    let step = NqOp::DeleteStep {
        max_rows: 1_000,
        seal_stream: false,
    };
    let last = native_group(&rig.engine, hash, step).await;
    assert!(matches!(
        last,
        Ok(NqOut::DeleteStepped { remaining: false })
    ));
    assert_eq!(handle.native_frontier(), None, "a deleted queue");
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

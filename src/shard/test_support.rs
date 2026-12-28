//! Test-only codec, fault-injection and counting helpers for the shard
//! engine.
#![cfg(test)]
use super::*;

pub(crate) fn decode_tail_for_tests(v: &[u8]) -> Option<TailFields> {
    decode_tail(v)
}

/// Test-only: the production tail encoder, exposed so golden tests can
/// pin the exact v4 byte layout without going through a shard engine.
pub(crate) fn encode_tail_for_tests(t: &TailFields) -> Vec<u8> {
    encode_tail(t)
}

/// Test-only fault injection for the sealer's open, keyed by shard prefix
/// so concurrent tests cannot poison each other. The object-store fault
/// substrate cannot reach the open's scans deterministically (SlateDB
/// retries store faults internally), and the sealer's open-retry loop is
/// exactly the code under test.
pub(super) fn seal_open_faults() -> &'static Mutex<HashMap<String, u32>> {
    static M: std::sync::OnceLock<Mutex<HashMap<String, u32>>> = std::sync::OnceLock::new();
    M.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Test-only: per shard prefix, how many of the sealer open's stream loads
/// meet a fence (the next owner opened the log, so the store closed) before
/// one is served. A fence cannot be timed to land between the open's tail
/// scan and its loads, which are exactly the code under test.
pub(super) fn seal_open_load_fences() -> &'static Mutex<HashMap<String, u32>> {
    static M: std::sync::OnceLock<Mutex<HashMap<String, u32>>> = std::sync::OnceLock::new();
    M.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Arrange for the next `n` stream loads of the sealer's opens on `prefix`
/// to meet a fence.
pub(crate) fn inject_seal_open_load_fences(prefix: &str, n: u32) {
    seal_open_load_fences()
        .lock()
        .unwrap()
        .insert(prefix.to_string(), n);
}

/// Arrange for the next `n` sealer opens on `prefix` to fail.
pub(crate) fn inject_seal_open_faults(prefix: &str, n: u32) {
    seal_open_faults()
        .lock()
        .unwrap()
        .insert(prefix.to_string(), n);
}

fn usage_read_faults() -> &'static Mutex<std::collections::HashSet<String>> {
    static M: std::sync::OnceLock<Mutex<std::collections::HashSet<String>>> =
        std::sync::OnceLock::new();
    M.get_or_init(Default::default)
}

/// Arrange for the next read of `prefix`'s usage rows to fail.
pub(crate) fn fail_usage_read(prefix: &str) {
    usage_read_faults().lock().unwrap().insert(prefix.into());
}

/// One read of `prefix`'s usage rows: fails if it was arranged to.
pub(super) fn usage_read_fault(prefix: &str) -> anyhow::Result<()> {
    let failed = usage_read_faults().lock().unwrap().remove(prefix);
    anyhow::ensure!(!failed, "injected usage read failure");
    Ok(())
}

/// Test-only: row reads a shard holds open until a test releases
/// them, counting the most in flight at once. Keyed by shard prefix, so
/// concurrent tests cannot hold each other's reads.
pub(super) struct HeldReads {
    in_flight: std::sync::atomic::AtomicUsize,
    most: std::sync::atomic::AtomicUsize,
    total: std::sync::atomic::AtomicUsize,
    gate: tokio::sync::Semaphore,
}

impl Default for HeldReads {
    fn default() -> Self {
        Self {
            in_flight: Default::default(),
            most: Default::default(),
            total: Default::default(),
            gate: tokio::sync::Semaphore::new(0),
        }
    }
}

impl HeldReads {
    pub(super) fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::SeqCst)
    }

    pub(super) fn most_in_flight(&self) -> usize {
        self.most.load(Ordering::SeqCst)
    }

    /// Every read that reached the hold, held or let through.
    pub(super) fn total(&self) -> usize {
        self.total.load(Ordering::SeqCst)
    }

    /// Let every held read, and every later one, through.
    pub(super) fn release(&self) {
        self.gate
            .add_permits(tokio::sync::Semaphore::MAX_PERMITS >> 1);
    }
}

fn held_reads() -> &'static Mutex<HashMap<String, Arc<HeldReads>>> {
    static M: std::sync::OnceLock<Mutex<HashMap<String, Arc<HeldReads>>>> =
        std::sync::OnceLock::new();
    M.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Hold the reads named `prefix` from now on.
fn hold_reads(prefix: &str) -> Arc<HeldReads> {
    let held = Arc::new(HeldReads::default());
    held_reads()
        .lock()
        .unwrap()
        .insert(prefix.to_owned(), held.clone());
    held
}

/// One read named `prefix`: held while those are.
async fn held_read(prefix: &str) {
    let Some(held) = held_reads().lock().unwrap().get(prefix).cloned() else {
        return;
    };
    held.total.fetch_add(1, Ordering::SeqCst);
    let now = held.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
    held.most.fetch_max(now, Ordering::SeqCst);
    drop(held.gate.acquire().await.unwrap());
    held.in_flight.fetch_sub(1, Ordering::SeqCst);
}

/// Hold `prefix`'s native-queue state-row loads from now on.
pub(super) fn hold_native_state_reads(prefix: &str) -> Arc<HeldReads> {
    hold_reads(&format!("{prefix}#native-state"))
}

/// One native-queue state-row load of `prefix`: held while its shard's are.
pub(super) async fn held_native_state_read(prefix: &str) {
    held_read(&format!("{prefix}#native-state")).await;
}

/// Hold `prefix`'s native-queue index walks from now on.
pub(super) fn hold_native_index_reads(prefix: &str) -> Arc<HeldReads> {
    hold_reads(&format!("{prefix}#native-index"))
}

/// One native-queue index walk of `prefix`: held while its shard's are.
pub(super) async fn held_native_index_read(prefix: &str) {
    held_read(&format!("{prefix}#native-index")).await;
}

/// Count `prefix`'s native-queue index rows and lane pages a warm-up walk
/// reads from now on (`total`), holding none.
pub(super) fn count_native_index_rows(prefix: &str) -> Arc<HeldReads> {
    let counted = hold_reads(&format!("{prefix}#native-index-row"));
    counted.release();
    counted
}

/// One native-queue index row or lane page a warm-up walk of `prefix` read.
pub(super) fn counted_native_index_row(prefix: &str) {
    let key = format!("{prefix}#native-index-row");
    if let Some(counted) = held_reads().lock().unwrap().get(&key) {
        counted.total.fetch_add(1, Ordering::SeqCst);
    }
}

/// Hold `prefix`'s native-queue row reads (a settle's lease, a cancel's
/// delivery) from now on.
pub(super) fn hold_native_row_reads(prefix: &str) -> Arc<HeldReads> {
    hold_reads(&format!("{prefix}#native-row"))
}

/// One native-queue row read of `prefix`: held while its shard's are.
pub(super) async fn held_native_row_read(prefix: &str) {
    held_read(&format!("{prefix}#native-row")).await;
}

/// Hold `prefix`'s consumer-row reads from now on.
pub(super) fn hold_consumer_reads(prefix: &str) -> Arc<HeldReads> {
    hold_reads(&format!("{prefix}#consumer"))
}

/// One consumer-row read of `prefix`: held while its shard's are.
pub(super) async fn held_consumer_read(prefix: &str) {
    held_read(&format!("{prefix}#consumer")).await;
}

/// Test-only: stage a stream of `project` that owns `owned_bytes`: its tail
/// with `fields`, and its open-index row.
pub(crate) fn seed_billed(
    batch: &mut WriteBatch,
    hash: &[u8; 16],
    (billed, owned_bytes): (&str, u64),
    fields: &TailFields,
) {
    let tail = TailFields {
        usage: Some(crate::billing::tail_usage::TailUsage {
            project: project(billed),
            owned_bytes,
        }),
        ..fields.clone()
    };
    batch.put(tail_key(hash), encode_tail(&tail));
    seed_indexes(batch, hash, &tail);
}

/// Test-only: the open-index row a committed group leaves for `tail` (S3a §4.1): `'W'` while it
/// holds unsealed pages.
pub(crate) fn seed_indexes(batch: &mut WriteBatch, hash: &[u8; 16], tail: &TailFields) {
    if tail.absorbed < tail.next {
        batch.put(super::open_index::unsealed_key(hash), []);
    }
}

/// Test-only: the project id `id`.
pub(crate) fn project(id: &str) -> crate::tenant::ProjectId {
    crate::tenant::ProjectId::new(id).unwrap()
}

/// Test-only: every usage row `db` stores.
pub(crate) async fn stored_usage(db: &Db) -> Vec<crate::billing::project_usage::StoredUsage> {
    use crate::billing::project_usage::{decode_row, mark_key};
    let mut rows = db.scan_prefix(mark_key(), ..).await.unwrap();
    let mut out = Vec::new();
    while let Some(kv) = rows.next().await.unwrap() {
        out.push(decode_row(&kv.key, &kv.value).unwrap());
    }
    out
}

/// A requested seal, bounded: a seal that cannot finish (its remainder commit never applies) fails
/// the test at 30 s instead of hanging it.
pub(crate) async fn seal_bounded(engine: &Arc<ShardEngine>) -> seal::SealReport {
    let seal = engine.seal_once(seal::Trigger::Requested);
    let bound = std::time::Duration::from_secs(30);
    let finished = tokio::time::timeout(bound, seal).await;
    finished
        .expect("the requested seal did not finish within 30 s")
        .unwrap()
}

impl ShardEngine {
    /// Tests: the page at `offset` of the resident stream or queue `hash`
    /// among its unsealed pages (a queue's messages are its stream's pages,
    /// S3b part 2), or `None`.
    pub(crate) fn unsealed_page_for_tests(
        &self,
        hash: &[u8; 16],
        offset: u64,
    ) -> Option<bytes::Bytes> {
        let handle = self.streams.lock().unwrap().get(hash).cloned()?;
        let st = handle.state.lock().unwrap();
        st.pending
            .from(offset)
            .find(|p| p.0 == offset)
            .map(|p| p.2.clone())
    }

    /// Tests: flip the last byte of the unsealed page at `offset`, in the
    /// resident stream's memory and in its stored pending row, as a fault would
    /// leave a page whose clear header admits and whose envelope will not open.
    pub(crate) async fn corrupt_unsealed_page_for_tests(&self, hash: &[u8; 16], offset: u64) {
        let handle = self
            .streams
            .lock()
            .unwrap()
            .get(hash)
            .cloned()
            .expect("a resident handle");
        let stored = {
            let mut st = handle.state.lock().unwrap();
            assert!(
                st.pending.from(offset).any(|p| p.0 == offset),
                "page {offset} is not unsealed: pause the sealer first (`pause_seal`)"
            );
            st.pending.map_page_for_tests(offset, |raw| {
                let mut raw = raw.to_vec();
                *raw.last_mut().unwrap() ^= 0xFF;
                bytes::Bytes::from(raw)
            });
            crate::spill::pending::concat_pages(st.pending.from(0).map(|p| &p.2))
        };
        let key = crate::spill::pending::pending_key(hash);
        self.db.put(key, stored).await.unwrap();
    }
}

impl ShardEngine {
    /// Tests: the page at `offset` of the stream or queue `hash`, through
    /// the stream read path (sealed or unsealed), or `None`.
    pub(crate) async fn stream_page_for_tests(
        &self,
        hash: [u8; 16],
        offset: u64,
    ) -> Option<bytes::Bytes> {
        let handle = self.stream_handle(hash).await.ok()?;
        let window = RingScan {
            from: offset,
            to: offset.saturating_add(1),
            max_bytes: usize::MAX,
        };
        let read = self
            .read_stream_window(&handle, window, None, Deliver::Durable)
            .await
            .ok()?;
        read.frames
            .iter()
            .find(|s| s.first() == offset)
            .map(|s| s.page().raw().clone())
    }
}

/// Test-only: `op` on `consumer` of `hash`, and its answer.
pub(super) fn cursor_request(
    hash: [u8; 16],
    consumer: &str,
    op: crate::consumer_cursor::CursorOp,
) -> (CommitOp, CursorAnswer) {
    let (resp, answer) = oneshot::channel();
    let consumer = consumer.to_owned();
    let request = CursorReq {
        hash,
        consumer,
        op,
        resp,
    };
    (CommitOp::Cursor(request), answer)
}

pub(super) type CursorAnswer =
    oneshot::Receiver<Result<crate::consumer_cursor::CursorOut, AppendErr>>;

/// Test-only: the deletion of a consumer `hash` does not have, which writes
/// nothing, and its answer.
pub(super) fn absent_consumer(hash: [u8; 16]) -> (CommitOp, CursorAnswer) {
    let epoch = [0; 16];
    cursor_request(
        hash,
        "c",
        crate::consumer_cursor::CursorOp::Delete { epoch },
    )
}

/// Test-only: a consumer's first checkpoint, of the zero incarnation.
pub(super) fn first_checkpoint() -> crate::consumer_cursor::CursorOp {
    crate::consumer_cursor::CursorOp::Put(crate::consumer_cursor::Checkpoint {
        epoch: [0; 16],
        at_ms: 5,
        routing_key: None,
        cursor: None,
    })
}

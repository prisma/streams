//! A shard log's open (S3a-DESIGN §2.6): the log's identity row `FF×16 ‖ 'Y'`, checked before the
//! engine exists, and the maintenance state the engine starts from.
//!
//! `'Y'` is `LAYOUT_VERSION u32 BE ‖ home u32 BE`, written once, when the log is created. Every
//! later open compares it with this binary's layout and the home the log's path names
//! (`keyspace::home_of`), and refuses a log of another layout or home: a layout 7 log has no `'Y'`
//! but has rows, so it is refused before anything reads or merges its rows. The Db open has fenced
//! the prior owner and the committer does not exist yet, so nothing races the first put.
//!
//! The open reads two indexes instead of every tail (S3a §4.1), each written by the committer in
//! the batch of the change it records:
//! - `'W' ‖ h` exists exactly when `h`'s durable tail holds unsealed pages (`absorbed < next`):
//!   the maintenance ledger is the sum of its members' unabsorbed bytes, and the sealer's open
//!   holds its members;
//! - `'M' ‖ h` (the staged usage version) is put on every billed group and deleted when the ledger
//!   acknowledges through the durable version: the sealer's open marks its members dirty, so the
//!   drain re-emits only them.
//!
//! The only full scan is the repair (`repair_indexes`), run by the next open, before the committer
//! exists, when the log carries the repair marker `'X'` (an operator's request, edge #245, or a
//! stream load that found an index fault) or when the open finds a `'W'` member whose tail is gone
//! or sealed. Run before the committer, it cannot race one: no index row can be written between
//! its read and its write.
use futures_util::{StreamExt, TryStreamExt};
use slatedb::Db;
use slatedb::config::WriteOptions;

use super::{ShardMaintenance, now_ms, stored_tail};

/// The identity row's key.
fn identity_key() -> Vec<u8> {
    let mut key = crate::keyspace::SENTINEL.to_vec();
    key.push(crate::keyspace::tag::IDENTITY);
    key
}

/// The unsealed index's row of `hash`.
pub(crate) fn unsealed_key(hash: &[u8; 16]) -> Vec<u8> {
    index_key(crate::keyspace::tag::UNSEALED, hash)
}

/// The usage-dirty index's row of `hash`.
pub(crate) fn dirty_key(hash: &[u8; 16]) -> Vec<u8> {
    index_key(crate::keyspace::tag::USAGE_DIRTY, hash)
}

fn index_key(tag: u8, hash: &[u8]) -> Vec<u8> {
    let mut key = crate::keyspace::SENTINEL.to_vec();
    key.push(tag);
    key.extend_from_slice(hash);
    key
}

/// What a group stages for a stream's index row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IndexOp {
    Put,
    Delete,
}

/// The `'W'` op a group's tail change needs, as a function of the group's base tail and its
/// staged tail (`(absorbed, next)` each), never of in-memory state: a put when the stream gains
/// unsealed pages, a delete when it loses its last.
pub(crate) fn unsealed_op(base: (u64, u64), staged: (u64, u64)) -> Option<IndexOp> {
    match (base.0 < base.1, staged.0 < staged.1) {
        (false, true) => Some(IndexOp::Put),
        (true, false) => Some(IndexOp::Delete),
        _ => None,
    }
}

/// Whether the ledger's acknowledgement through `through` clears the usage-dirty row of a stream
/// whose durable usage version is `durable`: only when it covers that version.
pub(crate) fn dirty_cleared(through: u64, durable: Option<u64>) -> bool {
    durable.is_none_or(|version| version <= through)
}

/// The options of every scan of the log's sentinel rows (GATE-DECISION-open-cost-2026-11-17): the
/// open's and the sealer's index scans here, the split's log reads (`topology::split::reads`,
/// `gc::trim::intervals_at`), and the sealer's open (Addendum 86: `rebuild_directory`,
/// `probe_heads`, both scans of `rebuild_run_index`; `scan_tails` reads through `index_rows`),
/// whose reads `seal_ready` holds every sealed read behind. SlateDB's defaults fetch one 4 KiB block per GET, one at a time and
/// uncached, so a prefix holding thousands of index versions and tombstones cost one round trip
/// per block: these read 1 MiB ahead, sixteen fetches at once, and keep the blocks cached, so a
/// second read of the same tables (the sealer's after the open, the pause's after Preparing)
/// fetches only tables written since. The durability is SlateDB's default, Memory (pinned by
/// `the_sentinel_scan_options_are_pinned`): a split's reads see one snapshot's sequence, never a
/// `Remote` cap recomputed per read (GATE-DECISION-f1b-trim-race-2026-11-16).
pub(crate) fn sentinel_scan_opts() -> slatedb::config::ScanOptions {
    slatedb::config::ScanOptions {
        read_ahead_bytes: 1024 * 1024,
        max_fetch_tasks: 16,
        cache_blocks: true,
        ..slatedb::config::ScanOptions::default()
    }
}

/// The members of the index `tag`, with their values.
async fn index_rows(db: &Db, tag: u8) -> Result<Vec<([u8; 16], Vec<u8>)>, slatedb::Error> {
    let prefix = index_key(tag, &[]);
    let options = sentinel_scan_opts();
    let mut rows = db.scan_prefix_with_options(&prefix, .., &options).await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        if let Some(hash) = row.key.get(prefix.len()..).and_then(|h| h.try_into().ok()) {
            out.push((hash, row.value.to_vec()));
        }
    }
    Ok(out)
}

/// The streams the unsealed index names.
pub(crate) async fn unsealed_members(db: &Db) -> Result<Vec<[u8; 16]>, slatedb::Error> {
    let rows = index_rows(db, crate::keyspace::tag::UNSEALED).await?;
    Ok(rows.into_iter().map(|(hash, _)| hash).collect())
}

/// The streams the usage-dirty index names, with the version each was marked at.
pub(crate) async fn dirty_members(db: &Db) -> Result<Vec<([u8; 16], u64)>, slatedb::Error> {
    let rows = index_rows(db, crate::keyspace::tag::USAGE_DIRTY).await?;
    Ok(rows
        .into_iter()
        .filter_map(|(hash, v)| Some((hash, u64::from_be_bytes(v.try_into().ok()?))))
        .collect())
}

/// The repair marker's key.
pub(crate) fn repair_key() -> Vec<u8> {
    index_key(crate::keyspace::tag::REPAIR, &[])
}

/// Marks the log for an index repair at its next open.
pub(crate) async fn mark_for_repair(db: &Db) -> Result<(), slatedb::Error> {
    db.put(&repair_key(), b"").await.map(|_| ())
}

/// What a repair changed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Repair {
    pub(crate) unsealed_added: u64,
    pub(crate) unsealed_removed: u64,
    pub(crate) dirty_set: u64,
    pub(crate) dirty_removed: u64,
}

/// One index write of a repair: the key, and its value (`None`: a delete).
type IndexWrite = (Vec<u8>, Option<Vec<u8>>);

/// The index writes a repair stages in one batch.
const REPAIR_BATCH: usize = 1024;

/// Recomputes both indexes from every stream and queue tail (S3a §4.1) and writes the difference,
/// in batches of `REPAIR_BATCH`, deleting the repair marker in the last: `'W'` names exactly the
/// tails with unsealed pages, `'M'` every billed tail at its usage version (an acknowledged one is re-emitted
/// once, which the rollup deduplicates), and no row names a stream without a tail. A tail that does
/// not decode is left out (its stream fails alone when loaded).
pub(crate) async fn repair_indexes(db: &Db) -> Result<Repair, slatedb::Error> {
    let mut tails = std::collections::BTreeMap::new();
    let mut rows = db.scan(..).await?;
    while let Some(row) = rows.next().await? {
        let tail = crate::keyspace::tail_hash(&row.key);
        let Some(hash) = tail.or_else(|| crate::keyspace::queue_tail_hash(&row.key)) else {
            continue;
        };
        if let Ok(tail) = stored_tail(&row.value) {
            let version = tail.usage.as_ref().map(|u| u.usage_version);
            tails.insert(hash, (tail.absorbed < tail.next, version));
        }
    }
    let unsealed: std::collections::BTreeSet<_> = unsealed_members(db).await?.into_iter().collect();
    let dirty: std::collections::BTreeMap<_, _> = dirty_members(db).await?.into_iter().collect();
    let mut repair = Repair::default();
    let mut ops: Vec<IndexWrite> = Vec::new();
    for (hash, (held, version)) in &tails {
        if *held && !unsealed.contains(hash) {
            ops.push((unsealed_key(hash), Some(Vec::new())));
            repair.unsealed_added += 1;
        }
        if let Some(v) = version.filter(|v| dirty.get(hash) != Some(v)) {
            ops.push((dirty_key(hash), Some(v.to_be_bytes().to_vec())));
            repair.dirty_set += 1;
        }
    }
    for hash in &unsealed {
        if !tails.get(hash).is_some_and(|(held, _)| *held) {
            ops.push((unsealed_key(hash), None));
            repair.unsealed_removed += 1;
        }
    }
    for hash in dirty.keys().filter(|h| !tails.contains_key(*h)) {
        ops.push((dirty_key(hash), None));
        repair.dirty_removed += 1;
    }
    ops.push((repair_key(), None));
    for chunk in ops.chunks(REPAIR_BATCH) {
        let mut batch = slatedb::WriteBatch::new();
        for (key, value) in chunk {
            match value {
                Some(v) => batch.put(key, v),
                None => batch.delete(key),
            }
        }
        db.write(batch).await?;
    }
    Ok(repair)
}

/// An unsealed-index member's stored tail: a stream's, else a queue's (its own key, S3b-DESIGN
/// §5.1), whose unsealed pages the index names as it names a stream's.
async fn member_tail(db: &Db, hash: &[u8; 16]) -> Result<Option<bytes::Bytes>, slatedb::Error> {
    match db.get(&super::tail_key(hash)).await? {
        Some(raw) => Ok(Some(raw)),
        None => db.get(&super::queue_tail_key(hash)).await,
    }
}

/// The members' stored tails (`member_tail`), in `members`' order. Up to `TAIL_GETS` members they
/// are read by point gets, `TAIL_GETS` at once; above it by ranged scans (GATE-DECISION-f5-pause-
/// log-reads-2026-11-17, fix 2): the sorted members cut into at most `TAIL_RUNS` contiguous runs,
/// each run's span scanned with the sentinel's scan options, so the store requests do not grow with
/// the member count (one point get per member on a cold cache cost 1.7 s at 5,000 members on a
/// store 20 ms away). A run's scan is bounded (`run_tails`); what it does not reach falls back to
/// gets.
async fn member_tails(
    db: &Db,
    members: &[[u8; 16]],
) -> Result<Vec<Option<bytes::Bytes>>, slatedb::Error> {
    if members.len() <= TAIL_GETS {
        return tails_by_gets(db, members, false).await;
    }
    let run = members.len().div_ceil(TAIL_RUNS);
    let runs: Vec<Vec<[u8; 16]>> = members.chunks(run).map(<[_]>::to_vec).collect();
    let runs: Vec<Vec<Option<bytes::Bytes>>> = futures_util::stream::iter(runs)
        .map(|run| async move { run_tails(db, &run).await })
        .buffered(TAIL_RUNS)
        .try_collect()
        .await?;
    Ok(runs.concat())
}

/// Each of `members`' tails by a point get, `TAIL_GETS` at once, in `members`' order: its stored
/// tail (`member_tail`), or with `queues` its queue tail only.
async fn tails_by_gets(
    db: &Db,
    members: &[[u8; 16]],
    queues: bool,
) -> Result<Vec<Option<bytes::Bytes>>, slatedb::Error> {
    futures_util::stream::iter(members.iter().copied())
        .map(|hash| async move {
            if queues {
                db.get(&super::queue_tail_key(&hash)).await
            } else {
                member_tail(db, &hash).await
            }
        })
        .buffered(TAIL_GETS)
        .try_collect()
        .await
}

/// The tails of one sorted run of members: a scan of their stream tails' span, then of the queue
/// tails' span for the members it found no stream tail for; the members a scan did not reach (its
/// bound) are read by gets, as `member_tail` reads them.
async fn run_tails(db: &Db, run: &[[u8; 16]]) -> Result<Vec<Option<bytes::Bytes>>, slatedb::Error> {
    let (mut tails, reached) = scanned(db, run, super::tail_key).await?;
    let rest = tails_by_gets(db, &run[reached..], false).await?;
    tails.truncate(reached);
    tails.extend(rest);
    let queued: Vec<usize> = (0..reached).filter(|&i| tails[i].is_none()).collect();
    if queued.is_empty() {
        return Ok(tails);
    }
    let hashes: Vec<[u8; 16]> = queued.iter().map(|&i| run[i]).collect();
    let (mut found, reached) = scanned(db, &hashes, super::queue_tail_key).await?;
    let rest = tails_by_gets(db, &hashes[reached..], true).await?;
    found.truncate(reached);
    found.extend(rest);
    for (i, tail) in queued.into_iter().zip(found) {
        tails[i] = tail;
    }
    Ok(tails)
}

/// One scan of the span from `key_of` the first of the sorted `hashes` to `key_of` the last, with
/// the sentinel's scan options: each hash's row at `key_of` it, if any, and how many of `hashes`
/// the scan reached. It stops once it passed more than `ROWS_PER_MEMBER` rows per hash reached (plus
/// one) or more than `RUN_BYTES` of keys and values, so sparse members in a large log do not turn
/// the open into a full read: at most `TAIL_RUNS` × 2 × `RUN_BYTES` (8 MiB) per open, then gets.
async fn scanned(
    db: &Db,
    hashes: &[[u8; 16]],
    key_of: fn(&[u8; 16]) -> Vec<u8>,
) -> Result<(Vec<Option<bytes::Bytes>>, usize), slatedb::Error> {
    let mut tails = vec![None; hashes.len()];
    let keys: Vec<Vec<u8>> = hashes.iter().map(key_of).collect();
    let (Some(first), Some(last)) = (keys.first(), keys.last()) else {
        return Ok((tails, 0));
    };
    let options = sentinel_scan_opts();
    let mut rows = db
        .scan_with_options(first.clone()..=last.clone(), &options)
        .await?;
    let (mut at, mut passed, mut bytes) = (0, 0usize, 0usize);
    while let Some(row) = rows.next().await? {
        passed += 1;
        bytes += row.key.len() + row.value.len();
        // The members whose keys the scan passed without a row: their tails are gone.
        at += keys[at..].partition_point(|key| key.as_slice() < &row.key[..]);
        if keys
            .get(at)
            .is_some_and(|key| key.as_slice() == &row.key[..])
        {
            tails[at] = Some(row.value);
            at += 1;
        }
        if passed > ROWS_PER_MEMBER * (at + 1) || bytes > RUN_BYTES {
            return Ok((tails, at));
        }
    }
    Ok((tails, hashes.len()))
}

/// What the open read of the unsealed index: the unabsorbed bytes over its members' tails, whether
/// a member's tail is gone or sealed (a stale index row, which only a repair fixes), and the open
/// line's counts: its members, the index scan's time and the tail reads' time.
struct Unsealed {
    total: u64,
    stale: bool,
    members: usize,
    scan: std::time::Duration,
    tails: std::time::Duration,
}

/// The unsealed index's members and the unabsorbed bytes over their tails (`Unsealed`).
async fn unsealed_bytes(db: &Db) -> anyhow::Result<Unsealed> {
    let scanning = std::time::Instant::now();
    let members = unsealed_members(db).await?;
    let (scan, count) = (scanning.elapsed(), members.len());
    let reading = std::time::Instant::now();
    let tails = member_tails(db, &members).await?;
    let bytes: Vec<Option<u64>> = tails
        .iter()
        .map(|raw| match raw.as_deref().map(stored_tail) {
            Some(Ok(tail)) if tail.absorbed < tail.next => Some(tail.unabsorbed_bytes),
            Some(Err(e)) => {
                tracing::error!("maintenance rebuild skipped a tail it cannot decode: {e}");
                Some(0)
            }
            Some(Ok(_)) | None => None,
        })
        .collect();
    let stale = bytes.iter().any(Option::is_none);
    let total = bytes
        .iter()
        .flatten()
        .try_fold(0u64, |sum, b| sum.checked_add(*b));
    let total = total.ok_or_else(|| anyhow::anyhow!("maintenance rebuild overflow"))?;
    Ok(Unsealed {
        total,
        stale,
        members: count,
        scan,
        tails: reading.elapsed(),
    })
}

impl super::ShardEngine {
    /// A stream load's check that the unsealed index names a stream it found holding unsealed pages
    /// (read from the load's own snapshot, so the tail and the row are of one moment).
    pub(super) async fn check_unsealed_index(
        &self,
        snapshot: &slatedb::DbSnapshot,
        hash: &[u8; 16],
    ) -> Result<(), slatedb::Error> {
        if snapshot.get(unsealed_key(hash)).await?.is_none() {
            self.note_index_fault(hash).await;
        }
        Ok(())
    }

    /// A stream load found unsealed pages the unsealed index does not name: counted, logged, and
    /// the log marked for a repair at its next open. The pages stay durable in the stream's pending
    /// row; the committer holds the stream at its next append, and the repair restores the row.
    async fn note_index_fault(&self, hash: &[u8; 16]) {
        self.layout
            .seal
            .counters
            .index_faults
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tracing::warn!(
            shard = %self.prefix,
            stream = %crate::crypto::hex(&hash[..4]),
            "a stream holds unsealed pages its unsealed index does not name; the next open repairs the indexes"
        );
        if let Err(error) = mark_for_repair(&self.db).await {
            tracing::warn!(shard = %self.prefix, %error, "the repair marker was not written");
        }
    }
}

/// The tail gets the open runs at once (S4-REVIEW #11): a busy shard's thousands of `'W'` members
/// at a cold store's 25-40 ms each would take minutes one by one.
const TAIL_GETS: usize = 64;

/// Above `TAIL_GETS` members, the contiguous runs the tails are scanned in, all at once. Each run's
/// scan costs about one GET per table it overlaps, so four keep the open's requests near the index
/// scan's (fix 2's bound: at most 64 for the whole index load).
const TAIL_RUNS: usize = 4;

/// The rows a run's scan may pass per member it reached (plus one) before the rest of the run
/// falls back to gets: a stream's own rows and its neighbours' between members.
const ROWS_PER_MEMBER: usize = 16;

/// The keys and values a run's scan may pass before the rest of the run falls back to gets.
const RUN_BYTES: usize = 1024 * 1024;

/// The identity row of a log of this binary's layout at `home` (a split's child is seeded with its
/// own, S4 step 11).
pub(crate) fn identity_row(home: u32) -> (Vec<u8>, Vec<u8>) {
    (identity_key(), identity_value(home).to_vec())
}

/// The identity row's value for a log of this binary's layout at `home`.
fn identity_value(home: u32) -> [u8; 8] {
    let mut value = [0u8; 8];
    value[..4].copy_from_slice(&crate::registry::LAYOUT_VERSION.to_be_bytes());
    value[4..].copy_from_slice(&home.to_be_bytes());
    value
}

/// Checks the identity of the shard log at `path`, writing it on an empty log of an initial home,
/// and refuses the open of a log of another layout or home, and of an operation-born home's log
/// (`shards/<prefix>-<home>`) that has no identity row: its clone seeds the row, so such a log is
/// missing (`log_missing`), never a new one (a `data` error; a store error keeps its own kind).
/// Nothing is written on a refusal.
pub(crate) async fn check_identity(db: &Db, path: &str) -> Result<(), slatedb::Error> {
    let Some(home) = crate::sharddir::home_of_db_path(path) else {
        return Err(slatedb::Error::data(format!(
            "shard log {path} names no shard prefix, so it has no home"
        )));
    };
    let key = identity_key();
    let want = identity_value(home);
    let found = db.get(&key).await?;
    if found.as_deref() == Some(&want[..]) {
        return Ok(());
    }
    if found.is_none()
        && let Some((prefix, _)) = crate::sharddir::prefix_of_db_path(path).split_once('-')
    {
        return Err(slatedb::Error::data(format!(
            "log_missing: shard log {path} (prefix {prefix}, home {home}) has no identity row; an \
             operation-born home's log is created only by its clone (RUNBOOK)"
        )));
    }
    let empty = found.is_none() && db.scan(..).await?.next().await?.is_none();
    if !empty {
        return Err(slatedb::Error::data(format!(
            "shard log {path} is of another layout or home (identity {}, this binary's {}); this cell \
             must be recreated (RUNBOOK)",
            found.map_or_else(|| "absent".to_string(), |v| crate::crypto::hex(&v)),
            crate::crypto::hex(&want)
        )));
    }
    db.put_with_options(&key, &want, &Default::default(), &WriteOptions::default())
        .await?;
    Ok(())
}

/// The home a log's `'Y'` row records; `None` for a log without one, which only a log opened
/// without `check_identity` can be (a test's `keyspace::db_builder` rig).
pub(super) async fn recorded_home(db: &Db) -> Result<Option<u32>, slatedb::Error> {
    let Some(value) = db.get(&identity_key()).await? else {
        return Ok(None);
    };
    let home = value
        .get(4..8)
        .and_then(|b| b.try_into().ok())
        .map(u32::from_be_bytes);
    home.map(Some)
        .ok_or_else(|| slatedb::Error::data("shard log identity row is short".to_string()))
}

/// This shard's maintenance ledger, rebuilt before the engine starts serving (layout 6: the
/// ledger lives in memory only): the unsealed bytes the durable tails of the unsealed index's
/// members hold, which by its invariant are every stream with unsealed bytes. A tail that does not
/// decode, or is gone, is left out and logged (its stream fails alone when loaded); a store error
/// fails the open.
pub(crate) async fn load_or_rebuild_maintenance(db: &Db) -> anyhow::Result<ShardMaintenance> {
    let loading = std::time::Instant::now();
    let marked = db.get(&repair_key()).await?.is_some();
    if marked {
        let repair = repair_indexes(db).await?;
        tracing::warn!(
            ?repair,
            "open repaired the shard's indexes: the log carried the repair marker"
        );
    }
    let mut unsealed = unsealed_bytes(db).await?;
    let stale = unsealed.stale;
    if stale && !marked {
        let repair = repair_indexes(db).await?;
        tracing::warn!(
            ?repair,
            "open repaired the shard's indexes: an unsealed-index member's tail is gone or sealed"
        );
        unsealed = unsealed_bytes(db).await?;
    }
    let total = unsealed.total;
    // The open's index phase (GATE-DECISION-meas149-rerun-10000-2026-11-17, M), with the last
    // unsealed read's scan and tail reads (GATE-DECISION-open-cost-2026-11-17); the shard log's
    // line just before it (`compaction_guard`) names the path.
    tracing::info!(
        index_ms = loading.elapsed().as_millis(),
        scan_ms = unsealed.scan.as_millis(),
        tails_ms = unsealed.tails.as_millis(),
        unsealed_members = unsealed.members,
        unsealed_bytes = total,
        repaired = marked || stale,
        "shard open's indexes loaded"
    );
    let now = now_ms();
    Ok(ShardMaintenance {
        version: 1,
        unabsorbed_frame_bytes: total,
        backlog_started_ms: if total > 0 { now } else { 0 },
        last_progress_ms: if total > 0 { now } else { 0 },
    })
}

#[cfg(kani)]
mod proofs;
#[cfg(test)]
mod tests;

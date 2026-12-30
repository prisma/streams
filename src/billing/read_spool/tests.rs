#![cfg(test)]

use super::{ReadSpool, ResidentRows};
use crate::billing::{BillingIdentity, MeterSource, ReadBatch, ReadRow};
use proptest::{prelude::any, prop_assert_eq};
use std::{collections::BTreeMap, sync::Arc};

fn batch(seq: u64) -> ReadBatch {
    ReadBatch {
        source: MeterSource {
            cell: "cell".into(),
            instance: "instance".into(),
            boot: "boot".into(),
        },
        seq,
        from_ms: 0,
        to_ms: 1,
        rows: vec![ReadRow {
            identity: BillingIdentity {
                container_id: "project".into(),
            },
            read_payload_bytes: 17,
            read_records: 1,
            read_operations: 1,
            queue_operations: 0,
            append_requests: 0,
        }],
    }
}

#[tokio::test(crate = "crate::test_rt")]
async fn persisted_sizes_and_zero_budget_reads_follow_the_exact_backlog() {
    let config = crate::config::ServerConfig::load(
        crate::config::CliArgs::deterministic(),
        &crate::config::MapEnvironment::empty(),
    );
    let spool = ReadSpool::open(
        Arc::new(object_store::memory::InMemory::new()),
        "",
        "resident-ledger",
        &config,
    )
    .await
    .unwrap();
    let batches = [batch(7), batch(99)];
    let lengths = batches
        .iter()
        .map(|b| u64::try_from(serde_json::to_vec(b).unwrap().len()).unwrap())
        .collect::<Vec<_>>();
    let keys = spool.persist_all(&batches).await.unwrap();
    assert_eq!(spool.resident(), (2, lengths.iter().sum()));
    assert!(spool.pending(0).await.unwrap().is_empty());
    assert_eq!(spool.pending(1).await.unwrap().len(), 1);
    spool
        .remove(&[keys[0].clone(), keys[0].clone(), b"absent".to_vec()])
        .await
        .unwrap();
    assert_eq!(spool.resident(), (1, lengths[1]));
    assert_eq!(spool.pending(2).await.unwrap()[0].1.seq, 99);
    spool.remove(&keys).await.unwrap();
    assert_eq!(spool.resident(), (0, 0));
    let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut resident = spool.resident.lock().unwrap();
        resident.bytes = 1;
        panic!("interrupted resident size accounting");
    }));
    assert!(poisoned.is_err());
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| spool.resident())).is_err());
    spool.close_for_tests().await;
}

#[test]
fn replacement_and_repeated_removal_do_not_inflate_resident_bytes() {
    let mut resident = ResidentRows {
        sizes: BTreeMap::new(),
        bytes: 0,
    };
    let key = vec![1];
    resident.insert(key.clone(), 7);
    resident.insert(key.clone(), 19);
    assert_eq!((resident.sizes.len(), resident.bytes), (1, 19));
    resident.remove([&key, &key, &vec![99]]);
    assert_eq!((resident.sizes.len(), resident.bytes), (0, 0));
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(1024))]
    #[test]
    fn resident_totals_equal_the_retained_key_inventory(
        operations in proptest::collection::vec((0u8..16, proptest::option::of(any::<u32>())), 0..129),
    ) {
        let mut resident = ResidentRows { sizes: BTreeMap::new(), bytes: 0 };
        for (key, value) in operations {
            let key = vec![key];
            match value {
                Some(bytes) => resident.insert(key, u64::from(bytes)),
                None => resident.remove([&key]),
            }
            prop_assert_eq!(resident.bytes, resident.sizes.values().sum::<u64>());
        }
    }
}

/// Actual resident-ledger mutations share the Loom mutex. Three workers,
/// preemption bound 2 and 1,000 branches per execution; no run truncation.
#[test]
fn quality_loom_replacement_and_removal_publish_consistent_totals() {
    use loom::sync::{Arc, Mutex};
    let mut model = loom::model::Builder::new();
    model.max_threads = 4;
    model.max_branches = 1000;
    model.preemption_bound = Some(2);
    model.max_permutations = None;
    model.max_duration = None;
    crate::loom_check::check(&model, || {
        let state = Arc::new(Mutex::new(ResidentRows {
            sizes: BTreeMap::from([(vec![1], 5)]),
            bytes: 5,
        }));
        let insert = state.clone();
        let insert = loom::thread::spawn(move || insert.lock().unwrap().insert(vec![1], 19));
        let remove = state.clone();
        let remove =
            loom::thread::spawn(move || remove.lock().unwrap().remove([&vec![1], &vec![1]]));
        let observe = state.clone();
        let observe = loom::thread::spawn(move || {
            let state = observe.lock().unwrap();
            assert_eq!(state.bytes, state.sizes.values().sum::<u64>());
        });
        insert.join().unwrap();
        remove.join().unwrap();
        observe.join().unwrap();
        let state = state.lock().unwrap();
        assert!(matches!((state.sizes.len(), state.bytes), (0, 0) | (1, 19)));
    });
}

#[tokio::test(crate = "crate::test_rt")]
async fn cancelled_open_guard_closes_and_releases_its_database() {
    let config = crate::config::ServerConfig::load(
        crate::config::CliArgs::deterministic(),
        &crate::config::MapEnvironment::empty(),
    );
    let spool = ReadSpool::open(
        Arc::new(object_store::memory::InMemory::new()),
        "",
        "cancel-open-guard",
        &config,
    )
    .await
    .unwrap();
    let db = spool.db.clone();
    let weak = Arc::downgrade(&db);
    let mut status = db.subscribe();
    drop(spool);
    let mut opening = Box::pin(async move {
        let _guard = super::SpoolOpenGuard(Some(db));
        std::future::pending::<()>().await;
    });
    assert!(futures_util::poll!(opening.as_mut()).is_pending());
    drop(opening);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let reason = status
            .wait_for(|state| state.close_reason.is_some())
            .await
            .unwrap()
            .close_reason;
        assert!(matches!(reason, Some(slatedb::CloseReason::Clean)));
        // A close marker precedes joining the DB workers. The last outer Arc
        // belongs to the guard's close future until that operation completes.
        while weak.upgrade().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(crate = "crate::test_rt")]
async fn restart_preserves_spool_sequence_and_observable_durable_backlog() {
    let config = crate::config::ServerConfig::load(
        crate::config::CliArgs::deterministic(),
        &crate::config::MapEnvironment::empty(),
    );
    let store = Arc::new(object_store::memory::InMemory::new());
    let spool = ReadSpool::open(store.clone(), "", "sequence-observation", &config)
        .await
        .unwrap();
    assert_eq!(spool.quarantined_count(), 0);
    assert_eq!(spool.depth().await, 0);
    let before = spool.l0_stats();
    let first = spool.persist_all(&[batch(31), batch(32)]).await.unwrap();
    assert_eq!(spool.depth().await, 2);
    // The flush returns once the L0 table exists; when SlateDB publishes the
    // manifest that records it is its own business (CI run 35792791523 saw
    // the table with the manifest version unchanged), so the durable backlog
    // is observed as the table, not the version.
    let posture = spool.l0_stats();
    assert!(
        posture.0 > before.0,
        "flushed spool rows must expose an L0 table: before={before:?}, after={posture:?}"
    );
    assert_eq!(spool.quarantined_count(), 0);
    spool.close_for_tests().await;
    drop(spool);
    let spool = ReadSpool::open(store, "", "sequence-observation", &config)
        .await
        .unwrap();
    assert_eq!(spool.depth().await, 2);
    let next = spool.persist(&batch(33)).await.unwrap();
    assert!(
        next > first[1],
        "restart must not reuse an acknowledged spool key"
    );
    assert_eq!(spool.depth().await, 3);
    let recovered: Vec<_> = spool
        .pending(10)
        .await
        .unwrap()
        .into_iter()
        .map(|(_, row)| row.seq)
        .collect();
    assert_eq!(recovered, [31, 32, 33]);
    spool.remove(&[first[0].clone()]).await.unwrap();
    assert_eq!(spool.depth().await, 2);
    assert_eq!(spool.quarantined_count(), 0);
    spool.close_for_tests().await;
}

#[tokio::test(crate = "crate::test_rt")]
async fn injected_fault_counts_successful_rounds_and_can_be_disabled() {
    use std::sync::atomic::Ordering;
    let config = crate::config::ServerConfig::load(
        crate::config::CliArgs::deterministic(),
        &crate::config::MapEnvironment::empty(),
    );
    let spool = ReadSpool::open(
        Arc::new(object_store::memory::InMemory::new()),
        "",
        "countdown",
        &config,
    )
    .await
    .unwrap();
    spool.fail_after.store(2, Ordering::SeqCst);
    spool.persist(&batch(1)).await.unwrap();
    spool.persist(&batch(2)).await.unwrap();
    assert_eq!(spool.depth().await, 2);
    assert!(
        spool
            .persist(&batch(3))
            .await
            .unwrap_err()
            .to_string()
            .contains("injected spool fault")
    );
    assert_eq!(
        spool.depth().await,
        2,
        "failed round cannot enter the resident ledger"
    );
    spool.fail_after.store(-1, Ordering::SeqCst);
    spool.persist(&batch(4)).await.unwrap();
    assert_eq!(spool.depth().await, 3);
    let recovered: Vec<_> = spool
        .pending(10)
        .await
        .unwrap()
        .into_iter()
        .map(|(_, row)| row.seq)
        .collect();
    assert_eq!(recovered, [1, 2, 4]);
    spool.close_for_tests().await;
}

/// A spool over a GET-counting store whose telemetry cache the test can
/// release, after `rounds` drain rounds that each persist one batch and
/// acknowledge the previous round's (every persist flushes an L0, so each
/// round leaves a table of puts and tombstones). The last round's batch
/// stays resident unless `drain_last`.
async fn drained_spool(
    rounds: u64,
    drain_last: bool,
) -> (
    ReadSpool,
    Arc<crate::rollup::scan_cache_tests::TableGets>,
    Arc<crate::runtime::block_cache::BlockCache>,
) {
    let store = Arc::new(crate::rollup::scan_cache_tests::TableGets::default());
    let cache = Arc::new(crate::runtime::block_cache::BlockCache::with_capacity(
        16 << 20,
    ));
    let spool = ReadSpool::open_with_cache(
        store.clone(),
        "",
        "drain-rounds",
        &crate::rollup::scan_cache_tests::config(),
        cache.clone(),
    )
    .await
    .unwrap();
    let mut previous: Vec<Vec<u8>> = Vec::new();
    for seq in 0..rounds {
        let keys = spool.persist_all(&[batch(seq)]).await.unwrap();
        spool.remove(&previous).await.unwrap();
        previous = keys;
    }
    if drain_last {
        spool.remove(&previous).await.unwrap();
        spool.db.flush().await.unwrap();
    }
    (spool, store, cache)
}

/// With no resident batch a drain round reads nothing: the ledger holds
/// every unacknowledged key, so there is nothing to scan for, whatever the
/// tables hold of acknowledged rows and their tombstones.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_drain_round_with_nothing_resident_reads_no_table() {
    let (spool, store, cache) = drained_spool(30, true).await;
    assert_eq!(spool.resident(), (0, 0));
    cache.release();
    let before = store.count();
    assert!(spool.pending(16).await.unwrap().is_empty());
    assert_eq!(store.count() - before, 0);
    spool.close_for_tests().await;
}

/// A drain round reads from the oldest resident batch on, never the
/// tombstones of the acknowledged ones below it, and keeps what it read:
/// after the cache dropped every block, the first round reads the resident
/// batch's table and the next round reads nothing from the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_drain_round_reads_the_resident_batches_once() {
    let (spool, store, cache) = drained_spool(30, false).await;
    assert_eq!(spool.resident().0, 1);
    cache.release();
    let before = store.count();
    let pending = spool.pending(16).await.unwrap();
    let first = store.count() - before;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].1.seq, 29);
    let before = store.count();
    assert_eq!(spool.pending(16).await.unwrap().len(), 1);
    let second = store.count() - before;
    assert_eq!(second, 0, "the second round reads from the cache");
    assert!(
        first <= 2 * 2,
        "the first round read {first} tables' blocks"
    );
    spool.close_for_tests().await;
}

/// A poisoned resident ledger still drains every durable batch: the round
/// scans from the prefix's start instead of trusting the ledger's oldest key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_poisoned_ledger_drains_every_durable_batch() {
    let (spool, _store, _cache) = drained_spool(3, false).await;
    spool.persist_all(&[batch(3)]).await.unwrap();
    let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _resident = spool.resident.lock().unwrap();
        panic!("interrupted resident size accounting");
    }));
    assert!(poisoned.is_err());
    let seqs: Vec<u64> = spool
        .pending(16)
        .await
        .unwrap()
        .into_iter()
        .map(|(_, b)| b.seq)
        .collect();
    assert_eq!(seqs, vec![2, 3]);
}

/// S-gap step 0: a spool's reads are attributed by call site. A restart
/// counts one `spool_open` call (its quarantine and readability scans) and
/// one `drain_scan` call (its readability check), alone: no other call site
/// runs, so nothing goes to `overlap`. The open's sites never claim more
/// GETs than the database made over the open; how many of them land
/// inside a site is SlateDB's timing (its own tasks may fetch a block the
/// scan then finds in flight or cached), so a site is a lower bound, never
/// asserted above zero here (spill::attribution_tests pins the exact
/// arithmetic). Two call sites running at once go to `overlap`, neither to
/// its own site.
#[tokio::test(crate = "crate::test_rt")]
async fn a_spools_reads_are_attributed_by_call_site() {
    let config = crate::config::ServerConfig::load(
        crate::config::CliArgs::deterministic(),
        &crate::config::MapEnvironment::empty(),
    );
    let store = Arc::new(object_store::memory::InMemory::new());
    let spool = ReadSpool::open(store.clone(), "", "call-site", &config)
        .await
        .unwrap();
    let batches: Vec<ReadBatch> = (0..2_000).map(batch).collect();
    spool.persist_all(&batches).await.unwrap();
    spool.close_for_tests().await;
    drop(spool);
    let m = crate::spill::metrics::for_log("telemetry/read-spool/call-site");
    let (open_calls, open_gets) = m.call_site_counts("spool_open");
    let (drain_calls, drain_gets) = m.call_site_counts("drain_scan");
    let overlaps = m.call_site_counts("overlap");
    let reader = m.reader_gets();
    let spool = ReadSpool::open(store, "", "call-site", &config)
        .await
        .unwrap();
    let read = m.reader_gets() - reader;
    let (calls, gets) = m.call_site_counts("spool_open");
    assert_eq!(calls, open_calls + 1, "one open");
    let site = gets - open_gets;
    let (calls, gets) = m.call_site_counts("drain_scan");
    assert_eq!(calls, drain_calls + 1, "the open's readability scan");
    assert_eq!(m.call_site_counts("overlap"), overlaps, "both ran alone");
    let drain = gets - drain_gets;
    assert!(
        site + drain <= read,
        "the open's sites claim {site} + {drain} of the {read} GETs it made"
    );
    assert_eq!(spool.pending(16).await.unwrap().len(), 16);
    {
        let _a = m.call_site("site-a");
        let _b = m.call_site("site-b");
    }
    assert_eq!(m.call_site_counts("overlap").0, overlaps.0 + 2);
    assert_eq!(m.call_site_counts("site-a"), (0, 0));
    assert_eq!(m.call_site_counts("site-b"), (0, 0));
}

/// **Opening a spool whose `meta/next-seq` regressed below an existing `rb/<seq>` key floors
/// `next` past every resident key so subsequent persists never overwrite pending rows** (`ASTRA-4`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn reopen_floors_next_seq_above_existing_rb_keys_after_regressed_meta() {
    let config = crate::config::ServerConfig::load(
        crate::config::CliArgs::deterministic(),
        &crate::config::MapEnvironment::empty(),
    );
    let store = Arc::new(object_store::memory::InMemory::new());
    let spool = ReadSpool::open(store.clone(), "", "regress", &config)
        .await
        .unwrap();
    spool
        .persist_all(&[batch(10), batch(20), batch(25)])
        .await
        .unwrap();
    // Simulate a regressed meta/next-seq written by an out-of-order concurrent writer.
    let mut wb = slatedb::WriteBatch::new();
    wb.put(&b"meta/next-seq"[..], &1u64.to_le_bytes()[..]);
    spool.db.write(wb).await.unwrap();
    spool.db.flush().await.unwrap();
    spool.close_for_tests().await;
    drop(spool);

    let reopened = ReadSpool::open(store, "", "regress", &config)
        .await
        .unwrap();
    reopened.persist_all(&[batch(30)]).await.unwrap();
    let seqs: Vec<u64> = reopened
        .pending(16)
        .await
        .unwrap()
        .into_iter()
        .map(|(_, b)| b.seq)
        .collect();
    assert_eq!(
        seqs,
        vec![10, 20, 25, 30],
        "new persist must not overwrite rb/2 after regressed meta/next-seq"
    );
    reopened.close_for_tests().await;
}

/// **Concurrent `persist_all` calls serialize sequence allocation through flush so `meta/next-seq`
/// never regresses and every batch survives reopen** (`ASTRA-4`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn concurrent_persist_all_never_regresses_meta_next_seq() {
    let config = crate::config::ServerConfig::load(
        crate::config::CliArgs::deterministic(),
        &crate::config::MapEnvironment::empty(),
    );
    let store = Arc::new(object_store::memory::InMemory::new());
    let spool = Arc::new(
        ReadSpool::open(store.clone(), "", "concurrent", &config)
            .await
            .unwrap(),
    );
    let batches_a = [batch(1), batch(2)];
    let batches_b = [batch(3), batch(4), batch(5)];
    let (ka, kb) =
        futures_util::future::join(spool.persist_all(&batches_a), spool.persist_all(&batches_b))
            .await;
    assert_eq!(ka.unwrap().len(), 2);
    assert_eq!(kb.unwrap().len(), 3);
    let stored_next =
        crate::shard::decode_cursor(&spool.db.get(&b"meta/next-seq"[..]).await.unwrap().unwrap())
            .unwrap();
    assert_eq!(
        stored_next, 5,
        "meta/next-seq matches total persisted batches"
    );
    spool.close_for_tests().await;
    drop(spool);

    let reopened = ReadSpool::open(store, "", "concurrent", &config)
        .await
        .unwrap();
    let mut seqs: Vec<u64> = reopened
        .pending(16)
        .await
        .unwrap()
        .into_iter()
        .map(|(_, b)| b.seq)
        .collect();
    seqs.sort_unstable();
    assert_eq!(seqs, vec![1, 2, 3, 4, 5]);
    reopened.close_for_tests().await;
}

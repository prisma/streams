//! Billing owner fixtures: spool settings, storage-clock month splits and
//! the drain round's crash interleavings.
#![cfg(test)]
use super::*;

/// The no-environment knob posture for DB-open plumbing (spool
/// settings come from the owned config since WP-01 PR 3.1).
fn test_cfg() -> crate::config::ServerConfig {
    crate::config::ServerConfig::load(
        crate::config::CliArgs::deterministic(),
        &crate::config::MapEnvironment::empty(),
    )
}

#[test]
fn month_math_round_trips() {
    // Epoch is 1970-01.
    assert_eq!(utc_year_month(0), (1970, 1));
    assert_eq!(month_start_ms(1970, 1), 0);
    // A known instant: 2026-08-06 ≈ 1786-billion ms.
    let (y, m) = utc_year_month(1_786_000_000_000);
    assert_eq!((y, m), (2026, 8));
    // Boundary consistency: the first ms of every month maps back,
    // and the ms before it maps to the previous month.
    let mut cur = (2025, 12u32);
    for _ in 0..15 {
        let start = month_start_ms(cur.0, cur.1);
        assert_eq!(utc_year_month(start), cur, "start of {cur:?}");
        let (py, pm) = utc_year_month(start - 1);
        assert_eq!(next_month(py, pm), cur, "instant before {cur:?}");
        cur = next_month(cur.0, cur.1);
    }
    // The century corrections: 2000-02-29 (a leap day of a year divisible
    // by 400) is February, and March 1900 and 2100 (century years that are
    // not leap years) start in March.
    assert_eq!(utc_year_month(month_start_ms(2000, 3) - 1), (2000, 2));
    assert_eq!(utc_year_month(month_start_ms(1900, 3)), (1900, 3));
    assert_eq!(utc_year_month(month_start_ms(2100, 3)), (2100, 3));
    assert_eq!(parse_month("2026-08"), Some((2026, 8)));
    assert_eq!(parse_month("2026-13"), None);
    assert_eq!(parse_month("junk"), None);
    for signed in ["2026-+9", "+026-09", "-026-09"] {
        assert_eq!(parse_month(signed), None, "{signed}");
    }
}

/// Billing time is the real clock unless a test injects one: with no
/// injection it reads between two real-clock reads around it, and an
/// injected instant is what it reads. The billing clock's exclusive side
/// keeps every other month-sensitive test out while the injection lasts.
#[tokio::test(crate = "crate::test_rt")]
async fn billing_now_ms_reads_real_time_unless_a_test_injects_one() {
    let _exclusive = billing_clock_lock().write().await;
    let before = crate::shard::now_ms();
    let read = billing_now_ms();
    let after = crate::shard::now_ms();
    assert!(
        (before..=after).contains(&read),
        "with no injected clock billing_now_ms read {read}, outside the real clock's [{before}, {after}]"
    );
    let injected = month_start_ms(2026, 7) + 5;
    BILLING_CLOCK_OVERRIDE.store(injected, std::sync::atomic::Ordering::Relaxed);
    let seen = billing_now_ms();
    BILLING_CLOCK_OVERRIDE.store(0, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(seen, injected, "billing_now_ms reads the injected clock");
}

#[expect(
    clippy::cast_sign_loss,
    reason = "storage_clock_splits_at_month_boundaries; the fixture advances the clock by positive epoch milliseconds, so the integral it checks is non-negative by construction; a checked conversion would only restate the arithmetic the assertion pins"
)]
#[test]
fn storage_clock_splits_at_month_boundaries() {
    let mut m = SegmentBillingMetaV1 {
        owned_frame_bytes_current: 1000,
        ..Default::default()
    };
    // Clock starts mid-July 2026.
    let jul = month_start_ms(2026, 7) + 86_400_000;
    m.advance_storage_clock(jul, |_| panic!("no close on start"));
    assert_eq!((m.month_year, m.month_month), (2026, 7));
    // Advance into August: July closes with exactly the byte-time
    // up to the boundary.
    let aug_start = month_start_ms(2026, 8);
    let into_aug = aug_start + 3_600_000;
    let mut closed = Vec::new();
    m.advance_storage_clock(into_aug, |c| closed.push(c.clone()));
    assert_eq!(closed.len(), 1);
    let jul_final = &closed[0];
    assert_eq!((jul_final.month_year, jul_final.month_month), (2026, 7));
    let expect_jul = (aug_start - jul) as u128 * 1000;
    assert_eq!(jul_final.month_byte_ms(), expect_jul);
    // The live row is now August with exactly one hour integrated.
    assert_eq!((m.month_year, m.month_month), (2026, 8));
    assert_eq!(m.month_byte_ms(), 3_600_000u128 * 1000);
    // Idle multi-month jump closes every intervening month.
    let mut closes = Vec::new();
    m.advance_storage_clock(month_start_ms(2026, 11) + 5, |c| {
        closes.push(month_str(c.month_year, c.month_month))
    });
    assert_eq!(closes, vec!["2026-08", "2026-09", "2026-10"]);
}

#[test]
fn reserved_namespace_is_the_underscore_prefix() {
    assert!(is_reserved_stream(USAGE_STREAM));
    assert!(is_reserved_stream(OPS_METRICS_STREAM));
    assert!(is_reserved_stream(OPS_EVENTS_STREAM));
    assert!(is_reserved_stream(AUDIT_EVENTS_STREAM));
    assert!(is_reserved_stream("_future_system_thing"));
    assert!(!is_reserved_stream("orders"));
    assert!(!is_reserved_stream("customers/_acme")); // only the leading segment
}

#[test]
fn snapshot_event_ids_are_deterministic() {
    let id = BillingIdentity {
        container_id: "p".into(),
        stream_id: "11".repeat(8),
        stream_name: "orders".into(),
    };
    let s = SegmentSnapshot {
        identity: id,
        segment_id: 3,
        usage_version: 42,
        month: "2026-08".into(),
        month_final: false,
        ingest_payload_bytes_month: 0,
        ingest_records_month: 0,
        owned_frame_bytes_current: 0,
        storage_byte_ms_month: "0".into(),
        storage_accounted_through_ms: 0,
        retained_by_forks: false,
    };
    assert_eq!(s.deterministic_event_id(), s.deterministic_event_id());
    let mut f = s.clone();
    f.month_final = true;
    assert_ne!(s.deterministic_event_id(), f.deterministic_event_id());
}

fn test_batch(seq: u64) -> ReadBatch {
    ReadBatch {
        source: MeterSource {
            cell: "c".into(),
            instance: "i".into(),
            boot: "b".into(),
        },
        seq,
        from_ms: 0,
        to_ms: 1000,
        rows: vec![ReadRow {
            identity: BillingIdentity {
                container_id: "p".into(),
                stream_id: "22".repeat(8),
                stream_name: "orders".into(),
            },
            read_payload_bytes: seq + 1,
            read_records: 1,
            read_operations: 1,
            queue_operations: 0,
            append_requests: 0,
        }],
    }
}

/// Round-22 item 2a + OOM review item 5: a drain round persists as
/// ONE all-or-nothing WriteBatch (one flush). On a store fault the
/// WHOLE drained set requeues in order — nothing is dropped and
/// nothing is half-durable; on success the whole round lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn spool_fault_requeues_the_whole_round() {
    let store: std::sync::Arc<dyn object_store::ObjectStore> =
        std::sync::Arc::new(object_store::memory::InMemory::new());
    let spool = ReadSpool::open(store, "", "t-remainder", &test_cfg())
        .await
        .unwrap();
    let acc = ReadUsageAccumulator::new(MeterSource {
        cell: "c".into(),
        instance: "i".into(),
        boot: "b".into(),
    });
    acc.requeue(vec![test_batch(0), test_batch(1), test_batch(2)]);
    // Fault the round's single batched write.
    spool
        .fail_after
        .store(0, std::sync::atomic::Ordering::SeqCst);
    let err = spool_sealed(&acc, &spool, 10).await.unwrap_err();
    assert!(err.contains("read spool persist"), "{err}");
    assert!(
        spool.pending(10).await.unwrap().is_empty(),
        "all-or-nothing: a failed round leaves NOTHING half-durable"
    );
    let back = acc.drain_sealed(10);
    assert_eq!(
        back.iter().map(|b| b.seq).collect::<Vec<_>>(),
        vec![0, 1, 2],
        "the whole round requeued in original order"
    );
    // Heal the store: the next round lands all three batches in one
    // WriteBatch, and the accumulator is empty.
    acc.requeue(back);
    spool
        .fail_after
        .store(-1, std::sync::atomic::Ordering::SeqCst);
    spool_sealed(&acc, &spool, 10).await.unwrap();
    let spooled = spool.pending(10).await.unwrap();
    assert_eq!(
        spooled.iter().map(|(_, b)| b.seq).collect::<Vec<_>>(),
        vec![0, 1, 2]
    );
    assert!(acc.drain_sealed(10).is_empty());
}

/// Round-22 item 2c: a corrupt spool row is quarantined (moved,
/// preserved, counted — the count survives reopen), never
/// silently skipped, and never blocks the healthy rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn spool_quarantines_corrupt_rows() {
    let store: std::sync::Arc<dyn object_store::ObjectStore> =
        std::sync::Arc::new(object_store::memory::InMemory::new());
    let spool = ReadSpool::open(store.clone(), "", "t-quarantine", &test_cfg())
        .await
        .unwrap();
    spool.persist(&test_batch(7)).await.unwrap();
    spool
        .put_raw(b"rb/\x00garbage", b"{not json")
        .await
        .unwrap();
    let ok = spool.pending(10).await.unwrap();
    assert_eq!(ok.len(), 1, "healthy row still drains");
    assert_eq!(ok[0].1.seq, 7);
    assert_eq!(spool.quarantined_count(), 1);
    assert_eq!(spool.quarantine_rows().await.len(), 1, "row preserved");
    // Idempotent: the moved row is not re-quarantined.
    spool.pending(10).await.unwrap();
    assert_eq!(spool.quarantined_count(), 1);
    // The alert condition survives a restart.
    drop(spool);
    let reopened = ReadSpool::open(store, "", "t-quarantine", &test_cfg())
        .await
        .unwrap();
    assert_eq!(reopened.quarantined_count(), 1);
    assert_eq!(reopened.pending(10).await.unwrap().len(), 1);
}

/// A system page is its position: `system_read` commits the page's
/// `stream-next-offset` as the rollup checkpoint, so a success carrying
/// none is refused, never checkpointed as "".
#[test]
fn a_system_page_without_a_position_is_refused_never_checkpointed_as_empty() {
    use axum::http::{HeaderMap, HeaderValue};
    let refused = Err("system read _usage: page without stream-next-offset".to_string());
    let mut headers = HeaderMap::new();
    assert_eq!(page_position("_usage", &headers), refused);
    headers.insert("stream-next-offset", HeaderValue::from_static(""));
    assert_eq!(page_position("_usage", &headers), refused);
    headers.insert(
        "stream-next-offset",
        HeaderValue::from_bytes(b"\xff").unwrap(),
    );
    assert_eq!(page_position("_usage", &headers), refused);
    headers.insert(
        "stream-next-offset",
        HeaderValue::from_static("00000000000000000000000004"),
    );
    assert_eq!(
        page_position("_usage", &headers).as_deref(),
        Ok("00000000000000000000000004")
    );
}

/// A shard owes the sweep a visit for billing rows, for any maintenance
/// backlog, or for pending queue roster timers, each on its own.
#[test]
fn either_debt_class_alone_is_debt() {
    let debt = |billing, maintenance, queues| {
        super::Debt {
            billing,
            maintenance,
            queues,
        }
        .any()
    };
    assert!(!debt(false, 0, false), "no debt");
    assert!(debt(true, 0, false), "billing rows alone");
    assert!(debt(false, 1, false), "one maintenance byte alone");
    assert!(debt(false, 0, true), "pending queue roster alone");
    assert!(debt(true, 7, true));
}

/// A telemetry point lookup probes one older source at a time: a lookahead
/// probe the lookup drops still fetches its blocks through a detached cache
/// loader, a GET with no counted miss (1.39 GETs per miss on PACK-S-MUX-0200
/// at SlateDB's default of four).
#[test]
fn telemetry_point_lookups_probe_one_older_source_at_a_time() {
    let cfg = test_cfg();
    let settings = telemetry_settings(&cfg.billing, &cfg.engine.compactor_options());
    assert_eq!(settings.point_lookup_parallelism, 1);
}

#[test]
fn telemetry_settings_pins_storage_and_compactor_bounds() {
    let cfg = test_cfg();
    let compactor = cfg.engine.compactor_options();
    let settings = telemetry_settings(&cfg.billing, &compactor);
    assert!(!settings.wal_enabled);
    assert_eq!(
        settings.flush_interval,
        Some(std::time::Duration::from_millis(200))
    );
    assert_eq!(
        settings.manifest_poll_interval,
        std::time::Duration::from_secs(300)
    );
    assert_eq!(
        settings.compression_codec,
        Some(slatedb::config::CompressionCodec::Zstd)
    );
    assert_eq!(settings.max_unflushed_bytes, 8 * 1024 * 1024);
    assert_eq!(settings.l0_sst_size_bytes, 2 * 1024 * 1024);
    assert_eq!(settings.l0_max_ssts, 32);
    assert_eq!(settings.l0_max_ssts_per_key, 32);
    assert_eq!(settings.point_lookup_parallelism, 1);
    let gc = settings
        .garbage_collector_options
        .expect("telemetry GC options");
    let ten_min = Some(std::time::Duration::from_secs(600));
    for dir in [
        gc.wal_options,
        gc.manifest_options,
        gc.compacted_options,
        gc.compactions_options,
    ] {
        assert_eq!(dir.and_then(|d| d.interval), ten_min);
    }
    let co = settings.compactor_options.expect("telemetry compactor");
    assert_eq!(co.poll_interval, std::time::Duration::from_secs(60));
    assert_eq!(
        co.max_concurrent_compactions,
        compactor.max_concurrent_compactions
    );
}

#[test]
fn sweep_budget_and_quantum_respect_config_and_floor_at_one() {
    let mut cfg = test_cfg().billing;
    cfg.sweep_maint_resident = 0;
    cfg.sweep_resident_quantum = 0;
    assert_eq!(sweep_resident_budget(&cfg), 1);
    assert_eq!(residence_quantum(&cfg), 1);
    cfg.sweep_maint_resident = 3;
    cfg.sweep_resident_quantum = 4;
    assert_eq!(sweep_resident_budget(&cfg), 3);
    assert_eq!(residence_quantum(&cfg), 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn install_custody_advances_the_adoption_sequence_and_binds_once() {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    // Keep the process-wide sequence above 1 so `fetch_add(1) + 1` differs
    // from `fetch_add(1) * 1`, `fetch_add(1) - 1`, `Some(0)` and `Some(1)`.
    ADOPTION_SEQ.fetch_add(2, Ordering::SeqCst);
    let mut observed_exact = false;
    for attempt in 0..8 {
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let prefix = format!("custody-seq-{attempt}");
        let db = Arc::new(
            crate::keyspace::db_builder(prefix.as_str(), store.clone())
                .build()
                .await
                .unwrap(),
        );
        let maintenance = crate::shard::load_or_rebuild_maintenance(&db)
            .await
            .unwrap();
        let engine = crate::shard::ShardEngine::start(
            prefix,
            db,
            store,
            crate::shard::ShardConfig::default(),
            None,
            maintenance,
        );
        let before = ADOPTION_SEQ.load(Ordering::SeqCst);
        let seq = install_custody(&engine).expect("fresh engine accepts custody");
        let after = ADOPTION_SEQ.load(Ordering::SeqCst);
        assert!(
            engine.sweep_custody.holds(seq),
            "engine holds installed seq"
        );
        stamp_external(&engine);
        assert!(
            install_custody(&engine).is_none(),
            "install on externally stamped engine is declined"
        );
        engine.begin_close();
        if after == before + 1 {
            assert_eq!(seq, after, "install_custody uses the post-increment value");
            observed_exact = true;
            break;
        }
    }
    assert!(
        observed_exact,
        "observed at least one uncontended sequence step"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn publish_artifacts_rejects_mismatched_existing_bytes_and_accepts_identical_ones() {
    use object_store::{ObjectStoreExt, PutPayload};
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    let cfg = test_cfg();
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let rollup =
        crate::rollup::UsageRollup::open(Arc::new(object_store::memory::InMemory::new()), "", &cfg)
            .await
            .unwrap();
    let (year, month) = (2025, 6);
    let ts = month_start_ms(year, month) + 10;
    let env = UsageEnvelope {
        v: 1,
        event_id: "art-verify-1".into(),
        event_time_ms: ts,
        emitted_ms: ts,
        cell: "c".into(),
        payload: UsagePayload::ReadBatch(ReadBatch {
            source: MeterSource {
                cell: "c".into(),
                instance: "i".into(),
                boot: "b".into(),
            },
            seq: 1,
            from_ms: ts,
            to_ms: ts + 10,
            rows: vec![ReadRow {
                identity: BillingIdentity {
                    container_id: "proj-art".into(),
                    stream_id: "aa".repeat(8),
                    stream_name: "orders".into(),
                },
                read_payload_bytes: 128,
                read_records: 2,
                read_operations: 1,
                queue_operations: 0,
                append_requests: 0,
            }],
        }),
    };
    rollup.apply_page(&[env], "p1").await.unwrap();
    assert_eq!(rollup.close_month(year, month, 0).await.unwrap(), 1);
    let pending = rollup.pending_artifacts(16).await.unwrap();
    assert_eq!(pending.len(), 1);
    let (_, m, proj, sid, art) = &pending[0];
    let expected = serde_json::to_vec(art).unwrap();
    let path =
        object_store::path::Path::from(format!("telemetry/usage-monthly/{proj}/{sid}/{m}.json"));

    // Existing object with different bytes: must refuse and alert.
    store
        .put(&path, PutPayload::from_static(b"{\"tampered\":true}"))
        .await
        .unwrap();
    let mismatches_before = ARTIFACT_MISMATCHES.load(Ordering::Relaxed);
    assert_eq!(publish_artifacts(&rollup, &store, "").await.unwrap(), 0);
    assert!(
        ARTIFACT_MISMATCHES.load(Ordering::Relaxed) > mismatches_before,
        "content mismatch increments ARTIFACT_MISMATCHES"
    );
    assert_eq!(
        rollup.pending_artifacts(16).await.unwrap().len(),
        1,
        "mismatched artifact stays pending"
    );

    // Existing object with identical bytes: idempotent success clears outbox.
    store.put(&path, PutPayload::from(expected)).await.unwrap();
    assert_eq!(publish_artifacts(&rollup, &store, "").await.unwrap(), 1);
    assert!(rollup.pending_artifacts(16).await.unwrap().is_empty());
    rollup.db.close().await.unwrap();
}

/// Cold-restart debt discovery retains an owned shard whose queue roster
/// holds pending timers (scheduled deliveries, lease expiries, or cleanup)
/// even with zero billing rows and zero unabsorbed frames.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn probe_debt_discovers_pending_queue_roster_work() {
    use std::sync::Arc;
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let prefix = "probe-queue-debt".to_string();
    let db = Arc::new(
        crate::keyspace::db_builder(prefix.as_str(), store.clone())
            .build()
            .await
            .unwrap(),
    );
    let maintenance = crate::shard::load_or_rebuild_maintenance(&db)
        .await
        .unwrap();
    let engine = crate::shard::ShardEngine::start(
        prefix,
        db.clone(),
        store,
        crate::shard::ShardConfig::default(),
        None,
        maintenance,
    );
    assert!(
        !super::probe_debt(&engine).await.any(),
        "empty shard owes no debt"
    );
    let key = crate::native_queue::keys::roster(crate::shard::now_ms() + 60_000, &[9u8; 16]);
    db.put(&key, b"").await.unwrap();
    assert!(
        super::probe_debt(&engine).await.any(),
        "queue roster row counts as debt so cold restart keeps shard resident for timers"
    );
    db.delete(&key).await.unwrap();
    assert!(
        !super::probe_debt(&engine).await.any(),
        "cleared queue roster owes no debt"
    );
    engine.begin_close();
}

/// **Repeated roster probes of an idle shard read its roster block from the store once.** The
/// sweep probes every shard it owns each round, so an uncached probe is a GET a round a shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_repeated_roster_probe_reads_its_block_from_the_cache() {
    use crate::dst::{FaultPlan, FaultStore, ObjClass, StoreOp};
    let memory = std::sync::Arc::new(object_store::memory::InMemory::new());
    let store = FaultStore::uniform(memory, 0xB111, FaultPlan::CLEAN);
    let open = || crate::keyspace::db_builder("probe-roster-cache", store.clone()).build();
    let db = open().await.unwrap();
    let key = crate::native_queue::keys::roster(crate::shard::now_ms() + 60_000, &[9u8; 16]);
    db.put(&key, b"").await.unwrap();
    db.flush_with_options(slatedb::config::FlushOptions {
        flush_type: slatedb::config::FlushType::MemTable,
    })
    .await
    .unwrap();
    db.close().await.unwrap();
    // Opened again: its block cache starts empty.
    let db = open().await.unwrap();
    let mut gets = Vec::new();
    for _ in 0..2 {
        let before = store.count(StoreOp::Get, ObjClass::Sst);
        assert!(super::has_queue_roster_work(&db).await.unwrap());
        gets.push(store.count(StoreOp::Get, ObjClass::Sst) - before);
    }
    assert!(gets[0] > 0, "the first probe reads the store: {gets:?}");
    assert_eq!(gets[1], 0, "SST GETs of the second probe");
    db.close().await.unwrap();
}

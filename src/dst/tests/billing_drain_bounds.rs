//! The usage drain's bounds: how many of a shard's dirty rows one drain
//! round takes, and how long a graceful stop gives the round it owes (the
//! owner's decision of 2026-10-08, T9); and a read batch's size, which one
//! `_usage` record bounds.

use super::fixture_failpoints::sweep_lock;
use super::fixture_http::{
    HttpRigOptions, cold_sealer, http_rig_build, http_rig_owner_whole, install_read_spool,
    install_rollup, two_bit,
};
use super::fixture_requests::hreq;
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;
use crate::dst::{FaultPlan, FaultStore, ObjClass, StoreOp};
use std::sync::{Arc, atomic::Ordering};
use std::time::Duration;

/// T9(a), edge change #121: one drain round takes up to 256 of each
/// shard's dirty rows (64 before), so a shard that dirties N segments
/// within one cadence has every snapshot in `_usage` after ceil(N / 256)
/// rounds, not ceil(N / 64). 400 streams with one append each over the
/// rig's shards, one of which holds more than 256 of them: the first
/// round emits exactly min(rows, 256) snapshots of each shard and, once
/// its acknowledgements apply, the second round the rest.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn one_drain_round_takes_up_to_256_dirty_rows_of_each_shard() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    // The sealer is not the subject (and the rig's fast one keeps a
    // shard of this many segments from closing at the rig's stop).
    let options = HttpRigOptions {
        seal: Some(cold_sealer),
        ..HttpRigOptions::default()
    };
    let rig = http_rig_build(mem(), RigRuntime::first(), options).await;
    let json = [("content-type", "application/json")];
    for n in 0..400 {
        let path = format!("/v1/stream/page-{n}");
        assert_eq!(hreq(rig.addr, "PUT", &path, &json, b"").await.0, 201);
        let appended = hreq(rig.addr, "POST", &path, &json, br#"[{"n":1}]"#).await;
        assert_eq!(appended.0, 204);
    }
    let dirty = dirty_rows(&rig.state).await;
    assert_eq!(dirty.iter().sum::<usize>(), 400);
    assert!(dirty.iter().any(|rows| *rows > 256), "{dirty:?}");
    let first: usize = dirty.iter().map(|rows| (*rows).min(256)).sum();
    let rest: usize = dirty.iter().map(|rows| rows.saturating_sub(256)).sum();
    // The appends' read-side rows filled one bounded read batch, which
    // rides the first round; the rest of the window is younger than 10 s.
    let sealed_reads = rig.state.billing.unflushed_reads().2;
    assert_eq!(sealed_reads, 1);
    assert_eq!(
        crate::billing::drain_once(&rig.state).await,
        Ok(first + sealed_reads),
        "one round takes up to 256 dirty rows of each shard {dirty:?}"
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        while dirty_rows(&rig.state).await.iter().sum::<usize>() != rest {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the first round's acknowledgements apply");
    assert_eq!(crate::billing::drain_once(&rig.state).await, Ok(rest));
    rig.shutdown().await;
}

/// T9(b), edge change #122: a graceful stop cuts a terminal drain round
/// that cannot finish after min(cadence, 5 s), not one cadence: at the
/// default 8 s cadence the stop of a drain parked on a held spool write
/// ends cooperatively after 5 s, so a cadence of 10 s or more no longer
/// reaches the supervisor's 10 s grace either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_graceful_stop_cuts_a_wedged_terminal_round_at_five_seconds() {
    let rig = http_rig_build(mem(), RigRuntime::first(), HttpRigOptions::default()).await;
    let state = rig.state.clone();
    let spool_store = FaultStore::uniform(mem(), 911, FaultPlan::CLEAN);
    let spool = Arc::new(
        crate::billing::ReadSpool::open(spool_store.clone(), "", "t9b-stop", &state.config)
            .await
            .unwrap(),
    );
    assert!(state.billing.install_read_spool(spool.clone()).is_ok());
    state.billing.requeue_reads(vec![crate::billing::ReadBatch {
        source: crate::billing::MeterSource {
            cell: "c".into(),
            instance: "i".into(),
            boot: "t9b-boot".into(),
        },
        seq: 1,
        from_ms: 1,
        to_ms: 2,
        rows: vec![],
    }]);
    let entered = spool_store.hold_class(StoreOp::Put, ObjClass::Sst, u64::MAX);
    let tasks = crate::tasks::TaskSupervisor::new();
    crate::billing::spawn_telemetry(state.clone(), &tasks);
    tokio::time::timeout(Duration::from_secs(3), async {
        while entered.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the drain enters the held spool write");
    let stop = std::time::Instant::now();
    let report = tasks.shutdown(Duration::from_secs(10)).await;
    let took = stop.elapsed();
    assert!(
        report.aborted.is_empty(),
        "the stop needs no abort: {report:?}"
    );
    assert!(
        took >= Duration::from_secs(5) && took < Duration::from_secs(6),
        "the terminal round is cut at min(cadence 8 s, 5 s): the stop took {took:?}"
    );
    spool_store.release_hold();
    spool.close_for_tests().await;
    rig.shutdown().await;
}

/// A project whose reads touch 1,000 streams within one 10 s window: every
/// sealed read batch is one record of the drain's `_usage` append, so each
/// must fit the per-record ceiling (131,072 bytes on the rig and in the
/// release profile). A batch over it was refused, and the drain retried the
/// same spooled batch forever: no usage of any project on the cell reached
/// the ledger again. The drain empties the spool and the rollup bills every
/// stream's reads exactly once, and another project's reads of the window.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn reads_of_a_thousand_streams_in_one_window_bill_once_each() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let rig = billed_rig("billcap-1k").await;
    let state = rig.state.clone();
    let mut bystander = audit_identity(0);
    bystander.container_id = "proj-bystander".into();
    state.billing.meter_read(&bystander, audit_delta());
    for i in 0..1_000 {
        state.billing.meter_read(&audit_identity(i), audit_delta());
    }
    state.billing.reads().seal_if_aged(0);
    drain_until_spool_empty(&state).await;
    assert_billed_once(&state, 1_000).await;
    let (year, month) = crate::billing::utc_year_month(crate::shard::now_ms());
    let month = crate::billing::month_str(year, month);
    let rollup = state.rollup.get().unwrap();
    let project = &bystander.container_id;
    let row = rollup.month_row(&month, project, &bystander.stream_id);
    let row = row
        .await
        .unwrap()
        .expect("the other project's reads are billed");
    assert_eq!((row.read_operations, row.read_payload_bytes), (3, 1 << 20));
    rig.shutdown().await;
}

/// A read batch already in the spool over the record ceiling (sealed by a
/// binary that sealed at an estimated 1 MiB) drains too, and a second
/// emission of it, as after a lost spool delete, bills nothing twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_oversized_spooled_read_batch_drains_and_bills_once() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let rig = billed_rig("billcap-legacy").await;
    let state = rig.state.clone();
    let now = crate::shard::now_ms();
    let legacy = crate::billing::ReadBatch {
        source: crate::billing::MeterSource {
            cell: "cell".into(),
            instance: "billcap-legacy".into(),
            boot: "legacy-boot".into(),
        },
        seq: 7,
        from_ms: now - 1_000,
        to_ms: now,
        rows: (0..2_000)
            .map(|i| crate::billing::ReadRow {
                identity: audit_identity(i),
                read_payload_bytes: 1 << 20,
                read_records: 1 << 10,
                read_operations: 3,
                queue_operations: 0,
                append_requests: 0,
            })
            .collect(),
    };
    assert!(serde_json::to_vec(&legacy).unwrap().len() > 131_072);
    let spool = state.billing.read_spool().unwrap().clone();
    for _ in 0..2 {
        spool.persist(&legacy).await.unwrap();
        drain_until_spool_empty(&state).await;
    }
    assert_billed_once(&state, 2_000).await;
    rig.shutdown().await;
}

async fn billed_rig(instance: &str) -> super::fixture_http::HttpRig {
    let rig = http_rig_build(mem(), RigRuntime::first(), HttpRigOptions::default()).await;
    let state = &rig.state;
    // The production record ceiling (the CLI default and the release profile).
    state.admission.set_record_ceiling(131_072);
    let rollup = crate::rollup::UsageRollup::open(mem(), "", &state.config);
    install_rollup(state, rollup.await.unwrap()).await;
    let spool = crate::billing::ReadSpool::open(mem(), "", instance, &state.config);
    install_read_spool(state, spool.await.unwrap());
    rig
}

fn audit_identity(i: u32) -> crate::billing::BillingIdentity {
    crate::billing::BillingIdentity {
        container_id: "proj-billcap".into(),
        stream_id: format!("{i:032x}"),
        stream_name: format!("audit/s{i:05}"),
    }
}

fn audit_delta() -> crate::billing::RowDelta {
    crate::billing::RowDelta {
        read_payload_bytes: 1 << 20,
        read_records: 1 << 10,
        read_operations: 3,
        ..Default::default()
    }
}

/// Drains until the read spool is empty; every round must be accepted.
async fn drain_until_spool_empty(state: &std::sync::Arc<crate::http::AppState>) {
    let spool = state.billing.read_spool().unwrap().clone();
    for _ in 0..20 {
        let round = crate::billing::drain_once(state).await;
        assert!(round.is_ok(), "the usage drain was refused: {round:?}");
        if spool.depth().await == 0 && state.billing.unflushed_reads().2 == 0 {
            return;
        }
    }
    panic!("the read spool still holds {} batches", spool.depth().await);
}

/// The rollup consumes `_usage`, and each of the first `streams` audit
/// streams carries exactly one window's reads.
async fn assert_billed_once(state: &std::sync::Arc<crate::http::AppState>, streams: u32) {
    let mut caught_up = false;
    for _ in 0..64 {
        if crate::billing::rollup_step(state).await.expect("rollup") == 0 {
            caught_up = true;
            break;
        }
    }
    assert!(caught_up, "the rollup never reached the end of `_usage`");
    let (year, month) = crate::billing::utc_year_month(crate::shard::now_ms());
    let month = crate::billing::month_str(year, month);
    let rollup = state.rollup.get().unwrap();
    for i in 0..streams {
        let id = audit_identity(i);
        let row = rollup
            .month_row(&month, &id.container_id, &id.stream_id)
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("stream {i} has no month row"));
        let billed = (
            row.read_payload_bytes,
            row.read_records,
            row.read_operations,
        );
        assert_eq!(billed, (1 << 20, 1 << 10, 3), "stream {i}");
    }
}

/// Each open shard's dirty rows, for the shards that hold any.
async fn dirty_rows(state: &crate::http::AppState) -> Vec<usize> {
    let mut dirty = Vec::new();
    for engine in state.shards.engines() {
        let rows = engine.usage_dirty_scan().await.unwrap().len();
        if rows > 0 {
            dirty.push(rows);
        }
    }
    dirty
}

fn padded_read_batch(seq: u64, pad_len: usize) -> crate::billing::ReadBatch {
    crate::billing::ReadBatch {
        source: crate::billing::MeterSource {
            cell: "c".into(),
            instance: "i".into(),
            boot: "b".into(),
        },
        seq,
        from_ms: 1,
        to_ms: 2,
        rows: vec![crate::billing::ReadRow {
            identity: crate::billing::BillingIdentity {
                container_id: "proj-cap".into(),
                stream_id: "aa".repeat(8),
                stream_name: "p".repeat(pad_len),
            },
            read_payload_bytes: 10,
            read_records: 1,
            read_operations: 1,
            queue_operations: 0,
            append_requests: 0,
        }],
    }
}

/// One drain round caps its encoded payload at 1,000,000 bytes: once
/// admitted read batches bring the round near that ceiling, a dirty segment
/// row waits for the next round; a smaller read batch still rides beside
/// the dirty row in one round.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_drain_round_defers_dirty_rows_once_read_batches_fill_its_byte_budget() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let rig = http_rig_build(mem(), RigRuntime::first(), HttpRigOptions::default()).await;
    let json = [("content-type", "application/json")];
    assert_eq!(
        hreq(rig.addr, "PUT", "/v1/stream/byte-cap", &json, b"")
            .await
            .0,
        201
    );
    assert_eq!(
        hreq(
            rig.addr,
            "POST",
            "/v1/stream/byte-cap",
            &json,
            br#"[{"n":1}]"#
        )
        .await
        .0,
        204
    );
    assert_eq!(dirty_rows(&rig.state).await, vec![1]);

    // ~999,600 B of read-batch envelopes: under 1,000,000 B alone, but
    // adding the dirty row (~800 B with lifecycle headroom) crosses the cap
    // while `body_bytes - row_bytes` stays below it.
    rig.state.billing.requeue_reads(vec![
        padded_read_batch(1, 499_500),
        padded_read_batch(2, 499_500),
    ]);
    assert_eq!(
        crate::billing::drain_once(&rig.state).await,
        Ok(2),
        "read batches fill the 1 MB round budget, deferring the dirty row"
    );
    assert_eq!(
        dirty_rows(&rig.state).await,
        vec![1],
        "deferred dirty row stays dirty for the next round"
    );

    // Advance past the deferred cursor wrap so the next round revisits the
    // deferred dirty row, then pair it with a ~2,000 B read batch (sum < 1 MB,
    // product > 1 MB).
    assert_eq!(crate::billing::drain_once(&rig.state).await, Ok(0));
    rig.state
        .billing
        .requeue_reads(vec![padded_read_batch(3, 2_000)]);
    assert_eq!(
        crate::billing::drain_once(&rig.state).await,
        Ok(2),
        "small read batch and deferred dirty row ship together"
    );
    rig.shutdown().await;
}

/// Cold indebted shards obey the sweep's resident budget across discovery
/// and Phase-1 retention, track `sweep_resident_engines`, `scheduler_held`
/// and `sweep_open_peak`, and yield custody when external traffic adopts a
/// resident.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn sweep_owned_outboxes_bounds_residency_and_tracks_custody_and_peak() {
    let _serial = sweep_lock().lock().await;
    let _clock = crate::billing::billing_clock_lock().read().await;
    let options = HttpRigOptions {
        prefixes: two_bit(),
        seal: Some(cold_sealer),
        ..HttpRigOptions::default()
    };
    let rig = http_rig_build(mem(), RigRuntime::first(), options).await;
    let state = rig.state.clone();
    assert_eq!(crate::billing::sweep_resident_engines(&state), 0);
    assert_eq!(crate::billing::scheduler_held(&state), 0);
    assert_eq!(crate::billing::sweep_open_peak(&state), 0);

    // Put one billed stream on each of the four shards, then retire all four.
    let json = [("content-type", "application/json")];
    let mut covered = std::collections::HashSet::new();
    for i in 0..128 {
        if covered.len() == 4 {
            break;
        }
        let name = format!("sw-bound-{i}");
        let sref = state.deployment.raw_adapter_sref(&name);
        let prefix = state
            .shards
            .prefix_for(&crate::crypto::RouteHash::for_stream(&sref).0);
        if !covered.insert(prefix) {
            continue;
        }
        let path = format!("/v1/stream/{name}");
        assert_eq!(hreq(rig.addr, "PUT", &path, &json, b"").await.0, 201);
        assert_eq!(
            hreq(rig.addr, "POST", &path, &json, br#"[{"n":1}]"#)
                .await
                .0,
            204
        );
    }
    assert_eq!(covered.len(), 4);
    for p in two_bit() {
        state.shards.retire(
            &p,
            crate::shard_directory::RetirementReason::SweepEviction,
            |_, _| true,
        );
        state.shards.clear_holdoff(&p);
    }
    crate::billing::sweep_open_peak_reset(&state);

    // Sweep 1: discovers and retains exactly the default budget (2) shards.
    crate::billing::sweep_owned_outboxes(&state).await;
    assert_eq!(crate::billing::sweep_resident_engines(&state), 2);
    assert_eq!(crate::billing::scheduler_held(&state), 2);
    assert_eq!(crate::billing::sweep_open_peak(&state), 2);

    // Sweep 2: Phase 1 retains both intact residents and Phase 2 opens none.
    crate::billing::sweep_owned_outboxes(&state).await;
    assert_eq!(crate::billing::sweep_resident_engines(&state), 2);
    assert_eq!(crate::billing::scheduler_held(&state), 2);

    // External adoption revokes custody on one resident; next sweep unmarks
    // it without closing it and leaves the adopted engine open.
    let adopted = state
        .shards
        .engines()
        .into_iter()
        .find(|e| e.sweep_custody.held())
        .expect("a scheduler-held engine");
    let adopted_prefix = adopted.prefix.clone();
    crate::billing::stamp_external(&adopted);
    crate::billing::sweep_owned_outboxes(&state).await;
    assert!(
        state.shards.is_open(&adopted_prefix),
        "adopted resident stays open"
    );
    assert!(
        !adopted.sweep_custody.held(),
        "adopted resident no longer holds scheduler custody"
    );
    rig.shutdown().await;
}

/// The tombstone walk ignores live streams (never cold-opening their shards)
/// and flags soft-deleted fork-retained sources on its pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn tombstone_walk_skips_cold_live_streams_and_flags_soft_deleted_sources() {
    let _serial = sweep_lock().lock().await;
    let _clock = crate::billing::billing_clock_lock().read().await;
    let rig = http_rig_build(mem(), RigRuntime::first(), HttpRigOptions::default()).await;
    let state = rig.state.clone();
    let json = [("content-type", "application/json")];
    assert_eq!(
        hreq(rig.addr, "PUT", "/v1/stream/walk-live", &json, b"")
            .await
            .0,
        201
    );
    assert_eq!(
        hreq(
            rig.addr,
            "POST",
            "/v1/stream/walk-live",
            &json,
            br#"[{"n":1}]"#
        )
        .await
        .0,
        204
    );
    let sref = state.deployment.raw_adapter_sref("walk-live");
    let desc = state.registry.get(&sref).await.unwrap().unwrap();
    let id = desc.dynamic_segment_identity(0);
    let prefix = state
        .shards
        .prefix_for(&desc.resolve_segment("").shard_route);
    state.shards.retire(
        &prefix,
        crate::shard_directory::RetirementReason::SweepEviction,
        |_, _| true,
    );
    state.shards.clear_holdoff(&prefix);
    crate::billing::sweep_open_peak_reset(&state);

    // Live stream: walk must skip it without cold-opening its shard.
    crate::billing::tombstone_walk(&state).await;
    assert_eq!(
        crate::billing::sweep_open_peak(&state),
        0,
        "tombstone_walk must not cold-open a live stream's shard"
    );
    assert!(!state.shards.is_open(&prefix));

    // Mark the same stream soft-deleted (fork-retained, not hard-deleted):
    // walk must open its shard and persist `retained_by_forks = true`.
    let updated = state
        .registry
        .cas_update(&sref, |d| {
            d.soft_deleted = true;
            true
        })
        .await
        .unwrap();
    assert!(updated);
    state.registry.invalidate(&sref);
    crate::billing::tombstone_walk(&state).await;
    state.shards.clear_holdoff(&prefix);
    let engine = state
        .engine_for_quiet(&desc.resolve_segment("").shard_route)
        .await
        .unwrap();
    let meta = engine.billing_meta(id).await.expect("billing meta");
    assert!(
        meta.retained_by_forks,
        "tombstone_walk flags soft-deleted non-deleted sources"
    );
    rig.shutdown().await;
}

/// `system_read` relays through the owning fleet member when the local
/// instance gets a 409 ownership answer, returning the relayed page on 2xx
/// and a relay error on a non-2xx peer answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn system_read_relays_through_the_ledger_owner_and_reports_relay_errors() {
    let store = mem();
    let a = http_rig_owner_whole(store.clone(), "inst-a", RigRuntime::first()).await;
    let b = http_rig_owner_whole(store, "inst-b", RigRuntime::incarnation(1)).await;
    let active = vec!["inst-a".to_string(), "inst-b".to_string()];
    let on_a: std::collections::HashMap<String, String> = two_bit()
        .into_iter()
        .map(|p| (p, "inst-a".to_string()))
        .collect();
    for rig in [&a, &b] {
        rig.state.ownership.set_view(active.clone(), on_a.clone());
    }
    b.state
        .peer
        .set_peer("inst-a", &format!("http://{}", a.addr));

    let key = a.state.billing.usage_key().expect("usage key");
    crate::billing::system_append(
        &a.state,
        crate::billing::USAGE_STREAM,
        &key,
        br#"[{"event":"relay-ok"}]"#.to_vec(),
    )
    .await
    .expect("owner appends to _usage");

    let (body, next) =
        crate::billing::system_read(&b.state, crate::billing::USAGE_STREAM, &key, None)
            .await
            .expect("relayed read succeeds")
            .expect("ledger page present");
    assert!(!next.is_empty(), "relayed read returns stream-next-offset");
    assert!(
        std::str::from_utf8(&body).unwrap().contains("relay-ok"),
        "relayed body holds owner's record"
    );
    let (tail_body, tail_next) = crate::billing::system_read(
        &b.state,
        crate::billing::USAGE_STREAM,
        &key,
        Some(next.clone()),
    )
    .await
    .expect("relayed read from cursor succeeds")
    .expect("ledger tail page present");
    assert_eq!(tail_body.as_ref(), b"[]", "cursor advances past first page");
    assert_eq!(tail_next, next, "empty tail holds the same cursor");

    // Non-2xx relay answer from peer (503 with stream-next-offset header):
    // must return a relay error, never treat the error page as success.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bad_addr = listener.local_addr().unwrap();
    b.state
        .peer
        .set_peer("inst-a", &format!("http://{bad_addr}"));
    let serve_503 = async {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        if let Ok((mut sock, _)) = listener.accept().await {
            let mut buf = [0u8; 1024];
            assert!(sock.read(&mut buf).await.unwrap() > 0);
            sock.write_all(
                b"HTTP/1.1 503 Service Unavailable\r\n\
                  stream-next-offset: 00000000000000000000000001\r\n\
                  content-length: 2\r\n\r\n[]",
            )
            .await
            .unwrap();
        }
    };
    let ((), relay_res) = futures_util::future::join(
        serve_503,
        crate::billing::system_read(&b.state, crate::billing::USAGE_STREAM, &key, None),
    )
    .await;
    let err = relay_res.expect_err("non-2xx peer relay is an error");
    assert!(
        err.contains("system read _usage: 503"),
        "expected 503 error from relayed read, got: {err}"
    );
    b.shutdown().await;
    a.shutdown().await;
}

fn parse_content_length(hdr: &str) -> Option<usize> {
    hdr.lines().find_map(|line| {
        let (k, v) = line.split_once(':')?;
        k.eq_ignore_ascii_case("content-length")
            .then(|| v.trim().parse::<usize>().ok())
            .flatten()
    })
}

async fn serve_relay_statuses(
    listener: &tokio::net::TcpListener,
    statuses: &[&str],
) -> Vec<Vec<u8>> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut bodies = Vec::new();
    for status in statuses {
        let Ok(Ok((mut sock, _))) =
            tokio::time::timeout(Duration::from_secs(2), listener.accept()).await
        else {
            break;
        };
        let mut raw = Vec::new();
        let mut buf = [0u8; 4096];
        let (mut content_len, mut header_end) = (None, None);
        loop {
            let n = sock.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            raw.extend_from_slice(&buf[..n]);
            if header_end.is_none()
                && let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n")
            {
                header_end = Some(pos + 4);
                let hdr = std::str::from_utf8(&raw[..pos]).unwrap();
                content_len = parse_content_length(hdr);
            }
            if let Some(end) = header_end
                && raw.len() >= end + content_len.unwrap_or(0)
            {
                bodies.push(raw[end..end + content_len.unwrap_or(0)].to_vec());
                break;
            }
        }
        let resp = format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
        sock.write_all(resp.as_bytes()).await.unwrap();
    }
    bodies
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn reserved_streams_append_usage_retries_transient_relay_503_and_409() {
    let rig = http_rig_owner_whole(mem(), "inst-b", RigRuntime::first()).await;
    let active = vec!["inst-a".to_string(), "inst-b".to_string()];
    let on_a: std::collections::HashMap<String, String> = two_bit()
        .into_iter()
        .map(|p| (p, "inst-a".to_string()))
        .collect();
    rig.state.ownership.set_view(active, on_a);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_addr = listener.local_addr().unwrap();
    rig.state
        .peer
        .set_peer("inst-a", &format!("http://{peer_addr}"));
    let key = rig.state.billing.usage_key().expect("usage key");
    let payload = br#"[{"event":"retry-ok","id":"ev-1"}]"#.to_vec();

    let (bodies, res) = futures_util::future::join(
        serve_relay_statuses(
            &listener,
            &["503 Service Unavailable", "409 Conflict", "204 No Content"],
        ),
        crate::billing::system_append(
            &rig.state,
            crate::billing::USAGE_STREAM,
            &key,
            payload.clone(),
        ),
    )
    .await;
    assert!(res.is_ok(), "_usage relay must retry 503/409: {res:?}");
    assert_eq!(bodies.len(), 3);
    assert!(
        bodies.iter().all(|b| b == &payload),
        "all retries must send identical bytes"
    );

    let (bad_bodies, bad_res) = futures_util::future::join(
        serve_relay_statuses(&listener, &["400 Bad Request"]),
        crate::billing::system_append(
            &rig.state,
            crate::billing::USAGE_STREAM,
            &key,
            payload.clone(),
        ),
    )
    .await;
    assert_eq!(bad_bodies.len(), 1);
    assert!(bad_res.unwrap_err().contains("400"));

    let (ops_bodies, ops_res) = futures_util::future::join(
        serve_relay_statuses(&listener, &["503 Service Unavailable"]),
        crate::billing::system_append(&rig.state, "_ops_events", &key, payload),
    )
    .await;
    assert_eq!(ops_bodies.len(), 1);
    assert!(ops_res.unwrap_err().contains("503"));

    rig.shutdown().await;
}

/// `system_read` bounds each rollup page to 256 KiB so a caught-behind `rollup_step` on a 1M
/// stream cell commits frequent bounded transactions instead of staging 8 MiB / 34,000-row
/// pages in one serial sweep.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn system_read_bounds_each_rollup_page_to_256_kib() {
    let rig = http_rig_owner_whole(mem(), "inst-a", RigRuntime::first()).await;
    let key = rig.state.billing.usage_key().expect("usage key");
    let pad = "a".repeat(90_000);
    let rec = format!(r#"[{{"p":"{pad}"}}]"#).into_bytes();
    for _ in 0..5 {
        crate::billing::system_append(&rig.state, crate::billing::USAGE_STREAM, &key, rec.clone())
            .await
            .unwrap();
    }
    let (page1, next1) =
        crate::billing::system_read(&rig.state, crate::billing::USAGE_STREAM, &key, None)
            .await
            .unwrap()
            .expect("first page");
    let parsed1: Vec<serde_json::Value> = serde_json::from_slice(&page1).unwrap();
    assert_eq!(
        parsed1.len(),
        2,
        "256 KiB page budget must admit 2 x 90 KiB records, not all 5 (got {})",
        parsed1.len()
    );
    let (page2, next2) =
        crate::billing::system_read(&rig.state, crate::billing::USAGE_STREAM, &key, Some(next1))
            .await
            .unwrap()
            .expect("second page");
    let parsed2: Vec<serde_json::Value> = serde_json::from_slice(&page2).unwrap();
    assert_eq!(parsed2.len(), 2);
    let (page3, _) =
        crate::billing::system_read(&rig.state, crate::billing::USAGE_STREAM, &key, Some(next2))
            .await
            .unwrap()
            .expect("third page");
    let parsed3: Vec<serde_json::Value> = serde_json::from_slice(&page3).unwrap();
    assert_eq!(parsed3.len(), 1);
    rig.shutdown().await;
}

//! Billing usage.

use super::fixture_billing::{ClockReset, container_usage, project_row, roll_up, set_clock};
use super::fixture_http::{engine_shutdown, http_rig, install_read_spool, install_rollup};
use super::fixture_requests::{
    PRISMA_KEY, create_consumer, create_json_stream, hreq, post_record, preq,
};
use super::fixture_storage::mem;
use std::sync::Arc;

// ---------------------------------------------------------------
// Telemetry cutover (docs/OBSERVABILITY-BILLING.md): the `_` namespace
// belongs to the system planes.
// ---------------------------------------------------------------

/// No customer credential — even a fully valid one — may create, read,
/// or append to a reserved system stream on either public surface, and
/// creation captures the billing tenant identity in the descriptor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn reserved_namespace_refuses_customer_credentials() {
    let store = mem();
    let (state, addr) = http_rig(store).await;
    let key = [("prisma-encryption-key", PRISMA_KEY)];
    for target in ["_usage", "_ops_metrics", "_ops_events", "_anything"] {
        // Product surface: create / append / read.
        let (st, _, _) = preq(
            addr,
            "PUT",
            &format!("/v1/streams/{target}"),
            &key,
            br#"{"format":{"kind":"json"}}"#,
        )
        .await;
        assert_eq!(st, 403, "product create of {target}");
        let (st, _, _) = preq(
            addr,
            "POST",
            &format!("/v1/streams/{target}/records"),
            &key,
            br#"{"x":1}"#,
        )
        .await;
        assert_eq!(st, 403, "product append to {target}");
        // Raw surface.
        let (st, _, _) = hreq(addr, "PUT", &format!("/v1/stream/{target}"), &[], b"").await;
        assert_eq!(st, 403, "raw create of {target}");
        let (st, _, _) = hreq(addr, "GET", &format!("/v1/stream/{target}"), &[], b"").await;
        assert_eq!(st, 403, "raw read of {target}");
    }
    // A name merely CONTAINING an underscore-led inner segment is a
    // normal customer stream.
    let (st, _, _) = preq(
        addr,
        "PUT",
        "/v1/streams/customers/_acme/orders",
        &key,
        br#"{"format":{"kind":"json"}}"#,
    )
    .await;
    assert_eq!(st, 201, "inner underscore segments are customer names");
    // The billing container is persisted at creation.
    let desc = state
        .registry
        .get(&state.deployment.raw_adapter_sref("customers/_acme/orders"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(desc.project_id.as_str(), "proj-test");
    engine_shutdown(&state).await;
}

/// §5 metering coverage matrix, driven end to end over HTTP: the ONE
/// read meter sees exact payload bytes (never framing, brackets or
/// encryption expansion), operations count where data doesn't, and
/// internal relays add nothing.
#[expect(
    clippy::too_many_lines,
    reason = "read metering matrix scenario; every delivery mode, cursor shape and byte accounting case is checked against one rig and one ledger; splitting the matrix into helpers would hide which case charged which bytes"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn read_meter_covers_the_matrix_exactly() {
    let store = mem();
    let (state, addr) = http_rig(store).await;
    let key = [("prisma-encryption-key", PRISMA_KEY)];
    create_json_stream(addr, "meter1").await;
    // Two records with EXACTLY known payload sizes.
    let p1 = br#"{"n":1,"pad":"aaaaaaaaaa"}"#; // 26 bytes
    let p2 = br#"{"n":22,"pad":"bbbbbb"}"#; // 23 bytes
    for (k, p) in [("k1", &p1[..]), ("k2", &p2[..])] {
        post_record(addr, "meter1", Some(k), p).await;
    }
    let row = |state: &Arc<crate::http::AppState>| -> crate::billing::RowDelta {
        state
            .billing
            .reads()
            .snapshot_active()
            .into_iter()
            .find(|(id, _)| id.container_id == "proj-test")
            .map(|(_, d)| d)
            .unwrap_or_default()
    };
    let after_appends = row(&state);
    assert_eq!(after_appends.append_requests, 2, "two append ops");
    assert_eq!(
        after_appends.read_payload_bytes, 0,
        "appends meter no read bytes"
    );

    // Keyed product read: payload bytes only — the JSON array wrapper
    // and framing must NOT appear in the meter.
    let (st, _, body) = preq(
        addr,
        "GET",
        "/v1/streams/meter1/records?routingKey=k1",
        &key,
        b"",
    )
    .await;
    assert_eq!(st, 200);
    assert!(body.len() > p1.len(), "wire body carries framing");
    let m = row(&state);
    assert_eq!(
        m.read_payload_bytes,
        p1.len() as u64,
        "read meters exactly the record payload"
    );
    assert_eq!(m.read_records, 1);
    assert_eq!(m.read_operations, 1);

    // Scan: both records, payload bytes only, one operation.
    let (st, _, _) = preq(addr, "GET", "/v1/streams/meter1:scan", &key, b"").await;
    assert_eq!(st, 200);
    let m2 = row(&state);
    assert_eq!(
        m2.read_payload_bytes,
        (p1.len() + p1.len() + p2.len()) as u64,
        "scan adds exactly the two payloads"
    );
    assert_eq!(m2.read_operations, 2);
    assert_eq!(m2.read_records, 3);

    // A consumer's checkpoint serves no record: it meters nothing.
    create_consumer(addr, "meter1", "c1", b"{}").await;
    assert_eq!(row(&state), m2, "a checkpoint is unmetered");

    // Raw HEAD: one read operation, zero data bytes.
    let bytes_before_head = row(&state).read_payload_bytes;
    let ops_before_head = row(&state).read_operations;
    let (st, _, _) = preq(addr, "HEAD", "/v1/stream/meter1", &[], b"").await;
    assert_eq!(st, 200);
    let m4 = row(&state);
    assert_eq!(m4.read_payload_bytes, bytes_before_head);
    assert_eq!(m4.read_operations, ops_before_head + 1);

    // Internal segment-read (the fleet relay path) must add NOTHING:
    // the public coordinator that requested it meters, not the server.
    let desc = state
        .registry
        .get(&state.deployment.raw_adapter_sref("meter1"))
        .await
        .unwrap()
        .unwrap();
    let target = crate::application::read_remote::InternalTarget::of(&desc, 0).unwrap();
    let mut hdrs: Vec<(String, String)> = vec![
        (
            "authorization".into(),
            "Bearer dst-internal-token".to_string(),
        ),
        ("stream-encryption-key".into(), PRISMA_KEY.to_string()),
    ];
    for (k, v) in target.headers() {
        hdrs.push((k.to_string(), v));
    }
    let hdr_refs: Vec<(&str, &str)> = hdrs.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let before_internal = row(&state);
    let (st, _, _) = preq(
        addr,
        "GET",
        "/v1/internal/segment-read/meter1?offset=&head=1",
        &hdr_refs,
        b"",
    )
    .await;
    assert_eq!(st, 200, "internal head probe serves");
    let after_internal = row(&state);
    assert_eq!(
        before_internal, after_internal,
        "an internal relay changed the customer meter"
    );

    // Rotation: sealing moves the rows into a batch with this boot's
    // source identity and a monotone sequence.
    state.billing.reads().seal_if_aged(0);
    let batches = state.billing.reads().drain_sealed(8);
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].source.boot, state.runtime.identity.boot_id);
    assert!(
        batches[0]
            .rows
            .iter()
            .any(|r| r.identity.container_id == "proj-test"),
        "sealed rows name the container they bill to"
    );
    assert!(state.billing.reads().snapshot_active().is_empty());
    engine_shutdown(&state).await;
}

/// §6 + round-21 blocker 1: billing runs on TRUSTED server time. The
/// injected billing clock drives months; customer `Stream-Timestamp`
/// headers — far future or far past — move record metadata only.
/// Ingest cannot be shifted between invoice months, a future record
/// clock cannot park storage accrual, a duplicate adds nothing, a month
/// rolls over with exact finals, and a purge bills the real elapsed
/// duration before it gives the stream's bytes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn project_usage_is_exact_and_runs_on_server_time() {
    const DAY: i64 = 86_400_000;
    const ROW: &[u8] = br#"[{"n":1,"pad":"aaaaaaaaaa"}]"#; // 26 B payload
    let _xw = crate::billing::billing_clock_lock().write().await;
    let _reset = ClockReset;
    let (state, addr) = http_rig(mem()).await;
    let key = ("stream-encryption-key", PRISMA_KEY);
    let json = ("content-type", "application/json");
    let path = "/v1/stream/bill1";
    let (st, _, _) = hreq(addr, "PUT", path, &[key, json], b"").await;
    assert_eq!(st, 201);
    let sref = state.deployment.raw_adapter_sref("bill1");
    let desc = super::billing_closure_debts::stored(&state, &sref).await;
    let engine = super::billing_closure_debts::engine_of(&state, &desc, 0).await;
    let append = async |headers: &[(&str, &str)]| {
        let headers = [&[key, json], headers].concat();
        let (st, _, _) = hreq(addr, "POST", path, &headers, ROW).await;
        assert!(st == 200 || st == 204, "append: {st}");
        project_row(&engine, "proj-test").await.expect("a row")
    };
    let ns = |year| (crate::billing::month_start_ms(year, 1) * 1_000_000).to_string();

    // Billing time September 15, a customer clock in 2030.
    let sep = crate::billing::month_start_ms(2026, 9);
    set_clock(sep + 14 * DAY);
    let one = append(&[("stream-timestamp", &ns(2030))]).await;
    let frame = one.owned_bytes();
    assert!(frame > 26, "the stored frame, not the payload");
    let sent = one.snapshots(engine.home(), "proj-test", 0);
    let [now] = sent.as_slice() else {
        panic!("one month: {sent:?}");
    };
    assert_eq!(
        (now.month.as_str(), now.ingest_payload_bytes_month),
        ("2026-09", 26),
        "a far-future Stream-Timestamp must not move the billing month"
    );
    // September 16, a customer clock in 2020; its duplicate adds nothing.
    set_clock(sep + 15 * DAY);
    let past = ns(2020);
    let producer = [
        ("stream-timestamp", past.as_str()),
        ("producer-id", "pX"),
        ("producer-epoch", "1"),
        ("producer-seq", "0"),
    ];
    let two = append(&producer).await;
    assert_eq!(two.owned_bytes(), 2 * frame);
    assert_eq!(append(&producer).await, two, "a duplicate adds zero");

    // October 10: September ends with its exact integral, one day at one
    // frame and fifteen at two.
    let oct = crate::billing::month_start_ms(2026, 10);
    set_clock(oct + 9 * DAY);
    let three = append(&[]).await;
    let billed = |usage: &crate::billing::project_usage::ProjectUsage, acked| {
        let sent = usage.snapshots(engine.home(), "proj-test", acked);
        let figures = sent.into_iter().map(|s| {
            let storage: i64 = s.storage_byte_ms_month.parse().unwrap();
            (s.month, s.month_final, s.ingest_records_month, storage)
        });
        figures.collect::<Vec<_>>()
    };
    let september = DAY * frame + 15 * DAY * 2 * frame;
    assert_eq!(
        billed(&three, two.seq()),
        [
            ("2026-09".to_owned(), true, 2, september),
            ("2026-10".to_owned(), false, 1, 9 * DAY * 2 * frame),
        ]
    );
    // Deleted, then purged on October 20: ten more days at three frames,
    // and the stream's bytes are given back.
    let (st, _, _) = hreq(addr, "DELETE", path, &[key], b"").await;
    assert_eq!(st, 204);
    set_clock(oct + 19 * DAY);
    let id = desc.dynamic_segment_identity(0);
    let due = engine.head_row(&id).await.unwrap().expect("asked for");
    let purged = engine.purge_stream_at(id, due.not_before_ms).await;
    purged.expect("purged");
    let gone = project_row(&engine, "proj-test").await.expect("a row");
    let october = 9 * DAY * 2 * frame + 10 * DAY * 3 * frame;
    assert_eq!(gone.owned_bytes(), 0);
    assert_eq!(
        billed(&gone, three.seq()),
        [("2026-10".to_owned(), false, 1, october)],
        "a purge bills the real elapsed duration, not the record clock"
    );
    engine_shutdown(&state).await;
}

/// **A shard log holds one usage row for a container's streams, and draining it writes nothing
/// back.** Three streams of one container on one shard: after their appends the log holds one
/// `FF×16 'B'` row that names the container, and once the ledger took everything the log owes,
/// every row that names the container or one of the streams is byte for byte what the appends left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_containers_streams_share_one_usage_row_and_a_drain_writes_nothing_back() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let options = super::fixture_http::HttpRigOptions {
        seal: Some(super::fixture_http::cold_sealer),
        ..Default::default()
    };
    let runtime = super::fixture_runtime::RigRuntime::first();
    let rig = super::fixture_http::http_rig_build(mem(), runtime, options).await;
    let state = &rig.state;
    let mut marks: Vec<Vec<u8>> = vec![b"proj-test".to_vec()];
    for name in ["row-a", "row-b", "row-c"] {
        create_json_stream(rig.addr, name).await;
        post_record(rig.addr, name, None, br#"{"n":1}"#).await;
        let sref = state.deployment.raw_adapter_sref(name);
        let desc = super::billing_closure_debts::stored(state, &sref).await;
        marks.push(desc.dynamic_segment_identity(0).to_vec());
    }
    let engine = state.shards.open("").expect("the rig's one shard is open");
    let names = |key: &[u8]| {
        let mut named = marks.iter();
        named.any(|mark| key.windows(mark.len()).any(|at| at == mark.as_slice()))
    };
    let named = async || {
        let mut rows = engine.db.scan(..).await.unwrap();
        let mut out = Vec::new();
        while let Some(kv) = rows.next().await.unwrap() {
            out.push((kv.key.to_vec(), kv.value.to_vec()));
        }
        out.retain(|(key, _)| names(key));
        out
    };
    let left = named().await;
    let usage_row =
        |(key, _): &&(Vec<u8>, Vec<u8>)| key.starts_with(&[0xFF; 16]) && key[16] == b'B';
    let usage = left.iter().filter(usage_row).count();
    let mut drained = 0;
    for _ in 0..20 {
        drained += crate::billing::drain_once(state).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(drained > 0, "the ledger took the log's usage");
    let kept = named().await == left;
    assert_eq!(
        (usage, kept),
        (1, true),
        "(usage rows, rows as the appends left them)"
    );
    rig.shutdown().await;
}

/// **A stream has no usage answer of its own (edge change #315).** Usage is
/// counted by container; the retired path is an unknown route, whatever the
/// stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_streams_usage_is_an_unknown_route() {
    let (state, addr) = http_rig(mem()).await;
    let key = [("prisma-encryption-key", PRISMA_KEY)];
    create_json_stream(addr, "metered").await;
    for path in ["/usage", "/usage/current", "/usage?month=2026-09"] {
        let path = format!("/v1/streams/metered{path}");
        let (st, _, body) = preq(addr, "GET", &path, &key, b"").await;
        let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            (st, error["error"]["code"].as_str()),
            (404, Some("unknown_route")),
            "{path}"
        );
    }
    engine_shutdown(&state).await;
}

/// §6-§10 end to end: ingest and reads flow meter → durable outbox →
/// `_usage` ledger → rollup → the customer usage API, exactly once.
/// Replaying the drain and the rollup page must change NOTHING
/// (idempotence at both hops), and the dashboard answer is a point
/// read with exact numbers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn usage_pipeline_end_to_end_exactly_once() {
    // Month-sensitive on the REAL clock: hold the read side so the
    // clock-injecting tests cannot move billing months mid-assert.
    let _xr = crate::billing::billing_clock_lock().read().await;
    let store = mem();
    let (state, addr) = http_rig(store).await;
    // This rig instance runs the rollup too.
    let rollup = crate::rollup::UsageRollup::open(state.data_store.clone(), "", &state.config)
        .await
        .unwrap();
    install_rollup(&state, rollup).await;

    let key = [("prisma-encryption-key", PRISMA_KEY)];
    create_json_stream(addr, "pipe1").await;
    let p1 = br#"{"n":1,"pad":"aaaaaaaaaa"}"#; // 26 B
    for k in ["k1", "k2"] {
        post_record(addr, "pipe1", Some(k), p1).await;
    }
    // One keyed read = 26 read bytes.
    let (st, _, _) = preq(
        addr,
        "GET",
        "/v1/streams/pipe1/records?routingKey=k1",
        &key,
        b"",
    )
    .await;
    assert_eq!(st, 200);

    // Drain: read batches + dirty snapshots reach `_usage`; the outbox
    // acks down to empty.
    state.billing.reads().seal_if_aged(0);
    let n = crate::billing::drain_once(&state).await.expect("drain");
    assert!(n >= 2, "expected snapshots + a read batch, drained {n}");
    // Drain again with nothing new: nothing to emit.
    for _ in 0..100 {
        if crate::billing::drain_once(&state).await.unwrap() == 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(crate::billing::drain_once(&state).await.unwrap(), 0);

    // Rollup: consume the ledger to the end.
    let applied = roll_up(&state).await;
    assert!(applied >= n, "rollup consumed the drained page(s)");

    // The customer answer: exact ingest and exact read bytes.
    let v = container_usage(addr, "proj-test").await;
    assert_eq!(v["ingestPayloadBytes"], 2 * p1.len() as u64);
    assert_eq!(v["ingestRecords"], 2);
    assert_eq!(v["readPayloadBytes"], p1.len() as u64);
    assert_eq!(v["appendRequests"], 2);

    // REPLAY the rollup from cursor zero — the design's §16 crash case
    // (rows written, cursor lost). Re-application must be a no-op.
    let before = serde_json::to_string(&v).unwrap();
    // Reset the cursor by applying an empty page carrying cursor "".
    state
        .rollup
        .get()
        .unwrap()
        .apply_page(&[], "")
        .await
        .unwrap();
    let reapplied = roll_up(&state).await;
    assert!(reapplied >= applied, "the replay re-read the ledger");
    let v2 = container_usage(addr, "proj-test").await;
    for f in [
        "ingestPayloadBytes",
        "ingestRecords",
        "readPayloadBytes",
        "appendRequests",
    ] {
        assert_eq!(v2[f], v[f], "replay changed {f}: {before} vs {v2}");
    }

    // MT Stage 4c: the project-level answer authorizes against the
    // typed cell tenant (AppState.tenant), not a parallel string. The
    // cell's own project aggregates the same drained data; a foreign
    // project, the retired divergent rig string "proj_test", and a
    // grammatically invalid ID all get the SAME not-found answer — the
    // response distinguishes neither foreignness nor grammar.
    for foreign in ["proj-other", "proj_test", "pr..j"] {
        let path = format!("/v1/containers/{foreign}/usage");
        let (st, _, body) = preq(addr, "GET", &path, &key, b"").await;
        assert_eq!(st, 404, "{foreign}: {}", String::from_utf8_lossy(&body));
        let e: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(e["error"]["code"], "unknown_container", "{foreign}");
    }

    engine_shutdown(&state).await;
}

/// §12: operational events are typed, deterministically identified,
/// durably journaled to `_ops_events`, and visible on the operator
/// surface. A raw create/delete emits lifecycle events; the drain
/// appends them to the reserved stream; a customer credential still
/// cannot read that stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn ops_events_journal_end_to_end() {
    let store = mem();
    let (state, addr) = http_rig(store).await;
    let ct = [
        ("stream-encryption-key", PRISMA_KEY),
        ("content-type", "application/json"),
    ];
    let (st, _, _) = hreq(addr, "PUT", "/v1/stream/opsev1", &ct, b"").await;
    assert_eq!(st, 201);
    let (st, _, _) = hreq(addr, "DELETE", "/v1/stream/opsev1", &ct, b"").await;
    assert!(st == 204 || st == 200);
    let epoch = {
        // The tombstone still names the incarnation.
        let d = state
            .registry
            .get(&state.deployment.raw_adapter_sref("opsev1"))
            .await
            .unwrap()
            .unwrap();
        d.stream_epoch.clone()
    };

    // The recent ring already shows both, newest first.
    let recent = state.runtime.ops.recent(64);
    let created_id = format!("life/{epoch}/created");
    let deleted_id = format!("life/{epoch}/hard_deleted");
    assert!(recent.iter().any(|e| e.event_id == created_id));
    assert!(recent.iter().any(|e| e.event_id == deleted_id));

    // Drain to the durable journal.
    let n = crate::ops::drain_ops_once(&state).await.expect("ops drain");
    assert!(n >= 2, "drained {n}");

    // The journal holds them, readable with the SYSTEM key through the
    // in-process path...
    let mut hdrs = axum::http::HeaderMap::new();
    hdrs.insert(
        "stream-encryption-key",
        axum::http::HeaderValue::from_str(PRISMA_KEY).unwrap(),
    );
    let resp = crate::http::read_inner(
        state.clone(),
        crate::tenant::system_project().stream_ref("_ops_events"),
        crate::http::ReadParams::default(),
        hdrs,
        false,
        true,
        crate::http::SseSurface::Raw,
    )
    .await;
    assert_eq!(resp.status(), 200);
    let body = axum::body::to_bytes(resp.into_body(), 16 << 20)
        .await
        .unwrap();
    let events: Vec<crate::ops::OpsEvent> = serde_json::from_slice(&body).unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.event_id == created_id && e.event_type == "stream_created")
    );
    assert!(events.iter().any(|e| e.event_id == deleted_id));
    assert!(events.iter().all(|e| !e.cell.is_empty()), "cell stamped");

    // ...and NOT with a customer credential over HTTP.
    let (st, _, _) = hreq(addr, "GET", "/v1/stream/_ops_events", &ct, b"").await;
    assert_eq!(st, 403, "reserved stream refuses the public surface");

    // Operator surface answers.
    let (st, _, b) = hreq(addr, "GET", "/v1/debug/ops-events", &[], b"").await;
    assert_eq!(st, 200);
    let v: serde_json::Value = serde_json::from_slice(&b).unwrap();
    assert!(v["events"].as_array().unwrap().len() >= 2);
    engine_shutdown(&state).await;
}

/// §11/§13: mergeable snapshots reach `_ops_metrics`, the ops rollup
/// materializes raw + 1-minute tiers behind its own exactly-once
/// cursor, and the alert evaluator opens and resolves with durable
/// alert events.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn ops_metrics_and_alerts_flow() {
    let store = mem();
    let (state, _addr) = http_rig(store).await;
    let rollup =
        crate::rollup::UsageRollup::open(state.data_store.clone(), "opsflow", &state.config)
            .await
            .unwrap();
    install_rollup(&state, rollup).await;

    // Two snapshot emissions land in the same minute bucket.
    crate::ops::emit_metrics_once(&state).await.expect("emit 1");
    crate::ops::emit_metrics_once(&state).await.expect("emit 2");
    let mut total = 0;
    for _ in 0..20 {
        let n = crate::billing::ops_rollup_step(&state)
            .await
            .expect("ops rollup");
        total += n;
        if n == 0 {
            break;
        }
    }
    assert!(total >= 2, "rollup consumed {total} snapshots");
    let now = crate::shard::now_ms();
    let minute = now - now.rem_euclid(60_000);
    let m1 = state
        .rollup
        .get()
        .unwrap()
        .ops_m1("", minute)
        .await
        .or(state
            .rollup
            .get()
            .unwrap()
            .ops_m1("", minute - 60_000)
            .await)
        .expect("m1 aggregate exists");
    assert!(m1.samples >= 2, "both snapshots merged into one minute");
    assert!(m1.gauges_max.contains_key("open_engines"));

    // Alerts: force the read-meter backpressure rule by filling the
    // sealed queue beyond its cap, evaluate, then drain and re-evaluate.
    for i in 0..crate::billing::READ_SEALED_MAX_BATCHES + 2 {
        let id = crate::billing::BillingIdentity {
            container_id: format!("p{i}"),
        };
        state.billing.reads().meter(
            &id,
            crate::billing::RowDelta {
                read_operations: 1,
                ..Default::default()
            },
        );
        state.billing.reads().seal_if_aged(0);
    }
    let snap = crate::ops::collect_snapshot(&state);
    crate::ops::evaluate_alerts(&state, &snap).await;
    let open = state.runtime.ops.open_alerts();
    assert!(
        open.iter()
            .any(|a| a.fingerprint == "read_meter_backpressure"),
        "backpressure alert must open: {open:?}"
    );
    // Drain the queue (ledger works in this rig), re-evaluate: resolved.
    while !state.billing.reads().drain_sealed(64).is_empty() {}
    let snap2 = crate::ops::collect_snapshot(&state);
    crate::ops::evaluate_alerts(&state, &snap2).await;
    assert!(
        !state
            .runtime
            .ops
            .open_alerts()
            .iter()
            .any(|a| a.fingerprint == "read_meter_backpressure"),
        "alert must resolve once the queue drains"
    );
    // Both transitions are journaled.
    let recent = state.runtime.ops.recent(64);
    assert!(recent.iter().any(|e| e.event_type == "alert_opened"));
    assert!(recent.iter().any(|e| e.event_type == "alert_resolved"));
    engine_shutdown(&state).await;
}

/// §19.6 crash points not already pinned structurally: "emit succeeds,
/// ack lost" re-emits an IDENTICAL snapshot the rollup deduplicates to
/// zero, and §17.2's batching gate — a project's N streams drain as one
/// envelope a shard in ONE ledger append, and an idle drain appends nothing
/// at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn telemetry_crash_points_and_cost_gates() {
    // Month-sensitive on the REAL clock: hold the read side so the
    // clock-injecting tests cannot move billing months mid-assert.
    let _xr = crate::billing::billing_clock_lock().read().await;
    let (state, addr) = http_rig(mem()).await;
    let rollup = crate::rollup::UsageRollup::open(state.data_store.clone(), "p6", &state.config);
    install_rollup(&state, rollup.await.unwrap()).await;
    // Twelve streams of one project, one record each.
    for i in 0..12 {
        let name = format!("cg{i}");
        create_json_stream(addr, &name).await;
        post_record(addr, &name, Some("k"), br#"{"n":1}"#).await;
    }
    // §17.2: one envelope a shard for the project's twelve streams.
    let mut rows = Vec::new();
    for engine in state.shards.engines() {
        if let Some(usage) = project_row(&engine, "proj-test").await {
            rows.push((engine, usage));
        }
    }
    assert!(rows.len() < 12, "{} shards", rows.len());
    let n = crate::billing::drain_once(&state).await.unwrap();
    assert_eq!(n, rows.len(), "one batched drain covered every stream");
    // Idle: zero appends, zero PUTs of any kind.
    assert_eq!(crate::billing::drain_once(&state).await.unwrap(), 0);
    assert!(roll_up(&state).await >= n);
    let base = container_usage(addr, "proj-test").await;
    assert_eq!(
        base["ingestPayloadBytes"],
        12 * 7,
        r#"{{"n":1}} is 7 bytes"#
    );

    // CRASH POINT "emit ok, ack lost": re-emit the CURRENT snapshots with
    // their deterministic ids (exactly what a re-drain does when the ack
    // never landed), then re-consume. Numbers must not move.
    let mut again = Vec::new();
    for (engine, usage) in &rows {
        for snapshot in usage.snapshots(engine.home(), "proj-test", 0) {
            again.push(crate::billing::UsageEnvelope {
                v: 1,
                event_id: snapshot.deterministic_event_id(),
                event_time_ms: snapshot.storage_accounted_through_ms,
                emitted_ms: crate::shard::now_ms(),
                cell: "cell_test".into(),
                payload: crate::billing::UsagePayload::ShardProject(snapshot),
            });
        }
    }
    // Append the duplicates straight to the ledger via the system path.
    let mut hdrs = axum::http::HeaderMap::new();
    hdrs.insert(
        "stream-encryption-key",
        axum::http::HeaderValue::from_str(PRISMA_KEY).unwrap(),
    );
    hdrs.insert(
        "content-type",
        axum::http::HeaderValue::from_static("application/json"),
    );
    let r = crate::http::append_typed(
        state.clone(),
        crate::tenant::system_project().stream_ref("_usage"),
        hdrs,
        axum::body::Body::from(serde_json::to_vec(&again).unwrap()),
        None,
        None,
        None,
    )
    .await;
    assert!(r.is_ok());
    assert_eq!(roll_up(&state).await, again.len());
    let after = container_usage(addr, "proj-test").await;
    for f in ["ingestPayloadBytes", "ingestRecords", "storageByteSeconds"] {
        assert_eq!(
            after[f], base[f],
            "a re-emitted snapshot must apply as zero"
        );
    }
    engine_shutdown(&state).await;
}

/// Round-21 blocker 3: sealed read batches are DURABLE. They enter a
/// per-instance spool before the ledger sees them, survive a process
/// "crash" (the handle is dropped unclosed and the restart opens a second
/// one on the same store), and leave only after `_usage` acknowledged.
/// During a ledger outage the spool absorbs on disk while the accumulator
/// keeps rotating. The restart drains through its own handle: opening it
/// fences the dropped one, whose compactor closes it with "detected newer
/// DB client" at its next manifest poll (5 s in `telemetry_settings`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn read_batches_survive_crash_in_the_spool() {
    let store = mem();
    let (state, addr) = http_rig(store).await;
    let crashed =
        crate::billing::ReadSpool::open(state.data_store.clone(), "sp1", "inst", &state.config)
            .await
            .unwrap();
    let key = [("prisma-encryption-key", PRISMA_KEY)];
    create_json_stream(addr, "spool1").await;
    let (st, _, _) = preq(
        addr,
        "GET",
        "/v1/streams/spool1/records?routingKey=k",
        &key,
        b"",
    )
    .await;
    assert_eq!(st, 200);
    state.billing.reads().seal_if_aged(0);
    // Persist to the spool WITHOUT reaching the ledger: simulate the
    // pre-append half of a drain by spooling directly.
    let sealed = state.billing.reads().drain_sealed(16);
    assert_eq!(sealed.len(), 1);
    crashed.persist(&sealed[0]).await.unwrap();

    // "Crash": the process ends without closing its spool, and the fresh
    // handle its restart opens over the same store still has the batch.
    drop(crashed);
    let recovered =
        crate::billing::ReadSpool::open(state.data_store.clone(), "sp1", "inst", &state.config)
            .await
            .unwrap();
    let pending = recovered.pending(16).await.unwrap();
    assert_eq!(pending.len(), 1, "the sealed batch survived the crash");
    assert_eq!(pending[0].1.rows.len(), 1);
    assert_eq!(pending[0].1.rows[0].identity.container_id, "proj-test");
    assert_eq!(recovered.depth().await, 1, "the reopened ledger counts it");

    // The restart's drain emits from its spool and clears it after ack.
    install_read_spool(&state, recovered);
    let n = crate::billing::drain_once(&state).await.unwrap();
    assert!(n >= 1);
    assert_eq!(state.billing.read_spool().unwrap().depth().await, 0);
    engine_shutdown(&state).await;
}

/// Captures the `tracing::Level` of every event emitted on this thread.
struct DrainLevelLog {
    levels: std::sync::Arc<std::sync::Mutex<Vec<tracing::Level>>>,
    _guard: tracing::subscriber::DefaultGuard,
    _peer: tracing::Dispatch,
}

impl DrainLevelLog {
    fn capture() -> Self {
        use tracing_subscriber::layer::{Context, SubscriberExt};
        struct Layer(std::sync::Arc<std::sync::Mutex<Vec<tracing::Level>>>);
        impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Layer {
            fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
                self.0.lock().unwrap().push(*event.metadata().level());
            }
        }
        let peer = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::new());
        let levels = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let guard = tracing::subscriber::set_default(
            tracing_subscriber::registry().with(Layer(std::sync::Arc::clone(&levels))),
        );
        Self {
            levels,
            _guard: guard,
            _peer: peer,
        }
    }

    fn take(&self) -> Vec<tracing::Level> {
        std::mem::take(&mut *self.levels.lock().unwrap())
    }
}

/// `AppState::unsent_usage` reports `(0, false)` when clean, `(N, false)` for
/// dirty project rows, and `(_, true)` when a shard's rows are unreadable;
/// `drain_once` logs `ERROR` for an open-engine read error and `DEBUG` once closed.
#[tokio::test(crate = "crate::test_rt")]
async fn unsent_usage_and_emit_error_levels_reflect_shard_state() {
    use crate::billing::project_usage::{self, ProjectUsage};

    let store = mem();
    let (state, _addr) = http_rig(store.clone()).await;
    let engine = state
        .shards
        .resolve(&[0u8; 16], crate::shard_directory::Adoption::External)
        .await
        .unwrap();
    assert_eq!(state.unsent_usage().await, (0, false));

    let mut u = ProjectUsage::opened(1_000);
    u.stamp(1);
    for project in ["p1", "p2"] {
        engine
            .db
            .put(project_usage::key(engine.home(), project), u.encode())
            .await
            .unwrap();
    }
    let bad_key = project_usage::key(engine.home(), "corrupt");
    engine.db.put(&bad_key, b"{").await.unwrap();
    engine.db.flush().await.unwrap();
    engine_shutdown(&state).await;

    let (faulted, _fault_addr) = http_rig(store).await;
    let fault_engine = faulted
        .shards
        .resolve(&[0u8; 16], crate::shard_directory::Adoption::External)
        .await
        .unwrap();
    assert_eq!(faulted.unsent_usage().await, (0, true));

    let log = DrainLevelLog::capture();
    assert_eq!(crate::billing::drain_once(&faulted).await.unwrap(), 0);
    let open_levels = log.take();
    assert!(
        open_levels.contains(&tracing::Level::ERROR),
        "open-engine usage read error must log ERROR: {open_levels:?}"
    );

    fault_engine.db.delete(&bad_key).await.unwrap();
    fault_engine.db.flush().await.unwrap();
    assert_eq!(faulted.unsent_usage().await, (2, false));
    engine_shutdown(&faulted).await;

    // Closing an engine while `emit_shard_usage` is counting its inherited
    // streams hits `Err(error) if engine.is_closed()` and logs DEBUG only.
    let closed_store = mem();
    let (seed, _) = http_rig(closed_store.clone()).await;
    let seed_engine = seed
        .shards
        .resolve(&[0u8; 16], crate::shard_directory::Adoption::External)
        .await
        .unwrap();
    let (mark_k, mark_v) = project_usage::mark_row(1);
    seed_engine.db.put(&mark_k, &mark_v).await.unwrap();
    seed_engine.db.flush().await.unwrap();
    engine_shutdown(&seed).await;

    let (closing, _) = http_rig(closed_store).await;
    let close_engine = closing
        .shards
        .resolve(&[0u8; 16], crate::shard_directory::Adoption::External)
        .await
        .unwrap();
    let held = close_engine.test_hold_commit().await;
    let (resp, _rx) = tokio::sync::oneshot::channel();
    close_engine
        .try_seal_fence(crate::shard::SealFenceReq {
            hash: [1u8; 16],
            generation: 1,
            resp,
        })
        .unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while close_engine.queued_ops() > 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    assert_eq!(close_engine.queued_ops(), 0, "seal fence never dequeued");
    let _ = log.take();
    let close = async {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while close_engine.queued_ops() == 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        assert!(close_engine.queued_ops() > 0, "count op never queued");
        close_engine.begin_close();
        drop(held);
    };
    let (drained, ()) =
        futures_util::future::join(crate::billing::drain_once(&closing), close).await;
    assert_eq!(drained.unwrap(), 0);
    let closed_levels = log.take();
    assert!(
        !closed_levels.contains(&tracing::Level::ERROR)
            && closed_levels.contains(&tracing::Level::DEBUG),
        "closed-engine usage read error must log DEBUG only: {closed_levels:?}"
    );
    engine_shutdown(&closing).await;
}

/// `StreamDesc::meter_read_chunk` records both payload bytes and record count
/// with zero extra read operations.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn stream_desc_meter_read_chunk_records_payload_bytes_and_records() {
    let (state, addr) = http_rig(mem()).await;
    create_json_stream(addr, "chunk-meter").await;
    let sref = state.deployment.raw_adapter_sref("chunk-meter");
    let desc = super::billing_closure_debts::stored(&state, &sref).await;
    desc.meter_read_chunk(&state, 42, 3);
    state.billing.reads().seal_if_aged(0);
    let drained = state.billing.reads().drain_sealed(16);
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].rows.len(), 1);
    let row = &drained[0].rows[0];
    assert_eq!(
        (
            row.read_operations,
            row.read_records,
            row.read_payload_bytes
        ),
        (0, 3, 42)
    );
    engine_shutdown(&state).await;
}

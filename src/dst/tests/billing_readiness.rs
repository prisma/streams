//! Billing readiness follows the clap-resolved billing selectors (item 32).

use super::fixture_billing::stream_owned;
use super::fixture_cell::{
    CREATE, Cell, CellSpec, for_each, map_each, open_cell, padded, project, roll_up,
};
use super::fixture_http::{HttpRigOptions, engine_shutdown, http_rig_build, install_rollup};
use super::fixture_requests::hreq;
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;
use serde_json::Value;

/// `/health`'s status and body text.
async fn health(addr: std::net::SocketAddr) -> (u16, String) {
    let (status, _, body) = hreq(addr, "GET", "/health", &[], b"").await;
    (status, String::from_utf8_lossy(&body).into_owned())
}

/// The whole `/operator/billing.json` report.
async fn report(addr: std::net::SocketAddr) -> Value {
    let (status, _, body) = hreq(addr, "GET", "/operator/billing.json", &[], b"").await;
    assert_eq!(status, 200);
    serde_json::from_slice(&body).unwrap()
}

/// `/operator/billing.json`'s `mode` and `ready`.
async fn billing_report(addr: std::net::SocketAddr) -> (Value, Value) {
    let report = report(addr).await;
    (report["mode"].clone(), report["ready"].clone())
}

/// Item 32: `--billing-mode required` on argv alone. Boot already
/// enforced it; /health, the readiness report and the drain read a copy
/// of the environment and so reported `off`. With one reader, all three
/// stay closed until the read spool opens.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn argv_billing_mode_required_holds_readiness_until_the_spool_opens() {
    let options = HttpRigOptions {
        cli: |cli| cli.billing_mode = "required".into(),
        ..Default::default()
    };
    let rig = http_rig_build(mem(), RigRuntime::first(), options).await;
    assert_eq!(
        health(rig.addr).await,
        (
            503,
            "billing not ready (spool=false, rollup=true)".to_string()
        ),
        "argv --billing-mode required must gate /health until the spool opens"
    );
    let closed = (Value::from("required"), Value::from(false));
    assert_eq!(billing_report(rig.addr).await, closed);
    let refused = "read spool not open (BILLING_MODE=required refuses the memory-only path)";
    assert_eq!(
        crate::billing::drain_once(&rig.state).await,
        Err(refused.to_string())
    );
    crate::billing::open_read_spool(&rig.state).await.unwrap();
    assert_eq!(health(rig.addr).await, (200, "ok".to_string()));
    let ready = (Value::from("required"), Value::from(true));
    assert_eq!(billing_report(rig.addr).await, ready);
    rig.shutdown().await;
}

/// Item 32: `--rollup 1` on argv alone. A required-mode rollup owner is
/// not ready until its rollup database is installed; the environment
/// copy saw no ROLLUP and waived the check.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn argv_rollup_owner_is_unready_until_its_rollup_installs() {
    let options = HttpRigOptions {
        cli: |cli| {
            cli.billing_mode = "required".into();
            cli.rollup = "1".into();
        },
        ..Default::default()
    };
    let rig = http_rig_build(mem(), RigRuntime::first(), options).await;
    crate::billing::open_read_spool(&rig.state).await.unwrap();
    assert_eq!(
        health(rig.addr).await,
        (
            503,
            "billing not ready (spool=true, rollup=false)".to_string()
        ),
        "argv --rollup 1 must gate /health until the rollup installs"
    );
    let closed = (Value::from("required"), Value::from(false));
    assert_eq!(billing_report(rig.addr).await, closed);
    let store = rig.state.data_store.clone();
    let rollup = crate::rollup::UsageRollup::open(store, "", &rig.state.config)
        .await
        .unwrap();
    install_rollup(&rig.state, rollup).await;
    assert_eq!(health(rig.addr).await, (200, "ok".to_string()));
    let ready = (Value::from("required"), Value::from(true));
    assert_eq!(billing_report(rig.addr).await, ready);
    rig.shutdown().await;
}

/// `--path-prefix pp` on argv alone. The read spool took its prefix from a
/// copy of the environment and opened outside the prefix the stores and
/// the rollup use. With one reader it opens under the prefix.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn argv_path_prefix_places_the_read_spool_under_the_prefix() {
    use futures_util::TryStreamExt;
    let store = mem();
    let options = HttpRigOptions {
        cli: |cli| cli.path_prefix = Some("pp".into()),
        ..Default::default()
    };
    let rig = http_rig_build(store.clone(), RigRuntime::first(), options).await;
    crate::billing::open_read_spool(&rig.state).await.unwrap();
    let listed = store.list(None).try_collect::<Vec<_>>().await.unwrap();
    let spool: Vec<String> = listed
        .iter()
        .map(|object| object.location.to_string())
        .filter(|location| location.contains("telemetry/read-spool/"))
        .collect();
    assert!(!spool.is_empty(), "the open writes the spool's manifest");
    let outside: Vec<String> = spool
        .into_iter()
        .filter(|location| !location.starts_with("pp/telemetry/read-spool/solo/"))
        .collect();
    assert_eq!(outside, Vec::<String>::new());
    rig.shutdown().await;
}

/// Pin: with no --billing-mode anywhere the report shows clap's `off`
/// default and the instance is ready without a spool, as it always was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn default_billing_mode_reports_off_and_ready_without_a_spool() {
    let rig = http_rig_build(mem(), RigRuntime::first(), HttpRigOptions::default()).await;
    assert_eq!(health(rig.addr).await, (200, "ok".to_string()));
    let off = (Value::from("off"), Value::from(true));
    assert_eq!(billing_report(rig.addr).await, off);
    rig.shutdown().await;
}

/// Bug #7, C1 (edge record #93): the rollup report splits the monthly
/// artifact outbox. A pending row whose key or body does not decode is
/// never published, so `pendingArtifacts` never counted it and an operator
/// could not see it; the report now counts it as blocked, and the total.
/// `pendingArtifacts` keeps its value, and the other members theirs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_rollup_report_splits_pending_artifacts_by_publishability() {
    let rig = http_rig_build(mem(), RigRuntime::first(), HttpRigOptions::default()).await;
    let store = rig.state.data_store.clone();
    let rollup = crate::rollup::UsageRollup::open(store, "", &rig.state.config)
        .await
        .unwrap();
    for (key, body) in [
        ("artifact-pending/2026-07/p1", "{}"),
        ("artifact-pending/2026-07/p2", "{}"),
        ("artifact-pending/2026-07/not-json", "not json"),
        ("artifact-pending/2026-07", "{}"),
    ] {
        rollup.db.put(key, body).await.unwrap();
    }
    install_rollup(&rig.state, rollup).await;
    let rollup = report(rig.addr).await["rollup"].clone();
    let value = |member: &str| rollup[member].clone();
    let publishable = "rows the publisher publishes, as pendingArtifacts always counted";
    assert_eq!(value("pendingArtifacts"), Value::from(2), "{publishable}");
    let blocked = "rows the publisher skips because they do not decode";
    assert_eq!(
        value("pendingArtifactsBlockedCorrupt"),
        Value::from(2),
        "{blocked}"
    );
    let total = "pendingArtifactsTotal counts every pending row";
    assert_eq!(value("pendingArtifactsTotal"), Value::from(4), "{total}");
    assert_eq!(value("running"), Value::from(true));
    assert_eq!(value("lastApplyMs"), Value::from(0));
    assert_eq!(value("lastApplyAgeSecs"), Value::from(-1));
    assert_eq!(value("oldestUnclosedMonth"), Value::Null);
    assert_eq!(value("pendingCorrectionArtifacts"), Value::from(0));
    let stored = value("stored");
    assert!(
        stored["asOfMs"].as_i64().unwrap() > 0,
        "published at install"
    );
    let figures = ["projects", "totalBytes", "writtenBytes", "largest"].map(|m| stored[m].clone());
    let empty = [0, 0, 0].map(Value::from);
    assert_eq!(figures[..3], empty, "a rollup with no index rows");
    assert_eq!(figures[3], Value::Array(Vec::new()));
    let members: Vec<&str> = rollup
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        members,
        [
            "lastApplyAgeSecs",
            "lastApplyMs",
            "oldestUnclosedMonth",
            "pendingArtifacts",
            "pendingArtifactsBlockedCorrupt",
            "pendingArtifactsTotal",
            "pendingCorrectionArtifacts",
            "running",
            "stored",
        ]
    );
    rig.shutdown().await;
}

/// Stored-cap B3: the rollup a server opens publishes the stored index it
/// holds into admission's table as it installs, so a restarted server
/// admits by the figures its last life left; before that the table is
/// empty and undated.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_opened_rollup_publishes_the_stored_index_it_holds() {
    let rig = http_rig_build(mem(), RigRuntime::first(), HttpRigOptions::default()).await;
    let store = rig.state.data_store.clone();
    let earlier = crate::rollup::UsageRollup::open(store, "", &rig.state.config)
        .await
        .unwrap();
    let row = r#"{"bytes":100,"written":250}"#;
    earlier.db.put("stored/proj-a", row).await.unwrap();
    earlier.db.close().await.unwrap();
    let table = rig.state.quotas.stored_table();
    assert_eq!((table.figures(), table.published_ms()), (Vec::new(), 0));
    crate::billing::open_rollup(&rig.state, "").await.unwrap();
    assert!(rig.state.rollup.installed());
    let figure = crate::quota::stored::StoredFigure {
        project: crate::tenant::ProjectId::new("proj-a").unwrap(),
        bytes: 100,
        written: 250,
    };
    assert_eq!(table.figures(), [figure]);
    assert!(table.published_ms() > 0);
    rig.shutdown().await;
}

/// Project `i` creates `orders` and appends `records` records of about
/// 1 KiB to it.
async fn store(cell: &Cell, i: usize, records: usize) {
    let (st, _, _) = cell.call(i, "PUT", "/v1/streams/orders", CREATE).await;
    assert_eq!(st, 201, "{}", project(i));
    for _ in 0..records {
        let path = "/v1/streams/orders/records";
        let (st, _, b) = cell.call(i, "POST", path, &padded(1024)).await;
        assert_eq!(st, 200, "{}: {}", project(i), String::from_utf8_lossy(&b));
    }
}

/// What project `i`'s `orders` stores now, as its tail has it.
async fn owned_now(cell: &Cell, i: usize) -> (usize, u64) {
    let tenant = crate::tenant::ProjectId::new(&project(i)).unwrap();
    let orders = tenant.stream_ref("orders");
    (i, stream_owned(&cell.state, &orders).await)
}

/// Stored-cap B3 (edge record #157): the rollup step
/// publishes each project's stored bytes, as the ledger's pages moved
/// them, into the table admission reads, and the report states that
/// table: its projects, both totals, when, and the ten that wrote the
/// most, largest first. Twelve projects of one cell store different
/// volumes and delete nothing: each wrote what it stores, which is what
/// its stream's tail says it owns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_rollup_report_states_the_stored_figures_admission_holds() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let cell = open_cell(CellSpec::open(12)).await;
    for_each(cell.projects, |i| store(&cell, i, i + 1)).await;
    roll_up(&cell.state).await;
    let owned = map_each(cell.projects, |i| owned_now(&cell, i)).await;
    assert!(owned[0] > 0 && owned[11] > owned[0], "{owned:?}");
    let mut ranked: Vec<(u64, String)> =
        (0..cell.projects).map(|i| (owned[i], project(i))).collect();
    ranked.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    let table = cell.state.quotas.stored_table();
    let rollup = cell.state.rollup.get().unwrap();
    let report = serde_json::to_value(rollup.readiness(0, 0, table).await).unwrap();
    let stored = &report["stored"];
    let listed = |e: &Value| {
        let bytes = |m: &str| e[m].as_u64().unwrap();
        (
            e["project"].as_str().unwrap().to_owned(),
            bytes("storedBytes"),
            bytes("writtenBytes"),
        )
    };
    let largest: Vec<_> = stored["largest"]
        .as_array()
        .unwrap()
        .iter()
        .map(listed)
        .collect();
    let want: Vec<_> = ranked[..10]
        .iter()
        .map(|(b, p)| (p.clone(), *b, *b))
        .collect();
    assert_eq!(largest, want, "the ten that wrote the most, largest first");
    let total: u64 = owned.iter().sum();
    let totals = ["projects", "totalBytes", "writtenBytes", "asOfMs"].map(|m| stored[m].clone());
    let want = [12, total, total].map(Value::from);
    assert_eq!(totals[..3], want, "projects, totalBytes, writtenBytes");
    assert_eq!(totals[3], Value::from(table.published_ms()));
    engine_shutdown(&cell.state).await;
}

/// Under shadow or enforce, `/health` and `/readyz` hold an instance unready until every auth feed
/// has published its first snapshot, naming each feed still missing (review item 6); under `off`
/// the feeds are not read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn readiness_waits_for_every_auth_feed_under_shadow() {
    let svc = std::sync::Arc::new(
        crate::auth::AuthService::new(
            crate::auth::AuthMode::Shadow,
            "https://auth.prisma.io".into(),
            "test-cell",
        )
        .unwrap(),
    );
    let options = HttpRigOptions {
        auth_service: Some(svc.clone()),
        ..Default::default()
    };
    let rig = http_rig_build(mem(), RigRuntime::first(), options).await;
    let missing = |feeds: &str| (503, format!("auth feeds not yet published: {feeds}"));
    assert_eq!(health(rig.addr).await, missing("jwks, policies, grants"));
    let now = crate::shard::now_ms() / 1000;
    svc.publish_jwks(crate::auth::JwksSnapshot {
        keys: std::collections::HashMap::new(),
        fetched_at_unix: now,
        feed_version: 1,
    })
    .unwrap();
    assert_eq!(health(rig.addr).await, missing("policies, grants"));
    svc.publish_policies(crate::project_policy::PolicySnapshot {
        projects: std::collections::HashMap::new(),
        fetched_at_unix: now,
        feed_version: 1,
    })
    .unwrap();
    let (status, _, body) = hreq(rig.addr, "GET", "/readyz", &[], b"").await;
    let readyz = (status, String::from_utf8_lossy(&body).into_owned());
    assert_eq!(readyz, missing("grants"), "/readyz answers as /health");
    svc.publish_grants(crate::project_policy::GrantSnapshot {
        credentials: std::collections::HashMap::new(),
        fetched_at_unix: now,
        feed_version: 1,
    })
    .unwrap();
    assert_eq!(health(rig.addr).await, (200, "ok".to_string()));
    engine_shutdown(&rig.state).await;
}

/// A drain round that fills `_usage`'s append is followed at once by another,
/// so a shard whose rows pass one round's bound is drained within one tick.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn drain_usage_rounds_catch_up_past_one_full_round() {
    use crate::billing::project_usage::{self, ProjectUsage};
    let _clock = crate::billing::billing_clock_lock().read().await;
    let rig = http_rig_build(mem(), RigRuntime::first(), HttpRigOptions::default()).await;
    let json = [("content-type", "application/json")];
    let created = hreq(rig.addr, "PUT", "/v1/stream/catchup", &json, b"").await;
    assert_eq!(created.0, 201);
    let sref = rig.state.deployment.raw_adapter_sref("catchup");
    let desc = super::billing_closure_debts::stored(&rig.state, &sref).await;
    let engine = super::billing_closure_debts::engine_of(&rig.state, &desc, 0).await;
    let now = crate::billing::billing_now_ms();
    for n in 1..=520 {
        let mut usage = ProjectUsage::opened(now);
        usage.stamp(n);
        let key = project_usage::key(engine.home(), &format!("many-{n}"));
        engine.db.put(&key, usage.encode()).await.unwrap();
    }
    // The drain sends durable rows alone.
    engine.db.flush().await.unwrap();
    let rounds = crate::billing::telemetry_loop::drain_usage_rounds(&rig.state, || false).await;
    assert_eq!(rounds, 2, "a full round is followed by another");
    assert_eq!(rig.state.billing.usage_acks().through(engine.home()), 520);
    rig.shutdown().await;
}

/// Pins `internal_segment_close` inside the `http` mutation owner's test slice
/// so replacing the handler with `Default::default()` (`200 OK`) is caught.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn internal_segment_close_refuses_missing_target_headers() {
    let rig = http_rig_build(mem(), RigRuntime::first(), HttpRigOptions::default()).await;
    let (status, _, _) = hreq(
        rig.addr,
        "POST",
        "/v1/internal/segment-close/missing?seg_id=0",
        &[],
        b"",
    )
    .await;
    assert_eq!(status, 401);
    rig.shutdown().await;
}

/// Edge change #330: `telemetry_loop::sweep_if_ready` skips outbox/debt sweeps
/// while a fleet node awaits its first published ring view, and resumes
/// sweeping once a view is published.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn outbox_sweep_skips_while_awaiting_fleet_view() {
    let options = HttpRigOptions {
        instance: Some("solo".into()),
        fleet_store: Some(mem()),
        ..Default::default()
    };
    let rig = http_rig_build(mem(), RigRuntime::first(), options).await;
    assert!(rig.state.ownership.awaits_view());
    crate::billing::telemetry_loop::sweep_if_ready(&rig.state).await;
    assert_eq!(
        rig.state.billing.next_sweep_cycle(),
        0,
        "sweep_if_ready must not invoke sweep_owned_outboxes while viewless"
    );
    rig.state.ownership.set_ring_active(vec!["solo".into()]);
    assert!(!rig.state.ownership.awaits_view());
    crate::billing::telemetry_loop::sweep_if_ready(&rig.state).await;
    assert_eq!(
        rig.state.billing.next_sweep_cycle(),
        2,
        "sweep_if_ready must run sweep_owned_outboxes once a ring view is published"
    );
    rig.shutdown().await;
}

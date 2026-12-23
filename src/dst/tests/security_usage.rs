//! Usage authorization: a container's totals answer for every stream it has.
use super::fixture_auth::{auth_rig, rig_append, rig_bearer, rig_create};
use super::fixture_http::{engine_shutdown, install_rollup};
use super::fixture_requests::preq;
use crate::project_policy::{CredentialGrant, CredentialStatus, GrantSnapshot};
use crate::tenant::{ProjectId, Scope, ScopeSet, StreamGrant};
use std::sync::Arc;
use std::time::Duration;

const PROJECT: &str = "proj-usage";
const USAGE_READ: &str = "streams.usage.read";

/// Grant version 2 of the rig's two credentials: `c-full` holds every
/// scope over every name, `c-pfx` only usage.read over the names under
/// "a". Returns a bearer for each.
fn bearers(svc: &crate::auth::AuthService) -> (String, String) {
    let all = Scope::ALL.map(Scope::as_str).join(" ");
    let under_a = crate::tenant::normalize_prefix_set(&["a"]).unwrap();
    let grants = [
        ("c-full", all.as_str(), StreamGrant::All),
        ("c-pfx", USAGE_READ, StreamGrant::Prefixes(under_a.into())),
    ];
    let credentials = grants.into_iter().map(|(cred, scopes, grant)| {
        let credential = CredentialGrant {
            credential_id: Arc::from(cred),
            project_id: ProjectId::new(PROJECT).unwrap(),
            grant_version: 2,
            status: CredentialStatus::Active,
            scopes: ScopeSet::parse(scopes).0,
            grant,
            expires_at: None,
        };
        (Arc::from(cred), credential)
    });
    svc.publish_grants(GrantSnapshot {
        credentials: credentials.collect(),
        fetched_at_unix: crate::shard::now_ms() / 1000,
        feed_version: 2,
    })
    .unwrap();
    (
        rig_bearer(PROJECT, "c-full", &all, 2),
        rig_bearer(PROJECT, "c-pfx", USAGE_READ, 2),
    )
}

/// Create the JSON stream `name` and append `records` records to it.
async fn stream_with(addr: std::net::SocketAddr, bearer: &str, name: &str, records: usize) {
    rig_create(addr, name, bearer).await;
    for n in 0..records {
        let body = format!(r#"{{"n":{n}}}"#);
        assert_eq!(rig_append(addr, name, bearer, &body).await, 200, "{name}");
    }
}

/// Drain the meters into `_usage` and roll the ledger up to its end.
async fn roll_up(state: &Arc<crate::http::AppState>) {
    state.billing.reads().seal_if_aged(0);
    for _ in 0..100 {
        if crate::billing::drain_once(state).await.unwrap() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for _ in 0..50 {
        if crate::billing::rollup_step(state).await.unwrap() == 0 {
            break;
        }
    }
}

/// GET a usage path as `bearer`: its status and JSON body.
async fn usage(addr: std::net::SocketAddr, bearer: &str, path: &str) -> (u16, serde_json::Value) {
    let (st, _, body) = preq(addr, "GET", path, &[("authorization", bearer)], b"").await;
    (st, serde_json::from_slice(&body).unwrap_or_default())
}

/// Project usage totals need an unrestricted effective stream grant as
/// well as `streams.usage.read` (owner decision, second external review):
/// `c-pfx`, limited to names under "a", could subtract a/mine's usage from
/// the project total and learn b/secret's. Red before: 200 with the
/// project's totals. Now 403 `prefix_denied` with no usage in the body,
/// while `c-full` still reads the totals.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn project_usage_totals_need_an_unrestricted_stream_grant() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let (svc, state, addr) = auth_rig(PROJECT, &["c-full", "c-pfx"], None).await;
    let rollup = crate::rollup::UsageRollup::open(state.data_store.clone(), "", &state.config)
        .await
        .unwrap();
    install_rollup(&state, rollup).await;
    let (full, pfx) = bearers(&svc);
    stream_with(addr, &full, "a/mine", 1).await;
    stream_with(addr, &full, "b/secret", 3).await;
    roll_up(&state).await;

    let totals = format!("/v1/containers/{}/usage", PROJECT);
    let (st, body) = usage(addr, &pfx, &totals).await;
    assert_eq!(
        (st, &body["error"]["code"]),
        (403, &"prefix_denied".into()),
        "{body}"
    );
    assert!(body.get("ingestRecords").is_none(), "{body}");
    let (st, body) = usage(addr, &full, &totals).await;
    assert_eq!(st, 200, "{body}");
    assert_eq!(body["ingestRecords"].as_u64(), Some(4), "{body}");
    engine_shutdown(&state).await;
}

/// A month is four ASCII digits, a dash and two: a signed field ("2026-+9",
/// "+026-09", "-026-09") parsed as a number and answered a zero row (200).
/// Now the usage route answers 400 `invalid_month`, as for "2026-13".
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_signed_month_is_refused_on_the_usage_route() {
    let (svc, state, addr) = auth_rig(PROJECT, &["c-full", "c-pfx"], None).await;
    let rollup = crate::rollup::UsageRollup::open(state.data_store.clone(), "", &state.config)
        .await
        .unwrap();
    install_rollup(&state, rollup).await;
    let (full, _) = bearers(&svc);
    stream_with(addr, &full, "a/mine", 0).await;
    let route = format!("/v1/containers/{PROJECT}/usage");
    for month in ["2026-+9", "+026-09", "-026-09", "2026-13"] {
        let (st, body) = usage(addr, &full, &format!("{route}?month={month}")).await;
        assert_eq!(
            (st, &body["error"]["code"]),
            (400, &"invalid_month".into()),
            "{route}?month={month}: {body}"
        );
    }
    engine_shutdown(&state).await;
}

/// `/v1/debug/load` sums `seal_fence_entries` across open shard engines.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn debug_load_sums_seal_fence_entries() {
    let (state, addr) = super::fixture_http::http_rig(super::fixture_storage::mem()).await;
    let engine = state
        .shards
        .resolve(&[0u8; 16], crate::shard_directory::Adoption::External)
        .await
        .unwrap();
    let (resp, rx) = tokio::sync::oneshot::channel();
    engine
        .try_seal_fence(crate::shard::SealFenceReq {
            hash: [0xAB; 16],
            generation: 7,
            resp,
        })
        .unwrap();
    rx.await.unwrap().unwrap();
    let (st, _, b) = preq(addr, "GET", "/v1/debug/load", &[], b"").await;
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    let doc: serde_json::Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(doc["cardinality"]["seal_fence_entries"].as_u64(), Some(1));
    assert_eq!(
        doc["cardinality"]["seal_fence_max_generation"].as_u64(),
        Some(7)
    );
    engine_shutdown(&state).await;
}

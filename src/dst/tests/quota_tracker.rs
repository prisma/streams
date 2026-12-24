//! The project tracker's size is the instance's `CONTAINER_TRACKER_MAX`
//! (tuning item 3b): an instance booted with a larger tracker admits more
//! distinct projects than the default 32,768 before it refuses one
//! `container_tracker_capacity`.

use super::fixture_http::{HttpRigOptions, http_rig_build};
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;

/// A verified principal of project `proj-<i>` with no quotas of its own.
fn principal(i: usize) -> crate::auth::RequestPrincipal {
    crate::auth::RequestPrincipal {
        project_id: crate::tenant::ProjectId::new(&format!("proj-{i}")).unwrap(),
        quotas: crate::project_policy::ProjectQuotas::default(),
        kind: crate::project_policy::ContainerKind::Streams,
        credential_id: format!("c-{i}").into(),
        ownership_version: 1,
        grant_version: 1,
        scopes: crate::tenant::ScopeSet::default(),
        grant: crate::tenant::StreamGrant::All,
        expires_at: i64::MAX,
    }
}

/// Booted with `CONTAINER_TRACKER_MAX=65536`, project admission tracks
/// 40,000 distinct projects at once, each still holding its admission:
/// every one is admitted and the tracker holds exactly 40,000 entries.
/// At the default, project 32,769 was refused `container_tracker_capacity`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_larger_tracker_admits_more_projects_than_the_default() {
    let options = HttpRigOptions {
        cli: |cli| cli.project_tracker_max = 65_536,
        ..Default::default()
    };
    let rig = http_rig_build(mem(), RigRuntime::first(), options).await;
    let mut held = Vec::with_capacity(40_000);
    let mut refused = Vec::new();
    for i in 0..40_000 {
        match crate::product::project_admission(&rig.state, Some(&principal(i))) {
            Ok(guard) => held.push(guard),
            Err(response) => refused.push((i, response.status().as_u16())),
        }
    }
    assert_eq!(
        refused.first(),
        None,
        "the first refused project and its status"
    );
    assert_eq!((held.len(), rig.state.quotas.stats().0), (40_000, 40_000));
    rig.shutdown().await;
}

/// An enforce-mode instance with `streams` project 0 and `queues` project 1.
async fn enforce_pair_node(
    store: std::sync::Arc<dyn object_store::ObjectStore>,
    instance: &str,
    runtime: RigRuntime,
) -> (std::sync::Arc<crate::http::AppState>, std::net::SocketAddr) {
    use super::fixture_cell::{cell_keys, credential, grant, policy, project};
    use crate::project_policy::{ContainerKind, GrantSnapshot, PolicySnapshot, ProjectQuotas};
    let now = crate::shard::now_ms() / 1000;
    let svc = std::sync::Arc::new(
        crate::auth::AuthService::new(
            crate::auth::AuthMode::Enforce,
            "https://auth.prisma.io".into(),
            "test-cell",
        )
        .unwrap(),
    );
    svc.publish_jwks(cell_keys(now)).unwrap();
    let mut q_policy = policy(1, ProjectQuotas::default());
    q_policy.kind = ContainerKind::Queues;
    let policies = std::collections::HashMap::from([
        (
            crate::tenant::ProjectId::new(&project(0)).unwrap(),
            policy(0, ProjectQuotas::default()),
        ),
        (
            crate::tenant::ProjectId::new(&project(1)).unwrap(),
            q_policy,
        ),
    ]);
    svc.publish_policies(PolicySnapshot {
        projects: policies,
        fetched_at_unix: now,
        feed_version: 1,
    })
    .unwrap();
    let grants = std::collections::HashMap::from([
        (std::sync::Arc::from(credential(0).as_str()), grant(0, 1)),
        (std::sync::Arc::from(credential(1).as_str()), grant(1, 1)),
    ]);
    svc.publish_grants(GrantSnapshot {
        credentials: grants,
        fetched_at_unix: now,
        feed_version: 1,
    })
    .unwrap();
    let options = HttpRigOptions {
        instance: Some(instance.to_string()),
        auth_service: Some(svc),
        cli: |cli| cli.project_tracker_max = 2,
        ..Default::default()
    };
    http_rig_build(store, runtime, options).await.parts()
}

async fn run_queue_roundtrip(addr: std::net::SocketAddr, headers: &[(&str, &str)]) {
    use super::fixture_requests::preq;
    let (st, h, body) = preq(addr, "PUT", "/v1/queues/jobs", headers, b"").await;
    assert_eq!(
        (st, h.get("streams-forwarded-to").map(String::as_str)),
        (201, Some("inst-b")),
        "queue create: {}",
        String::from_utf8_lossy(&body)
    );
    let (st, h, body) = preq(
        addr,
        "POST",
        "/v1/queues/jobs/messages",
        headers,
        br#"{"body":{"n":7}}"#,
    )
    .await;
    assert_eq!(
        (st, h.get("streams-forwarded-to").map(String::as_str)),
        (201, Some("inst-b")),
        "queue send: {}",
        String::from_utf8_lossy(&body)
    );
    let (st, h, body) = preq(
        addr,
        "POST",
        "/v1/queues/jobs/groups/default:claim",
        headers,
        br#"{"max":1}"#,
    )
    .await;
    assert_eq!(
        (st, h.get("streams-forwarded-to").map(String::as_str)),
        (200, Some("inst-b")),
        "queue claim: {}",
        String::from_utf8_lossy(&body)
    );
    let claimed: serde_json::Value = serde_json::from_slice(&body).expect("claimed");
    let token = claimed["messages"][0]["token"].as_str().expect("token");
    let settle = format!(r#"{{"ops":[{{"token":"{token}","op":"ack"}}]}}"#);
    let (st, h, body) = preq(
        addr,
        "POST",
        "/v1/queues/jobs/groups/default:settle",
        headers,
        settle.as_bytes(),
    )
    .await;
    assert_eq!(
        (st, h.get("streams-forwarded-to").map(String::as_str)),
        (200, Some("inst-b")),
        "queue settle: {}",
        String::from_utf8_lossy(&body)
    );
}

/// **Forwarded stream appends/reads and queue operations admit and track their
/// project only at the owning instance (edge #285).** Project 0 (streams) and
/// project 1 (queues) send creates, appends, reads, queue sends, claims, and
/// settles to non-owner `inst-a`: every request succeeds via `inst-b`
/// (`Streams-Forwarded-To: inst-b`), `inst-a` tracks 0 projects, and `inst-b`
/// tracks both (2).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn forwarded_stream_and_queue_ops_track_projects_at_the_owner_only() {
    use super::fixture_cell::{CREATE, Token};
    use super::fixture_requests::{PRISMA_KEY, preq};
    let store = mem();
    let (a, addr_a) = enforce_pair_node(store.clone(), "inst-a", RigRuntime::first()).await;
    let (b, addr_b) = enforce_pair_node(store, "inst-b", RigRuntime::incarnation(1)).await;
    for s in [&a, &b] {
        s.ownership
            .set_ring_active(vec!["inst-a".into(), "inst-b".into()]);
        s.ownership.set_override("00", "inst-b");
        s.ownership.set_override("", "inst-b");
    }
    a.peer.set_peer("inst-b", &format!("http://{addr_b}"));

    let s_bearer = Token::of(0).bearer();
    let s_hdr = [
        ("authorization", s_bearer.as_str()),
        ("prisma-encryption-key", PRISMA_KEY),
    ];
    let (st, h, body) = preq(addr_a, "PUT", "/v1/streams/orders", &s_hdr, CREATE).await;
    assert_eq!(
        (st, h.get("streams-forwarded-to").map(String::as_str)),
        (201, Some("inst-b")),
        "stream create: {}",
        String::from_utf8_lossy(&body)
    );
    let (st, h, body) = preq(
        addr_a,
        "POST",
        "/v1/streams/orders/records",
        &s_hdr,
        br#"{"k":1}"#,
    )
    .await;
    assert_eq!(
        (st, h.get("streams-forwarded-to").map(String::as_str)),
        (200, Some("inst-b")),
        "stream append: {}",
        String::from_utf8_lossy(&body)
    );
    let (st, h, body) = preq(addr_a, "GET", "/v1/streams/orders/records", &s_hdr, b"").await;
    assert_eq!(
        (st, h.get("streams-forwarded-to").map(String::as_str)),
        (200, Some("inst-b")),
        "stream read: {}",
        String::from_utf8_lossy(&body)
    );

    let q_bearer = Token::of(1).bearer();
    let q_hdr = [
        ("authorization", q_bearer.as_str()),
        ("prisma-encryption-key", PRISMA_KEY),
    ];
    run_queue_roundtrip(addr_a, &q_hdr).await;

    assert_eq!(
        (a.quotas.stats().0, b.quotas.stats().0),
        (0, 2),
        "non-owner tracks 0 projects; owner tracks both"
    );
    super::fixture_http::engine_shutdown(&a).await;
    super::fixture_http::engine_shutdown(&b).await;
}

async fn install_split_to_shard_zero(
    a: &crate::http::AppState,
    b: &crate::http::AppState,
    spl_ref: &crate::tenant::TenantStreamRef,
) {
    let seg0_route = crate::crypto::RouteHash::for_stream(spl_ref).0;
    let seg1_route = (1u8..=255)
        .map(|k| [k; 16])
        .find(|r| a.shards.prefix_for(r) == "0")
        .expect("a non-zero route hash on shard 0");
    b.registry
        .cas_update(spl_ref, |desc| {
            let mut map = crate::segmap::SegmentMap::initial("", desc.created_ms);
            map.split(
                0,
                u64::MAX / 2,
                0,
                seg0_route,
                seg1_route,
                desc.created_ms + 1,
            )
            .unwrap();
            desc.segments = Some(map);
            true
        })
        .await
        .unwrap();
    a.registry.invalidate(spl_ref);
}

/// **Pre-admission non-owner deferral preserves deleted streams (`404`),
/// queue-on-stream refusals (`409 queue_via_queue_routes`), and split streams
/// with a locally owned segment.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn non_owner_skips_deleted_queue_and_locally_owned_split_streams() {
    use super::fixture_cell::{CREATE, Token};
    use super::fixture_requests::{PRISMA_KEY, preq};
    let store = mem();
    let (a, addr_a) = enforce_pair_node(store.clone(), "inst-a", RigRuntime::first()).await;
    let (b, addr_b) = enforce_pair_node(store, "inst-b", RigRuntime::incarnation(1)).await;
    let two = crate::config::validation::InitialShards::new(2)
        .unwrap()
        .topology(1 << 20);
    for s in [&a, &b] {
        let now = s.runtime.clock.monotonic();
        assert!(s.shards.install(two.shards.clone(), None, now));
        s.ownership
            .set_ring_active(vec!["inst-a".into(), "inst-b".into()]);
        s.ownership.set_override("0", "inst-a");
        s.ownership.set_override("1", "inst-b");
    }
    a.peer.set_peer("inst-b", &format!("http://{addr_b}"));

    let p0 = crate::tenant::ProjectId::new(&super::fixture_cell::project(0)).unwrap();
    let p1 = crate::tenant::ProjectId::new(&super::fixture_cell::project(1)).unwrap();
    let pick_for_b = |proj: &crate::tenant::ProjectId, stem: &str| -> String {
        (0..64)
            .map(|i| format!("{stem}-{i}"))
            .find(|n| {
                let sref = proj.stream_ref(n);
                b.shards
                    .prefix_for(&crate::crypto::RouteHash::for_stream(&sref).0)
                    == "1"
            })
            .expect("a stream name hashing to shard 1")
    };
    let (s_name, q_name, split_name) = (
        pick_for_b(&p0, "del"),
        pick_for_b(&p1, "q"),
        pick_for_b(&p0, "spl"),
    );
    let (s_bearer, q_bearer) = (Token::of(0).bearer(), Token::of(1).bearer());
    let s_hdr = [
        ("authorization", s_bearer.as_str()),
        ("prisma-encryption-key", PRISMA_KEY),
    ];
    let s_opt = [s_hdr[0], s_hdr[1], ("streams-forwarded", "opt-out")];
    let q_hdr = [
        ("authorization", q_bearer.as_str()),
        ("prisma-encryption-key", PRISMA_KEY),
    ];
    let q_opt = [q_hdr[0], q_hdr[1], ("streams-forwarded", "opt-out")];

    let del_url = format!("/v1/streams/{s_name}");
    assert_eq!(preq(addr_b, "PUT", &del_url, &s_hdr, CREATE).await.0, 201);
    assert_eq!(preq(addr_b, "DELETE", &del_url, &s_hdr, b"").await.0, 204);
    let (st, _, body) = preq(addr_a, "GET", &format!("{del_url}/records"), &s_opt, b"").await;
    assert_eq!(st, 404, "deleted: {}", String::from_utf8_lossy(&body));

    let q_url = format!("/v1/queues/{q_name}");
    assert_eq!(preq(addr_b, "PUT", &q_url, &q_hdr, b"").await.0, 201);
    let (st, _, body) = preq(
        addr_a,
        "GET",
        &format!("/v1/streams/{q_name}/records"),
        &q_opt,
        b"",
    )
    .await;
    let err: serde_json::Value = serde_json::from_slice(&body).expect("json");
    assert_eq!(
        (st, err["error"]["code"].as_str()),
        (409, Some("queue_via_queue_routes"))
    );

    let spl_url = format!("/v1/streams/{split_name}");
    assert_eq!(preq(addr_b, "PUT", &spl_url, &s_hdr, CREATE).await.0, 201);
    install_split_to_shard_zero(&a, &b, &p0.stream_ref(&split_name)).await;
    let rk_high = (0..1000)
        .map(|i| format!("rk-{i}"))
        .find(|k| crate::registry::StreamDesc::key_point(k) >= u64::MAX / 2)
        .expect("routing key in upper half");
    let spl_opt = [
        s_hdr[0],
        s_hdr[1],
        ("prisma-routing-key", rk_high.as_str()),
        ("streams-forwarded", "opt-out"),
    ];
    let (st, h, body) = preq(
        addr_a,
        "POST",
        &format!("{spl_url}/records"),
        &spl_opt,
        br#"{"local":true}"#,
    )
    .await;
    assert_eq!(
        (st, h.get("streams-forwarded-to")),
        (200, None),
        "local split seg: {}",
        String::from_utf8_lossy(&body)
    );
    assert_consumer_routes_refused_early(addr_a, &spl_url, &s_hdr).await;
    super::fixture_http::engine_shutdown(&a).await;
    super::fixture_http::engine_shutdown(&b).await;
}

/// Consumer rows stay on the root shard, so owning a child segment does not
/// exempt consumer routes from early `409 not_stream_owner` refusal before
/// project admission. Omitting `prisma-encryption-key` distinguishes early
/// `foreign_stream_op` refusal (`409 not_stream_owner`) from post-admission
/// handler rejection (`400 missing_encryption_key`).
async fn assert_consumer_routes_refused_early(
    addr: std::net::SocketAddr,
    stream_url: &str,
    headers: &[(&str, &str)],
) {
    let opt = [headers[0], ("streams-forwarded", "opt-out")];
    for method in ["PUT", "GET", "DELETE"] {
        let (st, _, body) = super::fixture_requests::preq(
            addr,
            method,
            &format!("{stream_url}/consumers/w"),
            &opt,
            if method == "PUT" {
                &b"{}"[..]
            } else {
                &b""[..]
            },
        )
        .await;
        let err: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            (st, err["error"]["code"].as_str()),
            (409, Some("not_stream_owner")),
            "{method} consumer on child-segment owner must be refused early: {err}"
        );
    }
}

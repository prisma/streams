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
    b.peer.set_peer("inst-a", &format!("http://{addr_a}"));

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
    b.peer.set_peer("inst-a", &format!("http://{addr_a}"));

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
    assert_split_final_seal_completes_on_child_owner(addr_b, &spl_url, &s_hdr, &rk_high).await;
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

/// Final-bearing `:seal` targeting a non-root child segment on `inst-a` must
/// complete (`200 OK`) when submitted to root owner `inst-b` instead of
/// ping-ponging `409 not_stream_owner` between root and child owners.
async fn assert_split_final_seal_completes_on_child_owner(
    root_addr: std::net::SocketAddr,
    stream_url: &str,
    headers: &[(&str, &str)],
    rk_high: &str,
) {
    let body = format!(r#"{{"final":{{"done":true}},"routingKey":"{rk_high}"}}"#);
    let (st, _, resp) = super::fixture_requests::preq(
        root_addr,
        "POST",
        &format!("{stream_url}:seal"),
        headers,
        body.as_bytes(),
    )
    .await;
    let sealed: serde_json::Value = serde_json::from_slice(&resp).expect("json");
    assert_eq!(
        (st, sealed["sealed"].as_bool()),
        (200, Some(true)),
        "split-stream final-bearing :seal must complete on child owner: {sealed}"
    );
}

const KEY_2_B64: &str = "AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI";

async fn two_shard_enforce_pair(
    store: std::sync::Arc<dyn object_store::ObjectStore>,
) -> (
    std::sync::Arc<crate::http::AppState>,
    std::net::SocketAddr,
    std::sync::Arc<crate::http::AppState>,
    std::net::SocketAddr,
) {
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
    b.peer.set_peer("inst-a", &format!("http://{addr_a}"));
    (a, addr_a, b, addr_b)
}

fn stream_for_shard_1(
    b: &crate::http::AppState,
    proj: &crate::tenant::ProjectId,
    stem: &str,
) -> String {
    (0..128)
        .map(|i| format!("{stem}-{i}"))
        .find(|n| {
            let sref = proj.stream_ref(n);
            b.shards
                .prefix_for(&crate::crypto::RouteHash::for_stream(&sref).0)
                == "1"
        })
        .expect("a stream name hashing to shard 1")
}

/// Regression test for Jepsen Incident 1 (Part 1 + Part 2): deleting a stream
/// through a non-owning peer must route to the owner (invalidating the owner's
/// cache and tracking zero project entries on the non-owner) so an immediate
/// recreate with either a different key (was `403 wrong_key`) or the same key
/// (was zombie `200 OK` + G1 data loss after 30 s) creates a fresh durable
/// incarnation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn cross_node_delete_then_recreate_with_new_and_same_key_creates_fresh_durable_incarnation() {
    use super::fixture_cell::{CREATE, Token};
    use super::fixture_requests::{PRISMA_KEY, preq};
    let store = mem();
    let (a, addr_a, b, addr_b) = two_shard_enforce_pair(store).await;
    let p0 = crate::tenant::ProjectId::new(&super::fixture_cell::project(0)).unwrap();
    let name = stream_for_shard_1(&b, &p0, "del-recreate");
    let sref = p0.stream_ref(&name);
    let url = format!("/v1/streams/{name}");
    let bearer = Token::of(0).bearer();
    let hdr_k1 = [
        ("authorization", bearer.as_str()),
        ("prisma-encryption-key", PRISMA_KEY),
    ];
    let hdr_k2 = [
        ("authorization", bearer.as_str()),
        ("prisma-encryption-key", KEY_2_B64),
    ];

    // Incarnation 1 (KEY_1) cached hot on owner inst-b.
    assert_eq!(preq(addr_b, "PUT", &url, &hdr_k1, CREATE).await.0, 201);
    let e1 = b.registry.get(&sref).await.unwrap().unwrap().epoch();
    assert_eq!(
        preq(
            addr_b,
            "POST",
            &format!("{url}/records"),
            &hdr_k1,
            br#"{"gen":1}"#
        )
        .await
        .0,
        200
    );
    assert_eq!(
        preq(addr_b, "GET", &format!("{url}/records"), &hdr_k1, b"")
            .await
            .0,
        200
    );

    // Delete via non-owner inst-a -> must forward to inst-b and not track project on inst-a.
    let (st, h, body) = preq(addr_a, "DELETE", &url, &hdr_k1, b"").await;
    assert_eq!(
        (st, h.get("streams-forwarded-to").map(String::as_str)),
        (204, Some("inst-b")),
        "DELETE on non-owner must forward to inst-b: {}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(a.quotas.stats().0, 0, "non-owner must not track project");

    // Sub-case A: Immediate recreate with KEY_2 on inst-b (was 403 wrong_key!).
    let (st, _, body) = preq(addr_b, "PUT", &url, &hdr_k2, CREATE).await;
    assert_eq!(
        st,
        201,
        "recreate with new key after cross-node delete must return 201: {}",
        String::from_utf8_lossy(&body)
    );
    let e2 = b.registry.get(&sref).await.unwrap().unwrap().epoch();
    assert_ne!(e2, e1, "recreate must mint a fresh epoch");
    assert_eq!(
        preq(
            addr_b,
            "POST",
            &format!("{url}/records"),
            &hdr_k2,
            br#"{"gen":2}"#
        )
        .await
        .0,
        200
    );

    // Sub-case B: Delete via non-owner inst-a, then immediate recreate with SAME KEY_2.
    assert_eq!(preq(addr_a, "DELETE", &url, &hdr_k2, b"").await.0, 204);
    let (st, _, body) = preq(addr_b, "PUT", &url, &hdr_k2, CREATE).await;
    assert_eq!(
        st,
        201,
        "recreate with same key after cross-node delete must return 201 (not zombie 200): {}",
        String::from_utf8_lossy(&body)
    );
    let e3 = b.registry.get(&sref).await.unwrap().unwrap().epoch();
    assert_ne!(e3, e2, "same-key recreate must mint a fresh epoch");
    assert_eq!(
        preq(
            addr_b,
            "POST",
            &format!("{url}/records"),
            &hdr_k2,
            br#"{"gen":3}"#
        )
        .await
        .0,
        200
    );
    b.registry.expire_cache_for_tests(&sref);
    let (st, _, body) = preq(addr_b, "GET", &format!("{url}/records"), &hdr_k2, b"").await;
    assert_eq!(st, 200, "post-recreate append must survive cache expiry");
    let got: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let want: serde_json::Value = serde_json::from_str(r#"[{"gen":3}]"#).unwrap();
    assert_eq!(got, want, "must read only gen 3 with zero gen 2 leakage");

    super::fixture_http::engine_shutdown(&a).await;
    super::fixture_http::engine_shutdown(&b).await;
}

/// Edge change #328: opted-out non-owner `DELETE`, `:seal`, and `GET` metadata
/// answer `409 not_stream_owner` (`retryable: true`, `Retry-After: 1`,
/// `Streams-Replay-To`) before project admission without mutating S3, and raw
/// opted-out `DELETE` answers `409 not_ring_owner` + `Streams-Replay-To`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn opted_out_non_owner_lifecycle_ops_answer_409_replay_to_without_mutating_store() {
    use super::fixture_cell::{CREATE, Token};
    use super::fixture_http::http_rig_named;
    use super::fixture_requests::{PRISMA_KEY, hreq, preq};
    let store = mem();
    let (a, addr_a, b, addr_b) = two_shard_enforce_pair(store.clone()).await;
    let p0 = crate::tenant::ProjectId::new(&super::fixture_cell::project(0)).unwrap();
    let name = stream_for_shard_1(&b, &p0, "optout-life");
    let sref = p0.stream_ref(&name);
    let url = format!("/v1/streams/{name}");
    let bearer = Token::of(0).bearer();
    let hdr = [
        ("authorization", bearer.as_str()),
        ("prisma-encryption-key", PRISMA_KEY),
    ];
    let opt = [hdr[0], ("streams-forwarded", "opt-out")];

    assert_eq!(preq(addr_b, "PUT", &url, &hdr, CREATE).await.0, 201);
    for (method, path) in [
        ("GET", url.clone()),
        ("POST", format!("{url}:seal")),
        ("DELETE", url.clone()),
    ] {
        let (st, h, body) = preq(addr_a, method, &path, &opt, b"").await;
        let err: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
        assert_eq!(
            (
                st,
                err["error"]["code"].as_str(),
                err["error"]["retryable"].as_bool(),
                h.get("streams-replay-to").map(String::as_str),
                h.get("retry-after").map(String::as_str),
            ),
            (
                409,
                Some("not_stream_owner"),
                Some(true),
                Some("inst-b"),
                Some("1"),
            ),
            "{method} {path} on opted-out non-owner must answer 409 not_stream_owner: {err}"
        );
    }
    assert_eq!(a.quotas.stats().0, 0, "non-owner must not track project");
    b.registry.invalidate(&sref);
    let stored = b.registry.get(&sref).await.unwrap().unwrap();
    assert!(
        !stored.deleted && !stored.sealed,
        "store must stay untouched"
    );

    // Forwarded :seal and GET metadata on non-owner inst-a reach owner inst-b cleanly.
    let (st, h, body) = preq(addr_a, "POST", &format!("{url}:seal"), &hdr, b"").await;
    assert_eq!(
        (st, h.get("streams-forwarded-to").map(String::as_str)),
        (200, Some("inst-b")),
        "forwarded seal: {}",
        String::from_utf8_lossy(&body)
    );
    let (st, h, body) = preq(addr_a, "GET", &url, &hdr, b"").await;
    let meta: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        (
            st,
            h.get("streams-forwarded-to").map(String::as_str),
            meta["sealed"].as_bool()
        ),
        (200, Some("inst-b"), Some(true))
    );

    // Raw DELETE on opted-out non-owner answers 409 not_ring_owner + Streams-Replay-To.
    let raw_store = mem();
    let (ra, raddr_a) = http_rig_named(raw_store.clone(), "inst-a").await;
    let (rb, raddr_b) = http_rig_named(raw_store, "inst-b").await;
    for s in [&ra, &rb] {
        s.ownership
            .set_ring_active(vec!["inst-a".into(), "inst-b".into()]);
        s.ownership.set_override("", "inst-b");
    }
    let ct = ("content-type", "application/json");
    assert_eq!(
        hreq(raddr_b, "PUT", "/v1/stream/raw-del", &[ct], b"")
            .await
            .0,
        201
    );
    let (st, h, body) = hreq(
        raddr_a,
        "DELETE",
        "/v1/stream/raw-del",
        &[("streams-forwarded", "opt-out")],
        b"",
    )
    .await;
    assert_eq!(
        (st, h.get("streams-replay-to").map(String::as_str)),
        (409, Some("inst-b")),
        "raw DELETE on non-owner must answer 409: {}",
        String::from_utf8_lossy(&body)
    );

    super::fixture_http::engine_shutdown(&a).await;
    super::fixture_http::engine_shutdown(&b).await;
    super::fixture_http::engine_shutdown(&ra).await;
    super::fixture_http::engine_shutdown(&rb).await;
}

/// Regression test for Part 1 (`Registry::get_revalidated`): even when a node's
/// `DescriptorCache` holds a fresh (<30 s) live descriptor from before a shard
/// handoff or external tombstone in S3, `PUT /v1/streams/{name}` and raw
/// `PUT /v1/stream/{name}` revalidate via `If-None-Match` and recreate cleanly
/// instead of returning stale `403 wrong_key` or zombie `200 OK`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn put_create_revalidates_cached_live_descriptor_after_remote_tombstone() {
    use super::fixture_cell::{CREATE, Token};
    use super::fixture_requests::{PRISMA_KEY, preq};
    let store = mem();
    let (a, _addr_a, b, addr_b) = two_shard_enforce_pair(store.clone()).await;
    let p0 = crate::tenant::ProjectId::new(&super::fixture_cell::project(0)).unwrap();
    let name = stream_for_shard_1(&b, &p0, "reval-create");
    let sref = p0.stream_ref(&name);
    let url = format!("/v1/streams/{name}");
    let bearer = Token::of(0).bearer();
    let hdr_k1 = [
        ("authorization", bearer.as_str()),
        ("prisma-encryption-key", PRISMA_KEY),
    ];
    let hdr_k2 = [
        ("authorization", bearer.as_str()),
        ("prisma-encryption-key", KEY_2_B64),
    ];

    assert_eq!(preq(addr_b, "PUT", &url, &hdr_k1, CREATE).await.0, 201);
    let e1 = b.registry.get(&sref).await.unwrap().unwrap().epoch();
    // Unchanged live stream idempotent PUT returns 200 OK.
    assert_eq!(preq(addr_b, "PUT", &url, &hdr_k1, CREATE).await.0, 200);

    // Tombstone directly in S3 via peer `a.registry` (simulating pre-handoff owner delete),
    // leaving inst-b's DescriptorCache hot with live E_1!
    assert!(
        a.registry
            .cas_update(&sref, |d| {
                d.deleted = true;
                true
            })
            .await
            .unwrap()
    );

    // Different-key recreate must revalidate and return 201 Created (was 403 wrong_key).
    let (st, _, body) = preq(addr_b, "PUT", &url, &hdr_k2, CREATE).await;
    assert_eq!(
        st,
        201,
        "different-key PUT must revalidate stale cache and return 201: {}",
        String::from_utf8_lossy(&body)
    );
    let e2 = b.registry.get(&sref).await.unwrap().unwrap().epoch();
    assert_ne!(e2, e1);

    // External tombstone again + same-key recreate must return 201 Created (was zombie 200).
    assert!(
        a.registry
            .cas_update(&sref, |d| {
                d.deleted = true;
                true
            })
            .await
            .unwrap()
    );
    let (st, _, body) = preq(addr_b, "PUT", &url, &hdr_k2, CREATE).await;
    assert_eq!(
        st,
        201,
        "same-key PUT must revalidate stale cache and return 201: {}",
        String::from_utf8_lossy(&body)
    );
    let e3 = b.registry.get(&sref).await.unwrap().unwrap().epoch();
    assert_ne!(e3, e2);

    super::fixture_http::engine_shutdown(&a).await;
    super::fixture_http::engine_shutdown(&b).await;
}

/// Edge change #330: while a fleet node awaits its first published ring view,
/// `product::ownership::admit` refuses every valid non-reserved stream route
/// with `503 temporarily_unavailable` (`Retry-After: 1`) without admitting or
/// tracking the project, while letting unrecognized paths, unresolved methods,
/// and reserved streams pass through to their own `404`/`405`/`403` refusals.
/// Once a view is known, `foreign_queue_tenant` also refuses non-owner queue
/// requests in `Off` mode (without a principal).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn viewless_product_admit_guards_valid_routes_only_and_foreign_queue_routes_in_off_mode() {
    use axum::http::Method;
    let options = HttpRigOptions {
        instance: Some("inst-a".into()),
        fleet_store: Some(mem()),
        ..Default::default()
    };
    let rig = http_rig_build(mem(), RigRuntime::first(), options).await;
    assert!(rig.state.ownership.awaits_view());
    let p = principal(0);

    // Valid non-reserved stream route is refused 503 with Retry-After: 1,
    // without admitting or tracking the project.
    let Err(err) = crate::product::ownership::admit(&rig.state, Some(&p), &Method::GET, "s1").await
    else {
        panic!("viewless valid route must refuse 503");
    };
    assert_eq!(err.status().as_u16(), 503);
    assert_eq!(
        err.headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok()),
        Some("1")
    );
    assert_eq!(rig.state.quotas.stats().0, 0, "project must not be tracked");

    // Unrecognized path, unresolved method on valid route, and reserved stream
    // must NOT be intercepted as 503 by the viewless guard.
    for (method, path) in [
        (Method::GET, ".."),
        (Method::PATCH, "s1"),
        (Method::GET, "_usage"),
        (Method::POST, "_usage/records"),
    ] {
        let guard = crate::product::ownership::admit(&rig.state, Some(&p), &method, path)
            .await
            .expect("invalid/unresolved/reserved route must bypass viewless 503");
        drop(guard);
    }

    // Publish a 2-shard ring view and verify `foreign_queue_tenant` refuses
    // non-owner queues without requiring an enforce-mode principal.
    let two = crate::config::validation::InitialShards::new(2)
        .unwrap()
        .topology(1 << 20);
    let now = rig.state.runtime.clock.monotonic();
    assert!(rig.state.shards.install(two.shards, None, now));
    rig.state
        .ownership
        .set_ring_active(vec!["inst-a".into(), "inst-b".into()]);
    rig.state.ownership.set_override("0", "inst-a");
    rig.state.ownership.set_override("1", "inst-b");
    assert!(!rig.state.ownership.awaits_view());

    let tenant = rig.state.deployment.deployment_tenant();
    let foreign_q = stream_for_shard_1(&rig.state, tenant, "off-q");
    let refused = crate::product::ownership::foreign_queue_tenant(&rig.state, tenant, &foreign_q)
        .expect("foreign queue on shard 1 must refuse 409");
    assert_eq!(refused.status().as_u16(), 409);
    assert_eq!(
        refused
            .headers()
            .get("streams-replay-to")
            .and_then(|v| v.to_str().ok()),
        Some("inst-b")
    );
    let local_q = (0..128)
        .map(|i| format!("local-q-{i}"))
        .find(|n| {
            let sref = tenant.stream_ref(n);
            rig.state
                .shards
                .prefix_for(&crate::crypto::RouteHash::for_stream(&sref).0)
                == "0"
        })
        .expect("queue hashing to shard 0");
    assert!(
        crate::product::ownership::foreign_queue_tenant(&rig.state, tenant, &local_q).is_none()
    );

    rig.shutdown().await;
}

fn split_with_routes(
    base: &crate::registry::PersistedDescriptor,
    name: String,
    left: [u8; 16],
    right: [u8; 16],
) -> crate::registry::StreamDesc {
    let mut p = base.clone();
    p.name = name;
    let mut map = crate::segmap::SegmentMap::initial("", 1);
    let _ = map
        .split(0, crate::segmap::KEYSPACE_END / 2, 1, left, right, 2)
        .unwrap();
    p.segments = Some(map);
    crate::registry::StreamDesc::try_from(p).unwrap()
}

async fn holdoff_rig() -> (
    std::sync::Arc<crate::http::AppState>,
    Vec<String>,
    crate::registry::PersistedDescriptor,
) {
    use crate::config::validation::InitialShards;
    use crate::crypto::RouteHash;
    let mem = super::fixture_storage::mem;
    let opts = HttpRigOptions {
        instance: Some("inst-a".into()),
        fleet_store: Some(mem()),
        ..Default::default()
    };
    let s = http_rig_build(mem(), RigRuntime::first(), opts).await.state;
    let two = InitialShards::new(2).unwrap().topology(1 << 20);
    assert!(
        s.shards
            .install(two.shards, None, s.runtime.clock.monotonic())
    );
    s.ownership.set_ring_active(vec!["inst-a".into()]);
    let t = s.deployment.deployment_tenant();
    let on_0: Vec<String> = (0..128)
        .map(|i| format!("own0-{i}"))
        .filter(|n| {
            s.shards
                .prefix_for(&RouteHash::for_stream(&t.stream_ref(n)).0)
                == "0"
        })
        .take(3)
        .collect();
    let mut base = crate::sse::feed::tests::test_desc(&on_0[0]).to_persisted();
    base.project_id = t.clone();
    let (mut qd, mut dd) = (base.clone(), base.clone());
    qd.name = on_0[1].clone();
    qd.content_type = crate::native_queue::QUEUE_CONTENT_TYPE.into();
    (dd.name, dd.deleted) = (on_0[2].clone(), true);
    for d in [base.clone(), qd, dd] {
        let _ = s.registry.create(d).await.unwrap();
    }
    for n in &on_0 {
        let _ = s.registry.get(&t.stream_ref(n)).await.unwrap();
    }
    let _ = s
        .shards
        .resolve_leaf("0", crate::shard_directory::Adoption::External)
        .await
        .unwrap();
    (s, on_0, base)
}

/// Edge change #331: local holdoff/closing gates `:seal`, queue tenant routes,
/// and live split-stream segments while `resolve_live_reval` checks S3 and
/// Off/Shadow foreign `:seal` routes `409 not_stream_owner`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn holdoff_gates_local_seal_queue_and_split_segments_and_resolve_live_reval_checks_s3() {
    use crate::product::ownership as own;
    use axum::http::Method;
    let (state, on_0, base) = holdoff_rig().await;
    let t = state.deployment.deployment_tenant();
    let (s0, q0, dead) = (&on_0[0], &on_0[1], &on_0[2]);
    let s1 = stream_for_shard_1(&state, t, "par1");
    let (sref, qref, dref) = (t.stream_ref(s0), t.stream_ref(q0), t.stream_ref(dead));
    assert_eq!(own::seal_unavailable_here(&state, &sref), None);
    assert!(own::foreign_queue_tenant(&state, t, q0).is_none());
    assert!(own::resolve_live_reval(&state, &sref).await.is_ok());
    let dead_err = own::resolve_live_reval(&state, &dref).await.unwrap_err();
    assert_eq!(dead_err.status().as_u16(), 404);

    let _ = state.shards.retire(
        "0",
        crate::shard_directory::RetirementReason::OwnershipMoved,
        |_, _| true,
    );
    let mut tries = 0;
    while state.shards.unavailable_here("0") == Some(("shard_closing", 1)) && tries < 40 {
        tries += 1;
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(own::seal_unavailable_here(&state, &sref).is_some_and(|s| s >= 2));
    assert_eq!(own::seal_unavailable_here(&state, &qref), None);
    assert_eq!(own::seal_unavailable_here(&state, &dref), None);
    assert_eq!(
        own::foreign_queue_tenant(&state, t, q0).map(|r| r.status().as_u16()),
        Some(503)
    );
    let (sp, rp) = (format!("{s0}:seal"), format!("{s0}/records"));
    for (m, p, want) in [
        (Method::POST, sp.as_str(), Some(503)),
        (Method::POST, "_usage:seal", None),
        (Method::GET, rp.as_str(), None),
    ] {
        let got = own::foreign_stream_op(&state, None, &m, p)
            .await
            .map(|r| r.status().as_u16());
        assert_eq!(got, want);
    }
    let d_live0 = split_with_routes(&base, s1, [0x01; 16], [0x02; 16]);
    let d_live1 = split_with_routes(&base, s0.clone(), [0x81; 16], [0x82; 16]);
    assert!(own::local_segments_unavailable(&state, &d_live0).is_some_and(|s| s >= 2));
    assert_eq!(own::local_segments_unavailable(&state, &d_live1), None);

    state
        .ownership
        .set_view(vec!["remote-peer".into()], std::collections::HashMap::new());
    let f = own::foreign_stream_op(&state, None, &Method::POST, &sp).await;
    assert_eq!(f.map(|r| r.status().as_u16()), Some(409));
    super::fixture_http::engine_shutdown(&state).await;
}

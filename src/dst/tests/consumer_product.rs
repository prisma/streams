//! Durable-cursor stream consumers (layout 10): one row a consumer in the
//! stream's root shard, written by `PUT`, read by `GET`, deleted by `DELETE`.

use super::fixture_failpoints::gap_lock;
use super::fixture_http::{engine_shutdown, http_rig};
use super::fixture_requests::{PRISMA_KEY, create_json_stream, post_record, preq};
use super::fixture_storage::mem;
use std::net::SocketAddr;

const KEY: [(&str, &str); 1] = [("prisma-encryption-key", PRISMA_KEY)];

/// `method` on consumer `path` with `body`: the status and the JSON answer.
async fn consumer(
    addr: SocketAddr,
    method: &str,
    path: &str,
    body: &[u8],
) -> (u16, serde_json::Value) {
    let path = format!("/v1/streams/{path}");
    let (st, _, b) = preq(addr, method, &path, &KEY, body).await;
    (st, serde_json::from_slice(&b).unwrap_or_default())
}

/// One page of at most `max_bytes` of `name`'s key `rk` from `cursor`: its
/// records' `n` and the next cursor.
async fn page(
    addr: SocketAddr,
    name: &str,
    rk: &str,
    cursor: &str,
    max_bytes: usize,
) -> (Vec<u64>, String) {
    let path =
        format!("/v1/streams/{name}/records?routingKey={rk}&cursor={cursor}&maxBytes={max_bytes}");
    let (st, h, b) = preq(addr, "GET", &path, &KEY, b"").await;
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    let records: Vec<serde_json::Value> = serde_json::from_slice(&b).unwrap();
    let numbers = records.iter().map(|r| r["n"].as_u64().unwrap()).collect();
    (numbers, h["prisma-next-cursor"].clone())
}

/// `n` records of key `rk` on `name`, each most of a smallest page (4 KiB).
async fn numbered(addr: SocketAddr, name: &str, rk: &str, n: u64) {
    for i in 0..n {
        let body = serde_json::json!({"n": i, "pad": "x".repeat(3000)}).to_string();
        post_record(addr, name, Some(rk), body.as_bytes()).await;
    }
}

/// The consumer answer's error code.
fn code(answer: &serde_json::Value) -> &str {
    answer["error"]["code"].as_str().unwrap_or_default()
}

/// A consumer is one durable row: a first `PUT` creates it at the beginning,
/// a `PUT` of a read's cursor checkpoints it unconditionally, an omitted
/// field keeps its stored value, `GET` returns it, the next page starts
/// after the checkpoint, and `DELETE` removes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_consumer_checkpoints_a_read_cursor_and_resumes_after_it() {
    let (state, addr) = http_rig(mem()).await;
    create_json_stream(addr, "cc").await;
    numbered(addr, "cc", "k", 4).await;
    let path = "cc/consumers/work";
    let (st, made) = consumer(addr, "PUT", path, b"").await;
    assert_eq!(st, 201, "{made}");
    let at = made["updatedAt"].as_i64().unwrap();
    assert!(at > 0);
    let begins = serde_json::json!({
        "name": "work", "cursor": "beginning", "routingKey": null, "updatedAt": at,
    });
    assert_eq!(made, begins);
    assert_eq!(consumer(addr, "GET", path, b"").await, (200, begins));

    let (first, next) = page(addr, "cc", "k", "beginning", 1).await;
    assert_eq!(first, [0]);
    let put = serde_json::json!({"cursor": next, "routingKey": "k"}).to_string();
    let (st, moved) = consumer(addr, "PUT", path, put.as_bytes()).await;
    assert_eq!((st, &moved["cursor"]), (200, &put_value(&put)["cursor"]));
    assert_eq!(moved["routingKey"], "k");
    assert!(moved["updatedAt"].as_i64().unwrap() >= at);
    let (_, got) = consumer(addr, "GET", path, b"").await;
    assert_eq!(got, moved, "GET returns the durable checkpoint");
    let resumed = page(addr, "cc", "k", got["cursor"].as_str().unwrap(), 1 << 20).await;
    assert_eq!(resumed.0, [1, 2, 3]);

    let (st, kept) = consumer(addr, "PUT", path, b"{}").await;
    assert_eq!((st, &kept["cursor"]), (200, &moved["cursor"]));
    assert_eq!(kept["routingKey"], "k", "an omitted field keeps its value");
    let (st, back) = consumer(addr, "PUT", path, br#"{"cursor":"beginning"}"#).await;
    assert_eq!((st, &back["cursor"]), (200, &"beginning".into()));

    assert_eq!(consumer(addr, "DELETE", path, b"").await.0, 204);
    let (st, gone) = consumer(addr, "GET", path, b"").await;
    assert_eq!((st, code(&gone)), (404, "consumer_not_found"));
    let (st, gone) = consumer(addr, "DELETE", path, b"").await;
    assert_eq!((st, code(&gone)), (404, "consumer_not_found"));
    engine_shutdown(&state).await;
}

fn put_value(body: &str) -> serde_json::Value {
    serde_json::from_str(body).unwrap()
}

/// A checkpoint names a position of this stream: a cursor of another stream,
/// of another token kind, edited, or of another routing key than the
/// consumer's is refused, and the stored checkpoint stays as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_consumer_refuses_a_cursor_that_is_not_its_own() {
    let (state, addr) = http_rig(mem()).await;
    for name in ["mine", "theirs"] {
        create_json_stream(addr, name).await;
        numbered(addr, name, "k", 2).await;
    }
    let path = "mine/consumers/w";
    let (_, mine) = page(addr, "mine", "k", "beginning", 1).await;
    let (_, theirs) = page(addr, "theirs", "k", "beginning", 1).await;
    let put = serde_json::json!({"cursor": mine, "routingKey": "k"}).to_string();
    let (st, stored) = consumer(addr, "PUT", path, put.as_bytes()).await;
    assert_eq!(st, 201, "{stored}");
    let mut edited = mine.clone().into_bytes();
    edited[70] = if edited[70] == b'A' { b'B' } else { b'A' };
    let edited = String::from_utf8(edited).unwrap();
    for (cursor, routing_key) in [
        (theirs.as_str(), None),
        (edited.as_str(), None),
        ("now", None),
        ("", None),
        ("0000000000000000_0000000000000001", None),
        (mine.as_str(), Some("other")),
    ] {
        let mut body = serde_json::json!({"cursor": cursor});
        if let Some(rk) = routing_key {
            body["routingKey"] = rk.into();
        }
        let (st, refused) = consumer(addr, "PUT", path, body.to_string().as_bytes()).await;
        assert_eq!((st, code(&refused)), (400, "invalid_cursor"), "{body}");
    }
    // The stored cursor is of key "k": another routing key alone cannot take it.
    let (st, refused) = consumer(addr, "PUT", path, br#"{"routingKey":"other"}"#).await;
    assert_eq!((st, code(&refused)), (400, "invalid_cursor"));
    for body in [&br#"{"visibilityTimeoutMs":5}"#[..], b"[]", b"{"] {
        let (st, refused) = consumer(addr, "PUT", path, body).await;
        assert_eq!((st, code(&refused)), (400, "invalid_config"));
    }
    let other_key = [(
        "prisma-encryption-key",
        "CAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAg",
    )];
    for method in ["PUT", "GET", "DELETE"] {
        let url = "/v1/streams/mine/consumers/w";
        let (st, _, b) = preq(addr, method, url, &other_key, b"").await;
        let refused = serde_json::from_slice(&b).unwrap();
        assert_eq!((st, code(&refused)), (403, "wrong_key"), "{method}");
    }
    let long = serde_json::json!({"routingKey": "r".repeat(1025)}).to_string();
    let (st, refused) = consumer(addr, "PUT", path, long.as_bytes()).await;
    assert_eq!((st, code(&refused)), (400, "invalid_routing_key"));
    let max_rk = format!(r#"{{"routingKey":"{}"}}"#, "r".repeat(1024));
    let (st, _) = consumer(addr, "PUT", "mine/consumers/maxrk", max_rk.as_bytes()).await;
    assert_eq!(st, 201, "a 1024-byte routing key is within MAX_ROUTING_KEY");
    assert_eq!(consumer(addr, "GET", path, b"").await, (200, stored));
    engine_shutdown(&state).await;
}

/// Eight creations of one consumer at once make it once, and every one of
/// them answers after its row is durable. The leases, settles and group
/// waits of the consumers before layout 10 are gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_consumer_is_created_once_and_leases_nothing() {
    let (state, addr) = http_rig(mem()).await;
    create_json_stream(addr, "once").await;
    let path = "once/consumers/w";
    let puts = (0..8).map(|_| consumer(addr, "PUT", path, b"{}"));
    let mut statuses: Vec<u16> = futures_util::future::join_all(puts)
        .await
        .iter()
        .map(|(st, _)| *st)
        .collect();
    statuses.sort_unstable();
    assert_eq!(statuses, [200, 200, 200, 200, 200, 200, 200, 201]);
    for verb in ["pull", "settle"] {
        let (st, refused) = consumer(addr, "POST", &format!("{path}:{verb}"), b"{}").await;
        assert_eq!((st, code(&refused)), (405, "method_not_allowed"), "{verb}");
    }
    let project = state.deployment.deployment_tenant().as_str().to_owned();
    let wait = format!("/v1/containers/{project}/live:wait");
    let body = format!(
        r#"{{"subs":[{{"id":"g","kind":"group","stream":"once","key":"{PRISMA_KEY}","group":"w"}}]}}"#
    );
    let (st, _, b) = preq(addr, "POST", &wait, &[], body.as_bytes()).await;
    let refused: serde_json::Value = serde_json::from_slice(&b).unwrap();
    assert_eq!((st, code(&refused)), (400, "invalid_request"), "{refused}");
    // An unavailable failure on a closed shard is reported retryable.
    for engine in state.shards.engines() {
        engine.begin_close();
    }
    let (st, unavail) = consumer(addr, "PUT", path, b"{}").await;
    assert_eq!(
        (st, unavail["error"]["retryable"].as_bool()),
        (503, Some(true)),
        "closed-shard consumer PUT must be retryable: {unavail}"
    );
    engine_shutdown(&state).await;
}

/// A deleted stream's consumers are not its replacement's: a stream made
/// again under the name has none, though the old row is not purged yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_replaced_streams_consumer_is_not_the_replacements() {
    let (state, addr) = http_rig(mem()).await;
    create_json_stream(addr, "again").await;
    let path = "again/consumers/w";
    assert_eq!(consumer(addr, "PUT", path, b"{}").await.0, 201);
    let (st, _, _) = preq(addr, "DELETE", "/v1/streams/again", &KEY, b"").await;
    assert_eq!(st, 204);
    let (st, gone) = consumer(addr, "GET", path, b"").await;
    assert_eq!(
        (st, code(&gone)),
        (404, "not_found"),
        "a tombstoned stream refuses consumer reads before recreation"
    );
    create_json_stream(addr, "again").await;
    let (st, missing) = consumer(addr, "GET", path, b"").await;
    assert_eq!((st, code(&missing)), (404, "consumer_not_found"));
    let (st, missing) = consumer(addr, "DELETE", path, b"").await;
    assert_eq!((st, code(&missing)), (404, "consumer_not_found"));
    assert_eq!(consumer(addr, "PUT", path, b"{}").await.0, 201);
    engine_shutdown(&state).await;
}

/// A consumer reads each key across a split: its checkpoint names the
/// segment it stopped in, stays in the root shard, and the next page
/// continues in the successor, every record once and in key order. The row
/// survives a restart of the cell.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn product_consumer_drains_lineage_across_split() {
    let _l = gap_lock().lock().await;
    let store = mem();
    let (state, addr) = http_rig(store.clone()).await;
    create_json_stream(addr, "cl").await;
    numbered(addr, "cl", "ga", 3).await;
    let path = "cl/consumers/w";
    let (before, cursor) = page(addr, "cl", "ga", "beginning", 1 << 20).await;
    let checkpoint = |cursor: &str| serde_json::json!({"cursor": cursor, "routingKey": "ga"});
    let body = checkpoint(&cursor).to_string();
    assert_eq!(consumer(addr, "PUT", path, body.as_bytes()).await.0, 201);
    let sref = state.deployment.raw_adapter_sref("cl");
    assert!(crate::scaler3::execute_split(&state, &sref, 0, 1 << 63).await);
    for n in 3..6 {
        let body = format!("{{\"n\":{n}}}");
        post_record(addr, "cl", Some("ga"), body.as_bytes()).await;
    }
    let mut got = before;
    for _ in 0..8 {
        let (_, row) = consumer(addr, "GET", path, b"").await;
        let (records, next) = page(addr, "cl", "ga", row["cursor"].as_str().unwrap(), 1).await;
        got.extend(records);
        let body = checkpoint(&next).to_string();
        assert_eq!(consumer(addr, "PUT", path, body.as_bytes()).await.0, 200);
    }
    assert_eq!(got, [0, 1, 2, 3, 4, 5]);
    let (_, last) = consumer(addr, "GET", path, b"").await;
    engine_shutdown(&state).await;
    let (state, addr) = http_rig(store).await;
    assert_eq!(consumer(addr, "GET", path, b"").await, (200, last));
    engine_shutdown(&state).await;
}

/// `ConsumerService` enforces project match, consumer scope, and stream grant
/// directly, preserving `AuthError` on scope/grant denials.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn consumer_service_enforces_access_and_preserves_auth_error() {
    use crate::application::consumer::{ConsumerAccess, ConsumerRequest, ConsumerService};
    use crate::auth::RequestPrincipal;
    use crate::project_policy::{ContainerKind, ProjectQuotas};
    use crate::tenant::{CanonicalPrefix, ProjectId, ScopeSet, StreamGrant};

    let (state, addr) = http_rig(mem()).await;
    create_json_stream(addr, "guarded").await;
    let sref = state.deployment.raw_adapter_sref("guarded");
    let service = ConsumerService {
        registry: state.registry.clone(),
        shards: state.shards.clone(),
    };
    let make = |project: ProjectId, scopes: ScopeSet, grant: StreamGrant| RequestPrincipal {
        project_id: project,
        quotas: ProjectQuotas::default(),
        kind: ContainerKind::Streams,
        credential_id: "cred-1".into(),
        ownership_version: 1,
        grant_version: 1,
        scopes,
        grant,
        expires_at: i64::MAX,
    };
    fn req<'a>(
        stream: &crate::tenant::TenantStreamRef,
        p: &'a RequestPrincipal,
    ) -> ConsumerRequest<'a> {
        ConsumerRequest {
            stream: stream.clone(),
            consumer: "w".to_owned(),
            key: PRISMA_KEY.to_owned(),
            access: ConsumerAccess::Account(p),
        }
    }

    let meta_read = ScopeSet::parse("streams.metadata.read").0;
    let other = make(
        ProjectId::new("proj-other").unwrap(),
        meta_read,
        StreamGrant::All,
    );
    let err = service.get(req(&sref, &other)).await.unwrap_err();
    assert_eq!((err.code, err.auth.is_some()), ("unauthorized", false));

    let no_scope = make(sref.project_id().clone(), ScopeSet::EMPTY, StreamGrant::All);
    let err = service.get(req(&sref, &no_scope)).await.unwrap_err();
    assert_eq!((err.code, err.auth.is_some()), ("unauthorized", true));

    let wrong_grant = make(
        sref.project_id().clone(),
        meta_read,
        StreamGrant::Prefixes(vec![CanonicalPrefix::normalize("other").unwrap()].into()),
    );
    let err = service.get(req(&sref, &wrong_grant)).await.unwrap_err();
    assert_eq!((err.code, err.auth.is_some()), ("unauthorized", true));

    engine_shutdown(&state).await;
}

/// Edge change #329: consumer routes map transient store/shard/committer
/// failures to retryable `503 temporarily_unavailable`, while corrupt
/// descriptors and corrupt consumer rows fail closed (`500 internal`,
/// `retryable: false`).
#[test]
fn consumer_error_mappings_separate_transient_503_from_corrupt_500() {
    use crate::application::consumer::{
        ConsumerFailure, FailureClass, cursor_read_error, registry_read_error,
    };
    use crate::shard::AppendErr;
    use crate::shard_directory::ResolveError;

    let opening = ConsumerFailure::from(ResolveError::Opening {
        prefix: "0".into(),
        code: crate::ownership::NO_VIEW,
        retry_after_secs: 1,
    });
    assert_eq!(
        (opening.class, opening.code, opening.retryable),
        (FailureClass::Unavailable, "temporarily_unavailable", true)
    );
    let open = ConsumerFailure::from(ResolveError::OpenFailed {
        prefix: "0".into(),
        error: "s3 down".into(),
    });
    assert_eq!(
        (open.class, open.code, open.retryable),
        (FailureClass::Unavailable, "temporarily_unavailable", true)
    );
    let commit = ConsumerFailure::from(AppendErr::Internal("wal flush failed".into()));
    assert_eq!(
        (commit.class, commit.code, commit.retryable),
        (FailureClass::Unavailable, "temporarily_unavailable", true)
    );
    let corrupt_row = ConsumerFailure::from(AppendErr::Internal("corrupt consumer row".into()));
    assert_eq!(
        (corrupt_row.class, corrupt_row.code, corrupt_row.retryable),
        (FailureClass::Internal, "internal", false)
    );
    let data_err = ConsumerFailure::from(AppendErr::Internal(
        slatedb::Error::data("bad checksum".into()).to_string(),
    ));
    assert_eq!(
        (data_err.class, data_err.code, data_err.retryable),
        (FailureClass::Internal, "internal", false)
    );
    let other = ConsumerFailure::from(AppendErr::CtMismatch);
    assert_eq!(
        (other.class, other.code, other.retryable),
        (FailureClass::Internal, "internal", true)
    );
    let data = cursor_read_error(&slatedb::Error::data("corrupt consumer row".into()));
    assert_eq!(
        (data.class, data.code, data.retryable),
        (FailureClass::Internal, "internal", false)
    );
    let unavail = cursor_read_error(&slatedb::Error::unavailable("s3 timeout".into()));
    assert_eq!(
        (unavail.class, unavail.code, unavail.retryable),
        (FailureClass::Unavailable, "temporarily_unavailable", true)
    );
    let corrupt = registry_read_error(&object_store::Error::Generic {
        store: "registry",
        source: Box::new(crate::registry::cache::CorruptDescriptor("bad".into())),
    });
    assert_eq!(
        (corrupt.class, corrupt.code, corrupt.retryable),
        (FailureClass::Internal, "internal", false)
    );
    let transient = registry_read_error(&object_store::Error::Generic {
        store: "registry",
        source: "s3 down".into(),
    });
    assert_eq!(
        (transient.class, transient.code, transient.retryable),
        (FailureClass::Unavailable, "temporarily_unavailable", true)
    );
}

/// Edge change #331: consumer authorization revalidates after a lazy shard open
/// expires the cached descriptor, rejecting deleted, wrong-key, and recreated
/// incarnations while permitting unchanged live streams.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn consumer_post_open_revalidation_rejects_deleted_wrong_key_and_recreated() {
    use crate::application::consumer::FailureClass;

    let store = mem();
    let (sa, aa) = http_rig(store.clone()).await;
    let (sb, ab) = http_rig(store).await;
    create_json_stream(aa, "c-cold-del").await;
    assert_eq!(
        preq(ab, "GET", "/v1/streams/c-cold-del", &KEY, b"").await.0,
        200
    );
    assert_eq!(sb.shards.open_count(), 0);
    assert_eq!(
        preq(aa, "DELETE", "/v1/streams/c-cold-del", &KEY, b"")
            .await
            .0,
        204
    );
    let (st, v) = consumer(ab, "GET", "c-cold-del/consumers/c1", b"").await;
    assert_eq!((st, v["error"]["code"].as_str()), (404, Some("not_found")));

    // Direct `revalidate_authorized` checks across live, deleted, wrong-key, and recreated.
    // Run on `sb` (the active owner after `sb` fenced `sa` during the cold open above).
    create_json_stream(ab, "c-reval").await;
    let sref = sb.deployment.raw_adapter_sref("c-reval");
    let orig = sb.registry.get(&sref).await.unwrap().unwrap();
    let key = crate::crypto::StreamKey::from_b64(PRISMA_KEY).unwrap();
    let wrong = crate::crypto::StreamKey([0x5a; 32]);
    let svc = crate::application::consumer::ConsumerService {
        registry: sb.registry.clone(),
        shards: sb.shards.clone(),
    };

    let ok = svc.revalidate_authorized(&sref, &key, &orig).await.unwrap();
    assert_eq!(ok.epoch(), orig.epoch());
    let bad_key = svc
        .revalidate_authorized(&sref, &wrong, &orig)
        .await
        .unwrap_err();
    assert_eq!(
        (bad_key.class, bad_key.code),
        (FailureClass::Denied, "wrong_key")
    );

    let new_epoch = "00000000000000000000000000000066";
    let mut rec_probe = orig.to_persisted();
    rec_probe.stream_epoch = new_epoch.into();
    let new_fp = key.fingerprint(
        &crate::registry::StreamDesc::try_from(rec_probe)
            .unwrap()
            .epoch(),
    );
    let _ = sb
        .registry
        .update(&sref, |p| {
            p.stream_epoch = new_epoch.into();
            p.key_fingerprint = new_fp.clone();
        })
        .await
        .unwrap();
    let changed = svc
        .revalidate_authorized(&sref, &key, &orig)
        .await
        .unwrap_err();
    assert_eq!(
        (changed.class, changed.code),
        (FailureClass::Unavailable, "temporarily_unavailable")
    );

    let _ = sb
        .registry
        .update(&sref, |p| p.deleted = true)
        .await
        .unwrap();
    let missing = svc
        .revalidate_authorized(&sref, &key, &orig)
        .await
        .unwrap_err();
    assert_eq!(
        (missing.class, missing.code),
        (FailureClass::Missing, "not_found")
    );

    engine_shutdown(&sa).await;
    engine_shutdown(&sb).await;
}

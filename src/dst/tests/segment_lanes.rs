#![cfg(test)]
//! Dedupe lanes across a split onto another server (A1,
//! `application::append::predecessor`): a routing key's producer lane and
//! its Stream-Seq lane follow the key to a split child on another shard,
//! which another instance owns. Two instances over one store, each with
//! two one-bit shards: the stream's shard is `inst-a`'s and the other
//! `inst-b`'s, so a split's high child is `inst-b`'s and its sealed parent
//! stays `inst-a`'s.

use super::fixture_failpoints::gap_lock;
use super::fixture_http::{HttpRig, HttpRigOptions, engine_shutdown, http_rig, http_rig_build};
use super::fixture_requests::{PRISMA_KEY, create_json_stream, hreq, preq};
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::{mem, skey};
use crate::registry::StreamDesc;
use std::sync::Arc;

type State = Arc<crate::http::AppState>;
type Addr = std::net::SocketAddr;

pub(super) struct Pair {
    pub(super) a: HttpRig,
    pub(super) b: HttpRig,
}

async fn instance(store: Arc<dyn object_store::ObjectStore>, name: &str, n: u64) -> HttpRig {
    let options = HttpRigOptions {
        instance: Some(name.to_owned()),
        prefixes: vec!["0".to_owned(), "1".to_owned()],
        ..Default::default()
    };
    http_rig_build(store, RigRuntime::incarnation(n), options).await
}

/// Two instances that know each other's URLs; no ring yet.
pub(super) async fn pair() -> Pair {
    let store = mem();
    let a = instance(store.clone(), "inst-a", 1).await;
    let b = instance(store, "inst-b", 2).await;
    a.state
        .peer
        .set_peer("inst-b", &format!("http://{}", b.addr));
    b.state
        .peer
        .set_peer("inst-a", &format!("http://{}", a.addr));
    Pair { a, b }
}

/// Publish the ring on both instances: the shard of stream `name` is
/// `inst-a`'s, the other shard `inst-b`'s.
pub(super) fn ring(pair: &Pair, name: &str) {
    let sref = pair.a.state.deployment.raw_adapter_sref(name);
    let route = crate::crypto::RouteHash::for_stream(&sref).0;
    let home = crate::registry::shard_for_hash(&pair.a.state.shards.prefixes(), &route);
    let other = if home == "0" { "1" } else { "0" };
    for rig in [&pair.a, &pair.b] {
        let ownership = &rig.state.ownership;
        ownership.set_ring_active(vec!["inst-a".to_owned(), "inst-b".to_owned()]);
        ownership.set_override(&home, "inst-a");
        ownership.set_override(other, "inst-b");
    }
}

pub(super) async fn stored(state: &State, name: &str) -> StreamDesc {
    let sref = state.deployment.raw_adapter_sref(name);
    state.registry.invalidate(&sref);
    state.registry.get(&sref).await.unwrap().unwrap()
}

/// Split stream `name`'s root on `inst-a` so that routing key `key` goes
/// to the high child, and return that child: on `inst-b`'s shard, with the
/// sealed root left on `inst-a`'s.
pub(super) async fn split_key_away(
    pair: &Pair,
    name: &str,
    key: &str,
) -> crate::registry::SegRoute {
    let sref = pair.a.state.deployment.raw_adapter_sref(name);
    let at = StreamDesc::key_point(key);
    assert!(crate::scaler3::execute_split(&pair.a.state, &sref, 0, at).await);
    let desc = stored(&pair.a.state, name).await;
    let child = desc.resolve_segment(key);
    assert_eq!(child.seg_id, 2, "the key's segment is the high child");
    let shards = &pair.a.state.shards;
    let owner = |route: &[u8; 16]| {
        let prefix = shards.prefix_for(route);
        pair.a.state.ownership.effective_owner(&prefix)
    };
    assert_eq!(owner(&child.shard_route).as_deref(), Some("inst-b"));
    let root = desc.segment_route_by_id(0).unwrap();
    assert_eq!(owner(&root).as_deref(), Some("inst-a"));
    child
}

/// One product append of `body` to stream `name` under `key` by producer
/// `svc` at `seq`: its status and its answer.
async fn produce(
    addr: Addr,
    name: &str,
    key: &str,
    seq: &str,
    body: &[u8],
) -> (u16, serde_json::Value) {
    let headers = [
        ("prisma-encryption-key", PRISMA_KEY),
        ("prisma-routing-key", key),
        ("producer-id", "svc"),
        ("producer-epoch", "1"),
        ("producer-seq", seq),
    ];
    let path = format!("/v1/streams/{name}/records");
    let (status, _, answer) = preq(addr, "POST", &path, &headers, body).await;
    let answer = serde_json::from_slice(&answer).unwrap_or(serde_json::Value::Null);
    (status, answer)
}

/// The `(segment, offset)` an append's cursor names.
fn cursor_of(
    state: &State,
    desc: &StreamDesc,
    key: &str,
    answer: &serde_json::Value,
) -> (u32, u64) {
    let cursor = crate::product_cursor::KeyCursor::decode(
        answer["cursor"].as_str().unwrap(),
        state.deployment.deployment_tenant(),
        &skey(),
        &desc.epoch(),
        &desc.resolve_segment(key).key_hash.0,
    );
    let cursor = cursor.unwrap();
    (cursor.seg_id, cursor.offset)
}

/// The applied tail of segment `seg` on `state`'s own engine.
async fn applied_next(state: &State, seg: &crate::registry::SegRoute) -> u64 {
    let adoption = crate::shard_directory::Adoption::Internal;
    let engine = state
        .shards
        .resolve_routed(&seg.shard_route, adoption)
        .await;
    let handle = engine.unwrap().stream_handle(seg.identity).await.unwrap();
    let state = handle.state.lock().unwrap();
    state.applied.next
}

/// A producer's retry of a request its key's parent committed, sent after
/// the key moved to a split child on another server, is a duplicate there:
/// answered with the parent's segment and the offset it committed at, and
/// the child consumes no offset. The producer's next sequence is accepted
/// by the child with no gap, and its own retry is the child's duplicate.
///
/// Red before the lanes followed the key: the child's committer read its
/// own shard only, so the retry of sequence 1 was refused as a gap
/// (`left: 409`), and a retry of sequence 0 was accepted as a new record
/// (`duplicate` false).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_producer_retry_after_a_split_onto_another_server_is_the_parents_duplicate() {
    let _l = gap_lock().lock().await;
    let pair = pair().await;
    let (a, b) = (pair.a.addr, pair.b.addr);
    for name in ["lanes", "first"] {
        create_json_stream(a, name).await;
    }
    ring(&pair, "lanes");
    assert_eq!(produce(a, "lanes", "kh", "0", b"{\"n\":0}").await.0, 200);
    assert_eq!(produce(a, "lanes", "kh", "1", b"{\"n\":1}").await.0, 200);
    let child = split_key_away(&pair, "lanes", "kh").await;
    let desc = stored(&pair.b.state, "lanes").await;

    let (status, retried) = produce(b, "lanes", "kh", "1", b"{\"n\":1}").await;
    assert_eq!(status, 200, "the retry on the child's owner: {retried}");
    assert_eq!(
        (&retried["duplicate"], &retried["count"]),
        (&true.into(), &0.into())
    );
    assert_eq!(
        cursor_of(&pair.b.state, &desc, "kh", &retried),
        (0, 2),
        "the parent's segment and the offset after the commit, not the child's tail"
    );
    assert_eq!(
        applied_next(&pair.b.state, &child).await,
        0,
        "no offset consumed"
    );
    // The same tuple with another body is still a reuse: the hash traveled.
    let (status, reused) = produce(b, "lanes", "kh", "1", b"{\"n\":9}").await;
    assert_eq!(
        (status, &reused["error"]["code"]),
        (409, &"producer_sequence_reused".into())
    );

    let (status, next) = produce(b, "lanes", "kh", "2", b"{\"n\":2}").await;
    assert_eq!(status, 200, "the next sequence has no gap: {next}");
    assert_eq!(next["duplicate"], false);
    assert_eq!(cursor_of(&pair.b.state, &desc, "kh", &next), (2, 1));
    let (_, again) = produce(b, "lanes", "kh", "2", b"{\"n\":2}").await;
    assert_eq!(again["duplicate"], true);
    assert_eq!(
        cursor_of(&pair.b.state, &desc, "kh", &again),
        (2, 1),
        "the child's own row"
    );
    assert_eq!(applied_next(&pair.b.state, &child).await, 1);

    // A lane whose only commit is sequence 0: its retry is a duplicate
    // too, where a child with no lane would accept it as a first request.
    ring(&pair, "first");
    assert_eq!(produce(a, "first", "kh", "0", b"{\"n\":0}").await.0, 200);
    let child = split_key_away(&pair, "first", "kh").await;
    let (status, retried) = produce(b, "first", "kh", "0", b"{\"n\":0}").await;
    assert_eq!(
        (status, &retried["duplicate"]),
        (200, &true.into()),
        "{retried}"
    );
    assert_eq!(applied_next(&pair.b.state, &child).await, 0);
    pair.a.shutdown().await;
    pair.b.shutdown().await;
}

/// A Stream-Seq the parent already accepted is refused by a split child on
/// another server, and the next sequence is accepted there.
///
/// Red before: the child accepted the regressed sequence (`left: 204`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_regressed_stream_seq_is_refused_across_a_split_onto_another_server() {
    let _l = gap_lock().lock().await;
    let pair = pair().await;
    let (a, b) = (pair.a.addr, pair.b.addr);
    let path = "/v1/stream/seqs";
    let seq = |value: &'static str| [("content-type", "application/json"), ("stream-seq", value)];
    let created = hreq(a, "PUT", path, &seq("0000")[..1], b"").await;
    assert_eq!(created.0, 201);
    ring(&pair, "seqs");
    assert_eq!(
        hreq(a, "POST", path, &seq("0005"), b"{\"n\":0}").await.0,
        204
    );
    // The raw surface's one routing key is the empty key.
    split_key_away(&pair, "seqs", "").await;
    for regressed in ["0003", "0005"] {
        let (status, _, body) = hreq(b, "POST", path, &seq(regressed), b"{\"n\":1}").await;
        let body = String::from_utf8_lossy(&body);
        assert_eq!(status, 409, "sequence {regressed} on the child: {body}");
    }
    let (status, _, body) = hreq(b, "POST", path, &seq("0006"), b"{\"n\":1}").await;
    assert_eq!(status, 204, "{}", String::from_utf8_lossy(&body));
    let (status, _, _) = hreq(b, "POST", path, &seq("0006"), b"{\"n\":2}").await;
    assert_eq!(status, 409, "the child's own row");
    pair.a.shutdown().await;
    pair.b.shutdown().await;
}

/// A stream's lanes leave its handle once their groups are durable: after
/// 200 routing keys each appended once under a producer id, the handle
/// holds a handful of lanes, and a retry of the first key is still a
/// duplicate (read back from the lane cache or the store).
///
/// Red before lanes were bounded: the handle held all 200 ("the handle
/// holds its lanes in flight only: 200").
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_streams_lanes_leave_its_handle_once_durable() {
    let (state, addr) = http_rig(mem()).await;
    create_json_stream(addr, "wide").await;
    for n in 0..200 {
        let key = format!("k{n}");
        assert_eq!(produce(addr, "wide", &key, "0", b"{\"n\":0}").await.0, 200);
    }
    let desc = stored(&state, "wide").await;
    let seg = desc.resolve_segment("k0");
    let adoption = crate::shard_directory::Adoption::Internal;
    let engine = state
        .shards
        .resolve_routed(&seg.shard_route, adoption)
        .await;
    let handle = engine.unwrap().stream_handle(seg.identity).await.unwrap();
    let held = handle.state.lock().unwrap().producers.len();
    assert!(
        held <= 2,
        "the handle holds its lanes in flight only: {held}"
    );
    let (status, retried) = produce(addr, "wide", "k0", "0", b"{\"n\":0}").await;
    assert_eq!((status, &retried["duplicate"]), (200, &true.into()));
    let (status, next) = produce(addr, "wide", "k0", "1", b"{\"n\":1}").await;
    assert_eq!((status, &next["duplicate"]), (200, &false.into()));
    engine_shutdown(&state).await;
}

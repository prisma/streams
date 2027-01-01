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
    // A second identical retry must preserve the same parent origin cursor
    // and leave no permanently pinned lane on the idle child handle.
    let (status2, retried2) = produce(b, "lanes", "kh", "1", b"{\"n\":1}").await;
    assert_eq!(
        (status2, &retried2["duplicate"], &retried2["count"]),
        (200, &true.into(), &0.into())
    );
    assert_eq!(
        cursor_of(&pair.b.state, &desc, "kh", &retried2),
        (0, 2),
        "repeated retry after split must keep parent origin cursor"
    );
    let b_eng = pair
        .b
        .state
        .shards
        .resolve_routed(
            &child.shard_route,
            crate::shard_directory::Adoption::Internal,
        )
        .await
        .unwrap();
    let b_handle = b_eng.stream_handle(child.identity).await.unwrap();
    assert!(
        b_handle.state.lock().unwrap().producers.is_empty() && b_handle.pinned_lanes() == 0,
        "idle duplicate retries must release handle seed refs into the bounded lane cache"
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

/// Once a sealed predecessor's producer lane is cached on the child's owner,
/// a producer-only append (with `wanted.seq == false`) answers from cache
/// without contacting the predecessor's owner even if that peer is down.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn cached_producer_lane_does_not_contact_predecessor_for_unwanted_seq() {
    let _l = gap_lock().lock().await;
    let pair = pair().await;
    let (a, b) = (pair.a.addr, pair.b.addr);
    create_json_stream(a, "cached").await;
    ring(&pair, "cached");
    assert_eq!(produce(a, "cached", "kh", "0", b"{\"n\":0}").await.0, 200);
    let child = split_key_away(&pair, "cached", "kh").await;

    // First retry populates the lane cache on inst-b for the sealed root.
    let (status, first) = produce(b, "cached", "kh", "0", b"{\"n\":0}").await;
    assert_eq!((status, &first["duplicate"]), (200, &true.into()));

    // Evict the handle's in-memory producer map and point inst-b at a dead
    // peer for inst-a so any unnecessary peer call (e.g. ask_seq = true) fails.
    let adoption = crate::shard_directory::Adoption::Internal;
    let engine = pair
        .b
        .state
        .shards
        .resolve_routed(&child.shard_route, adoption)
        .await
        .unwrap();
    let handle = engine.stream_handle(child.identity).await.unwrap();
    handle.state.lock().unwrap().producers.clear();
    pair.b.state.peer.set_peer("inst-a", "http://127.0.0.1:1");

    let (status, second) = produce(b, "cached", "kh", "0", b"{\"n\":0}").await;
    assert_eq!(
        (status, &second["duplicate"]),
        (200, &true.into()),
        "cached producer hit must not query dead predecessor: {second}"
    );
    pair.a.shutdown().await;
    pair.b.shutdown().await;
}

/// `GET /v1/internal/segment-lanes` refuses malformed keys, live segments,
/// and stale epochs with typed error responses, and invalidates a stale
/// registry cache to serve a freshly sealed segment.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn segment_lanes_endpoint_guards_key_liveness_staleness_and_cache_refresh() {
    let _l = gap_lock().lock().await;
    let pair = pair().await;
    let a = pair.a.addr;
    create_json_stream(a, "ep").await;
    ring(&pair, "ep");
    assert_eq!(produce(a, "ep", "kh", "0", b"{\"n\":0}").await.0, 200);
    let live_desc = stored(&pair.a.state, "ep").await;
    let key_hex = crate::crypto::hex(&live_desc.resolve_segment("kh").key_hash.0);
    let url = format!("/v1/internal/segment-lanes/ep?key={key_hex}&producer=svc");
    let target = crate::application::read_remote::InternalTarget::of(&live_desc, 0).unwrap();
    let owned_headers = target.headers();
    let mut hdrs: Vec<(&str, &str)> = owned_headers
        .iter()
        .map(|(k, v)| (*k, v.as_str()))
        .collect();
    hdrs.push(("authorization", "Bearer dst-internal-token"));

    // 1. Malformed key returns 400 invalid_target.
    let (status, _, body) = hreq(
        a,
        "GET",
        "/v1/internal/segment-lanes/ep?key=nothex",
        &hdrs,
        b"",
    )
    .await;
    assert_eq!(status, 400);
    assert!(String::from_utf8_lossy(&body).contains("invalid_target"));

    // 2. Live segment returns 409 segment_live.
    let (status, _, body) = hreq(a, "GET", &url, &hdrs, b"").await;
    assert_eq!(status, 409);
    assert!(String::from_utf8_lossy(&body).contains("segment_live"));

    // 3. Stale epoch returns 409 stale_target (not segment_live).
    let mut bad_target =
        crate::application::read_remote::InternalTarget::of(&live_desc, 0).unwrap();
    bad_target.stream_epoch[0] ^= 0xff;
    let bad_owned = bad_target.headers();
    let mut bad_hdrs: Vec<(&str, &str)> = bad_owned.iter().map(|(k, v)| (*k, v.as_str())).collect();
    bad_hdrs.push(("authorization", "Bearer dst-internal-token"));
    let (status, _, body) = hreq(a, "GET", &url, &bad_hdrs, b"").await;
    assert_eq!(status, 409);
    assert!(
        String::from_utf8_lossy(&body).contains("stale_target"),
        "expected stale_target, got {}",
        String::from_utf8_lossy(&body)
    );

    // 4. Warm inst-b's registry cache before inst-a splits the stream, then
    // hand shard 0 to inst-b: inst-b must invalidate its stale cache on retry
    // and serve the freshly sealed root.
    let sref = pair.a.state.deployment.raw_adapter_sref("ep");
    let _ = pair.b.state.registry.get(&sref).await.unwrap();
    split_key_away(&pair, "ep", "kh").await;
    let root_route = live_desc.segment_route_by_id(0).unwrap();
    let root_prefix = pair.b.state.shards.prefix_for(&root_route);
    pair.b.state.ownership.set_override(&root_prefix, "inst-b");
    let (status, _, body) = hreq(pair.b.addr, "GET", &url, &hdrs, b"").await;
    assert_eq!(
        status,
        200,
        "stale cache must refresh and serve sealed root: {}",
        String::from_utf8_lossy(&body)
    );
    pair.a.shutdown().await;
    pair.b.shutdown().await;
}

/// Serve a fixed sequence of HTTP responses on `listener` without spawning.
async fn serve_mock_peer(
    listener: tokio::net::TcpListener,
    replies: &[(u16, Option<&'static str>, &'static str)],
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for &(status, replay_to, body) in replies {
        let Ok((mut stream, _)) = listener.accept().await else {
            break;
        };
        let mut buf = [0u8; 2048];
        let _n = stream.read(&mut buf).await.unwrap_or(0);
        let extra = replay_to
            .map(|r| format!("streams-replay-to: {r}\r\n"))
            .unwrap_or_default();
        let resp = format!(
            "HTTP/1.1 {status} OK\r\ncontent-length: {}\r\nconnection: close\r\n{extra}\r\n{body}",
            body.len()
        );
        stream.write_all(resp.as_bytes()).await.unwrap();
        stream.shutdown().await.unwrap();
    }
}

/// `PeerCall::post` ignores `streams-replay-to` on non-409 statuses, follows
/// exactly one redirect to a known distinct peer, and rejects second hops,
/// self-redirects, and unknown peers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn peer_call_post_enforces_redirect_status_hop_self_and_known_peer() {
    use crate::application::peer_call::PeerCall;
    use crate::application::read_remote::InternalTarget;
    use crate::peer::PeerClient;
    use std::time::Duration;

    let target = InternalTarget {
        project_id: crate::tenant::ProjectId::new("proj").unwrap(),
        stream_epoch: [1u8; 16],
        seg_id: 0,
        identity: [2u8; 16],
    };
    let peer = PeerClient::new(None, None);
    let l1 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let l2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    peer.set_peer("p1", &format!("http://{}", l1.local_addr().unwrap()));
    peer.set_peer("p2", &format!("http://{}", l2.local_addr().unwrap()));
    let call = PeerCall {
        peer: &peer,
        target: &target,
        key: None,
        timeout: Duration::from_secs(5),
    };
    let r1 = [
        (200, Some("p2"), "non409"),
        (409, Some("p2"), ""),
        (409, Some("p2"), ""),
        (409, Some("p1"), ""),
        (409, Some("unknown"), ""),
    ];
    let r2 = [(200, None, "hopped"), (409, Some("p1"), "")];

    let client = async {
        // 1. 200 with streams-replay-to must NOT redirect.
        let (st, body) = call.post("p1", "test", &()).await.unwrap();
        assert_eq!((st, body.as_ref()), (200, b"non409".as_slice()));

        // 2. Single 409 redirect to known distinct peer succeeds.
        let (st, body) = call.post("p1", "test", &()).await.unwrap();
        assert_eq!((st, body.as_ref()), (200, b"hopped".as_slice()));

        // 3. Second redirect (hop == 1) is rejected even to a known distinct peer.
        let err = call.post("p1", "test", &()).await.unwrap_err();
        assert!(err.contains("cannot be followed"), "{err}");

        // 4. Self-redirect (next == owner) on hop 0 is rejected.
        let err = call.post("p1", "test", &()).await.unwrap_err();
        assert!(err.contains("cannot be followed"), "{err}");

        // 5. Redirect to unknown peer (!has_peer) on hop 0 is rejected.
        let err = call.post("p1", "test", &()).await.unwrap_err();
        assert!(err.contains("cannot be followed"), "{err}");
    };
    futures_util::future::join3(serve_mock_peer(l1, &r1), serve_mock_peer(l2, &r2), client).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn segment_lanes_skips_archive_on_bad_headers_and_resolves_archived_predecessors() {
    let _l = gap_lock().lock().await;
    let (state, addr) = http_rig(mem()).await;
    create_json_stream(addr, "arc-lanes").await;
    // Append a producer record on segment 0 before archiving it.
    let ph = [
        ("prisma-encryption-key", PRISMA_KEY),
        ("prisma-routing-key", "k0"),
        ("producer-id", "arch-prod"),
        ("producer-epoch", "1"),
        ("producer-seq", "0"),
    ];
    let (st, _, _) = preq(
        addr,
        "POST",
        "/v1/streams/arc-lanes/records",
        &ph,
        b"{\"n\":0}",
    )
    .await;
    assert_eq!(st, 200);
    // Split/merge 22 rounds so segment 0 and nonzero sealed segments leave the descriptor.
    let sref = state.deployment.raw_adapter_sref("arc-lanes");
    let mut live = 0u32;
    let mid = crate::segmap::KEYSPACE_END / 2;
    for _ in 0..22 {
        assert!(crate::scaler3::execute_split(&state, &sref, live, mid).await);
        let d = stored(&state, "arc-lanes").await;
        let lives: Vec<u32> = d
            .segments
            .as_ref()
            .unwrap()
            .live()
            .map(|s| s.seg_id)
            .collect();
        assert!(crate::scaler3::execute_merge(&state, &sref, lives[0], lives[1]).await);
        let d = stored(&state, "arc-lanes").await;
        live = d.segments.as_ref().unwrap().live().next().unwrap().seg_id;
    }
    let desc = stored(&state, "arc-lanes").await;
    assert!(!desc.archive_pages().is_empty());
    assert_eq!(state.registry.lineage_pages_held().0, 0);

    let key_hex = crate::crypto::hex(&crate::crypto::RoutingKeyHash::of("k0").0);
    let url =
        format!("/v1/internal/segment-lanes/arc-lanes?key={key_hex}&producer=arch-prod&seq=1");
    // 1. Missing segment target header -> 400 with zero archive page loads.
    let base_t = crate::application::read_remote::InternalTarget::of(&desc, live)
        .unwrap()
        .headers();
    let bad_hdrs = [
        ("authorization", "Bearer dst-internal-token"),
        (base_t[0].0, base_t[0].1.as_str()),
    ];
    let (bad_st, _, _) = hreq(addr, "GET", &url, &bad_hdrs, b"").await;
    assert_eq!((bad_st, state.registry.lineage_pages_held().0), (400, 0));

    // 2. Archived nonzero segment -> 200 via archive fallback.
    let arc_seg = desc.archive_pages()[0].hi_seg_id;
    let scope = crate::registry::replaced::lineage_archive::LineageScope::segment(arc_seg);
    let full = state
        .registry
        .lineage_view(desc.clone(), scope)
        .await
        .unwrap();
    let arc_t = crate::application::read_remote::InternalTarget::of(&full, arc_seg)
        .unwrap()
        .headers();
    let mut arc_hdrs: Vec<(&str, &str)> = arc_t.iter().map(|(k, v)| (*k, v.as_str())).collect();
    arc_hdrs.push(bad_hdrs[0]);
    let (arc_st, _, body) = hreq(addr, "GET", &url, &arc_hdrs, b"").await;
    assert_eq!(arc_st, 200, "{}", String::from_utf8_lossy(&body));

    // 3. Replaying producer seq 0 on the live segment must walk archived segment 0
    // via load_older and detect the duplicate (kills predecessor.rs:212 delete !).
    let (dup_st, _, dup_body) = preq(
        addr,
        "POST",
        "/v1/streams/arc-lanes/records",
        &ph,
        b"{\"n\":0}",
    )
    .await;
    assert_eq!(dup_st, 200, "{}", String::from_utf8_lossy(&dup_body));
    let v: serde_json::Value = serde_json::from_slice(&dup_body).unwrap();
    assert_eq!(v["duplicate"], true, "archived producer must dedupe: {v}");
    engine_shutdown(&state).await;
}

/// Edge change #330: `GET /v1/internal/segment-lanes` on a viewless fleet node
/// answers `503 no_ring_view` + `Retry-After: 1` before touching `DescriptorCache`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn segment_lanes_refuses_503_no_ring_view_while_awaiting_fleet_view() {
    let opts = super::fixture_http::HttpRigOptions {
        instance: Some("inst-viewless".into()),
        fleet_store: Some(mem()),
        ..Default::default()
    };
    let rig = super::fixture_http::http_rig_build(
        mem(),
        super::fixture_runtime::RigRuntime::first(),
        opts,
    )
    .await;
    let auth = [("authorization", "Bearer dst-internal-token")];
    let (st, h, body) = hreq(
        rig.addr,
        "GET",
        "/v1/internal/segment-lanes/any-stream?key=00000000000000000000000000000000",
        &auth,
        b"",
    )
    .await;
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
    assert_eq!(
        (
            st,
            h.get("retry-after").map(String::as_str),
            v["error"]["code"].as_str()
        ),
        (503, Some("1"), Some(crate::ownership::NO_VIEW)),
        "segment-lanes while viewless: {v}"
    );
    engine_shutdown(&rig.state).await;
}

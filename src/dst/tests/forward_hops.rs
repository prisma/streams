#![cfg(test)]
//! The forward's second hop and the topology version it carries (S4-DESIGN §3.4, edge change
//! #250). A request is forwarded once to the owner the first instance's topology names; that
//! instance forwards it once more only if its own topology is strictly newer than the
//! forwarder's, and never a third time. Every `409 not_ring_owner` names the answering
//! instance's topology version, and an instance that receives a forward from a newer topology
//! revalidates its own first.
//!
//! Three instances over one store: requests arrive at A, whose topology says B owns the
//! stream; B's says C does; C serves. Each instance's version is set by installing its shard
//! set at that version, as a split's publication would.

use super::fixture_http::{engine_shutdown, http_rig_named_at};
use super::fixture_requests::hreq;
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;
use std::sync::Arc;

type State = Arc<crate::http::AppState>;
type Addr = std::net::SocketAddr;

const CT: (&str, &str) = ("content-type", "application/json");
const NAME: &str = "hops";

struct Cell {
    store: Arc<dyn object_store::ObjectStore>,
    a: (State, Addr),
    b: (State, Addr),
    c: (State, Addr),
}

/// The ring {inst-a, inst-b, inst-c} is active, and `state` gives the rig's shards to
/// `owner`.
fn owned_by(state: &State, owner: &str) {
    let members = ["inst-a", "inst-b", "inst-c"].map(str::to_string).to_vec();
    state.ownership.set_ring_active(members);
    state.ownership.set_override("00", owner);
    state.ownership.set_override("", owner);
}

/// `state`'s shard set, installed at `version`.
fn at_version(state: &State, version: u64) {
    let mut shards = state.shards.prefixes().shards.clone();
    shards.version = version;
    let now = state.runtime.clock.monotonic();
    assert!(
        state.shards.install(shards, None, now),
        "installed v{version}"
    );
}

/// A, B and C at topology versions `va`, `vb` and `vc`. A believes B owns the shards and
/// knows B's URL; B believes C does and knows C's; C owns them. The stream exists, with one
/// record.
async fn cell(va: u64, vb: u64, vc: u64) -> Cell {
    let store = mem();
    let a = http_rig_named_at(store.clone(), "inst-a", RigRuntime::first()).await;
    let b = http_rig_named_at(store.clone(), "inst-b", RigRuntime::incarnation(1)).await;
    let c = http_rig_named_at(store.clone(), "inst-c", RigRuntime::incarnation(2)).await;
    owned_by(&a.0, "inst-b");
    owned_by(&b.0, "inst-c");
    owned_by(&c.0, "inst-c");
    a.0.peer.set_peer("inst-b", &format!("http://{}", b.1));
    b.0.peer.set_peer("inst-c", &format!("http://{}", c.1));
    for (state, version) in [(&a.0, va), (&b.0, vb), (&c.0, vc)] {
        at_version(state, version);
    }
    let path = format!("/v1/stream/{NAME}");
    let (status, _, _) = hreq(c.1, "PUT", &path, &[CT], b"").await;
    assert!(matches!(status, 200 | 201), "create at the owner: {status}");
    let (status, _, _) = hreq(c.1, "POST", &path, &[CT], br#"[{"n":1}]"#).await;
    assert_eq!(status, 204, "append at the owner");
    Cell { store, a, b, c }
}

/// An append of `{"n":2}` that arrives at A. Appends go through the forward (a read takes
/// its peer's span itself).
async fn append_at_a(cell: &Cell) -> (u16, std::collections::HashMap<String, String>, Vec<u8>) {
    let path = format!("/v1/stream/{NAME}");
    hreq(cell.a.1, "POST", &path, &[CT], br#"[{"n":2}]"#).await
}

/// The records C holds, read at C itself (never forwarded).
async fn records_at_c(cell: &Cell) -> serde_json::Value {
    let path = format!("/v1/stream/{NAME}");
    let opt_out = ("streams-forwarded", "test");
    let (status, _, body) = hreq(cell.c.1, "GET", &path, &[opt_out], b"").await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    serde_json::from_slice(&body).unwrap_or_default()
}

async fn shutdown(cell: Cell) {
    for state in [&cell.a.0, &cell.b.0, &cell.c.0] {
        engine_shutdown(state).await;
    }
}

/// **A request through a split takes exactly two hops.** A forwards to B at version 1; B,
/// at version 2, forwards it once more to C, which serves it: the append lands at C. Before:
/// B answered its `409`, a forwarded request being never forwarded again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_request_through_a_split_takes_two_hops_to_its_owner() {
    let cell = cell(1, 2, 2).await;
    let (status, headers, _) = append_at_a(&cell).await;
    assert_eq!(
        (
            status,
            headers.get("streams-forwarded-to").map(String::as_str)
        ),
        (204, Some("inst-b")),
        "the append served by C through B"
    );
    assert_eq!(
        records_at_c(&cell).await,
        serde_json::json!([{"n": 1}, {"n": 2}])
    );
    shutdown(cell).await;
}

/// **Between equal topologies there is one hop, and the `409` names the version.** A and B
/// at version 1: B answers its `409 not_ring_owner` naming C, with
/// `Streams-Topology-Version: 1`, and A relays it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn between_equal_topologies_one_hop_answers_the_owners_409_with_its_version() {
    let cell = cell(1, 1, 1).await;
    let (status, headers, _) = append_at_a(&cell).await;
    assert_eq!(
        (
            status,
            headers.get("streams-replay-to").map(String::as_str),
            headers.get("streams-topology-version").map(String::as_str),
        ),
        (409, Some("inst-c"), Some("1"))
    );
    shutdown(cell).await;
}

/// **The second hop is the last.** A at 1, B at 2 and C at 3, where C believes A owns the
/// shards and knows A's URL: C answers its `409` (version 3) rather than forward a third
/// time, and the answer travels back through B and A.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_second_hop_is_never_forwarded_again() {
    let cell = cell(1, 2, 3).await;
    owned_by(&cell.c.0, "inst-a");
    cell.c
        .0
        .peer
        .set_peer("inst-a", &format!("http://{}", cell.a.1));
    let (status, headers, _) = append_at_a(&cell).await;
    assert_eq!(
        (
            status,
            headers.get("streams-replay-to").map(String::as_str),
            headers.get("streams-topology-version").map(String::as_str),
        ),
        (409, Some("inst-a"), Some("3"))
    );
    shutdown(cell).await;
}

/// **A forward from a newer topology makes its receiver revalidate first.** The store holds
/// version 2; A routes by it, B still by version 1. A's forward names version 2, so B reads
/// the stored topology before it routes: B is at version 2 after the request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_forward_from_a_newer_topology_makes_its_receiver_revalidate() {
    let cell = cell(2, 1, 2).await;
    let mut stored = crate::config::validation::InitialShards::new(1)
        .unwrap()
        .topology(1 << 20);
    stored.version = 2;
    stored.shards = cell.b.0.shards.prefixes().shards.clone();
    stored.shards.version = 2;
    let raw = serde_json::to_vec(&stored).unwrap();
    let path = object_store::path::Path::from("topology.json");
    object_store::ObjectStoreExt::put(&*cell.store, &path, raw.into())
        .await
        .unwrap();
    let _ = append_at_a(&cell).await;
    assert_eq!(
        cell.b.0.shards.prefixes().shards.version,
        2,
        "B revalidated"
    );
    shutdown(cell).await;
}

/// **A `409` that names no owner carries no topology version.** At C, the stream's owner, a
/// create of the stream under another content type is refused `409` as a conflict: no
/// `Streams-Replay-To`, so no `Streams-Topology-Version` either (only a `not_ring_owner` names
/// the version it was refused under).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_conflict_that_names_no_owner_carries_no_topology_version() {
    let cell = cell(1, 1, 1).await;
    let path = format!("/v1/stream/{NAME}");
    let text = ("content-type", "text/plain");
    let (status, headers, _) = hreq(cell.c.1, "PUT", &path, &[text], b"").await;
    assert_eq!(
        (
            status,
            headers.get("streams-replay-to").map(String::as_str),
            headers.get("streams-topology-version").map(String::as_str),
        ),
        (409, None, None)
    );
    shutdown(cell).await;
}

/// **A `409` from a newer topology makes the forwarder revalidate.** The store holds version 3;
/// A routes by version 1, B by 2, and C, at 3, believes A owns the shards. C's `409` (version 3)
/// travels back through B to A, and A, seeing the newer version on it, reads the stored topology:
/// A is at version 3 after the request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_owners_409_from_a_newer_topology_makes_the_forwarder_revalidate() {
    let cell = cell(1, 2, 3).await;
    owned_by(&cell.c.0, "inst-a");
    cell.c
        .0
        .peer
        .set_peer("inst-a", &format!("http://{}", cell.a.1));
    let mut stored = crate::config::validation::InitialShards::new(1)
        .unwrap()
        .topology(1 << 20);
    stored.version = 3;
    stored.shards = cell.a.0.shards.prefixes().shards.clone();
    stored.shards.version = 3;
    let raw = serde_json::to_vec(&stored).unwrap();
    let path = object_store::path::Path::from("topology.json");
    object_store::ObjectStoreExt::put(&*cell.store, &path, raw.into())
        .await
        .unwrap();
    let (status, headers, _) = append_at_a(&cell).await;
    assert_eq!(
        (
            status,
            headers.get("streams-topology-version").map(String::as_str)
        ),
        (409, Some("3"))
    );
    assert_eq!(
        cell.a.0.shards.prefixes().shards.version,
        3,
        "A revalidated"
    );
    shutdown(cell).await;
}

/// **A non-owner forwards queue routes (`/v1/queues/{name}...`) to the owner (edge #284).**
/// Create, send, claim (with `waitMs`), settle, and stats sent to non-owner A all succeed
/// with `Streams-Forwarded-To: inst-b`, exact payload round-tripped, and final `queuedMessages`
/// back to 0; sending `Streams-Forwarded` opts out and yields `409 not_stream_owner` with
/// `Streams-Replay-To: inst-b` and `Retry-After: 1`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_non_owner_forwards_queue_create_send_claim_settle_and_stats_to_the_owner() {
    use super::fixture_requests::{PRISMA_KEY, preq};
    let store = mem();
    let a = http_rig_named_at(store.clone(), "inst-a", RigRuntime::first()).await;
    let b = http_rig_named_at(store, "inst-b", RigRuntime::incarnation(1)).await;
    owned_by(&a.0, "inst-b");
    owned_by(&b.0, "inst-b");
    a.0.peer.set_peer("inst-b", &format!("http://{}", b.1));
    let key = [("prisma-encryption-key", PRISMA_KEY)];

    let (st, h, body) = preq(a.1, "PUT", "/v1/queues/q1", &key, b"").await;
    assert_eq!(
        (st, h.get("streams-forwarded-to").map(String::as_str)),
        (201, Some("inst-b")),
        "queue create forwarded: {}",
        String::from_utf8_lossy(&body)
    );
    let send = br#"{"body":{"hello":"world"}}"#;
    let (st, h, body) = preq(a.1, "POST", "/v1/queues/q1/messages", &key, send).await;
    assert_eq!(
        (st, h.get("streams-forwarded-to").map(String::as_str)),
        (201, Some("inst-b")),
        "queue send forwarded: {}",
        String::from_utf8_lossy(&body)
    );
    let claim_req = br#"{"max":1,"waitMs":500}"#;
    let (st, h, body) = preq(
        a.1,
        "POST",
        "/v1/queues/q1/groups/default:claim",
        &key,
        claim_req,
    )
    .await;
    assert_eq!(
        (st, h.get("streams-forwarded-to").map(String::as_str)),
        (200, Some("inst-b")),
        "queue claim forwarded: {}",
        String::from_utf8_lossy(&body)
    );
    let claimed: serde_json::Value = serde_json::from_slice(&body).expect("claimed json");
    let msgs = claimed["messages"].as_array().expect("messages array");
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0]["body"]["hello"].as_str(), Some("world"));
    let token = msgs[0]["token"].as_str().expect("lease token");

    let settle = format!(r#"{{"ops":[{{"token":"{token}","op":"ack"}}]}}"#);
    let (st, h, body) = preq(
        a.1,
        "POST",
        "/v1/queues/q1/groups/default:settle",
        &key,
        settle.as_bytes(),
    )
    .await;
    assert_eq!(
        (st, h.get("streams-forwarded-to").map(String::as_str)),
        (200, Some("inst-b")),
        "queue settle forwarded: {}",
        String::from_utf8_lossy(&body)
    );
    let (st, h, body) = preq(a.1, "GET", "/v1/queues/q1", &key, b"").await;
    assert_eq!(
        (st, h.get("streams-forwarded-to").map(String::as_str)),
        (200, Some("inst-b")),
        "queue stats forwarded: {}",
        String::from_utf8_lossy(&body)
    );
    let stats: serde_json::Value = serde_json::from_slice(&body).expect("stats json");
    assert_eq!(stats["stats"]["queuedMessages"].as_u64(), Some(0));

    let opt_out = [
        ("prisma-encryption-key", PRISMA_KEY),
        ("streams-forwarded", "client-opt-out"),
    ];
    let (st, h, body) = preq(a.1, "GET", "/v1/queues/q1", &opt_out, b"").await;
    assert_eq!(
        (
            st,
            h.get("streams-replay-to").map(String::as_str),
            h.get("retry-after").map(String::as_str),
        ),
        (409, Some("inst-b"), Some("1")),
        "opt-out answers 409 not_stream_owner: {}",
        String::from_utf8_lossy(&body)
    );
    engine_shutdown(&a.0).await;
    engine_shutdown(&b.0).await;
}

/// **A queue request through a split takes two hops to its owner (edge #284 + #250).**
/// A at version 1 forwards to B at version 2; B forwards once more (`last`) to owner C.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_queue_request_through_a_split_takes_two_hops_to_its_owner() {
    use super::fixture_requests::{PRISMA_KEY, preq};
    let cell = cell(1, 2, 2).await;
    let key = [("prisma-encryption-key", PRISMA_KEY)];
    let (st, _, body) = preq(cell.c.1, "PUT", "/v1/queues/qhop", &key, b"").await;
    assert_eq!(
        st,
        201,
        "create queue at C: {}",
        String::from_utf8_lossy(&body)
    );
    let send = br#"{"body":{"hop":2}}"#;
    let (st, h, body) = preq(cell.a.1, "POST", "/v1/queues/qhop/messages", &key, send).await;
    assert_eq!(
        (st, h.get("streams-forwarded-to").map(String::as_str)),
        (201, Some("inst-b")),
        "queue send served by C through B: {}",
        String::from_utf8_lossy(&body)
    );
    let claim_req = br#"{"max":1}"#;
    let (st, _, body) = preq(
        cell.c.1,
        "POST",
        "/v1/queues/qhop/groups/default:claim",
        &key,
        claim_req,
    )
    .await;
    assert_eq!(st, 200, "claim at C: {}", String::from_utf8_lossy(&body));
    let claimed: serde_json::Value = serde_json::from_slice(&body).expect("claimed");
    assert_eq!(claimed["messages"][0]["body"]["hop"].as_u64(), Some(2));
    shutdown(cell).await;
}

/// Regression test for `S-8`: when a non-owner uses the `cached_unsplit_stream`
/// fast path to forward a product stream request, it must invalidate its cached
/// descriptor if the peer re-forwarded the request (3-node split returning 200)
/// or answered `404`/`410` (deleted/expired stream).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn forward_skip_invalidates_on_reforward_and_not_found() {
    use super::fixture_cell::{CREATE, Token, project};
    use super::fixture_requests::{PRISMA_KEY, preq};
    use super::forward_to_owner::enforce_rig;

    let store = mem();
    let a = enforce_rig(store.clone(), "inst-a", RigRuntime::first()).await;
    let b = enforce_rig(store.clone(), "inst-b", RigRuntime::incarnation(1)).await;
    let c = enforce_rig(store, "inst-c", RigRuntime::incarnation(2)).await;
    owned_by(&a.0, "inst-b");
    owned_by(&b.0, "inst-c");
    owned_by(&c.0, "inst-c");
    a.0.peer.set_peer("inst-b", &format!("http://{}", b.1));
    b.0.peer.set_peer("inst-c", &format!("http://{}", c.1));
    for (state, version) in [(&a.0, 1), (&b.0, 2), (&c.0, 2)] {
        at_version(state, version);
    }
    let bearer = Token::of(0).bearer();
    let auth = [
        ("authorization", bearer.as_str()),
        ("prisma-encryption-key", PRISMA_KEY),
    ];
    let proj = crate::tenant::ProjectId::new(&project(0)).unwrap();

    // 1. 3-node hop A -> B -> C returning 200 OK invalidates A's skipped_sref.
    let (st, _, _) = preq(c.1, "PUT", "/v1/streams/s8hop", &auth, CREATE).await;
    assert_eq!(st, 201);
    let sref_hop = proj.stream_ref("s8hop");
    assert!(a.0.registry.get(&sref_hop).await.unwrap().is_some());
    let (st, _, _) = preq(a.1, "GET", "/v1/streams/s8hop/records", &auth, b"").await;
    assert_eq!(st, 200);
    assert!(
        a.0.registry.held_descriptor(&sref_hop).is_none(),
        "3-node re-forwarded 200 must invalidate A's skipped_sref"
    );

    // 2. Deleted stream returning 404 from owner invalidates A's skipped_sref.
    let (st, _, _) = preq(c.1, "PUT", "/v1/streams/s8del", &auth, CREATE).await;
    assert_eq!(st, 201);
    let sref_del = proj.stream_ref("s8del");
    owned_by(&b.0, "inst-b");
    assert!(a.0.registry.get(&sref_del).await.unwrap().is_some());
    let (st, _, _) = preq(b.1, "DELETE", "/v1/streams/s8del", &auth, b"").await;
    assert!(matches!(st, 200 | 204), "delete on B: {st}");
    let (st, _, _) = preq(a.1, "GET", "/v1/streams/s8del/records", &auth, b"").await;
    assert_eq!(st, 404);
    assert!(
        a.0.registry.held_descriptor(&sref_del).is_none(),
        "forwarded 404 must invalidate A's skipped_sref"
    );

    engine_shutdown(&a.0).await;
    engine_shutdown(&b.0).await;
    engine_shutdown(&c.0).await;
}

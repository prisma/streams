//! Forwarding to a stream's owner: a data-plane request that reaches an
//! instance which does not own its stream's shard, and that the instance
//! answers `409 not_ring_owner`, is sent once to the owner, when the fleet has published the owner's URL, and answered with
//! the owner's response. A forwarded request is never forwarded again, and
//! without the owner's URL, or with the owner unreachable, the instance
//! answers its `409 not_ring_owner` as before.
//!
//! Two instances over one store: the ring gives the rig's shards to B, and
//! requests arrive at A.

use super::fixture_http::{engine_shutdown, http_rig_named, http_rig_named_at, http_rig_owner};
use super::fixture_livefeed::{hub_sse_collect, lf_connect};
use super::fixture_requests::{PRISMA_KEY, hreq, preq};
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

type State = Arc<crate::http::AppState>;
type Addr = std::net::SocketAddr;

const CT: (&str, &str) = ("content-type", "application/json");

struct Pair {
    a: State,
    addr_a: Addr,
    b: State,
    addr_b: Addr,
}

/// The ring {inst-a, inst-b} is active and gives both of the rig's shards
/// to `owner`: "00", and "" for a route outside it.
fn ring(state: &State, owner: &str) {
    let members = ["inst-a", "inst-b"].map(str::to_string).to_vec();
    state.ownership.set_ring_active(members);
    state.ownership.set_override("00", owner);
    state.ownership.set_override("", owner);
}

/// A receives the requests, B owns the shards; A knows B's URL.
async fn pair() -> Pair {
    let store = mem();
    let (a, addr_a) = http_rig_named(store.clone(), "inst-a").await;
    let (b, addr_b) = http_rig_named_at(store, "inst-b", RigRuntime::incarnation(1)).await;
    ring(&a, "inst-b");
    ring(&b, "inst-b");
    a.peer.set_peer("inst-b", &format!("http://{addr_b}"));
    Pair {
        a,
        addr_a,
        b,
        addr_b,
    }
}

async fn create(addr: Addr, name: &str) {
    let (status, _, body) = hreq(addr, "PUT", &format!("/v1/stream/{name}"), &[CT], b"").await;
    assert!(
        status == 200 || status == 201,
        "create {name}: {status} {}",
        String::from_utf8_lossy(&body)
    );
}

/// The records the owner holds for `name`, read at the owner itself.
async fn records_at(addr: Addr, name: &str) -> Vec<serde_json::Value> {
    let (status, _, body) = hreq(
        addr,
        "GET",
        &format!("/v1/stream/{name}"),
        &[("streams-forwarded", "test")],
        b"",
    )
    .await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    serde_json::from_slice(&body).expect("a JSON array of records")
}

/// How long an owner stand-in waits for the forward it expects. A forward
/// reaches it within milliseconds; a non-owner that does not forward fails
/// the test by name here instead of holding it without end.
const FORWARD_ARRIVES: Duration = Duration::from_secs(10);

/// An owner stand-in at `listener`: accept one connection, read the
/// request on it whole, and hand the connection back unanswered.
async fn accept_unanswered(listener: &tokio::net::TcpListener) -> tokio::net::TcpStream {
    let accepted = tokio::time::timeout(FORWARD_ARRIVES, async {
        let (mut socket, _) = listener.accept().await.expect("accept a forward");
        read_request(&mut socket).await;
        socket
    })
    .await;
    let Ok(socket) = accepted else {
        panic!("no forward reached the owner stand-in within {FORWARD_ARRIVES:?}");
    };
    socket
}

/// A loopback listener for an owner stand-in, and its URL.
async fn owner_stand_in() -> (tokio::net::TcpListener, String) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a port");
    let url = format!("http://{}", listener.local_addr().expect("its address"));
    (listener, url)
}

/// A loopback listener whose accept queue is full, so a new connection to
/// it never completes, its URL, and the connections that fill it.
async fn saturated_stand_in() -> (tokio::net::TcpListener, String, Vec<tokio::net::TcpStream>) {
    let socket = tokio::net::TcpSocket::new_v4().expect("a socket");
    socket
        .bind(std::net::SocketAddr::from(([127, 0, 0, 1], 0)))
        .expect("bind a port");
    let listener = socket.listen(1).expect("listen");
    let addr = listener.local_addr().expect("its address");
    let mut fillers = Vec::new();
    for _ in 0..64 {
        let connect = tokio::net::TcpStream::connect(addr);
        match tokio::time::timeout(Duration::from_millis(200), connect).await {
            Ok(Ok(filler)) => fillers.push(filler),
            Ok(Err(error)) => panic!("a filler connection was refused: {error}"),
            Err(_) => return (listener, format!("http://{addr}"), fillers),
        }
    }
    panic!("64 connections did not fill the accept queue");
}

/// The longest a forward that does not wait waits for the owner's answer to
/// begin: the owner's shard-open wait, and 5 s.
fn answer_bound(state: &State) -> Duration {
    Duration::from_millis(state.config.shard.open_wait_ms) + Duration::from_secs(5)
}

/// Read one request's head and its body, sized or chunked.
async fn read_request(socket: &mut tokio::net::TcpStream) {
    use tokio::io::AsyncReadExt;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let head = buf.windows(4).position(|w| w == b"\r\n\r\n");
        if let Some(end) = head {
            let text = String::from_utf8_lossy(&buf[..end]).to_ascii_lowercase();
            let length = text
                .lines()
                .find_map(|l| l.strip_prefix("content-length:"))
                .and_then(|v| v.trim().parse::<usize>().ok());
            let whole = match length {
                Some(n) => buf.len() >= end + 4 + n,
                None => !text.contains("chunked") || buf.ends_with(b"0\r\n\r\n"),
            };
            if whole {
                return;
            }
        }
        match socket.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_non_owner_forwards_an_append_to_the_owner_once() {
    let p = pair().await;
    create(p.addr_b, "fwd1").await;

    let (status, headers, body) =
        hreq(p.addr_a, "POST", "/v1/stream/fwd1", &[CT], br#"[{"n":1}]"#).await;
    assert!(
        status == 200 || status == 204,
        "the owner answers the forwarded append: {status} {}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(
        headers.get("streams-forwarded-to").map(String::as_str),
        Some("inst-b"),
        "the answer names the owner that served it"
    );
    assert_eq!(
        records_at(p.addr_b, "fwd1").await,
        vec![serde_json::json!({"n": 1})],
        "the owner holds the record exactly once"
    );
    let (_, at_owner, _) = hreq(
        p.addr_b,
        "GET",
        "/v1/stream/fwd1",
        &[("streams-forwarded", "test")],
        b"",
    )
    .await;
    assert_eq!(
        headers.get("stream-next-offset"),
        at_owner.get("stream-next-offset"),
        "the owner's answer is relayed with its headers: the append's next offset"
    );
    assert!(at_owner.contains_key("stream-next-offset"));

    // A non-owner already serves reads through the owner's segment-read
    // relay, so a read needs no forward and is answered here.
    let (status, _, body) = hreq(p.addr_a, "GET", "/v1/stream/fwd1", &[], b"").await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let read: Vec<serde_json::Value> = serde_json::from_slice(&body).expect("records");
    assert_eq!(read, vec![serde_json::json!({"n": 1})]);
    engine_shutdown(&p.b).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_non_owner_forwards_a_product_append_to_the_owner() {
    let p = pair().await;
    let key = [("prisma-encryption-key", PRISMA_KEY)];
    let format = br#"{"format":{"kind":"bytes"}}"#;
    let (status, _, body) = preq(p.addr_b, "PUT", "/v1/streams/fwdp", &key, format).await;
    assert_eq!(status, 201, "{}", String::from_utf8_lossy(&body));

    let (status, headers, body) =
        preq(p.addr_a, "POST", "/v1/streams/fwdp/records", &key, b"x").await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        (
            headers.get("streams-forwarded-to").map(String::as_str),
            headers.get("content-type").map(String::as_str),
        ),
        (Some("inst-b"), Some("application/json")),
        "the owner's JSON answer is relayed with its content type"
    );
    let (status, headers, body) =
        preq(p.addr_b, "POST", "/v1/streams/fwdp/records", &key, b"y").await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        headers.get("streams-forwarded-to"),
        None,
        "the owner answers its own requests"
    );
    engine_shutdown(&p.b).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_non_owner_forwards_a_create_to_the_owner() {
    let p = pair().await;
    let (status, headers, body) = hreq(p.addr_a, "PUT", "/v1/stream/fwd0", &[CT], b"").await;
    assert!(
        status == 200 || status == 201,
        "the owner answers the forwarded create: {status} {}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(
        headers.get("streams-forwarded-to").map(String::as_str),
        Some("inst-b")
    );
    assert!(
        records_at(p.addr_b, "fwd0").await.is_empty(),
        "the owner holds the new, empty stream"
    );
    engine_shutdown(&p.b).await;
}

/// A non-owner that forwarded a create holds no stale absence for the new
/// stream: the append that follows at once, at the same non-owner, is
/// forwarded and applied, through both surfaces.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_append_right_after_a_forwarded_create_reaches_the_new_stream() {
    let p = pair().await;
    let (status, _, body) = hreq(p.addr_a, "PUT", "/v1/stream/fwd9", &[CT], b"").await;
    assert_eq!(status, 201, "{}", String::from_utf8_lossy(&body));
    let (status, _, body) = hreq(p.addr_a, "POST", "/v1/stream/fwd9", &[CT], br#"[{"n":1}]"#).await;
    assert_eq!(
        status,
        204,
        "raw append after the forwarded create: {}",
        String::from_utf8_lossy(&body)
    );
    assert_eq!(
        records_at(p.addr_b, "fwd9").await,
        vec![serde_json::json!({"n": 1})]
    );

    let key = [("prisma-encryption-key", PRISMA_KEY)];
    let format = br#"{"format":{"kind":"bytes"}}"#;
    let (status, _, body) = preq(p.addr_a, "PUT", "/v1/streams/fwdq", &key, format).await;
    assert_eq!(status, 201, "{}", String::from_utf8_lossy(&body));
    let (status, _, body) = preq(p.addr_a, "POST", "/v1/streams/fwdq/records", &key, b"x").await;
    assert_eq!(
        status,
        200,
        "product append after the forwarded create: {}",
        String::from_utf8_lossy(&body)
    );
    engine_shutdown(&p.b).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_forwarded_request_is_answered_with_its_409_and_never_forwarded_again() {
    let p = pair().await;
    create(p.addr_b, "fwd2").await;

    let (status, headers, body) = hreq(
        p.addr_a,
        "POST",
        "/v1/stream/fwd2",
        &[CT, ("streams-forwarded", "inst-c")],
        br#"[{"n":1}]"#,
    )
    .await;
    assert_eq!(status, 409, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        headers.get("streams-replay-to").map(String::as_str),
        Some("inst-b")
    );
    assert!(String::from_utf8_lossy(&body).contains("not_ring_owner"));
    assert!(
        records_at(p.addr_b, "fwd2").await.is_empty(),
        "a refused forward writes nothing"
    );
    engine_shutdown(&p.b).await;
}

/// The owner a non-owner forwards to may itself have lost the stream: B's
/// ring says C owns it. B answers the forwarded request with its own 409
/// and never forwards it again, and A relays that 409 as B answered it, so
/// the client sees the owner B names in `Streams-Replay-To` and replays
/// there; `Streams-Forwarded-To` names B, which answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_second_owner_bounce_is_relayed_with_its_replay_target() {
    let p = pair().await;
    create(p.addr_b, "fwd5").await;
    let members = ["inst-a", "inst-b", "inst-c"].map(str::to_string).to_vec();
    p.b.ownership.set_ring_active(members);
    p.b.ownership.set_override("00", "inst-c");
    p.b.ownership.set_override("", "inst-c");

    let (status, headers, body) =
        hreq(p.addr_a, "POST", "/v1/stream/fwd5", &[CT], br#"[{"n":1}]"#).await;
    let body = String::from_utf8_lossy(&body);
    assert_eq!(status, 409, "{body}");
    assert_eq!(
        (
            headers.get("streams-replay-to").map(String::as_str),
            headers.get("streams-forwarded-to").map(String::as_str),
            headers.get("content-type").map(String::as_str),
        ),
        (Some("inst-c"), Some("inst-b"), Some("application/json"))
    );
    assert!(
        body.contains("not_ring_owner") && body.contains("inst-c"),
        "{body}"
    );
    engine_shutdown(&p.b).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn without_the_owners_url_a_non_owner_answers_409() {
    let p = pair().await;
    create(p.addr_b, "fwd3").await;
    p.a.peer.set_peers(HashMap::new());

    let (status, headers, body) =
        hreq(p.addr_a, "POST", "/v1/stream/fwd3", &[CT], br#"[{"n":1}]"#).await;
    assert_eq!(status, 409, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        headers.get("streams-replay-to").map(String::as_str),
        Some("inst-b")
    );
    assert!(records_at(p.addr_b, "fwd3").await.is_empty());
    engine_shutdown(&p.b).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_unreachable_owner_leaves_the_non_owner_answering_409() {
    let p = pair().await;
    create(p.addr_b, "fwd4").await;
    let closed = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a port");
    let unreachable = closed.local_addr().expect("its address");
    drop(closed);
    p.a.peer
        .set_peer("inst-b", &format!("http://{unreachable}"));

    let (status, headers, body) =
        hreq(p.addr_a, "POST", "/v1/stream/fwd4", &[CT], br#"[{"n":1}]"#).await;
    assert_eq!(status, 409, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        headers.get("streams-replay-to").map(String::as_str),
        Some("inst-b")
    );
    assert!(records_at(p.addr_b, "fwd4").await.is_empty());
    engine_shutdown(&p.b).await;
}

/// An owner that read the forwarded append and closed the connection
/// without answering may have applied it: the non-owner answers exactly
/// `503 forward_failed` with `Retry-After: 1`, not marked retryable, and
/// never the `409` with `Streams-Replay-To` a router would replay as a new
/// append. The owner stand-in read the request once: nothing retried it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_owner_that_drops_a_forwarded_request_unanswered_is_answered_503() {
    let p = pair().await;
    create(p.addr_b, "fwd6").await;
    let (owner, url) = owner_stand_in().await;
    p.a.peer.set_peer("inst-b", &url);

    let ((status, headers, body), ()) = futures_util::future::join(
        hreq(p.addr_a, "POST", "/v1/stream/fwd6", &[CT], br#"[{"n":1}]"#),
        async { drop(accept_unanswered(&owner).await) },
    )
    .await;
    assert_eq!(
        (
            status,
            serde_json::from_slice::<serde_json::Value>(&body).expect("a JSON error")["error"]
                .clone(),
        ),
        (
            503,
            serde_json::json!({
                "code": "forward_failed",
                "message": "the stream's owner did not answer the forwarded request; retry",
            })
        )
    );
    assert_eq!(
        (
            headers.get("retry-after").map(String::as_str),
            headers.get("streams-replay-to"),
            headers.get("streams-forwarded-to"),
        ),
        (Some("1"), None, None)
    );
    let again = tokio::time::timeout(std::time::Duration::from_millis(200), owner.accept()).await;
    assert!(again.is_err(), "the request was sent once, never again");
    assert!(records_at(p.addr_b, "fwd6").await.is_empty());
    engine_shutdown(&p.b).await;
}

/// A read has no side effect, so a forwarded read the owner drops
/// unanswered is safe to replay: the non-owner answers its own `409` with
/// `Streams-Replay-To` (the owner's decision of 2026-11-01), not
/// `503 forward_failed`. A raw long-poll here: a non-owner serves no wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_forwarded_read_the_owner_drops_keeps_its_409() {
    let p = pair().await;
    create(p.addr_b, "fwd11").await;
    let (owner, url) = owner_stand_in().await;
    p.a.peer.set_peer("inst-b", &url);

    let target = "/v1/stream/fwd11?offset=-1&live=long-poll&timeout=1s";
    for (method, path, hdrs) in [
        ("GET", target, &[][..]),
        ("PUT", "/v1/stream/fwd11-put", &[CT][..]),
    ] {
        let ((status, headers, body), ()) =
            futures_util::future::join(hreq(p.addr_a, method, path, hdrs, b""), async {
                drop(accept_unanswered(&owner).await)
            })
            .await;
        assert_eq!(
            (
                status,
                headers.get("streams-replay-to").map(String::as_str),
                headers.get("streams-forwarded-to")
            ),
            (409, Some("inst-b"), None),
            "{method} {path}: {}",
            String::from_utf8_lossy(&body)
        );
        assert!(String::from_utf8_lossy(&body).contains("not_ring_owner"));
    }
    engine_shutdown(&p.b).await;
}

/// An owner that accepts a forward and never answers (a stopped process, or
/// a stale URL another listener now holds) holds it no longer than the
/// forward's bound, the owner's shard-open wait and 5 s for a request that
/// does not wait. The non-owner then answers `503 forward_failed`: the
/// owner may have applied it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_silent_owner_is_answered_503_within_the_forward_bound() {
    let p = pair().await;
    create(p.addr_b, "fwd7").await;
    let (owner, url) = owner_stand_in().await;
    p.a.peer.set_peer("inst-b", &url);
    let bound = answer_bound(&p.a);

    let started = Instant::now();
    let (answer, _held) = futures_util::future::join(
        tokio::time::timeout(
            bound + Duration::from_secs(5),
            hreq(p.addr_a, "POST", "/v1/stream/fwd7", &[CT], br#"[{"n":1}]"#),
        ),
        accept_unanswered(&owner),
    )
    .await;
    let elapsed = started.elapsed();
    let Ok((status, headers, body)) = answer else {
        panic!(
            "a forward to a silent owner was not answered in {elapsed:?}; its bound is {bound:?}"
        );
    };
    let error = serde_json::from_slice::<serde_json::Value>(&body).expect("a JSON error");
    assert_eq!(
        (
            status,
            error["error"]["code"].as_str(),
            headers.get("retry-after").map(String::as_str),
            headers.get("streams-replay-to"),
        ),
        (503, Some("forward_failed"), Some("1"), None)
    );
    assert!(
        elapsed >= bound && elapsed < bound + Duration::from_secs(3),
        "answered after {elapsed:?}; the bound is {bound:?}"
    );
    engine_shutdown(&p.b).await;
}

/// An owner whose listener never completes a connection (its accept queue
/// full, its host gone) is given 1 s to connect. Nothing was sent, so the
/// non-owner answers its own `409` and the client replays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_owner_that_never_connects_leaves_the_409_within_a_second() {
    let p = pair().await;
    create(p.addr_b, "fwd8").await;
    let (_owner, url, _fillers) = saturated_stand_in().await;
    p.a.peer.set_peer("inst-b", &url);

    let started = Instant::now();
    let answer = tokio::time::timeout(
        Duration::from_secs(10),
        hreq(p.addr_a, "POST", "/v1/stream/fwd8", &[CT], br#"[{"n":1}]"#),
    )
    .await;
    let elapsed = started.elapsed();
    let Ok((status, headers, body)) = answer else {
        panic!("a forward to an owner that never connects was not answered in {elapsed:?}");
    };
    assert_eq!(status, 409, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        headers.get("streams-replay-to").map(String::as_str),
        Some("inst-b")
    );
    assert!(
        elapsed >= Duration::from_secs(1) && elapsed < Duration::from_secs(3),
        "answered after {elapsed:?}; the connect bound is 1 s"
    );
    assert!(records_at(p.addr_b, "fwd8").await.is_empty());
    engine_shutdown(&p.b).await;
}

/// Forwards waiting for their owners' answers hold at most a quarter of the
/// non-owner's in-flight cap (2 of 8 here). Past that a non-owner answers
/// its `409` at once, so an owner that never answers holds no more than that
/// share of the non-owner's active requests, and the streams the non-owner
/// owns itself keep being served: eight appends forwarded to a silent owner
/// leave two waiting and six answered `409`, and an append to a stream of
/// the non-owner's own is then admitted and applied. The two then fail
/// `503 forward_failed` when the stand-in drops them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn forwards_to_a_silent_owner_leave_the_non_owners_own_streams_served() {
    const SENT: usize = 8;
    const HELD: usize = 2;
    let (a, addr) = http_rig_owner(mem(), "inst-a").await;
    let prefix_of = |name: &str| {
        let sref = a.deployment.raw_adapter_sref(name);
        a.shards
            .prefix_for(&crate::crypto::RouteHash::for_stream(&sref).0)
    };
    let theirs = "fwd-theirs";
    let moved = prefix_of(theirs);
    let mine = (0..)
        .map(|i| format!("fwd-mine-{i}"))
        .find(|name| prefix_of(name) != moved)
        .expect("a name on another shard");
    let on_a: HashMap<String, String> = ["00", "01", "10", "11"]
        .map(|prefix| (prefix.to_string(), "inst-a".to_string()))
        .into();
    let members = ["inst-a", "inst-b"].map(str::to_string).to_vec();
    a.ownership.set_view(members, on_a);
    create(addr, theirs).await;
    create(addr, &mine).await;
    let (owner, url) = owner_stand_in().await;
    a.peer.set_peer("inst-b", &url);
    a.ownership.set_override(&moved, "inst-b");
    a.admission.set_max_inflight(8);

    let answered = AtomicUsize::new(0);
    let forwards = futures_util::future::join_all((0..SENT).map(|_| async {
        let answer = hreq(
            addr,
            "POST",
            "/v1/stream/fwd-theirs",
            &[CT],
            br#"[{"n":1}]"#,
        )
        .await;
        answered.fetch_add(1, Ordering::SeqCst);
        answer.0
    }));
    let own_append = async {
        let mut held = Vec::new();
        for _ in 0..HELD {
            held.push(accept_unanswered(&owner).await);
        }
        let deadline = Instant::now() + Duration::from_secs(2);
        while answered.load(Ordering::SeqCst) < SENT - HELD && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let path = format!("/v1/stream/{mine}");
        let answer = hreq(addr, "POST", &path, &[CT], br#"[{"n":2}]"#).await;
        // The stand-in then drops the forwards it held: each fails after it
        // was sent, a 503 at once rather than at the end of its bound.
        drop(held);
        answer
    };
    let started = Instant::now();
    let (statuses, (status, _, body)) = futures_util::future::join(forwards, own_append).await;
    assert!(
        started.elapsed() < answer_bound(&a),
        "the held forwards ended when the stand-in dropped them"
    );
    assert!(
        status == 200 || status == 204,
        "the non-owner's own append is served beside the waiting forwards: {status} {}",
        String::from_utf8_lossy(&body)
    );
    let count = |code: u16| statuses.iter().filter(|s| **s == code).count();
    assert_eq!(
        (count(409), count(503)),
        (SENT - HELD, HELD),
        "{statuses:?}"
    );
    let (status, _, body) = hreq(addr, "GET", &format!("/v1/stream/{mine}"), &[], b"").await;
    assert_eq!(status, 200);
    assert_eq!(
        serde_json::from_slice::<Vec<serde_json::Value>>(&body).expect("records"),
        vec![serde_json::json!({"n": 2})]
    );
    engine_shutdown(&a).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_body_read_past_the_kept_bound_keeps_its_409() {
    let p = pair().await;
    let key = [("prisma-encryption-key", PRISMA_KEY)];
    let format = br#"{"format":{"kind":"bytes"}}"#;
    let (status, _, body) = preq(p.addr_b, "PUT", "/v1/streams/fwdk", &key, format).await;
    assert_eq!(status, 201, "{}", String::from_utf8_lossy(&body));

    // Within the bound, the record is forwarded; one byte past it, the
    // handler has read what cannot be sent again.
    let within = vec![b'k'; 64 << 10];
    let (status, _, body) = preq(p.addr_a, "POST", "/v1/streams/fwdk/records", &key, &within).await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let past = vec![b'k'; (64 << 10) + 1];
    let (status, headers, body) =
        preq(p.addr_a, "POST", "/v1/streams/fwdk/records", &key, &past).await;
    assert_eq!(status, 409, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        headers.get("streams-replay-to").map(String::as_str),
        Some("inst-b")
    );
    engine_shutdown(&p.b).await;
}

/// A raw append reads its whole body at the non-owner before ownership
/// resolves (the body is buffered, then the shard is resolved), as a product
/// append does: one past 64 KiB keeps its `409`, and nothing reaches the
/// owner. So a forward never streams a client's body upload: what it sends
/// is the at most 64 KiB the handler already read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_raw_append_read_past_the_kept_bound_keeps_its_409() {
    let p = pair().await;
    create(p.addr_b, "fwdr").await;
    let past = format!(r#"[{{"pad":"{}"}}]"#, "k".repeat(64 << 10));
    let (status, headers, body) =
        hreq(p.addr_a, "POST", "/v1/stream/fwdr", &[CT], past.as_bytes()).await;
    assert_eq!(status, 409, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        (
            headers.get("streams-replay-to").map(String::as_str),
            headers.get("streams-forwarded-to"),
        ),
        (Some("inst-b"), None)
    );
    assert!(records_at(p.addr_b, "fwdr").await.is_empty());
    engine_shutdown(&p.b).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_non_owner_forwards_a_live_feed_connect_to_the_owner() {
    let p = pair().await;
    let key = [("prisma-encryption-key", PRISMA_KEY)];
    let format = br#"{"format":{"kind":"bytes"}}"#;
    let (status, _, body) = preq(p.addr_b, "PUT", "/v1/streams/fwdl", &key, format).await;
    assert_eq!(status, 201, "{}", String::from_utf8_lossy(&body));

    let mut feed = lf_connect(p.addr_a, "fwdl", "?cursor=beginning").await;
    let (head, _) = hub_sse_collect(&mut feed, 15, |t| t.contains("\r\n\r\n")).await;
    let head = head.to_ascii_lowercase();
    assert!(
        head.starts_with("http/1.1 200"),
        "the owner serves the feed:\n{head}"
    );
    assert!(
        head.contains("streams-forwarded-to: inst-b"),
        "a non-owner forwards the connect to the owner:\n{head}"
    );
    drop(feed);
    engine_shutdown(&p.b).await;
}

/// An enforce-mode instance named `instance` over `store` that serves the
/// cell fixture's project 0 (its key, policy and credential).
async fn enforce_rig(
    store: Arc<dyn object_store::ObjectStore>,
    instance: &str,
    runtime: RigRuntime,
) -> (State, Addr) {
    use super::fixture_cell::{cell_keys, credential, grant, policy, project};
    let now = crate::shard::now_ms() / 1000;
    let svc = Arc::new(
        crate::auth::AuthService::new(
            crate::auth::AuthMode::Enforce,
            "https://auth.prisma.io".into(),
            "test-cell",
        )
        .unwrap(),
    );
    svc.publish_jwks(cell_keys(now)).unwrap();
    let pid = crate::tenant::ProjectId::new(&project(0)).unwrap();
    let quotas = crate::project_policy::ProjectQuotas::default();
    svc.publish_policies(crate::project_policy::PolicySnapshot {
        projects: HashMap::from([(pid, policy(0, quotas))]),
        fetched_at_unix: now,
        feed_version: 1,
    })
    .unwrap();
    svc.publish_grants(crate::project_policy::GrantSnapshot {
        credentials: HashMap::from([(Arc::from(credential(0).as_str()), grant(0, 1))]),
        fetched_at_unix: now,
        feed_version: 1,
    })
    .unwrap();
    let options = super::fixture_http::HttpRigOptions {
        instance: Some(instance.to_string()),
        auth_service: Some(svc),
        ..Default::default()
    };
    super::fixture_http::http_rig_build(store, runtime, options)
        .await
        .parts()
}

/// A project's creates at the instance that does not own their shards are
/// answered there without admitting the project (tuning P2 item 3a): the
/// product create is forwarded to its owner, the queue create is answered
/// `409 not_ring_owner` naming it; the receiving instance's tracker holds
/// no entry and the owner's holds one, so a fleet of N instances tracks each project once, not on
/// every instance that receives its creates. Before: the forwarding
/// instance admitted the project too, so 100,000 tenants on 4 instances
/// passed each one's 32,768-entry tracker within the create burst.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forwarded_create_is_admitted_only_at_the_owner() {
    use super::fixture_cell::{CREATE, Token};
    let store = mem();
    let (a, addr_a) = enforce_rig(store.clone(), "inst-a", RigRuntime::first()).await;
    let (b, addr_b) = enforce_rig(store, "inst-b", RigRuntime::incarnation(1)).await;
    ring(&a, "inst-b");
    ring(&b, "inst-b");
    a.peer.set_peer("inst-b", &format!("http://{addr_b}"));
    let bearer = Token::of(0).bearer();
    let headers = [
        ("authorization", bearer.as_str()),
        ("prisma-encryption-key", PRISMA_KEY),
    ];
    let (status, h, body) = preq(addr_a, "PUT", "/v1/streams/orders", &headers, CREATE).await;
    assert_eq!(
        (status, h.get("streams-forwarded-to").map(String::as_str)),
        (201, Some("inst-b")),
        "the product create is forwarded: {}",
        String::from_utf8_lossy(&body)
    );
    // Queue creates are also forwarded to the owner (edge #284) without
    // admitting at the non-owner: project 0 is a streams container, so the
    // owner answers 409 container_kind_mismatch with Streams-Forwarded-To.
    let (status, h, body) = preq(addr_a, "PUT", "/v1/queues/jobs", &headers, b"").await;
    assert_eq!(
        (status, h.get("streams-forwarded-to").map(String::as_str)),
        (409, Some("inst-b")),
        "the queue create is forwarded to its owner: {}",
        String::from_utf8_lossy(&body)
    );
    let opt_out = [
        ("authorization", bearer.as_str()),
        ("prisma-encryption-key", PRISMA_KEY),
        ("streams-forwarded", "opt-out"),
    ];
    let (status, h, _) = preq(addr_a, "PUT", "/v1/queues/jobs", &opt_out, b"").await;
    assert_eq!(
        (status, h.get("streams-replay-to").map(String::as_str)),
        (409, Some("inst-b")),
        "the opted-out queue create names its owner without admitting"
    );
    assert_eq!(
        (a.quotas.stats().0, b.quotas.stats().0),
        (0, 1),
        "the project is tracked at its owner only"
    );
    engine_shutdown(&a).await;
    engine_shutdown(&b).await;
}

/// Wait until `state`'s write gate judges `count`, at most `within`: whether it did.
async fn judged_at(state: &State, count: i64, within: Duration) -> bool {
    let deadline = Instant::now() + within;
    while state.admission.judged() != count {
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    true
}

/// **A forwarded write holds its place in the write gate's count only while it is forwarded**
/// (edge change #272, Addendum 27's second condition): a raw append the non-owner forwards is
/// counted from the forward's start, at the call site (`http::forward`, `park::forwarding`), and
/// the count is back where it was however the forward ends: the owner answers, the owner never
/// connects (the non-owner answers its `409`), the owner is silent past the forward's bound
/// (`503 forward_failed`), or the client drops the request while it is forwarded (the place
/// returns with the served request, at the latest at the forward's bound). A count left behind
/// on any of these would lower the write gate's line for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_forwarded_writes_place_in_the_write_gate_returns_however_the_forward_ends() {
    let p = pair().await;
    p.a.admission.set_max_inflight(512);
    for name in ["fgA", "fgB", "fgC", "fgD"] {
        create(p.addr_b, name).await;
    }
    let base = p.a.admission.judged();
    let append = |path: &'static str| hreq(p.addr_a, "POST", path, &[CT], br#"[{"n":1}]"#);

    let (status, _, _) = append("/v1/stream/fgA").await;
    assert!(status < 300, "answered by the owner: {status}");
    assert!(
        judged_at(&p.a, base, Duration::from_secs(5)).await,
        "answered: the count is back"
    );

    let (_owner, url, _fillers) = saturated_stand_in().await;
    p.a.peer.set_peer("inst-b", &url);
    let held = async { judged_at(&p.a, base + 1, Duration::from_millis(900)).await };
    let ((status, _, _), counted) =
        futures_util::future::join(append("/v1/stream/fgB"), held).await;
    assert_eq!(
        (status, counted),
        (409, true),
        "never connects: counted while it tried"
    );
    assert!(
        judged_at(&p.a, base, Duration::from_secs(5)).await,
        "never connects: back"
    );

    let (owner, url) = owner_stand_in().await;
    p.a.peer.set_peer("inst-b", &url);
    let silent = async {
        let socket = accept_unanswered(&owner).await;
        let counted = judged_at(&p.a, base + 1, Duration::from_secs(1)).await;
        (socket, counted)
    };
    let ((status, _, _), (_socket, counted)) =
        futures_util::future::join(append("/v1/stream/fgC"), silent).await;
    assert_eq!(
        (status, counted),
        (503, true),
        "timed out: counted while it waited"
    );
    assert!(
        judged_at(&p.a, base, Duration::from_secs(5)).await,
        "timed out: back"
    );

    let dropped = tokio::time::timeout(Duration::from_secs(10), async {
        let request = append("/v1/stream/fgD");
        let silent = async {
            let socket = accept_unanswered(&owner).await;
            assert!(
                judged_at(&p.a, base + 1, Duration::from_secs(1)).await,
                "counted"
            );
            socket
        };
        futures_util::future::select(Box::pin(request), Box::pin(silent)).await;
    });
    assert!(
        dropped.await.is_ok(),
        "the forward reached the silent owner"
    );
    // The non-owner learns of the drop when it next writes to the client, at the latest when the
    // forward's own bound answers it.
    let back = answer_bound(&p.a) + Duration::from_secs(5);
    assert!(
        judged_at(&p.a, base, back).await,
        "dropped: the count is back"
    );
    engine_shutdown(&p.b).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_forward_eligible_non_owner_skips_revalidating_an_expired_cached_stream() {
    use super::fixture_cell::{CREATE, Token, project};
    let store = mem();
    let (a, addr_a) = enforce_rig(store.clone(), "inst-a", RigRuntime::first()).await;
    let (b, addr_b) = enforce_rig(store, "inst-b", RigRuntime::incarnation(1)).await;
    ring(&a, "inst-b");
    ring(&b, "inst-b");
    a.peer.set_peer("inst-b", &format!("http://{addr_b}"));

    let bearer = Token::of(0).bearer();
    let auth = [
        ("authorization", bearer.as_str()),
        ("prisma-encryption-key", PRISMA_KEY),
    ];
    let p_skip = "/v1/streams/fwdskip/records";
    let (s, _, body) = preq(addr_b, "PUT", "/v1/streams/fwdskip", &auth, CREATE).await;
    assert_eq!(s, 201, "{}", String::from_utf8_lossy(&body));

    // Warm A's descriptor cache with one forwarded append.
    let (s, _, body) = preq(addr_a, "POST", p_skip, &auth, br#"{"k":1}"#).await;
    assert_eq!(s, 200, "{}", String::from_utf8_lossy(&body));

    let proj = crate::tenant::ProjectId::new(&project(0)).unwrap();
    let sref = proj.stream_ref("fwdskip");
    a.registry.expire_cache_for_tests(&sref);
    a.registry.fail_next_get("fwdskip");

    // Forward-eligible + known peer + cached unsplit stream: skips `registry.get`.
    let (s, h, body) = preq(addr_a, "POST", p_skip, &auth, br#"{"k":2}"#).await;
    assert_eq!(s, 200, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        h.get("streams-forwarded-to").map(String::as_str),
        Some("inst-b")
    );
    // Confirm the fast path left `fail_next_get` untouched (kills `if !last` -> `if last`).
    assert!(a.registry.get(&sref).await.is_err());

    // If the peer rejects a fast-path forward with 409 (e.g. post-split ownership
    // change), A must invalidate its stale cached descriptor so retries do not livelock.
    ring(&b, "inst-a");
    let (s, _, _) = preq(addr_a, "POST", p_skip, &auth, br#"{"k":20}"#).await;
    assert_eq!(s, 409);
    assert!(a.registry.held_descriptor(&sref).is_none());
    ring(&b, "inst-b");
    let (s, _, body) = preq(addr_a, "POST", p_skip, &auth, br#"{"k":21}"#).await;
    assert_eq!(s, 200, "{}", String::from_utf8_lossy(&body));
    a.registry.expire_cache_for_tests(&sref);
    a.registry.fail_next_get("fwdskip");

    // An uncached stream must not use the fast path (its armed `fail_next_get` is consumed).
    a.registry.fail_next_get("fwdmiss");
    let _ = preq(
        addr_a,
        "POST",
        "/v1/streams/fwdmiss/records",
        &auth,
        br#"{"k":3}"#,
    )
    .await;
    assert!(a.registry.get(&proj.stream_ref("fwdmiss")).await.is_ok());

    // Already-forwarded request is NOT forward-eligible: must hit `registry.get`,
    // consuming the `fail_next_get` that the fast-path call above left armed.
    let fwd = [
        ("authorization", bearer.as_str()),
        ("prisma-encryption-key", PRISMA_KEY),
        ("streams-forwarded", "1"),
    ];
    let _ = preq(addr_a, "POST", p_skip, &fwd, br#"{"k":4}"#).await;
    assert!(
        a.registry.get(&sref).await.is_ok(),
        "ineligible request must have consulted registry.get"
    );

    // Without a known peer, the fast path must not bypass `registry.get`.
    a.peer.set_peers(HashMap::new());
    a.registry.expire_cache_for_tests(&sref);
    a.registry.fail_next_get("fwdskip");
    let _ = preq(addr_a, "POST", p_skip, &auth, br#"{"k":5}"#).await;
    assert!(
        a.registry.get(&sref).await.is_ok(),
        "missing peer must have consulted registry.get"
    );

    engine_shutdown(&a).await;
    engine_shutdown(&b).await;
}

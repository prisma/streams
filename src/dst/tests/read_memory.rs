//! Read memory (shared-cells PLAN step 6, finding H3). A page read reserves
//! the bytes its page may hold before it runs and its response body holds
//! the page's exact bytes until the body ends, in its project's read bytes
//! (counted in its memory pressure, bounded by its memory line) and in the
//! instance's read memory (waited for, then refused). A read waiting for
//! data holds nothing, and a parked wait weighs in its project's pressure.
//!
//! Every client here that "never reads" sends its request over a socket
//! with a 4 KiB receive buffer and leaves the response unread, so the
//! server cannot finish writing a page of megabytes: its body is held
//! until the client leaves.

use super::fixture_cell::{Cell, CellSpec, open_cell, project};
use super::fixture_http::engine_shutdown;
use super::fixture_requests::PRISMA_KEY;
use super::read_memory_wakes::woken_at_a_full_line;
use crate::tenant::ProjectId;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

pub(super) const MIB: u64 = 1 << 20;
/// The default page budget a read without `maxBytes` reserves.
pub(super) const PAGE_BUDGET: u64 = 8 * MIB;
pub(super) const RECORDS: &str = "/v1/streams/big/records";

/// Record `n`: a JSON object of 64 KiB and a few bytes.
pub(super) fn padded(n: usize) -> String {
    format!(r#"{{"n":{n},"pad":"{}"}}"#, "x".repeat(64 * 1024))
}

/// Project `i`'s JSON stream `big`: 48 records of 64 KiB appended in one
/// batch. Returns the length of the page a whole read of it renders.
pub(super) async fn big_stream(cell: &Cell, i: usize) -> u64 {
    let created = cell
        .call(
            i,
            "PUT",
            "/v1/streams/big",
            br#"{"format":{"kind":"json"}}"#,
        )
        .await;
    assert_eq!(created.0, 201);
    let records: Vec<String> = (0..48).map(padded).collect();
    let batch = format!("[{}]", records.join(","));
    let appended = cell
        .call(i, "POST", "/v1/streams/big/records:batch", batch.as_bytes())
        .await;
    assert_eq!(appended.0, 200, "{}", String::from_utf8_lossy(&appended.2));
    let (status, _, page) = cell.call(i, "GET", RECORDS, b"").await;
    assert_eq!(status, 200);
    let page: serde_json::Value = serde_json::from_slice(&page).unwrap();
    assert_eq!(
        page.as_array().map(Vec::len),
        Some(48),
        "one page holds all"
    );
    u64::try_from(page.to_string().len()).unwrap()
}

/// Send `method path body` as project `i` and never read the response.
pub(super) async fn never_read(
    cell: &Cell,
    i: usize,
    method: &str,
    path: &str,
    body: &[u8],
) -> TcpStream {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let mut stream = socket.connect(cell.addr).await.unwrap();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nhost: rig\r\nauthorization: {}\r\nprisma-encryption-key: {PRISMA_KEY}\r\ncontent-length: {}\r\n\r\n",
        cell.bearers[i],
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    stream
}

/// (project `i`'s read bytes, the instance's read memory).
pub(super) fn ledgers(cell: &Cell, i: usize) -> (u64, u64) {
    let id = ProjectId::new(&project(i)).unwrap();
    let held = cell.state.quotas.read_bytes(&id).map_or(0, |b| b.held());
    (held, cell.state.admission.read_memory().0)
}

/// The ledgers once they read `want`, or after 10 s.
pub(super) async fn settle_at(cell: &Cell, i: usize, want: (u64, u64)) -> (u64, u64) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while ledgers(cell, i) != want && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    ledgers(cell, i)
}

/// A page's body holds the page's exact bytes in its project's read bytes
/// and in the instance's read memory while its client has not read it,
/// and releases them when the client leaves; a scan's page is held the same
/// way, and a client that reads its page leaves nothing held. Before: nothing was held once the handler returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_page_is_held_until_its_client_reads_it_or_leaves() {
    let cell = open_cell(CellSpec::open(1)).await;
    let page = big_stream(&cell, 0).await;
    let first = never_read(&cell, 0, "GET", RECORDS, b"").await;
    assert_eq!(settle_at(&cell, 0, (page, page)).await, (page, page), "one");
    let second = never_read(&cell, 0, "GET", RECORDS, b"").await;
    let two = (2 * page, 2 * page);
    assert_eq!(settle_at(&cell, 0, two).await, two, "two");
    drop(first);
    assert_eq!(
        settle_at(&cell, 0, (page, page)).await,
        (page, page),
        "one left"
    );
    drop(second);
    assert_eq!(settle_at(&cell, 0, (0, 0)).await, (0, 0), "both left");

    let (status, _, scanned) = cell.call(0, "GET", "/v1/streams/big:scan", b"").await;
    assert_eq!(status, 200);
    let scan = u64::try_from(scanned.len()).unwrap();
    let scanning = never_read(&cell, 0, "GET", "/v1/streams/big:scan", b"").await;
    assert_eq!(
        settle_at(&cell, 0, (scan, scan)).await,
        (scan, scan),
        "scan"
    );
    drop(scanning);
    assert_eq!(settle_at(&cell, 0, (0, 0)).await, (0, 0), "scan left");

    let (status, _, read) = cell.call(0, "GET", RECORDS, b"").await;
    assert_eq!((status, u64::try_from(read.len()).unwrap()), (200, page));
    assert_eq!(
        settle_at(&cell, 0, (0, 0)).await,
        (0, 0),
        "a page read whole"
    );
    engine_shutdown(&cell.state).await;
}

/// A project whose bodies hold its memory line waits for its own memory
/// and is refused its next read after 2 s (429 `container_memory_pressure`,
/// retryable), while its neighbour reads at once; a read waiting when one
/// of its unread pages is released is admitted then. With the line at three
/// pages plus `READ_REQUEST_STATE_BYTES` (512 KiB, edge change #280) and
/// 64 KiB, a project's third unread deep read still fits while fetching and
/// settles to three pages, and its fourth deep read's request state plus
/// initial reservation does not. Before: every read was admitted at once,
/// whatever its project's bodies held.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_project_at_its_memory_line_waits_and_is_refused_and_its_neighbour_is_not() {
    let cell = open_cell(CellSpec::open(2)).await;
    let page = big_stream(&cell, 0).await;
    assert_eq!(big_stream(&cell, 1).await, page);
    cell.state.admission.set_project_memory_pressure_bytes(
        3 * page + crate::admission::read_memory::READ_REQUEST_STATE_BYTES + 64 * 1024,
    );
    let mut unread = Vec::new();
    for held in 1..=3 {
        unread.push(never_read(&cell, 0, "GET", RECORDS, b"").await);
        let want = (held * page, held * page);
        assert_eq!(settle_at(&cell, 0, want).await, want, "{held} unread");
    }
    let started = Instant::now();
    let (status, headers, body) = cell.call(0, "GET", RECORDS, b"").await;
    let waited = started.elapsed();
    let refusal: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        (
            status,
            refusal["error"]["code"].as_str(),
            headers.get("retry-after").map(String::as_str)
        ),
        (429, Some("container_memory_pressure"), Some("1")),
        "the fourth read"
    );
    assert!(waited >= Duration::from_secs(2), "refused after {waited:?}");
    let started = Instant::now();
    let (status, _, read) = cell.call(1, "GET", RECORDS, b"").await;
    assert_eq!(
        (status, u64::try_from(read.len()).unwrap()),
        (200, page),
        "the neighbour"
    );
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the neighbour waits for nothing"
    );
    assert_eq!(ledgers(&cell, 0), (3 * page, 3 * page), "nothing more held");

    let started = Instant::now();
    let waiting = cell.call(0, "GET", RECORDS, b"");
    let leave = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        unread.pop();
    };
    let ((status, _, read), ()) = futures_util::future::join(waiting, leave).await;
    let waited = started.elapsed();
    assert_eq!((status, u64::try_from(read.len()).unwrap()), (200, page));
    assert!(
        waited >= Duration::from_millis(500) && waited < Duration::from_secs(2),
        "admitted after {waited:?}"
    );
    unread.clear();
    assert_eq!(settle_at(&cell, 0, (0, 0)).await, (0, 0));
    engine_shutdown(&cell.state).await;
}

/// The instance's read memory is waited for, then refused: with room for
/// two pages and 64 KiB, a read beside two unread pages waits 2 s for its
/// initial reservation (256 KiB) and is refused (503 `read_memory_busy`,
/// retryable), a read asking for 4 KiB fits beside them at once, and a read
/// that is waiting when a page is released is admitted then. Before: every
/// read was admitted at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_read_waits_for_the_instance_read_memory_and_is_refused_after_the_wait() {
    let cell = open_cell(CellSpec::open(2)).await;
    let page = big_stream(&cell, 0).await;
    big_stream(&cell, 1).await;
    cell.state
        .admission
        .set_read_memory_capacity(2 * page + 64 * 1024);
    let first = never_read(&cell, 0, "GET", RECORDS, b"").await;
    assert_eq!(settle_at(&cell, 0, (page, page)).await, (page, page));
    let second = never_read(&cell, 0, "GET", RECORDS, b"").await;
    let two = (2 * page, 2 * page);
    assert_eq!(settle_at(&cell, 0, two).await, two);

    let started = Instant::now();
    let (status, headers, body) = cell.call(1, "GET", RECORDS, b"").await;
    let waited = started.elapsed();
    let refusal: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        (
            status,
            refusal["error"]["code"].as_str(),
            headers.get("retry-after").map(String::as_str)
        ),
        (503, Some("read_memory_busy"), Some("1")),
    );
    assert!(waited >= Duration::from_secs(2), "refused after {waited:?}");

    let small = "/v1/streams/big/records?maxBytes=4096";
    let (status, _, _) = cell.call(1, "GET", small, b"").await;
    assert_eq!(status, 200, "a 4 KiB page fits");

    let started = Instant::now();
    let waiting = cell.call(1, "GET", RECORDS, b"");
    let release = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        drop(second);
    };
    let ((status, _, read), ()) = futures_util::future::join(waiting, release).await;
    let waited = started.elapsed();
    assert_eq!((status, u64::try_from(read.len()).unwrap()), (200, page));
    assert!(
        waited >= Duration::from_millis(500) && waited < Duration::from_secs(2),
        "admitted after {waited:?}"
    );
    drop(first);
    assert_eq!(settle_at(&cell, 0, (0, 0)).await, (0, 0));
    engine_shutdown(&cell.state).await;
}

/// Long-polls waiting for data hold no read memory: with room for one
/// page budget, four waiting long-polls leave both ledgers at zero and a
/// read beside them is admitted at once; the append that wakes them is
/// served to each and released when each body ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn waiting_long_polls_hold_no_read_memory() {
    let cell = open_cell(CellSpec::open(1)).await;
    let created = cell
        .call(0, "PUT", "/v1/streams/lp", br#"{"format":{"kind":"json"}}"#)
        .await;
    assert_eq!(created.0, 201);
    cell.state.admission.set_read_memory_capacity(PAGE_BUDGET);
    let poll = "/v1/streams/lp/records:long-poll?cursor=now&waitMs=5000";
    let polls = (0..4).map(|_| cell.call(0, "GET", poll, b""));
    let observe = async {
        let deadline = Instant::now() + Duration::from_secs(10);
        while cell.state.admission.parked() < 4 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let parked = cell.state.admission.parked();
        let held = ledgers(&cell, 0);
        let started = Instant::now();
        let (status, _, _) = cell.call(0, "GET", "/v1/streams/lp/records", b"").await;
        let read = (status, started.elapsed() < Duration::from_secs(1));
        let appended = cell
            .call(0, "POST", "/v1/streams/lp/records", br#"{"n":1}"#)
            .await;
        (parked, held, read, appended.0)
    };
    let (answers, observed) =
        futures_util::future::join(futures_util::future::join_all(polls), observe).await;
    assert_eq!(observed, (4, (0, 0), (200, true), 200));
    for (status, _, body) in answers {
        assert_eq!((status, body.as_slice()), (200, br#"[{"n":1}]"#.as_slice()));
    }
    assert_eq!(settle_at(&cell, 0, (0, 0)).await, (0, 0));
    engine_shutdown(&cell.state).await;
}

/// A parked wait weighs 48 KiB in its project's memory pressure (model
/// version 2): three parked long-polls on an idle stream are exactly
/// 3 x 48 KiB, and nothing once they end. Before: parked waits weighed
/// nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn parked_waits_weigh_in_their_projects_pressure() {
    let cell = open_cell(CellSpec::open(1)).await;
    let created = cell
        .call(0, "PUT", "/v1/streams/lp", br#"{"format":{"kind":"json"}}"#)
        .await;
    assert_eq!(created.0, 201);
    let entry = cell
        .state
        .quotas
        .pressure_handle(&ProjectId::new(&project(0)).unwrap())
        .unwrap();
    assert_eq!(entry.estimated_pressure_bytes(), 0);
    let poll = "/v1/streams/lp/records:long-poll?cursor=now&waitMs=1500";
    let polls = (0..3).map(|_| cell.call(0, "GET", poll, b""));
    let observe = async {
        let deadline = Instant::now() + Duration::from_secs(10);
        while cell.state.admission.parked() < 3 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        entry.estimated_pressure_bytes()
    };
    let (answers, parked) =
        futures_util::future::join(futures_util::future::join_all(polls), observe).await;
    assert_eq!(parked, 3 * 48 * 1024);
    assert!(answers.iter().all(|(status, _, _)| *status == 204));
    assert_eq!(entry.estimated_pressure_bytes(), 0);
    assert_eq!(crate::quota::pressure_model_json()["version"], 3);
    engine_shutdown(&cell.state).await;
}

/// Project `i`'s default read of its stream `big`: (status, error code,
/// answered within 1 s).
pub(super) async fn prompt_read(cell: &Cell, i: usize) -> (u16, Option<String>, bool) {
    let started = Instant::now();
    let (status, _, body) = cell.call(i, "GET", RECORDS, b"").await;
    let code = serde_json::from_slice::<serde_json::Value>(&body)
        .ok()
        .and_then(|v| v["error"]["code"].as_str().map(str::to_string));
    (status, code, started.elapsed() < Duration::from_secs(1))
}

/// The ledgers once they have not moved for 300 ms, or after 10 s.
pub(super) async fn at_rest(cell: &Cell, i: usize) -> (u64, u64) {
    let deadline = Instant::now() + Duration::from_secs(10);
    let (mut last, mut since) = (ledgers(cell, i), Instant::now());
    while Instant::now() < deadline && since.elapsed() < Duration::from_millis(300) {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let now = ledgers(cell, i);
        if now != last {
            (last, since) = (now, Instant::now());
        }
    }
    last
}

/// `polls` long-polls of project 0 on its empty stream `lp`, each from a
/// client that never reads, parked holding nothing.
pub(super) async fn parked_polls(cell: &Cell, polls: usize, query: &str) -> Vec<TcpStream> {
    let created = cell
        .call(0, "PUT", "/v1/streams/lp", br#"{"format":{"kind":"json"}}"#)
        .await;
    assert_eq!(created.0, 201);
    let poll = format!("/v1/streams/lp/records:long-poll?cursor=now&{query}");
    let mut sockets = Vec::new();
    for _ in 0..polls {
        sockets.push(never_read(cell, 0, "GET", &poll, b"").await);
    }
    let parked = i64::try_from(polls).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while cell.state.admission.parked() < parked && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        (cell.state.admission.parked(), ledgers(cell, 0)),
        (parked, (0, 0)),
        "parked, holding nothing while they wait"
    );
    sockets
}

/// `n` records of 64 KiB appended to project 0's stream `lp` in one batch.
pub(super) async fn append_to_lp(cell: &Cell, n: usize) {
    let records: Vec<String> = (0..n).map(padded).collect();
    let batch = format!("[{}]", records.join(","));
    let path = "/v1/streams/lp/records:batch";
    let appended = cell.call(0, "POST", path, batch.as_bytes()).await;
    assert_eq!(appended.0, 200, "{}", String::from_utf8_lossy(&appended.2));
}

/// A woken long-poll takes its read reservation again before it renders
/// (isolation review F1): twelve of project 0's long-polls of 1 MiB each,
/// from clients that never read, woken together by one append of
/// 15 x 64 KiB while unread pages hold its line but for 64 KiB, take
/// nothing, answer no byte and stay parked, and project 1 reads at once
/// beside them; once the pages leave they hold at most the line, project
/// 1 still reads at once, and each answers its page
/// (`read_memory_wakes::woken_at_a_full_line`). Before: each woken page
/// was charged unreserved and sent, so all twelve answered and none stayed
/// parked; on macOS project 0 held 18,092,778 B against its line of
/// 6,358,702 B and project 1 was refused 503 `read_memory_busy`, while
/// Linux, taking each page whole, showed only the two unread pages.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_projects_woken_long_polls_stay_inside_its_line_and_its_neighbour_reads() {
    woken_at_a_full_line(12, "waitMs=20000&maxBytes=1048576", 15).await;
}

/// The same with long-polls that leave `maxBytes` to its default (capacity
/// review C2): 32 of them, woken by one append of 48 x 64 KiB, each take
/// what was appended (at most the default page budget) before reading
/// their 1 MiB tail page, so none renders beside unread pages that hold
/// the line but for 64 KiB, and once the pages leave project 0 holds at
/// most its line and project 1 reads at once beside it. Before: the woken
/// pages were charged unreserved and sent, so all 32 answered and none
/// stayed parked (on macOS project 0 held 37,758,798 B).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn woken_default_long_polls_stay_inside_their_projects_line_and_its_neighbour_reads() {
    woken_at_a_full_line(32, "waitMs=20000", 48).await;
}

/// A woken long-poll whose page finds no room in the read memory before
/// its wait ends answers as a timeout (204) holding its cursor and charges
/// nothing; a read from that cursor serves the record once there is room.
/// The instance's read memory is one page of `big`, which an unread page
/// holds (its project's line could not be: the append that wakes the
/// poll would latch, phase B item B8). Before: the woken page was rendered
/// and served (200) past the line.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_woken_long_poll_without_room_ends_its_wait_as_a_timeout_holding_its_cursor() {
    let cell = open_cell(CellSpec::open(1)).await;
    let page = big_stream(&cell, 0).await;
    let created = cell
        .call(0, "PUT", "/v1/streams/lp", br#"{"format":{"kind":"json"}}"#)
        .await;
    assert_eq!(created.0, 201);
    cell.state.admission.set_read_memory_capacity(page);
    let started = Instant::now();
    let poll = "/v1/streams/lp/records:long-poll?cursor=now&waitMs=1500";
    let waiting = cell.call(0, "GET", poll, b"");
    let wake = async {
        let deadline = Instant::now() + Duration::from_secs(10);
        while cell.state.admission.parked() < 1 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let unread = never_read(&cell, 0, "GET", RECORDS, b"").await;
        let held = settle_at(&cell, 0, (page, page)).await;
        let appended = cell
            .call(0, "POST", "/v1/streams/lp/records", br#"{"n":1}"#)
            .await;
        (unread, held, appended.0)
    };
    let ((status, headers, body), (unread, held, appended)) =
        futures_util::future::join(waiting, wake).await;
    let waited = started.elapsed();
    assert_eq!(
        (held, appended, status, body.len(), ledgers(&cell, 0)),
        ((page, page), 200, 204, 0, (page, page)),
        "the woken long-poll, after {waited:?}"
    );
    assert!(
        waited >= Duration::from_millis(1400),
        "answered after {waited:?}"
    );
    drop(unread);
    assert_eq!(settle_at(&cell, 0, (0, 0)).await, (0, 0));
    let cursor = &headers["prisma-next-cursor"];
    let from = format!("/v1/streams/lp/records?cursor={cursor}");
    let (status, _, read) = cell.call(0, "GET", &from, b"").await;
    assert_eq!((status, read.as_slice()), (200, br#"[{"n":1}]"#.as_slice()));
    engine_shutdown(&cell.state).await;
}

/// The answer to a long-poll on project 0's `lp` (created here) that
/// parks, finds an unread page of `big` holding all the instance's read
/// memory when it wakes, and is woken by `then` (a request on `lp`):
/// (its status, headers, body, the wait in ms, `then`'s status). The
/// unread page is released before it returns.
async fn woken_at_the_line(cell: &Cell, poll: &str, then: (&str, &str, &[u8])) -> WokenAnswer {
    let page = big_stream(cell, 0).await;
    assert_eq!(settle_at(cell, 0, (0, 0)).await, (0, 0), "big's read left");
    let created = cell
        .call(0, "PUT", "/v1/streams/lp", br#"{"format":{"kind":"json"}}"#)
        .await;
    assert_eq!(created.0, 201);
    cell.state.admission.set_read_memory_capacity(page);
    let started = Instant::now();
    let wake = async {
        let deadline = Instant::now() + Duration::from_secs(10);
        while cell.state.admission.parked() < 1 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let unread = never_read(cell, 0, "GET", RECORDS, b"").await;
        assert_eq!(settle_at(cell, 0, (page, page)).await, (page, page));
        let (method, path, body) = then;
        (unread, cell.call(0, method, path, body).await.0)
    };
    let ((status, headers, body), (unread, woke)) =
        futures_util::future::join(cell.call(0, "GET", poll, b""), wake).await;
    let waited = started.elapsed().as_millis();
    drop(unread);
    assert_eq!(settle_at(cell, 0, (0, 0)).await, (0, 0));
    (status, headers, body, waited, woke)
}

type WokenAnswer = (
    u16,
    std::collections::HashMap<String, String>,
    Vec<u8>,
    u128,
    u16,
);

/// Waits, up to 10 s, until `ready` holds.
pub(super) async fn until(ready: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !ready() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(ready(), "never ready");
}

/// An applied long-poll woken by records the read memory has no room
/// for answers its timeout with its durable cursor at the durable frontier
/// it waited with, never past it (`resumed` caps the durable position at
/// the start). With the shard's dispatch held, r1 is applied but not
/// durable when the poll starts from the applied tail, and r2 wakes it;
/// once dispatch resumes, a read from that durable cursor serves r1 and r2.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_woken_long_poll_on_applied_records_without_room_keeps_its_durable_cursor_at_the_frontier()
 {
    const LP: &str = "/v1/streams/lp/records";
    let cell = open_cell(CellSpec::open(1)).await;
    let page = big_stream(&cell, 0).await;
    let json = br#"{"format":{"kind":"json"}}"#;
    assert_eq!(cell.call(0, "PUT", "/v1/streams/lp", json).await.0, 201);
    assert_eq!(cell.call(0, "POST", LP, br#"{"n":0}"#).await.0, 200);
    cell.state.admission.set_read_memory_capacity(page);
    let sref = ProjectId::new(&project(0)).unwrap().stream_ref("lp");
    let desc = cell.state.registry.get(&sref).await.unwrap().unwrap();
    let seg = desc.resolve_segment("");
    let route = desc.segment_route_by_id(seg.seg_id).unwrap();
    let engine = cell.state.engine_for(&route).await.unwrap();
    let handle = engine.stream_handle(seg.identity).await.unwrap();
    let applied = || handle.state.lock().unwrap().applied.next;
    let guard = engine.test_hold_dispatch().await;
    let polled = async {
        until(|| applied() >= 2).await;
        let poll = "/v1/streams/lp/records:long-poll?cursor=now&deliver=applied&waitMs=1500";
        let answer = cell.call(0, "GET", poll, b"").await;
        drop(guard);
        answer
    };
    let woken = async {
        until(|| applied() >= 2 && cell.state.admission.parked() >= 1).await;
        let unread = never_read(&cell, 0, "GET", RECORDS, b"").await;
        let held = settle_at(&cell, 0, (page, page)).await;
        (
            unread,
            held,
            cell.call(0, "POST", LP, br#"{"n":2}"#).await.0,
        )
    };
    let r1 = cell.call(0, "POST", LP, br#"{"n":1}"#);
    let ((status, headers, body), r1, (unread, held, r2)) =
        futures_util::future::join3(polled, r1, woken).await;
    drop(unread);
    assert_eq!(settle_at(&cell, 0, (0, 0)).await, (0, 0));
    assert_eq!(
        (held, r1.0, r2, status, body.len()),
        ((page, page), 200, 200, 204, 0)
    );
    let durable = &headers["prisma-durable-cursor"];
    let from = format!("{LP}?cursor={durable}");
    let (status, _, read) = cell.call(0, "GET", &from, b"").await;
    assert_eq!(
        (status, String::from_utf8_lossy(&read).as_ref()),
        (200, r#"[{"n":1},{"n":2}]"#)
    );
    engine_shutdown(&cell.state).await;
}

/// A long-poll whose stream is sealed while it waits with no read memory
/// left answers the seal at once: a seal brings no records past its cursor, so
/// it takes no reservation again and never waits for room.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_woken_long_poll_sealed_while_it_waits_at_the_line_answers_the_seal_at_once() {
    let cell = open_cell(CellSpec::open(1)).await;
    let poll = "/v1/streams/lp/records:long-poll?cursor=now&waitMs=1500";
    let seal = ("POST", "/v1/streams/lp:seal", b"{}".as_slice());
    let (status, headers, _, waited, sealed) = woken_at_the_line(&cell, poll, seal).await;
    assert_eq!(
        (
            sealed,
            status,
            headers.get("prisma-sealed").map(String::as_str)
        ),
        (200, 204, Some("true")),
        "after {waited} ms"
    );
    assert!(waited < 1_000, "answered after {waited} ms");
    engine_shutdown(&cell.state).await;
}

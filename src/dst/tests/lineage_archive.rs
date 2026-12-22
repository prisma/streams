#![cfg(test)]
//! Lineage archive pages (`registry::lineage_archive`): a stream whose map
//! churns past the old 63-split budget keeps splitting, its map holds the
//! live width instead of its history, and every reader of that history
//! (keyed reads from the beginning and from a cursor inside an archived
//! segment, the collection scan, the tombstone walk and the closure-debt
//! settlement) still reaches every archived segment.

use super::fixture_auth::{auth_rig, mint_token, rig_append, rig_create};
use super::fixture_failpoints::gap_lock;
use super::fixture_http::{engine_shutdown, http_rig};
use super::fixture_requests::{PRISMA_KEY, create_json_stream, post_record, preq};
use super::fixture_storage::mem;
use std::sync::Arc;
use std::time::Duration;

type State = Arc<crate::http::AppState>;
type Addr = std::net::SocketAddr;

const MID: u64 = 0x8000_0000_0000_0000;

async fn stored(
    state: &State,
    sref: &crate::tenant::TenantStreamRef,
) -> crate::registry::StreamDesc {
    state.registry.invalidate(sref);
    state.registry.get(sref).await.unwrap().unwrap()
}

/// The one live segment of a stream between two rounds.
async fn live_segment(state: &State, sref: &crate::tenant::TenantStreamRef) -> u32 {
    let desc = stored(state, sref).await;
    let Some(map) = desc.segments.as_ref() else {
        return 0;
    };
    let live: Vec<u32> = map.live().map(|s| s.seg_id).collect();
    assert_eq!(live.len(), 1, "one live segment between rounds");
    live[0]
}

/// One round: split the live segment at the middle, let `between` append
/// to the children, and merge them back. Three segments seal, one is live.
async fn round<F: std::future::Future<Output = ()>>(
    state: &State,
    sref: &crate::tenant::TenantStreamRef,
    n: usize,
    between: impl FnOnce() -> F,
) {
    let parent = live_segment(state, sref).await;
    assert!(
        crate::scaler3::execute_split(state, sref, parent, MID).await,
        "split {n} was declined"
    );
    between().await;
    let desc = stored(state, sref).await;
    let map = desc.segments.as_ref().unwrap();
    let children: Vec<u32> = map.live().map(|s| s.seg_id).collect();
    assert_eq!(children.len(), 2);
    assert!(
        crate::scaler3::execute_merge(state, sref, children[0], children[1]).await,
        "merge {n} was declined"
    );
}

/// Every record of `key` from `cursor` on, paged, as its `n` values.
async fn keyed_ns(addr: Addr, name: &str, key: &str, mut cursor: String) -> Vec<i64> {
    let mut ns = Vec::new();
    for _ in 0..600 {
        let path = format!("/v1/streams/{name}/records?routingKey={key}&cursor={cursor}");
        let headers = [("prisma-encryption-key", PRISMA_KEY)];
        let (st, h, b) = preq(addr, "GET", &path, &headers, b"").await;
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
        let recs: Vec<serde_json::Value> = serde_json::from_slice(&b).unwrap();
        ns.extend(recs.iter().map(|r| r["n"].as_i64().unwrap()));
        cursor = h.get("prisma-next-cursor").unwrap().clone();
        if h.get("prisma-up-to-date").map(String::as_str) == Some("true") {
            return ns;
        }
    }
    panic!("the keyed read of {key} never caught up");
}

/// A keyed read's cursor after everything `key` holds now.
async fn caught_up_cursor(addr: Addr, name: &str, key: &str) -> String {
    let mut cursor = String::from("beginning");
    for _ in 0..600 {
        let path = format!("/v1/streams/{name}/records?routingKey={key}&cursor={cursor}");
        let headers = [("prisma-encryption-key", PRISMA_KEY)];
        let (st, h, b) = preq(addr, "GET", &path, &headers, b"").await;
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
        cursor = h.get("prisma-next-cursor").unwrap().clone();
        if h.get("prisma-up-to-date").map(String::as_str) == Some("true") {
            return cursor;
        }
    }
    panic!("the keyed read of {key} never caught up");
}

/// Every `(routingKey, n)` the collection scan returns.
async fn scanned(addr: Addr, name: &str) -> Vec<(String, i64)> {
    let mut seen = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..600 {
        let path = match &cursor {
            None => format!("/v1/streams/{name}:scan?maxBytes=4096"),
            Some(c) => format!("/v1/streams/{name}:scan?cursor={c}&maxBytes=4096"),
        };
        let headers = [("prisma-encryption-key", PRISMA_KEY)];
        let (st, h, b) = preq(addr, "GET", &path, &headers, b"").await;
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
        let items: Vec<serde_json::Value> = serde_json::from_slice(&b).unwrap();
        for item in &items {
            let key = item["routingKey"].as_str().unwrap().to_string();
            seen.push((key, item["value"]["n"].as_i64().unwrap()));
        }
        if h.get("prisma-scan-complete").map(String::as_str) == Some("true") {
            return seen;
        }
        cursor = Some(h.get("prisma-next-scan-cursor").unwrap().clone());
    }
    panic!("the scan never completed");
}

/// Record `n` of each of the two keys of stream `arc`.
async fn post_pair(addr: Addr, n: usize) {
    for key in ["ga", "gb"] {
        let body = format!("{{\"k\":\"{key}\",\"n\":{n}}}");
        post_record(addr, "arc", Some(key), body.as_bytes()).await;
    }
}

/// A stream that splits and merges 66 times: past the 63 splits an
/// incarnation's map used to have room for. Its sealed lineage leaves the
/// map in pages, so the map holds a handful of segments, and a keyed read
/// from the beginning, a keyed read resumed from a cursor into a segment
/// that was archived since, and the collection scan each return every
/// record exactly once, in each key's order.
///
/// Red before the archive: the map kept every segment, so the 64th split
/// was declined at its budget ("split 63 was declined").
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_stream_past_its_split_budget_archives_its_lineage_and_reads_whole() {
    const ROUNDS: usize = 66;
    let _l = gap_lock().lock().await;
    let (state, addr) = http_rig(mem()).await;
    create_json_stream(addr, "arc").await;
    let sref = state.deployment.raw_adapter_sref("arc");
    let mut early_cursor = None;
    for n in 0..ROUNDS {
        post_pair(addr, 2 * n).await;
        round(&state, &sref, n, || post_pair(addr, 2 * n + 1)).await;
        if n == 9 {
            // A cursor into round 9's merge child, which is archived later.
            early_cursor = Some(caught_up_cursor(addr, "arc", "ga").await);
        }
    }
    let desc = stored(&state, &sref).await;
    let map = desc.segments.as_ref().unwrap();
    assert_eq!(map.next_seg_id, 1 + 3 * 66, "every transition published");
    let pages = desc.archive_pages();
    let archived: u32 = pages.iter().map(|page| page.record_count).sum();
    assert_eq!(pages.len(), 3, "three batches left the map: {pages:?}");
    assert!(
        pages.iter().all(|page| page.record_count >= 64),
        "{pages:?}"
    );
    assert_eq!(
        u32::try_from(map.segments.len()).unwrap() + archived,
        map.next_seg_id
    );
    assert!(
        map.segments.len() < 16,
        "the map holds the live width, not its history: {} segments",
        map.segments.len()
    );
    let early_segment = 3 * 10;
    assert!(
        map.get(early_segment).is_none(),
        "the cursor's segment is archived"
    );

    let all: Vec<i64> = (0..2 * 66).collect();
    for key in ["ga", "gb"] {
        let whole = keyed_ns(addr, "arc", key, "beginning".into()).await;
        assert_eq!(whole, all, "{key} from the beginning, across three pages");
    }
    let resumed = keyed_ns(addr, "arc", "ga", early_cursor.unwrap()).await;
    assert_eq!(resumed, all[20..], "resumed inside an archived segment");

    let mut seen = scanned(addr, "arc").await;
    assert_eq!(seen.len(), 4 * 66, "every record exactly once");
    for key in ["ga", "gb"] {
        let of_key = seen.iter().filter(|(k, _)| k == key).map(|(_, n)| *n);
        assert_eq!(
            of_key.collect::<Vec<_>>(),
            all,
            "{key} in order in the scan"
        );
    }
    seen.sort();
    seen.dedup();
    assert_eq!(seen.len(), 4 * 66);
    engine_shutdown(&state).await;
}

/// A deleted incarnation's archived segments are closed by the tombstone
/// walk like the ones its map still holds, and once the name is recreated
/// and the replaced incarnation's closure debt settles, its archive pages
/// are deleted with the debt.
///
/// Red before the walk read the archive: the gauges of the archived
/// segments stayed open ("an archived segment kept its storage gauge").
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_deleted_streams_archived_segments_are_closed_and_its_pages_removed() {
    let _l = gap_lock().lock().await;
    let _clock = crate::billing::billing_clock_lock().read().await;
    let (_svc, state, addr) = auth_rig("proj-arc", &["c_arc"], None).await;
    let bearer = mint_token("c_arc", "proj-arc", 1, 1, "arc-1", 600);
    let project = crate::tenant::ProjectId::new("proj-arc").unwrap();
    let sref = project.stream_ref("gone");
    rig_create(addr, "gone", &bearer).await;
    let append = |n: usize| {
        let bearer = bearer.clone();
        async move {
            let body = format!("{{\"n\":{n}}}");
            assert_eq!(rig_append(addr, "gone", &bearer, &body).await, 200);
        }
    };
    for n in 0..22 {
        append(2 * n).await;
        round(&state, &sref, n, || append(2 * n + 1)).await;
    }
    let dead = stored(&state, &sref).await;
    assert_eq!(dead.archive_pages().len(), 1, "one page of 64 segments");
    let whole = {
        let scope = crate::registry::replaced::lineage_archive::LineageScope::ALL;
        state
            .registry
            .lineage_view(dead.clone(), scope)
            .await
            .unwrap()
    };
    let archived: Vec<u32> = whole
        .segment_ids()
        .into_iter()
        .filter(|id| dead.segments.as_ref().unwrap().get(*id).is_none())
        .collect();
    assert_eq!(archived.len(), 64);
    let engine_of = |seg_id: u32| {
        let route = whole.segment_route_by_id(seg_id).unwrap();
        let opened = state.shards.open(&state.shards.prefix_for(&route));
        opened.expect("the rig owns every shard")
    };
    let open_bytes = || async {
        let mut open = 0u64;
        for seg_id in &archived {
            let identity = whole.dynamic_segment_identity(*seg_id);
            let meta = engine_of(*seg_id).billing_meta(identity).await;
            open += meta.map_or(0, |m| m.owned_frame_bytes_current);
        }
        open
    };
    assert!(open_bytes().await > 0, "no archived gauge to leak");

    // Terminal without a close, as a crash between the tombstone and its
    // closes leaves it: the walk is the only closer.
    let closed_at = crate::billing::billing_now_ms();
    let tombstoned = state.registry.cas_update(&sref, |d| {
        d.deleted = true;
        d.logical_close_ms = Some(closed_at);
        true
    });
    assert!(tombstoned.await.unwrap());
    let mut open = u64::MAX;
    for _ in 0..100 {
        crate::billing::tombstone_walk(&state).await;
        open = open_bytes().await;
        if open == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(open, 0, "an archived segment kept its storage gauge");

    // Recreated: the debt names the dead incarnation and its archive; the
    // settlement closes what is left and removes the pages with the debt.
    state.registry.invalidate(&sref);
    rig_create(addr, "gone", &bearer).await;
    let page = dead.archive_pages()[0].clone();
    assert!(state.registry.lineage_page(&dead, &page).await.is_ok());
    let mut debts = usize::MAX;
    for _ in 0..200 {
        crate::billing::replaced::settle_replaced(&state).await;
        debts = state.registry.replaced_page(None, 64).await.unwrap().len();
        if debts == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(debts, 0, "the replaced incarnation's debt settles");
    let gone = state.registry.lineage_page(&dead, &page).await;
    let gone = gone.unwrap_err().to_string();
    assert!(
        gone.contains("is missing"),
        "the archive page outlived its debt: {gone}"
    );
    engine_shutdown(&state).await;
}

/// One page of segment `target` of stream `peer`, as a peer asks the owner
/// for it on `route` (`segment-scan` or `segment-read`).
async fn peer_page(addr: Addr, route: &str, target: &[(&'static str, String)]) -> (u16, String) {
    let mut request = crate::peer::client()
        .get(format!("http://{addr}/v1/internal/{route}/peer"))
        .bearer_auth("dst-internal-token")
        .header("streams-internal-from", "0")
        .header("streams-internal-max-bytes", "65536")
        .header("streams-internal-read-page", "1")
        .header("stream-encryption-key", PRISMA_KEY);
    for (name, value) in target {
        request = request.header(*name, value);
    }
    let response = request.send().await.unwrap();
    let status = response.status().as_u16();
    (status, response.text().await.unwrap())
}

/// An archived segment is a peer target like a resident one: the owner
/// binds it to the incarnation's own archive and serves its page. A
/// segment of neither the map nor the archive is refused `stale_target`,
/// and so is an archived segment under an identity the archive does not
/// derive: the archive never widens what a peer can name.
///
/// Red before the receivers read the archive: 400 `unknown_segment` for
/// the archived segment.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_archived_segment_is_a_peer_target_bound_to_its_incarnations_archive() {
    let _l = gap_lock().lock().await;
    let (state, addr) = http_rig(mem()).await;
    create_json_stream(addr, "peer").await;
    let sref = state.deployment.raw_adapter_sref("peer");
    let post = |n: usize| async move {
        let body = format!("{{\"n\":{n}}}");
        post_record(addr, "peer", Some("k"), body.as_bytes()).await;
    };
    for n in 0..22 {
        post(2 * n).await;
        round(&state, &sref, n, || post(2 * n + 1)).await;
    }
    let desc = stored(&state, &sref).await;
    assert_eq!(desc.archive_pages().len(), 1);
    let scope = crate::registry::replaced::lineage_archive::LineageScope::ALL;
    let whole = state.registry.lineage_view(desc.clone(), scope).await;
    let whole = whole.unwrap();
    // The root holds record 0 and is archived.
    assert!(desc.segments.as_ref().unwrap().get(0).is_none());
    use crate::application::read_remote::InternalTarget;
    assert!(InternalTarget::of(&desc, 0).is_none(), "not in the map");
    let target = InternalTarget::of(&whole, 0).unwrap().headers();
    for route in ["segment-scan", "segment-read"] {
        let (status, body) = peer_page(addr, route, &target).await;
        assert_eq!(status, 200, "{route}: {body}");
        let page: serde_json::Value = serde_json::from_str(&body).unwrap();
        let records = page.get("items").or_else(|| page.get("records"));
        let records = records.and_then(|records| records.as_array());
        assert_eq!(records.map(Vec::len), Some(1), "{route}: {body}");
    }
    let mut forged = target.clone();
    forged[3].1 = crate::crypto::hex(&[7u8; 16]);
    let mut unknown = target.clone();
    unknown[2].1 = "900".into();
    for (what, named) in [
        ("a forged identity", &forged),
        ("an unknown segment", &unknown),
    ] {
        for route in ["segment-scan", "segment-read"] {
            let (status, body) = peer_page(addr, route, named).await;
            assert_eq!(status, 409, "{what} on {route}: {body}");
            assert!(body.contains("stale_target"), "{what} on {route}: {body}");
        }
    }
    engine_shutdown(&state).await;
}

/// Drain `key` through `POST /v1/containers/{project}/live:wait` from `cursor`
/// until `upToDate`, returning each record's `n`.
async fn live_wait_tail_ns(
    addr: Addr,
    project: &str,
    name: &str,
    key: &str,
    mut cursor: String,
) -> Vec<i64> {
    let mut got = Vec::new();
    for _ in 0..200 {
        let body = format!(
            r#"{{"waitMs":500,"subs":[{{"id":"t","kind":"tail","stream":"{name}","key":"{PRISMA_KEY}","routingKey":"{key}","cursor":"{cursor}"}}]}}"#
        );
        let (st, _, raw) = preq(
            addr,
            "POST",
            &format!("/v1/containers/{project}/live:wait"),
            &[],
            body.as_bytes(),
        )
        .await;
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&raw));
        let ans: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        let entry = &ans["results"][0];
        assert_eq!(entry["id"], "t", "expected tail result: {ans}");
        assert!(entry["error"].is_null(), "{ans}");
        got.extend(
            entry["records"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r["n"].as_i64().unwrap()),
        );
        cursor = entry["cursor"].as_str().unwrap().to_string();
        if entry["upToDate"] == serde_json::Value::Bool(true) {
            return got;
        }
    }
    panic!("live:wait tail of {name}/{key} never caught up");
}

/// A `live:wait` tail on a stream with archived lineage reads through
/// `ReadService::read`: starting from `"beginning"` returns every archived
/// record instead of silently skipping archived pages, and resuming from a
/// cursor inside an archived segment drains from that exact point forward.
///
/// Red before `Tail::read` switched from `execute_read` to `read`:
/// starting from `"beginning"` skipped all 64 archived segments and returned
/// only the resident tail `[43, 44]` instead of `0..=44`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_live_wait_tail_reads_archived_lineage_from_beginning_and_from_archived_cursor() {
    let _l = gap_lock().lock().await;
    let (state, addr) = http_rig(mem()).await;
    create_json_stream(addr, "tail-arc").await;
    let sref = state.deployment.raw_adapter_sref("tail-arc");
    let post = |n: usize| async move {
        let body = format!("{{\"n\":{n}}}");
        post_record(addr, "tail-arc", Some("ka"), body.as_bytes()).await;
    };
    let mut early_cursor = None;
    for n in 0..22 {
        post(2 * n).await;
        round(&state, &sref, n, || post(2 * n + 1)).await;
        if n == 5 {
            early_cursor = Some(caught_up_cursor(addr, "tail-arc", "ka").await);
        }
    }
    post(44).await;
    let desc = stored(&state, &sref).await;
    assert_eq!(desc.archive_pages().len(), 1);
    assert!(
        desc.segments.as_ref().unwrap().get(3 * 6).is_none(),
        "round 5's merge child is archived"
    );
    let project = state.deployment.deployment_tenant().as_str().to_string();
    let from_beginning =
        live_wait_tail_ns(addr, &project, "tail-arc", "ka", "beginning".into()).await;
    assert_eq!(from_beginning, (0..=44).collect::<Vec<i64>>());
    let from_archived =
        live_wait_tail_ns(addr, &project, "tail-arc", "ka", early_cursor.unwrap()).await;
    assert_eq!(from_archived, (12..=44).collect::<Vec<i64>>());
    engine_shutdown(&state).await;
}

/// Recovery after an archive-store outage (Astra #9): when unarchived sealed
/// lineage fills the resident map to `SEGMENT_BUDGET`, `execute_split_fenced`
/// must drain due archive batches (across multiple passes) before checking the
/// budget so the stream is not permanently wedged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_split_drains_due_archive_batches_when_resident_map_is_at_budget() {
    use crate::segmap::{KEYSPACE_END, SegmentDesc, SegmentMap};

    let _l = gap_lock().lock().await;
    let (state, addr) = http_rig(mem()).await;
    create_json_stream(addr, "full-arc").await;
    let sref = state.deployment.raw_adapter_sref("full-arc");
    let base = stored(&state, &sref).await;
    let route = base.resolve_segment("").shard_route;

    // 65 split+merge rounds + 1 final live root = 196 segments (> SEGMENT_BUDGET),
    // leaving 193 archivable segments (two full batches: 128 + 65).
    let mut segs = Vec::with_capacity(196);
    let mut id = 0u32;
    let mk = |seg_id, lo, hi, predecessors, successors, sealed: Option<u64>| SegmentDesc {
        seg_id,
        lo,
        hi,
        shard_prefix: String::new(),
        route_hash: route,
        created_ms: 1,
        predecessors,
        successors,
        sealed_ms: sealed.map(|_| 2),
        sealed_next_offset: sealed,
    };
    for r in 0..65u32 {
        let root = id;
        let (lo_c, hi_c, merged) = (root + 1, root + 2, root + 3);
        let root_parents = if r == 0 {
            vec![]
        } else {
            vec![root - 2, root - 1]
        };
        segs.push(mk(
            root,
            0,
            KEYSPACE_END,
            root_parents,
            vec![lo_c, hi_c],
            Some(0),
        ));
        segs.push(mk(lo_c, 0, MID, vec![root], vec![merged], Some(0)));
        segs.push(mk(
            hi_c,
            MID,
            KEYSPACE_END,
            vec![root],
            vec![merged],
            Some(0),
        ));
        id = merged;
    }
    segs.push(mk(id, 0, KEYSPACE_END, vec![id - 2, id - 1], vec![], None));
    assert_eq!(segs.len(), 196);
    let full = SegmentMap {
        version: 127,
        next_seg_id: id + 1,
        segments: segs,
        pending: None,
        archive_pages: Vec::new(),
    };
    assert!(full.archive_batch().is_some());

    let wrote = state
        .registry
        .mutate_incarnation(&sref, &base.stream_epoch, |current| {
            let mut d = current.to_persisted();
            d.segments = Some(full.clone());
            crate::registry::Mutation::Write(d, ())
        })
        .await
        .unwrap();
    assert!(matches!(
        wrote,
        crate::registry::MutationResult::Applied(())
    ));
    state.registry.invalidate(&sref);

    assert!(
        crate::scaler3::execute_split(&state, &sref, id, MID).await,
        "split must drain due archive batches before enforcing SEGMENT_BUDGET"
    );
    let after = stored(&state, &sref).await;
    assert!(
        after.archive_pages().len() >= 2,
        "expected multi-pass archive drain, got {} pages",
        after.archive_pages().len()
    );
    assert!(after.segments.as_ref().unwrap().segments.len() < 64);
    engine_shutdown(&state).await;
}

/// Resident-segment internal calls and consumer settles (Carbon R1 3(b-i) /
/// Astra #14–#15): when an incarnation has archived lineage pages, resident
/// `segment-ready`, `segment-lanes`, and `:settle` calls must load zero
/// archive pages instead of hydrating the whole archive on every request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn resident_settle_and_internal_routes_load_zero_archive_pages() {
    use super::fixture_http::http_rig_at;
    use super::fixture_requests::{create_consumer, hreq};
    use super::fixture_runtime::RigRuntime;
    use crate::application::consumer_remote::ReadyRequest;
    use crate::application::read_remote::InternalTarget;

    let _l = gap_lock().lock().await;
    let store = mem();
    let (a, addr_a) = http_rig(store.clone()).await;
    create_json_stream(addr_a, "zero-arc").await;
    create_consumer(addr_a, "zero-arc", "w", b"{}").await;
    let sref = a.deployment.raw_adapter_sref("zero-arc");
    for n in 0..22 {
        round(&a, &sref, n, || async {}).await;
    }
    let desc = stored(&a, &sref).await;
    assert_eq!(desc.archive_pages().len(), 1);
    let live_id = live_segment(&a, &sref).await;
    let sealed_resident = desc
        .segments
        .as_ref()
        .unwrap()
        .segments
        .iter()
        .find(|s| !s.is_live())
        .unwrap()
        .seg_id;

    // Append to the resident live segment and pull its lease token on `a`.
    post_record(addr_a, "zero-arc", Some("ka"), br#"{"n":1}"#).await;
    let (st, _, raw) = preq(
        addr_a,
        "POST",
        "/v1/streams/zero-arc/consumers/w:pull",
        &[("prisma-encryption-key", PRISMA_KEY)],
        br#"{"max":1}"#,
    )
    .await;
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&raw));
    let pull_json: serde_json::Value = serde_json::from_slice(&raw).unwrap();
    let tok = pull_json["messages"][0]["leaseToken"]
        .as_str()
        .unwrap()
        .to_string();

    // Shut down `a` and open `b` on the same store with a cold lineage cache.
    engine_shutdown(&a).await;
    let (b, addr_b) = http_rig_at(store, RigRuntime::incarnation(1)).await;
    assert_eq!(b.registry.lineage_pages_held().0, 0);

    // 1. Resident `segment-ready` loads 0 archive pages.
    let owned_live = InternalTarget::of(&desc, live_id).unwrap().headers();
    let mut hdrs_live: Vec<(&str, &str)> =
        owned_live.iter().map(|(k, v)| (*k, v.as_str())).collect();
    hdrs_live.extend([
        ("authorization", "Bearer dst-internal-token"),
        ("content-type", "application/json"),
    ]);
    let ready_body = serde_json::to_vec(&ReadyRequest {
        consumer: "w".into(),
        generation: 1,
        wait_ms: 0,
        seen: None,
    })
    .unwrap();
    let (st, _, raw) = hreq(
        addr_b,
        "POST",
        "/v1/internal/segment-ready/zero-arc",
        &hdrs_live,
        &ready_body,
    )
    .await;
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&raw));
    assert_eq!(b.registry.lineage_pages_held().0, 0);

    // 2. Resident sealed `segment-lanes` loads 0 archive pages.
    let owned_sealed = InternalTarget::of(&desc, sealed_resident)
        .unwrap()
        .headers();
    let mut hdrs_sealed: Vec<(&str, &str)> =
        owned_sealed.iter().map(|(k, v)| (*k, v.as_str())).collect();
    hdrs_sealed.push(("authorization", "Bearer dst-internal-token"));
    let kh = "00".repeat(16);
    let lanes_path = format!("/v1/internal/segment-lanes/zero-arc?key={kh}&seq=1");
    let (st, _, raw) = hreq(addr_b, "GET", &lanes_path, &hdrs_sealed, b"").await;
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&raw));
    assert_eq!(b.registry.lineage_pages_held().0, 0);

    // 3. Consumer `:settle` for a resident lease token loads 0 archive pages.
    let settle_body = format!(r#"{{"acks":[{{"leaseToken":"{tok}"}}]}}"#);
    let (st, _, raw) = preq(
        addr_b,
        "POST",
        "/v1/streams/zero-arc/consumers/w:settle",
        &[("prisma-encryption-key", PRISMA_KEY)],
        settle_body.as_bytes(),
    )
    .await;
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&raw));
    assert_eq!(b.registry.lineage_pages_held().0, 0);
    engine_shutdown(&b).await;
}

/// Merge–resplit diamond (Astra #2): while segment A (low half) holds an
/// active lease blocking M (merged A+B), M's full range must propagate into
/// the consumer frontier so re-split high child H cannot deliver `kh=20`
/// before M delivers `kh=10`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_blocked_merged_segment_holds_back_its_re_split_high_child_until_drained() {
    use super::fixture_requests::create_consumer;
    use crate::registry::StreamDesc;
    use serde_json::Value;

    let (state, addr) = http_rig(mem()).await;
    let name = "diamond";
    let key_hdr = [("prisma-encryption-key", PRISMA_KEY)];
    create_json_stream(addr, name).await;
    create_consumer(addr, name, "w", br#"{"maxBatchRecords":2}"#).await;
    let at = StreamDesc::key_point("kh");
    let low = (0u32..)
        .map(|n| format!("l{n}"))
        .find(|k| StreamDesc::key_point(k) < at)
        .unwrap();
    let sref = state.deployment.raw_adapter_sref(name);
    let post = |k: String, n: i64| async move {
        let body = format!(r#"{{"k":"{k}","n":{n}}}"#);
        post_record(addr, name, Some(&k), body.as_bytes()).await;
    };
    let pull_w = |max: usize| async move {
        let body = format!(r#"{{"max":{max}}}"#);
        let (st, _, raw) = preq(
            addr,
            "POST",
            "/v1/streams/diamond/consumers/w:pull",
            &key_hdr,
            body.as_bytes(),
        )
        .await;
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&raw));
        let v: Value = serde_json::from_slice(&raw).unwrap();
        let msgs = v["messages"].as_array().cloned().unwrap_or_default();
        let recs: Vec<(String, i64)> = msgs
            .iter()
            .map(|m| {
                (
                    m["routingKey"].as_str().unwrap().into(),
                    m["value"]["n"].as_i64().unwrap(),
                )
            })
            .collect();
        let toks: Vec<String> = msgs
            .iter()
            .map(|m| m["leaseToken"].as_str().unwrap().into())
            .collect();
        (recs, toks)
    };
    let ack_w = |toks: Vec<String>| async move {
        let items: Vec<String> = toks
            .iter()
            .map(|t| format!(r#"{{"leaseToken":"{t}"}}"#))
            .collect();
        let body = format!(r#"{{"acks":[{}]}}"#, items.join(","));
        let (st, _, _) = preq(
            addr,
            "POST",
            "/v1/streams/diamond/consumers/w:settle",
            &key_hdr,
            body.as_bytes(),
        )
        .await;
        assert_eq!(st, 200);
    };

    assert!(crate::scaler3::execute_split(&state, &sref, 0, at).await);
    post(low.clone(), 1).await;
    let (recs, tokens_a) = pull_w(1).await;
    assert_eq!(recs, vec![(low, 1)]);
    assert!(crate::scaler3::execute_merge(&state, &sref, 1, 2).await);
    post("kh".into(), 10).await;
    assert!(crate::scaler3::execute_split(&state, &sref, 3, at).await);
    post("kh".into(), 20).await;

    let (early, _) = pull_w(2).await;
    assert!(
        early.is_empty(),
        "H must not deliver kh=20 while M is blocked: {early:?}"
    );

    ack_w(tokens_a).await;
    let mut rest = Vec::new();
    for _ in 0..8 {
        let (recs, toks) = pull_w(2).await;
        if recs.is_empty() {
            break;
        }
        ack_w(toks).await;
        rest.extend(recs);
    }
    assert_eq!(rest, vec![("kh".to_string(), 10), ("kh".to_string(), 20)]);
    engine_shutdown(&state).await;
}

async fn run_skewed_high_churn(state: &State, sref: &crate::tenant::TenantStreamRef, mid: u64) {
    let hi_mid = mid + (mid / 2);
    for _ in 0..22 {
        let desc = stored(state, sref).await;
        let hi_live = desc
            .segments
            .as_ref()
            .unwrap()
            .live()
            .find(|s| s.lo >= mid)
            .unwrap()
            .seg_id;
        assert!(crate::scaler3::execute_split(state, sref, hi_live, hi_mid).await);
        let desc = stored(state, sref).await;
        let kids: Vec<u32> = desc
            .segments
            .as_ref()
            .unwrap()
            .live()
            .filter(|s| s.lo >= mid)
            .map(|s| s.seg_id)
            .collect();
        assert_eq!(kids.len(), 2);
        assert!(crate::scaler3::execute_merge(state, sref, kids[0], kids[1]).await);
    }
}

/// Option 8A + consumer deletion sweep: skewed split/merge churn under a
/// long-lived sibling archives root + churning history, and deleting a
/// consumer sweeps its rows on archived segments too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn skewed_split_merge_archives_and_consumer_deletion_sweeps_archived_segments() {
    use super::fixture_requests::hreq;
    use crate::registry::StreamDesc;
    use serde_json::Value;

    let (state, addr) = http_rig(mem()).await;
    let name = "skew-arc";
    let key_hdr = [("prisma-encryption-key", PRISMA_KEY)];
    create_json_stream(addr, name).await;
    let (st, ch, _) = preq(
        addr,
        "PUT",
        "/v1/streams/skew-arc/consumers/w",
        &key_hdr,
        b"{}",
    )
    .await;
    assert_eq!(st, 201);
    let cver = ch["prisma-consumer-version"].clone();
    let mid = 0x8000_0000_0000_0000u64;
    let high_key = (0u32..)
        .map(|n| format!("hi{n}"))
        .find(|k| StreamDesc::key_point(k) >= mid)
        .unwrap();
    post_record(addr, name, Some(&high_key), br#"{"n":0}"#).await;
    let (st, _, raw) = preq(
        addr,
        "POST",
        "/v1/streams/skew-arc/consumers/w:pull",
        &key_hdr,
        br#"{"max":1}"#,
    )
    .await;
    assert_eq!(st, 200);
    let v: Value = serde_json::from_slice(&raw).unwrap();
    let tok = v["messages"][0]["leaseToken"].as_str().unwrap();
    let settle = format!(r#"{{"acks":[{{"leaseToken":"{tok}"}}]}}"#);
    let (st, _, _) = preq(
        addr,
        "POST",
        "/v1/streams/skew-arc/consumers/w:settle",
        &key_hdr,
        settle.as_bytes(),
    )
    .await;
    assert_eq!(st, 200);

    let sref = state.deployment.raw_adapter_sref(name);
    assert!(crate::scaler3::execute_split(&state, &sref, 0, mid).await);
    run_skewed_high_churn(&state, &sref, mid).await;
    let desc = stored(&state, &sref).await;
    assert!(!desc.archive_pages().is_empty());
    assert!(desc.segments.as_ref().unwrap().get(0).is_none());

    let del_hdr = [key_hdr[0], ("prisma-consumer-version", cver.as_str())];
    let (st, _, body) = preq(
        addr,
        "DELETE",
        "/v1/streams/skew-arc/consumers/w",
        &del_hdr,
        b"",
    )
    .await;
    assert_eq!(st, 204, "{}", String::from_utf8_lossy(&body));
    let full = state.registry.get_whole(&sref).await.unwrap().unwrap();
    let target0 = crate::application::read_remote::InternalTarget::of(&full, 0)
        .unwrap()
        .headers();
    let mut hdrs: Vec<(&str, &str)> = target0.iter().map(|(k, v)| (*k, v.as_str())).collect();
    hdrs.push(("authorization", "Bearer dst-internal-token"));
    hdrs.push(("streams-internal-consumer", "w"));
    hdrs.push(("streams-internal-gen", "1"));
    let (st, _, raw_cur) = hreq(
        addr,
        "GET",
        "/v1/internal/queue-cursor/skew-arc",
        &hdrs,
        b"",
    )
    .await;
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&raw_cur));
    let cur: Value = serde_json::from_slice(&raw_cur).unwrap();
    assert_eq!(
        cur["cursor"].as_u64(),
        Some(0),
        "deleting consumer must sweep archived segment 0's cursor back to 0: {cur}"
    );
    engine_shutdown(&state).await;
}

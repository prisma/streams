#![cfg(test)]
//! Native queues on segments through the real HTTP router (S3b-DESIGN §4.4,
//! §12; part 2 step 6): a queue's messages are pages of its stream, sealed
//! into segment objects, leased from pages read outside the committer, and
//! given back by the trim. Every assertion reads the wire answers and the
//! shard's stored state: the gauges, the refcounts, the objects.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};

use super::fixture_http::{engine_shutdown, http_rig};
use super::fixture_requests::{PRISMA_KEY, preq};
use super::fixture_storage::mem;

type State = Arc<crate::http::AppState>;
type Addr = std::net::SocketAddr;
type Engine = Arc<crate::shard::ShardEngine>;

async fn q(addr: Addr, method: &str, path: &str, body: Value) -> (u16, Value) {
    let raw = if body.is_null() {
        Vec::new()
    } else {
        body.to_string().into_bytes()
    };
    let key = [("streams-encryption-key", PRISMA_KEY)];
    let (st, _, b) = preq(addr, method, path, &key, &raw).await;
    (st, serde_json::from_slice(&b).unwrap_or(Value::Null))
}

/// The queue's engine and hash, with its collector driven by the test (no
/// grace, no loop of its own).
async fn queue_engine(state: &State, name: &str) -> (Engine, [u8; 16]) {
    let sref = crate::tenant::ProjectId::new("proj-test")
        .unwrap()
        .stream_ref(name);
    let desc = state.registry.get(&sref).await.unwrap().unwrap();
    let seg = desc.resolve_segment("");
    let engine = state
        .shards
        .resolve(&seg.shard_route, crate::shard_directory::Adoption::Internal)
        .await
        .unwrap();
    engine.gc_state().configure(|s| {
        s.auto = false;
        s.grace = Duration::ZERO;
    });
    (engine, seg.identity)
}

/// A test cleaner rule: anything less than half live, at any saving.
fn half_dead(object_len: u64, live_bytes: u64, live_chunks: u64, _saving_ms: u64) -> bool {
    live_chunks > 0 && 2 * live_bytes < object_len
}

/// The end of every DST here (the cleaner ruling of 2026-11-16): a cleaner
/// pass runs, then every stored `'R'` row equals its object's chunks of the
/// queue the index still counts (its live entries less what its `'H'` row and
/// released intervals give back, the split's recount), and no decrement was
/// refused as inexact.
async fn cleaned_and_exact(engine: &Engine, hash: [u8; 16]) {
    engine.gc_state().configure(|s| {
        s.purge_delay = Duration::ZERO;
        s.clean_pays = half_dead;
    });
    engine.clean_pass().await.expect("a cleaner pass");
    let reclaimed = engine
        .head_row(&hash)
        .await
        .unwrap()
        .map_or(0, |h| h.reclaimed);
    let trimmed = engine.intervals(&hash).await.unwrap();
    let released = crate::native_queue::intervals::Released::new(reclaimed, &trimmed);
    let mut expected = std::collections::BTreeMap::new();
    for c in engine.live_chunks(hash).await.unwrap() {
        if !released.holds(c.first, c.last) {
            *expected.entry(c.object).or_insert(0u64) += 1;
        }
    }
    let stored: std::collections::BTreeMap<_, _> = engine
        .refcount_rows()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(id, r)| Some((id, r?.live_chunks)).filter(|(_, n)| *n > 0))
        .collect();
    assert_eq!(stored, expected, "every 'R' row as the index counts it");
    assert_eq!(engine.gc_inexact(), 0);
}

/// Create `name` and send `n` messages `{"n": i}` of `pad` bytes each, in
/// batches of 100.
async fn filled(addr: Addr, name: &str, n: u32, pad: usize) {
    assert_eq!(
        q(addr, "PUT", &format!("/v1/queues/{name}"), Value::Null)
            .await
            .0,
        201
    );
    for start in (0..n).step_by(100) {
        let messages: Vec<Value> = (start..(start + 100).min(n))
            .map(|i| json!({ "body": { "n": i, "pad": "x".repeat(pad) } }))
            .collect();
        let path = format!("/v1/queues/{name}/messages:batch");
        let (st, v) = q(addr, "POST", &path, json!({ "messages": messages })).await;
        assert_eq!(st, 201, "{v}");
    }
}

/// One claim of up to `max`: each message's `n` and token.
async fn claim(addr: Addr, name: &str, max: u32) -> Vec<(u64, Value)> {
    let body = json!({ "max": max, "maxBytes": 8 << 20, "leaseMs": 60_000 });
    let path = format!("/v1/queues/{name}/groups/default:claim");
    let (st, v) = q(addr, "POST", &path, body).await;
    assert_eq!(st, 200, "{v}");
    v["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| {
            (
                m["body"]["n"].as_u64().unwrap_or(u64::MAX),
                m["token"].clone(),
            )
        })
        .collect()
}

async fn settle(addr: Addr, name: &str, op: &str, tokens: &[Value]) {
    let ops: Vec<Value> = tokens
        .iter()
        .map(|t| json!({ "token": t, "op": op }))
        .collect();
    let path = format!("/v1/queues/{name}/groups/default:settle");
    let (st, v) = q(addr, "POST", &path, json!({ "ops": ops })).await;
    assert_eq!(st, 200, "{v}");
}

/// The queue's (queuedMessages, queuedBytes).
async fn gauges(addr: Addr, name: &str) -> (u64, u64) {
    let (_, v) = q(addr, "GET", &format!("/v1/queues/{name}"), Value::Null).await;
    let s = &v["stats"];
    (
        s["queuedMessages"].as_u64().unwrap(),
        s["queuedBytes"].as_u64().unwrap(),
    )
}

/// **DST 1: a large backlog acked** (§4.4). 1,000 messages sealed into
/// segments are claimed and acked in ten rounds: each round's ack takes
/// exactly its messages out of the gauge (bytes falling with them), and once
/// the backlog is gone the trim gives back every chunk, every object's count
/// reaches zero and the collector deletes exactly those objects, leaving no
/// `'R'` row behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_large_acked_backlog_is_given_back_to_its_last_object() {
    let (state, addr) = http_rig(mem()).await;
    filled(addr, "big", 1_000, 200).await;
    let (engine, hash) = queue_engine(&state, "big").await;
    engine.seal_requested().await.expect("seal");
    let chunks = engine.live_chunks(hash).await.unwrap();
    let objects: std::collections::BTreeSet<_> = chunks.iter().map(|c| c.object).collect();
    assert!(!chunks.is_empty() && engine.unsealed_page_for_tests(&hash, 0).is_none());
    let (mut left, mut bytes) = gauges(addr, "big").await;
    assert_eq!(left, 1_000);
    for round in 0..10 {
        let leased = claim(addr, "big", 100).await;
        let want: Vec<u64> = (round * 100..(round + 1) * 100).collect();
        assert_eq!(leased.iter().map(|l| l.0).collect::<Vec<_>>(), want);
        let tokens: Vec<Value> = leased.into_iter().map(|l| l.1).collect();
        settle(addr, "big", "ack", &tokens).await;
        let (now, now_bytes) = gauges(addr, "big").await;
        assert_eq!(
            now,
            left - 100,
            "round {round}: its hundred out of the gauge"
        );
        assert!(now_bytes < bytes, "round {round}: bytes fall with them");
        (left, bytes) = (now, now_bytes);
    }
    assert_eq!((left, bytes), (0, 0));
    let report = engine.trim_pass().await.unwrap();
    assert_eq!(report.released, chunks.len() as u64);
    let counted = engine.refcount_rows().await.unwrap();
    assert!(
        counted.iter().all(|(id, _)| !objects.contains(id)),
        "no 'R' row of the queue's objects: {counted:?}"
    );
    assert_eq!(
        engine.collect().await.unwrap(),
        objects.len() as u64,
        "exactly its objects deleted"
    );
    cleaned_and_exact(&engine, hash).await;
    engine_shutdown(&state).await;
}

/// **DST 2: the first message failed, the rest acked** (§4.4): exactly one
/// chunk stays pinned, the failed message's, and every other is given back.
/// The cleaner then copies nothing: the failed chunk is alone in its object.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_failed_first_message_pins_exactly_its_own_chunk() {
    let (state, addr) = http_rig(mem()).await;
    assert_eq!(q(addr, "PUT", "/v1/queues/pin", Value::Null).await.0, 201);
    let (engine, hash) = queue_engine(&state, "pin").await;
    for n in 0..4 {
        let path = "/v1/queues/pin/messages";
        assert_eq!(
            q(addr, "POST", path, json!({ "body": { "n": n } })).await.0,
            201
        );
        engine.seal_requested().await.expect("seal");
    }
    let chunks = engine.live_chunks(hash).await.unwrap();
    assert_eq!(chunks.len(), 4, "one chunk each");
    let leased = claim(addr, "pin", 4).await;
    settle(addr, "pin", "fail", &[leased[0].1.clone()]).await;
    let rest: Vec<Value> = leased[1..].iter().map(|l| l.1.clone()).collect();
    settle(addr, "pin", "ack", &rest).await;
    assert_eq!(engine.trim_pass().await.unwrap().released, 3);
    let head = engine
        .head_row(&hash)
        .await
        .unwrap()
        .expect("a Trimming row");
    let iv = crate::native_queue::intervals::Interval { first: 1, last: 3 };
    assert_eq!(
        (head.reclaimed, engine.intervals(&hash).await.unwrap()),
        (0, vec![iv]),
        "the failed message's chunk holds the prefix; the rest are released"
    );
    let counted: std::collections::BTreeMap<_, _> = engine
        .refcount_rows()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(id, r)| Some((id, r?.live_chunks)))
        .collect();
    let live: Vec<u64> = chunks
        .iter()
        .map(|c| counted.get(&c.object).copied().unwrap_or(0))
        .collect();
    assert_eq!(live, [1, 0, 0, 0], "exactly one chunk pinned");
    cleaned_and_exact(&engine, hash).await;
    engine_shutdown(&state).await;
}

/// **F1 over segments: one unreadable message among 1,000.** Its page is
/// corrupted while unsealed (its clear header admits, its envelope will not
/// open), and all 1,000 are sealed. Claimed in rounds from their sealed
/// pages, the other 999 are delivered once each, in order; the one fails
/// alone, cause `unreadable`, and never holds the queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn one_unreadable_message_among_a_thousand_sealed_fails_alone() {
    let (state, addr) = http_rig(mem()).await;
    assert_eq!(
        q(addr, "PUT", "/v1/queues/poison", Value::Null).await.0,
        201
    );
    let (engine, hash) = queue_engine(&state, "poison").await;
    engine.pause_seal(true);
    let path = "/v1/queues/poison/messages:batch";
    for start in (0..1_000u32).step_by(100) {
        let messages: Vec<Value> = (start..start + 100)
            .map(|n| json!({ "body": { "n": n } }))
            .collect();
        assert_eq!(
            q(addr, "POST", path, json!({ "messages": messages }))
                .await
                .0,
            201
        );
    }
    engine.corrupt_unsealed_page_for_tests(&hash, 500).await;
    engine.pause_seal(false);
    engine.seal_requested().await.expect("seal");
    assert!(
        engine.unsealed_page_for_tests(&hash, 500).is_none(),
        "sealed"
    );
    let mut delivered = Vec::new();
    for _ in 0..11 {
        let leased = claim(addr, "poison", 100).await;
        delivered.extend(leased.iter().map(|l| l.0));
        let tokens: Vec<Value> = leased.into_iter().map(|l| l.1).collect();
        if !tokens.is_empty() {
            settle(addr, "poison", "ack", &tokens).await;
        }
    }
    let want: Vec<u64> = (0..1_000).filter(|n| *n != 500).collect();
    assert_eq!(delivered, want, "the 999 others, once each, in order");
    let (_, v) = q(
        addr,
        "GET",
        "/v1/queues/poison/groups/default/failed?limit=10",
        Value::Null,
    )
    .await;
    let failed = v["messages"].as_array().unwrap();
    assert_eq!(
        (failed.len(), &failed[0]["failure"]["cause"]),
        (1, &json!("unreadable")),
        "{v}"
    );
    let (_, v) = q(addr, "GET", "/v1/queues/poison", Value::Null).await;
    let s = &v["stats"];
    assert_eq!(
        (&s["failed"], &s["queuedMessages"]),
        (&json!(1), &json!(0)),
        "{v}"
    );
    cleaned_and_exact(&engine, hash).await;
    engine_shutdown(&state).await;
}

/// **F3: 1,000 parked claims reserve zero bytes.** A queue whose sealed
/// backlog was claimed and acked has nothing for a claim; 1,000 claims
/// waiting on it park, and while they wait the instance's read memory holds
/// nothing for any of them (a claim's hold of the pages it prepared ends
/// before it parks). Each then answers empty at its wait's end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_thousand_parked_claims_reserve_zero_bytes() {
    let (state, addr) = http_rig(mem()).await;
    filled(addr, "idle", 100, 64).await;
    let (engine, hash) = queue_engine(&state, "idle").await;
    engine.seal_requested().await.expect("seal");
    let leased = claim(addr, "idle", 100).await;
    let tokens: Vec<Value> = leased.into_iter().map(|l| l.1).collect();
    settle(addr, "idle", "ack", &tokens).await;
    let admission = &state.admission;
    let path = "/v1/queues/idle/groups/default:claim";
    let waits = (0..1_000).map(|_| async {
        let body = json!({ "max": 1, "waitMs": 2_000 });
        let (st, v) = q(addr, "POST", path, body).await;
        (st, v["messages"].as_array().map(Vec::len))
    });
    let probe = async {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while admission.parked() < 1_000 {
            assert!(
                std::time::Instant::now() < deadline,
                "parked {}",
                admission.parked()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        admission.read_memory().0
    };
    let (answers, held) = tokio::join!(futures_util::future::join_all(waits), probe);
    assert_eq!(held, 0, "1,000 parked claims hold no read memory");
    assert!(
        answers.iter().all(|a| *a == (200, Some(0))),
        "each answers empty"
    );
    cleaned_and_exact(&engine, hash).await;
    engine_shutdown(&state).await;
}

/// Seed `count` failed messages of `bytes` each on project `p`'s `jobs`
/// queue and return their ids in send order.
async fn seed_failed_jobs(
    cell: &super::fixture_cell::Cell,
    p: usize,
    count: usize,
    bytes: usize,
) -> Vec<String> {
    let mut ids = Vec::with_capacity(count);
    for seed in 0..count {
        let msg = format!(
            "{{\"body\":\"{}\"}}",
            super::fixture_storage::noise_text(bytes, seed as u64)
        );
        let (st, _, b) = cell
            .call(p, "POST", "/v1/queues/jobs/messages", msg.as_bytes())
            .await;
        assert_eq!(st, 201);
        ids.push(
            serde_json::from_slice::<Value>(&b).unwrap()["id"]
                .as_str()
                .unwrap()
                .to_string(),
        );
    }
    for _ in 0..count {
        let (_, _, cb) = cell
            .call(
                p,
                "POST",
                "/v1/queues/jobs/groups/default:claim",
                br#"{"max":1}"#,
            )
            .await;
        let tok = serde_json::from_slice::<Value>(&cb).unwrap()["messages"][0]["token"]
            .as_str()
            .unwrap()
            .to_string();
        let ops = format!(r#"{{"ops":[{{"token":"{tok}","op":"fail","error":"boom"}}]}}"#);
        let (sf, _, _) = cell
            .call(
                p,
                "POST",
                "/v1/queues/jobs/groups/default:settle",
                ops.as_bytes(),
            )
            .await;
        assert_eq!(sf, 200);
    }
    ids
}

async fn page_all_failed(cell: &super::fixture_cell::Cell, p: usize) -> (Vec<String>, Vec<usize>) {
    let (mut seen, mut pages, mut cursor) = (Vec::new(), Vec::new(), None::<String>);
    loop {
        let path = match &cursor {
            Some(c) => format!("/v1/queues/jobs/groups/default/failed?limit=100&cursor={c}"),
            None => "/v1/queues/jobs/groups/default/failed?limit=100".to_string(),
        };
        let page = cell.json(p, "GET", &path).await;
        let ids: Vec<String> = page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["id"].as_str().unwrap().to_string())
            .collect();
        pages.push(ids.len());
        seen.extend(ids);
        match page["next"].as_str() {
            Some(n) => cursor = Some(n.to_string()),
            None => return (seen, pages),
        }
    }
}

/// Queue reads (`claim`, `GET /failed`, `GET /pending`, `GET /messages/{id}`)
/// enforce `read_bytes_per_sec`, cap `GET /failed` at 1 MiB per page with
/// cursor continuation, and reserve read memory before loading payloads
/// (edge change #282).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn queue_reads_enforce_read_quota_failed_byte_cap_and_read_memory() {
    use super::fixture_cell::{CellSpec, error_code, open_cell};
    let mut spec = CellSpec::queues(2);
    spec.quotas = |i| {
        let mut quotas = crate::project_policy::ProjectQuotas::default();
        if i == 0 {
            quotas.read_bytes_per_sec = 500;
        }
        quotas
    };
    let cell = open_cell(spec).await;
    for i in 0..2 {
        assert_eq!(cell.call(i, "PUT", "/v1/queues/jobs", b"").await.0, 201);
    }
    let body_1k = format!("{{\"body\":\"{}\"}}", "x".repeat(1024));
    for _ in 0..2 {
        assert_eq!(
            cell.call(0, "POST", "/v1/queues/jobs/messages", body_1k.as_bytes())
                .await
                .0,
            201
        );
    }
    let claim_path = "/v1/queues/jobs/groups/default:claim";
    assert_eq!(
        cell.call(0, "POST", claim_path, br#"{"max":1}"#).await.0,
        200
    );
    let (st2, _, b2) = cell.call(0, "POST", claim_path, br#"{"max":1}"#).await;
    assert_eq!(
        (st2, error_code(&b2).as_deref()),
        (429, Some("container_rate_limit")),
        "read_bytes_per_sec debt refuses second claim before leasing"
    );
    assert_eq!(
        cell.json(0, "GET", "/v1/queues/jobs").await["stats"]["leased"],
        1
    );
    let (stp, _, bp) = cell
        .call(0, "GET", "/v1/queues/jobs/groups/default/pending", b"")
        .await;
    assert_eq!(
        (stp, error_code(&bp).as_deref()),
        (429, Some("container_rate_limit"))
    );

    let failed_ids = seed_failed_jobs(&cell, 1, 12, 120 * 1024).await;
    let (seen, pages) = page_all_failed(&cell, 1).await;
    assert!(
        pages.len() >= 2 && pages[0] < 12,
        "GET /failed capped at 1 MiB: {pages:?}"
    );
    assert_eq!(seen, failed_ids, "all failed messages paged in order");

    cell.state.admission.set_read_memory_capacity(200 * 1024);
    let _held = crate::admission::read_memory::ReadHold::try_reserve(
        &cell.state.admission,
        None,
        0,
        190 * 1024,
    )
    .unwrap();
    let (sf, hf, bf) = cell
        .call(
            1,
            "GET",
            "/v1/queues/jobs/groups/default/failed?limit=1",
            b"",
        )
        .await;
    assert_eq!(
        (
            sf,
            error_code(&bf).as_deref(),
            hf.get("retry-after").map(String::as_str)
        ),
        (503, Some("read_memory_busy"), Some("1"))
    );
    let (sm, hm, bm) = cell
        .call(
            1,
            "GET",
            &format!("/v1/queues/jobs/messages/{}", failed_ids[0]),
            b"",
        )
        .await;
    assert_eq!(
        (
            sm,
            error_code(&bm).as_deref(),
            hm.get("retry-after").map(String::as_str)
        ),
        (503, Some("read_memory_busy"), Some("1"))
    );
    drop(_held);
    engine_shutdown(&cell.state).await;
}

async fn ops_raw(
    addr: Addr,
    method: &str,
    path: &str,
    key: Option<&str>,
    body: &str,
) -> (u16, Value) {
    let headers: Vec<(&str, &str)> = key
        .map(|k| vec![("streams-encryption-key", k)])
        .unwrap_or_default();
    let (st, _, b) =
        super::fixture_requests::preq(addr, method, path, &headers, body.as_bytes()).await;
    let v = if b.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&b).unwrap_or(Value::Null)
    };
    (st, v)
}

/// Edge change #289: `POST /v1/queues/{name}:ops` runs `send + claim + stats`,
/// atomic `settle + claim` at `maxInFlight = 1`, and keyless `settle + stats`
/// in single round-trips.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn ops_runs_send_claim_settle_and_stats_in_one_round_trip() {
    let (state, addr) = http_rig(mem()).await;
    let key = super::fixture_requests::PRISMA_KEY;
    let cfg = r#"{"group":{"maxInFlight":1,"leaseMs":30000}}"#;
    let (st, _) = ops_raw(addr, "PUT", "/v1/queues/jobs", Some(key), cfg).await;
    assert_eq!(st, 201);

    let body = r#"{"ops":[
        {"op":"send","messages":[{"body":{"n":1}},{"body":{"n":2}}]},
        {"op":"claim","max":1,"waitMs":0},
        {"op":"stats"}
    ]}"#;
    let (st, v) = ops_raw(addr, "POST", "/v1/queues/jobs:ops", Some(key), body).await;
    assert_eq!(st, 200, "{v}");
    let res = v["results"].as_array().unwrap();
    assert_eq!(res.len(), 3);
    assert_eq!(res[0]["op"], "send");
    assert_eq!(res[0]["results"].as_array().unwrap().len(), 2);
    assert_eq!(res[1]["op"], "claim");
    assert_eq!(res[1]["messages"][0]["body"]["n"], 1);
    let token1 = res[1]["messages"][0]["token"].as_str().unwrap().to_owned();
    assert_eq!(res[2]["stats"]["leased"], 1);
    assert_eq!(res[2]["stats"]["due"], 1);

    let next_body = format!(
        r#"{{"ops":[{{"op":"settle","ops":[{{"token":"{token1}","op":"ack"}}]}},{{"op":"claim","max":1,"waitMs":0}}]}}"#
    );
    let (st, v) = ops_raw(addr, "POST", "/v1/queues/jobs:ops", Some(key), &next_body).await;
    assert_eq!(st, 200, "{v}");
    assert_eq!(v["results"][0]["results"][0]["outcome"], "ok");
    assert_eq!(v["results"][1]["messages"][0]["body"]["n"], 2);
    let token2 = v["results"][1]["messages"][0]["token"]
        .as_str()
        .unwrap()
        .to_owned();

    let finish_body = format!(
        r#"{{"ops":[{{"op":"settle","ops":[{{"token":"{token2}","op":"ack"}}]}},{{"op":"stats"}}]}}"#
    );
    let (st, v) = ops_raw(addr, "POST", "/v1/queues/jobs:ops", None, &finish_body).await;
    assert_eq!(st, 200, "{v}");
    assert_eq!(v["results"][0]["results"][0]["outcome"], "ok");
    assert_eq!(v["results"][1]["stats"]["queuedMessages"], 0);
    assert_eq!(v["results"][1]["stats"]["leased"], 0);
    engine_shutdown(&state).await;
}

/// Edge change #289: a trailing `claim` with `waitMs > 0` commits preceding
/// `settle` durably first and wakes promptly when a concurrent `send` arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn ops_settle_commits_before_long_poll_tail_claim_wakes() {
    let (state, addr) = http_rig(mem()).await;
    let key = super::fixture_requests::PRISMA_KEY;
    assert_eq!(
        ops_raw(addr, "PUT", "/v1/queues/lp", Some(key), "{}")
            .await
            .0,
        201
    );
    assert_eq!(
        ops_raw(
            addr,
            "POST",
            "/v1/queues/lp/messages",
            Some(key),
            r#"{"body":{"n":1}}"#
        )
        .await
        .0,
        201
    );
    let (st, c) = ops_raw(
        addr,
        "POST",
        "/v1/queues/lp/groups/default:claim",
        Some(key),
        r#"{"max":1,"waitMs":0}"#,
    )
    .await;
    assert_eq!(st, 200);
    let tok = c["messages"][0]["token"].as_str().unwrap().to_owned();

    let started = std::time::Instant::now();
    let ops_body = format!(
        r#"{{"ops":[{{"op":"settle","ops":[{{"token":"{tok}","op":"ack"}}]}},{{"op":"claim","max":1,"waitMs":5000}}]}}"#
    );
    let worker = ops_raw(addr, "POST", "/v1/queues/lp:ops", Some(key), &ops_body);
    let producer = async {
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        assert_eq!(
            ops_raw(
                addr,
                "POST",
                "/v1/queues/lp/messages",
                Some(key),
                r#"{"body":{"n":2}}"#
            )
            .await
            .0,
            201
        );
    };
    let ((st, v), ()) = futures_util::future::join(worker, producer).await;
    let elapsed = started.elapsed();
    assert_eq!(st, 200, "{v}");
    assert!(
        elapsed < std::time::Duration::from_secs(2),
        "stalled: {elapsed:?}"
    );
    assert_eq!(v["results"][0]["results"][0]["outcome"], "ok");
    assert_eq!(v["results"][1]["messages"][0]["body"]["n"], 2);
    engine_shutdown(&state).await;
}

/// Edge change #289: `:ops` enforces batch validation limits and reports
/// mid-batch refusals truthfully after earlier ops commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn ops_validates_limits_and_reports_mid_batch_refusals() {
    let (state, addr) = http_rig(mem()).await;
    let key = super::fixture_requests::PRISMA_KEY;
    assert_eq!(
        ops_raw(
            addr,
            "PUT",
            "/v1/queues/val",
            Some(key),
            r#"{"maxQueuedMessages":1}"#
        )
        .await
        .0,
        201
    );
    let invalid = [
        (r#"{"ops":[]}"#, "invalid_ops"),
        (
            r#"{"ops":[{"op":"claim","waitMs":1000},{"op":"stats"}]}"#,
            "invalid_ops",
        ),
        (r#"{"ops":[{"op":"claim"},{"op":"claim"}]}"#, "invalid_ops"),
        (
            r#"{"ops":[{"op":"send","messages":[]}]}"#,
            "invalid_message",
        ),
    ];
    for (body, code) in invalid {
        let (st, v) = ops_raw(addr, "POST", "/v1/queues/val:ops", Some(key), body).await;
        assert_eq!(
            (st, v["error"]["code"].as_str()),
            (400, Some(code)),
            "{body}: {v}"
        );
    }

    let body = r#"{"ops":[
        {"op":"send","messages":[{"body":{"n":1}}]},
        {"op":"send","messages":[{"body":{"n":2}}]},
        {"op":"stats"}
    ]}"#;
    let (st, v) = ops_raw(addr, "POST", "/v1/queues/val:ops", Some(key), body).await;
    assert_eq!(st, 200, "{v}");
    let res = v["results"].as_array().unwrap();
    assert_eq!(res.len(), 2);
    assert_eq!(res[0]["op"], "send");
    assert_eq!(res[1]["op"], "error");
    assert_eq!(res[1]["error"]["code"], "queue_full");
    engine_shutdown(&state).await;
}

/// Edge change #289 (MF-4 & MF-5):
/// 1) An empty `{ settle, claim(waitMs > 0) }` must not self-wake its own
///    `first_woken` waiter (no spurious wakeup when Turn 1 left no work).
/// 2) When a trailing long-poll `claim` fails after Turn 1 already committed
///    `settle` (e.g. `queue_deleting`), `:ops` returns 200 preserving the
///    committed `settle` output and reporting `{ op: "error" }` on the claim.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn ops_trailing_claim_failure_preserves_prior_results_and_avoids_self_wake() {
    let (state, addr) = http_rig(mem()).await;
    let key = super::fixture_requests::PRISMA_KEY;
    assert_eq!(
        ops_raw(addr, "PUT", "/v1/queues/opserr", Some(key), "{}")
            .await
            .0,
        201
    );
    let (_engine, hash) = queue_engine(&state, "opserr").await;
    for n in 1..=2 {
        let body = format!(r#"{{"body":{{"n":{n}}}}}"#);
        assert_eq!(
            ops_raw(addr, "POST", "/v1/queues/opserr/messages", Some(key), &body)
                .await
                .0,
            201
        );
    }
    let (st, c) = ops_raw(
        addr,
        "POST",
        "/v1/queues/opserr/groups/default:claim",
        Some(key),
        r#"{"max":2,"waitMs":0}"#,
    )
    .await;
    assert_eq!(st, 200);
    let tok1 = c["messages"][0]["token"].as_str().unwrap().to_owned();

    // Observer waiter enabled before Turn 1: empty {settle(tok1), claim(waitMs)}
    // must NOT fire wake(&hash) while parking.
    let w = crate::native_queue::waiter(&hash);
    let mut obs = Box::pin(w.notified_owned());
    obs.as_mut().enable();
    let ops_body = format!(
        r#"{{"ops":[{{"op":"settle","ops":[{{"token":"{tok1}","op":"ack"}}]}},{{"op":"claim","max":1,"waitMs":5000}}]}}"#
    );
    let worker = ops_raw(addr, "POST", "/v1/queues/opserr:ops", Some(key), &ops_body);
    let mut obs_woke_before_delete = false;
    let driver = async {
        // Wait 120ms for Turn 1 to commit and park; obs must not wake on Turn 1.
        let woke = tokio::time::timeout(std::time::Duration::from_millis(120), &mut obs).await;
        obs_woke_before_delete = woke.is_ok();
        // Now delete the queue and wake the parked tail claim so it fails with
        // queue_deleting / queue_not_found after Turn 1's settle already committed.
        assert_eq!(
            ops_raw(addr, "DELETE", "/v1/queues/opserr", None, "")
                .await
                .0,
            202
        );
        crate::native_queue::wake(&hash);
    };
    let ((st, v), ()) = futures_util::future::join(worker, driver).await;
    assert!(
        !obs_woke_before_delete,
        "empty {{settle, claim(waitMs>0)}} must not self-wake on Turn 1"
    );
    assert_eq!(
        st, 200,
        "committed settle must be returned when trailing claim fails: {v}"
    );
    let res = v["results"].as_array().unwrap();
    assert_eq!(res.len(), 2, "{v}");
    assert_eq!(res[0]["op"], "settle");
    assert_eq!(res[0]["results"][0]["outcome"], "ok");
    assert_eq!(res[1]["op"], "error");
    assert!(
        matches!(
            res[1]["error"]["code"].as_str(),
            Some("queue_deleting" | "queue_not_found")
        ),
        "unexpected error code: {v}"
    );
    assert_eq!(res[1]["error"]["retryable"], false);
    engine_shutdown(&state).await;
}

/// Edge change #289 (MF-B): when a non-trailing `claim(waitMs: 0)` fails
/// post-Turn-1 (e.g. `read_memory_busy`), `:ops` returns 200 preserving
/// every already-committed op both before and after the claim.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn ops_non_trailing_claim_failure_preserves_subsequent_committed_ops() {
    let (state, addr) = http_rig(mem()).await;
    let key = super::fixture_requests::PRISMA_KEY;
    assert_eq!(
        ops_raw(addr, "PUT", "/v1/queues/nontail", Some(key), "{}")
            .await
            .0,
        201
    );
    let (engine, _hash) = queue_engine(&state, "nontail").await;
    engine.pause_seal(true);
    assert_eq!(
        ops_raw(
            addr,
            "POST",
            "/v1/queues/nontail/messages",
            Some(key),
            r#"{"body":{"n":1}}"#
        )
        .await
        .0,
        201
    );
    // Force reserve_leased to fail post-Turn-1 with read_memory_busy.
    state.admission.set_read_memory_capacity(1);
    let _held =
        crate::admission::read_memory::ReadHold::try_reserve(&state.admission, None, 1, 1).unwrap();

    // Case 1: [claim(waitMs: 0), send(m2)] — claim is op 0, send(m2) already committed.
    let body1 = r#"{"ops":[
        {"op":"claim","max":1,"waitMs":0},
        {"op":"send","messages":[{"body":{"n":2}}]}
    ]}"#;
    let (st1, v1) = ops_raw(addr, "POST", "/v1/queues/nontail:ops", Some(key), body1).await;
    assert_eq!(
        st1, 200,
        "committed send after failed claim must not be discarded: {v1}"
    );
    let r1 = v1["results"].as_array().unwrap();
    assert_eq!(r1.len(), 2, "{v1}");
    assert_eq!(r1[0]["op"], "error");
    assert_eq!(r1[0]["error"]["code"], "read_memory_busy");
    assert_eq!(r1[1]["op"], "send");
    assert_eq!(r1[1]["results"].as_array().unwrap().len(), 1);

    // Case 2: [send(m3), claim(waitMs: 0), send(m4)] — both sends committed around failed claim.
    let body2 = r#"{"ops":[
        {"op":"send","messages":[{"body":{"n":3}}]},
        {"op":"claim","max":1,"waitMs":0},
        {"op":"send","messages":[{"body":{"n":4}}]}
    ]}"#;
    let (st2, v2) = ops_raw(addr, "POST", "/v1/queues/nontail:ops", Some(key), body2).await;
    assert_eq!(st2, 200, "{v2}");
    let r2 = v2["results"].as_array().unwrap();
    assert_eq!(
        r2.len(),
        3,
        "op after failed claim must still be rendered: {v2}"
    );
    assert_eq!(r2[0]["op"], "send");
    assert_eq!(r2[1]["op"], "error");
    assert_eq!(r2[1]["error"]["code"], "read_memory_busy");
    assert_eq!(r2[2]["op"], "send");

    // All 4 messages are durably queued and none left leased after unlease.
    let (_, stats) = ops_raw(addr, "GET", "/v1/queues/nontail", None, "").await;
    assert_eq!(stats["stats"]["queuedMessages"], 4);
    assert_eq!(stats["stats"]["leased"], 0);
    engine_shutdown(&state).await;
}

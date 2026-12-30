#![cfg(test)]
//! What an operator reads of a native queue through the real HTTP router
//! (docs/QUEUES-DESIGN.md §6.7, §7.2, §10): its stats, its failed and
//! pending views and one message, and the bounds of the operator verbs.
//! Every assertion reads the wire answers beside the rows the shard stores.

use std::sync::Arc;

use serde_json::Value;

use super::fixture_http::{engine_shutdown, http_rig};
use super::fixture_requests::{PRISMA_KEY, preq};
use super::fixture_storage::mem;
use crate::native_queue::delivery::{DState, DeliveryRow};
use crate::native_queue::keys;

type Addr = std::net::SocketAddr;
type Engine = Arc<crate::shard::ShardEngine>;

/// One request with the queue's key: its status and its JSON answer.
async fn ask(addr: Addr, method: &str, path: &str, body: &str) -> (u16, Value) {
    let key = [("streams-encryption-key", PRISMA_KEY)];
    let (status, _, raw) = preq(addr, method, path, &key, body.as_bytes()).await;
    (status, serde_json::from_slice(&raw).unwrap_or(Value::Null))
}

/// `ask` of a request that must be served with `status`: its answer.
async fn served(addr: Addr, status: u16, method: &str, path: &str, body: &str) -> Value {
    let (got, answer) = ask(addr, method, path, body).await;
    assert_eq!(got, status, "{method} {path}: {answer}");
    answer
}

/// The queue's engine and storage hash.
async fn queue_engine(state: &Arc<crate::http::AppState>, name: &str) -> (Engine, [u8; 16]) {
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
    (engine, seg.identity)
}

/// The tokens of the messages one claim of at most `max` answers.
async fn claimed(addr: Addr, queue: &str, max: usize) -> Vec<(String, String)> {
    let path = format!("/v1/queues/{queue}/groups/default:claim");
    let body = format!(r#"{{"max":{max},"leaseMs":60000,"waitMs":3000}}"#);
    let answer = served(addr, 200, "POST", &path, &body).await;
    let messages = answer["messages"].as_array().unwrap().iter();
    let text = |m: &Value, field: &str| m[field].as_str().unwrap().to_owned();
    messages
        .map(|m| (text(m, "id"), text(m, "token")))
        .collect()
}

async fn settle(addr: Addr, queue: &str, token: &str, op: &str) {
    let path = format!("/v1/queues/{queue}/groups/default:settle");
    let body = format!(r#"{{"ops":[{{"token":"{token}",{op}}}]}}"#);
    let answer = served(addr, 200, "POST", &path, &body).await;
    assert_eq!(answer["results"][0]["outcome"], "ok", "{answer}");
}

async fn stats(addr: Addr, queue: &str) -> Value {
    served(addr, 200, "GET", &format!("/v1/queues/{queue}"), "").await["stats"].take()
}

/// `GET /v1/queues/{name}` says when the queue's next message falls due
/// (edge change #318): the earlier of the first scheduled message and the
/// first retry, `null` once neither is left; and it carries no
/// `oldestDueAgeMs`, which it never computed. Before: both were always null.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_stats_say_when_the_next_message_falls_due() {
    let (state, addr) = http_rig(mem()).await;
    served(addr, 201, "PUT", "/v1/queues/due", "").await;
    assert_eq!(stats(addr, "due").await["nextAvailableAt"], Value::Null);
    let at = crate::shard::now_ms() + 60_000;
    let body = format!(r#"{{"body":"later","deliverAt":{at}}}"#);
    served(addr, 201, "POST", "/v1/queues/due/messages", &body).await;
    let now = r#"{"body":"now"}"#;
    served(addr, 201, "POST", "/v1/queues/due/messages", now).await;
    let got = claimed(addr, "due", 10).await;
    assert_eq!(got.len(), 1, "one message is due");
    assert_eq!(stats(addr, "due").await["nextAvailableAt"], at);

    settle(addr, "due", &got[0].1, r#""op":"retry","delayMs":1500"#).await;
    let (engine, hash) = queue_engine(&state, "due").await;
    let row = engine
        .db
        .get(keys::by_offset(&hash, keys::DELIVERY, 0))
        .await;
    let row = DeliveryRow::decode(&row.unwrap().unwrap()).unwrap();
    let DeliveryRow::Unleased(row) = row else {
        panic!("a retrying message is not leased");
    };
    let DState::Retrying { due_at } = row.state else {
        panic!("{row:?}");
    };
    let seen = stats(addr, "due").await;
    assert_eq!(seen["nextAvailableAt"], due_at, "the retry is due first");
    assert!(due_at < at);
    assert!(
        seen.as_object()
            .is_some_and(|s| !s.contains_key("oldestDueAgeMs")),
        "{seen}"
    );

    let again = claimed(addr, "due", 10).await;
    assert_eq!(stats(addr, "due").await["nextAvailableAt"], at);
    settle(addr, "due", &again[0].1, r#""op":"ack""#).await;
    let pending = served(
        addr,
        200,
        "GET",
        "/v1/queues/due/groups/default/pending",
        "",
    )
    .await;
    let id = pending["messages"][0]["id"].as_str().unwrap();
    let cancel = format!(r#"{{"ids":["{id}"]}}"#);
    served(addr, 200, "POST", "/v1/queues/due:cancel", &cancel).await;
    assert_eq!(stats(addr, "due").await["nextAvailableAt"], Value::Null);
    engine_shutdown(&state).await;
}

/// An operator verb names at most 1,000 messages (edge change #319): with
/// 1,001 ids `:cancel`, `:discard`, `:redrive` and `:republish` each answer
/// `400 invalid_request` before anything is read or written, and a redrive
/// takes ids or `all`, not both; the same verbs with 1,000 ids are served.
/// Before: any number was taken, and 10,000 ids held the shard for 17 s.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_operator_verb_takes_at_most_a_thousand_ids() {
    let (state, addr) = http_rig(mem()).await;
    served(addr, 201, "PUT", "/v1/queues/ids", "").await;
    for body in [r#"{"body":"failed"}"#, r#"{"body":"waiting"}"#] {
        served(addr, 201, "POST", "/v1/queues/ids/messages", body).await;
    }
    let got = claimed(addr, "ids", 1).await;
    settle(addr, "ids", &got[0].1, r#""op":"fail""#).await;
    let (_, hash) = queue_engine(&state, "ids").await;
    // The queue's two messages first, then ids of messages it never had.
    let ids: Vec<String> = (0..1_001).map(|o| keys::message_id(&hash, o)).collect();
    let before = stats(addr, "ids").await;
    let verbs = [
        "/v1/queues/ids:cancel",
        "/v1/queues/ids/groups/default:discard",
        "/v1/queues/ids/groups/default:redrive",
        "/v1/queues/ids:republish",
    ];
    let named = |n: usize, more: &str| format!("{{\"ids\":{:?}{more}}}", &ids[..n]);
    for verb in verbs {
        let (status, answer) = ask(addr, "POST", verb, &named(1_001, "")).await;
        assert_eq!(
            (status, answer["error"]["code"].as_str()),
            (400, Some("invalid_request")),
            "{verb}: {answer}"
        );
    }
    let both = named(1, r#","all":true"#);
    let (status, answer) = ask(addr, "POST", verbs[2], &both).await;
    assert_eq!(
        (status, answer["error"]["code"].as_str()),
        (400, Some("invalid_request")),
        "{answer}"
    );
    assert_eq!(stats(addr, "ids").await, before, "nothing changed");

    let answer = served(addr, 200, "POST", verbs[2], &named(1_000, "")).await;
    assert_eq!(answer["redriven"], 1, "the failed message");
    let answer = served(addr, 200, "POST", verbs[1], &named(1_000, "")).await;
    assert_eq!(answer["discarded"], 0, "it is no longer failed");
    let answer = served(addr, 200, "POST", verbs[3], &named(1_000, "")).await;
    assert_eq!(answer["results"].as_array().map(Vec::len), Some(2));
    let answer = served(addr, 200, "POST", verbs[0], &named(1_000, "")).await;
    assert_eq!(answer["cancelled"], 4, "two sent, two republished");
    engine_shutdown(&state).await;
}

/// One page of the queue's failed view: its message ids and its cursor.
async fn failed_page(addr: Addr, queue: &str, query: &str) -> (Vec<String>, Option<String>) {
    let path = format!("/v1/queues/{queue}/groups/default/failed?{query}");
    let page = served(addr, 200, "GET", &path, "").await;
    let ids = page["messages"].as_array().unwrap().iter();
    let ids = ids.map(|m| m["id"].as_str().unwrap().to_owned());
    (ids.collect(), page["next"].as_str().map(str::to_owned))
}

/// The failed view's cursor names a place in the view, not a message
/// (edge change #320): after the message a page ended at is discarded, the
/// next page starts right after where it was. Before, the cursor was that
/// message's id, looked for among the rows, and once it was gone the page
/// started from the front again. A cursor of another kind, another queue or
/// no kind at all is `400 invalid_cursor`, and a page that ends at the last
/// failed message has none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn the_failed_view_continues_from_its_place_when_the_message_there_is_gone() {
    let (state, addr) = http_rig(mem()).await;
    for queue in ["dead", "other"] {
        served(addr, 201, "PUT", &format!("/v1/queues/{queue}"), "").await;
        let batch = r#"{"messages":[{"body":0},{"body":1},{"body":2},{"body":3}]}"#;
        let path = format!("/v1/queues/{queue}/messages:batch");
        served(addr, 201, "POST", &path, batch).await;
        for (_, token) in claimed(addr, queue, 4).await {
            settle(addr, queue, &token, r#""op":"fail""#).await;
        }
    }
    let (all, end) = failed_page(addr, "dead", "limit=4").await;
    assert_eq!(all.len(), 4);
    let (first, next) = failed_page(addr, "dead", "limit=2").await;
    assert_eq!(first, all[..2]);
    let next = next.expect("two more");
    let discard = format!(r#"{{"ids":["{}"]}}"#, all[1]);
    let path = "/v1/queues/dead/groups/default:discard";
    assert_eq!(
        served(addr, 200, "POST", path, &discard).await["discarded"],
        1
    );
    let rest = failed_page(addr, "dead", &format!("limit=2&cursor={next}")).await;
    assert_eq!(rest.0, all[2..], "the two after it");
    assert_eq!((rest.1, end), (None, None), "a full last page has no next");

    assert!(next.starts_with("fc_"), "{next}");
    let foreign = failed_page(addr, "other", "limit=1").await.1.unwrap();
    for cursor in [all[0].as_str(), &foreign, "fc_0", &format!("{next}0")] {
        let path = format!("/v1/queues/dead/groups/default/failed?cursor={cursor}");
        let (status, answer) = ask(addr, "GET", &path, "").await;
        assert_eq!(
            (status, answer["error"]["code"].as_str()),
            (400, Some("invalid_cursor")),
            "{cursor}: {answer}"
        );
    }
    engine_shutdown(&state).await;
}

/// An operator's reads do not pass through the shard's committer: with the
/// committer held, and an operation of its queue waiting in it, the stats,
/// the failed and pending views and a message by id are each answered, and
/// none of them takes a place in the committer's queue. Before: each was an
/// operation of its own, answered `503 queue_timeout` after 10 s here, and a
/// page of failed messages held every append of the shard while it read
/// (`docs/QUEUES-PRICING-BENCHMARK.md` §13.5).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_operators_reads_do_not_wait_for_the_committer() {
    let (state, addr) = http_rig(mem()).await;
    served(addr, 201, "PUT", "/v1/queues/views", "").await;
    let batch = r#"{"messages":[{"body":"failed"},{"body":"waiting"}]}"#;
    served(addr, 201, "POST", "/v1/queues/views/messages:batch", batch).await;
    let got = claimed(addr, "views", 1).await;
    settle(addr, "views", &got[0].1, r#""op":"fail""#).await;
    let (engine, hash) = queue_engine(&state, "views").await;

    let held = engine.test_hold_commit().await;
    let free = engine.committer_slots_free();
    let pause = "/v1/queues/views/groups/default:pause";
    let reads = async {
        // The committer takes the pause and parks with it.
        let one = std::time::Duration::from_secs(3);
        let by_id = format!("/v1/queues/views/messages/{}", keys::message_id(&hash, 1));
        let mut answers = Vec::new();
        for path in [
            "/v1/queues/views",
            "/v1/queues/views/groups/default/failed",
            "/v1/queues/views/groups/default/pending",
            by_id.as_str(),
        ] {
            let answer = tokio::time::timeout(one, ask(addr, "GET", path, "")).await;
            answers.push(answer.unwrap_or_else(|_| panic!("{path} waits for the committer")));
        }
        assert!(engine.committer_slots_free() + 1 >= free, "nothing queued");
        drop(held);
        answers
    };
    let (paused, answers) = futures_util::future::join(ask(addr, "POST", pause, ""), reads).await;
    assert_eq!((paused.0, &paused.1["paused"]), (200, &Value::Bool(true)));
    let read: Vec<(u16, String)> = answers
        .iter()
        .map(|(status, v)| {
            let of = |v: &Value| v["body"].as_str().map(str::to_owned);
            let first = v["messages"]
                .get(0)
                .or_else(|| v.get("message"))
                .and_then(of);
            (
                *status,
                first.unwrap_or_else(|| v["stats"]["failed"].to_string()),
            )
        })
        .collect();
    let want = ["1", "failed", "waiting", "waiting"].map(|body| (200, body.to_owned()));
    assert_eq!(read, want);
    engine_shutdown(&state).await;
}

/// A small scheduled message is read, retried and republished wherever its queue
/// row is: its token settles it after an extend, a view and a republish find its
/// body before anyone took it, while it is leased and once it failed, and a
/// message that ended is left out as any reclaimed one is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_scheduled_message_is_shown_and_republished_from_its_queue_row() {
    let (state, addr) = http_rig(mem()).await;
    served(addr, 201, "PUT", "/v1/queues/later", "").await;
    let send = "/v1/queues/later/messages";
    let sent = served(addr, 201, "POST", send, r#"{"body":"s","delayMs":300}"#).await;
    let id = sent["id"].as_str().unwrap().to_owned();
    let (engine, hash) = queue_engine(&state, "later").await;
    let named = keys::parse_message_id(&hash, &id).unwrap();
    assert!(named >= keys::INLINE_BIT, "no offset of the stream");
    let tail = engine.db.get(crate::shard::tail_key(&hash)).await.unwrap();
    assert_eq!(tail, None, "the stream holds no page");
    let one = format!("/v1/queues/later/messages/{id}");
    let ids = format!(r#"{{"ids":["{id}"]}}"#);
    let republish = async || {
        let path = "/v1/queues/later:republish";
        let answer = served(addr, 200, "POST", path, &ids).await;
        answer["results"].as_array().unwrap().len()
    };
    let shown = async || served(addr, 200, "GET", &one, "").await;
    let waiting = shown().await;
    assert_eq!(waiting["message"]["body"], "s");
    assert_eq!(waiting["delivery"]["state"], "pending");
    let mut taken = Vec::new();
    while taken.is_empty() {
        taken = claimed(addr, "later", 1).await;
    }
    let (got, token) = taken.remove(0);
    assert_eq!(got, id);
    assert_eq!(shown().await["delivery"]["state"], "leased");
    assert_eq!(republish().await, 1, "while it is leased");
    settle(addr, "later", &token, r#""op":"extend","leaseMs":90000"#).await;
    settle(addr, "later", &token, r#""op":"fail","code":"no""#).await;
    let failed = shown().await;
    assert_eq!(failed["message"]["body"], "s");
    assert_eq!(failed["message"]["failure"]["code"], "no");
    let last = failed["message"]["leaseDeadline"].as_i64().unwrap();
    assert!(last > crate::shard::now_ms() + 60_000, "its last lease's");
    assert_eq!(republish().await, 1, "failed");
    let discard = "/v1/queues/later/groups/default:discard";
    served(addr, 200, "POST", discard, &ids).await;
    assert_eq!(republish().await, 0, "it has ended");
    let again = claimed(addr, "later", 5).await;
    assert_eq!(again.len(), 2, "the two republished");
    engine_shutdown(&state).await;
}

/// Walk a paged queue view (`pending` or `failed`) with `?limit=100`, asserting
/// page 1 is capped below `total` (because compressed pages expand past the
/// 1 MiB page cap) and that continuing via `next` visits every message once.
async fn walk_compressed_view(addr: Addr, path: &str, total: usize) {
    let first = served(addr, 200, "GET", &format!("{path}?limit=100"), "").await;
    let p1 = first["messages"].as_array().unwrap();
    assert!(
        p1.len() < total && !p1.is_empty(),
        "{path}: page 1 must cap decompressed payloads at 1 MiB, got {} of {total}",
        p1.len()
    );
    let mut seen: Vec<String> = p1
        .iter()
        .map(|m| m["id"].as_str().unwrap().to_owned())
        .collect();
    let mut cursor = first["next"].as_str().map(str::to_owned);
    assert!(
        cursor.is_some(),
        "{path}: capped page 1 must return next cursor"
    );
    while let Some(c) = cursor {
        let page = served(
            addr,
            200,
            "GET",
            &format!("{path}?limit=100&cursor={c}"),
            "",
        )
        .await;
        let items = page["messages"].as_array().unwrap();
        assert!(!items.is_empty(), "{path}: cursor page must make progress");
        seen.extend(items.iter().map(|m| m["id"].as_str().unwrap().to_owned()));
        cursor = page["next"].as_str().map(str::to_owned);
    }
    let unique: std::collections::BTreeSet<&String> = seen.iter().collect();
    assert_eq!((seen.len(), unique.len()), (total, total), "{path} walk");
}

/// Regression test for ASTRA-7: highly compressible 120 KiB envelopes (~120 B
/// sealed) must still enforce the 1 MiB `ADMIN_PAGE_BYTES` cap on `pending`
/// and `failed` views, and enforce `ReadHold` decoded-byte limits across
/// `:claim` (with lease give-back), `:republish`, and `GET /messages/{id}`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn compressed_queue_pages_respect_page_cap_and_read_memory() {
    let (state, addr) = http_rig(mem()).await;
    served(addr, 201, "PUT", "/v1/queues/z", "").await;
    let payload = "a".repeat(120_000);
    let send_body = format!(r#"{{"body":"{payload}"}}"#);
    let mut ids = Vec::with_capacity(12);
    for _ in 0..12 {
        let sent = served(addr, 201, "POST", "/v1/queues/z/messages", &send_body).await;
        ids.push(sent["id"].as_str().unwrap().to_owned());
    }
    walk_compressed_view(addr, "/v1/queues/z/groups/default/pending", 12).await;

    // Tight read memory (200 KiB): >> 12 * ~120 B compressed, << 12 * 120 KiB decoded.
    state.admission.set_read_memory_capacity(200 * 1024);
    let (claim_st, claim_v) = ask(
        addr,
        "POST",
        "/v1/queues/z/groups/default:claim",
        r#"{"max":12,"leaseMs":60000,"waitMs":0}"#,
    )
    .await;
    assert_eq!(
        (claim_st, claim_v["error"]["code"].as_str()),
        (503, Some("read_memory_busy")),
        "claim of 12 compressed 120 KiB pages must not bypass 200 KiB read memory: {claim_v}"
    );
    assert_eq!(
        stats(addr, "z").await["leased"].as_u64(),
        Some(0),
        "refused claim must give back every lease"
    );
    let all_ids = format!(r#"{{"ids":{}}}"#, serde_json::to_string(&ids).unwrap());
    let (repub_st, repub_v) = ask(addr, "POST", "/v1/queues/z:republish", &all_ids).await;
    assert_eq!(
        (repub_st, repub_v["error"]["code"].as_str()),
        (503, Some("read_memory_busy")),
        "republish of 12 compressed 120 KiB pages must enforce read memory: {repub_v}"
    );

    // 64 KiB read memory: >> ~120 B compressed, < 120 KiB decoded single message.
    state.admission.set_read_memory_capacity(64 * 1024);
    let (msg_st, msg_v) = ask(
        addr,
        "GET",
        &format!("/v1/queues/z/messages/{}", ids[0]),
        "",
    )
    .await;
    assert_eq!(
        (msg_st, msg_v["error"]["code"].as_str()),
        (503, Some("read_memory_busy")),
        "GET /messages/id must enforce decoded read memory: {msg_v}"
    );
    let (pend_st, pend_v) = ask(
        addr,
        "GET",
        "/v1/queues/z/groups/default/pending?limit=1",
        "",
    )
    .await;
    assert_eq!(
        (pend_st, pend_v["error"]["code"].as_str()),
        (503, Some("read_memory_busy")),
        "GET /pending first item must enforce decoded read memory: {pend_v}"
    );

    // Restore roomy read memory, fail all 12, and verify `failed` view caps at 1 MiB.
    state.admission.set_read_memory_capacity(16 * 1024 * 1024);
    let taken = claimed(addr, "z", 12).await;
    assert_eq!(taken.len(), 12);
    for (_, token) in taken {
        settle(addr, "z", &token, r#""op":"fail","code":"x""#).await;
    }
    walk_compressed_view(addr, "/v1/queues/z/groups/default/failed", 12).await;
    engine_shutdown(&state).await;
}

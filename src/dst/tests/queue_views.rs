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
        .get(keys::by_offset(&hash, keys::DELIVERY, 1))
        .await;
    let row = crate::native_queue::rows::DeliveryRow::decode(&row.unwrap().unwrap()).unwrap();
    let seen = stats(addr, "due").await;
    assert_eq!(
        seen["nextAvailableAt"], row.due_at,
        "the retry is due first"
    );
    assert!(row.due_at < at);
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

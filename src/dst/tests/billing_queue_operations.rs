#![cfg(test)]
//! What a queue is billed (docs/OBSERVABILITY-BILLING.md §4.6, edge change
//! #325): one queue operation for every 64 KiB, or part of it, of each message
//! a request writes, returns or ends, as the message is stored, and nothing
//! else a stream is billed for. A message that expires unread ends in a sweep
//! no request made: its project is billed for it all the same, though the
//! queue's rows name the project only by a digest.
use std::sync::Arc;

use serde_json::Value;

use super::fixture_billing::{container_usage, roll_up};
use super::fixture_http::{
    HttpRigOptions, engine_shutdown, http_rig, http_rig_at, http_rig_build, install_rollup,
};
use super::fixture_requests::{PRISMA_KEY, preq};
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;
use crate::billing::RowDelta;

type State = Arc<crate::http::AppState>;
type Engine = Arc<crate::shard::ShardEngine>;

const PROJECT: &str = "proj-test";
const JOBS: &str = "/v1/queues/jobs";

/// A message whose body the page's compression leaves over 64 KiB and under 128
/// KiB: two chunks.
fn large() -> String {
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    let digits = std::iter::repeat_with(|| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let index = usize::try_from(x % 62).unwrap();
        char::from(b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"[index])
    });
    message(&digits.take(100_000).collect::<String>())
}

fn message(body: &str) -> String {
    format!(r#"{{"body":"{body}"}}"#)
}

/// A queue request and its answer: an error is its code.
async fn call(addr: std::net::SocketAddr, method: &str, path: &str, body: &str) -> (u16, Value) {
    let key = [("streams-encryption-key", PRISMA_KEY)];
    let (status, _, answer) = preq(addr, method, path, &key, body.as_bytes()).await;
    let answer: Value = serde_json::from_slice(&answer).unwrap_or(Value::Null);
    let code = answer["error"]["code"].clone();
    (status, if code.is_null() { answer } else { code })
}

/// A rig whose requests say what each one counted.
struct Metered {
    state: State,
    addr: std::net::SocketAddr,
    total: u64,
}

impl Metered {
    /// The request's answer, once it is a success that counted exactly `ops`
    /// queue operations and nothing else.
    async fn counts(&mut self, ops: u64, method: &str, path: &str, body: &str) -> Value {
        let (status, answer) = call(self.addr, method, path, body).await;
        assert!(
            (200..300).contains(&status),
            "{method} {path}: {status} {answer}"
        );
        self.counted(ops, method, path);
        answer
    }

    /// `counts` of a request refused with `code`: nothing.
    async fn refused(&mut self, code: &str, method: &str, path: &str) {
        let (status, answer) = call(self.addr, method, path, "{}").await;
        assert!(status >= 400, "{method} {path}: {status} {answer}");
        assert_eq!(answer, code, "{method} {path}: {status}");
        self.counted(0, method, path);
    }

    /// The rig runs no telemetry loop, so its open window holds every count.
    fn counted(&mut self, ops: u64, method: &str, path: &str) {
        self.total += ops;
        let rows = self.state.billing.reads().snapshot_active();
        let row = rows.into_iter().find(|(id, _)| id.container_id == PROJECT);
        let want = RowDelta {
            queue_operations: self.total,
            ..RowDelta::default()
        };
        let counted = row.map(|(_, delta)| delta).unwrap_or_default();
        assert_eq!(counted, want, "{method} {path} counts {ops}");
    }

    async fn view(&mut self, ops: u64, path: &str) -> Value {
        self.counts(ops, "GET", &format!("{JOBS}{path}"), "").await
    }

    async fn post(&mut self, ops: u64, path: &str, body: &str) -> Value {
        self.counts(ops, "POST", &format!("{JOBS}{path}"), body)
            .await
    }

    async fn claim(&mut self, ops: u64, body: &str) -> Vec<Value> {
        let answer = self.post(ops, "/groups/default:claim", body).await;
        answer["messages"].as_array().unwrap().clone()
    }

    async fn settle(&mut self, ops: u64, settles: &[String]) {
        let body = format!(r#"{{"ops":[{}]}}"#, settles.join(","));
        self.post(ops, "/groups/default:settle", &body).await;
    }

    async fn send(&mut self, ops: u64, message: &str) -> String {
        let sent = self.post(ops, "/messages", message).await;
        sent["id"].as_str().unwrap().to_owned()
    }
}

fn settle(message: &Value, op: &str) -> String {
    format!(r#"{{"token":{},"op":"{op}"}}"#, message["token"])
}

fn ids(ids: &[&str]) -> String {
    format!(r#"{{"ids":["{}"]}}"#, ids.join(r#"",""#))
}

/// **Every request counts the messages it wrote, returned or ended, by their
/// stored size, and nothing else.** A duplicate, an empty claim, a stale token
/// and a lease moved on count nothing, and neither does a refusal or a request
/// about the queue itself. A scheduled or held message a cancel ends counts
/// then; an untaken one when a claim or the sweep passes its page, which is
/// where its size is known.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_request_counts_the_messages_it_moved_by_their_size() {
    let (state, addr) = http_rig(mem()).await;
    let mut m = Metered {
        state,
        addr,
        total: 0,
    };
    m.counts(0, "PUT", JOBS, "").await;
    // Writes: a new message by its size, a duplicate nothing.
    let keyed = r#"{"body":"a","dedupKey":"a"}"#;
    m.send(1, keyed).await;
    let big = m.send(2, &large()).await;
    let stats = m.view(0, "").await;
    let stored = stats["stats"]["queuedBytes"].as_u64().unwrap();
    assert!((66_000..131_072).contains(&stored), "{stored} stored bytes");
    m.send(0, keyed).await;
    let batch = format!(r#"{{"messages":[{keyed},{}]}}"#, message("b"));
    m.post(1, "/messages:batch", &batch).await;
    m.refused("invalid_message", "POST", &format!("{JOBS}/messages"))
        .await;

    // A claim: each message it returns. Its settles: each message they end.
    let taken = m.claim(1 + 2 + 1, "").await;
    assert_eq!(taken.len(), 3);
    let token = &taken[1]["token"];
    let extend = format!(r#"{{"token":{token},"op":"extend","leaseMs":60000}}"#);
    let stale = r#"{"token":"lt_none","op":"ack"}"#.to_owned();
    m.settle(0, &[extend, stale]).await;
    let token = &taken[0]["token"];
    let retry = format!(r#"{{"token":{token},"op":"retry","delayMs":0}}"#);
    let settles = [retry, settle(&taken[1], "fail"), settle(&taken[2], "ack")];
    m.settle(1, &settles).await;

    // The views and one message: each message shown.
    let later = m.send(1, r#"{"body":"c","delayMs":3600000}"#).await;
    m.view(2, "/groups/default/failed").await;
    // The retried, the failed and the scheduled message.
    let page = m.view(1 + 2 + 1, "/groups/default/pending").await;
    assert_eq!(page["messages"].as_array().unwrap().len(), 3, "{page}");
    m.view(2, &format!("/messages/{big}")).await;
    let none = format!("{JOBS}/messages/none");
    m.refused("message_not_found", "GET", &none).await;

    // A republish reads the message and writes it again.
    m.post(2 + 2, ":republish", &ids(&[&big, "none"])).await;
    let taken = m.claim(1 + 2, "").await;
    let settles = [settle(&taken[0], "ack"), settle(&taken[1], "discard")];
    let settling = format!(r#"{{"settle":[{}]}}"#, settles.join(","));
    assert!(m.claim(1 + 2, &settling).await.is_empty());

    // A cancel.
    m.post(1, ":cancel", &ids(&[&later])).await;
    m.post(0, ":cancel", &ids(&[&later])).await;
    let untaken = m.send(1, &message("d")).await;
    m.post(0, ":cancel", &ids(&[&untaken])).await;
    assert!(m.claim(1, "").await.is_empty());
    assert!(m.claim(0, "").await.is_empty());

    // The failed message: a redrive writes no message, a discard ends one.
    m.post(0, "/groups/default:redrive", &ids(&[&big])).await;
    let taken = m.claim(2, "").await;
    m.settle(0, &[settle(&taken[0], "fail")]).await;
    m.post(2, "/groups/default:discard", &ids(&[&big])).await;
    m.post(0, "/groups/default:pause", "").await;
    m.post(0, "/groups/default:resume", "").await;
    engine_shutdown(&m.state).await;
}

/// The queue's engine and storage hash.
async fn queue_of(state: &State, name: &str) -> (Engine, [u8; 16]) {
    let project = crate::tenant::ProjectId::new(PROJECT).unwrap();
    let desc = state.registry.get(&project.stream_ref(name)).await;
    let segment = desc.unwrap().unwrap().resolve_segment("");
    let adoption = crate::shard_directory::Adoption::Internal;
    let engine = state.shards.resolve(&segment.shard_route, adoption).await;
    (engine.unwrap(), segment.identity)
}

/// Every message of the queue is past its retention and the failed ones past
/// theirs, and its sweep is due: its stored rows say so, as they would then.
async fn expire(engine: &Engine, hash: [u8; 16]) {
    use crate::native_queue::{keys, rows::StateRow};
    let raw = engine.db.get(keys::state(&hash)).await.unwrap().unwrap();
    let mut state = StateRow::decode(&raw).unwrap();
    let (now, days) = (crate::shard::now_ms(), 40 * 86_400_000);
    let mut batch = slatedb::WriteBatch::new();
    if let Some(at) = state.roster_at.replace(now) {
        batch.delete(keys::roster(at, &hash));
    }
    state.clock = now + days;
    state.lane_expire_at = now;
    batch.put(keys::roster(now, &hash), []);
    batch.put(keys::state(&hash), state.encode());
    engine.db.write(batch).await.unwrap();
    engine.clear_hot_native();
}

/// The project's usage once the ledger holds `ops` queue operations for it.
async fn billed(state: &State, addr: std::net::SocketAddr, ops: u64) -> Value {
    for _ in 0..300 {
        crate::billing::drain_once(state).await.unwrap();
        state.billing.reads().seal_if_aged(0);
        crate::billing::drain_once(state).await.unwrap();
        roll_up(state).await;
        let usage = container_usage(addr, PROJECT).await;
        if usage["queueOperations"].as_u64().unwrap() >= ops {
            return usage;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!(
        "the bill never reached {ops}: {}",
        container_usage(addr, PROJECT).await
    );
}

/// **A queue's bill is its queue operations, those of its expiry included.** A
/// process sends three messages of two sizes and a duplicate, and fails one.
/// The next one over the same store never serves a request of the queue: its
/// sweeper ends the two unread messages and the failed one, and the project is
/// billed for them, found by the digest the queue's rows hold. The usage
/// answer has the exact operations and no ingest, no read and no storage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_queues_bill_is_its_operations_and_its_expiry_is_billed_too() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let store = mem();
    let (state, addr) = http_rig(store.clone()).await;
    let mut m = Metered {
        state,
        addr,
        total: 0,
    };
    m.counts(0, "PUT", JOBS, "").await;
    let keyed = r#"{"body":"failed","dedupKey":"k"}"#;
    m.send(1, keyed).await;
    m.send(0, keyed).await;
    let taken = m.claim(1, "").await;
    m.settle(0, &[settle(&taken[0], "fail")]).await;
    m.send(1, &message("unread")).await;
    m.send(2, &large()).await;
    m.state.billing.reads().seal_if_aged(0);
    crate::billing::drain_once(&m.state).await.unwrap();
    engine_shutdown(&m.state).await;

    let (state, addr) = http_rig_at(store, RigRuntime::incarnation(2)).await;
    let rollup = crate::rollup::UsageRollup::open(state.data_store.clone(), "", &state.config);
    install_rollup(&state, rollup.await.unwrap()).await;
    let usage = billed(&state, addr, m.total).await;
    assert_eq!(usage["queueOperations"], 5, "{usage}");
    let (engine, hash) = queue_of(&state, "jobs").await;
    expire(&engine, hash).await;
    let usage = billed(&state, addr, 5 + 1 + 1 + 2).await;
    assert_eq!(usage["queueOperations"], 5 + 1 + 1 + 2, "{usage}");
    for none in [
        "ingestPayloadBytes",
        "ingestRecords",
        "readPayloadBytes",
        "readRecords",
        "readOperations",
        "appendRequests",
        "ownedStoredBytesNow",
    ] {
        assert_eq!(usage[none], 0, "{none}: {usage}");
    }
    assert_eq!(usage["storageByteSeconds"], "0", "{usage}");
    engine_shutdown(&state).await;
}

/// The queue operations the open window holds, by container.
fn window(state: &State) -> Vec<(String, u64)> {
    let rows = state.billing.reads().snapshot_active();
    let row = |(id, delta): (crate::billing::BillingIdentity, RowDelta)| {
        (id.container_id, delta.queue_operations)
    };
    rows.into_iter().map(row).collect()
}

/// **A sweep's operations are billed once their project is known.** A project
/// this process metered nothing of is looked up in the catalog; while the store
/// fails, its operations stay noted and the drain does its other work. A
/// container the catalog does not have is given up, and a project found once is
/// remembered: no listing answers for it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn swept_operations_wait_for_the_store_that_names_their_project() {
    let (state, addr) = http_rig(mem()).await;
    let (status, _) = call(addr, "PUT", JOBS, "").await;
    assert_eq!(status, 201);
    let (engine, _) = queue_of(&state, "jobs").await;
    let [known, unknown] = [PROJECT, "proj-none"].map(crate::native_queue::keys::container_key);
    engine.swept_ops().note(known, 1);
    engine.swept_ops().note(known, 2);
    engine.swept_ops().note(unknown, 5);
    state.registry.fail_next_container_list();
    crate::billing::drain_once(&state).await.unwrap();
    assert_eq!(window(&state), []);
    assert_eq!(engine.swept_ops().containers().len(), 2, "noted still");
    crate::billing::drain_once(&state).await.unwrap();
    assert_eq!(window(&state), [(PROJECT.to_owned(), 3)]);
    assert!(engine.swept_ops().containers().is_empty());
    engine.swept_ops().note(known, 4);
    state.registry.fail_next_container_list();
    crate::billing::drain_once(&state).await.unwrap();
    assert_eq!(window(&state), [(PROJECT.to_owned(), 7)], "remembered");
    engine_shutdown(&state).await;
}

/// **A graceful stop bills the last sweeps.** What a sweep ended after the last
/// ordinary round reaches the ledger with the terminal one, whose seal does not
/// wait for the flush interval.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_graceful_stop_bills_what_the_last_sweeps_ended() {
    let _clock = crate::billing::billing_clock_lock().read().await;
    let rig = http_rig_build(mem(), RigRuntime::first(), HttpRigOptions::default()).await;
    let (state, addr) = (rig.state.clone(), rig.addr);
    let (status, _) = call(addr, "PUT", JOBS, "").await;
    assert_eq!(status, 201);
    super::billing_ledger_shard::adopt_the_ledger_shard(&state).await;
    crate::billing::spawn_telemetry(state.clone(), &rig.tasks);
    // The first round ends with the metrics emission; the next is seconds away.
    let first = async {
        while super::billing_controller::ops_metrics_records(&state).await != 1 {
            tokio::task::yield_now().await;
        }
    };
    let within = std::time::Duration::from_secs(5);
    tokio::time::timeout(within, first).await.unwrap();
    let (engine, _) = queue_of(&state, "jobs").await;
    let container = crate::native_queue::keys::container_key(PROJECT);
    engine.swept_ops().note(container, 3);
    let report = rig.tasks.shutdown(within).await;
    assert!(report.aborted.is_empty(), "{report:?}");
    let rollup = crate::rollup::UsageRollup::open(state.data_store.clone(), "", &state.config);
    install_rollup(&state, rollup.await.unwrap()).await;
    roll_up(&state).await;
    let (year, month) = crate::billing::utc_year_month(crate::shard::now_ms());
    let month = crate::billing::month_str(year, month);
    let row = state.rollup.get().unwrap().container_row(&month, PROJECT);
    assert_eq!(row.await.unwrap().unwrap_or_default().queue_operations, 3);
    rig.shutdown().await;
}

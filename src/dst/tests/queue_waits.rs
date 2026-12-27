#![cfg(test)]
//! Long-poll claims of a native queue through the real HTTP router
//! (docs/QUEUES-DESIGN.md §6.1): which parked claims an operation wakes, and
//! when a claim parked beside a scheduled message looks again. The claims the
//! committer runs are counted, since each one a wake sends there for nothing
//! costs the shard a turn.

use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::future::{BoxFuture, Either, select};
use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, StreamExt};
use serde_json::Value;

use super::fixture_http::{engine_shutdown, http_rig};
use super::fixture_requests::{PRISMA_KEY, preq};
use super::fixture_storage::mem;

type Addr = std::net::SocketAddr;
type State = Arc<crate::http::AppState>;
type Engine = Arc<crate::shard::ShardEngine>;

/// Time for every wake an operation caused to reach the committer.
const SETTLED: Duration = Duration::from_millis(400);

async fn ask(addr: Addr, method: &str, path: &str, body: &str) -> (u16, Value) {
    let key = [("streams-encryption-key", PRISMA_KEY)];
    let (status, _, raw) = preq(addr, method, path, &key, body.as_bytes()).await;
    (status, serde_json::from_slice(&raw).unwrap_or(Value::Null))
}

async fn served(addr: Addr, status: u16, method: &str, path: &str, body: &str) -> Value {
    let (got, answer) = ask(addr, method, path, body).await;
    assert_eq!(got, status, "{method} {path}: {answer}");
    answer
}

/// A rig with the queue `q`, and its engine.
async fn queue(config: &str) -> (State, Addr, Engine) {
    let (state, addr) = http_rig(mem()).await;
    served(addr, 201, "PUT", "/v1/queues/q", config).await;
    let project = crate::tenant::ProjectId::new("proj-test").unwrap();
    let desc = state.registry.get(&project.stream_ref("q")).await;
    let route = desc.unwrap().unwrap().resolve_segment("").shard_route;
    let adoption = crate::shard_directory::Adoption::Internal;
    let engine = state.shards.resolve(&route, adoption).await.unwrap();
    (state, addr, engine)
}

async fn send(addr: Addr, body: &str) {
    served(addr, 201, "POST", "/v1/queues/q/messages", body).await;
}

async fn send_n(addr: Addr, n: usize) {
    let messages = vec![r#"{"body":"m"}"#; n].join(",");
    let body = format!(r#"{{"messages":[{messages}]}}"#);
    served(addr, 201, "POST", "/v1/queues/q/messages:batch", &body).await;
}

/// One claim: its status, its messages' tokens, and when it was answered.
struct Answered {
    status: u16,
    tokens: Vec<String>,
    paused: bool,
    at: Instant,
}

async fn claim(addr: Addr, max: usize, wait_ms: u64) -> Answered {
    let path = "/v1/queues/q/groups/default:claim";
    let body = format!(r#"{{"max":{max},"leaseMs":60000,"waitMs":{wait_ms}}}"#);
    let (status, answer) = ask(addr, "POST", path, &body).await;
    let tokens = answer["messages"].as_array().into_iter().flatten();
    Answered {
        status,
        tokens: tokens
            .map(|m| m["token"].as_str().unwrap().to_owned())
            .collect(),
        paused: answer["paused"] == Value::Bool(true),
        at: Instant::now(),
    }
}

async fn settle(addr: Addr, token: &str, op: &str) {
    let path = "/v1/queues/q/groups/default:settle";
    let body = format!(r#"{{"ops":[{{"token":"{token}",{op}}}]}}"#);
    let answer = served(addr, 200, "POST", path, &body).await;
    assert_eq!(answer["results"][0]["outcome"], "ok", "{answer}");
}

/// Claims waiting side by side, and the answers those that ended gave.
struct Consumers {
    waiting: FuturesUnordered<BoxFuture<'static, Answered>>,
    answers: Vec<Answered>,
}

impl Consumers {
    /// `n` claims of at most `max` messages each, parked, for up to 25 s.
    async fn parked(state: &State, addr: Addr, n: usize, max: usize) -> Self {
        Self::parked_beside(state, addr, (n, max), 0).await
    }

    /// The same beside `others` claims already parked.
    async fn parked_beside(
        state: &State,
        addr: Addr,
        (n, max): (usize, usize),
        others: usize,
    ) -> Self {
        let claims = (0..n).map(|_| claim(addr, max, 25_000).boxed());
        let mut consumers = Self {
            waiting: claims.collect(),
            answers: Vec::new(),
        };
        let parked = i64::try_from(n + others).unwrap();
        consumers.beside(until_parked(state, parked)).await;
        consumers
    }

    /// Run `act` while the claims wait.
    async fn beside<T>(&mut self, act: impl Future<Output = T>) -> T {
        let mut act = Box::pin(act);
        while !self.waiting.is_empty() {
            match select(&mut act, self.waiting.next()).await {
                Either::Left((done, _)) => return done,
                Either::Right((answer, _)) => self.answers.extend(answer),
            }
        }
        act.await
    }

    /// The claims the committer ran while `act` and its wakes did.
    async fn claims_during(&mut self, engine: &Engine, act: impl Future<Output = ()>) -> u64 {
        let before = engine.queue_claims_for_tests();
        let settled = async {
            act.await;
            tokio::time::sleep(SETTLED).await;
        };
        self.beside(settled).await;
        engine.queue_claims_for_tests() - before
    }

    /// Every claim's answer, once all have one.
    async fn all(mut self) -> Vec<Answered> {
        while let Some(answer) = self.waiting.next().await {
            self.answers.push(answer);
        }
        self.answers
    }
}

/// Until `n` claims are parked, at most 10 s.
async fn until_parked(state: &State, n: i64) {
    let wait = async {
        while state.admission.parked() != n {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let waited = tokio::time::timeout(Duration::from_secs(10), wait).await;
    assert!(waited.is_ok(), "{} of {n} parked", state.admission.parked());
}

/// **One message wakes one claim.** With 16 claims parked on a queue, a send
/// of one message sends one of them back to the committer, and a batch of five
/// sends five, or up to four more when a claim's group leaves some to the ones
/// already on their way; an ack of a queue with room wakes none, since it makes
/// nothing due. Before: every send and every settle woke all of them. A close then
/// answers the ten left at once, whose waits had 20 s to go.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_send_wakes_a_claim_a_message_and_an_ack_wakes_none() {
    let (state, addr, engine) = queue("").await;
    let mut consumers = Consumers::parked(&state, addr, 16, 1).await;
    assert_eq!(engine.queue_claims_for_tests(), 16);
    let one = send_n(addr, 1);
    let woken = consumers.claims_during(&engine, one).await;
    assert_eq!(woken, 1, "claims woken by one message");
    let five = send_n(addr, 5);
    let woken = consumers.claims_during(&engine, five).await;
    let five = 5..=9;
    assert!(
        five.contains(&woken),
        "{woken} claims woken by five messages"
    );
    let taken = consumers.answers.iter().flat_map(|a| &a.tokens);
    let tokens: Vec<String> = taken.cloned().collect();
    assert_eq!(tokens.len(), 6, "each woken claim took its message");
    let acks = async {
        for token in &tokens {
            settle(addr, token, r#""op":"ack""#).await;
        }
    };
    let woken = consumers.claims_during(&engine, acks).await;
    assert_eq!(woken, 0, "claims woken by six acks");

    let closed = Instant::now();
    engine.begin_close();
    let answers = consumers.all().await;
    assert_eq!(answers.len(), 16);
    for answer in &answers[6..] {
        assert_eq!((answer.status, answer.tokens.len()), (503, 0));
        let after = answer.at.duration_since(closed);
        assert!(after < Duration::from_secs(1), "answered {after:?} after");
    }
    engine_shutdown(&state).await;
}

/// A batch larger than a claim takes reaches every parked claim that can
/// take part of it: 30 messages and three claims of ten each, all answered with
/// ten, without waiting for another send.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_batch_reaches_every_claim_that_can_take_part_of_it() {
    let (state, addr, _engine) = queue("").await;
    let mut consumers = Consumers::parked(&state, addr, 3, 10).await;
    let sent = Instant::now();
    consumers.beside(send_n(addr, 30)).await;
    for answer in consumers.all().await {
        assert_eq!(answer.tokens.len(), 10);
        assert!(answer.at.duration_since(sent) < Duration::from_secs(2));
    }
    engine_shutdown(&state).await;
}

/// How long after `at` (Unix ms) a claim was answered.
fn late_by(answer: &Answered, at: i64) -> i64 {
    let ago = i64::try_from(answer.at.elapsed().as_millis()).unwrap();
    crate::shard::now_ms() - ago - at
}

/// **A parked claim is answered when a message falls due**, not at its next
/// look: a message scheduled 400 ms ahead, sent before the claim parks and
/// after, and one another consumer retried with a 400 ms delay, each reach the
/// parked claim within half a second of their time. Before: a parked claim
/// looked again after 5 s unless something else woke it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_parked_claim_takes_a_message_when_it_falls_due() {
    let (state, addr, _engine) = queue("").await;
    let due_in = |ms: i64| crate::shard::now_ms() + ms;
    let scheduled = |at: i64| format!(r#"{{"body":"m","deliverAt":{at}}}"#);
    let mut late = Vec::new();

    let at = due_in(400);
    send(addr, &scheduled(at)).await;
    let answer = claim(addr, 1, 10_000).await;
    late.push(("sent before it parked", late_by(&answer, at)));

    let mut consumers = Consumers::parked(&state, addr, 1, 1).await;
    let at = due_in(400);
    consumers.beside(send(addr, &scheduled(at))).await;
    let answer = consumers.all().await.remove(0);
    late.push(("sent while it was parked", late_by(&answer, at)));

    let mut consumers = Consumers::parked(&state, addr, 1, 1).await;
    let retry = settle(addr, &answer.tokens[0], r#""op":"retry","delayMs":400"#);
    consumers.beside(retry).await;
    let at = due_in(400);
    late.push(("retried", late_by(&consumers.all().await[0], at)));

    for (case, ms) in &late {
        assert!((-100..500).contains(ms), "{case}: {ms} ms late; {late:?}");
    }
    engine_shutdown(&state).await;
}

/// The claim that knew when the next message falls due may leave before it
/// does: another parked claim, which was told nothing, then waits for that
/// time in its place. The first claim parks for 600 ms and is woken by a send
/// scheduled 1.2 s ahead; it leaves empty, and the second still takes the
/// message at its time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_claim_that_leaves_hands_the_next_due_time_on() {
    let (state, addr, _engine) = queue("").await;
    let second = async {
        until_parked(&state, 1).await;
        let mut second = Consumers::parked_beside(&state, addr, (1, 1), 1).await;
        let at = crate::shard::now_ms() + 1_200;
        let later = format!(r#"{{"body":"m","deliverAt":{at}}}"#);
        second.beside(send(addr, &later)).await;
        (second.all().await.remove(0), at)
    };
    let first = claim(addr, 1, 600);
    let (first, (second, at)) = futures_util::future::join(first, second).await;
    assert!(
        first.tokens.is_empty(),
        "it left before the message was due"
    );
    assert_eq!(second.tokens.len(), 1);
    let late = late_by(&second, at);
    assert!((-100..500).contains(&late), "{late} ms late");
    engine_shutdown(&state).await;
}

/// At `maxInFlight` a settle that ends a lease makes room for one more: it
/// wakes one of the parked claims, not every one. And a pause answers each
/// parked claim at once, `paused`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn an_ack_at_max_in_flight_wakes_one_claim_and_a_pause_all() {
    let (state, addr, engine) = queue(r#"{"group":{"maxInFlight":1}}"#).await;
    send_n(addr, 2).await;
    let held = claim(addr, 1, 0).await;
    let mut consumers = Consumers::parked(&state, addr, 8, 1).await;
    let ack = settle(addr, &held.tokens[0], r#""op":"ack""#);
    let woken = consumers.claims_during(&engine, ack).await;
    assert_eq!(woken, 1, "claims woken by one freed lease");
    let paused = Instant::now();
    let pause = "/v1/queues/q/groups/default:pause";
    consumers.beside(served(addr, 200, "POST", pause, "")).await;
    let answers = consumers.all().await;
    let taken: usize = answers.iter().map(|a| a.tokens.len()).sum();
    assert_eq!((taken, answers.iter().filter(|a| a.paused).count()), (1, 7));
    let last = answers.iter().map(|a| a.at).max().unwrap();
    assert!(last.duration_since(paused) < Duration::from_secs(1));
    engine_shutdown(&state).await;
}

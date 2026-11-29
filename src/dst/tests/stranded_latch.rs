#![cfg(test)]
//! What a page no seal looks at costs the instance (GATE-DECISION-s22-join-2026-11-20 Addenda 89
//! and 90). One append racing a seal's release used to leave its page outside the sealer's set; a
//! quiet engine then carried its bytes with no progress for ever. The engine's stall is read from
//! the wall clock (`shard::now_ms`), so these advance it the only way a test can: the stranded
//! engine's progress stamp is set that far back, its bytes as the race left them.
//! - (a) Alone, after 900 s the instance's latch refuses an append to another shard, by its own
//!   answer (`503 maintenance_backpressure`, "absorb lag").
//! - (b) Beside a healthy peer, after 120 s the lag move hands the stranded shard to the peer.
//!
//! With the fix the race leaves the page held, the schedule's seal takes it, and neither happens.

use super::billing_closure_debts::{JSON, stored};
use super::fixture_http::{HttpRig, HttpRigOptions, cold_sealer, engine_shutdown, http_rig_build};
use super::fixture_requests::hreq;
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;
use crate::shard::ShardEngine;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, path::Path};
use std::sync::Arc;
use std::time::Duration;

/// How long a fleet step may take: several 2 s ticks.
const BOUND: Duration = Duration::from_secs(20);

/// A rig over the leaves `0` and `1` whose sealers seal only when asked, its fleet over `fleet`
/// started when there is one.
async fn rig(
    data: &Arc<dyn ObjectStore>,
    fleet: Option<Arc<dyn ObjectStore>>,
    name: &str,
    n: u64,
) -> HttpRig {
    let fleeted = fleet.is_some();
    let options = HttpRigOptions {
        fleet_store: fleet,
        instance: Some(name.to_string()),
        cli: |cli| {
            cli.scale_in_secs = 3_600;
            cli.fleet_max = 1;
        },
        // Count balance stays out (a booted instance waits a whole cooldown); the lag move has made no
        // move yet, so it is cooled.
        fleet: |fleet| fleet.rebalance_move_cooldown_secs = 3_600,
        seal: Some(cold_sealer),
        prefixes: vec!["0".into(), "1".into()],
        ..Default::default()
    };
    let rig = http_rig_build(data.clone(), RigRuntime::incarnation(n), options).await;
    if fleeted {
        assert!(crate::fleet::start_configured(
            rig.state.clone(),
            &rig.tasks
        ));
    }
    rig
}

/// A stream through `rig` on the leaf `leaf`, its engine and its hash.
async fn stream_on(rig: &HttpRig, leaf: &str) -> (String, Arc<ShardEngine>, [u8; 16]) {
    let name = created_on(rig, leaf).await;
    let desc = stored(&rig.state, &rig.state.deployment.raw_adapter_sref(&name)).await;
    let seg = desc.resolve_segment("");
    let engine = super::billing_closure_debts::engine_of(&rig.state, &desc, 0).await;
    (name, engine, seg.identity)
}

/// The first `a90-<n>` created through `rig` whose route the cell gives to `leaf`; a name whose
/// shard another member owns is refused (`409 not_ring_owner`) and skipped.
async fn created_on(rig: &HttpRig, leaf: &str) -> String {
    for n in 1..400 {
        let name = format!("a90-{n}");
        let (status, _, body) =
            hreq(rig.addr, "PUT", &format!("/v1/stream/{name}"), &[JSON], b"").await;
        if status == 409 && String::from_utf8_lossy(&body).contains("not_ring_owner") {
            continue;
        }
        assert!(status == 201 || status == 200, "create {name}: {status}");
        let desc = stored(&rig.state, &rig.state.deployment.raw_adapter_sref(&name)).await;
        if rig
            .state
            .shards
            .prefix_for(&desc.resolve_segment("").shard_route)
            == leaf
        {
            return name;
        }
    }
    panic!("no stream lands in {leaf}");
}

async fn append(rig: &HttpRig, name: &str, n: u32) -> (u16, String) {
    let body = format!(r#"[{{"n":{n}}}]"#);
    let (status, _, answer) = hreq(
        rig.addr,
        "POST",
        &format!("/v1/stream/{name}"),
        &[JSON],
        body.as_bytes(),
    )
    .await;
    (status, String::from_utf8_lossy(&answer).into_owned())
}

/// The race on `name`'s engine: an append sealed, a second append's write held between its write
/// and its publication while the seal's release runs, then the one seal the schedule asks for.
/// Returns the pages that seal took.
async fn strand(rig: &HttpRig, name: &str, engine: &Arc<ShardEngine>, hash: [u8; 16]) -> u64 {
    assert_eq!(append(rig, name, 0).await.0, 204);
    let first = engine
        .seal_once(crate::shard::seal::Trigger::Requested)
        .await
        .unwrap();
    assert_eq!(first.pages, 1, "the first page sealed");
    let pause = engine.pause_written_for_tests();
    let release = async {
        pause.entered().await;
        engine.release_sealed_for_tests(&hash);
        pause.release();
    };
    let ((status, _), ()) = tokio::join!(append(rig, name, 1), release);
    assert_eq!(status, 204);
    engine
        .seal_once(crate::shard::seal::Trigger::Requested)
        .await
        .unwrap()
        .pages
}

/// Age `engine`'s progress stamp by `secs` (`ShardEngine::age_progress_for_tests`, Addendum 92):
/// the stall a quiet engine carrying its bytes reaches after `secs`. One with nothing unabsorbed
/// reports no stall however old its stamp.
fn age(engine: &ShardEngine, secs: i64) {
    engine.age_progress_for_tests(secs);
    let m = engine.maintenance_snapshot();
    if m.unabsorbed_frame_bytes == 0 {
        assert_eq!(
            m.no_progress_secs(crate::shard::now_ms()),
            0,
            "a shard with nothing unabsorbed reports no lag, however old its stamp"
        );
    }
}

/// The lag move's own lines (`rebalancer: moving shard ..` / `.. moved shard ..`), printed as
/// `A90_LINE <line>` and kept, once this test's layer is the process's subscriber (it is when the
/// test runs alone, `--exact`; in a suite another test may have installed one first, and the
/// ownership check below still holds).
struct MoveLines(Arc<std::sync::Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for MoveLines {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let mut message = Message(String::new());
        event.record(&mut message);
        if message.0.starts_with("rebalancer: mov") {
            eprintln!("A90_LINE {}", message.0);
            if let Ok(mut lines) = self.0.lock() {
                lines.push(message.0);
            }
        }
    }
}

/// An event's `message` field.
struct Message(String);

impl tracing::field::Visit for Message {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

/// Install `MoveLines` as the process's subscriber; its lines, or `None` when another test of the
/// process installed one first.
fn move_lines() -> Option<Arc<std::sync::Mutex<Vec<String>>>> {
    use tracing_subscriber::layer::SubscriberExt;
    let lines = Arc::new(std::sync::Mutex::new(Vec::new()));
    let layer = MoveLines(lines.clone());
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(layer))
        .is_ok()
        .then_some(lines)
}

/// **(a) A stranded page on a quiet engine, after 900 s, refuses another shard's append** — the
/// instance latch's own answer — on the tree with the defect; with the fix, the schedule's seal
/// takes the page and the append is admitted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_page_no_seal_takes_never_latches_the_instance() {
    let data = mem();
    let rig = rig(&data, None, "streams-1", 0).await;
    let (stranded_on, engine, hash) = stream_on(&rig, "0").await;
    let (other, _, _) = stream_on(&rig, "1").await;
    let sealed = strand(&rig, &stranded_on, &engine, hash).await;
    age(&engine, 901);
    let limits = crate::backpressure::Limits::from_config(&rig.state.config.admission);
    let snapshot = crate::backpressure::snapshot(&rig.state.shards);
    // The sampler's own step (`bootstrap::rss`, every 2 s).
    rig.state.admission.apply_maintenance(&snapshot, &limits);
    let (status, answer) = append(&rig, &other, 2).await;
    assert!(
        status == 204,
        "an append to shard 1 was refused for shard 0's unsealed page: {status} {answer}; the seal after the race took {sealed} pages, shard 0 holds {} B with {} s of no progress (latch {} s)",
        engine.maintenance_snapshot().unabsorbed_frame_bytes,
        snapshot.absorb_lag_secs,
        limits.absorb_lag_secs
    );
    drop(engine);
    engine_shutdown(&rig.state).await;
}

/// Publish desired.json with `count` at `epoch`, as another member's tick would.
async fn desired(fleet: &Arc<dyn ObjectStore>, count: u64, epoch: u64) {
    let body = format!(r#"{{"count":{count},"epoch":{epoch},"reason":"test","computed_at_ms":0}}"#);
    fleet
        .put(&Path::from("fleet/desired.json"), PutPayload::from(body))
        .await
        .unwrap();
}

/// **(b) Beside a healthy peer, a stranded page's stall moves its shard** — the lag move after
/// 120 s, after its two ticks, on the tree with the defect; with the fix, nothing moves in the
/// six ticks after.
/// Two members over `0` and `1`, both `streams-2`'s by the ring; `streams-1` holds nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_page_no_seal_takes_never_moves_its_shard() {
    let lines = move_lines();
    let (data, fleet) = (mem(), mem());
    desired(&fleet, 2, 1).await;
    let peer = rig(&data, Some(fleet.clone()), "streams-1", 0).await;
    let home = rig(&data, Some(fleet.clone()), "streams-2", 1).await;
    super::fixture_members::settled(&fleet, &[&peer, &home], BOUND * 2).await;
    let owner = |leaf: &str| peer.state.ownership.effective_owner(leaf);
    assert_eq!(owner("0").as_deref(), Some("streams-2"), "0's ring home");
    let (name, engine, hash) = stream_on(&home, "0").await;
    let sealed = strand(&home, &name, &engine, hash).await;
    age(&engine, 120);
    let t0 = tokio::time::Instant::now();
    while t0.elapsed() < Duration::from_secs(12) {
        assert_eq!(
            owner("0").as_deref(),
            Some("streams-2"),
            "shard 0 moved for its unsealed page: the seal after the race took {sealed} pages, it holds {} B with {} s of no progress; the lag move's lines {:?}",
            engine.maintenance_snapshot().unabsorbed_frame_bytes,
            home.state.shards.stall_max_secs(),
            lines
                .as_ref()
                .map(|l| l.lock().map(|l| l.clone()).unwrap_or_default())
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    drop(engine);
    for rig in [peer, home] {
        let report = rig.tasks.shutdown(Duration::from_secs(3)).await;
        assert!(report.aborted.is_empty(), "{report:?}");
        engine_shutdown(&rig.state).await;
    }
}

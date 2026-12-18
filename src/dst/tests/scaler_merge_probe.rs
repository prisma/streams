#![cfg(test)]
//! The merge heat probe across servers (A5, `scaler3::merge_probe`): a
//! merge is proposed by the owner of the pair's low segment and decided
//! from each segment's heat at its own owner. Two instances over one
//! store, as `segment_lanes`: a split's low child stays `inst-a`'s and its
//! high child is `inst-b`'s.

use super::fixture_failpoints::gap_lock;
use super::fixture_requests::create_json_stream;
use super::segment_lanes::{Pair, pair, ring, split_key_away, stored};
use crate::application::read_remote::InternalTarget;
use crate::registry::StreamDesc;
use crate::scaler3::controller::{Controller, Decision, PassReport};
use std::time::Duration;

type State = std::sync::Arc<crate::http::AppState>;

/// One controller pass over `work` on `state`, supervised as the scaler
/// loop's pass is.
async fn one_pass(state: &State, work: Decision) -> PassReport {
    let mut controller = Controller::new(state.topology_service(), state.runtime.ops.clone(), 0);
    controller.enqueue(work);
    let (send, receive) = tokio::sync::oneshot::channel();
    let tasks = crate::tasks::TaskSupervisor::new();
    let pass = move |cancel| async move {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        send.send(controller.pass(&cancel, deadline).await).ok();
        crate::tasks::TaskResult::Done
    };
    tasks
        .spawn("scaler-pass", crate::tasks::Policy::Critical, pass)
        .unwrap();
    let report = receive.await.unwrap();
    let stopped = tasks.shutdown(Duration::from_millis(300)).await;
    assert!(stopped.aborted.is_empty(), "{stopped:?}");
    report
}

/// The live segments of stream `name`.
async fn live(state: &State, name: &str) -> Vec<u32> {
    let desc = stored(state, name).await;
    let map = desc.segments.as_ref().unwrap();
    let mut live: Vec<u32> = map.live().map(|segment| segment.seg_id).collect();
    live.sort_unstable();
    live
}

/// Stream `name` split onto both instances, its low child cold on
/// `inst-a` for the merge patience: one small append sketched, then
/// evaluations past the patience.
async fn split_and_cooled(pair: &Pair, name: &str) -> StreamDesc {
    create_json_stream(pair.a.addr, name).await;
    ring(pair, name);
    split_key_away(pair, name, "kh").await;
    let desc = stored(&pair.a.state, name).await;
    let low = desc.resolve_segment(&low_key());
    assert_eq!(low.seg_id, 1);
    let scaler = &pair.a.state.runtime.scaler;
    scaler.note_append(&desc, &low, 1, 1);
    for _ in 0..64 {
        let _ = scaler.evaluate();
    }
    let heat = scaler.heat(&desc.sref(), &desc.stream_epoch, 1);
    assert!(
        heat.cold,
        "the low child is cold for the patience: {heat:?}"
    );
    desc
}

/// A routing key below `kh`: in the low child of a split at `kh`.
fn low_key() -> String {
    let high = StreamDesc::key_point("kh");
    let found = (0u32..)
        .map(|n| format!("l{n}"))
        .find(|k| StreamDesc::key_point(k) < high);
    found.unwrap()
}

/// What `addr` answers when asked for segment `seg_id`'s heat: its status
/// and body.
async fn asked(addr: std::net::SocketAddr, desc: &StreamDesc, seg_id: u32) -> (u16, String) {
    let target = InternalTarget::of(desc, seg_id).unwrap();
    let url = format!("http://{addr}/v1/internal/segment-heat/{}", desc.name);
    let mut request = crate::peer::client()
        .post(url)
        .bearer_auth("dst-internal-token");
    for (name, value) in target.headers() {
        request = request.header(name, value);
    }
    let response = request.send().await.unwrap();
    let status = response.status().as_u16();
    (status, response.text().await.unwrap())
}

/// A cold segment is not merged with a sibling that is hot on another
/// server: the proposer asks the sibling's owner, which says so. With the
/// sibling idle there, the pair merges.
///
/// Red while the pair was chosen by age alone: the hot sibling was merged
/// (`PassReport { attempted: 1, completed: 1, .. } left: (1, 1) right: (1, 0)`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_hot_sibling_on_another_server_is_never_merged_and_an_idle_one_is() {
    let _l = gap_lock().lock().await;
    let pair = pair().await;
    // The controller ages segments on the rig's clock; their creation is
    // stamped in real time. Put the rigs' clocks past it.
    for rig in [&pair.a, &pair.b] {
        rig.clock.jump_wall(crate::shard::now_ms() + 60_000);
    }
    let desc = split_and_cooled(&pair, "heat").await;
    // The high child takes heavy traffic at its owner.
    let high = desc.resolve_segment("kh");
    assert_eq!(high.seg_id, 2);
    let theirs = &pair.b.state.runtime.scaler;
    theirs.note_append(&desc, &high, 600_000_000_000, 1);
    let merge = Decision::Merge(desc.sref(), desc.stream_epoch.clone());
    let report = one_pass(&pair.a.state, merge.clone()).await;
    assert_eq!((report.attempted, report.completed), (1, 0), "{report:?}");
    assert_eq!(
        live(&pair.a.state, "heat").await,
        [1, 2],
        "the hot sibling stays"
    );

    // Each segment's heat is its owner's to answer: the other instance
    // names the owner and answers nothing.
    let (status, body) = asked(pair.b.addr, &desc, 2).await;
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"cold\":false"), "{body}");
    let (status, body) = asked(pair.b.addr, &desc, 1).await;
    assert_eq!(status, 409, "the low child's shard is inst-a's: {body}");
    assert!(body.contains("not_ring_owner"), "{body}");

    // A stream whose high child took nothing on its owner: both are cold,
    // and the pair merges into one live segment.
    let idle = split_and_cooled(&pair, "idle").await;
    let merge = Decision::Merge(idle.sref(), idle.stream_epoch.clone());
    let report = one_pass(&pair.a.state, merge).await;
    assert_eq!((report.attempted, report.completed), (1, 1), "{report:?}");
    assert_eq!(live(&pair.a.state, "idle").await, [3]);

    // The other instance does not propose a pair whose low segment is not
    // its own: one instance proposes a given merge.
    let again = split_and_cooled(&pair, "theirs").await;
    let merge = Decision::Merge(again.sref(), again.stream_epoch.clone());
    // It reads the split map, not a descriptor it cached before the split.
    pair.b.state.registry.invalidate(&again.sref());
    assert_eq!(live(&pair.b.state, "theirs").await, [1, 2]);
    let report = one_pass(&pair.b.state, merge).await;
    assert_eq!((report.attempted, report.completed), (1, 0), "{report:?}");
    assert_eq!(live(&pair.a.state, "theirs").await, [1, 2]);
    pair.a.shutdown().await;
    pair.b.shutdown().await;
}

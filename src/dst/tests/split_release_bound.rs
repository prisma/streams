#![cfg(test)]
//! **A paced release's deadline and its places** (#261 amendment E-pace, to be ratified;
//! GATE-DECISION-s22-join-2026-11-20 Addendum 150 and Fable's notes after it).
//!
//! - **(iv) The deadline:** with the instance's headroom (or every place) withheld for the whole
//!   window, a split's or a merge's held appends wait at the pace until the earlier of the release
//!   plus 1 s and the park plus 2 s, then all go: the pace never adds to a held request's wait
//!   beyond 2 s from the park. A pile reaching its pace already past that goes at once.
//! - **The places:** a released append returns its place when it is answered, and when its client
//!   went away. (v), the wake by a request dropped mid-flight, is pinned in `split_release_hold`.
//!
//! At an in-flight cap of 64: 16 places, a line of 48.

use super::billing_closure_debts::JSON;
use super::fixture_requests::hreq;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

/// The in-flight cap: 16 places, a line of 48.
const CAP: i64 = 64;
/// The held appends.
const PILE: usize = 30;
/// The shard directory's reopen holdoff after a retirement (`sharddir::HOLDOFF_BASE`): a merge
/// product whose prefix a split retired less than this ago opens only when it has passed.
const REOPEN_HOLDOFF: Duration = Duration::from_millis(3_100);
/// How long a test waits for its pile to be answered: a pace with no deadline never answers it.
const ANSWERED_WITHIN: Duration = Duration::from_secs(10);
/// What a held append's own commit may add past its deadline (a group on the memory store).
const COMMIT: Duration = Duration::from_millis(250);

type State = Arc<crate::http::AppState>;
type Addr = std::net::SocketAddr;

/// `PILE` appends to `streams` in turn, each answered: its status and when.
async fn pile(addr: Addr, streams: &[String]) -> Vec<(u16, Instant)> {
    let sends = (0..PILE).map(|k| {
        let path = format!("/v1/stream/{}", streams[k % streams.len()]);
        async move {
            let body = format!(r#"[{{"n":{k}}}]"#);
            let (status, _, _) = hreq(addr, "POST", &path, &[JSON], body.as_bytes()).await;
            (status, Instant::now())
        }
    });
    futures_util::future::join_all(sends).await
}

/// Waits, at most 2 s, until `n` requests wait on the barrier (each holds a waiting place).
async fn parked(state: &State, n: i64) {
    let began = Instant::now();
    while state.admission.waiting_places() < n {
        assert!(
            began.elapsed() < Duration::from_secs(2),
            "{n} appends park on the barrier"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// The paced counts of the engines `prefixes` once their paces ended: released, placed,
/// bounded, summed.
async fn paced(state: &State, prefixes: &[&str]) -> [u64; 3] {
    let began = Instant::now();
    loop {
        let reported: Vec<Option<[u64; 6]>> = prefixes
            .iter()
            .map(|p| {
                state
                    .shards
                    .open(p)
                    .and_then(|e| e.gc_state().gate.release.reported())
            })
            .collect();
        if reported.iter().all(Option::is_some) {
            let flat = reported.into_iter().flatten();
            return flat.fold([0; 3], |sum, c| {
                [sum[0] + c[0], sum[1] + c[1], sum[2] + c[2]]
            });
        }
        assert!(
            began.elapsed() < Duration::from_secs(5),
            "the paces end: {reported:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The held appends' answers with the headroom withheld: every one acked, all of them at the bound,
/// and none later than 2 s after the park plus its commit (the pace never adds to a held request's
/// wait beyond 2 s from the park).
fn at_the_deadline(answers: &[(u16, Instant)], parked: Instant, counts: [u64; 3]) {
    let latest = answers
        .iter()
        .map(|a| a.1.duration_since(parked))
        .max()
        .unwrap();
    println!(
        "PACE_BOUND latest {latest:?} after the park; paced [released, placed, bounded] {counts:?}"
    );
    assert!(
        answers.iter().all(|a| a.0 == 204),
        "every held append acked: {answers:?}"
    );
    assert!(
        latest <= Duration::from_secs(2) + COMMIT,
        "the pace added to a held request's wait beyond 2 s from the park: {latest:?}"
    );
    let pile = u64::try_from(PILE).unwrap();
    assert_eq!(
        counts,
        [pile, 0, pile],
        "with no headroom the whole pile went at the bound"
    );
}

/// What a test withholds from a split's release for its whole window.
#[derive(Clone, Copy)]
enum Withheld {
    /// The headroom: the judged count held over the line.
    Headroom,
    /// Every release place, with headroom left (the deadline proceeds without a permit).
    Places,
}

/// A split of `00` with `PILE` appends held, let go once they parked, with `withheld` withheld
/// from the release: every held append answered by the deadline, all at the bound.
async fn split_withheld(withheld: Withheld) {
    let cell = super::fixture_split::cell().await;
    cell.state.admission.set_max_inflight(CAP);
    let (reached, reached_rx) = tokio::sync::oneshot::channel();
    let (go_tx, go) = tokio::sync::oneshot::channel();
    let gate = &cell.parent.gc_state().gate;
    gate.pause_at_park(crate::topology::gate::PausePoint { reached, go });
    let clock = cell.state.runtime.clock.clone();
    let split =
        crate::topology::split::split(&cell.state.shards, &cell.parent, "op-b", "inst-a", &*clock);
    let streams = [cell.low.clone(), cell.high.clone()];
    let places = cell.state.admission.release_places();
    let control = async {
        reached_rx.await.expect("the split parks");
        let at = Instant::now();
        let answers = pile(cell.addr, &streams);
        let withhold = async {
            parked(&cell.state, i64::try_from(PILE).unwrap()).await;
            let taken = withhold_from(&cell.state, withheld).await;
            assert!(go_tx.send(()).is_ok(), "the split waits for go");
            taken
        };
        let (answers, taken) = futures_util::future::join(answers, withhold).await;
        (at, answers, taken)
    };
    let (published, (at, answers, taken)) =
        tokio::time::timeout(ANSWERED_WITHIN, futures_util::future::join(split, control))
            .await
            .expect("the pile is answered within 10 s");
    published
        .map_err(|r| r.to_string())
        .expect("the split publishes");
    let counts = paced(&cell.state, &["000", "001"]).await;
    if matches!(withheld, Withheld::Headroom) {
        cell.state.admission.add_inflight_for_test(-CAP);
    }
    drop(taken);
    assert_eq!(
        places.available_permits(),
        usize::try_from(CAP / 4).unwrap(),
        "every place back"
    );
    at_the_deadline(&answers, at, counts);
    super::fixture_http::engine_shutdown(&cell.state).await;
}

/// `withheld`, withheld from `state`'s releases: the places taken, if those.
async fn withhold_from(
    state: &State,
    withheld: Withheld,
) -> Option<tokio::sync::OwnedSemaphorePermit> {
    match withheld {
        Withheld::Headroom => {
            state.admission.add_inflight_for_test(CAP);
            assert!(!state.admission.has_headroom(), "the headroom is withheld");
            None
        }
        Withheld::Places => {
            let all = u32::try_from(CAP / 4).unwrap();
            let taken = state
                .admission
                .release_places()
                .acquire_many_owned(all)
                .await;
            assert!(state.admission.has_headroom(), "headroom is left");
            Some(taken.expect("every place"))
        }
    }
}

/// **A split's held appends are answered within 2 s of the park with no headroom at all** (A150
/// (iv)).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn with_no_headroom_a_splits_pile_is_answered_within_2_s_of_the_park() {
    split_withheld(Withheld::Headroom).await;
}

/// **The deadline proceeds without a permit** (Fable's conditions after Addendum 150): with every
/// release place taken and headroom left, the pile waits for a place until the deadline, then
/// every held append goes without one, within 2 s of the park.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn with_no_place_free_a_splits_pile_proceeds_at_the_deadline_without_one() {
    split_withheld(Withheld::Places).await;
}

/// What a merge's release left: when both sources parked, the pile's answers, `00`'s paced counts
/// (all six), and when `00`'s pace began.
struct Merged {
    at: Instant,
    answers: Vec<(u16, Instant)>,
    counts: [u64; 6],
    began: Option<Instant>,
}

/// The merge of `000` and `001` into `00` with `PILE` appends held over both and the headroom
/// withheld, let go once they parked. With `wait_out_holdoff`, the merge starts only once the
/// directory's reopen holdoff on `00` (retired by the setup's split) has passed, so `00` opens at
/// once; without it, `00`'s open waits for the holdoff.
async fn merge_withheld(op_id: &str, wait_out_holdoff: bool) -> Merged {
    let rig = super::merge_k::rig().await;
    super::merge_k::split_00(&rig.state, &rig.parent).await;
    if wait_out_holdoff {
        tokio::time::sleep(REOPEN_HOLDOFF).await;
    }
    let halves = super::merge_k::halves_of_00(&rig.state).await;
    rig.state.admission.set_max_inflight(CAP);
    let (reached, reached_rx) = tokio::sync::oneshot::channel();
    let (go_tx, go) = tokio::sync::oneshot::channel();
    halves[0]
        .gc_state()
        .gate
        .pause_at_park(crate::topology::gate::PausePoint { reached, go });
    let clock = rig.state.runtime.clock.clone();
    let merge = crate::topology::merge::merge(
        &rig.state.shards,
        [&halves[0], &halves[1]],
        op_id,
        "inst-a",
        &*clock,
    );
    let streams = [rig.low.clone(), rig.high.clone()];
    let control = async {
        reached_rx.await.expect("the merge parks");
        let at = Instant::now();
        let answers = pile(rig.addr, &streams);
        let withheld = async {
            parked(&rig.state, i64::try_from(PILE).unwrap()).await;
            withhold_from(&rig.state, Withheld::Headroom).await;
            assert!(go_tx.send(()).is_ok(), "the merge waits for go");
        };
        let (answers, ()) = futures_util::future::join(answers, withheld).await;
        (at, answers)
    };
    let (merged, (at, answers)) =
        tokio::time::timeout(ANSWERED_WITHIN, futures_util::future::join(merge, control))
            .await
            .expect("the pile is answered within 10 s");
    merged
        .map_err(|r| format!("{r:?}"))
        .expect("the merge publishes");
    paced(&rig.state, &["00"]).await;
    let m = rig.state.shards.open("00").expect("00 is open");
    let counts = m
        .gc_state()
        .gate
        .release
        .reported()
        .expect("00's pace logged");
    let (began, _) = m.gc_state().gate.release.arrivals();
    rig.state.admission.add_inflight_for_test(-CAP);
    super::fixture_http::engine_shutdown(&rig.state).await;
    Merged {
        at,
        answers,
        counts,
        began,
    }
}

/// **A merge's held appends wait no longer than 2 s from the park with no headroom at all** (A150
/// (iv)): both sources' piles enter `00`'s one pace before the deadline, wait there for headroom
/// that never comes, and all go at its deadline (here the release plus 1 s, the earlier).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn with_no_headroom_a_merges_pile_waits_no_longer_than_2_s_from_the_park() {
    let run = merge_withheld("op-mb", true).await;
    assert!(
        run.counts[3] > 0,
        "the pile waited for headroom at the pace: {:?}",
        run.counts
    );
    at_the_deadline(
        &run.answers,
        run.at,
        [run.counts[0], run.counts[1], run.counts[2]],
    );
}

/// **A pile that reaches its pace past 2 s from its park goes at once** (the case the merge pin
/// first found; the note after Addendum 150). Started right after the setup's split, the merge's
/// product `00` opens only when the directory's reopen holdoff on `00` passes (3 s after that
/// split), so its pace begins, and both piles reach it, more than 2 s after the park. Every held
/// append is sent to the commit on arrival: none waits for headroom or a place, all count at the
/// bound, and each is answered within a commit of the pace's start.
///
/// **#249's two sides, and why these are served, not answered 503:** #249's 2 s runs from the
/// barrier's park to its release (`shard::transaction::barrier::park`).
/// - A barrier held past 2 s answers its held requests 503 `shard_splitting` (pin 1's fitted arm on
///   4bc929eaf: a 4,068 ms hold, 704 held appends answered 503); a leg counts those refusals beside
///   each split and merge, under the bar.
/// - A barrier released inside 2 s serves its held requests, and the new shard's open that follows,
///   through which the reroute waits, can take them past 2 s from the park: this case (the reopen
///   holdoff here; on a leg a slow open), and the merge pin's first 3.05 s run.
///
/// **So a held request can be served more than 2 s after its park,** whenever the pause plus the
/// new shard's open passes 2 s. The pace adds nothing to that wait; the hold is reported per leg
/// (A144, B6).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_pile_reaching_its_pace_past_2_s_from_its_park_goes_at_once() {
    let run = merge_withheld("op-mp", false).await;
    let began = run.began.expect("00's pace began");
    let late = began.duration_since(run.at);
    let last = run.answers.iter().map(|a| a.1).max().unwrap();
    println!(
        "PACE_LATE the pace began {late:?} after the park; the last answer {:?} after it; counts [released, placed, bounded, headroom waits, place waits, longest] {:?}",
        last.saturating_duration_since(began),
        run.counts
    );
    assert!(
        late > Duration::from_secs(2),
        "the pile reached its pace past 2 s: {late:?}"
    );
    assert!(
        run.answers.iter().all(|a| a.0 == 204),
        "every held append served: {:?}",
        run.answers
    );
    assert_eq!(
        run.counts[0], run.counts[2],
        "every append the pace took went at the bound"
    );
    assert_eq!(
        [run.counts[3], run.counts[4]],
        [0, 0],
        "none waited at the pace"
    );
    assert!(
        last.saturating_duration_since(began) <= COMMIT,
        "every held append answered within a commit of the pace's start"
    );
}

/// The held appends whose clients the test drops.
const GONE: usize = 10;

/// **A released append returns its place when it is answered, and when its client went away**
/// (Fable's conditions after Addendum 150). A split of `00` holds `PILE` appends and is let go at
/// once with headroom; `GONE` of the clients drop their requests while held. The pace releases the
/// whole pile by headroom, and once it ended every place is free again: the answered appends' and
/// the dropped requests' alike.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_released_append_returns_its_place_answered_or_dropped() {
    let cell = super::fixture_split::cell().await;
    cell.state.admission.set_max_inflight(CAP);
    let places = cell.state.admission.release_places();
    let (reached, reached_rx) = tokio::sync::oneshot::channel();
    let (go_tx, go) = tokio::sync::oneshot::channel();
    cell.parent
        .gc_state()
        .gate
        .pause_at_park(crate::topology::gate::PausePoint { reached, go });
    let clock = cell.state.runtime.clock.clone();
    let split =
        crate::topology::split::split(&cell.state.shards, &cell.parent, "op-g", "inst-a", &*clock);
    let streams = [cell.low.clone(), cell.high.clone()];
    let (sends, handles): (Vec<_>, Vec<_>) = (0..PILE)
        .map(|k| {
            let path = format!("/v1/stream/{}", streams[k % streams.len()]);
            let addr = cell.addr;
            futures_util::future::abortable(async move {
                let body = format!(r#"[{{"n":{k}}}]"#);
                hreq(addr, "POST", &path, &[JSON], body.as_bytes()).await.0
            })
        })
        .unzip();
    let size = places.available_permits();
    let fewest = std::sync::atomic::AtomicUsize::new(size);
    let done = std::sync::atomic::AtomicBool::new(false);
    let control = async {
        reached_rx.await.expect("the split parks");
        let sent = futures_util::future::join_all(sends);
        let dropped = async {
            parked(&cell.state, i64::try_from(PILE).unwrap()).await;
            handles[..GONE]
                .iter()
                .for_each(futures_util::future::AbortHandle::abort);
            assert!(go_tx.send(()).is_ok(), "the split waits for go");
        };
        let answers = futures_util::future::join(sent, dropped).await.0;
        done.store(true, std::sync::atomic::Ordering::Relaxed);
        answers
    };
    let sampled = async {
        while !done.load(std::sync::atomic::Ordering::Relaxed) {
            fewest.fetch_min(
                places.available_permits(),
                std::sync::atomic::Ordering::Relaxed,
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    let (published, answers, ()) = futures_util::future::join3(split, control, sampled).await;
    let in_flight = size - fewest.into_inner();
    published
        .map_err(|r| r.to_string())
        .expect("the split publishes");
    let counts = paced(&cell.state, &["000", "001"]).await;
    let acked = answers.iter().filter(|a| matches!(a, Ok(204))).count();
    println!(
        "PACE_PLACES acked {acked} of {PILE} ({GONE} dropped); paced {counts:?}; places free {}; released in flight at most {in_flight}",
        places.available_permits()
    );
    assert!(
        in_flight <= usize::try_from(CAP / 4).unwrap(),
        "released appends in flight passed the places: {in_flight}"
    );
    let pile = u64::try_from(PILE).unwrap();
    assert_eq!(
        counts,
        [pile, pile, 0],
        "the whole pile, dropped requests included, went by headroom"
    );
    assert_eq!(
        acked,
        PILE - GONE,
        "every request still waiting acked: {answers:?}"
    );
    assert_eq!(
        places.available_permits(),
        usize::try_from(CAP / 4).unwrap(),
        "every place returned, the dropped requests' included"
    );
    super::fixture_http::engine_shutdown(&cell.state).await;
}

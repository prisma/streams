#![cfg(test)]
//! **A paced release's deadlines and its places** (#261 amendment B4, to be ratified;
//! GATE-DECISION-s22-join-2026-11-20 Addenda 150 and 152 and Fable's notes after 150).
//!
//! - **The deadline, per request (A152 (a)):** with the instance's headroom (or every place)
//!   withheld for the whole window, each of a split's or a merge's held appends waits at the pace
//!   until its own arrival plus 2 s, then goes: the pace never holds a request past 2 s from its
//!   own arrival. A pile whose arrivals are spread over the hold leaves as it arrived, two seconds
//!   later, never two closer together than they came. A pile reaching its pace already past its
//!   deadlines goes at once.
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
/// Each held request's deadline: its own arrival plus this (`HELD_AT_MOST`, A152 (a)).
const HELD: Duration = crate::topology::gate::pace::HELD_AT_MOST;

type State = Arc<crate::http::AppState>;
type Addr = std::net::SocketAddr;

/// One held append's answer: its status, when it was sent, and when it was answered.
type Answer = (u16, Instant, Instant);

/// `PILE` appends to `streams` in turn, the `k`th sent `spread * k` after the first, each
/// answered.
async fn pile(addr: Addr, streams: &[String], spread: Duration) -> Vec<Answer> {
    let first = Instant::now();
    let sends = (0..PILE).map(|k| {
        let path = format!("/v1/stream/{}", streams[k % streams.len()]);
        let at = first + spread * u32::try_from(k).unwrap();
        async move {
            tokio::time::sleep_until(at).await;
            let sent = Instant::now();
            let body = format!(r#"[{{"n":{k}}}]"#);
            let (status, _, _) = hreq(addr, "POST", &path, &[JSON], body.as_bytes()).await;
            (status, sent, Instant::now())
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

/// Waits, at most 5 s, until a child of `00`'s split began its pace.
async fn pace_begun(state: &State) {
    let began = Instant::now();
    let begun = |p: &str| {
        let engine = state.shards.open(p);
        engine.is_some_and(|e| e.gc_state().gate.release.arrivals().0.is_some())
    };
    while !begun("000") && !begun("001") {
        assert!(
            began.elapsed() < Duration::from_secs(5),
            "a child's pace begins"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// The paced counts of the engines `prefixes` once their paces ended: released, placed, bounded,
/// headroom waits and place waits summed, and the longest answer from the park.
async fn paced(state: &State, prefixes: &[&str]) -> [u64; 6] {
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
            return flat.fold([0; 6], |s, c| {
                [
                    s[0] + c[0],
                    s[1] + c[1],
                    s[2] + c[2],
                    s[3] + c[3],
                    s[4] + c[4],
                    s[5].max(c[5]),
                ]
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
/// and none later than its own arrival plus 2 s plus its commit (the pace never holds a request
/// past 2 s from its own arrival).
fn at_the_deadline(answers: &[Answer], counts: [u64; 3]) {
    let latest = answers
        .iter()
        .map(|a| a.2.duration_since(a.1))
        .max()
        .unwrap();
    println!(
        "PACE_BOUND the longest held append {latest:?} from its own arrival; paced [released, placed, bounded] {counts:?}"
    );
    assert!(
        answers.iter().all(|a| a.0 == 204),
        "every held append acked: {answers:?}"
    );
    assert!(
        latest <= HELD + COMMIT,
        "the pace held a request past 2 s from its own arrival: {latest:?}"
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
        let answers = pile(cell.addr, &streams, Duration::ZERO);
        let withhold = async {
            parked(&cell.state, i64::try_from(PILE).unwrap()).await;
            let taken = withhold_from(&cell.state, withheld).await;
            assert!(go_tx.send(()).is_ok(), "the split waits for go");
            taken
        };
        futures_util::future::join(answers, withhold).await
    };
    let (published, (answers, taken)) =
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
    if matches!(withheld, Withheld::Places) {
        assert_eq!(
            counts[4], 0,
            "no place was given: every append went at its deadline"
        );
    }
    at_the_deadline(&answers, [counts[0], counts[1], counts[2]]);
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

/// **Each of a split's held appends is answered within 2 s of its own arrival with no headroom at
/// all** (A152 (a)).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn with_no_headroom_each_of_a_splits_held_appends_is_answered_within_2_s_of_its_arrival() {
    split_withheld(Withheld::Headroom).await;
}

/// **The deadline proceeds without a permit** (Fable's conditions after Addendum 150): with every
/// release place taken and headroom left, each held append waits for a place until its own
/// deadline, then goes without one, within 2 s of its arrival.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn with_no_place_free_a_splits_pile_proceeds_at_the_deadline_without_one() {
    split_withheld(Withheld::Places).await;
}

/// How far apart the spread pile's appends are sent: `PILE` of them over about 1.2 s of the hold.
const SPREAD: Duration = Duration::from_millis(40);
/// How late a release may come after its deadline, and so how much nearer the next one it may
/// be than their arrivals were (a wake on a loaded test host).
const JITTER: Duration = Duration::from_millis(20);

/// **With no headroom, a pile whose arrivals are spread over the hold leaves as it arrived, two
/// seconds later** (A152 (a), the delay-line property). A split of `00` parks; `PILE` appends are
/// sent `SPREAD` apart while it holds, the headroom withheld once all are held, and the split let
/// go about 1.2 s after its park.
/// - **Unfixed (one deadline for the pile, the park plus 2 s):** the tail goes at the park plus
///   2 s, before its own arrival plus 2 s.
/// - **Fixed:** each held append is answered no sooner than its own arrival plus 2 s and no later
///   than that plus its commit; the pace releases them in arrival order, none nearer the last
///   than their arrivals were (by `JITTER`), all at the bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn with_no_headroom_a_pile_spread_over_the_hold_leaves_as_it_arrived_two_seconds_later() {
    let cell = super::fixture_split::cell().await;
    cell.state.admission.set_max_inflight(CAP);
    let (reached, reached_rx) = tokio::sync::oneshot::channel();
    let (go_tx, go) = tokio::sync::oneshot::channel();
    let gate = &cell.parent.gc_state().gate;
    gate.pause_at_park(crate::topology::gate::PausePoint { reached, go });
    let clock = cell.state.runtime.clock.clone();
    let split =
        crate::topology::split::split(&cell.state.shards, &cell.parent, "op-s", "inst-a", &*clock);
    let streams = [cell.low.clone(), cell.high.clone()];
    let control = async {
        reached_rx.await.expect("the split parks");
        let at = Instant::now();
        let answers = pile(cell.addr, &streams, SPREAD);
        let withhold = async {
            tokio::time::sleep(SPREAD * u32::try_from(PILE - 1).unwrap()).await;
            parked(&cell.state, i64::try_from(PILE).unwrap()).await;
            withhold_from(&cell.state, Withheld::Headroom).await;
            assert!(go_tx.send(()).is_ok(), "the split waits for go");
        };
        let (answers, ()) = futures_util::future::join(answers, withhold).await;
        (at, answers)
    };
    let (published, (at, answers)) =
        tokio::time::timeout(ANSWERED_WITHIN, futures_util::future::join(split, control))
            .await
            .expect("the pile is answered within 10 s");
    published
        .map_err(|r| r.to_string())
        .expect("the split publishes");
    let counts = paced(&cell.state, &["000", "001"]).await;
    let releases: Vec<(Instant, Instant)> = ["000", "001"]
        .iter()
        .filter_map(|p| cell.state.shards.open(p))
        .flat_map(|e| e.gc_state().gate.release.releases())
        .collect();
    cell.state.admission.add_inflight_for_test(-CAP);
    super::fixture_http::engine_shutdown(&cell.state).await;
    spread_left_as_it_came(&answers, at, &releases, [counts[0], counts[1], counts[2]]);
}

/// The spread pile's verdict: every held append acked, none before its own arrival plus 2 s and
/// none after that plus its commit; the pace's releases in arrival order, each within `JITTER` of
/// its deadline and none nearer the one before than their arrivals were, less `JITTER`.
fn spread_left_as_it_came(
    answers: &[Answer],
    parked: Instant,
    releases: &[(Instant, Instant)],
    counts: [u64; 3],
) {
    let after = |t: Instant| t.saturating_duration_since(parked);
    let shown: Vec<_> = answers.iter().map(|a| (after(a.1), after(a.2))).collect();
    println!("PACE_SPREAD (sent, answered) after the park {shown:?}; paced {counts:?}");
    assert!(
        answers.iter().all(|a| a.0 == 204),
        "every held append acked: {answers:?}"
    );
    for (k, a) in answers.iter().enumerate() {
        assert!(
            a.2 >= a.1 + HELD,
            "held append {k}, sent {:?} after the park, answered {:?} after the park: before its own arrival plus 2 s",
            after(a.1),
            after(a.2)
        );
        assert!(
            a.2 <= a.1 + HELD + COMMIT,
            "held append {k} answered {:?} after its arrival",
            a.2.duration_since(a.1)
        );
    }
    let mut by_arrival = releases.to_vec();
    by_arrival.sort_by_key(|r| r.0);
    assert_eq!(by_arrival.len(), PILE, "the pace released the pile");
    for pair in by_arrival.windows(2) {
        let (came, went) = (
            pair[1].0 - pair[0].0,
            pair[1].1.saturating_duration_since(pair[0].1),
        );
        assert!(
            pair[1].1 >= pair[0].1 && went + JITTER >= came,
            "released {went:?} apart, arrived {came:?} apart"
        );
    }
    assert!(
        by_arrival
            .iter()
            .all(|r| r.1 >= r.0 + HELD && r.1 <= r.0 + HELD + JITTER),
        "each released at its own deadline: {:?}",
        by_arrival
            .iter()
            .map(|r| r.1.saturating_duration_since(r.0))
            .collect::<Vec<_>>()
    );
    let pile = u64::try_from(PILE).unwrap();
    assert_eq!(
        counts,
        [pile, 0, pile],
        "the whole pile went at its deadlines"
    );
}

/// What a merge's release left: when both sources parked, the pile's answers, `00`'s paced counts
/// (all six), and when `00`'s pace began.
struct Merged {
    at: Instant,
    answers: Vec<Answer>,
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
        let answers = pile(rig.addr, &streams, Duration::ZERO);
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

/// **A merge's held appends wait no longer than 2 s from their own arrival with no headroom at
/// all** (A152 (a)): both sources' piles enter `00`'s one pace before their deadlines, wait there
/// for headroom that never comes, and each goes at its own arrival plus 2 s.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn with_no_headroom_a_merges_held_appends_wait_no_longer_than_2_s_from_their_arrival() {
    let run = merge_withheld("op-mb", true).await;
    assert!(
        run.counts[3] > 0,
        "the pile waited for headroom at the pace: {:?}",
        run.counts
    );
    at_the_deadline(&run.answers, [run.counts[0], run.counts[1], run.counts[2]]);
}

/// **A pile that reaches its pace past its deadlines goes at once** (the case the merge pin first
/// found; the note after Addendum 150). Started right after the setup's split, the merge's product
/// `00` opens only when the directory's reopen holdoff on `00` passes (3 s after that split), so its
/// pace begins, and both piles (sent at the park) reach it, more than 2 s after they arrived. Every
/// held append is sent to the commit on arrival: none waits for headroom or a place, all count at
/// the bound, and each is answered within a commit of the pace's start.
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
async fn a_pile_reaching_its_pace_past_its_deadlines_goes_at_once() {
    let run = merge_withheld("op-mp", false).await;
    let began = run.began.expect("00's pace began");
    let late = began.duration_since(run.at);
    let last = run.answers.iter().map(|a| a.2).max().unwrap();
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
/// How long the places pin holds every place after the release, so the pace's first held append
/// waits for one and is placed with the place its wait is given.
const HELD_AT_RELEASE: Duration = Duration::from_millis(200);

/// **A released append returns its place when it is answered, and when its client went away**
/// (Fable's conditions after Addendum 150). A split of `00` holds `PILE` appends and is let go at
/// once with headroom; `GONE` of the clients drop their requests while held, and the test holds
/// every place for `HELD_AT_RELEASE` after the release, so the first held append is placed with a
/// waited-for place. The pace releases the whole pile by headroom, the free places taken together,
/// and once it ended every place is free again: the answered appends' and the dropped requests'
/// alike.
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
            let all = u32::try_from(CAP / 4).unwrap();
            let held = places.clone().acquire_many_owned(all).await;
            assert!(go_tx.send(()).is_ok(), "the split waits for go");
            pace_begun(&cell.state).await;
            tokio::time::sleep(HELD_AT_RELEASE).await;
            drop(held.expect("every place, held at the release"));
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
    let all = futures_util::future::join3(split, control, sampled);
    let (published, answers, ()) = tokio::time::timeout(ANSWERED_WITHIN, all)
        .await
        .expect("the pile is answered within 10 s");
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
        [counts[0], counts[1], counts[2]],
        [pile, pile, 0],
        "the whole pile, dropped requests included, went by headroom"
    );
    // The first held append waits while the test holds every place (none of the pace's own in
    // flight) and is placed with the place its wait is given: that is the 1, and the + 1. The test
    // then frees all of them at once, so placements 2 to 16 find free places; past 16 the pace's own
    // are all in flight, and each further placement waits for one answer: at most the pile less the
    // places.
    let rounds = u64::try_from(PILE - usize::try_from(CAP / 4).unwrap()).unwrap();
    assert!(
        (1..=rounds + 1).contains(&counts[4]),
        "the free places were taken together, a waited-for place only for the rest (and the first, \
         the places the test held at the release): {counts:?}"
    );
    assert!(
        counts[5] > 0,
        "the answers' age from the park was counted: {counts:?}"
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

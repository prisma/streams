#![cfg(test)]
//! **A split's release waits while the write gate has no headroom** (#261 amendment B4, to be
//! ratified; GATE-DECISION-s22-join-2026-11-20 Addendum 151, the red on the mechanism).
//!
//! A hook, not load: 48 appends to a stream outside `00` are parked mid-flight (after their
//! resolve, counted by the write gate), so the judged count stays at the line, the cap less its
//! places (64 - 16 = 48), while a split of `00` releases a pile of 30 held appends. Nothing else
//! runs, and the store is in memory, so the case does not depend on store latency.
//! - **Unfixed:** the pile is handed to the children at the publish and answered at once, while
//!   the judged count is at the line.
//! - **Fixed:** no held append is answered while the count is at or over the line. 300 ms after the
//!   release one parked append's client goes away, the count falls under the line, and the pile is
//!   released then, oldest first, well before its deadlines (each its own arrival plus 2 s).
//!
//! Each pile append is sent only once the one before it waits on the barrier, so its order of
//! arrival there is its order of sending, under any load (2 ms apart was not, under three mutant
//! deals at once: k-11 stored 1009 before 1007).

use super::billing_closure_debts::{JSON, raw_put, stored};
use super::fixture_requests::hreq;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

/// The in-flight cap: 16 places, a line of 48.
const CAP: i64 = 64;
/// The held appends.
const PILE: usize = 30;
/// The first pile record's `n`, above every record the cell's fixture appended.
const FIRST: usize = 1_000;
/// When, after the release, the hook lets the judged count fall under the line.
const DROP_AFTER: Duration = Duration::from_millis(300);

type State = Arc<crate::http::AppState>;
type Addr = std::net::SocketAddr;

/// A stream created outside the leaf `00`: its name (distinct `prefix` per test
/// so parallel tests never share a global failpoint key).
async fn stream_outside_00(state: &State, addr: Addr, prefix: &str) -> String {
    for n in 0..400 {
        let name = format!("{prefix}-{n}");
        raw_put(addr, &name, &[JSON], b"").await;
        let desc = stored(state, &state.deployment.raw_adapter_sref(&name)).await;
        if state
            .shards
            .prefix_for(&desc.resolve_segment("").shard_route)
            != "00"
        {
            return name;
        }
    }
    panic!("no stream lands outside 00");
}

/// The pile: `PILE` appends to `streams` in turn, each sent once the one before it waits on the
/// barrier (holds a waiting place), each answered: when it was sent, its status, and when it was
/// answered.
async fn pile(state: &State, addr: Addr, streams: &[String]) -> Vec<(Instant, u16, Instant)> {
    let sends = (0..PILE).map(|k| {
        let path = format!("/v1/stream/{}", streams[k % streams.len()]);
        async move {
            let began = Instant::now();
            while state.admission.waiting_places() < i64::try_from(k).unwrap() {
                assert!(
                    began.elapsed() < Duration::from_secs(2),
                    "append {k}'s turn comes"
                );
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let sent = Instant::now();
            let body = format!(r#"[{{"n":{}}}]"#, FIRST + k);
            let (status, _, _) = hreq(addr, "POST", &path, &[JSON], body.as_bytes()).await;
            (sent, status, Instant::now())
        }
    });
    futures_util::future::join_all(sends).await
}

/// The split of `00` let go once the pile waits on its barrier, and the hook's handle dropped
/// `DROP_AFTER` the release: the pile's answers, and when the count was let fall.
async fn split_under_the_hook(
    cell: &super::fixture_split::Cell,
    handles: &mut Vec<futures_util::future::AbortHandle>,
) -> (Vec<(Instant, u16, Instant)>, Instant) {
    let (reached, reached_rx) = tokio::sync::oneshot::channel();
    let (go_tx, go) = tokio::sync::oneshot::channel();
    cell.parent
        .gc_state()
        .gate
        .pause_at_park(crate::topology::gate::PausePoint { reached, go });
    let clock = cell.state.runtime.clock.clone();
    let split =
        crate::topology::split::split(&cell.state.shards, &cell.parent, "op-h", "inst-a", &*clock);
    let streams = [cell.low.clone(), cell.high.clone()];
    let control = async {
        reached_rx.await.expect("the split parks");
        let answers = pile(&cell.state, cell.addr, &streams);
        let hook = async {
            let began = Instant::now();
            while cell.state.admission.waiting_places() < i64::try_from(PILE).unwrap() {
                assert!(began.elapsed() < Duration::from_secs(2), "the pile parks");
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            assert!(go_tx.send(()).is_ok(), "the split waits for go");
            tokio::time::sleep(DROP_AFTER).await;
            handles.pop().expect("a parked client").abort();
            Instant::now()
        };
        futures_util::future::join(answers, hook).await
    };
    let (published, (answers, fell)) = futures_util::future::join(split, control).await;
    published
        .map_err(|r| r.to_string())
        .expect("the split publishes");
    (answers, fell)
}

/// **No held append joins a group while the judged count is at or over the line** (A151's red).
/// Red on 4bc929eaf: the pile is answered at the publish, with the count at the line.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn no_held_append_is_released_while_the_gate_has_no_headroom() {
    let cell = super::fixture_split::cell().await;
    cell.state.admission.set_max_inflight(CAP);
    let line = CAP - CAP / 4;
    let parked = stream_outside_00(&cell.state, cell.addr, "hook").await;
    crate::failpoints::park_append_after_resolve(&parked);
    let (sends, mut handles): (Vec<_>, Vec<_>) = (0..line)
        .map(|k| {
            let (addr, path) = (cell.addr, format!("/v1/stream/{parked}"));
            futures_util::future::abortable(async move {
                let body = format!(r#"[{{"n":{k}}}]"#);
                hreq(addr, "POST", &path, &[JSON], body.as_bytes()).await.0
            })
        })
        .unzip();
    let run = async {
        let began = Instant::now();
        while cell.state.admission.judged() < line {
            assert!(
                began.elapsed() < Duration::from_secs(2),
                "the hook's appends are counted"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let run = split_under_the_hook(&cell, &mut handles).await;
        crate::failpoints::release_append_after_resolve(&parked);
        run
    };
    let all = futures_util::future::join(futures_util::future::join_all(sends), run);
    let (_, (answers, fell)) = tokio::time::timeout(Duration::from_secs(30), all)
        .await
        .expect("the hook's appends and the pile answered within 30 s");
    // The pile went about 0.3 s after the release, but a pace lasts until the latest deadline a held
    // request can have (the release plus 2 s): a held append rerouted late (a merge's second
    // source) is still paced. So both children's paces still run once the pile is answered.
    for child in ["000", "001"] {
        let engine = cell.state.shards.open(child).expect("the child is open");
        assert_eq!(
            engine.gc_state().gate.release.reported(),
            None,
            "{child}'s pace still runs once its pile is answered, before the release plus 2 s"
        );
    }
    let early = answers.iter().filter(|a| a.2 < fell).count();
    let last = answers.iter().map(|a| a.2).max().unwrap();
    println!(
        "PACE_HOOK answered before the count fell {early} of {PILE}; the last {:?} after it",
        last.saturating_duration_since(fell)
    );
    assert_eq!(
        early, 0,
        "held appends answered while the judged count was at or over the line"
    );
    assert!(
        answers.iter().all(|a| a.1 == 204),
        "every held append acked: {answers:?}"
    );
    assert!(
        last.saturating_duration_since(fell) < DROP_AFTER,
        "the pile was released when the count fell, before its deadline"
    );
    for name in [&cell.low, &cell.high] {
        oldest_first(cell.addr, name).await;
    }
    super::fixture_http::engine_shutdown(&cell.state).await;
}

/// Each child's queue released its pile oldest first: `name`'s pile records are stored in the
/// order they were sent.
async fn oldest_first(addr: Addr, name: &str) {
    let records = super::fixture_split::records(addr, name).await;
    let ns: Vec<u64> = records
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|r| r["n"].as_u64())
        .filter(|n| *n >= u64::try_from(FIRST).unwrap())
        .collect();
    let mut sorted = ns.clone();
    sorted.sort_unstable();
    assert_eq!(
        ns, sorted,
        "{name}: the pile stored in the order it was sent"
    );
    assert_eq!(ns.len(), PILE / 2, "{name}: its half of the pile stored");
}

async fn send_batch(addr: Addr, streams: &[String], first: usize, count: usize) -> Vec<u16> {
    futures_util::future::join_all((0..count).map(|k| {
        let path = format!("/v1/stream/{}", streams[k % streams.len()]);
        async move {
            let body = format!(r#"[{{"n":{}}}]"#, first + k);
            hreq(addr, "POST", &path, &[JSON], body.as_bytes()).await.0
        }
    }))
    .await
}

async fn wait_for_children_open(state: &State) {
    let began = Instant::now();
    while state.shards.open("000").is_none() || state.shards.open("001").is_none() {
        assert!(began.elapsed() < Duration::from_secs(5), "children open");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(40)).await;
}

async fn drive_split_behind_pile(
    cell: &super::fixture_split::Cell,
    parked: &str,
    direct_first: usize,
    direct_count: usize,
) -> (Vec<u16>, Vec<u16>) {
    let (reached, reached_rx) = tokio::sync::oneshot::channel();
    let (go_tx, go) = tokio::sync::oneshot::channel();
    cell.parent
        .gc_state()
        .gate
        .pause_at_park(crate::topology::gate::PausePoint { reached, go });
    let clock = cell.state.runtime.clock.clone();
    let split = crate::topology::split::split(
        &cell.state.shards,
        &cell.parent,
        "op-hol",
        "inst-a",
        &*clock,
    );
    let streams = [cell.low.clone(), cell.high.clone()];
    let control = async {
        reached_rx.await.expect("split parks");
        let pile_fut = send_batch(cell.addr, &streams, FIRST, 16);
        let drive = drive_direct_wave(cell, &streams, parked, go_tx, (direct_first, direct_count));
        futures_util::future::join(pile_fut, drive).await
    };
    let (published, res) = futures_util::future::join(split, control).await;
    published
        .map_err(|r| r.to_string())
        .expect("split publishes");
    res
}

async fn drive_direct_wave(
    cell: &super::fixture_split::Cell,
    streams: &[String],
    parked: &str,
    go_tx: tokio::sync::oneshot::Sender<()>,
    direct: (usize, usize),
) -> Vec<u16> {
    let began = Instant::now();
    while cell.state.admission.waiting_places() < 16 {
        assert!(began.elapsed() < Duration::from_secs(2), "16 pile park");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(go_tx.send(()).is_ok());
    wait_for_children_open(&cell.state).await;
    let direct_fut = send_batch(cell.addr, streams, direct.0, direct.1);
    let release = async {
        tokio::time::sleep(Duration::from_millis(250)).await;
        crate::failpoints::release_append_after_resolve(parked);
    };
    futures_util::future::join(direct_fut, release).await.0
}

/// **Direct writes queued behind a halted split pile take waiting places and do
/// not shed (`#261` B4 / `#266` E7 amendment, Carbon Item 3).** With `CAP = 64`
/// (`line = 48`), 48 appends on a sibling shard hold `judged() == 48` (no
/// headroom) while a split of `00` parks 16 pile appends and publishes into
/// `000`/`001`'s `Pacer`s. Sending 20 direct appends to `000`/`001` while the
/// pile sits halted sheds `4` on the unfixed tree (`48 + 20 > 64`), and `0`
/// once `try_paced` calls `waits_on_owner()` for `behind_pile` direct writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn direct_writes_queued_behind_a_held_pile_take_waiting_places_and_do_not_shed() {
    const DIRECT: usize = 20;
    const DIRECT_FIRST: usize = 2_000;
    let cell = super::fixture_split::cell().await;
    cell.state.admission.set_max_inflight(CAP);
    let line = CAP - CAP / 4;
    let parked = stream_outside_00(&cell.state, cell.addr, "hol").await;
    crate::failpoints::park_append_after_resolve(&parked);
    let blocker = send_batch(
        cell.addr,
        std::slice::from_ref(&parked),
        0,
        usize::try_from(line).unwrap(),
    );
    let run = async {
        let began = Instant::now();
        while cell.state.admission.judged() < line {
            assert!(began.elapsed() < Duration::from_secs(2), "blockers counted");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        drive_split_behind_pile(&cell, &parked, DIRECT_FIRST, DIRECT).await
    };

    let (block_st, (pile_st, direct_st)) = tokio::time::timeout(
        Duration::from_secs(30),
        futures_util::future::join(blocker, run),
    )
    .await
    .expect("all appends finish within 30 s");
    let sheds = cell.state.admission.snapshot().shed.inflight;
    assert_eq!(sheds, 0, "no direct write behind a halted pile is shed");
    assert!(block_st.iter().all(|&s| s == 204), "blockers: {block_st:?}");
    assert!(pile_st.iter().all(|&s| s == 204), "pile: {pile_st:?}");
    assert!(direct_st.iter().all(|&s| s == 204), "direct: {direct_st:?}");
    for name in [&cell.low, &cell.high] {
        let recs = super::fixture_split::records(cell.addr, name).await;
        let first = u64::try_from(FIRST).unwrap();
        let direct_first = u64::try_from(DIRECT_FIRST).unwrap();
        let ns: Vec<u64> = recs
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|r| r["n"].as_u64())
            .filter(|&n| n >= first)
            .collect();
        let (pile_n, direct_n): (Vec<_>, Vec<_>) =
            ns.iter().copied().partition(|&n| n < direct_first);
        assert_eq!((pile_n.len(), direct_n.len()), (8, DIRECT / 2), "{name}");
        let last_pile = ns.iter().rposition(|&n| n < direct_first).unwrap();
        let first_direct = ns.iter().position(|&n| n >= direct_first).unwrap();
        assert!(last_pile < first_direct, "{name}: FIFO order: {ns:?}");
    }
    super::fixture_http::engine_shutdown(&cell.state).await;
}

async fn send_timed(addr: Addr, stream: &str, first: usize, count: usize) -> Vec<(u16, Instant)> {
    futures_util::future::join_all((0..count).map(|k| {
        let path = format!("/v1/stream/{stream}");
        async move {
            let body = format!(r#"[{{"n":{}}}]"#, first + k);
            let status = hreq(addr, "POST", &path, &[JSON], body.as_bytes()).await.0;
            (status, Instant::now())
        }
    }))
    .await
}

async fn run_piled_direct_after_held(
    cell: &super::fixture_split::Cell,
    parked: &str,
) -> (Vec<(u16, Instant)>, Vec<(u16, Instant)>, Instant) {
    let (reached, reached_rx) = tokio::sync::oneshot::channel();
    let (go_tx, go) = tokio::sync::oneshot::channel();
    cell.parent
        .gc_state()
        .gate
        .pause_at_park(crate::topology::gate::PausePoint { reached, go });
    let clock = cell.state.runtime.clock.clone();
    let split = crate::topology::split::split(
        &cell.state.shards,
        &cell.parent,
        "op-pdr",
        "inst-a",
        &*clock,
    );
    let control = async {
        reached_rx.await.expect("split parks");
        let held_fut = send_timed(cell.addr, &cell.low, FIRST, 2);
        let drive = async {
            let began = Instant::now();
            while cell.state.admission.waiting_places() < 2 {
                assert!(began.elapsed() < Duration::from_secs(2), "2 held park");
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            assert!(go_tx.send(()).is_ok());
            wait_for_children_open(&cell.state).await;
            tokio::time::sleep(Duration::from_millis(700)).await;
            let direct_fut = send_timed(cell.addr, &cell.low, 3_000, 4);
            let release = async {
                tokio::time::sleep(Duration::from_millis(1_550)).await;
                let fell = Instant::now();
                crate::failpoints::release_append_after_resolve(parked);
                fell
            };
            futures_util::future::join(direct_fut, release).await
        };
        let (held_res, (direct_res, fell)) = futures_util::future::join(held_fut, drive).await;
        (held_res, direct_res, fell)
    };
    let (published, res) = futures_util::future::join(split, control).await;
    published
        .map_err(|r| r.to_string())
        .expect("split publishes");
    res
}

/// **Piled `Paced::Direct` writes stay paced behind `has_headroom()` after the
/// `Paced::Held` prefix drains.** Two held appends park at `t=0`, split into
/// `000` with `judged() == line` (no headroom), and four direct appends queue
/// behind them at `t=~0.8 s`. Once the two held appends expire past their 2 s
/// deadline and drain while `judged() == line`, the unfixed `Pacer` dumped all
/// four `Paced::Direct` writes immediately without headroom gating; with piled
/// direct writes carrying their own `HeldItem` + 2 s deadline, none answer
/// before headroom returns (`fell`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn piled_direct_writes_wait_for_headroom_after_held_pile_drains() {
    let cell = super::fixture_split::cell().await;
    cell.state.admission.set_max_inflight(CAP);
    let line = CAP - CAP / 4;
    let parked = stream_outside_00(&cell.state, cell.addr, "pdr").await;
    crate::failpoints::park_append_after_resolve(&parked);
    let blocker = send_batch(
        cell.addr,
        std::slice::from_ref(&parked),
        0,
        usize::try_from(line).unwrap(),
    );
    let run = async {
        let began = Instant::now();
        while cell.state.admission.judged() < line {
            assert!(began.elapsed() < Duration::from_secs(2), "blockers counted");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        run_piled_direct_after_held(&cell, &parked).await
    };
    let (block_st, (held_res, direct_res, fell)) = tokio::time::timeout(
        Duration::from_secs(30),
        futures_util::future::join(blocker, run),
    )
    .await
    .expect("all appends finish within 30 s");
    assert!(block_st.iter().all(|&s| s == 204), "blockers: {block_st:?}");
    assert!(
        held_res.iter().all(|&(s, t)| s == 204 && t < fell),
        "held appends drained at their 2 s bound before fell: {held_res:?}"
    );
    let early = direct_res.iter().filter(|&&(_, t)| t < fell).count();
    assert_eq!(
        early, 0,
        "piled direct writes answered before headroom returned: {direct_res:?}"
    );
    assert!(
        direct_res.iter().all(|&(s, _)| s == 204),
        "direct writes acked once headroom returned: {direct_res:?}"
    );
    let child = cell.state.shards.open("000").expect("child 000 open");
    let wait = Instant::now();
    let counts = loop {
        if let Some(counts) = child.gc_state().gate.release.reported() {
            break counts;
        }
        assert!(wait.elapsed() < Duration::from_secs(4), "pace logs report");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(
        [counts[0], counts[1], counts[2]],
        [2, 0, 2],
        "piled direct writes are paced without inflating held-append tallies: {counts:?}"
    );
    super::fixture_http::engine_shutdown(&cell.state).await;
}

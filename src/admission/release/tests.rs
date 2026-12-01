use std::time::Duration;

use super::super::write_slots::Slot;
use super::super::{AdmissionController, AdmissionKnobs, SubscriptionCapacity};
use super::release_places;

fn controller(max_inflight: i64) -> AdmissionController {
    AdmissionController::new(AdmissionKnobs {
        max_inflight,
        per_stream_cap: 0,
        rss_shed_mb: 0,
        project_memory_pressure_bytes: 0,
        project_memory_release_pct: 0,
        subscriptions: SubscriptionCapacity {
            effective: 0,
            configured: 0,
        },
        record_ceiling_bytes: 0,
    })
}

/// `n` requests the write gate's count holds (each request's slot, counted from its arrival).
fn counted(c: &AdmissionController, n: usize) -> Vec<Slot> {
    (0..n).map(|_| Slot::new(c, false)).collect()
}

/// The release places are the forward places' count (#179): a quarter of the cap, at least one,
/// 128 with no cap; the instance's set holds that many.
#[test]
fn the_release_places_are_a_quarter_of_the_cap_as_the_forward_places_are() {
    assert_eq!(
        [512, 8, 2, 0, -1].map(release_places),
        [128, 2, 1, 128, 128]
    );
    let c = controller(512);
    assert_eq!(c.release_places().available_permits(), 128);
}

/// A held append is released only while the judged count is under the cap less the places (A149):
/// at a cap of 8 (2 places) the line is 6; with no cap there is always headroom.
#[test]
fn there_is_headroom_only_under_the_cap_less_the_places() {
    let c = controller(8);
    let mut held = counted(&c, 5);
    assert!(c.has_headroom(), "5 judged under the line of 6");
    held.extend(counted(&c, 1));
    assert!(!c.has_headroom(), "6 judged is at the line");
    drop(held.pop());
    assert!(c.has_headroom(), "back to 5");
    let uncapped = controller(0);
    let _many = counted(&uncapped, 10_000);
    assert!(uncapped.has_headroom(), "no cap, no gate to protect");
}

/// **A request dropped mid-flight wakes a pace waiting for headroom** (A150 (v)): the count comes
/// under the line only by dropping one counted request, as a cancelled request's slot drops, and
/// the wait ends then, not at its deadline. Time is paused, so a wait the drop did not wake would
/// end at the deadline, 10 s later.
#[tokio::test(start_paused = true)]
async fn a_dropped_request_wakes_a_pace_waiting_for_headroom() {
    let c = controller(8);
    let mut held = counted(&c, 6);
    let started = tokio::time::Instant::now();
    let deadline = started + Duration::from_secs(10);
    let dropped = async {
        tokio::task::yield_now().await;
        drop(held.pop());
    };
    let watched = async {
        tokio::task::yield_now().await;
        c.headroom_waiters()
    };
    let (woke, (), waiting) =
        futures_util::future::join3(c.headroom_by(deadline), dropped, watched).await;
    assert!(woke, "the drop made headroom");
    assert_eq!(
        (waiting, c.headroom_waiters()),
        (1, 0),
        "a pace waiting for headroom is counted while it waits, and only then"
    );
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "woken by the drop, not at the deadline: {:?}",
        started.elapsed()
    );
}

/// A request taking a waiting place lowers the judged count too (it leaves the gate), and wakes a
/// pace waiting for headroom.
#[tokio::test(start_paused = true)]
async fn a_request_taking_a_waiting_place_wakes_a_pace_waiting_for_headroom() {
    let c = controller(8);
    let held = counted(&c, 6);
    let started = tokio::time::Instant::now();
    let deadline = started + Duration::from_secs(10);
    let waits = async {
        tokio::task::yield_now().await;
        held[0].waits();
    };
    let (woke, ()) = futures_util::future::join(c.headroom_by(deadline), waits).await;
    assert!(woke, "the wait made headroom");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
}

/// With no headroom for the whole wait, it ends at its deadline without headroom.
#[tokio::test(start_paused = true)]
async fn a_wait_with_no_headroom_ends_at_its_deadline() {
    let c = controller(8);
    let _held = counted(&c, 6);
    let started = tokio::time::Instant::now();
    let deadline = started + Duration::from_secs(2);
    assert!(!c.headroom_by(deadline).await);
    assert_eq!(started.elapsed(), Duration::from_secs(2));
}

/// **The release's places serve their waiters in order** (Fable's conditions after Addendum 150,
/// what #179's tests pinned for its places): with every place taken, the first waiter gets the
/// first place freed, the second the next.
#[tokio::test(start_paused = true)]
async fn the_release_places_serve_their_waiters_in_order() {
    let c = controller(8);
    let places = c.release_places();
    assert_eq!(places.available_permits(), 2, "a cap of 8 has two places");
    let mut taken = vec![
        places.clone().try_acquire_owned().expect("a place"),
        places.clone().try_acquire_owned().expect("a place"),
    ];
    let order = std::sync::Mutex::new(Vec::new());
    let waiter = |name: &'static str| {
        let (places, order) = (places.clone(), &order);
        async move {
            let place = places.acquire_owned().await.expect("a place");
            order.lock().unwrap().push(name);
            place
        }
    };
    let freed = async {
        tokio::task::yield_now().await;
        drop(taken.pop());
        tokio::task::yield_now().await;
        drop(taken.pop());
    };
    let served = futures_util::future::join3(waiter("first"), waiter("second"), freed);
    let (_first, _second, ()) = tokio::time::timeout(Duration::from_secs(10), served)
        .await
        .expect("both waiters served within 10 s");
    assert_eq!(*order.lock().unwrap(), ["first", "second"]);
}

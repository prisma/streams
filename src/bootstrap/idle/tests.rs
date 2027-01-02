//! When the idle loop releases, as a pure function of its readings.
#![cfg(test)]

use super::{
    COLLECT_EVERY, DRAINED, IdlePolicy, PRESSURE_RELEASE_AFTER, QUIET, QUOTA_SWEEP_EVERY,
    REFILL_FLOOR, RERELEASE_AFTER, Reading, WARM_TRIM_AFTER, at_pressure_release_line,
    at_warm_trim_line,
};
use crate::runtime::{Clock, ManualClock};
use std::time::Duration;

const TWO: Duration = Duration::from_secs(2);

/// Readings at chosen offsets from one origin, on a manual clock.
struct Readings {
    clock: ManualClock,
    elapsed: Duration,
}

impl Readings {
    fn new() -> Self {
        Self {
            clock: ManualClock::at(0),
            elapsed: Duration::ZERO,
        }
    }

    /// A quiet reading `at` from the origin, after `arrivals` arrivals.
    fn at(&mut self, at: Duration, arrivals: u64) -> Reading {
        self.clock.advance_monotonic(at - self.elapsed);
        self.elapsed = at;
        Reading {
            now: self.clock.monotonic(),
            arrivals,
            active: 0,
            unabsorbed: 0,
            refilled: 0,
            over_line: false,
            warm_trim: false,
            open_shards: 1,
        }
    }
}

/// The policy at the origin, with no arrival yet.
fn policy(readings: &mut Readings) -> IdlePolicy {
    IdlePolicy::new(&readings.at(Duration::ZERO, 0))
}

#[test]
fn nothing_is_released_before_the_quiet_period_and_a_release_comes_at_it() {
    let mut readings = Readings::new();
    let mut policy = policy(&mut readings);
    assert!(!policy.release_due(&readings.at(QUIET - TWO, 0)));
    assert!(policy.release_due(&readings.at(QUIET, 0)));
    assert!(
        !policy.release_due(&readings.at(QUIET + TWO, 0)),
        "one release per quiet period"
    );
}

#[test]
fn unabsorbed_bytes_hold_the_release_until_the_first_tick_the_drain_has_ended() {
    let mut readings = Readings::new();
    let mut policy = policy(&mut readings);
    for (at, unabsorbed) in [(QUIET, 5 << 20), (QUIET + TWO, DRAINED)] {
        let reading = Reading {
            unabsorbed,
            ..readings.at(at, 0)
        };
        assert!(!policy.release_due(&reading), "{unabsorbed} bytes owed");
    }
    let drained = Reading {
        unabsorbed: DRAINED - 1,
        ..readings.at(QUIET + 2 * TWO, 0)
    };
    assert!(policy.release_due(&drained));
}

/// The F3 posture (ABSORB_AGE_SECS=60) keeps the server's own telemetry
/// appends unabsorbed for up to a minute at idle: 760-3,066 bytes owed at
/// almost every tick in the Q0 rig run of 2026-10-12. They do not hold the
/// release once the quiet period has passed.
#[test]
fn a_few_kilobytes_of_the_servers_own_appends_do_not_hold_the_release() {
    let mut readings = Readings::new();
    let mut policy = policy(&mut readings);
    let reading = Reading {
        unabsorbed: 3_066,
        ..readings.at(QUIET, 0)
    };
    assert!(policy.release_due(&reading));
}

#[test]
fn an_active_request_holds_the_release() {
    let mut readings = Readings::new();
    let mut policy = policy(&mut readings);
    let reading = Reading {
        active: 1,
        ..readings.at(QUIET, 0)
    };
    assert!(!policy.release_due(&reading));
    assert!(policy.release_due(&readings.at(QUIET + TWO, 0)));
}

#[test]
fn a_data_plane_arrival_restarts_the_quiet_period() {
    let mut readings = Readings::new();
    let mut policy = policy(&mut readings);
    let arrived = Duration::from_secs(60);
    assert!(!policy.release_due(&readings.at(arrived, 1)));
    assert!(!policy.release_due(&readings.at(QUIET, 1)));
    assert!(!policy.release_due(&readings.at(arrived + QUIET - TWO, 1)));
    assert!(policy.release_due(&readings.at(arrived + QUIET, 1)));

    let again = arrived + QUIET + Duration::from_secs(10);
    assert!(!policy.release_due(&readings.at(again, 2)));
    assert!(
        policy.release_due(&readings.at(again + QUIET, 2)),
        "each quiet period releases once, refilled or not"
    );
}

#[test]
fn a_quiet_period_releases_again_only_once_refilled_past_the_floor_after_a_minute() {
    let mut readings = Readings::new();
    let mut policy = policy(&mut readings);
    assert!(policy.release_due(&readings.at(QUIET, 0)));
    let refilled = |reading: Reading, refilled| Reading {
        refilled,
        ..reading
    };
    let soon = readings.at(QUIET + RERELEASE_AFTER - TWO, 0);
    assert!(
        !policy.release_due(&refilled(soon, REFILL_FLOOR)),
        "too soon"
    );
    let due = readings.at(QUIET + RERELEASE_AFTER, 0);
    assert!(
        !policy.release_due(&refilled(due, REFILL_FLOOR - 1)),
        "below the floor"
    );
    assert!(policy.release_due(&refilled(due, REFILL_FLOOR)));
    let next = readings.at(QUIET + RERELEASE_AFTER + TWO, 0);
    assert!(
        !policy.release_due(&refilled(next, 64 * REFILL_FLOOR)),
        "a minute from the last release, not the first"
    );
}

#[test]
fn each_release_requests_collect_rounds_at_0_30_and_60_seconds() {
    let mut readings = Readings::new();
    let mut policy = policy(&mut readings);
    let quiet = readings.at(QUIET - TWO, 0);
    assert!(!policy.collect_due(quiet.now), "nothing released yet");
    let mut rounds_at = |policy: &mut IdlePolicy, at: Duration, due: bool| {
        let reading = readings.at(at, 0);
        if at == QUIET {
            assert!(policy.release_due(&reading));
        }
        assert_eq!(policy.collect_due(reading.now), due, "at {at:?}");
    };
    rounds_at(&mut policy, QUIET, true);
    rounds_at(&mut policy, QUIET + TWO, false);
    rounds_at(&mut policy, QUIET + COLLECT_EVERY - TWO, false);
    rounds_at(&mut policy, QUIET + COLLECT_EVERY, true);
    rounds_at(&mut policy, QUIET + COLLECT_EVERY, false);
    rounds_at(&mut policy, QUIET + 2 * COLLECT_EVERY - TWO, false);
    rounds_at(&mut policy, QUIET + 2 * COLLECT_EVERY, true);
    rounds_at(&mut policy, QUIET + 3 * COLLECT_EVERY, false);
    rounds_at(&mut policy, QUIET + 10 * COLLECT_EVERY, false);

    let again = QUIET + 11 * COLLECT_EVERY;
    assert!(!policy.release_due(&readings.at(again, 1)), "an arrival");
    let next = readings.at(again + QUIET, 1);
    assert!(policy.release_due(&next));
    assert!(
        policy.collect_due(next.now),
        "a new release starts new rounds"
    );
}

/// A release's collect rounds end with its quiet period: once requests
/// arrive again, no later round holds the workers that serve them.
#[test]
fn a_request_after_a_release_ends_its_collect_rounds() {
    let mut readings = Readings::new();
    let mut policy = policy(&mut readings);
    let released = readings.at(QUIET, 0);
    assert!(policy.release_due(&released));
    assert!(policy.collect_due(released.now), "round 0 at the release");
    let traffic = [
        (QUIET + TWO, 1),
        (QUIET + COLLECT_EVERY, 5),
        (QUIET + 2 * COLLECT_EVERY, 9),
    ];
    for (at, arrivals) in traffic {
        let reading = readings.at(at, arrivals);
        assert!(!policy.release_due(&reading), "{arrivals} arrivals");
        assert!(
            !policy.collect_due(reading.now),
            "a collect round was requested {:?} into resumed traffic",
            at - QUIET
        );
    }
}

/// RSS over the shed line releases the caches at once, busy or quiet, and
/// again only once `PRESSURE_RELEASE_AFTER` has passed; under the line,
/// or with no shed line set, nothing is released for pressure. Layer B's
/// hostile phase held RSS over the line for 40 minutes while the shed
/// refused 2.75 M appends and the caches stayed full.
#[test]
fn rss_over_the_shed_line_releases_the_caches_every_thirty_seconds_busy_or_quiet() {
    let mut readings = Readings::new();
    let mut policy = policy(&mut readings);
    let pressed = |reading: Reading, over_line| Reading {
        over_line,
        active: 40,
        ..reading
    };
    let at = |readings: &mut Readings, secs: u64, n: u64| readings.at(Duration::from_secs(secs), n);
    assert!(!policy.pressure_release_due(&pressed(at(&mut readings, 2, 1), false)));
    assert!(policy.pressure_release_due(&pressed(at(&mut readings, 4, 2), true)));
    assert!(!policy.pressure_release_due(&pressed(at(&mut readings, 6, 3), true)));
    let soon = PRESSURE_RELEASE_AFTER.as_secs() + 2;
    assert!(!policy.pressure_release_due(&pressed(at(&mut readings, soon, 4), true)));
    let next = PRESSURE_RELEASE_AFTER.as_secs() + 4;
    assert!(policy.pressure_release_due(&pressed(at(&mut readings, next, 5), true)));
    assert!(!policy.release_due(&pressed(at(&mut readings, next + 2, 6), true)));
}

/// Pressure release triggers at 95% of a set shed line (before write shedding
/// begins at `> line_mb`), falling back to strictly above `line_mb` when
/// `line_mb < 20` has no 5% margin; no line, no pressure.
#[test]
fn pressure_release_line_is_ninety_five_percent_of_a_set_shed_line() {
    let rss = [0, 474, 475, 500, 501, u64::MAX];
    assert_eq!(
        rss.map(|mb| at_pressure_release_line(mb, 500)),
        [false, false, true, true, true, true]
    );
    assert_eq!(rss.map(|mb| at_pressure_release_line(mb, 0)), [false; 6]);
    assert!(!at_pressure_release_line(18, 20) && at_pressure_release_line(19, 20));
    assert!(!at_pressure_release_line(19, 19) && at_pressure_release_line(20, 19));
    assert!(!at_pressure_release_line(19, 21) && at_pressure_release_line(20, 21));
    assert!(at_pressure_release_line(2, 1) && !at_pressure_release_line(1, 1));
}

#[test]
fn warm_trim_line_is_three_quarters_of_a_set_shed_line() {
    let rss = [0, 374, 375, 500, 501, u64::MAX];
    assert_eq!(
        rss.map(|mb| at_warm_trim_line(mb, 500)),
        [false, false, true, true, true, true]
    );
    assert_eq!(rss.map(|mb| at_warm_trim_line(mb, 0)), [false; 6]);
    assert!(!at_warm_trim_line(0, 1) && at_warm_trim_line(1, 1));
    assert!(!at_warm_trim_line(2, 3) && at_warm_trim_line(3, 3));
}

#[test]
fn warm_trim_runs_near_the_shed_line_or_after_a_shard_closes_rate_limited() {
    let mut readings = Readings::new();
    let mut policy = policy(&mut readings);
    let sample = |reading: Reading, over_line, warm_trim, open_shards| Reading {
        over_line,
        warm_trim,
        open_shards,
        ..reading
    };
    let at = |readings: &mut Readings, secs: u64| readings.at(Duration::from_secs(secs), secs);
    assert!(!policy.warm_trim_due(&sample(at(&mut readings, 2), false, false, 1)));
    assert!(policy.warm_trim_due(&sample(at(&mut readings, 4), false, true, 1)));
    let soon = 4 + WARM_TRIM_AFTER.as_secs() - 2;
    assert!(!policy.warm_trim_due(&sample(at(&mut readings, soon), false, true, 1)));
    let next = 4 + WARM_TRIM_AFTER.as_secs();
    assert!(
        !policy.warm_trim_due(&sample(at(&mut readings, next), true, true, 1)),
        "over the shed line belongs to pressure_release_due"
    );
    assert!(policy.warm_trim_due(&sample(at(&mut readings, next + 2), false, true, 2)));

    // A shard closing during cooldown is remembered until the cooldown passes,
    // fires once, and does not fire again on a steady or growing count.
    let closed_early = next + 4;
    assert!(!policy.warm_trim_due(&sample(at(&mut readings, closed_early), false, false, 1)));
    let after_cooldown = next + 2 + WARM_TRIM_AFTER.as_secs();
    assert!(policy.warm_trim_due(&sample(at(&mut readings, after_cooldown), false, false, 1)));
    assert!(!policy.warm_trim_due(&sample(
        at(&mut readings, after_cooldown + WARM_TRIM_AFTER.as_secs()),
        false,
        false,
        1
    )));
    assert!(!policy.warm_trim_due(&sample(
        at(
            &mut readings,
            after_cooldown + 2 * WARM_TRIM_AFTER.as_secs()
        ),
        false,
        false,
        2
    )));
}

#[test]
fn quota_sweep_runs_every_sixty_seconds() {
    let mut readings = Readings::new();
    let mut policy = policy(&mut readings);
    assert!(!policy.quota_sweep_due(readings.at(QUOTA_SWEEP_EVERY - TWO, 0).now));
    assert!(policy.quota_sweep_due(readings.at(QUOTA_SWEEP_EVERY, 0).now));
    assert!(!policy.quota_sweep_due(readings.at(QUOTA_SWEEP_EVERY + TWO, 0).now));
    assert!(!policy.quota_sweep_due(readings.at(2 * QUOTA_SWEEP_EVERY - TWO, 0).now));
    assert!(policy.quota_sweep_due(readings.at(2 * QUOTA_SWEEP_EVERY, 0).now));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn collect_allocator_pages_advances_round_on_service_and_storage_workers() {
    // Boot the shared SlateDB runtime and let its workers finish parking before
    // `before` is sampled; otherwise, if `collect_allocator_pages` omitted the
    // SlateDB pass, lazy `OnceLock` init inside `storage_worker_rounds_for_tests`
    // would fire `on_thread_park(collect_if_requested)` at the new epoch and
    // pass vacuously.
    assert!(!super::storage_worker_rounds_for_tests().await.is_empty());
    tokio::time::sleep(Duration::from_millis(50)).await;

    let before = super::collect_round_for_tests();
    super::collect_allocator_pages().await;
    let after = super::collect_round_for_tests();
    // Other bootstrap tests running concurrently in the same binary may bump the
    // process-global collect epoch after our service-worker pass completes; assert
    // every worker observed at least the round our call opened (`before + 1`).
    let min_round = before + 1;
    assert!(
        after >= min_round,
        "collect_allocator_pages must advance the collect round: {after} < {min_round}"
    );
    let service_rounds =
        super::super::allocator::rounds_seen_on_every_worker(&tokio::runtime::Handle::current())
            .await;
    assert!(
        !service_rounds.is_empty() && service_rounds.iter().all(|(_, r)| *r >= min_round),
        "every service worker must observe at least round {min_round}: {service_rounds:?}"
    );
    let storage_rounds = super::storage_worker_rounds_for_tests().await;
    assert!(
        !storage_rounds.is_empty() && storage_rounds.iter().all(|&r| r >= min_round),
        "every slatedb worker must observe at least round {min_round}: {storage_rounds:?}"
    );
}

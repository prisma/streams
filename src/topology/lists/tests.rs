#![cfg(test)]
//! `each`'s rounds and its failure (GATE-DECISION-s22-join-2026-11-20 Addenda 141 and 143),
//! counted with no clock: a fake PUT parks until the test lets go of the round it started in, and
//! the test lets go only once nothing more can move.

use std::cell::Cell;

use tokio::sync::watch;

/// A fake store: each PUT takes the next index and parks until the test released past it; the one
/// at index `fail`, if any, fails at once.
struct Fake {
    started: Cell<usize>,
    finished: Cell<usize>,
    released: watch::Sender<usize>,
    fail: Option<usize>,
}

impl Fake {
    fn new(fail: Option<usize>) -> Self {
        Self {
            started: Cell::new(0),
            finished: Cell::new(0),
            released: watch::Sender::new(0),
            fail,
        }
    }

    async fn put(&self, _: super::Put) -> Result<(), String> {
        let index = self.started.get();
        self.started.set(index + 1);
        let landed = if self.fail == Some(index) {
            Err("a PUT failed".to_string())
        } else {
            let mut released = self.released.subscribe();
            drop(released.wait_for(|r| *r > index).await);
            Ok(())
        };
        self.finished.set(self.finished.get() + 1);
        landed
    }
}

/// `n` lists to PUT.
fn puts(n: usize) -> Vec<super::Put> {
    (0..n).map(|i| (format!("refs/{i}"), Vec::new())).collect()
}

/// Until nothing more moves without a release: the test task yields to the step.
async fn settle() {
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
}

/// The rounds a step takes: once nothing more moves, the test lets go of every PUT started, until
/// the step is `done`.
async fn rounds(fake: &Fake, done: &Cell<bool>) -> usize {
    let mut rounds = 0;
    loop {
        settle().await;
        if done.get() {
            return rounds;
        }
        rounds += 1;
        fake.released.send_replace(fake.started.get());
    }
}

/// **A step's lists take one store round per 16 homes** (Addendum 141, test 1): at 20 and at 80
/// ancestor homes, `each` lands every list within one round more than homes / 16 (2 and 5 rounds),
/// counted as the test's releases of every parked PUT once nothing more moves. Red before: one
/// PUT at a time, one round per home (20 and 80).
#[tokio::test(flavor = "current_thread", crate = "crate::test_rt")]
async fn a_steps_lists_take_a_round_per_sixteen_homes() {
    for homes in [20, 80] {
        let fake = Fake::new(None);
        let done = Cell::new(false);
        let step = async {
            let landed = super::each(puts(homes), |p| fake.put(p)).await;
            done.set(true);
            landed
        };
        let (landed, rounds) = futures_util::future::join(step, rounds(&fake, &done)).await;
        assert_eq!(landed, Ok(()), "{homes} homes");
        assert_eq!(fake.finished.get(), homes, "every list landed");
        let bound = 1 + homes.div_ceil(16);
        assert!(
            rounds <= bound,
            "{homes} homes took {rounds} rounds, more than {bound}"
        );
    }
}

/// **A failed PUT fails the step only once every PUT it sent has ended** (Addendum 141 (a), test
/// 2's core): of 40 lists, the first round's last PUT fails at once while the 15 before it park;
/// the step has not returned, and no further PUT starts. Once they are let go the step returns the
/// failure with all 16 ended, so a rollback after it sees every list that landed. The failure is the
/// round's last, so a step that returned at it would leave the 15 polled before it in flight.
#[tokio::test(flavor = "current_thread", crate = "crate::test_rt")]
async fn a_failed_put_fails_the_step_only_once_every_sent_put_ended() {
    let fake = Fake::new(Some(15));
    let done = Cell::new(false);
    let step = async {
        let landed = super::each(puts(40), |p| fake.put(p)).await;
        done.set(true);
        landed
    };
    let driver = async {
        settle().await;
        assert_eq!(
            (fake.started.get(), fake.finished.get()),
            (16, 1),
            "one round sent, one PUT failed"
        );
        assert!(!done.get(), "the step returned with PUTs in flight");
        fake.released.send_replace(usize::MAX);
        settle().await;
    };
    let (landed, ()) = futures_util::future::join(step, driver).await;
    assert_eq!(landed, Err("a PUT failed".to_string()));
    assert_eq!(
        (fake.started.get(), fake.finished.get()),
        (16, 16),
        "no PUT started after the failure, and every one sent ended"
    );
}

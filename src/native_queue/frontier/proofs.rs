//! Kani proof for the frontier's step: KANI-110 (S3b-DESIGN §4.2, §11.3).
//! Over any send time, retention and clock, and either of the two markers a
//! page's offset may carry, `at_frontier` takes exactly one arm, and:
//! - a scheduled offset (its `'p'` marker) is passed, never leased;
//! - a cancelled offset (its `'c'` marker) is passed, never leased (I4);
//! - an untaken message is leased only before its retention end, and
//!   enters the gap from it on, whatever the arithmetic's range (I3).
use super::{AtFrontier, Marks, at_frontier};

#[kani::proof]
fn kani_110_the_frontier_takes_one_arm_and_never_leases_a_passed_offset() {
    let ts: i64 = kani::any();
    let retention_ms: i64 = kani::any();
    let t: i64 = kani::any();
    let (scheduled, cancelled): (bool, bool) = (kani::any(), kani::any());
    let marks = Marks {
        scheduled,
        cancelled,
    };
    let expired = ts.saturating_add(retention_ms) <= t;
    match at_frontier(marks, ts, retention_ms, t) {
        AtFrontier::Scheduled => {
            kani::cover!(true, "a scheduled offset is passed");
            assert!(
                scheduled,
                "only a scheduled marker passes an offset as scheduled"
            );
        }
        AtFrontier::Cancelled => {
            kani::cover!(true, "a cancelled offset is passed");
            assert!(
                !scheduled && cancelled,
                "only a cancelled marker, and no scheduled one, passes it as cancelled"
            );
        }
        AtFrontier::Expired => {
            kani::cover!(true, "an untaken message enters the gap");
            assert!(
                !scheduled && !cancelled,
                "only an unmarked offset enters the gap"
            );
            assert!(
                expired,
                "a message enters the gap only from its retention end"
            );
        }
        AtFrontier::Live => {
            kani::cover!(true, "an untaken message is leased");
            assert!(!scheduled && !cancelled, "a marked offset is never leased");
            assert!(
                !expired,
                "a message is leased only before its retention end"
            );
        }
    }
}

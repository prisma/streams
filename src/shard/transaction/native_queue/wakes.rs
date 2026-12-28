//! Which of a queue's parked claims a commit group wakes (docs/QUEUES-DESIGN.md
//! §6.1), decided from the queue as the group found it and as it leaves it. A
//! woken claim asks the committer again, so a wake that finds nothing takes a
//! turn from every operation of the shard: no more claims are woken than there
//! are messages to find, and one that knows when the next message falls due
//! needs no wake for it.
use super::super::CommitTransaction;
use super::super::overlay::StreamOverlay;
use super::stage::NativeStage;
use crate::shard::waiters::QueueWake;

/// What a claim of a queue could find, as the queue's state tells it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(in crate::shard::transaction) struct Claimable {
    /// Paused or being deleted: a claim answers so at once.
    pub held: bool,
    /// Over its container's share at the shard's bound: live lane pages are
    /// held back while due retries and due scheduled entries still drain.
    pub limited: bool,
    /// The leases the queue's caps leave now.
    pub room: u64,
    /// Whether a message is due now, a sealed one that takes a prepared read
    /// included.
    pub due: bool,
    /// When the next scheduled or retrying message falls due.
    pub next: Option<i64>,
    /// Messages the queue ever leased.
    pub delivered: u64,
}

impl Claimable {
    /// The claims to wake once a group turned this queue into `after`, having
    /// made `became_due` messages due on the way.
    pub(super) fn wakes(self, after: Self, became_due: u32) -> QueueWake {
        if self.held != after.held {
            return QueueWake::All;
        }
        if after.held || after.room == 0 {
            return QueueWake::None;
        }
        let room = u32::try_from(after.room).unwrap_or(u32::MAX);
        // Parked at a cap or held back by the shard bound, no claim was told
        // of untaken lane work now freed to drain.
        let freed = self.room == 0 || (self.limited && !after.limited);
        let count = match (after.due, freed) {
            (false, _) => 0,
            (true, true) => room,
            (true, false) => became_due.min(room),
        };
        // One claim goes on where the group's own stopped: it takes what they
        // left, or learns when the next message falls due, which only the
        // claims that asked since know, and one that leased leaves.
        let leased = after.delivered > self.delivered;
        let left = after.due || after.next.is_some();
        let sooner = after
            .next
            .is_some_and(|at| self.next.is_none_or(|was| at < was));
        let one = (leased || freed) && left || sooner;
        QueueWake::Claims(count.max(u32::from(one)))
    }
}

impl CommitTransaction<'_> {
    /// What a claim of the queue could find at the operation's clock.
    pub(super) fn nq_claimable(&self, local: &StreamOverlay, st: &NativeStage) -> Claimable {
        let s = &st.state;
        let group = u64::from(s.cfg.group.max_in_flight);
        let limited = self.nq_limited(st);
        let capped = s.leased + s.retrying >= s.cfg.max_open_deliveries
            || s.failed >= s.cfg.max_failed_messages;
        let (due, next) = match s.next_available_at() {
            Some(at) if at <= st.now => (true, None),
            next => (!limited && s.frontier < local.fields.next, next),
        };
        Claimable {
            held: s.paused || s.deleting,
            limited,
            room: if capped {
                0
            } else {
                group.saturating_sub(s.leased)
            },
            due,
            next,
            delivered: s.counters.delivered,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Claimable;
    use crate::shard::waiters::QueueWake::{self, All, Claims, None as Nobody};

    const OPEN: Claimable = Claimable {
        held: false,
        limited: false,
        room: 10,
        due: false,
        next: None,
        delivered: 0,
    };

    /// A group that found the queue as the first and left it as the second,
    /// having made so many messages due, wakes these.
    #[test]
    fn a_group_wakes_the_claims_that_can_find_something() {
        let held = Claimable { held: true, ..OPEN };
        let full = Claimable { room: 0, ..OPEN };
        let due = Claimable { due: true, ..OPEN };
        let limited = |c: Claimable| Claimable { limited: true, ..c };
        let room = |room, c: Claimable| Claimable { room, ..c };
        let next = |at| Claimable {
            next: Some(at),
            ..OPEN
        };
        let leased = |c: Claimable| Claimable { delivered: 1, ..c };
        let cases: [(&str, Claimable, Claimable, u32, QueueWake); 23] = [
            ("an ack with room", OPEN, OPEN, 0, Claims(0)),
            ("a send of three", OPEN, due, 3, Claims(3)),
            ("a send of thirty", OPEN, due, 30, Claims(10)),
            (
                "a send its group's claims took",
                OPEN,
                leased(OPEN),
                3,
                Claims(0),
            ),
            ("a send at the cap", full, room(0, due), 3, Nobody),
            ("a pause", OPEN, held, 0, All),
            ("a resume", held, OPEN, 0, All),
            ("a send while paused", held, held, 3, Nobody),
            ("a lease freed, work due", full, room(1, due), 0, Claims(1)),
            ("four freed, work due", full, room(4, due), 0, Claims(4)),
            ("a lease freed, nothing left", full, OPEN, 0, Claims(0)),
            (
                "a lease freed before the next",
                full,
                next(50),
                0,
                Claims(1),
            ),
            ("a claim that left work", due, leased(due), 0, Claims(1)),
            (
                "a claim that took the last",
                due,
                leased(OPEN),
                0,
                Claims(0),
            ),
            (
                "a claim before the next",
                next(50),
                leased(next(50)),
                0,
                Claims(1),
            ),
            (
                "a claim that filled the cap",
                due,
                leased(room(0, due)),
                0,
                Nobody,
            ),
            ("an empty claim", next(50), next(50), 0, Claims(0)),
            ("a first scheduled send", OPEN, next(50), 0, Claims(1)),
            ("a sooner scheduled send", next(50), next(49), 0, Claims(1)),
            ("a later scheduled send", next(50), next(50), 0, Claims(0)),
            ("the next one cancelled", next(50), next(60), 0, Claims(0)),
            (
                "a retry due at the bound",
                limited(OPEN),
                limited(due),
                1,
                Claims(1),
            ),
            (
                "the bound clears with lane work",
                limited(OPEN),
                due,
                0,
                Claims(10),
            ),
        ];
        for (case, found, left, became_due, want) in cases {
            assert_eq!(found.wakes(left, became_due), want, "{case}");
        }
    }
}

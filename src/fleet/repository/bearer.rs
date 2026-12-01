//! A leaf a member bore is held on it one move cooldown, not the return window
//! (GATE-DECISION-s22-join-2026-11-20 Addendum 154 (a); edge change #265 as amended).
//!
//! A split's or a merge's born override exists so that its actor owns and opens the new leaves at
//! the publish (`topology::split::birth`). Nothing moved, so there is no move for the return window
//! to protect; the leaves' first seconds are protected by the move cooldown, here and by count
//! balance's arrival cooldown (Addendum 148 §3). So for return-home and count balance alike, an
//! entry this member wrote at a birth lapses one move cooldown after its stamp.
//!
//! The member remembers in memory which leaves it bore, with each entry's stamp. Nothing is
//! written and no stamp changes meaning, so every other reader of the entry's age (the topology's
//! "no override younger than a move cooldown" above all) reads it as written. An entry naming this
//! member stamped after the birth is a later move's, and keeps the return window. After a restart
//! the record is gone and the stored window applies, which errs on the side of not moving.

use std::collections::HashMap;
use std::sync::Mutex;

use crate::fleet::{OverrideEntry, Overrides};

/// How long a birth is remembered: past it the stored window applies, as after a restart.
const KEPT_MS: i64 = 3_600_000;

/// The leaves this member bore, by the stamp of the entry it wrote for each.
#[derive(Default)]
pub(crate) struct Bearer {
    // mt-lint: allow(name-keyed-map): shard prefix -> its born entry's stamp
    bore: Mutex<HashMap<String, i64>>,
}

impl Bearer {
    /// This member bore `leaves`, whose entries `written` holds as its birth committed them.
    pub(crate) fn bore(&self, written: &Overrides, leaves: &[&str]) {
        let Ok(mut bore) = self.bore.lock() else {
            return;
        };
        for leaf in leaves {
            if let Some(entry) = written.entries.get(*leaf) {
                bore.insert((*leaf).to_owned(), entry.ms);
            }
        }
        let newest = bore.values().copied().max().unwrap_or(i64::MIN);
        bore.retain(|_, ms| *ms > newest.saturating_sub(KEPT_MS));
    }

    /// The windows `me` judges the entries by at `now_ms`, under `fleet`'s configuration.
    pub(crate) fn aged(&self, fleet: &crate::config::FleetConfig, me: &str, now_ms: i64) -> Aged {
        let ms = |secs: u64| i64::try_from(secs.saturating_mul(1000)).unwrap_or(i64::MAX);
        Aged {
            me: me.to_owned(),
            bore: self
                .bore
                .lock()
                .map(|bore| bore.clone())
                .unwrap_or_default(),
            now_ms,
            return_ms: ms(fleet.rebalance_return_secs),
            cooldown_ms: ms(fleet.rebalance_move_cooldown_secs),
        }
    }

    /// Tests: this member forgets every birth, as a restart does.
    #[cfg(test)]
    pub(crate) fn forget(&self) {
        if let Ok(mut bore) = self.bore.lock() {
            bore.clear();
        }
    }
}

/// The window that holds each entry where it is, as one planner pass reads them.
pub(crate) struct Aged {
    me: String,
    // mt-lint: allow(name-keyed-map): shard prefix -> its born entry's stamp
    bore: HashMap<String, i64>,
    now_ms: i64,
    return_ms: i64,
    cooldown_ms: i64,
}

impl Aged {
    /// Tests: every entry lapses once stamped before `aged_before_ms`, as with no birth recorded
    /// and a zero return window at that instant.
    #[cfg(test)]
    pub(crate) fn before(aged_before_ms: i64) -> Self {
        Self {
            me: String::new(),
            bore: HashMap::new(),
            now_ms: aged_before_ms,
            return_ms: 0,
            cooldown_ms: 0,
        }
    }

    /// How long `prefix`'s `entry` holds its leaf: a move cooldown for an entry this member wrote
    /// at the leaf's birth, the return window for any other.
    pub(crate) fn window_ms(&self, prefix: &str, entry: &OverrideEntry) -> i64 {
        let born_here =
            entry.to == self.me && self.bore.get(prefix).is_some_and(|born| entry.ms <= *born);
        if born_here {
            self.cooldown_ms
        } else {
            self.return_ms
        }
    }

    /// Whether `prefix`'s `entry` no longer holds its leaf: stamped before its window.
    pub(crate) fn lapsed(&self, prefix: &str, entry: &OverrideEntry) -> bool {
        entry.ms < self.now_ms.saturating_sub(self.window_ms(prefix, entry))
    }

    /// Whether `prefix`'s `entry` is due back to its home (Addendum 157 (a)): by the document, at
    /// the return window from its stamp, another member's entry `early_ms` sooner; else, for an
    /// entry this member bore, by its own record, a move cooldown from its birth; else not yet.
    pub(crate) fn due(&self, prefix: &str, entry: &OverrideEntry, early_ms: i64) -> Option<Due> {
        let age = self.now_ms.saturating_sub(entry.ms);
        if entry.to != self.me {
            return (age >= self.return_ms.saturating_sub(early_ms)).then_some(Due::Document);
        }
        if age >= self.return_ms {
            Some(Due::Document)
        } else {
            (age >= self.window_ms(prefix, entry)).then_some(Due::Bearer)
        }
    }
}

/// How an entry is due back to its home (Addendum 157 (a)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Due {
    /// By the document: every member reads it alike from the stamp and the window.
    Document,
    /// By the bearer's record alone: a child this member bore, a move cooldown on.
    Bearer,
}

#[cfg(test)]
mod tests {
    use super::{Bearer, KEPT_MS, OverrideEntry, Overrides};

    fn entry(to: &str, ms: i64) -> OverrideEntry {
        OverrideEntry {
            to: to.to_owned(),
            ms,
        }
    }

    fn fleet() -> crate::config::FleetConfig {
        crate::config::FleetConfig {
            rebalance_move_cooldown_secs: 60,
            rebalance_return_secs: 300,
            ..Default::default()
        }
    }

    fn born(bearer: &Bearer, leaves: &[(&str, i64)]) {
        let written = Overrides {
            entries: leaves
                .iter()
                .map(|(leaf, ms)| ((*leaf).to_owned(), entry("streams-1", *ms)))
                .collect(),
            ..Default::default()
        };
        let names: Vec<&str> = leaves.iter().map(|(leaf, _)| *leaf).collect();
        bearer.bore(&written, &names);
    }

    /// **A born entry holds its leaf on its bearer one move cooldown; any other entry the return
    /// window** (Addendum 154 (a)). `streams-1` bore `0` at 1 s. Its entry lapses 60 s after
    /// that, the same entry stamped back (as a test ages it) sooner. An entry naming `streams-1`
    /// stamped after the birth is a count move's or a lag move's back to it, and an entry for
    /// a leaf it did not bear is anyone's move: both keep the 300 s window. So does the same
    /// entry judged by another member, and by the bearer after a restart.
    #[test]
    fn a_born_entry_lapses_a_move_cooldown_after_its_birth_and_a_moves_the_return_window() {
        let bearer = Bearer::default();
        born(&bearer, &[("0", 1_000)]);
        let aged = |me: &str, now_ms: i64| bearer.aged(&fleet(), me, now_ms);
        let born = entry("streams-1", 1_000);
        assert_eq!(aged("streams-1", 0).window_ms("0", &born), 60_000);
        assert!(
            !aged("streams-1", 61_000).lapsed("0", &born),
            "at the cooldown's edge"
        );
        assert!(
            aged("streams-1", 61_001).lapsed("0", &born),
            "past the cooldown"
        );
        let stamped_back = entry("streams-1", 500);
        assert!(aged("streams-1", 60_501).lapsed("0", &stamped_back));
        let moved_back = entry("streams-1", 2_000);
        assert_eq!(aged("streams-1", 0).window_ms("0", &moved_back), 300_000);
        assert!(
            !aged("streams-1", 200_000).lapsed("0", &moved_back),
            "a move's"
        );
        assert!(
            !aged("streams-1", 200_000).lapsed("1", &born),
            "not born here"
        );
        assert!(
            !aged("streams-2", 200_000).lapsed("0", &born),
            "another's view"
        );
        bearer.forget();
        assert!(
            !aged("streams-1", 200_000).lapsed("0", &born),
            "after a restart"
        );
        assert!(
            aged("streams-1", 301_001).lapsed("0", &born),
            "the stored window"
        );
    }

    /// **An entry is due by the document at its window, another member's `early_ms` sooner, and a
    /// born one due to its bearer alone a move cooldown on** (Addendum 157 (a)). `streams-1` bore `0`
    /// at 0 s and holds `1` by a move at 0 s; `streams-2` holds `2` at 0 s.
    #[test]
    fn an_entry_is_due_by_the_document_at_its_window_and_a_born_one_to_its_bearer_sooner() {
        use super::Due::{Bearer as Born, Document};
        let bearer = Bearer::default();
        born(&bearer, &[("0", 0)]);
        let due = |me: &str, now_ms: i64, prefix: &str, to: &str| {
            bearer
                .aged(&fleet(), me, now_ms)
                .due(prefix, &entry(to, 0), 2_000)
        };
        assert_eq!(
            due("streams-1", 59_999, "0", "streams-1"),
            None,
            "born, young"
        );
        assert_eq!(due("streams-1", 60_000, "0", "streams-1"), Some(Born));
        assert_eq!(due("streams-1", 300_000, "0", "streams-1"), Some(Document));
        assert_eq!(
            due("streams-1", 299_999, "1", "streams-1"),
            None,
            "a move's"
        );
        assert_eq!(due("streams-1", 300_000, "1", "streams-1"), Some(Document));
        assert_eq!(due("streams-1", 297_999, "2", "streams-2"), None);
        assert_eq!(
            due("streams-1", 298_000, "2", "streams-2"),
            Some(Document),
            "another's, the allowance early"
        );
        assert_eq!(
            due("streams-2", 60_000, "0", "streams-1"),
            None,
            "the bearer's birth is its own"
        );
    }

    /// **A birth is remembered an hour** and the record is bounded by it: a leaf born an hour
    /// before the newest birth is forgotten (the stored window applies), and a later one kept.
    #[test]
    fn a_birth_an_hour_before_the_newest_is_forgotten() {
        let bearer = Bearer::default();
        born(&bearer, &[("0", 1_000), ("1", 1_001)]);
        born(&bearer, &[("10", 1_000 + KEPT_MS)]);
        let aged = bearer.aged(&fleet(), "streams-1", 1_000 + KEPT_MS);
        assert_eq!(aged.window_ms("0", &entry("streams-1", 1_000)), 300_000);
        assert_eq!(aged.window_ms("1", &entry("streams-1", 1_001)), 60_000);
    }
}

//! The inputs a planner judged a member's share by, as one field of its line
//! (GATE-DECISION-s22-join-2026-11-20 Addendum 124, diagnosis only): count balance's move and
//! return-home's hold or return each carry them, so a record leg answers "why did this leaf move"
//! from one line. No stable-key promise.
use std::fmt;

/// What one judgement of a member's share read.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Inputs {
    /// The fair share the rule judged by.
    pub(super) share: usize,
    /// The members the share divides by (those within the count).
    pub(super) members: Vec<String>,
    /// The leaves of the topology.
    pub(super) leaves: usize,
    /// What the judged member holds: count balance's mover, return-home's home.
    pub(super) holdings: usize,
    /// The shards that member holds in reserve for its own live split.
    pub(super) reserved: usize,
    /// The age of the entry placing the leaf, when there is one.
    pub(super) entry_age_ms: Option<i64>,
}

/// The fair share of `total` over `members`: ceil(total / members), every shard with none.
pub(super) fn share(total: usize, members: usize) -> usize {
    total.div_ceil(members.max(1))
}

impl fmt::Display for Inputs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let age = self
            .entry_age_ms
            .map_or_else(|| "none".to_string(), |ms| ms.to_string());
        write!(
            f,
            "share={} members={} leaves={} holdings={} reserved={} entry_age_ms={age}",
            self.share,
            self.members.join(","),
            self.leaves,
            self.holdings,
            self.reserved,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::{Inputs, share};

    /// The share rounds up over the members, and a cell with none gives one member every shard.
    #[test]
    fn the_share_rounds_up_over_the_members() {
        assert_eq!(
            [share(8, 7), share(7, 7), share(0, 3), share(5, 0)],
            [2, 1, 0, 5]
        );
    }

    /// The line's field names every input, with its entry's age or `none`.
    #[test]
    fn the_field_names_every_input() {
        let inputs = Inputs {
            share: 2,
            members: vec!["streams-1".into(), "streams-2".into()],
            leaves: 8,
            holdings: 1,
            reserved: 3,
            entry_age_ms: Some(14_560),
        };
        assert_eq!(
            inputs.to_string(),
            "share=2 members=streams-1,streams-2 leaves=8 holdings=1 reserved=3 entry_age_ms=14560"
        );
        let without = Inputs {
            entry_age_ms: None,
            ..inputs
        };
        assert!(without.to_string().ends_with(" entry_age_ms=none"));
    }
}

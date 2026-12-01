//! The inputs a planner judged a member's share by, as one field of its line
//! (GATE-DECISION-s22-join-2026-11-20 Addendum 124, diagnosis only): count balance's move and
//! return-home's hold or return each carry them, so a record leg answers "why did this leaf move"
//! from one line. No stable-key promise.
use std::collections::HashMap;
use std::fmt;

use super::planning::Candidacy;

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
    /// Each heartbeat the judgement read, by member name, with its age at the read (Addendum 148 §3).
    pub(super) beats: Vec<(String, i64)>,
}

/// The heartbeats a planner read, by member name, each with its age on the reader's clock.
// mt-lint: allow(name-keyed-map): fleet instance -> its candidacy
pub(super) fn beats(candidacies: &HashMap<String, Candidacy>) -> Vec<(String, i64)> {
    let mut beats: Vec<_> = candidacies
        .iter()
        .map(|(member, candidacy)| (member.clone(), candidacy.age_ms()))
        .collect();
    beats.sort_unstable();
    beats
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
        let beats: Vec<String> = self
            .beats
            .iter()
            .map(|(m, ms)| format!("{m}:{ms}"))
            .collect();
        let beats = if beats.is_empty() {
            "none".to_string()
        } else {
            beats.join(",")
        };
        write!(
            f,
            "share={} members={} leaves={} holdings={} reserved={} entry_age_ms={age} beats={beats}",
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
    use super::{Inputs, beats, share};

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
            beats: vec![("streams-1".into(), 120), ("streams-2".into(), -40)],
        };
        assert_eq!(
            inputs.to_string(),
            "share=2 members=streams-1,streams-2 leaves=8 holdings=1 reserved=3 entry_age_ms=14560 \
             beats=streams-1:120,streams-2:-40"
        );
        let without = Inputs {
            entry_age_ms: None,
            beats: Vec::new(),
            ..inputs
        };
        assert!(
            without
                .to_string()
                .ends_with(" entry_age_ms=none beats=none")
        );
    }

    /// The beats read are every candidacy's, by member name, each aged on the reader's clock.
    #[test]
    fn the_beats_read_are_named_in_order_with_their_ages() {
        let beat = |instance: &str, ts_ms: i64| -> crate::fleet::Heartbeat {
            let doc = format!(
                r#"{{"instance":"{instance}","ts_ms":{ts_ms},"rps":0.0,"owned_shards":[],"draining":false}}"#
            );
            serde_json::from_str(&doc).unwrap()
        };
        let candidacies = [
            ("streams-2", 9_000),
            ("streams-10", 10_500),
            ("streams-1", 7_250),
        ]
        .map(|(m, ts)| (m.to_string(), beat(m, ts).candidacy(10_000)))
        .into_iter()
        .collect();
        let named = |m: &str, ms| (m.to_string(), ms);
        assert_eq!(
            beats(&candidacies),
            [
                named("streams-1", 2_750),
                named("streams-10", -500),
                named("streams-2", 1_000)
            ]
        );
    }
}

//! Count balance's planner inputs on its move line (GATE-DECISION-s22-join-2026-11-20 Addendum
//! 124, diagnosis only).
use super::{FleetRead, document_owners};
use crate::fleet::share_line::{self, Inputs};

impl FleetRead {
    /// The inputs [`FleetRead::plan`] judged `me`'s share by when it moved `prefix`: the share over
    /// the leaves of `prefixes` and every member's reserve, the members within the count it divides
    /// by, the leaves, the leaves `me` holds by the document, its reserve, and the age at `now_ms` of
    /// the entry placing `prefix`.
    pub(super) fn judged(
        &self,
        prefixes: &[String],
        me: &str,
        prefix: &str,
        now_ms: i64,
    ) -> Inputs {
        let owners = document_owners(prefixes, &self.active, &self.overrides);
        let reserve = |held: &u32| usize::try_from(*held).unwrap_or(usize::MAX);
        let reserved: usize = self.reserved.values().map(reserve).sum();
        let members = crate::fleet::record::sharing(&self.active, self.count);
        Inputs {
            share: share_line::share(owners.len() + reserved, members.len()),
            members,
            leaves: prefixes.len(),
            holdings: owners.iter().filter(|(_, owner)| owner == me).count(),
            reserved: self.reserved.get(me).map_or(0, reserve),
            entry_age_ms: self
                .overrides
                .entries
                .get(prefix)
                .map(|entry| now_ms - entry.ms),
            beats: self.beats.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::FleetRead;
    use crate::fleet::share_line::Inputs;
    use crate::fleet::{OverrideEntry, Overrides};

    /// The move line's inputs: six leaves, five by entries naming `streams-1`, over three members
    /// within a count of two, with `streams-2` reserving two shards, give a share of four (eight
    /// shards over two members); the entry's age is read at the line's instant, and a leaf with no
    /// entry has none; the beats read are carried as read.
    #[test]
    fn the_move_line_names_the_inputs_the_plan_judged_by() {
        let active: Vec<String> = ["streams-1", "streams-2", "streams-3"]
            .map(String::from)
            .to_vec();
        let prefixes: Vec<String> = (0..6).map(|k| format!("{k:03b}")).collect();
        let entry = |ms| OverrideEntry {
            to: "streams-1".to_string(),
            ms,
        };
        let read = FleetRead {
            active,
            count: 2,
            lags: std::collections::HashMap::new(),
            reserved: [("streams-2".to_string(), 2)].into_iter().collect(),
            sources: Vec::new(),
            overrides: Overrides {
                entries: prefixes[..5]
                    .iter()
                    .map(|prefix| (prefix.clone(), entry(1_000)))
                    .collect(),
                ..Default::default()
            },
            aged: crate::fleet::repository::bearer::Aged::before(0),
            join_pending: false,
            beats: vec![("streams-2".to_string(), 1_500)],
        };
        let judged = read.judged(&prefixes, "streams-1", "000", 5_000);
        let holdings = judged.holdings;
        assert_eq!(
            judged,
            Inputs {
                share: 4,
                members: vec!["streams-1".to_string(), "streams-2".to_string()],
                leaves: 6,
                holdings,
                reserved: 0,
                entry_age_ms: Some(4_000),
                beats: read.beats.clone(),
            }
        );
        assert!(
            (5..=6).contains(&holdings),
            "five entries, and the sixth leaf by its home"
        );
        let reserving = read.judged(&prefixes, "streams-2", "101", 5_000);
        assert_eq!((reserving.reserved, reserving.entry_age_ms), (2, None));
    }
}

//! Count balance's premise, re-checked by its move's commit on the document it replaces (ruling
//! L12 B): the plan is read before the move's hold, and another mover on the same giver (a
//! return-home on the fleet tick) can commit in between. When the document read at the commit no
//! longer has this instance owing `to` a leaf, by the share rule or the spread rule [`pick()`]
//! planned by, nothing is written and the move ends `Kept`.
//!
//! [`pick()`]: super::pick::pick
use super::{FleetRead, Overrides, RESERVED, document_owners, gapped};
use crate::fleet::record::sharing;

/// Count balance's move to `to`, and the inputs it was planned over other than the overrides
/// document: the leaves, the ring, the members within the count, and each member's reserve.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Balance {
    to: String,
    prefixes: Vec<String>,
    active: Vec<String>,
    sharing: Vec<String>,
    phantoms: Vec<(String, String)>,
}

impl std::fmt::Debug for Balance {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Balance").field("to", &self.to).finish()
    }
}

impl Balance {
    /// The member the move gives the leaf to.
    pub(crate) fn to(&self) -> &str {
        &self.to
    }

    /// Whether `me` still owes `to` a leaf over `doc`: past the share while `to` is below it, or,
    /// with no member past the share and no leaf on a member beyond the count, two more than `to`.
    pub(crate) fn owed(&self, doc: &Overrides, me: &str) -> bool {
        let mut owners = document_owners(&self.prefixes, &self.active, doc);
        owners.extend(self.phantoms.iter().cloned());
        let count = |member: &str| owners.iter().filter(|(_, owner)| owner == member).count();
        let share = super::pick::fair_share(owners.len(), self.sharing.len());
        let (mine, theirs) = (count(me), count(&self.to));
        if self.sharing.iter().any(|member| count(member) > share) {
            return mine > share && theirs < share;
        }
        let leaving = owners
            .iter()
            .any(|(_, owner)| !self.sharing.contains(owner));
        !leaving && gapped(mine, theirs)
    }
}

impl FleetRead {
    /// Each member's reserved shards as owners: they count as shards it holds and never move.
    pub(super) fn phantoms(&self) -> Vec<(String, String)> {
        self.reserved
            .iter()
            .flat_map(|(member, reserved)| {
                (0..*reserved).map(move |n| (format!("{RESERVED}{member}/{n}"), member.clone()))
            })
            .collect()
    }

    /// The premise of the move to `to` planned over `prefixes`.
    pub(super) fn premise(&self, prefixes: &[String], to: &str) -> Balance {
        Balance {
            to: to.to_owned(),
            prefixes: prefixes.to_vec(),
            active: self.active.clone(),
            sharing: sharing(&self.active, self.count),
            phantoms: self.phantoms(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::FleetRead;
    use crate::fleet::{OverrideEntry, Overrides};

    /// Every leaf placed by an entry: `held[i]` on `streams-<i+1>`, leaves numbered in order.
    fn placed(held: &[usize]) -> (Vec<String>, Overrides) {
        let mut leaves = Vec::new();
        let mut doc = Overrides::default();
        for (member, n) in held.iter().enumerate() {
            for _ in 0..*n {
                let prefix = format!("{:04b}", leaves.len());
                let to = format!("streams-{}", member + 1);
                doc.entries
                    .insert(prefix.clone(), OverrideEntry { to, ms: 1 });
                leaves.push(prefix);
            }
        }
        (leaves, doc)
    }

    fn read(members: usize, count: u64, reserved: &[(&str, u32)]) -> FleetRead {
        FleetRead {
            active: (1..=members).map(|k| format!("streams-{k}")).collect(),
            count,
            lags: std::collections::HashMap::new(),
            reserved: reserved
                .iter()
                .map(|(member, n)| ((*member).to_string(), *n))
                .collect(),
            sources: Vec::new(),
            overrides: Overrides::default(),
            aged: crate::fleet::repository::bearer::Aged::before(0),
            join_pending: false,
            beats: Vec::new(),
        }
    }

    /// Whether `streams-2` owes `to` a leaf over the document placing `held`, by the premise of a
    /// move planned over the same leaves.
    fn owed(read: &FleetRead, held: &[usize], to: &str) -> bool {
        let (leaves, doc) = placed(held);
        read.premise(&leaves, to).owed(&doc, "streams-2")
    }

    /// L11's 11.52 move, by the share rule: planned while `streams-2` held two of three leaves
    /// (share one over three members), it is owed while the document still has them there, and no
    /// longer once the return-home of one of them committed first; `to` must be below the share,
    /// and a member's reserve counts as a leaf it holds.
    #[test]
    fn a_count_move_is_owed_only_while_the_document_still_has_the_giver_past_the_share() {
        let three = read(3, 3, &[]);
        assert!(
            owed(&three, &[1, 2, 0], "streams-3"),
            "two over a share of one"
        );
        assert!(
            !owed(&three, &[1, 1, 1], "streams-3"),
            "one each: nothing owed"
        );
        assert!(
            !owed(&three, &[1, 2, 0], "streams-1"),
            "streams-1 is at the share"
        );
        let reserving = read(3, 3, &[("streams-3", 1)]);
        assert!(
            !owed(&reserving, &[0, 2, 0], "streams-3"),
            "a reserve counts as held"
        );
        assert!(
            owed(&reserving, &[0, 2, 0], "streams-1"),
            "share one over three"
        );
    }

    /// **The share rule decides only past the share**: with `streams-1` past a share of two,
    /// `streams-2` at the share owes nothing, though `streams-3` is below it (a giver at the
    /// share gives nothing by the share rule, and the spread rule does not apply while a member
    /// is past it).
    #[test]
    fn a_giver_at_the_share_owes_nothing_while_another_member_is_past_it() {
        let three = read(3, 3, &[]);
        assert!(
            !owed(&three, &[3, 2, 1], "streams-3"),
            "streams-1 past the share, the giver at it"
        );
        assert!(
            owed(&three, &[2, 3, 1], "streams-3"),
            "the giver past the share"
        );
    }

    /// **A count move's log names its target alone** (`handoff`'s `?change` lines): the premise's
    /// leaves, ring and reserves stay out of the line.
    #[test]
    fn a_balance_debug_names_its_target_alone() {
        let (leaves, _) = placed(&[1, 2, 0]);
        let balance = read(3, 3, &[]).premise(&leaves, "streams-3");
        assert_eq!(
            format!("{:?}", crate::fleet::handoff::Change::Balance(balance)),
            r#"Balance(Balance { to: "streams-3" })"#
        );
    }

    /// **A pin the tie rule keeps is no dead lock** (the lead's condition on L12 C item 6): a join's
    /// pin is an entry stamped 0, past every window, so count balance may move its leaf when its
    /// own rule calls for it. `streams-1` holds 00 and 01 by young entries and 1 by a pin: three
    /// past a share of one, and the pin is the leaf it gives.
    #[test]
    fn count_balance_moves_a_pinned_leaf_when_its_rule_calls_for_it() {
        let entry = |ms| OverrideEntry {
            to: "streams-1".to_string(),
            ms,
        };
        let mut read = read(3, 3, &[]);
        read.lags = [("streams-2".to_string(), 0)].into_iter().collect();
        read.aged = crate::fleet::repository::bearer::Aged::before(1);
        let entries = [("00", entry(1)), ("01", entry(1)), ("1", entry(0))];
        read.overrides.entries = entries.map(|(p, e)| (p.to_string(), e)).into();
        let leaves: Vec<String> = ["00", "01", "1"].map(String::from).to_vec();
        assert_eq!(
            read.plan(&leaves, "streams-1", |_| true),
            Some(("1".to_string(), "streams-2".to_string()))
        );
    }

    /// With no member past the share, the spread rule: owed at two more than `to`, not at one, and
    /// not while a leaf sits on a member beyond the count (its own leave moves it).
    #[test]
    fn a_spread_move_is_owed_at_a_gap_of_two_and_never_while_a_leaver_holds_a_leaf() {
        let three = read(3, 3, &[]);
        assert!(owed(&three, &[0, 2, 2], "streams-1"), "two more, share two");
        assert!(!owed(&three, &[1, 2, 1], "streams-1"), "one more");
        let leaving = read(3, 2, &[]);
        assert!(
            owed(&leaving, &[1, 3, 0], "streams-1"),
            "share two over two: past it"
        );
        assert!(
            !owed(&leaving, &[1, 3, 1], "streams-1"),
            "a leaver holds a leaf"
        );
    }
}

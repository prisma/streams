//! A split's own rise (the lead's ruling L14 fix 2', S4-DESIGN §10.1 rule 1 as amended): the fleet
//! settle and the override cooldown that hold a split come, while a scale-out goes on, from the
//! previous split's own grow and the move that lands its joiner. A split is not held by them when
//! they come from nothing else:
//! - (a) the topology's latest version is a split's publish (`split_published`);
//! - (b) the fleet's split demand is above 0;
//! - (c) the published count is the topology's leaf count: the grow the split made room for, since
//!   the count never passes the shards (S4 §10.1 rule 4);
//! - (d) no join or leave is pending: the overrides document lists exactly the ordinals within the
//!   count. A join is in flight while its joiner is unlisted, and its pins (`join::PIN_MS`: a leaf a
//!   member holds for the joiner) with it; a pin a member keeps once the joiner is listed is the
//!   placement return-home holds, no join, and does not hold the split (the lead's ruling L17);
//! - (e) every override younger than the move cooldown was made at or after the count's publish
//!   and names the newest ordinal within the count: the moves that land the joiner.
//!
//! The one-operation-at-a-time rules (the live intent, the topology cooldown) and every per-leaf
//! hold (a move's claim on its engine, a leaf's arrival cooldown) are not exempted. A pending join
//! still holds every split for the full settle (GATE-DECISION-s22-join-2026-11-20 Addendum 94 §2,
//! 02d5fb83c).

use super::record::ordinal;
use super::{Desired, Overrides};
use crate::topology::model::ShardSet;

/// Whether `shards`' version is a split's publish: two homes born at it, each with one parent (a
/// merge's publish bears one home of two parents; a cell's first version, homes of none).
pub(crate) fn split_published(shards: &ShardSet) -> bool {
    let born = shards
        .homes
        .values()
        .filter(|home| home.born_version == shards.version);
    let born: Vec<usize> = born.map(|home| home.parents.len()).collect();
    born == [1, 1]
}

/// Whether the fleet's young count and young overrides come only from a split's own rise at `now_ms`
/// (the module's (a) to (e)), over the topology `shards`, the split demand `demand`, the documents
/// `desired` and `overrides`, and the move cooldown `move_cooldown_ms`.
pub(crate) fn own_rise(
    shards: &ShardSet,
    demand: u64,
    desired: Option<&Desired>,
    overrides: &Overrides,
    (now_ms, move_cooldown_ms): (i64, i64),
) -> bool {
    let Some(desired) = desired else {
        return false;
    };
    let leaves = u64::try_from(shards.leaves.len()).unwrap_or(u64::MAX);
    split_published(shards)
        && demand > 0
        && desired.count == leaves
        && landed(desired.count, overrides)
        && overrides.entries.values().all(|entry| {
            let young = now_ms.saturating_sub(entry.ms) < move_cooldown_ms;
            !young || landing(desired, entry)
        })
}

/// Whether the overrides document lists exactly the ordinals within `count`: no joiner unlisted (a
/// join in flight, its pins with it) and no member beyond the count (a leave).
fn landed(count: u64, overrides: &Overrides) -> bool {
    let Some(members) = overrides.members.as_deref() else {
        return false;
    };
    let within = ordinal(count);
    let listed = |name: &String| members.iter().any(|member| &member.name == name);
    within.iter().all(listed) && members.iter().all(|member| within.contains(&member.name))
}

/// Whether `entry` is a move that lands the rise's joiner: made at or after the count's publish,
/// naming the newest ordinal within the count.
fn landing(desired: &Desired, entry: &super::OverrideEntry) -> bool {
    let newest = ordinal(desired.count).pop();
    entry.ms >= desired.computed_at_ms && newest.as_ref() == Some(&entry.to)
}

#[cfg(test)]
mod tests;

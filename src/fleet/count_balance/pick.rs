//! The count move's choice: the fair share's rule, and the spread rule while no member is past the
//! share (the lead's ruling L5 on GATE-DECISION-s22-join-2026-11-20, edge change #236 amendment
//! S1). On confirm-26dcd1f7b's 70k step five leaves over four members stood at 2-2-1-0 for 19 s:
//! nobody was past ceil(5/4) = 2, so the member holding none never received, and the two holding
//! two ran out of admission while it idled.

use std::cmp::Reverse;
use std::collections::HashMap;

/// The gap the spread rule closes: a member holding this many more leaves than a healthy member
/// gives it one, while no member is past the share. One leaf more is the most an even spread can
/// leave (five leaves over four members), so a gap of two is the first that a move narrows.
const GAP: usize = 2;

/// The fair share of `shards` over `members`: ceil(shards / members), and
/// every shard while there is no member.
pub(super) fn fair_share(shards: usize, members: usize) -> usize {
    shards.div_ceil(members.max(1))
}

/// Whether a member owning `owned` of `shards` is past the fair share over
/// `members`.
pub(super) fn past_share(owned: usize, shards: usize, members: usize) -> bool {
    owned > fair_share(shards, members)
}

/// Whether a member owning `owned` leaves holds a whole gap more than one owning `fewest`: the
/// spread rule's giver, and its receiver.
pub(super) fn gapped(owned: usize, fewest: usize) -> bool {
    owned >= fewest.saturating_add(GAP)
}

/// The move that brings `me` one shard closer to an even spread, given each shard's owner: the
/// first by name of `me`'s shards that `movable` admits, to a healthy active member.
///
/// - **Past the share.** While any member owns more than the fair share, only those members move,
///   each to a member below the share. Members past the share move at the same ticks, so each takes
///   a different target: the one at its own rank, by name, among the members past the share, of
///   the members below it ordered by fewest shards.
/// - **The spread rule.** While none is past the share, a member owning a gap more than a healthy
///   member gives one to it ([`spread_target`]); not while a member beyond the count (`owners`
///   naming one not `active`) still holds a shard, which its leave places.
///
/// Only a shard `movable` admits moves: one here a move cooldown (A148 §3) with no override naming
/// a member, or one past the return window (F2 A5), so a count move never undoes a recent lag,
/// count or return move. None when `me` owes nothing by either rule, or no member may take a shard,
/// or none of its shards may move.
pub(crate) fn pick(
    owners: &[(String, String)],
    active: &[String],
    me: &str,
    healthy: impl Fn(&str) -> bool,
    movable: impl Fn(&str) -> bool,
) -> Option<(String, String)> {
    let share = fair_share(owners.len(), active.len());
    let mut counts: HashMap<&str, usize> = active.iter().map(|m| (m.as_str(), 0)).collect();
    for (_, owner) in owners {
        if let Some(count) = counts.get_mut(owner.as_str()) {
            *count += 1;
        }
    }
    let count = |member: &str| counts.get(member).copied().unwrap_or(0);
    let mut over: Vec<&str> = active
        .iter()
        .map(String::as_str)
        .filter(|m| count(m) > share)
        .collect();
    over.sort_unstable();
    let to = if over.is_empty() {
        // A member beyond the count that still holds shards is leaving: its leave places them, so
        // a spread move now would be one that placement makes moot (Addendum 41 B item 2).
        let leaving = owners.iter().any(|(_, o)| !counts.contains_key(o.as_str()));
        if leaving {
            return None;
        }
        spread_target(active, me, &count, &healthy)?
    } else {
        // A member within the share, or none of the ring, has no rank.
        let rank = over.iter().position(|m| *m == me)?;
        let mut below: Vec<&String> = active
            .iter()
            .filter(|m| m.as_str() != me && healthy(m) && count(m) < share)
            .collect();
        below.sort_unstable_by_key(|m| (count(m), m.as_str()));
        *below.get(rank % below.len().max(1))?
    };
    let prefix = owners
        .iter()
        .filter(|(prefix, owner)| owner == me && movable(prefix))
        .map(|(prefix, _)| prefix)
        .min()?;
    Some((prefix.clone(), to.clone()))
}

/// The spread rule's target for `me`: the givers are the members owning a gap more than some
/// healthy member, ranked by most shards, then by name; `me` at rank `r` takes the `r`-th of its
/// own receivers (the healthy members it owns a gap more than, by fewest shards, then by name), and
/// none when it has fewer. So two givers never take one receiver at the same ticks, and a move
/// leaves the giver at least as many as its receiver: it never opens the gap it closes.
fn spread_target<'a>(
    active: &'a [String],
    me: &str,
    count: &impl Fn(&str) -> usize,
    healthy: &impl Fn(&str) -> bool,
) -> Option<&'a String> {
    let receivers = |giver: &str| -> Vec<&'a String> {
        let gapped_below = |m: &&String| {
            m.as_str() != giver && healthy(m.as_str()) && gapped(count(giver), count(m))
        };
        active.iter().filter(gapped_below).collect()
    };
    let mut givers: Vec<&str> = active
        .iter()
        .map(String::as_str)
        .filter(|giver| !receivers(giver).is_empty())
        .collect();
    givers.sort_unstable_by_key(|giver| (Reverse(count(giver)), *giver));
    let rank = givers.iter().position(|giver| *giver == me)?;
    let mut mine = receivers(me);
    mine.sort_unstable_by_key(|m| (count(m), m.as_str()));
    mine.get(rank).copied()
}

//! What a topology operation does with its sources' usage rows (layout 10,
//! `billing::project_usage`): each row is closed at the operation's instant and
//! handed to one child, which sends it on, and every child counts the streams it
//! was given from that instant. A source's own rows are left as they are: it
//! serves them again if the operation rolls back, and is never read if it does not.
use super::sentinel::Row;
use crate::billing::project_usage::{handed_over, mark_row};
use crate::shard::ShardEngine;

/// Count `source`'s streams, if a split or a merge that made it left them
/// uncounted: until then its rows cannot be closed. Before the pause, for it
/// reads the whole log.
pub(super) async fn count(source: &ShardEngine) -> Result<(), String> {
    let counted = source.count_project_usage().await;
    counted.map_err(|e| format!("{}: usage count: {e}", source.prefix))
}

/// The usage rows of the child that takes its sources' over, from their
/// sentinel `rows` and `homes`: each row closed now, and the mark that the
/// child's streams are not counted yet.
pub(super) fn rows<'a>(
    rows: impl Iterator<Item = (&'a Vec<u8>, &'a Vec<u8>)>,
    homes: &[u32],
) -> Result<Vec<Row>, String> {
    let now = crate::billing::billing_now_ms();
    let mut handed = handed_over(rows, homes, now)?;
    handed.push(mark_row(now));
    Ok(handed)
}

/// Hands the parent's usage rows (among its sentinel `rows`) to the first
/// child of a split's `plan`, each child's rows and counts, and the mark alone
/// to the other.
pub(super) fn seed<C>(plan: &mut [(Vec<Row>, C)], parent: &[Row], home: u32) -> Result<(), String> {
    let mut usage = rows(parent.iter().map(|(key, value)| (key, value)), &[home])?;
    for (routed, _) in plan {
        let mark = usage.last().cloned();
        routed.append(&mut usage);
        usage.extend(mark);
    }
    Ok(())
}

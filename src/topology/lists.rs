//! A topology operation's lineage-list PUTs (S4-DESIGN §7.3, S6-DESIGN §7 step 2;
//! GATE-DECISION-s22-join-2026-11-20 Addenda 141 and 143). A split and a merge PUT one list per
//! ancestor home a child holds in Preparing, and the pause PUTs the few its delta adds. Each step's
//! lists go up `FAN_OUT` at a time, so a step over N homes takes about N / 16 store rounds, not N.
//!
//! A step returns only once none of its PUTs is in flight, in success or failure (Addendum 141
//! (a)): after a failure no further PUT starts, and every one already sent is driven to its end
//! before the error returns. The rollback's deletes, which run after, so see every list that
//! landed; a list landing after its rollback would be left behind.

use std::sync::atomic::{AtomicBool, Ordering};

use futures_util::StreamExt;
use object_store::{ObjectStore, ObjectStoreExt};

use super::split::Lists;
use crate::spill::lineage;

/// Lineage-list PUTs in flight at once, per step.
pub(crate) const FAN_OUT: usize = 16;

/// One list to PUT: its path and its body.
pub(crate) type Put = (String, Vec<u8>);

/// Where a holder's list lives under a root: `lineage::reference_list_path` or
/// `lineage::supplementary_list_path`.
pub(crate) type PathOf = fn(&str, u32) -> String;

/// `holder`'s `lists` added to `puts`, each at `path_of(root_of(home), holder)`.
pub(crate) fn add(
    puts: &mut Vec<Put>,
    holder: u32,
    lists: &Lists,
    root_of: impl Fn(u32) -> Result<String, String>,
    path_of: PathOf,
) -> Result<(), String> {
    for (home, entries) in lists {
        puts.push((path_of(&root_of(*home)?, holder), lineage::encode(entries)));
    }
    Ok(())
}

/// `puts` through `store`, `FAN_OUT` at a time (`each`).
pub(crate) async fn put(store: &dyn ObjectStore, puts: Vec<Put>) -> Result<(), String> {
    each(puts, |(path, body)| async move {
        let at = object_store::path::Path::from(path.as_str());
        store
            .put(&at, body.into())
            .await
            .map(drop)
            .map_err(|e| format!("{path}: {e}"))
    })
    .await
}

/// Each of `puts` through `put`, `FAN_OUT` at a time: `Ok` once every one landed. On a failure no
/// further one starts, every one started is driven to its end, and the first error returns.
async fn each<F, Fut>(puts: Vec<Put>, put: F) -> Result<(), String>
where
    F: Fn(Put) -> Fut,
    Fut: std::future::Future<Output = Result<(), String>>,
{
    let failed = AtomicBool::new(false);
    let sent = futures_util::stream::iter(puts)
        .take_while(|_| futures_util::future::ready(!failed.load(Ordering::Acquire)));
    let mut landing = sent.map(put).buffer_unordered(FAN_OUT);
    let mut first = None;
    while let Some(landed) = landing.next().await {
        if let Err(e) = landed {
            failed.store(true, Ordering::Release);
            first.get_or_insert(e);
        }
    }
    first.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests;

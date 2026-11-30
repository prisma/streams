//! The lineage sweep of a retired home (S6-DESIGN §4 steps 3-4, L6): under a
//! retired home's root, every segment and run-index object that no holder
//! still holds is deleted. A holder is a current leaf with a reference list
//! under the root. What it holds is its list less the releases it logged, or
//! nothing once its released-all marker exists.
//!
//! The caller decides that the home is retired, who the holders are and when
//! (S4's topology snapshot, held for `LINEAGE_GRACE`, and no live intent
//! naming the home: §4 steps 1-2). This sweep decides only on the evidence
//! under the root, and refuses to decide on any of it it cannot read. A
//! holder's list or a log that does not decode, or a declared holder without
//! a list, stops the sweep before any DELETE.

use std::collections::BTreeSet;

use futures_util::StreamExt;
use object_store::ObjectStoreExt;
use object_store::path::Path;

use super::GcError;
use crate::shard::ShardEngine;
use crate::spill::gc::ObjectKind;
use crate::spill::lineage::{self, Entry};

/// What one lineage sweep did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct LineageSweep {
    /// Segment and run-index objects listed under the root.
    pub(crate) listed: u64,
    /// Of them, held by some holder and kept.
    pub(crate) held: u64,
    pub(crate) deleted: u64,
}

fn store(e: &object_store::Error) -> GcError {
    GcError::Store(e.to_string())
}

impl ShardEngine {
    /// One sweep of the retired home whose root is `root`, whose holders are
    /// `holders` (see the module).
    pub(crate) async fn sweep_lineage(
        &self,
        root: &str,
        holders: &[u32],
    ) -> Result<LineageSweep, GcError> {
        // A topology operation holds collection off on this engine (S4 §5.1): no
        // delete until it is over.
        if self.gc_state().gate.collection_off() {
            return Ok(LineageSweep::default());
        }
        let mut held = BTreeSet::new();
        for holder in holders {
            let Some(own) = self.held_by(root, *holder).await? else {
                return Err(GcError::Index(format!(
                    "holder {holder} has no reference list under {root}"
                )));
            };
            held.extend(own);
        }
        let mut report = LineageSweep::default();
        for kind in ObjectKind::ALL {
            let unheld = self.unheld(root, kind, &held, &mut report).await?;
            for location in unheld {
                match self.data_store.delete(&location).await {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => (),
                    Err(e) => return Err(store(&e)),
                }
                crate::spill::cache::evict_object(
                    &self.layout.seal.fold.cache_scope,
                    location.as_ref(),
                );
                report.deleted += 1;
            }
        }
        Ok(report)
    }

    /// The objects of `kind` under `root` that `held` lacks, counted into
    /// `report` as listed and held.
    async fn unheld(
        &self,
        root: &str,
        kind: ObjectKind,
        held: &BTreeSet<Entry>,
        report: &mut LineageSweep,
    ) -> Result<Vec<Path>, GcError> {
        let prefix = Path::from(format!("{root}/{}/", kind.dir()));
        let mut listing = self.data_store.list(Some(&prefix));
        let mut unheld = Vec::new();
        while let Some(meta) = listing.next().await {
            let location = meta.map_err(|e| store(&e))?.location;
            let Some(entry) = entry_of(kind, &location) else {
                continue;
            };
            report.listed += 1;
            if held.contains(&entry) {
                report.held += 1;
            } else {
                unheld.push(location);
            }
        }
        Ok(unheld)
    }

    /// What `holder` still holds under `root`: its reference list (with its
    /// supplementary list, if any) less its logged releases, or nothing once its released-all marker exists;
    /// `None` when it has no reference list there.
    pub(crate) async fn held_by(
        &self,
        root: &str,
        holder: u32,
    ) -> Result<Option<BTreeSet<Entry>>, GcError> {
        let Some(list) = self
            .lineage_body(&lineage::reference_list_path(root, holder))
            .await?
        else {
            return Ok(None);
        };
        let all = lineage::released_all_path(root, holder);
        let mut held: BTreeSet<Entry> = list.into_iter().collect();
        // The split's pause may have listed more in a supplementary list (`-d`): it holds those too.
        let supplementary = lineage::supplementary_list_path(root, holder);
        if let Some(more) = self.lineage_body(&supplementary).await? {
            held.extend(more);
        }
        let released = Path::from(format!("{root}/lineage/rel/{holder}/"));
        let mut logs = self.data_store.list(Some(&released));
        let mut paths = Vec::new();
        while let Some(meta) = logs.next().await {
            paths.push(meta.map_err(|e| store(&e))?.location);
        }
        if paths.iter().any(|p| p.as_ref() == all.as_str()) {
            return Ok(Some(BTreeSet::new()));
        }
        for path in paths {
            let Some(log) = self.lineage_body(path.as_ref()).await? else {
                continue;
            };
            for entry in log {
                held.remove(&entry);
            }
        }
        Ok(Some(held))
    }

    /// The entries of the lineage body at `path`; `None` when there is none,
    /// an error when it does not decode.
    async fn lineage_body(&self, path: &str) -> Result<Option<Vec<Entry>>, GcError> {
        let body = match self.data_store.get(&Path::from(path)).await {
            Ok(got) => got.bytes().await.map_err(|e| store(&e))?,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(store(&e)),
        };
        let entries = lineage::decode(&body)
            .ok_or_else(|| GcError::Index(format!("lineage body {path} does not decode")))?;
        Ok(Some(entries))
    }
}

/// How many of the detector's HEADs are in flight at once (S6-DESIGN §3.3).
pub(super) const DETECT_FAN_OUT: usize = 16;

/// What one open's lineage check found and decided.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct LineageCheck {
    /// Why the shard must not serve, if it must not.
    pub(crate) refusal: Option<String>,
    /// The distinct homes the `'R'`, `'I'` and `'E'` rows name, the shard's own included.
    pub(crate) homes: [usize; 3],
    /// The rows of each of the three tags it read.
    pub(crate) rows: [usize; 3],
    /// Rows whose key names no home, counted and skipped.
    pub(crate) unparsed: usize,
    /// The reference lists it HEADed.
    pub(crate) heads: usize,
}

/// What one tag's rows name: its homes, its rows, and the keys that name no home.
#[derive(Default)]
pub(super) struct TagRead {
    pub(super) homes: BTreeSet<u32>,
    pub(super) rows: usize,
    pub(super) unparsed: Vec<Vec<u8>>,
}

impl ShardEngine {
    /// The open-time detector (S6-DESIGN §3.3, L5): why this shard must not
    /// serve, if it holds a row (`'R'`, `'I'` or `'E'`) of an ancestor home
    /// without its reference list under that home's root. A list's absence
    /// cannot be healed by a late PUT (a sweep may have decided on it), so
    /// S4's open-path fence (`topology::fence::hold_until_served`) fails the
    /// open with it. It records the shard's home from its log's `'Y'` row
    /// first (`record_home`): the fence runs beside the sealer's open, which
    /// does the same, and until one has, `home()` reads 0, so the shard's own
    /// home and `object_root` would both be wrong.
    ///
    /// The homes come from one snapshot of the log, every row of the three
    /// tags read (`read_tags`), so a batch that moves a home from `'R'` to
    /// `'E'` meanwhile cannot hide it; a row whose key names no home is
    /// counted and skipped (`note_corrupt_index_row`), never a refusal. The
    /// lists are HEADed [`DETECT_FAN_OUT`] at a time, and a missing list
    /// refuses whichever other HEADs fail.
    pub(crate) async fn lineage_refusal(&self) -> Result<LineageCheck, GcError> {
        let own = self
            .record_home()
            .await
            .map_err(|e| GcError::Store(format!("'Y': {e}")))?;
        let view = self.db.snapshot().map_err(|e| scan_failed(&e))?;
        let tags = read_tags(&*view).await?;
        let mut check = LineageCheck {
            homes: tags.each_ref().map(|t| t.homes.len()),
            rows: tags.each_ref().map(|t| t.rows),
            ..LineageCheck::default()
        };
        let mut homes = BTreeSet::new();
        for tag in tags {
            for key in &tag.unparsed {
                self.note_corrupt_index_row("lineage", key);
            }
            check.unparsed += tag.unparsed.len();
            homes.extend(tag.homes);
        }
        homes.remove(&own);
        check.heads = homes.len();
        check.refusal = self.missing_list(own, homes).await?;
        Ok(check)
    }

    /// The refusal for the smallest of `homes` without `own`'s reference list under its root, if
    /// any; a store error only when no list is missing.
    async fn missing_list(
        &self,
        own: u32,
        homes: BTreeSet<u32>,
    ) -> Result<Option<String>, GcError> {
        let probes = homes.into_iter().map(|home| {
            let path = lineage::reference_list_path(&self.object_root(home), own);
            async move {
                let found = self.data_store.head(&Path::from(path.as_str())).await;
                (home, path, found)
            }
        });
        let mut heads = futures_util::stream::iter(probes).buffer_unordered(DETECT_FAN_OUT);
        let mut missing: Option<(u32, String)> = None;
        let mut failed = None;
        while let Some((home, path, found)) = heads.next().await {
            match found {
                Err(object_store::Error::NotFound { .. })
                    if missing.as_ref().is_none_or(|(named, _)| home < *named) =>
                {
                    missing = Some((home, path));
                }
                Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => failed = failed.or(Some(store(&e))),
            }
        }
        if let Some((home, path)) = missing {
            return Ok(Some(format!(
                "shard {} holds rows of home {home} but has no reference list at {path}",
                self.prefix
            )));
        }
        failed.map_or(Ok(None), Err)
    }
}

fn scan_failed(e: &slatedb::Error) -> GcError {
    GcError::Store(e.to_string())
}

/// The rows of `'R'`, `'I'` and `'E'` in `view`, in that order, the three read at once, each
/// whole and ahead (`open_index::sentinel_scan_opts`): every row is read, so the homes are exact
/// for any log, a wrong one included.
pub(super) async fn read_tags<V>(view: &V) -> Result<[TagRead; 3], GcError>
where
    V: slatedb::DbReadOps + Sync,
{
    let (refcounts, pointers, releases) = futures_util::try_join!(
        read_tag(view, crate::spill::directory::REFCOUNT_TAG),
        read_tag(view, crate::spill::runindex::POINTER_TAG),
        read_tag(view, crate::spill::gc::RELEASE_TAG),
    )?;
    Ok([refcounts, pointers, releases])
}

/// The homes the sentinel rows of `tag` name (`tag ‖ home BE ‖ …`), its rows, and the keys too
/// short to name a home.
async fn read_tag<V>(view: &V, tag: u8) -> Result<TagRead, GcError>
where
    V: slatedb::DbReadOps + Sync,
{
    let prefix = crate::spill::runindex::sentinel_prefix(tag);
    let options = crate::shard::open_index::sentinel_scan_opts();
    let mut rows = view
        .scan_prefix_with_options(&prefix[..], .., &options)
        .await
        .map_err(|e| scan_failed(&e))?;
    let mut read = TagRead::default();
    while let Some(kv) = rows.next().await.map_err(|e| scan_failed(&e))? {
        read.rows += 1;
        let home = kv
            .key
            .strip_prefix(&prefix[..])
            .and_then(|rest| rest.first_chunk::<4>())
            .map(|h| u32::from_be_bytes(*h));
        match home {
            Some(home) => {
                read.homes.insert(home);
            }
            None => read.unparsed.push(kv.key.to_vec()),
        }
    }
    Ok(read)
}

/// The entry an object's path under `<root>/<kind dir>/<epoch>/<seq>` names.
fn entry_of(kind: ObjectKind, location: &Path) -> Option<Entry> {
    let mut parts = location.parts().collect::<Vec<_>>().into_iter().rev();
    let seq = u64::from_str_radix(parts.next()?.as_ref(), 16).ok()?;
    let epoch = u64::from_str_radix(parts.next()?.as_ref(), 16).ok()?;
    Some((kind, epoch, seq))
}

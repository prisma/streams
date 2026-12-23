//! Reading run-index objects (layout 6, DESIGN-6A §2.3-§2.4): one stream's
//! run by the range its locator row names, decoded, checked and kept in the
//! index cache (`spill::cache`) unless the row holds the run itself
//! (`spill::postings::catalog`); and a footer by the exact range its pointer
//! row names, which only a fold and its merges read, one at a time, and
//! nothing caches: it has an entry for every stream of the shard.
//!
//! A 404 for an object a row names is retryable (a merge may have just
//! retired it after the reader read the row: the reader's next attempt reads
//! the new one); bytes that fail their checks are corruption.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use object_store::ObjectStoreExt;

use crate::shard::ShardEngine;
use crate::shard::record::RangeReadError;
use crate::spill::budget::footer_permit;
use crate::spill::cache::{IndexValue, index_cache};
use crate::spill::directory::DirEntry;
use crate::spill::postings::catalog::{self, Locator};
use crate::spill::runindex::Pointer;
use crate::spill::runindex::format::{self, FooterEntry, TRAILER_LEN};

#[cfg(test)]
mod runs_tests;

/// Attempts per GET on a transient store error (not on a 404).
const GET_ATTEMPTS: u32 = 3;

fn corrupt(what: &str) -> RangeReadError {
    RangeReadError::Store(slatedb::Error::data(format!("run index corrupt: {what}")))
}

/// Memory a decoded run takes in the cache, an upper estimate.
fn run_heap(entries: &[DirEntry]) -> u64 {
    let per = size_of::<DirEntry>() as u64 + 64;
    entries.len() as u64 * per
}

impl ShardEngine {
    /// Take the store's sealed-read cache scope, as the directory's opener gives it before the
    /// engine is published (`sharddir::LogOpener`, GATE-DECISION-s22-join-2026-11-20 Addenda 79, 80).
    pub(crate) fn adopt_cache_scope(&self, scope: crate::spill::cache::Scope) {
        self.layout.seal.fold.cache_scope.adopt(scope);
    }

    /// One ranged GET of a run-index object, retried on a transient error.
    pub(super) async fn get_index_range(
        &self,
        path: &str,
        range: std::ops::Range<u64>,
    ) -> Result<Bytes, RangeReadError> {
        self.index_range_with_retries(path, range, || true).await
    }
    pub(super) async fn index_range_with_retries(
        &self,
        path: &str,
        range: std::ops::Range<u64>,
        mut retry: impl FnMut() -> bool,
    ) -> Result<Bytes, RangeReadError> {
        let at = object_store::path::Path::from(path);
        let mut attempt = 0;
        loop {
            attempt += 1;
            #[cfg(test)]
            {
                self.layout
                    .seal
                    .hooks
                    .index_gets
                    .fetch_add(1, Ordering::Relaxed);
                self.layout
                    .seal
                    .hooks
                    .index_bytes
                    .fetch_add(range.end - range.start, Ordering::Relaxed);
            }
            match self.data_store.get_range(&at, range.clone()).await {
                Ok(body) if body.len() as u64 == range.end - range.start => return Ok(body),
                Ok(body) => {
                    return Err(corrupt(&format!(
                        "{path}: GET {range:?} returned {} B",
                        body.len()
                    )));
                }
                Err(object_store::Error::NotFound { .. }) => {
                    return Err(RangeReadError::Store(slatedb::Error::unavailable(format!(
                        "run-index object {path} not found"
                    ))));
                }
                Err(e) if attempt < GET_ATTEMPTS && retry() => {
                    tracing::debug!("run-index GET {path} {range:?} failed, retrying: {e}");
                    tokio::time::sleep(Duration::from_millis(5 << attempt)).await;
                }
                Err(e) => {
                    return Err(RangeReadError::Store(slatedb::Error::unavailable(format!(
                        "run-index GET {path} {range:?}: {e}"
                    ))));
                }
            }
        }
    }

    /// The object's footer: one GET of the footer and trailer, checked
    /// against each other and the pointer row.
    pub(crate) async fn fetch_footer(
        &self,
        p: &Pointer,
    ) -> Result<Vec<FooterEntry>, RangeReadError> {
        let path = self.run_index_path(p.id);
        let Ok(_one_at_a_time) = footer_permit().acquire().await else {
            return Err(RangeReadError::Store(slatedb::Error::unavailable(
                "the footer permit closed".to_string(),
            )));
        };
        self.layout
            .seal
            .fold
            .counters
            .footer_gets
            .fetch_add(1, Ordering::Relaxed);
        let body = self.get_index_range(&path, p.footer_off..p.len).await?;
        let split = body.len().saturating_sub(TRAILER_LEN);
        let (footer, tail) = body.split_at(split);
        let (trailer, crc) =
            format::decode_trailer(tail).ok_or_else(|| corrupt(&format!("{path}: trailer")))?;
        let agrees = trailer.footer_off == p.footer_off
            && trailer.footer_len == p.footer_len
            && u64::from(trailer.runs) == p.runs
            && trailer.entries == p.entries
            && trailer.level == p.level;
        if !agrees {
            return Err(corrupt(&format!(
                "{path}: the trailer disagrees with its pointer row"
            )));
        }
        format::checked_footer(footer, &trailer, crc)
            .ok_or_else(|| corrupt(&format!("{path}: footer")))
    }

    /// The run a locator row names: the one it holds, else from the cache, or
    /// one GET of its range, checked against the row.
    pub(super) async fn fetch_located_run(
        &self,
        at: &Locator,
        retry: impl FnMut() -> bool,
    ) -> Result<Arc<Vec<DirEntry>>, RangeReadError> {
        if let Some(run) = &at.run {
            return Ok(run.clone());
        }
        let f = &at.entry;
        let path = self.run_index_path(at.id);
        let key = self.layout.seal.fold.cache_scope.key(&path);
        if let Some(IndexValue::Run(run)) = index_cache().get(&key, f.run_off) {
            return Ok(run);
        }
        self.layout
            .seal
            .fold
            .counters
            .run_gets
            .fetch_add(1, Ordering::Relaxed);
        let body = self
            .index_range_with_retries(&path, f.run_off..f.run_off + u64::from(f.run_len), retry)
            .await?;
        let run = catalog::run_of(f, &body).ok_or_else(|| {
            corrupt(&format!(
                "{path}: the run at {} disagrees with its row",
                f.run_off
            ))
        })?;
        let size = run_heap(&run);
        let run = Arc::new(run);
        index_cache().insert(&key, f.run_off, IndexValue::Run(run.clone()), size);
        Ok(run)
    }
}

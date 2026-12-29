//! Merges of run-index objects (layout 6, DESIGN-6A §2.3): `fan_in[0]`
//! fold objects (level 0) into one of level 1 ("hourly" at the 15-minute
//! period), `fan_in[1]` of those into one of level 2 ("daily"), so a cold
//! read consults a bounded number of footers over days.
//!
//! One merge, under the fold's serial lock and the process's one merge
//! permit: the oldest eligible inputs of one level (each at most a quarter
//! of the merge budget, together at most half; at least two) are read
//! by chronological range, merged stream by stream (entries a joined chunk
//! contains dropped), PUT and read back like a fold's object, then one
//! batch puts the new pointer row and deletes the inputs' (WAL-flushed,
//! durable; an error closes the engine). The same batch writes a `'G'` row
//! for each input, so the collector deletes it once its grace passed and no
//! read that took the old set still runs (`seal::gc`). The set gains the
//! new object before it loses the inputs. Entries of dead streams below
//! their `reclaimed` offset are dropped (`kept_entries`); a merge left with
//! no entry writes no object.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::postings;
use bytes::Bytes;
use slatedb::WriteBatch;

use super::{FoldError, FoldSettings, finish, kept_entries, lock, stage_locators};
use crate::shard::ShardEngine;
use crate::spill::directory::DirEntry;
use crate::spill::object::ObjectId;
use crate::spill::runindex::format::{self, FooterEntry, ObjectWriter};
use crate::spill::runindex::{self, Orphans, Pointer};

/// The chronological suffix plus the position of each posting region.
pub(super) struct Input {
    pub(super) pointer: Pointer,
    pub(super) body: Bytes,
    pub(super) base: u64,
    pub(super) path: String,
    pub(super) offsets: BTreeMap<[u8; 16], u64>,
    pub(super) footer: Vec<FooterEntry>,
}

/// Pack the oldest eligible inputs of one level up to `fan_in` and
/// `half_budget`, returning `Some` only when at least two fit.
fn pack_level(
    eligible: &[(&Pointer, u64)],
    fan_in: usize,
    half_budget: u64,
) -> Option<Vec<Pointer>> {
    if eligible.len() < fan_in {
        return None;
    }
    let mut inputs = Vec::new();
    let mut total = 0u64;
    for &(p, charge) in eligible.iter().take(fan_in) {
        if total.saturating_add(charge) > half_budget {
            break;
        }
        total = total.saturating_add(charge);
        inputs.push(p.clone());
    }
    (inputs.len() >= 2).then_some(inputs)
}

/// The inputs of the next merge, oldest first, by full object length.
#[cfg(test)]
pub(super) fn merge_inputs(
    set: &BTreeMap<ObjectId, Pointer>,
    s: &FoldSettings,
) -> Option<Vec<Pointer>> {
    let item_cap = s.merge_bytes / 4;
    for level in 0..format::MAX_LEVEL {
        let fan_in = s
            .fan_in
            .get(usize::from(level))
            .copied()
            .unwrap_or(usize::MAX)
            .max(2);
        let eligible: Vec<(&Pointer, u64)> = set
            .values()
            .filter(|p| p.level == level && p.len <= item_cap)
            .map(|p| (p, p.len))
            .collect();
        if let Some(inputs) = pack_level(&eligible, fan_in, s.merge_bytes / 2) {
            return Some(inputs);
        }
    }
    None
}

impl ShardEngine {
    /// What `p` is charged as a merge's input, its bytes less its postings: one
    /// GET of its footer, once. The loop asks every tick while a level holds
    /// enough objects, whether or not they fit a merge.
    async fn merge_charge(&self, p: &Pointer) -> Result<u64, FoldError> {
        let charges = &self.fold_state().merge_charges;
        if let Some(charge) = lock(charges).get(&p.id) {
            return Ok(*charge);
        }
        let footer = self
            .fetch_footer(p)
            .await
            .map_err(|e| FoldError::Verify(format!("{e:?}")))?;
        let posting_bytes: u64 = footer
            .iter()
            .map(|f| format::posting_len(f.posting_count))
            .sum();
        let charge = p.footer_off.saturating_sub(posting_bytes);
        lock(charges).insert(p.id, charge);
        Ok(charge)
    }

    async fn eligible_at_level<'a>(
        &self,
        at_level: Vec<&'a Pointer>,
        item_cap: u64,
    ) -> Result<Vec<(&'a Pointer, u64)>, FoldError> {
        let mut eligible = Vec::new();
        for p in at_level {
            let charge = self.merge_charge(p).await?;
            if charge <= item_cap {
                eligible.push((p, charge));
            }
        }
        Ok(eligible)
    }

    async fn select_merge_inputs(
        &self,
        set: &BTreeMap<ObjectId, Pointer>,
        s: &FoldSettings,
    ) -> Result<Option<Vec<Pointer>>, FoldError> {
        let item_cap = s.merge_bytes / 4;
        let half_budget = s.merge_bytes / 2;
        lock(&self.fold_state().merge_charges).retain(|id, _| set.contains_key(id));
        for level in 0..format::MAX_LEVEL {
            let fan_in = s
                .fan_in
                .get(usize::from(level))
                .copied()
                .unwrap_or(usize::MAX)
                .max(2);
            let at_level: Vec<&Pointer> = set.values().filter(|p| p.level == level).collect();
            if at_level.len() < fan_in {
                continue;
            }
            let eligible = self.eligible_at_level(at_level, item_cap).await?;
            if let Some(inputs) = pack_level(&eligible, fan_in, half_budget) {
                return Ok(Some(inputs));
            }
        }
        Ok(None)
    }

    pub(super) async fn merge_logged(self: &Arc<Self>) {
        while let Some(result) = self.merge_once().await {
            if let Err(e) = result {
                tracing::warn!(shard = %self.prefix, closed = self.is_closed(), "run-index merge failed: {e}");
                return;
            }
            // Between merges the loop yields its worker: a step that finished without awaiting
            // anything never holds it for the whole run, and the engine's other tasks keep going.
            tokio::task::yield_now().await;
        }
    }

    /// One merge if one is due: `None` when none is, else its outcome.
    pub(crate) async fn merge_once(self: &Arc<Self>) -> Option<Result<Option<Pointer>, FoldError>> {
        if self.gc_state().gate.collection_off() {
            return None;
        }
        let fs = self.fold_state();
        let _one = fs.serial.lock().await;
        let inputs = match self.select_merge_inputs(&fs.set(), &fs.settings()).await {
            Ok(Some(inputs)) => inputs,
            Ok(None) => return None,
            Err(e) => {
                fs.counters.merge_failures.fetch_add(1, Ordering::Relaxed);
                return Some(Err(e));
            }
        };
        let Ok(_permit) = crate::spill::budget::merge_permit().acquire().await else {
            return None;
        };
        let result = self.merge_steps(inputs).await;
        let counter = if result.is_ok() {
            &fs.counters.merges
        } else {
            &fs.counters.merge_failures
        };
        counter.fetch_add(1, Ordering::Relaxed);
        Some(result)
    }

    async fn merge_steps(
        self: &Arc<Self>,
        inputs: Vec<Pointer>,
    ) -> Result<Option<Pointer>, FoldError> {
        let fs = self.fold_state();
        let mut read = Vec::with_capacity(inputs.len());
        let range = self.range();
        let mut left = fs.settings().merge_bytes / 2;
        for p in inputs {
            let mut input = self.read_input(p, left).await?;
            left = left.saturating_sub(input.body.len() as u64);
            // A child carries only its range's streams of an inherited run.
            input
                .footer
                .retain(|f| range.contains(crate::keyspace::EntityHash::from_stored(f.hash)));
            read.push(input);
        }
        let level = read.iter().map(|i| i.pointer.level).max().unwrap_or(0) + 1;
        let claim = self.claim_object();
        let id = claim.id;
        let hashes: std::collections::BTreeSet<[u8; 16]> = read
            .iter()
            .flat_map(|i| i.footer.iter().map(|f| f.hash))
            .collect();
        let reclaimed = self.reclaimed_heads(hashes).await?;
        for input in &mut read {
            self.retain_located_footer(input, &reclaimed).await?;
        }
        let mut built = merged(id, level, &read, &reclaimed)?;
        for input in &mut read {
            input.body = Bytes::new();
        }
        if let Some(built) = &mut built {
            self.put_verified(built).await?;
        }
        #[cfg(test)]
        fs.check_abort(super::test_hooks::FoldStep::Verified)?;
        let mut batch = WriteBatch::new();
        if let Some(built) = &built {
            stage_locators(&mut batch, built)?;
            batch.put(
                runindex::pointer_key(id),
                runindex::encode_pointer(&built.pointer),
            );
        }
        let inputs: Vec<ObjectId> = read.iter().map(|i| i.pointer.id).collect();
        for i in &read {
            for f in &i.footer {
                batch.delete(crate::spill::postings::catalog::key(f, i.pointer.id));
            }
            batch.delete(runindex::pointer_key(i.pointer.id));
            self.stage_unreferenced(
                &mut batch,
                crate::spill::gc::ObjectKind::RunIndex,
                i.pointer.id,
                i.pointer.len,
            );
        }
        self.retiring_index(&inputs);
        self.write_index_batch(batch).await?;
        #[cfg(test)]
        fs.check_abort(super::test_hooks::FoldStep::Committed)?;
        if let Some(built) = &built {
            fs.replace_set(|set| {
                set.insert(id, built.pointer.clone());
            });
        }
        fs.replace_set(|set| {
            for i in &inputs {
                set.remove(i);
            }
        });
        self.note_retired_index(&inputs);
        fs.counters
            .merged_inputs
            .fetch_add(read.len() as u64, Ordering::Relaxed);
        let dropped = built.as_ref().map_or(0, |b| b.dropped);
        fs.counters
            .entries_dropped
            .fetch_add(dropped, Ordering::Relaxed);
        Ok(built.map(|b| b.pointer))
    }

    async fn read_input(&self, pointer: Pointer, left: u64) -> Result<Input, FoldError> {
        let path = self.run_index_path(pointer.id);
        let footer = self
            .fetch_footer(&pointer)
            .await
            .map_err(|e| FoldError::Verify(format!("{e:?}")))?;
        let mut base = 0;
        let mut offsets = BTreeMap::new();
        for f in footer.iter() {
            offsets.insert(f.hash, base);
            base += format::posting_len(f.posting_count);
        }
        if pointer.footer_off.saturating_sub(base) > left {
            return Err(FoldError::Verify("merge suffix exceeds budget".into()));
        }
        let body = self
            .get_index_range(&path, base..pointer.footer_off)
            .await
            .map_err(|e| FoldError::Store(format!("{e:?}")))?;
        Ok(Input {
            pointer,
            body,
            base,
            path,
            offsets,
            footer,
        })
    }

    /// Retain only footer entries that are either already covered by a
    /// reclaimed head (so `kept_entries` drops and counts them) or still have
    /// their `'J'` locator in this shard (`S-2`: excludes entries already
    /// merged out of an inherited run on a sibling before a shard merge).
    async fn retain_located_footer(
        &self,
        input: &mut Input,
        reclaimed: &super::Reclaimed,
    ) -> Result<(), FoldError> {
        let mut live = Vec::with_capacity(input.footer.len());
        for f in input.footer.drain(..) {
            let covered = reclaimed.get(&f.hash).is_some_and(|&r| f.last < r);
            if covered || self.has_locator(&f, input.pointer.id).await? {
                live.push(f);
            }
        }
        input.footer = live;
        Ok(())
    }

    async fn has_locator(&self, f: &FooterEntry, id: ObjectId) -> Result<bool, FoldError> {
        let key = crate::spill::postings::catalog::key(f, id);
        self.db
            .get(&key)
            .await
            .map(|v| v.is_some())
            .map_err(|e| FoldError::Store(e.to_string()))
    }
}

/// One input's run of `f`, decoded and checked against its footer entry.
fn input_run(input: &Input, f: &FooterEntry) -> Result<Vec<DirEntry>, FoldError> {
    let start = usize::try_from(f.run_off.saturating_sub(input.base)).unwrap_or(usize::MAX);
    let raw = start
        .checked_add(f.run_len as usize)
        .and_then(|end| input.body.get(start..end))
        .ok_or_else(|| FoldError::Verify(format!("{:?}: run range", input.pointer.id)))?;
    let entries = format::decode_run(raw)
        .ok_or_else(|| FoldError::Verify(format!("{:?}: run", input.pointer.id)))?;
    if entries.len() != f.entries as usize {
        return Err(FoldError::Verify(format!(
            "{:?}: run count",
            input.pointer.id
        )));
    }
    Ok(entries)
}

/// The merged object: every stream of every input, in stream order, one
/// stream's runs decoded at a time; `None` when no entry is left.
pub(super) fn merged(
    id: ObjectId,
    level: u8,
    inputs: &[Input],
    reclaimed: &super::Reclaimed,
) -> Result<Option<super::Built>, FoldError> {
    let mut streams: BTreeMap<[u8; 16], Vec<(usize, usize)>> = BTreeMap::new();
    for (i, input) in inputs.iter().enumerate() {
        for (j, f) in input.footer.iter().enumerate() {
            streams.entry(f.hash).or_default().push((i, j));
        }
    }
    let mut writer = ObjectWriter::new();
    let mut segments = Vec::new();
    let mut dropped = 0;
    for (hash, runs) in streams {
        let mut entries = Vec::new();
        let mut sources = Vec::new();
        for (i, j) in runs {
            let input = inputs
                .get(i)
                .ok_or_else(|| FoldError::Verify("input".into()))?;
            let f = input
                .footer
                .get(j)
                .ok_or_else(|| FoldError::Verify("footer".into()))?;
            let run = input_run(input, f)?;
            if postings::count(&run)? != f.posting_count {
                return Err(FoldError::Verify("posting count".into()));
            }
            if f.posting_count != 0 {
                let ids = run
                    .iter()
                    .map(|e| (e.object, e.chunk_off))
                    .collect::<Vec<_>>();
                sources.push((input, f, ids));
            }
            entries.extend(run);
        }
        let (kept, d) = kept_entries(entries, reclaimed.get(&hash));
        dropped += d;
        if !kept.is_empty() {
            let count = postings::count(&kept)?;
            writer
                .push_indexed(hash, &kept, count)
                .map_err(FoldError::Format)?;
            if count == 0 {
                continue;
            }
            let mut ordinals: BTreeMap<_, _> = kept
                .iter()
                .zip(0u32..)
                .map(|(e, i)| ((e.object, e.chunk_off), i))
                .collect();
            let mut cursors = Vec::new();
            for (input, f, ids) in sources {
                let remap = ids.iter().map(|key| ordinals.remove(key)).collect();
                let base = *input
                    .offsets
                    .get(&hash)
                    .ok_or_else(|| FoldError::Verify("posting base".into()))?;
                cursors.push(postings::Cursor {
                    path: input.path.clone(),
                    base,
                    count: f.posting_count,
                    remap,
                    next: 0,
                    pending: Default::default(),
                });
            }
            segments.push(postings::Segment {
                count,
                source: postings::Source::Runs(cursors),
            });
        }
    }
    let seals = inputs.iter().map(|i| i.pointer.seals).sum();
    let orphans = inputs
        .iter()
        .fold(Orphans::default(), |a, i| a.add(i.pointer.orphans));
    let built = finish(id, writer, level, seals, orphans)?;
    Ok(built.map(|b| super::Built {
        dropped,
        segments,
        ..b
    }))
}

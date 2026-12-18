//! A keyed read takes a directory snapshot before the locator scan. A fold
//! publishes locators before withdrawing seeds. The GC pin in read_sealed
//! protects either generation across an atomic locator replacement.
use super::{
    Candidate, MAX_CHUNKS_LOOKED_AT, Ordering, Plan, RangeReadError, RingScan, ShardEngine, Span,
    Step, directory_window, sealed_corrupt, tile,
};
use crate::spill::cache::{IndexValue, index_cache};
use crate::spill::directory::DirEntry;
use crate::spill::object::ObjectId;
use crate::spill::postings::{
    block,
    catalog::{self, Locator},
    seed::{self, Fingerprint, Page, Seed},
};
use bytes::Bytes;
use std::collections::BTreeMap;
use std::ops::Range;

pub(super) const MAX_DATA: usize = 64;
const MAX_BLOCKS: usize = 64;
const MAX_BYTES: u64 = 1 << 20;

struct Window {
    list: Vec<Candidate>,
    pages: BTreeMap<(ObjectId, u64), Vec<Page>>,
    seeds: BTreeMap<(ObjectId, u64), Seed>,
    to: u64,
    blocks: usize,
    bytes: u64,
    fp: Fingerprint,
}

impl Window {
    fn charge(&mut self, len: u64) -> bool {
        if self.blocks == MAX_BLOCKS || len > MAX_BYTES - self.bytes {
            return false;
        }
        self.blocks += 1;
        self.bytes += len;
        true
    }

    fn capture(
        engine: &ShardEngine,
        hash: [u8; 16],
        scan: RingScan,
        key: &str,
    ) -> Result<Self, RangeReadError> {
        let mut view = Self {
            list: Vec::new(),
            pages: BTreeMap::new(),
            seeds: BTreeMap::new(),
            to: scan.to,
            blocks: 0,
            bytes: 0,
            fp: seed::fingerprint(&hash, key),
        };
        let dir = engine
            .layout
            .seal
            .directory
            .read()
            .map_err(|_| sealed_corrupt("directory lock"))?;
        for e in directory_window(&dir, &hash, scan.from, MAX_CHUNKS_LOOKED_AT) {
            if e.first >= view.to {
                continue;
            }
            if seed::mixed(&e.keys) {
                let seed = dir
                    .seed(&e)
                    .ok_or_else(|| sealed_corrupt("missing mixed seed"))?;
                view.seeds.insert((e.object, e.chunk_off), seed.clone());
            }
            view.list.push(Candidate::Chunk(e));
        }
        Ok(view)
    }

    async fn range<T>(
        &mut self,
        engine: &ShardEngine,
        loc: &Locator,
        range: Range<u64>,
        check: impl Fn(&[u8]) -> Option<T>,
    ) -> Result<Option<T>, RangeReadError> {
        let len = range.end - range.start;
        if !self.charge(len) {
            return Ok(None);
        }
        let path = engine.run_index_path(loc.id);
        let cache = engine.layout.seal.fold.cache_scope.key(&path);
        let off = loc.base + range.start;
        if let Some(IndexValue::Postings(bytes)) = index_cache().get(&cache, off)
            && bytes.len() as u64 == len
        {
            return check(&bytes)
                .map(Some)
                .ok_or_else(|| sealed_corrupt("cached posting index"));
        }
        let raw = engine
            .index_range_with_retries(&path, off..off + len, || self.charge(len))
            .await?;
        let value = check(&raw).ok_or_else(|| sealed_corrupt("posting index"))?;
        let bytes = Bytes::copy_from_slice(&raw);
        index_cache().insert(&cache, off, IndexValue::Postings(bytes), len);
        Ok(Some(value))
    }

    async fn select(
        &mut self,
        engine: &ShardEngine,
        loc: &Locator,
        run: &[DirEntry],
        from: u64,
    ) -> Result<bool, RangeReadError> {
        let count = loc.entry.posting_count;
        if count == 0 {
            return Ok(true);
        }
        let Some(index) = self
            .range(engine, loc, block::directory_range(count), block::fences)
            .await?
        else {
            return Ok(false);
        };
        let mut hits = 0;
        for (n, f) in block::seek(&index, self.fp, from..self.to) {
            let Some(rows) = self
                .range(engine, loc, block::block_range(count, n), |bytes| {
                    block::decode(bytes, f)
                })
                .await?
            else {
                return Ok(false);
            };
            if self.consume(run, &rows, from, &mut hits)? {
                return Ok(true);
            }
        }
        Ok(true)
    }

    fn consume(
        &mut self,
        run: &[DirEntry],
        rows: &[block::Posting],
        from: u64,
        hits: &mut usize,
    ) -> Result<bool, RangeReadError> {
        for row in rows {
            if row.page.fp != self.fp || row.page.last < from || row.page.first >= self.to {
                continue;
            }
            let e = run
                .get(row.chunk as usize)
                .ok_or_else(|| sealed_corrupt("posting chunk"))?;
            self.hit(e, row.page)?;
            *hits += 1;
            if *hits > MAX_DATA {
                self.to = self.to.min(row.page.first);
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn hit(&mut self, e: &DirEntry, page: Page) -> Result<(), RangeReadError> {
        if !seed::mixed(&e.keys)
            || page.first < e.first
            || page.last > e.last
            || page.byte + page.len > e.chunk_len
        {
            return Err(sealed_corrupt("posting extent"));
        }
        self.pages
            .entry((e.object, e.chunk_off))
            .or_default()
            .push(page);
        Ok(())
    }

    async fn run(
        &mut self,
        engine: &ShardEngine,
        loc: &Locator,
        from: u64,
        key: &str,
    ) -> Result<bool, RangeReadError> {
        let f = &loc.entry;
        if f.dense() && !f.may_hold(crate::spill::directory::fingerprint(key)) {
            engine
                .layout
                .seal
                .fold
                .counters
                .run_bloom_skips
                .fetch_add(1, Ordering::Relaxed);
            self.list.push(Candidate::Skip(Span {
                first: f.first,
                last: f.last,
                rank: (0, 0, 0),
            }));
            return Ok(true);
        }
        if !self.charge(u64::from(f.run_len)) {
            return Ok(false);
        }
        let run = engine
            .fetch_located_run(loc.id, f, || self.charge(u64::from(f.run_len)))
            .await?;
        if !self.select(engine, loc, &run, from).await? {
            return Ok(false);
        }
        self.list.extend(
            run.iter()
                .filter(|e| e.last >= from && e.first < self.to)
                .cloned()
                .map(Candidate::Chunk),
        );
        Ok(true)
    }
}

struct Plans {
    steps: Vec<Step>,
    due: u64,
    budget: u64,
    gets: usize,
}
impl Plans {
    fn skip(&mut self, to: u64) {
        if to > self.due {
            self.steps.push(Step::Skip(to - 1));
            self.due = to;
        }
    }
    fn full(&self) -> bool {
        self.gets == MAX_DATA || self.budget == 0
    }
    fn fetch(&mut self, plan: Plan) {
        self.gets += 1;
        self.budget = self.budget.saturating_sub(plan.len());
        self.due = plan.next;
        self.steps.push(Step::Fetch(plan));
    }
    fn mixed(&mut self, e: &DirEntry, pages: impl Iterator<Item = Page>, to: u64) {
        for page in pages {
            if self.full() {
                return;
            }
            if page.last < self.due || page.first >= to {
                continue;
            }
            self.skip(page.first);
            self.fetch(Plan {
                entry: e.clone(),
                start: page.byte,
                end: page.byte + page.len,
                first: page.first,
                next: page.last.saturating_add(1),
                whole: false,
                single_anchor: false,
            });
        }
        if !self.full() {
            self.skip(to);
        }
    }
}

impl Window {
    fn mixed_steps(&self, plan: &mut Plans, e: &DirEntry, to: u64) {
        let id = (e.object, e.chunk_off);
        if let Some(seed) = self.seeds.get(&id) {
            plan.mixed(e, seed.pages(e).filter(|p| p.fp == self.fp), to);
        } else {
            plan.mixed(e, self.pages.get(&id).into_iter().flatten().copied(), to);
        }
    }
    fn plan(
        mut self,
        engine: &ShardEngine,
        hash: [u8; 16],
        scan: RingScan,
        key: &str,
    ) -> Result<Vec<Step>, RangeReadError> {
        self.list.sort_by_key(|c| c.span().first);
        let spans: Vec<_> = self.list.iter().map(Candidate::span).collect();
        let mut plan = Plans {
            steps: Vec::new(),
            due: scan.from,
            budget: scan.max_bytes as u64,
            gets: 0,
        };
        let picks = tile(&spans, scan.from, self.to, MAX_CHUNKS_LOOKED_AT);
        let complete = picks.len() < MAX_CHUNKS_LOOKED_AT;
        for pick in picks {
            if plan.full() || plan.due >= self.to {
                break;
            }
            let candidate = self
                .list
                .get(pick)
                .ok_or_else(|| sealed_corrupt("keyed tiling"))?;
            let to = self.to.min(candidate.span().last.saturating_add(1));
            let Candidate::Chunk(e) = candidate else {
                plan.skip(to);
                continue;
            };
            if !e.keys.may_hold(key) {
                engine
                    .layout
                    .seal
                    .counters
                    .summary_skips
                    .fetch_add(1, Ordering::Relaxed);
                plan.skip(to);
            } else if seed::mixed(&e.keys) {
                self.mixed_steps(&mut plan, e, to);
            } else {
                let p = Plan::of(e.clone(), plan.due, to, plan.budget)
                    .ok_or_else(|| sealed_corrupt("keyed chunk"))?;
                plan.fetch(p);
            }
            if plan.due < to {
                break;
            }
        }
        let gap = (!plan.full() && complete && plan.due < self.to).then_some(plan.due);
        engine.refuse_index_gap(hash, gap, true)?;
        Ok(plan.steps)
    }
}

impl ShardEngine {
    pub(super) async fn keyed_steps(
        &self,
        hash: [u8; 16],
        scan: RingScan,
        key: &str,
    ) -> Result<Vec<Step>, RangeReadError> {
        let mut window = Window::capture(self, hash, scan, key)?;
        let prefix = catalog::prefix(&hash);
        let start = scan.from.to_be_bytes();
        let mut scan_rows = self
            .db
            .scan_prefix(prefix.as_slice(), start.as_slice()..)
            .await?;
        let mut rows = BTreeMap::new();
        while let Some(row) = scan_rows.next().await? {
            let loc = catalog::decode(hash, &row.key, &row.value)
                .ok_or_else(|| sealed_corrupt("locator"))?;
            if loc.entry.first >= window.to {
                continue;
            }
            // Keep the earliest runs. A later consolidation can start
            // before an earlier locator, so order by first for tiling.
            rows.insert((loc.entry.first, loc.entry.last, loc.id), loc);
            if rows.len() > MAX_CHUNKS_LOOKED_AT
                && let Some(((first, _, _), _)) = rows.pop_last()
            {
                window.to = window.to.min(first);
            }
        }
        for loc in rows.into_values() {
            if loc.entry.first >= window.to {
                break;
            }
            if !window.run(self, &loc, scan.from, key).await? {
                window.to = window.to.min(loc.entry.first);
                break;
            }
        }
        window.plan(self, hash, scan, key)
    }
}

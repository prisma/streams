//! A keyed read takes a directory snapshot before the locator scan. A fold
//! publishes locators before withdrawing seeds. The GC pin in read_sealed
//! protects either generation across an atomic locator replacement.
use super::{
    Candidate, MAX_CHUNKS_LOOKED_AT, Ordering, Plan, PlanCache, RangeReadError, RingScan,
    ShardEngine, Span, Step, directory_window, sealed_corrupt, tile,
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

struct IndexRange {
    range: Range<u64>,
    forced: bool,
}

struct Window {
    list: Vec<Candidate>,
    pages: BTreeMap<(ObjectId, u64), Vec<Page>>,
    seeds: BTreeMap<(ObjectId, u64), Seed>,
    from: u64,
    to: u64,
    blocks: usize,
    bytes: u64,
    fp: Fingerprint,
}

impl Window {
    fn charge(&mut self, len: u64, forced: bool) -> bool {
        if !forced && (self.blocks >= MAX_BLOCKS || len > MAX_BYTES.saturating_sub(self.bytes)) {
            return false;
        }
        self.blocks = self.blocks.saturating_add(1);
        self.bytes = self.bytes.saturating_add(len);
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
            from: scan.from,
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
        spec: IndexRange,
        check: impl Fn(&[u8]) -> Option<T>,
    ) -> Result<Option<T>, RangeReadError> {
        let len = spec.range.end - spec.range.start;
        if !self.charge(len, spec.forced) {
            return Ok(None);
        }
        let path = engine.run_index_path(loc.id);
        let cache = engine.layout.seal.fold.cache_scope.key(&path);
        let off = loc.base + spec.range.start;
        if let Some(IndexValue::Postings(bytes)) = index_cache().get(&cache, off)
            && bytes.len() as u64 == len
        {
            return check(&bytes)
                .map(Some)
                .ok_or_else(|| sealed_corrupt("cached posting index"));
        }
        let raw = engine
            .index_range_with_retries(&path, off..off + len, || self.charge(len, spec.forced))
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
        forced: bool,
    ) -> Result<bool, RangeReadError> {
        let count = loc.entry.posting_count;
        if count == 0 {
            return Ok(true);
        }
        let dir = IndexRange {
            range: block::directory_range(count),
            forced,
        };
        let Some(index) = self.range(engine, loc, dir, block::fences).await? else {
            return Ok(false);
        };
        let mut hits = 0;
        for (n, f) in block::seek(&index, self.fp, self.from..self.to) {
            let block_forced = forced && f.first <= (self.fp, self.from);
            let spec = IndexRange {
                range: block::block_range(count, n),
                forced: block_forced,
            };
            let Some(rows) = self
                .range(engine, loc, spec, |bytes| block::decode(bytes, f))
                .await?
            else {
                return Ok(self.cutoff_block(f));
            };
            if self.consume(run, &rows, &mut hits)? {
                return Ok(true);
            }
        }
        Ok(true)
    }

    fn cutoff_block(&mut self, f: block::Fence) -> bool {
        if f.first > (self.fp, self.from) {
            self.to = self.to.min(f.first.1);
            return true;
        }
        false
    }

    fn consume(
        &mut self,
        run: &[DirEntry],
        rows: &[block::Posting],
        hits: &mut usize,
    ) -> Result<bool, RangeReadError> {
        for row in rows {
            if row.page.fp != self.fp || row.page.last < self.from || row.page.first >= self.to {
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
        let forced = f.first <= self.from;
        let len = u64::from(f.run_len);
        // A run its row holds costs the read's index budget nothing.
        if loc.run.is_none() && !self.charge(len, forced) {
            return Ok(false);
        }
        let run = engine
            .fetch_located_run(loc, || self.charge(len, forced))
            .await?;
        if !self.select(engine, loc, &run, forced).await? {
            return Ok(false);
        }
        self.list.extend(
            run.iter()
                .filter(|e| e.last >= self.from && e.first < self.to)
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
                cache: PlanCache::SinglePage,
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
        window.list.sort_by_key(|c| c.span().first);
        if super::Reach::of(&window.list, scan).end >= scan.to {
            return window.plan(self, hash, scan, key);
        }
        let prefix = catalog::prefix(&hash);
        let start = scan.from.to_be_bytes();
        // Every keyed page past the directory's reach scans its stream's locators again.
        let options = crate::native_queue::scan_options();
        let mut scan_rows = self
            .db
            .scan_prefix_with_options(prefix.as_slice(), start.as_slice().., &options)
            .await?;
        let mut rows = BTreeMap::new();
        while let Some(row) = scan_rows.next().await? {
            let loc = catalog::decode(hash, &row.key, &row.value)
                .ok_or_else(|| sealed_corrupt("locator"))?;
            if loc.entry.first >= window.to {
                continue;
            }
            // Keep the earliest runs. A later object's joined chunk can start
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
            if !window.run(self, &loc, key).await? {
                window.to = window.to.min(loc.entry.first);
                break;
            }
        }
        window.plan(self, hash, scan, key)
    }
}

#[cfg(test)]
mod test_support {
    use super::{
        Candidate, DirEntry, Fingerprint, IndexRange, IndexValue, MAX_BLOCKS, MAX_BYTES,
        MAX_CHUNKS_LOOKED_AT, MAX_DATA, ObjectId, Ordering, Page, Plans, RingScan, ShardEngine,
        Step, Window, block, catalog, index_cache, seed,
    };
    use crate::spill::directory::KeySummary;
    use bytes::Bytes;
    use std::collections::BTreeMap;

    fn entry(seq: u64, first: u64, last: u64, chunk_len: u32, mixed: bool) -> DirEntry {
        DirEntry {
            object: ObjectId {
                home: 0,
                epoch: 1,
                seq,
            },
            chunk_off: 0,
            chunk_len,
            first,
            last,
            page_count: 1,
            max_ts_ms: 0,
            keys: if mixed {
                KeySummary::Keys(vec![1, 2])
            } else {
                KeySummary::Keys(vec![1])
            },
            anchors: Vec::new(),
        }
    }

    fn blank_window(to: u64, fp: Fingerprint) -> Window {
        Window {
            list: Vec::new(),
            pages: BTreeMap::new(),
            seeds: BTreeMap::new(),
            from: 0,
            to,
            blocks: 0,
            bytes: 0,
            fp,
        }
    }

    fn check_charge_hit_consume_and_mixed() {
        let fp = [7; 5];
        let mut w = blank_window(100, fp);
        assert!(w.charge(MAX_BYTES, false), "exact MAX_BYTES must fit");
        assert!(!w.charge(1, false), "1 byte over MAX_BYTES must fail");
        assert!(w.charge(10, true), "forced charge past MAX_BYTES succeeds");
        assert!(!w.charge(1, false), "unforced after forced overshoot fails");
        let mut w_blk = blank_window(100, fp);
        for _ in 0..MAX_BLOCKS {
            assert!(w_blk.charge(1, false));
        }
        assert!(
            w_blk.charge(1, true),
            "forced charge past MAX_BLOCKS succeeds"
        );
        assert!(
            !w_blk.charge(1, false),
            "blocks > MAX_BLOCKS still fails unforced"
        );
        let mut w2 = blank_window(100, fp);
        assert!(w2.charge(500_000, false));
        assert!(!w2.charge(600_000, false), "500k + 600k > 1 MiB must fail");

        let good_e = entry(1, 10, 20, 100, true);
        let pg = |first, last, byte, len| Page {
            fp,
            first,
            last,
            byte,
            len,
        };
        assert!(w.hit(&good_e, pg(10, 20, 40, 60)).is_ok());
        assert!(
            w.hit(&entry(1, 10, 20, 100, false), pg(10, 20, 40, 60))
                .is_err()
        );
        assert!(w.hit(&good_e, pg(9, 20, 40, 60)).is_err());
        assert!(w.hit(&good_e, pg(10, 21, 40, 60)).is_err());
        assert!(w.hit(&good_e, pg(10, 20, 41, 60)).is_err());

        let mut wc = blank_window(1000, fp);
        let run = vec![entry(1, 0, 500, 10_000, true)];
        let rows: Vec<_> = (0..70u64)
            .map(|i| block::Posting {
                page: pg(i, i, 10, 10),
                chunk: 0,
            })
            .collect();
        let mut hits = 0usize;
        assert!(wc.consume(&run, &rows, &mut hits).unwrap());
        assert_eq!(hits, MAX_DATA + 1);
        assert_eq!(wc.to, MAX_DATA as u64);

        let mut plans = Plans {
            steps: Vec::new(),
            due: 5,
            budget: 1000,
            gets: 0,
        };
        let e = entry(1, 0, 20, 1000, true);
        plans.mixed(&e, [pg(4, 4, 10, 10), pg(10, 11, 20, 10)].into_iter(), 10);
        assert!(
            plans.steps.iter().all(|s| matches!(s, Step::Skip(_))),
            "both out-of-window pages must be skipped"
        );
    }

    async fn check_plan_and_run_filters(engine: &ShardEngine) {
        let hash = [0x88; 16];
        let fp = seed::fingerprint(&hash, "k");
        let scan = |from, to, max_bytes| RingScan {
            from,
            to,
            max_bytes,
        };
        let k_hash = crate::spill::directory::fingerprint("k");
        let mut c0 = entry(1, 0, 0, 500, false);
        c0.keys = KeySummary::Keys(vec![k_hash]);
        let mut c1 = entry(2, 1, 1, 500, false);
        c1.keys = KeySummary::Keys(vec![k_hash]);
        let mut w_full = blank_window(2, fp);
        w_full.list = vec![Candidate::Chunk(c0.clone()), Candidate::Chunk(c1)];
        assert_eq!(
            w_full.plan(engine, hash, scan(0, 2, 1), "k").unwrap().len(),
            1
        );

        let mut w_eq = blank_window(1, fp);
        w_eq.list = vec![Candidate::Chunk(c0)];
        assert_eq!(
            w_eq.plan(engine, hash, scan(0, 1, 10_000), "k")
                .unwrap()
                .len(),
            1
        );

        let cap = MAX_CHUNKS_LOOKED_AT as u64;
        let mut w_cap = blank_window(cap + 100, fp);
        w_cap.list = (0..cap)
            .map(|i| Candidate::Chunk(entry(i + 1, i, i, 100, false)))
            .collect();
        let steps_cap = w_cap
            .plan(engine, hash, scan(0, cap + 100, 1 << 20), "k")
            .unwrap();
        assert_eq!(steps_cap.len(), MAX_CHUNKS_LOOKED_AT);

        let mut anchored = entry(10, 0, 5, 1000, false);
        anchored.keys = KeySummary::Keys(vec![k_hash]);
        anchored.anchors = vec![crate::spill::object::Anchor {
            page: 3,
            offset: 3,
            byte: 200,
        }];
        let mut after = entry(11, 6, 6, 100, false);
        after.keys = KeySummary::Keys(vec![k_hash]);
        let mut w_part = blank_window(7, fp);
        w_part.list = vec![Candidate::Chunk(anchored), Candidate::Chunk(after)];
        assert_eq!(
            w_part
                .plan(engine, hash, scan(0, 7, 300), "k")
                .unwrap()
                .len(),
            1
        );

        let mut writer = crate::spill::runindex::format::ObjectWriter::new();
        let mut runs = [
            entry(20, 0, 0, 100, false),
            entry(21, 1, 1, 100, false),
            entry(22, 2, 2, 100, false),
        ];
        for r in &mut runs {
            r.keys = KeySummary::Keys(vec![k_hash]);
        }
        writer.push_indexed(hash, &runs, 0).unwrap();
        let id = ObjectId {
            home: 0,
            epoch: 1,
            seq: 901,
        };
        let (bytes, _trailer) = writer.finish(0).unwrap().unwrap();
        let (_, decoded) = crate::spill::runindex::format::decode_object(&bytes).unwrap();
        use object_store::ObjectStoreExt;
        engine
            .data_store
            .put(
                &object_store::path::Path::from(engine.run_index_path(id)),
                bytes.into(),
            )
            .await
            .unwrap();
        let loc = super::Locator {
            id,
            entry: decoded[0].0.clone(),
            base: 0,
            run: None,
        };
        let mut w_run = blank_window(2, fp);
        w_run.from = 1;
        assert!(w_run.run(engine, &loc, "k").await.unwrap());
        assert_eq!(w_run.list.len(), 1);
        assert_eq!(w_run.list[0].span().first, 1);
    }

    async fn check_range_cache_length(engine: &std::sync::Arc<ShardEngine>) {
        let hash = [0x8A; 16];
        for key in ["k", "other"] {
            crate::shard::seal::tests::append_lane(
                engine,
                hash,
                key,
                vec![Bytes::from_static(b"v")],
            )
            .await;
        }
        engine
            .seal_once(crate::shard::seal::Trigger::Requested)
            .await
            .unwrap();
        engine.fold_once().await.unwrap();
        let prefix = catalog::prefix(&hash);
        let mut rows = engine.db.scan_prefix(&prefix[..], ..).await.unwrap();
        let row = rows.next().await.unwrap().expect("folded locator");
        let loc = catalog::decode(hash, &row.key, &row.value).unwrap();
        let dir_range = block::directory_range(loc.entry.posting_count);
        let spec = || IndexRange {
            range: dir_range.clone(),
            forced: false,
        };
        let fp = seed::fingerprint(&hash, "k");
        let mut w_cache = blank_window(10, fp);
        assert!(
            w_cache
                .range(engine, &loc, spec(), block::fences)
                .await
                .unwrap()
                .is_some(),
            "first read populates cache cleanly"
        );
        let gets_before = engine.layout.seal.hooks.index_gets.load(Ordering::Relaxed);
        assert!(
            w_cache
                .range(engine, &loc, spec(), block::fences)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(
            engine.layout.seal.hooks.index_gets.load(Ordering::Relaxed),
            gets_before,
            "matching-length cache entry must hit without GET"
        );
        let wrong_loc = super::Locator {
            id: ObjectId {
                home: 0,
                epoch: 1,
                seq: 999_999,
            },
            entry: loc.entry.clone(),
            base: loc.base,
            run: None,
        };
        let wrong_path = engine.run_index_path(wrong_loc.id);
        let wrong_key = engine.layout.seal.fold.cache_scope.key(&wrong_path);
        index_cache().insert(
            &wrong_key,
            wrong_loc.base + dir_range.start,
            IndexValue::Postings(Bytes::new()),
            0,
        );
        let wrong_res = w_cache
            .range(engine, &wrong_loc, spec(), block::fences)
            .await;
        index_cache().evict_object(&wrong_key);
        assert!(
            wrong_res.is_err(),
            "wrong-length cache entry must be bypassed without polluting index_cache conflicts"
        );
    }

    async fn check_256_locators_boundary(engine: &ShardEngine) {
        let hash = [0x89; 16];
        let mut batch = slatedb::WriteBatch::new();
        for i in 0..MAX_CHUNKS_LOOKED_AT as u64 {
            let mut writer = crate::spill::runindex::format::ObjectWriter::new();
            let mut e = entry(1000 + i, i, i, 100, false);
            e.keys = KeySummary::Keys(vec![999]);
            writer.push_indexed(hash, &[e], 0).unwrap();
            let id = ObjectId {
                home: 0,
                epoch: 1,
                seq: 2000 + i,
            };
            let (bytes, trailer) = writer.finish(0).unwrap().unwrap();
            let (_, decoded) = crate::spill::runindex::format::decode_object(&bytes).unwrap();
            let pointer = crate::spill::runindex::Pointer {
                id,
                level: 0,
                len: bytes.len() as u64,
                footer_off: trailer.footer_off,
                footer_len: trailer.footer_len,
                runs: u64::from(trailer.runs),
                entries: trailer.entries,
                seals: 1,
                orphans: crate::spill::runindex::Orphans::default(),
                created_ms: 0,
            };
            let run = crate::spill::runindex::format::encode_run(&decoded[0].1).unwrap();
            let (k, v) = catalog::encode(&pointer, &decoded[0].0, 0, &run);
            batch.put(k, v);
        }
        engine.db.write(batch).await.unwrap();
        let steps = engine
            .keyed_steps(
                hash,
                RingScan {
                    from: 0,
                    to: MAX_CHUNKS_LOOKED_AT as u64,
                    max_bytes: 1 << 20,
                },
                "absent",
            )
            .await
            .unwrap();
        assert!(
            matches!(steps.last(), Some(Step::Skip(n)) if *n == MAX_CHUNKS_LOOKED_AT as u64 - 1),
            "exact 256 locators must not be truncated by > vs >= / =="
        );
    }

    async fn check_directory_tiling_skips_locator_scan(engine: &std::sync::Arc<ShardEngine>) {
        let hash = [0x8B; 16];
        crate::shard::seal::tests::append_lane(
            engine,
            hash,
            "k",
            vec![
                Bytes::from_static(b"a"),
                Bytes::from_static(b"b"),
                Bytes::from_static(b"c"),
            ],
        )
        .await;
        engine
            .seal_once(crate::shard::seal::Trigger::Requested)
            .await
            .unwrap();
        // Plant an undecodable locator row in SlateDB: if keyed_steps scans
        // locators despite the in-memory directory tiling [0, to), it fails.
        let mut key = catalog::prefix(&hash).to_vec();
        key.extend_from_slice(&0u64.to_be_bytes());
        engine.db.put(&key, b"corrupt").await.unwrap();
        for to in [2u64, 3u64] {
            let steps = engine
                .keyed_steps(
                    hash,
                    RingScan {
                        from: 0,
                        to,
                        max_bytes: 1 << 20,
                    },
                    "k",
                )
                .await
                .expect("in-memory directory tiles [0, to); must skip locator scan");
            assert_eq!(steps.len(), 1, "one tiled chunk for to={to}");
        }
    }

    async fn check_oversized_boundary_run_makes_progress(engine: &ShardEngine) {
        use object_store::ObjectStoreExt;
        let hash = [0x8C; 16];
        // Build a valid run whose encoded run_len strictly exceeds MAX_BYTES (1 MiB)
        // by storing 4,500 entries with 256 B blooms (~1.2 MiB run_len).
        let mut entries = Vec::with_capacity(4_500);
        for i in 0..4_500u64 {
            let mut e = entry(5000 + i, i, i, 64, false);
            e.keys = KeySummary::Bloom(vec![0xFF; 256]);
            e.anchors = vec![crate::spill::object::Anchor {
                page: 1,
                offset: i,
                byte: 32,
            }];
            entries.push(e);
        }
        let mut writer = crate::spill::runindex::format::ObjectWriter::new();
        writer.push_indexed(hash, &entries, 0).unwrap();
        let id = ObjectId {
            home: 0,
            epoch: 1,
            seq: 910,
        };
        let (bytes, trailer) = writer.finish(0).unwrap().unwrap();
        let (_, decoded) = crate::spill::runindex::format::decode_object(&bytes).unwrap();
        assert!(
            u64::from(decoded[0].0.run_len) > MAX_BYTES,
            "test fixture must exceed MAX_BYTES: run_len={}",
            decoded[0].0.run_len
        );
        engine
            .data_store
            .put(
                &object_store::path::Path::from(engine.run_index_path(id)),
                bytes.clone().into(),
            )
            .await
            .unwrap();
        let pointer = crate::spill::runindex::Pointer {
            id,
            level: 0,
            len: bytes.len() as u64,
            footer_off: trailer.footer_off,
            footer_len: trailer.footer_len,
            runs: u64::from(trailer.runs),
            entries: trailer.entries,
            seals: 1,
            orphans: crate::spill::runindex::Orphans::default(),
            created_ms: 0,
        };
        let (k, v) = catalog::encode(&pointer, &decoded[0].0, 0, &[]);
        engine.db.put(&k, &v).await.unwrap();
        let steps = engine
            .keyed_steps(
                hash,
                RingScan {
                    from: 0,
                    to: 4_500,
                    max_bytes: 1 << 20,
                },
                "k",
            )
            .await
            .unwrap();
        assert!(
            !steps.is_empty(),
            "boundary run exceeding 1 MiB must still produce steps instead of collapsing to empty"
        );
    }

    async fn check_oversized_posting_blocks_paginate(engine: &ShardEngine) {
        use crate::spill::runindex::format::BLOCK_PAGES;
        use object_store::ObjectStoreExt;
        let hash = [0x8D; 16];
        let fp = [10; 5];
        let fp_prev = [9; 5];
        let count = BLOCK_PAGES + 2;
        let mut postings = Vec::with_capacity(count as usize);
        for i in 0..BLOCK_PAGES - 2 {
            let off = 1000 + u64::from(i);
            postings.push(block::Posting {
                page: Page {
                    fp: fp_prev,
                    first: off,
                    last: off,
                    byte: 0,
                    len: 10,
                },
                chunk: 0,
            });
        }
        for i in 0..4u64 {
            let off = i * 2;
            postings.push(block::Posting {
                page: Page {
                    fp,
                    first: off,
                    last: off,
                    byte: 0,
                    len: 10,
                },
                chunk: 0,
            });
        }
        let mut raw = Vec::new();
        let mut dir = Vec::new();
        for chunk in postings.chunks(BLOCK_PAGES as usize) {
            raw.extend_from_slice(&block::encode(chunk, &mut dir).unwrap());
        }
        let fences = block::fences(&dir).unwrap();
        raw.extend_from_slice(&dir);
        let e = entry(9000, 0, u64::from(count) * 2, 10_000, true);
        let id = ObjectId {
            home: 0,
            epoch: 1,
            seq: 911,
        };
        engine
            .data_store
            .put(
                &object_store::path::Path::from(engine.run_index_path(id)),
                raw.into(),
            )
            .await
            .unwrap();
        let fe = crate::spill::runindex::format::FooterEntry {
            hash,
            first: 0,
            last: u64::from(count) * 2,
            run_off: 0,
            run_len: 0,
            entries: 1,
            flags: 0,
            bloom: Default::default(),
            posting_count: count,
        };
        let loc = super::Locator {
            id,
            entry: fe,
            base: 0,
            run: None,
        };
        // Exhaust budget beforehand: forced boundary run still fetches directory +
        // Block 0 (f.first <= (fp, 0)), then clamps window.to at Block 1's first offset.
        let mut w = blank_window(u64::from(count) * 2, fp);
        w.bytes = MAX_BYTES;
        assert!(w.select(engine, &loc, &[e], true).await.unwrap());
        assert_eq!(
            w.to, fences[1].first.1,
            "Block 1 cutoff must clamp window.to"
        );
        assert!(!w.pages.is_empty(), "Block 0 hits must be retained");
        let mut eq = blank_window(10, fp);
        eq.from = 4;
        assert!(
            !eq.cutoff_block(block::Fence {
                first: (fp, 4),
                last: (fp, 8)
            }),
            "exact (fp, from) fence is a forced boundary block, not a cutoff"
        );
    }

    impl ShardEngine {
        pub(crate) async fn test_keyed_guards(self: &std::sync::Arc<Self>) {
            check_charge_hit_consume_and_mixed();
            check_plan_and_run_filters(self).await;
            check_range_cache_length(self).await;
            check_256_locators_boundary(self).await;
            check_directory_tiling_skips_locator_scan(self).await;
            check_oversized_boundary_run_makes_progress(self).await;
            check_oversized_posting_blocks_paginate(self).await;
        }
    }
}

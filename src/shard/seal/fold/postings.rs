//! Pass one has resolved chronological coverage, assigning output chunk
//! ordinals. Pass two produces each segment's sorted blocks, then the
//! chronological suffix. Input bodies are never held wholesale.
use super::{Built, FoldError};
use crate::shard::ShardEngine;
use crate::spill::directory::DirEntry;
use crate::spill::postings::{
    block::{self, Posting},
    seed::{Seed, mixed},
};
use crate::spill::runindex::format::{BLOCK_PAGES, FENCE_BYTES};
use bytes::Bytes;
use object_store::{MultipartUpload, ObjectStoreExt, PutMode, PutOptions, path::Path};
use std::collections::VecDeque;

fn bad() -> FoldError {
    FoldError::Verify("invalid posting stream".into())
}
fn store(e: &object_store::Error) -> FoldError {
    FoldError::Store(e.to_string())
}

pub(super) enum Source {
    Seeds(Vec<(u32, DirEntry, Seed)>),
    Runs(Vec<Cursor>),
}
pub(super) struct Segment {
    pub(super) count: u32,
    pub(super) source: Source,
}

pub(super) fn count(entries: &[DirEntry]) -> Result<u32, FoldError> {
    entries
        .iter()
        .filter(|e| mixed(&e.keys))
        .try_fold(0u32, |sum, e| sum.checked_add(e.page_count).ok_or_else(bad))
}

pub(super) struct Cursor {
    pub(super) path: String,
    pub(super) base: u64,
    pub(super) count: u32,
    pub(super) remap: Vec<Option<u32>>,
    pub(super) next: u32,
    pub(super) pending: VecDeque<Posting>,
}
impl Cursor {
    async fn range(
        &self,
        engine: &ShardEngine,
        range: std::ops::Range<u64>,
    ) -> Result<Bytes, FoldError> {
        engine
            .get_index_range(&self.path, self.base + range.start..self.base + range.end)
            .await
            .map_err(|e| FoldError::Store(format!("{e:?}")))
    }
    fn remap_rows(&mut self, rows: Vec<Posting>) -> Result<(), FoldError> {
        for mut row in rows {
            if let Some(chunk) = self.remap.get(row.chunk as usize).ok_or_else(bad)? {
                row.chunk = *chunk;
                self.pending.push_back(row);
            }
        }
        Ok(())
    }
    async fn fill(&mut self, engine: &ShardEngine) -> Result<(), FoldError> {
        while self.pending.is_empty() && self.next < block::blocks(self.count) {
            let start =
                block::directory_range(self.count).start + u64::from(self.next) * FENCE_BYTES;
            let raw = self.range(engine, start..start + FENCE_BYTES).await?;
            let fence = block::fences(&raw)
                .and_then(|v| v.first().copied())
                .ok_or_else(bad)?;
            let bytes = self
                .range(engine, block::block_range(self.count, self.next))
                .await?;
            self.remap_rows(block::decode(&bytes, fence).ok_or_else(bad)?)?;
            self.next += 1;
        }
        Ok(())
    }
}

const PART: usize = 8_388_608;
struct Sink<'a> {
    engine: &'a ShardEngine,
    path: Path,
    upload: Option<Box<dyn MultipartUpload>>,
    buf: Vec<u8>,
}
impl Sink<'_> {
    async fn write(&mut self, mut bytes: &[u8]) -> Result<(), FoldError> {
        while !bytes.is_empty() {
            let (part, rest) = bytes.split_at(bytes.len().min(PART - self.buf.len()));
            self.buf.extend_from_slice(part);
            bytes = rest;
            if self.buf.len() == PART
                && let Some(upload) = &mut self.upload
            {
                upload
                    .put_part(std::mem::take(&mut self.buf).into())
                    .await
                    .map_err(|e| store(&e))?;
            } else if !bytes.is_empty() {
                return Err(bad());
            }
        }
        Ok(())
    }
    async fn finish(&mut self) -> Result<(), FoldError> {
        let body = std::mem::take(&mut self.buf);
        if let Some(upload) = &mut self.upload {
            if !body.is_empty() {
                upload.put_part(body.into()).await.map_err(|e| store(&e))?;
            }
            upload.complete().await.map_err(|e| store(&e))?;
        } else {
            self.engine
                .data_store
                .put_opts(
                    &self.path,
                    body.into(),
                    PutOptions {
                        mode: PutMode::Create,
                        ..Default::default()
                    },
                )
                .await
                .map_err(|e| store(&e))?;
        }
        Ok(())
    }
}

#[derive(Default)]
struct Output {
    pending: Vec<Posting>,
    directory: Vec<u8>,
    written: u32,
    previous: Option<Posting>,
}
impl Output {
    async fn push(&mut self, sink: &mut Sink<'_>, row: Posting) -> Result<(), FoldError> {
        if self.previous.is_some_and(|p| p > row) {
            return Err(bad());
        }
        self.previous = Some(row);
        self.pending.push(row);
        self.written = self.written.checked_add(1).ok_or_else(bad)?;
        if self.pending.len() == BLOCK_PAGES as usize {
            self.flush(sink).await?;
        }
        Ok(())
    }
    async fn flush(&mut self, sink: &mut Sink<'_>) -> Result<(), FoldError> {
        if !self.pending.is_empty() {
            let bytes = block::encode(&self.pending, &mut self.directory).ok_or_else(bad)?;
            sink.write(&bytes).await?;
            self.pending.clear();
        }
        Ok(())
    }
    async fn merge(&mut self, sink: &mut Sink<'_>, runs: &mut [Cursor]) -> Result<(), FoldError> {
        for run in &mut *runs {
            run.fill(sink.engine).await?;
        }
        while let Some((i, _)) = runs
            .iter()
            .enumerate()
            .filter_map(|(i, r)| Some((i, *r.pending.front()?)))
            .min_by_key(|(_, p)| *p)
        {
            let run = runs.get_mut(i).ok_or_else(bad)?;
            self.push(sink, run.pending.pop_front().ok_or_else(bad)?)
                .await?;
            run.fill(sink.engine).await?;
        }
        Ok(())
    }
}
fn number(fp: [u8; 5]) -> u64 {
    let mut raw = [0u8; 8];
    raw[3..].copy_from_slice(&fp);
    u64::from_be_bytes(raw)
}

impl Output {
    /// Partition large seeds by high fingerprint bits before sorting. At
    /// depth 40 every page compares equal on fingerprint and input order
    /// is already chronological, even for a single extremely hot key.
    async fn sorted(
        &mut self,
        sink: &mut Sink<'_>,
        rows: impl Iterator<Item = Posting>,
    ) -> Result<(), FoldError> {
        for row in rows {
            self.push(sink, row).await?;
        }
        Ok(())
    }
    async fn seeds(
        &mut self,
        sink: &mut Sink<'_>,
        seeds: &[(u32, DirEntry, Seed)],
    ) -> Result<(), FoldError> {
        let mut stack = Vec::new();
        stack.push(0..(1u64 << 40));
        while let Some(range) = stack.pop() {
            let mut pages = seeds
                .iter()
                .flat_map(|(chunk, e, s)| {
                    s.pages(e).map(|page| Posting {
                        page,
                        chunk: *chunk,
                    })
                })
                .filter(|r| range.contains(&number(r.page.fp)));
            if range.start.saturating_add(1) == range.end {
                self.sorted(sink, pages).await?;
                continue;
            }
            let mut ordered: Vec<_> = pages.by_ref().take(32768).collect();
            if pages.next().is_some() {
                let mid = range.start.midpoint(range.end);
                stack.push(mid..range.end);
                stack.push(range.start..mid);
                continue;
            }
            ordered.sort_unstable();
            self.sorted(sink, ordered.into_iter()).await?;
        }
        Ok(())
    }
}

async fn emit(sink: &mut Sink<'_>, built: &mut Built) -> Result<(), FoldError> {
    for segment in &mut built.segments {
        let mut output = Output::default();
        match &mut segment.source {
            Source::Seeds(seeds) => output.seeds(sink, seeds).await?,
            Source::Runs(runs) => output.merge(sink, runs).await?,
        }
        if output.written != segment.count {
            return Err(bad());
        }
        output.flush(sink).await?;
        sink.write(&output.directory).await?;
    }
    sink.write(&built.bytes).await?;
    sink.finish().await
}

pub(super) async fn upload(engine: &ShardEngine, built: &mut Built) -> Result<(), FoldError> {
    let path = Path::from(engine.run_index_path(built.pointer.id));
    let upload = if built.pointer.len > PART as u64 {
        Some(
            engine
                .data_store
                .put_multipart(&path)
                .await
                .map_err(|e| store(&e))?,
        )
    } else {
        None
    };
    let mut sink = Sink {
        engine,
        path,
        upload,
        buf: Vec::new(),
    };
    let result = emit(&mut sink, built).await;
    if result.is_err()
        && let Some(upload) = &mut sink.upload
    {
        upload.abort().await.map_err(|e| store(&e))?;
    }
    result
}

#[cfg(test)]
pub(super) async fn test_sink_and_output_guards(engine: &ShardEngine) {
    use crate::spill::postings::seed::Page;
    // 1. Multipart sink buffers writes < PART instead of flushing prematurely.
    let mp_path = Path::from("test-postings-mp");
    let up = engine.data_store.put_multipart(&mp_path).await.unwrap();
    let mut mp = Sink {
        engine,
        path: mp_path,
        upload: Some(up),
        buf: Vec::new(),
    };
    mp.write(&[0u8; 100]).await.unwrap();
    assert_eq!(mp.buf.len(), 100, "small write must stay buffered");
    mp.write(&vec![0u8; PART]).await.unwrap();
    assert_eq!(
        mp.buf.len(),
        100,
        "PART - buf.len() must flush one full PART and retain 100 trailing bytes"
    );
    mp.upload.as_mut().unwrap().abort().await.unwrap();

    // 2. Non-multipart sink refuses overflow (> PART) and PutMode::Create
    // refuses overwriting an existing object.
    let sp_path = Path::from("test-postings-single");
    let mut single = Sink {
        engine,
        path: sp_path.clone(),
        upload: None,
        buf: Vec::new(),
    };
    assert!(single.write(&vec![0u8; PART + 1]).await.is_err());
    single.buf.clear();
    single.write(b"ok").await.unwrap();
    single.finish().await.unwrap();
    let mut dup = Sink {
        engine,
        path: sp_path,
        upload: None,
        buf: b"overwrite".to_vec(),
    };
    assert!(
        dup.finish().await.is_err(),
        "PutMode::Create rejects overwrite"
    );

    // 3. Output::push accepts equal postings (p == row) and rejects strictly
    // decreasing postings (p > row).
    let mut out = Output::default();
    let mut sink = Sink {
        engine,
        path: Path::from("test-postings-out"),
        upload: None,
        buf: Vec::new(),
    };
    let row = |first| Posting {
        page: Page {
            fp: [1; 5],
            first,
            last: first,
            byte: 1,
            len: 4,
        },
        chunk: 0,
    };
    out.push(&mut sink, row(5)).await.unwrap();
    out.push(&mut sink, row(5)).await.unwrap();
    assert!(out.push(&mut sink, row(4)).await.is_err());
}

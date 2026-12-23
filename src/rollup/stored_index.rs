//! The rollup's stored index (stored-cap B3; design `stored-cap.md` §4):
//! each project's stored bytes now, and the bytes it wrote as the drain
//! saw them, kept in the same `WriteBatch` as the ledger page that moved
//! them and published into admission's table (`quota::stored`).
//!
//! ```text
//! stored/{project}  {"bytes","written"}
//! ```
//!
//! The figures move by each step of the project's gauge in a shard log, as
//! the log's state row does (`page::advance_shard_state`), so a project's
//! bytes are the sum of its gauges over the logs. Project ids are unique per
//! cell (the policy feed is keyed by them and `cell-admin` never reuses one).

use super::{UsageRollup, decode_json, get_json};
use crate::quota::stored::{StoredFigure, StoredTable};
use crate::tenant::ProjectId;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use slatedb::{Db, WriteBatch};
use std::collections::HashMap;

/// The key of `project`'s figures.
pub(super) fn k_stored(project: &str) -> Vec<u8> {
    format!("stored/{project}").into_bytes()
}

/// One project's figures: the bytes its streams store now, and the bytes it
/// wrote: each increase of a gauge among the snapshots the rollup applied. A
/// drain round emits a gauge as it then stands, so bytes stored and freed
/// between two rounds of its shard never reach `written`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct StoredRow {
    #[serde(default)]
    bytes: u64,
    #[serde(default)]
    written: u64,
}

/// The gauges one page moved, by project, each from what the log's state
/// held to what the snapshot carries, in the order it applied them. A rollup
/// behind its ledger reads several drain rounds of a log in one page, and each
/// increase among them is written.
#[derive(Default)]
pub(super) struct Pending {
    moves: HashMap<ProjectId, Vec<(u64, u64)>>,
}

impl Pending {
    /// A log's state of `container` moved from a gauge of `held` to `now`. A
    /// container that is no project id is reported and not indexed.
    pub(super) fn moved(&mut self, container: &str, held: u64, now: u64) {
        match ProjectId::new(container) {
            Ok(project) => self.moves.entry(project).or_default().push((held, now)),
            Err(error) => {
                tracing::error!(
                    %error,
                    project = %container,
                    "usage whose project is no project id is not in the stored index"
                );
            }
        }
    }

    /// Stages the page's project rows that moved into `writes` and answers
    /// them; `prefetched` holds the rows the page read ahead. A read that
    /// fails, and a project row below what a log gives back, fail the page.
    pub(super) async fn stage(
        self,
        db: &Db,
        prefetched: &HashMap<Vec<u8>, Option<Bytes>>,
        writes: &mut WriteBatch,
    ) -> anyhow::Result<Vec<StoredFigure>> {
        let mut changed = Vec::new();
        for (project, moves) in self.moves {
            let key = k_stored(project.as_str());
            let read: StoredRow = match prefetched.get(&key) {
                Some(row) => row
                    .as_deref()
                    .map(decode_json)
                    .transpose()?
                    .unwrap_or_default(),
                None => get_json(db, &key).await?,
            };
            let mut figures = read;
            for (held, now) in moves {
                figures.step(held, now, &project)?;
            }
            if figures == read {
                continue;
            }
            writes.put(key, serde_json::to_vec(&figures)?);
            changed.push(StoredFigure {
                project,
                bytes: figures.bytes,
                written: figures.written,
            });
        }
        Ok(changed)
    }
}

impl StoredRow {
    /// One log's gauge going from `held` to `now`: an increase is stored and
    /// written, a decrease given back. Across a shard split or merge, the
    /// child log's initial gauge increase also increments the operator-only
    /// `written` counter while `bytes` nets cleanly across the pair.
    fn step(&mut self, held: u64, now: u64, project: &ProjectId) -> anyhow::Result<()> {
        if let Some(grown) = now.checked_sub(held) {
            self.bytes = self.bytes.saturating_add(grown);
            self.written = self.written.saturating_add(grown);
            return Ok(());
        }
        let freed = held - now;
        self.bytes = self.bytes.checked_sub(freed).ok_or_else(|| {
            anyhow::anyhow!(
                "a shard gives back {freed} stored bytes of {}; it holds {}",
                project.as_str(),
                self.bytes
            )
        })?;
        Ok(())
    }
}

impl UsageRollup {
    /// Publishes every project's durable figures into admission's table, at
    /// install, before the instance admits by them.
    pub(crate) async fn publish_stored_into(&self, table: &StoredTable) -> anyhow::Result<()> {
        let mut figures = Vec::new();
        let mut rows = self
            .db
            .scan_prefix_with_options(&b"stored/"[..], .., &crate::rollup::telemetry_scan())
            .await?;
        while let Some(kv) = rows.next().await? {
            let key = String::from_utf8_lossy(&kv.key);
            let project = key
                .strip_prefix("stored/")
                .and_then(|project| ProjectId::new(project).ok())
                .ok_or_else(|| anyhow::anyhow!("{key} names no project id"))?;
            let row: StoredRow = decode_json(&kv.value)?;
            figures.push(StoredFigure {
                project,
                bytes: row.bytes,
                written: row.written,
            });
        }
        table.publish(&figures, crate::shard::now_ms());
        Ok(())
    }
}

#[cfg(test)]
mod tests;

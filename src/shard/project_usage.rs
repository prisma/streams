//! The shard's usage counters, one row a project (layout 10,
//! `billing::project_usage`).
//!
//! The committer updates them in the batch of the append or the purge they
//! record, so usage and records are one durable fact. The usage drain reads
//! the durable rows and writes nothing back: a row past the change the ledger
//! acknowledged of this log (`BillingService::usage_acked`, in the instance's
//! memory) is sent, and an instance that forgot sends each once more.
//!
//! A split or a merge hands each source's rows, closed, to one child, which
//! sends them on and then deletes them; the child counts its own streams from
//! that instant. Its streams' tails carry the bytes they own, so
//! `count_project_usage` finds them in one scan of the log, off the pause.
//! Until then the child's rows hold only what changed since it was made, and
//! are not sent.
use super::ShardEngine;
use super::seal::SealCommit;
use crate::billing::project_usage::{self, ProjectUsage, StoredUsage};
use crate::billing::{ShardProjectSnapshot, billing_now_ms};
use crate::tenant::ProjectId;
use std::collections::HashMap;
use std::sync::Mutex;

/// The log's rows as the committer's groups left them, read once.
#[derive(Default)]
pub(crate) struct ShardUsage {
    read: tokio::sync::OnceCell<()>,
    counting: tokio::sync::Mutex<()>,
    rows: Mutex<Rows>,
}

#[derive(Default)]
struct Rows {
    projects: HashMap<ProjectId, ProjectUsage>,
    /// The log's last change of a row.
    seq: u64,
    /// Rows a source handed over that the ledger has not acknowledged.
    handed_over: usize,
    /// When this log was made, until its streams are counted.
    since_ms: Option<i64>,
}

impl Rows {
    /// Add `row`, as the log of `home` stores it.
    fn take(&mut self, home: u32, row: StoredUsage) {
        match row {
            StoredUsage::Uncounted { since_ms } => self.since_ms = Some(since_ms),
            StoredUsage::Project {
                home: of,
                project,
                usage,
            } if of == home => {
                self.seq = self.seq.max(usage.seq());
                self.projects.insert(project, usage);
            }
            StoredUsage::Project { .. } => self.handed_over += 1,
        }
    }
}

/// The rows a commit group changes.
#[derive(Default)]
pub(super) struct GroupUsage {
    projects: HashMap<ProjectId, ProjectUsage>,
    counted: bool,
}

/// What the drain sends of one log.
pub(crate) struct UsagePage {
    pub(crate) snapshots: Vec<ShardProjectSnapshot>,
    /// The log's change the ledger holds once it took this page.
    pub(crate) through: u64,
    /// The handed-over rows this page sends, deleted once the ledger took it.
    pub(crate) handed_over: Vec<Vec<u8>>,
}

/// The streams `count_project_usage` found, for the committer.
pub(crate) struct CountStep {
    since_ms: i64,
    /// By project, the bytes its streams owned when this log was made.
    owned: HashMap<ProjectId, i64>,
    /// Dropped with the group's durable effects once applied.
    pub(super) resp: tokio::sync::oneshot::Sender<String>,
}

fn poisoned<T>(_: std::sync::PoisonError<T>) -> anyhow::Error {
    anyhow::anyhow!("the shard's usage rows are poisoned")
}

impl ShardEngine {
    /// The log's usage rows, read on the first call: a group that changes
    /// one reads them all before it stages.
    pub(super) async fn read_usage(&self) -> anyhow::Result<()> {
        let read = || async {
            let mut read = Rows::default();
            let stored = slatedb::config::DurabilityLevel::Memory;
            for (_, row) in self.stored_usage(stored).await? {
                read.take(self.home(), row);
            }
            *self.layout.usage.rows.lock().map_err(poisoned)? = read;
            Ok(())
        };
        self.layout.usage.read.get_or_try_init(read).await.copied()
    }

    /// Every usage row of the log at `durability`, with its key. A row
    /// nothing wrote fails the read: no figure is billed beside it.
    async fn stored_usage(
        &self,
        durability: slatedb::config::DurabilityLevel,
    ) -> anyhow::Result<Vec<(Vec<u8>, StoredUsage)>> {
        #[cfg(test)]
        super::test_support::usage_read_fault(&self.prefix)?;
        let options = slatedb::config::ScanOptions {
            durability_filter: durability,
            ..super::open_index::sentinel_scan_opts()
        };
        let prefix = project_usage::mark_key();
        let mut scan = self
            .db
            .scan_prefix_with_options(&prefix[..], .., &options)
            .await?;
        let mut rows = Vec::new();
        while let Some(kv) = scan.next().await? {
            let row = project_usage::decode_row(&kv.key, &kv.value).ok_or_else(|| {
                anyhow::anyhow!("corrupt usage row {}", crate::crypto::hex(&kv.key))
            })?;
            rows.push((kv.key.to_vec(), row));
        }
        Ok(rows)
    }

    /// Whether the ledger lacks any row of this log, given that it holds the
    /// log's changes through `acked`.
    pub(crate) async fn owes_usage(&self, acked: u64) -> anyhow::Result<bool> {
        let unsent = self.unsent_rows(acked).await?;
        let rows = self.layout.usage.rows.lock().map_err(poisoned)?;
        Ok(unsent > 0 || rows.since_ms.is_some())
    }

    /// How many rows of this log the ledger lacks, given that it holds the
    /// log's changes through `acked`.
    pub(crate) async fn unsent_rows(&self, acked: u64) -> anyhow::Result<u64> {
        self.read_usage().await?;
        let rows = self.layout.usage.rows.lock().map_err(poisoned)?;
        let changed = rows.projects.values().filter(|usage| usage.seq() > acked);
        Ok((changed.count() + rows.handed_over) as u64)
    }

    /// The durable rows the ledger lacks, given that it holds the log's
    /// changes through `acked`: the handed-over ones first, then the log's own
    /// in the order they changed, until the page holds `max` snapshots. A row
    /// is sent whole. `None` when it lacks none.
    pub(crate) async fn unsent_usage(
        &self,
        acked: u64,
        max: usize,
    ) -> anyhow::Result<Option<UsagePage>> {
        if !self.owes_usage(acked).await? {
            return Ok(None);
        }
        let mut page = UsagePage {
            snapshots: Vec::new(),
            through: acked,
            handed_over: Vec::new(),
        };
        let stored = slatedb::config::DurabilityLevel::Remote;
        let (mut own, mut uncounted) = (Vec::new(), false);
        for (key, row) in self.stored_usage(stored).await? {
            match row {
                StoredUsage::Uncounted { .. } => uncounted = true,
                StoredUsage::Project {
                    home,
                    project,
                    usage,
                } if home == self.home() => own.push((project, usage)),
                StoredUsage::Project {
                    home,
                    project,
                    usage,
                } if page.snapshots.len() < max => {
                    page.snapshots
                        .extend(usage.snapshots(home, project.as_str(), 0));
                    page.handed_over.push(key);
                }
                StoredUsage::Project { .. } => {}
            }
        }
        own.sort_by_key(|(_, usage)| usage.seq());
        for (project, usage) in own {
            if uncounted || page.snapshots.len() >= max {
                break;
            }
            page.snapshots
                .extend(usage.snapshots(self.home(), project.as_str(), acked));
            page.through = page.through.max(usage.seq());
        }
        Ok(Some(page))
    }

    /// The ledger holds the handed-over rows `keys`: delete them. A row whose
    /// deletion fails is sent again, which adds nothing.
    pub(crate) async fn forget_handed_over(&self, keys: &[Vec<u8>]) -> anyhow::Result<()> {
        if keys.is_empty() {
            return Ok(());
        }
        let mut batch = slatedb::WriteBatch::new();
        for key in keys {
            batch.delete(key);
        }
        let deleted = self.write_index_batch(batch).await;
        deleted.map_err(|e| anyhow::anyhow!("{e}"))?;
        if let Ok(mut rows) = self.layout.usage.rows.lock() {
            rows.handed_over = rows.handed_over.saturating_sub(keys.len());
        }
        Ok(())
    }

    /// Count the streams a split or a merge brought into this log, if they
    /// are not counted yet: one scan of the log at one snapshot, whose rows
    /// and tails agree, then the committer adds what it found.
    pub(crate) async fn count_project_usage(&self) -> anyhow::Result<()> {
        let _counting = self.layout.usage.counting.lock().await;
        self.read_usage().await?;
        if self
            .layout
            .usage
            .rows
            .lock()
            .map_err(poisoned)?
            .since_ms
            .is_none()
        {
            return Ok(());
        }
        let mut owned: HashMap<ProjectId, i64> = HashMap::new();
        let mut since = None;
        let snapshot = self.db.snapshot()?;
        let options = super::open_index::sentinel_scan_opts();
        let mut rows = snapshot.scan_with_options(.., &options).await?;
        while let Some(kv) = rows.next().await? {
            if let Some((project, bytes)) = tail_owns(&kv) {
                *owned.entry(project).or_default() += bytes;
                continue;
            }
            match project_usage::decode_row(&kv.key, &kv.value) {
                Some(StoredUsage::Uncounted { since_ms }) => since = Some(since_ms),
                Some(StoredUsage::Project {
                    home,
                    project,
                    usage,
                }) if home == self.home() => {
                    *owned.entry(project).or_default() -= usage.owned_bytes();
                }
                _ => {}
            }
        }
        let Some(since_ms) = since else {
            return Ok(());
        };
        let (resp, refused) = tokio::sync::oneshot::channel();
        let step = CountStep {
            since_ms,
            owned,
            resp,
        };
        let commit = super::CommitOp::Seal(Box::new(SealCommit::Count(step)));
        self.tx
            .send(commit)
            .await
            .map_err(|_| anyhow::anyhow!("the committer closed"))?;
        match refused.await {
            Ok(why) => Err(anyhow::anyhow!("the usage count was refused: {why}")),
            Err(_) if self.is_closed() => Err(anyhow::anyhow!("the engine closed")),
            Err(_) => Ok(()),
        }
    }
}

/// The project a billed stream's or queue's tail row names, and the stored
/// bytes it owns. A tail that does not decode fails its own stream's loads.
fn tail_owns(kv: &slatedb::KeyValue) -> Option<(ProjectId, i64)> {
    let stream = crate::keyspace::tail_hash(&kv.key);
    stream.or_else(|| crate::keyspace::queue_tail_hash(&kv.key))?;
    let usage = super::stored_tail(&kv.value).ok()?.usage?;
    let bytes = i64::try_from(usage.owned_bytes).unwrap_or(i64::MAX);
    Some((usage.project, bytes))
}

impl GroupUsage {
    /// `project`'s counters as the group's operations before left them.
    fn of<'a>(
        &'a mut self,
        engine: &ShardEngine,
        project: &ProjectId,
        now_ms: i64,
    ) -> &'a mut ProjectUsage {
        self.projects.entry(project.clone()).or_insert_with(|| {
            let stored = engine.layout.usage.rows.lock().ok();
            let stored = stored.and_then(|rows| rows.projects.get(project).cloned());
            stored.unwrap_or_else(|| ProjectUsage::opened(now_ms))
        })
    }

    /// `records` records of `payload_bytes`, stored as `stored_bytes`, were
    /// appended to a stream of `project`.
    pub(super) fn append(
        &mut self,
        engine: &ShardEngine,
        project: &ProjectId,
        (records, payload_bytes, stored_bytes): (u64, u64, u64),
    ) {
        let now_ms = billing_now_ms();
        let usage = self.of(engine, project, now_ms);
        usage.own(now_ms, i64::try_from(stored_bytes).unwrap_or(i64::MAX));
        usage.ingest(records, payload_bytes);
    }

    /// A stream of `project` that owned `stored_bytes` is purged.
    pub(super) fn purge(&mut self, engine: &ShardEngine, project: &ProjectId, stored_bytes: u64) {
        let now_ms = billing_now_ms();
        let freed = i64::try_from(stored_bytes).unwrap_or(i64::MAX);
        self.of(engine, project, now_ms).own(now_ms, -freed);
    }

    /// The streams `count_project_usage` found. Idempotent if a second step
    /// arrives in the same group or after the count already published; still
    /// stages the idempotent mark deletion so a standalone duplicate step
    /// never submits an empty `WriteBatch`.
    pub(super) fn count(&mut self, engine: &ShardEngine, step: &CountStep) {
        let uncounted = !self.counted
            && engine
                .layout
                .usage
                .rows
                .lock()
                .is_ok_and(|rows| rows.since_ms.is_some());
        self.counted = true;
        if !uncounted {
            return;
        }
        let now_ms = billing_now_ms();
        for (project, bytes) in step.owned.iter().filter(|(_, bytes)| **bytes != 0) {
            let usage = self.of(engine, project, now_ms);
            usage.own_since(step.since_ms, now_ms, *bytes);
        }
    }

    /// Stage the group's rows into `batch`, each under the log's next change.
    pub(super) fn stage(&mut self, engine: &ShardEngine, batch: &mut slatedb::WriteBatch) {
        let mut seq = engine.layout.usage.rows.lock().map_or(0, |rows| rows.seq);
        let mut projects: Vec<_> = self.projects.iter_mut().collect();
        projects.sort_by(|a, b| a.0.as_str().cmp(b.0.as_str()));
        for (project, usage) in projects {
            seq += 1;
            usage.stamp(seq);
            batch.put(
                project_usage::key(engine.home(), project.as_str()),
                usage.encode(),
            );
        }
        if self.counted {
            batch.delete(project_usage::mark_key());
        }
    }

    /// The group is about to be written: the next one stages on its rows. A
    /// write that fails retires the engine, and these with it.
    pub(super) fn publish(self, engine: &ShardEngine) {
        let Ok(mut rows) = engine.layout.usage.rows.lock() else {
            return;
        };
        for (project, usage) in self.projects {
            rows.seq = rows.seq.max(usage.seq());
            rows.projects.insert(project, usage);
        }
        if self.counted {
            rows.since_ms = None;
        }
    }
}

/// What the ledger acknowledged of each log this instance drained, by home:
/// kept in memory, so an instance that starts sends each log's rows once.
#[derive(Default)]
pub(crate) struct UsageAcks(Mutex<HashMap<u32, u64>>);

impl UsageAcks {
    /// The last change of `home`'s log the ledger holds.
    pub(crate) fn through(&self, home: u32) -> u64 {
        let acks = self.0.lock();
        acks.map_or(0, |acks| acks.get(&home).copied().unwrap_or(0))
    }

    /// The ledger holds `home`'s log's changes through `seq`.
    pub(crate) fn note(&self, home: u32, seq: u64) {
        if let Ok(mut acks) = self.0.lock() {
            let held = acks.entry(home).or_insert(seq);
            *held = seq.max(*held);
        }
    }
}

#[cfg(test)]
mod tests;

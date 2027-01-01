//! Reads over archived lineage. A read that starts in or before a segment
//! the descriptor's map has archived gets a lineage view of its descriptor
//! (`registry::lineage_archive`) before it executes, so the read, its peer
//! hops and its cursor checks resolve archived segments as they resolve
//! resident ones. A read that needs no archived segment pays nothing.
use super::read::{ReadCommand, ReadFailure, ReadOutcome, ReadService, ReadStart};
use super::read_scan::{ScanCommand, ScanOutcome};
use crate::registry::StreamDesc;
use crate::registry::replaced::lineage_archive::LineageScope;

/// The archived segments `command`'s read can reach, or `None` when it
/// reaches none.
///
/// A keyed read walks its key's chain, and no archived segment follows a
/// resident one on a chain (a segment is archived only with the
/// predecessors the map still holds), so a keyed read positioned in a
/// resident segment needs nothing. An unkeyed read walks every segment in
/// id order, where an archived segment of another key range can follow a
/// resident one.
fn scope_of(command: &ReadCommand) -> Option<LineageScope> {
    let map = command.descriptor.segments.as_ref()?;
    if map.archive_pages.is_empty() {
        return None;
    }
    let point = command.selector.as_deref().map(StreamDesc::key_point);
    let from_seg_id = match &command.start {
        ReadStart::Now => return None,
        ReadStart::Beginning => 0,
        ReadStart::Position(at) | ReadStart::Continue(at, _) => {
            if point.is_some() && map.get(at.segment).is_some() {
                return None;
            }
            at.segment
        }
    };
    Some(LineageScope {
        from_seg_id,
        to_seg_id: None,
        point,
    })
}

impl ReadService {
    /// `desc` with its archived segments in `scope` attached, for a caller
    /// that walks the lineage itself.
    pub(crate) async fn lineage_view(
        &self,
        desc: StreamDesc,
        scope: LineageScope,
    ) -> Result<StreamDesc, ReadFailure> {
        // Boxed: only a read that starts in the archive loads one, and every
        // read's future would hold room for it.
        let view = Box::pin(self.registry.lineage_view(desc, scope)).await;
        view.map_err(|error| ReadFailure::Storage(error.into()))
    }

    /// `command` over the archived lineage its start reaches.
    pub(super) async fn with_lineage(
        &self,
        command: ReadCommand,
    ) -> Result<ReadCommand, ReadFailure> {
        let Some(scope) = scope_of(&command) else {
            return Ok(command);
        };
        let descriptor = self.lineage_view(command.descriptor, scope).await?;
        Ok(ReadCommand {
            descriptor,
            ..command
        })
    }

    /// One read (`execute_read`) over the whole lineage, archived segments
    /// included. The incarnation is authenticated before the archive is
    /// touched, so a refused request loads nothing. When a shard lazily opened
    /// or transitioned during `execute_read` (invalidating the descriptor cache
    /// slot), revalidates once via `revalidate_read_outcome` (edge change #331).
    pub(crate) async fn read(&self, command: ReadCommand) -> Result<ReadOutcome, ReadFailure> {
        Self::authorize_read(&command)?;
        let retry = command.refresh.then(|| command.clone());
        let command = self.with_lineage(command).await?;
        let started = tokio::time::Instant::now();
        let outcome = self.execute_read(command).await?;
        if let Some(retry) = retry
            && !self.registry.is_fresh_match(&outcome.descriptor)
        {
            return self
                .revalidate_read_outcome(outcome, retry, started.elapsed())
                .await;
        }
        Ok(outcome)
    }

    async fn revalidate_read_outcome(
        &self,
        outcome: ReadOutcome,
        mut retry: ReadCommand,
        elapsed: std::time::Duration,
    ) -> Result<ReadOutcome, ReadFailure> {
        let fresh = self
            .registry
            .get_revalidated_all(&outcome.descriptor.sref())
            .await
            .map_err(|e| ReadFailure::Storage(e.into()))?
            .ok_or(ReadFailure::Missing)?;
        if !crate::application::creation::desc_alive(&fresh) {
            return Err(if fresh.soft_deleted {
                ReadFailure::Gone
            } else {
                ReadFailure::Missing
            });
        }
        if fresh.epoch() != outcome.descriptor.epoch() {
            return Err(ReadFailure::ChangedIncarnation);
        }
        if (fresh.sealed, &fresh.sealing)
            == (outcome.descriptor.sealed, &outcome.descriptor.sealing)
            && crate::registry::Registry::same_persisted_segments(
                fresh.segments.as_ref(),
                outcome.descriptor.segments.as_ref(),
            )
        {
            return Ok(outcome);
        }
        if let super::read::ReadMode::LongPoll(wait) = &mut retry.mode {
            *wait = (*wait)
                .min(std::time::Duration::from_secs(25))
                .saturating_sub(elapsed);
        }
        retry.descriptor = fresh;
        retry.refresh = false;
        let retry = self.with_lineage(retry).await?;
        self.execute_read(retry).await
    }

    /// One scan page (`execute_scan`). Archived lineage is loaded on demand in
    /// bounded segment-id windows inside `execute_scan` rather than up front.
    /// Revalidates once if a lazy shard open or transition expired the cached
    /// descriptor during the scan (edge change #331).
    pub(crate) async fn scan(&self, command: ScanCommand) -> Result<ScanOutcome, ReadFailure> {
        let original = command.descriptor.clone();
        let mut retry = command.clone();
        let outcome = self.execute_scan(command).await?;
        if self.registry.is_fresh_match(&original) {
            return Ok(outcome);
        }
        let fresh = self
            .registry
            .get_revalidated_all(&original.sref())
            .await
            .map_err(|e| ReadFailure::Storage(e.into()))?
            .ok_or(ReadFailure::Missing)?;
        if !crate::application::creation::desc_alive(&fresh) {
            return Err(if fresh.soft_deleted {
                ReadFailure::Gone
            } else {
                ReadFailure::Missing
            });
        }
        if fresh.epoch() != original.epoch() {
            return Err(ReadFailure::ChangedIncarnation);
        }
        retry.descriptor = fresh;
        self.execute_scan(retry).await
    }
}

#[cfg(test)]
mod tests {
    use super::scope_of;
    use crate::application::read::{ReadCommand, ReadMode, ReadPosition, ReadStart};
    use crate::registry::StreamDesc;
    use crate::registry::replaced::lineage_archive::LineageScope;
    use crate::segmap::{KEYSPACE_END, SegmentMap};

    /// A descriptor whose map churned through `cycles` split-and-merge
    /// rounds and archived its first page.
    fn archived_desc() -> StreamDesc {
        let mut map = SegmentMap::initial("", 1);
        let mut live = 0;
        for round in 0..22 {
            let (a, b) = map
                .split(live, KEYSPACE_END / 2, 3, [1; 16], [2; 16], round + 2)
                .unwrap();
            live = map.merge(a, b, 5, 0, [1; 16], round + 2).unwrap();
        }
        let batch = map.archive_batch().unwrap();
        map.evict(0, &batch).unwrap();
        let mut desc = crate::sse::feed::tests::test_desc("lineage").to_persisted();
        desc.segments = Some(map);
        StreamDesc::try_from(desc).unwrap()
    }

    fn command(start: ReadStart, selector: Option<&str>) -> ReadCommand {
        ReadCommand {
            descriptor: archived_desc(),
            key: None,
            start,
            selector: selector.map(str::to_string),
            mode: ReadMode::Replay,
            visibility: crate::shard::Deliver::Durable,
            max_bytes: 1,
            tail_max_bytes: 1,
            allow_remote: false,
            refresh: false,
        }
    }

    fn at(segment: u32) -> ReadStart {
        ReadStart::Position(ReadPosition { segment, after: 0 })
    }

    /// The archive is loaded only for a read that can reach it.
    #[test]
    fn a_read_takes_only_the_archived_lineage_its_start_reaches() {
        let point = StreamDesc::key_point("k");
        let keyed = |from_seg_id| {
            Some(LineageScope {
                from_seg_id,
                to_seg_id: None,
                point: Some(point),
            })
        };
        let unkeyed = |from_seg_id| {
            Some(LineageScope {
                from_seg_id,
                to_seg_id: None,
                point: None,
            })
        };
        assert_eq!(scope_of(&command(ReadStart::Now, Some("k"))), None);
        assert_eq!(
            scope_of(&command(ReadStart::Beginning, Some("k"))),
            keyed(0)
        );
        assert_eq!(scope_of(&command(ReadStart::Beginning, None)), unkeyed(0));
        // Segment 9 is archived, 66 is the live segment.
        assert_eq!(scope_of(&command(at(9), Some("k"))), keyed(9));
        assert_eq!(scope_of(&command(at(66), Some("k"))), None);
        assert_eq!(scope_of(&command(at(66), None)), unkeyed(66));
        let mut plain = command(ReadStart::Beginning, Some("k"));
        plain.descriptor = crate::sse::feed::tests::test_desc("p");
        assert_eq!(scope_of(&plain), None, "no map, no archive");
    }
}

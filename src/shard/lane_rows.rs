#![warn(clippy::indexing_slicing, clippy::arithmetic_side_effects)]
//! Stored dedupe state of one routing-key lane: its Stream-Seq row and its
//! producer rows. A missing row means the lane never committed. Bytes that do
//! not decode are corruption and never read as missing, because a missing row
//! reopens the lane and accepts a duplicate or a regressed sequence as new.

/// One producer's committed state: epoch, seq, commit offset and the
/// request hash of its last accepted request.
pub(crate) type ProducerRow = (u64, u64, u64, [u8; 16]);

/// Producer rows hold epoch, seq, commit offset, and the 16-byte request hash
/// (40 bytes exact). Any other width is corruption.
pub(super) fn decode_producer_row(raw: &[u8]) -> Result<ProducerRow, slatedb::Error> {
    let invalid = || slatedb::Error::data("invalid persisted producer row width".into());
    let buf: &[u8; 40] = raw.try_into().map_err(|_| invalid())?;
    let (epoch, rest) = buf.split_first_chunk::<8>().ok_or_else(invalid)?;
    let (seq, rest) = rest.split_first_chunk::<8>().ok_or_else(invalid)?;
    let (offset, rest) = rest.split_first_chunk::<8>().ok_or_else(invalid)?;
    let hash: [u8; 16] = rest.try_into().map_err(|_| invalid())?;
    Ok((
        u64::from_le_bytes(*epoch),
        u64::from_le_bytes(*seq),
        u64::from_le_bytes(*offset),
        hash,
    ))
}

/// New commits write only the full width; the decoder owns the older ones.
pub(super) fn encode_producer_row(row: ProducerRow) -> Vec<u8> {
    let (epoch, seq, offset, hash) = row;
    let mut raw = Vec::with_capacity(40);
    for field in [epoch, seq, offset] {
        raw.extend_from_slice(&field.to_le_bytes());
    }
    raw.extend_from_slice(&hash);
    raw
}

/// Stream-Seq rows hold the header text of the lane's last accepted
/// sequence. Bytes that are not UTF-8 are corruption, never an unset
/// sequence that would accept any value.
pub(super) fn decode_seq_row(raw: &[u8]) -> Result<String, slatedb::Error> {
    String::from_utf8(raw.to_vec())
        .map_err(|_| slatedb::Error::data("invalid persisted Stream-Seq row encoding".into()))
}

/// Bounded lane memory: pinned lanes on the handle and the process's lane
/// cache. Declared here because `src/shard.rs` is at its line ceiling.
#[path = "lane_cache.rs"]
pub(crate) mod lane_cache;

use std::sync::Arc;

use lane_cache::{
    Acquire, Install, Known, LaneId, LaneKey, LaneRow, SeedInstall, lane_cache as cache,
};

/// A segment's lane rows as a caller outside the shard names them: its
/// producer row and its Stream-Seq text.
pub(crate) type Lanes = (Option<ProducerRow>, Option<String>);

/// What a handle's cache knows of a sealed segment's lanes.
pub(crate) struct KnownLanes {
    pub producer: Known<ProducerRow>,
    pub seq: Known<String>,
}

impl super::ShardEngine {
    /// The process's lane cache budget, as the memory budget lines count
    /// it (`spill::budget`).
    #[cfg(test)]
    pub(crate) const LANE_CACHE_BYTES: u64 = lane_cache::LANE_CACHE_BYTES;

    /// Whether every group this engine applied is durable: nothing its
    /// store shows a reader now can still be lost with the engine. A reader
    /// that keeps what it read as final (a consumer's drained segment) asks
    /// after its read: a group that wrote what it saw is then durable, or
    /// still counted here.
    pub(crate) fn applied_is_durable(&self) -> bool {
        self.in_flight
            .lock()
            .is_ok_and(|handoff| handoff.pending().is_empty())
    }

    /// The lane rows segment `identity` itself holds for routing key
    /// `key_hash`, as this engine's store has them: its row of producer
    /// `producer` and, when `seq`, its Stream-Seq row. A segment's own
    /// rows only: a caller walking a key's chain asks each segment's owner.
    pub(crate) async fn stored_lanes(
        &self,
        identity: &[u8; 16],
        key_hash: &[u8; 16],
        producer: Option<&str>,
        seq: bool,
    ) -> Result<Lanes, slatedb::Error> {
        use super::rows::{producer_key, seq_key};
        let producer = match producer {
            Some(id) => match self.db.get(producer_key(identity, key_hash, id)).await? {
                Some(raw) => Some(decode_producer_row(&raw)?),
                None => None,
            },
            None => None,
        };
        let seq = match seq {
            true => self.db.get(seq_key(identity, key_hash)).await?,
            false => None,
        };
        let seq = seq.map(|raw| decode_seq_row(&raw)).transpose()?;
        Ok((producer, seq))
    }

    /// Test helper: push or clear a synthetic in-flight group (`seq = 0`) so
    /// callers outside `mod shard` can exercise `applied_is_durable() == false`
    /// without blocking subsequent real commits (`seq > 0`).
    #[cfg(test)]
    pub(crate) fn test_set_in_flight(&self, active: bool) {
        if active {
            self.in_flight
                .lock()
                .unwrap()
                .publication()
                .unwrap()
                .push(super::InFlightGroup {
                    seq: 0,
                    written_at: std::time::Instant::now(),
                    queue_wait_us: 0,
                    encode_us: 0,
                    write_us: 0,
                    reqs: 1,
                    records_n: 0,
                    bytes: 0,
                    effects: super::DurableEffects::default(),
                });
        } else {
            let _ = self.in_flight.lock().unwrap().take_durable(0);
        }
    }
}

/// Request-scoped guard keeping seeded lanes resident on the target handle
/// (and keeping the handle itself pinned against idle eviction) across
/// enqueue and commit completion. Dropping releases every tracked seed ref so
/// idle duplicate traffic leaves the handle and stays in the 4 MiB cache.
pub(crate) struct SeedGuard {
    handle: Arc<super::StreamHandle>,
    lanes: Vec<([u8; 16], LaneId)>,
}

/// Originating predecessor segment id and committed producer row.
pub(crate) type OriginRow = (u32, ProducerRow);

/// Result of acquiring already-held/cached lanes on a handle.
pub(crate) struct Acquired {
    pub producer: bool,
    pub seq: bool,
    pub origin: Option<OriginRow>,
    pub rev: u64,
}

/// Result of installing a producer seed row.
#[derive(Debug, PartialEq)]
pub(crate) enum Seeded {
    Stale,
    Ok(Option<OriginRow>),
}

impl Seeded {
    pub(crate) fn is_stale(&self) -> bool {
        matches!(self, Self::Stale)
    }

    pub(crate) fn origin(self) -> Option<OriginRow> {
        match self {
            Self::Ok(origin) => origin,
            Self::Stale => None,
        }
    }
}

impl SeedGuard {
    pub(crate) fn new(handle: Arc<super::StreamHandle>) -> Self {
        Self {
            handle,
            lanes: Vec::new(),
        }
    }

    /// Acquire any already-held or cached lanes for `key_hash` into this guard.
    pub(crate) fn acquire(
        &mut self,
        key_hash: [u8; 16],
        producer: Option<&str>,
        seq: bool,
    ) -> Result<Acquired, &'static str> {
        let mut st = self
            .handle
            .state
            .lock()
            .map_err(|_| "poisoned stream state")?;
        st.release_durable_lanes(self.handle.hash, cache());
        let mut producer_held = true;
        let mut producer_origin = None;
        if let Some(id) = producer {
            let lane = LaneId::Producer(id.into());
            match st.acquire_lane(self.handle.hash, key_hash, &lane, cache()) {
                Acquire::Held(origin) => {
                    self.lanes.push((key_hash, lane));
                    producer_origin = origin;
                }
                Acquire::Missing(_) => producer_held = false,
            }
        }
        let mut seq_held = true;
        if seq {
            match st.acquire_lane(self.handle.hash, key_hash, &LaneId::Seq, cache()) {
                Acquire::Held(_) => self.lanes.push((key_hash, LaneId::Seq)),
                Acquire::Missing(_) => seq_held = false,
            }
        }
        Ok(Acquired {
            producer: producer_held,
            seq: seq_held,
            origin: producer_origin,
            rev: st.hot.lanes.rev(),
        })
    }

    /// Install an asynchronously resolved producer row into the handle and
    /// this guard. Returns `Seeded::Stale` on `StaleRev`, or `Seeded::Ok`
    /// with the winning row's predecessor provenance.
    pub(crate) fn install_producer(
        &mut self,
        lane_key: ([u8; 16], &str),
        value: (Option<u32>, ProducerRow),
        rev_before: u64,
    ) -> Result<Seeded, &'static str> {
        let (key_hash, id) = lane_key;
        let (origin, row) = value;
        let lane = LaneId::Producer(id.into());
        let mut st = self
            .handle
            .state
            .lock()
            .map_err(|_| "poisoned stream state")?;
        let res = st.try_install_seed(
            SeedInstall {
                identity: self.handle.hash,
                key_hash,
                lane: lane.clone(),
                row: LaneRow::Producer(origin, row),
                rev_before,
            },
            cache(),
        );
        match res {
            Install::Installed(provenance) => {
                self.lanes.push((key_hash, lane));
                Ok(Seeded::Ok(provenance))
            }
            Install::StaleRev => Ok(Seeded::Stale),
        }
    }

    /// Install an asynchronously resolved Stream-Seq row into the handle and
    /// this guard. Returns `Ok(false)` on `StaleRev`.
    pub(crate) fn install_seq(
        &mut self,
        key_hash: [u8; 16],
        seq: String,
        rev_before: u64,
    ) -> Result<bool, &'static str> {
        let mut st = self
            .handle
            .state
            .lock()
            .map_err(|_| "poisoned stream state")?;
        let res = st.try_install_seed(
            SeedInstall {
                identity: self.handle.hash,
                key_hash,
                lane: LaneId::Seq,
                row: LaneRow::Seq(seq),
                rev_before,
            },
            cache(),
        );
        match res {
            Install::Installed(_) => {
                self.lanes.push((key_hash, LaneId::Seq));
                Ok(true)
            }
            Install::StaleRev => Ok(false),
        }
    }

    /// Install any newly resolved producer and/or Stream-Seq row together
    /// under `rev_before`, returning `Seeded::Stale` if either sees `StaleRev`.
    pub(crate) fn install_pair(
        &mut self,
        key_hash: [u8; 16],
        producer: Option<(&str, Option<u32>, ProducerRow)>,
        seq: Option<String>,
        rev_before: u64,
    ) -> Result<Seeded, &'static str> {
        let mut origin = None;
        if let Some((id, seg, row)) = producer {
            let seeded = self.install_producer((key_hash, id), (seg, row), rev_before)?;
            if seeded.is_stale() {
                return Ok(Seeded::Stale);
            }
            origin = seeded.origin();
        }
        if let Some(seq) = seq
            && !self.install_seq(key_hash, seq, rev_before)?
        {
            return Ok(Seeded::Stale);
        }
        Ok(Seeded::Ok(origin))
    }

    /// Wrap this guard in an opaque timeout-defusal handle; dropping the
    /// returned boxed closure drops this guard and releases its seed refs.
    pub(crate) fn into_defuse(mut self) -> Box<dyn FnMut() + Send> {
        Box::new(move || self.defuse_on_timeout())
    }

    /// Release all currently tracked seed refs without dropping the guard.
    fn release_all(&mut self) {
        if self.lanes.is_empty() {
            return;
        }
        if let Ok(mut st) = self.handle.state.lock() {
            for (key_hash, lane) in self.lanes.drain(..) {
                st.release_seed(key_hash, &lane);
            }
        }
    }

    /// On `APPEND_TIMEOUT`, convert active seed refs into durability pins in
    /// case the request is still queued in the committer's channel.
    pub(crate) fn defuse_on_timeout(&mut self) {
        if self.lanes.is_empty() {
            return;
        }
        if let Ok(mut st) = self.handle.state.lock() {
            for (key_hash, lane) in self.lanes.drain(..) {
                st.defuse_seed(key_hash, lane);
            }
        }
    }
}

impl Drop for SeedGuard {
    fn drop(&mut self) {
        self.release_all();
    }
}

impl super::StreamHandle {
    /// Start a request-scoped `SeedGuard` bound to this handle incarnation.
    pub(crate) fn begin_seed(self: &Arc<Self>) -> SeedGuard {
        SeedGuard::new(self.clone())
    }

    #[cfg(test)]
    pub(crate) fn pinned_lanes(&self) -> usize {
        self.state.lock().map_or(0, |st| st.hot.lanes.pinned())
    }

    fn sealed_key(&self, identity: [u8; 16], key_hash: [u8; 16], lane: LaneId) -> Option<LaneKey> {
        let mut st = self.state.lock().ok()?;
        Some(LaneKey {
            scope: st.hot.lanes.scope(),
            identity,
            key_hash,
            lane,
        })
    }

    /// What this handle's cache knows of sealed predecessor `identity`'s
    /// lanes for `key_hash`. A lane the caller does not name is `Absent`.
    pub(crate) fn known_sealed_lanes(
        &self,
        identity: [u8; 16],
        key_hash: [u8; 16],
        producer: Option<&str>,
        seq: bool,
    ) -> KnownLanes {
        let known = |lane: LaneId| match self.sealed_key(identity, key_hash, lane) {
            Some(key) => cache().get(&key),
            None => Known::Unknown,
        };
        let producer = match producer.map(|id| known(LaneId::Producer(id.into()))) {
            Some(Known::Row(LaneRow::Producer(_, row))) => Known::Row(row),
            Some(Known::Unknown) => Known::Unknown,
            Some(Known::Row(LaneRow::Seq(_)) | Known::Absent) | None => Known::Absent,
        };
        let seq = match seq.then(|| known(LaneId::Seq)) {
            Some(Known::Row(LaneRow::Seq(seq))) => Known::Row(seq),
            Some(Known::Unknown) => Known::Unknown,
            Some(Known::Row(LaneRow::Producer(_, _)) | Known::Absent) | None => Known::Absent,
        };
        KnownLanes { producer, seq }
    }

    /// Remember what sealed predecessor `identity` holds for `key_hash`:
    /// its row of producer `producer.0`, and, when `seq_asked`, its
    /// Stream-Seq row; each as the row or its absence. A sealed segment's
    /// rows never change, so what is remembered is never stale.
    pub(crate) fn remember_sealed_lanes(
        &self,
        identity: [u8; 16],
        key_hash: [u8; 16],
        producer: Option<(&str, Option<ProducerRow>)>,
        seq: Option<&Option<String>>,
    ) {
        if let Some((id, row)) = producer
            && let Some(key) = self.sealed_key(identity, key_hash, LaneId::Producer(id.into()))
        {
            cache().put(key, row.map(|r| LaneRow::Producer(None, r)));
        }
        if let Some(seq) = seq
            && let Some(key) = self.sealed_key(identity, key_hash, LaneId::Seq)
        {
            cache().put(key, seq.clone().map(LaneRow::Seq));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::lane_cache::Known;
    use super::{ProducerRow, encode_producer_row};
    use crate::shard::rows::{producer_key, seq_key};
    use std::sync::Arc;
    use std::time::Duration;

    #[tokio::test(crate = "crate::test_rt")]
    async fn engine_and_handle_lane_accessors_round_trip() {
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let db = Arc::new(
            crate::keyspace::db_builder("lane-rows", store.clone())
                .build()
                .await
                .unwrap(),
        );
        let engine = super::super::ShardEngine::start(
            "lane-rows".into(),
            db,
            store,
            super::super::ShardConfig::default(),
            None,
            Default::default(),
        );
        assert!(engine.applied_is_durable());
        engine
            .in_flight
            .lock()
            .unwrap()
            .publication()
            .unwrap()
            .push(super::super::InFlightGroup {
                seq: 1,
                written_at: std::time::Instant::now(),
                queue_wait_us: 0,
                encode_us: 0,
                write_us: 0,
                reqs: 1,
                records_n: 0,
                bytes: 0,
                effects: super::super::DurableEffects::default(),
            });
        assert!(!engine.applied_is_durable());
        let _ = engine.in_flight.lock().unwrap().take_durable(1);
        assert!(engine.applied_is_durable());

        let id = [0x21u8; 16];
        let kh = [0x31u8; 16];
        let row: ProducerRow = (2, 7, 19, [0x44; 16]);
        let mut batch = slatedb::WriteBatch::new();
        batch.put(producer_key(&id, &kh, "p1"), encode_producer_row(row));
        batch.put(seq_key(&id, &kh), b"seq-007");
        engine.db.write(batch).await.unwrap();
        let stored = engine
            .stored_lanes(&id, &kh, Some("p1"), true)
            .await
            .unwrap();
        assert_eq!(stored, (Some(row), Some("seq-007".to_string())));

        let handle = engine.stream_handle([0x22u8; 16]).await.unwrap();
        let mut guard = handle.begin_seed();
        let acq = guard.acquire(kh, None, false).unwrap();
        assert_eq!((acq.producer, acq.seq), (true, true));
        let acq = guard.acquire(kh, Some("p1"), true).unwrap();
        assert_eq!((acq.producer, acq.seq), (false, false));
        let seeded = guard.install_producer((kh, "p1"), (Some(0), row), acq.rev);
        assert_eq!(seeded.unwrap(), super::Seeded::Ok(Some((0, row))));
        let acq2 = guard.acquire(kh, Some("p1"), true).unwrap();
        assert_eq!(
            (acq2.producer, acq2.seq, acq2.origin),
            (true, false, Some((0, row)))
        );
        assert!(guard.install_seq(kh, "seq-007".into(), acq2.rev).unwrap());
        drop(guard);
        assert!(handle.state.lock().unwrap().producers.is_empty());
        assert!(handle.state.lock().unwrap().seqs.is_empty());
        let mut guard2 = handle.begin_seed();
        let acq3 = guard2.acquire(kh, Some("p1"), true).unwrap();
        assert_eq!(
            (acq3.producer, acq3.seq, acq3.origin),
            (true, true, Some((0, row)))
        );
        drop(guard2);

        let prev = [0x23u8; 16];
        let miss = handle.known_sealed_lanes(prev, kh, Some("p1"), true);
        assert!(miss.producer.is_unknown());
        handle.remember_sealed_lanes(
            prev,
            kh,
            Some(("p1", Some(row))),
            Some(&Some("seq-007".into())),
        );
        let known = handle.known_sealed_lanes(prev, kh, Some("p1"), true);
        assert_eq!(known.producer, Known::Row(row));
        assert_eq!(known.seq, Known::Row("seq-007".to_string()));
        engine.begin_close();
        engine
            .await_terminated(Duration::from_secs(5))
            .await
            .unwrap();
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn seeded_helpers_and_seed_guard_install_pair_and_defuse() {
        let row: ProducerRow = (3, 9, 25, [0x55; 16]);
        assert!(super::Seeded::Stale.is_stale());
        assert!(!super::Seeded::Ok(None).is_stale());
        assert_eq!(super::Seeded::Stale.origin(), None);
        assert_eq!(super::Seeded::Ok(None).origin(), None);
        assert_eq!(super::Seeded::Ok(Some((7, row))).origin(), Some((7, row)));

        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let db = Arc::new(
            crate::keyspace::db_builder("lane-rows-pair", store.clone())
                .build()
                .await
                .unwrap(),
        );
        let engine = super::super::ShardEngine::start(
            "lane-rows-pair".into(),
            db,
            store,
            super::super::ShardConfig::default(),
            None,
            Default::default(),
        );
        let handle = engine.stream_handle([0x25u8; 16]).await.unwrap();
        let kh = [0x35u8; 16];
        let mut guard = handle.begin_seed();
        let acq = guard.acquire(kh, Some("p1"), true).unwrap();
        let res = guard
            .install_pair(kh, Some(("p1", Some(7), row)), Some("s1".into()), acq.rev)
            .unwrap();
        assert_eq!(res, super::Seeded::Ok(Some((7, row))));
        guard.defuse_on_timeout();
        drop(guard);
        {
            let st = handle.state.lock().unwrap();
            assert_eq!(
                st.hot.lanes.pinned(),
                2,
                "defuse_on_timeout must convert both seed refs to durability pins"
            );
            assert!(st.producers.contains_key(&(kh, "p1".into())));
            assert!(st.seqs.contains_key(&kh));
        }
        engine.begin_close();
        engine
            .await_terminated(Duration::from_secs(5))
            .await
            .unwrap();
    }
}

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

use lane_cache::{Known, LaneId, LaneKey, LaneRow, lane_cache as cache};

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

impl super::StreamHandle {
    /// Whether this handle holds, for the committer, the producer lane and
    /// the Stream-Seq lane of routing key `key_hash` that a request names,
    /// seeding each from the lane cache when its durable row is cached.
    /// A lane the request does not name counts as held. A poisoned state
    /// holds nothing: the committer refuses the request itself.
    pub(crate) fn lanes_held(
        &self,
        key_hash: [u8; 16],
        producer: Option<&str>,
        seq: bool,
    ) -> (bool, bool) {
        let Ok(mut st) = self.state.lock() else {
            return (false, false);
        };
        st.release_durable_lanes(self.hash, cache());
        let mut held = |lane: LaneId| st.lane_held(self.hash, key_hash, &lane, cache());
        let producer = producer.is_none_or(|id| held(LaneId::Producer(id.into())));
        (producer, !seq || held(LaneId::Seq))
    }

    /// Seed rows for the request's lanes that the handle does not hold: a
    /// held row is the committer's own and wins.
    pub(crate) fn seed_lanes(
        &self,
        key_hash: [u8; 16],
        producer: Option<(&str, ProducerRow)>,
        seq: Option<String>,
    ) {
        let Ok(mut st) = self.state.lock() else {
            return;
        };
        if let Some((id, row)) = producer {
            let lane = LaneId::Producer(id.into());
            st.seed_lane(key_hash, &lane, LaneRow::Producer(row));
        }
        if let Some(seq) = seq {
            st.seed_lane(key_hash, &LaneId::Seq, LaneRow::Seq(seq));
        }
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
            Some(Known::Row(LaneRow::Producer(row))) => Known::Row(row),
            Some(Known::Unknown) => Known::Unknown,
            Some(Known::Row(LaneRow::Seq(_)) | Known::Absent) | None => Known::Absent,
        };
        let seq = match seq.then(|| known(LaneId::Seq)) {
            Some(Known::Row(LaneRow::Seq(seq))) => Known::Row(seq),
            Some(Known::Unknown) => Known::Unknown,
            Some(Known::Row(LaneRow::Producer(_)) | Known::Absent) | None => Known::Absent,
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
            cache().put(key, row.map(LaneRow::Producer));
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
        assert_eq!(handle.lanes_held(kh, None, false), (true, true));
        assert_eq!(handle.lanes_held(kh, Some("p1"), false), (false, true));
        assert_eq!(handle.lanes_held(kh, None, true), (true, false));
        assert_eq!(handle.lanes_held(kh, Some("p1"), true), (false, false));
        handle.seed_lanes(kh, Some(("p1", row)), None);
        assert_eq!(handle.lanes_held(kh, Some("p1"), true), (true, false));
        handle.seed_lanes(kh, None, Some("seq-007".to_string()));
        assert_eq!(handle.lanes_held(kh, Some("p1"), true), (true, true));

        let prev = [0x23u8; 16];
        assert!(
            handle
                .known_sealed_lanes(prev, kh, Some("p1"), true)
                .producer
                .is_unknown()
        );
        handle.remember_sealed_lanes(
            prev,
            kh,
            Some(("p1", Some(row))),
            Some(&Some("seq-007".to_string())),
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
}

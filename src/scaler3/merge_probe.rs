//! Whether two adjacent live segments may merge (A5).
//!
//! A merge used to be decided from the sketches one instance held: every
//! segment it had sketched was cold, and the controller then merged the
//! first adjacent pair old enough. Across servers that is unsound in both
//! directions. A hot sibling on another instance has no sketch here, so it
//! was merged with its cold neighbour; and two idle children on two
//! instances each left one sketch per instance, so neither instance ever
//! saw the two cold sketches a merge needed.
//!
//! The pair is now named where the map is read, and each of its segments
//! is judged by its own owner:
//!
//! - the pair's low segment must be this instance's: one instance proposes
//!   a given merge;
//! - each segment's [`Heat`] comes from the scaler of the instance that
//!   owns its shard, this one's or a peer's over `segment-heat`, which
//!   answers only for a shard it owns (409 when the shard moved);
//! - a segment with no sketch took no append within the sketch's idle
//!   window: it is cold;
//! - both must be cold for the merge patience, and together they must
//!   carry under half the split line, so the merged segment is not one a
//!   split takes apart again.
use super::{Scaler, merge_patience};
use crate::application::read_remote::InternalTarget;
use crate::application::topology::TopologyService;
use crate::registry::StreamDesc;
use crate::segmap::SegmentDesc;
use crate::shard_directory::{Adoption, ResolveError};

/// The most two segments may carry together and still merge, as a share of
/// the split line: a merged segment at the split line would split again.
const MERGED_LOAD_MAX: f64 = 0.5;

/// How hot a segment is at its owner.
#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Heat {
    /// Cold for the merge patience, or not sketched at all.
    pub cold: bool,
    /// Its highest rate as a share of the split line (1.0: it would split).
    pub load: f64,
}

impl Heat {
    /// A segment with no sketch.
    const IDLE: Heat = Heat {
        cold: true,
        load: 0.0,
    };

    /// A segment whose heat cannot be read: never merged on a guess.
    const UNKNOWN: Heat = Heat {
        cold: false,
        load: f64::INFINITY,
    };
}

/// Whether segments of heats `a` and `b` may merge.
pub(crate) fn may_merge(a: Heat, b: Heat) -> bool {
    a.cold && b.cold && a.load + b.load < MERGED_LOAD_MAX
}

/// A rate as a share of the split line of its limit; a limit of zero
/// splits at any rate.
fn share(rate: f64, line: f64) -> f64 {
    if line > 0.0 {
        rate / line
    } else if rate > 0.0 {
        f64::INFINITY
    } else {
        0.0
    }
}

impl Scaler {
    /// The heat of segment `seg_id` of incarnation `epoch` of `sref` on
    /// this instance.
    pub(crate) fn heat(
        &self,
        sref: &crate::tenant::TenantStreamRef,
        epoch: &str,
        seg_id: u32,
    ) -> Heat {
        let now = self.clock.monotonic().millis();
        let Ok(state) = self.state.lock() else {
            return Heat::UNKNOWN;
        };
        let sketch = state.sketches.get(&(sref.clone(), seg_id));
        let Some(sketch) = sketch.filter(|sketch| sketch.epoch == epoch) else {
            return Heat::IDLE;
        };
        let (limits, hot) = (&self.limits, self.policy.hot_pct);
        let rates = [
            share(sketch.dist.bytes.value(now), limits.bytes_per_sec * hot),
            share(sketch.dist.reqs.value(now), limits.reqs_per_sec * hot),
            share(sketch.dist.recs.value(now), limits.recs_per_sec * hot),
        ];
        Heat {
            cold: sketch.cold_streak >= merge_patience(&self.policy),
            load: rates.into_iter().fold(0.0, f64::max),
        }
    }
}

/// What the probe of one pair came to.
#[derive(Debug, PartialEq)]
pub(super) enum Verdict {
    /// Both segments are cold enough: merge them.
    Merge,
    /// One is warm, or the pair together is: leave them.
    Warm,
    /// The pair's low segment is another instance's to propose.
    NotOurs,
    /// A segment's owner could not be asked: nothing is known.
    Unknown,
}

/// Probe the adjacent live pair `low`, `high` of `desc`.
pub(super) async fn probe(
    topology: &TopologyService,
    desc: &StreamDesc,
    low: &SegmentDesc,
    high: &SegmentDesc,
) -> Verdict {
    let ours = match owner(topology, desc, low).await {
        Some(None) => topology
            .scaler
            .heat(&desc.sref(), &desc.stream_epoch, low.seg_id),
        Some(Some(_)) => return Verdict::NotOurs,
        None => return Verdict::Unknown,
    };
    let theirs = match owner(topology, desc, high).await {
        Some(None) => Some(
            topology
                .scaler
                .heat(&desc.sref(), &desc.stream_epoch, high.seg_id),
        ),
        Some(Some(peer)) => peer_heat(topology, desc, high, &peer).await,
        None => None,
    };
    match theirs {
        Some(theirs) if may_merge(ours, theirs) => Verdict::Merge,
        Some(_) => Verdict::Warm,
        None => Verdict::Unknown,
    }
}

/// Who owns `segment`'s shard: `Some(None)` this instance, `Some(Some)`
/// the named peer, `None` when it cannot be told now.
async fn owner(
    topology: &TopologyService,
    desc: &StreamDesc,
    segment: &SegmentDesc,
) -> Option<Option<String>> {
    let route = desc.segment_route(segment);
    match topology
        .shards
        .resolve_routed(&route, Adoption::Internal)
        .await
    {
        Ok(_) => Some(None),
        Err(ResolveError::NotOwner { owner, .. }) => Some(Some(owner)),
        Err(_) => None,
    }
}

/// `segment`'s heat at `peer`, which owns its shard; `None` when the peer
/// did not answer for it (unreachable, or the shard moved).
async fn peer_heat(
    topology: &TopologyService,
    desc: &StreamDesc,
    segment: &SegmentDesc,
    peer: &str,
) -> Option<Heat> {
    let target = InternalTarget::of(desc, segment.seg_id)?;
    let call = crate::application::peer_call::PeerCall {
        peer: &topology.peer,
        target: &target,
        key: None,
        timeout: std::time::Duration::from_secs(5),
    };
    let name = crate::peer::encode_stream_name_path(&desc.name);
    let answered = call.post(peer, &format!("segment-heat/{name}"), &()).await;
    let (status, body) = answered.ok()?;
    if status != 200 {
        return None;
    }
    serde_json::from_slice(&body).ok()
}

#[cfg(test)]
mod tests {
    use super::{Heat, may_merge, share};

    fn heat(cold: bool, load: f64) -> Heat {
        Heat { cold, load }
    }

    /// Both segments cold, and together under half the split line.
    #[test]
    fn a_pair_merges_only_cold_and_under_half_the_split_line_together() {
        assert!(may_merge(Heat::IDLE, Heat::IDLE));
        assert!(may_merge(heat(true, 0.2), heat(true, 0.29)));
        // Warm siblings: each cold, together at half the line. They stay
        // apart, so a merge is not followed by the split of its child.
        assert!(!may_merge(heat(true, 0.25), heat(true, 0.25)));
        assert!(!may_merge(heat(true, 0.0), heat(true, 0.5)));
        // A segment not cold for the patience never merges, however idle
        // its sibling.
        assert!(!may_merge(heat(false, 0.0), Heat::IDLE));
        assert!(!may_merge(Heat::IDLE, heat(false, 0.01)));
        assert!(!may_merge(Heat::IDLE, Heat::UNKNOWN));
    }

    /// A rate is a share of its split line; no limit splits at any rate.
    #[test]
    fn a_rate_is_a_share_of_its_split_line() {
        assert_eq!(share(25.0, 100.0), 0.25);
        assert_eq!(share(0.0, 0.0), 0.0);
        assert_eq!(share(0.1, 0.0), f64::INFINITY);
    }

    #[test]
    fn scaler_heat_scales_each_limit_axis_by_hot_pct() {
        let policy = crate::scaler3::ScalePolicy {
            hot_pct: 0.5,
            ..Default::default()
        };
        let desc = crate::sse::feed::tests::test_desc("heat-axes");
        let seg = desc.resolve_segment("");
        // Bytes axis only (reqs/recs huge so bytes dominates): 100 B / (200 * 0.5) = 1.0
        for (bytes_lim, reqs_lim, recs_lim, bytes, recs) in [
            (200.0, 1e9, 1e9, 100u32, 1u32),
            (1e9, 20.0, 1e9, 1u32, 1u32),
            (1e9, 1e9, 200.0, 1u32, 100u32),
        ] {
            let adm = crate::config::AdmissionConfig {
                limit_bytes_per_sec: bytes_lim,
                limit_reqs_per_sec: reqs_lim,
                limit_recs_per_sec: recs_lim,
                ..Default::default()
            };
            let clock = std::sync::Arc::new(crate::runtime::ManualClock::at(1_000));
            let scaler = crate::scaler3::Scaler::new(&policy, &adm, clock);
            scaler.note_append(&desc, &seg, u64::from(bytes), u64::from(recs));
            let h = scaler.heat(&desc.sref(), &desc.stream_epoch, seg.seg_id);
            let want = if bytes_lim < 1e8 {
                (f64::from(bytes) / 120.0) / (bytes_lim * 0.5)
            } else if reqs_lim < 1e8 {
                (1.0 / 120.0) / (reqs_lim * 0.5)
            } else {
                (f64::from(recs) / 120.0) / (recs_lim * 0.5)
            };
            assert!(
                (h.load - want).abs() < 1e-6,
                "got {} want {} for ({bytes_lim}, {reqs_lim}, {recs_lim})",
                h.load,
                want
            );
        }
    }
}

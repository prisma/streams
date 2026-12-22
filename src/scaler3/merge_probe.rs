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
use super::{SKETCH_MAX, ScalePolicy, Scaler, State, cooldown_ms, merge_patience};
use crate::application::read_remote::InternalTarget;
use crate::application::topology::TopologyService;
use crate::registry::StreamDesc;
use crate::segmap::SegmentDesc;
use crate::shard_directory::{Adoption, ResolveError};
use crate::tenant::TenantStreamRef;
use std::collections::HashMap;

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

    /// Record a published split or merge transition: retire its parent
    /// sketches, stamp post-publish cooldown, and keep or clear `converging`.
    pub(crate) fn note_transition(
        &self,
        stream: &TenantStreamRef,
        epoch: &str,
        retired: &[u32],
        still_split: bool,
    ) {
        let now = self.clock.monotonic().millis();
        let Ok(mut g) = self.state.lock() else {
            return;
        };
        for &seg_id in retired {
            g.sketches.remove(&(stream.clone(), seg_id));
        }
        let key = (stream.clone(), epoch.to_string());
        g.last_transition_ms.insert(key.clone(), now);
        if still_split {
            insert_converging(&mut g.converging, key, now);
        } else {
            g.converging.remove(&key);
        }
    }

    /// Drop `(stream, epoch)` from the idle convergence tracker once it is
    /// gone, single-segment, or has no locally owned adjacent low segment.
    pub(crate) fn clear_converging(&self, stream: &TenantStreamRef, epoch: &str) {
        let Ok(mut g) = self.state.lock() else {
            return;
        };
        g.converging.remove(&(stream.clone(), epoch.to_string()));
    }
}

fn insert_converging(
    converging: &mut HashMap<(TenantStreamRef, String), i64>,
    key: (TenantStreamRef, String),
    now_ms: i64,
) {
    if !converging.contains_key(&key)
        && converging.len() >= SKETCH_MAX
        && let Some(victim) = converging
            .iter()
            .min_by_key(|((n, e), at)| {
                (**at, n.project_id().as_str(), n.name().as_str(), e.as_str())
            })
            .map(|(k, _)| k.clone())
    {
        converging.remove(&victim);
    }
    converging.insert(key, now_ms);
}

/// Before pruning idle sketches, remember every split stream (`seg_id >= 1`)
/// so it still proposes `N -> 1` merges after its sketches expire.
pub(super) fn record_split_sketches(g: &mut State, now_ms: i64) {
    let split_keys: Vec<(TenantStreamRef, String)> = g
        .sketches
        .iter()
        .filter(|((_, seg_id), _)| *seg_id >= 1)
        .map(|((name, _), sk)| (name.clone(), sk.epoch.clone()))
        .collect();
    for key in split_keys {
        insert_converging(&mut g.converging, key, now_ms);
    }
}

/// Split streams eligible for a merge proposal on this evaluation pass.
pub(super) fn merge_candidates(
    g: &State,
    now_ms: i64,
    pol: &ScalePolicy,
) -> Vec<(TenantStreamRef, String)> {
    let mut per_stream: HashMap<&TenantStreamRef, (bool, &str)> = HashMap::new();
    for ((name, _), sk) in &g.sketches {
        let e = per_stream.entry(name).or_insert((true, sk.epoch.as_str()));
        e.0 &= sk.cold_streak >= merge_patience(pol);
        e.0 &= e.1 == sk.epoch.as_str();
    }
    g.converging
        .keys()
        .filter(|(name, epoch)| {
            let local_ok = match per_stream.get(name) {
                Some((all_cold, cur_epoch)) => *cur_epoch == epoch.as_str() && *all_cold,
                None => true,
            };
            let last = g
                .last_transition_ms
                .get(&(name.clone(), epoch.clone()))
                .copied()
                .unwrap_or(i64::MIN / 2);
            local_ok && now_ms - last >= cooldown_ms(pol)
        })
        .cloned()
        .collect()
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

    /// Carbon R1 #3(a): a split stream whose sketches expire past SKETCH_IDLE_MS
    /// (600 s == default SCALE_COOLDOWN_SECS) must still be proposed for merge
    /// once cooldown elapses.
    #[test]
    fn idle_split_stream_proposes_merge_after_sketch_eviction() {
        let policy = crate::scaler3::ScalePolicy::default();
        let adm = crate::config::AdmissionConfig::default();
        let clock = std::sync::Arc::new(crate::runtime::ManualClock::at(1_000));
        let scaler = crate::scaler3::Scaler::new(&policy, &adm, clock.clone());
        let mut persisted = crate::sse::feed::tests::test_desc("idle-conv").to_persisted();
        let mut map = crate::segmap::SegmentMap::initial("", 1);
        let _ = map
            .split(0, crate::segmap::KEYSPACE_END / 2, 1, [1; 16], [2; 16], 2)
            .unwrap();
        persisted.segments = Some(map);
        let desc = crate::registry::StreamDesc::try_from(persisted).unwrap();
        let seg = desc.resolve_segment("k");
        assert!(seg.seg_id >= 1);
        scaler.note_append(&desc, &seg, 64, 1);
        // Evaluate once while sketch is alive, then advance past SKETCH_IDLE_MS (600s)
        // and default cooldown (600s) with zero further traffic.
        let _ = scaler.evaluate();
        clock.advance(std::time::Duration::from_secs(601));
        let (_, merges) = scaler.evaluate();
        assert_eq!(
            merges,
            vec![(desc.sref(), desc.stream_epoch.clone())],
            "idle split stream must propose merge even after its sketches age out"
        );
    }

    #[test]
    fn note_transition_and_clear_converging_track_split_lifecycle_and_cooldown() {
        let policy = crate::scaler3::ScalePolicy {
            cooldown_secs: 60,
            hot_evals: 1,
            ..Default::default()
        };
        let adm = crate::config::AdmissionConfig::default();
        let clock = std::sync::Arc::new(crate::runtime::ManualClock::at(10_000));
        let scaler = crate::scaler3::Scaler::new(&policy, &adm, clock.clone());
        let desc = crate::sse::feed::tests::test_desc("trans-life");
        let seg0 = desc.resolve_segment("k");
        scaler.note_append(&desc, &seg0, 64, 1);
        assert_ne!(
            scaler.heat(&desc.sref(), &desc.stream_epoch, 0),
            Heat::IDLE,
            "sketch present before transition"
        );
        // Unsplit seg_id == 0 must not enter converging when it ages out.
        let _ = scaler.evaluate();
        // Publish 1 -> 2 split: retires seg 0, stamps cooldown, remembers converging.
        scaler.note_transition(&desc.sref(), &desc.stream_epoch, &[0], true);
        assert_eq!(
            scaler.heat(&desc.sref(), &desc.stream_epoch, 0),
            Heat::IDLE,
            "retired sketch must be removed"
        );
        clock.advance(std::time::Duration::from_millis(59_999));
        assert!(
            scaler.evaluate().1.is_empty(),
            "post-publish cooldown must block merge 1ms before expiry"
        );
        clock.advance(std::time::Duration::from_millis(1));
        assert_eq!(
            scaler.evaluate().1,
            vec![(desc.sref(), desc.stream_epoch.clone())],
            "converging stream must propose merge at exact cooldown boundary"
        );
        // Clearing converging suppresses further proposals after cooldown.
        scaler.clear_converging(&desc.sref(), &desc.stream_epoch);
        clock.advance(std::time::Duration::from_secs(60));
        assert!(scaler.evaluate().1.is_empty());
        // Re-insert then publish 2 -> 1 merge (`still_split = false`) removes converging.
        scaler.note_transition(&desc.sref(), &desc.stream_epoch, &[], true);
        scaler.note_transition(&desc.sref(), &desc.stream_epoch, &[1, 2], false);
        clock.advance(std::time::Duration::from_secs(60));
        assert!(scaler.evaluate().1.is_empty());
    }

    #[test]
    fn converging_guards_against_unsplit_warm_and_mismatched_epoch_sketches() {
        let policy = crate::scaler3::ScalePolicy {
            cooldown_secs: 10,
            hot_evals: 1,
            ..Default::default()
        };
        let adm = crate::config::AdmissionConfig::default();
        let clock = std::sync::Arc::new(crate::runtime::ManualClock::at(10_000));
        let scaler = crate::scaler3::Scaler::new(&policy, &adm, clock.clone());

        // Unsplit stream (seg_id == 0) never enters converging even past SKETCH_IDLE_MS.
        let unsplit = crate::sse::feed::tests::test_desc("only-root");
        let seg0 = unsplit.resolve_segment("k");
        assert_eq!(seg0.seg_id, 0);
        scaler.note_append(&unsplit, &seg0, 64, 1);
        let _ = scaler.evaluate();
        clock.advance(std::time::Duration::from_secs(601));
        assert!(scaler.evaluate().1.is_empty());

        // Split stream in converging with a warm local sketch is blocked until merge_patience (4).
        let mut persisted = crate::sse::feed::tests::test_desc("warm-guard").to_persisted();
        let mut map = crate::segmap::SegmentMap::initial("", 1);
        let _ = map
            .split(0, crate::segmap::KEYSPACE_END / 2, 1, [1; 16], [2; 16], 2)
            .unwrap();
        persisted.segments = Some(map);
        let split_desc = crate::registry::StreamDesc::try_from(persisted).unwrap();
        let seg1 = split_desc.resolve_segment("a");
        scaler.note_transition(&split_desc.sref(), &split_desc.stream_epoch, &[], true);
        clock.advance(std::time::Duration::from_secs(10));
        scaler.note_append(&split_desc, &seg1, 64, 1);
        for _ in 0..3 {
            assert!(
                scaler.evaluate().1.is_empty(),
                "must stay blocked while cold_streak < merge_patience"
            );
        }
        assert_eq!(
            scaler.evaluate().1,
            vec![(split_desc.sref(), split_desc.stream_epoch.clone())],
            "must propose once cold_streak reaches merge_patience"
        );

        // Active sketch from a newer incarnation blocks stale epoch in converging.
        scaler.note_transition(&split_desc.sref(), "old-epoch", &[], true);
        clock.advance(std::time::Duration::from_secs(10));
        let merges = scaler.evaluate().1;
        assert!(
            !merges.iter().any(|(_, e)| e == "old-epoch"),
            "active newer-epoch sketch must block stale converging epoch: {merges:?}"
        );
    }

    #[test]
    fn insert_converging_bounds_size_and_evicts_oldest_deterministically() {
        let mut converging = std::collections::HashMap::new();
        let proj = crate::tenant::ProjectId::new("proj-conv-cap").unwrap();
        let key = |i: usize| (proj.stream_ref(&format!("s{i:04}")), "ep".to_string());
        for i in 0..super::SKETCH_MAX {
            super::insert_converging(&mut converging, key(i), i as i64);
        }
        assert_eq!(converging.len(), super::SKETCH_MAX);
        // Refreshing an existing key at capacity must not evict another key.
        super::insert_converging(&mut converging, key(0), 10_000);
        assert_eq!(converging.len(), super::SKETCH_MAX);
        assert!(converging.contains_key(&key(1)));
        // Inserting a new key at capacity evicts the oldest remaining entry (key(1), ts=1).
        super::insert_converging(&mut converging, key(super::SKETCH_MAX), 10_001);
        assert_eq!(converging.len(), super::SKETCH_MAX);
        assert!(!converging.contains_key(&key(1)));
        assert!(converging.contains_key(&key(super::SKETCH_MAX)));
    }
}

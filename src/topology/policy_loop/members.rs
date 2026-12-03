//! The cell's members as the policy's view reads them from the fleet tick's cached beats: who
//! is live, who accepts a shard, and whether any beat counted a refusal.
use crate::fleet::Heartbeat;
use crate::topology::policy::{Instance, Leaf};

/// Whether a beat no older than `stale_ms` counted a refusal more instances could relieve.
pub(super) fn congested(beats: &[Heartbeat], now_ms: i64, stale_ms: i64) -> bool {
    beats
        .iter()
        .any(|beat| beat.refusals > 0 && now_ms - beat.ts_ms <= stale_ms)
}

/// Whether `beat` is from a member the fleet's planner folds: no older than `stale_ms`, not
/// draining, not withdrawn.
pub(super) fn member(beat: &Heartbeat, now_ms: i64, stale_ms: i64) -> bool {
    now_ms - beat.ts_ms <= stale_ms && !beat.draining && beat.withdrawn.is_none()
}

/// The live instances in `beats`: the members (`member`).
pub(super) fn live(beats: &[Heartbeat], now_ms: i64, stale_ms: i64) -> u32 {
    let live = beats.iter().filter(|beat| member(beat, now_ms, stale_ms));
    u32::try_from(live.count()).unwrap_or(u32::MAX)
}

/// Each beating instance's room: the leaves the ring gives it, whether it accepts a shard (a
/// member (`member`) whose RSS is below the shed line `rss_shed_mb`, 0: none), and whether it is
/// shedding (a member whose beat counted a refusal).
pub(super) fn instances(
    leaves: &[Leaf],
    beats: &[Heartbeat],
    now_ms: i64,
    stale_ms: i64,
    rss_shed_mb: u64,
) -> Vec<Instance> {
    beats
        .iter()
        .map(|beat| {
            let held = leaves
                .iter()
                .filter(|leaf| leaf.owner == beat.instance)
                .count();
            let below_shed = rss_shed_mb == 0 || beat.rss_mb < rss_shed_mb as f64;
            let member = member(beat, now_ms, stale_ms);
            Instance {
                id: beat.instance.clone(),
                resident_shards: u32::try_from(held).unwrap_or(u32::MAX),
                accepting: member && below_shed,
                shedding: member && beat.refusals > 0,
                within_count: true,
            }
        })
        .collect()
}

/// `instances` with whether each is within the desired count the fleet's last pass read, `within`
/// (C11; `Instance::within_count`).
pub(super) fn counted(
    mut instances: Vec<Instance>,
    within: impl Fn(&str) -> bool,
) -> Vec<Instance> {
    for instance in &mut instances {
        instance.within_count = within(&instance.id);
    }
    instances
}

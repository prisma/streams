#![cfg(test)]
//! The desired-count planner's dimensions (`Demand::plan`): each one's line, its sustain, the
//! shard clamp and the shrink target.

use super::{Demand, Loads, Need, REFUSAL_BEATS_HOT, Thresholds};
use std::time::{Duration, Instant};

pub(super) fn thresholds() -> Thresholds {
    Thresholds {
        target_util: 0.75,
        scale_in_util: 0.5,
        edge_slots: 0,
        latency_ms: 250,
        latency_sustain: Duration::from_secs(20),
        edge_latency_ms: 400,
        hot_cpu_pct: 75.0,
        cpu_sustain: Duration::from_secs(20),
        max: 64,
        rss_shed_mb: 500,
        cache_capacity: 65_536,
        tracker_capacity: 32_768,
        shards_per_instance_max: 7,
        admit_cap: 0,
    }
}

/// Four members at 30 % CPU: utilization alone wants two, and shrinks
/// to three.
pub(super) fn quiet(shards: u64) -> Loads {
    Loads {
        cores_used: 1.2,
        loaded_cores: 1.2,
        rps: 400.0,
        live: 4,
        max_loaded_cpu: 30.0,
        max_rss_mb: 200.0,
        shards,
        ..Loads::default()
    }
}

/// A plan's numbers: (need, shrink, split demand).
pub(super) type Numbers = (u64, u64, u64);

pub(super) fn n(plan: &Need) -> Numbers {
    (plan.need, plan.shrink, plan.split_demand)
}

/// `loads` planned at the start and once the sustain has passed.
fn sustained(loads: &Loads) -> (Numbers, Numbers) {
    let at = thresholds();
    let start = Instant::now();
    let mut demand = Demand::default();
    let first = n(&demand.plan(loads, &at, start));
    (first, n(&demand.plan(loads, &at, start + at.cpu_sustain)))
}

/// A member refusing work on three beats in a row, or one whose RSS is
/// at 80 % of its shed line, counts as hot like a cpu-hot one: once
/// sustained the fleet wants one more than it has and will not shrink,
/// though its CPU is at 30 %. Just under either line, nothing moves.
#[test]
fn refusals_or_rss_near_its_shed_line_count_as_hot_once_sustained() {
    let refusing = Loads {
        max_refusal_beats: REFUSAL_BEATS_HOT,
        ..quiet(64)
    };
    let full = Loads {
        max_rss_mb: 400.0,
        max_movable_rss_mb: 400.0,
        ..quiet(64)
    };
    for hot in [refusing, full] {
        assert_eq!(sustained(&hot), ((2, 3, 0), (5, 5, 0)));
    }
    let near = Loads {
        max_refusal_beats: REFUSAL_BEATS_HOT - 1,
        max_rss_mb: 399.0,
        max_movable_rss_mb: 399.0,
        ..quiet(64)
    };
    assert_eq!(sustained(&near), ((2, 3, 0), (2, 3, 0)));
    let unbounded = Thresholds {
        rss_shed_mb: 0,
        ..thresholds()
    };
    let mut demand = Demand::default();
    let start = Instant::now();
    demand.plan(&full, &unbounded, start);
    assert_eq!(
        n(&demand.plan(&full, &unbounded, start + unbounded.cpu_sustain)),
        (2, 3, 0)
    );
}

/// **#243 Amendment A2:** `rss_hot` fires only for members holding at least
/// two shards (movable shard memory) and never drives `split_demand`. A
/// single-shard member at 450 MB still reports `rss_max=450MB (0)` in
/// `reason` without scaling out or asking for a split; a two-shard member at
/// 400 MB scales out when extra shards exist and holds shrink when `live ==
/// shards` (`split == 0`), while `refusal_beats` and `hot_cpu` still request
/// a split (`split == 1`).
#[test]
fn rss_hot_requires_two_shards_and_never_requests_a_split() {
    let fold_beat = |extra: &str| -> Loads {
        let mut loads = Loads {
            cores_used: 0.9,
            loaded_cores: 0.9,
            rps: 300.0,
            live: 3,
            max_loaded_cpu: 30.0,
            shards: 4,
            ..Loads::default()
        };
        let beat: crate::fleet::Heartbeat = serde_json::from_str(&format!(
            r#"{{"instance":"streams-1","ts_ms":0,"rps":100.0,"cpu_pct":30.0,"draining":false,"rss_mb":450.0{extra}}}"#
        ))
        .unwrap();
        loads.fold(&beat);
        loads
    };
    // Single-shard hot member: max_rss_mb is 450, but does not trigger rss_hot.
    let one_shard = fold_beat(r#","owned_shards":["0"],"shards_resident":1"#);
    assert_eq!(one_shard.max_rss_mb, 450.0);
    let at = thresholds();
    let start = Instant::now();
    let mut demand = Demand::default();
    demand.plan(&one_shard, &at, start);
    let plan = demand.plan(&one_shard, &at, start + at.cpu_sustain);
    assert_eq!(n(&plan), (2, 3, 0));
    assert!(
        plan.reason.contains(" rss_max=450MB (0) "),
        "reason: {}",
        plan.reason
    );

    // Two-shard hot member (via owned_shards OR shards_resident): holds shrink
    // at live=4/shards=4 with split=0, and scales to 5 when shards=5 with split=0.
    for extra in [
        r#","owned_shards":["0","1"],"shards_resident":0"#,
        r#","owned_shards":[],"shards_resident":2"#,
    ] {
        let two_at_4 = fold_beat(extra);
        assert_eq!(sustained(&two_at_4), ((2, 3, 0), (4, 4, 0)), "{extra}");
        let two_at_5 = Loads {
            shards: 5,
            ..two_at_4
        };
        assert_eq!(sustained(&two_at_5), ((2, 3, 0), (5, 5, 0)), "{extra}");
    }

    // Refusals and hot CPU still drive split_demand = 1 when live == shards == 4.
    let refusing = Loads {
        max_refusal_beats: REFUSAL_BEATS_HOT,
        ..quiet(4)
    };
    assert_eq!(sustained(&refusing), ((2, 3, 0), (4, 4, 1)));
    let cpu_hot = Loads {
        max_loaded_cpu: at.hot_cpu_pct,
        ..quiet(4)
    };
    assert_eq!(sustained(&cpu_hot), ((2, 3, 0), (4, 4, 1)));
}

/// A fleet of idle members at 40 % of the shed line each is not full: RSS
/// is judged per member, never summed.
#[test]
fn idle_members_rss_is_never_summed() {
    let idle = Loads {
        max_rss_mb: 200.0,
        live: 8,
        ..quiet(64)
    };
    assert_eq!(sustained(&idle).1, (2, 3, 0));
}

/// The fleet's descriptor-cache entries and tracked projects ask for
/// ceil(total / (target × capacity)) whatever the rate, and shrink only
/// below ceil(total / (scale-in × capacity)).
#[test]
fn filling_resources_ask_for_their_occupancy() {
    let caching = Loads {
        cached_streams: 180_000,
        rps: 0.0,
        ..quiet(64)
    };
    // 180,000 / (0.75 × 65,536) = 3.7; / (0.5 × 65,536) = 5.5.
    assert_eq!(sustained(&caching).0, (4, 6, 0));
    let tracking = Loads {
        tracked_projects: 100_000,
        ..quiet(64)
    };
    // 100,000 / (0.75 × 32,768) = 4.1; / (0.5 × 32,768) = 6.1.
    assert_eq!(sustained(&tracking).0, (5, 7, 0));
}

/// A loaded member whose touch-path store reads wait past the latency
/// line, sustained, wants one more: a slow read is not an ack.
#[test]
fn a_sustained_store_wait_wants_one_more() {
    let mut slow = quiet(64);
    let mut beat: crate::fleet::Heartbeat = serde_json::from_str(
        r#"{"instance":"streams-2","ts_ms":0,"rps":40.0,"cpu_pct":30.0,"owned_shards":[],"draining":false,"store_read_p50_ms":300}"#,
    )
    .unwrap();
    slow.fold(&beat);
    assert_eq!(slow.max_loaded_p50, 300.0);
    assert_eq!(sustained(&slow), ((2, 3, 0), (6, 6, 0)));
    beat.rps = 1.0;
    let mut idle = quiet(64);
    idle.fold(&beat);
    assert_eq!(
        idle.max_loaded_p50, 0.0,
        "an idle member's reads are compaction's"
    );
}

/// A beat folds into the fleet's rate and in-flight sums exactly; a
/// negative in-flight reading (a racing decrement) counts as none.
#[test]
fn the_fold_sums_each_members_rate_and_in_flight() {
    let beat = |rps: f64, inflight: i64| -> crate::fleet::Heartbeat {
        serde_json::from_str(&format!(
            r#"{{"instance":"streams-2","ts_ms":0,"rps":{rps},"cpu_pct":30.0,"inflight":{inflight},"owned_shards":[],"draining":false}}"#
        ))
        .unwrap()
    };
    let mut loads = Loads::default();
    for (rps, inflight) in [(40.0, 6), (2.0, 3), (3.0, -1)] {
        loads.fold(&beat(rps, inflight));
    }
    assert_eq!((loads.live, loads.rps, loads.inflight), (3, 45.0, 9.0));
}

/// In-flight requests ask for their share of the edge slots:
/// ceil(in flight / (util × slots)), and a build with no slot budget has
/// no such dimension.
#[test]
fn in_flight_asks_for_its_share_of_the_edge_slots() {
    let busy = Loads {
        inflight: 300.0,
        ..quiet(64)
    };
    let slotted = Thresholds {
        edge_slots: 64,
        ..thresholds()
    };
    let now = Instant::now();
    // 300 / (0.75 × 64) = 6.25; / (0.5 × 64) = 9.4.
    assert_eq!(n(&Demand::default().plan(&busy, &slotted, now)), (7, 10, 0));
    assert_eq!(
        n(&Demand::default().plan(&busy, &thresholds(), now)),
        (2, 3, 0)
    );
}

/// The latency line is breached only past it: a loaded p50 of exactly
/// the line wants nothing, however long it lasts.
#[test]
fn the_latency_line_is_breached_only_past_it() {
    let on_the_line = Loads {
        max_loaded_p50: 250.0,
        ..quiet(64)
    };
    assert_eq!(sustained(&on_the_line), ((2, 3, 0), (2, 3, 0)));
    let past = Loads {
        max_loaded_p50: 251.0,
        ..quiet(64)
    };
    assert_eq!(sustained(&past), ((2, 3, 0), (5, 5, 0)));
}

/// The router's p50 past its line wants one more at once and blocks a
/// shrink, at a rate of 5 rps or more; on the line, or at a lower rate
/// (a blip), it does nothing.
#[test]
fn the_edge_line_is_breached_past_it_at_a_real_rate() {
    let at = thresholds();
    let now = Instant::now();
    let plan = |edge_p50: f64, rps: f64| {
        let loads = Loads {
            edge_p50,
            rps,
            ..quiet(64)
        };
        n(&Demand::default().plan(&loads, &at, now))
    };
    assert_eq!(plan(401.0, 5.0), (5, 64, 0));
    assert_eq!(plan(400.0, 5.0), (2, 3, 0));
    assert_eq!(plan(401.0, 4.9), (2, 3, 0));
}

/// **A live topology intent blocks a shrink, never a grow** (S4-DESIGN
/// §10.1). Four quiet members want two and would shrink to three; with
/// a fifth, idle member's beat naming a live intent, the shrink target is
/// the sentinel that is never below the count (64), and the grow target
/// stays two. The same beat naming none leaves the shrink at three.
#[test]
fn a_live_topology_intent_blocks_a_shrink_never_a_grow() {
    let beat = |intent: &str| -> crate::fleet::Heartbeat {
        serde_json::from_str(&format!(
            r#"{{"instance":"streams-5","ts_ms":0,"rps":0.0,"owned_shards":[],"draining":false{intent}}}"#
        ))
        .unwrap()
    };
    let plan = |intent: &str| {
        let mut loads = quiet(64);
        loads.fold(&beat(intent));
        n(&Demand::default().plan(&loads, &thresholds(), Instant::now()))
    };
    assert_eq!(plan(r#","topology_intent":"op-s""#), (2, 64, 0));
    assert_eq!(plan(""), (2, 3, 0));
}

/// A pass that finds no breach restarts the sustain.
#[test]
fn a_pass_without_the_breach_restarts_its_sustain() {
    let at = thresholds();
    let start = Instant::now();
    let mut demand = Demand::default();
    let hot = Loads {
        max_refusal_beats: 3,
        ..quiet(64)
    };
    demand.plan(&hot, &at, start);
    demand.plan(&quiet(64), &at, start + Duration::from_secs(10));
    let resumed = start + Duration::from_secs(11);
    assert_eq!(demand.plan(&hot, &at, resumed).need, 2);
    assert_eq!(demand.plan(&hot, &at, resumed + at.cpu_sustain).need, 5);
}

/// A fleet past its shards adds nothing: the count is clamped to the
/// topology's shards, and what the demand runs past them, within the
/// fleet's maximum, is the split demand.
#[test]
fn the_count_is_clamped_to_the_shards_and_the_rest_is_split_demand() {
    let hot = Loads {
        max_refusal_beats: 3,
        ..quiet(4)
    };
    assert_eq!(sustained(&hot).1, (4, 4, 1));
    let at = thresholds();
    let mut demand = Demand::default();
    let now = Instant::now();
    let busy = Loads {
        cores_used: 6.0,
        loaded_cores: 6.0,
        ..quiet(4)
    };
    assert_eq!(
        n(&demand.plan(&busy, &at, now)),
        (4, 4, 4),
        "8 wanted, 4 shards"
    );
    let one_shard = Loads {
        cached_streams: 10_000_000,
        shards: 1,
        ..quiet(1)
    };
    // 10M / 49,152 = 204 instances wanted; FLEET_MAX 64 bounds the split.
    assert_eq!(n(&demand.plan(&one_shard, &at, now)), (1, 1, 63));
    let unknown = Loads { shards: 0, ..busy };
    assert_eq!(
        n(&demand.plan(&unknown, &at, now)),
        (8, 12, 0),
        "no topology: no clamp"
    );
}

/// A loaded member's beat: 40 rps at `cpu_pct`, `inflight` now and `peak` since its previous beat.
fn member(cpu_pct: f64, inflight: i64, peak: i64) -> crate::fleet::Heartbeat {
    serde_json::from_str(&format!(
        r#"{{"instance":"streams-2","ts_ms":0,"rps":40.0,"cpu_pct":{cpu_pct},"inflight":{inflight},"inflight_peak":{peak},"owned_shards":[],"draining":false}}"#
    ))
    .unwrap()
}

/// The production edge slots (`SCALE_EDGE_SLOTS` 140) and the rig's admission cap (512).
fn rig() -> Thresholds {
    Thresholds {
        edge_slots: 140,
        admit_cap: 512,
        ..thresholds()
    }
}

/// **The slots term reads each member's peak since its previous beat** (the lead's ruling L5, the
/// 70k step's burst 1): three loaded members at 1.4 cores between them, none in flight at the beat
/// but each with 130 since the one before, want ceil(390 / (0.75 × 140)) = 4, where the
/// instantaneous reading wanted the utilization's 2. A beat with no peak (an older build) folds
/// its in-flight now.
#[test]
fn the_slots_term_reads_each_members_peak_since_its_previous_beat() {
    let mut loads = Loads {
        shards: 64,
        ..Loads::default()
    };
    for _ in 0..3 {
        loads.fold(&member(140.0 / 3.0, 0, 130));
    }
    assert_eq!((loads.live, loads.inflight), (3, 390.0));
    // 390 / (0.5 × 140) = 5.6: the shrink target reads the same peaks.
    let at = Thresholds {
        admit_cap: 0,
        ..rig()
    };
    assert_eq!(
        n(&Demand::default().plan(&loads, &at, Instant::now())),
        (4, 6, 0)
    );
    let older: crate::fleet::Heartbeat = serde_json::from_str(
        r#"{"instance":"streams-3","ts_ms":0,"rps":40.0,"inflight":7,"owned_shards":[],"draining":false}"#,
    )
    .unwrap();
    loads.fold(&older);
    assert_eq!((loads.inflight, loads.max_inflight_peak), (397.0, 130.0));
}

/// **One member whose in-flight peak reaches 75 % of the admission cap wants one more at once**:
/// 400 of 512 at four quiet members wants five on the first pass, with no split demand; 384, the
/// line itself, wants five too, and 383 nothing. A build with no cap has no such term.
#[test]
fn one_member_at_three_quarters_of_the_admission_cap_wants_one_more() {
    let plan = |peak: i64, at: &Thresholds| {
        let mut loads = quiet(64);
        loads.fold(&member(30.0, 0, peak));
        loads.live = 4;
        n(&Demand::default().plan(&loads, at, Instant::now()))
    };
    let at = Thresholds {
        edge_slots: 0,
        ..rig()
    };
    assert_eq!(plan(400, &at), (5, 3, 0));
    assert_eq!(plan(384, &at), (5, 3, 0));
    assert_eq!(plan(383, &at), (2, 3, 0), "under the line it never asks");
    let uncapped = Thresholds { admit_cap: 0, ..at };
    assert_eq!(plan(400, &uncapped), (2, 3, 0));
}

/// **A cell at `FLEET_MAX` never asks**: the headroom term is clamped like every other, so four
/// members at a maximum of four want four, and the shrink target is unchanged.
#[test]
fn a_cell_at_its_maximum_never_asks_for_headroom() {
    let loads = Loads {
        max_inflight_peak: 500.0,
        ..quiet(64)
    };
    let at = Thresholds {
        edge_slots: 0,
        max: 4,
        ..rig()
    };
    assert_eq!(
        n(&Demand::default().plan(&loads, &at, Instant::now())),
        (4, 3, 0)
    );
}

/// **Scale-in reads the peaks and still shrinks**: growth and the shrink target read one summed
/// peak, so the shrink target is never below what growth would ask back (0.5 of the slots against
/// 0.75). Four members each with 20 in flight at their peak (80) shrink to two; with 75 each
/// (300) growth wants three and the shrink target is five, so four members hold.
#[test]
fn scale_in_reads_the_peaks_and_a_quiet_cell_still_shrinks() {
    let plan = |peak: i64| {
        let mut loads = Loads {
            shards: 64,
            ..Loads::default()
        };
        for _ in 0..4 {
            loads.fold(&member(10.0, 2, peak));
        }
        n(&Demand::default().plan(&loads, &rig(), Instant::now()))
    };
    assert_eq!(plan(20), (1, 2, 0));
    assert_eq!(plan(75), (3, 5, 0));
}

/// Non-movable rollup telemetry cache excess (`non_movable_rss_mb`) is excluded from
/// `max_movable_rss_mb` so `streams-1` (`ROLLUP=1`) holding the 48 MiB telemetry cache does not
/// drive `19<->23` scale oscillation at 403-417 MB, while raw `max_rss_mb` stays accurate and
/// real shard growth (`>= 444 MB`) still triggers `rss_hot` before the 475 MB release line.
#[test]
fn rollup_non_movable_rss_is_excluded_from_movable_rss_hot() {
    let beat = |rss_mb: f64, non_movable_rss_mb: f64| -> crate::fleet::Heartbeat {
        serde_json::from_str(&format!(
            r#"{{"instance":"streams-1","ts_ms":0,"rps":10.0,"owned_shards":["00","01"],"draining":false,"rss_mb":{rss_mb},"non_movable_rss_mb":{non_movable_rss_mb}}}"#
        ))
        .unwrap()
    };
    let mut loads = quiet(64);
    loads.fold(&beat(417.0, 44.0));
    loads.live = 4;
    assert_eq!(loads.max_rss_mb, 417.0, "raw max_rss_mb stays accurate");
    assert_eq!(
        loads.max_movable_rss_mb, 373.0,
        "non-movable rollup cache excess must be subtracted from movable RSS"
    );
    assert_eq!(
        sustained(&loads).1,
        (2, 3, 0),
        "417 MB with 44 MB non-movable cache must not trigger rss_hot"
    );

    let mut hot = quiet(64);
    hot.fold(&beat(444.0, 44.0));
    hot.live = 4;
    assert_eq!(hot.max_movable_rss_mb, 400.0);
    assert_eq!(
        sustained(&hot).1,
        (5, 5, 0),
        "444 MB with 44 MB non-movable cache reaches 400 MB movable and scales out"
    );

    let mut small = Loads::default();
    small.fold(&beat(20.0, 44.0));
    assert_eq!(small.max_movable_rss_mb, 0.0, "never negative");
}

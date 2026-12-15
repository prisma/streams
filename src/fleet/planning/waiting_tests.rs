#![cfg(test)]
//! The planner's answer to a split that waits for an instance (S5; S4 §10.1 rule 4 as amended,
//! EDGE-261-RATIFICATION §2: `need ≤ shards + 1` while any member's split waits).

use super::Demand;
use super::Loads;
use super::demand_tests::{n, quiet, thresholds};
use std::time::Instant;

/// A member whose topology policy's split waits for an instance asks for one more at
/// once, and the shrink keeps it; the reason names its shards against the ceiling
/// (S5, Q4). A beat that says so folds its resident shards, the most of any member.
#[test]
fn a_split_waiting_for_an_instance_wants_one_more_and_names_the_ceiling() {
    let waiting = Loads {
        instance_full: Some(7),
        ..quiet(64)
    };
    let plan = Demand::default().plan(&waiting, &thresholds(), Instant::now());
    assert_eq!(n(&plan), (5, 5, 0));
    assert!(
        plan.reason.ends_with(" shards_per_instance=7/7 (5)"),
        "{}",
        plan.reason
    );
    let plan = Demand::default().plan(&quiet(64), &thresholds(), Instant::now());
    assert_eq!(n(&plan), (2, 3, 0));
    assert!(
        !plan.reason.contains("shards_per_instance"),
        "{}",
        plan.reason
    );
    // One shard on one instance: the instance the split waits for is the child's home, past
    // the clamp by the one shard the split adds and no further.
    let one = Loads {
        instance_full: Some(1),
        shards: 1,
        live: 1,
        ..Loads::default()
    };
    assert_eq!(
        n(&Demand::default().plan(&one, &thresholds(), Instant::now())),
        (2, 2, 0),
        "an ask grows the count and is not split demand"
    );
    let two = Loads {
        instance_full: Some(2),
        shards: 2,
        live: 1,
        ..Loads::default()
    };
    assert_eq!(
        n(&Demand::default().plan(&two, &thresholds(), Instant::now())),
        (2, 2, 0)
    );
    let beat = |extra: &str| -> crate::fleet::Heartbeat {
        let document = format!(
            r#"{{"instance":"streams-1","ts_ms":1,"rps":0.0,"owned_shards":[],"draining":false{extra}}}"#
        );
        serde_json::from_str(&document).unwrap()
    };
    let mut loads = Loads::default();
    loads.fold(&beat(r#","shards_resident":3"#));
    assert_eq!(loads.instance_full, None);
    loads.fold(&beat(
        r#","split_refused":"instance_full","shards_resident":6"#,
    ));
    loads.fold(&beat(
        r#","split_refused":"instance_full","shards_resident":4"#,
    ));
    assert_eq!(loads.instance_full, Some(6));
}

/// A split held while the fleet settles keeps what it asked for and asks nothing more (#261
/// amendment): a member's `fleet_settling` blocks the shrink as a live intent does (the sentinel)
/// and leaves the grow and the split demand where the same beat without it puts them, so a
/// one-shard cell's second instance stays until the split can use it and no third is asked
/// for. `instance_full` still asks for one past the shards and no further.
#[test]
fn a_split_waiting_for_the_fleet_to_settle_keeps_the_count_and_asks_for_nothing() {
    let plan = |refused: &str, shards: u64| {
        let mut loads = Loads {
            shards,
            ..Loads::default()
        };
        let beat = format!(
            r#"{{"instance":"streams-1","ts_ms":1,"rps":0.0,"owned_shards":[""],"draining":false,"split_refused":"{refused}","shards_resident":1}}"#
        );
        loads.fold(&serde_json::from_str(&beat).unwrap());
        n(&Demand::default().plan(&loads, &thresholds(), Instant::now()))
    };
    for shards in [1, 3] {
        let (need, shrink, split) = plan("none", shards);
        assert!(shrink < thresholds().max, "{shards}: {shrink}");
        assert_eq!(
            plan("fleet_settling", shards),
            (need, thresholds().max, split),
            "{shards} shards"
        );
    }
    assert_eq!(plan("instance_full", 1), (2, 2, 0));
    assert_eq!(plan("instance_full", 3), (2, 2, 0));
}

fn plan_shard_load(shard_loads: &str, decision: &str, shards: u64) -> (u64, u64, u64) {
    let mut loads = Loads {
        shards,
        ..Loads::default()
    };
    let beat = format!(
        r#"{{"instance":"streams-1","ts_ms":1,"rps":0.0,"owned_shards":["0"],"draining":false,"topology_decision":"{decision}","shard_loads":[{shard_loads}]}}"#
    );
    loads.fold(&serde_json::from_str(&beat).unwrap());
    n(&Demand::default().plan(&loads, &thresholds(), Instant::now()))
}

/// A splittable leaf at or above the 70% normal split line holds scale-in while its split sustain
/// runs (`SCALE_IN_SECS < SHARD_SPLIT_SUSTAIN_SECS`), without asking for extra instances.
/// Unsplittable leaves (`hold=hot_entity`, `hold=max_depth`, `hold=topology_at_max`, depth >= 24,
/// or cell at `MAX_LEAVES = 64`) and leaves below 70% never block scale-in.
#[test]
fn a_splittable_leaf_sustaining_over_the_split_line_holds_scale_in_only() {
    let at_max = thresholds().max;
    let cases = [
        (
            r#"{"prefix":"0","resident_streams":5735,"handle_max_resident":8192}"#,
            "hold=steady",
            2,
            at_max,
        ),
        (
            r#"{"prefix":"0","resident_streams":5734,"handle_max_resident":8192}"#,
            "hold=steady",
            2,
            2,
        ),
        (
            r#"{"prefix":"0","resident_streams":4095,"handle_max_resident":8192}"#,
            "hold=steady",
            2,
            1,
        ),
        (
            r#"{"prefix":"0","resident_streams":4096,"handle_max_resident":8192}"#,
            "hold=steady",
            1,
            1,
        ),
        (
            r#"{"prefix":"0","committer_busy_pct":70}"#,
            "hold=steady",
            2,
            at_max,
        ),
        (
            r#"{"prefix":"0","committer_busy_pct":69}"#,
            "hold=steady",
            2,
            2,
        ),
        (
            r#"{"prefix":"0","committer_busy_pct":49}"#,
            "hold=steady",
            2,
            1,
        ),
        (
            r#"{"prefix":"0","resident_streams":9000,"handle_max_resident":0}"#,
            "hold=steady",
            2,
            1,
        ),
        (
            r#"{"prefix":"0","resident_streams":7000,"handle_max_resident":8192}"#,
            "hold=hot_entity",
            2,
            1,
        ),
        (
            r#"{"prefix":"0","resident_streams":7000,"handle_max_resident":8192}"#,
            "hold=max_depth",
            2,
            1,
        ),
        (
            r#"{"prefix":"0","resident_streams":7000,"handle_max_resident":8192}"#,
            "hold=topology_at_max",
            2,
            1,
        ),
        (
            r#"{"prefix":"0","resident_streams":7000,"handle_max_resident":8192}"#,
            "hold=steady",
            64,
            1,
        ),
        (
            r#"{"prefix":"0","resident_streams":7000,"handle_max_resident":8192}"#,
            "hold=steady",
            63,
            at_max,
        ),
    ];
    for (loads, decision, shards, expected_shrink) in cases {
        assert_eq!(
            plan_shard_load(loads, decision, shards),
            (1, expected_shrink, 0),
            "{loads} {decision} {shards}"
        );
    }
}

#[test]
fn solo_split_floor_and_max_depth_bounds_stay_exact() {
    let at_max = thresholds().max;
    for (loads, shards, expected_shrink) in [
        (
            r#"{"prefix":"0","resident_streams":5000,"handle_max_resident":8192}"#,
            64,
            1,
        ),
        (
            r#"{"prefix":"0","resident_streams":5000,"handle_max_resident":8192}"#,
            63,
            2,
        ),
    ] {
        assert_eq!(
            plan_shard_load(loads, "hold=steady", shards),
            (1, expected_shrink, 0),
            "{loads} {shards}"
        );
    }
    for (depth, expected_shrink) in [(24, 1), (23, at_max)] {
        let p = "0".repeat(depth);
        let load =
            format!(r#"{{"prefix":"{p}","resident_streams":7000,"handle_max_resident":8192}}"#);
        assert_eq!(
            plan_shard_load(&load, "hold=steady", 2),
            (1, expected_shrink, 0),
            "depth {depth}"
        );
    }
}

/// After a split lands, active warming children hold scale-in for one `split_sustain_secs`
/// window (preventing `SCALE_IN_SECS=300` from tearing down cold children mid-warmup), while
/// idle cells pay zero delay; once children cross the 50% solo split line, `shrink` floors at 2
/// so `2 -> 1` cannot re-enter the 50%..70% solo sawtooth.
#[test]
fn post_split_warmup_and_solo_floor_prevent_two_to_one_sawtooth() {
    use std::time::Duration;
    let at = thresholds();
    let t0 = Instant::now();
    let mut demand = Demand::default();
    let fold_beat = |shards: u64, rps: f64, resident: u64, child_resident: u64| -> Loads {
        let mut loads = Loads {
            shards,
            ..Loads::default()
        };
        let beat = format!(
            r#"{{"instance":"streams-1","ts_ms":1,"rps":{rps},"owned_shards":["0"],"draining":false,"resident_streams":{resident},"split_sustain_secs":600,"topology_decision":"hold=steady","shard_loads":[{{"prefix":"0","resident_streams":{child_resident},"handle_max_resident":8192}}]}}"#
        );
        loads.fold(&serde_json::from_str(&beat).unwrap());
        loads
    };
    // Initial 1-shard beat establishes baseline without arming post-split warmup.
    let before = fold_beat(1, 20.0, 4_000, 4_000);
    assert_eq!(n(&demand.plan(&before, &at, t0)), (1, 1, 0));

    // Split 1 -> 2 lands at t0 + 10s (until = t0 + 610s): active stream (rps == 5.0) holds.
    let cold_stream = fold_beat(2, 5.0, 272, 136);
    assert_eq!(
        n(&demand.plan(&cold_stream, &at, t0 + Duration::from_secs(10))),
        (1, at.max, 0),
        "active stream traffic must hold scale-in during post-split warmup"
    );
    // Queue traffic (rps == 0) warming resident handles also holds scale-in during warmup.
    let warming_queue = fold_beat(2, 0.0, 1_200, 600);
    assert_eq!(
        n(&demand.plan(&warming_queue, &at, t0 + Duration::from_secs(300))),
        (1, at.max, 0),
        "growing resident handles (queues) must hold scale-in during post-split warmup"
    );
    // Genuine idle cell (rps = 4.9 < 5.0 and resident handles not growing) drops hold immediately.
    let idle_queue = fold_beat(2, 4.9, 1_200, 600);
    assert_eq!(
        n(&demand.plan(&idle_queue, &at, t0 + Duration::from_secs(310))),
        (1, 1, 0),
        "idle cell must pay zero extra scale-in delay"
    );
    // Exact boundary: t0 + 609s still holds while active; t0 + 610s expires cleanly.
    let still_warm = fold_beat(2, 5.0, 1_200, 600);
    assert_eq!(
        n(&demand.plan(&still_warm, &at, t0 + Duration::from_secs(609))),
        (1, at.max, 0),
        "one second before warmup expiry still holds"
    );
    // After warmup expires at +610 s: at 4096 (>= 50% solo line) shrink floors at 2; at 4095 -> 1.
    let at_solo = fold_beat(2, 5.0, 8_192, 4_096);
    assert_eq!(
        n(&demand.plan(&at_solo, &at, t0 + Duration::from_secs(610))),
        (1, 2, 0),
        "leaf at >= 50% solo split line must floor shrink at 2"
    );
    let below_solo = fold_beat(2, 5.0, 8_190, 4_095);
    assert_eq!(
        n(&demand.plan(&below_solo, &at, t0 + Duration::from_secs(620))),
        (1, 1, 0),
        "leaf below 50% solo split line may shrink to 1 after warmup expires"
    );
    // Merge 2 -> 1 must not re-arm warmup; split with split_sustain_secs == 0 must not hold.
    let merged = fold_beat(1, 20.0, 1_000, 1_000);
    assert_eq!(
        n(&demand.plan(&merged, &at, t0 + Duration::from_secs(630))),
        (1, 1, 0)
    );
    let mut zero_sustain = fold_beat(2, 20.0, 272, 136);
    zero_sustain.split_sustain_secs = 0;
    assert_eq!(
        n(&demand.plan(&zero_sustain, &at, t0 + Duration::from_secs(640))),
        (1, 1, 0)
    );
}

#![cfg(test)]
//! The fleet tick's two commits (`fleet::moves`), each held to its contract on a real rig: a move
//! is mirrored and acted on here only when its CAS of the overrides document committed. A version
//! read before another write is stale, so its CAS loses; the current one wins.

use super::fixture_http::{HttpRig, HttpRigOptions, engine_shutdown, http_rig_build};
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;
use crate::fleet::{FleetDocument, OverrideEntry, Overrides};
use std::time::Duration;

/// `streams-1` of a ring of two over `00` and `01`, its view published by hand (no tick runs), with
/// `00` (whose ring home it is) open.
async fn member() -> HttpRig {
    let options = HttpRigOptions {
        fleet_store: Some(mem()),
        instance: Some("streams-1".to_string()),
        prefixes: vec!["00".to_string(), "01".to_string()],
        ..Default::default()
    };
    let rig = http_rig_build(mem(), RigRuntime::first(), options).await;
    let ring = vec!["streams-1".to_string(), "streams-2".to_string()];
    rig.state.ownership.set_view(ring, Default::default());
    let opened = rig
        .state
        .shards
        .open_or_wait("00", Duration::from_secs(5))
        .await;
    assert!(
        matches!(opened, crate::sharddir::OpenOutcome::Ready(_)),
        "00 opens"
    );
    rig
}

/// Write `doc` over the stored overrides document as of `version`; it must commit.
async fn write(rig: &HttpRig, doc: &Overrides, version: Option<object_store::UpdateVersion>) {
    let body = serde_json::to_vec(doc).unwrap();
    let doc = FleetDocument::Overrides;
    assert!(
        rig.state.fleet.replace_document(doc, body, version).await,
        "the write commits"
    );
}

/// **A lag move hands its shard off giver first** (`Overrides::lag_move`, F6). With this
/// runtime's handoff runner started, the lag move parks, flushes and closes `00` here, then the
/// overrides name the target: it reports the move, `00` is no longer open here, the mirror names
/// the target, and the stored document holds the entry. (Under F6 the move rereads the document
/// itself, so the version the tick read matters only to a wedged victim's evacuation.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_lag_move_hands_its_shard_off_giver_first() {
    let rig = member().await;
    let state = &rig.state;
    crate::fleet::handoff::start(state.clone(), &rig.tasks);
    let (doc, version) = state.fleet.read_overrides().await.unwrap();
    let pair = ("00".to_string(), "streams-2".to_string());
    assert!(
        doc.lag_move(&pair, state, version).await,
        "the move is made"
    );
    let owner = state.ownership.effective_owner("00");
    assert_eq!(
        (state.shards.is_open("00"), owner.as_deref()),
        (false, Some("streams-2"))
    );
    let stored = state.fleet.read_overrides().await.unwrap().0;
    assert_eq!(
        stored.entries.get("00").map(|e| e.to.as_str()),
        Some("streams-2")
    );
    let report = rig.tasks.shutdown(Duration::from_secs(3)).await;
    assert!(report.aborted.is_empty(), "{report:?}");
    engine_shutdown(state).await;
}

/// **A return reports its document only when its CAS commits** (`Overrides::return_home`). With a
/// stale version nothing is returned and the stored entry stays; with the current one the
/// document without the entry is returned, and stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_return_home_reports_its_document_only_when_its_cas_commits() {
    let rig = member().await;
    let state = &rig.state;
    let mut seeded = Overrides::default();
    let entry = OverrideEntry {
        to: "streams-2".to_string(),
        ms: 1,
    };
    seeded.entries.insert("00".to_string(), entry);
    write(&rig, &seeded, None).await;
    let (doc, stale) = state.fleet.read_overrides().await.unwrap();
    write(&rig, &doc, stale.clone()).await;
    let drops = ["00".to_string()];
    assert!(
        doc.return_home(&drops, state, stale).await.is_none(),
        "a lost CAS returns nothing"
    );
    let stored = |doc: Overrides| doc.entries.into_keys().collect::<Vec<_>>();
    assert_eq!(
        stored(state.fleet.read_overrides().await.unwrap().0),
        ["00"]
    );
    let (doc, current) = state.fleet.read_overrides().await.unwrap();
    let returned = doc
        .return_home(&drops, state, current)
        .await
        .expect("the CAS commits");
    assert!(
        returned.entries.is_empty(),
        "the returned document drops 00"
    );
    assert!(
        stored(state.fleet.read_overrides().await.unwrap().0).is_empty(),
        "and is stored"
    );
    engine_shutdown(state).await;
}

/// **A lag move obeys the fleet-wide override cooldown and yields to a waiting split** (P0
/// queue one 1M livelock fix): staggered local cooldowns across instances must not keep
/// writing fresh overrides inside `rebalance_move_cooldown_secs`, and when any fresh peer
/// reports `split_refused = "fleet_settling"`, discretionary lag moves yield for an extra
/// split-opportunity grace window so S4 can run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_lag_plan_holds_for_fleet_override_cooldown_and_waiting_splits() {
    let rig = member().await;
    let state = &rig.state;
    let now = crate::shard::now_ms();
    let peer_load = std::collections::HashMap::from([("streams-2".to_string(), (10.0, 0u64))]);
    let mk_beat = |instance: &str, split_refused: Option<&str>| -> crate::fleet::Heartbeat {
        let refused = split_refused
            .map(|r| format!(r#","split_refused":"{r}""#))
            .unwrap_or_default();
        serde_json::from_str(&format!(
            r#"{{"instance":"{instance}","ts_ms":{now},"rps":0.0,"owned_shards":[],"draining":false{refused}}}"#
        ))
        .unwrap()
    };
    let calm = vec![mk_beat("streams-1", None), mk_beat("streams-2", None)];
    let waiting = vec![
        mk_beat("streams-1", None),
        mk_beat("streams-2", Some("fleet_settling")),
    ];

    // No recent override: lag move plans normally.
    assert_eq!(
        state.test_lag_plan(2, &peer_load, &calm, ("00", 65_000)),
        Some(("00".to_string(), "streams-2".to_string()))
    );

    // Recent fleet override (< 60 s): held even when this instance has no local cooldown.
    state.fleet.standing().note_overrides(Some(now - 20_000));
    assert_eq!(
        state.test_lag_plan(2, &peer_load, &calm, ("00", 65_000)),
        None,
        "fleet-wide override cooldown must hold lag_plan"
    );

    // Cooldown expired (65 s old): allowed when calm, held while a split waits fleet_settling
    // inside the 30 s split-opportunity grace window.
    state.fleet.standing().note_overrides(Some(now - 65_000));
    assert_eq!(
        state.test_lag_plan(2, &peer_load, &calm, ("00", 65_000)),
        Some(("00".to_string(), "streams-2".to_string()))
    );
    assert_eq!(
        state.test_lag_plan(2, &peer_load, &waiting, ("00", 65_000)),
        None,
        "waiting split must get split-opportunity grace past override cooldown"
    );

    // Past cooldown + 30 s grace (95 s old): unblocked even if split still waiting.
    state.fleet.standing().note_overrides(Some(now - 95_000));
    assert_eq!(
        state.test_lag_plan(2, &peer_load, &waiting, ("00", 65_000)),
        Some(("00".to_string(), "streams-2".to_string()))
    );

    engine_shutdown(state).await;
}

/// **A lag move waits one cooldown after this instance's own return-home handoff** (Round 6 P0
/// double-dump guard): returning a shard deletes its override instead of writing a fresh stamp, so
/// `youngest_override_ms` stays aged. Without recording the return handoff, a lagging giver dumps
/// its remaining shard onto the same peer in the same tick (`2-0 -> 1-1 -> 0-2`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_lag_plan_holds_for_a_recent_return_home_handoff() {
    let options = HttpRigOptions {
        fleet_store: Some(mem()),
        instance: Some("streams-1".to_string()),
        prefixes: vec!["0".to_string(), "1".to_string()],
        ..Default::default()
    };
    let rig = http_rig_build(mem(), RigRuntime::first(), options).await;
    let state = &rig.state;
    let now = crate::shard::now_ms();
    let ring = vec!["streams-1".to_string(), "streams-2".to_string()];
    let mut seeded = Overrides::default();
    for leaf in ["0", "1"] {
        seeded.entries.insert(
            leaf.to_string(),
            OverrideEntry {
                to: "streams-1".to_string(),
                ms: now - 120_000,
            },
        );
    }
    write(&rig, &seeded, None).await;
    state.ownership.set_view(
        ring,
        seeded
            .entries
            .iter()
            .map(|(k, v)| (k.clone(), v.to.clone()))
            .collect(),
    );
    state.fleet.standing().note_overrides(Some(now - 120_000));
    for leaf in ["0", "1"] {
        let opened = state
            .shards
            .open_or_wait(leaf, Duration::from_secs(5))
            .await;
        assert!(
            matches!(opened, crate::sharddir::OpenOutcome::Ready(_)),
            "{leaf} opens"
        );
    }
    crate::fleet::handoff::start(state.clone(), &rig.tasks);

    let peer_load = std::collections::HashMap::from([("streams-2".to_string(), (10.0, 0u64))]);
    let mk_beat = |instance: &str| -> crate::fleet::Heartbeat {
        serde_json::from_str(&format!(
            r#"{{"instance":"{instance}","ts_ms":{now},"rps":0.0,"owned_shards":[],"draining":false}}"#
        ))
        .unwrap()
    };
    let calm = vec![mk_beat("streams-1"), mk_beat("streams-2")];

    // Before the return handoff, the aged 120 s override does not hold lag_plan.
    assert_eq!(
        state.test_lag_plan(2, &peer_load, &calm, ("1", 65_000)),
        Some(("1".to_string(), "streams-2".to_string())),
        "before any return handoff, lag_plan is not held"
    );

    // Return "0" to its ring home streams-2 via giver-first handoff.
    let (doc, version) = state.fleet.read_overrides().await.unwrap();
    let _ = doc.return_home(&["0".to_string()], state, version).await;
    assert!(!state.shards.is_open("0"), "0 handed off to streams-2");

    // Immediately after returning "0", "1"'s override is still 120 s old, yet lag_plan must hold
    // for one move cooldown so streams-1 does not dump its last shard onto streams-2.
    assert_eq!(
        state.test_lag_plan(2, &peer_load, &calm, ("1", 65_000)),
        None,
        "lag_plan must hold for one move cooldown after a return-home handoff"
    );

    // Once the return handoff ages past the move cooldown, lag_plan unblocks.
    state.test_note_returned(now - 65_000);
    assert_eq!(
        state.test_lag_plan(2, &peer_load, &calm, ("1", 65_000)),
        Some(("1".to_string(), "streams-2".to_string())),
        "past the move cooldown after return-home, lag_plan unblocks"
    );

    let report = rig.tasks.shutdown(Duration::from_secs(3)).await;
    assert!(report.aborted.is_empty(), "{report:?}");
    engine_shutdown(state).await;
}

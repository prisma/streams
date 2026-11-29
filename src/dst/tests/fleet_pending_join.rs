#![cfg(test)]
//! A pending join holds the moves it is about to make (GATE-DECISION-s22-join-2026-11-20 Addenda
//! 94 §2 and 95). From the count's rise until the joiner is listed, the count falls back or
//! `JOIN_PHASE` runs out, a return-home is judged on the prospective ring: a leaf whose home the
//! join changes is held (`return held ... why=join_pending`) and moves once, when the join lands;
//! a home the join's share puts at its fair share is held `over_share`. The scout leg on
//! 036c124a3 moved such leaves twice in one scale event (trigger 6), and those double moves'
//! receivers were the 40k step's only sheds.
//!
//! No hook holds the join: the count rises while the joiner is not yet booted, and the joiner
//! boots when the case wants the join to land. Count balance is out (its own pause is pinned in
//! `fleet_count_balance`), so every move here is return-home's or the join's.

use super::fixture_http::{HttpRig, HttpRigOptions, engine_shutdown, http_rig_build, two_bit};
use super::fixture_runtime::RigRuntime;
use super::fixture_storage::mem;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, path::Path};
use std::sync::Arc;
use std::time::Duration;

/// How long a fleet step (a write, a view, a join) may take: several 2 s ticks.
const BOUND: Duration = Duration::from_secs(20);
/// Six fleet passes: what a return-home would need to make a return nothing holds.
const PASSES: Duration = Duration::from_secs(12);

/// Only the test moves the count: no shrink before an hour, no growth with a maximum of one.
fn held_count(cli: &mut crate::config::CliArgs) {
    cli.scale_in_secs = 3_600;
    cli.fleet_max = 1;
}

/// Count balance out: its boot cooldown outlasts every case.
fn no_count_balance(fleet: &mut crate::config::FleetConfig) {
    fleet.rebalance_move_cooldown_secs = 3_600;
}

/// The eight three-bit leaves.
fn three_bit() -> Vec<String> {
    (0..8).map(|k| format!("{k:03b}")).collect()
}

/// Member `name` of the cell of `prefixes` over `data` and `fleet`, its fleet started.
async fn member(
    data: &Arc<dyn ObjectStore>,
    fleet: &Arc<dyn ObjectStore>,
    name: &str,
    runtime: RigRuntime,
    prefixes: Vec<String>,
) -> HttpRig {
    let options = HttpRigOptions {
        fleet_store: Some(fleet.clone()),
        instance: Some(name.to_string()),
        cli: held_count,
        fleet: no_count_balance,
        prefixes,
        ..Default::default()
    };
    let rig = http_rig_build(data.clone(), runtime, options).await;
    assert!(crate::fleet::start_configured(
        rig.state.clone(),
        &rig.tasks
    ));
    rig
}

async fn stop(rig: HttpRig) {
    let report = rig.tasks.shutdown(Duration::from_secs(3)).await;
    assert!(report.aborted.is_empty(), "{report:?}");
    engine_shutdown(&rig.state).await;
}

/// desired.json at `count` and `epoch`, its rise stamped `age` before now, as the controller
/// writes it on a count change; the stamp.
async fn risen(fleet: &Arc<dyn ObjectStore>, count: u64, epoch: u64, age: Duration) -> i64 {
    let at = crate::shard::now_ms() - i64::try_from(age.as_millis()).unwrap();
    let body =
        format!(r#"{{"count":{count},"epoch":{epoch},"reason":"test","computed_at_ms":{at}}}"#);
    let path = Path::from("fleet/desired.json");
    fleet.put(&path, PutPayload::from(body)).await.unwrap();
    at
}

/// Name `holder` for `leaf` by an entry long past the return window, over the stored document. A
/// return may drop it before any view serves it there: the cases read the leaf's owner from the
/// stored document ([`Owners`]), not from a view.
async fn park(rig: &HttpRig, leaf: &str, holder: &str) {
    let (mut doc, version) = rig.state.fleet.read_overrides().await.unwrap();
    let entry = crate::fleet::OverrideEntry {
        to: holder.to_string(),
        ms: 1,
    };
    doc.entries.insert(leaf.to_string(), entry);
    let body = serde_json::to_vec(&doc).unwrap();
    let document = crate::fleet::FleetDocument::Overrides;
    let fleet = &rig.state.fleet;
    assert!(fleet.replace_document(document, body, version).await);
}

/// `leaf`'s owner over the stored overrides document, as every reader takes it: an entry naming a
/// listed member, else the rendezvous home over the listed members in ordinal order.
async fn stored_owner(rig: &HttpRig, leaf: &str) -> String {
    let (doc, _) = rig.state.fleet.read_overrides().await.unwrap();
    let mut listed: Vec<String> = doc
        .members
        .iter()
        .flatten()
        .map(|member| member.name.clone())
        .collect();
    let ordinal = |name: &String| {
        name.strip_prefix("streams-")
            .and_then(|n| n.parse::<u64>().ok())
    };
    listed.sort_by_key(ordinal);
    match doc.entries.get(leaf) {
        Some(entry) if listed.contains(&entry.to) => entry.to.clone(),
        _ if listed.is_empty() => String::new(),
        _ => listed[crate::ownership::ring_pick(leaf, &listed)].clone(),
    }
}

/// `leaf`'s owners over the stored overrides document in order, each change appended once: every
/// move is one CAS of that document and stands at least a fleet tick, so a 50 ms read sees each.
struct Owners<'a> {
    rig: &'a HttpRig,
    leaf: &'a str,
    seen: Vec<String>,
}

impl<'a> Owners<'a> {
    async fn of(rig: &'a HttpRig, leaf: &'a str) -> Owners<'a> {
        let mut owners = Self {
            rig,
            leaf,
            seen: Vec::new(),
        };
        owners.note().await;
        owners
    }

    /// The owner now, appended when it changed.
    async fn note(&mut self) -> String {
        let owner = stored_owner(self.rig, self.leaf).await;
        if self.seen.last() != Some(&owner) {
            self.seen.push(owner.clone());
        }
        owner
    }

    /// Note the owner every 50 ms for `span`.
    async fn watch(&mut self, span: Duration) {
        let t0 = tokio::time::Instant::now();
        while t0.elapsed() < span {
            self.note().await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Note the owner every 50 ms until it is `to`, within `bound`.
    async fn until(&mut self, to: &str, bound: Duration) {
        let t0 = tokio::time::Instant::now();
        while self.note().await != to {
            let seen = &self.seen;
            assert!(t0.elapsed() < bound, "{} reaches {to}: {seen:?}", self.leaf);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// Two members settled at a count of two, then the count risen to three stamped `age` ago, with
/// every view publishing the rise's pins: the cell of `prefixes` the cases start from, and the
/// rise's stamp.
async fn risen_cell(
    data: &Arc<dyn ObjectStore>,
    fleet: &Arc<dyn ObjectStore>,
    prefixes: fn() -> Vec<String>,
    age: Duration,
) -> (HttpRig, HttpRig, i64) {
    risen(fleet, 2, 1, Duration::ZERO).await;
    let one = member(
        data,
        fleet,
        "streams-1",
        RigRuntime::incarnation(0),
        prefixes(),
    )
    .await;
    let two = member(
        data,
        fleet,
        "streams-2",
        RigRuntime::incarnation(1),
        prefixes(),
    )
    .await;
    super::fixture_members::settled(fleet, &[&one, &two], BOUND * 2).await;
    let at = risen(fleet, 3, 2, age).await;
    super::fixture_members::published(fleet, &[&one, &two], BOUND).await;
    (one, two, at)
}

/// **A return in a pending join waits, and its leaf moves once** (Addendum 94 §2's pin). Over two
/// members `10`'s home is `streams-2`, over three the joiner `streams-3`. Parked on `streams-1`
/// after the count rises to three with `streams-3` not booted, it is not returned to `streams-2`
/// for six passes (held `join_pending`); `streams-3` then boots and joins, and `10` moves once,
/// from `streams-1` to `streams-3`, never by way of `streams-2`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_return_in_a_pending_join_waits_and_its_leaf_moves_once() {
    let (data, fleet) = (mem(), mem());
    let (one, two, _) = risen_cell(&data, &fleet, two_bit, Duration::ZERO).await;
    park(&one, "10", "streams-1").await;
    let mut owners = Owners::of(&one, "10").await;
    owners.watch(PASSES).await;
    let why = crate::fleet::return_held(&one.state, "10");
    let three = member(
        &data,
        &fleet,
        "streams-3",
        RigRuntime::incarnation(2),
        two_bit(),
    )
    .await;
    owners.until("streams-3", BOUND * 3).await;
    owners.watch(PASSES).await;
    assert_eq!(
        (why, owners.seen),
        (
            Some("join_pending"),
            vec!["streams-1".into(), "streams-3".into()]
        ),
        "(why 10 was held before the join, 10's owners over the stored document)"
    );
    for rig in [one, two, three] {
        stop(rig).await;
    }
}

/// **A return the join's share would undo waits, and nothing moves** (Addendum 94 §2's second
/// case, 00's shape on the scout leg; Addendum 95 Q1). Over eight leaves `010`'s home is
/// `streams-1` over two members and over three. Parked on `streams-2` after the count rises to
/// three, it would bring `streams-1` to four of eight, its share over two but past its share of
/// three over the prospective ring: held `over_share`, it stays on `streams-2` through six passes,
/// the join and six passes more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_return_the_joins_share_would_undo_waits_and_nothing_moves() {
    let (data, fleet) = (mem(), mem());
    let (one, two, _) = risen_cell(&data, &fleet, three_bit, Duration::ZERO).await;
    park(&two, "010", "streams-2").await;
    let mut owners = Owners::of(&two, "010").await;
    owners.watch(PASSES).await;
    let why = crate::fleet::return_held(&two.state, "010");
    let three = member(
        &data,
        &fleet,
        "streams-3",
        RigRuntime::incarnation(2),
        three_bit(),
    )
    .await;
    super::fixture_members::joined(&fleet, &[&one, &two, &three], BOUND * 2).await;
    owners.watch(PASSES).await;
    assert_eq!(
        (why, owners.seen),
        (Some("over_share"), vec!["streams-2".into()]),
        "(why 010 was held before the join, 010's owners over the stored document)"
    );
    for rig in [one, two, three] {
        stop(rig).await;
    }
}

/// **A join that never lands holds a return only until its bound** (Addendum 94 §2's third
/// case). The rise is stamped `JOIN_PHASE` less 20 s ago and `streams-3` never boots: `10`, parked
/// on `streams-1`, is held `join_pending`, then returned to `streams-2` once the rise is
/// `JOIN_PHASE` old, never before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4, crate = "crate::test_rt")]
async fn a_join_that_never_lands_holds_a_return_only_until_its_bound() {
    let (data, fleet) = (mem(), mem());
    let phase = crate::fleet::JOIN_PHASE;
    let age = phase - Duration::from_secs(20);
    let (one, two, at) = risen_cell(&data, &fleet, two_bit, age).await;
    let lapse_ms = at + i64::try_from(phase.as_millis()).unwrap();
    park(&one, "10", "streams-1").await;
    let mut owners = Owners::of(&one, "10").await;
    let mut held = None;
    let t0 = tokio::time::Instant::now();
    while owners.note().await != "streams-2" {
        held = held.or(crate::fleet::return_held(&one.state, "10"));
        let seen = &owners.seen;
        assert!(t0.elapsed() < BOUND * 2, "10 is returned: {seen:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let returned_ms = crate::shard::now_ms();
    assert_eq!(
        (held, owners.seen, returned_ms >= lapse_ms),
        (
            Some("join_pending"),
            vec!["streams-1".into(), "streams-2".into()],
            true
        ),
        "(why 10 was held, its owners over the stored document, returned at or past the bound)"
    );
    for rig in [one, two] {
        stop(rig).await;
    }
}

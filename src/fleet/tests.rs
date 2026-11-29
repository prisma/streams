//! The fleet loop's unit tests: peer choice, return-home budget and victim selection.
#![cfg(test)]
use super::*;
use std::collections::HashMap;

fn peers(v: &[(&str, f64, u64)]) -> HashMap<String, (f64, u64)> {
    v.iter()
        .map(|(n, c, l)| (n.to_string(), (*c, *l)))
        .collect()
}

fn ring(v: &[&str]) -> Vec<String> {
    v.iter().map(|n| n.to_string()).collect()
}

// Regression: ladder pass 3 did 7 moves in 10 minutes because moves
// were allowed to peers that were themselves behind.
#[test]
fn target_is_the_coolest_healthy_peer() {
    let p = peers(&[("a", 90.0, 0), ("b", 10.0, 0), ("c", 50.0, 0)]);
    assert_eq!(
        pick_move_target(&p, &ring(&["a", "b", "c"]), "a").as_deref(),
        Some("b")
    );
}

#[test]
fn target_excludes_self() {
    let p = peers(&[("a", 1.0, 0), ("b", 80.0, 0)]);
    assert_eq!(
        pick_move_target(&p, &ring(&["a", "b"]), "a").as_deref(),
        Some("b")
    );
}

#[test]
fn no_target_when_every_peer_is_also_lagging() {
    // fleet-wide backlog: hold shards rather than pass them around
    let p = peers(&[("a", 5.0, 90), ("b", 5.0, 80), ("c", 5.0, 70)]);
    assert_eq!(pick_move_target(&p, &ring(&["a", "b", "c"]), "a"), None);
}

// Regression: FLEET-CAMPAIGN.md — 4 shards over 4 instances drew
// 1/1/2/0; the rebalancer moved one off the 2-owner, return-home
// handed it straight back once the home was healthy, and ownership
// oscillated on a ~300 s period.
// Round-19: fleet/urls.json and heartbeats are bucket-writable
// inputs, and relays send the fleet-internal credential (sometimes a
// customer stream key) to whatever they name. Anything that is not a
// bare origin must be refused before it is stored.
#[test]
fn peer_urls_must_be_bare_origins() {
    // Dev escape hatch on: plain http loopback is a valid origin.
    let allow = |u: &str| valid_peer_url_with(u, true, None);
    assert!(allow("https://cv-abc.fra.prisma.build"));
    assert!(allow("http://127.0.0.1:8091"));
    // userinfo, path, query, fragment, backslash, whitespace
    assert!(!allow("https://evil@attacker.example"));
    assert!(!allow("https://host.example/path"));
    assert!(!allow("https://host.example?x=1"));
    assert!(!allow("https://host.example#f"));
    assert!(!allow("https://host.example\\@evil"));
    assert!(!allow("https://host .example"));
    // non-http schemes and bare hosts
    assert!(!allow("file:///etc/passwd"));
    assert!(!allow("host.example"));
    assert!(!allow(""));
    // non-numeric port
    assert!(!allow("http://host.example:evil"));
    // TLS mandatory once the dev escape hatch is off
    let strict = |u: &str| valid_peer_url_with(u, false, None);
    assert!(!strict("http://127.0.0.1:8091"));
    assert!(strict("https://cv-abc.fra.prisma.build"));
}

#[test]
fn peer_domain_allowlist_is_enforced_when_set() {
    let v = |u: &str| valid_peer_url_with(u, false, Some("prisma.build"));
    assert!(v("https://cv-abc.fra.prisma.build"));
    assert!(v("https://prisma.build"));
    assert!(!v("https://attacker.example"));
    // suffix-matching must not accept a lookalike domain
    assert!(!v("https://evilprisma.build"));
}

#[test]
fn return_home_suppressed_at_fair_share() {
    // home kept 1 of its 2 shards; mean is ceil(4/4)=1; returning
    // would make 2 > 1 — the exact flap case.
    assert!(!return_home_allowed(1, 1, 4, 4));
}

#[test]
fn drained_home_still_gets_refilled() {
    // ladder p3: the once-lagged instance owns nothing; the mean is
    // 1; refilling to 1 is exactly fair.
    assert!(return_home_allowed(0, 1, 4, 4));
}

#[test]
fn fine_granularity_returns_normally() {
    // 16 shards over 4 instances: home at 3 takes its 4th back.
    assert!(return_home_allowed(3, 1, 16, 4));
    assert!(!return_home_allowed(4, 1, 16, 4));
}

#[test]
fn multiple_pending_returns_share_the_budget() {
    // two overrides pointing at the same healthy home in one pass:
    // the second must count the first (16/4: home at 2, gains 1+1
    // fine; a third would breach).
    assert!(return_home_allowed(2, 1, 16, 4));
    assert!(return_home_allowed(2, 2, 16, 4));
    assert!(!return_home_allowed(2, 3, 16, 4));
}

#[test]
fn empty_active_set_never_returns() {
    assert!(!return_home_allowed(0, 1, 4, 0));
}

#[test]
fn target_must_be_under_the_receive_line() {
    // GATE-DECISION-s22-join-2026-11-20 Addendum 94 §3: the seal's 45 s time trigger, one tick and
    // one beat, strictly under the default 60 s threshold.
    let age_seal = crate::shard::seal::SealSettings::default()
        .age_seal
        .as_secs();
    assert_eq!((age_seal, receive_line_secs()), (45, 49));
    let threshold = crate::config::FleetConfig::default().rebalance_lag_secs;
    assert!(age_seal < receive_line_secs() && receive_line_secs() < threshold);
    // A peer anywhere up its seal's sawtooth receives, one at 44 s included.
    let p = peers(&[("a", 5.0, 0), ("b", 5.0, 44)]);
    assert_eq!(
        pick_move_target(&p, &ring(&["a", "b"]), "a").as_deref(),
        Some("b")
    );
    // One a tick and a beat past its seal does not.
    let p = peers(&[("a", 5.0, 0), ("b", 5.0, 49)]);
    assert_eq!(pick_move_target(&p, &ring(&["a", "b"]), "a"), None);
}

// Item 34: the ring ignores an override to a non-member, so the idlest
// heartbeat outside `active` must never be the target.
#[test]
fn target_must_be_a_member_of_the_active_ring() {
    let p = peers(&[("a", 90.0, 120), ("b", 40.0, 0), ("streams-9", 1.0, 0)]);
    assert_eq!(
        pick_move_target(&p, &ring(&["a", "b"]), "a").as_deref(),
        Some("b")
    );
    assert_eq!(pick_move_target(&p, &ring(&["a"]), "a"), None);
}

// Regression: victim was derived via shard_for_hash(lag_map_key), but
// the lag map is keyed by storage_hash while shards are chosen by
// stream_hash(name) - so it almost never matched and D3 never moved.
#[test]
fn victim_is_the_laggiest_shard_we_actually_serve() {
    let lags = vec![
        ("000".to_string(), 10),
        ("011".to_string(), 90),
        ("111".to_string(), 40),
    ];
    let served = vec!["000".to_string(), "111".to_string()];
    // 011 is laggier but we do not serve it
    assert_eq!(pick_victim_shard(&lags, &served).as_deref(), Some("111"));
}

#[test]
fn no_victim_when_we_serve_nothing_with_lag() {
    let lags = vec![("011".to_string(), 90)];
    let served = vec!["000".to_string()];
    assert_eq!(pick_victim_shard(&lags, &served), None);
}

#[test]
fn no_victim_when_nothing_lags() {
    let served = vec!["000".to_string()];
    assert_eq!(pick_victim_shard(&[], &served), None);
}

fn router_report(ts_ms: Option<i64>, client_p50_ms: f64) -> serde_json::Value {
    let stamp = ts_ms.map_or(String::new(), |ts| format!(r#""ts_ms":{ts},"#));
    serde_json::from_str(&format!(r#"{{{stamp}"client_p50_ms":{client_p50_ms}}}"#)).unwrap()
}

// The edge signal is the worst p50 among reports stamped within the last
// 10 s of `now`: exactly 10 s old is stale, unstamped is ancient, a stamp
// from the future is fresh.
#[test]
fn edge_p50_is_the_worst_fresh_router_report() {
    let now = 1_000_000;
    let reports = [
        router_report(Some(now - 9_999), 400.0),
        router_report(Some(now - 10_000), 900.0),
        router_report(Some(now - 5_000), 250.0),
        router_report(None, 700.0),
    ];
    assert_eq!(fresh_edge_p50(&reports, now), 400.0);
    assert_eq!(fresh_edge_p50(&[], now), 0.0);
    assert_eq!(
        fresh_edge_p50(&[router_report(Some(now + 1), 50.0)], now),
        50.0
    );
}

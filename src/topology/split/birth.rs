//! The split's children are born on its actor (GATE-DECISION-f2-children-on-actor-2026-11-16 A2,
//! the S5 addendum F2, edge change #265). A new leaf's owner is the ring's pick for its prefix, and
//! the ring keeps siblings together: in meas-149's run both halves of a split hashed to another
//! member, which opened them cold while the actor's held appends were refused. So, after `'T'` and
//! before the topology CAS, the actor writes one entry per child into `fleet/overrides.json` naming
//! itself, and mirrors them into its own view, both under the directory's revalidation lock (A1):
//! every member's install refreshes the overrides under the same lock before it installs the new
//! leaves, so no member serves a child by the ring.
//!
//! A merge's product is born on its actor the same way (§22 C19, GATE-DECISION-s22-addendum-
//! 2026-11-19): its prefix's ring home need not be the actor, which holds both halves and opens
//! the product at the publish.
//!
//! The entries carry no `rebalance_move` event: a birth is not a move, and the split's own event
//! names the children. A lost CAS is read again, three tries in all; after the third the split
//! publishes anyway (ring-born, as before F2) and says so at WARN. The step never fails the split.
//! A fleet-off cell writes nothing. The actor remembers what it bore (`fleet::repository::bearer`): on it a
//! born entry holds its leaf one move cooldown, not the return window (Addendum 154 (a)).

use crate::fleet::{FleetDocument, FleetRepository, OverrideEntry, Overrides};
use crate::ownership::OwnershipService;
use crate::shard_directory::ShardDirectory;

/// How many times the actor reads and CASes the overrides document before it gives up.
const TRIES: usize = 3;
/// Heartbeat freshness window for sibling placement (matches `count_balance::LOAD_FRESH_MS`).
const LOAD_FRESH_MS: i64 = 10_000;
/// Maximum controller progress age for a peer to receive a born sibling at split publish.
const PROGRESS_FRESH_MS: u64 = 30_000;

/// What the actor writes its children's entries with: the fleet's documents, this instance's
/// ownership view, its name, and the per-instance shard ceiling (`0`: unbounded).
pub(crate) struct Birth {
    fleet: FleetRepository,
    ownership: OwnershipService,
    me: String,
    shards_max: u32,
}

impl Birth {
    pub(crate) fn new(fleet: FleetRepository, ownership: OwnershipService, me: String) -> Self {
        Self {
            fleet,
            ownership,
            me,
            shards_max: 0,
        }
    }

    pub(crate) fn with_shards_max(mut self, shards_max: u32) -> Self {
        self.shards_max = shards_max;
        self
    }

    pub(crate) fn is_mine(&self, prefix: &str) -> bool {
        self.ownership.is_mine(prefix)
    }

    /// Name the owners of `children` in the overrides document and in this instance's view,
    /// under `dir`'s revalidation lock: whether the entries were written (`false` for a fleet-off
    /// cell, and after [`TRIES`] lost or unreadable attempts). For a two-child split, child 0
    /// stays on the actor and child 1 is placed directly on the least-loaded healthy active peer
    /// when one owns fewer shards than the actor and has room under `shards_max`; otherwise both
    /// children stay on the actor (#265 amendment).
    pub(crate) async fn born(&self, dir: &ShardDirectory, children: &[&str], op_id: &str) -> bool {
        if !self.fleet.enabled() {
            return false;
        }
        let _one = dir.revalidation().lock().await;
        let leaves = dir.prefixes().shards.shards.clone();
        let beats = self.fleet.peek_heartbeat_set().await.unwrap_or_default();
        let desired_count = self
            .fleet
            .read_desired_state()
            .await
            .ok()
            .and_then(|(d, _)| d)
            .map(|d| d.count);
        let Some((written, local)) = self
            .committed(children, &leaves, &beats, desired_count)
            .await
        else {
            tracing::warn!(
                op_id,
                ?children,
                "a topology operation's new leaves are born on the ring: the overrides CAS was lost {TRIES} times"
            );
            return false;
        };
        // Its window on this member is a move cooldown, not the return window (Addendum 154 (a)).
        let local_refs: Vec<&str> = local.iter().map(String::as_str).collect();
        self.fleet.bearer().bore(&written, &local_refs);
        crate::fleet::view::installed(
            &self.fleet,
            &self.ownership,
            dir.topology_ops().registry(),
            &written,
        );
        true
    }

    /// Name this instance the owner of those of `leaves` that its own view gives another instance
    /// ([`born`](Self::born)): a merge's product, whose entry is written only when its prefix's
    /// owner is not already the actor (§22 C19). A leaf that needs no entry gets none, so it adds
    /// no override younger than the move cooldown for the cell's next operation to wait on.
    /// Whether every such leaf is born here (`true` when none needed an entry).
    pub(crate) async fn born_off_ring(
        &self,
        dir: &ShardDirectory,
        leaves: &[&str],
        op_id: &str,
    ) -> bool {
        let elsewhere: Vec<&str> = leaves
            .iter()
            .copied()
            .filter(|leaf| {
                self.ownership.effective_owner(leaf).as_deref() != Some(self.me.as_str())
            })
            .collect();
        elsewhere.is_empty() || self.born(dir, &elsewhere, op_id).await
    }

    /// Up to [`TRIES`] reads and CASes of the overrides document with `children`'s entries: the
    /// document as one committed it and the child prefixes placed on this instance.
    async fn committed(
        &self,
        children: &[&str],
        leaves: &[String],
        beats: &[crate::fleet::Heartbeat],
        desired_count: Option<u64>,
    ) -> Option<(Overrides, Vec<String>)> {
        for _ in 0..TRIES {
            if let Some(written) = self.written(children, leaves, beats, desired_count).await {
                return Some(written);
            }
        }
        None
    }

    /// One read of the overrides document and its CAS with `children`'s entries: the document as
    /// written and the child prefixes placed on this instance, when it committed.
    async fn written(
        &self,
        children: &[&str],
        leaves: &[String],
        beats: &[crate::fleet::Heartbeat],
        desired_count: Option<u64>,
    ) -> Option<(Overrides, Vec<String>)> {
        let (overrides, version) = self.fleet.read_overrides().await.ok()?;
        let now_ms = crate::shard::now_ms();
        let active = self.ownership.ring_active();
        let sibling_owner = (children.len() == 2).then(|| {
            let ctx = PeerContext {
                active: &active,
                leaves,
                overrides: &overrides,
                beats,
                desired_count,
                shards_max: self.shards_max,
                now_ms,
            };
            pick_sibling_peer(&self.me, children[1], &ctx)
        });
        let sibling_owner = sibling_owner.flatten();
        let placements: Vec<(&str, &str)> = children
            .iter()
            .enumerate()
            .map(|(idx, &child)| {
                let owner = if idx == 1 {
                    sibling_owner.as_deref().unwrap_or(&self.me)
                } else {
                    self.me.as_str()
                };
                (child, owner)
            })
            .collect();
        let local: Vec<String> = placements
            .iter()
            .filter(|(_, owner)| *owner == self.me)
            .map(|(child, _)| (*child).to_owned())
            .collect();
        let born = with_placements(overrides, &placements, now_ms);
        let body = serde_json::to_vec(&born).ok()?;
        let document = FleetDocument::Overrides;
        let committed = self.fleet.replace_document(document, body, version).await;
        committed.then_some((born, local))
    }
}

struct PeerContext<'a> {
    active: &'a [String],
    leaves: &'a [String],
    overrides: &'a Overrides,
    beats: &'a [crate::fleet::Heartbeat],
    desired_count: Option<u64>,
    shards_max: u32,
    now_ms: i64,
}

fn within_count(instance: &str, count: u64) -> bool {
    instance
        .strip_prefix("streams-")
        .and_then(|n| n.parse::<u64>().ok())
        .is_none_or(|n| (1..=count.max(1)).contains(&n))
}

fn owned_by(overrides: &Overrides, active: &[String], leaves: &[String], member: &str) -> usize {
    let owner = |leaf: &String| match overrides.entries.get(leaf) {
        Some(entry) if active.iter().any(|a| a == &entry.to) => entry.to.as_str(),
        _ => active[crate::ownership::ring_pick(leaf, active)].as_str(),
    };
    leaves.iter().filter(|leaf| owner(leaf) == member).count()
}

/// Pick the best healthy, underloaded active peer to own `sibling` (`children[1]`) directly at
/// split publish: strictly fewer leaves than `me`, room under `shards_max`, within
/// `desired_count`, fresh beat with a progressing fleet tick, not draining/withdrawn/reserving,
/// and lag below the receive line. Fewest leaves first, then ring home for `sibling`, then lowest
/// CPU, then instance name.
fn pick_sibling_peer(me: &str, sibling: &str, ctx: &PeerContext<'_>) -> Option<String> {
    if ctx.active.is_empty() {
        return None;
    }
    let my_leaves = owned_by(ctx.overrides, ctx.active, ctx.leaves, me);
    let ring_home = ctx.active[crate::ownership::ring_pick(sibling, ctx.active)].as_str();
    let receive_line = crate::fleet::receive_line_secs();
    ctx.beats
        .iter()
        .filter(|beat| peer_eligible(me, my_leaves, receive_line, beat, ctx))
        .min_by(|a, b| {
            let rank = |beat: &crate::fleet::Heartbeat| {
                (
                    owned_by(ctx.overrides, ctx.active, ctx.leaves, &beat.instance),
                    usize::from(beat.instance.as_str() != ring_home),
                )
            };
            rank(a)
                .cmp(&rank(b))
                .then_with(|| a.cpu_pct.total_cmp(&b.cpu_pct))
                .then_with(|| a.instance.cmp(&b.instance))
        })
        .map(|beat| beat.instance.clone())
}

fn peer_eligible(
    me: &str,
    my_leaves: usize,
    receive_line: u64,
    beat: &crate::fleet::Heartbeat,
    ctx: &PeerContext<'_>,
) -> bool {
    if beat.instance == me || !ctx.active.iter().any(|a| a == &beat.instance) {
        return false;
    }
    if ctx
        .desired_count
        .is_some_and(|c| !within_count(&beat.instance, c))
    {
        return false;
    }
    let fresh = ctx.now_ms.saturating_sub(beat.ts_ms) < LOAD_FRESH_MS
        && beat.progress_age_ms.is_some_and(|p| p < PROGRESS_FRESH_MS);
    if !fresh || beat.draining || beat.withdrawn.is_some() || beat.reserved_shards != 0 {
        return false;
    }
    let wedge_secs = u64::try_from(beat.wedge_max_ms.max(0) / 1_000).unwrap_or(0);
    if beat.absorb_lag_max_secs.max(wedge_secs) >= receive_line {
        return false;
    }
    let held = owned_by(ctx.overrides, ctx.active, ctx.leaves, &beat.instance);
    let has_room = ctx.shards_max == 0 || held < ctx.shards_max as usize;
    held < my_leaves && has_room
}

/// `overrides` with an entry naming each child's owner at `now_ms`, over any entry that names
/// another instance, and no event.
fn with_placements(
    mut overrides: Overrides,
    placements: &[(&str, &str)],
    now_ms: i64,
) -> Overrides {
    for &(child, owner) in placements {
        let entry = OverrideEntry {
            to: owner.to_owned(),
            ms: now_ms,
        };
        overrides.entries.insert(child.to_owned(), entry);
    }
    overrides
}

/// `overrides` with an entry naming `me` at `now_ms` for each of `children`, over any entry that
/// names another instance, and no event.
#[cfg(test)]
fn with_children(overrides: Overrides, children: &[&str], me: &str, now_ms: i64) -> Overrides {
    let placements: Vec<(&str, &str)> = children.iter().map(|&c| (c, me)).collect();
    with_placements(overrides, &placements, now_ms)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use object_store::{ObjectStore, ObjectStoreExt};

    use super::{Birth, Overrides, with_children};
    use crate::fleet::{FleetRepository, OverrideEntry};

    fn directory() -> crate::shard_directory::ShardDirectory {
        let opener: crate::sharddir::OpenFn =
            Box::new(|_prefix, _inc| Box::pin(async { anyhow::bail!("this test opens no shard") }));
        let shards = crate::config::validation::InitialShards::new(2)
            .unwrap()
            .topology(1 << 20)
            .shards;
        crate::shard_directory::ShardDirectory::new(
            shards,
            crate::ownership::OwnershipService::new(String::new()),
            crate::shard_directory::OpenTiming {
                open_deadline: std::time::Duration::from_secs(1),
                open_wait: std::time::Duration::from_millis(10),
            },
            |_notifier| opener,
        )
    }

    /// **A birth whose overrides cannot be written gives up after three tries and changes
    /// nothing; one that can names the actor in the document and its view; a fleet-off cell writes
    /// nothing.** The step never fails the split: it answers only whether it wrote.
    #[tokio::test(crate = "crate::test_rt")]
    async fn a_birth_writes_its_children_or_gives_up_and_never_fails_the_split() {
        let dir = directory();
        let off = FleetRepository::new(None);
        let birth = Birth::new(
            off.clone(),
            off.ownership("streams-1".into()),
            "streams-1".into(),
        );
        assert!(
            !birth.born(&dir, &["10", "11"], "op-off").await,
            "fleet off"
        );
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let fleet = FleetRepository::new(Some(store.clone()));
        let ownership = fleet.ownership("streams-1".into());
        ownership.set_view(
            vec!["streams-1".into(), "streams-2".into()],
            Default::default(),
        );
        let birth = Birth::new(fleet.clone(), ownership.clone(), "streams-1".into());
        let path = object_store::path::Path::from("fleet/overrides.json");
        store.put(&path, b"not json".to_vec().into()).await.unwrap();
        assert!(
            !birth.born(&dir, &["10", "11"], "op-lost").await,
            "three lost tries"
        );
        assert!(ownership.overrides().is_empty(), "the view is unchanged");
        store.delete(&path).await.unwrap();
        assert!(birth.born(&dir, &["10", "11"], "op-won").await, "written");
        let (doc, _) = fleet.read_overrides().await.unwrap();
        let mut named: Vec<(String, String)> =
            doc.entries.into_iter().map(|(p, e)| (p, e.to)).collect();
        named.sort();
        let view: Vec<(String, String)> = ownership.view().overrides.into_iter().collect();
        assert_eq!(named, view, "the view mirrors the document");
        assert_eq!(
            view,
            [("10", "streams-1"), ("11", "streams-1")].map(|(p, o)| (p.to_owned(), o.to_owned()))
        );
        assert!(doc.pending_events.is_empty(), "no rebalance_move event");
    }

    /// **A merge's product born off its ring is remembered by its bearer, and a runtime starts
    /// remembering nothing** (Addendum 154 (a), merges included by the lead, 2026-12-01).
    /// `streams-1` bears a merge's product whose ring home in its view is `streams-2`
    /// (`born_off_ring`): its entry holds the product there one move cooldown. A second repository
    /// over the same fleet store, as a restarted runtime builds one, reads the same entry by the
    /// return window: the record of births is built empty and has no persisted source.
    #[tokio::test(crate = "crate::test_rt")]
    async fn a_merges_product_is_remembered_by_its_bearer_and_a_restart_remembers_nothing() {
        let dir = directory();
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let fleet = FleetRepository::new(Some(store.clone()));
        let ownership = fleet.ownership("streams-1".into());
        let members = vec!["streams-1".to_owned(), "streams-2".to_owned()];
        ownership.set_view(members.clone(), Default::default());
        let product = ["0", "1", "00", "01", "10", "11"]
            .into_iter()
            .find(|p| members[crate::ownership::ring_pick(p, &members)] == "streams-2")
            .expect("a prefix whose ring home is streams-2");
        let birth = Birth::new(fleet.clone(), ownership, "streams-1".into());
        assert!(birth.born_off_ring(&dir, &[product], "op-merge").await);
        let (doc, _) = fleet.read_overrides().await.unwrap();
        let entry = doc.entries.get(product).expect("the product's entry");
        let config = crate::config::FleetConfig {
            rebalance_move_cooldown_secs: 60,
            rebalance_return_secs: 300,
            ..Default::default()
        };
        let window = |fleet: &FleetRepository| {
            let aged = fleet.bearer().aged(&config, "streams-1", entry.ms);
            aged.window_ms(product, entry)
        };
        assert_eq!(window(&fleet), 60_000, "its bearer's: one move cooldown");
        let restarted = FleetRepository::new(Some(store));
        assert_eq!(
            window(&restarted),
            300_000,
            "after a restart: the return window"
        );
    }

    /// **A birth names the actor for both children, over another instance's entry, and adds no
    /// event.** An override of `0` to `streams-2` (a lag move's, with its event) and one of `9`
    /// stay as they were, except that `0` and `1` now name `streams-1` at the birth's instant.
    #[test]
    fn a_birth_names_the_actor_for_both_children_and_adds_no_event() {
        let entry = |to: &str, ms| OverrideEntry {
            to: to.to_string(),
            ms,
        };
        let mut before = Overrides::default();
        before.entries.insert("0".into(), entry("streams-2", 5));
        before.entries.insert("9".into(), entry("streams-3", 6));
        before.pending_events.push(crate::ops::OpsEvent::new(
            "rebalance_move",
            "move/0/0".to_string(),
        ));
        let born = with_children(before, &["0", "1"], "streams-1", 1_000);
        let mut entries: Vec<(String, String, i64)> = born
            .entries
            .iter()
            .map(|(p, e)| (p.clone(), e.to.clone(), e.ms))
            .collect();
        entries.sort();
        assert_eq!(
            entries,
            [
                ("0".to_string(), "streams-1".to_string(), 1_000),
                ("1".to_string(), "streams-1".to_string(), 1_000),
                ("9".to_string(), "streams-3".to_string(), 6),
            ]
        );
        assert_eq!(born.pending_events.len(), 1, "the lag move's event only");
    }

    /// **A two-child split places the actor on child 0 and an idle healthy peer on child 1**
    /// (#265 amendment, Round 6 P0). When `streams-1` owns `""` (1 shard) and `streams-2` is
    /// live, progressing, healthy, within `desired.count`, and owns 0 shards, `Birth::born`
    /// places `"0"` on `streams-1` and `"1"` directly on `streams-2`, remembering only `"0"`
    /// in the actor's bearer record.
    #[tokio::test(crate = "crate::test_rt")]
    async fn a_birth_places_the_sibling_on_an_idle_healthy_peer() {
        let dir = directory();
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let fleet = FleetRepository::new(Some(store.clone()));
        let ownership = fleet.ownership("streams-1".into());
        ownership.set_view(
            vec!["streams-1".into(), "streams-2".into()],
            Default::default(),
        );
        let now = crate::shard::now_ms();
        let desired = r#"{"count":2,"epoch":1,"reason":"seed","computed_at_ms":0}"#;
        store
            .put(
                &object_store::path::Path::from("fleet/desired.json"),
                desired.as_bytes().to_vec().into(),
            )
            .await
            .unwrap();
        let peer_beat = format!(
            r#"{{"instance":"streams-2","ts_ms":{now},"rps":0.0,"cpu_pct":1.0,"inflight":0,"owned_shards":[],"draining":false,"progress_age_ms":500,"url":"http://127.0.0.1:9002"}}"#
        );
        store
            .put(
                &object_store::path::Path::from("fleet/streams-2.json"),
                peer_beat.into_bytes().into(),
            )
            .await
            .unwrap();
        // `directory()` holds leaves `0` and `1`; put both on `streams-1` first so `streams-1`
        // holds 2 shards and `streams-2` holds 0 shards.
        let mut seeded = Overrides::default();
        for leaf in ["0", "1"] {
            seeded.entries.insert(
                leaf.to_string(),
                OverrideEntry {
                    to: "streams-1".to_string(),
                    ms: 1,
                },
            );
        }
        store
            .put(
                &object_store::path::Path::from("fleet/overrides.json"),
                serde_json::to_vec(&seeded).unwrap().into(),
            )
            .await
            .unwrap();
        let birth = Birth::new(fleet.clone(), ownership.clone(), "streams-1".into());
        assert!(birth.born(&dir, &["10", "11"], "op-split").await);
        let (doc, _) = fleet.read_overrides().await.unwrap();
        assert_eq!(
            (
                doc.entries.get("10").map(|e| e.to.as_str()),
                doc.entries.get("11").map(|e| e.to.as_str()),
            ),
            (Some("streams-1"), Some("streams-2")),
            "actor keeps child 0 and places sibling child 1 on idle healthy peer"
        );
        assert!(doc.pending_events.is_empty(), "no rebalance_move event");
        let config = crate::config::FleetConfig {
            rebalance_move_cooldown_secs: 60,
            rebalance_return_secs: 300,
            ..Default::default()
        };
        let aged = fleet
            .bearer()
            .aged(&config, "streams-1", doc.entries["10"].ms);
        assert_eq!(
            aged.window_ms("10", &doc.entries["10"]),
            60_000,
            "actor remembers its own child 0"
        );
        assert_eq!(
            aged.window_ms("11", &doc.entries["11"]),
            300_000,
            "actor does not treat peer-placed child 1 as its own bearer leaf"
        );
        assert!(birth.is_mine("10"));
        assert!(!birth.is_mine("11"));
    }

    #[cfg(test)]
    fn peer_beat(name: &str, now: i64, cpu: f64) -> crate::fleet::Heartbeat {
        serde_json::from_str(&format!(
            r#"{{"instance":"{name}","ts_ms":{now},"rps":0.0,"cpu_pct":{cpu},"inflight":0,"owned_shards":[],"draining":false,"progress_age_ms":500}}"#
        ))
        .unwrap()
    }

    #[test]
    fn pick_sibling_peer_prefers_fewest_leaves_ring_home_then_cpu() {
        use super::{PeerContext, pick_sibling_peer};
        let now = 500_000_i64;
        let active = ["streams-1", "streams-2", "streams-3"]
            .map(str::to_string)
            .to_vec();
        let leaves = ["0", "1"].map(str::to_string).to_vec();
        let mut overrides = Overrides::default();
        for l in &leaves {
            overrides.entries.insert(
                l.clone(),
                OverrideEntry {
                    to: "streams-1".to_string(),
                    ms: 1,
                },
            );
        }
        let pick = |sibling: &str, beats: &[crate::fleet::Heartbeat], ov: &Overrides| {
            let ctx = PeerContext {
                active: &active,
                leaves: &leaves,
                overrides: ov,
                beats,
                desired_count: Some(3),
                shards_max: 7,
                now_ms: now,
            };
            pick_sibling_peer("streams-1", sibling, &ctx)
        };
        let home = active[crate::ownership::ring_pick("11", &active)].clone();
        let other = if home == "streams-2" {
            "streams-3"
        } else {
            "streams-2"
        };
        let beats = vec![
            peer_beat("streams-1", now, 50.0),
            peer_beat(&home, now, 20.0),
            peer_beat(other, now, 1.0),
        ];
        assert_eq!(
            pick("11", &beats, &overrides).as_deref(),
            Some(home.as_str()),
            "ring home wins tie among peers with equal leaf count"
        );
        let mut ov_home_busy = overrides.clone();
        ov_home_busy.entries.insert(
            "0".to_string(),
            OverrideEntry {
                to: home.clone(),
                ms: 1,
            },
        );
        assert_eq!(
            pick("11", &beats, &ov_home_busy).as_deref(),
            Some(other),
            "peer with strictly fewer leaves beats ring home at parity"
        );
        let beats_home_only = vec![
            peer_beat("streams-1", now, 50.0),
            peer_beat(&home, now, 1.0),
        ];
        assert_eq!(
            pick("11", &beats_home_only, &ov_home_busy),
            None,
            "never place sibling on peer with >= actor's leaf count"
        );
        let b_cpu = vec![
            peer_beat("streams-2", now, 40.0),
            peer_beat("streams-3", now, 5.0),
        ];
        assert_eq!(
            pick("", &b_cpu, &overrides).as_deref(),
            Some("streams-3"),
            "lower CPU wins tie when neither peer is ring home"
        );
    }

    #[test]
    fn pick_sibling_peer_rejects_unhealthy_full_or_beyond_count_peers() {
        use super::{LOAD_FRESH_MS, PROGRESS_FRESH_MS, PeerContext, pick_sibling_peer};
        let now = 500_000_i64;
        let receive_line = crate::fleet::receive_line_secs();
        let active = ["streams-1", "streams-2", "streams-3"]
            .map(str::to_string)
            .to_vec();
        let leaves = ["0", "1"].map(str::to_string).to_vec();
        let mut overrides = Overrides::default();
        for l in &leaves {
            overrides.entries.insert(
                l.clone(),
                OverrideEntry {
                    to: "streams-1".to_string(),
                    ms: 1,
                },
            );
        }
        let check = |beat: crate::fleet::Heartbeat, count: u64, max: u32| {
            let beats = [beat];
            let ctx = PeerContext {
                active: &active,
                leaves: &leaves,
                overrides: &overrides,
                beats: &beats,
                desired_count: Some(count),
                shards_max: max,
                now_ms: now,
            };
            pick_sibling_peer("streams-1", "11", &ctx)
        };
        assert_eq!(
            check(peer_beat("streams-3", now, 1.0), 2, 7),
            None,
            "beyond desired_count"
        );
        let mut b = peer_beat("streams-2", now, 1.0);
        b.ts_ms = now - LOAD_FRESH_MS;
        assert_eq!(check(b, 3, 7), None, "stale beat");
        let mut b = peer_beat("streams-2", now, 1.0);
        b.progress_age_ms = Some(PROGRESS_FRESH_MS);
        assert_eq!(check(b, 3, 7), None, "stalled controller");
        let mut b = peer_beat("streams-2", now, 1.0);
        b.progress_age_ms = None;
        assert_eq!(check(b, 3, 7), None, "viewless/held peer");
        let mut b = peer_beat("streams-2", now, 1.0);
        b.draining = true;
        assert_eq!(check(b, 3, 7), None, "draining");
        let mut b = peer_beat("streams-2", now, 1.0);
        b.withdrawn = Some("stopping".into());
        assert_eq!(check(b, 3, 7), None, "withdrawn");
        let mut b = peer_beat("streams-2", now, 1.0);
        b.reserved_shards = 2;
        assert_eq!(check(b, 3, 7), None, "reserving");
        let mut b = peer_beat("streams-2", now, 1.0);
        b.absorb_lag_max_secs = receive_line;
        assert_eq!(check(b, 3, 7), None, "lagging");
        let mut b = peer_beat("streams-2", now, 1.0);
        b.wedge_max_ms = i64::try_from(receive_line * 1_000).unwrap();
        assert_eq!(check(b, 3, 7), None, "wedged");

        // Room bound: peer holding 1 shard cannot take +1 when shards_max == 1.
        let leaves3 = ["0", "1", "2"].map(str::to_string).to_vec();
        let mut ov_room = overrides.clone();
        ov_room.entries.insert(
            "2".into(),
            OverrideEntry {
                to: "streams-2".into(),
                ms: 1,
            },
        );
        let b_ok = [peer_beat("streams-2", now, 1.0)];
        let room_ctx = PeerContext {
            active: &active,
            leaves: &leaves3,
            overrides: &ov_room,
            beats: &b_ok,
            desired_count: Some(3),
            shards_max: 1,
            now_ms: now,
        };
        assert_eq!(
            pick_sibling_peer("streams-1", "11", &room_ctx),
            None,
            "at shards_max"
        );
        let room_ok = PeerContext {
            shards_max: 2,
            ..room_ctx
        };
        assert_eq!(
            pick_sibling_peer("streams-1", "11", &room_ok).as_deref(),
            Some("streams-2"),
            "with room under shards_max"
        );
    }

    #[test]
    fn pick_sibling_peer_accepts_boundary_healthy_peers_and_ignores_stale_overrides() {
        use super::{LOAD_FRESH_MS, PROGRESS_FRESH_MS, PeerContext, owned_by, pick_sibling_peer};
        let now = 500_000_i64;
        let receive_line = crate::fleet::receive_line_secs();
        let active = ["streams-1", "streams-2"].map(str::to_string).to_vec();
        let leaves = ["0", "1", "2"].map(str::to_string).to_vec();
        let mut overrides = Overrides::default();
        for l in ["0", "1"] {
            overrides.entries.insert(
                l.into(),
                OverrideEntry {
                    to: "streams-1".into(),
                    ms: 1,
                },
            );
        }
        // An override naming an inactive instance falls back to the ring home.
        overrides.entries.insert(
            "2".into(),
            OverrideEntry {
                to: "streams-99".into(),
                ms: 1,
            },
        );
        let ring_2 = active[crate::ownership::ring_pick("2", &active)].as_str();
        assert_eq!(
            owned_by(&overrides, &active, &leaves, ring_2),
            if ring_2 == "streams-1" { 3 } else { 1 }
        );
        let mut boundary = peer_beat("streams-2", now - LOAD_FRESH_MS + 1, 1.0);
        boundary.progress_age_ms = Some(PROGRESS_FRESH_MS - 1);
        boundary.absorb_lag_max_secs = receive_line - 1;
        boundary.wedge_max_ms = 5_000;
        let beats = [
            peer_beat("streams-1", now, 1.0),
            peer_beat("streams-99", now, 0.1),
            boundary,
        ];
        let ctx = PeerContext {
            active: &active,
            leaves: &leaves,
            overrides: &overrides,
            beats: &beats,
            desired_count: Some(2),
            shards_max: 0,
            now_ms: now,
        };
        assert_eq!(
            pick_sibling_peer("streams-1", "11", &ctx).as_deref(),
            Some("streams-2"),
            "boundary-healthy active peer accepted when shards_max == 0; self & unknown ignored"
        );
        let unlisted = [peer_beat("streams-3", now, 0.1)];
        let unlisted_ctx = PeerContext {
            beats: &unlisted,
            desired_count: Some(3),
            ..ctx
        };
        assert_eq!(
            pick_sibling_peer("streams-1", "11", &unlisted_ctx),
            None,
            "peer within desired_count but absent from active ring must be rejected"
        );
        let empty = PeerContext { active: &[], ..ctx };
        assert_eq!(pick_sibling_peer("streams-1", "11", &empty), None);
    }
}

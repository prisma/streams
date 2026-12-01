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

/// What the actor writes its children's entries with: the fleet's documents, this instance's
/// ownership view and its name.
pub(crate) struct Birth {
    fleet: FleetRepository,
    ownership: OwnershipService,
    me: String,
}

impl Birth {
    pub(crate) fn new(fleet: FleetRepository, ownership: OwnershipService, me: String) -> Self {
        Self {
            fleet,
            ownership,
            me,
        }
    }

    /// Name this instance the owner of `children` in the overrides document and in its own view,
    /// under `dir`'s revalidation lock: whether the entries were written (`false` for a fleet-off
    /// cell, and after [`TRIES`] lost or unreadable attempts).
    pub(crate) async fn born(&self, dir: &ShardDirectory, children: &[&str], op_id: &str) -> bool {
        if !self.fleet.enabled() {
            return false;
        }
        let _one = dir.revalidation().lock().await;
        let Some(written) = self.committed(children).await else {
            tracing::warn!(
                op_id,
                ?children,
                "a topology operation's new leaves are born on the ring: the overrides CAS was lost {TRIES} times"
            );
            return false;
        };
        // Its window on this member is a move cooldown, not the return window (Addendum 154 (a)).
        self.fleet.bearer().bore(&written, children);
        crate::fleet::view::installed(&self.fleet, &self.ownership, &written);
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
    /// document as one committed it.
    async fn committed(&self, children: &[&str]) -> Option<Overrides> {
        for _ in 0..TRIES {
            if let Some(written) = self.written(children).await {
                return Some(written);
            }
        }
        None
    }

    /// One read of the overrides document and its CAS with `children`'s entries: the document as
    /// written, when it committed.
    async fn written(&self, children: &[&str]) -> Option<Overrides> {
        let (overrides, version) = self.fleet.read_overrides().await.ok()?;
        let born = with_children(overrides, children, &self.me, crate::shard::now_ms());
        let body = serde_json::to_vec(&born).ok()?;
        let document = FleetDocument::Overrides;
        let committed = self.fleet.replace_document(document, body, version).await;
        committed.then_some(born)
    }
}

/// `overrides` with an entry naming `me` at `now_ms` for each of `children`, over any entry that
/// names another instance, and no event.
fn with_children(mut overrides: Overrides, children: &[&str], me: &str, now_ms: i64) -> Overrides {
    for child in children {
        let entry = OverrideEntry {
            to: me.to_owned(),
            ms: now_ms,
        };
        overrides.entries.insert((*child).to_owned(), entry);
    }
    overrides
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
}

#![cfg(test)]
//! The topology loop's pieces that need no rig (the loop itself: `dst_tests::split_k`).

use super::route_of;

/// **A prefix's first route hash is its bits, then zeros.** The root's is all zeros; `1` sets the
/// top bit; `01` the second; a 24-bit prefix fills three bytes.
#[test]
fn a_prefixs_first_route_is_its_bits_then_zeros() {
    assert_eq!(route_of(""), [0; 16]);
    assert_eq!(route_of("1")[0], 0x80);
    assert_eq!(route_of("01")[0], 0x40);
    let deep = route_of("101010101010101010101010");
    assert_eq!(deep[..4], [0xAA, 0xAA, 0xAA, 0x00]);
}

/// **A split fits while the parent and both children stay within the instance's maximum.** At
/// four open of six, it goes ahead; at five, it is refused `instance_full` with seven resident.
#[test]
fn a_split_fits_exactly_while_the_parent_and_both_children_stay_within_the_maximum() {
    assert!(super::room_for_split(4, 6).is_ok());
    match super::room_for_split(5, 6) {
        Err(super::Refused::InstanceFull { resident, max }) => assert_eq!((resident, max), (7, 6)),
        other => panic!("five open of six: {other:?}"),
    }
}

/// **The fleet settled once its count is at least the settle time old and no override is younger
/// than the move cooldown, both at the millisecond.**
#[test]
fn the_fleet_settles_at_its_settle_time_and_its_move_cooldown_exactly() {
    use super::settled;
    let now = 1_000_000;
    let settle = 60_000;
    let cooldown = 30_000;
    let none = std::iter::empty;
    assert!(
        settled(now, None, none(), settle, cooldown),
        "no fleet documents"
    );
    assert!(settled(now, Some(now - settle), none(), settle, cooldown));
    assert!(!settled(
        now,
        Some(now - settle + 1),
        none(),
        settle,
        cooldown
    ));
    assert!(settled(
        now,
        None,
        [now - cooldown].into_iter(),
        settle,
        cooldown
    ));
    assert!(!settled(
        now,
        None,
        [now - cooldown + 1].into_iter(),
        settle,
        cooldown
    ));
    assert!(
        !settled(
            now,
            None,
            [0, now - cooldown + 1].into_iter(),
            settle,
            cooldown
        ),
        "any young override"
    );
}

#[tokio::test(crate = "crate::test_rt")]
async fn handle_release_split_caches_drops_block_cache_and_retained_descriptors() {
    let handle = super::Handle::default();
    // Unattached handle is a clean no-op.
    handle.release_split_caches("op-none").await;

    let store: std::sync::Arc<dyn object_store::ObjectStore> =
        std::sync::Arc::new(object_store::memory::InMemory::new());
    let cell = crate::tenant::CellId::new("ops-cache-cell").unwrap();
    let registry = std::sync::Arc::new(crate::registry::Registry::new(store, &cell));
    let cache = std::sync::Arc::new(crate::runtime::block_cache::BlockCache::with_capacity(
        1 << 20,
    ));
    let proj = crate::tenant::ProjectId::new("proj-ops").unwrap();
    for i in 0..8 {
        let name = format!("ops-ret-{i}");
        let sref = proj.stream_ref(&name);
        let desc = crate::registry::PersistedDescriptor {
            seal_gen_counter: 0,
            project_id: proj.clone(),
            name,
            stream_epoch: "00000000000000000000000000000001".into(),
            key_fingerprint: "fp-1".into(),
            created_ms: 1,
            expires_at_ms: None,
            deleted: false,
            content_type: "application/json".into(),
            ttl_secs: None,
            segments: None,
            sealed: false,
            watch_definitions: Vec::new(),
            watch_sig_key: None,
            parent_ref_pending: false,
            soft_deleted: false,
            logical_close_ms: None,
            forked_from: None,
            fork_children: Vec::new(),
            init: None,
            sealing: None,
            seal_op: None,
            layout_version: crate::registry::LAYOUT_VERSION,
        };
        let (created, _) = registry.create(desc).await.unwrap();
        assert!(created);
        registry.expire_cache_for_tests(&sref);
    }
    registry.sweep_cache();
    assert!(registry.retained_bytes() > 0);
    let hot_exp = proj.stream_ref("ops-hot-exp");
    assert!(registry.get(&hot_exp).await.unwrap().is_none());
    registry.expire_cache_for_tests(&hot_exp);
    assert!(registry.held_descriptor(&hot_exp).is_some());

    assert!(handle.registry().is_none());
    handle.attach_caches(cache.clone(), registry.clone());
    assert!(
        handle
            .registry()
            .is_some_and(|r| std::ptr::eq(r, registry.as_ref()))
    );
    handle.release_split_caches("op-1").await;
    assert_eq!(cache.releases(), 1);
    assert_eq!(registry.retained_bytes(), 0);
    assert!(registry.held_descriptor(&hot_exp).is_none());
}

//! The descriptor read's one bounded retry (tuning item 5): a store failure
//! is read again once, a corrupt descriptor is not.
#![cfg(test)]
use std::sync::Arc;

use object_store::ObjectStoreExt;

use super::failing_gets::{FailingGets, descriptor_suffix};
use crate::registry::Registry;
use crate::registry::tests::{desc, ts};

/// A registry over a store holding stream `s1`, read through nothing yet.
async fn rig() -> (Registry, Arc<FailingGets>) {
    let store = FailingGets::over(Arc::new(object_store::memory::InMemory::new()));
    let reg = Registry::new(
        store.clone(),
        &crate::tenant::CellId::new("test-cell").unwrap(),
    );
    reg.create(desc("s1", "00000000000000000000000000000001", false))
        .await
        .unwrap();
    reg.invalidate(&ts("s1"));
    (reg, store)
}

/// One failed GET is read again and the read answers the descriptor: two
/// GETs. Two failed GETs fail the read with the store's error after
/// exactly two, never a third.
#[tokio::test(crate = "crate::test_rt")]
async fn a_failed_descriptor_get_is_read_again_once() {
    let (reg, store) = rig().await;
    store.fail(&descriptor_suffix("s1"), 1);
    let read = reg.get(&ts("s1")).await.unwrap();
    assert_eq!(
        (read.map(|d| d.name.clone()), store.gets()),
        (Some("s1".to_string()), 2)
    );
    reg.invalidate(&ts("s1"));
    store.fail(&descriptor_suffix("s1"), 2);
    let failed = reg.get(&ts("s1")).await.unwrap_err();
    assert!(!super::is_corrupt_descriptor(&failed), "{failed}");
    assert_eq!(store.gets(), 2);
}

/// A corrupt descriptor is an answer, not a store failure: one GET.
#[tokio::test(crate = "crate::test_rt")]
async fn a_corrupt_descriptor_is_not_read_again() {
    let (reg, store) = rig().await;
    let path = crate::registry::desc_path("test-cell", &ts("s2"));
    let body = object_store::PutPayload::from(b"{ not json".to_vec());
    store.inner.put(&path, body).await.unwrap();
    store.fail(&descriptor_suffix("s2"), 0);
    let corrupt = reg.get(&ts("s2")).await.unwrap_err();
    assert!(super::is_corrupt_descriptor(&corrupt), "{corrupt}");
    assert_eq!(store.gets(), 1);
}

/// Edge change #287: the registry descriptor cache TTL is 30 s.
#[test]
fn registry_descriptor_cache_ttl_is_thirty_seconds() {
    let reg = Registry::new(
        Arc::new(object_store::memory::InMemory::new()),
        &crate::tenant::CellId::new("test-cell").unwrap(),
    );
    assert_eq!(
        reg.cache_ttl_for_tests(),
        std::time::Duration::from_secs(30)
    );
}

#[tokio::test(crate = "crate::test_rt")]
async fn concurrent_misses_on_the_same_stream_coalesce_to_one_fetch() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use super::{DescriptorCache, Fetched};
    use crate::registry::StreamDesc;

    let cache = Arc::new(DescriptorCache::new(Duration::from_secs(30)));
    let sref = ts("coal");
    let expected =
        StreamDesc::try_from(desc("coal", "00000000000000000000000000000001", false)).unwrap();

    // 1. Concurrent cold misses coalesce into one store fetch.
    let fetches = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(tokio::sync::Notify::new());
    let started = Arc::new(tokio::sync::Notify::new());
    let f1 = cache.fill_arc(&sref, {
        let fetches = fetches.clone();
        let gate = gate.clone();
        let started = started.clone();
        let expected = expected.clone();
        async move |_| {
            fetches.fetch_add(1, Ordering::SeqCst);
            started.notify_one();
            gate.notified().await;
            Ok::<_, ()>(Some(Fetched {
                desc: Some(expected),
                etag: Some("\"0123456789abcdef0123456789abcdef\"".into()),
            }))
        }
    });
    let f2 = cache.fill_arc(&sref, {
        let fetches = fetches.clone();
        let expected = expected.clone();
        async move |_| {
            fetches.fetch_add(1, Ordering::SeqCst);
            Ok::<_, ()>(Some(Fetched {
                desc: Some(expected),
                etag: None,
            }))
        }
    });
    let drive = async {
        started.notified().await;
        tokio::task::yield_now().await;
        gate.notify_waiters();
    };
    let (r1, r2, ()) = tokio::time::timeout(
        Duration::from_secs(2),
        futures_util::future::join3(f1, f2, drive),
    )
    .await
    .expect("coalesced fetch must complete");
    assert_eq!(fetches.load(Ordering::SeqCst), 1, "coalesced into 1 fetch");
    assert_eq!(r1.unwrap().unwrap().name, "coal");
    assert_eq!(r2.unwrap().unwrap().name, "coal");

    // 2. Leader failure wakes the waiter, which fetches and succeeds.
    cache.invalidate(&sref);
    let err_fetches = Arc::new(AtomicUsize::new(0));
    let err_gate = Arc::new(tokio::sync::Notify::new());
    let err_started = Arc::new(tokio::sync::Notify::new());
    let fail_lead = cache.fill_arc(&sref, {
        let err_fetches = err_fetches.clone();
        let err_gate = err_gate.clone();
        let err_started = err_started.clone();
        async move |_| {
            err_fetches.fetch_add(1, Ordering::SeqCst);
            err_started.notify_one();
            err_gate.notified().await;
            Err::<Option<Fetched>, &str>("boom")
        }
    });
    let recover = tokio::time::timeout(
        Duration::from_secs(2),
        cache.fill_arc(&sref, {
            let err_fetches = err_fetches.clone();
            let expected = expected.clone();
            async move |_| {
                err_fetches.fetch_add(1, Ordering::SeqCst);
                Ok::<_, &str>(Some(Fetched {
                    desc: Some(expected),
                    etag: None,
                }))
            }
        }),
    );
    let drive_err = async {
        err_started.notified().await;
        tokio::task::yield_now().await;
        err_gate.notify_waiters();
    };
    let (e1, e2, ()) = tokio::time::timeout(
        Duration::from_secs(2),
        futures_util::future::join3(fail_lead, recover, drive_err),
    )
    .await
    .expect("coalesced error recovery must complete");
    assert_eq!(e1.unwrap_err(), "boom");
    assert_eq!(
        e2.expect("leader drop wakes waiter").unwrap().unwrap().name,
        "coal"
    );
    assert_eq!(err_fetches.load(Ordering::SeqCst), 2);
}

#[tokio::test(crate = "crate::test_rt")]
async fn invalidation_wakes_coalesced_waiter_without_waiting_for_stale_leader() {
    use std::time::Duration;

    use super::{DescriptorCache, Fetched};
    use crate::registry::StreamDesc;

    let cache = Arc::new(DescriptorCache::new(Duration::from_secs(30)));
    let sref = ts("inv");
    let stale =
        StreamDesc::try_from(desc("inv", "00000000000000000000000000000001", false)).unwrap();
    let fresh =
        StreamDesc::try_from(desc("inv", "00000000000000000000000000000002", false)).unwrap();

    let started = Arc::new(tokio::sync::Notify::new());
    let release_stale = Arc::new(tokio::sync::Notify::new());
    let f_stale = cache.fill_arc(&sref, {
        let started = started.clone();
        let release_stale = release_stale.clone();
        let stale = stale.clone();
        async move |_| {
            started.notify_one();
            release_stale.notified().await;
            Ok::<_, ()>(Some(Fetched {
                desc: Some(stale),
                etag: None,
            }))
        }
    });
    let f_waiter = cache.fill_arc(&sref, {
        let fresh = fresh.clone();
        async move |_| {
            Ok::<_, ()>(Some(Fetched {
                desc: Some(fresh),
                etag: None,
            }))
        }
    });
    let drive = async {
        started.notified().await;
        tokio::task::yield_now().await;
        cache.invalidate(&sref);
        tokio::task::yield_now().await;
        release_stale.notify_waiters();
    };
    let (r_stale, r_waiter, ()) = tokio::time::timeout(
        Duration::from_secs(2),
        futures_util::future::join3(f_stale, f_waiter, drive),
    )
    .await
    .expect("invalidation wake must complete");
    assert_eq!(
        r_stale.unwrap().unwrap().stream_epoch,
        "00000000000000000000000000000001"
    );
    assert_eq!(
        r_waiter.unwrap().unwrap().stream_epoch,
        "00000000000000000000000000000002"
    );
}

/// Regression test for `S-5`: if a concurrent `DELETE` (or any mutation)
/// commits and invalidates the cache after `Registry::create`'s
/// `PutMode::Create` wrote the object but before `create()` finishes,
/// `create()` must not overwrite the cache with the stale pre-delete
/// descriptor.
#[tokio::test(crate = "crate::test_rt")]
async fn create_cannot_overwrite_concurrent_delete_in_cache() {
    use crate::registry::{Mutation, MutationResult};

    let store = FailingGets::over(Arc::new(object_store::memory::InMemory::new()));
    let reg = Arc::new(Registry::new(
        store.clone(),
        &crate::tenant::CellId::new("test-cell").unwrap(),
    ));
    let epoch = "00000000000000000000000000000011";
    let sref = ts("create-race");
    let (committed, release) = store.pause_next_create();

    let create_fut = reg.create(desc("create-race", epoch, false));
    let race_fut = async {
        // Wait until `PutMode::Create` has committed in the store.
        committed.notified().await;
        // Concurrently tombstone the stream and invalidate the cache.
        let del = reg
            .mutate_incarnation(&sref, epoch, |d| {
                let mut next = d.to_persisted();
                next.deleted = true;
                Mutation::Write(next, ())
            })
            .await
            .unwrap();
        assert_eq!(del, MutationResult::Applied(()));
        // Allow `create()` to finish its post-PUT cache settlement.
        release.notify_one();
    };
    let (create_res, ()) = futures_util::future::join(create_fut, race_fut).await;
    let (created, _) = create_res.unwrap();
    assert!(created);

    // Subsequent cache read must observe the tombstone, never the stale live
    // descriptor from `create()`.
    let got = reg.get(&sref).await.unwrap().unwrap();
    assert!(
        got.deleted,
        "stale create() must not resurrect a concurrently deleted stream in cache"
    );

    // An uncontended create still settles into the hot cache without an extra
    // store GET on the immediately following `get()`.
    let clean = ts("create-clean");
    store.fail(&descriptor_suffix("create-clean"), 0);
    let (created, _) = reg
        .create(desc("create-clean", epoch, false))
        .await
        .unwrap();
    assert!(created);
    let hit = reg.get(&clean).await.unwrap().unwrap();
    assert_eq!(hit.name, "create-clean");
    assert_eq!(
        store.gets(),
        0,
        "uncontended create settles the hot cache slot"
    );
}

/// A concurrent `get()` that observed `NotFound` and settled a negative entry
/// while `create()` was in flight moves the slot generation; `create()` must
/// invalidate that stale negative entry instead of leaving the newly created
/// stream invisible for the 30 s TTL.
#[tokio::test(crate = "crate::test_rt")]
async fn create_invalidates_racing_negative_cache_entry() {
    let store = FailingGets::over(Arc::new(object_store::memory::InMemory::new()));
    let reg = Arc::new(Registry::new(
        store.clone(),
        &crate::tenant::CellId::new("test-cell").unwrap(),
    ));
    let epoch = "00000000000000000000000000000012";
    let sref = ts("create-neg-race");
    let (committed, release) = store.pause_next_create();

    let create_fut = reg.create(desc("create-neg-race", epoch, false));
    let race_fut = async {
        committed.notified().await;
        // Simulate a concurrent `get()` that read `NotFound` before the PUT
        // landed and settled a fresh negative `None` entry, bumping the slot
        // generation past `create()`'s claimed generation.
        reg.cache_insert(
            sref.clone(),
            crate::registry::CachedDesc {
                desc: None,
                at: std::time::Instant::now(),
                etag: None,
            },
        );
        release.notify_one();
    };
    let (create_res, ()) = futures_util::future::join(create_fut, race_fut).await;
    assert!(create_res.unwrap().0);

    // Must observe the newly created stream immediately, never the stale `None`.
    let got = reg.get(&sref).await.unwrap();
    assert!(
        got.is_some(),
        "create() must invalidate a racing negative cache entry instead of leaving None cached"
    );
}

/// Regression test for `S-6`: an ambiguous PUT error (store committed, caller
/// received an error) or future cancellation during `recreate`, `create`, or
/// `mutate_incarnation` must still invalidate any stale cached descriptor.
#[tokio::test(crate = "crate::test_rt")]
async fn ambiguous_registry_write_invalidates_stale_cache() {
    let store = FailingGets::over(Arc::new(object_store::memory::InMemory::new()));
    let reg = Registry::new(
        store.clone(),
        &crate::tenant::CellId::new("test-cell").unwrap(),
    );
    let e1 = "00000000000000000000000000000021";
    let e2 = "00000000000000000000000000000022";
    let sref = ts("ambig-recreate");

    // Seed a deleted tombstone E1 and warm the cache with it.
    reg.create(desc("ambig-recreate", e1, true)).await.unwrap();
    let cached = reg.get(&sref).await.unwrap().unwrap();
    assert!(cached.deleted);
    assert_eq!(cached.stream_epoch, e1);

    // Recreate commits E2 in the store, then fails ambiguously.
    store.fail_next_put_after_commit();
    let err = reg
        .recreate(&sref, desc("ambig-recreate", e2, false), |d| d.deleted)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("ambiguous post-commit"));

    // Next read must NOT return the cached E1 tombstone.
    let after = reg.get(&sref).await.unwrap().unwrap();
    assert_eq!(
        after.stream_epoch, e2,
        "ambiguous recreate must invalidate cached tombstone E1"
    );
    assert!(!after.deleted);

    // Ambiguous create: negative-cache `None` first, then commit via create
    // with an ambiguous post-commit error; subsequent get() must see the stream.
    let sref_c = ts("ambig-create");
    assert!(reg.get(&sref_c).await.unwrap().is_none());
    store.fail_next_put_after_commit();
    assert!(
        reg.create(desc("ambig-create", e1, false)).await.is_err(),
        "ambiguous create returns store error"
    );
    assert_eq!(
        reg.get(&sref_c).await.unwrap().unwrap().stream_epoch,
        e1,
        "ambiguous create must invalidate negative cache entry"
    );

    // Cancelled create after store commit: pause after PUT, populate a stale
    // absence in cache, drop the create future -> RAII guard invalidates it.
    let sref_drop = ts("cancel-create");
    let (committed, _release) = store.pause_next_create();
    {
        let mut fut = Box::pin(reg.create(desc("cancel-create", e1, false)));
        let poll_until_commit = async {
            futures_util::future::select(fut.as_mut(), Box::pin(committed.notified())).await;
        };
        poll_until_commit.await;
        reg.test_poison_cache_absent(&sref_drop);
        // Dropping `fut` here triggers `InvalidateOnDrop`.
    }
    assert_eq!(
        reg.get(&sref_drop).await.unwrap().unwrap().stream_epoch,
        e1,
        "cancelled create must invalidate stale absence on drop"
    );

    // Ambiguous mutate_incarnation: commit `sealed = true` with post-commit
    // transport error -> subsequent get() sees `sealed == true`.
    let sref_m = ts("ambig-mutate");
    reg.create(desc("ambig-mutate", e1, false)).await.unwrap();
    store.fail_next_put_after_commit();
    let err = reg
        .mutate_incarnation(&sref_m, e1, |d| {
            let mut next = d.to_persisted();
            next.sealed = true;
            crate::registry::Mutation::Write(next, ())
        })
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        crate::registry::MutationError::AmbiguousCompletion(_)
    ));
    assert!(
        reg.get(&sref_m).await.unwrap().unwrap().sealed,
        "ambiguous mutate_incarnation must invalidate cache"
    );
}

/// Regression test for `S-8`: `cached_unsplit_stream` tolerates a single 30 s
/// TTL expiry to avoid steady-state 304 churn, but must expire past its
/// bounded staleness cap (`10 * ttl`) so a non-owner cannot forward reads
/// indefinitely after a stream splits.
#[tokio::test(crate = "crate::test_rt")]
async fn cached_unsplit_stream_expires_past_staleness_cap() {
    let store = FailingGets::over(Arc::new(object_store::memory::InMemory::new()));
    let reg = Registry::new(store, &crate::tenant::CellId::new("test-cell").unwrap());
    let sref = ts("s8-ttl");
    reg.create(desc("s8-ttl", "00000000000000000000000000000031", false))
        .await
        .unwrap();
    reg.expire_cache_for_tests(&sref);
    assert!(
        reg.cached_unsplit_stream(&sref),
        "single TTL expiry still uses fast path"
    );
    for _ in 0..9 {
        reg.expire_cache_for_tests(&sref);
    }
    assert!(
        !reg.cached_unsplit_stream(&sref),
        "past 10x TTL cap, cached_unsplit_stream must stop skipping revalidation"
    );
}

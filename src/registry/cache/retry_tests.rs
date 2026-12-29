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

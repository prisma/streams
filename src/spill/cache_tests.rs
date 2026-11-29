//! The sealed-read caches' byte budget: least recently used out first, an
//! oversized value never kept, the gauges exact; and the consolidation
//! byte semaphore's size.
use super::cache::ByteLru;

#[test]
fn the_least_recently_used_leaves_first_within_the_budget() {
    // Each entry is charged 100 + 2 x 1 + 128 = 230.
    let lru: ByteLru<u32> = ByteLru::new(1_840);
    for i in 0..8u32 {
        lru.insert("a", u64::from(i), i, 100);
    }
    assert_eq!(lru.bytes(), 1_840);
    assert_eq!(lru.get("a", 0), Some(0), "touch 0: now the most recent");
    lru.insert("b", 0, 99, 100);
    assert_eq!(lru.bytes(), 1_840, "one value out for the new one");
    assert_eq!(lru.get("a", 1), None, "1 was the least recently used");
    assert_eq!(lru.get("a", 0), Some(0));
    assert_eq!(lru.get("b", 0), Some(99));
    lru.insert("b", 0, 7, 50);
    assert_eq!(
        (lru.get("b", 0), lru.bytes()),
        (Some(7), 1_790),
        "a replaced value's size is returned"
    );
    let j = lru.json();
    assert_eq!(j["evictions"], 1);
    assert_eq!(j["misses"], 1);
    assert_eq!(j["hits"], 4);
}

/// An entry is charged its value, its key twice and its slots, so a budget
/// bounds what the entries hold, however small the values.
#[test]
fn an_insert_charges_its_value_its_key_twice_and_its_slots() {
    let lru: ByteLru<u32> = ByteLru::new(8_000);
    lru.insert("path/to/object", 7, 1, 150);
    let charge = 150 + 2 * 14 + 128;
    assert_eq!(lru.bytes(), charge);
    assert_eq!(lru.charged("path/to/object", 7), Some(charge));
    assert_eq!(super::cache::ENTRY_OVERHEAD, 128);
}

/// By default a value over an eighth of the budget is not kept, the eighth
/// itself is.
#[test]
fn a_value_over_an_eighth_of_the_budget_is_not_kept() {
    let lru: ByteLru<u32> = ByteLru::new(800);
    lru.insert("a", 0, 1, 100);
    lru.insert("a", 1, 2, 101);
    assert_eq!(
        (lru.get("a", 0), lru.get("a", 1), lru.bytes()),
        (Some(1), None, 230)
    );
}

/// A cache keeps a value up to its largest item and not past it; the index
/// cache's largest item is half its budget.
#[test]
fn the_index_cache_keeps_a_footer_up_to_half_its_budget() {
    use super::cache::{INDEX_CACHE_BYTES, INDEX_CACHE_MAX_ITEM, index_cache};
    assert_eq!(INDEX_CACHE_MAX_ITEM, INDEX_CACHE_BYTES / 2);
    assert_eq!(index_cache().max_item(), INDEX_CACHE_MAX_ITEM);
    let lru: ByteLru<u32> = ByteLru::with_max_item(1_000, 500);
    lru.insert("a", 0, 0, 499);
    lru.insert("a", 1, 1, 500);
    lru.insert("a", 2, 2, 501);
    assert_eq!(
        [lru.charged("a", 1), lru.charged("a", 2)],
        [Some(630), None],
        "the older value left for the budget; the oversized one was never kept"
    );
}

/// The footer cliff is above the documented cell bound. A footer's decoded
/// entry measured 82 B (100,004 entries, 8,200,328 B), so LIMITS.md's 65,536
/// streams fit under the index cache's largest item; moving the cache, the
/// entry or the bound the wrong way fails here.
/// Past the largest item a read still works, fetching the footer whole
/// behind `footer_permit`, slowly.
#[test]
fn a_footer_of_the_documented_stream_bound_fits_the_index_cache() {
    use crate::spill::runindex::format::FooterEntry;
    const MEASURED_ENTRY_BYTES: u64 = 82;
    const _: () = assert!(size_of::<FooterEntry>() as u64 <= MEASURED_ENTRY_BYTES);
    const _: () = assert!(65_536 * MEASURED_ENTRY_BYTES <= super::cache::INDEX_CACHE_MAX_ITEM);
}

/// A touch makes its value the most recent: every value inserted before
/// it leaves first, the last insert before the touch included.
#[test]
fn a_touch_takes_a_newer_place_than_every_insert_before_it() {
    // Each entry is charged 100 + 2 x 1 + 128 = 230.
    let lru: ByteLru<u32> = ByteLru::new(1_840);
    for i in 0..8u32 {
        lru.insert("a", u64::from(i), i, 100);
    }
    assert_eq!(lru.get("a", 0), Some(0));
    for i in 8..15u32 {
        lru.insert("a", u64::from(i), i, 100);
    }
    assert_eq!(lru.get("a", 7), None, "7 left before the touched 0");
    assert_eq!((lru.get("a", 0), lru.get("a", 14)), (Some(0), Some(14)));
    assert_eq!(lru.bytes(), 1_840);
}

/// The process caches keep a value up to their item cap, and the debug
/// gauges name both budgets.
#[test]
fn the_process_caches_keep_their_largest_item_and_report_their_budgets() {
    use super::cache::{CHUNK_CACHE_BYTES, CHUNK_CACHE_MAX_ITEM, INDEX_CACHE_BYTES};
    let path = "cache-tests/the-process-caches-keep-their-largest-item";
    let big = bytes::Bytes::from(vec![7u8; 4]);
    super::cache::chunk_cache().insert(path, 0, big.clone(), CHUNK_CACHE_MAX_ITEM);
    assert_eq!(super::cache::chunk_cache().get(path, 0), Some(big));
    let j = super::cache::json();
    assert_eq!(j["chunk_cache"]["budget"], CHUNK_CACHE_BYTES);
    assert_eq!(j["index_cache"]["budget"], INDEX_CACHE_BYTES);
    assert_eq!(
        (CHUNK_CACHE_BYTES, INDEX_CACHE_BYTES),
        (8 << 20, 32 << 20),
        "the budgets the memory budget lines (spill::budget) add up"
    );
}

/// The consolidation semaphore holds one KiB permit per byte budgeted
/// (whatever other tests hold, never more than the budget is free).
#[test]
fn the_consolidation_semaphore_admits_at_most_its_byte_budget() {
    use super::budget::{CONSOLIDATION_BYTES, consolidation_permits};
    let budget = usize::try_from(CONSOLIDATION_BYTES / 1024).unwrap();
    assert_eq!(budget, 8192);
    assert!(consolidation_permits().available_permits() <= budget);
}

/// A deleted object's keys leave the cache (GATE-DECISION-s22-join-2026-11-20 Addendum 79): every
/// offset of that object, and nothing of another object, even one whose path it prefixes.
#[test]
fn a_deleted_objects_keys_leave_the_cache_and_no_other() {
    let lru: ByteLru<u32> = ByteLru::new(1 << 20);
    for offset in [0, 7, u64::MAX] {
        lru.insert("1:shards/00/hseg/a", offset, 1, 10);
    }
    lru.insert("1:shards/00/hseg/ab", 0, 2, 10);
    lru.insert("2:shards/00/hseg/a", 0, 3, 10);
    let before = lru.bytes();
    lru.evict_object("1:shards/00/hseg/a");
    let got = [
        lru.get("1:shards/00/hseg/a", 0),
        lru.get("1:shards/00/hseg/a", 7),
        lru.get("1:shards/00/hseg/a", u64::MAX),
        lru.get("1:shards/00/hseg/ab", 0),
        lru.get("2:shards/00/hseg/a", 0),
    ];
    assert_eq!(got, [None, None, None, Some(2), Some(3)]);
    let charged = 10 + 2 * "1:shards/00/hseg/a".len() as u64 + super::cache::ENTRY_OVERHEAD;
    assert_eq!(
        lru.bytes(),
        before - 3 * charged,
        "the evicted entries' charge is returned"
    );
}

/// A fill that meets different bytes under a key it holds is counted and the fresh bytes win
/// (Addendum 80); the same bytes again count nothing.
#[test]
fn a_fill_that_meets_different_bytes_is_counted_and_replaces_them() {
    let lru: ByteLru<u32> = ByteLru::new(1 << 20);
    lru.insert("1:p", 0, 5, 10);
    lru.insert("1:p", 0, 5, 10);
    assert_eq!(lru.conflicts(), 0, "the same bytes");
    lru.insert("1:p", 0, 6, 10);
    assert_eq!((lru.conflicts(), lru.get("1:p", 0)), (1, Some(6)));
    assert_eq!(lru.json()["conflicts"], 1);
}

/// An engine's scope is its own until it adopts its directory's: the adopted scope's keys are the
/// directory's, and two scopes never give one path the same key.
#[test]
fn an_engine_reads_under_its_own_scope_until_it_adopts_the_stores() {
    let (store, engine) = (
        super::cache::Scope::default(),
        super::cache::EngineScope::default(),
    );
    assert_ne!(engine.key("p"), store.key("p"));
    engine.adopt(store);
    assert_eq!(engine.key("p"), store.key("p"));
}

/// A deleted sealed object leaves both of the process's caches under the engine's scope
/// (`cache::evict_object`, Addendum 79), and the same path under another scope stays.
#[test]
fn a_deleted_object_leaves_both_process_caches_under_its_scope() {
    use super::cache::{EngineScope, IndexValue, chunk_cache, evict_object, index_cache};
    let (scope, other) = (EngineScope::default(), EngineScope::default());
    let path = "shards/00/hseg/evicted-by-scope";
    let footer = || IndexValue::Footer(std::sync::Arc::new(Vec::new()));
    for at in [&scope, &other] {
        index_cache().insert(&at.key(path), 0, footer(), 8);
        chunk_cache().insert(&at.key(path), 0, bytes::Bytes::from_static(b"chunk"), 5);
    }
    evict_object(&scope, path);
    let held = |at: &EngineScope| {
        (
            index_cache().get(&at.key(path), 0).is_some(),
            chunk_cache().get(&at.key(path), 0).is_some(),
        )
    };
    assert_eq!(
        (held(&scope), held(&other)),
        ((false, false), (true, true)),
        "the deleted object's keys leave the index and chunk caches under its scope only"
    );
}

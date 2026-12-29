//! The descriptor cache's retained tier: a stream whose hot slot was swept
//! or evicted revalidates against the store with the ETag it was last
//! served under, so an hourly-touched stream costs a 304, not a body.
#![cfg(test)]
use std::sync::Arc;

use crate::registry::Registry;
use crate::registry::tests::{CountingStore, desc, ts};

pub(super) const EPOCH: &str = "00000000000000000000000000000001";

fn rig() -> (Arc<Registry>, Arc<CountingStore>) {
    let store = Arc::new(CountingStore {
        inner: Arc::new(object_store::memory::InMemory::new()),
        gets: Default::default(),
        conditional: Default::default(),
        not_modified: Default::default(),
        puts: Default::default(),
        omit_etag: Default::default(),
        lose_put_reply: Default::default(),
    });
    let reg = Arc::new(Registry::new(
        store.clone(),
        &crate::tenant::CellId::new("test-cell").unwrap(),
    ));
    (reg, store)
}

/// (GETs, conditional GETs, 304s) the store has seen.
pub(super) trait Reads {
    fn reads(&self) -> (u64, u64, u64);
}

impl Reads for CountingStore {
    fn reads(&self) -> (u64, u64, u64) {
        use std::sync::atomic::Ordering::SeqCst;
        (
            self.gets.load(SeqCst),
            self.conditional.load(SeqCst),
            self.not_modified.load(SeqCst),
        )
    }
}

pub(super) fn delta(after: (u64, u64, u64), before: (u64, u64, u64)) -> (u64, u64, u64) {
    (after.0 - before.0, after.1 - before.1, after.2 - before.2)
}

/// Past the sweep floor, every slot expired and swept: the next touch of
/// the first stream sends one GET, conditional on the ETag its create was
/// served under, and the store answers 304; no body is read.
#[tokio::test(crate = "crate::test_rt")]
async fn a_swept_stream_revalidates_with_a_304_not_a_body() {
    let (reg, store) = rig();
    let names: Vec<String> = (0..5_000).map(|i| format!("r{i:05}")).collect();
    for name in &names {
        reg.create(desc(name, EPOCH, false)).await.unwrap();
    }
    for name in &names {
        reg.expire_cache_for_tests(&ts(name));
    }
    assert_eq!(reg.sweep_cache(), 5_000, "every expired slot swept");
    let before = store.reads();
    let got = reg.get(&ts(&names[0])).await.unwrap().expect("live");
    assert_eq!(got.stream_epoch, EPOCH);
    assert_eq!(
        delta(store.reads(), before),
        (1, 1, 1),
        "(GETs, conditional, 304s) of one touch after the sweep"
    );
}

/// Expire and sweep every slot of `names` out of the hot tier.
fn sweep_out(reg: &Registry, names: &[String]) {
    for name in names {
        reg.expire_cache_for_tests(&ts(name));
    }
    assert_eq!(reg.sweep_cache(), names.len(), "every expired slot swept");
}

pub(super) fn names(prefix: &str, n: usize) -> Vec<String> {
    (0..n).map(|i| format!("{prefix}{i:05}")).collect()
}

/// A write through this instance drops what was retained: the read after
/// it fetches the body unconditionally and sees the tombstone, never the
/// retained live descriptor.
#[tokio::test(crate = "crate::test_rt")]
async fn a_write_drops_the_retained_descriptor() {
    let (reg, store) = rig();
    let n = names("w", 2);
    for name in &n {
        reg.create(desc(name, EPOCH, false)).await.unwrap();
    }
    sweep_out(&reg, &n);
    let outcome = reg
        .mutate_incarnation(&ts(&n[0]), EPOCH, |d| {
            let mut next = d.to_persisted();
            next.deleted = true;
            crate::registry::Mutation::Write(next, ())
        })
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        crate::registry::MutationResult::Applied(())
    ));
    assert_eq!(
        reg.retained_for_tests().0,
        1,
        "only the untouched stream stays retained"
    );
    let before = store.reads();
    let got = reg.get(&ts(&n[0])).await.unwrap().expect("tombstone");
    assert!(got.deleted, "the read sees the delete");
    let after = delta(store.reads(), before);
    assert_eq!(after.2, 0, "no 304: {after:?}");
}

/// A write on another instance leaves this one's retained ETag stale: the
/// conditional GET is answered with the new body (200), and the read sees
/// the tombstone.
#[tokio::test(crate = "crate::test_rt")]
async fn another_instances_write_is_caught_by_the_etag() {
    let (reg, store) = rig();
    let other = Registry::new(
        store.clone(),
        &crate::tenant::CellId::new("test-cell").unwrap(),
    );
    let n = names("x", 1);
    reg.create(desc(&n[0], EPOCH, false)).await.unwrap();
    sweep_out(&reg, &n);
    let outcome = other
        .mutate_incarnation(&ts(&n[0]), EPOCH, |d| {
            let mut next = d.to_persisted();
            next.deleted = true;
            crate::registry::Mutation::Write(next, ())
        })
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        crate::registry::MutationResult::Applied(())
    ));
    let before = store.reads();
    let got = reg.get(&ts(&n[0])).await.unwrap().expect("tombstone");
    assert!(got.deleted, "the stale ETag fetched the tombstone");
    assert_eq!(
        delta(store.reads(), before),
        (1, 1, 0),
        "one conditional GET, no 304"
    );
}

/// A descriptor that is not ordinary (here: with a watch) is not retained:
/// its next read after the sweep is an unconditional GET.
#[tokio::test(crate = "crate::test_rt")]
async fn a_descriptor_with_watches_is_not_retained() {
    let (reg, store) = rig();
    let n = names("v", 1);
    let mut d = desc(&n[0], EPOCH, false);
    d.watch_definitions = vec![crate::registry::WatchDefinition {
        name: "w".into(),
        fields: vec!["/a".into()],
    }];
    reg.create(d).await.unwrap();
    sweep_out(&reg, &n);
    let before = store.reads();
    assert!(reg.get(&ts(&n[0])).await.unwrap().is_some());
    assert_eq!(
        delta(store.reads(), before),
        (1, 0, 0),
        "an unconditional GET"
    );
}

/// The retained key is the project and the name: another project's stream
/// of the same name finds nothing retained (its read is unconditional and
/// answers absence).
#[tokio::test(crate = "crate::test_rt")]
async fn another_projects_stream_of_the_same_name_finds_nothing_retained() {
    let (reg, store) = rig();
    let n = names("p", 1);
    reg.create(desc(&n[0], EPOCH, false)).await.unwrap();
    sweep_out(&reg, &n);
    let other = crate::tenant::TenantStreamRef::new(
        crate::tenant::ProjectId::new("proj-other").unwrap(),
        crate::tenant::CanonicalStreamName::new(&n[0]).unwrap(),
    );
    let before = store.reads();
    assert!(reg.get(&other).await.unwrap().is_none(), "absent there");
    assert_eq!(
        delta(store.reads(), before),
        (1, 0, 0),
        "an unconditional GET"
    );
}

/// Every field an ordinary descriptor carries survives the compaction
/// byte for byte (as its JSON), the production shapes packed and other
/// text kept as it came; the ETag too.
#[test]
fn the_compaction_round_trips_every_field() {
    use base64::Engine;
    let sref = ts("rt");
    let mut base = desc("rt", EPOCH, false);
    base.key_fingerprint = crate::crypto::hex(&[7u8; 16]);
    base.watch_sig_key = Some(base64::engine::general_purpose::STANDARD.encode([9u8; 32]));
    base.expires_at_ms = Some(99);
    base.ttl_secs = Some(3600);
    base.seal_gen_counter = 5;
    let mut odd = base.clone();
    odd.key_fingerprint = "fp".into();
    odd.watch_sig_key = Some("wsk-1".into());
    odd.content_type = "text/plain; charset=utf-8".into();
    let mut tomb = base.clone();
    tomb.deleted = true;
    tomb.parent_ref_pending = true;
    tomb.logical_close_ms = Some(123);
    let mut sealed = base.clone();
    sealed.sealed = true;
    sealed.seal_op = Some("op-9".into());
    let mut soft = base.clone();
    soft.soft_deleted = true;
    for d in [base, odd, tomb, sealed, soft] {
        for etag in [
            "0123456789abcdef0123456789abcdef",
            "\"0123456789abcdef0123456789abcdef\"",
            "17",
            "W/\"weak\"",
        ] {
            let (back, tag) = super::retained::round_trip(&d, etag, &sref).expect("ordinary");
            assert_eq!(
                serde_json::to_value(&back).unwrap(),
                serde_json::to_value(&d).unwrap()
            );
            assert_eq!(tag, etag);
        }
    }
}

/// A production-shaped ordinary entry (hex epoch and fingerprint, quoted MD5
/// ETag) is charged 86 bytes, and one with a TTL its side-table row too.
#[test]
fn an_ordinary_entry_is_charged_86_bytes_and_one_with_a_ttl_180() {
    let etag = "\"0123456789abcdef0123456789abcdef\"";
    let mut d = desc("sz", EPOCH, false);
    d.key_fingerprint = crate::crypto::hex(&[7u8; 16]);
    assert_eq!(super::retained::charged(&d, etag), 86);
    d.ttl_secs = Some(3600);
    d.expires_at_ms = Some(1_790_000_003_600);
    assert_eq!(super::retained::charged(&d, etag), 180);
}

/// Past its budget the tier sheds the least recently kept entries first:
/// with room for about 100 entries, of 400 swept out in order the first
/// ones are gone (an unconditional GET) and the last ones still revalidate
/// (a 304). (The in-memory store's ETags are not hex, so none goes to disk.)
#[tokio::test(crate = "crate::test_rt")]
async fn past_its_budget_the_tier_sheds_the_least_recently_kept() {
    let (reg, store) = rig();
    reg.retain_budget_for_tests(100 * one());
    let n = names("b", 400);
    for name in &n {
        reg.create(desc(name, EPOCH, false)).await.unwrap();
    }
    for name in &n {
        reg.expire_cache_for_tests(&ts(name));
        reg.sweep_cache();
    }
    let held = reg.retained_for_tests();
    assert!(held.0 > 0 && held.0 <= 100, "entries {held:?}");
    assert!(held.1 <= 100 * one(), "bytes {held:?}");
    let before = store.reads();
    assert!(reg.get(&ts(&n[0])).await.unwrap().is_some());
    assert_eq!(
        delta(store.reads(), before),
        (1, 0, 0),
        "the oldest was shed"
    );
    let before = store.reads();
    assert!(reg.get(&ts(&n[399])).await.unwrap().is_some());
    assert_eq!(
        delta(store.reads(), before),
        (1, 1, 1),
        "the newest revalidates"
    );
}

/// Sized at boot (`REGISTRY_RETAIN_MB`, `Registry::set_retain_budget`), the
/// tier sheds its least recently kept entries down to the new budget: of
/// 400 kept, a budget of about 50 entries keeps at most 50, and the newest
/// still revalidates with a 304 while the oldest pays a GET.
#[tokio::test(crate = "crate::test_rt")]
async fn a_lower_retain_budget_sheds_the_least_recently_kept() {
    let (reg, store) = rig();
    let n = names("s", 400);
    for name in &n {
        reg.create(desc(name, EPOCH, false)).await.unwrap();
    }
    for name in &n {
        reg.expire_cache_for_tests(&ts(name));
        reg.sweep_cache();
    }
    assert_eq!(
        reg.retained_for_tests().0,
        400,
        "all kept under the default budget"
    );
    assert!(reg.retained_bytes() > 0, "the gauge reads the tier");
    assert_eq!(reg.retained_bytes(), reg.retained_for_tests().1);
    reg.set_retain_budget(50 * one());
    assert_eq!(reg.retain_budget(), 50 * one());
    let held = reg.retained_for_tests();
    assert!(held.0 > 0 && held.0 <= 50, "entries {held:?}");
    let before = store.reads();
    assert!(reg.get(&ts(&n[399])).await.unwrap().is_some());
    assert_eq!(
        delta(store.reads(), before),
        (1, 1, 1),
        "the newest revalidates"
    );
    let before = store.reads();
    assert!(reg.get(&ts(&n[0])).await.unwrap().is_some());
    assert_eq!(
        delta(store.reads(), before),
        (1, 0, 0),
        "the oldest was shed"
    );

    // trim_retained(0) frees all remaining entries, prunes interned strings, and shrinks capacity.
    let remaining = reg.retained_bytes();
    assert!(remaining > 0);
    let freed = reg.trim_retained(0);
    assert_eq!(freed, remaining);
    assert_eq!(reg.retained_bytes(), 0);
    assert_eq!(reg.cache.slots().retained.table_capacity(), (0, 0));
}

/// An entry is charged exactly: its slot, and with a field the slot does not
/// hold its side-table row, the box of its rare fields and each string's heap
/// rounded up to 8. The production shapes (hex fingerprint, quoted hex ETag)
/// carry neither.
#[test]
fn an_entry_is_charged_exactly_its_slot_its_row_and_its_strings() {
    let mut d = desc("ex", EPOCH, false);
    d.key_fingerprint = crate::crypto::hex(&[7u8; 16]);
    let quoted = "\"0123456789abcdef0123456789abcdef\"";
    assert_eq!(super::retained::charged(&d, quoted), one(), "packed shapes");
    d.key_fingerprint = "f".repeat(17);
    d.watch_sig_key = Some("w".repeat(3));
    d.seal_op = Some("s".repeat(33));
    // 9 -> 16, 17 -> 24, 3 -> 8, 33 -> 40.
    assert_eq!(
        super::retained::charged(&d, "W/\"weak1\""),
        one() + super::retained::extra_charge(true) + 16 + 24 + 8 + 40,
        "raw strings"
    );
}

/// A verifier that decodes as base64 but not to 32 bytes is kept as its
/// text, and so is uppercase hex: both round-trip exactly.
#[test]
fn a_short_verifier_and_uppercase_hex_round_trip_as_text() {
    use base64::Engine;
    let sref = ts("odd");
    let mut d = desc("odd", EPOCH, false);
    d.watch_sig_key = Some(base64::engine::general_purpose::STANDARD.encode([9u8; 31]));
    d.key_fingerprint = "0123456789ABCDEF0123456789ABCDEF".into();
    let (back, _) = super::retained::round_trip(&d, "\"0123456789ABCDEF0123456789ABCDEF\"", &sref)
        .expect("ordinary");
    assert_eq!(
        serde_json::to_value(&back).unwrap(),
        serde_json::to_value(&d).unwrap()
    );
}

fn held(name: &str) -> crate::registry::CachedDesc {
    let mut d = desc(name, EPOCH, false);
    d.key_fingerprint = crate::crypto::hex(&[7u8; 16]);
    crate::registry::CachedDesc {
        desc: Some(crate::registry::StreamDesc::try_from(d).unwrap()),
        at: std::time::Instant::now(),
        etag: Some("\"0123456789abcdef0123456789abcdef\"".into()),
    }
}

/// One entry's charge (every `held` entry is charged the same).
pub(super) fn one() -> usize {
    86
}

/// The tier's byte ledger is exact through a keep, a keep that replaces,
/// a take, a forget, and a budget met exactly (nothing shed at it).
#[test]
fn the_ledger_is_exact_through_keep_replace_take_forget_and_an_exact_budget() {
    let mut tier = super::retained::Retained::ram_only(4 * one());
    tier.keep(&ts("a"), &held("a"));
    assert_eq!((tier.len(), tier.bytes()), (1, one()), "kept");
    tier.keep(&ts("a"), &held("a"));
    assert_eq!((tier.len(), tier.bytes()), (1, one()), "replaced");
    assert!(tier.take(&ts("a")).is_some());
    assert_eq!((tier.len(), tier.bytes()), (0, 0), "taken");
    tier.keep(&ts("a"), &held("a"));
    tier.forget(&ts("a"));
    assert_eq!((tier.len(), tier.bytes()), (0, 0), "forgotten");
    for name in ["a", "b", "c", "d"] {
        tier.keep(&ts(name), &held(name));
    }
    assert_eq!((tier.len(), tier.bytes()), (4, 4 * one()), "at the budget");
    tier.set_budget(4 * one());
    assert_eq!(tier.len(), 4, "a budget met exactly sheds nothing");
}

/// Over budget a keep sheds the least recently kept entry alone, from a queue
/// of the oldest sixteenth one pass finds: of 64 kept against room for 48 the
/// 16 oldest go one at a time, and the tier stays full.
#[test]
fn a_keep_over_budget_sheds_the_oldest_from_a_queue_of_the_oldest_sixteenth() {
    let mut tier = super::retained::Retained::ram_only(48 * one());
    let names: Vec<String> = names("k", 64);
    for (i, name) in names.iter().enumerate() {
        tier.keep(&ts(name), &held(name));
        let kept = i + 1;
        assert_eq!(
            (tier.len(), tier.bytes()),
            (kept.min(48), kept.min(48) * one()),
            "after {kept} keeps"
        );
        // Each pass finds three (a sixteenth of 48); the keep takes one.
        let queued = [2, 1, 0][kept.saturating_sub(49) % 3];
        assert_eq!(
            tier.shed_queue_len(),
            if kept > 48 { queued } else { 0 },
            "queued after {kept} keeps"
        );
    }
    assert!(
        tier.take(&ts(&names[15])).is_none(),
        "sixteenth oldest shed"
    );
    assert!(tier.take(&ts(&names[16])).is_some(), "seventeenth kept");
}

/// An entry the queue names that was forgotten, or kept again in its old
/// slot, since the pass is not what is shed: the next oldest goes.
#[test]
fn the_shed_queue_passes_over_an_entry_taken_or_kept_again_since() {
    let mut tier = super::retained::Retained::ram_only(64 * one());
    let names: Vec<String> = names("q", 70);
    for name in &names[..65] {
        tier.keep(&ts(name), &held(name));
    }
    assert_eq!((tier.len(), tier.shed_queue_len()), (64, 3), "0 shed");
    tier.forget(&ts(&names[1]));
    tier.keep(&ts(&names[2]), &held(&names[2]));
    tier.keep(&ts(&names[65]), &held(&names[65]));
    assert_eq!((tier.len(), tier.shed_queue_len()), (64, 3), "full again");
    tier.keep(&ts(&names[66]), &held(&names[66]));
    assert_eq!((tier.len(), tier.shed_queue_len()), (64, 0));
    assert!(tier.take(&ts(&names[3])).is_none(), "the next oldest shed");
    for kept in [2, 4, 64, 65, 66] {
        assert!(tier.take(&ts(&names[kept])).is_some(), "{kept} kept");
    }
}

/// The keep counter wraps, and the oldest is still what is shed.
#[test]
fn the_oldest_is_shed_across_the_keep_counters_wrap() {
    let mut tier = super::retained::Retained::ram_only(4 * one());
    tier.set_kept_for_tests(u32::MAX - 2);
    let names: Vec<String> = names("w", 6);
    for name in &names {
        tier.keep(&ts(name), &held(name));
    }
    let held: Vec<bool> = names
        .iter()
        .map(|name| tier.take(&ts(name)).is_some())
        .collect();
    assert_eq!(held, [false, false, true, true, true, true]);
}

/// A lower budget sheds, oldest first, until it is met: 16 entries
/// against room for 5 leave exactly 5, the newest.
#[test]
fn a_lower_budget_sheds_down_to_exactly_the_budget() {
    let mut tier = super::retained::Retained::ram_only(64 * one());
    let names: Vec<String> = names("l", 16);
    for name in &names {
        tier.keep(&ts(name), &held(name));
    }
    tier.set_budget(5 * one());
    assert_eq!((tier.len(), tier.bytes()), (5, 5 * one()));
    assert!(tier.take(&ts(&names[10])).is_none(), "older shed");
    assert!(tier.take(&ts(&names[11])).is_some(), "the newest five kept");
}

/// The hex form round-trips every byte value: a fingerprint and an ETag of
/// each 16-byte run of 0..=255 are packed (no heap) and come back exactly.
#[test]
fn hex_fingerprints_and_etags_round_trip_every_byte_value() {
    let sref = ts("hx");
    let bytes: Vec<u8> = (0..=255).collect();
    for run in bytes.chunks(16) {
        let mut d = desc("hx", EPOCH, false);
        d.key_fingerprint = crate::crypto::hex(run);
        let etag = format!("\"{}\"", crate::crypto::hex(run));
        assert_eq!(super::retained::charged(&d, &etag), one(), "packed: {etag}");
        let (back, tag) = super::retained::round_trip(&d, &etag, &sref).expect("ordinary");
        assert_eq!(back.key_fingerprint, d.key_fingerprint);
        assert_eq!(tag, etag);
    }
}

#[test]
fn trim_and_shrink_sheds_to_target_prunes_interned_and_shrinks_capacity() {
    let mut tier = super::retained::Retained::ram_only(64 * one());
    for name in names("tr", 32) {
        tier.keep(&ts(&name), &held(&name));
    }
    let full_bytes = tier.bytes();
    assert_eq!(tier.trim_and_shrink(full_bytes), 0, "at target sheds 0");
    assert_eq!(tier.len(), 32);

    let (cap_before, interned_before) = tier.table_capacity();
    assert!(interned_before >= 1);

    let target = 8 * one();
    let freed = tier.trim_and_shrink(target);
    assert_eq!(freed, full_bytes - tier.bytes());
    assert!(tier.bytes() <= target);
    assert!(tier.len() <= 8 && tier.len() > 0);
    assert_eq!((cap_before, tier.table_capacity().0), (32, 8), "slots");
    assert_eq!(tier.shed_queue_len(), 0, "the queue names packed slots");
    for i in 0..32 {
        let name = format!("tr{i:05}");
        let kept = tier.take(&ts(&name)).is_some();
        assert_eq!(kept, i >= 24, "{name}: the newest eight");
        if kept {
            tier.keep(&ts(&name), &held(&name));
        }
    }

    let remaining = tier.bytes();
    assert_eq!(tier.trim_and_shrink(0), remaining);
    assert_eq!((tier.len(), tier.bytes()), (0, 0));
    let (cap_zero, interned_zero) = tier.table_capacity();
    assert_eq!(cap_zero, 0);
    assert_eq!(interned_zero, 0);
}

#[test]
fn content_type_interning_releases_reuses_and_falls_back_past_cap() {
    let mut tier = super::retained::Retained::ram_only(1 << 20);
    let make = |name: &str, ct: &str| {
        let mut d = desc(name, EPOCH, false);
        d.content_type = ct.into();
        d.key_fingerprint = crate::crypto::hex(&[7u8; 16]);
        crate::registry::CachedDesc {
            desc: Some(crate::registry::StreamDesc::try_from(d).unwrap()),
            at: std::time::Instant::now(),
            etag: Some("\"0123456789abcdef0123456789abcdef\"".into()),
        }
    };
    tier.keep(&ts("a"), &make("a", "text/plain"));
    tier.keep(&ts("b"), &make("b", "application/json"));
    assert_eq!(tier.table_capacity().1, 2);
    tier.keep(&ts("d"), &make("d", "application/json"));
    assert_eq!(
        tier.table_capacity().1,
        2,
        "identical content type deduplicates"
    );
    tier.forget(&ts("a"));
    assert_eq!(tier.table_capacity().1, 1);
    tier.keep(&ts("c"), &make("c", "text/csv"));
    assert_eq!(tier.table_capacity().1, 2);
    assert_eq!(tier.content_type_slots_len(), 2, "reused freed slot 0");
    tier.keep(&ts("c"), &make("c", "application/json"));
    assert_eq!(
        tier.table_capacity().1,
        1,
        "replacing entry releases old slot and deduplicates into existing slot"
    );
    tier.keep(&ts("e"), &make("e", "text/xml"));
    assert_eq!(tier.table_capacity().1, 2);
    assert_eq!(tier.content_type_slots_len(), 2);
    tier.forget(&ts("b"));
    assert_eq!(
        tier.table_capacity().1,
        2,
        "releasing one of three shared refs must keep the interned slot alive"
    );
    let (_, d_desc) = tier.take(&ts("d")).expect("d still retained");
    assert_eq!(d_desc.content_type, "application/json");
    tier.forget(&ts("c"));
    assert_eq!(tier.table_capacity().1, 1);
    assert_eq!(
        tier.content_type_slots_len(),
        2,
        "trailing None before prune"
    );
    tier.trim_and_shrink(tier.bytes());
    assert_eq!(tier.table_capacity().1, 1);
    assert_eq!(
        tier.content_type_slots_len(),
        1,
        "prune popped trailing None"
    );

    // Fill past MAX_INTERNED_CONTENT_TYPES (1024) so the 1025th falls back to Extra.
    let mut overflow = super::retained::Retained::ram_only(16 << 20);
    for i in 0..1024 {
        let name = format!("ct-{i}");
        let ct = format!("application/x-ct-{i}");
        overflow.keep(&ts(&name), &make(&name, &ct));
    }
    assert_eq!(overflow.table_capacity().1, 1024);
    let before = overflow.bytes();
    let over_ct = "application/x-ct-1024";
    overflow.keep(&ts("ct-1024"), &make("ct-1024", over_ct));
    let expected_extra = super::retained::extra_charge(true) + over_ct.len().next_multiple_of(8);
    assert_eq!(
        overflow.bytes() - before,
        one() + expected_extra,
        "overflow raw_content_type charges exact Extra + string heap"
    );
    let (_, got) = overflow.take(&ts("ct-1024")).expect("overflow entry");
    assert_eq!(got.content_type, over_ct);
    assert_eq!(overflow.table_capacity().1, 1024);

    // Freeing one slot at the 1,024 cap allows the next distinct content type
    // to reuse that slot inline without spilling to Extra.
    overflow.forget(&ts("ct-0"));
    assert_eq!(overflow.table_capacity().1, 1023);
    let before_reuse = overflow.bytes();
    overflow.keep(&ts("ct-reused"), &make("ct-reused", "application/x-reused"));
    assert_eq!(overflow.table_capacity().1, 1024);
    assert_eq!(
        overflow.bytes() - before_reuse,
        one(),
        "reused slot carries no Extra allocation"
    );
}

#[test]
fn each_rare_field_alone_is_held_and_round_trips() {
    let base = || {
        let mut d = desc("ext", EPOCH, false);
        d.key_fingerprint = crate::crypto::hex(&[7u8; 16]);
        d
    };
    let canonical_etag = "\"0123456789abcdef0123456789abcdef\"";
    let check = |d: crate::registry::PersistedDescriptor, etag: &str, label: &str| {
        let sref = ts("ext");
        let charge = super::retained::charged(&d, etag);
        assert!(
            charge >= one() + super::retained::extra_charge(true),
            "{label}: expected Extra charge, got {charge}"
        );
        let (back, back_etag) = super::retained::round_trip(&d, etag, &sref).expect(label);
        assert_eq!(back_etag, etag, "{label}: etag");
        assert_eq!(
            serde_json::to_value(&back).unwrap(),
            serde_json::to_value(&d).unwrap(),
            "{label}: round trip"
        );
    };
    check(base(), "W/\"weak-only\"", "raw_etag");
    let mut d = base();
    d.key_fingerprint = "non-hex-fp".into();
    check(d, canonical_etag, "raw_key_fp");
    let mut d = base();
    d.watch_sig_key = Some("a watch's verifier".into());
    check(d, canonical_etag, "watch_sig_key");
    let mut d = base();
    d.seal_op = Some("op-1".into());
    check(d, canonical_etag, "seal_op");
    let mut d = base();
    d.logical_close_ms = Some(789_012);
    check(d, canonical_etag, "logical_close_ms");
    let mut d = base();
    d.ttl_secs = Some(u64::from(u32::MAX) + 1);
    check(d, canonical_etag, "ttl_secs past u32");
    let mut d = base();
    d.seal_gen_counter = 3;
    check(d, canonical_etag, "seal_gen_counter");
}

/// Every expiry, and every TTL up to `u32::MAX` seconds, alone or together,
/// round-trips (zero and the bounds included) in one side-table row. One
/// second more goes to the box of rare fields, whichever expiry goes with it.
#[test]
fn a_ttl_round_trips_in_its_row_up_to_u32_max_seconds_and_past_it_on_the_heap() {
    let sref = ts("ttl");
    let etag = "\"0123456789abcdef0123456789abcdef\"";
    let inline = u64::from(u32::MAX);
    for expires_at_ms in [None, Some(0), Some(-1), Some(123_456), Some(i64::MAX)] {
        for ttl_secs in [
            None,
            Some(0),
            Some(60),
            Some(inline),
            Some(inline + 1),
            Some(u64::MAX),
        ] {
            let mut d = desc("ttl", EPOCH, false);
            d.key_fingerprint = crate::crypto::hex(&[7u8; 16]);
            d.expires_at_ms = expires_at_ms;
            d.ttl_secs = ttl_secs;
            let extra = match (expires_at_ms, ttl_secs) {
                (None, None) => 0,
                (_, ttl) => super::retained::extra_charge(ttl.is_some_and(|secs| secs > inline)),
            };
            assert_eq!(
                super::retained::charged(&d, etag),
                one() + extra,
                "charge of {ttl_secs:?} expiring at {expires_at_ms:?}"
            );
            let (back, _) = super::retained::round_trip(&d, etag, &sref).expect("ordinary");
            assert_eq!(
                (back.ttl_secs, back.expires_at_ms),
                (ttl_secs, expires_at_ms)
            );
        }
    }
}

/// A full tier's memory is its budget: ordinary entries pack at 86 bytes
/// each, spread over the buckets, and what the tier allocates for them never
/// passes the budget, before a trim gives its slots back or after.
#[test]
fn a_full_tier_packs_86_bytes_an_entry_and_allocates_no_more_than_its_budget() {
    const BUDGET: usize = 1 << 20;
    let full = BUDGET / one();
    let mut tier = super::retained::Retained::ram_only(BUDGET);
    let names = names("f", 13_000);
    for name in &names {
        tier.keep(&ts(name), &held(name));
    }
    assert_eq!(
        (tier.len(), tier.footprint().min(BUDGET)),
        (full, tier.footprint()),
        "(entries, allocated bytes) of a full 1 MiB tier"
    );
    assert_eq!(tier.table_capacity().0, full, "reserved once, exactly");
    // About 3,890 of the 4,096 buckets hold the 12,192 entries.
    assert!(tier.buckets_used() > 3_500, "{}", tier.buckets_used());
    tier.trim_and_shrink(BUDGET / 2);
    assert_eq!((tier.len(), tier.table_capacity().0), (full / 2, full / 2));
    for name in &names {
        tier.keep(&ts(name), &held(name));
    }
    assert_eq!((tier.len(), tier.table_capacity().0), (full, full));
    assert!(tier.footprint() <= BUDGET, "{}", tier.footprint());
}

/// The shared cell's 62 MiB holds 755,950 ordinary entries in 262,144 buckets,
/// and their slots, links, heads and queue fit it, as they do any budget from
/// a page on; a budget past 4 GiB counts for 4 GiB.
#[test]
fn a_budgets_slots_links_heads_and_queue_fit_it() {
    let sized = super::retained::Retained::sized_for;
    assert_eq!(sized(62 << 20), (755_950, 262_144));
    for budget in (4 << 10..64 << 20).step_by(99_991) {
        let (slots, buckets) = sized(budget);
        let tables = slots * 84 + buckets * 4 + slots / 16 * 8;
        assert!(tables <= budget, "{tables} bytes for {budget}");
    }
    let unbounded = super::retained::Retained::new(usize::MAX);
    assert_eq!(unbounded.budget(), 4 << 30);
}

/// The side table holds a row for an entry with a TTL and for no other, and
/// gives back what those entries left.
#[test]
fn the_side_table_holds_only_entries_with_extras_and_shrinks_after_them() {
    let ttl = |name: &str| {
        let mut d = desc(name, EPOCH, false);
        d.key_fingerprint = crate::crypto::hex(&[7u8; 16]);
        d.ttl_secs = Some(60);
        crate::registry::CachedDesc {
            desc: Some(crate::registry::StreamDesc::try_from(d).unwrap()),
            ..held(name)
        }
    };
    let mut tier =
        super::retained::Retained::ram_only(100 * (one() + super::retained::extra_charge(false)));
    let names: Vec<String> = names("t", 400);
    for name in &names[..100] {
        tier.keep(&ts(name), &ttl(name));
    }
    assert_eq!((tier.len(), tier.extras().0), (100, 100));
    assert_eq!(tier.shed_queue_len(), 0, "the budget is met exactly");
    let (_, back) = tier.take(&ts(&names[50])).expect("kept");
    assert_eq!(back.ttl_secs, Some(60));
    assert_eq!(tier.extras().0, 99);
    for name in &names[100..] {
        tier.keep(&ts(name), &held(name));
    }
    assert_eq!(tier.extras(), (0, 0), "(rows, capacity)");
    assert_eq!(tier.len(), 100 * 180 / 86);
}

/// What the budget sheds is on disk as it was kept, once, unless a field of it
/// is rare; a forget reaches it there.
#[test]
fn what_the_budget_sheds_is_taken_from_disk_unless_it_is_rare() {
    let mut tier = super::retained::Retained::new(4 * one());
    let names = names("d", 40);
    for (i, name) in names.iter().enumerate() {
        let mut d = held(name).desc.unwrap().to_persisted();
        d.created_ms = i64::try_from(i).unwrap();
        d.content_type = format!("text/{}", i % 3);
        d.seal_gen_counter = u64::from(i == 7);
        tier.keep(
            &ts(name),
            &crate::registry::CachedDesc {
                desc: Some(crate::registry::StreamDesc::try_from(d).unwrap()),
                ..held(name)
            },
        );
    }
    assert_eq!((tier.len(), tier.bytes()), (4, 4 * one()));
    tier.forget(&ts(&names[8]));
    for (i, name) in names.iter().enumerate() {
        let back = tier.take(&ts(name));
        assert_eq!(back.is_some(), i != 7 && i != 8, "{name}");
        if let Some((etag, d)) = back {
            assert_eq!(etag, "\"0123456789abcdef0123456789abcdef\"");
            assert_eq!(d.created_ms, i64::try_from(i).unwrap());
            assert_eq!(d.content_type, format!("text/{}", i % 3));
        }
        assert!(tier.take(&ts(name)).is_none(), "{name} taken once");
    }
    assert_eq!(tier.table_capacity().1, 0, "no content type held");
}

/// Both a partial trim past 16,384 entries and a trim to zero spill every
/// shed non-rare entry to disk while freeing all RAM tables.
#[test]
fn a_trim_spills_every_shed_entry_to_disk_including_zero() {
    let count = 16_384 + 200;
    let names = names("sp", count);
    let mut tier = super::retained::Retained::new((count + 4) * one());
    let mut ttl_desc = desc(&names[0], EPOCH, false);
    ttl_desc.key_fingerprint = crate::crypto::hex(&[7u8; 16]);
    ttl_desc.ttl_secs = Some(120);
    let ttl_held = crate::registry::CachedDesc {
        desc: Some(crate::registry::StreamDesc::try_from(ttl_desc).unwrap()),
        ..held(&names[0])
    };
    tier.keep(&ts(&names[0]), &ttl_held);
    for name in &names[1..] {
        tier.keep(&ts(name), &held(name));
    }
    let freed_partial = tier.trim_and_shrink(100 * one());
    assert!(freed_partial >= (count - 100) * one());
    assert_eq!(tier.len(), 100);
    let (_, first_desc) = tier.take(&ts(&names[0])).expect("oldest ttl entry spilled");
    assert_eq!(
        first_desc.ttl_secs,
        Some(120),
        "partial spill preserves ttl"
    );
    let kept: Vec<usize> = (1..count)
        .filter(|&i| tier.take(&ts(&names[i])).is_some())
        .collect();
    assert_eq!(
        kept.len(),
        count - 1,
        "partial trim must spill all shed entries to disk"
    );
    for name in &names[..10] {
        tier.keep(&ts(name), &held(name));
    }
    let freed_zero = tier.trim_and_shrink(0);
    assert_eq!(freed_zero, 10 * one());
    assert_eq!(tier.bytes(), 0);
    assert_eq!(tier.table_capacity(), (0, 0));
    let survived_zero = names[..10]
        .iter()
        .filter(|name| tier.take(&ts(name)).is_some())
        .count();
    assert_eq!(survived_zero, 10, "trim(0) must spill all entries to disk");

    // Trimming when already at or below target opens no disk file.
    let mut fresh = super::retained::Retained::new(4 * one());
    assert_eq!(fresh.trim_and_shrink(0), 0);
    assert!(!fresh.disk_opened(), "empty trim(0) opens no disk file");
    fresh.keep(&ts("no-spill"), &held("no-spill"));
    assert_eq!(fresh.trim_and_shrink(one()), 0);
    assert_eq!(fresh.trim_and_shrink(2 * one()), 0);
    assert!(
        !fresh.disk_opened(),
        "no-op partial trim opens no disk file"
    );
}

/// `trim_retained_async(0)` empties the RAM tier and spills non-rare entries to
/// `DiskRetained` off-lock so they remain retrievable from the disk tier.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn trim_retained_async_spills_off_lock_to_disk() {
    let (reg, _store) = rig();
    let names = names("as", 32);
    for name in &names {
        reg.cache.slots().retained.keep(&ts(name), &held(name));
    }
    let before = reg.retained_bytes();
    assert_eq!(before, 32 * one());
    let freed = reg.trim_retained_async(0).await;
    assert_eq!((freed, reg.retained_bytes()), (before, 0));
    assert_eq!(reg.cache.slots().retained.table_capacity(), (0, 0));
    let mut slots = reg.cache.slots();
    let recovered = names
        .iter()
        .filter(|name| slots.retained.take(&ts(name)).is_some())
        .count();
    assert_eq!(recovered, 32);
}

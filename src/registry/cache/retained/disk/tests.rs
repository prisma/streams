#![cfg(test)]
//! The disk tier's buckets: what a record holds comes back as it was put, a
//! full bucket gives up what never came back, and a disk that tears, alters,
//! refuses or loses a bucket costs what was in it and nothing else.
use std::os::unix::fs::{FileExt, MetadataExt};

use super::super::{EXPIRES_AT_SET, Entry, Extra, HAS_EXTRA, Rare, SEALED, Slot80, TTL_INLINE_SET};
use super::{BUCKET_BYTES, BUCKETS, DiskRetained, MAX_CONTENT_TYPES};

const JSON: &str = "application/json";

fn disk() -> DiskRetained {
    DiskRetained::open().expect("a temp directory")
}

/// The `n`th route of a bucket.
fn route(bucket: u16, n: u8) -> [u8; 16] {
    let mut route = [n; 16];
    route[..2].copy_from_slice(&bucket.to_be_bytes());
    route
}

fn entry(route: [u8; 16]) -> Entry {
    Entry {
        slot: Slot80 {
            route,
            etag: [1; 16],
            epoch: [2; 16],
            key_fingerprint: [3; 16],
            created_ms: 4,
            touched: 5,
            content_type: 6,
            flags: SEALED,
        },
        extra: None,
    }
}

impl DiskRetained {
    fn keep(&self, route: [u8; 16]) {
        self.put(&entry(route), JSON);
    }

    fn holds(&self, route: [u8; 16]) -> bool {
        self.bucket(&route)
            .is_some_and(|bucket| bucket.holds(&route).is_some())
    }

    /// Which of the first `n` routes of bucket 9 are held.
    fn held(&self, n: u8) -> Vec<u8> {
        (0..n).filter(|&i| self.holds(route(9, i))).collect()
    }

    /// Take the `n`th route of bucket 9 and put it back.
    fn cycle(&self, n: u8) {
        assert!(self.take(&route(9, n)).is_some(), "{n} held");
        self.keep(route(9, n));
    }
}

/// A disk whose bucket 9 is full: routes 0 to 46, in order.
fn full() -> DiskRetained {
    let disk = disk();
    for n in 0..47 {
        disk.keep(route(9, n));
    }
    assert_eq!(disk.held(60), (0..47).collect::<Vec<u8>>());
    disk
}

fn all_but(gone: &[u8], n: u8) -> Vec<u8> {
    (0..n).filter(|i| !gone.contains(i)).collect()
}

#[test]
fn a_record_gives_back_every_field_once() {
    let disk = disk();
    let slot = |n: u8| Slot80 {
        route: route(9, n),
        etag: [n + 1; 16],
        epoch: [n + 2; 16],
        key_fingerprint: [n + 3; 16],
        created_ms: i64::MIN + i64::from(n),
        touched: 7,
        content_type: 700,
        flags: SEALED,
    };
    let ttl = |expires_at_ms, ttl_secs| Extra {
        expires_at_ms,
        ttl_secs,
        rare: None,
    };
    let with = |flags, extra| (flags | HAS_EXTRA, Some(extra));
    let kinds = [
        (SEALED, None),
        with(EXPIRES_AT_SET, ttl(i64::MAX, 0)),
        with(TTL_INLINE_SET, ttl(0, u32::MAX)),
        with(EXPIRES_AT_SET | TTL_INLINE_SET, ttl(-1, 60)),
    ];
    for (n, (flags, extra)) in (0..).zip(kinds) {
        let slot = Slot80 { flags, ..slot(n) };
        let text = ["text/plain", JSON][usize::from(n % 2)];
        let ttl = extra.as_ref().map(|e| (e.expires_at_ms, e.ttl_secs));
        disk.put(&Entry { slot, extra }, text);
        let (back, content_type) = disk.take(&slot.route).expect("kept");
        assert_eq!(&*content_type, text);
        assert_eq!(
            (back.slot.route, back.slot.etag, back.slot.epoch),
            (slot.route, slot.etag, slot.epoch)
        );
        assert_eq!(
            (
                back.slot.key_fingerprint,
                back.slot.created_ms,
                back.slot.flags
            ),
            (slot.key_fingerprint, slot.created_ms, flags)
        );
        assert_eq!(back.extra.map(|e| (e.expires_at_ms, e.ttl_secs)), ttl);
        assert!(disk.take(&slot.route).is_none(), "taken once");
    }
}

/// The file has no name, belongs to the process alone, and takes no block
/// until a bucket is written: then one bucket's.
#[test]
fn the_file_is_unlinked_private_and_sparse() {
    let dir = std::env::temp_dir().join(format!(
        "streams-disk-tier-{}",
        crate::crypto::hex(&rand::random::<[u8; 8]>())
    ));
    assert!(DiskRetained::open_in(&dir).is_err(), "no such directory");
    std::fs::create_dir(&dir).unwrap();
    let disk = DiskRetained::open_in(&dir).unwrap();
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0, "unlinked");
    std::fs::remove_dir(&dir).unwrap();
    let meta = disk.file.metadata().unwrap();
    assert_eq!((meta.len(), meta.mode() & 0o777), (256 << 20, 0o600));
    disk.keep(route(9, 0));
    disk.keep(route(u16::MAX, 0));
    disk.file.sync_all().unwrap();
    let on_disk = disk.file.metadata().unwrap().blocks() * 512;
    assert!(on_disk < 64 << 20, "{on_disk} bytes for two buckets");
    assert!(disk.holds(route(9, 0)) && disk.holds(route(u16::MAX, 0)));
    assert!(!disk.holds(route(0, 0)) && !disk.holds(route(8, 0)));
}

/// A full bucket gives up its records in the order they were put.
#[test]
fn a_full_bucket_gives_up_its_records_in_turn() {
    let disk = full();
    for n in 47..100 {
        disk.keep(route(9, n));
        let gone: Vec<u8> = (0..=n - 47).collect();
        assert_eq!(disk.held(n + 1), all_but(&gone, n + 1), "{n} put");
    }
}

/// An entry taken and put back is passed over once: the clock takes its mark,
/// and gives it up the next time round. Coming back twice leaves a mark too.
#[test]
fn an_entry_that_came_back_outlives_one_round_of_the_clock() {
    let disk = full();
    disk.cycle(0);
    disk.cycle(2);
    disk.cycle(2);
    disk.keep(route(9, 47));
    assert_eq!(disk.held(48), all_but(&[1], 48));
    disk.keep(route(9, 48));
    assert_eq!(disk.held(49), all_but(&[1, 3], 49));
    // 4 to 46 go in turn, and then 0, whose mark is gone.
    for n in 49..92 {
        disk.keep(route(9, n));
    }
    assert!(disk.holds(route(9, 0)) && disk.holds(route(9, 2)));
    disk.keep(route(9, 92));
    assert!(!disk.holds(route(9, 0)) && disk.holds(route(9, 2)));
}

/// When every entry came back, the clock takes every mark and gives up the
/// one it started at, and then the one after it.
#[test]
fn a_bucket_of_entries_that_all_came_back_gives_them_up_in_turn() {
    let disk = full();
    for n in 0..47 {
        disk.cycle(n);
    }
    disk.keep(route(9, 47));
    assert_eq!(disk.held(48), all_but(&[0], 48));
    disk.keep(route(9, 48));
    assert_eq!(disk.held(49), all_but(&[0, 1], 49));
}

/// A new entry leaves the record of one taken alone while there is another
/// empty, so the one taken comes back marked; the last empty record is
/// taken whoever's it was, and its mark does not pass on.
#[test]
fn a_new_entry_takes_the_record_of_one_taken_last() {
    let disk = disk();
    for n in 0..46 {
        disk.keep(route(9, n));
    }
    assert!(disk.take(&route(9, 0)).is_some());
    disk.keep(route(9, 46));
    disk.keep(route(9, 0));
    disk.keep(route(9, 47));
    assert_eq!(disk.held(48), all_but(&[1], 48), "0 came back marked");

    let disk = full();
    for n in 0..3 {
        disk.cycle(n);
    }
    assert!(disk.take(&route(9, 2)).is_some());
    disk.keep(route(9, 47));
    assert_eq!(disk.held(48), all_but(&[2], 48));
    disk.keep(route(9, 48));
    assert_eq!(disk.held(49), all_but(&[2, 47], 49), "47 is not marked");
}

/// A record forgotten is gone with its mark, and no other's.
#[test]
fn a_forgotten_entry_leaves_no_mark() {
    let disk = full();
    for n in 0..4 {
        disk.cycle(n);
    }
    disk.forget(&route(9, 2));
    disk.forget(&route(9, 2));
    assert_eq!(disk.held(47), all_but(&[2], 47));
    disk.keep(route(9, 2));
    disk.keep(route(9, 47));
    assert_eq!(disk.held(48), all_but(&[2], 48), "2 went unmarked");
    disk.keep(route(9, 48));
    assert_eq!(disk.held(49), all_but(&[2, 4], 49), "3 kept its mark");
}

/// Putting an entry its bucket still holds replaces it.
#[test]
fn a_put_replaces_the_entry_of_its_route() {
    let disk = full();
    let mut newer = entry(route(9, 5));
    newer.slot.created_ms = 99;
    disk.put(&newer, JSON);
    assert_eq!(disk.held(47).len(), 47);
    let (back, _) = disk.take(&route(9, 5)).unwrap();
    assert_eq!(back.slot.created_ms, 99);
    assert!(!disk.holds(route(9, 5)));
}

/// A bucket whose magic, CRC, header or records are not what was written
/// reads as empty, and the next entry put there is held.
#[test]
fn an_altered_bucket_is_empty_and_heals() {
    let last = HEADER_AND_FIRST_RECORD - 1;
    for byte in [0, 4, 8, 16, 24, 40, last, BUCKET_BYTES - 1] {
        let disk = disk();
        disk.keep(route(9, 0));
        disk.keep(route(10, 0));
        let at = (9 * BUCKET_BYTES + byte) as u64;
        let mut was = [0];
        disk.file.read_exact_at(&mut was, at).unwrap();
        disk.file.write_all_at(&[was[0] ^ 1], at).unwrap();
        assert!(disk.take(&route(9, 0)).is_none(), "byte {byte} altered");
        disk.forget(&route(9, 0));
        disk.keep(route(9, 1));
        assert!(!disk.holds(route(9, 0)) && disk.holds(route(9, 1)));
        assert!(disk.holds(route(10, 0)), "its neighbour is whole");
    }
}

const HEADER_AND_FIRST_RECORD: usize = super::HEADER + super::RECORD;

/// A disk that does not write (full, or failing) keeps nothing, and one that
/// does not read finds nothing; neither is an error to the caller.
#[test]
fn a_disk_that_refuses_a_write_or_a_read_holds_nothing() {
    let path = std::env::temp_dir().join(format!(
        "streams-disk-tier-ro-{}",
        crate::crypto::hex(&rand::random::<[u8; 8]>())
    ));
    let writable = std::fs::File::create(&path).unwrap();
    writable.set_len((BUCKETS * BUCKET_BYTES) as u64).unwrap();
    let refusing = DiskRetained::over(std::fs::File::open(&path).unwrap());
    std::fs::remove_file(&path).unwrap();
    refusing.keep(route(9, 0));
    refusing.forget(&route(9, 0));
    assert!(refusing.take(&route(9, 0)).is_none(), "refused the write");

    let disk = disk();
    disk.keep(route(9, 0));
    disk.file.set_len(9 * BUCKET_BYTES as u64 + 100).unwrap();
    assert!(disk.take(&route(9, 0)).is_none(), "a short read");
    disk.keep(route(9, 1));
    disk.forget(&route(9, 1));
    assert!(disk.take(&route(9, 1)).is_none());
}

/// An entry with a rare field is not kept: a record has no room for it, and
/// without it the descriptor would come back changed.
#[test]
fn an_entry_with_a_rare_field_is_not_kept() {
    let disk = disk();
    let mut rare = entry(route(9, 0));
    rare.slot.flags |= HAS_EXTRA;
    rare.extra = Some(Extra {
        expires_at_ms: 0,
        ttl_secs: 0,
        rare: Some(Box::new(Rare {
            seal_gen_counter: 1,
            ..Rare::default()
        })),
    });
    disk.put(&rare, JSON);
    assert!(!disk.holds(route(9, 0)));
}

/// The file names 1,024 content types of at most 128 bytes, each for good.
#[test]
fn the_file_names_a_bounded_set_of_content_types() {
    let disk = disk();
    let put = |bucket: u16, text: &str| {
        disk.put(&entry(route(bucket, 0)), text);
        disk.take(&route(bucket, 0)).map(|(_, text)| text)
    };
    let longest = "x".repeat(128);
    assert_eq!(put(0, &longest).as_deref(), Some(&*longest));
    assert_eq!(put(1, &"x".repeat(129)), None);
    let named = |i: usize| format!("text/{i}");
    for i in 1..MAX_CONTENT_TYPES {
        disk.put(&entry(route(0, 1)), &named(i));
    }
    assert_eq!(put(2, "text/one-more"), None);
    for i in [1, MAX_CONTENT_TYPES - 1] {
        assert_eq!(put(3, &named(i)).as_deref(), Some(&*named(i)));
    }
}

/// Eight threads that put into one bucket at once lose none of its entries,
/// nor of eight more buckets under the same lock.
#[test]
fn threads_in_one_bucket_lose_no_entry() {
    let disk = disk();
    let put_five = |thread: u8| {
        for n in 0..5 {
            disk.keep(route(9, thread * 5 + n));
            disk.keep(route(9 + 64 * u16::from(thread + 1), n));
        }
    };
    std::thread::scope(|scope| {
        for thread in 0..8 {
            scope.spawn(move || put_five(thread));
        }
    });
    assert_eq!(disk.held(47), (0..40).collect::<Vec<u8>>());
    for thread in 0..8u16 {
        for n in 0..5 {
            assert!(disk.holds(route(9 + 64 * (thread + 1), n)));
        }
    }
}

/// `put_batch` groups entries across buckets, preserves TTL extras, and drops
/// vacant, rare, or unmapped-content-type slots without corrupting neighbors.
#[test]
fn put_batch_groups_buckets_preserves_extras_and_skips_unspillable_slots() {
    use std::collections::HashMap;
    let disk = disk();
    let cts: Vec<Option<Box<str>>> = vec![Some(JSON.into()), None, Some("text/plain".into())];
    let mut extras = HashMap::new();
    let mut s_plain = entry(route(9, 1)).slot;
    s_plain.content_type = 0;
    let mut s_ttl = entry(route(9, 2)).slot;
    s_ttl.content_type = 2;
    s_ttl.flags |= HAS_EXTRA | EXPIRES_AT_SET | TTL_INLINE_SET;
    extras.insert(
        s_ttl.route,
        Extra {
            expires_at_ms: 99_000,
            ttl_secs: 60,
            rare: None,
        },
    );
    let mut s_other_bucket = entry(route(20, 0)).slot;
    s_other_bucket.content_type = 0;
    let mut s_vacant = entry(route(9, 3)).slot;
    s_vacant.content_type = 0;
    s_vacant.flags = super::super::VACANT;
    let mut s_rare = entry(route(9, 4)).slot;
    s_rare.content_type = 0;
    s_rare.flags |= HAS_EXTRA;
    extras.insert(
        s_rare.route,
        Extra {
            expires_at_ms: 0,
            ttl_secs: 0,
            rare: Some(Box::new(Rare {
                seal_gen_counter: 1,
                ..Rare::default()
            })),
        },
    );
    let mut s_bad_ct = entry(route(9, 5)).slot;
    s_bad_ct.content_type = 1;
    disk.put_batch(
        vec![s_other_bucket, s_vacant, s_ttl, s_rare, s_bad_ct, s_plain],
        &extras,
        &cts,
    );
    let (plain, ct) = disk.take(&s_plain.route).expect("plain spilled");
    assert_eq!((&*ct, plain.extra.is_none()), (JSON, true));
    let (ttl, ct) = disk.take(&s_ttl.route).expect("ttl spilled");
    let extra = ttl.extra.expect("ttl extra");
    assert_eq!(
        (&*ct, extra.expires_at_ms, extra.ttl_secs),
        ("text/plain", 99_000, 60)
    );
    assert!(disk.take(&s_other_bucket.route).is_some(), "other bucket");
    assert!(disk.take(&s_vacant.route).is_none(), "vacant skipped");
    assert!(disk.take(&s_rare.route).is_none(), "rare skipped");
    assert!(disk.take(&s_bad_ct.route).is_none(), "unmapped ct skipped");
}

#[tokio::test]
async fn put_batch_async_groups_multiple_buckets_without_cross_contaminating() {
    use std::collections::HashMap;
    let disk = disk();
    let cts: Vec<Option<Box<str>>> = vec![Some(JSON.into())];
    let extras = HashMap::new();
    let mk = |b: u16, n: u8| {
        let mut s = entry(route(b, n)).slot;
        s.content_type = 0;
        s
    };
    let (a, b, c) = (mk(20, 0), mk(9, 1), mk(9, 2));
    disk.put_batch_async(vec![a, b, c], &extras, &cts).await;
    assert!(disk.take(&a.route).is_some(), "bucket 20 spilled");
    assert!(disk.take(&b.route).is_some(), "bucket 9 first spilled");
    assert!(disk.take(&c.route).is_some(), "bucket 9 second spilled");
}

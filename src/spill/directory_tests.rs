//! The seal directory's rows: round trips with every key-summary shape, the
//! pinned bytes, and refusal of every malformed row.
#![cfg(test)]
use bytes::Bytes;

use super::directory::row::{decode_row, encode_row};
use super::directory::{
    DirEntry, Directory, KeySummary, MAX_SUMMARY_KEYS, directory_key, fingerprint,
    parse_directory_key,
};
use super::object::{ChunkInput, ObjectId, encode};
use super::test_pages::keyed_page;

const OBJECT: ObjectId = ObjectId {
    home: 2,
    epoch: 3,
    seq: 9,
};

/// A chunk of `hash` from `first` with one record per routing key in `keys`.
fn chunk(hash: [u8; 16], first: u64, keys: &[String]) -> ChunkInput {
    let pages: Vec<(u64, Bytes)> = keys
        .iter()
        .enumerate()
        .map(|(i, key)| keyed_page(&hash, key, first + i as u64, &[b"r".to_vec()], 7))
        .collect();
    ChunkInput {
        hash,
        first,
        max_ts: 7,
        pages,
    }
}

fn keys(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("k{}", i % 20)).collect()
}

#[test]
fn a_row_round_trips_every_key_summary_shape() {
    let inputs = [
        chunk([1; 16], 0, &keys(1)),
        chunk([2; 16], 40, &keys(MAX_SUMMARY_KEYS)),
        chunk([3; 16], 7, &keys(MAX_SUMMARY_KEYS + 1)),
        chunk([4; 16], 0, &[String::new(), "a".into(), String::new()]),
    ];
    let object = encode(&inputs).unwrap();
    let summaries: Vec<KeySummary> = inputs.iter().map(|c| KeySummary::of(c).unwrap()).collect();
    assert!(matches!(&summaries[0], KeySummary::Keys(k) if k.len() == 1));
    assert!(matches!(&summaries[1], KeySummary::Keys(k) if k.len() == MAX_SUMMARY_KEYS));
    assert!(matches!(&summaries[2], KeySummary::Bloom(b) if b.len() == (17 * 10usize).div_ceil(8)));
    assert!(matches!(&summaries[3], KeySummary::Keys(k) if k.len() == 2));
    let pairs: Vec<_> = object.chunks.iter().zip(&summaries).collect();
    let row = encode_row(&pairs);
    let decoded = decode_row(OBJECT, &row).unwrap();
    for ((hash, entry), ((chunk, keys), input)) in decoded.iter().zip(pairs.iter().zip(&inputs)) {
        assert_eq!(*hash, input.hash);
        assert_eq!(*entry, DirEntry::of(OBJECT, chunk, (*keys).clone()));
    }
    assert!(summaries[3].may_hold("") && summaries[3].may_hold("a"));
    assert!(!summaries[3].may_hold("b"), "a key the chunk does not hold");
    for key in keys(MAX_SUMMARY_KEYS + 1) {
        assert!(
            summaries[2].may_hold(&key),
            "a bloom never refuses a key it holds: {key}"
        );
    }
    let mut directory = Directory::default();
    for (hash, entry) in decoded {
        directory.insert(hash, entry);
    }
    assert_eq!((directory.entries(), directory.streams()), (4, 4));
    assert_eq!(directory.from(&[2; 16], 45, 8).len(), 1);
    assert!(
        directory.from(&[2; 16], 56, 8).is_empty(),
        "past the chunk's last"
    );
}

#[test]
fn the_row_and_key_bytes_are_pinned() {
    assert_eq!(
        crate::crypto::hex(&directory_key(OBJECT)),
        concat!(
            "ffffffffffffffffffffffffffffffff",
            "4b",
            "00000002",
            "0000000000000003",
            "0000000000000009"
        )
    );
    assert_eq!(parse_directory_key(&directory_key(OBJECT)), Some(OBJECT));
    assert_eq!(
        fingerprint(""),
        u64::from_be_bytes(
            crate::crypto::RoutingKeyHash::of("").0[..8]
                .try_into()
                .unwrap()
        )
    );
    let input = chunk([1; 16], 5, &["lane".into()]);
    let object = encode(std::slice::from_ref(&input)).unwrap();
    let summary = KeySummary::of(&input).unwrap();
    let row = encode_row(&[(&object.chunks[0], &summary)]);
    let len = object.chunks[0].entry.len;
    let mut expected = vec![1, 1];
    expected.extend_from_slice(&[1; 16]);
    expected.extend_from_slice(&[5, 0]);
    crate::crypto_page::put_varint(&mut expected, u64::from(len));
    expected.push(1);
    crate::crypto_page::put_varint(&mut expected, u64::try_from(input.max_ts).unwrap());
    expected.push(1);
    expected.extend_from_slice(&fingerprint("lane").to_be_bytes());
    expected.push(0);
    assert_eq!(
        row, expected,
        "ver, 1 chunk, hash, first, span, len, pages, max_ts, 1 key, no anchor"
    );
}

#[test]
fn every_malformed_row_is_refused() {
    let input = chunk([1; 16], 0, &keys(3));
    let object = encode(std::slice::from_ref(&input)).unwrap();
    let row = encode_row(&[(&object.chunks[0], &KeySummary::of(&input).unwrap())]);
    for end in 0..row.len() {
        assert!(
            decode_row(OBJECT, &row[..end]).is_none(),
            "a {end}-byte prefix"
        );
    }
    let mut trailing = row.clone();
    trailing.push(0);
    assert!(decode_row(OBJECT, &trailing).is_none());
    let mut version = row.clone();
    version[0] = 2;
    assert!(decode_row(OBJECT, &version).is_none());
    // The key count sits after hash (16), first, span, len (2 B), pages and max_ts (1 B).
    let at = 2 + 16 + 1 + 1 + 2 + 1 + 1;
    let mut too_many = row.clone();
    too_many[at] = u8::try_from(MAX_SUMMARY_KEYS + 1).unwrap();
    assert!(
        decode_row(OBJECT, &too_many).is_none(),
        "more keys than a summary names"
    );
    let mut unsorted = row;
    let (a, b) = (at + 1, at + 9);
    let first: [u8; 8] = unsorted[a..a + 8].try_into().unwrap();
    unsorted.copy_within(b..b + 8, a);
    unsorted[b..b + 8].copy_from_slice(&first);
    assert!(decode_row(OBJECT, &unsorted).is_none(), "unsorted keys");
}

#[test]
fn a_bloom_is_capped_and_its_false_positive_rate_is_about_one_percent() {
    let many: Vec<String> = (0..5_000).map(|i| format!("key-{i}")).collect();
    let pages: Vec<(u64, Bytes)> = many
        .iter()
        .enumerate()
        .map(|(i, key)| keyed_page(&[9; 16], key, i as u64, &[b"r".to_vec()], 7))
        .collect();
    let input = ChunkInput {
        hash: [9; 16],
        first: 0,
        max_ts: 7,
        pages,
    };
    let KeySummary::Bloom(bloom) = KeySummary::of(&input).unwrap() else {
        panic!("a bloom above the cap");
    };
    assert_eq!(bloom.len(), super::directory::MAX_BLOOM_BYTES, "capped");
    let summary = KeySummary::Bloom(bloom);
    assert!(
        many.iter().all(|key| summary.may_hold(key)),
        "no false negative"
    );
    let some: Vec<String> = (0..20).map(|i| format!("key-{i}")).collect();
    let pages: Vec<(u64, Bytes)> = some
        .iter()
        .enumerate()
        .map(|(i, key)| keyed_page(&[9; 16], key, i as u64, &[b"r".to_vec()], 7))
        .collect();
    let summary = KeySummary::of(&ChunkInput {
        hash: [9; 16],
        first: 0,
        max_ts: 7,
        pages,
    })
    .unwrap();
    let false_positives = (0..10_000)
        .filter(|i| summary.may_hold(&format!("other-{i}")))
        .count();
    assert!(
        false_positives < 300,
        "about 1% at 10 bits per key: {false_positives} of 10,000"
    );
}

/// The directory's memory gauge is what its streams hold through inserts,
/// a re-insert of the same chunk, a removal and a removal that names another
/// object (which removes nothing); a bloom entry counts its bloom.
#[test]
fn the_memory_gauge_is_the_sum_of_the_entries_through_inserts_and_removals() {
    let inputs = [
        chunk([1; 16], 0, &keys(1)),
        chunk([2; 16], 0, &keys(MAX_SUMMARY_KEYS + 1)),
    ];
    let object = encode(&inputs).unwrap();
    let entries: Vec<DirEntry> = object
        .chunks
        .iter()
        .zip(&inputs)
        .map(|(c, input)| DirEntry::of(OBJECT, c, KeySummary::of(input).unwrap()))
        .collect();
    let mut directory = Directory::default();
    let sum = |d: &Directory| d.recounted_bytes();
    directory.insert([1; 16], entries[0].clone());
    let one = directory.bytes();
    assert!(one > 0);
    directory.insert([2; 16], entries[1].clone());
    assert_eq!(directory.bytes(), sum(&directory));
    assert!(
        super::directory::process_bytes() >= directory.bytes(),
        "the process gauge counts this directory"
    );
    assert!(
        directory.bytes() - one > one,
        "the bloom entry counts its bloom"
    );
    directory.insert([2; 16], entries[1].clone());
    assert_eq!(
        (directory.entries(), directory.bytes()),
        (2, sum(&directory)),
        "a re-insert replaces"
    );
    directory.remove(
        &[2; 16],
        entries[1].last,
        ObjectId {
            home: 0,
            epoch: 3,
            seq: 10,
        },
    );
    assert_eq!(
        directory.entries(),
        2,
        "a removal naming another object removes nothing"
    );
    directory.remove(&[2; 16], entries[1].last, OBJECT);
    assert_eq!((directory.entries(), directory.bytes()), (1, one));
    directory.remove(&[1; 16], entries[0].last, OBJECT);
    assert_eq!((directory.entries(), directory.bytes()), (0, 0));
}

/// One stream's memory is its slot and capacity, eight bytes per summary key
/// or one per bloom byte, and its anchors.
#[test]
fn an_entrys_memory_counts_its_summary_and_anchors_exactly() {
    use super::object::Anchor;
    let entry = |keys, anchors| DirEntry {
        object: OBJECT,
        chunk_off: 0,
        chunk_len: 0,
        first: 0,
        last: 9,
        page_count: 1,
        max_ts_ms: 0,
        keys,
        anchors: vec![
            Anchor {
                page: 1,
                offset: 1,
                byte: 1,
            };
            anchors
        ],
    };
    let base = usize::try_from(super::directory::stream_charge(1)).unwrap();
    let memory = |e: DirEntry| {
        let mut d = Directory::default();
        d.insert([7; 16], e);
        usize::try_from(d.bytes()).unwrap()
    };
    assert_eq!(
        memory(entry(KeySummary::Keys(vec![1, 2, 3]), 2)),
        base + 3 * 8 + 2 * size_of::<Anchor>()
    );
    assert_eq!(memory(entry(KeySummary::Bloom(vec![0; 64]), 0)), base + 64);
}

/// One tiny entry, as a seal of one record makes.
fn tiny(last: u64) -> DirEntry {
    DirEntry {
        object: OBJECT,
        chunk_off: 0,
        chunk_len: 0,
        first: last,
        last,
        page_count: 1,
        max_ts_ms: 0,
        keys: KeySummary::Keys(vec![1]),
        anchors: Vec::new(),
    }
}

/// A stream is charged what it allocates: its map slot, its entries' capacity
/// and each entry's own heap, exactly, through a capacity's growth and until
/// its last entry leaves.
#[test]
fn a_stream_is_charged_its_slot_its_capacity_and_its_entries_heap() {
    use super::directory::{entry_own_heap, stream_charge};
    // A slot is its 16-byte key, its 24-byte `Vec` header and a control byte.
    let entry = size_of::<DirEntry>() as u64;
    assert_eq!(
        [stream_charge(0), stream_charge(1), stream_charge(4)],
        [41, 41 + entry, 41 + 4 * entry]
    );
    let mut d = Directory::default();
    let own = entry_own_heap(&tiny(0), None);
    assert_eq!(own, 8, "one summary key");
    d.insert([1; 16], tiny(0));
    assert_eq!(d.bytes(), stream_charge(1) + own, "one entry");
    d.insert([1; 16], tiny(1));
    assert_eq!(d.bytes(), stream_charge(2) + 2 * own, "two entries");
    d.insert([1; 16], tiny(2));
    assert_eq!(d.bytes(), stream_charge(4) + 3 * own, "three, capacity 4");
    d.insert([1; 16], tiny(1));
    assert_eq!(
        d.bytes(),
        stream_charge(4) + 3 * own,
        "a re-insert replaces"
    );
    d.remove(&[1; 16], 1, OBJECT);
    assert_eq!(d.bytes(), stream_charge(4) + 2 * own, "capacity is kept");
    d.remove(&[1; 16], 0, OBJECT);
    d.remove(&[1; 16], 2, OBJECT);
    assert_eq!((d.entries(), d.streams(), d.bytes()), (0, 0, 0));
}

/// A stream's chunks read in order of (last offset, object) wherever they
/// were inserted, from an offset, at most `max`.
#[test]
fn a_streams_entries_read_by_last_offset_and_object() {
    let mut d = Directory::default();
    let hash = [2; 16];
    for last in [5, 1, 9, 3] {
        d.insert(hash, tiny(last));
    }
    let mut other = tiny(5);
    other.object = ObjectId {
        home: 0,
        epoch: 3,
        seq: 8,
    };
    d.insert(hash, other);
    let lasts = |d: &Directory, from, max| -> Vec<(u64, u64)> {
        d.from(&hash, from, max)
            .iter()
            .map(|e| (e.last, e.object.seq))
            .collect()
    };
    assert_eq!(lasts(&d, 0, 9), [(1, 9), (3, 9), (5, 8), (5, 9), (9, 9)]);
    assert_eq!(
        lasts(&d, 3, 2),
        [(3, 9), (5, 8)],
        "from includes an entry ending there"
    );
    assert_eq!(lasts(&d, 4, 9), [(5, 8), (5, 9), (9, 9)]);
    assert_eq!(lasts(&d, 10, 9), []);
    d.remove(&hash, 5, OBJECT);
    assert_eq!(
        lasts(&d, 5, 9),
        [(5, 8), (9, 9)],
        "only that object's entry left"
    );
    assert!(d.from(&[9; 16], 0, 9).is_empty(), "an unknown stream");
}

/// 10,000 single-chunk streams, the shape a population of tiny streams seals:
/// charged under 200 B each, and the charge within 1.5x of what the allocator
/// holds (a BTreeMap per stream was a 1.5 KiB leaf node charged 116 B).
#[test]
fn single_chunk_streams_are_charged_what_they_allocate() {
    let mut d = Directory::default();
    let before = crate::test_alloc::live_bytes();
    for n in 0..10_000u64 {
        let mut hash = [0u8; 16];
        hash[..8].copy_from_slice(&n.to_le_bytes());
        d.insert(hash, tiny(0));
    }
    let held = u64::try_from(crate::test_alloc::live_bytes() - before).unwrap();
    assert!(d.bytes() <= 10_000 * 200, "charged {} B", d.bytes());
    assert!(
        held * 2 <= d.bytes() * 3,
        "the allocator holds {held} B against a charge of {} B",
        d.bytes()
    );
}

/// A row a split copied keeps each kept chunk's offset (K-SPLIT-DECISION-2026-11-09): of a row of
/// two chunks, the second stream's entry read into its own range alone starts where the first
/// chunk ends, not at 0 as a row re-encoded without the first would say.
#[test]
fn a_row_decoded_into_a_range_keeps_each_kept_chunks_offset() {
    use crate::keyspace::range::Range;
    use crate::spill::directory::split::decode_row_in_range;
    let (low, high) = ([0x10; 16], [0x90; 16]);
    let inputs = [chunk(low, 0, &["x".into()]), chunk(high, 0, &["y".into()])];
    let object = encode(&inputs).unwrap();
    let summaries: Vec<_> = inputs.iter().map(|c| KeySummary::of(c).unwrap()).collect();
    let row = super::directory::encode_row(&[
        (&object.chunks[0], &summaries[0]),
        (&object.chunks[1], &summaries[1]),
    ]);
    let kept = decode_row_in_range(OBJECT, &row, Range::of("1")).unwrap();
    let first_len = u64::from(object.chunks[0].entry.len);
    let got: Vec<_> = kept
        .iter()
        .map(|(h, e)| (*h, e.chunk_off, e.chunk_len))
        .collect();
    assert_eq!(got, [(high, first_len, object.chunks[1].entry.len)]);
    assert_eq!(
        decode_row_in_range(OBJECT, &row, Range::ALL).unwrap().len(),
        2
    );
    assert!(decode_row_in_range(OBJECT, &row[..row.len() - 1], Range::ALL).is_none());
}

/// Every writer encodes a chunk's `i64` timestamp, so `decode_row` refuses any
/// `max_ts_ms` past `i64::MAX` (nightly `seal_directory` fuzz defect, 2026-11-27).
#[test]
fn a_row_whose_max_ts_no_chunk_can_carry_is_refused() {
    use crate::crypto_page::put_varint;
    let build = |max_ts_ms: u64| {
        let mut raw = vec![1u8]; // VERSION
        put_varint(&mut raw, 1); // 1 chunk
        raw.extend_from_slice(&[7u8; 16]); // hash
        put_varint(&mut raw, 0); // first
        put_varint(&mut raw, 0); // last - first
        put_varint(&mut raw, 16); // len
        put_varint(&mut raw, 1); // page_count
        put_varint(&mut raw, max_ts_ms);
        put_varint(&mut raw, 1); // 1 summary key
        raw.extend_from_slice(&1u64.to_be_bytes());
        put_varint(&mut raw, 0); // 0 anchors
        raw
    };
    let ok = decode_row(OBJECT, &build(i64::MAX as u64)).expect("i64::MAX is a valid chunk time");
    assert_eq!(ok[0].1.max_ts_ms, i64::MAX as u64);
    assert!(
        decode_row(OBJECT, &build((i64::MAX as u64) + 1)).is_none(),
        "one past i64::MAX"
    );
    assert!(
        decode_row(OBJECT, &build(u64::MAX)).is_none(),
        "u64::MAX cannot be a chunk time"
    );
}

#[test]
fn layout_nine_seeds_are_packed_only_for_mixed_chunks() {
    let inputs = [
        chunk([1; 16], 0, &[String::new(); 1]),
        chunk([2; 16], 0, &["same".into(), "same".into()]),
        chunk([3; 16], 0, &keys(20)),
    ];
    let object = encode(&inputs).unwrap();
    use crate::spill::postings::{self, Summary};
    let sums: Vec<_> = inputs.iter().map(|c| Summary::of(c).unwrap()).collect();
    let pairs: Vec<_> = object.chunks.iter().zip(&sums).collect();
    let row = Bytes::from(postings::encode(&pairs));
    assert_eq!(row.first(), Some(&9), "layout 9 directory envelope");
    let rows = postings::decode(OBJECT, &row).unwrap();
    assert_eq!(rows[0].1.seed.bytes().len(), 0);
    assert_eq!(rows[1].1.seed.bytes().len(), 0);
    let mixed = &rows[2].1;
    assert!(mixed.seed.bytes().len() <= 8 * 20);
    let pages: Vec<_> = mixed.seed.pages(mixed).collect();
    assert_eq!(pages.len(), 20);
    assert_eq!(pages[19].first, 19);
    assert_ne!(pages[0].fp, postings::seed::fingerprint(&[4; 16], "k0"));
    let mut corrupt = row.to_vec();
    let at = corrupt.len() - 6;
    corrupt[at] ^= 1;
    assert!(postings::decode(OBJECT, &Bytes::from(corrupt)).is_none());
}

#[test]
fn directory_seed_heap_accounting_and_replace_guards() {
    use super::directory::entry_own_heap;
    use super::object::{CHUNK_CRC_LEN, CHUNK_HEADER_LEN, DIR_ENTRY_LEN};
    use super::postings::Seeded;
    use super::postings::seed::Seed;

    let make_entry = |chunk_off: u64, chunk_len: u32| DirEntry {
        object: OBJECT,
        chunk_off,
        chunk_len,
        first: 0,
        last: 0,
        page_count: 1,
        max_ts_ms: 0,
        keys: KeySummary::Keys(vec![1, 2]),
        anchors: Vec::new(),
    };
    let make_seed = |e: &DirEntry, pad_byte_len: u32| {
        let mut raw = vec![1, 2, 3, 4, 5];
        crate::crypto_page::put_varint(&mut raw, 1);
        crate::crypto_page::put_varint(&mut raw, u64::from(pad_byte_len));
        Seed::checked(Bytes::from(raw), e).unwrap()
    };
    let base_len = u32::try_from(CHUNK_HEADER_LEN + DIR_ENTRY_LEN + CHUNK_CRC_LEN).unwrap();
    let e1 = make_entry(100, base_len + 10);
    let e2 = make_entry(100, base_len + 200);
    let s1 = make_seed(&e1, 10); // 7 bytes
    let s2 = make_seed(&e2, 200); // 8 bytes (2-byte varint for 200)
    let slot = 2 * std::mem::size_of::<((ObjectId, u64), Seed)>();
    assert_eq!(
        entry_own_heap(&e1, Some(&s1)),
        (s1.bytes().len() + slot + 2 * std::mem::size_of::<u64>()) as u64
    );

    let mut dir = Directory::default();
    dir.stage_seed(&e1, s1.clone());
    assert_eq!(dir.bytes(), (s1.bytes().len() + slot) as u64);
    dir.stage_seed(&e2, s2.clone());
    assert_eq!(dir.bytes(), (s2.bytes().len() + slot) as u64);

    // Insert entry with empty seed at same position -> preserves staged seed s2.
    let hash = [0x55; 16];
    dir.insert(hash, e2.clone());
    assert_eq!(dir.seed(&e2).map(|s| s.bytes()), Some(s2.bytes()));
    let after_first_insert = dir.bytes();
    // Re-insert same (last, object) with SAME chunk_off and EMPTY seed:
    // drop_seed == false, staged seed s2 must stay intact and bytes unchanged.
    dir.insert(hash, e2.clone());
    assert_eq!(dir.seed(&e2).map(|s| s.bytes()), Some(s2.bytes()));
    assert_eq!(dir.bytes(), after_first_insert);

    // Re-insert same (last, object) with SAME chunk_off and NEW non-empty seed s1:
    // drop_seed == true, bytes update cleanly without double-counting s2.
    dir.insert(
        hash,
        Seeded {
            entry: e1.clone(),
            seed: s1.clone(),
        },
    );
    assert_eq!(dir.seed(&e1).map(|s| s.bytes()), Some(s1.bytes()));
    assert_eq!(
        dir.bytes(),
        after_first_insert - s2.bytes().len() as u64 + s1.bytes().len() as u64
    );

    // Re-insert same (last, object) with DIFFERENT chunk_off and EMPTY seed:
    // drop_seed == true, old seed at chunk_off 100 is evicted and bytes drop.
    let e_moved = make_entry(999, base_len + 10);
    let before_move = dir.bytes();
    dir.insert(hash, e_moved);
    assert!(dir.seed(&e1).is_none());
    assert_eq!(dir.bytes(), before_move - (s1.bytes().len() + slot) as u64);
}

#[test]
fn seed_checked_and_pages_reject_every_malformed_boundary() {
    use super::object::{CHUNK_CRC_LEN, CHUNK_HEADER_LEN, DIR_ENTRY_LEN};
    use super::postings::seed::Seed;

    let base_len = u32::try_from(CHUNK_HEADER_LEN + DIR_ENTRY_LEN + CHUNK_CRC_LEN).unwrap();
    let e = DirEntry {
        object: OBJECT,
        chunk_off: 0,
        chunk_len: base_len + 10,
        first: 0,
        last: 0,
        page_count: 1,
        max_ts_ms: 0,
        keys: KeySummary::Keys(vec![1, 2]),
        anchors: Vec::new(),
    };
    let build = |count: u64, len: u64, extra: &[u8]| {
        let mut raw = vec![1, 2, 3, 4, 5];
        crate::crypto_page::put_varint(&mut raw, count);
        crate::crypto_page::put_varint(&mut raw, len);
        raw.extend_from_slice(extra);
        Bytes::from(raw)
    };
    assert!(Seed::checked(build(1, 10, &[]), &e).is_some());
    assert!(
        Seed::checked(build(1, 10, &[0]), &e).is_none(),
        "trailing byte"
    );
    assert!(
        Seed::checked(build(1, 9, &[]), &e).is_none(),
        "wrong byte end"
    );
    assert!(
        Seed::checked(build(2, 10, &[]), &e).is_none(),
        "wrong offset end"
    );
    assert!(Seed::checked(build(0, 10, &[]), &e).is_none(), "zero count");
    assert!(Seed::checked(build(1, 0, &[]), &e).is_none(), "zero len");
}

#[test]
fn drop_covered_removes_superseded_entries_and_reconciles_memory() {
    let entry = |seq: u64, first: u64, last: u64| DirEntry {
        object: ObjectId {
            home: 0,
            epoch: 1,
            seq,
        },
        chunk_off: 0,
        chunk_len: 100,
        first,
        last,
        page_count: 1,
        max_ts_ms: 0,
        keys: KeySummary::Keys(vec![1]),
        anchors: Vec::new(),
    };
    let mut dir = Directory::default();
    let (single, disjoint, two_covered, joined) = ([1; 16], [2; 16], [3; 16], [4; 16]);
    dir.insert(single, entry(1, 0, 0));
    dir.insert(disjoint, entry(2, 0, 0));
    dir.insert(disjoint, entry(3, 1, 1));
    // Exactly two entries where the newer covers the older (pins `< 2` vs `<= 2`).
    dir.insert(two_covered, entry(4, 0, 0));
    dir.insert(two_covered, entry(5, 0, 0));
    // Joined replacement covering two earlier chunks.
    dir.insert(joined, entry(6, 0, 0));
    dir.insert(joined, entry(7, 1, 1));
    dir.insert(joined, entry(8, 0, 1));

    dir.drop_covered();

    assert_eq!(dir.from(&single, 0, 10).len(), 1);
    assert_eq!(dir.from(&disjoint, 0, 10).len(), 2);
    let kept_two = dir.from(&two_covered, 0, 10);
    assert_eq!(kept_two.len(), 1);
    assert_eq!(kept_two[0].object.seq, 5);
    let kept_joined = dir.from(&joined, 0, 10);
    assert_eq!(kept_joined.len(), 1);
    assert_eq!(kept_joined[0].object.seq, 8);
    assert_eq!(dir.entries(), 5);
    assert_eq!(dir.bytes(), dir.recounted_bytes());
}

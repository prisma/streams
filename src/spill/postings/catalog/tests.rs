#![cfg(test)]
//! The locator row's pinned bytes, with and without its run, the bounds of an
//! inline run, and the refusal of every row `encode` does not write.
use super::{INLINE_BYTES, INLINE_ENTRIES, Locator, decode, encode, inlined, prefix};
use crate::spill::crc32c::crc32c;
use crate::spill::directory::{DirEntry, KeySummary};
use crate::spill::object::ObjectId;
use crate::spill::runindex::format::{
    DENSE, FooterEntry, InlineBloom, MAX_LEVEL, TRAILER_LEN, encode_run, posting_len,
};
use crate::spill::runindex::{Orphans, Pointer};

const HASH: [u8; 16] = [0x61; 16];
/// Where each value field lies.
const FIRST: usize = 4;
const LEN: usize = 12;
const RUN_OFF: usize = 20;
const BASE: usize = 28;
const BYTES: usize = 36;
const RUN_LEN: usize = 44;
const ENTRIES: usize = 48;
const POSTINGS: usize = 52;
const BLOOM: usize = 56;

/// `n` chunks of ten messages each from offset 7.
fn chunks(n: u32) -> Vec<DirEntry> {
    let chunk = |i: u64| DirEntry {
        object: ObjectId {
            home: 5,
            epoch: 2,
            seq: i,
        },
        chunk_off: i * 100,
        chunk_len: 90,
        first: 7 + 10 * i,
        last: 16 + 10 * i,
        page_count: 1,
        max_ts_ms: 1_700_000_000_000,
        keys: KeySummary::Keys(vec![9]),
        anchors: Vec::new(),
    };
    (0..u64::from(n)).map(chunk).collect()
}

/// The run-index object of one run, at its tightest: the run's postings
/// start the object and end where the run starts, and the run ends where the
/// trailer starts.
struct Object {
    pointer: Pointer,
    footer: FooterEntry,
    run: Vec<u8>,
}

fn object(entries: u32, bloom: &[u8]) -> Object {
    let run = encode_run(&chunks(entries)).unwrap();
    let run_len = u32::try_from(run.len()).unwrap();
    let run_off = posting_len(1);
    Object {
        pointer: Pointer {
            id: ObjectId {
                home: 1,
                epoch: 2,
                seq: 3,
            },
            level: MAX_LEVEL,
            len: run_off + u64::from(run_len) + TRAILER_LEN as u64,
            footer_off: run_off + u64::from(run_len),
            footer_len: 10,
            runs: 1,
            entries: u64::from(entries),
            seals: 1,
            orphans: Orphans::default(),
            created_ms: 0,
        },
        footer: FooterEntry {
            hash: HASH,
            run_off,
            run_len,
            first: 7,
            last: 6 + 10 * u64::from(entries),
            entries,
            flags: DENSE,
            bloom: InlineBloom::new(bloom),
            posting_count: 1,
        },
        run,
    }
}

impl Object {
    fn row(&self) -> (Vec<u8>, Vec<u8>) {
        encode(&self.pointer, &self.footer, 0, &self.run)
    }
}

/// `value` with the checksum its key gives it.
fn sealed(key: &[u8], value: &[u8]) -> Vec<u8> {
    let crc = crc32c(&[key, value].concat());
    [value, &crc.to_be_bytes()].concat()
}

/// The row's value without its checksum, and what decodes from it with
/// `patch` written at `at`.
struct Row {
    key: Vec<u8>,
    body: Vec<u8>,
}

impl Row {
    fn of(object: &Object) -> Self {
        let (key, value) = object.row();
        let body = value[..value.len() - 4].to_vec();
        assert_eq!(value, sealed(&key, &body), "the checksum covers the key");
        Self { key, body }
    }

    fn decode(&self, body: &[u8]) -> Option<Locator> {
        decode(HASH, &self.key, &sealed(&self.key, body))
    }

    fn patched(&self, at: usize, patch: &[u8]) -> bool {
        let mut body = self.body.clone();
        body[at..at + patch.len()].copy_from_slice(patch);
        self.decode(&body).is_some()
    }
}

/// A row names its run by the key, holds it whole when it is small, and
/// decodes to what it was made of.
#[test]
fn a_row_is_its_documented_bytes_and_holds_a_small_run() {
    let small = object(INLINE_ENTRIES, &[0xAB; 9]);
    let (key, value) = small.row();
    let id = [
        &1u32.to_be_bytes()[..],
        &2u64.to_be_bytes(),
        &3u64.to_be_bytes(),
    ]
    .concat();
    let named = [prefix(&HASH), 46u64.to_be_bytes().to_vec(), id].concat();
    assert_eq!(key, named);
    let fields = [
        &[10, MAX_LEVEL, DENSE, 4][..],
        &7u64.to_be_bytes(),
        &small.pointer.len.to_be_bytes(),
        &small.footer.run_off.to_be_bytes(),
        &0u64.to_be_bytes(),
        &posting_len(1).to_be_bytes(),
        &small.footer.run_len.to_be_bytes(),
        &4u32.to_be_bytes(),
        &1u32.to_be_bytes(),
        &[0xAB; 9],
    ]
    .concat();
    assert_eq!(value, sealed(&key, &[&fields[..], &small.run].concat()));

    let large = object(INLINE_ENTRIES + 1, &[0xAB; 9]);
    let (_, value) = large.row();
    assert_eq!(value.len(), fields.len() + 4, "the run stays in the object");
    assert_eq!(value[3], 0);

    for (object, run) in [(&small, Some(chunks(4))), (&large, None)] {
        let (key, value) = object.row();
        let read = decode(HASH, &key, &value).unwrap();
        assert_eq!(read.id, object.pointer.id);
        assert_eq!((read.entry, read.base), (object.footer.clone(), 0));
        assert_eq!(read.run.map(|run| run.to_vec()), run);
    }
}

/// At most four entries and 512 bytes, both ends included: a merge writes
/// one row a stream of the shard in one batch.
#[test]
fn a_run_is_inline_up_to_four_entries_and_512_bytes() {
    let of = |entries, run_len| {
        let mut footer = object(1, &[]).footer;
        (footer.entries, footer.run_len) = (entries, run_len);
        inlined(&footer)
    };
    assert_eq!((INLINE_ENTRIES, INLINE_BYTES), (4, 512));
    assert!(of(4, 512));
    assert!(!of(5, 512));
    assert!(!of(4, 513));
}

/// Every bound of a row that holds no run, at its edge.
#[test]
fn a_row_past_any_bound_is_refused() {
    let object = object(INLINE_ENTRIES + 1, &[0xAB; 9]);
    let row = Row::of(&object);
    let (len, run_off) = (object.pointer.len, object.footer.run_off);
    assert!(row.decode(&row.body).is_some(), "every field at its bound");
    let tight = u32::try_from(TRAILER_LEN).unwrap() + object.footer.run_len;
    let refused: [(&str, usize, &[u8]); 13] = [
        ("an older layout", 0, &[9]),
        ("a level past the last", 1, &[MAX_LEVEL + 1]),
        ("an unknown flag", 2, &[0x80]),
        ("a run it does not hold", 3, &[1]),
        ("first > last", FIRST, &57u64.to_be_bytes()),
        ("the run passes the trailer", LEN, &(len - 1).to_be_bytes()),
        ("so does its offset", RUN_OFF, &(run_off + 1).to_be_bytes()),
        ("an offset past 2^64", RUN_OFF, &u64::MAX.to_be_bytes()),
        ("postings into the run", BASE, &1u64.to_be_bytes()),
        ("the postings' length", BYTES, &(run_off - 1).to_be_bytes()),
        (
            "a run of no bytes but its CRC",
            RUN_LEN,
            &4u32.to_be_bytes(),
        ),
        ("no entries", ENTRIES, &0u32.to_be_bytes()),
        ("the postings' count", POSTINGS, &2u32.to_be_bytes()),
    ];
    for (why, at, patch) in refused {
        assert!(!row.patched(at, patch), "{why}");
    }
    assert!(row.patched(FIRST, &56u64.to_be_bytes()), "one message");
    assert!(row.patched(RUN_LEN, &5u32.to_be_bytes()), "one byte");
    assert!(row.patched(LEN, &(run_off + u64::from(tight)).to_be_bytes()));
    let long = [&row.body[..], &[0xCC]].concat();
    assert!(row.decode(&long).is_none(), "a bloom of ten bytes");
    assert!(row.decode(&row.body[..BLOOM]).is_some(), "no bloom");
    for short in 0..BLOOM {
        assert!(row.decode(&row.body[..short]).is_none(), "{short} bytes");
    }
}

/// A row holds its run exactly when the run is small, and holds that run.
#[test]
fn a_row_that_holds_another_run_is_refused() {
    let object = object(2, &[0xAB; 3]);
    let row = Row::of(&object);
    assert!(row.decode(&row.body).is_some());
    let without = [&row.body[..3], &[0], &row.body[4..BLOOM + 3]].concat();
    assert!(row.decode(&without).is_none(), "a small run left out");
    let run = BLOOM + 3;
    for n in [1, 3] {
        assert!(!row.patched(3, &[n]), "{n} entries inline, 2 named");
        let other = encode_run(&chunks(n.into())).unwrap();
        let mut body = [&row.body[..run], &other].concat();
        let len = u32::try_from(other.len()).unwrap();
        body[RUN_LEN..RUN_LEN + 4].copy_from_slice(&len.to_be_bytes());
        body[LEN..LEN + 8].copy_from_slice(&(object.pointer.len * 2).to_be_bytes());
        assert!(row.decode(&body).is_none(), "{n} entries stored, 2 named");
    }
    // Both ends of the run are the ones the row names.
    assert!(!row.patched(FIRST, &8u64.to_be_bytes()));
    let mut shifted = chunks(2);
    shifted[1].last -= 1;
    let shifted = encode_run(&shifted).unwrap();
    assert_eq!(shifted.len(), object.run.len());
    assert!(!row.patched(run, &shifted));
    // A run of other bytes has another checksum of its own.
    assert!(!row.patched(run + 1, &[row.body[run + 1] ^ 1]));
    // The run is longer than what follows the fields.
    assert!(row.decode(&row.body[..run]).is_none());
}

/// The checksum covers the key: a value under another run's key, or another
/// stream's, is refused, and so is one with any bit changed.
#[test]
fn a_value_copied_to_another_key_is_refused() {
    let (key, value) = object(2, &[0xAB; 3]).row();
    let mut other = key.clone();
    let end = other.len() - 1;
    other[end] ^= 1;
    assert!(decode(HASH, &other, &value).is_none());
    let body = &value[..value.len() - 4];
    assert!(decode([0x62; 16], &key, &value).is_none());
    assert!(decode(HASH, &key[..end], &sealed(&key[..end], body)).is_none());
    for byte in 0..value.len() {
        let mut flipped = value.clone();
        flipped[byte] ^= 1;
        assert!(decode(HASH, &key, &flipped).is_none(), "byte {byte}");
    }
}

//! The pending rows' merge operator (layout 6, b1).
#![cfg(test)]
use bytes::Bytes;
use slatedb::MergeOperator;

use super::pending::{PendingMerge, pending_key};

#[test]
fn pending_rows_concatenate_oldest_first_and_associatively() {
    let op = PendingMerge;
    let key = Bytes::from(pending_key(&[9u8; 16]));
    let p = Bytes::from_static;
    let one = op
        .merge_batch(&key, Some(p(b"ab")), &[p(b"c"), p(b"de")])
        .unwrap();
    assert_eq!(&one[..], b"abcde");
    let ab = op.merge_batch(&key, Some(p(b"ab")), &[p(b"c")]).unwrap();
    let left = op.merge_batch(&key, Some(ab), &[p(b"de")]).unwrap();
    let cd = op.merge_batch(&key, None, &[p(b"c"), p(b"de")]).unwrap();
    let right = op.merge_batch(&key, Some(p(b"ab")), &[cd]).unwrap();
    assert_eq!((left, right), (one.clone(), one));
    assert_eq!(op.merge(&key, None, p(b"x")).unwrap(), p(b"x"));
    assert!(op.merge_batch(&key, None, &[]).is_err(), "an empty batch");
}

#[test]
fn a_merge_on_any_other_key_is_refused() {
    let op = PendingMerge;
    let x = [Bytes::from_static(b"x")];
    for other in [
        crate::shard::tail_key(&[9u8; 16]),
        crate::shard::seal_fence_key(&[9u8; 16]),
        crate::native_queue::keys::state(&[9u8; 16]),
        pending_key(&[9u8; 16])[1..].to_vec(),
    ] {
        assert!(op.merge_batch(&Bytes::from(other), None, &x).is_err());
    }
}

#[test]
fn pending_from_binary_searches_wrapped_deque() {
    let mut pending = super::pending::PendingPages::default();
    for i in 0..8u64 {
        pending.push((i * 2, i * 2 + 1, Bytes::from_static(b"p")));
    }
    // Pop front then push within existing capacity (no realloc) so the deque
    // wraps across both front and back slices.
    pending.seal_below(8);
    for i in 8..11u64 {
        pending.push((i * 2, i * 2 + 1, Bytes::from_static(b"p")));
    }
    let (front, back) = pending.slices_for_tests();
    assert!(!front.is_empty() && !back.is_empty(), "deque must wrap");
    for from in 0..26u64 {
        let got: Vec<(u64, u64)> = pending.from(from).map(|(a, b, _)| (*a, *b)).collect();
        let want: Vec<(u64, u64)> = (4..11u64)
            .map(|i| (i * 2, i * 2 + 1))
            .filter(|(_, last)| *last >= from)
            .collect();
        assert_eq!(got, want, "from={from}");
    }
}

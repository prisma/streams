#![cfg(test)]

use super::{
    ProjectUsage, StoredUsage, decode_row, handed_over, key, mark_key, mark_row, month_start_ms,
};

const DAY: i64 = 86_400_000;

fn at(year: i32, month: u32, day: i64) -> i64 {
    month_start_ms(year, month) + (day - 1) * DAY
}

/// (month, final, version, bytes, records, owned, storage, through) of each snapshot of
/// `usage` past `acked`.
type Sent = (String, bool, u64, u64, u64, u64, u128, i64);

fn sent(usage: &ProjectUsage, acked: u64) -> Vec<Sent> {
    let snapshots = usage.snapshots(7, "p", acked);
    let figures = snapshots.into_iter().map(|s| {
        assert_eq!((s.identity.container_id.as_str(), s.shard_home), ("p", 7));
        (
            s.month,
            s.month_final,
            s.usage_version,
            s.ingest_payload_bytes_month,
            s.ingest_records_month,
            s.owned_frame_bytes_current,
            s.storage_byte_ms_month.parse().unwrap(),
            s.storage_accounted_through_ms,
        )
    });
    figures.collect()
}

/// The stored rows, exactly: a change to any byte is a new layout.
#[test]
fn a_usage_row_is_its_documented_bytes() {
    assert_eq!(mark_key(), [&[0xFF; 16][..], b"B"].concat());
    let row = key(0x0102_0304, "p");
    assert_eq!(row, [&[0xFF; 16][..], b"B\x01\x02\x03\x04p"].concat());
    let start = at(2026, 12, 1);
    let mut usage = ProjectUsage::opened(start);
    usage.own(start, 300);
    usage.ingest(2, 200);
    usage.own(start + 10, 0);
    usage.stamp(5);
    let stored = [
        &[1, 5][..],
        &(start + 10).to_le_bytes(),
        &300i64.to_le_bytes(),
        &2026i32.to_le_bytes(),
        &[12, 0xC8, 1, 2],
        &3_000i128.to_le_bytes(),
    ]
    .concat();
    assert_eq!(usage.encode(), stored);
    assert_eq!(ProjectUsage::decode(&stored), Some(usage.clone()));
    for short in 0..stored.len() {
        assert_eq!(ProjectUsage::decode(&stored[..short]), None, "{short}");
    }
    for (at, byte) in [(0, 2), (22, 0), (22, 13)] {
        let mut broken = stored.clone();
        broken[at] = byte;
        assert_eq!(ProjectUsage::decode(&broken), None, "byte {at} = {byte}");
    }
    // A row with a closed month round-trips, and nothing may follow it.
    usage.own(at(2027, 1, 2), 1);
    usage.stamp(6);
    let mut closed = usage.encode();
    assert_eq!(ProjectUsage::decode(&closed), Some(usage.clone()));
    closed.push(0);
    assert_eq!(ProjectUsage::decode(&closed), None);

    let project = StoredUsage::Project {
        home: 0x0102_0304,
        project: crate::shard::project("p"),
        usage: usage.clone(),
    };
    assert_eq!(decode_row(&row, &usage.encode()), Some(project));
    let (mark, value) = mark_row(77);
    let uncounted = StoredUsage::Uncounted { since_ms: 77 };
    assert_eq!(decode_row(&mark, &value), Some(uncounted));
    assert_eq!(decode_row(&mark, &value[1..]), None);
    assert_eq!(decode_row(&row[..19], &usage.encode()), None);
    assert_eq!(decode_row(&[0xFE; 21], &usage.encode()), None);
    assert_eq!(decode_row(&row, b""), None);
}

/// Storage is the owned bytes over time, whatever instants it is accrued at;
/// the clock never runs back.
#[test]
fn storage_is_the_owned_bytes_integrated_to_each_change() {
    let start = at(2026, 5, 10);
    let mut usage = ProjectUsage::opened(start);
    usage.own(start, 100);
    usage.ingest(1, 80);
    usage.own(start + 1_000, 50);
    usage.ingest(3, 40);
    usage.own(start + 3_000, -150);
    usage.own(start + 2_000, 0);
    usage.stamp(9);
    assert_eq!((usage.seq(), usage.owned_bytes()), (9, 0));
    let live = (
        "2026-05".into(),
        false,
        9,
        120,
        4,
        0,
        400_000,
        start + 3_000,
    );
    assert_eq!(sent(&usage, 8), [live]);
    assert_eq!(sent(&usage, 9), []);
    assert_eq!(sent(&usage, 10), []);
}

/// A change that crosses month boundaries closes each month at its end, with
/// what it owned then; the closed months keep the version that closed them,
/// so each is sent once, and subsequent crossings retain earlier closed months.
#[test]
fn a_change_past_a_months_end_closes_each_month_it_crosses() {
    let start = at(2026, 11, 29);
    let mut usage = ProjectUsage::opened(start);
    usage.own(start, 10);
    usage.ingest(1, 7);
    usage.stamp(1);
    let (december, january) = (at(2026, 12, 1), at(2027, 1, 1));
    usage.own(january + 5, 2);
    usage.ingest(1, 3);
    usage.stamp(4);
    let storage = |span: i64| u128::try_from(10 * span).unwrap();
    let november = (
        "2026-11".into(),
        true,
        4,
        7,
        1,
        10,
        storage(2 * DAY),
        december,
    );
    let full = (
        "2026-12".into(),
        true,
        4,
        0,
        0,
        10,
        storage(31 * DAY),
        january,
    );
    let live = (
        "2027-01".into(),
        false,
        4,
        3,
        1,
        12,
        storage(5),
        january + 5,
    );
    assert_eq!(sent(&usage, 1), [november, full, live]);
    usage.own(january + 5, 0);
    usage.stamp(6);
    let again = (
        "2027-01".into(),
        false,
        6,
        3,
        1,
        12,
        storage(5),
        january + 5,
    );
    assert_eq!(sent(&usage, 4), [again], "the closed months went at 4");
    assert_eq!(
        sent(&usage, 0).len(),
        3,
        "a drain that forgot sends them again"
    );
    // A change exactly at a month's end closes it, and opens the next empty.
    usage.own(at(2027, 2, 1), 0);
    usage.stamp(7);
    let months: Vec<_> = sent(&usage, 6)
        .into_iter()
        .map(|s| (s.0, s.1, s.6))
        .collect();
    let owned = 12 * (31 * DAY - 5) + 10 * 5;
    let january = ("2027-01".to_owned(), true, u128::try_from(owned).unwrap());
    assert_eq!(months, [january, ("2027-02".to_owned(), false, 0)]);
}

/// Streams counted late are owned as if since the split: their storage is
/// added to every month since, over what the rows accrued meanwhile, a purge
/// of one of them before the count included.
#[test]
fn streams_counted_late_are_owned_since_the_split() {
    let split = at(2026, 12, 31);
    let (purge, count) = (split + 1_000, at(2027, 1, 1) + 500);
    let mut late = ProjectUsage::opened(purge);
    late.own(purge, -40);
    late.stamp(1);
    let unsent = &sent(&late, 0)[0];
    assert_eq!(
        (unsent.5, unsent.6),
        (0, 0),
        "a negative figure is never sent"
    );
    late.own_since(split, count, 100);
    late.stamp(2);

    let mut known = ProjectUsage::opened(split);
    known.own(split, 100);
    known.own(purge, -40);
    known.own(count, 0);
    known.stamp(2);
    assert_eq!(sent(&late, 0), sent(&known, 0));
    assert_eq!(sent(&late, 0).len(), 2);

    // Nothing changed since the split: the count alone makes the row.
    let mut only = ProjectUsage::opened(count);
    only.own_since(split, count, 100);
    only.stamp(3);
    let mut whole = ProjectUsage::opened(split);
    whole.own(split, 100);
    whole.own(count, 0);
    whole.stamp(3);
    assert_eq!(sent(&only, 0), sent(&whole, 0));
}

/// A split closes the source's rows at its instant: they own nothing after
/// it and take one more change. A row the source was handed itself passes on
/// unchanged, other rows are not usage, and an uncounted or a corrupt source
/// is refused.
#[test]
fn a_sources_rows_are_handed_over_closed() {
    let start = at(2026, 5, 10);
    let mut usage = ProjectUsage::opened(start);
    usage.own(start, 100);
    usage.stamp(8);
    let (own, inherited) = ((key(3, "p"), usage.encode()), (key(2, "p"), usage.encode()));
    let other = ([&[0xFF; 16][..], b"Y"].concat(), vec![1]);
    let rows = [inherited.clone(), own.clone(), other];
    let handed = |rows: &[(Vec<u8>, Vec<u8>)]| {
        handed_over(rows.iter().map(|(k, v)| (k, v)), &[3, 4], start + 50)
    };
    let given = handed(&rows).unwrap();
    assert_eq!(
        (given.len(), &given[0], &given[1].0),
        (2, &inherited, &own.0)
    );
    let closed = ProjectUsage::decode(&given[1].1).unwrap();
    let live = ("2026-05".into(), false, 9, 0, 0, 0, 5_000, start + 50);
    assert_eq!(sent(&closed, 8), [live]);
    let uncounted = handed(&[own, mark_row(start)]).unwrap_err();
    assert_eq!(
        uncounted,
        "a source's streams are not counted for billing yet"
    );
    assert_eq!(
        handed(&[(key(3, "p"), vec![9])]).unwrap_err(),
        "a corrupt usage row"
    );
}

/// Regression test for CARBON-2 (shard side): crossing a second month boundary
/// before an earlier `ClosedMonth` has been drained must retain the earlier
/// closed month (both in `accrue` and `own_since`) rather than overwriting
/// `self.closed`, while capping retained closed months at `MONTHS` (600).
#[test]
fn a_second_month_crossing_retains_prior_closed_months_and_caps_at_months() {
    let nov = at(2026, 11, 29);
    let dec = at(2026, 12, 1);
    let jan = at(2027, 1, 1);
    let mut usage = ProjectUsage::opened(nov);
    usage.own(nov, 10);
    usage.ingest(2, 77);
    usage.stamp(1);

    // Cross into December (closes November) without draining seq 1..2.
    usage.own(dec + 5, 5);
    usage.ingest(1, 33);
    usage.stamp(2);
    // Cross into January (closes December) before seq 2 was drained.
    usage.own(jan + 5, 0);
    usage.stamp(3);

    let rows = sent(&usage, 1);
    let months: Vec<(&str, bool, u64, u64)> =
        rows.iter().map(|r| (r.0.as_str(), r.1, r.3, r.4)).collect();
    assert_eq!(
        months,
        vec![
            ("2026-11", true, 77, 2),
            ("2026-12", true, 33, 1),
            ("2027-01", false, 0, 0),
        ],
        "CARBON-2: second month crossing must retain undrained 2026-11 closed month"
    );

    // Round-trip through encode/decode preserves all retained closed months.
    let decoded = ProjectUsage::decode(&usage.encode()).unwrap();
    assert_eq!(sent(&decoded, 1), rows);

    // Capped at MONTHS (600) across >600 crossings (keeping newest 600).
    let mut long = ProjectUsage::opened(at(2026, 1, 1));
    long.own(at(2026, 1, 1), 1);
    let mut y = 2026;
    let mut m = 1u32;
    for seq in 1..=605u64 {
        let (ny, nm) = if m == 12 { (y + 1, 1) } else { (y, m + 1) };
        y = ny;
        m = nm;
        long.own(at(y, m, 1), 0);
        long.stamp(seq);
    }
    let all = sent(&long, 0);
    // 600 retained closed months + 1 live month = 601 snapshots.
    assert_eq!(
        all.len(),
        601,
        "closed months must be capped at MONTHS (600)"
    );
    assert_eq!(all[0].0, "2026-06", "oldest 5 closed months trimmed");
}

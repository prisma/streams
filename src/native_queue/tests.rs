//! Codec and arithmetic tests for the native queue vocabulary.
use super::keys::{jitter_seed, lease_token, message_id, parse_lease_token, parse_message_id};
use super::rows::{Cause, DState, DeliveryRow, MessageFacts, StateRow};
use super::*;

#[test]
fn message_ids_and_lease_tokens_round_trip_and_refuse_another_incarnation() {
    let hash = [7u8; 16];
    let other = [8u8; 16];
    for off in [0u64, 1, 42, u64::MAX] {
        let id = message_id(&hash, off);
        assert_eq!(parse_message_id(&hash, &id), Some(off));
        assert_eq!(parse_message_id(&other, &id), None);
        let tok = Token {
            offset: off,
            lease_gen: 9,
        };
        let s = lease_token(&hash, tok);
        assert_eq!(parse_lease_token(&hash, &s), Some(tok));
        assert_eq!(parse_lease_token(&other, &s), None);
    }
    assert_eq!(parse_message_id(&hash, "msg_!!"), None);
    assert_eq!(parse_lease_token(&hash, "msg_00"), None);
}

/// A failed view's cursor names a place under its own queue's incarnation:
/// every other string, one of another length included, names none.
#[test]
fn a_failed_cursor_names_a_place_under_its_own_incarnation() {
    use super::keys::{failed_cursor, parse_failed_cursor};
    let hash = [7u8; 16];
    let place = (1_798_377_141_423, 42);
    let cursor = failed_cursor(&hash, place);
    assert_eq!(cursor, "fc_0w3ge1r0000t5dx1ejqg00000000001a");
    for at in [place, (0, 0), (i64::MAX, u64::MAX)] {
        assert_eq!(
            parse_failed_cursor(&hash, &failed_cursor(&hash, at)),
            Some(at)
        );
    }
    let mut other = hash;
    other[15] = 8;
    // The time's top bit set: past any an index entry can have.
    let past = "fc_0w3ge1w0000000000000000000000000";
    assert_eq!(parse_failed_cursor(&other, &cursor), None, "another queue");
    for bad in [
        &cursor[3..],
        &cursor[..34],
        &format!("{cursor}0"),
        past,
        &message_id(&hash, 42),
    ] {
        assert_eq!(parse_failed_cursor(&hash, bad), None, "{bad}");
    }
}

/// The next due time is the earlier of the two floors that still count a
/// live entry, the scheduled one never before the cursor; an index whose
/// live count is zero, or whose floor says it is empty, does not count.
#[test]
fn the_next_due_time_is_the_earlier_live_floor() {
    let mut s = StateRow::default();
    assert_eq!(s.next_available_at(), None, "a new queue");
    (s.floors.avail, s.floors.retries) = (60, 15);
    assert_eq!(s.next_available_at(), None, "floors with nothing live");
    s.scheduled = 1;
    assert_eq!(s.next_available_at(), Some(60), "a scheduled message");
    s.retrying = 1;
    assert_eq!(s.next_available_at(), Some(15), "the retry is earlier");
    s.floors.retries = 90;
    assert_eq!(s.next_available_at(), Some(60), "the scheduled one is");
    (s.cursor_at, s.cursor_started) = (75, true);
    assert_eq!(s.next_available_at(), Some(75), "never before the cursor");
    s.cursor_at = 10;
    assert_eq!(s.next_available_at(), Some(60), "a cursor already passed");
    s.floors.avail = i64::MAX;
    assert_eq!(s.next_available_at(), Some(90), "the index is empty");
    s.retrying = 0;
    assert_eq!(s.next_available_at(), None, "no retry left");
}

/// Ids, lease receipts and dedup entries carry the message's lane (only
/// lane 0 exists until a hot queue's lanes are built, SCALING-DESIGN §6.2),
/// so a later lane needs no new format: an id of the laneless layout, or
/// one naming another lane, resolves to nothing.
#[test]
fn ids_receipts_and_dedup_entries_carry_lane_zero() {
    use super::rows::{decode_dedup, encode_dedup};
    let hash = [7u8; 16];
    assert_eq!(message_id(&hash, 42), "msg_0w3ge1r0000000000002m");
    let tok = Token {
        offset: 42,
        lease_gen: 9,
    };
    assert_eq!(lease_token(&hash, tok), "lt_0w3ge1r0000000000002m000004g");
    assert_eq!(
        parse_message_id(&hash, "msg_0w3ge1r0000000000002m"),
        Some(42)
    );
    assert_eq!(
        parse_message_id(&hash, "msg_0w3ge1r00000000000n0"),
        None,
        "the laneless layout"
    );
    assert_eq!(
        parse_message_id(&hash, "msg_0w3ge1r1000000000002m"),
        None,
        "lane 1"
    );
    assert_eq!(
        parse_lease_token(&hash, "lt_0w3ge1r00000000000n0000014"),
        None,
        "the laneless layout"
    );
    assert_eq!(
        parse_lease_token(&hash, "lt_0w3ge1r1000000000002m000004g"),
        None,
        "lane 1"
    );
    let entry = encode_dedup(5, 6);
    let mut want = 5u64.to_le_bytes().to_vec();
    want.extend_from_slice(&6i64.to_le_bytes());
    want.push(0);
    assert_eq!(entry, want, "offset, expiry, lane 0");
    assert_eq!(decode_dedup(&entry), Ok((5, 6)));
    assert_eq!(
        decode_dedup(&entry[..16]),
        Err("queue row: truncated".to_owned()),
        "the laneless layout"
    );
    assert_eq!(
        decode_dedup(&[&entry[..], &[0]].concat()),
        Err("queue row: trailing bytes".to_owned())
    );
    let mut lane1 = entry;
    lane1[16] = 1;
    assert_eq!(
        decode_dedup(&lane1),
        Err("queue dedup row: lane 1".to_owned()),
        "lane 1"
    );
}

#[test]
fn rows_round_trip_exactly() {
    let raw = rows::encode_scheduled(1, 5, b"page");
    assert_eq!(
        rows::decode_scheduled(2, &raw).unwrap(),
        (
            MessageFacts {
                enqueued_at: 1,
                available_at: 2,
                bytes: 5,
            },
            &b"page"[..]
        )
    );
    assert!(rows::decode_scheduled(2, &raw[..11]).is_err());
    let row = DeliveryRow {
        state: DState::Failed,
        enqueued_at: 16,
        available_at: 17,
        bytes: 18,
        scheduled: true,
        inline: true,
        cycle: 2,
        cycle_deadline: 10,
        attempts: 3,
        releases: 1,
        internal_unleases: 2,
        lease_gen: 4,
        lease_deadline: 11,
        due_at: 12,
        first_delivered_at: 13,
        failed_at: 14,
        failure_expires_at: 15,
        cause: Some(Cause::Exhausted),
        code: Some("provider_down".into()),
    };
    assert_eq!(DeliveryRow::decode(&row.encode()).unwrap(), row);
    assert_eq!(
        row.encode().len(),
        1 + 8 + 8 + 4 + 1 + 4 + 8 + 4 + 1 + 1 + 4 + 8 + 8 + 8 + 8 + 8 + 1 + 1 + 13,
        "state, the facts, flags, cycle .. failure expiry, cause, code"
    );
    let mut truncated = row.encode();
    truncated.pop();
    assert!(DeliveryRow::decode(&truncated).is_err());
    let mut unknown = row.encode();
    unknown[21] |= 4;
    assert!(DeliveryRow::decode(&unknown).is_err(), "an unknown flag");
    let st = StateRow {
        clock: 77,
        project_id: Some(crate::shard::project("p")),
        ..StateRow::default()
    };
    assert_eq!(StateRow::decode(&st.encode()).unwrap(), st);
}

/// A state row with every field set and pairwise-distinct values among the
/// fields of one width (an order swap of two equal fields would round-trip
/// unseen): 13-digit times, 7-digit counts, one `i64::MAX` floor.
fn populated_state() -> StateRow {
    let mut s = StateRow::default();
    s.cfg.retention_ms = 1_760_000_000_001;
    s.cfg.failure_retention_ms = 1_760_000_000_002;
    s.cfg.max_queued_bytes = Some(1_000_001);
    s.cfg.max_queued_messages = Some(1_000_002);
    s.cfg.dedup_window_ms = 1_760_000_000_003;
    s.cfg.max_dedup_entries = 1_000_003;
    s.cfg.max_open_deliveries = 1_000_014;
    s.cfg.max_failed_messages = 1_000_015;
    s.cfg.max_scheduled_messages = 1_000_016;
    s.cfg.group.max_attempts = 11;
    s.cfg.group.backoff.initial_ms = 1_760_000_000_004;
    s.cfg.group.backoff.max_ms = 1_760_000_000_005;
    s.cfg.group.backoff.multiplier = 12;
    s.cfg.group.lease_ms = 1_760_000_000_006;
    s.cfg.group.max_in_flight = 13;
    s.cfg.group.max_batch = 14;
    s.clock = 1_760_000_000_007;
    s.cursor_at = 1_760_000_000_008;
    s.cursor_off = 1_000_004;
    s.frontier = 1_000_012;
    s.lane_expire_at = 1_760_000_000_018;
    s.cursor_started = true;
    s.queued_messages = 1_000_005;
    s.queued_bytes = 1_000_006;
    s.leased = 1_000_007;
    s.retrying = 1_000_008;
    s.failed = 1_000_009;
    s.dedup_entries = 1_000_010;
    s.gap_count = 1_000_011;
    s.scheduled = 1_000_013;
    s.inline_bytes = 1_000_017;
    s.range_bytes = 1_000_018;
    s.project_id = Some(crate::shard::project("project-sixteen-"));
    s.counters = rows::Counters {
        sent: 2_000_001,
        delivered: 2_000_002,
        acked: 2_000_003,
        retried: 2_000_004,
        failed: 2_000_005,
        expired: 2_000_006,
        discarded: 2_000_007,
        cancelled: 2_000_008,
        redriven: 2_000_009,
        stale: 2_000_010,
        duplicates: 2_000_011,
        unreadable: 2_000_012,
        internal_unleases: 2_000_013,
    };
    s.debt_bytes = 3_000_001;
    s.debt_oldest_at = 1_760_000_000_009;
    s.debt_generation = 3_000_002;
    s.wakeup_url = Some("https://example.com/hooks/queue-wakeup-1".into());
    s.wakeup_name = "stripe-webhooks-production-0001".into();
    s.wakeup_version = 15;
    s.last_useful_claim_at = 1_760_000_000_010;
    s.last_notified_at = 1_760_000_000_011;
    s.notify_backoff_ms = 4_000_001;
    s.jitter = 5_000_001;
    s.floors = rows::Floors {
        avail: 1_760_000_000_012,
        leases: 1_760_000_000_013,
        retries: i64::MAX,
        fail_expiry: 1_760_000_000_014,
        dedup_expiry: 1_760_000_000_015,
        retry_cycle: 1_760_000_000_016,
    };
    s.roster_at = Some(1_760_000_000_017);
    s
}

#[test]
fn the_state_row_is_a_fixed_binary_layout_that_round_trips_exactly() {
    let row = populated_state();
    assert_eq!(row.wakeup_url.as_deref().map(str::len), Some(40));
    assert_eq!(row.wakeup_name.len(), 31);
    let raw = row.encode();
    assert_eq!(
        raw.len(),
        556,
        "4 version + 112 cfg + 40 clock/cursor/frontier/lane expiry + 1 flags + 80 counts \
         + 104 counters + 24 debt + (4 + 16) project + (4 + 40) url + (4 + 31) name \
         + 4 wakeup version + 24 notify + 8 jitter + 48 floors + 8 roster = 556"
    );
    assert_eq!(raw[..4], [5, 0, 0, 0], "the layout's version leads the row");
    assert_eq!(
        raw[365..385],
        *b"\x10\0\0\0project-sixteen-",
        "the project after the flags, the counts, the counters and the debt"
    );
    assert_eq!(row.container(), keys::container_key("project-sixteen-"));
    assert_eq!(
        raw[156], 0b1_1001,
        "flags after version, cfg, clock, cursor, frontier and lane expiry: cursor \
         started, roster, url"
    );
    assert_eq!(StateRow::decode(&raw).unwrap(), row);
    for n in 0..raw.len() {
        assert!(StateRow::decode(&raw[..n]).is_err(), "a {n}-byte prefix");
    }
    let mut trailing = raw.clone();
    trailing.push(0);
    assert_eq!(
        StateRow::decode(&trailing),
        Err("queue row: trailing bytes".to_owned())
    );
    let mut v4 = raw.clone();
    v4[..4].copy_from_slice(&4u32.to_le_bytes());
    assert_eq!(
        StateRow::decode(&v4),
        Err("queue state row: version 4".to_owned())
    );
    let nameless = StateRow {
        project_id: None,
        ..row
    };
    assert_eq!(
        StateRow::decode(&nameless.encode()),
        Err("queue state row: project".to_owned()),
        "a stored row names its project"
    );
    let mut not_utf8 = raw.clone();
    not_utf8[385 + 4 + 40 + 4] = 0xFF;
    assert_eq!(
        StateRow::decode(&not_utf8),
        Err("queue row: not UTF-8".to_owned()),
        "the name's first byte, after the project and the URL"
    );
    let mut unknown_flag = raw;
    unknown_flag[156] |= 0b10_0000;
    assert_eq!(
        StateRow::decode(&unknown_flag),
        Err("queue state row: flags 0x39".to_owned())
    );
}

#[test]
fn state_row_flags_and_optional_fields_round_trip_distinctly() {
    let base = populated_state();
    let mut variants = Vec::new();
    for (url, roster) in [(None, None), (Some(String::new()), Some(0))] {
        let mut s = base.clone();
        s.cursor_started = false;
        s.wakeup_url = url;
        s.roster_at = roster;
        variants.push(s);
    }
    let mut paused = variants[0].clone();
    paused.paused = true;
    let mut deleting = variants[0].clone();
    deleting.deleting = true;
    variants.extend([paused, deleting]);
    let encoded: Vec<Vec<u8>> = variants.iter().map(StateRow::encode).collect();
    let flags: Vec<u8> = encoded.iter().map(|raw| raw[156]).collect();
    assert_eq!(flags, [0, 0b1_1000, 0b10, 0b100]);
    let lens: Vec<usize> = encoded.iter().map(Vec::len).collect();
    let base = 457 + 16 + 31;
    assert_eq!(lens, [base, base + 4 + 8, base, base]);
    for (s, raw) in variants.iter().zip(&encoded) {
        assert_eq!(&StateRow::decode(raw).unwrap(), s);
    }
}

#[test]
fn backoff_grows_by_the_multiplier_and_caps_at_max() {
    let b = Backoff {
        initial_ms: 1_000,
        max_ms: 10_000,
        multiplier: 2,
    };
    let one = JITTER_SCALE;
    assert_eq!(backoff_ms(&b, 1, one), 1_000);
    assert_eq!(backoff_ms(&b, 3, one), 4_000);
    assert_eq!(backoff_ms(&b, 30, one), 10_000);
    assert_eq!(backoff_ms(&b, 3, one / 2), 2_000);
    assert_eq!(backoff_ms(&b, 3, 0), 0);
}

#[test]
fn configuration_clamps_are_enforced() {
    assert!(QueueConfig::default().validate().is_ok());
    let bad = QueueConfig {
        retention_ms: 15 * DAY_MS,
        ..QueueConfig::default()
    };
    assert!(bad.validate().is_err());
    let mut g = QueueConfig::default();
    g.group.lease_ms = 500;
    assert!(g.validate().is_err());
    let d = QueueConfig {
        dedup_window_ms: 5 * DAY_MS,
        ..QueueConfig::default()
    };
    assert!(
        d.validate().is_err(),
        "the dedup window may not exceed retention"
    );
}

#[test]
fn queue_scans_cache_their_blocks() {
    // A queue scan that does not cache re-reads every sorted run's block
    // from the bucket on every claim and sweep (the first 1x pricing run:
    // 1M extra GETs in 90 minutes).
    assert!(scan_options().cache_blocks);
    assert!(matches!(
        scan_options().order,
        slatedb::IterationOrder::Ascending
    ));
    // Sixteen one-block fetches ahead of a claim's walk keep about 3,500
    // availability entries a second coming at a 25 ms round trip; one
    // fetch held a queue to about 210 (pricing benchmark section 11).
    // Blocks, not runs of them: the cache joins concurrent loads of one
    // block only.
    assert_eq!(
        (
            scan_options().max_fetch_tasks,
            scan_options().read_ahead_bytes
        ),
        (16, 1)
    );
    // The split's plan reads a queue's `'k'` rows with these options from the snapshot it read
    // the sentinel rows from: Memory durability, or the two reads may see different batches
    // (GATE-DECISION-f1b-trim-race-2026-11-16).
    assert_eq!(
        scan_options().durability_filter,
        slatedb::config::DurabilityLevel::Memory
    );
}

/// Every queue family's byte (S3a-DESIGN rev 3 §2.3), the reserved one included: `'k'` the
/// released interval, whose writer is S3b's.
const QUEUE_FAMILIES: [u8; 12] = [
    keys::STATE,
    keys::SCHEDULED_AT,
    keys::AVAIL,
    keys::DELIVERY,
    keys::LEASES,
    keys::RETRIES,
    keys::FAILED,
    keys::FAIL_EXPIRY,
    keys::DEDUP,
    keys::DEDUP_EXPIRY,
    keys::RANGE,
    keys::RELEASED,
];

#[test]
fn the_queue_families_are_distinct() {
    let mut families = QUEUE_FAMILIES.to_vec();
    families.sort_unstable();
    families.dedup();
    assert_eq!(families.len(), QUEUE_FAMILIES.len());
}

/// Every queue row's key, byte for byte: `hash ‖ 'Q' ‖ family ‖ suffix`, and the roster row's,
/// `FF×16 ‖ 'Q' ‖ deadline ‖ hash`.
#[test]
fn every_queue_key_is_pinned() {
    let hash = [0xaa; 16];
    let h = "aa".repeat(16);
    let off = 0x0102_0304_0506_0708;
    let at = 0x0a0b_0c0d_0e0f_1011;
    let (o, t) = ("0102030405060708", "0a0b0c0d0e0f1011");
    let tag = [0x22; 16];
    let hex = |k: Vec<u8>| crate::crypto::hex(&k);
    let pinned = [
        (hex(keys::state(&hash)), format!("{h}5173")),
        (
            hex(keys::by_offset(&hash, keys::SCHEDULED_AT, off)),
            format!("{h}516d{o}"),
        ),
        (
            hex(keys::range(&hash, off)),
            format!("{h}5178{}", "0000102030405060"),
        ),
        (
            hex(keys::by_offset(&hash, keys::DELIVERY, off)),
            format!("{h}5164{o}"),
        ),
        (
            hex(keys::by_time(&hash, keys::AVAIL, at, off)),
            format!("{h}5161{t}{o}"),
        ),
        (
            hex(keys::by_time(&hash, keys::LEASES, at, off)),
            format!("{h}516c{t}{o}"),
        ),
        (
            hex(keys::by_time(&hash, keys::RETRIES, at, off)),
            format!("{h}5172{t}{o}"),
        ),
        (
            hex(keys::by_time(&hash, keys::FAILED, at, off)),
            format!("{h}5166{t}{o}"),
        ),
        (
            hex(keys::by_time(&hash, keys::FAIL_EXPIRY, at, off)),
            format!("{h}5165{t}{o}"),
        ),
        (
            hex(keys::dedup(&hash, &tag)),
            format!("{h}5175{}", "22".repeat(16)),
        ),
        (
            hex(keys::dedup_expiry(&hash, at, &tag)),
            format!("{h}5176{t}{}", "22".repeat(16)),
        ),
        (
            hex(keys::roster(at, &hash)),
            format!("{}51{t}{h}", "ff".repeat(16)),
        ),
    ];
    for (key, want) in pinned {
        assert_eq!(key, want);
    }
    assert_eq!(
        keys::decode_roster(&keys::roster(at, &hash)),
        Some((at, hash))
    );
    assert_eq!(
        keys::roster(-5, &hash),
        keys::roster(0, &hash),
        "a negative time sorts as zero"
    );
}

/// An id or a token minted under one incarnation never resolves under another of the same name,
/// whose entity hash shares its route's leading bytes (S3a-DESIGN §1.1): the incarnation tag is
/// the hash's last four bytes, all identity.
#[test]
fn an_id_minted_under_another_identity_with_the_same_route_does_not_resolve() {
    let first = [0x5a; 16];
    let mut second = first;
    second[12..].copy_from_slice(&[0xa5; 4]);
    assert_eq!(first[..12], second[..12], "same route bytes and more");
    let id = message_id(&first, 7);
    assert_eq!(parse_message_id(&first, &id), Some(7));
    assert_eq!(parse_message_id(&second, &id), None);
    let token = Token {
        offset: 7,
        lease_gen: 3,
    };
    let minted = lease_token(&first, token);
    assert_eq!(parse_lease_token(&first, &minted), Some(token));
    assert_eq!(parse_lease_token(&second, &minted), None);
}

/// A queue's jitter seed is its entity hash's identity bits (S3a-DESIGN §1.1), so two queues whose
/// leading bytes agree, as every queue of a deep shard's do, still jitter apart.
#[test]
fn a_queues_jitter_seed_is_drawn_from_its_identity_bits() {
    let first = [0x5a; 16];
    let mut second = first;
    second[8..].copy_from_slice(&[0xa5; 8]);
    assert_eq!(jitter_seed(&first), u64::from_le_bytes([0x5a; 8]) | 1);
    assert_ne!(jitter_seed(&first), jitter_seed(&second));
}

/// A range row whose skip bitmap holds `offsets`, and its encoding.
fn skip_row(offsets: impl IntoIterator<Item = u64>) -> (range::RangeRow, Vec<u8>) {
    let mut skip = range::Bits::default();
    for off in offsets {
        skip.set(off);
    }
    let row = range::RangeRow {
        skip,
        ..range::RangeRow::default()
    };
    let raw = row.encode();
    (row, raw)
}

/// A bitmap of 127 runs is listed (2 + 4 * 127 bytes) and one of 128 is raw (512 bytes), the
/// shorter form each time: the row is 9 header bytes, the skip bitmap's form byte and body, and
/// two empty lists of 3 bytes.
#[test]
fn a_bitmap_is_listed_up_to_127_runs_and_raw_from_128() {
    for (runs, len) in [(127, 9 + 1 + 2 + 4 * 127 + 6), (128, 9 + 1 + 512 + 6)] {
        let (row, raw) = skip_row((0..runs).map(|i| 2 * i));
        assert_eq!(raw.len(), len, "{runs} runs");
        assert_eq!(raw[9], u8::from(runs == 128), "{runs} runs: the form byte");
        assert_eq!(
            range::RangeRow::decode(&raw).unwrap(),
            row,
            "{runs} runs round trip"
        );
    }
}

/// Runs reaching the row's last bit, and a long run after short ones, round trip in 30 bytes.
#[test]
fn long_runs_and_a_run_to_the_rows_end_round_trip() {
    let (row, raw) = skip_row([3, 4, 5, 7].into_iter().chain(2_048..4_096));
    assert_eq!(raw.len(), 9 + 3 + 3 * 4 + 6);
    assert_eq!(range::RangeRow::decode(&raw).unwrap(), row);
}

/// A run list that is not ascending with a gap bit between runs, holds an empty run or runs past
/// the row is refused; a valid one with one gap bit decodes to its offsets.
#[test]
fn a_range_row_with_an_empty_overlapping_adjacent_or_overlong_run_is_refused() {
    let listed = |runs: &[(u16, u16)]| {
        let mut raw = vec![1, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        raw.extend_from_slice(&u16::try_from(runs.len()).unwrap().to_le_bytes());
        for (s, n) in runs {
            raw.extend_from_slice(&s.to_le_bytes());
            raw.extend_from_slice(&n.to_le_bytes());
        }
        raw.extend_from_slice(&[0, 0, 0, 0, 0, 0]);
        range::RangeRow::decode(&raw)
    };
    let (want, _) = skip_row([1, 2, 3, 5]);
    assert_eq!(listed(&[(1, 3), (5, 1)]).unwrap(), want);
    for bad in [
        &[(1, 3), (4, 1)][..],
        &[(1, 3), (3, 1)][..],
        &[(5, 0)][..],
        &[(4_095, 2)][..],
    ] {
        assert!(listed(bad).is_err(), "{bad:?} is refused");
    }
}

#[test]
fn a_bitmap_debugs_as_its_runs() {
    let (row, _) = skip_row([1, 2, 3, 4_095]);
    assert_eq!(format!("{:?}", row.skip), "[(1, 3), (4095, 1)]");
    assert_eq!(format!("{:?}", range::Bits::default()), "[]");
}

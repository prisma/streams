use crate::billing::{
    BillingIdentity, MeterSource, ReadBatch, ReadRow, UsageEnvelope, UsagePayload, month_start_ms,
};
use crate::rollup::{UsageRollup, k_container, k_month, k_source, read_faults};
use slatedb::Db;
use std::sync::Arc;

fn batch(seq: u64, container: &str) -> UsageEnvelope {
    UsageEnvelope {
        v: 1,
        event_id: format!("read/boot/{seq}"),
        event_time_ms: 0,
        emitted_ms: 0,
        cell: "c".into(),
        payload: UsagePayload::ReadBatch(ReadBatch {
            source: MeterSource {
                cell: "c".into(),
                instance: "i".into(),
                boot: "boot".into(),
            },
            seq,
            from_ms: month_start_ms(2026, 7),
            to_ms: month_start_ms(2026, 7) + 100,
            rows: vec![ReadRow {
                identity: BillingIdentity {
                    container_id: container.into(),
                },
                read_payload_bytes: 101,
                read_records: 3,
                read_operations: 2,
                queue_operations: 4,
                append_requests: 5,
            }],
        }),
    }
}

async fn database_rows(db: &Db) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut rows = Vec::new();
    let mut scan = db.scan(..).await.unwrap();
    while let Some(row) = scan.next().await.unwrap() {
        rows.push((row.key.to_vec(), row.value.to_vec()));
    }
    rows
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn one_page_shares_dedupe_month_and_aggregate_state() {
    let db = Arc::new(
        Db::builder(
            "page-shared",
            Arc::new(object_store::memory::InMemory::new()),
        )
        .build()
        .await
        .unwrap(),
    );
    let rollup = UsageRollup::over(db.clone());
    let envelopes = [
        batch(0, "first"),
        batch(0, "first"),
        batch(1, "second"),
        batch(2, "first"),
    ];
    rollup.apply_page(&envelopes, "all-three").await.unwrap();
    assert_eq!(rollup.cursor().await.unwrap().as_deref(), Some("all-three"));
    for (container, batches) in [("first", 2), ("second", 1)] {
        let month = rollup
            .month_row("2026-07", container)
            .await
            .unwrap()
            .unwrap();
        let served = rollup
            .container_row("2026-07", container)
            .await
            .unwrap()
            .unwrap();
        let reads = [101, 3, 2, 4, 5].map(|meter| meter * batches);
        let of_month = [
            month.read_payload_bytes,
            month.read_records,
            month.read_operations,
            month.queue_operations,
            month.append_requests,
        ];
        let of_served = [
            served.read_payload_bytes,
            served.read_records,
            served.read_operations,
            served.queue_operations,
            served.append_requests,
        ];
        assert_eq!((of_month, of_served), (reads, reads), "{container}");
    }
    let before = database_rows(&db).await;
    rollup.apply_page(&envelopes, "all-three").await.unwrap();
    assert_eq!(database_rows(&db).await, before);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_later_envelope_failure_discards_all_earlier_staged_rows() {
    let db = Arc::new(
        Db::builder(
            "page-abandon",
            Arc::new(object_store::memory::InMemory::new()),
        )
        .build()
        .await
        .unwrap(),
    );
    let rollup = UsageRollup::over(db.clone());
    rollup
        .apply_page(&[batch(0, "original")], "before")
        .await
        .unwrap();
    let before = database_rows(&db).await;
    // Each key belongs to the second envelope, after the first has staged a
    // source floor, month, name and project. None may escape the failed page.
    let mut later = batch(0, "late");
    let UsagePayload::ReadBatch(ref mut read) = later.payload else {
        unreachable!()
    };
    read.source.boot = "later-boot".into();
    read.rows[0].identity.container_id = "later-project".into();
    for key in [
        k_source("later-boot"),
        k_month("2026-07", "later-project"),
        k_container("2026-07", "later-project"),
    ] {
        read_faults()
            .lock()
            .unwrap()
            .insert((Arc::as_ptr(&db) as usize, key));
        assert!(
            rollup
                .apply_page(&[batch(1, "original"), later.clone()], "after")
                .await
                .is_err()
        );
        assert_eq!(database_rows(&db).await, before);
    }
    rollup
        .apply_page(&[batch(1, "original"), later], "after")
        .await
        .unwrap();
    assert_eq!(rollup.cursor().await.unwrap().as_deref(), Some("after"));
    assert_eq!(
        rollup
            .month_row("2026-07", "original")
            .await
            .unwrap()
            .unwrap()
            .read_payload_bytes,
        202
    );
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn page_prefetch_loads_unique_keys_for_read_snapshot_and_correction_envelopes() {
    use crate::billing::{ShardProjectSnapshot, UsageCorrection};
    use crate::rollup::{k_shard, stored_index::k_stored};

    let db = Arc::new(
        Db::builder(
            "page-prefetch",
            Arc::new(object_store::memory::InMemory::new()),
        )
        .build()
        .await
        .unwrap(),
    );
    let snap = UsageEnvelope {
        v: 1,
        event_id: "snap/1".into(),
        event_time_ms: 0,
        emitted_ms: 0,
        cell: "c".into(),
        payload: UsagePayload::ShardProject(ShardProjectSnapshot {
            identity: BillingIdentity {
                container_id: "p2".into(),
            },
            shard_home: 7,
            month: "2026-08".into(),
            month_final: false,
            usage_version: 1,
            ingest_payload_bytes_month: 10,
            ingest_records_month: 1,
            storage_byte_ms_month: "0".into(),
            owned_frame_bytes_current: 10,
            storage_accounted_through_ms: 1_000,
        }),
    };
    let corr = UsageEnvelope {
        v: 1,
        event_id: "corr/1".into(),
        event_time_ms: 0,
        emitted_ms: 0,
        cell: "c".into(),
        payload: UsagePayload::UsageCorrection(UsageCorrection {
            identity: BillingIdentity {
                container_id: "p3".into(),
            },
            month: "2026-09".into(),
            reason: "adj".into(),
            correction_id: "c1".into(),
            correction_version: 1,
            source_event_id: "e1".into(),
            created_at_ms: 0,
            ingest_payload_bytes_delta: 0,
            ingest_records_delta: 0,
            read_payload_bytes_delta: 0,
            read_records_delta: 0,
            read_operations_delta: 0,
            queue_operations_delta: 0,
            append_requests_delta: 0,
            storage_byte_ms_delta: "0".into(),
        }),
    };
    db.put(&k_source("boot"), b"42").await.unwrap();
    let envelopes = [batch(0, "first"), snap, corr];
    let mut page = super::Page::new(&db);
    page.prefetch(&envelopes).await.unwrap();
    for expected in [
        k_source("boot"),
        k_month("2026-07", "first"),
        k_container("2026-07", "first"),
        k_shard("p2", 7),
        k_stored("p2"),
        k_month("2026-08", "p2"),
        k_container("2026-08", "p2"),
        k_month("2026-09", "p3"),
        k_container("2026-09", "p3"),
    ] {
        assert!(
            page.prefetched.contains_key(&expected),
            "missing prefetched key {:?}",
            String::from_utf8_lossy(&expected)
        );
    }
    assert_eq!(
        page.load_bytes(&k_source("boot")).await.unwrap().as_deref(),
        Some(b"42".as_slice())
    );
    db.close().await.unwrap();
}

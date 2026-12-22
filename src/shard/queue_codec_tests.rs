use super::*;
use crate::queue::{self, QueueOp};

#[expect(
    clippy::let_underscore_must_use,
    reason = "r08_corrupt_queue_rows_refuse_without_replacing_persisted_state; the fixture closes the database on the way out; a failed close leaves nothing the assertions depend on"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn r08_corrupt_queue_rows_refuse_without_replacing_persisted_state() {
    for case in 0..6 {
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let db = Arc::new(
            crate::keyspace::db_builder(format!("r08-queue-{case}"), store.clone())
                .build()
                .await
                .unwrap(),
        );
        let engine = ShardEngine::start(
            format!("r08-queue-{case}"),
            db.clone(),
            store,
            ShardConfig::default(),
            None,
            Default::default(),
        );
        let hash = [72; 16];
        let (key, value) = match case {
            0 => (queue::config_key(&hash, "c"), b"{".to_vec()),
            1 => (queue::cursor_key(&hash, "c", 1), vec![1]),
            2 => (queue::lease_key(&hash, "c", 1, 0), vec![0; 17]),
            3 | 4 => (queue::fence_key(&hash, "c"), vec![1]),
            _ => (queue::state_prefix(&hash, b'x', "c"), vec![]),
        };
        let mut wb = WriteBatch::new();
        wb.put(&key[..], &value[..]);
        db.write(wb).await.unwrap().await_durable().await.unwrap();
        let op = match case {
            3 => QueueOp::Receive {
                consumer: "c".into(),
                cgen: 1,
                max: 1,
                visibility_ms: 10,
                max_deliveries: 2,
                keys: HashMap::new(),
                covered_to: 0,
            },
            4 => QueueOp::ConfigDeleteStep {
                consumer: "c".into(),
                fence_below: 2,
                max_rows: 10,
                max_bytes: 1000,
            },
            _ => QueueOp::ConfigPut {
                consumer: "c".into(),
                cfg: Default::default(),
            },
        };
        let (resp, received) = oneshot::channel();
        engine
            .commit_group(vec![CommitOp::Queue { hash, op, resp }])
            .await;
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), received)
                .await
                .unwrap()
                .unwrap()
                .is_err(),
            "case {case}"
        );
        assert_eq!(
            db.get(&key[..]).await.unwrap().unwrap().as_ref(),
            value.as_slice(),
            "case {case}"
        );
        if case != 0 {
            assert!(
                db.get(queue::config_key(&hash, "c"))
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        if matches!(case, 1 | 2 | 5) {
            assert!(
                !engine
                    .stream_handle(hash)
                    .await
                    .unwrap()
                    .state
                    .lock()
                    .unwrap()
                    .queue
                    .loaded
            );
        }
        engine.begin_close();
        let _ = db.close().await;
    }
}

#[test]
fn r08_queue_codecs_reject_partial_extensions_and_keep_key_bytes() {
    let hash = [3; 16];
    let key = queue::lease_key(&hash, "a", 0x0102, 0x0304);
    let mut golden = vec![3; 16];
    golden.push(b'S');
    golden.extend_from_slice(b"la\0\0\0\0\0\0\0\x01\x02\0\0\0\0\0\0\x03\x04");
    assert_eq!(key, golden);
    assert_eq!(
        queue::decode_state_key(&hash, b'l', &key).unwrap(),
        ("a", 0x0102, Some(0x0304))
    );
    for width in 0..40 {
        assert_eq!(
            queue::decode_lease(&vec![0; width]).is_some(),
            matches!(width, 16 | 32)
        );
    }
    for width in 0..12 {
        assert_eq!(queue::decode_counter(&vec![0; width]).is_ok(), width == 8);
    }
    for width in 0..key.len() {
        assert!(queue::decode_state_key(&hash, b'l', &key[..width]).is_err());
    }
    let mut extended = key.clone();
    extended.push(0);
    assert!(queue::decode_state_key(&hash, b'l', &extended).is_err());
    let mut invalid_name = key.clone();
    invalid_name[17] = 255;
    assert!(queue::decode_state_key(&hash, b'l', &invalid_name).is_err());
    assert!(queue::decode_state_key(&[4; 16], b'l', &key).is_err());
}

/// An engine whose shard log holds four hundred leases of `consumer` on `hash` in an SST, over a
/// store that counts what it is asked. The log is opened again after its flush, so its block cache
/// starts empty.
async fn leased_engine(
    prefix: &str,
    hash: &[u8; 16],
    consumer: &str,
) -> (Arc<ShardEngine>, Arc<crate::dst::FaultStore>) {
    let store = crate::dst::FaultStore::uniform(
        Arc::new(object_store::memory::InMemory::new()),
        0x1EA5E,
        crate::dst::FaultPlan::CLEAN,
    );
    let open = || crate::keyspace::db_builder(prefix, store.clone()).build();
    let db = open().await.unwrap();
    let mut rows = WriteBatch::new();
    for offset in 0..400u64 {
        let lease = queue::lease_key(hash, consumer, 5, offset);
        rows.put(lease, [[0; 8], offset.to_be_bytes()].concat());
    }
    db.write(rows).await.unwrap();
    db.flush_with_options(slatedb::config::FlushOptions {
        flush_type: slatedb::config::FlushType::MemTable,
    })
    .await
    .unwrap();
    db.close().await.unwrap();
    let engine = ShardEngine::start(
        prefix.to_owned(),
        Arc::new(open().await.unwrap()),
        store.clone(),
        ShardConfig::default(),
        None,
        ShardMaintenance::default(),
    );
    (engine, store)
}

/// `op` on `hash` as its own group, the stream's handle evicted first: its reply, and the shard
/// log's SST GETs it took.
async fn cold_op(
    engine: &Arc<ShardEngine>,
    store: &crate::dst::FaultStore,
    hash: [u8; 16],
    op: QueueOp,
) -> (Result<queue::QueueOut, String>, u64) {
    let gets = || store.count(crate::dst::StoreOp::Get, crate::dst::ObjClass::Sst);
    engine.streams.lock().unwrap().remove(&hash);
    let before = gets();
    let (resp, reply) = oneshot::channel();
    engine
        .commit_group(vec![CommitOp::Queue { hash, op, resp }])
        .await;
    let reply = tokio::time::timeout(std::time::Duration::from_secs(5), reply)
        .await
        .unwrap()
        .unwrap();
    (reply, gets() - before)
}

/// **A cold stream's queue state is read from the store once.** Its handle evicted and loaded
/// again, the second load of the same four hundred leases asks the store for no block.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_repeated_cold_queue_load_reads_its_blocks_from_the_cache() {
    let hash = [0x51; 16];
    let (engine, store) = leased_engine("queue-load-cache", &hash, "c").await;
    let get = || QueueOp::ConfigGet {
        consumer: "c".into(),
    };
    let (_, first) = cold_op(&engine, &store, hash, get()).await;
    assert!(first > 1, "the leases span several blocks: {first} GETs");
    let leases = |engine: &ShardEngine| {
        let handle = engine.resident_handle(&hash).unwrap();
        let state = handle.state.lock().unwrap();
        state.queue.consumers["c"].leases.len()
    };
    assert_eq!(leases(&engine), 400);
    let (_, again) = cold_op(&engine, &store, hash, get()).await;
    assert_eq!(leases(&engine), 400);
    assert_eq!(again, 0, "SST GETs of the second load");
    engine.begin_close();
}

/// **A consumer delete's next step reads the rows it scanned before from the cache.** No lease is
/// below the fence, so both steps walk the same four hundred.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_repeated_consumer_delete_step_reads_its_blocks_from_the_cache() {
    let hash = [0x52; 16];
    let (engine, store) = leased_engine("queue-delete-cache", &hash, "c").await;
    let mut gets = Vec::new();
    for _ in 0..2 {
        let step = QueueOp::ConfigDeleteStep {
            consumer: "c".into(),
            fence_below: 2,
            max_rows: 1_000,
            max_bytes: 1 << 20,
        };
        let (reply, asked) = cold_op(&engine, &store, hash, step).await;
        assert!(reply.is_ok(), "{:?}", reply.err());
        gets.push(asked);
    }
    assert!(gets[0] > 1, "the leases span several blocks: {gets:?}");
    assert_eq!(gets[1], 0, "SST GETs of the second step");
    engine.begin_close();
}

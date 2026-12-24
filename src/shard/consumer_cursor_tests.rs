//! Consumer rows in the commit path (`transaction::consumer_cursor`).
#![cfg(test)]
use super::test_support::{self, cursor_request};
use super::{AppendErr, ShardConfig, ShardEngine};
use crate::consumer_cursor::{
    BEGINNING, Checkpoint, ConsumerCursor, CursorOp, CursorOut, key as row_key,
};

use slatedb::Db;
use std::sync::Arc;
use tokio::sync::oneshot;

const STREAM: [u8; 16] = [72; 16];
const EPOCH: [u8; 16] = [3; 16];

struct Rig {
    engine: Arc<ShardEngine>,
    db: Arc<Db>,
}

type Answer = Result<CursorOut, AppendErr>;

impl Rig {
    async fn start(prefix: &str) -> Self {
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let db = crate::keyspace::db_builder(prefix, store.clone()).build();
        let db = Arc::new(db.await.unwrap());
        let config = ShardConfig::default();
        let engine = ShardEngine::start(
            prefix.into(),
            db.clone(),
            store,
            config,
            None,
            Default::default(),
        );
        Self { engine, db }
    }

    /// `ops` as one group, and the answer of each.
    async fn group(&self, ops: Vec<(&str, CursorOp)>) -> Vec<Answer> {
        let (ops, replies): (Vec<_>, Vec<_>) = ops
            .into_iter()
            .map(|(consumer, op)| cursor_request(STREAM, consumer, op))
            .unzip();
        self.engine.commit_group(ops).await;
        futures_util::future::join_all(replies.into_iter().map(answer)).await
    }

    async fn stored(&self, consumer: &str) -> Option<Vec<u8>> {
        let raw = self.db.get(row_key(&STREAM, consumer)).await.unwrap();
        raw.map(|raw| raw.to_vec())
    }

    async fn stop(self) {
        self.engine.begin_close();
        let wait = std::time::Duration::from_secs(5);
        self.engine.await_terminated(wait).await.unwrap();
    }
}

async fn answer(reply: test_support::CursorAnswer) -> Answer {
    let wait = std::time::Duration::from_secs(5);
    tokio::time::timeout(wait, reply).await.unwrap().unwrap()
}

/// A checkpoint of incarnation `epoch` at `at_ms` naming `routing_key`.
fn put(epoch: [u8; 16], at_ms: i64, routing_key: Option<&str>) -> CursorOp {
    CursorOp::Put(Checkpoint {
        epoch,
        at_ms,
        routing_key: routing_key.map(str::to_owned),
        cursor: None,
    })
}

const DELETE: CursorOp = CursorOp::Delete { epoch: EPOCH };

fn row(epoch: [u8; 16], updated_at_ms: i64, routing_key: Option<&str>) -> ConsumerCursor {
    ConsumerCursor {
        epoch,
        updated_at_ms,
        routing_key: routing_key.map(str::to_owned),
        cursor: BEGINNING.to_owned(),
    }
}

fn written(row: ConsumerCursor, created: bool) -> CursorOut {
    CursorOut::Written { row, created }
}

/// Each operation of a group sees what the one before it left: a consumer is
/// created once, kept by the next checkpoint, deleted once and created again,
/// and the group writes the last row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_groups_operations_on_one_consumer_see_each_other() {
    let rig = Rig::start("cursor-group").await;
    let ops = vec![
        ("c", DELETE),
        ("c", put(EPOCH, 1, Some("k"))),
        ("c", put(EPOCH, 2, None)),
        ("c", DELETE),
        ("c", DELETE),
        ("c", put(EPOCH, 3, None)),
        ("d", put(EPOCH, 4, None)),
    ];
    let answers: Vec<CursorOut> = rig
        .group(ops)
        .await
        .into_iter()
        .map(Result::unwrap)
        .collect();
    let last = row(EPOCH, 3, None);
    let want = [
        CursorOut::Missing,
        written(row(EPOCH, 1, Some("k")), true),
        written(row(EPOCH, 2, Some("k")), false),
        CursorOut::Deleted,
        CursorOut::Missing,
        written(last.clone(), true),
        written(row(EPOCH, 4, None), true),
    ];
    assert_eq!(answers, want);
    assert_eq!(rig.stored("c").await, Some(last.encode()));
    let next = rig.group(vec![("c", put(EPOCH, 5, None))]).await;
    assert_eq!(
        next[0].clone().unwrap(),
        written(row(EPOCH, 5, None), false)
    );
    let durable = rig.engine.durable_cursor(&STREAM, "c").await.unwrap();
    assert_eq!(durable, Some(row(EPOCH, 5, None)));
    assert_eq!(
        rig.group(vec![("c", DELETE)]).await[0].clone().unwrap(),
        CursorOut::Deleted
    );
    assert_eq!(rig.stored("c").await, None);
    rig.stop().await;
}

/// A row of another incarnation is no consumer of this one: a delete leaves
/// it and a checkpoint replaces it whole, as a creation. A cursor of another
/// routing key than the consumer names writes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_row_of_another_incarnation_is_absent_and_a_foreign_cursor_writes_nothing() {
    let rig = Rig::start("cursor-incarnation").await;
    let old = row([9; 16], 7, Some("old"));
    rig.db
        .put(row_key(&STREAM, "c"), old.encode())
        .await
        .unwrap();
    assert_eq!(
        rig.group(vec![("c", DELETE)]).await[0].clone().unwrap(),
        CursorOut::Missing
    );
    assert_eq!(rig.stored("c").await, Some(old.encode()), "left as it was");
    let mut foreign = row(EPOCH, 8, Some("new"));
    foreign.cursor = "bm90IGEgY3Vyc29yIG9mIHRoaXMga2V5LCBidXQgbG9uZyBlbm91Z2g".to_owned();
    let op = CursorOp::Put(Checkpoint {
        epoch: EPOCH,
        at_ms: 8,
        routing_key: foreign.routing_key,
        cursor: Some(foreign.cursor),
    });
    let ops = vec![("c", op), ("c", put(EPOCH, 9, None))];
    let answers: Vec<CursorOut> = rig
        .group(ops)
        .await
        .into_iter()
        .map(Result::unwrap)
        .collect();
    let fresh = row(EPOCH, 9, None);
    assert_eq!(answers, [CursorOut::WrongKey, written(fresh.clone(), true)]);
    assert_eq!(rig.stored("c").await, Some(fresh.encode()));
    rig.stop().await;
}

/// A corrupt row refuses its consumer's operations, is not replaced, and
/// refuses nothing else of its group.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_corrupt_consumer_row_refuses_its_own_operations_and_stays() {
    let rig = Rig::start("cursor-corrupt").await;
    rig.db.put(row_key(&STREAM, "bad"), b"{").await.unwrap();
    let ops = vec![
        ("bad", put(EPOCH, 1, None)),
        ("good", put(EPOCH, 2, None)),
        ("bad", DELETE),
    ];
    let answers = rig.group(ops).await;
    let corrupt = |answer: &Answer| matches!(answer, Err(AppendErr::Internal(m)) if m == "corrupt consumer row");
    assert!(corrupt(&answers[0]) && corrupt(&answers[2]), "{answers:?}");
    assert_eq!(
        answers[1].clone().unwrap(),
        written(row(EPOCH, 2, None), true)
    );
    assert_eq!(rig.stored("bad").await, Some(b"{".to_vec()));
    assert!(rig.engine.durable_cursor(&STREAM, "bad").await.is_err());
    rig.stop().await;
}

/// R03: an answer derived from a row its group staged shares the group's
/// failure, and waits for its durable dispatch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn r03_a_consumer_answer_shares_its_groups_failure_and_dispatch() {
    let rig = Rig::start("cursor-group-failure").await;
    let ops = || vec![("c", put(EPOCH, 1, None)), ("c", put(EPOCH, 2, None))];
    rig.engine.fail_next_group_for(STREAM);
    for refused in rig.group(ops()).await {
        assert!(
            matches!(&refused, Err(AppendErr::Internal(m)) if m.contains("group write failed")),
            "{refused:?}"
        );
    }
    assert_eq!(rig.stored("c").await, None, "the consumer never existed");
    let dispatch = rig.engine.test_hold_dispatch().await;
    let (ops, mut replies): (Vec<_>, Vec<_>) = ops()
        .into_iter()
        .map(|(c, op)| cursor_request(STREAM, c, op))
        .unzip();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        rig.engine.commit_group(ops),
    )
    .await
    .expect("cursor group must not wait on held dispatch");
    for reply in &mut replies {
        assert!(matches!(
            reply.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
    }
    drop(dispatch);
    let answers = futures_util::future::join_all(replies.into_iter().map(answer)).await;
    assert_eq!(
        answers[0].clone().unwrap(),
        written(row(EPOCH, 1, None), true)
    );
    assert_eq!(
        answers[1].clone().unwrap(),
        written(row(EPOCH, 2, None), false)
    );
    rig.stop().await;
}

/// A group reads its consumers' rows together, each once: with every read
/// held open, eight consumers' are in flight at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn a_group_reads_its_consumers_rows_together_each_once() {
    let rig = Rig::start("cursor-together").await;
    let held = test_support::hold_consumer_reads("cursor-together");
    let names: Vec<String> = (0..8).map(|n| format!("c{n}")).collect();
    let twice = names.iter().chain(&names);
    let ops = twice
        .map(|name| (name.as_str(), put(EPOCH, 1, None)))
        .collect();
    let watch = async {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while held.in_flight() < names.len() && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let together = held.most_in_flight();
        held.release();
        together
    };
    let (answers, together) = futures_util::future::join(rig.group(ops), watch).await;
    assert_eq!((together, held.total()), (names.len(), names.len()));
    let created = answers
        .into_iter()
        .filter(|a| matches!(a, Ok(CursorOut::Written { created: true, .. })))
        .count();
    assert_eq!(created, names.len());
    rig.stop().await;
}

/// `ShardEngine::durable_cursor` reads at `DurabilityLevel::Remote`: an
/// unflushed memtable write is invisible until `db.flush()` makes it durable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
async fn durable_cursor_ignores_unflushed_memtable_writes() {
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let db = crate::keyspace::db_builder("cursor-durable-filter", store.clone())
        .with_settings(slatedb::config::Settings {
            flush_interval: None,
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    let db = Arc::new(db);
    let engine = ShardEngine::start(
        "cursor-durable-filter".into(),
        db.clone(),
        store,
        ShardConfig::default(),
        None,
        Default::default(),
    );
    let gate = engine.test_hold_dispatch().await;
    let (op, reply) = cursor_request(STREAM, "c", put(EPOCH, 42, Some("k")));
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        engine.commit_group(vec![op]),
    )
    .await
    .expect("cursor group must not wait on held dispatch");
    assert_eq!(
        engine.durable_cursor(&STREAM, "c").await.unwrap(),
        None,
        "unflushed consumer cursor must not be served as durable"
    );
    db.flush().await.unwrap();
    drop(gate);
    answer(reply).await.unwrap();
    assert_eq!(
        engine.durable_cursor(&STREAM, "c").await.unwrap(),
        Some(row(EPOCH, 42, Some("k"))),
        "flushed consumer cursor is served as durable"
    );
    engine.begin_close();
    engine
        .await_terminated(std::time::Duration::from_secs(5))
        .await
        .unwrap();
}

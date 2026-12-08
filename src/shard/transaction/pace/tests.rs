#![cfg(test)]
use tokio::sync::mpsc;

use super::queued;
use crate::shard::{CommitOp, SealFenceReq};
use crate::topology::gate::pace::Paced;

/// An operation for the queue: a seal fence, the smallest `CommitOp` to build.
fn op() -> Paced {
    let (resp, _) = tokio::sync::oneshot::channel();
    Paced::Direct(
        CommitOp::SealFence(SealFenceReq {
            hash: [0; 16],
            generation: 1,
            resp,
        }),
        None,
    )
}

/// **Ending the pace takes what is still in its queue** (pr206's `queued` survivor): an operation
/// sent before the end is moved out and keeps the pace from ending; with none, it ends.
#[test]
fn what_is_still_queued_keeps_the_pace_from_ending() {
    let (tx, mut rx) = mpsc::channel(4);
    let mut left = Vec::new();
    assert!(
        queued(&mut rx, &mut left),
        "nothing queued: the pace may end"
    );
    assert!(tx.try_send(op()).is_ok() && tx.try_send(op()).is_ok());
    assert!(!queued(&mut rx, &mut left), "two queued: it may not");
    assert_eq!(left.len(), 2, "both moved out, in order");
    assert!(
        queued(&mut rx, &mut Vec::new()),
        "then nothing is left in the queue"
    );
}

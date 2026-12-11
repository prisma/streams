//! Route grammar unit tests for `POST /v1/queues/{name}:ops` (edge change #289).
#![cfg(test)]

use super::{Resource, parse};

#[test]
fn ops_verb_parses_as_a_queue_verb() {
    assert_eq!(
        parse("jobs:ops").unwrap(),
        ("jobs".into(), Resource::QueueVerb("ops"))
    );
    assert_eq!(
        parse("team/jobs:ops").unwrap(),
        ("team/jobs".into(), Resource::QueueVerb("ops"))
    );
}

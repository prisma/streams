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

#[test]
fn ops_wire_accepts_json_unicode_escaped_op_tag() {
    let raw = r#"{"ops":[{"op":"se\u006ed","messages":[{"body":{"n":1}}]},{"op":"st\u0061ts"}]}"#;
    let parsed: crate::application::queues::OpsInput =
        serde_json::from_str(raw).expect("RFC 8259 unicode escapes in op tag must parse");
    assert_eq!(parsed.ops.len(), 2);
}

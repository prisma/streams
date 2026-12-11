//! The request documents of the queue routes (docs/QUEUES-DESIGN.md §11,
//! the first release's HTTP contract): decoded here, checked by the
//! workflows that take them. Unknown fields are refused.
use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::value::RawValue;

/// One message to send: exactly one of `body` (JSON) and `bodyBase64`;
/// at most one of `deliverAt` and `delayMs`.
#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SendInput {
    #[serde(default)]
    pub(crate) body: Option<Box<RawValue>>,
    #[serde(default)]
    pub(crate) body_base64: Option<String>,
    #[serde(default)]
    pub(crate) content_type: Option<String>,
    #[serde(default)]
    // mt-lint: allow(name-keyed-map): message headers, keyed by header name; no stream identity
    pub(crate) headers: Option<BTreeMap<String, String>>,
    #[serde(default)]
    pub(crate) key: Option<String>,
    #[serde(default)]
    pub(crate) dedup_key: Option<String>,
    #[serde(default)]
    pub(crate) deliver_at: Option<i64>,
    #[serde(default)]
    pub(crate) delay_ms: Option<i64>,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SendBatchInput {
    pub(crate) messages: Vec<SendInput>,
}

/// A claim of the default group; every field optional (§6.1).
#[derive(Deserialize, Debug, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ClaimInput {
    #[serde(default)]
    pub(crate) max: Option<i64>,
    #[serde(default)]
    pub(crate) max_bytes: Option<i64>,
    #[serde(default)]
    pub(crate) lease_ms: Option<i64>,
    #[serde(default)]
    pub(crate) wait_ms: Option<i64>,
}

#[derive(Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub(crate) enum SettleVerb {
    Ack,
    Retry,
    Extend,
    Fail,
    Discard,
    Release,
}

/// One settle operation by lease token (§6.2). `error` text is accepted
/// and not stored: the first release stores the `code` only.
#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SettleOp {
    pub(crate) token: String,
    pub(crate) op: SettleVerb,
    #[serde(default)]
    pub(crate) delay_ms: Option<i64>,
    #[serde(default)]
    pub(crate) lease_ms: Option<i64>,
    #[serde(default)]
    pub(crate) code: Option<String>,
    #[serde(default)]
    pub(crate) error: Option<String>,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SettleInput {
    pub(crate) ops: Vec<SettleOp>,
}

#[derive(Deserialize, Debug, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct IdsInput {
    #[serde(default)]
    pub(crate) ids: Vec<String>,
}

#[derive(Deserialize, Debug, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct RedriveInput {
    #[serde(default)]
    pub(crate) ids: Vec<String>,
    #[serde(default)]
    pub(crate) all: bool,
    #[serde(default)]
    pub(crate) limit: Option<usize>,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct WakeupInput {
    pub(crate) url: String,
}

/// One operation inside `POST /v1/queues/{name}:ops` (edge change #289).
///
/// Deserialized from a `RawValue` slice rather than `#[serde(tag = "op")]`
/// because `SendInput.body` uses `Box<RawValue>`, which cannot deserialize
/// through serde's internal `Content` buffer.
#[derive(Debug)]
pub(crate) enum QueueOpInput {
    Send { messages: Vec<SendInput> },
    Settle { ops: Vec<SettleOp> },
    Claim(ClaimInput),
    Stats,
}

#[derive(Deserialize)]
struct OpTag<'a> {
    #[serde(borrow)]
    op: std::borrow::Cow<'a, str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SendOpWire {
    #[serde(rename = "op")]
    _op: String,
    messages: Vec<SendInput>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SettleOpWire {
    #[serde(rename = "op")]
    _op: String,
    ops: Vec<SettleOp>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ClaimOpWire {
    #[serde(rename = "op")]
    _op: String,
    #[serde(default)]
    max: Option<i64>,
    #[serde(default)]
    max_bytes: Option<i64>,
    #[serde(default)]
    lease_ms: Option<i64>,
    #[serde(default)]
    wait_ms: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StatsOpWire {
    #[serde(rename = "op")]
    _op: String,
}

impl<'de> Deserialize<'de> for QueueOpInput {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(deserializer)?;
        let text = raw.get();
        let tag: OpTag<'_> = serde_json::from_str(text).map_err(serde::de::Error::custom)?;
        match tag.op.as_ref() {
            "send" => {
                let wire: SendOpWire =
                    serde_json::from_str(text).map_err(serde::de::Error::custom)?;
                Ok(Self::Send {
                    messages: wire.messages,
                })
            }
            "settle" => {
                let wire: SettleOpWire =
                    serde_json::from_str(text).map_err(serde::de::Error::custom)?;
                Ok(Self::Settle { ops: wire.ops })
            }
            "claim" => {
                let wire: ClaimOpWire =
                    serde_json::from_str(text).map_err(serde::de::Error::custom)?;
                Ok(Self::Claim(ClaimInput {
                    max: wire.max,
                    max_bytes: wire.max_bytes,
                    lease_ms: wire.lease_ms,
                    wait_ms: wire.wait_ms,
                }))
            }
            "stats" => {
                let _: StatsOpWire =
                    serde_json::from_str(text).map_err(serde::de::Error::custom)?;
                Ok(Self::Stats)
            }
            other => Err(serde::de::Error::unknown_variant(
                other,
                &["send", "settle", "claim", "stats"],
            )),
        }
    }
}

/// Request document for `POST /v1/queues/{name}:ops` (edge change #289).
#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct OpsInput {
    pub(crate) ops: Vec<QueueOpInput>,
}

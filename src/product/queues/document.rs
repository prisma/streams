//! A queue request's document, decoded once: the overload gates look into the
//! ones whose content decides which gate they meet (`overload`), and the
//! handler takes the same value. A document that does not decode is refused
//! where its handler takes it, after the request's queue and key are checked,
//! as it always was.
use axum::http::Method;
use bytes::Bytes;
use serde::de::DeserializeOwned;

use super::Resource;
use crate::application::queues::{
    ClaimInput, FailureClass, IdsInput, QueueFailure, RedriveInput, SendBatchInput, SendInput,
    SettleInput, WakeupInput, fail,
};
use crate::native_queue::QueueConfig;

type Decoded<T> = Result<T, QueueFailure>;

/// The document a request's resource and method take.
pub(super) enum Document {
    /// The request takes none: whatever its body holds is not read.
    None,
    Create(Decoded<QueueConfig>),
    Update(Decoded<serde_json::Value>),
    Send(Decoded<SendInput>),
    SendBatch(Decoded<SendBatchInput>),
    Claim(Decoded<ClaimInput>),
    Settle(Decoded<SettleInput>),
    Redrive(Decoded<RedriveInput>),
    /// The message ids of a cancel, a discard or a republish.
    Ids(Decoded<IdsInput>),
    Wakeup(Decoded<WakeupInput>),
}

impl Document {
    pub(super) fn decode(resource: &Resource, method: &Method, body: &Bytes) -> Self {
        match resource {
            Resource::Queue if method == Method::PUT => Self::Create(
                optional(body)
                    .map_err(|f| fail(FailureClass::Invalid, "invalid_config", f.message)),
            ),
            Resource::Queue if method == Method::PATCH => Self::Update(required(body)),
            Resource::Messages => Self::Send(required(body)),
            Resource::MessagesBatch => Self::SendBatch(required(body)),
            Resource::GroupVerb("claim") => Self::Claim(optional(body)),
            Resource::GroupVerb("settle") => Self::Settle(required(body)),
            Resource::GroupVerb("redrive") => Self::Redrive(optional(body)),
            Resource::GroupVerb("discard") | Resource::QueueVerb(_) => Self::Ids(optional(body)),
            Resource::GroupView("wakeup") if method == Method::PUT => Self::Wakeup(required(body)),
            Resource::Queue
            | Resource::Message(_)
            | Resource::GroupVerb(_)
            | Resource::GroupView(_) => Self::None,
        }
    }
}

/// A document an empty body leaves at its default.
fn optional<T: DeserializeOwned + Default>(body: &Bytes) -> Decoded<T> {
    if body.is_empty() {
        return Ok(T::default());
    }
    required(body)
}

fn required<T: DeserializeOwned>(body: &Bytes) -> Decoded<T> {
    serde_json::from_slice(body).map_err(|e| {
        fail(
            FailureClass::Invalid,
            "invalid_body",
            format!("request document: {e}"),
        )
    })
}

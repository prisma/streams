//! An internal caller's append to a stream this instance does not own (A3).
//!
//! A request from outside reaches a stream's owner through the forward
//! layer. An append the server itself issues (a consumer's dead-letter
//! copy) has no forward: it ran on the caller's instance and failed when
//! the target stream's segment lived on another one, so in a cell of two
//! or more instances a poisoned message's lease was retained forever.
//! [`InternalAppend`] runs the append here and, when the target segment is
//! another instance's, relays it once to that owner over
//! `/v1/internal/segment-append` under its own operation.
//!
//! The relay is bound to the target's incarnation (project, epoch, segment
//! and identity headers, as every fleet-internal call), carries the
//! command's producer and request hash so the owner's dedupe decides a
//! repeat exactly as a local append's would, and is never relayed again.
use super::{AppendCode, AppendCommand, AppendFailure, AppendOutcome, AppendResult, AppendService};
use super::{FailureClass, fail};
use crate::application::read_remote::InternalTarget;
use crate::registry::StreamDesc;

/// The largest body an internal append relays: a dead-letter copy embeds
/// one stored record.
const RELAY_BODY_MAX: usize = 4 << 20;

/// The append service as an internal caller uses it: local, or relayed to
/// the target segment's owner.
pub(crate) struct InternalAppend(AppendService);

/// A relayed append's body: the command's fields that travel.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct WireAppend {
    /// The append body, base64.
    pub body: String,
    pub content_type: Option<String>,
    pub routing_key: String,
    /// `(id, epoch, seq)`.
    pub producer: Option<(String, u64, u64)>,
    /// The request hash, hex.
    pub request_hash: Option<String>,
    pub sequence: Option<String>,
    pub ts_hint_ms: Option<i64>,
    pub key_version: u32,
}

/// A relayed append's answer.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) enum WireAppended {
    Done {
        seg_id: u32,
        materialized: bool,
        next_offset: u64,
        last_offset: u64,
        duplicate: bool,
        closed: bool,
        producer: Option<(u64, u64)>,
        appended_records: usize,
    },
    Refused {
        /// The failure's code, as `AppendCode::as_str` spells it.
        code: String,
        /// Whether the target definitively rejected the append.
        definitive: bool,
        message: String,
        retry_after: Option<u64>,
    },
}

impl WireAppend {
    fn of(command: &AppendCommand) -> Self {
        use base64::Engine;
        let producer = command.producer.as_ref();
        WireAppend {
            body: base64::engine::general_purpose::STANDARD.encode(&command.body),
            content_type: command.content_type.clone(),
            routing_key: command.routing_key.clone(),
            producer: producer.map(|p| (p.id.clone(), p.epoch, p.seq)),
            request_hash: command.request_hash.map(|hash| crate::crypto::hex(&hash)),
            sequence: command.sequence.clone(),
            ts_hint_ms: command.ts_hint_ms,
            key_version: command.key_version,
        }
    }

    /// The command this relayed append is at the owner, for the
    /// incarnation `desc` the request is bound to. `None` when a field
    /// does not decode.
    pub(crate) fn command(
        self,
        desc: &StreamDesc,
        key: crate::crypto::StreamKey,
    ) -> Option<AppendCommand> {
        use base64::Engine;
        let body = base64::engine::general_purpose::STANDARD
            .decode(&self.body)
            .ok()?;
        let request_hash = match self.request_hash {
            Some(hex) => {
                let raw = crate::crypto::unhex(&hex)?;
                Some(<[u8; 16]>::try_from(raw).ok()?)
            }
            None => None,
        };
        let producer = self
            .producer
            .map(|(id, epoch, seq)| crate::shard::ProducerReq {
                id,
                epoch,
                seq,
                request_hash,
            });
        Some(AppendCommand {
            sref: desc.sref(),
            expected_epoch: Some(desc.epoch()),
            key,
            body: body.into(),
            producer,
            content_type: self.content_type,
            routing_key: self.routing_key,
            close: false,
            seal_auth: None,
            request_hash,
            sequence: self.sequence,
            ts_hint_ms: self.ts_hint_ms,
            key_version: self.key_version,
            close_identity: None,
            body_charge: None,
        })
    }
}

impl WireAppended {
    pub(crate) fn of(result: &AppendResult) -> Self {
        match result {
            Ok(done) => WireAppended::Done {
                seg_id: done.seg_id,
                materialized: done.materialized,
                next_offset: done.next_offset,
                last_offset: done.last_offset,
                duplicate: done.duplicate,
                closed: done.closed,
                producer: done.producer,
                appended_records: done.appended_records,
            },
            Err(failure) => WireAppended::Refused {
                code: failure.code.as_str().to_string(),
                definitive: failure.definitively_rejected(),
                message: failure.message.clone(),
                retry_after: failure.retry_after,
            },
        }
    }

    /// The owner's answer as the caller's own append would have answered.
    /// A refusal keeps what its caller decides on: whether the producer's
    /// sequence was already used, and whether the rejection is definitive.
    fn result(self, descriptor: StreamDesc) -> AppendResult {
        match self {
            WireAppended::Done {
                seg_id,
                materialized,
                next_offset,
                last_offset,
                duplicate,
                closed,
                producer,
                appended_records,
            } => Ok(AppendOutcome {
                seg_id,
                materialized,
                next_offset,
                last_offset,
                duplicate,
                closed,
                producer,
                appended_records,
                descriptor,
            }),
            WireAppended::Refused {
                code,
                definitive,
                message,
                retry_after,
            } => {
                let reused = AppendCode::ProducerSequenceReused;
                let (class, code) = match (code == reused.as_str(), definitive) {
                    (true, _) => (FailureClass::Conflict, reused),
                    (false, true) => (FailureClass::Invalid, AppendCode::InvalidBody),
                    (false, false) => (FailureClass::Unavailable, AppendCode::Internal),
                };
                let mut failure = AppendFailure::new(class, code, message);
                failure.retry_after = retry_after;
                Err(failure)
            }
        }
    }
}

fn unreachable_owner(why: impl std::fmt::Display) -> AppendFailure {
    AppendFailure::new(
        FailureClass::Unavailable,
        AppendCode::Internal,
        format!("the target stream's owner did not complete the append: {why}"),
    )
    .retry(1)
}

impl AppendService {
    /// This service as an internal caller uses it.
    pub(crate) fn internal(self) -> InternalAppend {
        InternalAppend(self)
    }
}

fn is_relayable(close: bool, body_len: usize) -> bool {
    !close && body_len <= RELAY_BODY_MAX
}

impl InternalAppend {
    /// The append, here or at the target segment's owner. A close is never
    /// relayed, nor a body over the relay's bound: those keep the local
    /// answer.
    pub(crate) async fn execute(&self, command: AppendCommand) -> AppendResult {
        let relayable = is_relayable(command.close, command.body.len());
        let wire = relayable.then(|| WireAppend::of(&command));
        let (sref, key) = (command.sref.clone(), command.key.clone());
        let routing_key = command.routing_key.clone();
        let local = self.0.execute(command).await;
        let (Err(failure), Some(wire)) = (&local, wire) else {
            return local;
        };
        let Some(owner) = failure
            .owner
            .clone()
            .filter(|_| failure.code == AppendCode::NotOwner)
        else {
            return local;
        };
        let desc = match self.0.registry.get(&sref).await {
            Ok(Some(desc)) => desc,
            Ok(None) => {
                return fail(
                    FailureClass::Missing,
                    AppendCode::NotFound,
                    "stream not found",
                );
            }
            Err(error) => return Err(unreachable_owner(error)),
        };
        let seg_id = desc.resolve_segment(&routing_key).seg_id;
        let Some(target) = InternalTarget::of(&desc, seg_id) else {
            return local;
        };
        let call = crate::application::peer_call::PeerCall {
            peer: &self.0.lifecycle.topology.peer,
            target: &target,
            key: Some(crate::application::peer_call::key_header(&key)),
            timeout: std::time::Duration::from_secs(15),
        };
        let name = crate::peer::encode_stream_name_path(&desc.name);
        let path = format!("segment-append/{name}");
        let answered = call.post(&owner, &path, &wire).await;
        let (status, body) = answered.map_err(unreachable_owner)?;
        if status != 200 {
            return Err(unreachable_owner(format!("{owner} answered {status}")));
        }
        let answered: WireAppended = serde_json::from_slice(&body).map_err(unreachable_owner)?;
        answered.result(desc)
    }
}

#[cfg(test)]
mod tests {
    use super::{AppendCode, AppendFailure, FailureClass, WireAppended};

    fn refused(failure: AppendFailure) -> AppendFailure {
        let wire = WireAppended::of(&Err(failure));
        let json = serde_json::to_string(&wire).unwrap();
        let back: WireAppended = serde_json::from_str(&json).unwrap();
        let descriptor = crate::sse::feed::tests::test_desc("relay");
        back.result(descriptor).err().unwrap()
    }

    /// A relayed refusal keeps what the dead-letter handoff decides on: a
    /// reused producer sequence (the copy already committed) and whether
    /// the rejection is definitive (the lease is blocked, not retried).
    #[test]
    fn a_relayed_refusal_keeps_its_callers_decisions() {
        let reused = AppendCode::ProducerSequenceReused;
        let failure = refused(AppendFailure::new(FailureClass::Conflict, reused, "used"));
        assert_eq!(failure.code, reused);
        assert!(failure.definitively_rejected());
        let sealed = AppendFailure::new(FailureClass::Conflict, AppendCode::Sealed, "sealed");
        let failure = refused(sealed);
        assert!(
            failure.definitively_rejected(),
            "a sealed target rejects for good"
        );
        assert_ne!(failure.code, reused);
        let busy = AppendFailure::new(FailureClass::Capacity, AppendCode::Overloaded, "busy");
        let failure = refused(busy.retry(2));
        assert!(!failure.definitively_rejected());
        assert_eq!(failure.retry_after, Some(2));
        // A gap is a conflict the committer may yet accept: never definitive.
        let gap = AppendFailure::new(FailureClass::Conflict, AppendCode::ProducerGap, "gap");
        assert!(!refused(gap).definitively_rejected());
        assert!(super::is_relayable(false, super::RELAY_BODY_MAX));
        assert!(!super::is_relayable(true, 0));
        assert!(!super::is_relayable(false, super::RELAY_BODY_MAX + 1));
        assert!(!super::is_relayable(true, super::RELAY_BODY_MAX + 1));
    }
}

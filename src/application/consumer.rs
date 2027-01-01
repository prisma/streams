//! Stream consumers (layout 10): each is one durable cursor of a reader, kept
//! in the stream's root shard (`crate::consumer_cursor`). An operation is
//! authorized against the stream's live incarnation and its key before it
//! touches the row; records are read through the ordinary read surface, and a
//! cursor is checked to be this stream's before it is stored.
use crate::application::creation::desc_alive;
use crate::consumer_cursor::{BEGINNING, Checkpoint, ConsumerCursor, CursorOp, CursorOut};
use crate::crypto::StreamKey;
use crate::product_cursor::KeyCursor;
use crate::registry::StreamDesc;
use crate::shard::AppendErr;
use crate::tenant::{Scope, TenantStreamRef};
use std::sync::Arc;

/// The longest routing key, as an append and a read take.
const MAX_ROUTING_KEY: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailureClass {
    Invalid,
    Denied,
    Missing,
    Conflict,
    Unavailable,
    Internal,
}

#[derive(Debug)]
pub(crate) struct ConsumerFailure {
    pub(crate) class: FailureClass,
    pub(crate) code: &'static str,
    pub(crate) message: String,
    pub(crate) retryable: bool,
    pub(crate) owner: Option<String>,
    pub(crate) auth: Option<Box<crate::auth::AuthError>>,
}

/// A refusal the same request meets again.
fn refused(class: FailureClass, code: &'static str, message: &str) -> ConsumerFailure {
    ConsumerFailure {
        class,
        code,
        message: message.to_owned(),
        retryable: false,
        owner: None,
        auth: None,
    }
}

/// A failure to serve; the operation is safe to send again.
fn unavailable(class: FailureClass, code: &'static str, message: &str) -> ConsumerFailure {
    ConsumerFailure {
        retryable: true,
        ..refused(class, code, message)
    }
}

fn missing() -> ConsumerFailure {
    let message = "no such consumer; create it with PUT";
    refused(FailureClass::Missing, "consumer_not_found", message)
}

fn wrong_cursor() -> ConsumerFailure {
    refused(
        FailureClass::Invalid,
        "invalid_cursor",
        "cursor must be \"beginning\" or a Prisma-Next-Cursor this stream returned for the consumer's routing key",
    )
}

impl From<crate::auth::AuthError> for ConsumerFailure {
    fn from(error: crate::auth::AuthError) -> Self {
        let message = "consumer authorization refused";
        ConsumerFailure {
            auth: Some(Box::new(error)),
            ..refused(FailureClass::Denied, "unauthorized", message)
        }
    }
}

impl From<crate::shard_directory::ResolveError> for ConsumerFailure {
    fn from(error: crate::shard_directory::ResolveError) -> Self {
        use crate::shard_directory::ResolveError;
        match error {
            ResolveError::NotOwner { owner, .. } => ConsumerFailure {
                owner: Some(owner),
                ..unavailable(
                    FailureClass::Conflict,
                    "not_stream_owner",
                    "another instance owns the stream's root shard; retry through the router",
                )
            },
            ResolveError::Opening { .. } => unavailable(
                FailureClass::Unavailable,
                "temporarily_unavailable",
                "shard not currently serving here; retry",
            ),
            ResolveError::OpenFailed { prefix, error } => unavailable(
                FailureClass::Unavailable,
                "temporarily_unavailable",
                &format!("open shard {prefix}: {error}"),
            ),
        }
    }
}

/// A group that a move or a split refused wrote nothing, and a checkpoint or
/// a deletion sent twice leaves what one leaves, so every refusal is
/// retryable — except corrupt stored consumer row data, which fails closed.
impl From<AppendErr> for ConsumerFailure {
    fn from(error: AppendErr) -> Self {
        match error {
            AppendErr::Moved | AppendErr::Splitting => unavailable(
                FailureClass::Unavailable,
                "temporarily_unavailable",
                "the stream's root shard is moving; retry",
            ),
            AppendErr::Internal(message) if is_corrupt_cursor_message(&message) => {
                refused(FailureClass::Internal, "internal", &message)
            }
            AppendErr::Internal(message) => unavailable(
                FailureClass::Unavailable,
                "temporarily_unavailable",
                &message,
            ),
            other => internal(&format!("{other:?}")),
        }
    }
}

/// Maximum wait for a single consumer cursor committer write or remote read
/// (matching `APPEND_TIMEOUT` and `QUEUE_OP_TIMEOUT`; edge change #329).
const CURSOR_OP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

fn is_corrupt_cursor_message(message: &str) -> bool {
    message.starts_with("corrupt consumer row") || message.starts_with("Data error:")
}

pub(crate) fn cursor_read_error(error: &slatedb::Error) -> ConsumerFailure {
    if error.kind() == slatedb::ErrorKind::Data {
        refused(FailureClass::Internal, "internal", &error.to_string())
    } else {
        unavailable(
            FailureClass::Unavailable,
            "temporarily_unavailable",
            &error.to_string(),
        )
    }
}

pub(crate) fn registry_read_error(error: &object_store::Error) -> ConsumerFailure {
    if crate::registry::cache::is_corrupt_descriptor(error) {
        refused(FailureClass::Internal, "internal", &error.to_string())
    } else {
        unavailable(
            FailureClass::Unavailable,
            "temporarily_unavailable",
            &error.to_string(),
        )
    }
}

fn internal(message: &str) -> ConsumerFailure {
    unavailable(FailureClass::Internal, "internal", message)
}

pub(crate) enum ConsumerAccess<'a> {
    Account(&'a crate::auth::RequestPrincipal),
    Deployment,
}

impl ConsumerAccess<'_> {
    /// Refuse unless the caller holds one of `scopes` in the stream's own
    /// project, and its grant covers the stream.
    fn require(
        &self,
        stream: &crate::tenant::TenantStreamRef,
        scopes: &[Scope],
    ) -> Result<(), ConsumerFailure> {
        let Self::Account(principal) = self else {
            return Ok(());
        };
        if &principal.project_id != stream.project_id() {
            let message = "consumer project mismatch";
            return Err(refused(FailureClass::Denied, "unauthorized", message));
        }
        principal.require_any(scopes)?;
        principal.require_stream(stream.name().as_str())?;
        Ok(())
    }
}

impl crate::auth::RequestPrincipal {
    /// The principal holds one of `scopes`; the refusal names the first.
    pub(crate) fn require_any(&self, scopes: &[Scope]) -> Result<(), crate::auth::AuthError> {
        let held = |scope: &Scope| self.require(*scope).is_ok();
        match scopes.first() {
            Some(first) if !scopes.iter().any(held) => self.require(*first),
            _ => Ok(()),
        }
    }
}

/// Who asks for which consumer, as the request named them.
pub(crate) struct ConsumerRequest<'a> {
    pub(crate) stream: crate::tenant::TenantStreamRef,
    pub(crate) consumer: String,
    pub(crate) key: String,
    pub(crate) access: ConsumerAccess<'a>,
}

#[derive(serde::Deserialize, Default)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct CheckpointInput {
    cursor: Option<String>,
    routing_key: Option<String>,
}

#[derive(Clone)]
pub(crate) struct ConsumerService {
    pub(crate) registry: Arc<crate::registry::Registry>,
    pub(crate) shards: crate::shard_directory::ShardDirectory,
}

/// A consumer of a live stream, constructed only after the stream's key and
/// the caller's authority were verified.
struct Authorized {
    engine: Arc<crate::shard::ShardEngine>,
    desc: StreamDesc,
    key: StreamKey,
    consumer: String,
}

impl Authorized {
    async fn submit(self, op: CursorOp) -> Result<CursorOut, ConsumerFailure> {
        let hash = self.desc.storage_hash();
        match tokio::time::timeout(
            CURSOR_OP_TIMEOUT,
            self.engine.submit_cursor(hash, self.consumer, op),
        )
        .await
        {
            Ok(out) => out.map_err(ConsumerFailure::from),
            Err(_) => Err(unavailable(
                FailureClass::Unavailable,
                "temporarily_unavailable",
                "consumer operation timed out; retry",
            )),
        }
    }

    /// Whether `cursor` is one this stream's reads minted, for
    /// `routing_key` when one is named. The token names its own key's hash,
    /// which its signature covers.
    fn minted(&self, cursor: &str, routing_key: Option<&str>) -> bool {
        let named = match routing_key {
            Some(key) => Some(crate::crypto::RoutingKeyHash::of(key).0),
            None => crate::consumer_cursor::key_hash_of(cursor),
        };
        let epoch = self.desc.epoch();
        let project = &self.desc.project_id;
        cursor == BEGINNING
            || named.is_some_and(|hash| {
                KeyCursor::decode(cursor, project, &self.key, &epoch, &hash).is_ok()
            })
    }
}

impl ConsumerService {
    /// Checkpoint a consumer, creating it on its first: the row as written
    /// and whether this created it. Unconditional: the last checkpoint wins,
    /// and an omitted field keeps its stored value.
    pub(crate) async fn put(
        &self,
        request: ConsumerRequest<'_>,
        input: CheckpointInput,
    ) -> Result<(ConsumerCursor, bool), ConsumerFailure> {
        let CheckpointInput {
            cursor,
            routing_key,
        } = input;
        let to = self
            .authorize(request, &[Scope::ConsumersConfigure])
            .await?;
        if routing_key
            .as_ref()
            .is_some_and(|k| k.len() > MAX_ROUTING_KEY)
        {
            let message = "routing key exceeds 1,024 bytes";
            return Err(refused(
                FailureClass::Invalid,
                "invalid_routing_key",
                message,
            ));
        }
        let mine = |cursor: &String| to.minted(cursor, routing_key.as_deref());
        if !cursor.as_ref().is_none_or(mine) {
            return Err(wrong_cursor());
        }
        let checkpoint = Checkpoint {
            epoch: to.desc.epoch(),
            at_ms: crate::shard::now_ms(),
            routing_key,
            cursor,
        };
        match to.submit(CursorOp::Put(checkpoint)).await? {
            CursorOut::Written { row, created } => Ok((row, created)),
            CursorOut::WrongKey => Err(wrong_cursor()),
            CursorOut::Deleted | CursorOut::Missing => Err(internal("a checkpoint deleted a row")),
        }
    }

    /// A consumer's durable checkpoint.
    pub(crate) async fn get(
        &self,
        request: ConsumerRequest<'_>,
    ) -> Result<ConsumerCursor, ConsumerFailure> {
        let scopes = [Scope::MetadataRead, Scope::ConsumersPull];
        let at = self.authorize(request, &scopes).await?;
        let row = match tokio::time::timeout(
            CURSOR_OP_TIMEOUT,
            at.engine
                .durable_cursor(&at.desc.storage_hash(), &at.consumer),
        )
        .await
        {
            Ok(res) => res.map_err(|e| cursor_read_error(&e))?,
            Err(_) => {
                return Err(unavailable(
                    FailureClass::Unavailable,
                    "temporarily_unavailable",
                    "consumer read timed out; retry",
                ));
            }
        };
        row.filter(|row| row.epoch == at.desc.epoch())
            .ok_or_else(missing)
    }

    pub(crate) async fn delete(&self, request: ConsumerRequest<'_>) -> Result<(), ConsumerFailure> {
        let of = self
            .authorize(request, &[Scope::ConsumersConfigure])
            .await?;
        let epoch = of.desc.epoch();
        match of.submit(CursorOp::Delete { epoch }).await? {
            CursorOut::Deleted => Ok(()),
            CursorOut::Missing => Err(missing()),
            CursorOut::Written { .. } | CursorOut::WrongKey => {
                Err(internal("a deletion wrote a row"))
            }
        }
    }

    /// The caller's authority, the stream's live incarnation, its key, then
    /// its root shard's engine here.
    async fn authorize(
        &self,
        request: ConsumerRequest<'_>,
        scopes: &[Scope],
    ) -> Result<Authorized, ConsumerFailure> {
        let ConsumerRequest {
            stream,
            consumer,
            key,
            access,
        } = request;
        access.require(&stream, scopes)?;
        let desc = match self.registry.get(&stream).await {
            Ok(Some(desc)) if desc_alive(&desc) => desc,
            Ok(_) => {
                let message = "stream not found";
                return Err(refused(FailureClass::Missing, "not_found", message));
            }
            Err(e) => return Err(registry_read_error(&e)),
        };
        if desc.init.is_some() {
            return Err(unavailable(
                FailureClass::Unavailable,
                "creating",
                "stream is still being created; retry",
            ));
        }
        let key = StreamKey::from_b64(&key)
            .ok()
            .filter(|key| key.fingerprint(&desc.epoch()) == desc.key_fingerprint)
            .ok_or_else(|| {
                let message = "encryption key mismatch";
                refused(FailureClass::Denied, "wrong_key", message)
            })?;
        let external = crate::shard_directory::Adoption::External;
        let engine = self
            .shards
            .resolve_routed(&desc.route_hash().0, external)
            .await?;
        let desc = if self.registry.is_fresh_match(&desc) {
            desc
        } else {
            self.revalidate_authorized(&stream, &key, &desc).await?
        };
        Ok(Authorized {
            engine,
            desc,
            key,
            consumer,
        })
    }

    pub(crate) async fn revalidate_authorized(
        &self,
        stream: &TenantStreamRef,
        key: &StreamKey,
        original: &StreamDesc,
    ) -> Result<StreamDesc, ConsumerFailure> {
        let fresh = match self.registry.get_revalidated_all(stream).await {
            Ok(Some(desc)) if desc_alive(&desc) => desc,
            Ok(_) => {
                return Err(refused(
                    FailureClass::Missing,
                    "not_found",
                    "stream not found",
                ));
            }
            Err(e) => return Err(registry_read_error(&e)),
        };
        if fresh.init.is_some() {
            return Err(unavailable(
                FailureClass::Unavailable,
                "creating",
                "stream is still being created; retry",
            ));
        }
        if key.fingerprint(&fresh.epoch()) != fresh.key_fingerprint {
            return Err(refused(
                FailureClass::Denied,
                "wrong_key",
                "encryption key mismatch",
            ));
        }
        if fresh.epoch() != original.epoch() {
            return Err(unavailable(
                FailureClass::Unavailable,
                "temporarily_unavailable",
                "stream incarnation changed; retry",
            ));
        }
        Ok(fresh)
    }
}

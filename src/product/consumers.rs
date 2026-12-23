//! Stream consumers on the product surface (WIRE-MATRIX §2.12-§2.14): `PUT`
//! checkpoints a consumer's cursor, `GET` returns it, `DELETE` removes it.
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;

use super::{AppState, ProductAuthorization, answers, auth_failure_response, perr};
use crate::application::consumer::{
    CheckpointInput, ConsumerAccess, ConsumerFailure, ConsumerRequest, ConsumerService,
    FailureClass,
};
use crate::consumer_cursor::ConsumerCursor;

/// Who calls: the entry's authorization, the request's headers and its body.
type Caller<'a> = (&'a ProductAuthorization, &'a HeaderMap, &'a Bytes);

enum Operation {
    Put,
    Get,
    Delete,
}

impl AppState {
    /// Serve `method` on `consumer` of `stream`.
    pub(super) async fn consumer_entry(
        &self,
        stream: crate::tenant::TenantStreamRef,
        consumer: String,
        method: (&Method, Option<&str>),
        caller: Caller<'_>,
    ) -> Response {
        let operation = match method {
            (&Method::PUT, None) => Operation::Put,
            (&Method::GET, None) => Operation::Get,
            (&Method::DELETE, None) => Operation::Delete,
            _ => {
                return perr(
                    StatusCode::METHOD_NOT_ALLOWED,
                    "method_not_allowed",
                    "consumers accept PUT, GET and DELETE",
                    None,
                    false,
                );
            }
        };
        self.consumer_operation(operation, stream, consumer, caller)
            .await
            .unwrap_or_else(|refusal| *refusal)
    }

    async fn consumer_operation(
        &self,
        operation: Operation,
        stream: crate::tenant::TenantStreamRef,
        consumer: String,
        (authorization, headers, body): Caller<'_>,
    ) -> Result<Response, Box<Response>> {
        let access = match authorization {
            ProductAuthorization::Principal(principal) => ConsumerAccess::Account(principal),
            ProductAuthorization::Deployment => ConsumerAccess::Deployment,
            ProductAuthorization::Preflight => {
                let message = "consumer authorization required";
                let status = StatusCode::FORBIDDEN;
                return Err(Box::new(perr(status, "unauthorized", message, None, false)));
            }
        };
        let name = consumer.clone();
        let service = ConsumerService {
            registry: self.registry.clone(),
            shards: self.shards.clone(),
        };
        let request = ConsumerRequest {
            stream,
            consumer,
            key: super::require_product_key(headers)?,
            access,
        };
        let answered = match operation {
            Operation::Put => {
                let (row, created) = service.put(request, checkpoint(body)?).await?;
                let status = if created {
                    StatusCode::CREATED
                } else {
                    StatusCode::OK
                };
                rendered(status, &name, &row)
            }
            Operation::Get => rendered(StatusCode::OK, &name, &service.get(request).await?),
            Operation::Delete => {
                service.delete(request).await?;
                let no_store = [(header::CACHE_CONTROL, "no-store")];
                (StatusCode::NO_CONTENT, no_store).into_response()
            }
        };
        Ok(answered)
    }
}

impl From<ConsumerFailure> for Box<Response> {
    fn from(error: ConsumerFailure) -> Self {
        Box::new(failed(error))
    }
}

/// A checkpoint's body; an empty one checkpoints nothing it names.
fn checkpoint(body: &Bytes) -> Result<CheckpointInput, Box<Response>> {
    if body.is_empty() {
        return Ok(CheckpointInput::default());
    }
    serde_json::from_slice(body).map_err(|e| {
        let message = format!("consumer checkpoint: {e}");
        Box::new(perr(
            StatusCode::BAD_REQUEST,
            "invalid_config",
            &message,
            None,
            false,
        ))
    })
}

fn rendered(status: StatusCode, consumer: &str, row: &ConsumerCursor) -> Response {
    let body = serde_json::json!({
        "name": consumer,
        "cursor": row.cursor,
        "routingKey": row.routing_key,
        "updatedAt": row.updated_at_ms,
    });
    let mut response = answers::json_ok_no_store(&body);
    *response.status_mut() = status;
    response
}

pub(super) fn failed(error: ConsumerFailure) -> Response {
    if let Some(auth) = error.auth {
        return auth_failure_response(&auth);
    }
    let status = match error.class {
        FailureClass::Invalid => StatusCode::BAD_REQUEST,
        FailureClass::Denied => StatusCode::FORBIDDEN,
        FailureClass::Missing => StatusCode::NOT_FOUND,
        FailureClass::Conflict => StatusCode::CONFLICT,
        FailureClass::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        FailureClass::Internal => StatusCode::INTERNAL_SERVER_ERROR,
    };
    let mut response = perr(status, error.code, &error.message, None, error.retryable);
    if error.code == "wrong_key" {
        response = crate::audit::tag(response, "wrong_key");
    }
    if let Some(owner) = error.owner.and_then(|v| HeaderValue::from_str(&v).ok()) {
        response.headers_mut().insert("streams-replay-to", owner);
    }
    answers::retry_unavailable(error.code, response)
}

#[cfg(test)]
mod tests {
    use super::failed;
    use crate::application::consumer::{ConsumerFailure, FailureClass};

    #[test]
    fn only_a_wrong_key_is_tagged_for_the_audit() {
        let make = |class, code| ConsumerFailure {
            class,
            code,
            message: "m".to_owned(),
            retryable: false,
            owner: None,
            auth: None,
        };
        let tag = |r: &axum::response::Response| {
            r.extensions()
                .get::<crate::audit::DenialTag>()
                .map(|t| t.code)
        };
        let wrong = failed(make(FailureClass::Denied, "wrong_key"));
        let missing = failed(make(FailureClass::Missing, "consumer_not_found"));
        assert_eq!(
            (wrong.status().as_u16(), tag(&wrong)),
            (403, Some("wrong_key"))
        );
        assert_eq!((missing.status().as_u16(), tag(&missing)), (404, None));
    }
}

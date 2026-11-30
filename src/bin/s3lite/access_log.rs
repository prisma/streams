//! s3lite's access log: one JSON line per S3 request, for bench evidence.
//!
//! The rig's per-second store rows count requests by class; this log names
//! each request, so a leg can list what a window asked of the store by object
//! path, with its byte range, start, duration, status and bytes, and how many
//! were in flight. The stats endpoints (`/_s3lite/...`) are not S3 requests
//! and are not logged.

use std::fs::File;
use std::io::{LineWriter, Write as _};
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::body::HttpBody as _;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::header;
use axum::middleware::{self, Next};
use axum::response::Response;
use serde::Serialize;
use std::net::SocketAddr;

/// The open log. Each request's line is written whole under the lock, so
/// lines from concurrent requests never interleave.
pub(crate) struct AccessLog {
    out: Mutex<LineWriter<File>>,
}

/// One request's line. Times are microseconds: `start_us` since the Unix
/// epoch when the request arrived, `dur_us` until its response was ready (the
/// injected latency included). Bytes are the bodies' exact lengths, 0 when
/// a body's length is not known up front. `peer` is the client's address
/// (null when the request came through no connection).
#[derive(Serialize)]
struct Line<'a> {
    peer: Option<String>,
    start_us: u64,
    dur_us: u64,
    method: &'a str,
    path: &'a str,
    range: Option<&'a str>,
    status: u16,
    bytes_in: u64,
    bytes_out: u64,
}

impl AccessLog {
    /// Create (or truncate) the log at `path`.
    pub(crate) fn create(path: &Path) -> std::io::Result<Arc<Self>> {
        Ok(Arc::new(AccessLog {
            out: Mutex::new(LineWriter::new(File::create(path)?)),
        }))
    }

    /// Append `line`. A failed write is reported, never silent: a log with
    /// gaps must not pass for a whole one.
    fn write(&self, line: &Line<'_>) {
        let mut text = match serde_json::to_vec(line) {
            Ok(text) => text,
            Err(error) => {
                eprintln!("s3lite access log: unencodable line: {error}");
                return;
            }
        };
        text.push(b'\n');
        let mut out = self.out.lock().unwrap_or_else(PoisonError::into_inner);
        if let Err(error) = out.write_all(&text) {
            eprintln!("s3lite access log: write failed: {error}");
        }
    }
}

/// `router` with every S3 request it answers written to `log`.
pub(crate) fn layer(router: Router, log: Arc<AccessLog>) -> Router {
    router.layer(middleware::from_fn_with_state(log, record))
}

/// Microseconds since the Unix epoch.
fn unix_us(at: SystemTime) -> u64 {
    at.duration_since(UNIX_EPOCH).map_or(0, |since| {
        u64::try_from(since.as_micros()).unwrap_or(u64::MAX)
    })
}

/// The body bytes a response puts on the wire: none for a HEAD (the server
/// drops its body), else the body's exact length, 0 when that is not known.
fn wire_bytes_out(method: &axum::http::Method, response: &Response) -> u64 {
    if method == axum::http::Method::HEAD {
        return 0;
    }
    response.body().size_hint().exact().unwrap_or(0)
}

async fn record(State(log): State<Arc<AccessLog>>, request: Request, next: Next) -> Response {
    if request.uri().path().starts_with("/_s3lite/") {
        return next.run(request).await;
    }
    let start_us = unix_us(SystemTime::now());
    let clock = Instant::now();
    let peer = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|info| info.0.ip().to_string());
    let method = request.method().clone();
    let path = request.uri().path_and_query().map_or_else(
        || request.uri().path().to_string(),
        |path| path.as_str().to_string(),
    );
    let range = request
        .headers()
        .get(header::RANGE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let bytes_in = request.body().size_hint().exact().unwrap_or(0);
    let response = next.run(request).await;
    log.write(&Line {
        peer,
        start_us,
        dur_us: u64::try_from(clock.elapsed().as_micros()).unwrap_or(u64::MAX),
        method: method.as_str(),
        path: &path,
        range: range.as_deref(),
        status: response.status().as_u16(),
        bytes_in,
        bytes_out: wire_bytes_out(&method, &response),
    });
    response
}

#[cfg(test)]
#[path = "access_log/tests.rs"]
mod tests;

//! s3lite: a minimal in-memory S3-compatible server with injected latency.
//!
//! Implements enough of the S3 REST API for both SlateDB (via the
//! `object_store` AWS client: conditional PUTs, range GETs, ListObjectsV2,
//! multipart uploads, batch delete) and the existing Prisma Streams R2 client
//! (plain PUT/GET/HEAD/DELETE/ListV2). Authorization headers are ignored.
//!
//! Every S3 operation sleeps `--latency-ms` (default 25) before executing to
//! emulate object-store round-trip latency. `GET /_s3lite/stats` (no latency)
//! reports op counts for PUT-amplification comparisons.
//!
//! This root owns only the command line; the emulator is `s3lite/emulator.rs`.

use std::time::Duration;

use clap::Parser;

// The emulator is test code in every test build: this binary's own tests
// and the provider contract suite, which compiles the same file.
#[cfg(not(test))]
#[path = "s3lite/emulator.rs"]
mod emulator;
#[cfg(test)]
#[path = "s3lite/emulator.rs"]
mod emulator;

#[path = "s3lite/access_log.rs"]
mod access_log;

#[derive(Parser, Debug)]
#[command(name = "s3lite")]
struct Args {
    #[arg(long, default_value = "127.0.0.1:9500")]
    listen: String,
    /// Injected latency per S3 operation, in milliseconds.
    #[arg(long, default_value_t = 25)]
    latency_ms: u64,
    /// Bench mode: PUTs whose key contains this substring AND ends in
    /// ".sst" are acknowledged but their bodies dropped (metadata kept,
    /// GET returns 500). Only for SSTs that nothing reads again: not for
    /// the server's history databases, whose compactor is always on and
    /// reads SST bodies back. Never used in correctness tests.
    #[arg(long)]
    discard_substr: Option<String>,
    /// Bench evidence: write one JSON line per S3 request to this file
    /// (method, path, range, start, duration, status, bytes).
    #[arg(long)]
    access_log: Option<std::path::PathBuf>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let mut app = emulator::router(emulator::AppState::new(
        Duration::from_millis(args.latency_ms),
        args.discard_substr,
    ));
    if let Some(path) = &args.access_log {
        app = access_log::layer(app, access_log::AccessLog::create(path)?);
    }
    let listener = tokio::net::TcpListener::bind(&args.listen).await?;
    eprintln!(
        "s3lite listening on {} (latency {}ms per op)",
        args.listen, args.latency_ms
    );
    emulator::serve::serve(listener, app).await?;
    Ok(())
}

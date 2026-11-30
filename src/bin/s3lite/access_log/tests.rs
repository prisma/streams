#![cfg(test)]

use super::{AccessLog, layer};
use crate::emulator::{AppState, router};
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode};
use hyper::service::Service as _;
use hyper_util::service::TowerToHyperService;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn now_us() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros(),
    )
    .unwrap()
}

/// One request through the logged router: its status and the body bytes the
/// client received.
async fn send(
    service: &TowerToHyperService<axum::Router>,
    method: Method,
    uri: &str,
    range: Option<&str>,
    body: &'static str,
) -> (StatusCode, usize) {
    let mut request = Request::builder().method(method).uri(uri);
    if let Some(range) = range {
        request = request.header("range", range);
    }
    let response = service
        .call(request.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (status, bytes.len())
}

/// **Every S3 request s3lite answers is one access-log line** naming its
/// method, full path with query, byte range, start, duration (the injected
/// latency included), status and the bytes each way; the stats endpoints are
/// not logged.
#[tokio::test]
async fn every_s3_request_is_one_line_with_its_path_range_timing_status_and_bytes() {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path =
        std::env::temp_dir().join(format!("s3lite-access-{}-{nanos}.log", std::process::id()));
    let state = AppState::new(Duration::from_millis(5), None);
    let service = TowerToHyperService::new(layer(router(state), AccessLog::create(&path).unwrap()));

    let before = now_us();
    let sst = "/b/shards/root-27/compacted/01.sst";
    let put = send(&service, Method::PUT, sst, None, "abcdefg").await;
    let ranged = send(&service, Method::GET, sst, Some("bytes=2-4"), "").await;
    let head = send(&service, Method::HEAD, "/b/registry/missing.json", None, "").await;
    let list = send(
        &service,
        Method::GET,
        "/b?list-type=2&prefix=shards%2F",
        None,
        "",
    )
    .await;
    let stats = send(&service, Method::GET, "/_s3lite/stats", None, "").await;
    let after = now_us();
    assert_eq!(
        [put, ranged, head, stats].map(|(status, _)| status),
        [
            StatusCode::OK,
            StatusCode::PARTIAL_CONTENT,
            StatusCode::NOT_FOUND,
            StatusCode::OK
        ]
    );
    assert_eq!((ranged.1, list.0), (3, StatusCode::OK));

    let text = std::fs::read_to_string(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    let lines: Vec<serde_json::Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        lines.len(),
        4,
        "one line per S3 request, stats not logged: {text:?}"
    );
    let fields: Vec<_> = lines
        .iter()
        .map(|line| {
            (
                line["method"].as_str().unwrap().to_string(),
                line["path"].as_str().unwrap().to_string(),
                line["range"].as_str().map(str::to_string),
                line["status"].as_u64().unwrap(),
                line["bytes_in"].as_u64().unwrap(),
                line["bytes_out"].as_u64().unwrap(),
            )
        })
        .collect();
    let some = |text: &str| Some(text.to_string());
    assert_eq!(
        fields,
        vec![
            ("PUT".into(), sst.into(), None, 200, 7, put.1 as u64),
            ("GET".into(), sst.into(), some("bytes=2-4"), 206, 0, 3),
            (
                "HEAD".into(),
                "/b/registry/missing.json".into(),
                None,
                404,
                0,
                head.1 as u64
            ),
            (
                "GET".into(),
                "/b?list-type=2&prefix=shards%2F".into(),
                None,
                200,
                0,
                list.1 as u64
            ),
        ]
    );
    assert!(
        lines.iter().all(|line| line["peer"].is_null()),
        "no connection, no peer: {text:?}"
    );
    let mut last = before;
    for line in &lines {
        let start = line["start_us"].as_u64().unwrap();
        let dur = line["dur_us"].as_u64().unwrap();
        assert!(
            start >= last && start + dur <= after,
            "start {start} dur {dur} in {before}..{after}"
        );
        assert!(
            dur >= 5_000,
            "the duration includes the injected 5 ms latency: {dur} us"
        );
        last = start;
    }
}

/// **A served request's line names the client it came from**: the listener
/// puts each connection's peer address on its requests.
#[tokio::test]
async fn a_served_requests_line_names_the_peer_it_came_from() {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!("s3lite-peer-{}-{nanos}.log", std::process::id()));
    let app = layer(
        router(AppState::new(Duration::ZERO, None)),
        AccessLog::create(&path).unwrap(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let client = Box::pin(async move {
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        client
            .head(format!("http://{addr}/b/missing"))
            .send()
            .await
            .unwrap()
            .status()
    });
    let server = Box::pin(crate::emulator::serve::serve(listener, app));
    let status = match futures_util::future::select(client, server).await {
        futures_util::future::Either::Left((status, _server)) => status,
        futures_util::future::Either::Right((ended, _client)) => {
            panic!("the listener ended first: {ended:?}")
        }
    };
    assert_eq!(status, reqwest::StatusCode::NOT_FOUND);
    let text = std::fs::read_to_string(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    let lines: Vec<serde_json::Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        lines.len(),
        1,
        "one line per S3 request, stats not logged: {text:?}"
    );
    assert_eq!(
        (
            lines[0]["peer"].as_str(),
            lines[0]["path"].as_str(),
            lines[0]["status"].as_u64()
        ),
        (Some("127.0.0.1"), Some("/b/missing"), Some(404))
    );
}

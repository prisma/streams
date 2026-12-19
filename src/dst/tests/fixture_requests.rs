//! Fixture requests.

pub(super) const RIG_KEY_B64: &str = "BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc="; // skey() = [7u8; 32]

/// How long a response may take. A consumer pull answers by its own
/// `waitMs` (absent: at once), so it gets that plus twenty seconds: a pull
/// whose wait never ends (a wait that always walks again) fails by name
/// well inside the mutation leg's 90 s test timeout instead of after a
/// minute. Every other request gets sixty seconds, far past the longest
/// legitimate answer (a 25 s long-poll).
fn answer_bound(path: &str, body: &[u8]) -> std::time::Duration {
    let route = path.split('?').next().unwrap_or(path);
    if !route.ends_with(":pull") {
        return std::time::Duration::from_secs(60);
    }
    let wait_ms = serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .and_then(|doc| doc["waitMs"].as_u64())
        .unwrap_or(0);
    std::time::Duration::from_millis(wait_ms) + std::time::Duration::from_secs(20)
}

/// Minimal HTTP/1.1 client: returns (status, lowercased headers, body).
/// The whole response, bounded by `answer_bound`: a handler that never
/// answers fails the test by name instead of hanging it (a hung DST once
/// held a CI runner for an hour; the h1 head deadline never runs while a
/// request is in flight, so nothing server-side ends such a wait).
async fn response_bytes(
    s: &mut tokio::net::TcpStream,
    method: &str,
    path: &str,
    bound: std::time::Duration,
) -> Vec<u8> {
    use tokio::io::AsyncReadExt;
    let mut buf = Vec::new();
    let read = tokio::time::timeout(bound, s.read_to_end(&mut buf));
    match read.await {
        Err(_) => panic!(
            "{method} {path}: no complete response within {bound:?} ({} bytes so far)",
            buf.len()
        ),
        // A peer RESET after a complete response is normal on macOS when
        // the server closes while the client still has unread request
        // bytes queued; treat it as end-of-response and let the parse
        // judge completeness (a truncated read fails at the header
        // terminator).
        Ok(Err(e)) if e.kind() != std::io::ErrorKind::ConnectionReset || buf.is_empty() => {
            panic!("{method} {path}: response read: {e}")
        }
        Ok(_) => buf,
    }
}

async fn send_http(
    addr: std::net::SocketAddr,
    (method, path): (&str, &str),
    extra: &[(&str, &str)],
    body: &[u8],
    default_key: Option<(&str, &str)>,
) -> (u16, std::collections::HashMap<String, String>, Vec<u8>) {
    use tokio::io::AsyncWriteExt;
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut req = format!("{method} {path} HTTP/1.1\r\nhost: {addr}\r\nconnection: close\r\n");
    if let Some((hk, hv)) = default_key
        && !extra.iter().any(|(k, _)| k.eq_ignore_ascii_case(hk))
    {
        req.push_str(&format!("{hk}: {hv}\r\n"));
    }
    req.push_str(&format!("content-length: {}\r\n", body.len()));
    for (k, v) in extra {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    if body.len() <= 64 * 1024 {
        let mut wire = req.into_bytes();
        wire.extend_from_slice(body);
        s.write_all(&wire).await.unwrap();
    } else {
        s.write_all(req.as_bytes()).await.unwrap();
        s.write_all(body).await.unwrap();
    }
    let buf = response_bytes(&mut s, method, path, answer_bound(path, body)).await;
    let split = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("header terminator");
    let head = String::from_utf8_lossy(&buf[..split]).to_string();
    let mut lines = head.split("\r\n");
    let status: u16 = lines
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let mut headers = std::collections::HashMap::new();
    for l in lines {
        if let Some((k, v)) = l.split_once(':') {
            headers.insert(k.trim().to_lowercase(), v.trim().to_string());
        }
    }
    let mut raw_body = buf[split + 4..].to_vec();
    if headers.get("transfer-encoding").map(|v| v == "chunked") == Some(true) {
        let mut out = Vec::new();
        let mut rest: &[u8] = &raw_body;
        while let Some(le) = rest.windows(2).position(|w| w == b"\r\n") {
            let n =
                usize::from_str_radix(std::str::from_utf8(&rest[..le]).unwrap_or("0").trim(), 16)
                    .unwrap_or(0);
            if n == 0 {
                break;
            }
            let start = le + 2;
            out.extend_from_slice(&rest[start..start + n]);
            rest = &rest[start + n + 2..];
        }
        raw_body = out;
    }
    (status, headers, raw_body)
}

pub(super) async fn hreq(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    extra: &[(&str, &str)],
    body: &[u8],
) -> (u16, std::collections::HashMap<String, String>, Vec<u8>) {
    // The rig key is supplied by default, but a caller that passes its OWN
    // stream-encryption-key must not end up sending two.
    send_http(
        addr,
        (method, path),
        extra,
        body,
        Some(("stream-encryption-key", RIG_KEY_B64)),
    )
    .await
}

/// One page of a keyed/keyless read. Returns (status, headers, records).
pub(super) async fn read_page(
    addr: std::net::SocketAddr,
    stream: &str,
    key: Option<&str>,
    tok: Option<&str>,
) -> (
    u16,
    std::collections::HashMap<String, String>,
    Vec<serde_json::Value>,
) {
    // Keyed pages go through the PRODUCT route (the singular route is
    // the default-key view only); the product route's cursor parameter
    // accepts the same opaque tokens the lineage reader emits, so these
    // tests still drive the lineage machinery directly.
    let (st, h, b) = match key {
        Some(k) => {
            let mut path = format!("/v1/streams/{stream}/records?routingKey={k}");
            if let Some(t) = tok {
                path.push_str(&format!("&cursor={t}"));
            }
            preq(
                addr,
                "GET",
                &path,
                &[("prisma-encryption-key", PRISMA_KEY)],
                b"",
            )
            .await
        }
        None => {
            let mut path = format!("/v1/stream/{stream}?x=1");
            if let Some(t) = tok {
                path.push_str(&format!("&offset={t}"));
            }
            hreq(addr, "GET", &path, &[], b"").await
        }
    };
    let recs = if b.is_empty() {
        Vec::new()
    } else {
        serde_json::from_slice::<Vec<serde_json::Value>>(&b).unwrap_or_default()
    };
    (st, h, recs)
}

/// Drain a key fully, asserting NO page ever reports closure. Returns
/// (records, final headers).
pub(super) async fn drain_no_closure(
    addr: std::net::SocketAddr,
    stream: &str,
    key: Option<&str>,
) -> (
    Vec<serde_json::Value>,
    std::collections::HashMap<String, String>,
) {
    let mut tok: Option<String> = None;
    let mut out = Vec::new();
    for _ in 0..64 {
        let (st, h, recs) = read_page(addr, stream, key, tok.as_deref()).await;
        assert!(st == 200 || st == 204, "page status {st}");
        assert!(
            !h.contains_key("stream-closed") && !h.contains_key("prisma-sealed"),
            "a transition must never report closure (headers: {h:?})"
        );
        out.extend(recs);
        // Keyed pages come from the product surface (Prisma-*), keyless
        // ones from the raw surface (Stream-*).
        let nxt = h
            .get("prisma-next-cursor")
            .or_else(|| h.get("stream-next-offset"))
            .cloned();
        let utd = h
            .get("prisma-up-to-date")
            .or_else(|| h.get("stream-up-to-date"))
            .map(|v| v == "true")
            == Some(true);
        if utd || nxt.is_none() || nxt == tok {
            return (out, h);
        }
        tok = nxt;
    }
    panic!("drain did not settle");
}

// ---- product-surface foundation (spec Stages 7/8 core + clean switch) --

pub(super) const PRISMA_KEY: &str = "BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=";

/// The consumer's incarnation token from GET (round 17: DELETE names
/// an incarnation, never a name). Callers on a Deleting/Deleted record
/// must capture the token BEFORE deletion begins.
pub(super) async fn consumer_version(
    addr: std::net::SocketAddr,
    stream: &str,
    cname: &str,
) -> String {
    let (st, h, _) = preq(
        addr,
        "GET",
        &format!("/v1/streams/{stream}/consumers/{cname}"),
        &[("prisma-encryption-key", PRISMA_KEY)],
        b"",
    )
    .await;
    assert_eq!(st, 200, "consumer_version: GET {stream}/{cname} -> {st}");
    h.get("prisma-consumer-version")
        .expect("prisma-consumer-version header")
        .clone()
}

pub(super) async fn preq(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    extra: &[(&str, &str)],
    body: &[u8],
) -> (u16, std::collections::HashMap<String, String>, Vec<u8>) {
    send_http(addr, (method, path), extra, body, None).await
}

/// Create a JSON product stream with `PRISMA_KEY` and assert `201`.
pub(super) async fn create_json_stream(addr: std::net::SocketAddr, name: &str) {
    let (st, _, b) = preq(
        addr,
        "PUT",
        &format!("/v1/streams/{name}"),
        &[("prisma-encryption-key", PRISMA_KEY)],
        br#"{"format":{"kind":"json"}}"#,
    )
    .await;
    assert_eq!(
        st,
        201,
        "create {name}: {st} {}",
        String::from_utf8_lossy(&b)
    );
}

/// Append one record to product stream `name` with `PRISMA_KEY` and optional routing key; assert `200`.
pub(super) async fn post_record(
    addr: std::net::SocketAddr,
    name: &str,
    rkey: Option<&str>,
    body: &[u8],
) {
    let path = format!("/v1/streams/{name}/records");
    let (st, _, b) = match rkey {
        Some(k) => {
            preq(
                addr,
                "POST",
                &path,
                &[
                    ("prisma-encryption-key", PRISMA_KEY),
                    ("prisma-routing-key", k),
                ],
                body,
            )
            .await
        }
        None => {
            preq(
                addr,
                "POST",
                &path,
                &[("prisma-encryption-key", PRISMA_KEY)],
                body,
            )
            .await
        }
    };
    assert!(
        st == 200 || st == 204,
        "append {name}: {st} {}",
        String::from_utf8_lossy(&b)
    );
}

/// Create consumer `cname` on product stream `name` with `PRISMA_KEY` and assert `201`.
pub(super) async fn create_consumer(
    addr: std::net::SocketAddr,
    name: &str,
    cname: &str,
    cfg: &[u8],
) {
    let (st, _, b) = preq(
        addr,
        "PUT",
        &format!("/v1/streams/{name}/consumers/{cname}"),
        &[("prisma-encryption-key", PRISMA_KEY)],
        cfg,
    )
    .await;
    assert_eq!(
        st,
        201,
        "create consumer {name}/{cname}: {st} {}",
        String::from_utf8_lossy(&b)
    );
}

/// `GET path` with `extra` until an answer is not 200, and that answer: a
/// request bucket's burst on the wire. At least `burst` are served first,
/// and no more than that plus what `per_sec` refilled while they ran.
pub(super) async fn past_the_burst(
    addr: std::net::SocketAddr,
    path: &str,
    extra: &[(&str, &str)],
    burst: u32,
    per_sec: u32,
) -> (u16, std::collections::HashMap<String, String>, Vec<u8>) {
    let start = std::time::Instant::now();
    for served in 0..1_000u32 {
        let answer = preq(addr, "GET", path, extra, b"").await;
        if answer.0 != 200 {
            let most = f64::from(burst) + start.elapsed().as_secs_f64() * f64::from(per_sec);
            let within = served >= burst && f64::from(served) <= most;
            assert!(
                within,
                "{served} served before a refusal, {burst} to {most}"
            );
            return answer;
        }
    }
    panic!("1,000 GETs of {path} were all served")
}

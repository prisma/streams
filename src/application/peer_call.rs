//! One bounded fleet-internal call to a segment's owner: a JSON request
//! bound to an incarnation's segment (`InternalTarget`), following at most
//! one ownership redirect to a peer the trusted table lists. A URL a peer
//! names is never followed: a redirect names an instance, and its URL comes
//! from this instance's own table.
use super::read_remote::InternalTarget;
use crate::peer::PeerClient;

/// Where a call goes and what it is bound to.
pub(crate) struct PeerCall<'a> {
    pub peer: &'a PeerClient,
    pub target: &'a InternalTarget,
    /// The stream's key (base64), for a call that reads or writes records.
    pub key: Option<String>,
    pub timeout: std::time::Duration,
}

/// The base64 form a stream key travels in.
pub(crate) fn key_header(key: &crate::crypto::StreamKey) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(key.0)
}

impl PeerCall<'_> {
    /// The request for `url` under `bearer`: the body, the bound target's
    /// headers and the stream key.
    fn request<Q: serde::Serialize>(
        &self,
        url: &str,
        body: &Q,
        bearer: Option<&str>,
    ) -> reqwest::RequestBuilder {
        let mut request = crate::peer::client().post(url).json(body);
        request = request.timeout(self.timeout);
        for (header, value) in self.target.headers() {
            request = request.header(header, value);
        }
        if let Some(key) = &self.key {
            request = request.header("stream-encryption-key", key);
        }
        match bearer {
            Some(token) => request.bearer_auth(token),
            None => request,
        }
    }

    /// POST `body` to `owner`'s `/v1/internal/{route}/{name}`: the status
    /// and body of the answer, from `owner` or from the one instance it
    /// redirects to. `Err` says why no answer was had.
    pub(crate) async fn post<Q>(
        &self,
        owner: &str,
        path: &str,
        body: &Q,
    ) -> Result<(u16, bytes::Bytes), String>
    where
        Q: serde::Serialize + Sync,
    {
        let mut owner = owner.to_string();
        for hop in 0..2 {
            let base = self.peer.url_for(&owner);
            let base = base.ok_or_else(|| format!("no peer URL for {owner}"))?;
            let url = format!("{base}/v1/internal/{path}");
            let sent = self.peer.send(|bearer| self.request(&url, body, bearer));
            let response = sent.await.map_err(|error| error.to_string())?;
            let status = response.status().as_u16();
            // The instance a `409` names as the segment's owner.
            let named = response.headers().get("streams-replay-to");
            let named = named
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned);
            let Some(next) = named.filter(|_| status == 409) else {
                let body = response.bytes().await;
                return body
                    .map(|body| (status, body))
                    .map_err(|error| error.to_string());
            };
            if hop == 1 || next == owner || !self.peer.has_peer(&next) {
                return Err(format!(
                    "the segment moved to {next}, which cannot be followed"
                ));
            }
            owner = next;
        }
        Err("two ownership redirects".to_string())
    }
}

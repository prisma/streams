//! Operator actions and views (docs/QUEUES-DESIGN.md §6.7, §7.2-§7.3,
//! §8.2 "Queue delete", §9.2): pause, cancel, redrive, discard, the failed
//! and pending views, one message, configuration updates, wake-up
//! subscriptions and deletion.
use serde::Serialize;

use super::envelope::{self, Shown};
use super::{
    FailureClass, Message, QueueFailure, QueueKey, QueueService, QueueTarget, fail, unexpected,
};
use crate::native_queue::rows::{Counters, StateRow};
use crate::native_queue::{
    DeliveryState, DeliveryView, MAX_BATCH, NqOp, NqOut, QueueConfig, keys, queue_ops_for_bytes,
};
use crate::shard::record::RangeReadError;

/// The longest page of the failed and pending views.
const MAX_PAGE: usize = 1_000;
/// Maximum payload bytes materialized in one `GET /failed` or `GET /pending`
/// page (1 MiB, the sealed pages one pending view reads and a shared cell's
/// default page).
const ADMIN_PAGE_BYTES: u64 = 1 << 20;

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RetentionGapView {
    pub(crate) count: u64,
}

/// A queue's counts and counters, as its state row has them.
#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub(crate) struct QueueStatsView {
    pub(crate) due: u64,
    pub(crate) scheduled: u64,
    pub(crate) leased: u64,
    pub(crate) retrying: u64,
    pub(crate) failed: u64,
    pub(crate) next_available_at: Option<i64>,
    pub(crate) paused: bool,
    pub(crate) retention_gap: RetentionGapView,
    pub(crate) queued_bytes: u64,
    pub(crate) queued_messages: u64,
    pub(crate) counters: Counters,
}

impl QueueStatsView {
    pub(crate) fn of(s: &StateRow) -> Self {
        let open = s.leased.saturating_add(s.retrying);
        let waiting = open.saturating_add(s.scheduled);
        Self {
            due: s.queued_messages.saturating_sub(waiting),
            scheduled: s.scheduled,
            leased: s.leased,
            retrying: s.retrying,
            failed: s.failed,
            next_available_at: s.next_available_at(),
            paused: s.paused,
            retention_gap: RetentionGapView { count: s.gap_count },
            queued_bytes: s.queued_bytes,
            queued_messages: s.queued_messages,
            counters: s.counters.clone(),
        }
    }
}

/// One page of messages and the cursor to continue from.
#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MessagePage {
    messages: Vec<Message>,
    next: Option<String>,
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DeliveryOut {
    state: DeliveryState,
    attempts: u32,
    cycle: u32,
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MessageWithDelivery {
    message: Message,
    delivery: DeliveryOut,
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Redriven {
    redriven: u64,
    remaining: u64,
    stopped_at: Option<&'static str>,
}

/// A wake-up subscription as set: its secret only when one was set.
#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Wakeup {
    url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    secret: Option<String>,
    version: u32,
}

/// Where a page starts: after what `cursor` names (a place in the failed
/// view, a message in the pending one), at most `limit` messages (100 by
/// default, at most 1,000).
#[derive(Default)]
pub(crate) struct PageAt {
    pub(crate) cursor: Option<String>,
    pub(crate) limit: Option<usize>,
}

/// Which view a page lists.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum View {
    Failed,
    Pending,
}

impl QueueService {
    pub(crate) async fn pause(&self, t: &QueueTarget, paused: bool) -> Result<bool, QueueFailure> {
        match self.op(t, NqOp::Pause { paused }).await? {
            NqOut::Paused(p) => Ok(p),
            other => Err(unexpected(&other)),
        }
    }

    /// Cancel (queue-wide), or discard failed deliveries: the count acted on.
    pub(crate) async fn count_op(
        &self,
        t: &QueueTarget,
        ids: &[String],
        cancel: bool,
    ) -> Result<u64, QueueFailure> {
        check_ids(ids)?;
        let offsets = t.offsets(ids);
        let op = if cancel {
            NqOp::Cancel { offsets }
        } else {
            NqOp::Discard { offsets }
        };
        match self.op(t, op).await? {
            NqOut::Ended {
                messages,
                ended_ops,
            } => {
                self.meter(t, ended_ops);
                Ok(messages)
            }
            other => Err(unexpected(&other)),
        }
    }

    pub(crate) async fn redrive(
        &self,
        t: &QueueTarget,
        input: super::RedriveInput,
    ) -> Result<Redriven, QueueFailure> {
        check_ids(&input.ids)?;
        if input.all && !input.ids.is_empty() {
            return Err(fail(
                FailureClass::Invalid,
                "invalid_request",
                "redrive takes ids or all, not both",
            ));
        }
        let op = NqOp::Redrive {
            offsets: t.offsets(&input.ids),
            all: input.all,
            limit: input.limit.unwrap_or(MAX_PAGE).clamp(1, MAX_PAGE),
        };
        match self.op(t, op).await? {
            NqOut::Redriven {
                redriven,
                remaining,
                capacity,
            } => Ok(Redriven {
                redriven,
                remaining,
                stopped_at: capacity.then_some("capacity"),
            }),
            other => Err(unexpected(&other)),
        }
    }

    /// A page of the failed (§7.2) or pending (§6.7) view, from where the
    /// cursor says, with each envelope opened by the key.
    pub(crate) async fn page(
        &self,
        t: &QueueTarget,
        key: &QueueKey,
        view: View,
        at: PageAt,
    ) -> Result<MessagePage, QueueFailure> {
        let limit = at.limit.unwrap_or(100).clamp(1, MAX_PAGE);
        let (snapshot, items, next, bytes) = match view {
            View::Failed => {
                let after = at.cursor.map(|c| failed_cursor(t, &c)).transpose()?;
                let page = async {
                    let snapshot = t.engine.queue_snapshot(t.hash).await?;
                    let page = snapshot.failed(after, limit).await?;
                    Ok((snapshot, page))
                };
                let (snapshot, (items, next)) = self.read_for(t, page).await?;
                let (items, cut, bytes) = cap_page_bytes(items);
                let last = items.last().filter(|_| cut);
                let last = last.and_then(|v| Some((v.failure.as_ref()?.failed_at, v.offset)));
                let next = last.or(next).map(|at| keys::failed_cursor(&t.hash, at));
                (snapshot, items, next, bytes)
            }
            View::Pending => {
                let after = at.cursor.map(|c| pending_cursor(t, c)).transpose()?;
                let page = async {
                    let snapshot = t.engine.queue_snapshot(t.hash).await?;
                    let page = snapshot.pending(after, limit).await?;
                    Ok((snapshot, page))
                };
                let (snapshot, (items, next)) = self.read_for(t, page).await?;
                let (items, cut, bytes) = cap_page_bytes(items);
                let last = items.last().map(|v| v.offset).filter(|_| cut);
                let next = last.or(next).map(|offset| t.id(offset));
                (snapshot, items, next, bytes)
            }
        };
        reserve_read_bytes(bytes).await?;
        let shown = Shown {
            failure: view == View::Failed,
            state: view == View::Pending,
            ..Shown::default()
        };
        let mut messages = Vec::with_capacity(items.len());
        let mut ops = 0;
        let mut materialized = 0u64;
        let mut last_kept: Option<&DeliveryView> = None;
        let mut cut_plain = false;
        for item in &items {
            let Some((env, plain_len)) =
                shown_envelope(t, key, item, snapshot.page_of(item).await)?
            else {
                continue;
            };
            let plain = plain_len as u64;
            if messages.is_empty() {
                super::delivery::claim_decoded_or_refuse(plain_len).await?;
            } else if materialized.saturating_add(plain) > ADMIN_PAGE_BYTES
                || !crate::admission::park::claim_read(
                    crate::admission::read_memory::Claim::Decoded,
                    plain,
                    false,
                )
            {
                cut_plain = true;
                break;
            }
            materialized = materialized.saturating_add(plain);
            ops += queue_ops_for_bytes(u64::from(item.bytes));
            messages.push(envelope::message(t, item, env, shown));
            last_kept = Some(item);
        }
        let next = if cut_plain {
            cursor_after(t, view, last_kept)
        } else {
            next
        };
        self.meter(t, ops);
        Ok(MessagePage { messages, next })
    }

    /// One message and its delivery: 404 `message_not_found` for an id of
    /// no message here, 404 `reclaimed` once it is gone.
    pub(crate) async fn message(
        &self,
        t: &QueueTarget,
        key: &QueueKey,
        id: &str,
    ) -> Result<MessageWithDelivery, QueueFailure> {
        let Some(offset) = t.offsets(&[id.to_string()]).pop() else {
            return Err(super::message_not_found());
        };
        let found = async {
            let snapshot = t.engine.queue_snapshot(t.hash).await?;
            let view = snapshot.message(offset).await?;
            Ok((snapshot, view))
        };
        let (snapshot, view) = self.read_for(t, found).await?;
        reserve_read_bytes(u64::from(view.bytes)).await?;
        let page = snapshot.page_of(&view).await;
        let Some((env, plain_len)) = shown_envelope(t, key, &view, page)? else {
            return Err(QueueFailure::from(
                crate::native_queue::NqRefusal::Reclaimed,
            ));
        };
        super::delivery::claim_decoded_or_refuse(plain_len).await?;
        let delivery = DeliveryOut {
            state: view.state,
            attempts: view.attempt,
            cycle: view.cycle,
        };
        let shown = Shown {
            failure: true,
            ..Shown::default()
        };
        self.meter(t, queue_ops_for_bytes(u64::from(view.bytes)));
        Ok(MessageWithDelivery {
            message: envelope::message(t, &view, env, shown),
            delivery,
        })
    }

    /// Update the default group's configuration and the admission budget
    /// (§11): `patch` merges into the stored configuration atomically inside
    /// the committer; any other field is fixed at creation (400 `immutable_field`).
    pub(crate) async fn update(
        &self,
        t: &QueueTarget,
        patch: serde_json::Value,
    ) -> Result<QueueConfig, QueueFailure> {
        let invalid = |code: &'static str, m: String| fail(FailureClass::Invalid, code, m);
        let serde_json::Value::Object(patch) = patch else {
            return Err(invalid(
                "invalid_config",
                "the update is a JSON object".into(),
            ));
        };
        QueueConfig::check_patch_shape(&patch).map_err(|(code, m)| invalid(code, m))?;
        match self.op(t, NqOp::Update { patch }).await? {
            NqOut::Config { cfg, .. } => Ok(cfg),
            other => Err(unexpected(&other)),
        }
    }

    /// Set (`Some`) or remove the default group's wake-up subscription
    /// (§9.2). A set answers the subscription's secret, once: base64url of
    /// `wakeup_secret(root, hash, version)`.
    pub(crate) async fn wakeup(
        &self,
        t: &QueueTarget,
        url: Option<String>,
    ) -> Result<Wakeup, QueueFailure> {
        let root = match (&url, self.wake_root) {
            (Some(u), Some(root)) => {
                check_wakeup_url(u)?;
                Some(root)
            }
            (Some(_), None) => {
                let mut f = fail(
                    FailureClass::Unavailable,
                    "wakeup_unavailable",
                    "this deployment holds no wake-up key (STREAMS_CURSOR_KEY)",
                );
                f.retryable = false;
                return Err(f);
            }
            (None, _) => None,
        };
        let (url, version) = match self
            .op(
                t,
                NqOp::SetWakeup {
                    url,
                    name: t.desc.name.clone(),
                },
            )
            .await?
        {
            NqOut::Wakeup { url, version } => (url, version),
            other => return Err(unexpected(&other)),
        };
        let secret = root.map(|root| {
            use base64::Engine;
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
                crate::native_queue::wakeup::wakeup_secret(&root, &t.hash, version),
            )
        });
        Ok(Wakeup {
            url,
            secret,
            version,
        })
    }

    /// Begin deleting the queue (§8.2): seal the incarnation's registry
    /// descriptor first so recreation cannot reuse this epoch, fence sends,
    /// claims and redrives in the committer, and run cleanup as request
    /// maintenance. A queue stream whose queue was never created (a create
    /// that failed after its stream) is cleaned up the same way.
    pub(crate) async fn delete(&self, t: &QueueTarget) -> Result<(), QueueFailure> {
        use crate::registry::{Mutation, MutationResult};
        let sref = t.desc.sref();
        let mutated = self
            .registry
            .mutate_incarnation(&sref, &t.desc.stream_epoch, |current| {
                if !crate::application::creation::desc_alive(current) {
                    return Mutation::Decline(false);
                }
                if current.sealed {
                    return Mutation::Decline(true);
                }
                let mut next = current.to_persisted();
                next.sealed = true;
                Mutation::Write(next, true)
            })
            .await
            .map_err(|e| {
                fail(
                    FailureClass::Unavailable,
                    "registry_unavailable",
                    e.to_string(),
                )
            })?;
        match mutated {
            MutationResult::Applied(true) | MutationResult::Declined(true) => {}
            MutationResult::Missing
            | MutationResult::IncarnationChanged
            | MutationResult::Declined(false) => return Err(super::not_found()),
            MutationResult::Applied(false) => unreachable!(),
        }
        self.registry.invalidate(&sref);
        // Once `StreamDesc.sealed` is durable, schedule cleanup on every exit
        // path (including `BeginDelete` refusal, timeout, or caller cancel)
        // without racing `BeginDelete` while it is in flight.
        let _cleanup = ResumeCleanup(self, t);
        let begin = tokio::time::timeout(
            super::QUEUE_OP_TIMEOUT,
            t.engine.try_submit_native_queue(t.hash, NqOp::BeginDelete),
        )
        .await;
        match begin {
            Ok(Ok(NqOut::Deleting) | Err(crate::native_queue::NqRefusal::NotFound)) => Ok(()),
            Ok(Ok(other)) => Err(unexpected(&other)),
            Ok(Err(refusal)) => Err(refusal.into()),
            Err(_) => Err(fail(
                FailureClass::Unavailable,
                "queue_timeout",
                "queue operation timed out; outcome unknown",
            )),
        }
    }

    /// Submit (or join) the deleting queue's cleanup. A full maintenance
    /// queue is not an error: the next GET or DELETE of the queue resumes it.
    pub(crate) fn resume_cleanup(&self, t: &QueueTarget) {
        let job = super::QueueDeletion::new(self.clone(), &t.desc);
        let _ticket = self.work.submit(job.key(), job.into_action());
    }
}

/// Ensures `QueueService::resume_cleanup` runs once `BeginDelete` finishes,
/// fails, times out, or is dropped on disconnect.
struct ResumeCleanup<'a>(&'a QueueService, &'a QueueTarget);
impl Drop for ResumeCleanup<'_> {
    fn drop(&mut self) {
        self.0.resume_cleanup(self.1);
    }
}

/// An operator verb names at most `MAX_BATCH` messages (edge change #319):
/// the committer reads each one's rows inside its commit group, so an
/// unbounded list would hold every operation of the shard.
pub(super) fn check_ids(ids: &[String]) -> Result<(), QueueFailure> {
    if ids.len() <= MAX_BATCH {
        return Ok(());
    }
    Err(fail(
        FailureClass::Invalid,
        "invalid_request",
        "at most 1000 message ids per request",
    ))
}

/// The place a failed page starts after, as an earlier page's cursor names
/// it.
fn failed_cursor(t: &QueueTarget, cursor: &str) -> Result<(i64, u64), QueueFailure> {
    keys::parse_failed_cursor(&t.hash, cursor).ok_or_else(|| {
        fail(
            FailureClass::Invalid,
            "invalid_cursor",
            "cursor is not a failed-list cursor of this queue",
        )
    })
}

/// The offset a pending page starts after: a message id of this queue.
fn pending_cursor(t: &QueueTarget, cursor: String) -> Result<u64, QueueFailure> {
    t.offsets(&[cursor]).pop().ok_or_else(|| {
        fail(
            FailureClass::Invalid,
            "invalid_cursor",
            "cursor names no message of this queue",
        )
    })
}

/// Cap a page of deliveries to `ADMIN_PAGE_BYTES`, always taking at least
/// one item so progress is guaranteed: the items kept, whether any was cut
/// (the page then continues after the last one kept), and their bytes.
fn cap_page_bytes(items: Vec<DeliveryView>) -> (Vec<DeliveryView>, bool, u64) {
    let total = items.len();
    let mut kept = Vec::with_capacity(total);
    let mut bytes = 0u64;
    for item in items {
        let size = u64::from(item.bytes);
        if !kept.is_empty() && bytes.saturating_add(size) > ADMIN_PAGE_BYTES {
            break;
        }
        bytes = bytes.saturating_add(size);
        kept.push(item);
    }
    let cut = kept.len() < total;
    (kept, cut, bytes)
}

/// Reserve `bytes` in the request's read-memory hold before loading admin
/// message payloads (same contract as `delivery::reserve_leased`).
async fn reserve_read_bytes(bytes: u64) -> Result<(), QueueFailure> {
    if bytes == 0 {
        return Ok(());
    }
    match crate::admission::park::reserve_read(bytes).await {
        Ok(()) => Ok(()),
        Err(crate::admission::read_memory::ReadRefusal::Project) => Err(QueueFailure {
            retry_after: Some(1),
            ..fail(
                FailureClass::Exhausted,
                "container_memory_pressure",
                "the container's memory line is held by its own reads; retry",
            )
        }),
        Err(crate::admission::read_memory::ReadRefusal::Instance) => Err(QueueFailure {
            retry_after: Some(1),
            ..fail(
                FailureClass::Unavailable,
                "read_memory_busy",
                "the instance's read memory is held by other reads; retry",
            )
        }),
    }
}

/// The continuation cursor for a view stopped early after `last_kept`.
fn cursor_after(t: &QueueTarget, view: View, last_kept: Option<&DeliveryView>) -> Option<String> {
    let last = last_kept?;
    match view {
        View::Failed => {
            let at = (last.failure.as_ref()?.failed_at, last.offset);
            Some(keys::failed_cursor(&t.hash, at))
        }
        View::Pending => Some(t.id(last.offset)),
    }
}

/// The envelope a listing or a read by id shows of a message, from its page
/// as its snapshot read it: `None` when the stream holds no page there. A
/// message whose envelope will not open is shown without a body (S3b-DESIGN
/// §6.5).
fn shown_envelope(
    t: &QueueTarget,
    key: &QueueKey,
    view: &DeliveryView,
    page: Result<Option<bytes::Bytes>, RangeReadError>,
) -> Result<Option<(envelope::Envelope, usize)>, QueueFailure> {
    let opened = match page {
        Ok(page) => page.map(|raw| envelope::open(t, key, view.offset, raw)),
        Err(RangeReadError::Corrupt(why)) => Some(Err(format!("{why:?}"))),
        Err(RangeReadError::Store(e)) => {
            let why = e.to_string();
            return Err(fail(FailureClass::Unavailable, "read_failed", why));
        }
    };
    Ok(opened.map(|env| env.unwrap_or_else(|_| (envelope::Envelope::unreadable(), 0))))
}

/// A wake-up URL is `https` on the default port, at most 2 KiB. Address
/// policy (public addresses only) is the notifier's, at connect time.
fn check_wakeup_url(url: &str) -> Result<(), QueueFailure> {
    let parsed = reqwest::Url::parse(url).ok();
    let ok = url.len() <= 2_048
        && parsed.is_some_and(|u| {
            u.scheme() == "https" && u.host_str().is_some() && u.port().is_none_or(|p| p == 443)
        });
    if ok {
        Ok(())
    } else {
        Err(fail(
            FailureClass::Invalid,
            "invalid_wakeup_url",
            "a wake-up URL is https on port 443, at most 2 KiB",
        ))
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_wakeup_secret_is_the_hmac_of_the_domain_hash_and_version() {
        use hmac::{Hmac, Mac};
        let (root, hash) = ([7u8; 32], [3u8; 16]);
        let mut mac = <Hmac<sha2::Sha256> as Mac>::new_from_slice(&root).unwrap();
        mac.update(b"queue-wakeup/v1");
        mac.update(&hash);
        mac.update(&[0, 0, 0, 2]);
        let expected: [u8; 32] = mac.finalize().into_bytes().into();
        assert_eq!(
            crate::native_queue::wakeup::wakeup_secret(&root, &hash, 2),
            expected
        );
        assert_ne!(
            crate::native_queue::wakeup::wakeup_secret(&root, &hash, 3),
            expected
        );
        assert_ne!(
            crate::native_queue::wakeup::wakeup_secret(&root, &[4u8; 16], 2),
            expected
        );
    }

    #[test]
    fn a_wakeup_url_is_https_on_the_default_port() {
        assert!(super::check_wakeup_url("https://example.com/hook").is_ok());
        assert!(super::check_wakeup_url("https://example.com:443/hook").is_ok());
        assert!(super::check_wakeup_url("http://example.com/hook").is_err());
        assert!(super::check_wakeup_url("https://example.com:8443/hook").is_err());
        assert!(super::check_wakeup_url("not a url").is_err());
    }
}

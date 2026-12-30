//! Send (docs/QUEUES-DESIGN.md §5.1-§5.2, §6.6, §8.4; S3b-DESIGN §5.1). An
//! immediate message is one sealed page of the queue's stream, staged so the
//! group's later claims read it, and nothing else: the lane's frontier finds
//! it by its page. A scheduled one (a future `deliverAt`) is a scheduled entry
//! and a row that finds the entry by the message's id. While its page is small
//! and the queue's inline budget allows, the entry carries it and the stream
//! never does (`keys::INLINE_BIT`); a larger one's is a page of the stream,
//! which a marker tells the frontier to pass. The queued gauges count each
//! message's stored page.
use super::stage::NativeStage;
use super::*;
use crate::native_queue::rows::{decode_dedup, encode_dedup, encode_scheduled};
use crate::native_queue::{
    INLINE_PAGE_MAX, SCHEDULED_INLINE_BUDGET_BYTES, SendMessage, SendResult, queue_ops_for_bytes,
};

type SendArgs = (Vec<SendMessage>, [u8; 32], u32, i64);

/// A new message's id, and its one page sealed at it.
type Numbered = (u64, crate::crypto_page::SealedPage);

/// How each message in a send batch resolves against stored and earlier
/// intra-batch dedup keys (`Q-6`).
enum SendSlot {
    StoredDup(SendResult),
    Fresh(usize),
    IntraDup(usize),
}

/// Whether a message sent at `t` waits for its time.
fn is_scheduled(m: &SendMessage, t: i64) -> bool {
    m.deliver_at.is_some_and(|at| at > t)
}

impl CommitTransaction<'_> {
    pub(super) async fn nq_send(
        &mut self,
        local: &mut StreamOverlay,
        hash: [u8; 16],
        st: &mut NativeStage,
        args: SendArgs,
    ) -> NqResult {
        let (messages, subkey, key_version, t) = args;
        let cfg = st.state.cfg.clone();
        // Duplicates first (stored and earlier in this batch): they write
        // nothing and take no budget (`Q-6`).
        let (slots, new, fresh_tags) = self.nq_classify_batch(hash, st, &messages, t).await?;
        for m in &new {
            if m.deliver_at.is_some_and(|at| at > t + cfg.retention_ms) {
                return Err(NqRefusal::DeliverAtBeyondRetention);
            }
        }
        let scheduled = new.iter().filter(|m| is_scheduled(m, t)).count() as u64;
        // The stored count never passes the cap, fixed at creation: a
        // batch with nothing scheduled is never refused here.
        if st.state.scheduled + scheduled > cfg.max_scheduled_messages {
            return Err(NqRefusal::ScheduledFull);
        }
        // Over its container's share at the shard's bound (S3b-DESIGN
        // §8.2-§8.3): a batch that would add queue rows is refused whole; an
        // immediate send without a fresh key never.
        if (scheduled > 0 || fresh_tags > 0) && self.nq_limited(st) {
            return Err(NqRefusal::ShardQueueStateFull);
        }
        // Seal before the budget checks: the gauges count stored pages.
        let pages = Self::nq_seal(local, (hash, st), &new, (&subkey, key_version, t))?;
        let bytes: u64 = pages.iter().map(|(_, p)| p.bytes.len() as u64).sum();
        let s = &st.state;
        if !new.is_empty()
            && (s.queued_messages + new.len() as u64 > cfg.max_queued_messages.unwrap_or(u64::MAX)
                || s.queued_bytes + bytes > cfg.max_queued_bytes.unwrap_or(u64::MAX))
        {
            return Err(NqRefusal::QueueFull);
        }
        if s.dedup.live() + fresh_tags > cfg.max_dedup_entries {
            return Err(NqRefusal::DedupFull);
        }
        let mut sent = Vec::with_capacity(new.len());
        for (m, page) in new.into_iter().zip(pages) {
            sent.push(self.nq_send_one(local, hash, st, (m, page, t)));
        }
        let mut out = Vec::with_capacity(slots.len());
        for slot in slots {
            match slot {
                SendSlot::StoredDup(r) => {
                    st.state.counters.duplicates += 1;
                    st.state_dirty = true;
                    out.push(r);
                }
                SendSlot::Fresh(i) => out.push(sent[i].clone()),
                SendSlot::IntraDup(i) => {
                    st.state.counters.duplicates += 1;
                    st.state_dirty = true;
                    out.push(SendResult {
                        offset: sent[i].offset,
                        enqueued_at: 0,
                        available_at: 0,
                        duplicate: true,
                        ops: 0,
                    });
                }
            }
        }
        Self::nq_tick(st, t);
        Ok(NqOut::Sent(out))
    }

    async fn nq_classify_batch<'a>(
        &self,
        hash: [u8; 16],
        st: &NativeStage,
        messages: &'a [SendMessage],
        t: i64,
    ) -> Result<(Vec<SendSlot>, Vec<&'a SendMessage>, u64), NqRefusal> {
        let mut slots = Vec::with_capacity(messages.len());
        let mut new = Vec::with_capacity(messages.len());
        let mut seen = std::collections::BTreeMap::<[u8; 16], usize>::new();
        let mut fresh_tags = 0u64;
        for m in messages {
            let Some(tag) = &m.dedup_tag else {
                let idx = new.len();
                new.push(m);
                slots.push(SendSlot::Fresh(idx));
                continue;
            };
            if let Some(dup) = self.nq_dedup_hit(hash, st, tag, t).await? {
                slots.push(SendSlot::StoredDup(dup));
                continue;
            }
            if let Some(&first) = seen.get(tag) {
                slots.push(SendSlot::IntraDup(first));
                continue;
            }
            let idx = new.len();
            seen.insert(*tag, idx);
            fresh_tags += 1;
            new.push(m);
            slots.push(SendSlot::Fresh(idx));
        }
        Ok((slots, new, fresh_tags))
    }

    /// The dedup keys whose window is over at `t` count no more (§8.4). The
    /// shard's gauges follow the count, so the state row is written with them.
    pub(super) fn nq_forget_dedup(st: &mut NativeStage, t: i64) {
        if st.state.dedup.advance(t, st.state.cfg.dedup_window_ms) {
            Self::nq_tick(st, t);
        }
    }

    /// The original offset when `tag` was sent within its window: the store
    /// drops an entry some time after its window, so its own expiry decides.
    async fn nq_dedup_hit(
        &self,
        hash: [u8; 16],
        st: &NativeStage,
        tag: &[u8; 16],
        t: i64,
    ) -> Result<Option<SendResult>, NqRefusal> {
        let raw = self
            .nq_get(st, &keys::dedup(&hash, tag))
            .await
            .map_err(NqRefusal::Internal)?;
        let Some(raw) = raw else { return Ok(None) };
        let (offset, expires_at) = decode_dedup(&raw).map_err(NqRefusal::Internal)?;
        if expires_at <= t {
            return Ok(None);
        }
        Ok(Some(SendResult {
            offset,
            enqueued_at: 0,
            available_at: 0,
            duplicate: true,
            ops: 0,
        }))
    }

    /// The id each new message will take, and its page sealed at it: the
    /// stream's next offsets, or, for a scheduled message whose page its entry
    /// may carry, the queue's next inline ids.
    fn nq_seal(
        local: &mut StreamOverlay,
        queue: ([u8; 16], &NativeStage),
        new: &[&SendMessage],
        key: (&[u8; 32], u32, i64),
    ) -> Result<Vec<Numbered>, NqRefusal> {
        let (hash, st) = queue;
        let mut offset = local.fields.next;
        let mut inline = keys::INLINE_BIT + st.state.next_inline_id;
        let mut inline_bytes = st.state.inline_bytes;
        let mut out = Vec::with_capacity(new.len());
        for m in new {
            let left = SCHEDULED_INLINE_BUDGET_BYTES.saturating_sub(inline_bytes);
            let room = usize::try_from(left).map_or(INLINE_PAGE_MAX, |n| n.min(INLINE_PAGE_MAX));
            if let Some(page) = Self::nq_seal_carried(local, hash, (m, inline, room), key)? {
                inline_bytes += page.bytes.len() as u64;
                out.push((inline, page));
                inline += 1;
            } else {
                out.push((offset, Self::nq_seal_at(local, hash, (m, offset), key)?));
                offset += 1;
            }
        }
        Ok(out)
    }

    /// A scheduled message's page sealed at the inline id `at`, when it fits
    /// in `room` bytes; only the sealed page says how long it is.
    fn nq_seal_carried(
        local: &mut StreamOverlay,
        hash: [u8; 16],
        message: (&SendMessage, u64, usize),
        key: (&[u8; 32], u32, i64),
    ) -> Result<Option<crate::crypto_page::SealedPage>, NqRefusal> {
        let (m, at, room) = message;
        if room == 0 || !is_scheduled(m, key.2) {
            return Ok(None);
        }
        let page = Self::nq_seal_at(local, hash, (m, at), key)?;
        Ok(Some(page).filter(|page| page.bytes.len() <= room))
    }

    /// The message's one page, sealed at the id `at`.
    fn nq_seal_at(
        local: &mut StreamOverlay,
        hash: [u8; 16],
        message: (&SendMessage, u64),
        key: (&[u8; 32], u32, i64),
    ) -> Result<crate::crypto_page::SealedPage, NqRefusal> {
        let ((m, at), (subkey, key_version, t)) = (message, key);
        let lane = crate::crypto_page::PageLane {
            key_version,
            routing_key: "",
        };
        let record = [crate::crypto_page::SealRecord {
            ts_ms: t,
            payload: &m.envelope,
        }];
        let mut pages = local
            .frames
            .cipher(subkey, &hash)
            .seal_request(&lane, at, &record)
            .map_err(|e| NqRefusal::Internal(format!("page seal refused: {e:?}")))?;
        match (pages.pop(), pages.is_empty()) {
            (Some(page), true) => Ok(page),
            _ => Err(NqRefusal::Internal(
                "a message sealed to several pages".into(),
            )),
        }
    }

    fn nq_send_one(
        &mut self,
        local: &mut StreamOverlay,
        hash: [u8; 16],
        st: &mut NativeStage,
        args: (&SendMessage, Numbered, i64),
    ) -> SendResult {
        let (m, (id, page), t) = args;
        let available_at = m.deliver_at.unwrap_or(t).max(t);
        let bytes = u32::try_from(page.bytes.len()).unwrap_or(u32::MAX);
        let inline = id >= keys::INLINE_BIT;
        if is_scheduled(m, t) {
            let carried: &[u8] = if inline { &page.bytes } else { &[] };
            self.nq_put(
                st,
                keys::by_time(&hash, keys::AVAIL, available_at, id),
                encode_scheduled(t, bytes, carried),
            );
            self.nq_put(
                st,
                keys::by_offset(&hash, keys::SCHEDULED_AT, id),
                available_at.to_le_bytes().to_vec(),
            );
            st.state.scheduled += 1;
        }
        if inline {
            st.state.next_inline_id += 1;
            st.state.inline_bytes += u64::from(bytes);
        } else {
            if st.state.lane_expire_at == 0 {
                // No stream-backed lane page was due to expire: this one is
                // the lane's first (immediate or large scheduled), and arms
                // lane expiry so cancelled/skipped markers still drain (`Q-5B`).
                st.state.lane_expire_at = t + st.state.cfg.retention_ms;
            }
            if is_scheduled(m, t) {
                self.nq_mark(&hash, st, keys::SKIP_SCHEDULED, id);
            }
            self.stage_pages(local, hash, id, vec![page]);
            local.fields.next = id + 1;
            local.fields.logical += m.envelope.len() as u64;
            local.fields.ts = local.fields.ts.max(t);
            self.stats.records += 1;
        }
        if let Some(tag) = &m.dedup_tag {
            let expires = t + st.state.cfg.dedup_window_ms;
            let row = (keys::dedup(&hash, tag), encode_dedup(id, expires));
            self.nq_put_until(st, row, expires);
            st.state.dedup.add(1);
        }
        st.became_due = st.became_due.saturating_add(u32::from(available_at <= t));
        st.state.queued_messages += 1;
        st.state.queued_bytes += u64::from(bytes);
        st.state.counters.sent += 1;
        SendResult {
            offset: id,
            enqueued_at: t,
            available_at,
            duplicate: false,
            ops: queue_ops_for_bytes(u64::from(bytes)),
        }
    }
}

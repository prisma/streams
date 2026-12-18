use super::*;
type ProducerPlane = ([u8; 16], String);
type ProducerRecord = (u64, u64, u64, [u8; 16]);
#[derive(Default)]
pub(super) struct ProducerOverlay {
    pub rows: HashMap<ProducerPlane, ProducerRecord>,
    pub seqs: HashMap<[u8; 16], String>,
}
#[derive(Default)]
pub(super) struct QueueOverlay {
    pub state: Option<crate::queue::QueueState>,
    // mt-lint: allow(name-keyed-map): consumer names are scoped by the transaction's tenant-qualified stream hash
    pub configs: HashMap<String, crate::queue::ConsumerRecord>,
    /// The native queue's rows staged by this group (§5).
    pub native: Option<super::native_queue::stage::NativeStage>,
}
#[derive(Default)]
pub(super) struct BillingOverlay {
    pub meta: Option<crate::billing::SegmentBillingMetaV1>,
    pub dirty: bool,
    pub month_finals: Vec<crate::billing::SegmentSnapshot>,
}
/// A group's page staged for its stream (GATE-DECISION-s22-join-2026-11-20
/// Addendum 89). The handle's pending pages count it from the group's hold,
/// before its write, until the transaction ends, after its publication: a
/// seal's release in between keeps the stream held, so the unsealed set is
/// never smaller than the streams with pages. The count is taken and given
/// back under the state lock alone, never under the unsealed set's: a
/// release takes the set, then the state.
pub(super) struct StagedPage(Arc<StreamHandle>);
impl StagedPage {
    pub(super) fn new(handle: &Arc<StreamHandle>) -> Self {
        if let Ok(mut st) = handle.state.lock() {
            st.pending.stage();
        }
        Self(handle.clone())
    }
}
impl Drop for StagedPage {
    fn drop(&mut self) {
        if let Ok(mut st) = self.0.state.lock() {
            st.pending.unstage();
        }
    }
}
/// Unsealed same-lane append records accumulated within a single commit group
/// so consecutive requests targeting the same `(stream, key_version,
/// routing_key, subkey, usage, billing)` lane seal into shared pages.
pub(super) struct OpenLane {
    pub first: u64,
    pub key_version: u32,
    pub routing_key: String,
    pub subkey: [u8; crate::crypto::KEY_LEN],
    pub usage: Arc<crate::usage::Counters>,
    pub billing: Option<Arc<crate::billing::BillingRef>>,
    pub records: Vec<(i64, Bytes)>,
    pub pt_sum: u64,
    pub req_count: u64,
}

impl OpenLane {
    pub(super) fn matches(&self, req: &AppendReq) -> bool {
        self.key_version == req.key_version
            && self.routing_key == req.routing_key
            && same_key(&self.subkey, &req.subkey)
            && Arc::ptr_eq(&self.usage, &req.usage)
            && same_billing(&self.billing, &req.billing)
    }
}

fn same_billing(
    a: &Option<Arc<crate::billing::BillingRef>>,
    b: &Option<Arc<crate::billing::BillingRef>>,
) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(x), Some(y)) => x.segment_id == y.segment_id && x.identity == y.identity,
        _ => false,
    }
}

#[derive(Default)]
pub(super) struct FrameEffects {
    pub payload_bytes: u64,
    pub added_bytes: u64,
    pub retired_bytes: u64,
    /// Open same-lane append buffer awaiting flush into sealed pages.
    pub open_lane: Option<OpenLane>,
    /// The group's sealed pages of this stream, for the ring once durable.
    pub ring: RingBatch,
    /// The group's pages of this stream as unsealed pages (layout 6): one
    /// merge operand on its pending row, and its handle's pending pages
    /// once published.
    pub pending: Vec<crate::spill::pending::PendingPage>,
    /// Set when this group seals the stream (`transaction::seal`): the
    /// boundary it moves to and the applied pages its remainder keeps.
    pub sealed: Option<super::seal::SealedAt>,
    /// The seal is the group's only op on the stream: its waiters wait for
    /// nothing it changed.
    pub seal_only: bool,
    /// Set when the group stages a page of the stream, at its hold: counted
    /// on the handle's pending pages until the transaction ends (Addendum 89).
    pub staged: Option<StagedPage>,
    /// The group's page cipher and the subkey it was derived from.
    cipher: Option<(
        [u8; crate::crypto::KEY_LEN],
        Arc<crate::crypto_page::PageCipher>,
    )>,
}
pub(super) struct StreamOverlay {
    pub handle: Arc<StreamHandle>,
    pub fields: TailFields,
    pub base: TailFields,
    pub producer: ProducerOverlay,
    pub queue: QueueOverlay,
    pub billing: BillingOverlay,
    pub frames: FrameEffects,
}
impl StreamOverlay {
    #[expect(
        clippy::unwrap_used,
        reason = "StreamOverlay::new; a poisoned stream state may hold half-applied fields, producers or queue rows; recovering it could publish or overlay state the write never covered"
    )]
    pub(super) fn new(
        handle: Arc<StreamHandle>,
        billing: Option<crate::billing::SegmentBillingMetaV1>,
    ) -> Self {
        let fields = handle.state.lock().unwrap().applied.clone();
        Self {
            handle,
            base: fields.clone(),
            fields,
            producer: ProducerOverlay::default(),
            queue: QueueOverlay::default(),
            billing: BillingOverlay {
                meta: billing,
                ..Default::default()
            },
            frames: FrameEffects::default(),
        }
    }
}
impl StreamOverlay {
    /// Publish this group's applied effects into its stream's state: the
    /// tail (with a billed group's usage counters and static meta, layout 6
    /// f3), its unsealed pages (b1, less those a seal took), the pressure attribution, producers,
    /// sequences and queue rows.
    pub(super) fn publish_into(&self, st: &mut StreamState) {
        st.applied = self.fields.clone();
        for page in &self.frames.pending {
            st.pending.push(page.clone());
        }
        st.pending.seal_below(self.fields.absorbed);
        if let Some(b) = self.handle.pressure.get() {
            b.frames_added(self.frames.added_bytes);
            b.frames_retired(self.frames.retired_bytes);
        }
        for (plane, v) in &self.producer.rows {
            st.producers.insert(plane.clone(), *v);
        }
        for (kh, v) in &self.producer.seqs {
            st.seqs.insert(*kh, v.clone());
        }
        // The group's lanes stay on the handle until it is durable; the
        // lanes of groups durable by now leave it for the lane cache.
        let applied = super::super::lane_rows::lane_cache::Applied {
            identity: self.handle.hash,
            producers: &self.producer.rows,
            seqs: &self.producer.seqs,
            next: self.fields.next,
            advanced: self.fields.next != self.base.next,
        };
        st.lanes_applied(&applied, super::super::lane_rows::lane_cache::lane_cache());
        if let Some(q) = &self.queue.state {
            st.queue = (*q).clone();
        }
    }
}
impl StreamOverlay {
    /// Wake the stream's applied waiters, unless the group's only op on it
    /// was a seal, which changes nothing they wait for (layout 6).
    pub(super) fn notify_applied(&self) {
        if !self.frames.seal_only {
            self.handle.applied_notify.notify_waiters();
        }
    }
}
impl BillingOverlay {
    /// Close the row's storage at `at`: the storage integral advances to
    /// that instant (a month closed on the way is staged as its final), the
    /// gauge goes to zero, and the row takes one version and is written.
    ///
    /// A close that would change nothing is skipped whole: the gauge is
    /// already zero and `at` is not after the storage clock. A skip leaves
    /// `dirty` as it found it, because an earlier op of the group may have
    /// set it. No row: nothing to close.
    pub(super) fn close_storage(&mut self, at: i64) {
        let Some(bm) = self.meta.as_mut() else {
            return;
        };
        if bm.owned_frame_bytes_current == 0 && at <= bm.storage_accounted_through_ms {
            return;
        }
        let finals = &mut self.month_finals;
        bm.advance_storage_clock(at, |closed| {
            finals.push(closed.to_snapshot(true));
        });
        bm.owned_frame_bytes_current = 0;
        bm.usage_version += 1;
        self.dirty = true;
    }
}

const TLS_WRITE_CIPHER_CAP: usize = 4_096;
type WriteCipherKey = ([u8; crate::crypto::KEY_LEN], [u8; 16]);
type WriteCipherMap =
    std::collections::HashMap<WriteCipherKey, Arc<crate::crypto_page::PageCipher>>;

thread_local! {
    /// Bounded per-thread cache of expanded `PageCipher` schedules keyed by
    /// `(subkey, segment)`. Pure deterministic function of its key, cleared on
    /// overflow, so consecutive commit groups skip HKDF-SHA256 + AES-256-GCM-SIV
    /// key expansion while still drawing a fresh OsRng nonce per page.
    static WRITE_CIPHER_CACHE: std::cell::RefCell<WriteCipherMap> =
        std::cell::RefCell::new(std::collections::HashMap::new());
}

fn tls_write_cipher(
    subkey: &[u8; crate::crypto::KEY_LEN],
    segment: &[u8; 16],
) -> Arc<crate::crypto_page::PageCipher> {
    let key = (*subkey, *segment);
    WRITE_CIPHER_CACHE.with(|cell| {
        let mut map = cell.borrow_mut();
        if let Some(hit) = map.get(&key) {
            return Arc::clone(hit);
        }
        let cipher = Arc::new(crate::crypto_page::PageCipher::new(subkey, segment));
        if map.len() >= TLS_WRITE_CIPHER_CAP {
            map.clear();
        }
        map.insert(key, Arc::clone(&cipher));
        cipher
    })
}

impl FrameEffects {
    /// The page cipher for `subkey` in this stream's `segment`. Every
    /// request of the group under the same subkey (stream key, epoch, routing
    /// key and key version) shares one derivation of the segment page key
    /// and its key schedule; another subkey derives its own. Each page still
    /// draws its own nonce.
    pub(super) fn cipher(
        &mut self,
        subkey: &[u8; crate::crypto::KEY_LEN],
        segment: &[u8; 16],
    ) -> Arc<crate::crypto_page::PageCipher> {
        if let Some((derived_from, cipher)) = &self.cipher
            && same_key(derived_from, subkey)
        {
            return cipher.clone();
        }
        let cipher = tls_write_cipher(subkey, segment);
        self.cipher = Some((*subkey, cipher.clone()));
        cipher
    }
}

/// Whether two subkeys are equal, in time independent of where they differ.
fn same_key(a: &[u8; crate::crypto::KEY_LEN], b: &[u8; crate::crypto::KEY_LEN]) -> bool {
    a.iter().zip(b).fold(0, |differ, (x, y)| differ | (x ^ y)) == 0
}

#[cfg(test)]
mod tests {
    use super::{BillingOverlay, FrameEffects};
    use crate::crypto_page::{CheckedPage, PageCipher, PageLane};
    use bytes::Bytes;
    use std::sync::Arc;

    /// Seal `payload` at offset `first` with `cipher` and open it with a
    /// fresh cipher of `subkey`.
    fn reopen(
        cipher: &PageCipher,
        subkey: &[u8; 32],
        segment: &[u8; 16],
        first: u64,
        payload: &[u8],
    ) -> Option<Vec<u8>> {
        let lane = PageLane {
            key_version: 0,
            routing_key: "",
        };
        let sealed = cipher
            .seal(&lane, first, &crate::crypto_page::stamped(2, &[payload]))
            .unwrap();
        let page = CheckedPage::admit(Bytes::from(sealed.bytes), sealed.last).unwrap();
        let opened = PageCipher::new(subkey, segment).open(&page).ok()?;
        opened
            .records()
            .next()
            .map(|record| record.payload.to_vec())
    }

    /// A close with no billing row changes nothing: no row appears, nothing
    /// is marked for writing and no month is staged.
    #[test]
    fn a_close_without_a_row_changes_nothing() {
        let mut billing = BillingOverlay::default();
        billing.close_storage(1_790_003_600_000);
        assert!(billing.meta.is_none());
        assert_eq!((billing.dirty, billing.month_finals.len()), (false, 0));
    }

    /// A group's requests under one subkey share one cipher, and a request
    /// under another subkey gets its own: its pages open under its own
    /// subkey and not under the first.
    #[test]
    fn a_group_shares_a_cipher_per_subkey() {
        let (segment, first, other) = ([3; 16], [7; 32], [8; 32]);
        let mut frames = FrameEffects::default();
        let cipher = frames.cipher(&first, &segment);
        let again = frames.cipher(&first, &segment);
        assert!(Arc::ptr_eq(&cipher, &again), "one derivation per subkey");
        let mut last = [7; 32];
        last[31] = 9;
        for subkey in [other, last] {
            let theirs = frames.cipher(&subkey, &segment);
            assert!(!Arc::ptr_eq(&cipher, &theirs), "{subkey:?} derives its own");
            assert_eq!(
                reopen(&theirs, &subkey, &segment, 1, b"record").as_deref(),
                Some(&b"record"[..])
            );
            assert_eq!(reopen(&theirs, &first, &segment, 1, b"record"), None);
        }
        let back = frames.cipher(&first, &segment);
        assert_eq!(
            reopen(&back, &first, &segment, 3, b"again").as_deref(),
            Some(&b"again"[..])
        );
    }

    #[test]
    fn tls_write_cipher_reuses_and_rolls_over_at_cap() {
        use super::{TLS_WRITE_CIPHER_CAP, WRITE_CIPHER_CACHE, tls_write_cipher};

        WRITE_CIPHER_CACHE.with(|cell| cell.borrow_mut().clear());
        let seg = [42u8; 16];
        let first = [1u8; crate::crypto::KEY_LEN];
        let c1 = tls_write_cipher(&first, &seg);
        let c2 = tls_write_cipher(&first, &seg);
        assert!(Arc::ptr_eq(&c1, &c2));
        for i in 1..TLS_WRITE_CIPHER_CAP {
            let mut k = [0u8; crate::crypto::KEY_LEN];
            k[..8].copy_from_slice(&(i as u64).to_le_bytes());
            let _ = tls_write_cipher(&k, &seg);
        }
        assert_eq!(
            WRITE_CIPHER_CACHE.with(|cell| cell.borrow().len()),
            TLS_WRITE_CIPHER_CAP
        );
        let mut overflow = [0u8; crate::crypto::KEY_LEN];
        overflow[..8].copy_from_slice(&(TLS_WRITE_CIPHER_CAP as u64).to_le_bytes());
        let _ = tls_write_cipher(&overflow, &seg);
        assert_eq!(WRITE_CIPHER_CACHE.with(|cell| cell.borrow().len()), 1);
    }
}

//! The descriptor cache's retained tier: what an expired or evicted hot
//! slot leaves behind so the next read of the stream revalidates with a
//! conditional GET (a 304 is unbilled) instead of reading the body again.
//!
//! An entry is an ordinary descriptor compacted to its serving fields and
//! the ETag it was served under, keyed by the stream's route hash (its
//! project and name). It never serves a read: a read that finds one hands
//! its ETag and rebuilt descriptor to the store as `If-None-Match`, exactly
//! as an expired hot slot does, and only a 304 makes the rebuilt descriptor
//! the answer. A descriptor that is not ordinary (initializing, forked or
//! forking, segmented, sealing, with watches, another layout) or that was
//! served without an ETag is not retained; it pays the GET as before.
//! The rebuilt descriptor is validated again (`StreamDesc::try_from`), so a
//! wrong compaction fails closed and the read goes unconditional.
use std::collections::HashMap;

#[cfg(test)]
use crate::registry::CachedDesc;
use crate::registry::{LAYOUT_VERSION, PersistedDescriptor, StreamDesc};
use crate::tenant::TenantStreamRef;

/// The retained tier's byte budget until it is configurable: 64 MiB.
pub(super) const RETAIN_BYTES: usize = 64 << 20;

const DELETED: u16 = 1;
const SOFT_DELETED: u16 = 1 << 1;
const SEALED: u16 = 1 << 2;
const PARENT_REF_PENDING: u16 = 1 << 3;
const ETAG_QUOTED: u16 = 1 << 4;
const ETAG_RAW: u16 = 1 << 5;
const KEY_FP_RAW: u16 = 1 << 6;
const WATCH_KEY_SET: u16 = 1 << 7;
const EXPIRES_AT_SET: u16 = 1 << 8;
const TTL_INLINE_SET: u16 = 1 << 9;

const RAW_CONTENT_TYPE: u16 = u16::MAX;
/// Cap on interned content types before falling back to `Extra::raw_content_type`.
const MAX_INTERNED_CONTENT_TYPES: usize = 1024;

/// 16 bytes from exactly 32 lowercase hex digits (the form `crypto::hex`
/// writes, so the text round-trips byte for byte).
fn hex16(text: &str) -> Option<[u8; 16]> {
    let raw = text.as_bytes();
    if raw.len() != 32 || !raw.iter().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f')) {
        return None;
    }
    let mut out = [0u8; 16];
    for (byte, pair) in out.iter_mut().zip(raw.as_chunks::<2>().0) {
        *byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(out)
}

/// 32 bytes from canonical standard base64 (what stream create writes).
fn verifier32(text: &str) -> Option<[u8; 32]> {
    use base64::Engine;
    let engine = base64::engine::general_purpose::STANDARD;
    let bytes = engine.decode(text).ok()?;
    if bytes.len() == 32 && engine.encode(&bytes) == text {
        let mut key = [0u8; 32];
        key.copy_from_slice(&bytes);
        Some(key)
    } else {
        None
    }
}

fn str_heap(opt: Option<&str>) -> usize {
    opt.map_or(0, |s| s.len().next_multiple_of(8))
}

/// Refcounted table of interned `content_type` strings (`u16` slot id).
#[derive(Default)]
struct ContentTypes {
    slots: Vec<Option<(Box<str>, u32)>>,
}

impl ContentTypes {
    fn intern(&mut self, text: &str) -> Option<u16> {
        let mut free: Option<usize> = None;
        for (idx, slot) in self.slots.iter_mut().enumerate() {
            match slot {
                Some((held, count)) if held.as_ref() == text => {
                    *count += 1;
                    return u16::try_from(idx).ok();
                }
                None => free = Some(idx),
                _ => {}
            }
        }
        let idx = match free {
            Some(idx) => {
                self.slots[idx] = Some((text.into(), 1));
                idx
            }
            None => {
                if self.slots.len() >= MAX_INTERNED_CONTENT_TYPES {
                    return None;
                }
                let idx = self.slots.len();
                self.slots.push(Some((text.into(), 1)));
                idx
            }
        };
        u16::try_from(idx).ok()
    }

    fn get(&self, id: u16) -> Option<&str> {
        self.slots
            .get(usize::from(id))
            .and_then(Option::as_ref)
            .map(|(s, _)| s.as_ref())
    }

    fn release(&mut self, id: u16) {
        if id == RAW_CONTENT_TYPE {
            return;
        }
        if let Some(slot) = self.slots.get_mut(usize::from(id))
            && let Some((_, count)) = slot
        {
            *count -= 1;
            if *count == 0 {
                *slot = None;
            }
        }
    }

    fn clear_and_shrink(&mut self) {
        self.slots.clear();
        self.slots.shrink_to_fit();
    }

    fn prune(&mut self) {
        while matches!(self.slots.last(), Some(None)) {
            self.slots.pop();
        }
        self.slots.shrink_to_fit();
    }

    #[cfg(test)]
    fn active_len(&self) -> usize {
        self.slots.iter().filter(|s| s.is_some()).count()
    }
}

/// Optional and non-canonical fields, allocated only when present so ordinary
/// streams and queues, with a TTL or without, carry zero per-entry heap.
#[derive(Default)]
struct Extra {
    raw_etag: Option<Box<str>>,
    raw_key_fp: Option<Box<str>>,
    raw_watch_sig_key: Option<Box<str>>,
    raw_content_type: Option<Box<str>>,
    seal_op: Option<Box<str>>,
    logical_close_ms: Option<i64>,
    /// A TTL past `u32::MAX` seconds; every other one is `Entry::ttl_secs`.
    ttl_secs_wide: Option<u64>,
    seal_gen_counter: u64,
}

impl Extra {
    fn is_empty(&self) -> bool {
        self.raw_etag.is_none()
            && self.raw_key_fp.is_none()
            && self.raw_watch_sig_key.is_none()
            && self.raw_content_type.is_none()
            && self.seal_op.is_none()
            && self.logical_close_ms.is_none()
            && self.ttl_secs_wide.is_none()
            && self.seal_gen_counter == 0
    }

    fn heap(&self) -> usize {
        std::mem::size_of::<Self>().next_multiple_of(8)
            + str_heap(self.raw_etag.as_deref())
            + str_heap(self.raw_key_fp.as_deref())
            + str_heap(self.raw_watch_sig_key.as_deref())
            + str_heap(self.raw_content_type.as_deref())
            + str_heap(self.seal_op.as_deref())
    }
}

/// One retained descriptor: every field an ordinary descriptor serves,
/// compacted to 120 B inline (`137 B` charged with key and control byte), and
/// the ETag it was served under. The name and project are the request's
/// (`TenantStreamRef`), so they are not held.
struct Entry {
    etag: [u8; 16],
    epoch: [u8; 16],
    key_fingerprint: [u8; 16],
    watch_sig_key: [u8; 32],
    created_ms: i64,
    /// Held when `EXPIRES_AT_SET`.
    expires_at_ms: i64,
    /// The tier's keep counter when this entry was kept, for the LRU.
    touched: u64,
    extra: Option<Box<Extra>>,
    /// Held when `TTL_INLINE_SET`; a wider one is `Extra::ttl_secs_wide`.
    ttl_secs: u32,
    content_type: u16,
    flags: u16,
}

impl Entry {
    /// The compact form of an ordinary descriptor served under `etag`,
    /// or `None` for one this tier does not hold.
    fn of(d: &PersistedDescriptor, etag: &str, content_types: &mut ContentTypes) -> Option<Self> {
        let ordinary = d.init.is_none()
            && d.forked_from.is_none()
            && d.fork_children.is_empty()
            && d.segments.is_none()
            && d.sealing.is_none()
            && d.watch_definitions.is_empty()
            && d.layout_version == LAYOUT_VERSION;
        if !ordinary {
            return None;
        }
        let epoch = hex16(&d.stream_epoch)?;
        let ttl_secs = d.ttl_secs.and_then(|secs| u32::try_from(secs).ok());
        let mut flags: u16 = [
            (d.deleted, DELETED),
            (d.soft_deleted, SOFT_DELETED),
            (d.sealed, SEALED),
            (d.parent_ref_pending, PARENT_REF_PENDING),
            (d.expires_at_ms.is_some(), EXPIRES_AT_SET),
            (ttl_secs.is_some(), TTL_INLINE_SET),
        ]
        .into_iter()
        .filter(|&(on, _)| on)
        .map(|(_, bit)| bit)
        .sum();
        let mut extra = Extra {
            seal_op: d.seal_op.as_deref().map(Into::into),
            logical_close_ms: d.logical_close_ms,
            ttl_secs_wide: d.ttl_secs.filter(|_| ttl_secs.is_none()),
            seal_gen_counter: d.seal_gen_counter,
            ..Extra::default()
        };
        let etag_bytes = pack_etag(etag, &mut flags, &mut extra);
        let key_fp = match hex16(&d.key_fingerprint) {
            Some(bytes) => bytes,
            None => {
                flags |= KEY_FP_RAW;
                extra.raw_key_fp = Some(d.key_fingerprint.as_str().into());
                [0; 16]
            }
        };
        let watch_sig_key = match d.watch_sig_key.as_deref() {
            None => [0; 32],
            Some(text) => match verifier32(text) {
                Some(key) => {
                    flags |= WATCH_KEY_SET;
                    key
                }
                None => {
                    extra.raw_watch_sig_key = Some(text.into());
                    [0; 32]
                }
            },
        };
        let content_type = match content_types.intern(&d.content_type) {
            Some(id) => id,
            None => {
                extra.raw_content_type = Some(d.content_type.as_str().into());
                RAW_CONTENT_TYPE
            }
        };
        Some(Entry {
            etag: etag_bytes,
            epoch,
            key_fingerprint: key_fp,
            watch_sig_key,
            created_ms: d.created_ms,
            expires_at_ms: d.expires_at_ms.unwrap_or_default(),
            touched: 0,
            extra: (!extra.is_empty()).then(|| Box::new(extra)),
            ttl_secs: ttl_secs.unwrap_or_default(),
            content_type,
            flags,
        })
    }

    fn etag_text(&self) -> String {
        if self.flags & ETAG_RAW != 0 {
            self.extra
                .as_deref()
                .and_then(|e| e.raw_etag.as_deref())
                .unwrap_or_default()
                .to_owned()
        } else if self.flags & ETAG_QUOTED != 0 {
            format!("\"{}\"", crate::crypto::hex(&self.etag))
        } else {
            crate::crypto::hex(&self.etag)
        }
    }

    fn key_fp_text(&self) -> String {
        if self.flags & KEY_FP_RAW != 0 {
            self.extra
                .as_deref()
                .and_then(|e| e.raw_key_fp.as_deref())
                .unwrap_or_default()
                .to_owned()
        } else {
            crate::crypto::hex(&self.key_fingerprint)
        }
    }

    fn watch_sig_key_text(&self) -> Option<String> {
        use base64::Engine;
        if self.flags & WATCH_KEY_SET != 0 {
            Some(base64::engine::general_purpose::STANDARD.encode(self.watch_sig_key))
        } else {
            self.extra
                .as_deref()
                .and_then(|e| e.raw_watch_sig_key.as_deref())
                .map(str::to_owned)
        }
    }

    /// The descriptor this entry was made from, for the stream `sref`.
    fn rebuild(&self, sref: &TenantStreamRef, content_types: &ContentTypes) -> PersistedDescriptor {
        let content_type = if self.content_type == RAW_CONTENT_TYPE {
            self.extra
                .as_deref()
                .and_then(|e| e.raw_content_type.as_deref())
                .unwrap_or_default()
                .to_owned()
        } else {
            content_types
                .get(self.content_type)
                .unwrap_or_default()
                .to_owned()
        };
        let extra = self.extra.as_deref();
        PersistedDescriptor {
            name: sref.name().as_str().to_string(),
            project_id: sref.project_id().clone(),
            stream_epoch: crate::crypto::hex(&self.epoch),
            key_fingerprint: self.key_fp_text(),
            created_ms: self.created_ms,
            expires_at_ms: (self.flags & EXPIRES_AT_SET != 0).then_some(self.expires_at_ms),
            deleted: self.flags & DELETED != 0,
            soft_deleted: self.flags & SOFT_DELETED != 0,
            logical_close_ms: extra.and_then(|e| e.logical_close_ms),
            forked_from: None,
            fork_children: Vec::new(),
            init: None,
            content_type,
            ttl_secs: if self.flags & TTL_INLINE_SET != 0 {
                Some(u64::from(self.ttl_secs))
            } else {
                extra.and_then(|e| e.ttl_secs_wide)
            },
            segments: None,
            sealed: self.flags & SEALED != 0,
            seal_gen_counter: extra.map_or(0, |e| e.seal_gen_counter),
            sealing: None,
            seal_op: extra.and_then(|e| e.seal_op.as_deref()).map(str::to_owned),
            watch_definitions: Vec::new(),
            parent_ref_pending: self.flags & PARENT_REF_PENDING != 0,
            watch_sig_key: self.watch_sig_key_text(),
            layout_version: LAYOUT_VERSION,
        }
    }

    /// What the entry is charged against the budget: itself, its key and
    /// one control byte of the table, plus any boxed optional/raw heap
    /// (interned content types are charged once, to the table).
    fn bytes(&self) -> usize {
        std::mem::size_of::<Entry>()
            + std::mem::size_of::<[u8; 16]>()
            + 1
            + self.extra.as_deref().map_or(0, Extra::heap)
    }
}

fn pack_etag(etag: &str, flags: &mut u16, extra: &mut Extra) -> [u8; 16] {
    if let Some(bytes) = hex16(etag) {
        bytes
    } else if let Some(bytes) = etag
        .strip_prefix('"')
        .and_then(|t| t.strip_suffix('"'))
        .and_then(hex16)
    {
        *flags |= ETAG_QUOTED;
        bytes
    } else {
        *flags |= ETAG_RAW;
        extra.raw_etag = Some(etag.into());
        [0; 16]
    }
}

/// The retained descriptors, by route hash, within a byte budget.
pub(super) struct Retained {
    by_route: HashMap<[u8; 16], Entry>,
    /// Content types held once however many entries name them.
    content_types: ContentTypes,
    bytes: usize,
    budget: usize,
    /// Keeps so far: each kept entry's `touched`.
    kept: u64,
}

/// The key of `sref` in the tier.
fn route(sref: &TenantStreamRef) -> [u8; 16] {
    crate::crypto::RouteHash::for_stream(sref).0
}

impl Retained {
    pub(super) fn new(budget: usize) -> Self {
        Retained {
            by_route: HashMap::new(),
            content_types: ContentTypes::default(),
            bytes: 0,
            budget,
            kept: 0,
        }
    }

    /// Keep what a hot slot held as it leaves the hot tier: an ordinary
    /// descriptor served with an ETag. Anything else leaves nothing.
    #[cfg(test)]
    pub(super) fn keep(&mut self, sref: &TenantStreamRef, held: &CachedDesc) {
        self.keep_parts(sref, held.desc.as_ref(), held.etag.as_deref());
    }

    pub(super) fn keep_parts(
        &mut self,
        sref: &TenantStreamRef,
        desc: Option<&StreamDesc>,
        etag: Option<&str>,
    ) {
        let (Some(desc), Some(etag)) = (desc, etag) else {
            return;
        };
        let Some(mut entry) = Entry::of(desc, etag, &mut self.content_types) else {
            return;
        };
        self.kept += 1;
        entry.touched = self.kept;
        self.bytes += entry.bytes();
        if let Some(old) = self.by_route.insert(route(sref), entry) {
            self.bytes -= old.bytes();
            self.content_types.release(old.content_type);
        }
        if self.bytes > self.budget {
            self.shed();
        }
    }

    /// The ETag and rebuilt descriptor retained for `sref`, taken out of
    /// the tier (the read that takes it fills a hot slot); `None` when
    /// nothing is retained or the rebuilt descriptor does not validate.
    pub(super) fn take(&mut self, sref: &TenantStreamRef) -> Option<(String, StreamDesc)> {
        let entry = self.by_route.remove(&route(sref))?;
        self.bytes -= entry.bytes();
        let etag = entry.etag_text();
        let rebuilt = entry.rebuild(sref, &self.content_types);
        self.content_types.release(entry.content_type);
        let desc = StreamDesc::try_from(rebuilt).ok()?;
        Some((etag, desc))
    }

    /// Hold at most `budget` bytes from now on, shedding the least recently
    /// kept entries while over it and shrinking the backing tables.
    pub(super) fn set_budget(&mut self, budget: usize) {
        self.budget = budget;
        let _ = self.trim_and_shrink(budget);
    }

    pub(super) fn budget(&self) -> usize {
        self.budget
    }

    /// Shed least-recently-kept entries down to `target_bytes` without
    /// changing the configured budget, prune unreferenced interned strings,
    /// and shrink the backing hash tables so mimalloc can reclaim pages.
    /// Returns the number of charged bytes freed.
    pub(super) fn trim_and_shrink(&mut self, target_bytes: usize) -> usize {
        let before = self.bytes;
        if target_bytes == 0 {
            self.by_route.clear();
            self.bytes = 0;
            self.content_types.clear_and_shrink();
        } else {
            self.shed_to(target_bytes);
            self.content_types.prune();
        }
        self.by_route.shrink_to_fit();
        before.saturating_sub(self.bytes)
    }

    fn shed_to(&mut self, target_bytes: usize) {
        for _ in 0..self.by_route.len() {
            if self.bytes <= target_bytes {
                break;
            }
            self.shed();
        }
    }

    #[cfg(test)]
    pub(super) fn table_capacity(&self) -> (usize, usize) {
        (self.by_route.capacity(), self.content_types.active_len())
    }

    /// Drop what is retained for `sref` (a write, or a hot slot taking the
    /// stream over).
    pub(super) fn forget(&mut self, sref: &TenantStreamRef) {
        if let Some(entry) = self.by_route.remove(&route(sref)) {
            self.bytes -= entry.bytes();
            self.content_types.release(entry.content_type);
        }
    }

    /// Over budget: the least recently kept eighth of the entries goes, in
    /// one pass (keep counters are distinct, so exactly that many), so the
    /// cost per keep stays constant.
    fn shed(&mut self) {
        let mut ages: Vec<u64> = self.by_route.values().map(|e| e.touched).collect();
        let n = (ages.len() / 8).max(1);
        let (_, cutoff, _) = ages.select_nth_unstable(n - 1);
        let cutoff = *cutoff;
        let mut freed = 0;
        let content_types = &mut self.content_types;
        self.by_route.retain(|_, e| {
            let gone = e.touched <= cutoff;
            if gone {
                freed += e.bytes();
                content_types.release(e.content_type);
            }
            !gone
        });
        self.bytes -= freed;
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.by_route.len()
    }

    #[cfg(test)]
    pub(super) fn content_type_slots_len(&self) -> usize {
        self.content_types.slots.len()
    }

    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }
}

#[cfg(test)]
pub(super) fn entry_size() -> usize {
    std::mem::size_of::<Entry>()
}

#[cfg(test)]
pub(super) fn extra_size() -> usize {
    std::mem::size_of::<Extra>().next_multiple_of(8)
}

/// What an entry made from `d` and `etag` is charged.
#[cfg(test)]
pub(super) fn charged(d: &PersistedDescriptor, etag: &str) -> usize {
    Entry::of(d, etag, &mut ContentTypes::default()).map_or(0, |e| e.bytes())
}

#[cfg(test)]
pub(super) fn round_trip(
    d: &PersistedDescriptor,
    etag: &str,
    sref: &TenantStreamRef,
) -> Option<(PersistedDescriptor, String)> {
    let mut content_types = ContentTypes::default();
    Entry::of(d, etag, &mut content_types).map(|e| (e.rebuild(sref, &content_types), e.etag_text()))
}

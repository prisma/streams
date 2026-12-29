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
//!
//! The tier's memory is its budget: ordinary entries are 80-byte slots of an
//! arena (`Arena`) reserved once at the most the budget holds, never doubled,
//! and what few entries carry beside their slot is in a side table (`Extra`).
//! What the budget has no room for goes to local disk (`disk`), where a read
//! finds it as it would have here.
use std::cell::OnceCell;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, TryReserveError};
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;

#[cfg(test)]
use crate::registry::CachedDesc;
use crate::registry::{LAYOUT_VERSION, PersistedDescriptor, StreamDesc};
use crate::tenant::TenantStreamRef;

mod disk;
use disk::DiskRetained;

/// The retained tier's byte budget until it is configurable: 64 MiB.
pub(super) const RETAIN_BYTES: usize = 64 << 20;
/// The most a budget counts for (50 million entries): a larger one is held to
/// it, so a slot's index fits its `u32` link.
const MAX_BUDGET: usize = 4 << 30;

/// What an entry is charged: its slot and its link, and 2 bytes for its share
/// of the bucket heads (`BYTES_PER_BUCKET`) and of the shed queue (8 bytes for
/// one entry in `SHED_FRACTION`).
const SLOT_CHARGE: usize = 86;
/// The budget bytes a bucket is for: 262,144 buckets, 1 MiB of heads, at the
/// 62 MiB default, about 2.9 entries each. A budget's heads take at most a
/// 62nd of it.
const BYTES_PER_BUCKET: usize = 248;
/// One pass over the tier finds the oldest one entry in this many
/// (`ShedQueue`).
const SHED_FRACTION: usize = 16;
/// What an entry in the side table is charged beside its slot: its row at the
/// emptiest the table is after it doubles (7/16 full).
const EXTRA_CHARGE: usize = ((std::mem::size_of::<([u8; 16], Extra)>() + 1) * 16).div_ceil(7);

const DELETED: u16 = 1;
const SOFT_DELETED: u16 = 1 << 1;
const SEALED: u16 = 1 << 2;
const PARENT_REF_PENDING: u16 = 1 << 3;
const ETAG_QUOTED: u16 = 1 << 4;
const ETAG_RAW: u16 = 1 << 5;
const KEY_FP_RAW: u16 = 1 << 6;
const EXPIRES_AT_SET: u16 = 1 << 7;
const TTL_INLINE_SET: u16 = 1 << 8;
/// The side table holds an `Extra` for this entry.
const HAS_EXTRA: u16 = 1 << 9;
/// The slot holds no entry: it is on the arena's free list.
const VACANT: u16 = 1 << 10;

/// The end of a bucket's chain or of the free list: past every slot.
const NONE: u32 = u32::MAX;

const RAW_CONTENT_TYPE: u16 = u16::MAX;
/// Cap on interned content types before falling back to `Rare::content_type`.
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

    fn prune(&mut self) {
        while matches!(self.slots.last(), Some(None)) {
            self.slots.pop();
        }
        self.slots.shrink_to_fit();
    }

    fn snapshot(&self) -> Vec<Option<Box<str>>> {
        self.slots
            .iter()
            .map(|slot| slot.as_ref().map(|(text, _)| text.clone()))
            .collect()
    }

    fn clear(&mut self) {
        self.slots.clear();
        self.slots.shrink_to_fit();
    }

    #[cfg(test)]
    fn active_len(&self) -> usize {
        self.slots.iter().filter(|s| s.is_some()).count()
    }
}

/// What few entries carry beside their slot, in the side table.
struct Extra {
    /// Held when `EXPIRES_AT_SET`.
    expires_at_ms: i64,
    /// Held when `TTL_INLINE_SET`; a wider one is `Rare::ttl_secs_wide`.
    ttl_secs: u32,
    rare: Option<Box<Rare>>,
}

impl Extra {
    fn bytes(&self) -> usize {
        EXTRA_CHARGE + self.rare.as_deref().map_or(0, Rare::heap)
    }
}

/// Fields no ordinary stream or queue, with a TTL or without, has: the
/// verifier of a watch, a seal's outcome, and text that is not in the form the
/// slot packs (`hex16`, an interned content type).
#[derive(Default, PartialEq)]
struct Rare {
    etag: Option<Box<str>>,
    key_fingerprint: Option<Box<str>>,
    content_type: Option<Box<str>>,
    watch_sig_key: Option<Box<str>>,
    seal_op: Option<Box<str>>,
    logical_close_ms: Option<i64>,
    /// A TTL past `u32::MAX` seconds.
    ttl_secs_wide: Option<u64>,
    seal_gen_counter: u64,
}

impl Rare {
    fn heap(&self) -> usize {
        let text = [
            &self.etag,
            &self.key_fingerprint,
            &self.content_type,
            &self.watch_sig_key,
            &self.seal_op,
        ];
        std::mem::size_of::<Self>()
            + text
                .into_iter()
                .map(|text| str_heap(text.as_deref()))
                .sum::<usize>()
    }
}

/// What every retained descriptor has, in 80 bytes without padding. The name
/// and project are the request's (`TenantStreamRef`), so they are not held.
#[derive(Clone, Copy)]
struct Slot80 {
    /// The entry's key (`route`).
    route: [u8; 16],
    etag: [u8; 16],
    epoch: [u8; 16],
    key_fingerprint: [u8; 16],
    created_ms: i64,
    /// The tier's keep counter, which wraps, when this entry was kept.
    touched: u32,
    content_type: u16,
    flags: u16,
}

const _: () = assert!(std::mem::size_of::<Slot80>() == 80);

impl Slot80 {
    fn has(&self, flag: u16) -> bool {
        self.flags & flag != 0
    }
}

/// One retained descriptor: every field an ordinary descriptor serves and the
/// ETag it was served under.
struct Entry {
    slot: Slot80,
    /// Held when `HAS_EXTRA`.
    extra: Option<Extra>,
}

impl Entry {
    /// The compact form of an ordinary descriptor served under `etag`,
    /// or `None` for one this tier does not hold.
    fn of(
        route: [u8; 16],
        d: &PersistedDescriptor,
        etag: &str,
        content_types: &mut ContentTypes,
    ) -> Option<Self> {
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
        let mut rare = Rare {
            watch_sig_key: d.watch_sig_key.as_deref().map(Into::into),
            seal_op: d.seal_op.as_deref().map(Into::into),
            logical_close_ms: d.logical_close_ms,
            ttl_secs_wide: d.ttl_secs.filter(|_| ttl_secs.is_none()),
            seal_gen_counter: d.seal_gen_counter,
            ..Rare::default()
        };
        let (etag, etag_form) = pack_etag(etag, &mut rare);
        let key_fingerprint = hex16(&d.key_fingerprint);
        if key_fingerprint.is_none() {
            rare.key_fingerprint = Some(d.key_fingerprint.as_str().into());
        }
        let content_type = content_types.intern(&d.content_type).unwrap_or_else(|| {
            rare.content_type = Some(d.content_type.as_str().into());
            RAW_CONTENT_TYPE
        });
        let rare = (rare != Rare::default()).then(|| Box::new(rare));
        let has_extra = d.expires_at_ms.is_some() || ttl_secs.is_some() || rare.is_some();
        let flags: u16 = [
            (d.deleted, DELETED),
            (d.soft_deleted, SOFT_DELETED),
            (d.sealed, SEALED),
            (d.parent_ref_pending, PARENT_REF_PENDING),
            (key_fingerprint.is_none(), KEY_FP_RAW),
            (d.expires_at_ms.is_some(), EXPIRES_AT_SET),
            (ttl_secs.is_some(), TTL_INLINE_SET),
            (has_extra, HAS_EXTRA),
        ]
        .into_iter()
        .filter(|&(on, _)| on)
        .map(|(_, bit)| bit)
        .sum();
        Some(Entry {
            slot: Slot80 {
                route,
                etag,
                epoch,
                key_fingerprint: key_fingerprint.unwrap_or_default(),
                created_ms: d.created_ms,
                touched: 0,
                content_type,
                flags: flags + etag_form,
            },
            extra: has_extra.then(|| Extra {
                expires_at_ms: d.expires_at_ms.unwrap_or_default(),
                ttl_secs: ttl_secs.unwrap_or_default(),
                rare,
            }),
        })
    }

    fn rare(&self) -> Option<&Rare> {
        self.extra.as_ref()?.rare.as_deref()
    }

    fn etag_text(&self) -> String {
        let hex = crate::crypto::hex(&self.slot.etag);
        if self.slot.has(ETAG_QUOTED) {
            format!("\"{hex}\"")
        } else if self.slot.has(ETAG_RAW) {
            self.rare_text(|rare| &rare.etag)
        } else {
            hex
        }
    }

    /// The text of a field its slot could not pack.
    fn rare_text(&self, field: impl Fn(&Rare) -> &Option<Box<str>>) -> String {
        self.rare()
            .and_then(|rare| field(rare).as_deref())
            .unwrap_or_default()
            .to_owned()
    }

    /// The descriptor this entry was made from, for the stream `sref`.
    /// `content_type` is what its slot's id names, if it names one.
    fn rebuild(&self, sref: &TenantStreamRef, content_type: Option<&str>) -> PersistedDescriptor {
        let slot = &self.slot;
        let rare = self.rare();
        PersistedDescriptor {
            name: sref.name().as_str().to_string(),
            project_id: sref.project_id().clone(),
            stream_epoch: crate::crypto::hex(&slot.epoch),
            key_fingerprint: if slot.has(KEY_FP_RAW) {
                self.rare_text(|rare| &rare.key_fingerprint)
            } else {
                crate::crypto::hex(&slot.key_fingerprint)
            },
            created_ms: slot.created_ms,
            expires_at_ms: self
                .extra
                .as_ref()
                .filter(|_| slot.has(EXPIRES_AT_SET))
                .map(|extra| extra.expires_at_ms),
            deleted: slot.has(DELETED),
            soft_deleted: slot.has(SOFT_DELETED),
            logical_close_ms: rare.and_then(|rare| rare.logical_close_ms),
            forked_from: None,
            fork_children: Vec::new(),
            init: None,
            content_type: content_type.map_or_else(
                || self.rare_text(|rare| &rare.content_type),
                ToOwned::to_owned,
            ),
            ttl_secs: self
                .extra
                .as_ref()
                .filter(|_| slot.has(TTL_INLINE_SET))
                .map(|extra| u64::from(extra.ttl_secs))
                .or_else(|| rare?.ttl_secs_wide),
            segments: None,
            sealed: slot.has(SEALED),
            seal_gen_counter: rare.map_or(0, |rare| rare.seal_gen_counter),
            sealing: None,
            seal_op: rare
                .and_then(|rare| rare.seal_op.as_deref())
                .map(ToOwned::to_owned),
            watch_definitions: Vec::new(),
            parent_ref_pending: slot.has(PARENT_REF_PENDING),
            watch_sig_key: rare
                .and_then(|rare| rare.watch_sig_key.as_deref())
                .map(ToOwned::to_owned),
            layout_version: LAYOUT_VERSION,
        }
    }

    /// What the entry is charged against the budget (interned content types
    /// are charged once, to their table).
    fn bytes(&self) -> usize {
        SLOT_CHARGE + self.extra.as_ref().map_or(0, Extra::bytes)
    }
}

/// `etag` packed, and the flag that says how it was written: bare hex has
/// none, text that is not hex stays text.
fn pack_etag(etag: &str, rare: &mut Rare) -> ([u8; 16], u16) {
    let quoted = || etag.strip_prefix('"')?.strip_suffix('"');
    if let Some(bytes) = hex16(etag) {
        (bytes, 0)
    } else if let Some(bytes) = quoted().and_then(hex16) {
        (bytes, ETAG_QUOTED)
    } else {
        rare.etag = Some(etag.into());
        ([0; 16], ETAG_RAW)
    }
}

/// The entries' slots, chained from a table of bucket heads. The slots are
/// reserved once, at the most the budget holds (memory the allocator maps and
/// the tier touches as it fills), so the table never doubles.
struct Arena {
    slots: Vec<Slot80>,
    /// Each slot's next in its bucket's chain, or in the free list.
    next: Vec<u32>,
    /// Each bucket's first slot; empty until the arena holds one.
    heads: Vec<u32>,
    /// The first of the slots entries left, which the next ones take.
    free: u32,
    live: usize,
    /// The most slots and the buckets of the budget the arena is sized for.
    cap: usize,
    buckets: usize,
    /// Seeded, as a `HashMap`'s: a client that picks names whose route hashes
    /// share bits does not pick their buckets.
    hasher: RandomState,
}

impl Arena {
    fn new(budget: usize) -> Self {
        Self {
            slots: Vec::new(),
            next: Vec::new(),
            heads: Vec::new(),
            free: NONE,
            live: 0,
            cap: budget / SLOT_CHARGE,
            buckets: 1 << (budget / BYTES_PER_BUCKET).max(1).ilog2(),
            hasher: RandomState::new(),
        }
    }

    /// Hold `slot`, whose route the arena does not hold.
    fn insert(&mut self, slot: Slot80) -> Result<(), TryReserveError> {
        let mut at = self.free as usize;
        if let Some(vacant) = self.slots.get_mut(at) {
            *vacant = slot;
            self.free = self.next[at];
        } else {
            self.reserve()?;
            at = self.slots.len();
            self.slots.push(slot);
            self.next.push(NONE);
        }
        self.link(at);
        self.live += 1;
        Ok(())
    }

    /// The bucket heads, and room for every slot the budget holds, exactly:
    /// nothing to do from the first entry until a `repack`.
    fn reserve(&mut self) -> Result<(), TryReserveError> {
        if self.heads.is_empty() {
            self.heads = vec![NONE; self.buckets];
        }
        let room = self.cap - self.slots.len();
        self.next.try_reserve_exact(room)?;
        self.slots.try_reserve_exact(room)
    }

    /// Put the slot at `at` first in its route's chain.
    fn link(&mut self, at: usize) {
        let bucket = self.bucket(&self.slots[at].route);
        self.next[at] = self.heads[bucket];
        self.heads[bucket] = u32::try_from(at).unwrap_or(NONE);
    }

    fn bucket(&self, route: &[u8; 16]) -> usize {
        let hash = self.hasher.hash_one(route);
        usize::try_from(hash % self.buckets as u64).unwrap_or(0)
    }

    /// Take the entry of `route` out; its slot goes to the next one.
    fn remove(&mut self, route: &[u8; 16]) -> Option<Slot80> {
        let bucket = self.bucket(route);
        let mut before = None;
        let mut link = *self.heads.get(bucket)?;
        while self.slots.get(link as usize)?.route != *route {
            before = Some(link as usize);
            link = self.next[link as usize];
        }
        let at = link as usize;
        match before {
            Some(before) => self.next[before] = self.next[at],
            None => self.heads[bucket] = self.next[at],
        }
        self.next[at] = self.free;
        self.free = link;
        self.live -= 1;
        let slot = self.slots[at];
        self.slots[at].flags = VACANT;
        Some(slot)
    }

    /// The entries held, their slots' order.
    fn held(&self) -> impl Iterator<Item = (u32, &Slot80)> {
        (0u32..)
            .zip(&self.slots)
            .filter(|(_, slot)| !slot.has(VACANT))
    }

    /// Pack the entries at the front, give back the memory of the other slots
    /// and size the table for `budget`.
    fn repack(&mut self, budget: usize) {
        let mut slots = std::mem::take(&mut self.slots);
        *self = Self::new(budget);
        slots.retain(|slot| !slot.has(VACANT));
        if slots.is_empty() {
            return;
        }
        slots.shrink_to_fit();
        self.heads = vec![NONE; self.buckets];
        self.next = vec![NONE; slots.len()];
        self.live = slots.len();
        self.slots = slots;
        for at in 0..self.live {
            self.link(at);
        }
    }
}

/// The least recently kept sixteenth of the tier, found in one pass, which
/// leaves an entry at a time as the budget needs its room: the tier stays
/// full, and no keep pays for more than the pass and the entries it replaces.
#[derive(Default)]
struct ShedQueue {
    /// The keep counter at the pass, from which the ages count.
    at: u32,
    /// (age, slot) of each, the oldest first.
    oldest: std::vec::IntoIter<Reverse<(u32, u32)>>,
}

impl ShedQueue {
    fn of(arena: &Arena, kept: u32) -> Self {
        let n = (arena.live / SHED_FRACTION).max(1);
        let mut oldest = BinaryHeap::with_capacity(n);
        for (at, slot) in arena.held() {
            let entry = Reverse((kept.wrapping_sub(slot.touched), at));
            if oldest.len() < n {
                oldest.push(entry);
            } else if let Some(mut youngest) = oldest.peek_mut() {
                *youngest = entry.min(*youngest);
            }
        }
        Self {
            at: kept,
            oldest: oldest.into_sorted_vec().into_iter(),
        }
    }

    /// The route of the oldest entry the tier still holds as the pass found
    /// it: one taken, forgotten or kept again since is passed over.
    fn next(&mut self, arena: &Arena) -> Option<[u8; 16]> {
        self.oldest.find_map(|Reverse((age, at))| {
            let slot = arena.slots.get(at as usize)?;
            let as_found = !slot.has(VACANT) && slot.touched == self.at.wrapping_sub(age);
            as_found.then_some(slot.route)
        })
    }
}

/// The retained descriptors, by route hash, within a byte budget.
pub(super) struct Retained {
    arena: Arena,
    extras: HashMap<[u8; 16], Extra>,
    /// Content types held once however many entries name them.
    content_types: ContentTypes,
    bytes: usize,
    budget: usize,
    /// Keeps so far, wrapping: each kept entry's `touched`.
    kept: u32,
    queue: ShedQueue,
    /// Opened by the first entry the budget sheds, so a server whose tier never
    /// fills makes no file; `None` once the host refused one.
    disk: OnceCell<Option<Arc<DiskRetained>>>,
}

/// Trimmed entries detached from the RAM tier under the registry lock and
/// written to `DiskRetained` off-lock, grouped by 4 KiB bucket.
pub(super) struct PendingSpill {
    disk: Arc<DiskRetained>,
    slots: Vec<Slot80>,
    extras: HashMap<[u8; 16], Extra>,
    content_types: Vec<Option<Box<str>>>,
}

impl PendingSpill {
    pub(super) fn flush(self) {
        self.disk
            .put_batch(self.slots, &self.extras, &self.content_types);
    }

    pub(super) async fn flush_async(self) {
        self.disk
            .put_batch_async(self.slots, &self.extras, &self.content_types)
            .await;
    }
}

/// The key of `sref` in the tier.
fn route(sref: &TenantStreamRef) -> [u8; 16] {
    crate::crypto::RouteHash::for_stream(sref).0
}

impl Retained {
    pub(super) fn new(budget: usize) -> Self {
        let budget = budget.min(MAX_BUDGET);
        Retained {
            arena: Arena::new(budget),
            extras: HashMap::new(),
            content_types: ContentTypes::default(),
            bytes: 0,
            budget,
            kept: 0,
            queue: ShedQueue::default(),
            disk: OnceCell::new(),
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
        let Some(mut entry) = Entry::of(route(sref), desc, etag, &mut self.content_types) else {
            return;
        };
        self.forget_route(&entry.slot.route);
        self.kept = self.kept.wrapping_add(1);
        entry.slot.touched = self.kept;
        if let Some(room) = self.budget.checked_sub(entry.bytes()) {
            self.shed_to(room);
            self.hold(entry);
        } else {
            self.content_types.release(entry.slot.content_type);
        }
    }

    /// Hold `entry`, for which there is room in the budget. An allocator that
    /// refuses the arena (a budget past the host's memory) leaves it out.
    fn hold(&mut self, entry: Entry) {
        if self.arena.insert(entry.slot).is_err() {
            self.content_types.release(entry.slot.content_type);
            return;
        }
        self.bytes += entry.bytes();
        if let Some(extra) = entry.extra {
            self.extras.insert(entry.slot.route, extra);
        }
    }

    /// Take the entry of `route` out of the tier, its content type still held.
    fn remove(&mut self, route: &[u8; 16]) -> Option<Entry> {
        let slot = self.arena.remove(route)?;
        let extra = if slot.has(HAS_EXTRA) {
            self.extras.remove(route)
        } else {
            None
        };
        let entry = Entry { slot, extra };
        self.bytes -= entry.bytes();
        Some(entry)
    }

    /// The ETag and rebuilt descriptor retained for `sref`, in memory or on
    /// disk, taken out of the tier (the read that takes it fills a hot slot);
    /// `None` when nothing is retained or the rebuilt descriptor does not
    /// validate.
    pub(super) fn take(&mut self, sref: &TenantStreamRef) -> Option<(String, StreamDesc)> {
        let route = route(sref);
        let (entry, rebuilt) = if let Some(entry) = self.remove(&route) {
            let content_type = self.content_types.get(entry.slot.content_type);
            let rebuilt = entry.rebuild(sref, content_type);
            self.content_types.release(entry.slot.content_type);
            (entry, rebuilt)
        } else {
            let (entry, content_type) = self.on_disk()?.take(&route)?;
            let rebuilt = entry.rebuild(sref, Some(&content_type));
            (entry, rebuilt)
        };
        let desc = StreamDesc::try_from(rebuilt).ok()?;
        Some((entry.etag_text(), desc))
    }

    /// The disk tier, if something was ever shed to it.
    fn on_disk(&self) -> Option<&DiskRetained> {
        self.disk.get()?.as_deref()
    }

    fn disk_arc(&self) -> Option<Arc<DiskRetained>> {
        self.disk
            .get_or_init(|| {
                DiskRetained::open()
                    .inspect_err(|error| {
                        tracing::warn!(%error, "no local disk for retained descriptors: past REGISTRY_RETAIN_MB their streams pay a GET");
                    })
                    .ok()
                    .map(Arc::new)
            })
            .clone()
    }

    /// Write an entry the budget has no room for to disk.
    fn spill(&self, entry: &Entry) {
        if let Some(disk) = self.disk_arc()
            && let Some(content_type) = self.content_types.get(entry.slot.content_type)
        {
            disk.put(entry, content_type);
        }
    }

    /// Hold at most `budget` bytes from now on, returning any shed entries to
    /// flush to disk off-lock.
    pub(super) fn take_set_budget_spill(&mut self, budget: usize) -> Option<PendingSpill> {
        self.budget = budget.min(MAX_BUDGET);
        self.take_trim_spill(self.budget).1
    }

    /// Hold at most `budget` bytes from now on, shedding the least recently
    /// kept entries while over it and sizing the tables for it.
    #[cfg(test)]
    pub(super) fn set_budget(&mut self, budget: usize) {
        if let Some(spill) = self.take_set_budget_spill(budget) {
            spill.flush();
        }
    }

    pub(super) fn budget(&self) -> usize {
        self.budget
    }

    /// Shed least-recently-kept entries down to `target_bytes` without
    /// changing the configured budget, prune unreferenced interned strings,
    /// and pack the tables so mimalloc can reclaim pages. Returns the charged
    /// bytes freed and any detached entries to write to `DiskRetained`
    /// off-lock.
    pub(super) fn take_trim_spill(&mut self, target_bytes: usize) -> (usize, Option<PendingSpill>) {
        let before = self.bytes;
        let spill = if target_bytes == 0 {
            self.take_all_spill()
        } else {
            self.take_partial_spill(target_bytes)
        };
        self.queue = ShedQueue::default();
        self.extras.shrink_to_fit();
        self.content_types.prune();
        (before.saturating_sub(self.bytes), spill)
    }

    fn take_all_spill(&mut self) -> Option<PendingSpill> {
        let old = std::mem::replace(&mut self.arena, Arena::new(self.budget));
        let extras = std::mem::take(&mut self.extras);
        let disk = (self.bytes != 0).then(|| self.disk_arc()).flatten();
        let content_types = disk
            .as_ref()
            .map(|_| self.content_types.snapshot())
            .unwrap_or_default();
        self.content_types.clear();
        self.bytes = 0;
        disk.map(|disk| PendingSpill {
            disk,
            slots: old.slots,
            extras,
            content_types,
        })
    }

    fn take_partial_spill(&mut self, target_bytes: usize) -> Option<PendingSpill> {
        if self.bytes <= target_bytes {
            self.arena.repack(self.budget);
            return None;
        }
        let disk = self.disk_arc();
        let content_types = disk
            .as_ref()
            .map(|_| self.content_types.snapshot())
            .unwrap_or_default();
        let (mut slots, mut extras) = (Vec::new(), HashMap::new());
        while self.bytes > target_bytes {
            let Some(entry) = self.shed() else {
                break;
            };
            self.content_types.release(entry.slot.content_type);
            if disk.is_none() {
                continue;
            }
            if let Some(extra) = entry.extra {
                extras.insert(entry.slot.route, extra);
            }
            slots.push(entry.slot);
        }
        self.arena.repack(self.budget);
        disk.map(|disk| PendingSpill {
            disk,
            slots,
            extras,
            content_types,
        })
    }

    /// Shed least-recently-kept entries down to `target_bytes` and flush them
    /// to disk synchronously.
    #[cfg(test)]
    pub(super) fn trim_and_shrink(&mut self, target_bytes: usize) -> usize {
        let (freed, spill) = self.take_trim_spill(target_bytes);
        if let Some(spill) = spill {
            spill.flush();
        }
        freed
    }

    /// Drop what is retained for `sref` (a write, or a hot slot taking the
    /// stream over).
    pub(super) fn forget(&mut self, sref: &TenantStreamRef) {
        let route = route(sref);
        self.forget_route(&route);
        if let Some(disk) = self.on_disk() {
            disk.forget(&route);
        }
    }

    fn forget_route(&mut self, route: &[u8; 16]) {
        if let Some(entry) = self.remove(route) {
            self.content_types.release(entry.slot.content_type);
        }
    }

    /// Shed the least recently kept entries until at most `target_bytes` are
    /// held, writing each victim to disk.
    fn shed_to(&mut self, target_bytes: usize) {
        while self.bytes > target_bytes {
            let Some(entry) = self.shed() else {
                break;
            };
            self.spill(&entry);
            self.content_types.release(entry.slot.content_type);
        }
    }

    /// Take the least recently kept entry out.
    fn shed(&mut self) -> Option<Entry> {
        let oldest = self.queue.next(&self.arena).or_else(|| {
            // The side table gives back what its last entries left, once a pass.
            self.extras.shrink_to_fit();
            self.queue = ShedQueue::of(&self.arena, self.kept);
            self.queue.next(&self.arena)
        });
        self.remove(&oldest?)
    }

    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }
}

#[cfg(test)]
impl Retained {
    /// A tier on a host that refuses it a file.
    pub(super) fn ram_only(budget: usize) -> Self {
        Self {
            disk: OnceCell::from(None),
            ..Self::new(budget)
        }
    }

    pub(super) fn len(&self) -> usize {
        self.arena.live
    }

    /// The slots reserved, and the content types some entry names.
    pub(super) fn table_capacity(&self) -> (usize, usize) {
        (self.arena.slots.capacity(), self.content_types.active_len())
    }

    pub(super) fn content_type_slots_len(&self) -> usize {
        self.content_types.slots.len()
    }

    /// The bytes the tables of a tier without extras hold, as allocated.
    pub(super) fn footprint(&self) -> usize {
        let link = std::mem::size_of::<u32>();
        self.arena.slots.capacity() * std::mem::size_of::<Slot80>()
            + self.arena.next.capacity() * link
            + self.arena.heads.capacity() * link
            + self.shed_queue_len() * 2 * link
    }

    pub(super) fn shed_queue_len(&self) -> usize {
        self.queue.oldest.len()
    }

    /// (The most ordinary entries, the buckets) a budget is sized for.
    pub(super) fn sized_for(budget: usize) -> (usize, usize) {
        let arena = Arena::new(budget);
        (arena.cap, arena.buckets)
    }

    /// The buckets that hold an entry.
    pub(super) fn buckets_used(&self) -> usize {
        self.arena.heads.iter().filter(|&&at| at != NONE).count()
    }

    /// The rows the side table holds, and has room for.
    pub(super) fn extras(&self) -> (usize, usize) {
        (self.extras.len(), self.extras.capacity())
    }

    pub(super) fn set_kept_for_tests(&mut self, kept: u32) {
        self.kept = kept;
    }

    pub(super) fn disk_opened(&self) -> bool {
        self.disk.get().is_some()
    }
}

/// What an entry that needs the side table is charged beside its slot, before
/// its text: its row, and the box of its rare fields when it has any.
#[cfg(test)]
pub(super) fn extra_charge(rare: bool) -> usize {
    EXTRA_CHARGE + usize::from(rare) * std::mem::size_of::<Rare>()
}

/// What an entry made from `d` and `etag` is charged.
#[cfg(test)]
pub(super) fn charged(d: &PersistedDescriptor, etag: &str) -> usize {
    Entry::of([0; 16], d, etag, &mut ContentTypes::default()).map_or(0, |e| e.bytes())
}

#[cfg(test)]
pub(super) fn round_trip(
    d: &PersistedDescriptor,
    etag: &str,
    sref: &TenantStreamRef,
) -> Option<(PersistedDescriptor, String)> {
    let mut content_types = ContentTypes::default();
    let entry = Entry::of(route(sref), d, etag, &mut content_types)?;
    let rebuilt = entry.rebuild(sref, content_types.get(entry.slot.content_type));
    Some((rebuilt, entry.etag_text()))
}

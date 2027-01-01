//! Catalog pages: one bounded, budgeted scan of descriptor objects, read
//! through the same decoder the registry serves from. The project catalog
//! (§10.3) scans one project's prefix; the reconciliation page scans every
//! project in the cell. Both bind each descriptor to the identity its OWN
//! object key names.
use super::*;

/// A stored descriptor a page reads is at most this long; a longer one
/// fails its page closed.
const MAX_DESCRIPTOR_BYTES: usize = 128 * 1024;

impl Registry {
    /// Serialized descriptor byte ceiling enforced by catalog pages and split admission.
    pub(crate) const MAX_DESCRIPTOR_BYTES: usize = MAX_DESCRIPTOR_BYTES;
}
/// A page holds at most this many bytes of descriptors, each counted as
/// `held_bytes` estimates it decoded.
const MAX_PAGE_BYTES: usize = 4 * 1024 * 1024;
/// The descriptors a page fetches ahead of the one it consumes.
const PREFETCH: usize = 8;
/// The longest a key count waits for its listing's next key, a page's own
/// deadline: a count of any length ends at its first listing request that
/// makes no progress (Addendum 1 of the forward-wedge ruling, 2026-11-19).
const LIST_STEP_DEADLINE: Duration = Duration::from_secs(10);
/// What decoding adds to a stored descriptor a customer can make, at most:
/// the decoded descriptor's own size, and for the most watch definitions a
/// creation document allows (64 of 16 pointers) each definition's inline
/// size, its field vector's buffer and the rounding of its name's and its
/// pointers' heap blocks (at most 7 bytes each), whose text is already
/// stored. 36,000 bytes today. A segment map decodes to less than it
/// stores, and fork children are made only through the raw surface (an
/// operator's), so neither is in this bound.
const MAX_DECODED_EXTRA: usize = std::mem::size_of::<StreamDesc>()
    + 64 * (std::mem::size_of::<WatchDefinition>() + 7 + 16 * (std::mem::size_of::<String>() + 7));

/// What a page holds for a descriptor it read as `stored` bytes, as
/// estimated: the stored bytes (no string decodes longer than it is
/// stored), the decoded descriptor's own size, and the heap its variable
/// parts allocate (`cache::descriptor_heap`) less the watch definitions'
/// text, which the stored bytes already count. A fork child's or a
/// segment's text is counted twice, so such pages come out shorter, never
/// longer. A descriptor gone between the listing and its read holds
/// nothing.
fn held_bytes(desc: Option<&StreamDesc>, stored: usize) -> usize {
    let Some(desc) = desc else {
        return stored;
    };
    let text: usize = desc
        .watch_definitions
        .iter()
        .map(|w| w.name.len() + w.fields.iter().map(String::len).sum::<usize>())
        .sum();
    let decoded = std::mem::size_of::<StreamDesc>() + super::cache::descriptor_heap(desc);
    stored + decoded.saturating_sub(text)
}

/// The last listing entry a page consumed: its object key and the identity
/// that key names. Each entry point continues from the half it owns.
type Consumed = (ObjPath, crate::tenant::TenantStreamRef);

/// The identity a descriptor key names, for exactly the keys `desc_path`
/// mints. Anything else under the projects root (a foreign object,
/// non-canonical hex, an id or name the validated constructors refuse) is
/// `None`, and the scan fails closed on it rather than skip a descriptor
/// nobody could then close.
fn sref_of_key(cell: &str, key: &ObjPath) -> Option<crate::tenant::TenantStreamRef> {
    let text = key.as_ref();
    if !text.is_ascii() {
        // `unhex` slices by byte index.
        return None;
    }
    let (project_hex, name_hex) = text
        .strip_prefix(CONTAINERS_ROOT)?
        .strip_suffix(".json")?
        .split_once("/streams/")?;
    let project = String::from_utf8(crate::crypto::unhex(project_hex)?).ok()?;
    let name = String::from_utf8(crate::crypto::unhex(name_hex)?).ok()?;
    let sref = crate::tenant::TenantStreamRef::new(
        crate::tenant::ProjectId::new(&project).ok()?,
        crate::tenant::CanonicalStreamName::new(&name).ok()?,
    );
    (desc_path(cell, &sref) == *key).then_some(sref)
}

/// A descriptor object that fails key binding, byte budget or decoding:
/// corruption, never a transient store failure (edge change #329).
fn corrupt_entry(message: &str) -> object_store::Error {
    object_store::Error::Generic {
        store: "registry",
        source: Box::new(super::cache::CorruptDescriptor(message.to_string())),
    }
}

impl Registry {
    /// The most bytes a project page of `limit` streams holds at once, its
    /// descriptors decoded: its page, at most 4 MiB, and the descriptors
    /// fetched ahead of it, each at most 128 KiB stored and what decoding
    /// adds (`MAX_DECODED_EXTRA`); about 5.3 MiB in all. The catalog reserves
    /// this much read memory before it reads the page (public-beta phase B
    /// item B6).
    pub(crate) fn catalog_page_bytes(limit: usize) -> u64 {
        let descriptor = MAX_DESCRIPTOR_BYTES + MAX_DECODED_EXTRA;
        let page = limit.saturating_mul(descriptor).min(MAX_PAGE_BYTES);
        let ahead = PREFETCH.saturating_mul(descriptor);
        u64::try_from(page.saturating_add(ahead)).unwrap_or(u64::MAX)
    }

    /// §10.3: one project's ACTIVE descriptors, continued by stream name.
    pub(super) async fn project_page(
        &self,
        project: &crate::tenant::ProjectId,
        after: Option<&str>,
        limit: usize,
    ) -> Result<CatalogPage, object_store::Error> {
        let root = project_streams_prefix(project);
        let offset = after.map(|n| ObjPath::from(format!("{root}{}.json", hex(n.as_bytes()))));
        let (streams, last, exhausted) = self
            .catalog_page(&root, offset.as_ref(), limit, false)
            .await?;
        Ok(CatalogPage {
            streams,
            next_after: last.map(|(_, sref)| sref.name().as_str().to_owned()),
            exhausted,
        })
    }

    /// One project's descriptors that hold a stream slot, continued by stream
    /// name: every descriptor not tombstoned, soft-deleted, expired and
    /// half-built included, as `release_stream` frees a slot only at a
    /// tombstone (Addendum 2 of the forward-wedge ruling, 2026-11-19). The
    /// stream count's walk, never a customer surface: the customer catalog
    /// stays `project_page`'s active streams.
    pub(crate) async fn project_held_page(
        &self,
        project: &crate::tenant::ProjectId,
        after: Option<&str>,
        limit: usize,
    ) -> Result<CatalogPage, object_store::Error> {
        #[cfg(test)]
        if self.take_fail_next_list(project) {
            return Err(catalog_error("armed list failpoint"));
        }
        let root = project_streams_prefix(project);
        let offset = after.map(|n| ObjPath::from(format!("{root}{}.json", hex(n.as_bytes()))));
        let (mut streams, last, exhausted) = self
            .catalog_page(&root, offset.as_ref(), limit, true)
            .await?;
        streams.retain(|d| !d.deleted);
        Ok(CatalogPage {
            streams,
            next_after: last.map(|(_, sref)| sref.name().as_str().to_owned()),
            exhausted,
        })
    }

    /// An upper bound on one project's stream count from its catalog's
    /// listing alone: every descriptor key under its prefix, tombstoned,
    /// expired and half-built included, with no descriptor read (S2 of the
    /// forward-wedge ruling of 2026-11-19). A key no descriptor has fails the
    /// count closed, as it fails a page.
    pub(crate) async fn project_key_count(
        &self,
        project: &crate::tenant::ProjectId,
    ) -> Result<u64, object_store::Error> {
        use futures_util::TryStreamExt;
        #[cfg(test)]
        if self.take_fail_next_list(project) {
            return Err(catalog_error("armed list failpoint"));
        }
        let root = project_streams_prefix(project);
        let prefix = ObjPath::from(root.trim_end_matches('/'));
        let mut keys = self.store.list(Some(&prefix));
        let mut count = 0;
        loop {
            let next = tokio::time::timeout(LIST_STEP_DEADLINE, keys.try_next())
                .await
                .map_err(|_| catalog_error("catalog listing deadline exceeded"))??;
            let Some(meta) = next else {
                return Ok(count);
            };
            if sref_of_key(&self.cell, &meta.location).is_none() {
                return Err(catalog_error("non-canonical catalog key"));
            }
            count += 1;
        }
    }

    /// Terminal-closure reconciliation: EVERY descriptor of EVERY project in
    /// this cell — tombstoned, expired and half-built included — continued by
    /// the last consumed object key. Billing closes are owed per segment, not
    /// per tenant, so this page takes no project and cannot be rooted at one.
    /// Never a customer surface: §10.3 isolation is `project_page`'s prefix.
    pub(crate) async fn reconciliation_page(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<CatalogPage, object_store::Error> {
        let offset = after.map(ObjPath::from);
        let (streams, last, exhausted) = self
            .catalog_page(CONTAINERS_ROOT, offset.as_ref(), limit, true)
            .await?;
        Ok(CatalogPage {
            streams,
            next_after: last.map(|(key, _)| key.to_string()),
            exhausted,
        })
    }

    #[expect(
        clippy::excessive_nesting,
        reason = "Registry::catalog_page; the page walk nests the byte, size and decode guards inside each fetched descriptor's read; flattening them would separate the guards from the descriptor they bound"
    )]
    async fn catalog_page(
        &self,
        root: &str,
        offset: Option<&ObjPath>,
        limit: usize,
        include_inactive: bool,
    ) -> Result<(Vec<StreamDesc>, Option<Consumed>, bool), object_store::Error> {
        use futures_util::{StreamExt, TryStreamExt};
        if limit == 0 {
            return Err(catalog_error("catalog limit must be positive"));
        }
        let limit = limit.min(1000);
        let max_scan = limit.saturating_mul(8) + 64;
        let prefix = ObjPath::from(root.trim_end_matches('/'));
        let listing = match offset {
            Some(o) => self.store.list_with_offset(Some(&prefix), o),
            None => self.store.list(Some(&prefix)),
        };
        let pass = async {
            let mut reads = listing
                .take(max_scan)
                .map(|meta| async move {
                    let meta = meta?;
                    let sref = sref_of_key(&self.cell, &meta.location)
                        .ok_or_else(|| corrupt_entry("non-canonical catalog key"))?;
                    if meta.size > MAX_DESCRIPTOR_BYTES as u64 {
                        return Err(corrupt_entry("descriptor exceeds catalog byte budget"));
                    }
                    let raw = match self.store.get(&meta.location).await {
                        Ok(result) => {
                            let mut chunks = result.into_stream();
                            let mut raw = Vec::new();
                            while let Some(chunk) = chunks.try_next().await? {
                                if raw.len().saturating_add(chunk.len()) > MAX_DESCRIPTOR_BYTES {
                                    return Err(corrupt_entry(
                                        "descriptor exceeds catalog byte budget",
                                    ));
                                }
                                raw.extend_from_slice(&chunk);
                            }
                            raw
                        }
                        Err(object_store::Error::NotFound { .. }) => {
                            return Ok(((meta.location, sref), None, 0));
                        }
                        Err(error) => return Err(error),
                    };
                    let desc = decode_desc(&raw, Some(&sref)).map_err(|error| {
                        corrupt_entry(&format!(
                            "catalog: undecodable descriptor at {}: {error}",
                            meta.location
                        ))
                    })?;
                    Ok(((meta.location, sref), Some(desc), raw.len()))
                })
                .buffered(PREFETCH);
            let (mut out, mut last, mut scanned, mut bytes) = (Vec::new(), None, 0usize, 0usize);
            let now = crate::shard::now_ms();
            let mut exhausted = false;
            while out.len() < limit {
                let Some((consumed, desc, size)) = reads.try_next().await? else {
                    exhausted = scanned < max_scan;
                    break;
                };
                let size = held_bytes(desc.as_ref(), size);
                if bytes.saturating_add(size) > MAX_PAGE_BYTES {
                    break;
                }
                bytes += size;
                scanned += 1;
                // Advance only through consumed provider results. Prefetched
                // results beyond the output/byte limit are retried next page.
                last = Some(consumed);
                if let Some(desc) = desc {
                    let active = !desc.deleted
                        && !desc.soft_deleted
                        && desc.init.is_none()
                        && !desc.expires_at_ms.is_some_and(|expires| now >= expires);
                    if include_inactive || active {
                        out.push(desc);
                    }
                }
            }
            Ok((out, last, exhausted))
        };
        tokio::time::timeout(Duration::from_secs(10), pass)
            .await
            .map_err(|_| catalog_error("catalog page deadline exceeded"))?
    }
}

#[cfg(test)]
mod tests;

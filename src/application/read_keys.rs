//! Page-local key material: one page cipher per (key version, routing key)
//! lane of the segment a read serves, at most 64 expanded schedules, and
//! one page decoder for every compressed page the read opens.
use crate::crypto::{KEY_LEN, StreamKey, derive_subkey};
use crate::crypto_page::{CheckedPage, OpenedPage, PageCipher, PageDecoder};
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;
const MAX_CIPHERS: usize = 64;
const TLS_CIPHER_CAP: usize = 4_096;

type CipherKey = ([u8; KEY_LEN], [u8; 16], [u8; 16], u32, Box<str>);
type FingerprintKey = ([u8; KEY_LEN], [u8; 16]);
type SubkeyKey = ([u8; KEY_LEN], [u8; 16], u32, Box<str>);

struct BoundedCache<K, V> {
    map: HashMap<K, V>,
    cap: usize,
}

impl<K: Eq + std::hash::Hash, V> BoundedCache<K, V> {
    fn new(cap: usize) -> Self {
        Self {
            map: HashMap::new(),
            cap,
        }
    }

    fn get_or_insert(&mut self, key: K, build: impl FnOnce() -> V) -> &V {
        if self.map.contains_key(&key) {
            return &self.map[&key];
        }
        let value = build();
        if self.map.len() >= self.cap {
            self.map.clear();
        }
        self.map.entry(key).or_insert(value)
    }
}

struct ReadCryptoTls {
    ciphers: BoundedCache<CipherKey, Arc<PageCipher>>,
    fingerprints: BoundedCache<FingerprintKey, String>,
    subkeys: BoundedCache<SubkeyKey, [u8; KEY_LEN]>,
}

impl Default for ReadCryptoTls {
    fn default() -> Self {
        Self {
            ciphers: BoundedCache::new(TLS_CIPHER_CAP),
            fingerprints: BoundedCache::new(TLS_CIPHER_CAP),
            subkeys: BoundedCache::new(TLS_CIPHER_CAP),
        }
    }
}

impl ReadCryptoTls {
    fn fingerprint_matches(&mut self, key: &StreamKey, epoch: &[u8; 16], expected: &str) -> bool {
        self.fingerprints
            .get_or_insert((key.0, *epoch), || key.fingerprint(epoch))
            == expected
    }

    fn subkey(
        &mut self,
        key: &StreamKey,
        epoch: &[u8; 16],
        routing_key: &str,
        key_version: u32,
    ) -> [u8; KEY_LEN] {
        *self
            .subkeys
            .get_or_insert((key.0, *epoch, key_version, Box::from(routing_key)), || {
                derive_subkey(key, epoch, routing_key, key_version)
            })
    }

    fn page_cipher(
        &mut self,
        key: &StreamKey,
        epoch: &[u8; 16],
        segment: &[u8; 16],
        (routing_key, key_version): (&str, u32),
    ) -> Arc<PageCipher> {
        let lookup = (key.0, *epoch, *segment, key_version, Box::from(routing_key));
        if let Some(hit) = self.ciphers.map.get(&lookup) {
            return Arc::clone(hit);
        }
        let subkey = self.subkey(key, epoch, routing_key, key_version);
        Arc::clone(
            self.ciphers
                .get_or_insert(lookup, || Arc::new(PageCipher::new(&subkey, segment))),
        )
    }
}

thread_local! {
    /// Bounded per-thread cache of deterministic cryptographic derivations
    /// (key fingerprints, lane subkeys, and expanded `PageCipher` schedules)
    /// keyed by their exact inputs. Cleared on overflow; zero locks and zero
    /// heap allocation on the default routing-key lane.
    static READ_CIPHER_CACHE: RefCell<ReadCryptoTls> = RefCell::new(ReadCryptoTls::default());
}

/// Whether `key.fingerprint(epoch) == expected`, served from the bounded
/// per-thread cache of deterministic `(key, epoch) -> fingerprint` derivations.
pub(crate) fn fingerprint_matches(key: &StreamKey, epoch: &[u8; 16], expected: &str) -> bool {
    READ_CIPHER_CACHE.with(|cell| cell.borrow_mut().fingerprint_matches(key, epoch, expected))
}

/// `derive_subkey(key, epoch, routing_key, key_version)`, served from the
/// bounded per-thread cache of deterministic subkey derivations.
pub(crate) fn cached_subkey(
    key: &StreamKey,
    epoch: &[u8; 16],
    routing_key: &str,
    key_version: u32,
) -> [u8; KEY_LEN] {
    READ_CIPHER_CACHE.with(|cell| {
        cell.borrow_mut()
            .subkey(key, epoch, routing_key, key_version)
    })
}

/// Expanded `PageCipher` for `(key, epoch, segment, routing_key, key_version)`,
/// served from the bounded per-thread cache.
pub(crate) fn cached_page_cipher(
    key: &StreamKey,
    epoch: &[u8; 16],
    segment: &[u8; 16],
    routing_key: &str,
    key_version: u32,
) -> Arc<PageCipher> {
    READ_CIPHER_CACHE.with(|cell| {
        cell.borrow_mut()
            .page_cipher(key, epoch, segment, (routing_key, key_version))
    })
}

fn tls_page_cipher(
    key: &StreamKey,
    epoch: &[u8; 16],
    segment: &[u8; 16],
    routing_key: &str,
    key_version: u32,
) -> Arc<PageCipher> {
    cached_page_cipher(key, epoch, segment, routing_key, key_version)
}

pub(super) struct ReadKeys<'a> {
    key: &'a StreamKey,
    epoch: &'a [u8; 16],
    segment: [u8; 16],
    // mt-lint: allow(name-keyed-map): routing keys within this fixed StreamKey, epoch,
    // and physical segment are data lanes, never unqualified stream identities.
    pages: HashMap<u32, HashMap<String, Arc<PageCipher>>>,
    pages_cached: usize,
    decoder: PageDecoder,
}
impl<'a> ReadKeys<'a> {
    pub(super) fn new(key: &'a StreamKey, epoch: &'a [u8; 16], segment: [u8; 16]) -> Self {
        Self {
            key,
            epoch,
            segment,
            pages: HashMap::new(),
            pages_cached: 0,
            decoder: PageDecoder::default(),
        }
    }
    /// Open an admitted page of this segment under its lane's page key. The
    /// whole page authenticates and parses before any record is returned.
    /// None when the page's one record is surely longer than `limit` (it is
    /// then neither decrypted nor inflated). A lane past the cache bound
    /// derives its cipher for this page only.
    pub(crate) fn open_page(
        &mut self,
        page: &CheckedPage,
        limit: usize,
    ) -> Result<Option<OpenedPage>, String> {
        let refused = |error| {
            format!(
                "stored page [{}, {}] did not open: {error:?}",
                page.first(),
                page.last()
            )
        };
        let lanes = self.pages.entry(page.key_version()).or_default();
        if let Some(cipher) = lanes.get(page.routing_key()) {
            return cipher
                .open_within(page, &mut self.decoder, limit)
                .map_err(refused);
        }
        let cipher = tls_page_cipher(
            self.key,
            self.epoch,
            &self.segment,
            page.routing_key(),
            page.key_version(),
        );
        let opened = cipher
            .open_within(page, &mut self.decoder, limit)
            .map_err(refused);
        if self.pages_cached < MAX_CIPHERS {
            self.pages_cached += 1;
            lanes.insert(page.routing_key().to_owned(), cipher);
        }
        opened
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto_page::PageLane;

    /// One sealed single-record page of `lane` at version `version`, under
    /// the page key of (`key`, `epoch`, `segment`), admitted as the ring
    /// admits it.
    fn page(
        key: &StreamKey,
        epoch: &[u8; 16],
        segment: &[u8; 16],
        lane: &str,
        version: u32,
    ) -> CheckedPage {
        let subkey = derive_subkey(key, epoch, lane, version);
        let lane = PageLane {
            key_version: version,
            routing_key: lane,
        };
        let sealed = PageCipher::new(&subkey, segment)
            .seal(
                &lane,
                7,
                &crate::crypto_page::stamped(123, &[b"same payload"]),
            )
            .unwrap();
        CheckedPage::admit(bytes::Bytes::from(sealed.bytes), sealed.last).unwrap()
    }

    fn payload(keys: &mut ReadKeys<'_>, page: &CheckedPage) -> Result<Vec<u8>, String> {
        let opened = keys
            .open_page(page, usize::MAX)?
            .ok_or_else(|| "over the limit".to_owned())?;
        Ok(opened
            .records()
            .flat_map(|record| record.payload.to_vec())
            .collect())
    }

    /// 128 lanes over two key versions each open their own pages; the cache
    /// keeps exactly 64 page ciphers and the lanes past the bound still
    /// open. A page key is bound to its segment, its stream epoch and the
    /// key version: a reader of another segment or epoch, or a page whose
    /// clear key version was changed, does not open it.
    #[test]
    fn e03_page_cipher_cache_bounds_unique_lanes_and_fences_segment_epoch_and_version() {
        let key = StreamKey([3; 32]);
        let epoch = [4; 16];
        let segment = [5; 16];
        let mut keys = ReadKeys::new(&key, &epoch, segment);
        let mut pages = Vec::new();
        for version in [1, 2] {
            for index in 0..64 {
                let lane = format!("lane-{index}");
                pages.push(page(&key, &epoch, &segment, &lane, version));
            }
        }
        for page in &pages {
            assert_eq!(payload(&mut keys, page).unwrap(), b"same payload");
        }
        let cached: usize = keys.pages.values().map(HashMap::len).sum();
        assert_eq!((cached, keys.pages_cached), (MAX_CIPHERS, MAX_CIPHERS));
        for page in pages.iter().rev() {
            assert_eq!(payload(&mut keys, page).unwrap(), b"same payload");
        }
        let cached: usize = keys.pages.values().map(HashMap::len).sum();
        assert_eq!(
            (cached, keys.pages_cached),
            (MAX_CIPHERS, MAX_CIPHERS),
            "lanes past the bound must not retain more schedules"
        );
        let first = &pages[0];
        assert!(payload(&mut ReadKeys::new(&key, &epoch, [6; 16]), first).is_err());
        assert!(payload(&mut ReadKeys::new(&key, &[7; 16], segment), first).is_err());
        let mut changed = first.raw().to_vec();
        let at = 1 + 8 + 1 + 8;
        changed[at..at + 4].copy_from_slice(&2u32.to_be_bytes());
        let changed = CheckedPage::admit(bytes::Bytes::from(changed), first.last()).unwrap();
        assert_eq!(changed.key_version(), 2);
        assert!(payload(&mut keys, &changed).is_err());
    }

    #[test]
    fn tls_crypto_cache_reuses_entries_and_rolls_over_at_cap() {
        let mut cache: BoundedCache<u32, u32> = BoundedCache::new(3);
        let mut built = 0usize;
        for i in 0..3 {
            let v = *cache.get_or_insert(i, || {
                built += 1;
                i * 10
            });
            assert_eq!(v, i * 10);
        }
        assert_eq!((cache.map.len(), built), (3, 3));
        assert_eq!(*cache.get_or_insert(1, || panic!("must hit cache")), 10);
        assert_eq!(cache.map.len(), 3);
        assert_eq!(*cache.get_or_insert(99, || 990), 990);
        assert_eq!(cache.map.len(), 1);

        let key = StreamKey([9; 32]);
        let epoch = [10; 16];
        let segment = [11; 16];
        let fp = key.fingerprint(&epoch);
        assert!(fingerprint_matches(&key, &epoch, &fp));
        assert!(!fingerprint_matches(&key, &epoch, "wrong"));
        assert_eq!(
            cached_subkey(&key, &epoch, "", 0),
            derive_subkey(&key, &epoch, "", 0)
        );
        assert_eq!(
            cached_subkey(&key, &epoch, "lane", 1),
            derive_subkey(&key, &epoch, "lane", 1)
        );
        let c1 = cached_page_cipher(&key, &epoch, &segment, "", 0);
        let c2 = cached_page_cipher(&key, &epoch, &segment, "", 0);
        assert!(Arc::ptr_eq(&c1, &c2));
    }
}

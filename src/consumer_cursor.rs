//! Durable consumer cursors (layout 10): a stream consumer is one row in the
//! stream's root shard, a checkpoint the consumer overwrites as it reads.
//!
//! ```text
//! <storage_hash:16> 'S' 'c' <consumer>  ->
//!     10 | stream_epoch:16 | updated_at_ms:i64 LE | flags:u8 |
//!     routing_key_len:u16 LE | routing_key | cursor
//! ```
//!
//! `cursor` is `beginning` or a signed key cursor (`product_cursor::KeyCursor`)
//! the product surface verified before the committer wrote it. Flag bit 0 says
//! the consumer names a routing key: an unset one and the empty (default) one
//! are different.
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;

use crate::crypto::RoutingKeyHash;
use crate::product_cursor::{LeaseToken, MessageId};

/// The row's leading version byte.
const VERSION: u8 = 10;
/// Flag bit 0: the consumer names a routing key.
const NAMES_KEY: u8 = 1;
/// The cursor of a consumer that has read nothing.
pub(crate) const BEGINNING: &str = "beginning";

/// The message ids and lease tokens of the consumers before layout 10 are
/// minted by nothing. Their codecs stay compiled in `product_cursor`, whose
/// bytes two approved exception rows freeze, until its owner retires them.
const _: () = {
    let _ = (MessageId::encode, LeaseToken::encode, LeaseToken::decode);
};

/// One consumer's row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ConsumerCursor {
    /// The stream incarnation the consumer reads.
    pub(crate) epoch: [u8; 16],
    pub(crate) updated_at_ms: i64,
    pub(crate) routing_key: Option<String>,
    pub(crate) cursor: String,
}

/// A checkpoint. An omitted field keeps the stored value; a consumer's first
/// checkpoint starts at the beginning and names no routing key.
#[derive(Debug, Clone)]
pub(crate) struct Checkpoint {
    pub(crate) epoch: [u8; 16],
    pub(crate) at_ms: i64,
    pub(crate) routing_key: Option<String>,
    pub(crate) cursor: Option<String>,
}

/// What the committer is asked to do with one consumer's row.
pub(crate) enum CursorOp {
    Put(Checkpoint),
    Delete { epoch: [u8; 16] },
}

impl CursorOp {
    /// The stream incarnation the caller was authorized against.
    pub(crate) fn epoch(&self) -> [u8; 16] {
        match self {
            Self::Put(checkpoint) => checkpoint.epoch,
            Self::Delete { epoch } => *epoch,
        }
    }
}

/// What it did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CursorOut {
    /// The row as written, and whether this checkpoint created the consumer.
    Written {
        row: ConsumerCursor,
        created: bool,
    },
    Deleted,
    /// Nothing to delete: no row of this incarnation.
    Missing,
    /// The cursor is of another routing key than the consumer names; nothing
    /// was written.
    WrongKey,
}

/// The key of `consumer`'s row under the stream's storage identity.
pub(crate) fn key(hash: &[u8; 16], consumer: &str) -> Vec<u8> {
    let mut key = crate::keyspace::stream_row(hash, 1 + consumer.len());
    key.push(b'c');
    key.extend_from_slice(consumer.as_bytes());
    key
}

/// The routing-key hash a signed key cursor's text names, unverified.
pub(crate) fn key_hash_of(cursor: &str) -> Option<[u8; 16]> {
    let raw = URL_SAFE_NO_PAD.decode(cursor).ok()?;
    raw.get(17..33)?.try_into().ok()
}

impl ConsumerCursor {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let key = self.routing_key.as_deref().unwrap_or_default();
        // The product surface bounds a routing key to 1,024 bytes.
        let key_len = u16::try_from(key.len()).unwrap_or(u16::MAX);
        let flags = if self.routing_key.is_some() {
            NAMES_KEY
        } else {
            0
        };
        [
            &[VERSION][..],
            &self.epoch,
            &self.updated_at_ms.to_le_bytes(),
            &[flags],
            &key_len.to_le_bytes(),
            key.as_bytes(),
            self.cursor.as_bytes(),
        ]
        .concat()
    }

    /// A row as stored; `None` for bytes no `encode` wrote.
    pub(crate) fn decode(raw: &[u8]) -> Option<Self> {
        let (&[version], rest) = raw.split_first_chunk()?;
        let (epoch, rest) = rest.split_first_chunk::<16>()?;
        let (at, rest) = rest.split_first_chunk::<8>()?;
        let (&[flags], rest) = rest.split_first_chunk()?;
        let (key_len, rest) = rest.split_first_chunk::<2>()?;
        let (key, cursor) = rest.split_at_checked(usize::from(u16::from_le_bytes(*key_len)))?;
        let routing_key = match flags {
            NAMES_KEY => Some(String::from_utf8(key.to_vec()).ok()?),
            0 if key.is_empty() => None,
            _ => return None,
        };
        (version == VERSION).then_some(Self {
            epoch: *epoch,
            updated_at_ms: i64::from_le_bytes(*at),
            routing_key,
            cursor: String::from_utf8(cursor.to_vec()).ok()?,
        })
    }

    /// `stored` with `checkpoint` applied; `None` when the cursor is of
    /// another routing key than the consumer then names.
    pub(crate) fn checkpointed(stored: Option<Self>, checkpoint: Checkpoint) -> Option<Self> {
        let (stored_key, stored_cursor) =
            stored.map_or((None, None), |row| (row.routing_key, Some(row.cursor)));
        let row = Self {
            epoch: checkpoint.epoch,
            updated_at_ms: checkpoint.at_ms,
            routing_key: checkpoint.routing_key.or(stored_key),
            cursor: checkpoint
                .cursor
                .or(stored_cursor)
                .unwrap_or_else(|| BEGINNING.to_owned()),
        };
        let named = row.routing_key.as_deref().map(RoutingKeyHash::of);
        let fits = row.cursor == BEGINNING
            || named.is_none_or(|key| key_hash_of(&row.cursor) == Some(key.0));
        fits.then_some(row)
    }
}

#[cfg(test)]
mod tests {
    use super::{BEGINNING, Checkpoint, ConsumerCursor, key, key_hash_of};
    use crate::crypto::{RoutingKeyHash, StreamKey};
    use crate::product_cursor::KeyCursor;

    fn row(routing_key: Option<&str>, cursor: &str) -> ConsumerCursor {
        ConsumerCursor {
            epoch: [3; 16],
            updated_at_ms: 0x0102_0304_0506,
            routing_key: routing_key.map(str::to_owned),
            cursor: cursor.to_owned(),
        }
    }

    fn cursor_of(routing_key: &str) -> String {
        let at = KeyCursor {
            epoch: [3; 16],
            key_hash: RoutingKeyHash::of(routing_key).0,
            seg_id: 2,
            offset: 9,
        };
        at.encode(
            &crate::tenant::ProjectId::new("proj-c").unwrap(),
            &StreamKey([7; 32]),
        )
    }

    /// The stored bytes, exactly: a change to any of them is a new layout.
    #[test]
    fn a_consumer_row_is_its_documented_bytes() {
        assert_eq!(key(&[0xA5; 16], "w"), [&[0xA5; 16][..], b"Scw"].concat());
        let stored = [
            &[10][..],
            &[3; 16],
            &[6, 5, 4, 3, 2, 1, 0, 0],
            &[1, 2, 0],
            b"rkbeginning",
        ]
        .concat();
        let named = row(Some("rk"), BEGINNING);
        assert_eq!(named.encode(), stored);
        assert_eq!(ConsumerCursor::decode(&stored), Some(named));
        for made in [row(None, "c"), row(Some(""), "c"), row(Some("é"), "")] {
            assert_eq!(ConsumerCursor::decode(&made.encode()), Some(made));
        }
        for short in 0..28 {
            assert_eq!(ConsumerCursor::decode(&stored[..short]), None, "{short}");
        }
        for (at, byte) in [(0, 9), (25, 0), (25, 2), (26, 200), (28, 0xFF), (30, 0xFF)] {
            let mut broken = stored.clone();
            broken[at] = byte;
            assert_eq!(ConsumerCursor::decode(&broken), None, "byte {at} = {byte}");
        }
    }

    /// A checkpoint overwrites what it names, keeps what it omits, and never
    /// leaves a cursor under a routing key it was not read from.
    #[test]
    fn a_checkpoint_keeps_what_it_omits_and_refuses_a_foreign_cursor() {
        let put = |routing_key: Option<&str>, cursor: Option<&str>| Checkpoint {
            epoch: [4; 16],
            at_ms: 7,
            routing_key: routing_key.map(str::to_owned),
            cursor: cursor.map(str::to_owned),
        };
        let applied = |stored: Option<ConsumerCursor>, put| {
            ConsumerCursor::checkpointed(stored, put).map(|r| {
                assert_eq!((r.epoch, r.updated_at_ms), ([4; 16], 7));
                (r.routing_key, r.cursor)
            })
        };
        let (a, b) = (cursor_of("a"), cursor_of("b"));
        let is =
            |key: Option<&str>, cursor: &str| Some((key.map(str::to_owned), cursor.to_owned()));
        assert_eq!(key_hash_of(&a), Some(RoutingKeyHash::of("a").0));
        assert_eq!(key_hash_of("not base64 url"), None);
        assert_eq!(applied(None, put(None, None)), is(None, BEGINNING));
        assert_eq!(applied(None, put(None, Some(&a))), is(None, &a));
        assert_eq!(applied(None, put(Some("a"), Some(&a))), is(Some("a"), &a));
        assert_eq!(applied(None, put(Some("b"), Some(&a))), None);
        assert_eq!(
            applied(None, put(Some("b"), None)),
            is(Some("b"), BEGINNING)
        );
        let stored = || Some(row(Some("a"), &a));
        assert_eq!(applied(stored(), put(None, None)), is(Some("a"), &a));
        assert_eq!(applied(stored(), put(None, Some(&b))), None);
        assert_eq!(applied(stored(), put(Some("b"), None)), None);
        assert_eq!(
            applied(stored(), put(Some("b"), Some(&b))),
            is(Some("b"), &b)
        );
        let back = put(Some("b"), Some(BEGINNING));
        assert_eq!(applied(stored(), back), is(Some("b"), BEGINNING));
    }
}

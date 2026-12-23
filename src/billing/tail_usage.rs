//! What a billed stream's tail row carries of its usage (layout 10): the
//! project it is billed to and the stored bytes it owns. A purge gives those
//! bytes back to the project's counters (`project_usage`), and a log a split
//! or a merge made counts its streams by them.

use crate::crypto_page::{get_varint, put_varint};
use crate::tenant::ProjectId;

/// The tag that opens a tail's usage after its known suffix.
const USAGE_TAG: u8 = b'F';

/// A billed stream's own usage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TailUsage {
    pub(crate) project: ProjectId,
    /// The stored bytes of every record appended to the stream; a purge is
    /// all that gives any back.
    pub(crate) owned_bytes: u64,
}

impl TailUsage {
    /// `'F'`, the owned bytes as a minimal varint, then the project.
    pub(crate) fn encode_into(&self, out: &mut Vec<u8>) {
        out.push(USAGE_TAG);
        put_varint(out, self.owned_bytes);
        out.extend_from_slice(self.project.as_bytes());
    }

    /// The usage `encode_into` wrote, taking all of `input`; any other byte
    /// sequence is refused.
    pub(crate) fn decode(input: &[u8]) -> Option<Self> {
        let (&tag, mut rest) = input.split_first()?;
        let owned_bytes = get_varint(&mut rest)?;
        let project = ProjectId::new(std::str::from_utf8(rest).ok()?).ok()?;
        (tag == USAGE_TAG).then_some(Self {
            project,
            owned_bytes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::TailUsage;

    /// The stored bytes, exactly, and nothing else decodes.
    #[test]
    fn a_tails_usage_is_its_documented_bytes() {
        let usage = TailUsage {
            project: crate::tenant::ProjectId::new("proj-a").unwrap(),
            owned_bytes: 300,
        };
        let mut stored = Vec::new();
        usage.encode_into(&mut stored);
        assert_eq!(stored, b"F\xAC\x02proj-a");
        assert_eq!(TailUsage::decode(&stored), Some(usage));
        for other in [
            &b""[..],
            b"F",
            b"F\x05",
            b"G\x05p",
            b"F\x80\x00p",
            b"F\x05\xFF",
        ] {
            assert_eq!(TailUsage::decode(other), None, "{other:?}");
        }
    }
}

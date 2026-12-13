#![warn(clippy::indexing_slicing, clippy::arithmetic_side_effects)]
//! Stored dedupe state of one routing-key lane: its Stream-Seq row and its
//! producer rows. A missing row means the lane never committed. Bytes that do
//! not decode are corruption and never read as missing, because a missing row
//! reopens the lane and accepts a duplicate or a regressed sequence as new.

/// One producer's committed state: epoch, seq, commit offset and the
/// request hash of its last accepted request.
pub(super) type ProducerRow = (u64, u64, u64, [u8; 16]);

/// Producer rows hold epoch, seq, commit offset, and the 16-byte request hash
/// (40 bytes exact). Any other width is corruption.
pub(super) fn decode_producer_row(raw: &[u8]) -> Result<ProducerRow, slatedb::Error> {
    let invalid = || slatedb::Error::data("invalid persisted producer row width".into());
    let buf: &[u8; 40] = raw.try_into().map_err(|_| invalid())?;
    let (epoch, rest) = buf.split_first_chunk::<8>().ok_or_else(invalid)?;
    let (seq, rest) = rest.split_first_chunk::<8>().ok_or_else(invalid)?;
    let (offset, rest) = rest.split_first_chunk::<8>().ok_or_else(invalid)?;
    let hash: [u8; 16] = rest.try_into().map_err(|_| invalid())?;
    Ok((
        u64::from_le_bytes(*epoch),
        u64::from_le_bytes(*seq),
        u64::from_le_bytes(*offset),
        hash,
    ))
}

/// New commits write only the full width; the decoder owns the older ones.
pub(super) fn encode_producer_row(row: ProducerRow) -> Vec<u8> {
    let (epoch, seq, offset, hash) = row;
    let mut raw = Vec::with_capacity(40);
    for field in [epoch, seq, offset] {
        raw.extend_from_slice(&field.to_le_bytes());
    }
    raw.extend_from_slice(&hash);
    raw
}

/// Stream-Seq rows hold the header text of the lane's last accepted
/// sequence. Bytes that are not UTF-8 are corruption, never an unset
/// sequence that would accept any value.
pub(super) fn decode_seq_row(raw: &[u8]) -> Result<String, slatedb::Error> {
    String::from_utf8(raw.to_vec())
        .map_err(|_| slatedb::Error::data("invalid persisted Stream-Seq row encoding".into()))
}

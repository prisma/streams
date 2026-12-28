//! A delivery and its two rows (docs/QUEUES-DESIGN.md §5.3; layout 11). An
//! open lease is one row of the lease index `'l'`, keyed by (deadline, id),
//! which carries all the queue knows of the message, its page included when
//! the message has no place in the stream (`keys::INLINE_BIT`). A row of `'d'`,
//! keyed by the id, exists only for a message whose id alone must find it: a
//! retrying or failed one, whole, and an extended lease, whose deadline the
//! client's token does not know.
use bytes::Bytes;

use super::rows::{MessageFacts, Reader};

/// A message someone took: its facts, what its attempts did so far, and where
/// it stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Delivery {
    pub enqueued_at: i64,
    pub available_at: i64,
    /// The stored page's length.
    pub bytes: u32,
    /// Sent with a future `deliverAt`: it counts among the queue's scheduled
    /// messages until it ends.
    pub scheduled: bool,
    pub cycle: u32,
    pub cycle_deadline: i64,
    pub attempts: u32,
    pub releases: u8,
    /// Leases the server gave back after a transient failure of its own.
    pub internal_unleases: u8,
    pub lease_gen: u32,
    /// When its lease ends, or its last lease did: a lease's place in `'l'`.
    pub lease_deadline: i64,
    /// The code its last attempt ended with, until it is leased again.
    pub code: Option<String>,
    /// Its page, when the stream does not hold it; empty when it does.
    pub page: Bytes,
    pub state: DState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DState {
    /// Leased; `extended` when its token carries an earlier deadline, so that
    /// a `'d'` row says where it is.
    Leased { extended: bool },
    /// Due again at `due_at`.
    Retrying { due_at: i64 },
    Failed {
        failed_at: i64,
        expires_at: i64,
        cause: Cause,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cause {
    Explicit = 1,
    Exhausted = 2,
    Retention = 3,
    LeaseExpired = 4,
    /// The envelope would not open, or the server gave the lease back
    /// `INTERNAL_UNLEASES` times (S3b-DESIGN §6.5).
    Unreadable = 5,
}

impl Cause {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Cause::Explicit => "explicit",
            Cause::Exhausted => "exhausted",
            Cause::Retention => "retention",
            Cause::LeaseExpired => "lease_expired",
            Cause::Unreadable => "unreadable",
        }
    }
    fn from_u8(v: u8) -> Result<Self, String> {
        Ok(match v {
            1 => Cause::Explicit,
            2 => Cause::Exhausted,
            3 => Cause::Retention,
            4 => Cause::LeaseExpired,
            5 => Cause::Unreadable,
            _ => return Err(format!("queue delivery row: cause {v}")),
        })
    }
}

/// What a message's `'d'` row says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DeliveryRow {
    /// The lease `lease_gen` was extended: its row is at `deadline`.
    Extended { lease_gen: u32, deadline: i64 },
    /// Nobody holds it: retrying or failed.
    Unleased(Delivery),
}

const TAG_EXTENDED: u8 = 1;
const TAG_RETRYING: u8 = 2;
const TAG_FAILED: u8 = 3;

const FLAG_SCHEDULED: u8 = 1;
const FLAG_INLINE: u8 = 1 << 1;
const FLAG_EXTENDED: u8 = 1 << 2;
/// The bytes of [`Delivery::put_facts`].
const FACTS: usize = 43;
/// The longest code stored: what a settle may carry.
const CODE_MAX: usize = 64;

/// A `'d'` row that finds the extended lease `lease_gen` at `deadline`.
pub(crate) fn encode_extended(lease_gen: u32, deadline: i64) -> Vec<u8> {
    let mut v = vec![TAG_EXTENDED];
    v.extend_from_slice(&lease_gen.to_le_bytes());
    v.extend_from_slice(&deadline.to_le_bytes());
    v
}

impl DeliveryRow {
    pub(crate) fn decode(raw: &[u8]) -> Result<Self, String> {
        let mut r = Reader::new(raw);
        let tag = r.u8()?;
        if tag == TAG_EXTENDED {
            let row = Self::Extended {
                lease_gen: r.u32()?,
                deadline: r.i64()?,
            };
            return r.end().map(|()| row);
        }
        let (mut delivery, flags) = Delivery::read_facts(&mut r)?;
        delivery.lease_deadline = r.i64()?;
        delivery.state = match tag {
            TAG_RETRYING => DState::Retrying { due_at: r.i64()? },
            TAG_FAILED => DState::Failed {
                failed_at: r.i64()?,
                expires_at: r.i64()?,
                cause: Cause::from_u8(r.u8()?)?,
            },
            _ => return Err(format!("queue delivery row: state {tag}")),
        };
        let code = usize::from(r.u8()?);
        let code = r.bytes(code)?;
        delivery.code = (!code.is_empty()).then(|| String::from_utf8_lossy(code).into_owned());
        delivery.read_page(&mut r, flags, FLAG_SCHEDULED + FLAG_INLINE)?;
        Ok(Self::Unleased(delivery))
    }
}

impl Delivery {
    /// A message's first delivery, before its first lease.
    pub(crate) fn first(facts: &MessageFacts, cfg: &super::QueueConfig) -> Self {
        Self {
            enqueued_at: facts.enqueued_at,
            available_at: facts.available_at,
            bytes: facts.bytes,
            scheduled: false,
            cycle: 1,
            cycle_deadline: facts.retention_end(cfg),
            attempts: 0,
            releases: 0,
            internal_unleases: 0,
            lease_gen: 0,
            lease_deadline: 0,
            code: None,
            page: Bytes::new(),
            state: DState::Retrying {
                due_at: facts.available_at,
            },
        }
    }

    pub(crate) fn facts(&self) -> MessageFacts {
        MessageFacts {
            enqueued_at: self.enqueued_at,
            available_at: self.available_at,
            bytes: self.bytes,
        }
    }

    /// The delivery's row in the family its state owns: `'l'` for a lease,
    /// whose key holds its deadline, `'d'` else.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut v = Vec::with_capacity(FACTS + 32 + self.page.len());
        match self.state {
            DState::Leased { extended } => {
                self.put_facts(&mut v, FLAG_EXTENDED * u8::from(extended));
            }
            DState::Retrying { due_at } => {
                v.push(TAG_RETRYING);
                self.put_facts(&mut v, 0);
                v.extend_from_slice(&self.lease_deadline.to_le_bytes());
                v.extend_from_slice(&due_at.to_le_bytes());
                self.put_code(&mut v);
            }
            DState::Failed {
                failed_at,
                expires_at,
                cause,
            } => {
                v.push(TAG_FAILED);
                self.put_facts(&mut v, 0);
                v.extend_from_slice(&self.lease_deadline.to_le_bytes());
                v.extend_from_slice(&failed_at.to_le_bytes());
                v.extend_from_slice(&expires_at.to_le_bytes());
                v.push(cause as u8);
                self.put_code(&mut v);
            }
        }
        let len = u16::try_from(self.page.len()).unwrap_or(u16::MAX);
        v.extend_from_slice(&len.to_le_bytes());
        v.extend_from_slice(&self.page);
        v
    }

    /// The lease a row of `'l'` at `deadline` holds.
    pub(crate) fn decode_lease(deadline: i64, raw: &[u8]) -> Result<Self, String> {
        let mut r = Reader::new(raw);
        let (mut lease, flags) = Self::read_facts(&mut r)?;
        lease.lease_deadline = deadline;
        lease.state = DState::Leased {
            extended: flags & FLAG_EXTENDED != 0,
        };
        let known = FLAG_SCHEDULED + FLAG_INLINE + FLAG_EXTENDED;
        lease.read_page(&mut r, flags, known)?;
        Ok(lease)
    }

    /// The fields every row starts with; `extended` is the lease's own flag.
    fn put_facts(&self, v: &mut Vec<u8>, extended: u8) {
        let inline = FLAG_INLINE * u8::from(!self.page.is_empty());
        v.extend_from_slice(&self.enqueued_at.to_le_bytes());
        v.extend_from_slice(&self.available_at.to_le_bytes());
        v.extend_from_slice(&self.bytes.to_le_bytes());
        v.push(u8::from(self.scheduled) + inline + extended);
        v.extend_from_slice(&self.cycle.to_le_bytes());
        v.extend_from_slice(&self.cycle_deadline.to_le_bytes());
        v.extend_from_slice(&self.attempts.to_le_bytes());
        v.push(self.releases);
        v.push(self.internal_unleases);
        v.extend_from_slice(&self.lease_gen.to_le_bytes());
    }

    /// [`Self::put_facts`]'s fields and flags. The caller sets the deadline,
    /// the state, the code and the page.
    fn read_facts(r: &mut Reader<'_>) -> Result<(Self, u8), String> {
        let enqueued_at = r.i64()?;
        let available_at = r.i64()?;
        let bytes = r.u32()?;
        let flags = r.u8()?;
        let delivery = Self {
            enqueued_at,
            available_at,
            bytes,
            scheduled: flags & FLAG_SCHEDULED != 0,
            cycle: r.u32()?,
            cycle_deadline: r.i64()?,
            attempts: r.u32()?,
            releases: r.u8()?,
            internal_unleases: r.u8()?,
            lease_gen: r.u32()?,
            lease_deadline: 0,
            code: None,
            page: Bytes::new(),
            state: DState::Retrying { due_at: 0 },
        };
        Ok((delivery, flags))
    }

    fn put_code(&self, v: &mut Vec<u8>) {
        let code = self.code.as_deref().unwrap_or("").as_bytes();
        let code = code.get(..CODE_MAX).unwrap_or(code);
        v.push(u8::try_from(code.len()).unwrap_or(0));
        v.extend_from_slice(code);
    }

    /// The page that ends the row. The flags must be ones the row's family
    /// knows, and say whether it is there.
    fn read_page(&mut self, r: &mut Reader<'_>, flags: u8, known: u8) -> Result<(), String> {
        let len = usize::from(r.u16()?);
        self.page = Bytes::copy_from_slice(r.bytes(len)?);
        r.end()?;
        let inline = flags & FLAG_INLINE != 0;
        if flags & !known != 0 || inline == self.page.is_empty() {
            return Err(format!("queue delivery row: flags {flags:#04x}"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Cause, DState, Delivery, DeliveryRow, encode_extended};
    use bytes::Bytes;

    fn delivery(state: DState, page: &'static [u8]) -> Delivery {
        Delivery {
            enqueued_at: 0x1716_1514_1312_1110,
            available_at: 0x2726_2524_2322_2120,
            bytes: 0x3332_3130,
            scheduled: true,
            cycle: 0x4342_4140,
            cycle_deadline: 0x5756_5554_5352_5150,
            attempts: 0x6362_6160,
            releases: 1,
            internal_unleases: 7,
            lease_gen: 0x7372_7170,
            lease_deadline: 9,
            code: None,
            page: Bytes::from_static(page),
            state,
        }
    }

    const FACTS: &str = "1011121314151617202122232425262730313233";
    const ATTEMPTS: &str = "40414243505152535455565760616263010770717273";
    /// A row nobody leases says its last lease's deadline; a lease's key does.
    const DEADLINE: &str = "0900000000000000";
    const EXTENDED: DState = DState::Leased { extended: true };
    const FAILED: DState = DState::Failed {
        failed_at: 0x0807_0605_0403_0201,
        expires_at: 0x1807_0605_0403_0201,
        cause: Cause::Retention,
    };

    /// Every row byte for byte: the facts, a flags byte, the attempts, then
    /// what the state adds, and the page behind its length.
    #[test]
    fn every_delivery_row_is_pinned_and_round_trips() {
        let leased = DState::Leased { extended: false };
        let mut unscheduled = delivery(leased, b"");
        unscheduled.scheduled = false;
        for (lease, flags, page) in [
            (unscheduled, "00", "0000"),
            (delivery(leased, b""), "01", "0000"),
            (delivery(leased, b"pg"), "03", "02007067"),
            (delivery(EXTENDED, b"pg"), "07", "02007067"),
        ] {
            let raw = lease.encode();
            let want = format!("{FACTS}{flags}{ATTEMPTS}{page}");
            assert_eq!(crate::crypto::hex(&raw), want);
            assert_eq!(Delivery::decode_lease(9, &raw), Ok(lease));
        }
        let due = DState::Retrying {
            due_at: 0x0807_0605_0403_0201,
        };
        let mut coded = delivery(FAILED, b"pg");
        coded.code = Some("no".into());
        for (unleased, want) in [
            (
                delivery(due, b""),
                format!("02{FACTS}01{ATTEMPTS}{DEADLINE}0102030405060708000000"),
            ),
            (
                coded,
                format!(
                    "03{FACTS}03{ATTEMPTS}{DEADLINE}01020304050607080102030405060718\
                     03026e6f02007067"
                ),
            ),
        ] {
            let raw = unleased.encode();
            assert_eq!(crate::crypto::hex(&raw), want);
            assert_eq!(
                DeliveryRow::decode(&raw),
                Ok(DeliveryRow::Unleased(unleased))
            );
        }
        let raw = encode_extended(0x7372_7170, 0x0807_0605_0403_0201);
        assert_eq!(crate::crypto::hex(&raw), "01707172730102030405060708");
        let extended = DeliveryRow::Extended {
            lease_gen: 0x7372_7170,
            deadline: 0x0807_0605_0403_0201,
        };
        assert_eq!(DeliveryRow::decode(&raw), Ok(extended));
    }

    /// A row cut anywhere, one byte long, of another state or cause, or whose
    /// flags are unknown to its family or wrong about its page, is refused.
    #[test]
    fn a_delivery_row_refuses_what_it_did_not_write() {
        let lease = |raw: &[u8]| Delivery::decode_lease(9, raw).map(drop);
        let other = |raw: &[u8]| DeliveryRow::decode(raw).map(drop);
        type Decode<'a> = &'a dyn Fn(&[u8]) -> Result<(), String>;
        let rows: [(Vec<u8>, Decode<'_>); 3] = [
            (delivery(EXTENDED, b"pg").encode(), &lease),
            (delivery(FAILED, b"pg").encode(), &other),
            (encode_extended(1, 2), &other),
        ];
        for (raw, decode) in &rows {
            assert_eq!(decode(raw), Ok(()));
            for cut in 0..raw.len() {
                assert!(decode(&raw[..cut]).is_err(), "cut to {cut}");
            }
            assert!(decode(&[&raw[..], &[0]].concat()).is_err(), "trailing");
        }
        let with = |row: usize, at: usize, byte: u8| {
            let mut raw = rows[row].0.clone();
            raw[at] = byte;
            (rows[row].1)(&raw)
        };
        for flags in [0b0101, 0b1111] {
            let want = Err(format!("queue delivery row: flags {flags:#04x}"));
            assert_eq!(with(0, 20, flags), want);
        }
        let want = Err("queue delivery row: flags 0x07".to_owned());
        assert_eq!(with(1, 21, 0b0111), want, "only a lease is extended");
        let want = Err("queue delivery row: state 4".to_owned());
        assert_eq!(with(1, 0, 4), want);
        let want = Err("queue delivery row: cause 6".to_owned());
        assert_eq!(with(1, 68, 6), want);
    }

    #[test]
    fn every_cause_is_stored_as_its_number_and_shown_by_its_name() {
        let causes = [
            (Cause::Explicit, "explicit"),
            (Cause::Exhausted, "exhausted"),
            (Cause::Retention, "retention"),
            (Cause::LeaseExpired, "lease_expired"),
            (Cause::Unreadable, "unreadable"),
        ];
        for (stored, (cause, name)) in (1..).zip(causes) {
            let failed = DState::Failed {
                failed_at: 1,
                expires_at: 2,
                cause,
            };
            let row = delivery(failed, b"");
            let raw = row.encode();
            assert_eq!((raw[68], cause.name()), (stored, name));
            assert_eq!(DeliveryRow::decode(&raw), Ok(DeliveryRow::Unleased(row)));
        }
    }

    /// A code longer than a settle may carry is cut to what one may.
    #[test]
    fn a_long_code_is_cut_to_sixty_four_bytes() {
        let mut failed = delivery(FAILED, b"");
        for (len, kept) in [(64, 64), (65, 64)] {
            failed.code = Some("c".repeat(len));
            let Ok(DeliveryRow::Unleased(read)) = DeliveryRow::decode(&failed.encode()) else {
                panic!("a failed row decodes");
            };
            assert_eq!(read.code.map(|c| c.len()), Some(kept));
        }
    }
}

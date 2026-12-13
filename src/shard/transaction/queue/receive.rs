use super::*;
impl CommitTransaction<'_> {
    #[expect(
        clippy::excessive_nesting,
        reason = "CommitTransaction::receive; the walk nests each offset's ack, lease and block verdicts inside the cursor loop; flattening them would separate the verdicts from the offset they skip"
    )]
    pub(super) fn receive(
        &mut self,
        local: &mut StreamOverlay,
        hash: [u8; 16],
        op: QueueOp,
        resp: QueueReply,
    ) {
        let QueueOp::Receive {
            consumer,
            cgen,
            max,
            visibility_ms,
            max_deliveries,
            keys,
            covered_to,
        } = op
        else {
            unreachable!("typed delivery dispatch")
        };
        let now = now_ms();
        let out = {
            let cs = match local.queue.bind_consumer(&consumer, cgen) {
                Ok(cs) => cs,
                Err(error) => {
                    self.effects.queue_acks.push((resp, Err(error)));
                    return;
                }
            };
            let mut leased = Vec::new();
            let mut poisoned: Vec<(u64, u32, u32, [u8; 16])> = Vec::new();
            let mut blocked: std::collections::HashSet<[u8; 16]> = cs
                .leases
                .values()
                .filter(|l| l.holds_key_at(now))
                .map(|l| l.key_hash)
                .collect();
            let mut off = cs.cursor;
            let mut steps = 0usize;
            while off < local.fields.next && leased.len() < max && steps < max * 8 + 4096 {
                steps += 1;
                if off >= covered_to {
                    break;
                }
                let Some(kh) = keys.get(&off).copied() else {
                    break;
                };
                if cs.acked.contains(&off) {
                    off += 1;
                    continue;
                }
                if blocked.contains(&kh) {
                    off += 1;
                    continue;
                }
                // Open key: every lease of it, `prev` included, has expired.
                let prev = cs.leases.get(&off).copied();
                if let Some(l) = prev {
                    if l.delivery_count >= max_deliveries {
                        poisoned.push((off, l.lease_gen, l.delivery_count, kh));
                        // The check above skips this offset and the key's later ones.
                        blocked.insert(kh);
                        continue;
                    }
                    // Delivered twice: it goes alone, and its run waits for it.
                    if l.delivery_count >= 2 {
                        blocked.insert(kh);
                    }
                }
                let lease = Lease {
                    deadline_ms: now + visibility_ms as i64,
                    delivery_count: prev.map(|l| l.delivery_count).unwrap_or(0) + 1,
                    lease_gen: prev.map(|l| l.lease_gen).unwrap_or(0) + 1,
                    key_hash: kh,
                };
                self.batch
                    .put(lease_key(&hash, &consumer, cgen, off), encode_lease(&lease));
                self.extra_writes = true;
                cs.leases.insert(off, lease);
                leased.push((off, lease.lease_gen, lease.delivery_count, kh));
                off += 1;
            }
            self.batch
                .put(cursor_key(&hash, &consumer, cgen), cs.cursor.to_le_bytes());
            let backlog = (local.fields.next - cs.cursor).saturating_sub(cs.acked.len() as u64);
            QueueOut::Received {
                leased,
                backlog,
                poisoned,
            }
        };
        self.effects.queue_acks.push((resp, Ok(out)));
    }
}
impl Lease {
    /// A lease holds its key strictly before its deadline, never at it: the
    /// verdict `pull_wait::consumer_digest` wakes on, so a pull woken in the
    /// deadline millisecond finds the key open.
    pub(crate) fn holds_key_at(&self, now_ms: i64) -> bool {
        self.deadline_ms > now_ms
    }
}
#[cfg(test)]
mod run_lease_tests;

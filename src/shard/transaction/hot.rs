//! The rows a group leaves on its streams' resident handles
//! (`shard::resident`).
use super::CommitTransaction;
use crate::keyspace::EntityHash;

impl CommitTransaction<'_> {
    /// Leave every staged stream's native queue hot rows
    /// on its handle (its billing meta rides its applied tail, layout 6 f3)
    /// with the wakes the group owes the queue's parked claims,
    /// note what each took for the next heartbeat (`resident::growth`), and
    /// settle staged queue gauge moves in memory. Called once the group
    /// can no longer be refused before its write: a failed write retires the
    /// engine and its handles with it.
    pub(super) fn keep_hot_rows(&mut self) {
        let appended = self.streams.values().map(|local| {
            let records = local.fields.next.saturating_sub(local.base.next);
            (EntityHash::from_stored(local.handle.hash), records)
        });
        self.engine.layout.append_growth.note(appended);
        let mut settled_gauges = false;
        let mut debt = crate::shard::layout::queue_debt::DebtBatch::default();
        for local in self.streams.values_mut() {
            if local
                .queue
                .native
                .as_ref()
                .is_some_and(|st| st.gauges_staged)
            {
                settled_gauges = true;
            }
            keep_stream_hot(local, &mut debt);
        }
        self.engine.layout.queue_debt.note_staged(debt);
        if settled_gauges {
            for (key, value) in self
                .engine
                .layout
                .queue_gauges
                .take_staged_rows_and_settle()
            {
                self.batch.put(&key, &value);
            }
        }
    }
}

fn keep_stream_hot(
    local: &mut super::overlay::StreamOverlay,
    debt: &mut crate::shard::layout::queue_debt::DebtBatch,
) {
    let native = local.queue.native.take();
    if let Some(st) = &native {
        local.handle.owe_claims(st.wake);
    }
    local.handle.hot(|hot| {
        if let Some(st) = native {
            if st.exists {
                let prev = hot.native().map_or(0, |n| n.state.debt_bytes);
                debt.add(
                    st.state.debt_bytes.saturating_sub(prev),
                    st.state.debt_oldest_at,
                );
            }
            hot.keep_native(st.state, st.exists, st.rows);
        }
    });
}

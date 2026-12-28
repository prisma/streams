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
        for local in self.streams.values_mut() {
            if local
                .queue
                .native
                .as_ref()
                .is_some_and(|st| st.gauges_staged)
            {
                settled_gauges = true;
            }
            keep_stream_hot(local);
        }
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

fn keep_stream_hot(local: &mut super::overlay::StreamOverlay) {
    let native = local.queue.native.take();
    if let Some(st) = &native {
        local.handle.owe_claims(st.wake);
    }
    local.handle.hot(|hot| {
        if let Some(st) = native {
            hot.keep_native(st.state, st.exists, st.rows);
        }
    });
}

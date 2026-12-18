//! A routing-key selector bounds storage work independently of logical offsets.
//! The engine captures its own sealed boundary under the handle lock. The
//! earlier visibility snapshot here still caps every page it may return.
use super::read::{ReadPage, ReadPlan, Watermarks};
use super::read_budget::{MAX_SCAN_BATCH_BYTES, PageBudget};
use super::read_decode::decode_frames_into;
use super::read_keys::ReadKeys;
use crate::shard::Deliver;

pub(super) async fn execute(plan: ReadPlan<'_>) -> Result<ReadPage, String> {
    let watermarks = {
        let state = plan
            .handle
            .state
            .lock()
            .map_err(|_| "poisoned stream state")?;
        Watermarks {
            durable: state.durable.next,
            applied: state.applied.next.max(state.durable.next),
        }
    };
    let end = match plan.visibility {
        Deliver::Applied => watermarks.applied,
        Deliver::Durable => watermarks.durable,
    };
    let from = plan.range.from;
    let to = plan.range.end.min(end);
    let mut out = ReadPage {
        watermarks,
        recs: Default::default(),
        last: None,
        end,
        completed: true,
    };
    if from >= to {
        return Ok(out);
    }
    let mut budget = PageBudget::new(plan.max_bytes);
    let part = crate::shard::record::read_frames_until(
        plan.engine,
        plan.handle,
        from,
        to,
        plan.selector,
        budget.remaining().min(MAX_SCAN_BATCH_BYTES),
        plan.visibility,
    )
    .await
    .map_err(|e| e.to_string())?;
    let mut keys = ReadKeys::new(plan.key, plan.epoch, plan.handle.hash);
    if decode_frames_into(&part.frames, &mut keys, &mut out, &mut budget)? {
        out.last = part.last_offset;
    }
    out.completed = out.scanned_through(from) >= to;
    Ok(out)
}

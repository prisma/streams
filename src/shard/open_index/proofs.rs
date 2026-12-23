//! Kani proof for the open index's trigger: KANI-107 (S3a-DESIGN §4.1, §7). The committer stages
//! a stream's `'W'` row from the group's base and staged tails alone. Over every base and staged
//! tail, the row exists exactly when the durable tail holds unsealed pages (`absorbed < next`).
use super::{IndexOp, unsealed_op};

#[kani::proof]
fn kani_107_the_unsealed_row_follows_the_staged_tail() {
    let base: (u64, u64) = (kani::any(), kani::any());
    let staged: (u64, u64) = (kani::any(), kani::any());
    // Invariant W before the group: the row exists exactly when the base tail is unsealed.
    let before = base.0 < base.1;
    let after = match unsealed_op(base, staged) {
        Some(IndexOp::Put) => true,
        Some(IndexOp::Delete) => false,
        None => before,
    };
    assert!(
        after == (staged.0 < staged.1),
        "the unsealed row follows the staged tail"
    );
}

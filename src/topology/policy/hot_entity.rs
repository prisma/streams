//! Whether a leaf's binding axis is dominated by one non-separable entity (SCALING-DESIGN
//! rev 4 §4.3, edge change #261 as amended by #301).
//!
//! A single-segment stream's rows all share one `EntityHash`, so its entire growth falls on
//! one side of the leaf's next split cut (`lesser_child == 0`) and splitting the shard cannot
//! relieve it. Once a hot stream splits into two or more live segments placed across bit `d`,
//! two co-resident segments on one shard still leave the busier segment at `>= 50%` by
//! pigeonhole, yet a shard split separates them as soon as the quieter side of bit `d`
//! carries at least a fifth of the axis (`lesser_child * 5 >= used`).
use super::{Axis, Usage};
use std::collections::BTreeMap;

/// The binding axis: the measured one most used against its capacity.
pub(super) fn binding(load: &BTreeMap<Axis, Usage>) -> Option<&Usage> {
    load.values().filter(|u| u.safe > 0).max_by(|a, b| {
        (u128::from(a.used) * u128::from(b.safe)).cmp(&(u128::from(b.used) * u128::from(a.safe)))
    })
}

/// Whether the binding axis has an entity at `>= 50%` AND the quieter side of the next split
/// cut carries `< 20%` (`top_entity * 2 >= used && lesser_child * 5 < used`).
pub(super) fn hot(load: &BTreeMap<Axis, Usage>) -> bool {
    binding(load).is_some_and(|u| {
        let used = u128::from(u.used);
        used > 0 && u128::from(u.top_entity) * 2 >= used && u128::from(u.lesser_child) * 5 < used
    })
}

#[cfg(test)]
mod tests {
    use super::{Axis, Usage, binding, hot};
    use std::collections::BTreeMap;

    fn appends(used: u64, top_entity: u64, lesser_child: u64) -> BTreeMap<Axis, Usage> {
        BTreeMap::from([(
            Axis::Appends,
            Usage {
                used,
                safe: 100,
                top_entity,
                lesser_child,
            },
        )])
    }

    #[test]
    fn single_entity_stays_held_while_cut_separable_two_segment_load_is_released() {
        assert!(!hot(&appends(0, 0, 0)), "idle leaf is never hot");
        assert!(!hot(&appends(100, 49, 0)), "below 50% top entity splits");
        assert!(hot(&appends(100, 50, 0)), "50% single entity holds");
        assert!(
            hot(&appends(100, 60, 19)),
            "lesser child below 20% (19 * 5 < 100) still holds"
        );
        assert!(
            !hot(&appends(100, 60, 20)),
            "lesser child at 20% (20 * 5 >= 100) is cut-separable and splits"
        );
        assert!(
            !hot(&appends(100, 50, 50)),
            "two equal segments on opposite sides of the cut split"
        );
    }

    #[test]
    fn binding_picks_the_highest_utilization_among_measured_axes() {
        let load = BTreeMap::from([
            (
                Axis::Appends,
                Usage {
                    used: 60,
                    safe: 100,
                    top_entity: 60,
                    lesser_child: 0,
                },
            ),
            (
                Axis::Streams,
                Usage {
                    used: 16,
                    safe: 20,
                    top_entity: 0,
                    lesser_child: 0,
                },
            ),
            (
                Axis::Committer,
                Usage {
                    used: 99,
                    safe: 0,
                    top_entity: 99,
                    lesser_child: 0,
                },
            ),
        ]);
        assert_eq!(binding(&load).map(|u| u.used), Some(16));
        assert!(!hot(&load));
    }
}

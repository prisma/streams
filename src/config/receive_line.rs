//! Boot-time order of the fleet's two lag lines (GATE-DECISION-s22-join-2026-11-20 Addenda 94 §3
//! and 95).
//!
//! A member may receive a shard while its lag is under the receive line
//! (`fleet::receive_line_secs`: the seal's time trigger, one tick and one beat), and the lag move
//! gives a shard away above `REBALANCE_LAG_SECS`. A threshold at or under the receive line would
//! hand a receiver a shard at a lag the next tick moves it away at, so a fleet-mode configuration
//! that sets one is refused at boot, naming both lines.

use crate::config::FleetConfig;

/// The refusal of a lag move's threshold not strictly above the receive line in fleet mode;
/// empty when it is, or outside fleet mode, where no shard moves.
pub(crate) fn validate_receive_line(fleet: &FleetConfig, fleet_mode: bool) -> Vec<String> {
    let line = crate::fleet::receive_line_secs();
    if !fleet_mode || fleet.rebalance_lag_secs > line {
        return Vec::new();
    }
    vec![format!(
        "REBALANCE_LAG_SECS={} is not above the {line} s receive line (the seal's time trigger, \
         one fleet tick and one heartbeat): a member handed a shard under the line would lag past \
         the threshold it is moved away at",
        fleet.rebalance_lag_secs
    )]
}

#[cfg(test)]
mod tests {
    use super::validate_receive_line;
    use crate::config::FleetConfig;

    /// The default 60 s stands above the 49 s line; 50 s is the least that loads in fleet mode
    /// and 49 s is refused naming both lines; outside fleet mode nothing is refused.
    #[test]
    fn a_threshold_not_above_the_receive_line_is_refused_in_fleet_mode() {
        let mut fleet = FleetConfig::default();
        assert!(
            validate_receive_line(&fleet, true).is_empty(),
            "the default 60"
        );
        fleet.rebalance_lag_secs = 50;
        assert!(validate_receive_line(&fleet, true).is_empty());
        fleet.rebalance_lag_secs = 49;
        assert_eq!(
            validate_receive_line(&fleet, true),
            [
                "REBALANCE_LAG_SECS=49 is not above the 49 s receive line (the seal's time \
                 trigger, one fleet tick and one heartbeat): a member handed a shard under the \
                 line would lag past the threshold it is moved away at"
            ]
        );
        assert!(validate_receive_line(&fleet, false).is_empty(), "no fleet");
    }
}

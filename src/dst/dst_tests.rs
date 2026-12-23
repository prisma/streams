//! Cross-owner integration scenarios, organized by their tested contract.
//!
//! Fixture capabilities are private to this test subtree. Each scenario
//! imports only the helpers it uses. Stable names, body hashes, attributes,
//! scenario IDs and mechanism settings live in docs/refactor/test-inventory.json.
//!
//! Scope remains seeded object-store fault injection; Tokio task scheduling
//! is not claimed to be globally deterministic (see docs/DST.md).

#[path = "tests/seal_cancellation.rs"]
mod seal_cancellation;

#[path = "tests/admission_maintenance.rs"]
mod admission_maintenance;

#[path = "tests/admission_memory.rs"]
mod admission_memory;

#[path = "tests/billing_attribution.rs"]
mod billing_attribution;

#[path = "tests/billing_closure_debts.rs"]
mod billing_closure_debts;

#[path = "tests/billing_closure_owners.rs"]
mod billing_closure_owners;

#[path = "tests/billing_late_close.rs"]
mod billing_late_close;
#[path = "tests/latch_calibration.rs"]
mod latch_calibration;

#[path = "tests/fleet_bearer.rs"]
mod fleet_bearer;
#[path = "tests/fleet_birth.rs"]
mod fleet_birth;
#[path = "tests/fleet_handoff.rs"]
mod fleet_handoff;
#[path = "tests/fleet_handoff_bound.rs"]
mod fleet_handoff_bound;
#[path = "tests/fleet_handoff_cases.rs"]
mod fleet_handoff_cases;
#[path = "tests/fleet_handoff_drain.rs"]
mod fleet_handoff_drain;
#[path = "tests/fleet_handoff_holds.rs"]
mod fleet_handoff_holds;
#[path = "tests/fleet_handoff_paced.rs"]
mod fleet_handoff_paced;
#[path = "tests/fleet_handoff_reads.rs"]
mod fleet_handoff_reads;
#[path = "tests/fleet_join.rs"]
mod fleet_join;
#[path = "tests/fleet_join_boot.rs"]
mod fleet_join_boot;
#[path = "tests/fleet_leave.rs"]
mod fleet_leave;
#[path = "tests/fleet_moves.rs"]
mod fleet_moves;
#[path = "tests/fleet_pending_join.rs"]
mod fleet_pending_join;
#[path = "tests/fleet_record.rs"]
mod fleet_record;
#[path = "tests/fleet_rejoin.rs"]
mod fleet_rejoin;
#[path = "tests/fleet_topology.rs"]
mod fleet_topology;
#[path = "tests/l0_watermark.rs"]
mod l0_watermark;
#[path = "tests/merge_claim_traffic.rs"]
mod merge_claim_traffic;
#[path = "tests/merge_compacting.rs"]
mod merge_compacting;
#[path = "tests/merge_finish_k.rs"]
mod merge_finish_k;
#[path = "tests/merge_join.rs"]
mod merge_join;
#[path = "tests/merge_k.rs"]
mod merge_k;
#[path = "tests/merge_lists.rs"]
mod merge_lists;
#[path = "tests/merge_pause.rs"]
mod merge_pause;
#[path = "tests/merge_retired_open.rs"]
mod merge_retired_open;
#[path = "tests/move_release.rs"]
mod move_release;
#[path = "tests/never_leaf_k.rs"]
mod never_leaf_k;
#[path = "tests/open_fence.rs"]
mod open_fence;
#[path = "tests/purge_gate.rs"]
mod purge_gate;
#[path = "tests/purge_lifecycle.rs"]
mod purge_lifecycle;
#[path = "tests/queue_segments.rs"]
mod queue_segments;
#[path = "tests/queue_split.rs"]
mod queue_split;
#[path = "tests/split_barrier.rs"]
mod split_barrier;
#[path = "tests/split_born_root.rs"]
mod split_born_root;
#[path = "tests/split_compacting.rs"]
mod split_compacting;
#[path = "tests/split_k.rs"]
mod split_k;
#[path = "tests/split_lists.rs"]
mod split_lists;
#[path = "tests/split_override.rs"]
mod split_override;
#[path = "tests/split_pause.rs"]
mod split_pause;
#[path = "tests/split_purged.rs"]
mod split_purged;
#[path = "tests/split_release.rs"]
mod split_release;
#[path = "tests/split_release_bound.rs"]
mod split_release_bound;
#[path = "tests/split_release_hold.rs"]
mod split_release_hold;
#[path = "tests/split_runs.rs"]
mod split_runs;
#[path = "tests/split_start.rs"]
mod split_start;
#[path = "tests/split_store_inflight.rs"]
mod split_store_inflight;
#[path = "tests/split_superseded.rs"]
mod split_superseded;
#[path = "tests/split_t_outcome.rs"]
mod split_t_outcome;
#[path = "tests/store_first_creates.rs"]
mod store_first_creates;
#[path = "tests/topology_clone_clock.rs"]
mod topology_clone_clock;
#[path = "tests/write_gate_burst.rs"]
mod write_gate_burst;

#[path = "tests/split_generations.rs"]
mod split_generations;
#[path = "tests/split_route_refusals.rs"]
mod split_route_refusals;
#[path = "tests/topology_reclaim.rs"]
mod topology_reclaim;

#[path = "tests/billing_walk_custody.rs"]
mod billing_walk_custody;

#[path = "tests/billing_ledger_shard.rs"]
mod billing_ledger_shard;

#[path = "tests/spill_scope.rs"]
mod spill_scope;
#[path = "tests/stranded_latch.rs"]
mod stranded_latch;

#[path = "tests/load_in_flight.rs"]
mod load_in_flight;

#[path = "tests/billing_final_dedupe.rs"]
mod billing_final_dedupe;

#[path = "tests/billing_controller.rs"]
mod billing_controller;

#[path = "tests/billing_drain_bounds.rs"]
mod billing_drain_bounds;

#[path = "tests/billing_maintenance.rs"]
mod billing_maintenance;

#[path = "tests/billing_readiness.rs"]
mod billing_readiness;

#[path = "tests/billing_operation_counts.rs"]
mod billing_operation_counts;

#[path = "tests/billing_restart.rs"]
mod billing_restart;

#[path = "tests/billing_usage.rs"]
mod billing_usage;

#[path = "tests/container_kind.rs"]
mod container_kind;

#[path = "tests/consumer_atomicity.rs"]
mod consumer_atomicity;

#[path = "tests/consumer_delete.rs"]
mod consumer_delete;

#[path = "tests/consumer_generations.rs"]
mod consumer_generations;

#[path = "tests/consumer_owners.rs"]
mod consumer_owners;
#[path = "tests/consumer_product.rs"]
mod consumer_product;

#[path = "tests/consumer_runs.rs"]
mod consumer_runs;

#[path = "tests/consumer_saga.rs"]
mod consumer_saga;

#[path = "tests/json_fidelity.rs"]
mod json_fidelity;

#[path = "tests/durability_failures.rs"]
mod durability_failures;

#[path = "tests/durability_gather.rs"]
mod durability_gather;

#[path = "tests/durability_fences.rs"]
mod durability_fences;

#[path = "tests/fixture_auth.rs"]
mod fixture_auth;

#[path = "tests/fixture_billing.rs"]
mod fixture_billing;

#[path = "tests/fixture_cell.rs"]
mod fixture_cell;

#[path = "tests/fixture_failpoints.rs"]
mod fixture_failpoints;

#[path = "tests/fixture_http.rs"]
mod fixture_http;

#[path = "tests/fixture_livefeed.rs"]
mod fixture_livefeed;

#[path = "tests/fixture_members.rs"]
mod fixture_members;

#[path = "tests/fixture_requests.rs"]
mod fixture_requests;

#[path = "tests/fixture_runtime.rs"]
mod fixture_runtime;

#[path = "tests/fixture_split.rs"]
mod fixture_split;

#[path = "tests/fixture_storage.rs"]
mod fixture_storage;

#[path = "tests/fork_cleanup.rs"]
mod fork_cleanup;

#[path = "tests/fork_debt.rs"]
mod fork_debt;

#[path = "tests/fork_lifecycle.rs"]
mod fork_lifecycle;

#[path = "tests/forward_hops.rs"]
mod forward_hops;
#[path = "tests/forward_to_owner.rs"]
mod forward_to_owner;

#[path = "tests/header_alias.rs"]
mod header_alias;

#[path = "tests/history_absorption.rs"]
mod history_absorption;

#[path = "tests/history_recovery.rs"]
mod history_recovery;

#[path = "tests/lifecycle_creation.rs"]
mod lifecycle_creation;

#[path = "tests/lifecycle_incarnation.rs"]
mod lifecycle_incarnation;

#[path = "tests/livefeed_basics.rs"]
mod livefeed_basics;

#[path = "tests/livefeed_history.rs"]
mod livefeed_history;

#[path = "tests/livefeed_engine_retired.rs"]
mod livefeed_engine_retired;
#[path = "tests/livefeed_ownership.rs"]
mod livefeed_ownership;

#[path = "tests/livefeed_swap.rs"]
mod livefeed_swap;

#[path = "tests/livefeed_tail.rs"]
mod livefeed_tail;

#[path = "tests/lineage_archive.rs"]
mod lineage_archive;
#[path = "tests/live_wait.rs"]
mod live_wait;

#[path = "tests/parked_waits.rs"]
mod parked_waits;

#[path = "tests/parked_handles.rs"]
mod parked_handles;

#[path = "tests/persistence_faults.rs"]
mod persistence_faults;

#[path = "tests/producer_handoff.rs"]
mod producer_handoff;

#[path = "tests/producer_protocol.rs"]
mod producer_protocol;

#[path = "tests/product_lifecycle.rs"]
mod product_lifecycle;

#[path = "tests/queue_product.rs"]
mod queue_product;

#[path = "tests/quota_enforcement.rs"]
mod quota_enforcement;

#[path = "tests/quota_read_volume.rs"]
mod quota_read_volume;

#[path = "tests/quota_stored_cap.rs"]
mod quota_stored_cap;

#[path = "tests/quota_stream_seed.rs"]
mod quota_stream_seed;

#[path = "tests/quota_tracker.rs"]
mod quota_tracker;

#[path = "tests/reads_applied.rs"]
mod reads_applied;

#[path = "tests/reads_applied_history.rs"]
mod reads_applied_history;

#[path = "tests/reads_history.rs"]
mod reads_history;

#[path = "tests/reads_product.rs"]
mod reads_product;

#[path = "tests/reads_raw.rs"]
mod reads_raw;

#[path = "tests/reads_ring.rs"]
mod reads_ring;

#[path = "tests/runtime_isolation.rs"]
mod runtime_isolation;

#[path = "tests/runtime_open_gate.rs"]
mod runtime_open_gate;

#[path = "tests/runtime_retirement.rs"]
mod runtime_retirement;

#[path = "tests/retiring_written_group.rs"]
mod retiring_written_group;

#[path = "tests/runtime_sweep.rs"]
mod runtime_sweep;

#[path = "tests/fence_yield.rs"]
mod fence_yield;

#[path = "tests/seal_convergence.rs"]
mod seal_convergence;

#[path = "tests/seal_coordination.rs"]
mod seal_coordination;

#[path = "tests/seal_fence_receiver.rs"]
mod seal_fence_receiver;

#[path = "tests/seal_fence_relay.rs"]
mod seal_fence_relay;

#[path = "tests/seal_fencing.rs"]
mod seal_fencing;

#[path = "tests/seal_incarnation.rs"]
mod seal_incarnation;

#[path = "tests/seal_recovery.rs"]
mod seal_recovery;

#[path = "tests/security_audit.rs"]
mod security_audit;
#[path = "tests/segment_lanes.rs"]
mod segment_lanes;

#[path = "tests/security_isolation.rs"]
mod security_isolation;

#[path = "tests/security_lineage.rs"]
mod security_lineage;

#[path = "tests/security_modes.rs"]
mod security_modes;

#[path = "tests/security_noninterference.rs"]
mod security_noninterference;

#[path = "tests/security_operations.rs"]
mod security_operations;

#[path = "tests/security_policy.rs"]
mod security_policy;

#[path = "tests/security_revocation.rs"]
mod security_revocation;

#[path = "tests/security_routes.rs"]
mod security_routes;

#[path = "tests/security_seal.rs"]
mod security_seal;

#[path = "tests/security_subscription.rs"]
mod security_subscription;

#[path = "tests/security_usage.rs"]
mod security_usage;

#[path = "tests/security_workload.rs"]
mod security_workload;

#[path = "tests/shared_cell_hostile.rs"]
mod shared_cell_hostile;

#[path = "tests/shared_cell_lifecycle.rs"]
mod shared_cell_lifecycle;

#[path = "tests/shared_cell_scale.rs"]
mod shared_cell_scale;

#[path = "tests/single_stream.rs"]
mod single_stream;

#[path = "tests/sse_delivery.rs"]
mod sse_delivery;

#[path = "tests/topology_lifecycle.rs"]
mod topology_lifecycle;

#[path = "tests/topology_arrival.rs"]
mod topology_arrival;
#[path = "tests/topology_cancel.rs"]
mod topology_cancel;
#[path = "tests/topology_colocation.rs"]
mod topology_colocation;
#[path = "tests/topology_colocation_load.rs"]
mod topology_colocation_load;
#[path = "tests/topology_colocation_shield.rs"]
mod topology_colocation_shield;

#[path = "tests/topology_convergence.rs"]
mod topology_convergence;

#[path = "tests/topology_doubling.rs"]
mod topology_doubling;

#[path = "tests/topology_policy.rs"]
mod topology_policy;

#[path = "tests/topology_rise.rs"]
mod topology_rise;

#[path = "tests/topology_scaling.rs"]
mod topology_scaling;

#[path = "review_security.rs"]
mod review_security;

#[path = "review_readiness.rs"]
mod review_readiness;

#[path = "tests/append_application.rs"]
mod append_application;

#[path = "tests/consumer_dlq.rs"]
mod consumer_dlq;

#[path = "tests/read_application.rs"]
mod read_application;

#[path = "tests/product_descriptor_reads.rs"]
mod product_descriptor_reads;

#[path = "tests/runtime_journals.rs"]
mod runtime_journals;

#[path = "tests/fleet_controller.rs"]
mod fleet_controller;
#[path = "tests/fleet_drain.rs"]
mod fleet_drain;
#[path = "tests/runtime_usage.rs"]
mod runtime_usage;
#[path = "tests/scaler_controller.rs"]
mod scaler_controller;
#[path = "tests/scaler_loop.rs"]
mod scaler_loop;
#[path = "tests/scaler_merge_probe.rs"]
mod scaler_merge_probe;
#[path = "tests/scaler_split_gate.rs"]
mod scaler_split_gate;

#[path = "tests/read_page_limits.rs"]
mod read_page_limits;

#[path = "tests/read_page_assembly.rs"]
mod read_page_assembly;

#[path = "tests/read_memory.rs"]
mod read_memory;
#[path = "tests/read_memory_wakes.rs"]
mod read_memory_wakes;
#[path = "tests/read_reserve.rs"]
mod read_reserve;
#[path = "tests/reads_engine_closed.rs"]
mod reads_engine_closed;
#[path = "tests/reads_merged.rs"]
mod reads_merged;

#[path = "tests/runtime_engine_lifecycle.rs"]
mod runtime_engine_lifecycle;
#[path = "tests/runtime_request_work.rs"]
mod runtime_request_work;

#[path = "tests/request_topology_debt.rs"]
mod request_topology_debt;

#[path = "tests/security_freshness.rs"]
mod security_freshness;

#[path = "tests/read_history_lifecycle.rs"]
mod read_history_lifecycle;
#[path = "tests/read_subset_retention.rs"]
mod read_subset_retention;

#[path = "tests/read_peer_compatibility.rs"]
mod read_peer_compatibility;

#[path = "tests/shared_cell_capacity.rs"]
mod shared_cell_capacity;

#[path = "tests/idle_release.rs"]
mod idle_release;

#[path = "tests/fair_shed.rs"]
mod fair_shed;

#[path = "tests/queue_overload.rs"]
mod queue_overload;

#[path = "tests/weighted_shares.rs"]
mod weighted_shares;

#[path = "tests/shared_cell_weighted.rs"]
mod shared_cell_weighted;

#[path = "tests/cross_shard_scaling.rs"]
mod cross_shard_scaling;
#[path = "tests/layout8_ranges.rs"]
mod layout8_ranges;
#[path = "tests/shard_ownership.rs"]
mod shard_ownership;

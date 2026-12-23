"""Canonical ownership and resolved selection for mutation checks.

The table owns source, package, target, and test-filter identity.  The planner
adds unknown paths selected by its broad critical policy or rename lineage,
then hands one resolved selection to the driver.  No later layer narrows it.
"""
import ast
from dataclasses import dataclass
import json
import math
from pathlib import Path


@dataclass(frozen=True)
class MutationOwner:
    name: str
    sources: tuple[str, ...]
    test_filters: tuple[str, ...]
    target: str = 'service-lib'

    @property
    def package(self) -> str:
        return 'streams-quality-invariants' if self.target == 'harness-lib' else 'streams-slate'


@dataclass(frozen=True)
class MutationSelection:
    """The complete planner-to-driver mutation handoff."""

    changed_sources: tuple[str, ...]
    owners: tuple[MutationOwner, ...]
    unregistered_sources: tuple[str, ...]

    @property
    def discovery_sources(self) -> tuple[str, ...]:
        return tuple(sorted(path for entry in self.owners for path in entry.sources))

    def receipt(self) -> dict:
        return {
            'mutation_source_files': list(self.changed_sources),
            'selected_mutation_owners': [entry.name for entry in self.owners],
            'mutation_discovery_source_files': list(self.discovery_sources),
            'unregistered_mutation_source_files': list(self.unregistered_sources),
        }


def owner(name: str, source: str, filters: str, target: str = 'service-lib') -> MutationOwner:
    return MutationOwner(name, (source,), tuple(filters.split()), target)


# One row owns path selection, cargo package/target selection, and test filters.
# Keep source paths literal and explicit: a new file under a critical prefix
# must receive a deliberate row instead of silently inheriting a broad glob.
OWNERS = (
    owner('batch', 'src/application/read_batch.rs', 'application::read_batch::', 'harness-lib'),
    owner('retained', 'src/retained_bytes.rs', 'retained_bytes::', 'harness-lib'),
    owner('quota', 'src/quota/bucket.rs', 'quota_bucket::', 'harness-lib'),
    owner('cursors', 'src/product_cursor/decode.rs', 'product_cursor::', 'harness-lib'),
    owner('queue', 'src/queue.rs', 'queue::', 'harness-lib'),
    owner('rollup_allocation', 'src/rollup/allocation.rs', 'rollup_allocation::', 'harness-lib'),
    owner('rollup_storage', 'src/rollup/storage.rs', 'rollup_storage::', 'harness-lib'),
    owner('tasks', 'src/tasks.rs', 'tasks::'),
    owner('tasks_refusal', 'src/tasks/refusal.rs', 'tasks::'),
    owner('read_accumulator', 'src/billing/read_accumulator.rs', 'billing'),
    owner('read_spool', 'src/billing/read_spool.rs', 'billing'),
    owner('sweep_custody', 'src/billing/sweep_custody.rs', 'billing::sweep_custody:: dst_tests::runtime_sweep::'),
    owner('system_append', 'src/billing/system_append.rs', 'security_workload:: security_audit:: runtime_journals:: reserved_streams_append'),
    owner('admission_limits', 'src/config/admission_limits.rs', 'config::admission_limits:: usage::runtime_tests:: validation_rejects_a_limit_posture'),
    owner('config_project_tracker', 'src/config/project_tracker.rs', 'config::project_tracker::'),
    # The per-stream buckets' table and the clock that evicts from it, under
    # src/usage.rs's own tests.
    owner('usage_table', 'src/usage/table.rs', 'usage::'),
    # The policy and grant feeds parsed straight into their snapshots (tuning 3c-1).
    owner('auth_feed', 'src/auth_feed/compact.rs', 'auth_feed:: auth::'),
    # Body buffering left src/http.rs (a critical prefix) for the admission
    # module; the row keeps it under mutation selection.
    owner('admission_body', 'src/admission/body.rs', 'admission::body:: dst_tests::shared_cell_capacity::concurrent_uploads'),
    # Codec and admission owners outside the critical prefixes: the row is
    # their only mutation selection; each whole file was killed at registration.
    owner('offsets', 'src/offsets.rs', 'offsets::'),
    owner('segmap', 'src/segmap.rs', 'segmap::'),
    owner('telemetry_batch', 'src/telemetry_batch.rs', 'telemetry_batch::'),
    # Isolation owners outside the critical prefixes (owner decision of
    # 2026-10-08, shared cells Q3(d)): a shared cell's per-project ceiling
    # and reserved identities, and each signing key's one audience.
    owner('auth_ceiling', 'src/auth/ceiling.rs',
          'auth:: dst_tests::shared_cell_hostile::reserved_ids dst_tests::weighted_shares::'),
    owner('auth_signing_key', 'src/auth/signing_key.rs', 'auth:: auth_feed::'),
    # The verified customer-token cache (mem2 lane): a kept verdict must
    # never let a token pass that verification would refuse (lead decision
    # of 2026-10-20 under the owner's delegation of 2026-10-17).
    owner('auth_verified', 'src/auth/verified.rs', 'auth::'),
    # The four tenant-memory owners Q3(d) deferred until they settled after
    # the Q1 and C7 work (public-beta phase B item B10): the read
    # reservation, the request scope that carries it and the request's store
    # work, the product surface's memory backstops, and a pull's parked wait.
    # Past the triage's filters, each names the legs that alone killed a
    # hand-applied mutant of its file: the store debit and the registry-write
    # and catalog binds (`a_create_pays_...`, `a_listing_pays_...`), and a
    # woken pull's coverage retake (`a_woken_pull`). C7 (a) adds its two
    # legs: an empty pull pays its coverage, and a parked pull of a project
    # in read debt does not walk again.
    owner('admission_read_memory', 'src/admission/read_memory.rs',
          'dst_tests::read_reserve:: admission:: dst_tests::read_memory:: dst_tests::live_wait::'),
    owner('admission_park', 'src/admission/park.rs',
          'dst_tests::read_reserve:: admission:: dst_tests::parked_waits:: dst_tests::read_memory:: '
          'dst_tests::split_release_hold:: '
          'dst_tests::shared_cell_hostile::a_create_pays_for_its_registry_writes '
          'dst_tests::shared_cell_hostile::a_listing_pays_for_the_descriptors_it_reads '
          'dst_tests::quota_stream_seed:: '
          'dst_tests::shared_cell_capacity::empty_pulls_are_held dst_tests::shared_cell_capacity::a_parked_pull '
          'dst_tests::fair_shed:: dst_tests::live_wait:: dst_tests::queue_overload:: dst_tests::weighted_shares::'),
    owner('product_read_failure', 'src/product/read_failure.rs',
          'dst_tests::read_reserve:: product::tests:: product::read_failure:: dst_tests::read_application:: dst_tests::reads_engine_closed::'),
    owner('product_ownership', 'src/product/ownership.rs',
          'product::ownership:: dst_tests::forward_to_owner:: dst_tests::queue_product::'
          ' dst_tests::product_lifecycle:: dst_tests::quota_tracker:: dst_tests::lifecycle_creation::'),
    owner('product_read_memory', 'src/product/read_memory.rs',
          'dst_tests::read_reserve:: product::read_memory:: dst_tests::read_memory:: dst_tests::shared_cell_capacity:: '
          'dst_tests::weighted_shares:: '
          'dst_tests::read_memory_wakes::a_shared_cells_default_page_reserves_one_mib '
          'dst_tests::shared_cell_hostile::a_create_pays_for_its_registry_writes '
          'dst_tests::shared_cell_hostile::a_listing_pays_for_the_descriptors_it_reads '
          'dst_tests::shared_cell_hostile::an_append_over_the_shed_line_is_refused '
          'dst_tests::fair_shed:: dst_tests::live_wait::'),
    # Fair shedding over the RSS line (fairshed lane, lead decision of
    # 2026-10-20 under the owner's delegation of 2026-10-17): the blame
    # windows and verdicts, and the leg that sheds the flooder first.
    owner('admission_fair_shed', 'src/admission/fair_shed.rs',
          'admission::fair_shed:: dst_tests::fair_shed:: dst_tests::weighted_shares::'),
    # The cap on forwards waiting for their owners (edge change #235): the
    # places a cap gives, and the leg where a silent owner's forwards leave
    # the non-owner's own streams served.
    # The requests waiting on a move or an open, out of the write gate up to the cap (§22 rev 2,
    # K1-K2c): the places a cap gives, and the two legs where they keep writes from being shed.
    owner('admission_waiting', 'src/admission/waiting.rs',
          'admission::waiting:: dst_tests::parked_waits::writes_'),
    # The write gate's count (edge change #272): its unit tests and the hooked burst DST, beside
    # the DSTs that meet the gate through a waiting place, a queue's overload and fair shedding.
    owner('admission_write_slots', 'src/admission/write_slots.rs',
          'admission:: dst_tests::write_gate_burst:: dst_tests::parked_waits:: dst_tests::queue_overload:: '
          'dst_tests::fair_shed::'),
    owner('admission_forwards', 'src/admission/forwards.rs',
          'admission::forwards:: dst_tests::fleet_handoff_paced:: '
          'dst_tests::forward_to_owner::forwards_to_a_silent_owner_leave_the_non_owners_own_streams_served'),
    # A split's and a merge's paced release (#261 amendment B4): its places, headroom and wake, by
    # its unit tests and the release's hook and bound DSTs. Pin 1's load arms
    # (`dst_tests::split_release::`, about 100 s each) are evidence, not a mutation filter.
    owner('admission_release', 'src/admission/release.rs',
          'admission::release:: dst_tests::split_release_hold:: dst_tests::split_release_bound::'),
    # The pre-auth survival bound (edge change #239): four times the cap, at
    # most what two fifths of the RSS shed line holds.
    owner('admission_survival', 'src/admission/survival.rs',
          'admission::tests:: bootstrap::tests::a_server_that_sets_nothing_sheds_writes'),
    owner('quota_offered', 'src/quota/offered.rs',
          'quota::offered:: dst_tests::fair_shed:: dst_tests::weighted_shares::'),
    owner('consumer_pull_wait', 'src/application/consumer/pull_wait.rs',
          'application::consumer::pull_wait:: dst_tests::parked_handles:: '
          'dst_tests::parked_waits:: dst_tests::consumer_ dst_tests::read_memory::a_woken_pull'
          ' dst_tests::shared_cell_capacity::empty_pulls_are_held dst_tests::shared_cell_capacity::a_parked_pull'
          ' dst_tests::live_wait::'),
    owner('shard_directory', 'src/shard_directory.rs',
          'dst_tests::fleet_handoff:: dst_tests::fleet_handoff_cases:: ' 'shard_directory:: shard::task_lifecycle_tests:: sharddir::supersede:: '
          'dst_tests::shard_ownership::a_fleet_instance_opens_only_once_a_view_is_known dst_tests::fleet_handoff_drain::'),
    owner('storage_close', 'src/shard/storage_close.rs', 'shard::storage_close::'),
    owner('ops', 'src/ops.rs', 'ops:: dst_tests::fork_debt:: dst_tests::runtime_journals::'),
    owner('scaler', 'src/scaler3.rs', 'scaler3:: dst_tests::scaler_loop::'),
    # The split and merge transitions and the segment budget a split must
    # fit (#144); the owner decided the row on 2026-10-13
    # (OWNER-DECISIONS-3, call 2; AGENTS 1(3)). Its baseline and mutants skip
    # the capacity test post_split_throughput_scales (a 1.8x ratio on eight
    # workers that fails under host load; the commit and release gates run it
    # alone): the owner's decision of 2026-10-14 (OWNER-DECISIONS-5, call 1;
    # AGENTS 1(3), approved). The skip is one word and never the first filter,
    # which the driver hands to cargo rather than to libtest.
    owner('topology', 'src/application/topology.rs',
          'application::topology:: dst_tests::topology_lifecycle:: dst_tests::scaler_split_gate:: '
          'dst_tests::topology_scaling:: '
          '--skip=post_split_throughput_scales'),
    owner('sharddir', 'src/sharddir.rs', 'sharddir:: dst_tests::fleet_handoff_drain::'),
    owner('sharddir_open_reason', 'src/sharddir/open_reason.rs', 'sharddir::open_reason::'),
    # The cell's versioned shard topology (S4-DESIGN §3): its stored map, the directory's
    # snapshot of it and the revalidation that installs a newer one.
    owner('topology_mod', 'src/topology.rs', 'topology::'),
    owner('topology_model', 'src/topology/model.rs', 'topology:: registry::tests:: shard_directory::'),
    owner('topology_revalidate', 'src/topology/revalidate.rs', 'topology::revalidate'),
    # A request write parked at a split's barrier takes a waiting place (Addendum 25): the barrier DSTs
    # at the cap, at the line, and for appends, queue sends and creates through a pause.
    owner('topology_gate_parked', 'src/topology/gate/parked.rs', 'dst_tests::parked_waits::writes_ dst_tests::parked_waits::other_leaves_ dst_tests::parked_waits::a_queues_sends_ dst_tests::parked_waits::creates_with_content_'),
    owner('topology_gate', 'src/topology/gate.rs', 'dst_tests::fleet_handoff:: dst_tests::fleet_handoff_cases:: ' 'shard::seal::gc::gate_tests:: dst_tests::split_barrier:: shard::native_queue_tests::touched dst_tests::parked_waits::writes_parked_at ' 'dst_tests::split_release_hold:: dst_tests::split_release_bound::'),
    owner('topology_gate_pace', 'src/topology/gate/pace.rs',
          'topology::gate::pace:: dst_tests::split_release_hold:: dst_tests::split_release_bound::'),
    owner('topology_intent', 'src/topology/intent.rs', 'topology::intent:: dst_tests::open_fence:: dst_tests::fleet_topology:: dst_tests::topology_reclaim::'),
    owner('topology_reclaim', 'src/topology/reclaim.rs', 'topology::reclaim:: dst_tests::topology_reclaim::'),
    owner('topology_fence', 'src/topology/fence.rs', 'topology::fence dst_tests::open_fence:: dst_tests::merge_claim_traffic:: dst_tests::merge_retired_open:: shard::seal::gc::lineage_tests::the_open_path_fence'),
    owner('topology_sentinel', 'src/topology/sentinel.rs', 'topology::sentinel'),
    owner('topology_store', 'src/topology/store.rs', 'topology::store'),
    # The paced release's hook DST too: the split's park, retirement and reroute drive its pile. Not
    # topology_split_phases: it times and logs the split, which the hook DST does not read (split_start's
    # pins do).
    owner('topology_split', 'src/topology/split.rs', 'topology::split dst_tests::split_k:: dst_tests::split_lists:: dst_tests::split_generations::a_quiesced_ dst_tests::split_t_outcome:: dst_tests::split_start:: dst_tests::split_release_hold::'),
    # The merge (S6): its unit tests, its pause, publish and tail DSTs, the merge route's, and the
    # final flag it sets at 'T' (DESIGN-DECISION-c3-incomplete-rig-2026-11-11 Addendum 7), and its
    # product born on its actor (§22 C19: fleet_birth's merge DST, which kills a dropped birth). Narrowed
    # to tests whose waits are 30 s or less (GATE-DECISION-mutation-timeout §5): the claimant's and
    # the policy's lapse DSTs (23-56 s) are topology_recover_merge's, topology_fence's and the
    # policy's. Its lineage lists' DSTs (Addendum 143: Preparing's lists, the pause's diff and its
    # guard) are merge_lists'.
    owner('topology_merge', 'src/topology/merge.rs',
          'topology::merge::tests:: dst_tests::merge_finish_k:: dst_tests::merge_retired_open:: dst_tests::merge_lists:: '
          'dst_tests::merge_k::a_merge_of '
          'dst_tests::merge_k::the_merge_route dst_tests::merge_k::a_merge_on_an_instance_past_its_ceiling_starts '
          'dst_tests::merge_k::a_merge_waits dst_tests::merge_k::a_merge_past '
          'dst_tests::merge_k::a_merge_serves dst_tests::split_generations::a_quiesced_ '
          'dst_tests::fleet_birth::a_merges_child dst_tests::merge_compacting::'),
    # A split's and a merge's lineage-list PUTs, sixteen at a time (Addenda 141 and 143): its unit
    # tests (the rounds pin and the failure's drain) and the merge's and split's list DSTs.
    owner('topology_lists', 'src/topology/lists.rs',
          'topology::lists:: dst_tests::merge_lists:: dst_tests::split_lists::'),
    owner('topology_recover', 'src/topology/recover.rs', 'topology::recover dst_tests::open_fence:: dst_tests::split_k::'),
    # A split's children born on its actor (GATE-DECISION-f2-children-on-actor A2): its unit test and
    # the two-member birth DSTs, each a few seconds.
    # The fleet tick's view publication under the revalidation lock (GATE-DECISION-f2-fleet-start-
    # rows C2): fleet_birth's tick-held DST kills a skipped lock or a skipped mark_progress, its held-
    # member cells a skipped set_peers, and every cell a skipped set_view or an empty body.
    owner('fleet_view', 'src/fleet/view.rs', 'dst_tests::fleet_handoff:: dst_tests::fleet_handoff_cases:: ' 'dst_tests::fleet_birth:: dst_tests::fleet_handoff_reads::'),
    # A split's timings by phase (GATE-DECISION-meas149-rerun-10000 M): its unit tests and the
    # split_start DST that pins the published phases in order.
    owner('topology_split_phases', 'src/topology/split/phases.rs',
          'topology::split::phases dst_tests::split_start::a_published_split_carries '
          'dst_tests::split_start::a_split_logs_its_preparing'),
    owner('topology_split_reads', 'src/topology/split/reads.rs',
          'dst_tests::split_start::a_published_split_carries dst_tests::split_k:: dst_tests::queue_split::a_trim_ dst_tests::split_pause::'),
    # Preparing's settle wait (F5 part 1b, GATE-DECISION-f5-checkpoint-compaction-2026-11-17; the
    # merge's, GATE-DECISION-s22-join-2026-11-20 Addendum 17): its unit tests, the compacting-parent
    # and compacting-source DSTs and the split_start DST that pins the split's notes.
    owner('topology_settle', 'src/topology/settle.rs',
          'topology::settle dst_tests::split_compacting:: dst_tests::merge_compacting:: '
          'dst_tests::split_start::a_published_split_carries'),
    # The split's streamed refcount plan (Addendum 133): its unit tests (the streamed counts equal
    # the whole-map plan's, the boundaries' reuse, the mid-pass delete, a segment filled exactly, a run
    # that differs from its footer), the run-index DSTs and the pin that the pause reads each run
    # index object once.
    owner('topology_split_stream', 'src/topology/split/stream.rs',
          'topology::split::stream dst_tests::split_runs:: '
          'dst_tests::split_k::the_pause_streams_each_run_index_object_once'),
    # The split's warm check after its parent settled (F5 part 1b): the compacting-parent DSTs and
    # the split_start DST that pins its warm_reads.
    owner('topology_split_warm', 'src/topology/split/warm.rs',
          'topology::split::warm:: dst_tests::split_compacting:: dst_tests::split_start::a_published_split_carries'),
    owner('topology_split_birth', 'src/topology/split/birth.rs',
          'topology::split::birth dst_tests::fleet_birth::'),
    owner('topology_ops', 'src/topology/ops.rs', 'topology::ops dst_tests::split_k:: dst_tests::split_override:: dst_tests::merge_k::the_merge_route dst_tests::merge_k::a_merge_on_an_instance_past_its_ceiling_starts dst_tests::merge_k::a_merge_waits dst_tests::merge_retired_open:: '
          # The route's rise exemption (L14 fix 2'): the speed-up and the pending-join guard.
          'dst_tests::topology_rise::'),
    owner('topology_actor', 'src/topology/actor.rs', 'topology::actor dst_tests::split_k::'),
    owner('topology_view', 'src/topology/view.rs', 'dst_tests::split_k:: dst_tests::never_leaf_k::'),
    # The policy (S5): its rules are unit tests per edge; the loop that feeds it the tick's
    # cached beats and acts on its decision is the policy DST.
    # A split waits out its leaf's arrival (Addendum 159 (b)): its units and its DST.
    # A doubling splits only this member's own leaves (the lead's ruling L1): its units and its DST.
    owner('topology_policy', 'src/topology/policy.rs', 'topology::policy:: dst_tests::topology_arrival:: '
          'dst_tests::topology_doubling:: dst_tests::topology_rise::'),
    owner('topology_policy_hot_entity', 'src/topology/policy/hot_entity.rs', 'topology::policy::'),
    owner('topology_policy_latch', 'src/topology/policy/latch.rs', 'topology::policy::'),
    owner('topology_policy_reason', 'src/topology/policy/reason.rs',
          'topology::policy::reason dst_tests::topology_policy::'),
    # The loop's view, its tracker and its co-location pick are unit tests; the two policy DSTs
    # that wait at most 30 s prove the loop runs, publishes its decision and reads the fleet's
    # documents fresh (a policy DST that waits longer answers a "never acts" mutant only by
    # running out its clock: gate decision 2026-11-14 section 5).
    owner('topology_policy_loop', 'src/topology/policy_loop.rs',
          'topology::policy:: topology::policy_loop:: '
          'dst_tests::topology_policy::one_stream_carrying_a_shards_appends_holds_hot_entity '
          'dst_tests::topology_policy::a_live_intent_holds_the_split_until_it_is_terminal dst_tests::fleet_handoff_drain:: '
          'dst_tests::fleet_handoff_holds:: dst_tests::topology_colocation_shield:: '
          # The arrival the view sets (Addendum 159 (b)), and the published split it reads (L14 fix 2').
          'dst_tests::topology_arrival:: dst_tests::topology_rise::'),
    # A rolled-back split's backoff (meas149-reshaping F1d): its waits are unit tests, exact to the
    # millisecond; the loop's use of it is topology_policy_loop's.
    # A split refused for room moves its shard to an instance with room
    # (GATE-DECISION-f2-convergence-2026-11-17): the two-member room DST (about 70 s: one move cooldown).
    owner('topology_policy_loop_room', 'src/topology/policy_loop/room.rs',
          'dst_tests::fleet_handoff:: dst_tests::fleet_handoff_cases:: dst_tests::fleet_handoff_holds:: '
          'dst_tests::topology_colocation::a_split_refused_for_room topology::policy_loop::room::'),
    owner('topology_policy_loop_backoff', 'src/topology/policy_loop/backoff.rs',
          'topology::policy_loop::backoff'),
    # The view's members, moved out of the loop (L14): the loop's own filters, which tested them there.
    owner('topology_policy_loop_members', 'src/topology/policy_loop/members.rs',
          'topology::policy:: topology::policy_loop:: '
          'dst_tests::topology_policy::one_stream_carrying_a_shards_appends_holds_hot_entity '
          'dst_tests::topology_policy::a_live_intent_holds_the_split_until_it_is_terminal dst_tests::fleet_handoff_drain:: '
          'dst_tests::fleet_handoff_holds:: dst_tests::topology_colocation_shield:: '
          'dst_tests::topology_arrival::'),
    # A split in the fleet's own rise (L14 fix 2', S4 §10.1 rule 1 as amended): its rules (a) to (e)
    # are unit tests per edge, the gate's exemption the policy's, the route's the rise DST.
    owner('fleet_rise', 'src/fleet/rise.rs', 'fleet::rise:: topology::policy::rise_tests dst_tests::topology_rise::'),
    # Its own unit tests (topology::recover::merge::tests, push 4's fix: every claimant witness,
    # the roll forward's act and the publish) beside the recovery table and the two claimant DSTs.
    owner('topology_recover_merge', 'src/topology/recover/merge.rs', 'topology::recover::merge::tests:: topology::merge::tests:: dst_tests::merge_k::a_lapsed dst_tests::merge_k::a_merge_claimant'),
    owner('sharddir_unwind', 'src/sharddir/unwind.rs', 'sharddir::'),
    owner('sharddir_holdoff', 'src/sharddir/holdoff.rs', 'dst_tests::fleet_handoff:: dst_tests::fleet_handoff_cases:: ' 'sharddir::'),
    owner('sharddir_open_at', 'src/sharddir/open_at.rs', 'sharddir:: shard_directory:: shard::open_index:: topology::lineage::never_leaf::'),
    owner('sharddir_adoption', 'src/sharddir/adoption.rs', 'sharddir::'),
    owner('crypto', 'src/crypto.rs', 'crypto::'),
    owner('tail_ring', 'src/shard/tail_ring.rs', 'shard:: dst_tests::reads_ring::'),
    owner('tail_ring_tests', 'src/shard/tail_ring_tests.rs', 'shard:: dst_tests::reads_ring::'),
    owner('shard', 'src/shard.rs', 'shard::'),
    owner('shard_pump', 'src/shard/pump.rs',
          'shard::pump:: bootstrap::tests::write_tier:: '
          'dst_tests::durability_gather::the_gather_window_waits_for_ack_dispatch '
          'dst_tests::durability_gather::commits_during_a_flush_do_not_extend_its_barrier '
          'dst_tests::durability_gather::a_busy_next_generation_skips_the_gather_window'),
    owner('billing_stored_meta', 'src/billing/stored_meta.rs', 'billing::stored_meta:: golden_tests::billing:: shard::billing_read_tests::'),
    owner('shard_rows', 'src/shard/rows.rs', 'shard:: golden_tests:: native_queue'),
    owner('shard_handle_load', 'src/shard/handle_load.rs', 'shard:: native_queue dst_tests::history_recovery::'),
    owner('shard_seal', 'src/shard/seal.rs',
          'shard::seal:: dst_tests::idle_release:: '
          'shard::open_index::tests::an_engine_names_its_objects_with_its_logs_home'),
    owner('shard_seal_steps', 'src/shard/seal/steps.rs', 'shard::seal::'),
    owner('shard_seal_queue_cut', 'src/shard/seal/queue_cut.rs', 'shard::seal::queue_cut:: shard::native_queue_tests::'),
    owner('shard_seal_queue_skip', 'src/shard/seal/queue_skip.rs', 'shard::seal::queue_skip:: shard::seal::budget_tests:: shard::native_queue_tests::trim::'),
    owner('shard_seal_open', 'src/shard/seal/open.rs', 'shard::seal:: shard::billing_read_tests::'),
    owner('shard_seal_read', 'src/shard/seal/read.rs', 'dst_tests::read_reserve:: shard::seal::read_tests:: shard::seal::read::plan_tests:: shard::seal::runs::runs_tests:: shard::seal::fold_tests:: shard::seal::consolidate_tests:: dst_tests::reads_raw:: dst_tests::reads_applied:: shard::seal::gc_tests::'),
    owner('spill_directory_row', 'src/spill/directory/row.rs', 'spill::directory_tests:: shard::seal::'),
    owner('spill_crc32c', 'src/spill/crc32c.rs', 'spill::crc32c_tests:: spill::object_tests::'),
    owner('spill_directory', 'src/spill/directory.rs', 'spill::directory_tests:: shard::seal::read_tests::'),
    owner('spill_directory_split', 'src/spill/directory/split.rs', 'spill::directory_tests:: shard::seal::range_tests::'),
    owner('spill_estimate', 'src/spill/estimate.rs', 'spill::estimate_tests::'),
    owner('spill_metrics', 'src/spill/metrics.rs', 'spill::estimate_tests:: spill::attribution_tests:: shard::seal::tests::flushdrop shard::seal::trigger_tests::'),
    owner('spill_postings_catalog', 'src/spill/postings/catalog.rs', 'shard::seal::amplification_tests:: shard::seal::fold_tests:: shard::seal::gc_tests::'),
    owner('shard_seal_keyed', 'src/shard/seal/read/keyed.rs', 'shard::seal::amplification_tests:: shard::seal::read_tests:: shard::seal::fold_tests::'),
    owner('spill_postings_block', 'src/spill/postings/block.rs', 'spill::postings:: shard::seal::fold::merge_tests:: shard::seal::amplification_tests::'),
    owner('seal_fold_postings', 'src/shard/seal/fold/postings.rs', 'shard::seal::fold::merge_tests:: shard::seal::fold_tests:: shard::seal::amplification_tests::'),
    owner('spill_postings', 'src/spill/postings.rs', 'spill::directory_tests:: shard::seal::consolidate_tests:: shard::seal::gc_tests::'),
    owner('spill_postings_seed', 'src/spill/postings/seed.rs', 'spill::directory_tests:: shard::seal::amplification_tests::'),
    owner('spill_mod', 'src/spill/mod.rs', 'spill::'),
    owner('spill_object', 'src/spill/object.rs', 'spill::object_tests:: shard::seal::'),
    owner('spill_object_table', 'src/spill/object_table.rs', 'spill::object_table_tests:: shard::seal::gc::clean::'),
    owner('spill_pending', 'src/spill/pending.rs', 'spill::pending_tests:: shard::seal::'),
    owner('shard_seal_fold', 'src/shard/seal/fold.rs', 'shard::seal::fold::batch_tests:: shard::seal::fold_tests:: shard::seal::memory_tests:: shard::seal::consolidate_tests:: shard::seal::gc_tests:: shard::seal::gc:: shard::native_queue_tests::trim::'),
    owner('shard_seal_fold_merge', 'src/shard/seal/fold/merge.rs', 'shard::seal::fold::merge_tests:: shard::seal::fold_tests::merges shard::seal::fold_tests::tiling shard::seal::gc_tests:: shard::seal::gc:: dst_tests::reads_merged:: shard::native_queue_tests::trim::'),
    owner('shard_seal_runs', 'src/shard/seal/runs.rs', 'shard::seal::runs::runs_tests:: shard::seal::fold_tests:: shard::seal::consolidate_tests:: dst_tests::spill_scope::'),
    owner('shard_seal_consolidate', 'src/shard/seal/consolidate.rs', 'shard::seal::consolidate_tests:: shard::seal::consolidate:: shard::seal::gc_tests:: shard::native_queue_tests::trim::'),
    owner('shard_seal_gc_lineage', 'src/shard/seal/gc/lineage.rs', 'shard::seal::gc::lineage_tests::'),
    owner('shard_seal_gc_release', 'src/shard/seal/gc/release.rs', 'shard::seal::gc::release_tests:: shard::seal::gc_tests:: shard::seal::gc::sweep_tests::'),
    owner('shard_seal_gc', 'src/shard/seal/gc.rs',
          'shard::seal::gc_tests:: shard::seal::gc:: shard::seal::fold_tests::merges dst_tests::purge_lifecycle:: '
          'shard::open_index::tests::an_engine_names_its_objects_with_its_logs_home shard::native_queue_tests::trim::'),
    owner('shard_seal_gc_purge', 'src/shard/seal/gc/purge.rs', 'shard::seal::gc_tests:: shard::seal::gc:: dst_tests::purge_lifecycle:: shard::native_queue_tests::trim::'),
    owner('shard_seal_gc_sweep', 'src/shard/seal/gc/sweep.rs', 'shard::seal::gc_tests:: shard::seal::gc::'),
    owner('shard_seal_gc_clean', 'src/shard/seal/gc/clean.rs', 'shard::seal::gc::clean:: shard::seal::gc_tests:: dst_tests::reads_merged::'),
    # The shard log's SST filter: every head, every bound and every fallback is a unit test, the
    # reads it saves a test over a production-built SST.
    owner('keyspace_filter', 'src/keyspace/filter.rs', 'keyspace::filter::'),
    owner('keyspace_range', 'src/keyspace/range.rs', 'keyspace::range:: shard::seal::gc::clean::tests::a_child shard::seal::fold::merge_tests::a_childs'),
    owner('spill_lineage', 'src/spill/lineage.rs', 'spill::lineage:: shard::seal::gc::release_tests::'),
    owner('spill_gc', 'src/spill/gc.rs', 'spill::gc_tests:: spill::gc::recompute:: shard::seal::gc_tests:: shard::seal::gc::release_tests:: keyspace::tests::every_sentinel_key_is_pinned shard::native_queue_tests::trim::'),
    owner('spill_runindex', 'src/spill/runindex.rs', 'spill::runindex:: shard::seal::fold_tests::'),
    owner('spill_runindex_format', 'src/spill/runindex/format.rs', 'spill::runindex::format_tests:: shard::seal::fold_tests::'),
    owner('spill_runindex_tiling', 'src/spill/runindex/tiling.rs', 'spill::runindex::tiling_tests:: shard::seal::fold_tests::'),
    owner('spill_runindex_whole', 'src/spill/runindex/whole.rs', 'spill::runindex::format_tests:: shard::seal::fold_tests:: dst_tests::split_k::'),
    owner('spill_gc_recompute', 'src/spill/gc/recompute.rs', 'spill::gc::recompute topology::sentinel dst_tests::split_k::'),
    owner('keyspace_split_rules', 'src/keyspace/split_rules.rs', 'keyspace:: topology::sentinel dst_tests::split_k:: dst_tests::layout8_ranges::'),
    owner('spill_cache', 'src/spill/cache.rs', 'spill::cache_tests:: shard::seal::read_tests::only_a_whole_chunk_is_cached shard::seal::consolidate_tests::'),
    owner('spill_budget', 'src/spill/budget.rs', 'config::tests::layout6_index_and_read_budgets spill::cache_tests:: shard::seal::memory_tests:: shard::seal::fold_tests::'),
    owner('transaction_seal', 'src/shard/transaction/seal.rs', 'shard::seal:: shard::commit_plan::'),
    # The L0 watermark (edge #234): its marks, the tick, the shed and the
    # collector's yield, and the debug view that reports it; the split's settle line and the
    # L0 counts its phase line carries (F5 part 1b).
    owner('shard_l0_watermark', 'src/shard/layout/l0_watermark.rs',
          'shard::layout::l0_watermark:: dst_tests::l0_watermark:: '
          'native_queue_collection_yields_while_the_l0s_are_at_the_yield_mark '
          'bootstrap::tests::the_shard_logs_l0_line_reaches_the_l0_watermark '
          'dst_tests::split_compacting::a_split_of_a_compacting_parent_with_l0_room'),
    owner('http_maintenance_view', 'src/http/maintenance_view.rs',
          'dst_tests::l0_watermark:: dst_tests::admission_maintenance::'),
    owner('shard_queue_gauges', 'src/shard/layout/queue_gauges.rs', 'shard::layout::queue_gauges:: native_queue_tests::slices:: dst_tests::queue_overload::one_project'),
    owner('shard_queue_debt', 'src/shard/layout/queue_debt.rs', 'shard::layout::queue_debt:: native_queue_collector_tests:: shard::resident_tests::'),
    owner('shard_layout', 'src/shard/layout.rs', 'shard::billing_read_tests:: shard::bounded_outbox_tests:: dst_tests::billing_restart:: dst_tests::billing_usage:: shard::seal::gc_tests:: shard::seal::gc::root_tests:: shard::seal::stranded_tests::'),
    owner('shard_billing_ops', 'src/shard/billing_ops.rs', 'shard:: dst_tests::billing_walk_custody:: dst_tests::fleet_handoff_cases::a_month_final_the_giver_left_is_written_by_the_next_owner'),
    owner('bootstrap', 'src/bootstrap.rs', 'bootstrap::'),
    owner('bootstrap_allocator', 'src/bootstrap/allocator.rs', 'bootstrap::allocator:: bootstrap::service_runtime:: bootstrap::process_executor::'),
    owner('bootstrap_idle', 'src/bootstrap/idle.rs', 'bootstrap::idle:: dst_tests::idle_release::'),
    owner('bootstrap_rss', 'src/bootstrap/rss.rs', 'bootstrap::'),
    owner('bootstrap_s3_store', 'src/bootstrap/s3_store.rs', 'bootstrap::'),
    owner('bootstrap_service_runtime', 'src/bootstrap/service_runtime.rs', 'bootstrap::service_runtime::'),
    owner('bootstrap_tests', 'src/bootstrap/tests.rs', 'bootstrap::'),
    # A long-poll's parked wait, which holds its stream's waiter and not its handle.
    owner('read_wait', 'src/application/read_wait.rs',
          'application::read_wait:: dst_tests::parked_handles:: dst_tests::reads_applied:: dst_tests::read_memory_wakes:: '
          'dst_tests::read_memory::a_woken_long_poll dst_tests::read_application::'),
    owner('read_request', 'src/application/read_request.rs', 'application::read::request::tests:: dst_tests::read_application:: dst_tests::reads_applied:: dst_tests::reads_applied_history:: dst_tests::reads_history::a_fork_inside_an_unabsorbed_parent_page_reads_to_its_boundary dst_tests::read_memory::a_woken_long_poll dst_tests::read_memory_wakes:: dst_tests::reads_engine_closed:: dst_tests::fleet_handoff_reads::'),
    owner('http_serve', 'src/http/serve.rs', 'http::serve::'),
    owner('http_serve_drain', 'src/http/serve/drain.rs', 'http::serve::drain::'),
    owner('http_serve_http2_bounds', 'src/http/serve/http2_bounds.rs', 'http::serve::'),
    owner('http_read', 'src/http/read.rs', 'dst_tests::reads_raw:: dst_tests::reads_history:: dst_tests::read_application:: dst_tests::read_page_limits:: dst_tests::reads_applied_history:: dst_tests::sse_delivery:: dst_tests::reads_engine_closed::'),
    owner('http_telemetry_append', 'src/http/telemetry_append.rs', 'security_workload:: reserved_streams_append'),
    owner('http_forward', 'src/http/forward.rs', 'dst_tests::fleet_handoff:: dst_tests::fleet_handoff_cases:: dst_tests::fleet_handoff_paced:: ' 'http::forward:: dst_tests::forward_to_owner:: dst_tests::forward_hops:: dst_tests::seal_fence_relay:: dst_tests::livefeed_ownership:: dst_tests::fleet_handoff_reads::'),
    owner('queue_cleanup', 'src/shard/transaction/queue/cleanup.rs', 'shard::'),
    owner('transaction_append', 'src/shard/transaction/append.rs', 'shard::'),
    owner('record', 'src/shard/record.rs', 'shard::'),
    owner('record_pages', 'src/shard/record/pages.rs', 'shard::'),
    owner('lane_rows', 'src/shard/lane_rows.rs', 'shard::'),
    # Bounded lane memory (A1): pinned lanes, the lane cache and its seeds.
    owner('lane_cache', 'src/shard/lane_cache.rs',
          'shard::lane_rows::lane_cache:: dst_tests::segment_lanes:: dst_tests::producer_protocol::'),
    owner('maintenance_row', 'src/shard/maintenance_row.rs', 'shard::'),
    owner('shard_open_index', 'src/shard/open_index.rs',
          'shard::open_index:: shard::seal::lifecycle_tests:: dst_tests::layout8_ranges:: '
          'shard::billing_read_tests::the_usage_dirty_row shard::maintenance_tests:: '
          'dst_tests::billing_restart::'),
    owner('tasks_shutdown', 'src/tasks/shutdown.rs', 'tasks::'),
    owner('tasks_exits', 'src/tasks/exits.rs', 'tasks::'),
    owner('tasks_drain', 'src/tasks/drain.rs', 'tasks::'),
    owner('runtime', 'src/runtime.rs', 'runtime::'),
    owner('runtime_block_cache', 'src/runtime/block_cache.rs', 'runtime::block_cache:: dst_tests::idle_release::'),
    owner('runtime_telemetry', 'src/runtime/telemetry.rs', 'runtime::'),
    owner('product_cursor', 'src/product_cursor.rs', 'product_cursor::'),
    owner('product_cursor_regressions', 'src/product_cursor/regressions.rs', 'product_cursor::', 'harness-lib'),
    owner('quota_registry', 'src/quota.rs', 'quota::'),
    owner('quota_append_charge', 'src/quota/append_charge.rs', 'quota:: dst_tests::quota_stored_cap::'),
    owner('quota_pin', 'src/quota/pin.rs', 'quota::'),
    owner('quota_parked', 'src/quota/parked.rs', 'quota::parked:: dst_tests::parked_waits::a_projects_'
          ' dst_tests::shared_cell_capacity::empty_pulls_are_held dst_tests::shared_cell_capacity::a_parked_pull'
          ' dst_tests::fair_shed:: dst_tests::weighted_shares::'),
    owner('quota_pressure', 'src/quota/pressure.rs', 'quota::'),
    owner('quota_read_reservation', 'src/quota/read_reservation.rs', 'quota::read_reservation:: dst_tests::read_memory::a_project_at_its_memory_line'),
    # The stored figures admission reads (stored-cap B3) and the cap it
    # enforces through the append charge (B4).
    owner('quota_stored', 'src/quota/stored.rs',
          'quota::stored quota::append_charge dst_tests::quota_stored_cap::'),
    # The stream-count seed walk, once per project (the landing-4 review's L2).
    owner('quota_stream_seed', 'src/quota/stream_seed.rs',
          'quota::stream_seed:: dst_tests::quota_stream_seed::'),
    # The tracker's entries and size, CONTAINER_TRACKER_MAX at project
    # admission (tuning 3b); quota::tests holds the eviction churn test.
    owner('quota_tracker', 'src/quota/tracker.rs',
          'quota:: dst_tests::quota_tracker::'),
    owner('registry_cache', 'src/registry/cache.rs', 'registry::'),
    owner('registry_cache_retained', 'src/registry/cache/retained.rs', 'registry::cache::'),
    # The catalog page's byte bounds (phase B item B5); the owner decided the
    # row on 2026-10-12 (OWNER-DECISIONS-2 X1 (b)).
    owner('registry_catalog', 'src/registry/catalog.rs',
          'registry::catalog:: dst_tests::shared_cell_capacity::'),
    owner('commit_handoff', 'src/shard/commit_handoff.rs', 'shard::'),
    owner('commit_handoff_loom_tests', 'src/shard/commit_handoff/loom_tests.rs',
          'shard::commit_handoff::'),
    owner('commit_plan', 'src/shard/commit_plan.rs', 'shard::'),
    # Narrowed from `shard::` (the lead, under the owner's delegation of 2026-12-01): `shard::` ran past CI's
    # 90 s limit as each failing test waited out its bounded close wait on 4 threads. Its lifecycle unit
    # tests, the paced release's hook DST and three seal tests kill every mutant by assertion; the seal
    # tests are named exactly (a rename fails the driver's real-test check): the registry answers
    # `running` (62:9, 66:29, 66:37), readiness without a sealer (62:9), a dispatch failure (44:9, 73:9).
    owner('shard_lifecycle', 'src/shard/lifecycle.rs',
          'shard::task_lifecycle_tests:: '
          'shard::seal::lifecycle_tests::the_task_registry_answers_by_role_and_state '
          'shard::seal::lifecycle_tests::readiness_without_a_sealer_task_fails_at_once '
          'shard::seal::dispatch_tests::a_dispatch_that_leaves_a_durable_group_pending_retires_the_engine '
          'dst_tests::split_release_hold::'),
    owner('transaction_finalize', 'src/shard/transaction/finalize.rs', 'shard::'),
    owner('transaction_maintenance', 'src/shard/transaction/maintenance.rs', 'shard::'),
    owner('transaction_group', 'src/shard/transaction/mod.rs', 'shard:: dst_tests::split_barrier:: ' 'dst_tests::split_release_hold:: dst_tests::split_release_bound::'),
    owner('transaction_pace', 'src/shard/transaction/pace.rs',
          'shard::transaction::pace:: dst_tests::split_release_hold:: dst_tests::split_release_bound::'),
    owner('transaction_barrier', 'src/shard/transaction/barrier.rs', 'dst_tests::fleet_handoff:: dst_tests::fleet_handoff_cases:: ' 'dst_tests::split_barrier::'),
    owner('transaction_billing', 'src/shard/transaction/billing.rs', 'shard::'),
    owner('transaction_overlay', 'src/shard/transaction/overlay.rs', 'shard::'),
    owner('transaction_prepare', 'src/shard/transaction/prepare.rs', 'shard::'),
    owner('transaction_hot', 'src/shard/transaction/hot.rs', 'shard::resident_tests::'),
    # What each stream took between two beats: the counter's own units, and the beat's units over
    # a real engine. It feeds the beat's hot-entity share, which the policy DST pins (S5).
    owner('shard_resident_growth', 'src/shard/resident/growth.rs',
          'shard::resident::growth:: fleet::heartbeat::shard_load::'),
    # The most handles a shard held between two beats (the lead's ruling L3): its unit and the
    # beat's shard-load units (a real engine whose sweep empties it, read by the next beat).
    owner('shard_resident_peak', 'src/shard/resident/peak.rs',
          'shard::resident::peak:: fleet::heartbeat::shard_load::'),
    # Which handles are resident and which leave: its unit, and the loads, seals and rings that
    # hold a handle or bring one (the ring's own DST and the capacity DST).
    owner('shard_resident_evict', 'src/shard/resident/evict.rs',
          'shard::resident::evict:: shard::seal::lifecycle_tests::the_sealer_loop '
          'shard::seal::lifecycle_tests::a_load_overtaken dst_tests::history_recovery:: '
          'dst_tests::reads_ring:: fleet::heartbeat::shard_load::'),
    # What parked readers wait on, whether or not the stream's handle is resident: its unit, and
    # reads that a durable and an applied group wake.
    owner('shard_waiters', 'src/shard/waiters.rs',
          'shard::waiters:: dst_tests::parked_handles:: dst_tests::reads_ring:: '
          'dst_tests::reads_applied::'),
    owner('shard_resident', 'src/shard/resident.rs',
          'shard:: dst_tests::topology_policy::one_stream_carrying'),
    owner('transaction_publish', 'src/shard/transaction/publish.rs', 'shard::'),
    owner('queue_config', 'src/shard/transaction/queue/config.rs', 'shard::'),
    owner('queue_load', 'src/shard/transaction/queue/load.rs', 'shard::'),
    owner('queue_dispatch', 'src/shard/transaction/queue/mod.rs', 'shard::'),
    owner('queue_receive', 'src/shard/transaction/queue/receive.rs', 'shard::'),
    owner('queue_settle', 'src/shard/transaction/queue/settle.rs', 'shard::'),
    owner('commit_op', 'src/shard/commit_op.rs', 'shard::'),
    owner('queue_maintenance', 'src/shard/queue_maintenance.rs', 'native_queue'),
    owner('nq_submit', 'src/shard/native_queue_submit.rs', 'native_queue queue_overload::'),
    owner('nq_prepare', 'src/shard/native_queue_submit/prepare.rs', 'native_queue queue_product:: queue_overload::'),
    owner('nq_admin', 'src/shard/transaction/native_queue/admin.rs', 'native_queue'),
    owner('nq_claim', 'src/shard/transaction/native_queue/claim.rs', 'native_queue'),
    owner('nq_deliveries', 'src/shard/transaction/native_queue/deliveries.rs', 'native_queue'),
    owner('nq_dispatch', 'src/shard/transaction/native_queue/mod.rs', 'native_queue'),
    owner('nq_gauges', 'src/shard/transaction/native_queue/gauges.rs', 'native_queue dst_tests::queue_overload::one_project'),
    owner('nq_hints', 'src/shard/transaction/native_queue/hints.rs', 'native_queue_tests::hints:: native_queue_tests::sealed::'),
    owner('nq_lane', 'src/shard/transaction/native_queue/lane.rs', 'native_queue'),
    owner('nq_range', 'src/native_queue/range.rs', 'native_queue'),
    owner('nq_hint_codec', 'src/native_queue/hints.rs', 'native_queue::hints:: native_queue_tests::hints::'),
    owner('nq_intervals', 'src/native_queue/intervals.rs', 'native_queue::intervals:: native_queue_tests::trim::'),
    owner('shard_seal_gc_trim', 'src/shard/seal/gc/trim.rs', 'native_queue_tests::trim:: native_queue_tests::hints::'),
    owner('nq_send', 'src/shard/transaction/native_queue/send.rs', 'native_queue'),
    owner('nq_settle', 'src/shard/transaction/native_queue/settle.rs', 'native_queue'),
    owner('nq_stage', 'src/shard/transaction/native_queue/stage.rs', 'native_queue'),
    owner('nq_sweep', 'src/shard/transaction/native_queue/sweep.rs', 'native_queue'),
    owner('nq_warm', 'src/shard/transaction/native_queue/warm.rs', 'native_queue'),
    owner('transaction_tests', 'src/shard/transaction_tests.rs', 'shard::'),
    owner('task_lifecycle_tests', 'src/shard/task_lifecycle_tests.rs', 'shard::'),
    owner('record_scan_tests', 'src/shard/record_scan_tests.rs', 'shard::'),
    owner('read_budget_tests', 'src/shard/read_budget_tests.rs', 'shard::'),
    owner('retirement_tests', 'src/shard/retirement_tests.rs', 'shard::'),
    owner('queue_codec_tests', 'src/shard/queue_codec_tests.rs', 'shard::'),
    owner('durability_frontier_tests', 'src/shard/durability_frontier_tests.rs', 'shard::'),
    owner('read_budget', 'src/application/read_budget.rs', 'application::read'),
    owner('read_decode', 'src/application/read_decode.rs', 'dst_tests::read_reserve:: application::read'),
    owner('read_decode_tests', 'src/application/read_decode/tests.rs', 'application::read'),
    owner('read_decode_paging_tests', 'src/application/read_decode/paging_tests.rs', 'application::read'),
    owner('read_keyed', 'src/application/read_keyed.rs', 'application::read shard::seal::amplification_tests:: shard::seal::read_tests::'),
    owner('read_keys', 'src/application/read_keys.rs', 'application::read'),
    owner('read_remote', 'src/application/read_remote.rs', 'application::read dst_tests::read_application:: dst_tests::read_page_limits:: dst_tests::fleet_handoff_reads::'),
    owner('read_remote_tests', 'src/application/read_remote_tests.rs', 'application::read'),
    # A read over archived lineage (A7): which archived segments a read's
    # start reaches, and the views `read` and `scan` execute over.
    owner('read_lineage', 'src/application/read_lineage.rs',
          'application::read_lineage:: dst_tests::lineage_archive:: dst_tests::reads_product::'),
    owner('read_continuation', 'src/application/read_continuation.rs', 'application::read dst_tests::reads_applied_history::'),
    # execute_scan has no module tests: the frozen-scan rigs reach it (the
    # r06a page assembly, o2a's retained owners and the product scans).
    owner('read_scan', 'src/application/read_scan.rs',
          'application::read dst_tests::read_page_assembly:: '
          'dst_tests::read_subset_retention::o2a_frozen_scan dst_tests::reads_product::product_scan_ '
          'dst_tests::reads_engine_closed::'),
    owner('read_wire', 'src/application/read_wire.rs', 'application::read'),
    owner('read_wire_tests', 'src/application/read_wire_tests.rs', 'application::read'),
    owner('read_batch_tests', 'src/application/read_batch/tests.rs', 'application::read_batch::'),
    owner('crypto_decrypt', 'src/crypto/decrypt.rs', 'crypto::'),
    owner('crypto_decrypt_tests', 'src/crypto/decrypt/tests.rs', 'crypto::'),
    # The layout 5 page codec: one owner per production file, every
    # filter the module's own tests (round trips, admission, tampering,
    # golden vectors and properties).
    owner('crypto_page', 'src/crypto_page.rs', 'crypto_page::'),
    owner('crypto_page_body', 'src/crypto_page/body.rs', 'crypto_page::'),
    owner('crypto_page_header', 'src/crypto_page/header.rs', 'crypto_page::'),
    owner('crypto_page_open', 'src/crypto_page/open.rs', 'crypto_page::'),
    owner('crypto_page_seal', 'src/crypto_page/seal.rs', 'crypto_page::'),
    owner('crypto_page_varint', 'src/crypto_page/varint.rs', 'crypto_page::'),
    owner('fleet_outbox', 'src/fleet/outbox.rs', 'fleet::'),
    # The repository hands each runtime its standing; only the rigs read a
    # standing back through a published heartbeat.
    # The bearer's record is read through the repository (Addendum 154 (a)): the birth's unit
    # bears through it and judges the window through it again.
    owner('fleet_repository', 'src/fleet/repository.rs', 'fleet:: dst_tests::fleet_controller:: '
          'topology::split::birth::tests::a_merges_product_is_remembered_by_its_bearer_'),
    # Whom the tick reads and its revalidated copies: the module tests pin
    # each GET and listing, the rigs the passes that list only to discover.
    owner('fleet_members', 'src/fleet/repository/members.rs', 'fleet:: dst_tests::fleet_controller::'),
    # The drain's handoff is proven by the two-instance rigs.
    owner('fleet_drain', 'src/fleet/drain.rs', 'dst_tests::fleet_handoff:: dst_tests::fleet_handoff_cases:: ' 'fleet:: dst_tests::fleet_drain:: dst_tests::fleet_handoff_drain::'),
    # The drain marker's entries are module tests; the tick's reads of the
    # runtimes it names are the members tests, its write by a drain the rig.
    # C11, a departing member's successors: the units (the count, R1d, the last member, an older
    # document) and the drain DST that hands a leaf past a member beyond the count.
    owner('fleet_drain_successor', 'src/fleet/drain/successor.rs',
          'fleet::drain::successor:: '
          'dst_tests::fleet_handoff_drain::a_drain_hands_no_shard_to_a_member_beyond_the_count'),
    owner('fleet_drains', 'src/fleet/repository/drains.rs', 'fleet:: dst_tests::fleet_drain::'),
    owner('fleet_document_tests', 'src/fleet/repository/document_tests.rs', 'fleet::'),
    owner('fleet_planning', 'src/fleet/planning.rs', 'fleet::'),
    # The membership of record and its interim writer (§22 step 4, Addendum 14): its unit tests and
    # the record DSTs (a count rise and drop, an older document, a lost write answer), each ~10-20 s.
    owner('fleet_record', 'src/fleet/record.rs', 'fleet::record dst_tests::fleet_record:: dst_tests::fleet_join:: dst_tests::fleet_leave::'),
    # §22's join: its units, and the join DSTs (a scale-out, a waiting joiner, a restart in place).
    owner('fleet_join', 'src/fleet/join.rs', 'fleet::join:: dst_tests::fleet_join:: dst_tests::fleet_join_boot:: dst_tests::fleet_leave::'),
    # §22's leave (Addendum 41 B): the phase clock's units, the plan's release row, and the leave DSTs
    # (a scale-in, a leaver past its phase, a count that comes back mid-leave).
    owner('fleet_leave', 'src/fleet/leave.rs', 'fleet::leave:: fleet::join:: dst_tests::fleet_leave::'),
    # C14's evidence table and R1c's watch, and the removal of a member while alive.
    owner('fleet_dead', 'src/fleet/dead.rs', 'fleet::dead:: fleet::join:: dst_tests::fleet_leave:: dst_tests::fleet_join_boot::a_boot_stamped_and_killed_before_its_first_beat_is_removed_at_r1cs_bound'),
    # The publish rule and the in-flight window: the replay over the review's
    # trace, and the tick's wiring in the desired-count DSTs.
    owner('fleet_hysteresis', 'src/fleet/hysteresis.rs',
          'fleet::hysteresis:: dst_tests::fleet_controller::desired::'),
    # The tick's return-home and lag move: each test fails when its move is skipped, its mirror
    # is skipped, or the reservation and intent checks are dropped.
    # F6, a planned move hands off giver first: the runner, the hold and the overrides version
    # are reached through the handoff DSTs; the tags' decisions have their own unit tests. The
    # commit's bound and the back-off (Addendum 26) by fleet_handoff_bound and the back-off's units.
    # Count balance's premise at its commit (the lead's ruling L12 B): its DST.
    owner('fleet_handoff', 'src/fleet/handoff.rs', 'fleet::handoff:: dst_tests::fleet_handoff:: dst_tests::fleet_handoff_bound:: dst_tests::fleet_handoff_cases:: dst_tests::fleet_handoff_reads:: dst_tests::fleet_controller::count_balance::count_premise::'),
    owner('fleet_tags', 'src/fleet/tags.rs', 'fleet::tags:: dst_tests::fleet_handoff:: dst_tests::fleet_handoff_cases:: dst_tests::fleet_handoff_reads::'),
    owner('sharddir_drain', 'src/sharddir/drain.rs', 'dst_tests::fleet_handoff_drain:: sharddir::open_gate_tests::a_drain_'),
    owner('sharddir_leave', 'src/sharddir/leave.rs', 'sharddir::leave:: sharddir::open_gate_tests:: dst_tests::fleet_handoff_drain::'),
    owner('sharddir_handoff', 'src/sharddir/handoff.rs', 'sharddir::handoff:: shard::task_lifecycle_tests::a_retirement_because_ownership_moved_is_counted_as_a_tick_yield dst_tests::fleet_handoff:: dst_tests::fleet_handoff_cases:: dst_tests::fleet_handoff_drain:: dst_tests::fleet_handoff_paced::'),
    owner('shard_directory_handoff', 'src/shard_directory/handoff.rs', 'dst_tests::fleet_handoff:: dst_tests::fleet_handoff_cases:: dst_tests::fleet_handoff_drain:: dst_tests::fleet_handoff_paced:: dst_tests::parked_waits::writes_ dst_tests::fleet_leave::'),
    owner('shard_directory_retired', 'src/shard_directory/retired.rs', 'shard_directory::retired:: dst_tests::merge_retired_open::'),
    owner('shard_directory_routed', 'src/shard_directory/routed.rs', 'shard_directory::routed:: dst_tests::merge_retired_open:: topology::ops::tests:: dst_tests::merge_k::'),
    owner('fleet_moves', 'src/fleet/moves.rs',
          'dst_tests::fleet_handoff:: dst_tests::fleet_handoff_cases:: ' 'fleet::moves:: dst_tests::fleet_moves:: dst_tests::fleet_controller:: '
          'dst_tests::fleet_birth::exactly_one_child_returns_home_after_the_window '
          # A born entry's window on its bearer (Addendum 154 (a)).
          'dst_tests::fleet_bearer::a_child_leaves_its_bearer_ '
          'dst_tests::fleet_count_balance::return_home_counts_its_homes_reserved_shards '
          'dst_tests::fleet_topology::a_live_intents_source_is_never_the_lag_moves_shard '
          'dst_tests::topology_colocation::return_home_skips_a_live_intents_sources '
          'dst_tests::topology_colocation_shield:: '
          # C6(a)'s gate and C6(b)'s no-op (§22's join, Addendum 6).
          'dst_tests::fleet_join::a_leaf_named_by_an_entry_is_returned_only_by_its_holder '
          'dst_tests::fleet_join::a_split_childs_no_op_entry_then_a_scale_out_moves_nothing '
          # The pending join's holds and the receive line (Addenda 94, 95).
          'dst_tests::fleet_pending_join:: dst_tests::fleet_record::a_home_'),
    owner('fleet_count_balance', 'src/fleet/count_balance.rs',
          'dst_tests::fleet_handoff:: dst_tests::fleet_handoff_cases:: ' 'fleet::count_balance:: dst_tests::fleet_controller::count_balance:: '
          'dst_tests::fleet_bearer::a_born_override_pins_'),
    # A shard's arrival here and the mirror's share test (Addendum 148 §3): its units and the count
    # balance DSTs, the two returned-leaf ones among them.
    owner('fleet_count_balance_arrivals', 'src/fleet/count_balance/arrivals.rs',
          'fleet::count_balance:: dst_tests::fleet_controller::count_balance::'),
    # A born entry's window on its bearer (Addendum 154 (a)): its units, the bearer DSTs (one spreads
    # three born children by count balance) and the birth's units (a merge's product, a restart).
    owner('fleet_bearer', 'src/fleet/repository/bearer.rs',
          'fleet::repository::bearer:: dst_tests::fleet_bearer:: topology::split::birth '
          # When an entry is due in the return order (Addendum 157 (a)): the order's units.
          'fleet::moves::order::'),
    # The return order to one home over due entries only (Addenda 83 §1, 157), with no candidate the
    # tie rule holds (ruling L12): its units, the moves units (Addendum 83's), Addendum 157's DST
    # pin, Addendum 83's (two givers, one return) and the tie rule's order DST.
    owner('fleet_moves_order', 'src/fleet/moves/order.rs',
          'fleet::moves:: dst_tests::fleet_bearer::an_entry_inside_its_window_ '
          'dst_tests::fleet_record::the_returns_to_a_joiner_stop_at_its_share_ '
          'dst_tests::fleet_controller::count_balance::spread_returns::a_return_the_tie_rule_holds_'),
    # Count balance's pick by the share and by the spread (the lead's ruling L5, #236 amendment S1):
    # its units, the spread units, and the count balance DSTs (the spread's end to end among them).
    owner('fleet_count_balance_pick', 'src/fleet/count_balance/pick.rs',
          'fleet::count_balance:: dst_tests::fleet_controller::count_balance::'),
    # Return-home's spread hold (ruling L5) and its tie rule (ruling L12 C): its units, the 40k
    # settle's DST pin, the spread returns' DSTs and the join pin that stands at a tie.
    owner('fleet_moves_spread', 'src/fleet/moves/spread.rs',
          'fleet::moves::spread:: '
          'dst_tests::fleet_controller::count_balance::return_home_lands_no_leaf_where_it_opens_a_gap_of_two '
          'dst_tests::fleet_controller::count_balance::spread_returns:: '
          'dst_tests::fleet_record::a_join_pin_at_the_fair_share_stands_through_'),
    # Count balance's premise, re-checked at its commit (the lead's ruling L12 B): its units and DST.
    owner('fleet_count_balance_premise', 'src/fleet/count_balance/premise.rs',
          'fleet::count_balance::premise:: dst_tests::fleet_controller::count_balance::count_premise::'),
    # The planners' share inputs on their lines (Addendum 124).
    owner('fleet_count_balance_judged', 'src/fleet/count_balance/judged.rs', 'fleet::count_balance::judged::'),
    owner('fleet_share_line', 'src/fleet/share_line.rs', 'fleet::share_line:: fleet::moves::'),
    # A pending join's prospective ring and its hold's two clocks (Addenda 94 §2, 95).
    owner('fleet_pending', 'src/fleet/pending.rs',
          'fleet::pending:: dst_tests::fleet_pending_join:: '
          'dst_tests::fleet_controller::count_balance::a_pending_join_holds_the_count_move_for_join_phase_and_one_cooldown'),
    # The CAS over an in-memory fleet store (owner 2026-11-10: "Approve (1)+(2)"); the policy's
    # co-location DSTs pin it end to end.
    owner('fleet_colocate', 'src/fleet/colocate.rs', 'fleet::colocate::'),
    # Overrides that name no stored leaf, dropped by the writers that rewrite the document.
    owner('fleet_stale', 'src/fleet/stale.rs',
          'fleet::stale:: dst_tests::fleet_controller::count_balance::a_count_move_prunes'),
    owner('fleet_standing', 'src/fleet/standing.rs', 'dst_tests::fleet_handoff:: dst_tests::fleet_handoff_cases:: ' 'fleet:: dst_tests::fleet_topology:: dst_tests::fleet_handoff_drain:: dst_tests::fleet_leave:: ' 'dst_tests::fleet_record::the_returns_to_a_joiner_stop_at_its_share_whoever_holds_its_leaves'),
    # The beat loop and the tick's pressure reading are proven by the rigs.
    # The beat's open of a live intent's unopened sources is pinned by the fleet_topology DSTs that
    # call it directly. fleet_topology::the_fleet_tick_opens_no_override_whose_prefix_is_no_leaf
    # (each wait <= 10 s) is the sole killer of prune_stale_overrides' heartbeat.rs:349:5 (body
    # -> ()) and heartbeat.rs:354:23 (delete !).
    owner('fleet_heartbeat', 'src/fleet/heartbeat.rs',
          'fleet:: dst_tests::fleet_controller:: dst_tests::fleet_drain:: dst_tests::fleet_topology:: '
          'dst_tests::fleet_handoff_drain::a_signalled_drain_hands_every_shard_off_before_its_beat_withdraws_it '
          'dst_tests::fleet_join_boot::'),
    # Each shard's load in the beat: the rates and each engine's load are unit tests; the
    # busiest stream's measure from live tails is the hot-entity DST (30 s wait).
    owner('fleet_shard_load', 'src/fleet/heartbeat/shard_load.rs',
          'fleet::heartbeat::shard_load:: '
          'dst_tests::topology_policy::one_stream_carrying_a_shards_appends_holds_hot_entity'),
    owner('runtime_handoff', 'src/bootstrap/runtime_handoff.rs', 'bootstrap::'),
    owner('process_executor', 'src/bootstrap/process_executor.rs', 'bootstrap::'),
    owner('sharddir_health', 'src/sharddir/health.rs', 'sharddir::'),
    # The boot record's verdict, registration and wake are unit tests; the
    # yield across two runtimes over one store is the fence_yield DST (#179).
    owner('sharddir_supersede', 'src/sharddir/supersede.rs',
          'sharddir:: dst_tests::fence_yield::'),
    owner('sse_auth', 'src/sse/auth.rs', 'sse::'),
    owner('sse_registry', 'src/sse/registry.rs', 'sse::'),
    owner('sse_service', 'src/sse/service.rs', 'sse::'),
    owner('sse_session', 'src/sse/session.rs', 'sse:: dst_tests::sse_delivery:: dst_tests::livefeed_swap:: livefeed_engine_retired'),
    owner('sse_session_read_retry', 'src/sse/session/read_retry.rs', 'sse::session::tests:: dst_tests::sse_delivery::'),
    owner('sse_session_catch_up', 'src/sse/session/catch_up.rs', 'sse::session::tests:: dst_tests::sse_delivery::'),
    owner('sse_wire', 'src/sse/wire.rs', 'sse::'),
    # The assembly and the tick are proven by DST rigs, not by module tests:
    # `fleet::` alone ran zero tests against a mutated `start_configured`.
    owner('fleet', 'src/fleet.rs',
          'fleet:: dst_tests::fleet_controller:: dst_tests::fleet_drain:: dst_tests::runtime_isolation::'),
    owner('http', 'src/http.rs', 'http:: livefeed_engine_retired security_workload:: security_usage:: debug_store_reports_this_runtimes_shard_opens debug_surface_ dst_tests::billing_readiness:: dst_tests::billing_operation_counts::raw_'),
    owner('http_debug', 'src/http/debug.rs', 'debug_surface_'),
    # /health and /readyz: each unready reason through the real route.
    owner('http_readiness', 'src/http/readiness.rs',
          'dst_tests::billing_readiness:: dst_tests::fence_yield:: '
          'dst_tests::runtime_engine_lifecycle::r17a_each_required_engine_exit_changes_real_health_and_readyz '
          'dst_tests::shard_ownership::a_fleet_instance_is_unready_until_its_first_view'),
    owner('http_close_identity', 'src/http/close_identity.rs', 'http::close_identity:: dst_tests::seal_fencing:: dst_tests::seal_coordination:: dst_tests::security_seal::'),
    # A consumer's calls on a segment its home does not own, and the
    # internal append relay's receiver (A2, A3).
    owner('http_segment_consumer', 'src/http/internal_routes/segment_consumer.rs',
          'dst_tests::consumer_owners::'),
    owner('http_segment_append', 'src/http/internal_routes/segment_append.rs',
          'dst_tests::consumer_owners::a_dead_letter_copy application::append::relay::'),
    # The merge heat route (A5).
    owner('http_segment_heat', 'src/http/internal_routes/segment_heat.rs',
          'dst_tests::scaler_merge_probe::'),
    # The sealed-lanes peer read (A1).
    owner('http_segment_lanes', 'src/http/internal_routes/segment_lanes.rs',
          'dst_tests::segment_lanes::'),
    owner('http_internal_routes', 'src/http/internal_routes.rs', 'security_workload:: dst_tests::seal_convergence:: dst_tests::seal_fence_receiver:: dst_tests::fleet_handoff_reads:: dst_tests::read_peer_compatibility::'),
    # F1-a's relaying sender (82a14a8f); the owner approved the row on 2026-10-02.
    owner('lifecycle_fence_relay', 'src/application/lifecycle/fence_relay.rs', 'dst_tests::seal_fence_relay:: dst_tests::seal_convergence::'),
    # The denial journal, the other anonymous surface (phase B step 14(a));
    # the owner decided the row on 2026-10-12 (OWNER-DECISIONS-2 X1 (b)).
    owner('audit', 'src/audit.rs',
          'audit:: dst_tests::security_audit:: dst_tests::runtime_journals:: '
          'dst_tests::shared_cell_hostile::an_anonymous_denial_flood'),
    # The registry store work a served request pays for (phase B step
    # 14(b)); the owner decided the row on 2026-10-12 (OWNER-DECISIONS-2 X1 (b)).
    owner('store_timing', 'src/store_timing.rs',
          'store_timing:: dst_tests::shared_cell_hostile::a_create_pays_for_its_registry_writes'),
    # A pull's and a settle's delivery, the dead-letter handoff included
    # (phase B item B7); the owner decided the row on 2026-10-12
    # (OWNER-DECISIONS-2 X1 (b)).
    owner('consumer_delivery', 'src/application/consumer/delivery.rs',
          'application::consumer:: dst_tests::consumer_product:: dst_tests::consumer_dlq:: '
          'dst_tests::consumer_runs:: dst_tests::consumer_atomicity:: dst_tests::consumer_generations:: '
          'dst_tests::shared_cell_capacity::a_poisoning_settle_reads_only_what_its_project_can_hold '
          'dst_tests::shared_cell_capacity::empty_pulls_are_held dst_tests::shared_cell_capacity::a_parked_pull'),
    owner('sse_source', 'src/sse/source.rs', 'sse:: livefeed_engine_retired'),
    owner('sse_source_tests', 'src/sse/source/tests.rs', 'sse::'),
    owner('sse_source_spans', 'src/sse/source/spans.rs', 'sse::'),
    owner('sse_feed', 'src/sse/feed.rs', 'sse::'),
    owner('sse_feed_drive', 'src/sse/feed/drive.rs', 'sse::'),
    owner('sse_feed_retry_tests', 'src/sse/feed/tests/retry.rs', 'sse::'),
    owner('sse_feed_test_fixture', 'src/sse/feed/tests/fixture.rs', 'sse::'),
    owner('sse_feed_retention', 'src/sse/feed/retention.rs', 'sse::'),
    owner('sse_feed_test_support', 'src/sse/feed/test_support.rs', 'sse::'),
    owner('sse_budget', 'src/sse/budget.rs', 'sse::'),
    # The release campaign's owners (NEXT-WORK §9 step 2): the product surface,
    # the billing core, the usage rollup, the replaced-incarnation closure
    # debts and the append application had no row, so the per-push plan never
    # selected them. Each filter names the module's own tests and the DST
    # modules that pin the file; a module without tests of its own runs the
    # DSTs alone. `product::` also selects the consumer_product and
    # reads_product DSTs; `billing` is the whole billing surface, as for the
    # read accumulator and spool rows.
    # src/product/append_error.rs is the append's error table, moved out of
    # src/product.rs (no line headroom) and kept in this owner under the same
    # filters: the move changes no mutant's owner or tests, and product::tests
    # pins every row of the table.
    MutationOwner(
        'product',
        ('src/product.rs', 'src/product/append_error.rs'),
        ('product::', 'dst_tests::product_lifecycle::', 'dst_tests::product_descriptor_reads::',
         'dst_tests::security_operations::', 'dst_tests::security_routes::',
         'dst_tests::admission_memory::project_memory_pressure_throttles_new_appends_only',
         'dst_tests::queue_overload::a_queue_write_is_held_to_its_projects_memory_line',
         'dst_tests::l0_watermark::'),
    ),
    owner('product_usage', 'src/product/usage.rs',
          'dst_tests::security_usage:: dst_tests::billing_usage:: dst_tests::billing_attribution:: '
          'dst_tests::product_descriptor_reads::'),
    owner('product_seal_request', 'src/product/seal_request.rs',
          'dst_tests::seal_coordination:: dst_tests::security_seal:: dst_tests::seal_fencing:: '
          'dst_tests::seal_convergence::'),
    owner('product_operation', 'src/product/operation.rs',
          'dst_tests::security_operations:: dst_tests::security_routes:: product::operation:: '
          'dst_tests::write_gate_burst::every_route_that_enters_at_zero'),
    owner('product_append_body', 'src/product/append_body.rs',
          'product::tests:: dst_tests::append_application:: dst_tests::producer_protocol:: '
          'dst_tests::quota_enforcement::'),
    owner('product_consumer_pull', 'src/product/consumer_pull.rs',
          'dst_tests::consumer_product:: dst_tests::consumer_delete:: dst_tests::consumer_dlq:: '
          'dst_tests::quota_read_volume::'),
    owner('product_internal', 'src/product/internal.rs',
          'product::tests:: dst_tests::runtime_sweep:: dst_tests::read_peer_compatibility:: '
          'dst_tests::product_descriptor_reads::'),
    owner('product_read_cursor', 'src/product/read_cursor.rs',
          'dst_tests::reads_product:: dst_tests::reads_applied:: dst_tests::read_application:: '
          'dst_tests::security_lineage::'),
    owner('product_scan', 'src/product/scan.rs',
          'dst_tests::reads_product:: dst_tests::quota_read_volume:: '
          'dst_tests::product_descriptor_reads:: dst_tests::security_modes::'),
    owner('product_answers', 'src/product/answers.rs',
          'product::answers:: dst_tests::product_lifecycle:: dst_tests::consumer_product:: '
          'dst_tests::live_wait::'),
    owner('billing', 'src/billing.rs', 'billing'),
    # The storage clock left src/billing.rs (no line headroom) for its own
    # module; the row keeps it under mutation selection with billing's filter.
    owner('billing_storage_clock', 'src/billing/storage_clock.rs', 'billing'),
    # A read batch's bound and its emission as `_usage` records left
    # src/billing.rs (no line headroom); billing's filter selects its own
    # unit tests and the drain DSTs that drain oversized windows.
    owner('billing_read_records', 'src/billing/read_records.rs', 'billing'),
    owner('billing_replaced', 'src/billing/replaced.rs',
          'dst_tests::billing_closure_debts:: dst_tests::billing_closure_owners:: '
          'dst_tests::billing_walk_custody:: dst_tests::billing_controller::'),
    owner('billing_walk', 'src/billing/walk.rs',
          'dst_tests::billing_walk_custody:: dst_tests::billing_closure_owners:: dst_tests::runtime_sweep::'),
    owner('billing_telemetry_loop', 'src/billing/telemetry_loop.rs',
          'billing::sweep_custody:: billing::telemetry_loop:: dst_tests::billing_controller:: '
          'dst_tests::billing_readiness:: dst_tests::runtime_sweep:: dst_tests::fence_yield::'),
    # A superseded boot's read window: handed off at its stop, imported by
    # the spool's next holder (src/billing.rs has no line headroom).
    owner('billing_read_handoff', 'src/billing/read_handoff.rs', 'dst_tests::fence_yield::'),
    owner('rollup', 'src/rollup.rs',
          'rollup:: dst_tests::billing_usage:: dst_tests::billing_late_close:: dst_tests::security_usage::'),
    owner('rollup_page', 'src/rollup/page.rs',
          'rollup:: dst_tests::billing_late_close:: dst_tests::billing_usage::'),
    owner('rollup_close', 'src/rollup/close.rs',
          'rollup:: dst_tests::billing_controller:: dst_tests::billing_closure_debts:: '
          'dst_tests::billing_late_close::'),
    owner('rollup_reconciliation', 'src/rollup/reconciliation.rs',
          'rollup:: dst_tests::billing_attribution:: dst_tests::security_audit::'),
    owner('rollup_totals', 'src/rollup/totals.rs',
          'rollup:: dst_tests::billing_usage:: dst_tests::billing_attribution::'),
    owner('rollup_readiness', 'src/rollup/readiness.rs',
          'rollup:: dst_tests::billing_readiness::'),
    # The rollup's stored index (stored-cap B3).
    owner('rollup_stored_index', 'src/rollup/stored_index.rs',
          'rollup::stored_index dst_tests::quota_stored_cap::'),
    owner('registry_replaced', 'src/registry/replaced.rs',
          'dst_tests::billing_closure_debts:: dst_tests::billing_closure_owners:: '
          'dst_tests::billing_late_close:: dst_tests::fork_debt::'),
    owner('append', 'src/application/append.rs',
          'application::append:: dst_tests::append_application:: dst_tests::producer_protocol:: '
          'dst_tests::producer_handoff::'),
    owner('append_admission', 'src/application/append/admission.rs',
          'application::append:: dst_tests::append_application:: dst_tests::quota_enforcement::'),
    owner('append_close', 'src/application/append/close.rs',
          'application::append:: dst_tests::append_application:: dst_tests::seal_coordination:: '
          'dst_tests::seal_fencing:: dst_tests::seal_convergence::'),
    owner('append_content', 'src/application/append/content.rs',
          'application::append:: dst_tests::append_application:: dst_tests::producer_protocol::'),
    owner('append_contract', 'src/application/append/contract.rs',
          'application::append:: dst_tests::append_application:: dst_tests::producer_protocol:: '
          'dst_tests::producer_handoff:: dst_tests::split_barrier::'),
    owner('append_route', 'src/application/append/route.rs',
          'application::append:: dst_tests::append_application:: dst_tests::topology_lifecycle::'),
    owner('append_submit', 'src/application/append/submit.rs',
          'dst_tests::fleet_handoff:: dst_tests::fleet_handoff_cases:: ' 'application::append:: dst_tests::append_application:: dst_tests::durability_failures:: '
          'dst_tests::persistence_faults:: dst_tests::l0_watermark:: dst_tests::split_barrier::'),
    owner('append_predecessor', 'src/application/append/predecessor.rs',
          'application::append:: dst_tests::segment_lanes:: dst_tests::producer_protocol::'),
    owner('append_relay', 'src/application/append/relay.rs',
          'application::append::relay:: dst_tests::consumer_owners::'),
    owner('consumer_frontier', 'src/application/consumer/frontier.rs',
          'application::consumer::frontier:: dst_tests::consumer_owners::'),
    owner('consumer_walk', 'src/application/consumer/walk.rs',
          'dst_tests::consumer_owners:: dst_tests::consumer_product:: dst_tests::consumer_runs:: '
          'dst_tests::consumer_dlq::'),
    owner('application_lineage', 'src/application/lineage.rs',
          'application::lineage:: dst_tests::segment_lanes:: dst_tests::lineage_archive::'),
    owner('application_peer_call', 'src/application/peer_call.rs',
          'dst_tests::segment_lanes:: dst_tests::consumer_owners:: dst_tests::scaler_merge_probe::'),
    owner('registry_lineage_archive', 'src/registry/lineage_archive.rs',
          'registry::replaced::lineage_archive:: dst_tests::lineage_archive::'),
    owner('scaler_merge_probe', 'src/scaler3/merge_probe.rs',
          'scaler3::merge_probe:: scaler3::tests::merge:: dst_tests::scaler_merge_probe::'),
    owner('segmap_archive', 'src/segmap/archive.rs',
          'segmap::archive:: dst_tests::lineage_archive::'),
    # Production files under a critical prefix that the planner listed as
    # unregistered (NEXT-WORK §10): a push that changes one was refused.
    owner('read_range', 'src/application/read_range.rs',
          'application::read dst_tests::read_application:: dst_tests::read_page_limits:: '
          'dst_tests::read_subset_retention::'),
    owner('read_retention_probe', 'src/application/read_retention_probe.rs',
          'application::read_batch:: application::read_decode:: dst_tests::read_subset_retention:: '
          'dst_tests::read_peer_compatibility::'),
    owner('sse_mod', 'src/sse/mod.rs', 'sse::'),
    owner('tasks_signal', 'src/tasks/signal.rs', 'tasks::'),
    MutationOwner(
        'pilot-benchmark',
        ('src/bin/pilot/benchmark.rs', 'src/bin/pilot/benchmark/config.rs',
         'src/bin/pilot/benchmark/window.rs'),
        ('benchmark::',),
        'pilot-benchmark',
    ),
    MutationOwner(
        'pilot-generator',
        ('src/bin/pilot/generator.rs', 'src/bin/pilot/generator/membership.rs'),
        (),
        'pilot-generator',
    ),
)


def source_map(owners=OWNERS):
    result = {}
    names = set()
    for entry in owners:
        if entry.name in names:
            raise ValueError(f'duplicate mutation owner name: {entry.name}')
        if entry.target not in {'service-lib', 'harness-lib', 'pilot-benchmark', 'pilot-generator'}:
            raise ValueError(f'unknown mutation target for {entry.name}: {entry.target}')
        if not entry.sources or (entry.target != 'pilot-generator' and not entry.test_filters):
            raise ValueError(f'incomplete mutation owner: {entry.name}')
        names.add(entry.name)
        for path in entry.sources:
            if path in result:
                raise ValueError(f'duplicate mutation source: {path}')
            result[path] = entry
    return result


def declared_source_map(source):
    """Read the literal owner paths from a prior trusted table without running it."""
    tree = ast.parse(source)
    assignments = [
        node.value
        for node in tree.body
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == 'OWNERS' for target in node.targets)
    ]
    if len(assignments) != 1 or not isinstance(assignments[0], (ast.Tuple, ast.List)):
        raise ValueError('prior mutation owner table has no single literal OWNERS sequence')
    result = {}
    for row in assignments[0].elts:
        if not isinstance(row, ast.Call) or not isinstance(row.func, ast.Name):
            raise ValueError('prior mutation owner table contains an unsupported row')
        if row.func.id == 'owner' and len(row.args) >= 2:
            name = ast.literal_eval(row.args[0])
            sources = (ast.literal_eval(row.args[1]),)
        elif row.func.id == 'MutationOwner' and len(row.args) >= 2:
            name = ast.literal_eval(row.args[0])
            sources = tuple(ast.literal_eval(row.args[1]))
        else:
            raise ValueError('prior mutation owner table contains an unsupported constructor')
        if not isinstance(name, str) or not sources or not all(isinstance(path, str) for path in sources):
            raise ValueError('prior mutation owner table contains a non-literal identity')
        for path in sources:
            if path in result:
                raise ValueError(f'duplicate prior mutation source: {path}')
            result[path] = name
    return result


def resolve_sources(paths, owners=OWNERS):
    """Resolve every already-selected source exactly once."""
    by_source = source_map(owners)
    changed = tuple(sorted(set(paths)))
    unregistered = tuple(path for path in changed if path not in by_source)
    selected = {by_source[path] for path in changed if path in by_source}
    return MutationSelection(
        changed,
        tuple(entry for entry in owners if entry in selected),
        unregistered,
    )


def selection_for_owners(selected, owners=OWNERS):
    requested = set(selected)
    unknown = requested - set(owners)
    if unknown:
        raise ValueError(f'unknown mutation owner selection: {unknown}')
    ordered = tuple(entry for entry in owners if entry in requested)
    sources = tuple(sorted(path for entry in ordered for path in entry.sources))
    return MutationSelection(sources, ordered, ())


def validate_plan(plan, owners=OWNERS):
    """Validate the complete receipt and return its canonical owner objects.

    This runs before mutant discovery.  It both rejects unregistered sources
    and prevents schedule metadata or a stale consumer from narrowing the
    planner's resolved owner/source handoff.
    """
    resolved = resolve_sources(plan.get('mutation_source_files', ()), owners)
    expected = resolved.receipt()
    mismatches = []
    for field, value in expected.items():
        if plan.get(field) != value:
            mismatches.append(f'{field}: recorded={plan.get(field)!r}, resolved={value!r}')

    if plan.get('selection_kind') == 'scheduled-owner-rotation':
        slot = plan.get('schedule_slot')
        if type(slot) is not int:
            mismatches.append(f'schedule_slot: invalid {slot!r}')
        else:
            index, count, shares = scheduled_group(slot, owners=owners)
            recorded = (slot, plan.get('schedule_groups'))
            if recorded != (index, count):
                mismatches.append(
                    f'schedule_slot, schedule_groups: recorded={recorded!r}, '
                    f'expected={(index, count)!r}'
                )
            if plan.get('scheduled_owner_shares') != shares_receipt(shares):
                mismatches.append(
                    'scheduled_owner_shares: recorded='
                    f'{plan.get("scheduled_owner_shares")!r}, expected={shares_receipt(shares)!r}'
                )
            scheduled = selection_for_owners([share.owner for share in shares], owners)
            for field, value in scheduled.receipt().items():
                if plan.get(field) != value:
                    mismatches.append(
                        f'scheduled {field}: recorded={plan.get(field)!r}, expected={value!r}'
                    )
            if plan.get('scheduled_source_files') != list(scheduled.discovery_sources):
                mismatches.append(
                    'scheduled_source_files: recorded='
                    f'{plan.get("scheduled_source_files")!r}, '
                    f'expected={list(scheduled.discovery_sources)!r}'
                )
    if mismatches:
        raise ValueError('mutation selection receipt disagrees with canonical selection:\n'
                         + '\n'.join(mismatches))
    if resolved.unregistered_sources:
        raise ValueError(
            'register every changed critical mutation owner before verification:\n'
            + '\n'.join(resolved.unregistered_sources)
        )
    return resolved.owners


# Every owner's whole-scope mutant count, as the scheduled rotation lists it.
SIZES_PATH = Path(__file__).with_name('mutation-owner-sizes.json')
SIZES_COMMAND = 'python3 scripts/quality/mutation_driver.py --measure-sizes'

# The nightly rotation's cost model, in minutes on the slowest runner of
# rust-quality's `mutants` job. The job deals each owner's n mutants over
# SCHEDULE_JOBS runners round-robin, so runner 0 tests ceil(n / jobs) of them,
# and every runner with a share first builds and tests the owner's unmutated
# baseline. Measured on the scheduled run of 2026-10-10 (run 38022201458):
# a service-crate baseline took 293-734 s (435-734 s for the night's first),
# and the `shard` owner's 44-45 mutants a runner took 144-213 min, 3.1-4.7
# min a mutant, 3.9 on average, nearly all of it the rebuild; the slowest
# runner was 1.5x the fastest on the same work. Under the 6.0 and 2.5 of the
# runs of 2026-09-29 to 10-02, four of that night's runners took 276-349 min
# and four were cancelled at 360; the model now charges 7.5 and 5.0 (N6,
# decided by the lead under the owner's "you decide" of 2026-10-11). The
# harness crate's baseline is under 40 s and its mutants seconds. A group may
# hold 270 minutes, three quarters of the job's 360: the rest is the
# runner's setup, the night's first cold build and slower mutants. Eight
# runners of 360 min since the owner's decision of 2026-10-08 (four of 240
# before): the sizes measured on 2026-10-11 (7,307 mutants over 183 owners)
# deal the owners into 22 nights, 13 under the old costs.
SCHEDULE_JOBS = 8
SCHEDULE_CAP_MINUTES = 270.0
NIGHT_MINUTES = {'harness-lib': (1.0, 0.25)}  # target: (baseline, each mutant)
DEFAULT_NIGHT_MINUTES = (7.5, 5.1)


@dataclass(frozen=True)
class ScheduledShare:
    """One owner's work in a night: all its mutants, or for an owner too large
    for one night, part `part` of `parts` round-robin shares of them."""

    owner: MutationOwner
    part: int
    parts: int
    minutes: float


def owner_sizes(owners=OWNERS, path=SIZES_PATH):
    """The measured size of every owner; an unmeasured or retired one fails."""
    recorded = json.loads(Path(path).read_text())['owners']
    names = {entry.name for entry in owners}
    missing = sorted(names - set(recorded))
    stale = sorted(set(recorded) - names)
    invalid = sorted(name for name, count in recorded.items()
                     if type(count) is not int or count < 0)
    if missing or stale or invalid:
        raise ValueError(
            f'{Path(path).name} disagrees with the mutation owner table (missing {missing}, '
            f'stale {stale}, invalid {invalid}); re-measure with: {SIZES_COMMAND}'
        )
    return {entry.name: recorded[entry.name] for entry in owners}


@dataclass(frozen=True)
class CostModel:
    """Modeled minutes of an owner's share on one job: each job with a share
    builds and tests the owner's unmutated baseline, then its
    ceil(mutants / (parts * jobs)) mutants. `costs` is the (baseline, each
    mutant) of a target, `default` of every other."""

    jobs: int
    default: tuple[float, float]
    costs: tuple[tuple[str, tuple[float, float]], ...] = ()

    def minutes(self, entry, mutants, parts=1):
        if mutants == 0:
            return 0.0  # Only the listing runs; no baseline is built.
        baseline, each = dict(self.costs).get(entry.target, self.default)
        return baseline + math.ceil(mutants / (parts * self.jobs)) * each


# The nightly rotation: each owner's share over SCHEDULE_JOBS runners.
NIGHT_MODEL = CostModel(SCHEDULE_JOBS, DEFAULT_NIGHT_MINUTES, tuple(NIGHT_MINUTES.items()))


def night_minutes(entry, mutants, parts=1, jobs=SCHEDULE_JOBS):
    """Modeled minutes of one share of an owner on the night's slowest runner."""
    return CostModel(jobs, NIGHT_MODEL.default, NIGHT_MODEL.costs).minutes(entry, mutants, parts)


def owner_shares(entry, mutants, cap, model=NIGHT_MODEL):
    """The fewest equal parts whose job fits the cap."""
    for parts in range(1, max(mutants, 1) + 1):
        minutes = model.minutes(entry, mutants, parts)
        if minutes <= cap:
            return tuple(ScheduledShare(entry, part, parts, minutes) for part in range(parts))
    raise ValueError(f'{entry.name}: one mutant alone exceeds the {cap}-minute night')


def schedule_groups(owners=OWNERS, sizes=None, cap=SCHEDULE_CAP_MINUTES, model=NIGHT_MODEL):
    """Pack every owner's shares into groups that each fit the cap.

    Largest share first, each into the least-filled group (the lowest index on
    a tie) that holds no other part of the same owner; the group count starts
    at its lower bound and grows until every group fits. Inside a group the
    owners keep the table's order. The packing depends only on the table and
    the measured sizes, so every runner and the driver derive the same one."""
    sizes = owner_sizes(owners) if sizes is None else sizes
    rank = {entry.name: index for index, entry in enumerate(owners)}
    shares = [share for entry in owners
              for share in owner_shares(entry, sizes[entry.name], cap, model)]
    ordered = sorted(shares, key=lambda share: (-share.minutes, rank[share.owner.name], share.part))
    count = max(1, math.ceil(sum(share.minutes for share in shares) / cap),
                *(share.parts for share in shares))
    while True:
        groups = [[] for _ in range(count)]
        loads = [0.0] * count
        for share in ordered:
            index = min((index for index, group in enumerate(groups)
                         if all(other.owner != share.owner for other in group)),
                        key=lambda index: (loads[index], index))
            groups[index].append(share)
            loads[index] += share.minutes
        if max(loads) <= cap:
            break
        count += 1
    if not all(groups):
        raise ValueError('a scheduled mutation group has no owners')
    return tuple(tuple(sorted(group, key=lambda share: rank[share.owner.name]))
                 for group in groups)


def scheduled_group(slot, owners=OWNERS, sizes=None):
    """The UTC day's group: (its index, the number of groups, its shares)."""
    groups = schedule_groups(owners, sizes)
    index = slot % len(groups)
    return index, len(groups), groups[index]


def shares_receipt(shares):
    """The split owners of a group, as the plan records them: {name: [part, parts]}."""
    return {share.owner.name: [share.part, share.parts] for share in shares if share.parts > 1}


def validate_sources(root, owners=OWNERS):
    actual = {path: entry.name for path, entry in source_map(owners).items()}
    table = Path(root) / 'scripts/quality/mutation_owners.py'
    if owners is OWNERS and declared_source_map(table.read_text()) != actual:
        raise ValueError('literal mutation owner table disagrees with its runtime mapping')
    missing = [path for entry in owners for path in entry.sources if not (Path(root) / path).is_file()]
    if missing:
        raise ValueError('registered mutation source is missing; remove or rename its row explicitly:\n'
                         + '\n'.join(missing))

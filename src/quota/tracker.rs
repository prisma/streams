//! The project tracker (tuning item 3b): a first-seen project's entry, and
//! the most projects a registry tracks at once, `MAX_TRACKED_PROJECTS` until
//! the instance's `CONTAINER_TRACKER_MAX` sizes it at project admission
//! (`product::project_admission`). Every clone of a registry shares it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use super::{
    Bucket, MAX_TRACKED_PROJECTS, ProjectAdmission, QuotaRefusal, QuotaRegistry,
    REQUEST_BURST_FLOOR,
};
use crate::project_policy::ProjectQuotas;
use crate::tenant::ProjectId;

/// Minimum refilled share of a configured bucket's burst capacity for an
/// unpinned entry to be considered rate-debt-free during Pass-2 LRU eviction
/// (edge change #291).
const DEBT_FREE_SHARE: f64 = 0.80;

/// Token-bucket rates captured when a tracker entry is created so Pass-2 LRU
/// eviction can refill and check each bucket for active rate debt.
#[derive(Clone, Copy)]
pub(super) struct InitialRates {
    requests_per_sec: u64,
    append_bytes_per_sec: u64,
    append_records_per_sec: u64,
    read_bytes_per_sec: u64,
}

impl InitialRates {
    pub(super) fn from_quotas(q: &ProjectQuotas) -> Self {
        Self {
            requests_per_sec: q.requests_per_sec,
            append_bytes_per_sec: q.append_bytes_per_sec,
            append_records_per_sec: q.append_records_per_sec,
            read_bytes_per_sec: q.read_bytes_per_sec,
        }
    }
}

/// A registry's tracker size, shared by its clones.
#[derive(Clone)]
pub(super) struct TrackerCap(Arc<AtomicUsize>);

impl Default for TrackerCap {
    fn default() -> Self {
        Self(Arc::new(AtomicUsize::new(MAX_TRACKED_PROJECTS)))
    }
}

impl QuotaRegistry {
    /// A new entry for first-seen `project` in the tracker `tracked`, its
    /// buckets full at `now_ms`. A full tracker runs two passes before
    /// refusing (`QuotaRefusal::TrackerCapacity`, edge change #291):
    /// 1. Pass 1: evict entries past `IDLE_EVICT_MS` with no live holder.
    /// 2. Pass 2: if occupancy still exceeds `75%` of `cap` (leaving less than
    ///    `max(cap / 4, 1)` headroom), batch-evict the oldest unpinned,
    ///    unlatched, rate-debt-free entries down to `75%` in `O(N)` time.
    ///
    /// Projects never share buckets; if `cap` entries are simultaneously
    /// pinned by active work/pressure or rate-limit debt, newcomers still
    /// receive `503 container_tracker_capacity`.
    pub(super) fn track(
        &self,
        tracked: &mut HashMap<ProjectId, Arc<ProjectAdmission>>,
        project: &ProjectId,
        quotas: &ProjectQuotas,
        now_ms: i64,
    ) -> Result<Arc<ProjectAdmission>, QuotaRefusal> {
        let cap = self.tracker_cap();
        if tracked.len() >= cap {
            tracked.retain(|_, a| a.in_use(now_ms));
            evict_debt_free_lru(tracked, cap, now_ms);
            if tracked.len() >= cap {
                return Err(QuotaRefusal::TrackerCapacity);
            }
        }
        let admission = self.new_admission(quotas, now_ms);
        tracked.insert(project.clone(), admission.clone());
        Ok(admission)
    }

    /// The most projects this registry tracks at once.
    pub(super) fn tracker_cap(&self) -> usize {
        self.tracker.0.load(Ordering::Relaxed)
    }

    /// This registry, its tracker sized to `max` projects (a value past
    /// the address space is the address space). Entries over a smaller size
    /// stay until idle eviction removes them. Written only on a change, so
    /// the admissions that size it on every request share the line read-only.
    pub(crate) fn sized_to(&self, max: u64) -> &Self {
        let max = usize::try_from(max).unwrap_or(usize::MAX);
        if self.tracker_cap() != max {
            self.tracker.0.store(max, Ordering::Relaxed);
        }
        self
    }

    /// Evicts tracked projects that are no longer in use at `now_ms` (past
    /// `IDLE_EVICT_MS` with no live holder or active pressure), shrinking
    /// excess map capacity. Same safety rule as `track`: an in-use entry is
    /// never evicted. Returns the number evicted.
    pub(crate) fn sweep_idle(&self, now_ms: i64) -> usize {
        let Ok(mut tracked) = self.projects.lock() else {
            return 0;
        };
        let before = tracked.len();
        tracked.retain(|_, a| a.in_use(now_ms));
        tracked.shrink_to_fit();
        before - tracked.len()
    }
}

/// Evict up to `tracked.len() - target_len` oldest unpinned, unlatched,
/// debt-free entries so onboarding bursts stay `O(1)` amortized (`target_len =
/// cap - max(cap / 4, 1)`).
fn evict_debt_free_lru(
    tracked: &mut HashMap<ProjectId, Arc<ProjectAdmission>>,
    cap: usize,
    now_ms: i64,
) {
    let target_len = cap.saturating_sub((cap / 4).max(1));
    let want = tracked.len().saturating_sub(target_len);
    if want == 0 {
        return;
    }
    let mut eligible: Vec<(i64, ProjectId)> = tracked
        .iter()
        .filter(|(_, a)| evictable_under_pressure(a, now_ms))
        .map(|(id, a)| (a.last_seen_ms.load(Ordering::Relaxed), id.clone()))
        .collect();
    eligible.sort_unstable_by_key(|&(ts, _)| ts);
    eligible.truncate(want);
    for (_, id) in eligible {
        tracked.remove(&id);
    }
}

/// True iff `a` has no live holder (`QuotaGuard`, `StreamPressureBinding`,
/// `FeedPressureGuard`, etc.), no in-progress admission, no engaged memory
/// latch, and no active rate-limit debt across its five token buckets.
fn evictable_under_pressure(a: &Arc<ProjectAdmission>, now_ms: i64) -> bool {
    Arc::strong_count(a) == 1
        && !a.counters.active()
        && a.memory_latch.load(Ordering::Relaxed) == 0
        && !has_rate_debt(a, now_ms)
}

fn has_rate_debt(a: &ProjectAdmission, now_ms: i64) -> bool {
    let r = a.init_rates;
    bucket_in_debt(&a.bucket, r.requests_per_sec, REQUEST_BURST_FLOOR, now_ms)
        || bucket_in_debt(&a.append_bytes, r.append_bytes_per_sec, 0, now_ms)
        || bucket_in_debt(&a.append_records, r.append_records_per_sec, 0, now_ms)
        || bucket_in_debt(&a.read_bytes, r.read_bytes_per_sec, 0, now_ms)
        || bucket_in_debt(&a.store_ops, r.requests_per_sec, 0, now_ms)
}

fn bucket_in_debt(mutex: &Mutex<Bucket>, rate: u64, floor: u64, now_ms: i64) -> bool {
    let Ok(mut b) = mutex.lock() else {
        return true;
    };
    if rate == 0 {
        return b.level < 0.0;
    }
    b.refill(rate as f64, now_ms);
    b.level < DEBT_FREE_SHARE * rate.max(floor) as f64
}

#[cfg(test)]
mod tests {
    use super::{MAX_TRACKED_PROJECTS, QuotaRegistry};
    use crate::project_policy::ProjectQuotas;
    use crate::quota::{IDLE_EVICT_MS, QuotaRefusal};
    use crate::tenant::ProjectId;

    fn name(i: usize) -> ProjectId {
        ProjectId::new(&format!("p-{i}")).unwrap()
    }

    /// A registry tracks the default until sized, its clones share the
    /// size, and a tracker sized to 3 admits three projects and refuses a
    /// fourth while the three are in use.
    #[test]
    fn a_sized_tracker_refuses_the_project_past_its_size() {
        let registry = QuotaRegistry::default();
        assert_eq!(registry.tracker_cap(), MAX_TRACKED_PROJECTS);
        let clone = registry.clone();
        assert_eq!(registry.sized_to(3).tracker_cap(), 3);
        assert_eq!(clone.tracker_cap(), 3);
        let quotas = ProjectQuotas::default();
        let held: Vec<_> = (0..3)
            .map(|i| clone.admit(&name(i), &quotas, 1_000))
            .collect();
        assert!(held.iter().all(Result::is_ok));
        assert!(matches!(
            clone.admit(&name(3), &quotas, 1_000),
            Err(QuotaRefusal::TrackerCapacity)
        ));
        assert_eq!(clone.stats().0, 3);
        assert_eq!(registry.sized_to(4).tracker_cap(), 4);
        assert!(clone.admit(&name(3), &quotas, 1_000).is_ok());
        assert_eq!(clone.stats().0, 4);
    }

    #[test]
    fn sweep_idle_evicts_expired_entries_and_keeps_in_use_ones() {
        let registry = QuotaRegistry::default();
        let quotas = ProjectQuotas::default();
        let t0 = 10_000;
        let pinned = registry.admit(&name(0), &quotas, t0).unwrap();
        drop(registry.admit(&name(1), &quotas, t0).unwrap());
        drop(registry.admit(&name(2), &quotas, t0).unwrap());
        assert_eq!(registry.stats().0, 3);
        assert_eq!(
            registry.sweep_idle(t0 + IDLE_EVICT_MS - 1),
            0,
            "nothing evicted before IDLE_EVICT_MS"
        );
        assert_eq!(registry.stats().0, 3);
        assert_eq!(
            registry.sweep_idle(t0 + IDLE_EVICT_MS),
            2,
            "both idle entries evicted while pinned stays"
        );
        assert_eq!(registry.stats().0, 1);
        assert_eq!(registry.sweep_idle(t0 + IDLE_EVICT_MS), 0);
        drop(pinned);
        assert_eq!(registry.sweep_idle(t0 + IDLE_EVICT_MS), 1);
        assert_eq!(registry.stats().0, 0);
    }

    #[test]
    fn pass2_evicts_oldest_debt_free_entries_while_preserving_active_latched_and_indebted() {
        let registry = QuotaRegistry::default();
        registry.sized_to(8);
        let q = ProjectQuotas {
            requests_per_sec: 10,
            append_bytes_per_sec: 1_000,
            append_records_per_sec: 10,
            read_bytes_per_sec: 1_000,
            ..Default::default()
        };
        let t0 = 10_000;
        // 8 debt-free projects (1 request out of 50 burst = 98% full) at timestamps t0..t0+7.
        for i in 0..8 {
            drop(registry.admit(&name(i), &q, t0 + i as i64).unwrap());
        }
        assert_eq!(registry.stats().0, 8);
        // 9th project arrives well before IDLE_EVICT_MS: Pass-2 evicts 25% (2 oldest: p-0, p-1)
        // and inserts p-8, leaving 7 tracked (6 newest + newcomer).
        drop(registry.admit(&name(8), &q, t0 + 100).unwrap());
        assert_eq!(registry.stats().0, 7);
        assert!(
            registry.pressure_handle(&name(0)).is_none(),
            "oldest evicted"
        );
        assert!(
            registry.pressure_handle(&name(1)).is_none(),
            "second oldest evicted"
        );
        for i in 2..=8 {
            assert!(registry.pressure_handle(&name(i)).is_some(), "p-{i} kept");
        }

        // Burst onboarding: 10,000 sequential 1-request tenants on a 1,024-cap tracker
        // within 10 s admit 100% with zero TrackerCapacity refusals.
        let burst = QuotaRegistry::default();
        burst.sized_to(1_024);
        for i in 0..10_000 {
            drop(burst.admit(&name(i), &q, t0 + i as i64).unwrap());
        }
        assert!(burst.stats().0 <= 1_024);
        assert!(burst.stats().0 >= 768);
    }

    fn rated_quotas() -> ProjectQuotas {
        ProjectQuotas {
            requests_per_sec: 10,
            append_bytes_per_sec: 1_000,
            append_records_per_sec: 10,
            read_bytes_per_sec: 1_000,
            ..Default::default()
        }
    }

    #[test]
    fn pass2_pins_every_bucket_debt_boundary_and_refills_cleanly() {
        let q = rated_quotas();
        let t0 = 10_000;
        // 1. Request bucket exact 80% boundary: burst = max(10, 50) = 50 -> 80% = 40.0.
        // 10 requests leave 40.0 (debt-free -> evictable); 11 leave 39.0 (in debt -> pinned).
        let r = QuotaRegistry::default();
        r.sized_to(1);
        for _ in 0..10 {
            drop(r.admit(&name(0), &q, t0).unwrap());
        }
        drop(r.admit(&name(1), &q, t0).unwrap());
        assert!(r.pressure_handle(&name(0)).is_none(), "40.0 >= 80% evicts");

        let r = QuotaRegistry::default();
        r.sized_to(1);
        for _ in 0..11 {
            drop(r.admit(&name(0), &q, t0).unwrap());
        }
        assert!(matches!(
            r.admit(&name(1), &q, t0),
            Err(QuotaRefusal::TrackerCapacity)
        ));
        // After 100 ms at 10 req/s, level refills 39.0 -> 40.0 (80%): now evictable.
        drop(r.admit(&name(1), &q, t0 + 100).unwrap());
        assert!(
            r.pressure_handle(&name(0)).is_none(),
            "refilled to 80% evicts"
        );

        // 2. append_bytes bucket (< 80% of 1,000 -> pinned).
        let r = QuotaRegistry::default();
        r.sized_to(1);
        drop(r.admit(&name(0), &q, t0).unwrap());
        r.admit_append(&name(0), &q, 201, 1, t0).unwrap();
        assert!(matches!(
            r.admit(&name(1), &q, t0),
            Err(QuotaRefusal::TrackerCapacity)
        ));

        // 3. append_records bucket (< 80% of 10 -> pinned).
        let r = QuotaRegistry::default();
        r.sized_to(1);
        drop(r.admit(&name(0), &q, t0).unwrap());
        r.admit_append(&name(0), &q, 1, 3, t0).unwrap();
        assert!(matches!(
            r.admit(&name(1), &q, t0),
            Err(QuotaRefusal::TrackerCapacity)
        ));

        // 4. read_bytes bucket (< 80% of 1,000 -> pinned; also negative debt when rate == 0).
        let r = QuotaRegistry::default();
        r.sized_to(1);
        drop(r.admit(&name(0), &q, t0).unwrap());
        r.debit_read(&name(0), &q, 201, t0);
        assert!(matches!(
            r.admit(&name(1), &q, t0),
            Err(QuotaRefusal::TrackerCapacity)
        ));
        let r_unrated = QuotaRegistry::default();
        r_unrated.sized_to(1);
        let unrated = ProjectQuotas::default();
        drop(r_unrated.admit(&name(0), &unrated, t0).unwrap());
        r_unrated.debit_read(&name(0), &q, 1, t0);
        assert!(matches!(
            r_unrated.admit(&name(1), &unrated, t0),
            Err(QuotaRefusal::TrackerCapacity)
        ));

        // 5. store_ops bucket (< 80% of 10 -> pinned).
        let r = QuotaRegistry::default();
        r.sized_to(1);
        drop(r.admit(&name(0), &q, t0).unwrap());
        let share = r.park_share(&name(0), &q).unwrap();
        share.debit_store_ops(3, t0);
        drop(share);
        assert!(matches!(
            r.admit(&name(1), &q, t0),
            Err(QuotaRefusal::TrackerCapacity)
        ));
    }

    #[test]
    fn pass2_pins_latch_active_counter_strong_count_poison_and_zero_cap() {
        use std::sync::atomic::Ordering;
        let unrated = ProjectQuotas::default();
        let t0 = 10_000;

        // 1. memory_latch == 1 pins entry even with strong_count == 1 and zero debt.
        let r = QuotaRegistry::default();
        r.sized_to(1);
        drop(r.admit(&name(0), &unrated, t0).unwrap());
        r.pressure_handle(&name(0))
            .unwrap()
            .memory_latch
            .store(1, Ordering::Relaxed);
        assert!(matches!(
            r.admit(&name(1), &unrated, t0),
            Err(QuotaRefusal::TrackerCapacity)
        ));

        // 2. counters.active() pins entry even with strong_count == 1.
        let r = QuotaRegistry::default();
        r.sized_to(1);
        drop(r.admit(&name(0), &unrated, t0).unwrap());
        r.pressure_handle(&name(0)).unwrap().counters.pin();
        assert!(matches!(
            r.admit(&name(1), &unrated, t0),
            Err(QuotaRefusal::TrackerCapacity)
        ));

        // 3. Arc::strong_count > 1 (StreamPressureBinding) pins entry.
        let r = QuotaRegistry::default();
        r.sized_to(1);
        drop(r.admit(&name(0), &unrated, t0).unwrap());
        let _binding =
            crate::quota::StreamPressureBinding::bind(r.pressure_handle(&name(0)).unwrap(), 0);
        assert!(matches!(
            r.admit(&name(1), &unrated, t0),
            Err(QuotaRefusal::TrackerCapacity)
        ));

        // 4. Poisoned bucket fails closed (never evicted).
        let r = QuotaRegistry::default();
        r.sized_to(1);
        drop(r.admit(&name(0), &unrated, t0).unwrap());
        let h = r.pressure_handle(&name(0)).unwrap();
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _g = h.bucket.lock().unwrap();
                panic!("poison");
            }))
            .is_err()
        );
        drop(h);
        assert!(matches!(
            r.admit(&name(1), &unrated, t0),
            Err(QuotaRefusal::TrackerCapacity)
        ));

        // 5. cap == 0 refuses cleanly without panicking.
        let r = QuotaRegistry::default();
        r.sized_to(0);
        assert!(matches!(
            r.admit(&name(0), &unrated, t0),
            Err(QuotaRefusal::TrackerCapacity)
        ));

        // 6. Pass 1 + Pass 2 combined: when Pass 1 leaves occupancy > 75% (7 of 8),
        // Pass 2 tops off to 75% (6) before inserting the newcomer (7).
        let r = QuotaRegistry::default();
        r.sized_to(8);
        drop(r.admit(&name(0), &unrated, t0).unwrap());
        for i in 1..8 {
            drop(
                r.admit(&name(i), &unrated, t0 + IDLE_EVICT_MS + i as i64)
                    .unwrap(),
            );
        }
        drop(
            r.admit(&name(8), &unrated, t0 + IDLE_EVICT_MS + 100)
                .unwrap(),
        );
        assert_eq!(r.stats().0, 7);
        assert!(r.pressure_handle(&name(0)).is_none(), "expired in Pass 1");
        assert!(
            r.pressure_handle(&name(1)).is_none(),
            "oldest topped off in Pass 2"
        );
        assert!(r.pressure_handle(&name(2)).is_some());
    }
}

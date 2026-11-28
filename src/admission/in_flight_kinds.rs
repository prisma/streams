//! Requests in flight by kind (GATE-DECISION-s22-join-2026-11-20 Addendum 81): `append`, `read`,
//! `create` and `other`, each with the requests in flight now and the monotonic counts started and
//! finished, so a one-second sampler reads rates and peaks with no reset on read. A request's kind
//! is decided at the transport (`product::operation::kind_of`) and held by its in-flight ticket,
//! whose drop finishes it on every exit, a cancelled request's included; so the kinds' `now` sum to
//! the requests counted in flight (`AdmissionController::enter`). By kind only, not by what each
//! waits on: the pool, committer and store gauges bound the stages.

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use super::{AdmissionController, InflightTicket};

/// What a request in flight is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// A request that meets the write gate (`product::operation::meets_write_gate`, edge #272).
    Append,
    /// A read of records: a product read, scan or subscription, a raw GET or HEAD.
    Read,
    /// A stream's creation: a product collection PUT, a raw PUT.
    Create,
    /// Every other request.
    Other,
}

impl Kind {
    /// Every kind, in the order the report names them.
    pub(crate) const ALL: [Kind; 4] = [Kind::Append, Kind::Read, Kind::Create, Kind::Other];

    fn name(self) -> &'static str {
        match self {
            Kind::Append => "append",
            Kind::Read => "read",
            Kind::Create => "create",
            Kind::Other => "other",
        }
    }

    fn at(self) -> usize {
        match self {
            Kind::Append => 0,
            Kind::Read => 1,
            Kind::Create => 2,
            Kind::Other => 3,
        }
    }
}

/// One controller's counts by kind.
#[derive(Debug, Default)]
pub(crate) struct Kinds {
    now: [AtomicI64; 4],
    started: [AtomicU64; 4],
    finished: [AtomicU64; 4],
}

impl Kinds {
    fn start(&self, kind: Kind) {
        self.started[kind.at()].fetch_add(1, Ordering::Relaxed);
        self.now[kind.at()].fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn finish(&self, kind: Kind) {
        self.now[kind.at()].fetch_sub(1, Ordering::Relaxed);
        self.finished[kind.at()].fetch_add(1, Ordering::Relaxed);
    }

    /// `{<kind>: {now, started, finished}}` for every kind.
    pub(crate) fn json(&self) -> serde_json::Value {
        let by_kind = Kind::ALL.iter().map(|kind| {
            let at = kind.at();
            let counts = serde_json::json!({
                "now": self.now[at].load(Ordering::Relaxed),
                "started": self.started[at].load(Ordering::Relaxed),
                "finished": self.finished[at].load(Ordering::Relaxed),
            });
            (kind.name().to_string(), counts)
        });
        serde_json::Value::Object(by_kind.collect())
    }
}

impl AdmissionController {
    /// `enter`, for a request of `kind`: its kind starts before it is counted in flight, and its
    /// ticket finishes it when dropped.
    pub(crate) fn enter_as(&self, data_plane: bool, kind: Kind) -> InflightTicket {
        self.inner.kinds.start(kind);
        let mut ticket = self.enter(data_plane);
        ticket.kind = Some(kind);
        ticket
    }

    /// The requests in flight by kind (`/v1/debug/load`'s `in_flight`).
    pub(crate) fn in_flight_json(&self) -> serde_json::Value {
        self.inner.kinds.json()
    }
}

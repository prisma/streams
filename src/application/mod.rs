//! Application contracts shared by protocol adapters and background owners.
pub(crate) mod read;
pub(crate) mod read_remote;

pub(crate) mod topology;

pub(crate) mod lifecycle;

pub(crate) mod append;

pub(crate) mod creation;
pub(crate) mod request_work;

pub(crate) mod consumer;
pub(crate) mod consumer_remote;
pub(crate) mod peer_call;

pub(crate) mod names;

pub(crate) mod queues;

pub(crate) mod read_scan;

mod read_lineage;

pub(crate) mod lineage;

pub(crate) mod read_budget;
mod read_wait;
#[cfg(test)]
pub(crate) use read_wait::resumed_for_test;
mod read_wire;

pub(crate) mod read_keys;

#[cfg(test)]
pub(crate) mod read_retention_probe;

pub(crate) mod read_batch;
mod read_continuation;
mod read_decode;
mod read_keyed;
pub(crate) mod read_range;

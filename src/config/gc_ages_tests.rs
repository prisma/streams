//! The store GC's ages and boundary files every shard log runs with, pinned
//! to the values their written reasons assume (`EngineConfig`). The argument
//! that a superseded owner's GC pass cannot delete what a new owner wrote or
//! replays rests on them (GATE-DECISION-s22-join-2026-11-20 Addendum 155),
//! so none of them may come from the fork's defaults, which a fork bump can
//! move unseen.
use super::{CliArgs, MapEnvironment, ServerConfig};
use clap::Parser;
use std::time::Duration;

#[test]
fn a_shard_logs_gc_ages_are_the_ones_their_reasons_assume() {
    let source = include_str!("validation.rs");
    let at = source
        .find("pub(crate) fn shard_settings(")
        .expect("shard_settings is in validation.rs");
    let body = &source[at..at + source[at..].find("\n}\n").expect("its end")];
    for set in [
        "WAL_GC_MIN_AGE",
        "COMPACTIONS_GC_MIN_AGE",
        "COMPACTED_GC_MIN_AGE",
        "MANIFEST_GC_MIN_AGE",
        "GC_BOUNDARY_FILES",
    ] {
        assert!(
            body.contains(&format!("EngineConfig::{set}")),
            "shard_settings sets {set} itself, not the fork's default"
        );
    }
    let cli = CliArgs::parse_from(["streams-slate", "--s3-endpoint", "http://127.0.0.1:1"]);
    let config = ServerConfig::load(cli, &MapEnvironment::empty());
    let settings = super::validation::shard_settings(&config.cli, &config.engine);
    let gc = settings.garbage_collector_options.expect("GC is on");
    let age = |o: Option<slatedb::config::GarbageCollectorDirectoryOptions>| {
        o.expect("the directory is collected").min_age
    };
    assert_eq!(age(gc.wal_options), Duration::from_secs(60), "WAL");
    assert_eq!(
        age(gc.compactions_options),
        Duration::from_secs(120),
        "compactions"
    );
    assert_eq!(
        age(gc.compacted_options),
        Duration::from_secs(300),
        "compacted"
    );
    assert_eq!(
        age(gc.manifest_options),
        Duration::from_secs(300),
        "manifest"
    );
    assert!(gc.boundary_files_enabled, "boundary files");
}

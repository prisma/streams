//! Configuration-validation tests (PR 3.2.1: split beside their
//! subject; `use super::*` sees validation's private internals).

use super::*;

#[cfg(test)]
mod memprofile_tests {
    use clap::Parser;

    /// Structural: every production settings family hands its builder
    /// the ONE resolved worker profile — a family that regresses to
    /// `Settings::default().compactor_options` (history, R29) or
    /// `..Default::default()` (telemetry, R28) fails here.
    #[test]
    fn every_db_family_carries_the_resolved_compactor_profile() {
        let cfg = crate::config::ServerConfig::load(
            crate::config::CliArgs::parse_from([
                "streams-slate",
                "--s3-endpoint",
                "http://127.0.0.1:1",
            ]),
            &crate::config::MapEnvironment::empty(),
        );
        let cert = crate::config::profile::resolved_compactor_options(&cfg.engine)
            .worker
            .unwrap_or_default();
        for (family, co) in crate::config::profile::production_settings_families(&cfg) {
            let co = co.unwrap_or_else(|| panic!("{family}: compactor disabled"));
            let w = co.worker.unwrap_or_default();
            assert_eq!(w.max_subcompactions, cert.max_subcompactions, "{family}");
            assert_eq!(w.max_fetch_tasks, cert.max_fetch_tasks, "{family}");
            assert_eq!(w.bytes_to_fetch, cert.bytes_to_fetch, "{family}");
            assert_eq!(w.max_sst_size, cert.max_sst_size, "{family}");
            assert_eq!(
                w.max_concurrent_compactions, cert.max_concurrent_compactions,
                "{family}"
            );
        }
    }
}

#[cfg(test)]
mod config_validation_tests {
    use super::*;
    use clap::Parser;

    /// CHAOS-2: the shipped defaults must be openable. The old
    /// L0_SST_SIZE_BYTES default (32 MiB) exceeded the
    /// MAX_UNFLUSHED_BYTES default (16 MiB), so a bare `streams-slate`
    /// with no environment booted, reported `/health` ok, accepted
    /// stream creation, and then failed EVERY append with a 500 for as
    /// long as the process lived.
    /// SR3-1 (round-3 finding 1): the release posture carries NO
    /// permanent shared credential, validated GLOBALLY — the same
    /// rules whether or not fleet mode is on.
    #[test]
    fn release_posture_refuses_every_static_credential_shape() {
        let parse = |extra: &[&str]| {
            let mut v = vec!["streams-slate", "--s3-endpoint", "http://127.0.0.1:1"];
            v.extend_from_slice(extra);
            // try_parse_from: a parse error must FAIL THE TEST, not
            // process::exit(2) the whole suite binary.
            CliArgs::try_parse_from(v).expect("test args must parse")
        };
        // Workload + release + a coexisting static token: refused.
        let a = parse(&[
            "--fleet-auth-mode",
            "workload",
            "--workload-token-file",
            "/run/w.jwt",
            "--streams-auth-mode",
            "enforce",
            "--release-posture",
            "--fleet-internal-token",
            "legacy-token-0123456789",
        ]);
        assert!(
            validate_fleet_auth(&a, false, &mut Vec::new()).is_err(),
            "release+workload must refuse a coexisting static token"
        );
        // Static mode under release: refused even single-instance.
        let a = parse(&[
            "--fleet-auth-mode",
            "static",
            "--streams-auth-mode",
            "enforce",
            "--release-posture",
            "--fleet-internal-token",
            "legacy-token-0123456789",
        ]);
        assert!(
            validate_fleet_auth(&a, false, &mut Vec::new()).is_err(),
            "release posture must refuse static mode without fleet mode too"
        );
        // Release workload posture without enforce: refused.
        let a = parse(&[
            "--fleet-auth-mode",
            "workload",
            "--workload-token-file",
            "/run/w.jwt",
            "--release-posture",
        ]);
        assert!(
            validate_fleet_auth(&a, false, &mut Vec::new()).is_err(),
            "release posture requires STREAMS_AUTH_MODE=enforce"
        );
        // The clean release shape passes, single-instance AND fleet.
        let a = parse(&[
            "--fleet-auth-mode",
            "workload",
            "--workload-token-file",
            "/run/w.jwt",
            "--streams-auth-mode",
            "enforce",
            "--release-posture",
        ]);
        assert!(validate_fleet_auth(&a, false, &mut Vec::new()).is_ok());
        assert!(validate_fleet_auth(&a, true, &mut Vec::new()).is_ok());
        // Non-release migration coexistence stays allowed (boot only;
        // the runtime gate still refuses the static bearer in
        // workload mode).
        let a = parse(&[
            "--fleet-auth-mode",
            "workload",
            "--workload-token-file",
            "/run/w.jwt",
            "--fleet-internal-token",
            "legacy-token-0123456789",
        ]);
        assert!(validate_fleet_auth(&a, false, &mut Vec::new()).is_ok());
        // Static fleet mode off-release keeps its existing rules.
        let a = parse(&["--fleet-internal-token", "legacy-token-0123456789"]);
        assert!(validate_fleet_auth(&a, true, &mut Vec::new()).is_ok());
        let a = parse(&[]);
        assert!(
            validate_fleet_auth(&a, true, &mut Vec::new()).is_err(),
            "static fleet mode still requires the token"
        );
    }

    /// Round-11.6: the seal-publication delay is a certification
    /// instrument — armed without STREAMS_CERTIFICATION_MODE=1 it
    /// refuses boot; unset and malformed shapes behave predictably.
    #[test]
    fn cert_sealed_publish_delay_is_gated_on_certification_mode() {
        assert_eq!(cert_sealed_publish_delay_from(None, None).unwrap(), 0);
        assert_eq!(cert_sealed_publish_delay_from(Some("0"), None).unwrap(), 0);
        assert!(cert_sealed_publish_delay_from(Some("500"), None).is_err());
        assert!(cert_sealed_publish_delay_from(Some("500"), Some("0")).is_err());
        assert_eq!(
            cert_sealed_publish_delay_from(Some("500"), Some("1")).unwrap(),
            500
        );
        assert!(cert_sealed_publish_delay_from(Some("abc"), Some("1")).is_err());
    }

    /// Round-10 review: the release posture requires a per-record
    /// payload ceiling whose worst-case prepared SSE frame fits the
    /// feed ring.
    #[test]
    fn an_unset_project_allowance_follows_the_cell_at_half() {
        let cell = |bytes: u64| crate::config::SseConfig {
            feed_total_bytes: bytes,
            ..Default::default()
        };
        let refusal = |bytes: u64| {
            validate_record_ceiling(&cell(bytes), true, Some(131_072))
                .unwrap_err()
                .to_string()
        };
        validate_record_ceiling(&cell(64 * 1024 * 1024), true, Some(131_072)).unwrap();
        // Worst frame of a 131,072-byte record: 6 x 131,072 + 384 = 786,816.
        validate_record_ceiling(&cell(2 * 786_816), true, Some(131_072)).unwrap();
        assert!(refusal(2 * 786_816 - 2).contains("exceeds SSE_FEED_CONTAINER_BYTES=786815"));
        assert!(refusal(0).contains("SSE_FEED_CONTAINER_BYTES=0 admits shared subscribers"));
    }

    #[test]
    fn release_posture_requires_a_ring_consistent_record_ceiling() {
        let sse = crate::config::SseConfig::default();
        // Off-release: no ceiling required.
        assert!(validate_record_ceiling(&sse, false, None).is_ok());
        // Release without a ceiling: refused.
        assert!(validate_record_ceiling(&sse, true, None).is_err());
        // Round-10e: ZERO is the unlimited sentinel — refused.
        assert!(validate_record_ceiling(&sse, true, Some(0)).is_err());
        // Round-10e: an overflow-inducing ceiling is refused, not
        // wrapped.
        assert!(validate_record_ceiling(&sse, true, Some(usize::MAX)).is_err());
        // Release with a ceiling whose frame exceeds the ring: refused.
        let ring = crate::sse::budget::feed_ring_bytes(&sse);
        assert!(validate_record_ceiling(&sse, true, Some(ring)).is_err());
        // Release with a fitting ceiling: accepted (an eighth of the
        // ring leaves headroom under the 6x worst-case text framing).
        assert!(validate_record_ceiling(&sse, true, Some(ring / 8)).is_ok());
        // The bound covers the TRUE worst framing (round-10e): a
        // newline-heavy text payload (6 bytes of SSE output per input
        // byte), lossy invalid UTF-8 (3 bytes per byte), JSON and
        // binary all stay under worst_prepared_charge.
        let bound = |n: usize| crate::sse::feed::worst_prepared_charge(n).expect("plausible size");
        let text_desc = {
            let mut d = crate::sse::feed::tests::test_desc("wcase").to_persisted();
            d.content_type = "text/plain".into();
            crate::registry::StreamDesc::try_from(d).unwrap()
        };
        let newlines = vec![b'\n'; 1024];
        assert!(
            crate::sse::wire::sse_data_event(&text_desc, &newlines).len() <= bound(1024),
            "newline-heavy text must fit the worst-case bound"
        );
        let invalid = vec![0xFFu8; 1024];
        assert!(
            crate::sse::wire::sse_data_event(&text_desc, &invalid).len() <= bound(1024),
            "lossy invalid UTF-8 must fit the worst-case bound"
        );
        let bin_desc = {
            let mut d = crate::sse::feed::tests::test_desc("wcase2").to_persisted();
            d.content_type = "application/octet-stream".into();
            crate::registry::StreamDesc::try_from(d).unwrap()
        };
        assert!(crate::sse::wire::sse_data_event(&bin_desc, &invalid).len() <= bound(1024));
        let json_desc = crate::sse::feed::tests::test_desc("wcase3");
        assert!(
            crate::sse::wire::sse_data_event(&json_desc, &newlines).len() <= bound(1024),
            "json framing must fit the worst-case bound"
        );
    }

    #[test]
    fn shipped_defaults_are_a_valid_engine_configuration() {
        let args = CliArgs::parse_from(["streams-slate", "--s3-endpoint", "http://127.0.0.1:1"]);
        validate_engine_settings(
            "shard",
            &shard_settings(&args, &crate::config::EngineConfig::default()),
        )
        .expect("default shard settings must open");
    }

    /// Shard SSTs are written zstd-compressed, as the billing DB's are:
    /// package 4's A/B (PACK-S-MUX-0200) measured −3.1% per tenant-month at
    /// the confirmed basis, its codec CPU included.
    #[test]
    fn shard_ssts_are_zstd_compressed() {
        let args = CliArgs::parse_from(["streams-slate", "--s3-endpoint", "http://127.0.0.1:1"]);
        let settings = shard_settings(&args, &crate::config::EngineConfig::default());
        assert!(
            matches!(
                settings.compression_codec,
                Some(slatedb::config::CompressionCodec::Zstd)
            ),
            "shard SSTs must be zstd-compressed, got {:?}",
            settings.compression_codec
        );
    }

    fn configured(
        release: bool,
        profile: Option<&str>,
        feed: Option<&str>,
        cap: u64,
    ) -> Result<ConfiguredCapacity, String> {
        validate_configured_capacity(release, profile, feed, cap, &mut Vec::new())
    }

    /// A probe result: `0` = the platform reported no ceiling (`None`).
    fn limits(nofile_hard: u64) -> DescriptorLimits {
        DescriptorLimits {
            soft: None,
            hard: NonZeroU64::new(nofile_hard),
        }
    }

    fn resolved(cap: u64, release: bool, nofile_hard: u64) -> Result<u64, String> {
        let c = configured(release, None, None, cap)?;
        resolve_effective_capacity(c, limits(nofile_hard), &mut Vec::new())
            .map(|e| e.sse_max_connections)
    }

    /// PR 6-B: the capacity posture is UNFORGEABLE. A release capacity
    /// is a non-zero value by construction; resolution reads the posture
    /// from the value (no second boolean), so a development capacity —
    /// including the unlimited 0 — can never be resolved as release, and
    /// an absent ceiling under release is a typed notice, not a skip.
    #[test]
    fn capacity_posture_is_unforgeable() {
        assert!(matches!(
            configured(true, None, None, 10).unwrap(),
            ConfiguredCapacity::Release(n) if n.get() == 10
        ));
        assert!(matches!(
            configured(false, None, None, 0).unwrap(),
            ConfiguredCapacity::Development(0)
        ));
        // Development 0 stays unlimited whatever the ceiling.
        let mut notices = Vec::new();
        let e = resolve_effective_capacity(
            ConfiguredCapacity::Development(0),
            limits(4_096),
            &mut notices,
        )
        .unwrap();
        assert_eq!((e.sse_max_connections, e.configured), (0, 0));
        assert!(notices.is_empty(), "{notices:?}");
        // Release with no reported ceiling: the cap stands, LOUDLY.
        let mut notices = Vec::new();
        let e = resolve_effective_capacity(
            ConfiguredCapacity::Release(NonZeroU64::new(7).unwrap()),
            DescriptorLimits::default(),
            &mut notices,
        )
        .unwrap();
        assert_eq!((e.sse_max_connections, e.configured), (7, 7));
        assert!(
            matches!(
                notices.as_slice(),
                [ConfigNotice::DescriptorCeilingUnknown { configured: 7 }]
            ),
            "{notices:?}"
        );
        assert!(notices[0].is_warning());
        // The effective value always carries what it was resolved from.
        let c = configured(true, None, None, 10_000).unwrap();
        let e = resolve_effective_capacity(c, limits(4_096), &mut Vec::new()).unwrap();
        assert_eq!((e.sse_max_connections, e.configured), (3_072, 10_000));
    }

    /// The refusal of an oversized feed budget names the maximum and where
    /// it was certified, not the deleted hub's 16 MiB.
    #[test]
    fn an_oversized_feed_budget_is_refused_with_the_certified_maximum() {
        assert_eq!(
            configured(true, Some("compute-1g"), Some("134217728"), 10_000).unwrap_err(),
            "SSE_FEED_TOTAL_BYTES=134217728 exceeds the 67108864-byte release-safe maximum \
             for memory profile \"compute-1g\" (the largest retention a campaign certified \
             for it; docs/PERF-LIVEFEED.md)"
        );
    }

    /// Follow-up review finding 4 (red): the release-safe feed-budget
    /// maximum is PROFILE-specific: a class's ceiling is what a campaign
    /// certified on it (64 MiB on the 1-GiB class, round 12). PR 4.1:
    /// pure configured-capacity validation, no OS input in sight.
    #[test]
    fn hub_budget_maximum_is_profile_specific() {
        const THIRTY_TWO_MIB: &str = "33554432";
        // Round-12: the perf study certified 64 MiB on the 1-GiB class.
        configured(true, Some("compute-1g"), Some("67108864"), 10_000).unwrap();
        // Above the newly certified 64 MiB: still refused.
        assert!(
            configured(true, Some("compute-1g"), Some("134217728"), 10_000).is_err(),
            "the 1-GiB profile must refuse a feed budget above its certified 64 MiB"
        );
        // Unknown/default profile + release + 32 MiB: allowed.
        configured(true, None, Some(THIRTY_TWO_MIB), 10_000).unwrap();
        // Non-release: a NOTICE, not a refusal.
        let mut notices = Vec::new();
        validate_configured_capacity(
            false,
            Some("compute-1g"),
            Some("134217728"),
            10_000,
            &mut notices,
        )
        .unwrap();
        assert!(
            matches!(
                notices.as_slice(),
                [ConfigNotice::FeedBudgetAboveReleaseMax { .. }]
            ),
            "{notices:?}"
        );
        // The certified posture lands everywhere.
        configured(true, Some("compute-1g"), Some("16777216"), 10_000).unwrap();
    }

    /// Round-4 follow-up review, finding 1 (red): the runtime reads
    /// SSE_MAX_CONNECTIONS=0 as UNLIMITED, so neither the resolver's
    /// own clamp nor an explicit zero may ever produce it under the
    /// release posture. A degraded platform fails closed.
    #[test]
    fn release_capacity_never_turns_the_sse_gate_off() {
        // Explicit cap 0 + release posture: refused at VALIDATION.
        assert!(configured(true, None, None, 0).is_err());
        // Non-release cap 0 remains allowed and untouched.
        assert_eq!(resolved(0, false, 4_096).unwrap(), 0);
        // A degraded ceiling must not clamp DOWN to zero (=unlimited):
        // nofile_hard == FD_RESERVE refuses; below it refuses too.
        assert!(resolved(10_000, true, FD_RESERVE).is_err());
        assert!(resolved(10_000, true, FD_RESERVE - 1).is_err());
        // Non-release only notices.
        assert_eq!(resolved(10_000, false, FD_RESERVE).unwrap(), 10_000);
        // The first usable ceiling above the reserve clamps to it.
        assert_eq!(resolved(10_000, true, FD_RESERVE + 1).unwrap(), 1);
        // The observed Compute-class shape is unchanged.
        assert_eq!(resolved(10_000, true, 4_096).unwrap(), 3_072);
    }

    /// Round-4 review: release-posture capacity — the hub budget stays
    /// inside the field-certified envelope, a typo'd byte count never
    /// silently becomes the default, and the SSE connection cap clamps
    /// to what nofile_hard can carry. PR 4.1: the two phases are two
    /// functions; PR 6-B: an unknown ceiling is `None`, never a zero
    /// sentinel, and the posture travels inside the capacity value.
    #[test]
    fn release_capacity_validates_hub_budget_and_fd_ceiling() {
        assert!(configured(true, None, Some("134217728"), 10_000).is_err());
        assert!(configured(false, None, Some("134217728"), 10_000).is_ok());
        assert!(configured(true, None, Some("16777216"), 10_000).is_ok());
        assert!(configured(true, None, None, 10_000).is_ok());
        // A typo'd value must not silently become the default.
        assert!(configured(false, None, Some("16 MiB"), 10_000).is_err());
        // The Compute-class ceiling: hard 4,096 with a 1,024 reserve
        // clamps the configured 10k to 3,072 under the release posture —
        // and the clamp is a typed notice.
        let c = configured(true, None, None, 10_000).unwrap();
        let mut notices = Vec::new();
        let e = resolve_effective_capacity(c, limits(4_096), &mut notices).unwrap();
        assert_eq!(e.sse_max_connections, 3_072);
        assert!(matches!(
            notices.as_slice(),
            [ConfigNotice::SseCapClamped {
                effective: 3_072,
                ..
            }]
        ));
        // Outside the release posture the configured value stands.
        assert_eq!(resolved(10_000, false, 4_096).unwrap(), 10_000);
        // A generous ceiling leaves the cap alone; an unknown ceiling
        // (non-unix) resolves to the configured value.
        assert_eq!(resolved(10_000, true, u32::MAX as u64).unwrap(), 10_000);
        assert_eq!(resolved(10_000, true, 0).unwrap(), 10_000);
    }

    /// CHAOS-3: the body ceiling is a capacity knob that only lowers: it
    /// is never raisable above the protocol pin, and it has a floor.
    #[test]
    fn body_ceiling_only_lowers() {
        let pinned = crate::http::MAX_BODY_BYTES;
        assert!(
            validate_body_ceiling(pinned + 1).is_err(),
            "the protocol ceiling must not be raisable"
        );
        assert!(validate_body_ceiling(1024).is_err(), "floor holds");
        assert_eq!(
            crate::config::CliArgs::deterministic().max_request_body_bytes,
            pinned,
            "validation does not change independently constructed config"
        );
    }

    #[test]
    fn unflushed_at_or_below_l0_is_rejected_before_any_engine_opens() {
        let mut args =
            CliArgs::parse_from(["streams-slate", "--s3-endpoint", "http://127.0.0.1:1"]);
        args.l0_sst_size_bytes = 32 * 1024 * 1024;
        args.max_unflushed_bytes = 16 * 1024 * 1024;
        let err = validate_engine_settings(
            "shard",
            &shard_settings(&args, &crate::config::EngineConfig::default()),
        )
        .expect_err("l0 above unflushed must be refused at startup");
        let msg = format!("{err}");
        assert!(msg.contains("max_unflushed_bytes"), "unhelpful: {msg}");
        assert!(msg.contains("L0_SST_SIZE_BYTES"), "no remedy named: {msg}");

        // Equality is just as fatal as inversion — SlateDB requires a
        // strict inequality.
        args.max_unflushed_bytes = args.l0_sst_size_bytes;
        validate_engine_settings(
            "shard",
            &shard_settings(&args, &crate::config::EngineConfig::default()),
        )
        .expect_err("equal sizes must be refused too");
    }
}

#[cfg(test)]
mod validate_boundary_tests {
    //! The central-validator matrix (PR 3.2.1 review: helper tests do
    //! not prove the AGGREGATOR calls every required validation — these
    //! drive `ServerConfig::validate()` itself for every rejection
    //! category, plus the multi-error and default-valid cases).

    use crate::config::tests::shared_cell_profile;
    use crate::config::{CliArgs, MapEnvironment, ServerConfig};

    fn base() -> CliArgs {
        CliArgs::deterministic()
    }

    fn validate_with(
        mutate: impl FnOnce(&mut CliArgs),
        env: &[(&str, &str)],
    ) -> Result<super::ValidatedServerConfig, super::ConfigError> {
        let mut cli = base();
        mutate(&mut cli);
        ServerConfig::load(cli, &MapEnvironment::from(env.iter().copied())).validate()
    }

    fn rejects(mutate: impl FnOnce(&mut CliArgs), env: &[(&str, &str)], marker: &str) {
        let err = validate_with(mutate, env)
            .err()
            .unwrap_or_else(|| panic!("validate() must reject (marker {marker:?})"));
        let text = err.to_string();
        assert!(
            text.contains(marker),
            "rejection must name the problem: wanted {marker:?} in\n{text}"
        );
    }

    #[test]
    fn an_unset_subscription_cap_is_1200() {
        let v = validate_with(|_| {}, &[]).expect("the shipped defaults must validate");
        assert_eq!(
            v.configured_capacity,
            super::ConfiguredCapacity::Development(1_200)
        );
        let mut notices = Vec::new();
        let e = super::resolve_effective_capacity(
            super::ConfiguredCapacity::Release(std::num::NonZeroU64::new(1_200).unwrap()),
            super::DescriptorLimits {
                soft: None,
                hard: std::num::NonZeroU64::new(4_096),
            },
            &mut notices,
        )
        .unwrap();
        assert_eq!((e.sse_max_connections, e.configured), (1_200, 1_200));
        assert!(notices.is_empty(), "{notices:?}");
    }

    #[test]
    fn deterministic_default_configuration_is_valid() {
        let v = validate_with(|_| {}, &[]).expect("the shipped defaults must validate");
        assert_eq!(v.config().cli.project_id, "proj_local");
        assert_eq!(v.cell_id.as_str(), "local");
        assert_eq!(v.initial_shards.get(), 1, "standalone default");
    }

    #[test]
    fn validation_rejects_invalid_cell_id() {
        rejects(|c| c.cell_id = "bad cell!".into(), &[], "CELL_ID");
    }

    #[test]
    fn validation_rejects_non_power_of_two_initial_shards() {
        rejects(|c| c.initial_shards = Some(3), &[], "power of two");
        rejects(|c| c.initial_shards = Some(0), &[], "INITIAL_SHARDS");
    }

    /// The resolved initial shard count of a configuration, and every
    /// shard notice as (is a warning, its text).
    fn shards_and_notices(mutate: impl FnOnce(&mut CliArgs)) -> (usize, Vec<(bool, String)>) {
        let v = validate_with(mutate, &[]).expect("the configuration must validate");
        let notices = v
            .notices
            .iter()
            .map(|n| (n.is_warning(), n.to_string()))
            .filter(|(_, text)| text.starts_with("INITIAL_SHARDS="))
            .collect();
        (v.initial_shards.get(), notices)
    }

    /// A fleet configuration (`FLEET_PREFIX` set; fleet mode needs
    /// `FLEET_MAX` above 1) with `INITIAL_SHARDS` set or not.
    fn fleet_shards(fleet_max: u64, initial_shards: Option<usize>) -> (usize, Vec<(bool, String)>) {
        shards_and_notices(|c| {
            c.fleet_prefix = Some("fleet/".into());
            c.fleet_max = fleet_max;
            c.fleet_internal_token = Some("0123456789abcdef".into());
            c.initial_shards = initial_shards;
        })
    }

    /// Owner decision of 2026-10-07 (NEXT-WORK §14.4, "as few shards as
    /// possible"): every shard is its own WAL writer, so a fleet that does
    /// not set INITIAL_SHARDS starts the largest power of two at most
    /// FLEET_MAX, never more writers than servers, and is not warned.
    /// FLEET_MAX=1 is not fleet mode: one shard.
    #[test]
    fn the_fleet_mode_shard_default_is_the_largest_power_of_two_at_most_fleet_max() {
        let resolved = [1, 2, 3, 4, 5, 7, 8, 9, 4096].map(|m| {
            let (shards, notices) = fleet_shards(m, None);
            (m, shards, notices.len())
        });
        assert_eq!(
            resolved,
            [
                (1, 1, 0),
                (2, 2, 0),
                (3, 2, 0),
                (4, 4, 0),
                (5, 4, 0),
                (7, 4, 0),
                (8, 8, 0),
                (9, 8, 0),
                (4096, 4096, 0),
            ]
        );
    }

    /// The notice inverts with the default: a fleet that sets more shards
    /// than FLEET_MAX runs more WAL writers than servers and is warned
    /// with the default it would get; a count at most FLEET_MAX, however
    /// few, is not; a server out of fleet mode never is. The configured
    /// count is always the one that is used.
    #[test]
    fn an_initial_shard_count_above_fleet_max_warns_and_one_at_most_it_does_not() {
        let warn = |n: usize, m: u64, s: usize| {
            vec![(
                true,
                format!(
                    "INITIAL_SHARDS={n} > FLEET_MAX={m}: a fresh topology this fine runs \
                     more WAL writers than servers, and every busy writer pays its own WAL \
                     PUTs whatever it carries; use <= {s}, the largest power of two at most \
                     FLEET_MAX (the fleet default)"
                ),
            )]
        };
        let configured = [
            (4, 1),
            (4, 2),
            (4, 4),
            (4, 8),
            (4, 16),
            (5, 4),
            (5, 8),
            (3, 4),
        ];
        assert_eq!(
            configured.map(|(m, n)| (m, fleet_shards(m, Some(n)))),
            [
                (4, (1, vec![])),
                (4, (2, vec![])),
                (4, (4, vec![])),
                (4, (8, warn(8, 4, 4))),
                (4, (16, warn(16, 4, 4))),
                (5, (4, vec![])),
                (5, (8, warn(8, 5, 4))),
                (3, (4, warn(4, 3, 2))),
            ]
        );
        // Out of fleet mode: FLEET_MAX=1 with a prefix, and no prefix.
        assert_eq!(fleet_shards(1, Some(8)), (8, vec![]));
        assert_eq!(
            shards_and_notices(|c| c.initial_shards = Some(8)),
            (8, vec![])
        );
    }

    #[test]
    fn validation_rejects_invalid_body_limit() {
        rejects(
            |c| c.max_request_body_bytes = crate::protocol_pin::MAX_BODY_BYTES + 1,
            &[],
            "pinned protocol ceiling",
        );
        rejects(|c| c.max_request_body_bytes = 1024, &[], "floor");
    }

    #[test]
    fn validation_rejects_missing_required_billing_identity() {
        rejects(
            |c| {
                c.billing_mode = "required".into();
                c.usage_stream_key = Some("k".into());
            },
            &[],
            "local placeholders",
        );
        rejects(
            |c| c.billing_mode = "required".into(),
            &[],
            "USAGE_STREAM_KEY",
        );
    }

    /// Edge #253 part 2: usage records no account, so production billing
    /// needs its container (`CONTAINER_ID`) and cell, and no `ACCOUNT_ID`.
    #[test]
    fn required_billing_needs_no_account() {
        let checked = validate_with(
            |c| {
                c.billing_mode = "required".into();
                c.usage_stream_key = Some("k".into());
                c.project_id = "proj_real".into();
                c.cell_id = "cell-real".into();
            },
            &[],
        );
        assert!(
            checked.is_ok(),
            "{:?}",
            checked.err().map(|e| e.to_string())
        );
    }

    #[test]
    fn validation_rejects_invalid_project_id_and_reserved_tenant() {
        rejects(|c| c.project_id = "bad id!".into(), &[], "CONTAINER_ID");
    }

    #[test]
    fn validation_rejects_enforce_without_auth_files() {
        rejects(
            |c| {
                c.streams_auth_mode = "enforce".into();
                c.project_id = "proj_real".into();
            },
            &[],
            "STREAMS_AUTH_KEYS_FILE",
        );
    }

    #[test]
    fn validation_rejects_slow_auth_refresh_cadence() {
        rejects(
            |c| {
                c.streams_auth_mode = "shadow".into();
                c.project_id = "proj_real".into();
                c.streams_auth_keys_file = Some("/k".into());
                c.streams_auth_policy_file = Some("/p".into());
                c.streams_auth_grants_file = Some("/g".into());
                c.streams_auth_refresh_secs = 10_000_000;
            },
            &[],
            "STREAMS_AUTH_REFRESH_SECS",
        );
    }

    #[test]
    fn validation_rejects_starved_sweep_residency() {
        rejects(
            |_| {},
            &[("SWEEP_MAINT_RESIDENT", "0")],
            "SWEEP_MAINT_RESIDENT",
        );
    }

    /// Item 50 (owner decision, option (a)): enforce refuses a handle idle
    /// eviction of 0, which would keep every resident stream's binding, and
    /// so its project's tracker entry, until restart. Off mode admits no
    /// request through the tracker, so 0 stays valid there.
    #[test]
    fn validation_rejects_never_evicting_handles_under_enforce() {
        rejects(
            |c| {
                c.streams_auth_mode = "enforce".into();
                c.handle_idle_evict_secs = 0;
            },
            &[],
            "HANDLE_IDLE_EVICT_SECS=0 with STREAMS_AUTH_MODE=enforce",
        );
        validate_with(|c| c.handle_idle_evict_secs = 0, &[])
            .expect("off mode keeps HANDLE_IDLE_EVICT_SECS=0 valid");
    }

    #[test]
    fn validation_rejects_bad_cursor_key() {
        rejects(
            |c| c.streams_cursor_key = Some("!not-base64!".into()),
            &[],
            "STREAMS_CURSOR_KEY",
        );
        rejects(
            |c| c.streams_cursor_key = Some("c2hvcnQ=".into()),
            &[],
            "32 bytes",
        );
    }

    fn release(c: &mut CliArgs) {
        c.release_posture = true;
        c.streams_auth_mode = "enforce".into();
        c.project_id = "proj_real".into();
        c.streams_auth_keys_file = Some("/k".into());
        c.streams_auth_policy_file = Some("/p".into());
        c.streams_auth_grants_file = Some("/g".into());
        c.fleet_auth_mode = "workload".into();
        c.workload_token_file = Some("/w".into());
    }

    /// The release posture boots on the shipped record ceiling: its worst
    /// frame, 786,816 bytes, fits the 1 MiB ring.
    #[test]
    fn release_posture_boots_on_the_shipped_record_ceiling() {
        let v = validate_with(release, &[])
            .expect("the release posture must validate on the shipped ceiling");
        assert_eq!(v.config().cli.max_record_payload_bytes, Some(131_072));
    }

    /// No ceiling, absent or 0, is refused under the release posture.
    #[test]
    fn validation_rejects_release_posture_without_record_ceiling() {
        for (unlimited, marker) in [
            (None, "requires MAX_RECORD_PAYLOAD_BYTES"),
            (Some(0), "MAX_RECORD_PAYLOAD_BYTES=0 is unlimited"),
        ] {
            rejects(
                |c| {
                    release(c);
                    c.max_record_payload_bytes = unlimited;
                },
                &[],
                marker,
            );
        }
    }

    /// The release posture on a fleet-off cell that holds no static token
    /// and no workload token file (the single-server shared cell).
    fn release_without_fleet(c: &mut CliArgs) {
        release(c);
        c.fleet_auth_mode = "static".into();
        c.workload_token_file = None;
    }

    /// The posture refuses static fleet auth wherever it would bridge a
    /// shared credential: in fleet mode, or with a static token.
    #[test]
    fn validation_rejects_static_fleet_auth_under_release_posture() {
        let fleet = |c: &mut CliArgs| {
            release_without_fleet(c);
            c.fleet_prefix = Some("fleet/".into());
        };
        rejects(fleet, &[], "FLEET_AUTH_MODE=static");
        let token = |c: &mut CliArgs| {
            release_without_fleet(c);
            c.fleet_internal_token = Some("legacy-token-0123456789".into());
        };
        rejects(token, &[], "FLEET_AUTH_MODE=static");
    }

    /// Shared cells Q6 (b) (owner decision of 2026-10-08): the shared-cell
    /// profile carries the release posture, and its fleet-off server, with
    /// no static token and no workload token file, validates as deployed.
    #[test]
    fn the_shared_cell_profile_validates_under_the_release_posture() {
        let per_cell = [
            ("CELL_ID", "sc1"),
            (
                "USAGE_STREAM_KEY",
                "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
            ),
            ("AUTH_TOKEN", "placeholder-operator-bearer"),
            ("SLATE_S3_ENDPOINT", "http://127.0.0.1:9500"),
            ("PATH_PREFIX", "sc1/"),
            ("FEEDS_S3_ENDPOINT", "http://127.0.0.1:9500"),
            ("FEEDS_S3_BUCKET", "feeds"),
            ("FEEDS_S3_KEY", "cells/sc1/feeds-bundle.json"),
            ("FEEDS_S3_ACCESS_KEY_ID", "feeds-key"),
            ("FEEDS_S3_SECRET_ACCESS_KEY", "feeds-secret"),
        ];
        let mut deployed = shared_cell_profile(&per_cell);
        // The deployment's own identity, which the deploy also sets.
        deployed.cli.project_id = "proj_sc1_operator".into();
        let validated = deployed.validate().unwrap_or_else(|e| panic!("{e}"));
        let cli = &validated.config().cli;
        assert!(cli.release_posture);
        assert_eq!(cli.fleet_auth_mode, "static");
        assert_eq!(cli.fleet_prefix, None);
        assert_eq!(cli.workload_token_file, None);
        assert_eq!(cli.fleet_internal_token, None);
        assert_eq!(cli.project_share_k, 8);
        // No stored-bytes limit by default (edge change #244).
        assert_eq!(cli.project_stored_bytes_default, 0);
    }

    #[test]
    fn validation_rejects_cert_delay_without_certification_mode() {
        rejects(
            |_| {},
            &[("STREAMS_CERT_SEALED_PUBLISH_DELAY_MS", "500")],
            "STREAMS_CERTIFICATION_MODE",
        );
    }

    #[test]
    fn validation_rejects_uncertified_memory_profile() {
        rejects(
            |_| {},
            &[
                ("MEMPROFILE_CERT", "compute-1g"),
                ("COMPACT_MAX_SUBCOMPACTIONS", "4"),
            ],
            "MEMPROFILE_CERT",
        );
    }

    #[test]
    fn validation_rejects_engine_settings_slatedb_would_refuse() {
        rejects(
            |c| {
                c.l0_sst_size_bytes = 32 * 1024 * 1024;
                c.max_unflushed_bytes = 16 * 1024 * 1024;
            },
            &[],
            "max_unflushed_bytes",
        );
    }

    /// Every problem is collected — one boot attempt reports one
    /// complete list, not the first refusal.
    #[test]
    fn validation_collects_every_problem() {
        let err = validate_with(
            |c| {
                c.cell_id = "bad cell!".into();
                c.initial_shards = Some(3);
                c.max_request_body_bytes = 1024;
            },
            &[("SWEEP_MAINT_RESIDENT", "0")],
        )
        .err()
        .expect("must reject");
        let text = err.to_string();
        for marker in ["CELL_ID", "power of two", "floor", "SWEEP_MAINT_RESIDENT"] {
            assert!(text.contains(marker), "missing {marker:?} in\n{text}");
        }
    }

    /// Review item 53: hyper asserts an h1 read buffer of at least 8 KiB
    /// inside the serve loop, after bootstrap has opened engines and
    /// spawned loops; validation must refuse less before anything boots.
    #[test]
    fn validation_rejects_an_h1_buffer_below_hypers_floor() {
        // No name sets the buffer: a rig or a test builds the value.
        let with = |bytes: usize| {
            let mut config = ServerConfig::load(base(), &MapEnvironment::empty());
            config.http.h1_max_buf = bytes;
            config.validate().map(|_| ()).map_err(|e| e.to_string())
        };
        let refused = |bytes: usize| {
            Err(format!(
                "configuration invalid (1 problem(s)):\n  \
                 - the h1 read buffer of {bytes} bytes is below hyper's 8192-byte floor\n"
            ))
        };
        assert_eq!(
            [with(4096), with(8191), with(8192)],
            [refused(4096), refused(8191), Ok(())]
        );
    }

    /// Review item 25: a limit posture whose buckets cannot admit one unit,
    /// or whose knobs are not finite numbers, never boots.
    #[test]
    fn validation_rejects_a_limit_posture_that_can_never_admit() {
        rejects(|_| {}, &[("LIMIT_BURST_SECS", "0")], "LIMIT_BURST_SECS");
        rejects(|_| {}, &[("LIMIT_BURST_SECS", "NaN")], "LIMIT_BURST_SECS");
        rejects(
            |_| {},
            &[("LIMIT_RECS_PER_SEC", "NaN")],
            "LIMIT_RECS_PER_SEC",
        );
        rejects(
            |_| {},
            &[("LIMIT_BYTES_PER_SEC", "-1")],
            "LIMIT_BYTES_PER_SEC",
        );
        rejects(
            |_| {},
            &[("LIMIT_REQS_PER_SEC", "0.1")],
            "LIMIT_REQS_PER_SEC",
        );
    }
}

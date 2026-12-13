//! Loading: parse the environment ONCE into a [`ServerConfig`]
//! (WP-01 PR 3.1). `load()` = `with_knob_defaults()` + overlay, so the
//! no-environment configuration is provably the knob-default value.

use crate::config::cli::CliArgs;
use crate::config::environment::Environment;
use crate::config::model::ServerConfig;
use std::str::FromStr;
use std::time::Duration;

fn env_parse<T: FromStr>(env: &dyn Environment, k: &str) -> Option<T> {
    env.get(k).and_then(|v| v.parse().ok())
}

fn env_set<T: FromStr>(env: &dyn Environment, k: &str, dst: &mut T) {
    if let Some(v) = env_parse(env, k) {
        *dst = v;
    }
}

fn env_flag(env: &dyn Environment, k: &str) -> bool {
    env.get(k).as_deref() == Some("1")
}

impl ServerConfig {
    /// Parse `environment` once over the knob defaults. Called exactly
    /// once per process, at the composition root.
    pub fn load(cli: CliArgs, environment: &dyn Environment) -> Self {
        let mut cfg = Self::with_knob_defaults(cli);
        cfg.overlay_env(environment);
        cfg
    }

    fn overlay_env(&mut self, env: &dyn Environment) {
        self.overlay_storage(env);
        self.overlay_engine(env);
        self.overlay_shard_runtime(env);
        self.overlay_sse(env);
        self.overlay_http(env);
        self.overlay_billing_telemetry_rollup(env);
        self.overlay_fleet(env);
        self.overlay_scaler(env);
        self.overlay_admission_usage_limits(env);
        self.overlay_runtime_certification(env);
    }

    fn overlay_storage(&mut self, env: &dyn Environment) {
        let s = &mut self.storage;
        env_set(env, "POOL_IDLE_SECS", &mut s.pool_idle_secs);
        s.http2_only = env_flag(env, "STORE_HTTP2");
        env_set(
            env,
            "STORE_BULK_INFLIGHT_MAX_BYTES",
            &mut s.bulk_inflight_max_bytes,
        );
        // One env name feeds both the compactor's roll and the bulk gate's nominal GET weight.
        env_set(
            env,
            "COMPACT_MAX_SST_SIZE_BYTES",
            &mut s.bulk_nominal_get_bytes,
        );
        env_set(
            env,
            "COMPACT_MAX_SST_SIZE_BYTES",
            &mut self.engine.compact_max_sst_size,
        );
    }

    fn overlay_engine(&mut self, env: &dyn Environment) {
        // COMPACTOR_POLL_MS and COMPACTOR_MAX_CONCURRENT are clap-owned (with_knob_defaults).
        let e = &mut self.engine;
        env_set(
            env,
            "COMPACT_MAX_SUBCOMPACTIONS",
            &mut e.compact_max_subcompactions,
        );
        env_set(
            env,
            "COMPACT_MAX_FETCH_TASKS",
            &mut e.compact_max_fetch_tasks,
        );
        env_set(env, "COMPACT_BYTES_TO_FETCH", &mut e.compact_bytes_to_fetch);
        env_set(env, "SLATEDB_RT_THREADS", &mut e.slatedb_rt_threads);
    }

    fn overlay_shard_runtime(&mut self, env: &dyn Environment) {
        let s = &mut self.shard;
        if let Some(v) = env_parse::<u64>(env, "SHARD_OPEN_DEADLINE_MS") {
            s.open_deadline = Duration::from_millis(v);
        }
        env_set(env, "SHARD_OPEN_WAIT_MS", &mut s.open_wait_ms);
        env_set(
            env,
            "UNREADY_EXIT_AFTER_SECS",
            &mut s.unready_exit_after_secs,
        );
    }

    fn overlay_sse(&mut self, env: &dyn Environment) {
        if let Some(raw) = env.get("SSE_FEED_RING_BYTES") {
            self.sse.feed_ring_bytes = raw.trim().parse().unwrap_or_else(|_| {
                tracing::warn!(
                    "SSE_FEED_RING_BYTES={raw:?} does not parse as a byte count; \
                     using the 1 MiB default"
                );
                1024 * 1024
            });
        }
        self.sse.feed_total_bytes_raw = env.get("SSE_FEED_TOTAL_BYTES");
        if let Some(raw) = env.get("SSE_FEED_TOTAL_BYTES") {
            self.sse.feed_total_bytes = raw.trim().parse().unwrap_or_else(|_| {
                tracing::warn!(
                    "SSE_FEED_TOTAL_BYTES={raw:?} does not parse as a byte count; \
                     using the 64 MiB default"
                );
                64 * 1024 * 1024
            });
        }
        self.sse.feed_project_bytes_raw = env.get("SSE_FEED_CONTAINER_BYTES");
        if let Some(v) = env_parse::<u64>(env, "SSE_HEARTBEAT_MS").filter(|v| *v > 0) {
            self.sse.heartbeat_ms = v;
        }
    }

    fn overlay_http(&mut self, env: &dyn Environment) {
        self.http.debug_timing = env_flag(env, "STREAMS_DEBUG_TIMING");
        self.http.debug_exit = env_flag(env, "STREAMS_DEBUG_EXIT");
        if let Some(v) = env.get("APP_BINARY_SHA256") {
            self.http.binary_sha256 = v;
        }
        if let Some(v) = env_parse::<u64>(env, "SSE_H1_HEADER_TIMEOUT_MS").filter(|v| *v > 0) {
            self.http.h1_header_timeout = std::time::Duration::from_millis(v);
        }
    }

    fn overlay_billing_telemetry_rollup(&mut self, env: &dyn Environment) {
        // BILLING_MODE, ROLLUP and PATH_PREFIX are clap-owned (CliArgs).
        let b = &mut self.billing;
        env_set(env, "OUTBOX_SWEEP_SECS", &mut b.outbox_sweep_secs);
        env_set(env, "TELEMETRY_DRAIN_SECS", &mut b.telemetry_drain_secs);
        env_set(env, "METRICS_INTERVAL_SECS", &mut b.metrics_interval_secs);
        env_set(env, "MONTH_CLOSE_GRACE_MS", &mut b.month_close_grace_ms);
        env_set(env, "TELEMETRY_CACHE_BYTES", &mut b.telemetry_cache_bytes);
        env_set(env, "SWEEP_DISCOVERY_MAX", &mut b.sweep_discovery_max);
        // Stored RAW (0 is refused at boot; billing adapter floors at max(1)).
        env_set(env, "SWEEP_MAINT_RESIDENT", &mut b.sweep_maint_resident);
        env_set(env, "SWEEP_RESIDENT_QUANTUM", &mut b.sweep_resident_quantum);
        env_set(
            env,
            "ALERT_USAGE_OUTBOX_DIRTY",
            &mut b.alert_usage_outbox_dirty,
        );
    }

    fn overlay_fleet(&mut self, env: &dyn Environment) {
        let f = &mut self.fleet;
        f.allow_http_peers = env_flag(env, "FLEET_ALLOW_HTTP_PEERS");
        f.peer_domains_raw = env.get("FLEET_PEER_DOMAINS");
        env_set(env, "REBALANCE_LAG_SECS", &mut f.rebalance_lag_secs);
        env_set(
            env,
            "REBALANCE_MOVE_COOLDOWN_SECS",
            &mut f.rebalance_move_cooldown_secs,
        );
        if let Some(v) = env.get("SELF_URL") {
            f.self_url = v;
        }
        if let Some(v) = env_parse::<u64>(env, "FLEET_MIN") {
            f.fleet_min = v.max(1);
        }
        env_set(env, "REBALANCE_RETURN_SECS", &mut f.rebalance_return_secs);
    }

    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "Scaler environment overlay; established floating-point inputs truncate finite fractions and saturate at Rust's integer boundaries; integer-only parsing would change deployed configuration semantics"
    )]
    fn overlay_scaler(&mut self, env: &dyn Environment) {
        // envf: f64 parse, cast at the same points as the old
        // scaler3 PolicyOnceLock.
        let envf = |k: &str, d: f64| env_parse(env, k).unwrap_or(d);
        if env.get("SCALE_EVAL_SECS").is_some() {
            self.scaler.eval_secs = envf("SCALE_EVAL_SECS", 10.0) as u64;
        }
        if env.get("SCALE_RATE_WINDOW_SECS").is_some() {
            self.scaler.rate_window_secs = envf("SCALE_RATE_WINDOW_SECS", 120.0);
        }
        if env.get("SCALE_HOT_PCT").is_some() {
            self.scaler.hot_pct = envf("SCALE_HOT_PCT", 75.0) / 100.0;
        }
        if env.get("SCALE_HOT_EVALS").is_some() {
            self.scaler.hot_evals = envf("SCALE_HOT_EVALS", 2.0) as u32;
        }
        if env.get("SCALE_COOLDOWN_SECS").is_some() {
            self.scaler.cooldown_secs = envf("SCALE_COOLDOWN_SECS", 600.0) as i64;
        }
    }

    fn overlay_admission_usage_limits(&mut self, env: &dyn Environment) {
        let a = &mut self.admission;
        env_set(
            env,
            "MAX_UNABSORBED_BYTES_PER_INSTANCE",
            &mut a.unabsorbed_bytes_instance,
        );
        env_set(
            env,
            "MAX_UNABSORBED_BYTES_PER_SHARD",
            &mut a.unabsorbed_bytes_shard,
        );
        env_set(env, "MAX_ABSORB_LAG_SECS", &mut a.absorb_lag_secs);
        if let Some(v) = env_parse::<u64>(env, "MAINT_BACKPRESSURE_RELEASE_PCT") {
            a.maint_release_pct = v.min(100);
        }
        env_set(env, "LIMIT_BYTES_PER_SEC", &mut a.limit_bytes_per_sec);
        env_set(env, "LIMIT_REQS_PER_SEC", &mut a.limit_reqs_per_sec);
        env_set(env, "LIMIT_RECS_PER_SEC", &mut a.limit_recs_per_sec);
        env_set(env, "LIMIT_BURST_SECS", &mut a.limit_burst_secs);
    }

    fn overlay_runtime_certification(&mut self, env: &dyn Environment) {
        self.runtime.memprofile_cert = env.get("MEMPROFILE_CERT");
        self.runtime.cert_sealed_publish_delay_ms_raw =
            env.get("STREAMS_CERT_SEALED_PUBLISH_DELAY_MS");
        self.runtime.certification_mode = env.get("STREAMS_CERTIFICATION_MODE");
        self.runtime.tokio_workers = env_parse(env, "TOKIO_WORKERS");
    }
}

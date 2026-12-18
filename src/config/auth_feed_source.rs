//! Auth-feed source proof: either the three local snapshot files OR the
//! Tigris/S3 partitioned feed bucket (`FEEDS_S3_*`), never both or half of
//! either.

use std::path::PathBuf;

use crate::config::cli::CliArgs;

/// Default local NVMe directory for cached `PSPP`/`PSGP` v1 partitions when
/// `STREAMS_AUTH_CACHE_DIR` is not explicitly configured.
pub(crate) const DEFAULT_AUTH_CACHE_DIR: &str = "/tmp/streams-auth-cache";

/// Validated Tigris/S3 auth-feed poller configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TigrisFeedConfig {
    pub(crate) endpoint: String,
    pub(crate) bucket: String,
    pub(crate) region: String,
    pub(crate) key: String,
    pub(crate) access_key_id: String,
    pub(crate) secret_access_key: String,
    pub(crate) cache_dir: PathBuf,
}

/// The proven auth-feed source when `STREAMS_AUTH_MODE != off`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum AuthFeedSource {
    Files {
        keys: PathBuf,
        policy: PathBuf,
        grants: PathBuf,
        cache_dir: Option<PathBuf>,
    },
    Tigris(TigrisFeedConfig),
}

fn non_empty(v: Option<&String>) -> Option<&str> {
    v.map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// Validate the auth-feed configuration for a non-`off` auth mode.
///
/// Requires strictly one of:
/// - All three local snapshot files (`STREAMS_AUTH_KEYS_FILE`,
///   `STREAMS_AUTH_POLICY_FILE`, `STREAMS_AUTH_GRANTS_FILE`), or
/// - All five required S3 feed variables (`FEEDS_S3_ENDPOINT`,
///   `FEEDS_S3_BUCKET`, `FEEDS_S3_KEY`, `FEEDS_S3_ACCESS_KEY_ID`,
///   `FEEDS_S3_SECRET_ACCESS_KEY`) plus a non-empty `FEEDS_S3_REGION`.
pub(crate) fn validate_auth_feed_source(cli: &CliArgs) -> Result<AuthFeedSource, String> {
    let any_file = cli.streams_auth_keys_file.is_some()
        || cli.streams_auth_policy_file.is_some()
        || cli.streams_auth_grants_file.is_some();
    let any_s3 = cli.feeds_s3_endpoint.is_some()
        || cli.feeds_s3_bucket.is_some()
        || cli.feeds_s3_key.is_some()
        || cli.feeds_s3_access_key_id.is_some()
        || cli.feeds_s3_secret_access_key.is_some();

    if any_file && any_s3 {
        return Err(format!(
            "STREAMS_AUTH_MODE={} cannot configure both STREAMS_AUTH_*_FILE and \
             FEEDS_S3_* — choose one auth feed source",
            cli.streams_auth_mode
        ));
    }

    if any_s3 {
        let mut missing = Vec::new();
        let endpoint = non_empty(cli.feeds_s3_endpoint.as_ref());
        if endpoint.is_none() {
            missing.push("FEEDS_S3_ENDPOINT");
        }
        let bucket = non_empty(cli.feeds_s3_bucket.as_ref());
        if bucket.is_none() {
            missing.push("FEEDS_S3_BUCKET");
        }
        let key = non_empty(cli.feeds_s3_key.as_ref());
        if key.is_none() {
            missing.push("FEEDS_S3_KEY");
        }
        let access_key_id = non_empty(cli.feeds_s3_access_key_id.as_ref());
        if access_key_id.is_none() {
            missing.push("FEEDS_S3_ACCESS_KEY_ID");
        }
        let secret_access_key = non_empty(cli.feeds_s3_secret_access_key.as_ref());
        if secret_access_key.is_none() {
            missing.push("FEEDS_S3_SECRET_ACCESS_KEY");
        }
        let region = cli.feeds_s3_region.trim();
        if region.is_empty() {
            missing.push("FEEDS_S3_REGION");
        }
        if !missing.is_empty() {
            return Err(format!(
                "STREAMS_AUTH_MODE={} S3 auth feeds incomplete: {} unset or empty",
                cli.streams_auth_mode,
                missing.join(", ")
            ));
        }
        let (Some(endpoint), Some(bucket), Some(key), Some(access_key_id), Some(secret_access_key)) =
            (endpoint, bucket, key, access_key_id, secret_access_key)
        else {
            unreachable!("checked non-empty above");
        };
        let cache_dir = cli
            .streams_auth_cache_dir
            .clone()
            .unwrap_or_else(|| PathBuf::from(DEFAULT_AUTH_CACHE_DIR));
        return Ok(AuthFeedSource::Tigris(TigrisFeedConfig {
            endpoint: endpoint.to_owned(),
            bucket: bucket.to_owned(),
            region: region.to_owned(),
            key: key.to_owned(),
            access_key_id: access_key_id.to_owned(),
            secret_access_key: secret_access_key.to_owned(),
            cache_dir,
        }));
    }

    match (
        cli.streams_auth_keys_file.clone(),
        cli.streams_auth_policy_file.clone(),
        cli.streams_auth_grants_file.clone(),
    ) {
        (Some(keys), Some(policy), Some(grants)) => Ok(AuthFeedSource::Files {
            keys,
            policy,
            grants,
            cache_dir: cli.streams_auth_cache_dir.clone(),
        }),
        _ => Err(format!(
            "STREAMS_AUTH_MODE={} requires either STREAMS_AUTH_KEYS_FILE, \
             STREAMS_AUTH_POLICY_FILE and STREAMS_AUTH_GRANTS_FILE or FEEDS_S3_*",
            cli.streams_auth_mode
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::{AuthFeedSource, DEFAULT_AUTH_CACHE_DIR, validate_auth_feed_source};
    use crate::config::{CliArgs, MapEnvironment, ServerConfig};

    fn enforce_cli() -> CliArgs {
        let mut cli = CliArgs::deterministic();
        cli.streams_auth_mode = "enforce".into();
        cli.project_id = "proj_test".into();
        cli
    }

    fn with_s3(cli: &mut CliArgs) {
        cli.feeds_s3_endpoint = Some("https://t3.storage.example".into());
        cli.feeds_s3_bucket = Some("phys-feeds".into());
        cli.feeds_s3_key = Some("cells/cell_1/feeds-bundle.json".into());
        cli.feeds_s3_access_key_id = Some("ak-feeds-test".into());
        cli.feeds_s3_secret_access_key = Some("sk-feeds-test".into());
    }

    #[test]
    fn xor_validation_accepts_files_or_tigris_and_refuses_mixed_or_partial() {
        // Neither configured -> refused naming both surfaces.
        let err = validate_auth_feed_source(&enforce_cli()).unwrap_err();
        assert!(err.contains("STREAMS_AUTH_KEYS_FILE"), "{err}");
        assert!(err.contains("FEEDS_S3_*"), "{err}");

        // Files only -> accepted.
        let mut files = enforce_cli();
        files.streams_auth_keys_file = Some(PathBuf::from("/tmp/k.json"));
        files.streams_auth_policy_file = Some(PathBuf::from("/tmp/p.json"));
        files.streams_auth_grants_file = Some(PathBuf::from("/tmp/g.json"));
        assert!(matches!(
            validate_auth_feed_source(&files).unwrap(),
            AuthFeedSource::Files {
                cache_dir: None,
                ..
            }
        ));

        // S3 only -> accepted with default region "auto" and default cache dir.
        let mut s3 = enforce_cli();
        with_s3(&mut s3);
        let AuthFeedSource::Tigris(cfg) = validate_auth_feed_source(&s3).unwrap() else {
            panic!("expected Tigris feed source");
        };
        assert_eq!(cfg.region, "auto");
        assert_eq!(cfg.cache_dir, PathBuf::from(DEFAULT_AUTH_CACHE_DIR));

        // Custom cache dir + region respected.
        s3.streams_auth_cache_dir = Some(PathBuf::from("/nvme/auth"));
        s3.feeds_s3_region = "eu-central-1".into();
        let AuthFeedSource::Tigris(cfg) = validate_auth_feed_source(&s3).unwrap() else {
            panic!("expected Tigris feed source");
        };
        assert_eq!(cfg.region, "eu-central-1");
        assert_eq!(cfg.cache_dir, PathBuf::from("/nvme/auth"));

        // Mixed file + S3 -> refused.
        let mut mixed = s3.clone();
        mixed.streams_auth_keys_file = Some(PathBuf::from("/tmp/k.json"));
        let err = validate_auth_feed_source(&mixed).unwrap_err();
        assert!(err.contains("cannot configure both"), "{err}");

        // Partial S3 (missing secret + blank key) -> refused naming both.
        let mut partial = s3;
        partial.feeds_s3_secret_access_key = None;
        partial.feeds_s3_key = Some("   ".into());
        let err = validate_auth_feed_source(&partial).unwrap_err();
        assert!(err.contains("FEEDS_S3_KEY"), "{err}");
        assert!(err.contains("FEEDS_S3_SECRET_ACCESS_KEY"), "{err}");
    }

    #[test]
    fn redacted_summary_never_leaks_feeds_s3_credentials() {
        let mut cli = enforce_cli();
        with_s3(&mut cli);
        cli.feeds_s3_access_key_id = Some("ak-FEEDS-SENTINEL-81ac".into());
        cli.feeds_s3_secret_access_key = Some("sk-FEEDS-SENTINEL-99df".into());
        let cfg = ServerConfig::load(cli, &MapEnvironment::empty());
        let summary = cfg.redacted_summary().to_string();
        for sentinel in [
            "ak-FEEDS-SENTINEL-81ac",
            "sk-FEEDS-SENTINEL-99df",
            "feeds_s3_access_key_id",
            "feeds_s3_secret_access_key",
        ] {
            assert!(
                !summary.to_lowercase().contains(&sentinel.to_lowercase()),
                "redacted summary leaked {sentinel}: {summary}"
            );
        }
    }
}

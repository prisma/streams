#![cfg(test)]
//! The S3 auth-feed and NVMe cache flags in the pinned CLI surface (`cli_surface_is_pinned`).

pub(super) const EXPECTED: &[(&str, &str, &str)] = &[
    ("feeds-s3-endpoint", "FEEDS_S3_ENDPOINT", ""),
    ("feeds-s3-bucket", "FEEDS_S3_BUCKET", ""),
    ("feeds-s3-region", "FEEDS_S3_REGION", "auto"),
    ("feeds-s3-key", "FEEDS_S3_KEY", ""),
    ("feeds-s3-access-key-id", "FEEDS_S3_ACCESS_KEY_ID", ""),
    (
        "feeds-s3-secret-access-key",
        "FEEDS_S3_SECRET_ACCESS_KEY",
        "",
    ),
    ("streams-auth-cache-dir", "STREAMS_AUTH_CACHE_DIR", ""),
];

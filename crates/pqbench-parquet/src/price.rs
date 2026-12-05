//! Prices as data: the S3 list price of each storage class.

/// Whether a blob service is S3 object storage (the Hadoop-prefixed `s3a` too).
pub fn object_storage(service: &str) -> bool {
    matches!(service, "s3" | "s3a")
}

/// Bytes in a gibibyte. The list prices are quoted per GB-month; this uses the
/// binary gigabyte AWS bills against.
pub const GIBIBYTE: f64 = 1_073_741_824.0;

/// The S3 list prices per GiB-month (us-east-1) for a storage class, keyed by
/// access sub-tier: one entry for a class with a single price, five for
/// Intelligent-Tiering when no `x-amz-archive-status` is known.
pub fn storage_prices(storage_class: &str) -> Option<&'static [(Option<&'static str>, f64)]> {
    Some(match storage_class {
        "STANDARD" => &[(None, 0.023)],
        "REDUCED_REDUNDANCY" => &[(None, 0.024)],
        "INTELLIGENT_TIERING" => &[
            (Some("FREQUENT_ACCESS"), 0.023),
            (Some("INFREQUENT_ACCESS"), 0.0125),
            (Some("ARCHIVE_INSTANT_ACCESS"), 0.004),
            (Some("ARCHIVE_ACCESS"), 0.0036),
            (Some("DEEP_ARCHIVE_ACCESS"), 0.00099),
        ],
        "STANDARD_IA" => &[(None, 0.0125)],
        "ONEZONE_IA" => &[(None, 0.01)],
        "EXPRESS_ONEZONE" => &[(None, 0.11)],
        "GLACIER_IR" => &[(None, 0.004)],
        "GLACIER" => &[(None, 0.0036)],
        "DEEP_ARCHIVE" => &[(None, 0.00099)],
        _ => return None,
    })
}

/// Objects smaller than 128 KiB in S3 Intelligent-Tiering are never monitored
/// or tiered down; AWS always stores them in `FREQUENT_ACCESS`.
pub const INTELLIGENT_TIERING_MINIMUM_BYTES: u64 = 128 * 1024;

const DAY_MS: u64 = 86_400_000;
const INFREQUENT_ACCESS_DAYS: u64 = 30;
const ARCHIVE_INSTANT_ACCESS_DAYS: u64 = 90;

/// The S3 list prices per GiB-month (us-east-1) narrowed by HEAD's
/// `x-amz-archive-status`, object size, and age since `Last-Modified`.
///
/// For `INTELLIGENT_TIERING`:
/// - `x-amz-archive-status` pins async archive objects (`ARCHIVE_ACCESS` or
///   `DEEP_ARCHIVE_ACCESS`).
/// - Objects smaller than 128 KiB or newer than 30 days are guaranteed to be in
///   `FREQUENT_ACCESS`.
/// - Objects between 30 and 90 days old can only be in `FREQUENT_ACCESS` or
///   `INFREQUENT_ACCESS`.
/// - Older (or undated) online objects span all three online tiers
///   (`FREQUENT_ACCESS`, `INFREQUENT_ACCESS`, `ARCHIVE_INSTANT_ACCESS`).
pub fn tier_prices(
    storage_class: &str,
    archive_status: Option<&str>,
    size_bytes: Option<u64>,
    age_ms: Option<u64>,
) -> Option<&'static [(Option<&'static str>, f64)]> {
    if storage_class == "INTELLIGENT_TIERING" {
        return Some(match archive_status {
            Some("ARCHIVE_ACCESS") => &[(Some("ARCHIVE_ACCESS"), 0.0036)],
            Some("DEEP_ARCHIVE_ACCESS") => &[(Some("DEEP_ARCHIVE_ACCESS"), 0.00099)],
            None => {
                if size_bytes.is_some_and(|bytes| bytes < INTELLIGENT_TIERING_MINIMUM_BYTES)
                    || age_ms.is_some_and(|age| age < INFREQUENT_ACCESS_DAYS * DAY_MS)
                {
                    &[(Some("FREQUENT_ACCESS"), 0.023)]
                } else if age_ms.is_some_and(|age| age < ARCHIVE_INSTANT_ACCESS_DAYS * DAY_MS) {
                    &[
                        (Some("FREQUENT_ACCESS"), 0.023),
                        (Some("INFREQUENT_ACCESS"), 0.0125),
                    ]
                } else {
                    &[
                        (Some("FREQUENT_ACCESS"), 0.023),
                        (Some("INFREQUENT_ACCESS"), 0.0125),
                        (Some("ARCHIVE_INSTANT_ACCESS"), 0.004),
                    ]
                }
            }
            Some(_) => return storage_prices(storage_class),
        });
    }
    storage_prices(storage_class)
}

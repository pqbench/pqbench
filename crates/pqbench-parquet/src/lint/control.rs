//! `control`: a rewrite measured against a control written by the same writer
//! at the same codec and level, preserving the sample's row-group boundary.

use parquet::basic::{Compression, Encoding, GzipLevel, ZstdLevel};

use crate::v1;

use super::price::{price, Settings, Values};
use super::{ColumnSample, Error};

/// Compress and decompress throughput measured for the current and recommended
/// codecs on the sampled page.
#[derive(Clone, Copy, Default)]
pub(crate) struct CodecTiming {
    pub(crate) source_compress_megabytes_per_second: Option<f64>,
    pub(crate) source_decompress_megabytes_per_second: Option<f64>,
    pub(crate) target_compress_megabytes_per_second: Option<f64>,
    pub(crate) target_decompress_megabytes_per_second: Option<f64>,
}

/// A rewrite's measured advantage over its control, as a fraction of the
/// control's bytes. `ratio_low` is the worst compression level.
pub(crate) struct Measurement {
    pub(crate) ratio_low: f64,
    pub(crate) ratio_high: f64,
    pub(crate) levels: String,
    /// The rule-specific choice the control made: the winning codec of the
    /// `codec` rule, or the winning arm of `dictionary-fallback`.
    pub(crate) choice: Choice,
    /// The saving a rule reads arithmetically instead of from the ratio: the
    /// footer bytes `stats-truncated` proves are excess.
    pub(crate) exact_saving: Option<u64>,
    /// Optional codec throughput measurements for `codec` suggestions.
    pub(crate) timing: CodecTiming,
}

impl Measurement {
    /// A measurement whose rule needs no further choice.
    pub(crate) fn new(ratio_low: f64, ratio_high: f64, levels: impl Into<String>) -> Self {
        Self {
            ratio_low,
            ratio_high,
            levels: levels.into(),
            choice: Choice::None,
            exact_saving: None,
            timing: CodecTiming::default(),
        }
    }

    /// The same measurement, with the saving the rule counted itself.
    pub(crate) fn exact(mut self, saving: u64) -> Self {
        self.exact_saving = Some(saving);
        self
    }

    /// The same measurement, with the choice its setting names.
    pub(crate) fn choose(mut self, choice: Choice) -> Self {
        self.choice = choice;
        self
    }

    /// The same measurement, with measured codec throughput.
    pub(crate) fn timing(mut self, timing: CodecTiming) -> Self {
        self.timing = timing;
        self
    }
}

/// The rule-specific choice a control made.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Choice {
    /// The rule names no choice.
    #[default]
    None,
    /// The codec family the sample page is smallest with.
    Codec(CodecFamily),
    /// The `dictionary-fallback` arm that wins.
    Dictionary(DictionaryArm),
}

/// A codec family the `codec` rule prices.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CodecFamily {
    Zstd,
    Lz4,
    Snappy,
    Uncompressed,
}

impl CodecFamily {
    /// The family's lower-case name.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Zstd => "zstd",
            Self::Lz4 => "lz4",
            Self::Snappy => "snappy",
            Self::Uncompressed => "uncompressed",
        }
    }

    /// The levels the verdict names.
    pub(crate) fn levels(self) -> &'static str {
        match self {
            Self::Zstd => "zstd levels 1-3",
            Self::Lz4 => "lz4",
            Self::Snappy => "snappy",
            Self::Uncompressed => "uncompressed",
        }
    }
}

/// The `dictionary-fallback` arm that wins.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum DictionaryArm {
    /// Raising the dictionary page size limit past the cap the chunk hit.
    Raised { cap: usize },
    /// Turning the column's dictionary off.
    Disabled,
}

/// The codec family both arms use, or `None` when this writer cannot reproduce
/// the source's codec.
pub(super) fn family(codec: Option<&str>) -> Option<&'static str> {
    let rendered = codec?.to_lowercase();
    Some(match rendered.split('(').next()?.trim() {
        "uncompressed" | "none" => "uncompressed",
        "snappy" => "snappy",
        "gzip" => "gzip",
        "lz4" | "lz4_raw" => "lz4",
        "zstd" => "zstd",
        _ => return None,
    })
}

/// The compressions both arms test. Parquet footers do not record compression
/// levels, so zstd and gzip test a low-to-default bracket rather than trusting
/// a placeholder level.
pub(super) fn compressions(codec: Option<&str>) -> Option<(Vec<Compression>, &'static str)> {
    Some(match family(codec)? {
        "uncompressed" => (vec![Compression::UNCOMPRESSED], "uncompressed"),
        "snappy" => (vec![Compression::SNAPPY], "snappy"),
        "lz4" => (vec![Compression::LZ4_RAW], "lz4"),
        "zstd" => (
            vec![
                Compression::ZSTD(ZstdLevel::try_new(1).ok()?),
                Compression::ZSTD(ZstdLevel::try_new(3).ok()?),
            ],
            "zstd levels 1-3",
        ),
        "gzip" => (
            vec![
                Compression::GZIP(GzipLevel::try_new(1).ok()?),
                Compression::GZIP(GzipLevel::try_new(6).ok()?),
            ],
            "gzip levels 1-6",
        ),
        _ => return None,
    })
}

/// Whether a chunk records `encoding` anywhere in its encoding set.
///
/// A chunk's set always lists `PLAIN` for its dictionary page, so this answers
/// "did the writer use this encoding", not "do the data pages use it".
pub(super) fn records(mass: &v1::Bytemass, encoding: Encoding) -> bool {
    mass.encodings.contains(&encoding.to_string())
}

/// The source byte-array column's own encoding, when the footer records one.
pub(super) fn source_encoding(mass: &v1::Bytemass) -> Option<Encoding> {
    if records(mass, Encoding::DELTA_LENGTH_BYTE_ARRAY) {
        Some(Encoding::DELTA_LENGTH_BYTE_ARRAY)
    } else if records(mass, Encoding::DELTA_BYTE_ARRAY) {
        Some(Encoding::DELTA_BYTE_ARRAY)
    } else {
        None
    }
}

/// The source integer column's own encoding, when the footer records one.
///
/// `PLAIN` is what a writer uses when it names nothing, so only a recorded
/// `DELTA_BINARY_PACKED` has to be reproduced by name. A dictionary-encoded
/// chunk's data pages hold indices, and its encoding set lists the dictionary
/// encoding; `PLAIN` then stands for the dictionary's own value encoding.
pub(super) fn integer_encoding(mass: &v1::Bytemass) -> Option<Encoding> {
    records(mass, Encoding::DELTA_BINARY_PACKED).then_some(Encoding::DELTA_BINARY_PACKED)
}

/// One arm of a controlled pair: the values to encode and how to encode them.
pub(super) struct Arm<'a> {
    pub(super) values: Values<'a>,
    pub(super) settings: Settings,
}

/// Encode `baseline` with the source's own settings and `candidate` with the
/// proposed change, at the same codec and levels, and return the fraction
/// saved. `None` when the writer cannot reproduce the source codec or the
/// control encodes to nothing.
pub(super) fn compare(
    sample: &ColumnSample<'_>,
    baseline: &Arm<'_>,
    candidate: &Arm<'_>,
) -> Result<Option<Measurement>, Error> {
    measure_arms(sample, |compression| {
        let baseline_bytes = price(baseline.values, compression, baseline.settings)?;
        let candidate_bytes = price(candidate.values, compression, candidate.settings)?;
        Ok(Some((baseline_bytes, candidate_bytes)))
    })
}

/// Fold each compression level's baseline and candidate bytes into the
/// measurement: the lowest and highest fraction the candidate saves. `arms`
/// returns `None` for a level that cannot price the sample.
pub(super) fn measure_arms(
    sample: &ColumnSample<'_>,
    mut arms: impl FnMut(Compression) -> Result<Option<(u64, u64)>, Error>,
) -> Result<Option<Measurement>, Error> {
    let Some((compressions, levels)) = compressions(sample.mass.codec.as_deref()) else {
        return Ok(None);
    };
    let mut ratio_low = f64::INFINITY;
    let mut ratio_high = f64::NEG_INFINITY;
    for compression in compressions {
        let Some((baseline_bytes, candidate_bytes)) = arms(compression)? else {
            continue;
        };
        if baseline_bytes == 0 {
            return Ok(None);
        }
        let ratio = (baseline_bytes as f64 - candidate_bytes as f64) / baseline_bytes as f64;
        ratio_low = ratio_low.min(ratio);
        ratio_high = ratio_high.max(ratio);
    }
    if !ratio_low.is_finite() || !ratio_high.is_finite() {
        return Ok(None);
    }
    Ok(Some(Measurement::new(ratio_low, ratio_high, levels)))
}

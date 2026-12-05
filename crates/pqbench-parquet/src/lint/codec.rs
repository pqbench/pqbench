//! `codec`: the codec family that stores a column chunk smallest, priced by
//! recompressing the chunk's dictionary page and representative data page with
//! no value decoding.
//!
//! A chunk's codec compresses both its dictionary page and its data pages.
//! Compression is per page, so a page's on-disk bytes are its own: the rule
//! prices the dictionary page once and the data page whose uncompressed size is
//! closest to the chunk's average data page, times the chunk's data-page count,
//! which is what a codec decision turns on without recompressing every page of
//! every column. The source's own bytes are the baseline: the page's recorded
//! compressed size when the footer has it, or the dictionary page's recorded
//! size, and the source codec's own output otherwise. Every candidate family is
//! priced against that baseline, and the smallest conservative candidate wins.

use crate::codecs::{measure_pages_throughput, Codec};

use super::control::{Choice, CodecFamily, CodecTiming, Measurement};
use super::decode::ChunkPage;
use super::{py_string, ColumnSample, Detail, Error, Finding, Scope, Target, Verified};

/// The rule id a suggestion carries.
pub const CODEC_RULE: &str = "codec";

/// The zstd levels to bracket: a footer does not record the level the file was
/// written at, so the candidate spans a low level and the common default.
const ZSTD_LEVELS: [u8; 2] = [1, 3];

/// The gzip levels to bracket for the source's own baseline.
const GZIP_LEVELS: [u8; 2] = [1, 6];

/// The smallest data page a codec decision rests on: a page whose header is a
/// sizeable share of its bytes prices the header, not the codec.
const MIN_PAGE_BYTES: usize = 256;

/// How many timed passes `measure_timing` runs after the warmup pass.
const TIMING_PASSES: u32 = 3;

/// The smallest saving a codec rewrite must show: a few percent is the codec's
/// own noise.
const MIN_ADVANTAGE: f64 = 0.10;

/// The candidate families, in tie-break order: the smallest conservative size
/// wins, and equal sizes keep the earlier family.
const CANDIDATES: [CodecFamily; 4] = [
    CodecFamily::Zstd,
    CodecFamily::Lz4,
    CodecFamily::Snappy,
    CodecFamily::Uncompressed,
];

/// The finding this column earns when its chunk has a data page a different
/// codec family stores smaller. Nothing is decoded: the footer's codec and the
/// chunk's pages are the whole check.
pub(super) fn detect(sample: &ColumnSample<'_>) -> Option<Finding> {
    let family = super::control::family(sample.mass.codec.as_deref())?;
    Some(Finding {
        message: format!("{family} at {:.2} B/value", sample.text_bpv),
        measure,
        detail: Detail::Plain,
    })
}

/// The codec is a per-column knob on Spark, pyarrow, Iceberg, and parquet-rs,
/// and a table-wide property on Delta and DuckDB.
pub(super) fn scope(target: Target, _choice: Choice) -> Option<Scope> {
    match target {
        Target::Spark | Target::Pyarrow | Target::Iceberg | Target::ParquetRs => {
            Some(Scope::Column)
        }
        Target::Delta | Target::Duckdb => Some(Scope::File),
    }
}

/// The target's setting for the winning codec family.
pub(super) fn setting(target: Target, entries: &[&Verified<'_>]) -> Option<String> {
    let family = match scope(target, Choice::None)? {
        Scope::File => dominant_family(entries)?,
        Scope::Column => family_choice(entries.first()?)?,
    };
    let leaf = entries.first()?.leaf;
    Some(match target {
        Target::Spark => format!(
            "spark.hadoop.parquet.compression#{leaf}={}",
            spark_name(family)
        ),
        Target::Pyarrow => pyarrow_setting(family, leaf),
        Target::Iceberg => {
            format!("write.parquet.compression-codec.{leaf}={}", family.name())
        }
        Target::ParquetRs => format!(
            "set_column_compression({leaf:?}, Compression::{})",
            rust_name(family)
        ),
        Target::Delta => format!("'delta.parquet.compression.codec'='{}'", family.name()),
        Target::Duckdb => format!("COMPRESSION '{}'", spark_name(family)),
    })
}

/// The codec family a verified column was priced with.
fn family_choice(entry: &Verified<'_>) -> Option<CodecFamily> {
    match entry.choice {
        Choice::Codec(family) => Some(family),
        _ => None,
    }
}

/// The family with the greatest summed saving across a file's verified
/// columns, breaking ties by `CANDIDATES` order.
fn dominant_family(entries: &[&Verified<'_>]) -> Option<CodecFamily> {
    let mut best: Option<(CodecFamily, u64)> = None;
    for family in CANDIDATES {
        let saving: u64 = entries
            .iter()
            .filter(|entry| family_choice(entry) == Some(family))
            .map(|entry| entry.saving)
            .sum();
        if saving > 0 && best.is_none_or(|(_, best_saving)| saving > best_saving) {
            best = Some((family, saving));
        }
    }
    best.map(|(family, _)| family)
}

/// The family's name in Spark's setting syntax.
fn spark_name(family: CodecFamily) -> &'static str {
    match family {
        CodecFamily::Zstd => "ZSTD",
        CodecFamily::Lz4 => "LZ4_RAW",
        CodecFamily::Snappy => "SNAPPY",
        CodecFamily::Uncompressed => "UNCOMPRESSED",
    }
}

/// The family's name in parquet-rs's `Compression` enum.
fn rust_name(family: CodecFamily) -> &'static str {
    match family {
        CodecFamily::Zstd => "ZSTD(ZstdLevel::default())",
        CodecFamily::Lz4 => "LZ4_RAW",
        CodecFamily::Snappy => "SNAPPY",
        CodecFamily::Uncompressed => "UNCOMPRESSED",
    }
}

/// pyarrow's per-column compression setting: a dict literal, plus the level
/// zstd needs to reproduce the priced page.
fn pyarrow_setting(family: CodecFamily, leaf: &str) -> String {
    let key = py_string(leaf);
    match family {
        CodecFamily::Zstd => {
            format!("compression={{{key}: 'zstd'}}, compression_level={{{key}: 3}}")
        }
        CodecFamily::Lz4 => format!("compression={{{key}: 'lz4'}}"),
        CodecFamily::Snappy => format!("compression={{{key}: 'snappy'}}"),
        CodecFamily::Uncompressed => format!("compression={{{key}: 'NONE'}}"),
    }
}

/// Recompress the sample chunk's dictionary page and representative data page
/// with every candidate family and price the smallest against the source's own
/// bytes.
fn measure(sample: &ColumnSample<'_>) -> Result<Option<Measurement>, Error> {
    if sample.chunk_compressed_bytes == 0 {
        return Ok(None);
    }
    let Some(source) = super::control::family(sample.mass.codec.as_deref()) else {
        return Ok(None);
    };
    let pages = sample.chunk_pages()?;
    let dict_page = pages.iter().find(|page| !page.data);
    let data_pages: Vec<&ChunkPage> = pages.iter().filter(|page| page.data).collect();
    let rep_data = representative_page(&data_pages);
    let data_count = data_pages.len() as u64;
    let uncompressed_total = dict_page.map_or(0, |page| page.payload.len() as u64)
        + rep_data.map_or(0, |page| page.payload.len() as u64 * data_count);
    if uncompressed_total < MIN_PAGE_BYTES as u64 {
        return Ok(None);
    }
    let dictionary_bytes = dictionary_page_bytes(sample.chunk_dictionary_page_size);
    let Some((base_low, base_high)) =
        chunk_baseline(source, dict_page, rep_data, data_count, dictionary_bytes)?
    else {
        return Ok(None);
    };
    if base_low == 0 {
        return Ok(None);
    }
    let best = best_candidate(source, dict_page, rep_data, data_count)?;
    let ratio_low = (base_low as f64 - best.high as f64) / base_low as f64;
    if ratio_low < MIN_ADVANTAGE {
        return Ok(None);
    }
    let ratio_high = (base_high as f64 - best.low as f64) / base_high as f64;
    let timing = measure_timing(source, best.family, dict_page, rep_data, data_count)?;
    Ok(Some(
        Measurement::new(ratio_low, ratio_high, best.family.levels())
            .choose(Choice::Codec(best.family))
            .timing(timing),
    ))
}

/// Time the source codec and winning candidate back-to-back on the sampled
/// dictionary and representative data pages using per-thread CPU time.
fn measure_timing(
    source: &str,
    target: CodecFamily,
    dict_page: Option<&ChunkPage>,
    rep_data: Option<&ChunkPage>,
    data_count: u64,
) -> Result<CodecTiming, Error> {
    let mut weighted: Vec<(&[u8], u64)> = Vec::with_capacity(2);
    if let Some(page) = dict_page.filter(|page| !page.payload.is_empty()) {
        weighted.push((&page.payload, 1));
    }
    if let Some(page) = rep_data.filter(|page| !page.payload.is_empty() && data_count > 0) {
        weighted.push((&page.payload, data_count));
    }
    if weighted.is_empty() {
        return Ok(CodecTiming::default());
    }
    let source_rate = match codec_and_level(source) {
        Some((codec, level)) => Some(measure_pages_throughput(
            codec,
            level,
            &weighted,
            TIMING_PASSES,
        )?),
        None => None,
    };
    let target_rate = match codec_and_level(target.name()) {
        Some((codec, level)) => Some(measure_pages_throughput(
            codec,
            level,
            &weighted,
            TIMING_PASSES,
        )?),
        None => None,
    };
    Ok(CodecTiming {
        source_compress_megabytes_per_second: source_rate.map(|r| r.compress_megabytes_per_second),
        source_decompress_megabytes_per_second: source_rate
            .map(|r| r.decompress_megabytes_per_second),
        target_compress_megabytes_per_second: target_rate.map(|r| r.compress_megabytes_per_second),
        target_decompress_megabytes_per_second: target_rate
            .map(|r| r.decompress_megabytes_per_second),
    })
}

/// The representative `(Codec, level)` to time for a codec family name.
fn codec_and_level(name: &str) -> Option<(Codec, u8)> {
    match name {
        "snappy" => Some((Codec::Snappy, 1)),
        "lz4" => Some((Codec::Lz4, 1)),
        "gzip" => Some((Codec::Gzip, 6)),
        "zstd" => Some((Codec::Zstd, 3)),
        _ => None,
    }
}

/// The chunk's recorded dictionary page size, when the footer records one.
fn dictionary_page_bytes(recorded: Option<usize>) -> Option<u64> {
    recorded
        .and_then(|bytes| u64::try_from(bytes).ok())
        .filter(|bytes| *bytes > 0)
}

/// The data page whose uncompressed payload is closest to the chunk's average
/// data page, breaking ties by the lowest index.
fn representative_page<'a>(data_pages: &[&'a ChunkPage]) -> Option<&'a ChunkPage> {
    let total_bytes: usize = data_pages.iter().map(|page| page.payload.len()).sum();
    let average_bytes = total_bytes as f64 / data_pages.len().max(1) as f64;
    let mut representative = None;
    let mut closest = f64::INFINITY;
    for page in data_pages {
        let distance = (page.payload.len() as f64 - average_bytes).abs();
        if distance < closest {
            representative = Some(*page);
            closest = distance;
        }
    }
    representative
}

/// The source codec's own bytes for the chunk, as its best and worst settings:
/// the dictionary page's recorded size plus its data pages' recorded sizes, or
/// the source codec's own output when the footer records none.
fn chunk_baseline(
    source: &str,
    dict_page: Option<&ChunkPage>,
    rep_data: Option<&ChunkPage>,
    data_count: u64,
    dictionary_bytes: Option<u64>,
) -> Result<Option<(u64, u64)>, Error> {
    let mut low = 0;
    let mut high = 0;
    if let Some(dict) = dict_page {
        let Some((dict_low, dict_high)) = dictionary_baseline(source, dict, dictionary_bytes)?
        else {
            return Ok(None);
        };
        low += dict_low;
        high += dict_high;
    }
    if let Some(data) = rep_data {
        let Some((data_low, data_high)) = baseline(source, data)? else {
            return Ok(None);
        };
        low += data_low * data_count;
        high += data_high * data_count;
    }
    Ok(Some((low, high)))
}

/// The source codec's own bytes for the chunk's dictionary page.
fn dictionary_baseline(
    source: &str,
    page: &ChunkPage,
    recorded: Option<u64>,
) -> Result<Option<(u64, u64)>, Error> {
    if source == "uncompressed" {
        let len = page.payload.len() as u64;
        return Ok(Some((len, len)));
    }
    if let Some(bytes) = recorded {
        return Ok(Some((bytes, bytes)));
    }
    compress_baseline(source, &page.payload)
}

/// The source codec's own bytes for `page`, as its best and worst settings:
/// the recorded on-disk size when the file has an offset index, and the source
/// codec's own output otherwise.
fn baseline(source: &str, page: &ChunkPage) -> Result<Option<(u64, u64)>, Error> {
    let len = page.payload.len() as u64;
    if source == "uncompressed" {
        return Ok(Some((len, len)));
    }
    if let Some(bytes) = page.compressed_page_size.filter(|bytes| *bytes > 0) {
        return Ok(Some((bytes, bytes)));
    }
    compress_baseline(source, &page.payload)
}

/// The source codec's own output for `payload`.
fn compress_baseline(source: &str, payload: &[u8]) -> Result<Option<(u64, u64)>, Error> {
    let bounds = match source {
        "snappy" => single(Codec::Snappy, 1, payload)?,
        "lz4" => single(Codec::Lz4, 1, payload)?,
        "gzip" => bracket(Codec::Gzip, &GZIP_LEVELS, payload)?,
        "zstd" => bracket(Codec::Zstd, &ZSTD_LEVELS, payload)?,
        _ => return Ok(None),
    };
    Ok(Some(bounds))
}

/// One codec's single-level size on `payload`.
fn single(codec: Codec, level: u8, payload: &[u8]) -> Result<(u64, u64), Error> {
    let bytes = codec.compress(level, payload)?.len() as u64;
    Ok((bytes, bytes))
}

/// One codec's size at each level on `payload`, as its best and worst.
fn bracket(codec: Codec, levels: &[u8], payload: &[u8]) -> Result<(u64, u64), Error> {
    let mut smallest = u64::MAX;
    let mut largest = 0;
    for level in levels {
        let bytes = codec.compress(*level, payload)?.len() as u64;
        smallest = smallest.min(bytes);
        largest = largest.max(bytes);
    }
    Ok((smallest, largest))
}

/// A candidate family's best and worst size on `payload`.
struct Candidate {
    family: CodecFamily,
    low: u64,
    high: u64,
}

/// The candidate with the smallest conservative size, in `CANDIDATES` order.
fn best_candidate(
    source: &str,
    dict_page: Option<&ChunkPage>,
    rep_data: Option<&ChunkPage>,
    data_count: u64,
) -> Result<Candidate, Error> {
    let mut best: Option<Candidate> = None;
    for family in CANDIDATES {
        if family.name() == source {
            continue;
        }
        let candidate = chunk_price(family, dict_page, rep_data, data_count)?;
        if best.as_ref().is_none_or(|best| candidate.high < best.high) {
            best = Some(candidate);
        }
    }
    best.ok_or_else(|| Error::Invalid("the source codec leaves no candidate".into()))
}

/// One candidate family's best and worst size for the whole chunk.
fn chunk_price(
    family: CodecFamily,
    dict_page: Option<&ChunkPage>,
    rep_data: Option<&ChunkPage>,
    data_count: u64,
) -> Result<Candidate, Error> {
    let dict = match dict_page {
        Some(dict) => price(family, &dict.payload)?,
        None => Candidate {
            family,
            low: 0,
            high: 0,
        },
    };
    let data = match rep_data {
        Some(data) => price(family, &data.payload)?,
        None => Candidate {
            family,
            low: 0,
            high: 0,
        },
    };
    Ok(Candidate {
        family,
        low: dict.low + data.low * data_count,
        high: dict.high + data.high * data_count,
    })
}

/// One candidate family's best and worst size on `payload`.
fn price(family: CodecFamily, payload: &[u8]) -> Result<Candidate, Error> {
    let (low, high) = match family {
        CodecFamily::Uncompressed => {
            let len = payload.len() as u64;
            (len, len)
        }
        CodecFamily::Lz4 => single(Codec::Lz4, 1, payload)?,
        CodecFamily::Snappy => single(Codec::Snappy, 1, payload)?,
        CodecFamily::Zstd => bracket(Codec::Zstd, &ZSTD_LEVELS, payload)?,
    };
    Ok(Candidate { family, low, high })
}

//! Codec wiring + per-thread CPU timing core.
//!
//! The [`Codec`] enum is the closed Parquet codec set; its inherent `compress`
//! and `decompress` call the codec crate directly (buffer in, buffer out).
//! [`measure_throughput`] verifies a round-trip and times compress/decompress
//! passes with `CLOCK_THREAD_CPUTIME_ID` on Unix.

use std::fmt;
use std::hint::black_box;
use std::io::{Read, Write};
use std::time::Duration;

use serde::Serialize;

/// Errors from the codec layer.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    Io(std::io::Error),
    Level {
        codec: &'static str,
        level: u8,
        first_level: u32,
        last_level: u32,
    },
    /// A compress/decompress round trip did not return the input.
    RoundTrip,
    /// The codec has no standalone frame format.
    Frame {
        codec: &'static str,
    },
    /// The codec backend failed.
    Codec(Box<dyn std::error::Error + Send + Sync>),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(_) => write!(f, "codec i/o failed"),
            Error::Level {
                codec,
                level,
                first_level,
                last_level,
            } => {
                write!(
                    f,
                    "level {level} out of range for {codec}: {first_level}..={last_level}"
                )
            }
            Error::RoundTrip => write!(f, "round-trip mismatch"),
            Error::Frame { codec } => write!(f, "{codec} has no frame format"),
            Error::Codec(_) => write!(f, "codec failed"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(error) => Some(error),
            Error::Codec(error) => Some(error.as_ref()),
            Error::Level { .. } | Error::RoundTrip | Error::Frame { .. } => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e)
    }
}

/// Wrap a codec backend's error.
fn codec_error(e: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::Codec(Box::new(e))
}

/// Compress `src` with Snappy's C library.
fn snappy_compress(src: &[u8]) -> Result<Vec<u8>, std::io::Error> {
    // SAFETY: `snappy_max_compressed_length` only computes the bound for a byte
    // count; it reads no memory and cannot fail.
    let max_len = unsafe { snappy_src::snappy_max_compressed_length(src.len()) };
    let mut dst = Vec::with_capacity(max_len);
    let mut len = max_len;
    // SAFETY: `dst` was just reserved for `max_len` bytes, so its spare capacity
    // holds at least the worst case, and the C call writes only `len` bytes
    // there. `src` stays alive and unborrowed for the call.
    let status = unsafe {
        snappy_src::snappy_compress(
            src.as_ptr().cast(),
            src.len(),
            dst.spare_capacity_mut().as_mut_ptr().cast(),
            &mut len,
        )
    };
    if status != snappy_src::snappy_status_SNAPPY_OK {
        return Err(std::io::Error::other("snappy compression failed"));
    }
    // SAFETY: a `SNAPPY_OK` compression wrote `len` bytes into the spare
    // capacity, and `len` never exceeds that capacity.
    unsafe { dst.set_len(len) };
    Ok(dst)
}

/// Decompress `src` with Snappy's C library into a buffer of `out_cap` bytes.
fn snappy_decompress(src: &[u8], out_cap: usize) -> Result<Vec<u8>, std::io::Error> {
    let mut dst = Vec::with_capacity(out_cap);
    let mut len = out_cap;
    // SAFETY: `dst` has room for the whole `out_cap`-byte output, which is the
    // capacity the caller sized the decompression for, and the C call writes at
    // most that many bytes into its spare capacity.
    let status = unsafe {
        snappy_src::snappy_uncompress(
            src.as_ptr().cast(),
            src.len(),
            dst.spare_capacity_mut().as_mut_ptr().cast(),
            &mut len,
        )
    };
    if status != snappy_src::snappy_status_SNAPPY_OK {
        return Err(std::io::Error::other("snappy decompression failed"));
    }
    // SAFETY: a `SNAPPY_OK` decompression wrote `len` bytes into the spare
    // capacity, and `len` never exceeds that capacity.
    unsafe { dst.set_len(len) };
    Ok(dst)
}

/// Compress `src` as one LZ4 frame, the standalone stream `lz4cat` reads.
fn lz4_compress_frame(src: &[u8]) -> Result<Vec<u8>, std::io::Error> {
    let mut encoder = lz4::EncoderBuilder::new().build(Vec::new())?;
    encoder.write_all(src)?;
    let (frame, ended) = encoder.finish();
    ended?;
    Ok(frame)
}

/// Decompress one LZ4 frame, whatever length it decodes to.
fn lz4_decompress_frame(src: &[u8]) -> Result<Vec<u8>, std::io::Error> {
    let mut decoder = lz4::Decoder::new(src)?;
    let mut out = Vec::new();
    decoder.read_to_end(&mut out)?;
    Ok(out)
}

/// A codec's valid compression levels, inclusive (AIP-145: levels are a
/// colloquially-inclusive range, so `first_`/`last_` rather than half-open).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LevelRange {
    pub first_level: u32,
    pub last_level: u32,
}

/// The closed set of Parquet compression codecs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Codec {
    Snappy,
    Zstd,
    Lz4,
    Gzip,
}

impl Codec {
    /// The codec's CLI and report name.
    pub fn name(&self) -> &'static str {
        match self {
            Codec::Snappy => "snappy",
            Codec::Zstd => "zstd",
            Codec::Lz4 => "lz4",
            Codec::Gzip => "gzip",
        }
    }

    /// The codec's valid levels, inclusive.
    pub fn level_range(&self) -> LevelRange {
        match self {
            Codec::Snappy | Codec::Lz4 => LevelRange {
                first_level: 1,
                last_level: 1,
            },
            Codec::Zstd => LevelRange {
                first_level: 1,
                last_level: 22,
            },
            Codec::Gzip => LevelRange {
                first_level: 1,
                last_level: 9,
            },
        }
    }

    /// Parse a CLI codec name. `None` for unknown names.
    pub fn from_name(name: &str) -> Option<Codec> {
        Codec::all().find(|c| c.name() == name)
    }

    /// All wired codecs, in registry order.
    pub fn all() -> impl Iterator<Item = Codec> {
        [Codec::Snappy, Codec::Zstd, Codec::Lz4, Codec::Gzip].into_iter()
    }

    /// Compress `src` at `level`.
    ///
    /// # Errors
    /// Returns [`Error::Level`] when `level` is outside [`Codec::level_range`],
    /// or [`Error::Codec`] when the backend fails.
    pub fn compress(&self, level: u8, src: &[u8]) -> Result<Vec<u8>, Error> {
        check_level(self, level)?;
        match self {
            Codec::Snappy => snappy_compress(src).map_err(codec_error),
            Codec::Zstd => zstd::bulk::compress(src, i32::from(level)).map_err(codec_error),
            Codec::Lz4 => lz4::block::compress(src, None, false).map_err(codec_error),
            Codec::Gzip => {
                let mut encoder = flate2::write::GzEncoder::new(
                    Vec::new(),
                    flate2::Compression::new(u32::from(level)),
                );
                encoder.write_all(src).map_err(codec_error)?;
                encoder.finish().map_err(codec_error)
            }
        }
    }

    /// Decompress `src` into at most `out_cap` bytes.
    ///
    /// # Errors
    /// Returns [`Error::Level`] when `level` is outside [`Codec::level_range`]
    /// or [`Error::Codec`] when the backend fails.
    pub fn decompress(&self, level: u8, src: &[u8], out_cap: usize) -> Result<Vec<u8>, Error> {
        check_level(self, level)?;
        match self {
            Codec::Snappy => snappy_decompress(src, out_cap).map_err(codec_error),
            Codec::Zstd => zstd::bulk::decompress(src, out_cap).map_err(codec_error),
            Codec::Lz4 => {
                lz4::block::decompress(src, Some(i32::try_from(out_cap).unwrap_or(i32::MAX)))
                    .map_err(codec_error)
            }
            Codec::Gzip => {
                let mut out = Vec::with_capacity(out_cap);
                flate2::read::GzDecoder::new(src)
                    .take(out_cap as u64)
                    .read_to_end(&mut out)
                    .map_err(codec_error)?;
                Ok(out)
            }
        }
    }
}

fn check_level(codec: &Codec, level: u8) -> Result<(), Error> {
    let range = codec.level_range();
    if !(range.first_level..=range.last_level).contains(&(level as u32)) {
        return Err(Error::Level {
            codec: codec.name(),
            level,
            first_level: range.first_level,
            last_level: range.last_level,
        });
    }
    Ok(())
}

impl fmt::Display for Codec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// Compress `src` into one frame of `codec` at `level`: the standalone
/// container, with its own header and end mark, that a frame decoder
/// (`zstdcat`, `lz4cat`) reads — not the bare block [`Codec::compress`]
/// produces. Only a codec with a frame format has one.
///
/// # Errors
/// Returns [`Error::Level`] when `level` is outside [`Codec::level_range`],
/// [`Error::Frame`] for a codec without a frame format, or [`Error::Codec`]
/// when the backend fails.
pub fn compress_frame(codec: Codec, level: u8, src: &[u8]) -> Result<Vec<u8>, Error> {
    check_level(&codec, level)?;
    match codec {
        Codec::Zstd => zstd::stream::encode_all(src, i32::from(level)).map_err(codec_error),
        Codec::Lz4 => lz4_compress_frame(src).map_err(codec_error),
        Codec::Snappy | Codec::Gzip => Err(Error::Frame {
            codec: codec.name(),
        }),
    }
}

/// Decompress one frame of `codec`, whatever length it decodes to.
///
/// # Errors
/// Returns [`Error::Frame`] for a codec without a frame format, or
/// [`Error::Codec`] when the backend fails.
pub fn decompress_frame(codec: Codec, src: &[u8]) -> Result<Vec<u8>, Error> {
    match codec {
        Codec::Zstd => zstd::stream::decode_all(src).map_err(codec_error),
        Codec::Lz4 => lz4_decompress_frame(src).map_err(codec_error),
        Codec::Snappy | Codec::Gzip => Err(Error::Frame {
            codec: codec.name(),
        }),
    }
}

/// Target minimum CPU time per timed pass so tiny pages do not sit at clock /
/// syscall resolution limits.
const MIN_PASS_CPU: Duration = Duration::from_millis(1);

/// Upper bound on repetitions per timed pass.
const MAX_PASS_REPS: u32 = 64;

/// Measured compression and decompression throughput in megabytes per second
/// (`10^6` bytes/s).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CodecThroughput {
    pub compress_megabytes_per_second: f64,
    pub decompress_megabytes_per_second: f64,
}

/// Measure compress and decompress throughput for `codec` at `level` on
/// `payload`.
///
/// # Errors
/// Returns [`Error::Level`], [`Error::Codec`], or [`Error::RoundTrip`].
pub fn measure_throughput(
    codec: Codec,
    level: u8,
    payload: &[u8],
    passes: u32,
) -> Result<CodecThroughput, Error> {
    measure_pages_throughput(codec, level, &[(payload, 1)], passes)
}

/// Measure compress and decompress throughput for `codec` at `level` across one
/// or more weighted page buffers `(payload, page_count)` (e.g. a dictionary
/// page with count `1` and a representative data page with count `data_pages`).
///
/// Each page runs one verify/warmup pass, then `passes` (at least 1) timed
/// passes using per-thread CPU time (`CLOCK_THREAD_CPUTIME_ID` on Unix),
/// batching small buffers up to [`MAX_PASS_REPS`] so each pass runs at least
/// [`MIN_PASS_CPU`]. Total throughput is `total_uncompressed_bytes / total_time`.
///
/// # Errors
/// Returns [`Error::Level`], [`Error::Codec`], or [`Error::RoundTrip`].
pub fn measure_pages_throughput(
    codec: Codec,
    level: u8,
    pages: &[(&[u8], u64)],
    passes: u32,
) -> Result<CodecThroughput, Error> {
    let passes = passes.max(1);
    let mut total_bytes = 0.0_f64;
    let mut total_compress_seconds = 0.0_f64;
    let mut total_decompress_seconds = 0.0_f64;

    for &(payload, count) in pages {
        if payload.is_empty() || count == 0 {
            continue;
        }
        let warmup_start = cpu_now();
        let compressed = codec.compress(level, payload)?;
        let compress_warmup = cpu_elapsed(warmup_start);

        let warmup_start = cpu_now();
        let restored = codec.decompress(level, &compressed, payload.len())?;
        let decompress_warmup = cpu_elapsed(warmup_start);
        if restored != payload {
            return Err(Error::RoundTrip);
        }

        let compress_reps = pass_repetitions(compress_warmup);
        let decompress_reps = pass_repetitions(decompress_warmup);

        let mut best_compress = Duration::MAX;
        let mut best_decompress = Duration::MAX;
        for _ in 0..passes {
            let start = cpu_now();
            for _ in 0..compress_reps {
                black_box(codec.compress(level, payload)?);
            }
            best_compress = best_compress.min(cpu_elapsed(start));

            let start = cpu_now();
            for _ in 0..decompress_reps {
                black_box(codec.decompress(level, &compressed, payload.len())?);
            }
            best_decompress = best_decompress.min(cpu_elapsed(start));
        }

        let weight = count as f64;
        total_bytes += payload.len() as f64 * weight;
        total_compress_seconds += (best_compress.as_secs_f64() / compress_reps as f64) * weight;
        total_decompress_seconds +=
            (best_decompress.as_secs_f64() / decompress_reps as f64) * weight;
    }

    Ok(CodecThroughput {
        compress_megabytes_per_second: megabytes_per_second(total_bytes, total_compress_seconds),
        decompress_megabytes_per_second: megabytes_per_second(
            total_bytes,
            total_decompress_seconds,
        ),
    })
}

fn pass_repetitions(warmup: Duration) -> u32 {
    let nanos = warmup.as_nanos();
    let target = MIN_PASS_CPU.as_nanos();
    if nanos == 0 {
        return MAX_PASS_REPS;
    }
    if nanos >= target {
        return 1;
    }
    let reps = target.div_ceil(nanos);
    u32::try_from(reps)
        .unwrap_or(MAX_PASS_REPS)
        .min(MAX_PASS_REPS)
}

fn megabytes_per_second(bytes: f64, seconds: f64) -> f64 {
    if bytes <= 0.0 || seconds <= 0.0 {
        return 0.0;
    }
    let rate = (bytes / 1_000_000.0) / seconds;
    (rate * 10.0).round() / 10.0
}

#[cfg(unix)]
#[derive(Clone, Copy)]
struct CpuMark(Duration);

#[cfg(unix)]
fn cpu_now() -> CpuMark {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid writable `timespec`.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
    if rc == 0 && ts.tv_sec >= 0 && ts.tv_nsec >= 0 {
        CpuMark(Duration::new(ts.tv_sec as u64, ts.tv_nsec as u32))
    } else {
        CpuMark(Duration::ZERO)
    }
}

#[cfg(unix)]
fn cpu_elapsed(start: CpuMark) -> Duration {
    cpu_now().0.saturating_sub(start.0)
}

#[cfg(not(unix))]
#[derive(Clone, Copy)]
struct CpuMark(std::time::Instant);

#[cfg(not(unix))]
fn cpu_now() -> CpuMark {
    CpuMark(std::time::Instant::now())
}

#[cfg(not(unix))]
fn cpu_elapsed(start: CpuMark) -> Duration {
    start.0.elapsed()
}

/// A deterministic 1 MB compressible sample used by the codec tests. Generated
/// in code (no third-party data), so it carries no attribution requirements.
/// Repetitive but not constant, so every codec compresses it to fewer bytes.
#[cfg(test)]
pub(crate) fn one_mb_sample() -> Vec<u8> {
    use std::io::Write;

    const LINE: &str = "the quick brown fox jumps over the lazy dog 0123456789 ";
    let mut out = Vec::with_capacity(1024 * 1024);
    let mut number = 0u32;
    while out.len() < 1024 * 1024 {
        writeln!(out, "{LINE}{number:08}").expect("writing to a Vec cannot fail");
        number += 1;
    }
    out.truncate(1024 * 1024);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_name_round_trips() {
        assert_eq!(Codec::from_name("snappy"), Some(Codec::Snappy));
        assert_eq!(Codec::from_name("zstd"), Some(Codec::Zstd));
        assert_eq!(Codec::from_name("lz4"), Some(Codec::Lz4));
        assert_eq!(Codec::from_name("gzip"), Some(Codec::Gzip));
        assert_eq!(Codec::from_name("lzo"), None);
    }

    #[test]
    fn names_are_stable() {
        assert_eq!(Codec::Snappy.name(), "snappy");
        assert_eq!(Codec::Zstd.name(), "zstd");
        assert_eq!(Codec::Lz4.name(), "lz4");
    }

    #[test]
    fn enum_dispatch_round_trips_all_codecs() {
        let src = one_mb_sample();
        for codec in Codec::all() {
            let level = codec.level_range().first_level as u8;
            let c = codec.compress(level, &src).unwrap();
            let d = codec.decompress(level, &c, src.len()).unwrap();
            assert_eq!(d, src, "{codec} round-trip mismatch");
        }
    }

    /// A frame is the standalone container: it starts with its codec's magic
    /// number, and it decodes without a declared capacity.
    #[test]
    fn frames_round_trip_through_their_magic() {
        let src = one_mb_sample();
        let zstd = [0x28, 0xb5, 0x2f, 0xfd];
        let lz4 = [0x04, 0x22, 0x4d, 0x18];
        for (codec, magic) in [(Codec::Zstd, &zstd[..]), (Codec::Lz4, &lz4[..])] {
            let frame = compress_frame(codec, 1, &src).unwrap();
            assert!(frame.starts_with(magic), "{codec} wrote no frame");
            assert!(frame.len() < src.len(), "{codec} frame is no smaller");
            assert_eq!(decompress_frame(codec, &frame).unwrap(), src);
        }
        assert!(matches!(
            compress_frame(Codec::Snappy, 1, b"x"),
            Err(Error::Frame { .. })
        ));
    }

    #[test]
    fn measure_throughput_reports_positive_rates() {
        let src = one_mb_sample();
        let throughput = measure_throughput(Codec::Snappy, 1, &src, 3).unwrap();
        assert!(throughput.compress_megabytes_per_second > 0.0);
        assert!(throughput.decompress_megabytes_per_second > 0.0);
    }

    #[test]
    fn out_of_range_level_is_an_error() {
        assert!(matches!(
            Codec::Zstd.compress(30, b"x"),
            Err(Error::Level { .. })
        ));
        assert!(matches!(
            Codec::Zstd.compress(0, b"x"),
            Err(Error::Level { .. })
        ));
        assert!(matches!(
            Codec::Snappy.compress(2, b"x"),
            Err(Error::Level { .. })
        ));
    }

    #[test]
    fn snappy_compressible_input_shrinks() {
        let src = b"the quick brown fox jumps over the lazy dog ".repeat(16 * 1024);
        let c = Codec::Snappy.compress(1, &src).unwrap();
        assert!(c.len() < src.len());
    }

    #[test]
    fn zstd_higher_level_compresses_smaller() {
        let src = one_mb_sample();
        let c1 = Codec::Zstd.compress(1, &src).unwrap();
        let c3 = Codec::Zstd.compress(3, &src).unwrap();
        assert!(c3.len() <= c1.len(), "zstd-3 should be <= zstd-1 size");
    }

    #[test]
    fn lz4_compressible_input_shrinks() {
        let src = b"the quick brown fox jumps over the lazy dog ".repeat(16 * 1024);
        let c = Codec::Lz4.compress(1, &src).unwrap();
        assert!(c.len() < src.len());
    }

    #[test]
    fn gzip_compressible_input_shrinks() {
        let src = one_mb_sample();
        let c = Codec::Gzip.compress(6, &src).unwrap();
        assert!(c.len() < src.len());
    }
}

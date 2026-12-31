use std::{
    collections::{HashMap, HashSet},
    fs,
    path::Path,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::UNIX_EPOCH,
};

use bytemuck::cast_slice;
use crossbeam_channel::{Sender, bounded};
use geo::Point;
use image::{DynamicImage, GenericImageView, ImageBuffer, Rgb, Rgba};
use jiff::{Timestamp, tz::TimeZone};
use jpeg_decoder::Decoder as Tier2Decoder;
use libheif_rs::{ColorSpace, HeifContext, LibHeif, RgbChroma};
use rayon::prelude::*;
use sysinfo::System;
use walkdir::WalkDir;
use zune_jpeg::JpegDecoder as ZuneDecoder;

pub use crate::configs::RAW_EXTS;
use crate::{
    FileMetadata, GroupInfo, GroupStatus,
    configs::{GroupSortOrder, PdfConfig, SvgConfig},
    db::{
        AppContext, CachedCoefficients, DbUpdate, EnrichmentResult, HashValue, compute_meta_key,
        create_feature_update, create_pdq_hash_update,
    },
    exif_extract::{
        derive_location, extract_gps_lat_lon, format_dms_from_decimal, format_exif_value,
        get_altitude, get_date_str, get_exif_timestamp,
    },
    exif_types::{
        ExifValue, TAG_DERIVED_PDQ_QUALITY, TAG_DERIVED_TIMESTAMP, TAG_GPS_LATITUDE,
        TAG_GPS_LONGITUDE, TAG_ORIENTATION,
    },
    fileops,
    fileops::get_file_key,
    hamminghash::{HammingHash, MIHIndex, SparseBitSet},
    image_features::ImageFeatures,
    position, raw_exif,
    raw_exif::dms_to_decimal,
    system_time_to_timestamp,
};

const IMAGE_EXTS: &[&str] = &[
    "dds", "exr", "ff", "hdr", "ico", "pnm", "qoi", "gif", "jpg", "jpeg", "png", "webp", "bmp",
    "tiff", "tif", "avif", "heic", "heif", "tga", "pbm", // hayro-jpeg2000
    "jp2", "j2k", // image-extras
    "xbm", "xpm", "ora", "otb", "pcx", "sgi", "wbmp",
    // hayro pdf, jxl, resvg svg/svgz - update also load_image_fast_with_configs fast path
    "jxl", "pdf", "svg", "svgz",
];

trait BufReadSeek: std::io::BufRead + std::io::Seek {}
impl<T: std::io::BufRead + std::io::Seek> BufReadSeek for T {}

#[macro_export]
macro_rules! img_debug {
    ($($arg:tt)*) => {
        #[cfg(debug_assertions)]
        eprintln!($($arg)*);
    };
}

const BUDGET_PER_THREAD_BYTES: u64 = 1_500 * 1024 * 1024;
// Create an empty lock to hold our calculated thread count and byte limit.
static SMART_LIMITS: OnceLock<(usize, u64)> = OnceLock::new();
// Cache the constrained Rayon thread pool so scans reuse threads instead of spawning per call.
static SMART_POOL: OnceLock<Option<rayon::ThreadPool>> = OnceLock::new();

/// Calculates the safe number of threads and initializes the per-thread memory limit.
/// Uses OnceLock so the heavy computation only runs on the first call.
/// Must be called once during app startup, before any parallel image work.
pub fn init_smart_limits() -> usize {
    let &(threads, _) = SMART_LIMITS.get_or_init(|| {
        let total_ram_bytes = match System::new() {
            Ok(mut sys) => {
                sys.refresh_memory();
                sys.total_memory()
            },
            Err(e) => {
                eprintln!("[SYSTEM] Warning: Failed to initialize sysinfo: {e}");
                0
            },
        };

        let max_allowed_ram = (total_ram_bytes / 4).saturating_mul(3); // 75% global limit

        // How many 1.5GB decodes can fit in 75% of RAM?
        let mut target_threads = (max_allowed_ram / BUDGET_PER_THREAD_BYTES) as usize;

        // Get actual CPU cores
        let cpu_cores = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1);

        // Clamp the threads between 1 and max CPU cores
        target_threads = target_threads.clamp(1, cpu_cores);

        // Calculate per-thread memory limit (falls back to BUDGET_PER_THREAD_BYTES if RAM query returned 0)
        let limit_per_thread = max_allowed_ram
            .checked_div(target_threads as u64)
            .unwrap_or(0)
            .max(BUDGET_PER_THREAD_BYTES);

        eprintln!(
            "[SYSTEM] Smart Limits: Limiting to {}/{} cores. {} MB limit per thread.",
            target_threads,
            cpu_cores,
            limit_per_thread / 1_000_000
        );

        (target_threads, limit_per_thread)
    });
    threads
}

/// Returns the cached safe thread count (falls back to init if not yet called).
pub fn get_safe_thread_count() -> usize {
    SMART_LIMITS.get().map(|&(t, _)| t).unwrap_or_else(init_smart_limits)
}

pub fn get_image_memory_limit() -> u64 {
    SMART_LIMITS.get().map(|&(_, l)| l).unwrap_or(BUDGET_PER_THREAD_BYTES)
}

pub fn read_exif_data(path: &Path, preloaded_bytes: Option<&[u8]>) -> Option<exif::Exif> {
    let mut reader: Box<dyn BufReadSeek> = match preloaded_bytes {
        Some(bytes) => Box::new(std::io::Cursor::new(bytes)),
        None => {
            let file = fs::File::open(path).ok()?;
            Box::new(std::io::BufReader::new(file))
        },
    };

    let mut exif_reader = exif::Reader::new();
    exif_reader.continue_on_error(true);

    match exif_reader.read_from_container(&mut reader) {
        Ok(exif) => Some(exif),
        Err(exif::Error::PartialResult(partial)) => {
            let (exif, _errors) = partial.into_inner();
            #[cfg(debug_assertions)]
            for err in _errors {
                eprintln!("[DEBUG-EXIF-WARNING] Non-fatal parse warning: {err}");
            }
            Some(exif)
        },
        Err(err) => {
            eprintln!("[DEBUG-EXIF-ERROR] Fatal parse error on {:?}: {err}", path);
            None
        },
    }
}

/// True for container formats whose decoder (libheif) bakes the orientation
/// transform (irot/imir) into the decoded pixels. For these the embedded EXIF
/// Orientation tag must NOT be applied again by the viewer, or the image gets
/// rotated twice.
pub(crate) fn orientation_baked_into_pixels(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("heic") || e.eq_ignore_ascii_case("heif"))
}

fn orientation_from_exif(path: &Path, exif_data: &exif::Exif) -> u8 {
    if orientation_baked_into_pixels(path) {
        return 1;
    }
    if let Some(field) = exif_data.get_field(exif::Tag::Orientation, exif::In::PRIMARY)
        && let Some(v @ 1..=8) = field.value.get_uint(0)
    {
        return v as u8;
    }
    1
}

pub fn has_gps_time(path: &Path) -> bool {
    if let Some(exif) = read_exif_data(path, None) {
        return get_date_str(&exif, true).is_some();
    }
    false
}

/// Check if a tag name is a derived value (not a real EXIF tag)
fn is_derived_tag(name: &str) -> bool {
    name.eq_ignore_ascii_case("derivedcountry")
        || name.eq_ignore_ascii_case("country")
        || name.eq_ignore_ascii_case("derivedsunposition")
}

/// Get multiple EXIF tags as a vector of (tag_name, value) pairs.
/// For RAW files, falls back to rsraw when kamadak-exif fails.
///
/// Thread Safety: This function reads the file from disk, so it's safe to call
/// from multiple threads on different files. However, calling it on the same
/// file from multiple threads is safe but wasteful (duplicate I/O).
pub fn get_exif_tags(
    path: &Path,
    tag_names: &[String],
    decimal_coords: bool,
    use_gps_utc: bool,
) -> Vec<(String, String)> {
    let exif_data = read_exif_data(path, None);
    let is_raw = is_raw_ext(path);

    eprintln!(
        "[DEBUG-GET-EXIF-TAGS] path='{}', is_raw={}, kamadak_exif_ok={}",
        path.file_name().unwrap_or_default().to_string_lossy(),
        is_raw,
        exif_data.is_some()
    );

    // If kamadak-exif succeeded, use it
    if let Some(ref exif) = exif_data {
        return get_exif_tags_from_kamadak(exif, tag_names, decimal_coords, use_gps_utc);
    }

    // kamadak-exif failed - try rsraw for RAW files
    if is_raw
        && let Ok(data) = std::fs::read(path)
        && let Ok(raw) = rsraw::RawImage::open(&data)
    {
        return get_exif_tags_from_rsraw(&raw, tag_names, decimal_coords);
    }

    Vec::new()
}

/// Extract EXIF tags from kamadak-exif data.
fn get_exif_tags_from_kamadak(
    exif_data: &exif::Exif,
    tag_names: &[String],
    decimal_coords: bool,
    use_gps_utc: bool,
) -> Vec<(String, String)> {
    let mut results = Vec::with_capacity(tag_names.len());

    // Pre-extract GPS coordinates if needed for derived values
    let needs_gps = tag_names.iter().any(|t| is_derived_tag(t));
    let gps_coords = if needs_gps { extract_gps_lat_lon(exif_data) } else { None };

    // Pre-extract Data for Sun Position if needed
    let needs_sun = tag_names.iter().any(|t| t.eq_ignore_ascii_case("DerivedSunPosition"));
    let sun_alt_m = if needs_sun && gps_coords.is_some() { get_altitude(exif_data) } else { None };

    for tag_name in tag_names {
        // Check for derived tags first
        if let Some(derived_entries) =
            get_derived_value(tag_name, gps_coords, sun_alt_m, exif_data, use_gps_utc)
        {
            results.extend(derived_entries);
        } else if let Some((tag, in_value)) = parse_exif_tag_name(tag_name)
            && let Some(field) = exif_data.get_field(tag, in_value)
        {
            let value_str = format_exif_value(&field.value, tag, decimal_coords);
            results.push((tag_name.clone(), value_str));
        }
    }

    results
}

/// Extract EXIF tags from rsraw data (fallback for RAW files).
/// Maps rsraw's FullRawInfo fields to the requested tag names.
fn get_exif_tags_from_rsraw(
    raw: &rsraw::RawImage,
    tag_names: &[String],
    decimal_coords: bool,
) -> Vec<(String, String)> {
    let info = raw.full_info();
    let mut results = Vec::with_capacity(tag_names.len());
    let has_gps = raw_exif::raw_has_gps(raw);

    eprintln!(
        "[DEBUG-GET-EXIF-TAGS-RSRAW] make='{}', model='{}', iso={}, shutter={}, aperture={}, focal={}, has_gps={}",
        info.make, info.model, info.iso_speed, info.shutter, info.aperture, info.focal_len, has_gps
    );

    for tag_name in tag_names {
        let value = match tag_name.to_ascii_lowercase().as_str() {
            "make" => (!info.make.is_empty()).then(|| info.make.clone()),
            "model" => (!info.model.is_empty()).then(|| info.model.clone()),
            "software" => (!info.software.is_empty()).then(|| info.software.trim().to_string()),
            "artist" => (!info.artist.is_empty()).then(|| info.artist.clone()),
            "iso" | "isospeedratings" | "photographicsensitivity" => {
                (info.iso_speed > 0).then(|| format!("ISO {}", info.iso_speed))
            },
            "exposuretime" | "exposure" => {
                if info.shutter > 0.0 && info.shutter.is_finite() {
                    if info.shutter >= 1.0 {
                        Some(format!("{:.1}s", info.shutter))
                    } else {
                        Some(format!("1/{:.0}s", 1.0 / info.shutter))
                    }
                } else {
                    None
                }
            },
            "fnumber" | "aperture" => (info.aperture > 0.0 && info.aperture.is_finite())
                .then(|| format!("f/{:.1}", info.aperture)),
            "focallength" => (info.focal_len > 0.0 && info.focal_len.is_finite())
                .then(|| format!("{:.0}mm", info.focal_len)),
            "focallengthin35mmfilm" | "focallength35mm" => {
                (info.lens_info.focal_length_in_35mm_format > 0).then(|| {
                    format!("{}mm (35mm equiv)", info.lens_info.focal_length_in_35mm_format)
                })
            },
            "lensmodel" | "lens" => (!info.lens_info.lens_name.is_empty())
                .then(|| info.lens_info.lens_name.trim().to_string()),
            "lensmake" => {
                (!info.lens_info.lens_make.is_empty()).then(|| info.lens_info.lens_make.clone())
            },
            "datetime" | "datetimeoriginal" => raw_exif::get_timestamp_from_raw(raw)
                .and_then(|ts| Timestamp::from_second(ts).ok())
                .map(|ts| {
                    ts.to_zoned_datetime(TimeZone::system())
                        .strftime("%Y-%m-%d %H:%M:%S")
                        .to_string()
                }),
            "gpslatitude" => {
                if has_gps {
                    let lat = dms_to_decimal(&info.gps.latitude);
                    if lat.is_finite() {
                        if decimal_coords {
                            Some(format!("{lat:.6}°"))
                        } else {
                            Some(format_dms_from_decimal(lat, true))
                        }
                    } else {
                        None
                    }
                } else {
                    None
                }
            },
            "gpslongitude" => {
                if has_gps {
                    let lon = dms_to_decimal(&info.gps.longitude);
                    if lon.is_finite() {
                        if decimal_coords {
                            Some(format!("{lon:.6}°"))
                        } else {
                            Some(format_dms_from_decimal(lon, false))
                        }
                    } else {
                        None
                    }
                } else {
                    None
                }
            },
            "gpsaltitude" => {
                if has_gps && info.gps.altitude.is_finite() && info.gps.altitude.abs() > 0.0001 {
                    Some(format!("{:.1}m", info.gps.altitude))
                } else {
                    None
                }
            },
            "derivedcountry" | "country" => {
                if has_gps {
                    let lat = dms_to_decimal(&info.gps.latitude);
                    let lon = dms_to_decimal(&info.gps.longitude);
                    if lat.is_finite()
                        && lon.is_finite()
                        && (lat.abs() > 0.0001 || lon.abs() > 0.0001)
                    {
                        derive_location(lat, lon)
                    } else {
                        None
                    }
                } else {
                    None
                }
            },
            "orientation" => {
                let o = raw_exif::get_orientation_from_raw(raw);
                if o != 1 { Some(o.to_string()) } else { None }
            },
            // Skip derived sun position for rsraw (requires full timestamp parsing)
            "derivedsunposition" => None,
            // Skip other tags not available in rsraw
            _ => None,
        };

        if let Some(v) = value {
            results.push((tag_name.clone(), v));
        }
    }

    eprintln!("[DEBUG-GET-EXIF-TAGS-RSRAW]   Returning {} tags", results.len());
    results
}

/// Get derived values based on tag name and available data
/// Returns a vector because one derived tag (like SunPosition) might expand into multiple display lines
fn get_derived_value(
    tag_name: &str,
    gps_coords: Option<(f64, f64)>,
    sun_alt_m: Option<f64>,
    exif_data: &exif::Exif,
    use_gps_utc: bool,
) -> Option<Vec<(String, String)>> {
    if tag_name.eq_ignore_ascii_case("country") || tag_name.eq_ignore_ascii_case("derivedcountry") {
        let (lat, lon) = gps_coords?;
        let val = derive_location(lat, lon)?;
        Some(vec![("Country".to_string(), val)])
    } else if tag_name.eq_ignore_ascii_case("derivedsunposition") {
        let (lat, lon) = gps_coords?;
        let alt_m = sun_alt_m.unwrap_or(0.0);
        // Determine which time to use
        let mut date_str = None;
        let mut final_use_utc = false;

        if use_gps_utc {
            // Try GPS first
            if let Some(d) = get_date_str(exif_data, true) {
                date_str = Some(d);
                final_use_utc = true; // Success, we are using UTC
            }
        }

        // Fallback (or default) to Local time
        if date_str.is_none() {
            date_str = get_date_str(exif_data, false);
            // final_use_utc remains false
        }

        if let Some(d) = date_str
            && let Ok((elev, az, tz)) =
                position::sun_alt_and_azimuth(&d, lat, lon, Some(alt_m), final_use_utc)
        {
            Some(vec![
                ("Sun Position".to_string(), crate::position::format_sun_pos(elev, az)),
                ("TZ at GPS pos".to_string(), tz),
            ])
        } else {
            None
        }
    } else {
        None
    }
}

pub fn decode_heic(bytes: &[u8]) -> Result<DynamicImage, String> {
    let lib_heif = LibHeif::new();
    let ctx = HeifContext::read_from_bytes(bytes).map_err(|e| e.to_string())?;
    let handle = ctx.primary_image_handle().map_err(|e| e.to_string())?;

    let bit_depth = handle.luma_bits_per_pixel();
    if bit_depth == 0 || bit_depth > 16 {
        return Err(format!("HEIC: Unsupported bit depth {}", bit_depth));
    }
    let has_alpha = handle.has_alpha_channel();
    let channels = if has_alpha { 4usize } else { 3usize };

    let bytes_per_pixel = if bit_depth > 8 { channels.saturating_mul(2) } else { channels } as u64;
    let est_bytes = (handle.width() as u64)
        .saturating_mul(handle.height() as u64)
        .saturating_mul(bytes_per_pixel);
    if est_bytes > get_image_memory_limit() {
        return Err(format!(
            "HEIC: Dimensions {}x{} exceed memory limit",
            handle.width(),
            handle.height()
        ));
    }

    let chroma = match (bit_depth > 8, has_alpha) {
        (true, true) => RgbChroma::HdrRgbaLe,
        (true, false) => RgbChroma::HdrRgbLe,
        (false, true) => RgbChroma::Rgba,
        (false, false) => RgbChroma::Rgb,
    };

    let decoded =
        lib_heif.decode(&handle, ColorSpace::Rgb(chroma), None).map_err(|e| e.to_string())?;

    let planes = decoded.planes();
    let plane = planes.interleaved.ok_or_else(|| "HEIC: Missing interleaved plane".to_string())?;

    let width = plane.width as usize;
    let height = plane.height as usize;
    let width_u32 = u32::try_from(width).map_err(|_| "HEIC: Width exceeds u32".to_string())?;
    let height_u32 = u32::try_from(height).map_err(|_| "HEIC: Height exceeds u32".to_string())?;
    let stride = plane.stride;
    let data = plane.data;

    let samples_per_row =
        width.checked_mul(channels).ok_or_else(|| "HEIC: Width overflow".to_string())?;
    let total_samples = samples_per_row
        .checked_mul(height)
        .ok_or_else(|| "HEIC: Dimensions overflow".to_string())?;

    if bit_depth > 8 {
        let row_bytes_len = samples_per_row
            .checked_mul(2)
            .ok_or_else(|| "HEIC: Row byte length overflow".to_string())?;
        let min_buf_len = height
            .saturating_sub(1)
            .checked_mul(stride)
            .and_then(|v| v.checked_add(row_bytes_len))
            .ok_or_else(|| "HEIC: Buffer size overflow".to_string())?;

        if stride < row_bytes_len || data.len() < min_buf_len {
            return Err("HEIC: Plane buffer smaller than expected dimensions".to_string());
        }

        let mut out = Vec::with_capacity(total_samples);

        match bit_depth {
            10 => {
                for row in data.chunks(stride).take(height) {
                    let Some(row_bytes) = row.get(..row_bytes_len) else {
                        return Err("HEIC: Truncated plane row".to_string());
                    };
                    // 10-bit: (v << 6) | (v >> 4) maps 1023 -> 65535 exactly
                    out.extend(row_bytes.as_chunks::<2>().0.iter().map(|&c| {
                        let v = u16::from_le_bytes(c);
                        (v << 6) | (v >> 4)
                    }));
                }
            },
            12 => {
                for row in data.chunks(stride).take(height) {
                    let Some(row_bytes) = row.get(..row_bytes_len) else {
                        return Err("HEIC: Truncated plane row".to_string());
                    };
                    // 12-bit: (v << 4) | (v >> 8) maps 4095 -> 65535 exactly
                    out.extend(row_bytes.as_chunks::<2>().0.iter().map(|&c| {
                        let v = u16::from_le_bytes(c);
                        (v << 4) | (v >> 8)
                    }));
                }
            },
            16 => {
                for row in data.chunks(stride).take(height) {
                    let Some(row_bytes) = row.get(..row_bytes_len) else {
                        return Err("HEIC: Truncated plane row".to_string());
                    };
                    out.extend(row_bytes.as_chunks::<2>().0.iter().map(|&c| u16::from_le_bytes(c)));
                }
            },
            _ => {
                // Bit-replication scaling: scales an arbitrary N-bit value to standard 16-bit unorm (0..65535)
                let max_val = (1u32 << u32::from(bit_depth)).saturating_sub(1).max(1);
                let half_max = max_val / 2;
                for row in data.chunks(stride).take(height) {
                    let Some(row_bytes) = row.get(..row_bytes_len) else {
                        return Err("HEIC: Truncated plane row".to_string());
                    };
                    out.extend(row_bytes.as_chunks::<2>().0.iter().map(|&c| {
                        let v = u32::from(u16::from_le_bytes(c));
                        v.saturating_mul(65535)
                            .saturating_add(half_max)
                            .checked_div(max_val)
                            .unwrap_or(0)
                            .min(65535) as u16
                    }));
                }
            },
        }

        if has_alpha {
            let buf = ImageBuffer::<Rgba<u16>, _>::from_raw(width_u32, height_u32, out)
                .ok_or_else(|| "Failed to construct ImageRgba16 buffer".to_string())?;
            Ok(DynamicImage::ImageRgba16(buf))
        } else {
            let buf = ImageBuffer::<Rgb<u16>, _>::from_raw(width_u32, height_u32, out)
                .ok_or_else(|| "Failed to construct ImageRgb16 buffer".to_string())?;
            Ok(DynamicImage::ImageRgb16(buf))
        }
    } else {
        let min_buf_len = height
            .saturating_sub(1)
            .checked_mul(stride)
            .and_then(|v| v.checked_add(samples_per_row))
            .ok_or_else(|| "HEIC: Buffer size overflow".to_string())?;

        if stride < samples_per_row || data.len() < min_buf_len {
            return Err("HEIC: Plane buffer smaller than expected dimensions".to_string());
        }

        let out = if stride == samples_per_row {
            data.get(..total_samples)
                .ok_or_else(|| "HEIC: Plane buffer smaller than expected dimensions".to_string())?
                .to_vec()
        } else {
            let mut out = Vec::with_capacity(total_samples);
            for row in data.chunks(stride).take(height) {
                let Some(row_bytes) = row.get(..samples_per_row) else {
                    return Err("HEIC: Truncated plane row".to_string());
                };
                out.extend_from_slice(row_bytes);
            }
            out
        };

        if has_alpha {
            let buf = ImageBuffer::<Rgba<u8>, _>::from_raw(width_u32, height_u32, out)
                .ok_or_else(|| "Failed to construct ImageRgba8 buffer".to_string())?;
            Ok(DynamicImage::ImageRgba8(buf))
        } else {
            let buf = ImageBuffer::<Rgb<u8>, _>::from_raw(width_u32, height_u32, out)
                .ok_or_else(|| "Failed to construct ImageRgb8 buffer".to_string())?;
            Ok(DynamicImage::ImageRgb8(buf))
        }
    }
}

pub fn load_image_fast(path: &Path, bytes: &[u8]) -> Result<image::DynamicImage, String> {
    load_image_fast_with_configs(path, bytes, PdfConfig::default(), SvgConfig::default())
}

pub fn load_image_fast_with_configs(
    path: &Path,
    bytes: &[u8],
    pdf_config: PdfConfig,
    svg_config: SvgConfig,
) -> Result<image::DynamicImage, String> {
    let ext = path.extension().and_then(|e| e.to_str()).unwrap_or_default();

    img_debug!("[load_image_fast] ext={} bytes={}", ext, bytes.len());

    // Explicitly reject RAWs here so they are handled by the RAW-specific logic
    if RAW_EXTS.iter().any(|&r| ext.eq_ignore_ascii_case(r)) {
        return Err("RAW formats handled elsewhere".to_string());
    }

    let mem_limit = get_image_memory_limit();

    // Helper closure to construct DynamicImage from decoded 8-bit buffers without duplication
    let build_8bit_image =
        |w: u32, h: u32, pixels: Vec<u8>, decoder_label: &str| -> Option<DynamicImage> {
            let wh = (w as usize).checked_mul(h as usize)?;
            let len = pixels.len();
            if len == wh {
                let buf = image::ImageBuffer::<image::Luma<u8>, _>::from_raw(w, h, pixels)?;
                eprintln!(
                    "[DEBUG-LOAD] {:?} -> {} (Grayscale)",
                    path.file_name().unwrap_or_default(),
                    decoder_label
                );
                Some(image::DynamicImage::ImageLuma8(buf))
            } else if len == wh.checked_mul(3)? {
                let buf = image::ImageBuffer::<image::Rgb<u8>, _>::from_raw(w, h, pixels)?;
                eprintln!(
                    "[DEBUG-LOAD] {:?} -> {} (RGB)",
                    path.file_name().unwrap_or_default(),
                    decoder_label
                );
                Some(image::DynamicImage::ImageRgb8(buf))
            } else if len == wh.checked_mul(4)? {
                let buf = image::ImageBuffer::<image::Rgba<u8>, _>::from_raw(w, h, pixels)?;
                eprintln!(
                    "[DEBUG-LOAD] {:?} -> {} (RGBA/CMYK)",
                    path.file_name().unwrap_or_default(),
                    decoder_label
                );
                Some(image::DynamicImage::ImageRgba8(buf))
            } else {
                None
            }
        };

    if ext.eq_ignore_ascii_case("jpg") || ext.eq_ignore_ascii_case("jpeg") {
        // TIER 1: Zune-JPEG
        let mut zune = ZuneDecoder::new(std::io::Cursor::new(bytes));
        if zune.decode_headers().is_ok()
            && let Some(info) = zune.info()
        {
            let est_bytes =
                (info.width as u64).saturating_mul(info.height as u64).saturating_mul(4);
            if est_bytes > mem_limit {
                return Err(format!(
                    "JPEG dimensions {}x{} exceed memory limit",
                    info.width, info.height
                ));
            }
            if let Ok(pixels) = zune.decode()
                && let Some(img) =
                    build_8bit_image(info.width as u32, info.height as u32, pixels, "Zune-JPEG")
            {
                return Ok(img);
            }
        }

        // TIER 2: jpeg-decoder (Fallback)
        let mut decoder = Tier2Decoder::new(std::io::Cursor::new(bytes));
        if decoder.read_info().is_ok()
            && let Some(info) = decoder.info()
        {
            let est_bytes =
                (info.width as u64).saturating_mul(info.height as u64).saturating_mul(4);
            if est_bytes > mem_limit {
                return Err(format!(
                    "JPEG dimensions {}x{} exceed memory limit",
                    info.width, info.height
                ));
            }
            if let Ok(pixels) = decoder.decode()
                && let Some(img) = build_8bit_image(
                    info.width as u32,
                    info.height as u32,
                    pixels,
                    "jpeg-decoder (Fallback)",
                )
            {
                return Ok(img);
            }
        }
    } else if ext.eq_ignore_ascii_case("jxl") {
        use std::io::Cursor;

        use image::ImageDecoder;
        use jxl_oxide::integration::JxlDecoder;

        img_debug!("[jxl] attempting decode");

        let decoder = JxlDecoder::new(Cursor::new(bytes)).map_err(|e| {
            img_debug!("[jxl] decoder init failed: {:?}", e);
            format!("JXL decoder init failed: {:?}", e)
        })?;

        let (w, h) = decoder.dimensions();
        img_debug!("[jxl] dimensions: {}x{}", w, h);

        if decoder.total_bytes() > mem_limit {
            return Err(format!("JXL dimensions {}x{} exceed memory limit", w, h));
        }

        return DynamicImage::from_decoder(decoder).map_err(|e| {
            img_debug!("[jxl] decode failed: {:?}", e);
            format!("JXL decode failed: {:?}", e)
        });
    } else if ext.eq_ignore_ascii_case("pdf") {
        img_debug!("[pdf] attempting hayro decode");
        return crate::pdf_render::render_pdf_first_page(bytes, pdf_config, mem_limit).inspect_err(
            |_e| {
                img_debug!("[pdf] decode failed: {}", _e);
            },
        );
    } else if ext.eq_ignore_ascii_case("svg") || ext.eq_ignore_ascii_case("svgz") {
        img_debug!("[svg] attempting resvg decode");
        return crate::svg_render::render_svg(bytes, svg_config, mem_limit).inspect_err(|_e| {
            img_debug!("[svg] decode failed: {}", _e);
        });
    } else if ext.eq_ignore_ascii_case("tif") || ext.eq_ignore_ascii_case("tiff") {
        use std::io::Cursor;

        eprintln!(
            "[DEBUG-TIFF] Attempting image crate wrapper for {:?}",
            path.file_name().unwrap_or_default()
        );

        match image::codecs::tiff::TiffDecoder::new(Cursor::new(bytes)) {
            Ok(decoder) => {
                use image::ImageDecoder;
                let total_bytes = decoder.total_bytes();
                if total_bytes > mem_limit {
                    return Err(format!("TIFF size {} bytes exceeds memory limit", total_bytes));
                }
                if decoder.color_type() == image::ColorType::Rgb8 {
                    let (w, h) = decoder.dimensions();
                    if let Ok(buf_len) = usize::try_from(total_bytes) {
                        let mut buffer = vec![0u8; buf_len];
                        if decoder.read_image(&mut buffer).is_ok()
                            && let Some(buf) =
                                image::ImageBuffer::<image::Rgb<u8>, _>::from_raw(w, h, buffer)
                        {
                            return Ok(image::DynamicImage::ImageRgb8(buf));
                        }
                    }
                } else if let Ok(img) = image::DynamicImage::from_decoder(decoder) {
                    return Ok(img);
                }
            },
            Err(e) => {
                eprintln!(
                    "[DEBUG-TIFF] Wrapper failed: {}. Falling back to native tiff crate...",
                    e
                );

                // 2. NATIVE TIFF BYPASS: Handles JPEG-compressed YCbCr
                if let Ok(mut native_decoder) = tiff::decoder::Decoder::new(Cursor::new(bytes)) {
                    let is_ycbcr =
                        matches!(native_decoder.colortype(), Ok(tiff::ColorType::YCbCr(_)));

                    if let Ok((w, h)) = native_decoder.dimensions()
                        && let Some(wh) = (w as usize).checked_mul(h as usize)
                        && (wh.saturating_mul(4) as u64) <= mem_limit
                        && let Ok(tiff::decoder::DecodingResult::U8(mut data)) =
                            native_decoder.read_image()
                    {
                        let expected_rgb_len = wh.saturating_mul(3);
                        let expected_rgba_len = wh.saturating_mul(4);

                        if data.len() == expected_rgb_len {
                            if is_ycbcr {
                                eprintln!(
                                    "[DEBUG-TIFF] Converting raw YCbCr bytes to RGB in-place..."
                                );
                                for chunk in data.as_chunks_mut::<3>().0 {
                                    let y = chunk[0] as f32;
                                    let cb = chunk[1] as f32 - 128.0;
                                    let cr = chunk[2] as f32 - 128.0;

                                    chunk[0] = (y + 1.402 * cr).clamp(0.0, 255.0) as u8;
                                    chunk[1] =
                                        (y - 0.344136 * cb - 0.714136 * cr).clamp(0.0, 255.0) as u8;
                                    chunk[2] = (y + 1.772 * cb).clamp(0.0, 255.0) as u8;
                                }
                            }

                            if let Some(buf) =
                                image::ImageBuffer::<image::Rgb<u8>, _>::from_raw(w, h, data)
                            {
                                eprintln!("[DEBUG-TIFF] Native bypass SUCCESS: RGB8");
                                return Ok(image::DynamicImage::ImageRgb8(buf));
                            }
                        } else if data.len() == expected_rgba_len
                            && let Some(buf) =
                                image::ImageBuffer::<image::Rgba<u8>, _>::from_raw(w, h, data)
                        {
                            eprintln!("[DEBUG-TIFF] Native bypass SUCCESS: RGBA8");
                            return Ok(image::DynamicImage::ImageRgba8(buf));
                        }
                    }
                } else {
                    eprintln!("[DEBUG-TIFF] Native tiff decoder also rejected the file.");
                }
            },
        }
    } else if ext.eq_ignore_ascii_case("heic") || ext.eq_ignore_ascii_case("heif") {
        return decode_heic(bytes);
    }

    // This handles AVIF, WebP, PCX etc (image-extras) and corrupted/misnamed files.
    eprintln!("[DEBUG-LOAD] {:?} -> Fallback (image crate)", path.file_name().unwrap_or_default());

    // Chain with_guessed_format(). If it fails (IO error), fallback to a fresh reader.
    let mut reader = image::ImageReader::new(std::io::Cursor::new(bytes))
        .with_guessed_format()
        .unwrap_or_else(|_| image::ImageReader::new(std::io::Cursor::new(bytes)));

    if reader.format().is_none()
        && let Ok(fmt) = image::ImageFormat::from_path(path)
    {
        reader.set_format(fmt);
    }

    let mut custom_limits = image::Limits::default();
    custom_limits.max_alloc = Some(mem_limit);
    reader.limits(custom_limits);

    reader.decode().map_err(|e| e.to_string())
}

/// Parse a tag name string into an exif::Tag and exif::In
fn parse_exif_tag_name(name: &str) -> Option<(exif::Tag, exif::In)> {
    // Common EXIF tags - add more as needed
    let tag = match name.to_ascii_lowercase().as_str() {
        "make" => exif::Tag::Make,
        "model" => exif::Tag::Model,
        "orientation" => exif::Tag::Orientation,
        "datetime" | "datetimeoriginal" => exif::Tag::DateTimeOriginal,
        "datetimedigitized" => exif::Tag::DateTimeDigitized,
        "exposuretime" | "exposure" => exif::Tag::ExposureTime,
        "fnumber" | "aperture" => exif::Tag::FNumber,
        "iso" | "isospeedratings" | "photographicsensitivity" => exif::Tag::PhotographicSensitivity,
        "focallength" => exif::Tag::FocalLength,
        "focallengthin35mmfilm" | "focallength35mm" => exif::Tag::FocalLengthIn35mmFilm,
        "exposureprogram" => exif::Tag::ExposureProgram,
        "meteringmode" => exif::Tag::MeteringMode,
        "flash" => exif::Tag::Flash,
        "whitebalance" => exif::Tag::WhiteBalance,
        "lensmodel" | "lens" => exif::Tag::LensModel,
        "lensmake" => exif::Tag::LensMake,
        "software" => exif::Tag::Software,
        "artist" => exif::Tag::Artist,
        "copyright" => exif::Tag::Copyright,
        "imagewidth" | "pixelxdimension" => exif::Tag::PixelXDimension,
        "imageheight" | "pixelydimension" => exif::Tag::PixelYDimension,
        "gpslatitude" => exif::Tag::GPSLatitude,
        "gpslongitude" => exif::Tag::GPSLongitude,
        "gpsaltitude" => exif::Tag::GPSAltitude,
        "gpstimestamp" => exif::Tag::GPSTimeStamp,
        "gpsdatestamp" => exif::Tag::GPSDateStamp,
        "exposurebias" | "exposurebiasvalue" => exif::Tag::ExposureBiasValue,
        "colorspace" => exif::Tag::ColorSpace,
        "scenetype" => exif::Tag::SceneType,
        "subjectdistance" => exif::Tag::SubjectDistance,
        "digitalzoomratio" => exif::Tag::DigitalZoomRatio,
        "contrast" => exif::Tag::Contrast,
        "saturation" => exif::Tag::Saturation,
        "sharpness" => exif::Tag::Sharpness,
        _ => return None,
    };

    Some((tag, exif::In::PRIMARY))
}

/// Returns a list of all supported EXIF tag names that can be used in configuration
pub fn get_supported_exif_tags() -> Vec<(&'static str, &'static str)> {
    vec![
        ("Make", "Camera manufacturer"),
        ("Model", "Camera model"),
        ("LensModel", "Lens model name"),
        ("LensMake", "Lens manufacturer"),
        ("DateTime", "Date/time original (alias for DateTimeOriginal)"),
        ("DateTimeOriginal", "Date/time when photo was taken"),
        ("DateTimeDigitized", "Date/time when photo was digitized"),
        ("GPSTimeStamp", "Time of last GPS sync in UTC"),
        ("GPSDateStamp", "Date of last GPS sync in UTC"),
        ("ExposureTime", "Exposure time (shutter speed)"),
        ("Exposure", "Exposure time (alias)"),
        ("FNumber", "F-number (aperture)"),
        ("Aperture", "F-number (alias)"),
        ("ISO", "ISO sensitivity"),
        ("ISOSpeedRatings", "ISO sensitivity (alias)"),
        ("PhotographicSensitivity", "ISO sensitivity (alias)"),
        ("FocalLength", "Focal length in mm"),
        ("FocalLengthIn35mmFilm", "Focal length equivalent in 35mm"),
        ("FocalLength35mm", "Focal length equivalent in 35mm (alias)"),
        ("ExposureProgram", "Exposure program mode"),
        ("MeteringMode", "Metering mode"),
        ("Flash", "Flash status"),
        ("WhiteBalance", "White balance mode"),
        ("ExposureBias", "Exposure bias/compensation"),
        ("ExposureBiasValue", "Exposure bias/compensation (alias)"),
        ("Software", "Software used"),
        ("Artist", "Artist/creator"),
        ("Copyright", "Copyright information"),
        ("Orientation", "Image orientation (1-8)"),
        ("ImageWidth", "Image width in pixels"),
        ("PixelXDimension", "Image width in pixels (alias)"),
        ("ImageHeight", "Image height in pixels"),
        ("PixelYDimension", "Image height in pixels (alias)"),
        ("ColorSpace", "Color space"),
        ("SceneType", "Scene type"),
        ("SubjectDistance", "Subject distance"),
        ("DigitalZoomRatio", "Digital zoom ratio"),
        ("Contrast", "Contrast setting"),
        ("Saturation", "Saturation setting"),
        ("Sharpness", "Sharpness setting"),
        ("GPSLatitude", "GPS latitude"),
        ("GPSLongitude", "GPS longitude"),
        ("GPSAltitude", "GPS altitude"),
        // Derived values (computed from other EXIF data)
        ("DerivedCountry", "Country name derived from GPS coordinates"),
        ("DerivedSunPosition", "Sun Altitude and Azimuth calculated from time & location"),
    ]
}

fn get_resolution(
    path: &Path,
    bytes: Option<&[u8]>,
    pdf_config: PdfConfig,
    svg_config: SvgConfig,
) -> Option<(u32, u32)> {
    // 1. Handle RAW images
    if is_raw_ext(path) {
        let data_cow;
        let data_slice = match bytes {
            Some(b) => b,
            None => {
                data_cow = fs::read(path).ok()?;
                &data_cow
            },
        };

        if let Ok(raw) = rsraw::RawImage::open(data_slice) {
            return Some((raw.width(), raw.height()));
        }
        return None;
    }

    // 2. Handle HEIC/HEIF and TIFF specifically
    if let Some(ext) = path.extension().and_then(|s| s.to_str()) {
        if ext.eq_ignore_ascii_case("heic") || ext.eq_ignore_ascii_case("heif") {
            let data_cow;
            let ctx = match bytes {
                Some(b) => HeifContext::read_from_bytes(b).ok()?,
                None => match path.to_str() {
                    Some(s) => HeifContext::read_from_file(s).ok()?,
                    None => {
                        data_cow = fs::read(path).ok()?;
                        HeifContext::read_from_bytes(&data_cow).ok()?
                    },
                },
            };

            if let Ok(handle) = ctx.primary_image_handle() {
                return Some((handle.width(), handle.height()));
            }
        }

        // 2.5 Handle TIFF specifically to bypass ImageReader color space limits
        if ext.eq_ignore_ascii_case("tif") || ext.eq_ignore_ascii_case("tiff") {
            let reader_obj: Box<dyn BufReadSeek> = match bytes {
                Some(b) => Box::new(std::io::Cursor::new(b)),
                None => Box::new(std::io::BufReader::new(fs::File::open(path).ok()?)),
            };

            if let Ok(decoder) = image::codecs::tiff::TiffDecoder::new(reader_obj) {
                use image::ImageDecoder;
                return Some(decoder.dimensions());
            }
        }

        // 2.6 Handle PDF page dimensions without full rasterization
        if ext.eq_ignore_ascii_case("pdf") {
            let data_cow;
            let data_slice = match bytes {
                Some(b) => b,
                None => {
                    data_cow = fs::read(path).ok()?;
                    &data_cow
                },
            };
            return crate::pdf_render::pdf_first_page_resolution(data_slice, pdf_config);
        }

        // 2.7 Handle SVG/SVGZ dimensions without full rasterization
        if ext.eq_ignore_ascii_case("svg") || ext.eq_ignore_ascii_case("svgz") {
            let data_cow;
            let data_slice = match bytes {
                Some(b) => b,
                None => {
                    data_cow = fs::read(path).ok()?;
                    &data_cow
                },
            };
            return crate::svg_render::svg_resolution(
                data_slice,
                svg_config,
                get_image_memory_limit(),
            );
        }
    }

    // 3. Handle Standard Formats
    let reader_obj: Box<dyn BufReadSeek> = match bytes {
        Some(b) => Box::new(std::io::Cursor::new(b)),
        None => {
            let file = fs::File::open(path).ok()?;
            Box::new(std::io::BufReader::new(file))
        },
    };

    if let Ok(reader) = image::ImageReader::new(reader_obj).with_guessed_format()
        && let Ok(dims) = reader.into_dimensions()
    {
        return Some(dims);
    }

    None
}

/// Helper to run a closure inside the cached constrained Rayon thread pool without panicking
/// if OS thread creation fails (falls back to running on the current/global pool).
fn run_in_smart_pool<OP, R>(op: OP) -> R
where
    OP: FnOnce() -> R + Send,
    R: Send,
{
    let pool = SMART_POOL.get_or_init(|| {
        let safe_threads = get_safe_thread_count();
        match rayon::ThreadPoolBuilder::new().num_threads(safe_threads).build() {
            Ok(pool) => Some(pool),
            Err(e) => {
                eprintln!("[WARN] Failed to build custom thread pool ({}), using fallback", e);
                None
            },
        }
    });
    match pool {
        Some(pool) => pool.install(op),
        None => op(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanConfig {
    pub paths: Vec<String>,
    pub rehash: bool,
    pub similarity: u32,
    pub group_by: String,
    pub group_sort: GroupSortOrder,
    pub identical_first: bool,
    pub extensions: Vec<String>,
    pub ignore_same_stem: bool,
    pub calc_pixel_hash: bool,
}

#[derive(Clone)]
struct ScannedFile {
    pub path: std::path::PathBuf,
    pub size: u64,
    pub modified: Timestamp,
    pub resolution: Option<(u32, u32)>,
    pub content_hash: [u8; 32],
    pub orientation: u8,
    pub gps_pos: Option<Point<f64>>,
    pub unique_file_id: u128,
    pub pdqhash: Option<[u8; 32]>,
    pub pdq_features: Option<Arc<crate::pdqhash::PdqFeatures>>,
    pub pdq_quality: Option<u16>,
    pub pixel_hash: Option<[u8; 32]>,
    pub exif_timestamp: Option<i64>,
}

impl ScannedFile {
    fn to_file_metadata(&self) -> FileMetadata {
        FileMetadata {
            path: self.path.clone(),
            size: self.size,
            modified: self.modified,
            pdqhash: self.pdqhash,
            pdq_quality: self.pdq_quality,
            resolution: self.resolution,
            content_hash: self.content_hash,
            orientation: self.orientation,
            gps_pos: self.gps_pos,
            unique_file_id: self.unique_file_id,
            pixel_hash: self.pixel_hash,
            exif_timestamp: self.exif_timestamp,
        }
    }
}

/// Canonicalizes `path` and inserts it into `seen_paths`, returning `Some(canonical)` if new.
fn canonicalize_unique_image(
    path: &Path,
    seen_paths: &mut HashSet<std::path::PathBuf>,
) -> Option<std::path::PathBuf> {
    if is_image_ext(path)
        && let Ok(canonical) = path.canonicalize()
        && seen_paths.insert(canonical.clone())
    {
        Some(canonical)
    } else {
        None
    }
}

pub fn scan_and_group(
    config: &ScanConfig,
    ctx: &AppContext,
    progress_tx: Option<Sender<(usize, usize)>>,
) -> (Vec<Vec<FileMetadata>>, Vec<GroupInfo>) {
    use std::time::Instant;

    let ctx_ref = ctx;
    let force_rehash = config.rehash;

    let mut all_files = Vec::new();
    let mut seen_paths = HashSet::new();
    for path_str in &config.paths {
        let path = Path::new(path_str);
        if path.is_dir() {
            for entry in WalkDir::new(path).into_iter().filter_map(|e| e.ok()) {
                if entry.path().is_file()
                    && let Some(canonical) =
                        canonicalize_unique_image(entry.path(), &mut seen_paths)
                {
                    all_files.push(canonical);
                }
            }
        } else if path.is_file()
            && let Some(canonical) = canonicalize_unique_image(path, &mut seen_paths)
        {
            all_files.push(canonical);
        }
    }

    if all_files.is_empty() {
        return (Vec::new(), Vec::new());
    }

    let total_files = all_files.len();
    if let Some(tx) = &progress_tx {
        let _ = tx.send((0, total_files));
    }

    let hash_start = Instant::now();
    let (tx, rx) = bounded(4096);
    let db_handle = match ctx.start_db_writer(rx) {
        Ok(h) => Some(h),
        Err(e) => {
            eprintln!("[ERROR] Failed to spawn DB writer thread ({e}); scanning without caching");
            None
        },
    };
    let processed_count = AtomicUsize::new(0);

    // Run the heavy parsing inside the constrained pool
    let mut valid_files: Vec<ScannedFile> = run_in_smart_pool(|| {
        all_files
            .par_iter()
            .filter_map(|path| {
                if let Some(prog_tx) = &progress_tx {
                    let current = processed_count.fetch_add(1, Ordering::Relaxed).saturating_add(1);
                    if current.is_multiple_of(10) || current == total_files {
                        let _ = prog_tx.send((current, total_files));
                    }
                }

                let metadata = fs::metadata(path).ok()?;
                let size = metadata.len();
                let mtime = metadata.modified().ok().unwrap_or(UNIX_EPOCH);
                let mtime_utc = system_time_to_timestamp(mtime);
                let mtime_ns =
                    u64::try_from(mtime.duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos())
                        .unwrap_or(u64::MAX);
                let unique_file_id = fileops::get_file_key(path)?;

                let meta_key = compute_meta_key(&ctx_ref.meta_key, mtime_ns, size, unique_file_id);
                let mut pdqhash: Option<[u8; 32]> = None;
                let mut pdq_features: Option<Arc<crate::pdqhash::PdqFeatures>> = None;
                let mut pdq_quality: Option<u16> = None;
                // IMPORTANT: new_meta tracks updates to the file_metadata DB.
                // Even if we hit the cache, we MUST set this to refresh the timestamp.
                let mut new_meta = None;

                let mut new_hash = None;
                let mut new_features = None;
                let mut new_coeffs = None;
                let mut resolution = None;
                let mut ck = [0u8; 32];
                let mut orientation = 1;
                let mut gps_pos = None;
                let mut exif_timestamp: Option<i64> = None;
                let mut pdq_cached = false;
                let mut cache_hit_full = false;
                let mut pixel_hash: Option<[u8; 32]> = None;
                let mut new_pixel = None;

                let mut metadata_hit = false;
                if !force_rehash && let Ok(Some(ch)) = ctx_ref.get_content_hash(&meta_key) {
                    metadata_hit = true;
                    ck = ch;
                    // Refresh timestamp
                    new_meta = Some((meta_key, ck));
                    if let Ok(Some(h)) = ctx_ref.get_pdqhash(&ch) {
                        pdqhash = Some(h);
                        if let Ok(Some(feats)) = ctx_ref.get_features(&ch) {
                            resolution = Some((feats.width, feats.height));
                            orientation = feats.orientation();
                            gps_pos = feats.gps_pos();
                            pdq_quality = feats.pdq_quality();
                            exif_timestamp = feats.exif_timestamp();

                            if let Ok(Some(coeff_vec)) = ctx_ref.get_coefficients(&ch)
                                && coeff_vec.len() == 256
                            {
                                let mut coeffs = [0.0; 256];
                                coeffs.copy_from_slice(&coeff_vec);
                                pdq_features = Some(Arc::new(crate::pdqhash::PdqFeatures {
                                    coefficients: coeffs,
                                }));
                                pdq_cached = true;
                                cache_hit_full = true;
                            }
                        }
                    }
                    if config.calc_pixel_hash {
                        if let Ok(Some(ph)) = ctx_ref.get_pixel_hash(&ch) {
                            pixel_hash = Some(ph);
                        } else {
                            cache_hit_full = false;
                        }
                    }
                    if cache_hit_full {
                        eprintln!("[CACHE-FULL] {:?}", path.display());
                    } else {
                        eprintln!(
                            "[CACHE-PARTIAL] Metadata found, but features/pixel_hash missing for {:?}",
                            path.display()
                        );
                    }
                }

                if !cache_hit_full {
                    if !metadata_hit {
                        eprintln!("[CACHE-MISS] New file: {:?}", path.display());
                    }
                    let Some(ref b) = fs::read(path).ok() else {
                        eprintln!("[ERROR] Failed to read file, skipping: {:?}", path.display());
                        return None;
                    };

                    let is_raw = is_raw_ext(path);
                    let mut parsed_raw = None;
                    let mut exif_data = None;

                    if !pdq_cached {
                        // Only parse EXIF / RAW metadata if PDQ features were NOT already cached
                        parsed_raw = if is_raw { rsraw::RawImage::open(b).ok() } else { None };
                        exif_data = read_exif_data(path, Some(b));

                        if let Some(ref exif) = exif_data {
                            if let Some((lat, lon)) = extract_gps_lat_lon(exif) {
                                gps_pos = Some(Point::new(lon, lat));
                            }
                            orientation = orientation_from_exif(path, exif);
                            exif_timestamp = get_exif_timestamp(exif);
                        } else if is_raw
                            && let Some(ref raw) = parsed_raw
                        {
                            if let Some(point) = raw_exif::get_gps_point_from_raw(raw) {
                                gps_pos = Some(point);
                            }
                            exif_timestamp = raw_exif::get_timestamp_from_raw(raw);
                            orientation = raw_exif::get_orientation_from_raw(raw);
                        }
                    } else if is_raw {
                        parsed_raw = rsraw::RawImage::open(b).ok();
                    }

                    if !metadata_hit {
                        let ch = blake3::keyed_hash(&ctx_ref.content_key, b);
                        ck = *ch.as_bytes();
                        new_meta = Some((meta_key, ck));
                    }

                    let mut img_for_hashing: Option<image::DynamicImage> = None;

                    if is_raw {
                        if resolution.is_none()
                            && let Some(ref raw) = parsed_raw
                        {
                            resolution = Some((raw.width(), raw.height()));
                        }

                        if let Some(mut raw) = parsed_raw
                            && let Ok(thumbs) = raw.extract_thumbs()
                            && let Some(thumb) = thumbs // Find largest JPEG thumbnail
                                .into_iter()
                                .filter(|t| matches!(t.format, rsraw::ThumbFormat::Jpeg))
                                .max_by_key(|t| (t.width as u64).saturating_mul(t.height as u64))
                        {
                            img_for_hashing =
                                load_image_fast(Path::new("raw_thumb.jpg"), &thumb.data).ok();
                        }
                    } else {
                        img_for_hashing = load_image_fast_with_configs(
                            path,
                            b,
                            ctx_ref.pdf_config,
                            ctx_ref.svg_config,
                        )
                        .ok();
                    }

                    if let Some(img) = &img_for_hashing {
                        if resolution.is_none() {
                            resolution = Some(img.dimensions());
                        }

                        if config.calc_pixel_hash && pixel_hash.is_none() {
                            // Calculate Pixel Hash of 16bit RGBA (Content Identical Check)
                            let rgba16 = img.to_rgba16();
                            let raw_u16 = rgba16.as_raw();
                            let raw_bytes: &[u8] = cast_slice(raw_u16);
                            let ph = *blake3::hash(raw_bytes).as_bytes();
                            eprintln!(
                                "[DEBUG-PIXEL_HASH 16BIT] {:?} : {}",
                                path.file_name().unwrap_or_default(),
                                hex::encode(ph)
                            );
                            pixel_hash = Some(ph);
                            new_pixel = Some((ck, ph));
                        }

                        if !pdq_cached
                            && let Some((features, quality)) =
                                crate::pdqhash::generate_pdq_features(img)
                        {
                            let hash = features.to_hash();
                            pdqhash = Some(hash);

                            let quality_100 = (quality * 100.0).round().clamp(0.0, 100.0) as u16;
                            pdq_quality = Some(quality_100);

                            let cached_coeffs =
                                CachedCoefficients { coefficients: features.coefficients.to_vec() };
                            pdq_features = Some(Arc::new(features));

                            let (w, h) = resolution.unwrap_or((0, 0));
                            let mut img_features = if let Some(ref exif) = exif_data {
                                crate::exif_extract::build_image_features(w, h, exif, true, false)
                            } else {
                                ImageFeatures::new(w, h)
                            };

                            if orientation_baked_into_pixels(path) {
                                img_features.insert_tag(TAG_ORIENTATION, ExifValue::Short(1));
                            } else if orientation != 1 {
                                img_features.insert_tag(
                                    TAG_ORIENTATION,
                                    ExifValue::Short(orientation as u16),
                                );
                            }

                            if let Some(pos) = gps_pos {
                                img_features
                                    .insert_tag(TAG_GPS_LATITUDE, ExifValue::Float(pos.y()));
                                img_features
                                    .insert_tag(TAG_GPS_LONGITUDE, ExifValue::Float(pos.x()));
                            }

                            if let Some(ts) = exif_timestamp {
                                img_features
                                    .insert_tag(TAG_DERIVED_TIMESTAMP, ExifValue::Long64(ts));
                            }

                            img_features.insert_tag(
                                TAG_DERIVED_PDQ_QUALITY,
                                ExifValue::Short(quality_100),
                            );

                            if new_hash.is_none() {
                                new_hash = Some((ck, HashValue::PdqHash(hash)));
                            }
                            new_features = Some((ck, img_features));
                            new_coeffs = Some((ck, cached_coeffs));
                        }
                    } else if resolution.is_none() && !is_raw {
                        resolution =
                            get_resolution(path, Some(b), ctx_ref.pdf_config, ctx_ref.svg_config);
                    }
                }

                if new_meta.is_some()
                    || new_hash.is_some()
                    || new_features.is_some()
                    || new_coeffs.is_some()
                    || new_pixel.is_some()
                {
                    let _ = tx.send((new_meta, new_hash, new_features, new_coeffs, new_pixel));
                }

                Some(ScannedFile {
                    path: path.clone(),
                    size,
                    modified: mtime_utc,
                    resolution,
                    content_hash: ck,
                    orientation,
                    gps_pos,
                    unique_file_id,
                    pdqhash,
                    pdq_quality,
                    pdq_features,
                    pixel_hash,
                    exif_timestamp,
                })
            })
            .collect()
    });

    drop(tx);
    if let Some(handle) = db_handle
        && let Err(e) = handle.join()
    {
        eprintln!("[ERROR] DB writer thread panicked: {:?}", e);
    }

    // Deduplicate PDQ Features for Hardlinks
    let mut feature_cache: HashMap<u128, Arc<crate::pdqhash::PdqFeatures>> = HashMap::new();

    for file in valid_files.iter_mut() {
        let unique_file_id = file.unique_file_id;
        if let Some(features) = &file.pdq_features {
            if let Some(cached) = feature_cache.get(&unique_file_id) {
                file.pdq_features = Some(cached.clone());
            } else {
                feature_cache.insert(unique_file_id, features.clone());
            }
        }
    }

    let hash_elapsed = hash_start.elapsed();
    eprintln!(
        "[DEBUG] PDQ hashes loaded: {} in {:.3}s",
        valid_files.len(),
        hash_elapsed.as_secs_f64()
    );

    let group_start = Instant::now();
    let (mut processed_groups, mut processed_infos, comparison_count) =
        group_with_pdqhash(&valid_files, config);
    let group_elapsed = group_start.elapsed();

    eprintln!(
        "[DEBUG] Grouping: {} groups found in {:.2}s ({} comparisons)",
        processed_groups.len(),
        group_elapsed.as_secs_f64(),
        comparison_count
    );

    sort_duplicate_groups(
        &mut processed_groups,
        &mut processed_infos,
        config.group_sort,
        config.identical_first,
    );

    (processed_groups, processed_infos)
}

/// Hashes at or below this quality are not trusted for fuzzy matching.
/// Upstream PDQ recommends discarding hashes with quality <= 49.
///
/// The metric is close to binary in practice: the gradient sum is capped at 90
/// but a single image with any contrast at all reaches that cap, so anything
/// scoring below this is genuinely featureless. A flat image thresholds
/// numerical noise against the median, and every solid-colour image collapses
/// onto the same handful of bits, which is what makes unrelated blank scans
/// group together.
pub const PDQ_MIN_QUALITY: u16 = 50;

/// True when a stored quality is below the fuzzy-matching cutoff. Unknown
/// quality counts as good so records without stored quality match fuzzily.
pub fn is_low_pdq_quality(quality: Option<u16>) -> bool {
    quality.is_some_and(|q| q < PDQ_MIN_QUALITY)
}

// --- 1. Define Strategy Trait
trait GroupingStrategy<H>: Sync + Send {
    fn extract_hash(&self, file: &ScannedFile) -> Option<H>;
    // Write variants into a fixed-size buffer to avoid Vec allocation.
    // Returns the number of variants written.
    fn generate_variants(&self, file: &ScannedFile, hash: H, out: &mut [H; 8]) -> usize;
    /// True when the hash is too featureless to be matched fuzzily. Such files
    /// are still indexed, but only pair up on an exact (distance 0) match.
    fn is_low_confidence(&self, file: &ScannedFile) -> bool;
}

struct PdqStrategy;
impl GroupingStrategy<[u8; 32]> for PdqStrategy {
    #[inline(always)]
    fn extract_hash(&self, file: &ScannedFile) -> Option<[u8; 32]> {
        file.pdqhash
    }

    #[inline(always)]
    fn generate_variants(
        &self,
        file: &ScannedFile,
        hash: [u8; 32],
        out: &mut [[u8; 32]; 8],
    ) -> usize {
        if let Some(features) = &file.pdq_features {
            *out = features.generate_dihedral_hashes();
            out.len()
        } else {
            out[0] = hash;
            1
        }
    }

    #[inline(always)]
    fn is_low_confidence(&self, file: &ScannedFile) -> bool {
        // Unknown quality counts as good so records without stored quality
        // (including view-mode feature records) match fuzzily.
        is_low_pdq_quality(file.pdq_quality)
    }
}

// --- 2. Optimized Generic Grouping ---
fn group_files_generic<H, S>(
    valid_files: &[ScannedFile],
    config: &ScanConfig,
    strategy: S,
) -> (Vec<Vec<FileMetadata>>, Vec<GroupInfo>, usize)
where
    H: HammingHash + std::fmt::Debug + Clone + Copy + Default,
    S: GroupingStrategy<H>,
{
    assert!(valid_files.len() <= u32::MAX as usize, "too many files for u32 index");

    // Clamp similarity instead of panicking if config.similarity > MAX_SIMILARITY_256
    let maxsim = crate::hamminghash::MAX_SIMILARITY_256;
    let effective_similarity = if config.similarity > maxsim {
        eprintln!(
            "[WARN] Similarity {} exceeds maximum supported ({}); clamping to {}.",
            config.similarity, maxsim, maxsim
        );
        maxsim
    } else {
        config.similarity
    };

    let valid_entries: Vec<(usize, H)> = valid_files
        .iter()
        .enumerate()
        .filter_map(|(i, f)| strategy.extract_hash(f).map(|h| (i, h)))
        .collect();

    if valid_entries.is_empty() {
        return (Vec::new(), Vec::new(), 0);
    }

    let hashes: Vec<H> = valid_entries.iter().map(|(_, h)| *h).collect();
    let dense_to_sparse: Vec<usize> = valid_entries.iter().map(|(i, _)| *i).collect();
    let low_conf: Vec<bool> = valid_files.iter().map(|f| strategy.is_low_confidence(f)).collect();

    let mih = MIHIndex::new(hashes);
    let n = valid_files.len();

    const CHUNK_SIZE: usize = 2000;

    let edges: Vec<(u32, u32)> = valid_files
        .par_chunks(CHUNK_SIZE)
        .enumerate()
        .map_init(
            || {
                (
                    SparseBitSet::new(n),
                    SparseBitSet::new(n),
                    Vec::<(u32, u32)>::new(),
                    [H::default(); 8],
                )
            },
            |(visited, matched, local_edges, variants_buf), (chunk_idx, chunk)| {
                local_edges.clear();
                let chunk_base_idx = chunk_idx.saturating_mul(CHUNK_SIZE);

                for (offset, file) in chunk.iter().enumerate() {
                    let i = chunk_base_idx.saturating_add(offset);

                    let Some(hash) = strategy.extract_hash(file) else { continue };

                    let count = strategy.generate_variants(file, hash, variants_buf);
                    let variants = variants_buf.get(..count).unwrap_or(&[]);
                    let is_single_variant = count == 1;

                    let base_limit = if low_conf.get(i).copied().unwrap_or(false) {
                        0
                    } else {
                        effective_similarity
                    };

                    matched.clear();

                    for &variant in variants {
                        visited.clear();

                        for k in 0..H::NUM_CHUNKS {
                            let q_chunk = variant.get_chunk(k);
                            let bits = H::bit_width_per_chunk();

                            let check_bucket =
                                |val: u16,
                                 v: &mut SparseBitSet,
                                 m: &mut SparseBitSet,
                                 edges: &mut Vec<(u32, u32)>| {
                                    let bucket = mih.bucket(k, val);
                                    for dense in bucket {
                                        let dense_id = dense.index();
                                        let Some(&cand_idx) = dense_to_sparse.get(dense_id) else {
                                            continue;
                                        };

                                        // Skip self. For cand_idx < i, skip if both sides are symmetric
                                        // or if cand_idx already expanded its own dihedral variants
                                        // when it ran as the query; otherwise an asymmetric file with
                                        // features must still check earlier feature-less files.
                                        if cand_idx == i
                                            || (cand_idx < i
                                                && (is_single_variant
                                                    || valid_files
                                                        .get(cand_idx)
                                                        .is_some_and(|f| f.pdq_features.is_some())))
                                            || v.set(cand_idx)
                                        {
                                            continue;
                                        }

                                        let Some(cand_hash) = mih.hash(*dense) else {
                                            continue;
                                        };
                                        let limit =
                                            if low_conf.get(cand_idx).copied().unwrap_or(false) {
                                                0
                                            } else {
                                                base_limit
                                            };
                                        if variant.hamming_distance(cand_hash) <= limit
                                            && !m.set(cand_idx)
                                        {
                                            edges.push((
                                                i.min(cand_idx) as u32,
                                                i.max(cand_idx) as u32,
                                            ));
                                        }
                                    }
                                };

                            // R=0: Exact chunk match
                            check_bucket(q_chunk, visited, matched, local_edges);

                            // R=1: 1-bit flips
                            if base_limit >= H::NUM_CHUNKS as u32 {
                                for i_bit in 0..bits {
                                    check_bucket(
                                        q_chunk ^ (1 << i_bit),
                                        visited,
                                        matched,
                                        local_edges,
                                    );
                                }
                            }

                            // R=2: 2-bit flips
                            if base_limit >= H::NUM_CHUNKS.saturating_mul(2) as u32 {
                                for i_bit in 0..bits {
                                    for j_bit in i_bit.saturating_add(1)..bits {
                                        check_bucket(
                                            q_chunk ^ (1 << i_bit) ^ (1 << j_bit),
                                            visited,
                                            matched,
                                            local_edges,
                                        );
                                    }
                                }
                            }

                            // R=3: 3-bit flips
                            if base_limit >= H::NUM_CHUNKS.saturating_mul(3) as u32 {
                                for i_bit in 0..bits {
                                    for j_bit in i_bit.saturating_add(1)..bits {
                                        for m_bit in j_bit.saturating_add(1)..bits {
                                            check_bucket(
                                                q_chunk
                                                    ^ (1 << i_bit)
                                                    ^ (1 << j_bit)
                                                    ^ (1 << m_bit),
                                                visited,
                                                matched,
                                                local_edges,
                                            );
                                        }
                                    }
                                }
                            }
                        }
                    }
                }

                std::mem::take(local_edges)
            },
        )
        .flatten()
        .collect();

    let comparison_count = edges.len();

    let mut parent: Vec<usize> = (0..n).collect();
    for (u, v) in edges {
        uf_union(&mut parent, u as usize, v as usize);
    }

    let mut groups_map = HashMap::<usize, Vec<u32>>::new();
    for i in 0..n {
        let root = uf_find(&mut parent, i);
        groups_map.entry(root).or_default().push(i as u32);
    }

    let raw_groups: Vec<Vec<u32>> = groups_map.into_values().filter(|g| g.len() > 1).collect();

    let groups = if config.ignore_same_stem {
        raw_groups
    } else {
        merge_groups_by_stem(raw_groups, valid_files)
    };
    let (groups, info) = process_raw_groups(groups, valid_files, config);

    (groups, info, comparison_count)
}

// --- 3. Wrapper Functions ---

fn group_with_pdqhash(
    valid_files: &[ScannedFile],
    config: &ScanConfig,
) -> (Vec<Vec<FileMetadata>>, Vec<GroupInfo>, usize) {
    group_files_generic(valid_files, config, PdqStrategy)
}

#[inline]
fn get_ext_priority(path: &Path, ext_priorities: &HashMap<String, usize>) -> usize {
    if ext_priorities.is_empty() {
        return 0;
    }
    path.extension()
        .and_then(|e| e.to_str())
        .and_then(|e| ext_priorities.get(&e.to_ascii_lowercase()).copied())
        .unwrap_or(usize::MAX)
}

/// Sort files within a duplicate group according to `sort_order`, using
/// `ext_priorities` only as a tie-breaker when two files compare equal under
/// `sort_order`.
///
/// Bit-identical and pixel-identical subgroups are kept contiguous while being
/// ordered by their highest-ranked member under `sort_order`, so neither
/// extension priorities nor identical subgroups override the requested file
/// sort order.
pub fn sort_group_files(
    files: &mut Vec<FileMetadata>,
    sort_order: &str,
    ext_priorities: &HashMap<String, usize>,
) {
    if files.len() <= 1 {
        return;
    }

    // 1. Pre-sort by extension priority so it acts strictly as a tie-breaker
    //    for the stable primary sort below.
    if !ext_priorities.is_empty() {
        files.sort_by_cached_key(|f| get_ext_priority(&f.path, ext_priorities));
    }

    // 2. Apply the user's primary within-group sort order.
    sort_files(files, sort_order);

    if sort_order == "random" || sort_order == "location" {
        return;
    }

    // 3. Keep bit-identical and pixel-identical subgroups contiguous, anchored
    //    at each subgroup's first (best-ranked) member in `sort_order`.
    let mut bit_counts: HashMap<[u8; 32], usize> = HashMap::with_capacity(files.len());
    let mut pixel_counts: HashMap<[u8; 32], usize> = HashMap::new();
    for f in files.iter() {
        if f.content_hash != [0u8; 32] {
            let entry = bit_counts.entry(f.content_hash).or_insert(0);
            *entry = entry.saturating_add(1);
        }
        if let Some(ph) = f.pixel_hash {
            let entry = pixel_counts.entry(ph).or_insert(0);
            *entry = entry.saturating_add(1);
        }
    }

    let has_bit_dupes = bit_counts.values().any(|&c| c > 1);
    let has_pixel_dupes = pixel_counts.values().any(|&c| c > 1);
    if !has_bit_dupes && !has_pixel_dupes {
        return;
    }

    #[derive(Clone, Copy, PartialEq, Eq, Hash)]
    enum SubgroupKey {
        Pixel([u8; 32]),
        Bit([u8; 32]),
        Unique(usize),
    }

    let mut outer_first_idx: HashMap<SubgroupKey, usize> = HashMap::with_capacity(files.len());
    let mut bit_first_idx: HashMap<[u8; 32], usize> = HashMap::with_capacity(files.len());
    let mut ranks: Vec<(usize, usize)> = Vec::with_capacity(files.len());

    for (idx, f) in files.iter().enumerate() {
        let is_bit_dupe = f.content_hash != [0u8; 32]
            && bit_counts.get(&f.content_hash).copied().unwrap_or(0) > 1;
        let outer_key = match f.pixel_hash {
            Some(ph) if pixel_counts.get(&ph).copied().unwrap_or(0) > 1 => SubgroupKey::Pixel(ph),
            _ if is_bit_dupe => SubgroupKey::Bit(f.content_hash),
            _ => SubgroupKey::Unique(idx),
        };
        let outer_rank = *outer_first_idx.entry(outer_key).or_insert(idx);

        let inner_rank =
            if is_bit_dupe { *bit_first_idx.entry(f.content_hash).or_insert(idx) } else { idx };

        ranks.push((outer_rank, inner_rank));
    }

    let mut ranked: Vec<(FileMetadata, (usize, usize))> = files.drain(..).zip(ranks).collect();
    ranked.sort_by_key(|(_, rank)| *rank);
    files.extend(ranked.into_iter().map(|(f, _)| f));
}

pub fn analyze_group(
    files: &mut Vec<FileMetadata>,
    sort_order: &str,
    ext_priorities: &HashMap<String, usize>,
) -> GroupInfo {
    let empty_features = HashMap::new();
    analyze_group_with_features(files, &empty_features, sort_order, ext_priorities)
}

fn analyze_group_with_features(
    files: &mut Vec<FileMetadata>,
    features_map: &HashMap<&Path, &crate::pdqhash::PdqFeatures>,
    sort_order: &str,
    ext_priorities: &HashMap<String, usize>,
) -> GroupInfo {
    if files.is_empty() {
        return GroupInfo { max_dist: 0, status: GroupStatus::None };
    }

    let total_files = files.len();

    // 1. Count Bit-Identical (Content Hash)
    let mut bit_counts = HashMap::new();
    for f in files.iter() {
        let entry = bit_counts.entry(f.content_hash).or_insert(0usize);
        *entry = entry.saturating_add(1);
    }

    // 2. Count Pixel-Identical (Pixel Hash)
    let mut pixel_counts = HashMap::new();
    for f in files.iter() {
        if let Some(ph) = f.pixel_hash {
            let entry = pixel_counts.entry(ph).or_insert(0usize);
            *entry = entry.saturating_add(1);
        }
    }

    // 3. Sort files according to `sort_order` (with `ext_priorities` as tie-breaker)
    //    while keeping bit-/pixel-identical subgroups contiguous.
    sort_group_files(files, sort_order, ext_priorities);

    let pivot_features: Option<&crate::pdqhash::PdqFeatures> =
        files.iter().find_map(|f| features_map.get(f.path.as_path()).copied());

    let max_d = if let Some(pivot_feats) = pivot_features {
        let pivot_variants = pivot_feats.generate_dihedral_hashes();
        files
            .iter()
            .filter_map(|f| f.pdqhash)
            .map(|h| {
                pivot_variants.iter().fold(u32::MAX, |best, v| best.min(v.hamming_distance(&h)))
            })
            .max()
            .unwrap_or(0)
    } else if let Some(pivot) = files.iter().find_map(|f| f.pdqhash) {
        files
            .iter()
            .filter_map(|f| f.pdqhash)
            .map(|h| pivot.hamming_distance(&h))
            .max()
            .unwrap_or(0)
    } else {
        0
    };

    let has_bit_dupes = bit_counts.values().any(|&c| c > 1);
    let has_pixel_dupes = pixel_counts.values().any(|&c| c > 1);
    let has_duplicates = has_bit_dupes || has_pixel_dupes;

    let all_bit_identical = total_files > 1 && bit_counts.len() == 1;
    let all_pixel_identical = total_files > 1
        && pixel_counts.len() == 1
        && pixel_counts.values().next() == Some(&total_files);
    let all_identical = all_bit_identical || all_pixel_identical;

    let status = if all_identical {
        GroupStatus::AllIdentical
    } else if has_duplicates {
        GroupStatus::SomeIdentical
    } else {
        GroupStatus::None
    };

    GroupInfo { max_dist: max_d, status }
}

/// Shared Union-Find `find` with path compression
#[inline]
fn uf_find(parent: &mut [usize], i: usize) -> usize {
    let mut root = i;
    while let Some(&p) = parent.get(root)
        && p != root
    {
        root = p;
    }
    let mut curr = i;
    while curr != root {
        let Some(slot) = parent.get_mut(curr) else {
            break;
        };
        let next = *slot;
        *slot = root;
        curr = next;
    }
    root
}

/// Shared Union-Find `union`
#[inline]
fn uf_union(parent: &mut [usize], i: usize, j: usize) {
    let ri = uf_find(parent, i);
    let rj = uf_find(parent, j);
    if ri != rj
        && let Some(slot) = parent.get_mut(ri)
    {
        *slot = rj;
    }
}

fn merge_groups_by_stem(groups: Vec<Vec<u32>>, valid_files: &[ScannedFile]) -> Vec<Vec<u32>> {
    if groups.len() < 2 {
        return groups;
    }

    use std::ffi::OsStr;

    // Flatten groups into a sortable list of (ParentPath, FileStem, GroupIndex)
    let mut entries: Vec<(&Path, &OsStr, usize)> = Vec::with_capacity(valid_files.len());

    for (g_idx, group) in groups.iter().enumerate() {
        for &f_idx in group {
            let Some(f) = valid_files.get(f_idx as usize) else {
                continue;
            };
            if let (Some(parent), Some(stem)) = (f.path.parent(), f.path.file_stem()) {
                entries.push((parent, stem, g_idx));
            }
        }
    }

    // Sort by Parent -> Stem (Grouping identical stems in the same directory together)
    entries.par_sort_unstable_by(|a, b| a.0.cmp(b.0).then_with(|| a.1.cmp(b.1)));

    // Union-Find Merge Logic
    let mut parent: Vec<usize> = (0..groups.len()).collect();

    // Iterate linearly and merge adjacent identical stems
    for (first, second) in entries.iter().zip(entries.iter().skip(1)) {
        if first.0 == second.0 && first.1 == second.1 {
            uf_union(&mut parent, first.2, second.2);
        }
    }

    // Rebuild Groups
    let mut merged_map: HashMap<usize, Vec<u32>> = HashMap::new();
    for (old_idx, group) in groups.into_iter().enumerate() {
        let root = uf_find(&mut parent, old_idx);
        merged_map.entry(root).or_default().extend(group);
    }

    merged_map
        .into_values()
        .map(|mut g| {
            g.sort_unstable();
            g.dedup();
            g
        })
        .collect()
}

// PARALLELIZED GROUP PROCESSING
fn process_raw_groups(
    raw_groups: Vec<Vec<u32>>,
    valid_files: &[ScannedFile],
    config: &ScanConfig,
) -> (Vec<Vec<FileMetadata>>, Vec<GroupInfo>) {
    let ext_priorities: HashMap<String, usize> = config
        .extensions
        .iter()
        .enumerate()
        .map(|(i, e)| (e.trim_start_matches('.').to_ascii_lowercase(), i))
        .collect();

    // Build read-only lookup map
    let mut features_map: HashMap<&Path, &crate::pdqhash::PdqFeatures> = HashMap::new();
    for vf in valid_files {
        if let Some(feats) = &vf.pdq_features {
            features_map.insert(vf.path.as_path(), &**feats);
        }
    }

    let group_by = config.group_by.to_ascii_lowercase();

    // Process groups in parallel using Rayon
    let results: Vec<(Vec<FileMetadata>, GroupInfo)> = raw_groups
        .into_par_iter()
        .map(|group_indices| {
            let mut group_data: Vec<FileMetadata> = group_indices
                .iter()
                .filter_map(|&idx| valid_files.get(idx as usize).map(ScannedFile::to_file_metadata))
                .collect();

            let info = analyze_group_with_features(
                &mut group_data,
                &features_map,
                &group_by,
                &ext_priorities,
            );
            (group_data, info)
        })
        .collect();

    results.into_iter().unzip()
}

// Helper struct to force natural sort comparison
#[derive(PartialEq, Eq)]
struct NaturalSortKey(String);

impl PartialOrd for NaturalSortKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for NaturalSortKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        natord::compare(&self.0, &other.0)
    }
}

/// Valid CLI/config file sort order names (shared by view mode and duplicate within-group sorting).
pub use crate::configs::VALID_FILE_SORTS;

#[inline]
fn resolution_pixels(res: Option<(u32, u32)>) -> Option<u64> {
    res.map(|(w, h)| u64::from(w).saturating_mul(u64::from(h)))
}

#[inline]
fn cmp_opt_asc<T: Ord>(a: Option<T>, b: Option<T>) -> std::cmp::Ordering {
    match (a, b) {
        (Some(va), Some(vb)) => va.cmp(&vb),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    }
}

#[inline]
fn cmp_opt_desc<T: Ord>(a: Option<T>, b: Option<T>) -> std::cmp::Ordering {
    match (a, b) {
        (Some(va), Some(vb)) => vb.cmp(&va),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    }
}

struct GroupSortMetrics {
    has_identical: bool,
    max_dist: u32,
    first_size: u64,
    max_size: u64,
    min_size: u64,
    total_size: u64,
    max_pixels: Option<u64>,
    min_pixels: Option<u64>,
    max_modified: Option<Timestamp>,
    min_modified: Option<Timestamp>,
    file_count: usize,
    first_name: String,
}

impl GroupSortMetrics {
    fn from_group(group: &[FileMetadata], info: &GroupInfo, need_name: bool) -> Self {
        let first_size = group.first().map_or(0, |f| f.size);
        let mut max_size = 0u64;
        let mut min_size = u64::MAX;
        let mut total_size = 0u64;
        let mut max_pixels: Option<u64> = None;
        let mut min_pixels: Option<u64> = None;
        let mut max_modified: Option<Timestamp> = None;
        let mut min_modified: Option<Timestamp> = None;

        for f in group {
            max_size = max_size.max(f.size);
            min_size = min_size.min(f.size);
            total_size = total_size.saturating_add(f.size);
            if let Some(px) = resolution_pixels(f.resolution) {
                max_pixels = Some(max_pixels.map_or(px, |cur| cur.max(px)));
                min_pixels = Some(min_pixels.map_or(px, |cur| cur.min(px)));
            }
            max_modified = Some(max_modified.map_or(f.modified, |cur| cur.max(f.modified)));
            min_modified = Some(min_modified.map_or(f.modified, |cur| cur.min(f.modified)));
        }
        if group.is_empty() {
            min_size = 0;
        }

        let first_name = if need_name {
            group
                .first()
                .and_then(|f| f.path.file_name())
                .map(|s| s.to_string_lossy().into_owned())
                .unwrap_or_default()
        } else {
            String::new()
        };

        Self {
            has_identical: info.status != GroupStatus::None,
            max_dist: info.max_dist,
            first_size,
            max_size,
            min_size,
            total_size,
            max_pixels,
            min_pixels,
            max_modified,
            min_modified,
            file_count: group.len(),
            first_name,
        }
    }
}

/// Sort duplicate groups and their corresponding [`GroupInfo`] entries in lockstep.
///
/// When `identical_first` is `true`, groups containing bit- or pixel-identical images
/// are ordered ahead of perceptual-only groups before applying `group_sort`.
pub fn sort_duplicate_groups(
    groups: &mut Vec<Vec<FileMetadata>>,
    group_infos: &mut Vec<GroupInfo>,
    group_sort: GroupSortOrder,
    identical_first: bool,
) {
    if groups.len() <= 1 || groups.len() != group_infos.len() {
        return;
    }

    let need_name =
        matches!(group_sort, GroupSortOrder::NameNatural | GroupSortOrder::NameNaturalDesc);

    let mut entries: Vec<(Vec<FileMetadata>, GroupInfo, GroupSortMetrics)> = std::mem::take(groups)
        .into_iter()
        .zip(std::mem::take(group_infos))
        .map(|(g, info)| {
            let metrics = GroupSortMetrics::from_group(&g, &info, need_name);
            (g, info, metrics)
        })
        .collect();

    entries.sort_by(|(_, _, a), (_, _, b)| {
        if identical_first && a.has_identical != b.has_identical {
            return b.has_identical.cmp(&a.has_identical);
        }

        match group_sort {
            GroupSortOrder::Distance => {
                a.max_dist.cmp(&b.max_dist).then_with(|| b.first_size.cmp(&a.first_size))
            },
            GroupSortOrder::ResolutionDesc => cmp_opt_desc(a.max_pixels, b.max_pixels)
                .then_with(|| a.max_dist.cmp(&b.max_dist))
                .then_with(|| b.max_size.cmp(&a.max_size)),
            GroupSortOrder::Resolution => cmp_opt_asc(a.min_pixels, b.min_pixels)
                .then_with(|| a.max_dist.cmp(&b.max_dist))
                .then_with(|| a.min_size.cmp(&b.min_size)),
            GroupSortOrder::DateDesc => cmp_opt_desc(a.max_modified, b.max_modified)
                .then_with(|| a.max_dist.cmp(&b.max_dist))
                .then_with(|| b.max_size.cmp(&a.max_size)),
            GroupSortOrder::Date => cmp_opt_asc(a.min_modified, b.min_modified)
                .then_with(|| a.max_dist.cmp(&b.max_dist))
                .then_with(|| a.min_size.cmp(&b.min_size)),
            GroupSortOrder::SizeDesc => b
                .max_size
                .cmp(&a.max_size)
                .then_with(|| b.total_size.cmp(&a.total_size))
                .then_with(|| a.max_dist.cmp(&b.max_dist)),
            GroupSortOrder::Size => a
                .min_size
                .cmp(&b.min_size)
                .then_with(|| a.total_size.cmp(&b.total_size))
                .then_with(|| a.max_dist.cmp(&b.max_dist)),
            GroupSortOrder::CountDesc => b
                .file_count
                .cmp(&a.file_count)
                .then_with(|| a.max_dist.cmp(&b.max_dist))
                .then_with(|| b.max_size.cmp(&a.max_size)),
            GroupSortOrder::Count => a
                .file_count
                .cmp(&b.file_count)
                .then_with(|| a.max_dist.cmp(&b.max_dist))
                .then_with(|| b.max_size.cmp(&a.max_size)),
            GroupSortOrder::NameNatural => natord::compare(&a.first_name, &b.first_name)
                .then_with(|| a.max_dist.cmp(&b.max_dist)),
            GroupSortOrder::NameNaturalDesc => natord::compare(&b.first_name, &a.first_name)
                .then_with(|| a.max_dist.cmp(&b.max_dist)),
        }
    });

    groups.reserve(entries.len());
    group_infos.reserve(entries.len());
    for (g, info, _) in entries {
        groups.push(g);
        group_infos.push(info);
    }
}

pub fn sort_files(files: &mut [FileMetadata], sort_order: &str) {
    use rand::seq::SliceRandom;
    match sort_order {
        "name" => {
            // OPTIMIZATION: Parse path only once per file using cached key
            files.sort_by_cached_key(|f| {
                f.path.file_name().map(|s| s.to_string_lossy().to_string()).unwrap_or_default()
            });
        },
        "name-desc" => {
            files.sort_by_cached_key(|f| {
                std::cmp::Reverse(
                    f.path.file_name().map(|s| s.to_string_lossy().to_string()).unwrap_or_default(),
                )
            });
        },
        "name-natural" => {
            // Use wrapper struct to cache string AND use natural compare
            files.sort_by_cached_key(|f| {
                NaturalSortKey(
                    f.path.file_name().map(|s| s.to_string_lossy().to_string()).unwrap_or_default(),
                )
            });
        },
        "name-natural-desc" => {
            files.sort_by_cached_key(|f| {
                std::cmp::Reverse(NaturalSortKey(
                    f.path.file_name().map(|s| s.to_string_lossy().to_string()).unwrap_or_default(),
                ))
            });
        },
        "date" => files.sort_by_key(|a| a.modified),
        "date-desc" => files.sort_by_key(|b| std::cmp::Reverse(b.modified)),
        "size" => files.sort_by_key(|a| a.size),
        "size-desc" => files.sort_by_key(|b| std::cmp::Reverse(b.size)),
        "resolution" => {
            // Lowest pixel count first; images with known resolution come before unknown.
            files.sort_by(|a, b| {
                cmp_opt_asc(resolution_pixels(a.resolution), resolution_pixels(b.resolution))
                    .then_with(|| cmp_opt_asc(a.resolution, b.resolution))
                    .then_with(|| a.size.cmp(&b.size))
            });
        },
        "resolution-desc" => {
            // Highest pixel count first; images with known resolution come before unknown.
            files.sort_by(|a, b| {
                cmp_opt_desc(resolution_pixels(a.resolution), resolution_pixels(b.resolution))
                    .then_with(|| cmp_opt_desc(a.resolution, b.resolution))
                    .then_with(|| b.size.cmp(&a.size))
            });
        },
        "exif-date" => {
            // Sort by EXIF timestamp (oldest first).
            // Files with EXIF timestamps come first, then files without (sorted by mtime).
            files.sort_by(|a, b| match (a.exif_timestamp, b.exif_timestamp) {
                (Some(ta), Some(tb)) => ta.cmp(&tb),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => a.modified.cmp(&b.modified),
            });
        },
        "exif-date-desc" => {
            // Sort by EXIF timestamp (newest first).
            // Files with EXIF timestamps come first, then files without (sorted by mtime desc).
            files.sort_by(|a, b| match (a.exif_timestamp, b.exif_timestamp) {
                (Some(ta), Some(tb)) => tb.cmp(&ta),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => b.modified.cmp(&a.modified),
            });
        },
        "random" => {
            let mut rng = rand::rng();
            files.shuffle(&mut rng);
        },
        "location" => (), // Sorting logic is performed in the GUI layer using GPS state
        _ => {
            // Default fallback (Name Natural)
            files.sort_by_cached_key(|f| {
                NaturalSortKey(
                    f.path.file_name().map(|s| s.to_string_lossy().to_string()).unwrap_or_default(),
                )
            });
        },
    }
}

/// Sort directories by the given sort order (same options as files; directory size falls back to natural name)
pub fn sort_directories(dirs: &mut [std::path::PathBuf], sort_order: &str) {
    use rand::seq::SliceRandom;
    match sort_order {
        "name" => {
            dirs.sort_by_cached_key(|d| {
                d.file_name().map(|s| s.to_string_lossy().to_string()).unwrap_or_default()
            });
        },
        "name-desc" => {
            dirs.sort_by_cached_key(|d| {
                d.file_name().map(|s| s.to_string_lossy().to_string()).unwrap_or_default()
            });
            dirs.reverse();
        },
        "name-natural" | "size" | "" => {
            dirs.sort_by_cached_key(|d| {
                NaturalSortKey(
                    d.file_name().map(|s| s.to_string_lossy().to_string()).unwrap_or_default(),
                )
            });
        },
        "name-natural-desc" | "size-desc" => {
            dirs.sort_by_cached_key(|d| {
                NaturalSortKey(
                    d.file_name().map(|s| s.to_string_lossy().to_string()).unwrap_or_default(),
                )
            });
            dirs.reverse();
        },
        "date" => {
            dirs.sort_by_cached_key(|d| {
                fs::metadata(d).ok().and_then(|m| m.modified().ok()).unwrap_or(UNIX_EPOCH)
            });
        },
        "date-desc" => {
            dirs.sort_by_cached_key(|d| {
                std::cmp::Reverse(
                    fs::metadata(d).ok().and_then(|m| m.modified().ok()).unwrap_or(UNIX_EPOCH),
                )
            });
        },
        "random" => {
            let mut rng = rand::rng();
            dirs.shuffle(&mut rng);
        },
        _ => {
            dirs.sort_by_cached_key(|d| {
                NaturalSortKey(
                    d.file_name().map(|s| s.to_string_lossy().to_string()).unwrap_or_default(),
                )
            });
        },
    }
}

pub fn is_raw_ext(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| RAW_EXTS.iter().any(|&r| ext.eq_ignore_ascii_case(r)))
}

pub fn is_image_ext(path: &Path) -> bool {
    path.extension().and_then(|s| s.to_str()).is_some_and(|ext| {
        IMAGE_EXTS.iter().any(|&e| ext.eq_ignore_ascii_case(e))
            || RAW_EXTS.iter().any(|&r| ext.eq_ignore_ascii_case(r))
    })
}

pub fn scan_for_view(
    paths: &[String],
    sort_order: &str,
    progress_tx: Option<Sender<(usize, usize)>>,
    batch_tx: Option<Sender<Vec<FileMetadata>>>,
) -> (Vec<Vec<FileMetadata>>, Vec<GroupInfo>, Vec<std::path::PathBuf>) {
    let mut subdirs = Vec::new();
    let mut seen_paths = HashSet::new();
    let mut raw_paths = Vec::new();

    // 1. Fast Directory Walk (Collect paths only)
    for path_str in paths {
        let path = Path::new(path_str);
        if path.is_dir() {
            if let Ok(entries) = fs::read_dir(path) {
                for entry in entries.filter_map(|e| e.ok()) {
                    let entry_path = entry.path();
                    if entry_path.is_dir() {
                        if let Ok(canonical) = entry_path.canonicalize() {
                            subdirs.push(canonical);
                        }
                    } else if entry_path.is_file()
                        && let Some(canonical) =
                            canonicalize_unique_image(&entry_path, &mut seen_paths)
                    {
                        raw_paths.push(canonical);
                    }
                }
            }
        } else if path.is_file()
            && let Some(canonical) = canonicalize_unique_image(path, &mut seen_paths)
        {
            raw_paths.push(canonical);
        }
    }
    sort_directories(&mut subdirs, sort_order);

    let total_files = raw_paths.len();
    if let Some(tx) = &progress_tx {
        let _ = tx.send((0, total_files));
    }

    if raw_paths.is_empty() {
        return (Vec::new(), Vec::new(), subdirs);
    }

    // 2. Parallel Processing with Streaming inside constrained pool
    let chunk_size = 100;
    let processed_count = AtomicUsize::new(0);
    let mut all_files = Vec::with_capacity(total_files);

    run_in_smart_pool(|| {
        for chunk in raw_paths.chunks(chunk_size) {
            let batch_results: Vec<FileMetadata> = chunk
                .par_iter()
                .filter_map(|path| {
                    if let Some(prog_tx) = &progress_tx {
                        let current =
                            processed_count.fetch_add(1, Ordering::Relaxed).saturating_add(1);
                        if current.is_multiple_of(50) || current == total_files {
                            let _ = prog_tx.send((current, total_files));
                        }
                    }

                    let metadata = fs::metadata(path).ok()?;
                    let size = metadata.len();
                    let modified = metadata
                        .modified()
                        .ok()
                        .map_or(Timestamp::UNIX_EPOCH, system_time_to_timestamp);

                    let mut gps_pos = None;
                    let mut exif_timestamp = None;
                    let mut orientation = 1;
                    if let Some(exif) = read_exif_data(path, None) {
                        if let Some((lat, lon)) = extract_gps_lat_lon(&exif) {
                            gps_pos = Some(Point::new(lon, lat));
                        }
                        exif_timestamp = get_exif_timestamp(&exif);
                        orientation = orientation_from_exif(path, &exif);
                    }
                    img_debug!(
                        "[DEBUG-SCAN] scan_for_view get_orientation={} for {:?}",
                        orientation,
                        path.file_name().unwrap_or_default()
                    );

                    let unique_file_id = get_file_key(path)?;

                    Some(FileMetadata {
                        path: path.clone(),
                        size,
                        modified,
                        pdqhash: None,
                        pdq_quality: None,
                        resolution: None,
                        content_hash: [0u8; 32],
                        pixel_hash: None,
                        orientation,
                        gps_pos,
                        unique_file_id,
                        exif_timestamp,
                    })
                })
                .collect();

            if !batch_results.is_empty() {
                if let Some(tx) = &batch_tx
                    && tx.send(batch_results.clone()).is_err()
                {
                    break;
                }
                all_files.extend(batch_results);
            }
        }
    });

    // 3. Final Sort
    sort_files(&mut all_files, sort_order);

    let info = GroupInfo { max_dist: 0, status: GroupStatus::None };
    (vec![all_files], vec![info], subdirs)
}

/// Scan for view mode with recursive directory traversal (flatten mode).
/// Unlike scan_for_view, this recursively walks all subdirectories.
/// Uses database cache for metadata like spawn_background_dir_scan.
/// Returns (file_count) synchronously for immediate UI setup.
pub fn spawn_background_flatten_scan(
    paths: &[String],
    sort_order: String,
    ctx: &crate::db::AppContext,
    batch_tx: Sender<Vec<FileMetadata>>,
    progress_tx: Option<Sender<(usize, usize)>>,
) -> usize {
    let mut seen_paths = HashSet::new();
    let mut entries: Vec<DirEntry> = Vec::new();

    for path_str in paths {
        let path = Path::new(path_str);
        if path.is_dir() {
            for entry in WalkDir::new(path).into_iter().filter_map(|e| e.ok()) {
                let entry_path = entry.path();
                if entry_path.is_file()
                    && let Some(canonical) = canonicalize_unique_image(entry_path, &mut seen_paths)
                    && let Ok(meta) = fs::metadata(&canonical)
                    && let Some(dir_entry) = try_make_dir_entry(canonical, meta)
                {
                    entries.push(dir_entry);
                }
            }
        } else if path.is_file()
            && let Some(canonical) = canonicalize_unique_image(path, &mut seen_paths)
            && let Ok(meta) = fs::metadata(&canonical)
            && let Some(dir_entry) = try_make_dir_entry(canonical, meta)
        {
            entries.push(dir_entry);
        }
    }

    let file_count = entries.len();

    if let Some(ref tx) = progress_tx {
        let _ = tx.send((0, file_count));
    }

    if entries.is_empty() {
        return 0;
    }

    process_and_stream_dir_entries(entries, sort_order, ctx, batch_tx, progress_tx);

    file_count
}

/// Input tuple `(path, unique_file_id, resolution, orientation)` for background enrichment.
pub type EnrichmentInput = (std::path::PathBuf, u128, Option<(u32, u32)>, u8);

/// Spawn a background thread to enrich files with content_hash and GPS data.
/// This function handles:
/// - Computing blake3 content_hash (parallel with rayon)
/// - Reading GPS coordinates from EXIF
/// - Writing results to database via db_tx channel
/// - Sending EnrichmentResult back to GUI via result_tx channel
///
/// The GUI can then use unique_file_id for O(1) lookup to update FileMetadata.
pub fn spawn_background_enrichment(
    files_to_enrich: Vec<EnrichmentInput>,
    content_key: [u8; 32],
    meta_key_secret: [u8; 32],
    db_tx: Option<Sender<DbUpdate>>,
    result_tx: Sender<EnrichmentResult>,
) {
    if files_to_enrich.is_empty() {
        return;
    }

    std::thread::spawn(move || {
        let cancelled = AtomicBool::new(false);

        // Process files in parallel inside the constrained smart pool
        run_in_smart_pool(|| {
            files_to_enrich.par_iter().for_each(
                |(path, unique_file_id, resolution, _orientation)| {
                    if cancelled.load(Ordering::Relaxed) {
                        return;
                    }
                    if let Ok(data) = std::fs::read(path) {
                        // Compute content_hash
                        let mut hasher = blake3::Hasher::new_keyed(&content_key);
                        hasher.update(&data);
                        let content_hash = *hasher.finalize().as_bytes();

                        // Read EXIF data once for GPS, orientation, and timestamp
                        let exif_data = read_exif_data(path, Some(&data));

                        // Determine if this is a RAW file for potential rsraw fallback
                        let is_raw = is_raw_ext(path);

                        // Open rsraw once if this is a RAW file (used for fallback or merging extra metadata)
                        let raw_image =
                            if is_raw { rsraw::RawImage::open(&data).ok() } else { None };

                        // Read GPS from EXIF, with rsraw fallback for RAW files
                        let gps_pos = exif_data
                            .as_ref()
                            .and_then(extract_gps_lat_lon)
                            .map(|(lat, lon)| Point::new(lon, lat))
                            .or_else(|| {
                                raw_image.as_ref().and_then(raw_exif::get_gps_point_from_raw)
                            });

                        // Read orientation from the parsed EXIF data.
                        // kamadak-exif can't parse some RAW containers (e.g. CR3/CRX); when it
                        // returns the neutral 1 for a RAW we have a handle to, fall back to
                        // LibRaw's value via rsraw so orientation-based search is correct.
                        let orientation = {
                            let from_exif = exif_data
                                .as_ref()
                                .map(|e| orientation_from_exif(path, e))
                                .unwrap_or(1);
                            if from_exif != 1 {
                                from_exif
                            } else {
                                raw_image
                                    .as_ref()
                                    .map(raw_exif::get_orientation_from_raw)
                                    .unwrap_or(1)
                            }
                        };

                        // Read EXIF timestamp, with rsraw fallback
                        let exif_timestamp = exif_data
                            .as_ref()
                            .and_then(get_exif_timestamp)
                            .or_else(|| raw_image.as_ref().and_then(raw_exif::get_timestamp_from_raw));

                        // --- 1. BUILD FEATURES (Unified Path) ---
                        // Build the features object once so both the database write and the immediate GUI update share it.
                        let (w, h) = resolution.unwrap_or((0, 0));

                        // Initialize: Use rich EXIF data if available, or blank slate
                        // For RAW files where kamadak-exif failed, use rsraw data
                        let mut features = if let Some(exif) = exif_data.as_ref() {
                            // 'true' here enables enrichment (Country, Sun Position, etc.)
                            crate::exif_extract::build_image_features(w, h, exif, true, false)
                        } else if let Some(ref raw) = raw_image {
                            // kamadak-exif failed, but we have rsraw data
                            raw_exif::build_features_from_raw_image(raw)
                        } else {
                            crate::image_features::ImageFeatures::new(w, h)
                        };

                        // If we have kamadak-exif data and this is a RAW file, also merge rsraw data
                        // (rsraw might have data that kamadak-exif missed, like lens info)
                        if exif_data.is_some()
                            && is_raw
                            && let Some(ref raw) = raw_image
                        {
                            raw_exif::merge_raw_info_into_features(&mut features, raw);
                        }

                        if false {
                            eprintln!(
                                "[DEBUG-ENRICH]   Final features for '{}': tag_count={}, has_make={}, has_model={}, has_iso={}",
                                path.file_name().unwrap_or_default().to_string_lossy(),
                                features.tag_count(),
                                features.has_tag(crate::exif_types::TAG_MAKE),
                                features.has_tag(crate::exif_types::TAG_MODEL),
                                features.has_tag(crate::exif_types::TAG_ISO)
                            );
                        }

                        // Enforce critical tags (Orientation, GPS) to ensure consistency
                        // For HEIC/HEIF the decoder bakes orientation into the pixels, so overwrite
                        // the EXIF Orientation tag copied by build_image_features with a neutral 1.
                        if orientation_baked_into_pixels(path) {
                            features.insert_tag(
                                crate::exif_types::TAG_ORIENTATION,
                                crate::exif_types::ExifValue::Short(1),
                            );
                        } else if orientation != 1 {
                            features.insert_tag(
                                crate::exif_types::TAG_ORIENTATION,
                                crate::exif_types::ExifValue::Short(orientation as u16),
                            );
                        }

                        if let Some(pos) = gps_pos {
                            features.insert_tag(
                                crate::exif_types::TAG_GPS_LATITUDE,
                                crate::exif_types::ExifValue::Float(pos.y()),
                            );
                            features.insert_tag(
                                crate::exif_types::TAG_GPS_LONGITUDE,
                                crate::exif_types::ExifValue::Float(pos.x()),
                            );

                            // Fallback: If build_image_features didn't derive country (or if we had no EXIF object), try manually
                            if !features.has_tag(crate::exif_types::TAG_DERIVED_COUNTRY)
                                && let Some(country) =
                                    crate::exif_extract::derive_country(pos.y(), pos.x())
                            {
                                features.insert_tag(
                                    crate::exif_types::TAG_DERIVED_COUNTRY,
                                    crate::exif_types::ExifValue::String(country),
                                );
                            }
                        }

                        // Ensure derived timestamp is indexed (critical for range search)
                        if let Some(ts) = exif_timestamp {
                            features.insert_tag(
                                crate::exif_types::TAG_DERIVED_TIMESTAMP,
                                crate::exif_types::ExifValue::Long64(ts),
                            );
                        }

                        // --- 2. SEND TO DATABASE ---
                        // We clone 'features' because the DB update takes ownership
                        if let Some(ref tx) = db_tx
                            && let Some(update) = create_feature_update(
                                &meta_key_secret,
                                path,
                                *unique_file_id,
                                content_hash,
                                features.clone(),
                            )
                        {
                            let _ = tx.send(update);
                        }

                        // --- 3. SEND TO GUI ---
                        // We pass 'features' directly. The GUI uses this to update the search index immediately.
                        if result_tx
                            .send(EnrichmentResult {
                                unique_file_id: *unique_file_id,
                                content_hash,
                                gps_pos,
                                exif_timestamp,
                                features: Some(features),
                            })
                            .is_err()
                        {
                            cancelled.store(true, Ordering::Relaxed);
                        }
                    }
                },
            );
        });
    });
}

/// Lightweight file entry for initial fast directory scan
#[derive(Debug, Clone)]
pub struct DirEntry {
    pub path: std::path::PathBuf,
    pub size: u64,
    pub modified: Timestamp,
    pub mtime_ns: u64,
    pub unique_file_id: u128,
}

fn try_make_dir_entry(canonical: std::path::PathBuf, meta: fs::Metadata) -> Option<DirEntry> {
    let unique_file_id = get_file_key(&canonical)?;
    let mtime = meta.modified().unwrap_or(UNIX_EPOCH);
    let mtime_ns = u64::try_from(mtime.duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos())
        .unwrap_or(u64::MAX);
    Some(DirEntry {
        path: canonical,
        size: meta.len(),
        modified: system_time_to_timestamp(mtime),
        mtime_ns,
        unique_file_id,
    })
}

/// Shared helper to batch-lookup cached features and PDQ hashes, then stream
/// `DirEntry` batches to the GUI.
fn process_and_stream_dir_entries(
    entries: Vec<DirEntry>,
    sort_order: String,
    ctx: &crate::db::AppContext,
    batch_tx: Sender<Vec<FileMetadata>>,
    progress_tx: Option<Sender<(usize, usize)>>,
) {
    let file_count = entries.len();
    let lookup_data: Vec<(u128, u64, u64)> =
        entries.iter().map(|e| (e.unique_file_id, e.size, e.mtime_ns)).collect();

    let cached = ctx.lookup_cached_view_data_batch(&lookup_data);

    std::thread::spawn(move || {
        const BATCH_SIZE: usize = 500;
        let mut processed = 0usize;

        let mut files: Vec<FileMetadata> = entries
            .into_iter()
            .map(|e| {
                let (
                    resolution,
                    orientation,
                    gps_pos,
                    exif_timestamp,
                    pdq_quality,
                    pdqhash,
                    content_hash,
                ) = if let Some(entry) = cached.get(&e.unique_file_id) {
                    let (res, orient, gps, ts, qual) = if let Some(ref feats) = entry.features {
                        (
                            feats.resolution(),
                            feats.orientation(),
                            feats.gps_pos(),
                            feats.exif_timestamp(),
                            feats.pdq_quality(),
                        )
                    } else {
                        (None, 1, None, None, None)
                    };
                    // Only mark content_hash as populated when ImageFeatures are also cached,
                    // so files missing features still run background EXIF enrichment.
                    let ch = if entry.features.is_some() { entry.content_hash } else { [0u8; 32] };
                    (res, orient, gps, ts, qual, entry.pdqhash, ch)
                } else {
                    (None, 1, None, None, None, None, [0u8; 32])
                };

                FileMetadata {
                    path: e.path,
                    size: e.size,
                    modified: e.modified,
                    pdqhash,
                    pdq_quality,
                    resolution,
                    content_hash,
                    pixel_hash: None,
                    orientation,
                    gps_pos,
                    unique_file_id: e.unique_file_id,
                    exif_timestamp,
                }
            })
            .collect();

        sort_files(&mut files, &sort_order);

        let mut iter = files.into_iter();
        loop {
            let batch: Vec<FileMetadata> = iter.by_ref().take(BATCH_SIZE).collect();
            if batch.is_empty() {
                break;
            }
            processed = processed.saturating_add(batch.len());
            if let Some(ref tx) = progress_tx {
                let _ = tx.send((processed, file_count));
            }
            if batch_tx.send(batch).is_err() {
                break;
            }
        }
    });
}

/// Computed PDQ hash result streamed back to the GUI during on-demand Find Similar.
pub struct PdqHashResult {
    pub unique_file_id: u128,
    pub pdqhash: Option<[u8; 32]>,
    pub pdq_quality: Option<u16>,
    pub dihedral_hashes: Option<[[u8; 32]; 8]>,
    pub is_anchor: bool,
}

/// Decode an image for PDQ hashing, matching `scan_and_group`'s RAW thumbnail strategy.
fn decode_image_for_pdq(
    path: &Path,
    bytes: &[u8],
    pdf_config: PdfConfig,
    svg_config: SvgConfig,
) -> Option<DynamicImage> {
    if is_raw_ext(path) {
        if let Ok(mut raw) = rsraw::RawImage::open(bytes)
            && let Ok(thumbs) = raw.extract_thumbs()
            && let Some(thumb) = thumbs
                .into_iter()
                .filter(|t| matches!(t.format, rsraw::ThumbFormat::Jpeg))
                .max_by_key(|t| (t.width as u64).saturating_mul(t.height as u64))
        {
            return load_image_fast(Path::new("raw_thumb.jpg"), &thumb.data).ok();
        }
        None
    } else {
        load_image_fast_with_configs(path, bytes, pdf_config, svg_config).ok()
    }
}

/// Compute (or fetch from `redb`) the PDQ hash and optionally 8 dihedral variants for a file.
pub fn compute_pdq_for_file(
    path: &Path,
    unique_file_id: u128,
    ctx: &AppContext,
    db_tx: Option<&Sender<DbUpdate>>,
    need_dihedral: bool,
    is_anchor: bool,
) -> PdqHashResult {
    // 1. Fast path: check encrypted redb cache first.
    if let Ok(meta) = fs::metadata(path)
        && let Ok(mut session) = ctx.read_session()
    {
        let meta_key =
            crate::db::compute_meta_key_from_metadata(&ctx.meta_key, &meta, unique_file_id);
        if let Ok(Some(ch)) = session.get_content_hash(&meta_key)
            && ch != [0u8; 32]
            && let Ok(Some(cached_hash)) = session.get_pdqhash(&ch)
        {
            let cached_quality =
                session.get_features(&ch).ok().flatten().and_then(|f| f.pdq_quality());
            if !need_dihedral {
                return PdqHashResult {
                    unique_file_id,
                    pdqhash: Some(cached_hash),
                    pdq_quality: cached_quality,
                    dihedral_hashes: None,
                    is_anchor,
                };
            }
            if let Ok(Some(coeffs)) = session.get_coefficients(&ch)
                && let Ok(arr) = <[f32; 256]>::try_from(coeffs.as_slice())
            {
                let features = crate::pdqhash::PdqFeatures { coefficients: arr };
                let dihedral = features.generate_dihedral_hashes();
                return PdqHashResult {
                    unique_file_id,
                    pdqhash: Some(cached_hash),
                    pdq_quality: cached_quality,
                    dihedral_hashes: Some(dihedral),
                    is_anchor,
                };
            }
        }
    }

    // 2. Cache miss (or anchor lacked cached coefficients): read, decode, and hash.
    let Ok(bytes) = fs::read(path) else {
        return PdqHashResult {
            unique_file_id,
            pdqhash: None,
            pdq_quality: None,
            dihedral_hashes: None,
            is_anchor,
        };
    };

    let content_hash = *blake3::keyed_hash(&ctx.content_key, &bytes).as_bytes();
    let Some(img) = decode_image_for_pdq(path, &bytes, ctx.pdf_config, ctx.svg_config) else {
        return PdqHashResult {
            unique_file_id,
            pdqhash: None,
            pdq_quality: None,
            dihedral_hashes: None,
            is_anchor,
        };
    };

    let Some((features, quality)) = crate::pdqhash::generate_pdq_features(&img) else {
        return PdqHashResult {
            unique_file_id,
            pdqhash: None,
            pdq_quality: None,
            dihedral_hashes: None,
            is_anchor,
        };
    };

    let pdqhash = features.to_hash();
    let quality_100 = (quality * 100.0).round().clamp(0.0, 100.0) as u16;
    let dihedral_hashes =
        if need_dihedral { Some(features.generate_dihedral_hashes()) } else { None };

    if let Some(tx) = db_tx {
        let mut img_features = ctx
            .get_features(&content_hash)
            .ok()
            .flatten()
            .unwrap_or_else(|| ImageFeatures::new(img.width(), img.height()));
        img_features.insert_tag(
            crate::exif_types::TAG_DERIVED_PDQ_QUALITY,
            crate::exif_types::ExifValue::Short(quality_100),
        );
        if let Some(update) = create_pdq_hash_update(
            &ctx.meta_key,
            path,
            unique_file_id,
            content_hash,
            pdqhash,
            features.coefficients.to_vec(),
            Some(img_features),
        ) {
            let _ = tx.send(update);
        }
    }

    PdqHashResult {
        unique_file_id,
        pdqhash: Some(pdqhash),
        pdq_quality: Some(quality_100),
        dihedral_hashes,
        is_anchor,
    }
}

/// Spawn a background worker that resolves the anchor image's 8 dihedral PDQ hashes first,
/// then computes missing PDQ hashes for uncached candidate images in parallel, persisting
/// newly computed hashes and DCT coefficients to `redb`.
pub fn spawn_background_pdq_hashing(
    anchor: Option<(std::path::PathBuf, u128)>,
    candidates: Vec<(std::path::PathBuf, u128)>,
    ctx: Arc<AppContext>,
    db_tx: Option<Sender<DbUpdate>>,
    cancel: Arc<AtomicBool>,
    result_tx: Sender<PdqHashResult>,
    egui_ctx: Option<eframe::egui::Context>,
) {
    std::thread::spawn(move || {
        if let Some((anchor_path, anchor_uid)) = anchor {
            if cancel.load(Ordering::Relaxed) {
                return;
            }
            let res =
                compute_pdq_for_file(&anchor_path, anchor_uid, &ctx, db_tx.as_ref(), true, true);
            if result_tx.send(res).is_err() {
                return;
            }
            if let Some(ref egui_ctx) = egui_ctx {
                egui_ctx.request_repaint();
            }
        }

        if candidates.is_empty() || cancel.load(Ordering::Relaxed) {
            return;
        }

        let completed = AtomicUsize::new(0);
        run_in_smart_pool(|| {
            candidates.par_iter().for_each(|(path, uid)| {
                if cancel.load(Ordering::Relaxed) {
                    return;
                }
                let res = compute_pdq_for_file(path, *uid, &ctx, db_tx.as_ref(), false, false);
                if result_tx.send(res).is_err() {
                    cancel.store(true, Ordering::Relaxed);
                    return;
                }
                let done = completed.fetch_add(1, Ordering::Relaxed).saturating_add(1);
                if (done.is_multiple_of(8) || done == candidates.len())
                    && let Some(ref egui_ctx) = egui_ctx
                {
                    egui_ctx.request_repaint();
                }
            });
        });

        if let Some(ref egui_ctx) = egui_ctx {
            egui_ctx.request_repaint();
        }
    });
}

/// Spawn background directory scanning with batch database lookups.
/// This function:
/// 1. Quickly collects directory entries (paths only) - returns immediately via count_tx
/// 2. Performs batch database lookup for cached features
/// 3. Streams FileMetadata results in batches to the GUI
///
/// Returns (subdirs, file_count) synchronously for immediate UI setup.
pub fn spawn_background_dir_scan(
    dir: std::path::PathBuf,
    sort_order: String,
    ctx: &crate::db::AppContext,
    batch_tx: Sender<Vec<FileMetadata>>,
) -> (Vec<std::path::PathBuf>, usize) {
    let mut subdirs = Vec::new();
    let mut entries: Vec<DirEntry> = Vec::new();
    let follow_symlinks = false; // Reserved for future feature

    // Fast directory enumeration (synchronous, no I/O beyond readdir)
    if let Ok(dir_entries) = fs::read_dir(&dir) {
        for entry in dir_entries.flatten() {
            if !follow_symlinks {
                if let Ok(ft) = entry.file_type() {
                    if ft.is_symlink() {
                        continue;
                    }
                } else {
                    continue;
                }
            }

            let entry_path = entry.path();
            if let Ok(canonical) = entry_path.canonicalize() {
                if canonical.is_dir() {
                    subdirs.push(canonical);
                } else if is_image_ext(&canonical) {
                    let meta_res =
                        if follow_symlinks { fs::metadata(&canonical) } else { entry.metadata() };
                    if let Ok(meta) = meta_res
                        && let Some(dir_entry) = try_make_dir_entry(canonical, meta)
                    {
                        entries.push(dir_entry);
                    }
                }
            }
        }
    }

    sort_directories(&mut subdirs, &sort_order);
    let file_count = entries.len();

    if entries.is_empty() {
        return (subdirs, 0);
    }

    process_and_stream_dir_entries(entries, sort_order, ctx, batch_tx, None);

    (subdirs, file_count)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::pdqhash::PdqFeatures;

    fn make_scanned_file(
        name: &str,
        pdqhash: Option<[u8; 32]>,
        pdq_features: Option<Arc<PdqFeatures>>,
    ) -> ScannedFile {
        ScannedFile {
            path: PathBuf::from(name),
            size: 100,
            modified: Timestamp::UNIX_EPOCH,
            resolution: Some((100, 100)),
            content_hash: [0u8; 32],
            orientation: 1,
            gps_pos: None,
            unique_file_id: 1,
            pdqhash,
            pdq_features,
            pdq_quality: Some(100),
            pixel_hash: None,
            exif_timestamp: None,
        }
    }

    #[test]
    fn test_derive_country_florida() {
        // Simulate the GPS coordinates provided
        let lat = 28.68;
        let lon = -81.31;
        let result = derive_location(lat, lon);
        assert_eq!(result, Some("Florida, United States of America (the)".to_string()));
    }

    #[test]
    fn test_asymmetric_dihedral_grouping_finds_match() {
        // Construct coefficients where 90-degree rotation differs from original hash
        let mut coeffs = [0.0f32; 256];
        for (idx, c) in coeffs.iter_mut().enumerate() {
            let row = idx / 16;
            let col = idx % 16;
            *c = if row < 8 { (col as f32) + 1.0 } else { -((col as f32) + 1.0) };
        }
        let feats = PdqFeatures { coefficients: coeffs };
        let variants = feats.generate_dihedral_hashes();
        let rotated_hash = variants[1];
        assert_ne!(rotated_hash, feats.to_hash());

        // Index 0 has no pdq_features while index 1 has features; matching must pair (1 -> 0).
        let files = vec![
            make_scanned_file("a.jpg", Some(rotated_hash), None),
            make_scanned_file("b.jpg", Some(feats.to_hash()), Some(Arc::new(feats))),
        ];
        let cfg = ScanConfig {
            paths: vec![],
            rehash: false,
            similarity: 0,
            group_by: "name".to_string(),
            group_sort: GroupSortOrder::Distance,
            identical_first: true,
            extensions: vec![],
            ignore_same_stem: true,
            calc_pixel_hash: false,
        };

        let (groups, _, _) = group_with_pdqhash(&files, &cfg);
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].len(), 2);
    }

    #[test]
    fn test_ext_checks_case_insensitive() {
        assert!(is_raw_ext(Path::new("photo.CR3")));
        assert!(!is_raw_ext(Path::new("photo.JPG")));
        assert!(is_image_ext(Path::new("photo.JXL")));
        assert!(is_image_ext(Path::new("icon.SVG")));
        assert!(is_image_ext(Path::new("diagram.svgz")));
        assert!(!is_image_ext(Path::new("notes.txt")));
    }

    fn make_meta(
        name: &str,
        size: u64,
        modified_secs: i64,
        resolution: Option<(u32, u32)>,
    ) -> FileMetadata {
        FileMetadata {
            path: std::path::PathBuf::from(name),
            size,
            modified: Timestamp::from_second(modified_secs).unwrap_or(Timestamp::UNIX_EPOCH),
            pdqhash: None,
            pdq_quality: None,
            resolution,
            content_hash: [0u8; 32],
            pixel_hash: None,
            orientation: 1,
            gps_pos: None,
            unique_file_id: 0,
            exif_timestamp: None,
        }
    }

    #[test]
    fn test_sort_files_by_resolution() {
        let mut files = vec![
            make_meta("unknown.jpg", 500, 100, None),
            make_meta("hd.jpg", 1000, 100, Some((1920, 1080))),
            make_meta("uhd.jpg", 2000, 100, Some((3840, 2160))),
            make_meta("gigapixel.jpg", 4000, 100, Some((100_000, 60_000))),
            make_meta("thumb.jpg", 100, 100, Some((640, 480))),
        ];

        sort_files(&mut files, "resolution-desc");
        let desc_names: Vec<&str> = files.iter().filter_map(|f| f.path.to_str()).collect();
        assert_eq!(
            desc_names,
            vec!["gigapixel.jpg", "uhd.jpg", "hd.jpg", "thumb.jpg", "unknown.jpg"]
        );

        sort_files(&mut files, "resolution");
        let asc_names: Vec<&str> = files.iter().filter_map(|f| f.path.to_str()).collect();
        assert_eq!(
            asc_names,
            vec!["thumb.jpg", "hd.jpg", "uhd.jpg", "gigapixel.jpg", "unknown.jpg"]
        );
    }

    #[test]
    fn test_sort_duplicate_groups_all_modes() {
        let g_ident_small = vec![
            make_meta("img_10.jpg", 100, 1_000, Some((800, 600))),
            make_meta("img_10_copy.jpg", 100, 1_100, Some((800, 600))),
        ];
        let info_ident_small = GroupInfo { max_dist: 0, status: GroupStatus::AllIdentical };

        let g_fuzzy_hi_res = vec![
            make_meta("img_2.jpg", 5_000, 3_000, Some((4000, 3000))),
            make_meta("img_2_edit.jpg", 4_000, 2_500, Some((2000, 1500))),
            make_meta("img_2_crop.jpg", 3_000, 2_000, Some((1600, 1200))),
        ];
        let info_fuzzy_hi_res = GroupInfo { max_dist: 12, status: GroupStatus::None };

        let g_fuzzy_old_huge = vec![
            make_meta("img_1.jpg", 9_000, 500, Some((1920, 1080))),
            make_meta("img_1_b.jpg", 8_000, 600, Some((1920, 1080))),
        ];
        let info_fuzzy_old_huge = GroupInfo { max_dist: 4, status: GroupStatus::None };

        let run_sort = |order: GroupSortOrder, ident_first: bool| -> Vec<String> {
            let mut groups =
                vec![g_fuzzy_hi_res.clone(), g_fuzzy_old_huge.clone(), g_ident_small.clone()];
            let mut infos = vec![info_fuzzy_hi_res, info_fuzzy_old_huge, info_ident_small];
            sort_duplicate_groups(&mut groups, &mut infos, order, ident_first);
            groups
                .iter()
                .filter_map(|g| g.first().and_then(|f| f.path.to_str()).map(str::to_string))
                .collect()
        };

        // Default: identical first, then max_dist asc (4 before 12)
        assert_eq!(
            run_sort(GroupSortOrder::Distance, true),
            vec!["img_10.jpg", "img_1.jpg", "img_2.jpg"]
        );

        // Resolution desc with identical_first=true keeps identical group first, then highest res
        assert_eq!(
            run_sort(GroupSortOrder::ResolutionDesc, true),
            vec!["img_10.jpg", "img_2.jpg", "img_1.jpg"]
        );
        // Resolution desc with identical_first=false sorts purely by max resolution desc
        assert_eq!(
            run_sort(GroupSortOrder::ResolutionDesc, false),
            vec!["img_2.jpg", "img_1.jpg", "img_10.jpg"]
        );
        assert_eq!(
            run_sort(GroupSortOrder::Resolution, false),
            vec!["img_10.jpg", "img_2.jpg", "img_1.jpg"]
        );

        // Modification date
        assert_eq!(
            run_sort(GroupSortOrder::DateDesc, false),
            vec!["img_2.jpg", "img_10.jpg", "img_1.jpg"]
        );
        assert_eq!(
            run_sort(GroupSortOrder::Date, false),
            vec!["img_1.jpg", "img_10.jpg", "img_2.jpg"]
        );

        // Size
        assert_eq!(
            run_sort(GroupSortOrder::SizeDesc, false),
            vec!["img_1.jpg", "img_2.jpg", "img_10.jpg"]
        );
        assert_eq!(
            run_sort(GroupSortOrder::Size, false),
            vec!["img_10.jpg", "img_2.jpg", "img_1.jpg"]
        );

        // File count
        assert_eq!(
            run_sort(GroupSortOrder::CountDesc, false),
            vec!["img_2.jpg", "img_10.jpg", "img_1.jpg"]
        );

        // Natural name (img_1 < img_2 < img_10)
        assert_eq!(
            run_sort(GroupSortOrder::NameNatural, false),
            vec!["img_1.jpg", "img_2.jpg", "img_10.jpg"]
        );
        assert_eq!(
            run_sort(GroupSortOrder::NameNaturalDesc, false),
            vec!["img_10.jpg", "img_2.jpg", "img_1.jpg"]
        );
    }

    fn make_meta_with_hashes(
        name: &str,
        size: u64,
        content_hash: [u8; 32],
        pixel_hash: Option<[u8; 32]>,
    ) -> FileMetadata {
        let mut meta = make_meta(name, size, 100, Some((1920, 1080)));
        meta.content_hash = content_hash;
        meta.pixel_hash = pixel_hash;
        meta
    }

    #[test]
    fn test_analyze_group_respects_file_sort_over_ext_priority() {
        let ext_priorities: HashMap<String, usize> =
            [("jpg".to_string(), 0), ("jpeg".to_string(), 1)].into_iter().collect();

        // Smallest file is JPEG (in ext_priorities), larger files are PNG (not in ext_priorities).
        let mut files = vec![
            make_meta_with_hashes("small.jpg", 100, [1u8; 32], None),
            make_meta_with_hashes("medium.png", 500, [2u8; 32], None),
            make_meta_with_hashes("large.png", 2_000, [3u8; 32], None),
        ];

        analyze_group(&mut files, "size-desc", &ext_priorities);
        let desc_names: Vec<&str> = files.iter().filter_map(|f| f.path.to_str()).collect();
        assert_eq!(desc_names, vec!["large.png", "medium.png", "small.jpg"]);

        analyze_group(&mut files, "size", &ext_priorities);
        let asc_names: Vec<&str> = files.iter().filter_map(|f| f.path.to_str()).collect();
        assert_eq!(asc_names, vec!["small.jpg", "medium.png", "large.png"]);

        // Equal sizes still use extension priority as tie-breaker.
        let mut tied = vec![
            make_meta_with_hashes("a.png", 500, [1u8; 32], None),
            make_meta_with_hashes("b.jpg", 500, [2u8; 32], None),
        ];
        analyze_group(&mut tied, "size-desc", &ext_priorities);
        let tied_names: Vec<&str> = tied.iter().filter_map(|f| f.path.to_str()).collect();
        assert_eq!(tied_names, vec!["b.jpg", "a.png"]);
    }

    #[test]
    fn test_analyze_group_keeps_identical_subgroups_contiguous_in_sort_order() {
        let ext_priorities: HashMap<String, usize> = [("jpg".to_string(), 0)].into_iter().collect();

        // Pixel-identical JPEG (small) and PNGs (larger) stay in size-desc order.
        let shared_px = Some([0xAAu8; 32]);
        let mut pixel_group = vec![
            make_meta_with_hashes("small.jpg", 100, [1u8; 32], shared_px),
            make_meta_with_hashes("medium.png", 1_000, [2u8; 32], shared_px),
            make_meta_with_hashes("large.png", 2_000, [3u8; 32], shared_px),
        ];
        analyze_group(&mut pixel_group, "size-desc", &ext_priorities);
        let px_names: Vec<&str> = pixel_group.iter().filter_map(|f| f.path.to_str()).collect();
        assert_eq!(px_names, vec!["large.png", "medium.png", "small.jpg"]);

        // Two bit-identical small JPEGs + one larger unique PNG: largest file first,
        // bit-identical copies kept contiguous after it.
        let mut mixed = vec![
            make_meta_with_hashes("small1.jpg", 100, [0x10u8; 32], None),
            make_meta_with_hashes("small2.jpg", 100, [0x10u8; 32], None),
            make_meta_with_hashes("large.png", 2_000, [0x20u8; 32], None),
        ];
        analyze_group(&mut mixed, "size-desc", &ext_priorities);
        let mixed_names: Vec<&str> = mixed.iter().filter_map(|f| f.path.to_str()).collect();
        assert_eq!(mixed_names, vec!["large.png", "small1.jpg", "small2.jpg"]);

        // Two separate bit-identical pairs of different sizes: larger pair comes first
        // even when its content_hash sorts after the smaller pair's hash.
        let mut two_pairs = vec![
            make_meta_with_hashes("s1.jpg", 100, [0x01u8; 32], None),
            make_meta_with_hashes("s2.jpg", 100, [0x01u8; 32], None),
            make_meta_with_hashes("b1.png", 2_000, [0xFFu8; 32], None),
            make_meta_with_hashes("b2.png", 2_000, [0xFFu8; 32], None),
        ];
        analyze_group(&mut two_pairs, "size-desc", &ext_priorities);
        let pair_names: Vec<&str> = two_pairs.iter().filter_map(|f| f.path.to_str()).collect();
        assert_eq!(pair_names, vec!["b1.png", "b2.png", "s1.jpg", "s2.jpg"]);

        // Interleaved bit-identical copies stay contiguous at their first-ranked slot.
        let mut interleaved = vec![
            make_meta_with_hashes("c_copy2.png", 500, [0x11u8; 32], None),
            make_meta_with_hashes("b_unique.jpg", 500, [0x22u8; 32], None),
            make_meta_with_hashes("a_copy1.png", 500, [0x11u8; 32], None),
        ];
        analyze_group(&mut interleaved, "name", &ext_priorities);
        let inter_names: Vec<&str> = interleaved.iter().filter_map(|f| f.path.to_str()).collect();
        assert_eq!(inter_names, vec!["a_copy1.png", "c_copy2.png", "b_unique.jpg"]);
    }
}

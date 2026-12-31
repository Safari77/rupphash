use std::{
    borrow::Cow,
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
};

use crossbeam_channel::{Receiver, Sender, unbounded};
use eframe::egui;
use fast_image_resize::{PixelType, ResizeOptions, Resizer, images::Image as FastImage};

use super::{
    animation::{
        decode_animated_gif_frames, decode_animated_webp_frames, is_animated_gif, is_animated_webp,
    },
    histogram::compute_histogram_from_colorimage,
    thumbnails::{dynamic_image_to_egui, extract_best_thumbnail, extract_biggest_exif_preview},
    types::{DeepColorCaps, DeepPixels, ImageLoadFailure, ImageLoadResult, MAX_TEXTURE_SIDE},
};
use crate::{img_debug, raw_exif, scanner::is_raw_ext};

/// The pixel representation a decode produced.
///
/// Sources with more than 8 bits per channel go to a deep texture when the
/// swapchain can carry them; everything else stays on the 8-bit `ColorImage`
/// path that egui uploads for us.
enum DecodedImage {
    Srgb8(egui::ColorImage),
    Deep { width: u32, height: u32, pixels: DeepPixels },
}

/// Unpack deep pixels into an 8-bit `ColorImage`.
///
/// Only for histogram and palette analysis, which downsamples to 128x128 and
/// buckets into 256 bins — the discarded low bits cannot affect the result.
fn deep_to_colorimage(pixels: &DeepPixels, width: u32, height: u32) -> egui::ColorImage {
    let expected = (width as usize).saturating_mul(height as usize);
    let mut px: Vec<egui::Color32> = match pixels {
        DeepPixels::Rgb10a2(data) => data
            .iter()
            .take(expected)
            .map(|&p| {
                let r = ((p & 0x3FF) >> 2) as u8;
                let g = (((p >> 10) & 0x3FF) >> 2) as u8;
                let b = (((p >> 20) & 0x3FF) >> 2) as u8;
                // 2-bit alpha: 0..3 -> 0..255.
                let a = ((p >> 30) & 0x3).saturating_mul(85) as u8;
                egui::Color32::from_rgba_unmultiplied(r, g, b, a)
            })
            .collect(),
        DeepPixels::Rgba16(data) => data
            .as_chunks::<4>()
            .0
            .iter()
            .take(expected)
            .map(|c| {
                egui::Color32::from_rgba_unmultiplied(
                    (c[0] >> 8) as u8,
                    (c[1] >> 8) as u8,
                    (c[2] >> 8) as u8,
                    (c[3] >> 8) as u8,
                )
            })
            .collect(),
    };
    if px.len() < expected {
        px.resize(expected, egui::Color32::TRANSPARENT);
    }
    egui::ColorImage::new([width as usize, height as usize], px)
}

pub(in crate::gui) type ImageLoadRequest = (PathBuf, usize, usize);
pub(in crate::gui) type ImageLoadResponse = (ImageLoadRequest, ImageLoadResult);

/// Configuration captured once when spawning the background image loader pool.
#[derive(Clone, Copy)]
pub(in crate::gui) struct ImageLoaderConfig {
    pub use_thumbnails: bool,
    pub content_key: [u8; 32],
    pub palette: crate::db::PaletteConfig,
    pub hdr: crate::db::HdrConfig,
    pub pdf: crate::db::PdfConfig,
    pub svg: crate::db::SvgConfig,
}

pub(in crate::gui) fn spawn_image_loader_pool(
    config: ImageLoaderConfig,
    histogram_enabled: Arc<AtomicBool>,
    deep_caps: Arc<DeepColorCaps>,
) -> (Sender<ImageLoadRequest>, Receiver<ImageLoadResponse>) {
    let (tx, rx) = unbounded::<ImageLoadRequest>();
    let (result_tx, result_rx) = unbounded();

    let num_threads = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4).min(8);

    for _ in 0..num_threads {
        let rx_clone = rx.clone();
        let tx_clone = result_tx.clone();
        let hist_flag = Arc::clone(&histogram_enabled);
        let caps = Arc::clone(&deep_caps);

        thread::spawn(move || {
            while let Ok((path, g_idx, f_idx)) = rx_clone.recv() {
                // Load & Process (Resize + Orientation)
                // Cache eviction handles cleanup for images outside the active window.

                // Check for animated WebP/GIF before standard loading
                let ext_lower = path
                    .extension()
                    .and_then(|e| e.to_str())
                    .map(|e| e.to_ascii_lowercase())
                    .unwrap_or_default();
                let is_webp = ext_lower == "webp";
                let is_gif = ext_lower == "gif";

                // Read once so the animation probe and the still-image hash/decode path
                // share the same buffer.
                let prefetched: Option<Vec<u8>> = if is_webp || is_gif {
                    match std::fs::read(&path) {
                        Ok(bytes) => Some(bytes),
                        Err(err) => {
                            let _ = tx_clone.send((
                                (path, g_idx, f_idx),
                                ImageLoadResult::Failed(ImageLoadFailure::from_read_error(&err)),
                            ));
                            continue;
                        },
                    }
                } else {
                    None
                };

                if let Some(bytes) = prefetched.as_deref() {
                    let animated_result = if is_webp && is_animated_webp(bytes) {
                        Some(decode_animated_webp_frames(&path, bytes))
                    } else if is_gif && is_animated_gif(bytes) {
                        Some(decode_animated_gif_frames(&path, bytes))
                    } else {
                        None
                    };

                    if let Some(decode_result) = animated_result {
                        let result = match decode_result {
                            Ok((frames, durations, dims, orientation)) => {
                                // Compute content_hash
                                let content_hash = {
                                    let mut hasher = blake3::Hasher::new_keyed(&config.content_key);
                                    hasher.update(bytes);
                                    *hasher.finalize().as_bytes()
                                };
                                let exif_timestamp =
                                    crate::exif_extract::read_exif_data(&path, Some(bytes))
                                        .and_then(|exif| {
                                            crate::exif_extract::get_exif_timestamp(&exif)
                                        });

                                ImageLoadResult::AnimatedLoaded {
                                    frames,
                                    durations,
                                    resolution: dims,
                                    orientation,
                                    content_hash,
                                    exif_timestamp,
                                }
                            },
                            Err(e) => {
                                ImageLoadResult::Failed(ImageLoadFailure::from_decode_error(e))
                            },
                        };
                        let _ = tx_clone.send(((path, g_idx, f_idx), result));
                        continue;
                    }
                }

                let result =
                    match load_and_process_image_with_hash(&path, config, &caps, prefetched) {
                        Ok((decoded, dims, orientation, content_hash, exif_timestamp)) => {
                            // Only compute histogram + palette when the overlay is enabled;
                            // if the user toggles it on later, render_histogram queues the
                            // miss on the histogram pool rather than decoding inline.
                            let hist_palette = if hist_flag.load(Ordering::Relaxed) {
                                // The analysis code works on 8-bit ColorImages; a 10-bit
                                // decode is unpacked to one here, which costs nothing in
                                // accuracy since it downsamples to 128x128 anyway.
                                let (analysis_img, pre_resized) = match &decoded {
                                    DecodedImage::Srgb8(img) => (
                                        Cow::Borrowed(img),
                                        img.resolution() != [dims.0 as usize, dims.1 as usize],
                                    ),
                                    DecodedImage::Deep { width, height, pixels } => (
                                        Cow::Owned(deep_to_colorimage(pixels, *width, *height)),
                                        *width != dims.0 || *height != dims.1,
                                    ),
                                };
                                let hp = compute_histogram_from_colorimage(
                                    &analysis_img,
                                    config.palette,
                                    pre_resized,
                                );

                                // Log dominant colors as gamma-encoded sRGB values
                                let colors_str: Vec<String> = hp
                                    .palette
                                    .iter()
                                    .map(|(c, w)| {
                                        format!(
                                            "({}, {}, {} {:.0}%)",
                                            c.r(),
                                            c.g(),
                                            c.b(),
                                            w * 100.0
                                        )
                                    })
                                    .collect();
                                eprintln!(
                                    "[PALETTE] {:?}: [{}]",
                                    path.file_name().unwrap_or_default(),
                                    colors_str.join(", ")
                                );

                                Some(hp)
                            } else {
                                None
                            };

                            match decoded {
                                DecodedImage::Srgb8(img) => ImageLoadResult::Loaded(
                                    img,
                                    dims,
                                    orientation,
                                    content_hash,
                                    exif_timestamp,
                                    hist_palette,
                                ),
                                DecodedImage::Deep { width, height, pixels } => {
                                    ImageLoadResult::LoadedDeep {
                                        pixels,
                                        width,
                                        height,
                                        resolution: dims,
                                        orientation,
                                        content_hash,
                                        exif_timestamp,
                                        hist_palette,
                                    }
                                },
                            }
                        },
                        Err(failure) => ImageLoadResult::Failed(failure),
                    };
                let _ = tx_clone.send(((path, g_idx, f_idx), result));
            }
        });
    }

    (tx, result_rx)
}

type ProcessedImageWithHash = (DecodedImage, (u32, u32), u8, [u8; 32], Option<i64>);

fn load_and_process_image_with_hash(
    path: &Path,
    config: ImageLoaderConfig,
    caps: &DeepColorCaps,
    prefetched: Option<Vec<u8>>,
) -> Result<ProcessedImageWithHash, ImageLoadFailure> {
    // Read file once for both hashing and image processing — or reuse what the
    // caller already read, which the GIF/WebP animation probe in the worker
    // loop has in hand by the time it gets here.
    let bytes = match prefetched {
        Some(b) => b,
        None => fs::read(path).map_err(|e| ImageLoadFailure::from_read_error(&e))?,
    };

    // Compute content_hash using BLAKE3
    let content_hash = {
        let mut hasher = blake3::Hasher::new_keyed(&config.content_key);
        hasher.update(&bytes);
        *hasher.finalize().as_bytes()
    };

    // Read EXIF timestamp - with rsraw fallback for RAW files
    let exif_timestamp = crate::exif_extract::read_exif_data(path, Some(&bytes))
        .and_then(|exif| crate::exif_extract::get_exif_timestamp(&exif))
        .or_else(|| {
            // Fallback to rsraw for RAW files if kamadak-exif failed
            if is_raw_ext(path) {
                rsraw::RawImage::open(&bytes)
                    .ok()
                    .and_then(|raw| raw_exif::get_timestamp_from_raw(&raw))
            } else {
                None
            }
        });

    // Process the image using existing logic
    let (img, dims, orientation) = load_and_process_image_from_bytes(
        path,
        &bytes,
        config.use_thumbnails,
        config.hdr,
        config.pdf,
        config.svg,
        caps,
    )
    .map_err(ImageLoadFailure::from_decode_error)?;

    Ok((img, dims, orientation, content_hash, exif_timestamp))
}

/// `maybe_resize_image` for the 8-bit path, wrapped as a `DecodedImage`.
fn srgb8_result(
    color_image: egui::ColorImage,
    real_dims: (u32, u32),
    orientation: u8,
    path: &Path,
) -> (DecodedImage, (u32, u32), u8) {
    eprintln!("[DEBUG-HDR] {:?}: srgb8_result (8-bit sRGB path)", path);
    let (img, dims, orient) = maybe_resize_image(color_image, real_dims, orientation, path);
    (DecodedImage::Srgb8(img), dims, orient)
}

/// MAX_TEXTURE_SIDE guard for the 10-bit path.
///
/// `fast_image_resize` cannot operate on packed 2:10:10:10, so oversized images
/// are downscaled while still a `DynamicImage` — which also keeps the resample
/// itself at the source bit depth.
fn maybe_downscale_dynamic(img: image::DynamicImage, path: &Path) -> image::DynamicImage {
    let (w, h) = (img.width(), img.height());
    if w as usize <= MAX_TEXTURE_SIDE && h as usize <= MAX_TEXTURE_SIDE {
        return img;
    }
    let scale = MAX_TEXTURE_SIDE as f32 / w.max(h) as f32;
    let new_w = ((w as f32 * scale).round() as u32).max(1);
    let new_h = ((h as f32 * scale).round() as u32).max(1);
    eprintln!("[DEBUG] Downscaled (deep) {:?} from {}x{} to {}x{}", path, w, h, new_w, new_h);
    img.resize_exact(new_w, new_h, image::imageops::FilterType::Lanczos3)
}

/// True when the decoded image carries more than 8 bits per channel and is
/// therefore worth keeping in a deep texture. An 8-bit source gains nothing —
/// expanding 256 levels to 1023 adds no information.
fn is_deep_color(img: &image::DynamicImage) -> bool {
    matches!(
        img.color(),
        image::ColorType::L16
            | image::ColorType::La16
            | image::ColorType::Rgb16
            | image::ColorType::Rgba16
            | image::ColorType::Rgb32F
            | image::ColorType::Rgba32F
    )
}

/// True when the image actually uses its alpha channel.
///
/// A fully opaque RGBA source is far more common than a genuinely transparent
/// one, and opaque images can stay on the 4-bytes-per-pixel Rgb10a2 path, so
/// the scan is worth it. Bails at the first non-opaque pixel.
fn has_real_transparency(img: &image::DynamicImage) -> bool {
    use image::DynamicImage as D;
    match img {
        D::ImageRgba16(b) => b.as_raw().as_chunks::<4>().0.iter().any(|p| p[3] != u16::MAX),
        D::ImageLumaA16(b) => b.as_raw().as_chunks::<2>().0.iter().any(|p| p[1] != u16::MAX),
        D::ImageRgba32F(b) => b.as_raw().as_chunks::<4>().0.iter().any(|p| p[3] < 1.0),
        // DynamicImage is non_exhaustive; anything else either has no alpha
        // channel at all or is 8-bit and never reaches the deep path.
        _ => img.color().has_alpha(),
    }
}

/// Choose the deep pixel format for an image that has already been established
/// as deep-colour, or `None` if it has to fall back to the 8-bit path.
///
/// Transparent images cannot use Rgb10a2Unorm: two bits of alpha quantises
/// every pixel to fully transparent, 1/3, 2/3 or opaque, which wrecks soft
/// edges and gradients. They need Rgba16Unorm, and if the device lacks
/// TEXTURE_FORMAT_16BIT_NORM the dithered 8-bit path — with a correct 8-bit
/// alpha channel — is a far better answer than 2-bit alpha.
fn deep_format_for(img: &image::DynamicImage, caps: &DeepColorCaps) -> Option<bool> {
    if !has_real_transparency(img) {
        return Some(false); // opaque -> Rgb10a2
    }
    if caps.rgba16() {
        Some(true) // transparent -> Rgba16
    } else {
        None // transparent, no 16-bit norm support -> 8-bit fallback
    }
}

/// Pick the final pixel representation for a plain (non-HDR) decoded image.
///
/// `cicp` is the source's signalling, if any. Absent signalling means sRGB —
/// that is what an untagged still has always meant — but a cICP that says
/// anything else has to be converted before the pixels can go to an sRGB
/// surface. Transfer 1 (BT.709) is the common case and the easy one to miss:
/// it is a camera OETF whose display counterpart is BT.1886 (γ2.4), not sRGB,
/// so passing those code values through unchanged lifts the shadows by up to
/// ~12 8-bit codes.
fn finish_dynamic(
    dyn_img: image::DynamicImage,
    real_dims: (u32, u32),
    orientation: u8,
    caps: &DeepColorCaps,
    cicp: Option<crate::hdr::Cicp>,
    path: &Path,
) -> (DecodedImage, (u32, u32), u8) {
    let convert = cicp.filter(|c| !c.is_display_ready_srgb());
    if let Some(c) = convert {
        eprintln!(
            "[DEBUG-HDR] {:?}: SDR transfer conversion (primaries={} transfer={} full_range={})",
            path, c.color_primaries, c.transfer_characteristics, c.full_range,
        );
    }

    if caps.enabled()
        && is_deep_color(&dyn_img)
        && let Some(wide) = deep_format_for(&dyn_img, caps)
    {
        let dyn_img = maybe_downscale_dynamic(dyn_img, path);
        let (w, h, pixels) = match (wide, convert) {
            (true, Some(c)) => {
                let (w, h, data) = crate::hdr::convert_sdr_to_srgb_rgba16(&dyn_img, c);
                (w, h, DeepPixels::Rgba16(data))
            },
            (true, None) => {
                let (w, h, data) = crate::hdr::requantize_srgb16_to_rgba16(&dyn_img);
                (w, h, DeepPixels::Rgba16(data))
            },
            (false, Some(c)) => {
                let (w, h, data) = crate::hdr::convert_sdr_to_srgb_rgb10a2(&dyn_img, c);
                (w, h, DeepPixels::Rgb10a2(data))
            },
            (false, None) => {
                let (w, h, data) = crate::hdr::requantize_srgb16_to_rgb10a2(&dyn_img);
                (w, h, DeepPixels::Rgb10a2(data))
            },
        };
        return (DecodedImage::Deep { width: w, height: h, pixels }, real_dims, orientation);
    }

    // 8-bit fallback. The conversion is just as necessary here — an 8-bit
    // BT.709-tagged PNG is exactly as light as the 16-bit one was.
    if let Some(c) = convert {
        let rgba = crate::hdr::convert_sdr_to_srgb8(&dyn_img, c);
        let img = egui::ColorImage::from_rgba_unmultiplied(
            [rgba.width() as usize, rgba.height() as usize],
            rgba.as_flat_samples().as_slice(),
        );
        return srgb8_result(img, real_dims, orientation, path);
    }

    srgb8_result(dynamic_image_to_egui(dyn_img), real_dims, orientation, path)
}

/// Resize image if it exceeds MAX_TEXTURE_SIDE to prevent egui panics
fn maybe_resize_image(
    mut color_image: egui::ColorImage,
    real_dims: (u32, u32),
    orientation: u8,
    path: &Path,
) -> (egui::ColorImage, (u32, u32), u8) {
    let w = color_image.width();
    let h = color_image.height();

    if w > MAX_TEXTURE_SIDE || h > MAX_TEXTURE_SIDE {
        let scale = (MAX_TEXTURE_SIDE as f32) / (w.max(h) as f32);
        let new_w = ((w as f32 * scale).round() as usize).clamp(1, MAX_TEXTURE_SIDE);
        let new_h = ((h as f32 * scale).round() as usize).clamp(1, MAX_TEXTURE_SIDE);

        let pixel_type = PixelType::U8x4;

        let resized = {
            let raw_pixels = color_image.as_raw_mut();
            FastImage::from_slice_u8(w as u32, h as u32, raw_pixels, pixel_type).ok().and_then(
                |src_image| {
                    let mut dst_image = FastImage::new(new_w as u32, new_h as u32, pixel_type);
                    let mut resizer = Resizer::new();
                    resizer
                        .resize(&src_image, &mut dst_image, &ResizeOptions::default())
                        .ok()
                        .map(|_| dst_image)
                },
            )
        };

        if let Some(dst_image) = resized {
            eprintln!("[DEBUG] Fast-Resized {:?} from {}x{} to {}x{}", path, w, h, new_w, new_h);
            color_image =
                egui::ColorImage::from_rgba_premultiplied([new_w, new_h], dst_image.buffer());
        }
    }
    (color_image, real_dims, orientation)
}

/// Wrap a 16-bit LibRaw full decode as a `DynamicImage` so it can go through the
/// same `finish_dynamic` path as every other deep-colour source.
///
/// The `to_vec` is a full copy (~360 MB for a 60 MP RGB decode), unavoidable
/// unless rsraw grows a way to hand over the buffer.
fn raw16_to_dynamic(w: usize, h: usize, samples: &[u16]) -> Result<image::DynamicImage, String> {
    let total_pixels = w.saturating_mul(h);
    let rgb_samples = total_pixels.saturating_mul(3);
    if samples.len() == total_pixels {
        // Monochrome sensor
        image::ImageBuffer::<image::Luma<u16>, _>::from_raw(w as u32, h as u32, samples.to_vec())
            .map(image::DynamicImage::ImageLuma16)
            .ok_or_else(|| "RAW: failed to build 16-bit grayscale buffer".to_string())
    } else if samples.len() == rgb_samples {
        image::ImageBuffer::<image::Rgb<u16>, _>::from_raw(w as u32, h as u32, samples.to_vec())
            .map(image::DynamicImage::ImageRgb16)
            .ok_or_else(|| "RAW: failed to build 16-bit RGB buffer".to_string())
    } else {
        Err(format!(
            "RAW size mismatch: expected {} (Mono) or {} (RGB) u16 samples, got {}. \
             If that is exactly double, ProcessedImage<BIT_DEPTH_16> is handing back \
             bytes rather than u16 and needs a cast at the call site.",
            total_pixels,
            rgb_samples,
            samples.len()
        ))
    }
}

fn load_and_process_image_from_bytes(
    path: &Path,
    bytes: &[u8],
    use_thumbnails: bool,
    hdr_config: crate::db::HdrConfig,
    pdf_config: crate::db::PdfConfig,
    svg_config: crate::db::SvgConfig,
    caps: &DeepColorCaps,
) -> Result<(DecodedImage, (u32, u32), u8), String> {
    if is_raw_ext(path) {
        let exif_orientation = crate::exif_extract::get_orientation(path, Some(bytes));

        let mut raw = match rsraw::RawImage::open(bytes) {
            Ok(r) => r,
            Err(e) => {
                // LibRaw failed
                if use_thumbnails
                    && let Some((thumb, thumb_orient)) = extract_biggest_exif_preview(path, bytes)
                {
                    let dims = (thumb.width() as u32, thumb.height() as u32);
                    let actual_orientation =
                        if thumb_orient != 1 { thumb_orient } else { exif_orientation };
                    return Ok(srgb8_result(thumb, dims, actual_orientation, path));
                }

                return Err(format!("Failed to open RAW file (and EXIF fallback failed): {}", e));
            },
        };

        // Sensor-crop dimensions
        let raw_dims = (raw.width(), raw.height());
        // LibRaw computes the sensor orientation (sizes.flip) even for
        // RAW containers that kamadak-exif can´t parse
        let raw_orientation = crate::raw_exif::get_orientation_from_raw(&raw);
        let raw_fallback_orientation =
            if exif_orientation != 1 { exif_orientation } else { raw_orientation };

        // Try standard rsraw thumbnail extraction first if it managed to open
        if use_thumbnails && let Some((thumb, thumb_orient)) = extract_best_thumbnail(&mut raw) {
            let actual_orientation =
                if thumb_orient != 1 { thumb_orient } else { raw_fallback_orientation };
            return Ok(srgb8_result(thumb, raw_dims, actual_orientation, path));
        }

        raw.set_use_camera_wb(true);
        // Decode at 16 bits only when a deep texture can actually show them
        let full_decode: Result<(DecodedImage, (u32, u32)), String> = match raw.unpack() {
            Ok(_) => {
                if caps.enabled() {
                    raw.process::<{ rsraw::BIT_DEPTH_16 }>()
                        .map_err(|e| format!("Failed to process RAW: {}", e))
                        .and_then(|processed| {
                            let w = processed.width() as usize;
                            let h = processed.height() as usize;
                            raw16_to_dynamic(w, h, &processed)
                                .map(|img| (img, (w as u32, h as u32)))
                        })
                        // RAW carries no alpha, so this always lands on the  4-bytes-per-pixel Rgb10a2 path, never Rgba16.
                        .map(|(dyn_img, dims)| {
                            (finish_dynamic(dyn_img, dims, 1, caps, None, path).0, dims)
                        })
                } else {
                    raw.process::<{ rsraw::BIT_DEPTH_8 }>()
                        .map_err(|e| format!("Failed to process RAW: {}", e))
                        .and_then(|processed| {
                            let w = processed.width() as usize;
                            let h = processed.height() as usize;
                            let total_pixels = w.checked_mul(h).ok_or_else(|| {
                                "RAW dimensions overflow".to_string()
                            })?;
                            let img = if processed.len() == total_pixels {
                                // Monochrome
                                egui::ColorImage::from_gray([w, h], &processed)
                            } else if processed.len() == total_pixels.saturating_mul(3) {
                                // RGB
                                egui::ColorImage::from_rgb([w, h], &processed)
                            } else {
                                return Err(format!(
                                    "RAW size mismatch: expected {} (Mono) or {} (RGB) bytes, got {}",
                                    total_pixels,
                                    total_pixels.saturating_mul(3),
                                    processed.len()
                                ));
                            };
                            Ok((img, (w as u32, h as u32)))
                        })
                        .map(|(img, dims)| {
                            (DecodedImage::Srgb8(maybe_resize_image(img, dims, 1, path).0), dims)
                        })
                }
            },
            Err(e) => Err(format!("Failed to unpack RAW: {}", e)),
        };

        match full_decode {
            Ok((decoded, dims)) => return Ok((decoded, dims, 1)),
            Err(e) => {
                if let Some((thumb, thumb_orient)) = extract_best_thumbnail(&mut raw) {
                    let actual_orientation =
                        if thumb_orient != 1 { thumb_orient } else { raw_fallback_orientation };
                    return Ok(srgb8_result(thumb, raw_dims, actual_orientation, path));
                }
                return Err(e);
            },
        }
    }

    let ext = path
        .extension()
        .and_then(|s| s.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();

    let orientation = if crate::scanner::orientation_baked_into_pixels(path) {
        1
    } else {
        crate::exif_extract::get_orientation(path, Some(bytes))
    };

    let mut final_cicp = crate::hdr::detect_cicp(bytes);
    eprintln!("[DEBUG-IMAGE] {:?}: final detected cICP: {:?}", path, final_cicp);

    let dyn_img = if matches!(
        ext.as_str(),
        "jpg" | "jpeg" | "jxl" | "pdf" | "svg" | "svgz" | "tif" | "tiff" | "heic" | "heif"
    ) {
        eprintln!("[DEBUG-GUI] attempting scanner decode for {:?}", path);

        match crate::scanner::load_image_fast_with_configs(path, bytes, pdf_config, svg_config) {
            Ok(dyn_img) => {
                eprintln!("[DEBUG-GUI] scanner decode SUCCESS for {:?}", path);
                if matches!(ext.as_str(), "heic" | "heif")
                    && let Some(ref mut c) = final_cicp
                {
                    // libheif expands limited-range YCbCr to full-range RGB during matrix conversion
                    c.full_range = true;
                }
                dyn_img
            },
            Err(err_msg) => {
                eprintln!("[DEBUG-GUI] scanner decode FAILED for {:?}: {}", path, err_msg);
                return Err(format!("Failed to decode {} file: {}", ext.to_uppercase(), err_msg));
            },
        }
    } else {
        let mut reader = image::ImageReader::new(std::io::Cursor::new(bytes))
            .with_guessed_format()
            .unwrap_or_else(|_| image::ImageReader::new(std::io::Cursor::new(bytes)));

        if reader.format().is_none()
            && let Ok(fmt) = image::ImageFormat::from_path(path)
        {
            reader.set_format(fmt);
        }

        let format_name =
            reader.format().map(|f| format!("{:?}", f)).unwrap_or_else(|| "unknown".to_string());

        reader.decode().map_err(|e| format!("Failed to decode {}: {}", format_name, e))?
    };

    img_debug!("[DEBUG-IMAGE] Decoded DynamicImage format: {:?}", dyn_img.color());
    let dims = (dyn_img.width(), dyn_img.height());

    if let Some(cicp) = final_cicp.filter(|c| c.is_hdr()) {
        eprintln!(
            "[DEBUG-HDR] {:?}: cICP primaries={} transfer={} matrix={} full_range={}",
            path,
            cicp.color_primaries,
            cicp.transfer_characteristics,
            cicp.matrix_coefficients,
            cicp.full_range,
        );

        if caps.enabled()
            && let Some(wide) = deep_format_for(&dyn_img, caps)
        {
            let dyn_img = maybe_downscale_dynamic(dyn_img, path);
            let peak = hdr_config.sdr_peak_nits;
            let (w, h, pixels) = if wide {
                eprintln!(
                    "[DEBUG-HDR] {:?}: process_hdr_to_rgba16 (HDR -> deep Rgba16Unorm)",
                    path
                );
                let (w, h, data) = crate::hdr::process_hdr_to_rgba16(&dyn_img, cicp, peak);
                (w, h, DeepPixels::Rgba16(data))
            } else {
                eprintln!(
                    "[DEBUG-HDR] {:?}: process_hdr_to_rgb10a2 (HDR -> deep Rgb10a2Unorm)",
                    path
                );
                let (w, h, data) = crate::hdr::process_hdr_to_rgb10a2(&dyn_img, cicp, peak);
                (w, h, DeepPixels::Rgb10a2(data))
            };
            return Ok((DecodedImage::Deep { width: w, height: h, pixels }, dims, orientation));
        }

        // Downscale while still 16-bit
        let dyn_img = maybe_downscale_dynamic(dyn_img, path);
        eprintln!("[DEBUG-HDR] {:?}: process_hdr_to_sdr (HDR tone-mapped to 8-bit sRGB)", path);
        let rgba = crate::hdr::process_hdr_to_sdr(&dyn_img, cicp, hdr_config.sdr_peak_nits);
        let img = egui::ColorImage::from_rgba_unmultiplied(
            [rgba.width() as usize, rgba.height() as usize],
            rgba.as_flat_samples().as_slice(),
        );
        return Ok(srgb8_result(img, dims, orientation, path));
    }

    Ok(finish_dynamic(dyn_img, dims, orientation, caps, final_cicp, path))
}

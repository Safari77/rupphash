use std::{
    fs,
    path::{Path, PathBuf},
    thread,
};

use crossbeam_channel::{Receiver, Sender, unbounded};
use eframe::egui;
use fast_image_resize::{PixelType, ResizeOptions, Resizer, images::Image as FastImage};
use oklab::{LinearRgb, Oklab, linear_srgb_to_oklab};

use super::{
    palette::{
        blur_backdrop, kmeans_palette, oklab_from_premultiplied, opposite_color, srgb_to_linear,
        straight_rgb,
    },
    thumbnails::extract_biggest_exif_preview,
    types::HistPalette,
};
use crate::{gui::app::GuiApp, scanner::is_raw_ext};

/// Helper to extract L, A, and B channel histograms simultaneously
fn build_histograms(oklab_pixels: &[Oklab]) -> ([u32; 256], [u32; 256], [u32; 256]) {
    let mut hist_l = [0u32; 256];
    let mut hist_a = [0u32; 256];
    let mut hist_b = [0u32; 256];

    for p in oklab_pixels {
        // Lightness [0.0, 1.0]
        let bin_l = (p.l.clamp(0.0, 1.0) * 255.0).round() as usize;

        // A and B for sRGB practically bound between -0.3 and 0.3.
        // We map [-0.3, 0.3] to [0.0, 1.0]. This beautifully keeps pure grey (0.0)
        // exactly centered at bin 127 in the UI.
        let bin_a = (((p.a + 0.3) / 0.6).clamp(0.0, 1.0) * 255.0).round() as usize;
        let bin_b = (((p.b + 0.3) / 0.6).clamp(0.0, 1.0) * 255.0).round() as usize;

        if let Some(slot) = hist_l.get_mut(bin_l) {
            *slot = slot.saturating_add(1);
        }
        if let Some(slot) = hist_a.get_mut(bin_a) {
            *slot = slot.saturating_add(1);
        }
        if let Some(slot) = hist_b.get_mut(bin_b) {
            *slot = slot.saturating_add(1);
        }
    }

    (hist_l, hist_a, hist_b)
}

/// Compute luminance histogram and dominant color palette directly from an egui::ColorImage.
/// Downsamples to 128x128 once, converts to Oklab, then computes both histogram (from L)
/// and palette (via K-means++) from the same pixel buffer. This avoids running expensive
/// srgb_to_oklab_l on every pixel of the full-resolution image.
pub(super) fn compute_histogram_from_colorimage(
    img: &egui::ColorImage,
    palette_config: crate::db::PaletteConfig,
    pre_resized: bool,
) -> HistPalette {
    let crate::db::PaletteConfig {
        dominant_colors,
        saturation_bias: sat_bias,
        palette_sort: pal_sort,
    } = palette_config;
    let (src_w, src_h) = (img.width() as u32, img.height() as u32);
    let (dst_w, dst_h) = (128u32, 128u32);
    let total_pixels = (src_w as usize).saturating_mul(src_h as usize);

    if src_w == 0 || src_h == 0 || img.pixels().len() < total_pixels {
        let k = dominant_colors.clamp(1, 25);
        return HistPalette {
            hist_l: [0; 256],
            hist_a: [0; 256],
            hist_b: [0; 256],
            palette: vec![(egui::Color32::BLACK, 1.0 / k as f32); k],
            blur: blur_backdrop(&[egui::Color32::TRANSPARENT], 1, 1),
        };
    }

    let k = dominant_colors.clamp(1, 25);
    let low_color_palette: Option<Vec<(egui::Color32, f32)>> = if !pre_resized {
        let sample_count = total_pixels.min(4096);
        let step = total_pixels.checked_div(sample_count).unwrap_or(1).max(1);
        let mut counts: std::collections::HashMap<(u8, u8, u8), u32> =
            std::collections::HashMap::new();
        for &px in img.pixels().iter().take(total_pixels).step_by(step) {
            if let Some(rgb) = straight_rgb(px) {
                let entry = counts.entry(rgb).or_insert(0u32);
                *entry = entry.saturating_add(1);
            }
            if counts.len() > k {
                break;
            }
        }
        if counts.len() <= k && !counts.is_empty() {
            counts.clear();
            for &px in img.pixels().iter().take(total_pixels).step_by(step) {
                if let Some(rgb) = straight_rgb(px) {
                    let entry = counts.entry(rgb).or_insert(0u32);
                    *entry = entry.saturating_add(1);
                }
            }
            let total_sampled: u32 = counts.values().sum::<u32>().max(1);
            let mut colors: Vec<(Oklab, egui::Color32, f32)> = counts
                .iter()
                .map(|(&(r, g, b), &count)| {
                    let lr = srgb_to_linear(r as f32 / 255.0);
                    let lg = srgb_to_linear(g as f32 / 255.0);
                    let lb = srgb_to_linear(b as f32 / 255.0);
                    let ok = linear_srgb_to_oklab(LinearRgb { r: lr, g: lg, b: lb });
                    (ok, egui::Color32::from_rgb(r, g, b), count as f32 / total_sampled as f32)
                })
                .collect();
            colors.sort_by(|a, b| a.0.l.partial_cmp(&b.0.l).unwrap_or(std::cmp::Ordering::Equal));
            Some(colors.into_iter().map(|(_, c, w)| (c, w)).collect())
        } else {
            None
        }
    } else {
        None
    };

    const THUMB_PIXELS: usize = 128 * 128;
    let mut oklab_pixels = Vec::with_capacity(THUMB_PIXELS);
    let mut thumb: Vec<egui::Color32> = Vec::with_capacity(THUMB_PIXELS);
    let pixel_type = PixelType::U8x4;

    let resized_successfully =
        FastImage::from_vec_u8(src_w, src_h, img.as_raw().to_vec(), pixel_type).ok().and_then(
            |src_image| {
                let mut dst_image = FastImage::new(dst_w, dst_h, pixel_type);
                let mut resizer = Resizer::new();

                resizer
                    .resize(&src_image, &mut dst_image, &ResizeOptions::default())
                    .ok()
                    .map(|_| dst_image)
            },
        );

    if let Some(dst_image) = resized_successfully {
        for &chunk in dst_image.buffer().as_chunks::<4>().0 {
            thumb.push(egui::Color32::from_rgba_premultiplied(
                chunk[0], chunk[1], chunk[2], chunk[3],
            ));
            if let Some(ok) = oklab_from_premultiplied(chunk) {
                oklab_pixels.push(ok);
            }
        }
    } else {
        let src_w_usize = src_w as usize;
        let src_h_usize = src_h as usize;
        let dst_w_usize = dst_w as usize;
        let dst_h_usize = dst_h as usize;

        for dy in 0..dst_h_usize {
            let sy = dy.saturating_mul(src_h_usize).checked_div(dst_h_usize).unwrap_or(0);
            let row_offset = sy.saturating_mul(src_w_usize);
            for dx in 0..dst_w_usize {
                let sx = dx.saturating_mul(src_w_usize).checked_div(dst_w_usize).unwrap_or(0);
                if let Some(&px) = img.pixels().get(row_offset.saturating_add(sx)) {
                    thumb.push(px);
                    if let Some(ok) = oklab_from_premultiplied(px.to_array()) {
                        oklab_pixels.push(ok);
                    }
                }
            }
        }
    }

    let (hist_l, hist_a, hist_b) = build_histograms(&oklab_pixels);

    let palette = low_color_palette
        .unwrap_or_else(|| kmeans_palette(&oklab_pixels, dominant_colors, sat_bias, pal_sort));

    HistPalette {
        hist_l,
        hist_a,
        hist_b,
        palette,
        blur: blur_backdrop(&thumb, dst_w as usize, dst_h as usize),
    }
}

/// Compute histogram and palette from a DynamicImage by thumbnailing to 128x128,
/// converting to Oklab once, then computing both histogram (from L) and palette
/// (via K-means++) from the same buffer.
/// Shared by the disk-based fallback paths (standard images and RAW).
fn compute_histogram_from_dynamic_image(
    img: &image::DynamicImage,
    palette_config: crate::db::PaletteConfig,
) -> HistPalette {
    let crate::db::PaletteConfig {
        dominant_colors,
        saturation_bias: sat_bias,
        palette_sort: pal_sort,
    } = palette_config;
    let rgba = img.to_rgba8();
    let (src_w, src_h) = rgba.dimensions();
    let (dst_w, dst_h) = (128u32, 128u32);
    let pixel_type = PixelType::U8x4;
    let total_pixels = (src_w as usize).saturating_mul(src_h as usize);

    if src_w == 0 || src_h == 0 || rgba.as_raw().len() < total_pixels.saturating_mul(4) {
        let k = dominant_colors.clamp(1, 25);
        return HistPalette {
            hist_l: [0; 256],
            hist_a: [0; 256],
            hist_b: [0; 256],
            palette: vec![(egui::Color32::BLACK, 1.0 / k as f32); k],
            blur: blur_backdrop(&[egui::Color32::TRANSPARENT], 1, 1),
        };
    }

    let k = dominant_colors.clamp(1, 25);
    let raw_pixels = rgba.as_raw();
    let sample_count = total_pixels.min(4096);
    let step = total_pixels.checked_div(sample_count).unwrap_or(1).max(1);
    let mut unique_rgb: std::collections::HashMap<(u8, u8, u8), u32> =
        std::collections::HashMap::new();
    for &[r, g, b, a] in raw_pixels.as_chunks::<4>().0.iter().take(total_pixels).step_by(step) {
        if a > 0 {
            let entry = unique_rgb.entry((r, g, b)).or_insert(0u32);
            *entry = entry.saturating_add(1);
        }
        if unique_rgb.len() > k {
            break;
        }
    }

    let low_color_palette: Option<Vec<(egui::Color32, f32)>> = if unique_rgb.len() <= k
        && !unique_rgb.is_empty()
    {
        unique_rgb.clear();
        for &[r, g, b, a] in raw_pixels.as_chunks::<4>().0.iter().take(total_pixels).step_by(step) {
            if a > 0 {
                let entry = unique_rgb.entry((r, g, b)).or_insert(0u32);
                *entry = entry.saturating_add(1);
            }
        }
        let total_sampled: u32 = unique_rgb.values().sum::<u32>().max(1);
        let mut colors: Vec<(Oklab, egui::Color32, f32)> = unique_rgb
            .iter()
            .map(|(&(r, g, b), &count)| {
                let lr = srgb_to_linear(r as f32 / 255.0);
                let lg = srgb_to_linear(g as f32 / 255.0);
                let lb = srgb_to_linear(b as f32 / 255.0);
                let ok = linear_srgb_to_oklab(LinearRgb { r: lr, g: lg, b: lb });
                (ok, egui::Color32::from_rgb(r, g, b), count as f32 / total_sampled as f32)
            })
            .collect();
        colors.sort_by(|a, b| a.0.l.partial_cmp(&b.0.l).unwrap_or(std::cmp::Ordering::Equal));
        Some(colors.into_iter().map(|(_, c, w)| (c, w)).collect())
    } else {
        None
    };

    let resized_successfully = FastImage::from_vec_u8(src_w, src_h, rgba.into_raw(), pixel_type)
        .ok()
        .and_then(|src_image| {
            let mut dst_image = FastImage::new(dst_w, dst_h, pixel_type);
            let mut resizer = Resizer::new();

            resizer
                .resize(&src_image, &mut dst_image, &ResizeOptions::default())
                .ok()
                .map(|_| dst_image)
        });

    const THUMB_PIXELS: usize = 128 * 128;
    let mut thumb: Vec<egui::Color32> = Vec::with_capacity(THUMB_PIXELS);
    let mut oklab_pixels: Vec<Oklab> = Vec::with_capacity(THUMB_PIXELS);

    if let Some(dst_image) = resized_successfully {
        for chunk in dst_image.buffer().as_chunks::<4>().0 {
            thumb.push(egui::Color32::from_rgba_unmultiplied(
                chunk[0], chunk[1], chunk[2], chunk[3],
            ));
            if chunk[3] > 0 {
                let lr = srgb_to_linear(chunk[0] as f32 / 255.0);
                let lg = srgb_to_linear(chunk[1] as f32 / 255.0);
                let lb = srgb_to_linear(chunk[2] as f32 / 255.0);
                oklab_pixels.push(linear_srgb_to_oklab(LinearRgb { r: lr, g: lg, b: lb }));
            }
        }
    } else {
        let thumb_img =
            img.resize_exact(dst_w, dst_h, image::imageops::FilterType::Lanczos3).to_rgba8();
        for p in thumb_img.pixels() {
            thumb.push(egui::Color32::from_rgba_unmultiplied(p[0], p[1], p[2], p[3]));
            if p[3] > 0 {
                let lr = srgb_to_linear(p[0] as f32 / 255.0);
                let lg = srgb_to_linear(p[1] as f32 / 255.0);
                let lb = srgb_to_linear(p[2] as f32 / 255.0);
                oklab_pixels.push(linear_srgb_to_oklab(LinearRgb { r: lr, g: lg, b: lb }));
            }
        }
    }

    let (hist_l, hist_a, hist_b) = build_histograms(&oklab_pixels);

    let palette = low_color_palette
        .unwrap_or_else(|| kmeans_palette(&oklab_pixels, dominant_colors, sat_bias, pal_sort));

    HistPalette {
        hist_l,
        hist_a,
        hist_b,
        palette,
        blur: blur_backdrop(&thumb, dst_w as usize, dst_h as usize),
    }
}

/// Compute histogram and palette from a standard image file
fn compute_histogram_from_image(
    path: &Path,
    palette_config: crate::db::PaletteConfig,
    pdf_config: crate::db::PdfConfig,
    svg_config: crate::db::SvgConfig,
) -> Option<HistPalette> {
    let ext = path
        .extension()
        .and_then(|s| s.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();

    // Fast path for formats the `image` crate doesn't support natively
    if matches!(
        ext.as_str(),
        "heic" | "heif" | "jp2" | "j2k" | "jxl" | "pdf" | "svg" | "svgz" | "tif" | "tiff"
    ) {
        if let Ok(bytes) = std::fs::read(path) {
            match crate::scanner::load_image_fast_with_configs(path, &bytes, pdf_config, svg_config)
            {
                Ok(dyn_img) => {
                    // Explicit return here exits the function early with our data
                    return Some(compute_histogram_from_dynamic_image(&dyn_img, palette_config));
                },
                Err(e) => {
                    // Log the actual error that bubbled up and explicitly return None
                    eprintln!(
                        "[DEBUG-HISTOGRAM] scanner::load_image_fast failed for {:?}: {}",
                        path, e
                    );
                    return None;
                },
            }
        } else {
            eprintln!("[DEBUG-HISTOGRAM] Failed to read bytes for {:?}", path);
            return None;
        }
    }

    // Standard fallback using the `image` crate
    let img = match image::open(path) {
        Ok(i) => i,
        Err(e) => {
            eprintln!("[DEBUG-HISTOGRAM] image::open failed for {:?}: {}", path, e);
            return None;
        },
    };

    Some(compute_histogram_from_dynamic_image(&img, palette_config))
}

/// Compute histogram and palette from a RAW file using rsraw
fn compute_histogram_from_raw(
    path: &Path,
    palette_config: crate::db::PaletteConfig,
) -> Option<HistPalette> {
    let data = match fs::read(path) {
        Ok(d) => d,
        Err(e) => {
            eprintln!("[DEBUG-HISTOGRAM] Failed to read RAW file {:?}: {}", path, e);
            return None;
        },
    };

    let mut raw = match rsraw::RawImage::open(&data) {
        Ok(r) => r,
        Err(e) => {
            eprintln!(
                "[DEBUG-HISTOGRAM] rsraw failed to open {:?}: {}. Trying EXIF fallback...",
                path, e
            );
            // Re-use the fallback from the main loader!
            if let Some((color_img, _)) = extract_biggest_exif_preview(path, &data) {
                eprintln!("[DEBUG-HISTOGRAM] EXIF fallback success for {:?}", path);
                return Some(compute_histogram_from_colorimage(&color_img, palette_config, false));
            } else {
                eprintln!("[DEBUG-HISTOGRAM] EXIF fallback also failed for {:?}", path);
                return None;
            }
        },
    };

    // Try to extract thumbnail first (faster)
    match raw.extract_thumbs() {
        Ok(thumbs) => {
            if let Some(best_thumb) = thumbs
                .into_iter()
                .filter(|t| matches!(t.format, rsraw::ThumbFormat::Jpeg))
                .max_by_key(|t| (t.width as u64).saturating_mul(t.height as u64))
            {
                match image::load_from_memory(&best_thumb.data) {
                    Ok(img) => {
                        return Some(compute_histogram_from_dynamic_image(&img, palette_config));
                    },
                    Err(e) => eprintln!(
                        "[DEBUG-HISTOGRAM] image::load_from_memory failed on rsraw thumb for {:?}: {}",
                        path, e
                    ),
                }
            } else {
                eprintln!(
                    "[DEBUG-HISTOGRAM] No suitable JPEG thumbnail found by rsraw for {:?}",
                    path
                );
            }
        },
        Err(e) => eprintln!("[DEBUG-HISTOGRAM] rsraw.extract_thumbs failed for {:?}: {}", path, e),
    }

    // Fallback: process the full RAW (slower)
    eprintln!("[DEBUG-HISTOGRAM] Falling back to full RAW decode for {:?}", path);
    if let Err(e) = raw.unpack() {
        eprintln!("[DEBUG-HISTOGRAM] rsraw.unpack failed for {:?}: {}", path, e);
        return None;
    }

    raw.set_use_camera_wb(true);
    match raw.process::<{ rsraw::BIT_DEPTH_8 }>() {
        Ok(processed) => {
            // Not raw.width()/height(): LibRaw applies sizes.flip during
            // process(), so for a portrait shot those are transposed relative
            // to the buffer and the length checks below fall through to the
            // "size mismatch" arm, leaving the image with no histogram at all.
            let w = processed.width() as usize;
            let h = processed.height() as usize;

            let mono_len = w.saturating_mul(h);
            if processed.len() == mono_len {
                // Monochrome: construct grayscale DynamicImage
                if let Some(gray_buf) =
                    image::GrayImage::from_raw(w as u32, h as u32, processed.to_vec())
                {
                    return Some(compute_histogram_from_dynamic_image(
                        &image::DynamicImage::ImageLuma8(gray_buf),
                        palette_config,
                    ));
                } else {
                    eprintln!("[DEBUG-HISTOGRAM] Failed to create GrayImage buffer for {:?}", path);
                }
            } else if processed.len() == mono_len.saturating_mul(3) {
                // RGB: construct DynamicImage
                if let Some(img_buf) =
                    image::RgbImage::from_raw(w as u32, h as u32, processed.to_vec())
                {
                    return Some(compute_histogram_from_dynamic_image(
                        &image::DynamicImage::ImageRgb8(img_buf),
                        palette_config,
                    ));
                } else {
                    eprintln!("[DEBUG-HISTOGRAM] Failed to create RgbImage buffer for {:?}", path);
                }
            } else {
                eprintln!(
                    "[DEBUG-HISTOGRAM] RAW size mismatch for {:?}: w={}, h={}, len={}",
                    path,
                    w,
                    h,
                    processed.len()
                );
            }
        },
        Err(e) => {
            eprintln!("[DEBUG-HISTOGRAM] rsraw.process failed for {:?}: {}", path, e);
        },
    }

    None
}

/// Worker pool for histogram/palette requests that missed the preload cache.
///
/// `palette_config` is captured once at spawn, exactly as `spawn_image_loader_pool`
/// does, so a config change needs a restart to take effect either way.
pub(in crate::gui) fn spawn_histogram_pool(
    palette_config: crate::db::PaletteConfig,
    pdf_config: crate::db::PdfConfig,
    svg_config: crate::db::SvgConfig,
) -> (Sender<PathBuf>, Receiver<(PathBuf, Option<HistPalette>)>) {
    let (tx, rx) = unbounded::<PathBuf>();
    let (result_tx, result_rx) = unbounded();

    // Two threads is plenty. Only the image on screen needs an overlay, so a
    // deeper pool would just decode files the user has already left behind.
    for _ in 0..2 {
        let rx_clone = rx.clone();
        let tx_clone = result_tx.clone();
        let pcfg = palette_config;
        let pdf_cfg = pdf_config;
        let svg_cfg = svg_config;
        thread::spawn(move || {
            while let Ok(path) = rx_clone.recv() {
                let data = if is_raw_ext(&path) {
                    compute_histogram_from_raw(&path, pcfg)
                } else {
                    compute_histogram_from_image(&path, pcfg, pdf_cfg, svg_cfg)
                };

                if let Some(ref d) = data {
                    let colors_str: Vec<String> = d
                        .palette
                        .iter()
                        .map(|(c, w)| {
                            format!("({}, {}, {} {:.0}%)", c.r(), c.g(), c.b(), w * 100.0)
                        })
                        .collect();
                    eprintln!(
                        "[PALETTE-FALLBACK] {:?}: [{}]",
                        path.file_name().unwrap_or_default(),
                        colors_str.join(", ")
                    );
                }

                if tx_clone.send((path, data)).is_err() {
                    break;
                }
            }
        });
    }

    (tx, result_rx)
}

/// Render greyscale histogram and dominant palette from cached data.
///
/// A cache miss queues the work and draws nothing this frame; the result
/// arrives via `histogram_result_rx` and the next frame picks it up.
pub(in crate::gui) fn render_histogram(
    app: &mut GuiApp,
    ui: &mut egui::Ui,
    available_rect: egui::Rect,
    path: &Path,
) -> Option<egui::Rect> {
    let histogram_mode = app.histogram_mode;

    // Cache first (HashMap keyed by path, populated during preload or by the
    // histogram pool). `histogram_pending` keeps a miss from re-queuing the
    // same path every frame; it is cleared alongside `cached_histogram` when
    // the retention set changes, which is also what lets a failed compute be
    // retried after navigating away and back.
    let Some(hp) = app.cached_histogram.get(path).cloned() else {
        if app.histogram_pending.insert(path.to_path_buf())
            && app.histogram_request_tx.send(path.to_path_buf()).is_err()
        {
            app.histogram_pending.remove(path);
        }
        return None;
    };

    let window_width = ui.ctx().input(|i| {
        i.viewport()
            .inner_rect
            .or(i.viewport().outer_rect)
            .map(|r| r.width())
            .unwrap_or(available_rect.width())
    });

    let hist_width = window_width * 0.10;
    let hist_height = hist_width * 0.75;
    let swatch_height = 16.0;

    // Dynamic height: standard grid uses multiple rows, proportional strip uses
    // one row.
    let palette_total_height = if histogram_mode == 2 {
        // Proportional strip: single row
        swatch_height + 4.0
    } else {
        // Standard grid: rows of 5
        let num_rows = hp.palette.len().max(1).div_ceil(5);
        (num_rows as f32) * (swatch_height + 4.0)
    };
    let total_height = hist_height + palette_total_height;
    let padding = 10.0;

    let hist_rect = egui::Rect::from_min_size(
        egui::pos2(available_rect.min.x + padding, available_rect.max.y - total_height - padding),
        egui::vec2(hist_width, hist_height),
    );
    // Shield: register a click_and_drag widget covering the entire histogram
    // overlay (hist + palette below) so image-pan drags don't bleed through.
    // Allocated BEFORE the inner hist_rect/swatch interactions so those land
    // on top of it in egui's z-order and keep working (hover for scroll wheel,
    // hover for swatch tooltips). The shield catches everything else.
    let shield_rect =
        egui::Rect::from_min_size(hist_rect.min, egui::vec2(hist_rect.width(), total_height + 4.0));

    // Frosted backdrop. The pre-blurred thumbnail is painted through the same
    // quad -> UV mapping the image blit uses, so it stays registered with what
    // is actually behind the overlay under pan, zoom, rotation and flips.
    // Clipped to where the image really is: where it isn't, the scrim below is
    // all the background there is to draw.
    if let Some(placement) = app.last_image_placement {
        let blur_rect = shield_rect.intersect(placement.rect).intersect(ui.painter().clip_rect());
        if blur_rect.is_positive() {
            let tex = app.blur_textures.entry(path.to_path_buf()).or_insert_with(|| {
                ui.ctx().load_texture(
                    format!("blur_{}", path.display()),
                    hp.blur.clone(),
                    egui::TextureOptions::LINEAR,
                )
            });
            let mut mesh = egui::Mesh::with_texture(tex.id());
            for corner in [
                blur_rect.left_top(),
                blur_rect.right_top(),
                blur_rect.right_bottom(),
                blur_rect.left_bottom(),
            ] {
                mesh.vertices.push(egui::epaint::Vertex {
                    pos: corner,
                    uv: placement.uv_at(corner),
                    color: egui::Color32::WHITE,
                });
            }
            mesh.indices.extend_from_slice(&[0, 1, 2, 0, 2, 3]);
            ui.painter().add(egui::Shape::mesh(mesh));
        }
    }

    let _ = ui.interact(
        shield_rect,
        egui::Id::unique("histogram_overlay_shield"),
        egui::Sense::click_and_drag(),
    );

    // Use a thread-local timer to debounce scroll wheel events so it doesn't flicker wildly
    thread_local! {
        static LAST_HIST_SWITCH: std::cell::RefCell<std::time::Instant> = std::cell::RefCell::new(std::time::Instant::now());
    }

    let response = ui.interact(hist_rect, ui.scope_id().with("hist_scroll"), egui::Sense::hover());
    if response.hovered() {
        let scroll = ui.input(|i| i.smooth_scroll_delta.y);

        if scroll.abs() > 0.1 {
            LAST_HIST_SWITCH.with(|last| {
                let mut last_mut = last.borrow_mut();
                // 200ms debounce
                if last_mut.elapsed().as_secs_f32() > 0.2 {
                    if scroll > 0.0 {
                        app.histogram_channel = app.histogram_channel.wrapping_add(1) % 3;
                    } else {
                        app.histogram_channel = app.histogram_channel.wrapping_add(2) % 3;
                    }
                    *last_mut = std::time::Instant::now();
                }
            });
        }
    }

    let hist_to_draw = match app.histogram_channel {
        1 => &hp.hist_a,
        2 => &hp.hist_b,
        _ => &hp.hist_l,
    };

    draw_histogram(ui, hist_rect, hist_to_draw, &hp.palette, app.histogram_channel, histogram_mode);
    Some(shield_rect)
}

/// Draw histogram bars and dominant color palette
fn draw_histogram(
    ui: &mut egui::Ui,
    hist_rect: egui::Rect,
    hist: &[u32; 256],
    palette: &[(egui::Color32, f32)],
    channel: usize,
    histogram_mode: u8,
) {
    // Find max value for normalization
    let max_val = hist[1..255].iter().copied().max().unwrap_or(1).max(1);
    let hist_width = hist_rect.width();
    let hist_height = hist_rect.height();

    // 1. Draw Histogram Background
    // Semi-transparent scrim over the blurred backdrop so the bars and channel
    // label stay legible over bright images without obscuring the frost effect.
    ui.painter().rect_filled(hist_rect, 0.0, egui::Color32::from_black_alpha(110));

    // 2. Draw Histogram Bars
    let bar_width = hist_width / 256.0;
    let usable_height = hist_height - 4.0;

    for (i, &count) in hist.iter().enumerate() {
        if count == 0 {
            continue;
        }

        let normalized = (count as f32 / max_val as f32).min(1.0);
        let bar_height = normalized * usable_height;

        let x = hist_rect.min.x + (i as f32) * bar_width;
        let y_bottom = hist_rect.max.y - 2.0;
        let y_top = y_bottom - bar_height;

        let grey = (i as u8).saturating_add(40).min(220);
        let color = egui::Color32::from_gray(grey);

        ui.painter().rect_filled(
            egui::Rect::from_min_max(
                egui::pos2(x, y_top),
                egui::pos2(x + bar_width.max(1.0), y_bottom),
            ),
            0.0,
            color,
        );
    }

    ui.painter().rect_stroke(
        hist_rect,
        0.0,
        egui::Stroke::new(1.0, egui::Color32::GRAY),
        egui::StrokeKind::Outside,
    );

    // Draw the active channel label on top of the histogram
    let label = match channel {
        1 => "A",
        2 => "B",
        _ => "L",
    };
    ui.painter().text(
        egui::pos2(hist_rect.min.x + 6.0, hist_rect.min.y + 4.0),
        egui::Align2::LEFT_TOP,
        label,
        egui::FontId::new(14.0, egui::FontFamily::Proportional),
        egui::Color32::WHITE,
    );

    // 3. Draw Palette Swatches
    let swatch_height = 16.0;

    if histogram_mode == 2 {
        // Proportional strip: each swatch width is proportional to its pixel weight
        let strip_y = hist_rect.max.y + 4.0;
        let mut x = hist_rect.min.x;

        for &(color, weight) in palette {
            let w = (weight * hist_width).max(1.0);
            let swatch_rect =
                egui::Rect::from_min_size(egui::pos2(x, strip_y), egui::vec2(w, swatch_height));
            ui.painter().rect_filled(swatch_rect, 0.0, color);
            // Allocate the rect for interaction and attach a tooltip
            ui.allocate_rect(swatch_rect, egui::Sense::hover()).on_hover_ui(|tip| {
                tip.horizontal(|tip| {
                    let box_size = swatch_height + 8.0; // 16 + 4px border on each side
                    let (tip_rect, _) = tip
                        .allocate_exact_size(egui::vec2(box_size, box_size), egui::Sense::hover());
                    let border_color = opposite_color(color);
                    let inset = tip_rect.shrink(2.0); // shrink by half the stroke width
                    tip.painter().rect_filled(inset, 0.0, color);
                    tip.painter().rect_stroke(
                        tip_rect,
                        2.0,
                        egui::Stroke::new(4.0, border_color),
                        egui::StrokeKind::Inside,
                    );
                    tip.label(format!(
                        "RGB: {}, {}, {}\n{:.1}%",
                        color.r(),
                        color.g(),
                        color.b(),
                        weight * 100.0
                    ));
                });
            });
            x += w;
        }

        // Border around the full strip
        let strip_rect = egui::Rect::from_min_size(
            egui::pos2(hist_rect.min.x, strip_y),
            egui::vec2(hist_width, swatch_height),
        );
        ui.painter().rect_stroke(
            strip_rect,
            0.0,
            egui::Stroke::new(1.0, egui::Color32::GRAY),
            egui::StrokeKind::Outside,
        );
    } else {
        // Standard grid: rows of 5 equal-width swatches
        let colors_per_row = 5usize;
        let swatch_width = hist_width / colors_per_row as f32;

        for (row, row_palette) in palette.chunks(colors_per_row).enumerate() {
            let row_y = hist_rect.max.y + 4.0 + (row as f32) * (swatch_height + 4.0);

            for (i, &(color, weight)) in row_palette.iter().enumerate() {
                let x = hist_rect.min.x + (i as f32) * swatch_width;

                let swatch_rect = egui::Rect::from_min_size(
                    egui::pos2(x, row_y),
                    egui::vec2(swatch_width, swatch_height),
                );

                ui.painter().rect_filled(swatch_rect, 0.0, color);

                // Allocate the rect for interaction and attach a tooltip
                ui.allocate_rect(swatch_rect, egui::Sense::hover()).on_hover_ui(|tip| {
                    tip.horizontal(|tip| {
                        let box_size = swatch_height + 8.0; // 16 + 4px border on each side
                        let (tip_rect, _) = tip.allocate_exact_size(
                            egui::vec2(box_size, box_size),
                            egui::Sense::hover(),
                        );
                        let border_color = opposite_color(color);
                        let inset = tip_rect.shrink(2.0); // shrink by half the stroke width
                        tip.painter().rect_filled(inset, 0.0, color);
                        tip.painter().rect_stroke(
                            tip_rect,
                            2.0,
                            egui::Stroke::new(4.0, border_color),
                            egui::StrokeKind::Inside,
                        );
                        tip.label(format!(
                            "RGB: {}, {}, {}\n{:.1}%",
                            color.r(),
                            color.g(),
                            color.b(),
                            weight * 100.0
                        ));
                    });
                });
            }

            // Draw a border encompassing this row's color strip
            let row_color_count = row_palette.len();
            let row_strip_width = row_color_count as f32 * swatch_width;
            let palette_rect = egui::Rect::from_min_size(
                egui::pos2(hist_rect.min.x, row_y),
                egui::vec2(row_strip_width, swatch_height),
            );

            ui.painter().rect_stroke(
                palette_rect,
                0.0,
                egui::Stroke::new(1.0, egui::Color32::GRAY),
                egui::StrokeKind::Outside,
            );
        }
    }
}

use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::Arc,
    thread,
    time::Instant,
};

use crossbeam_channel::{Receiver, Sender, unbounded};
use eframe::egui;
use image::{GrayImage, Luma};
use rupphash::forensics::{
    CloneDetectionConfig, CloneDetectionResult, DEFAULT_HARDENED_STRIDE,
    DEFAULT_MAX_CLIPPED_FRACTION, DEFAULT_NOISE_BLOCK_SIZE, analyze_clone_patches,
    analyze_noise_hardened, analyze_noise_standard,
};

use super::{gpu_tools::DecodedPixelBuffer, image::DeepPixels};

/// Active image forensics analysis mode cycled with key `6`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub(super) enum ForensicsMode {
    #[default]
    Off,
    /// Mahdian & Saic blind local noise inconsistency (standard non-overlapping 16x16 HH blocks).
    NoiseStandard,
    /// Mahdian & Saic with saturation masking (>5% clipped pixels) and sliding window (stride 4).
    NoiseHardened,
    /// Copy-move clone patch detection ignoring flat/smooth regions such as sky.
    ClonePatch,
}

impl ForensicsMode {
    pub(super) const ALL_ACTIVE: [Self; 3] =
        [Self::NoiseStandard, Self::NoiseHardened, Self::ClonePatch];

    /// Cycle: Off -> NoiseStandard -> NoiseHardened -> ClonePatch -> Off.
    #[must_use]
    pub(super) const fn next(self) -> Self {
        match self {
            Self::Off => Self::NoiseStandard,
            Self::NoiseStandard => Self::NoiseHardened,
            Self::NoiseHardened => Self::ClonePatch,
            Self::ClonePatch => Self::Off,
        }
    }

    #[must_use]
    pub(super) const fn is_active(self) -> bool {
        !matches!(self, Self::Off)
    }

    #[must_use]
    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::Off => "Off",
            Self::NoiseStandard => "Noise Std",
            Self::NoiseHardened => "Noise Hard",
            Self::ClonePatch => "Clone",
        }
    }

    #[must_use]
    pub(super) const fn full_name(self) -> &'static str {
        match self {
            Self::Off => "Off",
            Self::NoiseStandard => "Noise Inconsistency (Standard)",
            Self::NoiseHardened => "Noise Inconsistency (Hardened)",
            Self::ClonePatch => "Clone Patch Detection",
        }
    }
}

/// Compact diagnostic metrics rendered in the Forensics HUD.
#[derive(Debug, Clone, Copy)]
pub(super) enum ForensicsSummary {
    Noise {
        global_median_sigma: f32,
        max_deviation: f32,
        masked_blocks: usize,
        total_blocks: usize,
        elapsed_ms: u64,
    },
    Clone {
        cluster_count: usize,
        matched_blocks: usize,
        affected_ratio: f32,
        elapsed_ms: u64,
    },
}

struct ForensicsCacheEntry {
    texture: egui::TextureHandle,
    summary: ForensicsSummary,
}

struct ForensicsRequest {
    path: PathBuf,
    mode: ForensicsMode,
    pixels: Arc<DecodedPixelBuffer>,
    ctx: Option<egui::Context>,
}

enum ForensicsResponse {
    Ready { path: PathBuf, mode: ForensicsMode, image: egui::ColorImage, summary: ForensicsSummary },
    Skipped { path: PathBuf, mode: ForensicsMode },
}

/// Session state, texture cache, and background worker handle for GUI Forensics mode.
pub(super) struct ForensicsState {
    pub(super) mode: ForensicsMode,
    /// Temporary bypass while holding the "Orig" button in the HUD.
    pub(super) hold_original: bool,
    cache: HashMap<(PathBuf, ForensicsMode), ForensicsCacheEntry>,
    pending: HashSet<(PathBuf, ForensicsMode)>,
    request_tx: Sender<ForensicsRequest>,
    result_rx: Receiver<ForensicsResponse>,
}

impl ForensicsState {
    #[must_use]
    pub(super) fn new() -> Self {
        let (request_tx, request_rx) = unbounded::<ForensicsRequest>();
        let (result_tx, result_rx) = unbounded::<ForensicsResponse>();

        thread::spawn(move || forensics_worker_loop(request_rx, result_tx));

        Self {
            mode: ForensicsMode::Off,
            hold_original: false,
            cache: HashMap::new(),
            pending: HashSet::new(),
            request_tx,
            result_rx,
        }
    }

    #[must_use]
    pub(super) const fn is_active(&self) -> bool {
        self.mode.is_active()
    }

    pub(super) fn cycle_mode(&mut self) -> ForensicsMode {
        self.mode = self.mode.next();
        if !self.mode.is_active() {
            self.hold_original = false;
        }
        self.mode
    }

    pub(super) fn set_mode(&mut self, mode: ForensicsMode) {
        self.mode = mode;
        if !self.mode.is_active() {
            self.hold_original = false;
        }
    }

    pub(super) fn clear_on_escape(&mut self) -> Option<&'static str> {
        if self.mode.is_active() {
            self.mode = ForensicsMode::Off;
            self.hold_original = false;
            Some("Forensics: Off")
        } else {
            None
        }
    }

    /// Drains finished results from the background forensics worker and uploads textures.
    pub(super) fn poll_results(&mut self, ctx: &egui::Context) {
        while let Ok(resp) = self.result_rx.try_recv() {
            match resp {
                ForensicsResponse::Ready { path, mode, image, summary } => {
                    self.pending.remove(&(path.clone(), mode));
                    let tex_name = format!("forensics_{:?}_{}", mode, path.display());
                    let texture = ctx.load_texture(tex_name, image, egui::TextureOptions::NEAREST);
                    self.cache.insert((path, mode), ForensicsCacheEntry { texture, summary });
                    ctx.request_repaint();
                },
                ForensicsResponse::Skipped { path, mode } => {
                    self.pending.remove(&(path, mode));
                },
            }
        }
    }

    /// Schedules background computation for `(path, self.mode)` if neither cached nor in-flight.
    pub(super) fn ensure_requested(
        &mut self,
        path: &Path,
        pixels: &Arc<DecodedPixelBuffer>,
        ctx: Option<egui::Context>,
    ) {
        if !self.mode.is_active() {
            return;
        }
        let key = (path.to_path_buf(), self.mode);
        if self.cache.contains_key(&key) || !self.pending.insert(key.clone()) {
            return;
        }
        let req = ForensicsRequest {
            path: key.0.clone(),
            mode: self.mode,
            pixels: Arc::clone(pixels),
            ctx,
        };
        if self.request_tx.send(req).is_err() {
            self.pending.remove(&key);
        }
    }

    #[must_use]
    pub(super) fn texture_for(&self, path: &Path) -> Option<&egui::TextureHandle> {
        if !self.mode.is_active() {
            return None;
        }
        self.cache.get(&(path.to_path_buf(), self.mode)).map(|e| &e.texture)
    }

    #[must_use]
    pub(super) fn summary_for(&self, path: &Path) -> Option<ForensicsSummary> {
        if !self.mode.is_active() {
            return None;
        }
        self.cache.get(&(path.to_path_buf(), self.mode)).map(|e| e.summary)
    }

    #[must_use]
    pub(super) fn is_pending(&self, path: &Path) -> bool {
        self.mode.is_active() && self.pending.contains(&(path.to_path_buf(), self.mode))
    }

    pub(super) fn retain_paths(&mut self, keep: &HashSet<PathBuf>) {
        self.cache.retain(|(p, _), _| keep.contains(p));
        self.pending.retain(|(p, _)| keep.contains(p));
    }

    pub(super) fn remove_path(&mut self, path: &Path) {
        self.cache.retain(|(p, _), _| p != path);
        self.pending.retain(|(p, _)| p != path);
    }

    pub(super) fn rename_path(&mut self, old_path: &Path, new_path: &Path) {
        let mut moved = Vec::new();
        self.cache.retain(|k, _| {
            if k.0 == old_path {
                moved.push(k.1);
                true
            } else {
                true
            }
        });
        for mode in moved {
            if let Some(entry) = self.cache.remove(&(old_path.to_path_buf(), mode)) {
                self.cache.entry((new_path.to_path_buf(), mode)).or_insert(entry);
            }
        }
        self.pending.retain(|(p, _)| p != old_path);
    }

    pub(super) fn clear_cache(&mut self) {
        self.cache.clear();
        self.pending.clear();
    }
}

/// Dedicated forensics worker loop. When multiple requests queue up while the user rapidly browses,
/// intermediate stale requests are drained and acknowledged as `Skipped` so only the latest
/// `(path, mode)` is computed.
fn forensics_worker_loop(
    request_rx: Receiver<ForensicsRequest>,
    result_tx: Sender<ForensicsResponse>,
) {
    while let Ok(mut latest) = request_rx.recv() {
        while let Ok(newer) = request_rx.try_recv() {
            let _ =
                result_tx.send(ForensicsResponse::Skipped { path: latest.path, mode: latest.mode });
            latest = newer;
        }

        let started = Instant::now();
        let luma = decoded_buffer_to_luma8(&latest.pixels);

        let (image, summary) = match latest.mode {
            ForensicsMode::Off => {
                let _ = result_tx
                    .send(ForensicsResponse::Skipped { path: latest.path, mode: latest.mode });
                continue;
            },
            ForensicsMode::NoiseStandard => {
                let res = analyze_noise_standard(&luma, DEFAULT_NOISE_BLOCK_SIZE);
                let elapsed_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
                let color_img = gray_image_to_color_image(&res.heatmap);
                let summary = ForensicsSummary::Noise {
                    global_median_sigma: res.global_median_sigma,
                    max_deviation: res.max_deviation,
                    masked_blocks: res.masked_blocks,
                    total_blocks: res.total_blocks,
                    elapsed_ms,
                };
                (color_img, summary)
            },
            ForensicsMode::NoiseHardened => {
                let res = analyze_noise_hardened(
                    &luma,
                    DEFAULT_NOISE_BLOCK_SIZE,
                    DEFAULT_HARDENED_STRIDE,
                    DEFAULT_MAX_CLIPPED_FRACTION,
                );
                let elapsed_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
                let color_img = gray_image_to_color_image(&res.heatmap);
                let summary = ForensicsSummary::Noise {
                    global_median_sigma: res.global_median_sigma,
                    max_deviation: res.max_deviation,
                    masked_blocks: res.masked_blocks,
                    total_blocks: res.total_blocks,
                    elapsed_ms,
                };
                (color_img, summary)
            },
            ForensicsMode::ClonePatch => {
                let res = analyze_clone_patches(&luma, CloneDetectionConfig::default());
                let elapsed_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
                let color_img = render_clone_overlay(&luma, &res);
                let matched_blocks = res.clusters.iter().map(|c| c.matched_blocks).sum();
                let summary = ForensicsSummary::Clone {
                    cluster_count: res.clusters.len(),
                    matched_blocks,
                    affected_ratio: res.affected_ratio,
                    elapsed_ms,
                };
                (color_img, summary)
            },
        };

        let ctx = latest.ctx;
        if result_tx
            .send(ForensicsResponse::Ready { path: latest.path, mode: latest.mode, image, summary })
            .is_err()
        {
            break;
        }
        if let Some(egui_ctx) = ctx {
            egui_ctx.request_repaint();
        }
    }
}

/// Converts a CPU-resident decoded pixel buffer into 8-bit Rec. 601 grayscale luminance (`Y`).
fn decoded_buffer_to_luma8(buf: &DecodedPixelBuffer) -> GrayImage {
    let (w, h) = buf.dimensions();
    let len = (w as usize).saturating_mul(h as usize);
    if len == 0 {
        return GrayImage::from_pixel(w, h, Luma([0]));
    }

    let mut out = Vec::with_capacity(len);
    match buf {
        DecodedPixelBuffer::Srgb8(img) => {
            for px in img.pixels().iter().take(len) {
                let [r, g, b, _] = px.to_srgba_unmultiplied();
                out.push(rgb8_to_luma8(r, g, b));
            }
        },
        DecodedPixelBuffer::Deep { pixels: DeepPixels::Rgb10a2(words), .. } => {
            for &word in words.iter().take(len) {
                let r = ((word & 0x3FF) * 255 / 1023) as u8;
                let g = (((word >> 10) & 0x3FF) * 255 / 1023) as u8;
                let b = (((word >> 20) & 0x3FF) * 255 / 1023) as u8;
                out.push(rgb8_to_luma8(r, g, b));
            }
        },
        DecodedPixelBuffer::Deep { pixels: DeepPixels::Rgba16(samples), .. } => {
            for &[r16, g16, b16, _] in samples.as_chunks::<4>().0.iter().take(len) {
                let r = (r16 >> 8) as u8;
                let g = (g16 >> 8) as u8;
                let b = (b16 >> 8) as u8;
                out.push(rgb8_to_luma8(r, g, b));
            }
        },
    }

    if out.len() < len {
        out.resize(len, 0);
    }

    GrayImage::from_raw(w, h, out).unwrap_or_else(|| GrayImage::from_pixel(w, h, Luma([0])))
}

#[inline]
fn rgb8_to_luma8(r: u8, g: u8, b: u8) -> u8 {
    // Rec. 601 luma coefficients matching `image::DynamicImage::to_luma8`.
    let y = 0.299_f32 * f32::from(r) + 0.587_f32 * f32::from(g) + 0.114_f32 * f32::from(b);
    y.round().clamp(0.0, 255.0) as u8
}

fn gray_image_to_color_image(gray: &GrayImage) -> egui::ColorImage {
    let (w, h) = gray.dimensions();
    egui::ColorImage::from_gray([w as usize, h as usize], gray.as_raw())
}

/// High-contrast cluster palette so each source/destination clone pair shares one distinct hue.
const CLONE_PALETTE: [[u8; 3]; 8] = [
    [0, 230, 255],   // Cyan
    [255, 50, 155],  // Magenta
    [95, 255, 80],   // Lime
    [255, 210, 0],   // Gold
    [255, 120, 20],  // Orange
    [185, 110, 255], // Violet
    [255, 65, 65],   // Coral Red
    [70, 255, 200],  // Mint
];

/// Renders detected clone clusters over a dimmed grayscale backdrop with crisp cluster outlines.
fn render_clone_overlay(luma: &GrayImage, result: &CloneDetectionResult) -> egui::ColorImage {
    let w = result.width as usize;
    let h = result.height as usize;
    let raw = luma.as_raw();
    let mask = &result.label_mask;
    let mut pixels = Vec::with_capacity(w.saturating_mul(h));

    for y in 0..h {
        let row_base = y.saturating_mul(w);
        for x in 0..w {
            let idx = row_base.saturating_add(x);
            let y_val = raw.get(idx).copied().unwrap_or(0);
            let label = mask.get(idx).copied().unwrap_or(0);

            if label == 0 {
                let dim = ((u16::from(y_val) * 115) / 255) as u8;
                pixels.push(egui::Color32::from_gray(dim));
                continue;
            }

            let color_idx = usize::from(label.saturating_sub(1)) % CLONE_PALETTE.len();
            let [cr, cg, cb] = CLONE_PALETTE.get(color_idx).copied().unwrap_or([0, 230, 255]);

            // Outline boundary pixels of a clone cluster at full intensity for immediate visibility.
            let is_border = x == 0
                || y == 0
                || x.saturating_add(1) >= w
                || y.saturating_add(1) >= h
                || mask.get(idx.saturating_sub(1)).copied().unwrap_or(0) != label
                || mask.get(idx.saturating_add(1)).copied().unwrap_or(0) != label
                || mask.get(idx.saturating_sub(w)).copied().unwrap_or(0) != label
                || mask.get(idx.saturating_add(w)).copied().unwrap_or(0) != label;

            if is_border {
                pixels.push(egui::Color32::from_rgb(cr, cg, cb));
            } else {
                // Blend 65% cluster color with 35% original luminance so underlying detail remains legible.
                let r = ((u16::from(cr) * 65 + u16::from(y_val) * 35) / 100) as u8;
                let g = ((u16::from(cg) * 65 + u16::from(y_val) * 35) / 100) as u8;
                let b = ((u16::from(cb) * 65 + u16::from(y_val) * 35) / 100) as u8;
                pixels.push(egui::Color32::from_rgb(r, g, b));
            }
        }
    }

    egui::ColorImage::new([w, h], pixels)
}

/// Renders a subtle top-left canvas badge while forensics computation is running in the background.
pub(super) fn render_forensics_analyzing_badge(
    ui: &mut egui::Ui,
    available_rect: egui::Rect,
    mode: ForensicsMode,
) {
    let pos = egui::pos2(available_rect.min.x + 10.0, available_rect.min.y + 10.0);
    egui::Area::new(egui::Id::unique("phdupes_forensics_analyzing_badge"))
        .fixed_pos(pos)
        .interactable(false)
        .order(egui::Order::Foreground)
        .show(ui.ctx(), |ui| {
            egui::Frame::new()
                .fill(egui::Color32::from_rgba_unmultiplied(16, 20, 26, 215))
                .stroke(egui::Stroke::new(1.0, egui::Color32::from_rgb(255, 175, 70)))
                .corner_radius(5.0)
                .inner_margin(egui::Margin::symmetric(8, 4))
                .show(ui, |ui| {
                    ui.horizontal(|ui| {
                        ui.spinner();
                        ui.label(
                            egui::RichText::new(format!(
                                "FORENSICS · {} · Analyzing...",
                                mode.label()
                            ))
                            .size(11.0)
                            .strong()
                            .color(egui::Color32::from_rgb(255, 200, 100)),
                        );
                    });
                });
        });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forensics_mode_cycles_all_modes_and_returns_to_off() {
        let mut mode = ForensicsMode::Off;
        assert!(!mode.is_active());

        mode = mode.next();
        assert_eq!(mode, ForensicsMode::NoiseStandard);
        assert!(mode.is_active());

        mode = mode.next();
        assert_eq!(mode, ForensicsMode::NoiseHardened);
        assert!(mode.is_active());

        mode = mode.next();
        assert_eq!(mode, ForensicsMode::ClonePatch);
        assert!(mode.is_active());

        mode = mode.next();
        assert_eq!(mode, ForensicsMode::Off);
        assert!(!mode.is_active());
    }
}

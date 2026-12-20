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
    DEFAULT_MAX_CLIPPED_FRACTION, DEFAULT_MULTISCALE_BLOCK_SIZE, DEFAULT_MULTISCALE_STRIDE,
    DEFAULT_NOISE_BLOCK_SIZE, DEFAULT_SPECTRUM_BLOCK_SIZE, DEFAULT_SPECTRUM_STRIDE,
    MultiScaleNoiseResult, analyze_clone_patches, analyze_noise_hardened, analyze_noise_standard,
    analyze_residual_spectrum, analyze_wavelet_multiscale,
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
    /// Shift-invariant À Trous multi-scale noise & upscaling/inpainting inconsistency (`w_0`/`w_1`).
    WaveletMultiScale,
    /// À Trous `w_0` pre-filtered 2D DCT-II residual spectrum & local periodicity heatmap.
    ResidualSpectrum,
    /// Copy-move clone patch detection ignoring flat/smooth regions such as sky.
    ClonePatch,
}

impl ForensicsMode {
    pub(super) const ALL_ACTIVE: [Self; 5] = [
        Self::NoiseStandard,
        Self::NoiseHardened,
        Self::WaveletMultiScale,
        Self::ResidualSpectrum,
        Self::ClonePatch,
    ];

    /// Cycle: Off -> NoiseStandard -> NoiseHardened -> WaveletMultiScale -> ResidualSpectrum -> ClonePatch -> Off.
    #[must_use]
    pub(super) const fn next(self) -> Self {
        match self {
            Self::Off => Self::NoiseStandard,
            Self::NoiseStandard => Self::NoiseHardened,
            Self::NoiseHardened => Self::WaveletMultiScale,
            Self::WaveletMultiScale => Self::ResidualSpectrum,
            Self::ResidualSpectrum => Self::ClonePatch,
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
            Self::WaveletMultiScale => "Multi-Scale",
            Self::ResidualSpectrum => "Spectrum",
            Self::ClonePatch => "Clone",
        }
    }

    #[must_use]
    pub(super) const fn full_name(self) -> &'static str {
        match self {
            Self::Off => "Off",
            Self::NoiseStandard => "Noise Inconsistency (Standard)",
            Self::NoiseHardened => "Noise Inconsistency (Hardened)",
            Self::WaveletMultiScale => "Wavelet Multi-Scale (Noise & Upscaling)",
            Self::ResidualSpectrum => "Residual Spectrum (Pre-Filtered 2D DCT)",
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
        max_z_score: f32,
        edge_overlap: f32,
        masked_blocks: usize,
        total_blocks: usize,
        elapsed_ms: u64,
    },
    MultiScale {
        global_median_s0: f32,
        global_median_s1: f32,
        scale_ratio: f32,
        max_anomaly_sigma: f32,
        edge_overlap: f32,
        masked_blocks: usize,
        total_blocks: usize,
        elapsed_ms: u64,
    },
    Spectrum {
        peak_ratio: f32,
        grid_score: f32,
        max_deviation: f32,
        masked_blocks: usize,
        total_blocks: usize,
        elapsed_ms: u64,
    },
    Clone {
        cluster_count: usize,
        matched_blocks: usize,
        affected_ratio: f32,
        illum_invariant: bool,
        elapsed_ms: u64,
    },
}

type ForensicsCacheKey = (PathBuf, ForensicsMode, bool);

struct ForensicsCacheEntry {
    texture: egui::TextureHandle,
    spectrum_inset: Option<egui::TextureHandle>,
    summary: ForensicsSummary,
}

struct ForensicsRequest {
    path: PathBuf,
    mode: ForensicsMode,
    variant_flag: bool,
    pixels: Arc<DecodedPixelBuffer>,
    ctx: Option<egui::Context>,
}

enum ForensicsResponse {
    Ready {
        path: PathBuf,
        mode: ForensicsMode,
        variant_flag: bool,
        image: egui::ColorImage,
        spectrum_inset: Option<egui::ColorImage>,
        summary: ForensicsSummary,
    },
    Skipped {
        path: PathBuf,
        mode: ForensicsMode,
        variant_flag: bool,
    },
}

/// Session state, texture cache, and background worker handle for GUI Forensics mode.
pub(super) struct ForensicsState {
    pub(super) mode: ForensicsMode,
    /// Temporary bypass while holding the "Orig" button in the HUD.
    pub(super) hold_original: bool,
    /// Optional illumination-invariant toggle for Clone Patch Detection (`w_1 + w_2` + NCC).
    pub(super) clone_illum_invariant: bool,
    cache: HashMap<ForensicsCacheKey, ForensicsCacheEntry>,
    pending: HashSet<ForensicsCacheKey>,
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
            clone_illum_invariant: false,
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

    #[inline]
    const fn active_variant_flag(&self) -> bool {
        matches!(self.mode, ForensicsMode::ClonePatch) && self.clone_illum_invariant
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
                ForensicsResponse::Ready {
                    path,
                    mode,
                    variant_flag,
                    image,
                    spectrum_inset,
                    summary,
                } => {
                    let key = (path.clone(), mode, variant_flag);
                    self.pending.remove(&key);
                    let tex_name =
                        format!("forensics_{:?}_{}_{}", mode, variant_flag, path.display());
                    let texture = ctx.load_texture(tex_name, image, egui::TextureOptions::NEAREST);
                    let inset_handle = spectrum_inset.map(|inset_img| {
                        let inset_name = format!("forensics_spectrum_inset_{}", path.display());
                        ctx.load_texture(inset_name, inset_img, egui::TextureOptions::LINEAR)
                    });
                    self.cache.insert(
                        key,
                        ForensicsCacheEntry { texture, spectrum_inset: inset_handle, summary },
                    );
                    ctx.request_repaint();
                },
                ForensicsResponse::Skipped { path, mode, variant_flag } => {
                    self.pending.remove(&(path, mode, variant_flag));
                },
            }
        }
    }

    /// Schedules background computation for `(path, self.mode, variant_flag)` if neither cached
    /// nor in-flight.
    pub(super) fn ensure_requested(
        &mut self,
        path: &Path,
        pixels: &Arc<DecodedPixelBuffer>,
        ctx: Option<egui::Context>,
    ) {
        if !self.mode.is_active() {
            return;
        }
        let variant_flag = self.active_variant_flag();
        let key = (path.to_path_buf(), self.mode, variant_flag);
        if self.cache.contains_key(&key) || !self.pending.insert(key.clone()) {
            return;
        }
        let req = ForensicsRequest {
            path: key.0.clone(),
            mode: self.mode,
            variant_flag,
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
        self.cache
            .get(&(path.to_path_buf(), self.mode, self.active_variant_flag()))
            .map(|e| &e.texture)
    }

    #[must_use]
    pub(super) fn spectrum_inset_for(&self, path: &Path) -> Option<&egui::TextureHandle> {
        if self.mode != ForensicsMode::ResidualSpectrum {
            return None;
        }
        self.cache
            .get(&(path.to_path_buf(), self.mode, false))
            .and_then(|e| e.spectrum_inset.as_ref())
    }

    #[must_use]
    pub(super) fn summary_for(&self, path: &Path) -> Option<ForensicsSummary> {
        if !self.mode.is_active() {
            return None;
        }
        self.cache
            .get(&(path.to_path_buf(), self.mode, self.active_variant_flag()))
            .map(|e| e.summary)
    }

    #[must_use]
    pub(super) fn is_pending(&self, path: &Path) -> bool {
        self.mode.is_active()
            && self.pending.contains(&(path.to_path_buf(), self.mode, self.active_variant_flag()))
    }

    pub(super) fn retain_paths(&mut self, keep: &HashSet<PathBuf>) {
        self.cache.retain(|(p, _, _), _| keep.contains(p));
        self.pending.retain(|(p, _, _)| keep.contains(p));
    }

    pub(super) fn remove_path(&mut self, path: &Path) {
        self.cache.retain(|(p, _, _), _| p != path);
        self.pending.retain(|(p, _, _)| p != path);
    }

    pub(super) fn rename_path(&mut self, old_path: &Path, new_path: &Path) {
        let mut moved = Vec::new();
        for (p, mode, flag) in self.cache.keys() {
            if p == old_path {
                moved.push((*mode, *flag));
            }
        }
        for (mode, flag) in moved {
            if let Some(entry) = self.cache.remove(&(old_path.to_path_buf(), mode, flag)) {
                self.cache.entry((new_path.to_path_buf(), mode, flag)).or_insert(entry);
            }
        }
        self.pending.retain(|(p, _, _)| p != old_path);
    }

    pub(super) fn clear_cache(&mut self) {
        self.cache.clear();
        self.pending.clear();
    }
}

/// Dedicated forensics worker loop. When multiple requests queue up while the user rapidly browses,
/// intermediate stale requests are drained and acknowledged as `Skipped` so only the latest
/// request executes.
fn forensics_worker_loop(
    request_rx: Receiver<ForensicsRequest>,
    result_tx: Sender<ForensicsResponse>,
) {
    while let Ok(mut latest) = request_rx.recv() {
        while let Ok(newer) = request_rx.try_recv() {
            let _ = result_tx.send(ForensicsResponse::Skipped {
                path: latest.path,
                mode: latest.mode,
                variant_flag: latest.variant_flag,
            });
            latest = newer;
        }

        let started = Instant::now();
        let luma = decoded_buffer_to_luma8(&latest.pixels);

        let (image, spectrum_inset, summary) = match latest.mode {
            ForensicsMode::Off => {
                let _ = result_tx.send(ForensicsResponse::Skipped {
                    path: latest.path,
                    mode: latest.mode,
                    variant_flag: latest.variant_flag,
                });
                continue;
            },
            ForensicsMode::NoiseStandard => {
                let res = analyze_noise_standard(&luma, DEFAULT_NOISE_BLOCK_SIZE);
                let elapsed_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
                let color_img = gray_image_to_color_image(&res.heatmap);
                let summary = ForensicsSummary::Noise {
                    global_median_sigma: res.global_median_sigma,
                    max_deviation: res.max_deviation,
                    max_z_score: res.max_z_score,
                    edge_overlap: res.edge_overlap,
                    masked_blocks: res.masked_blocks,
                    total_blocks: res.total_blocks,
                    elapsed_ms,
                };
                (color_img, None, summary)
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
                    max_z_score: res.max_z_score,
                    edge_overlap: res.edge_overlap,
                    masked_blocks: res.masked_blocks,
                    total_blocks: res.total_blocks,
                    elapsed_ms,
                };
                (color_img, None, summary)
            },
            ForensicsMode::WaveletMultiScale => {
                let res = analyze_wavelet_multiscale(
                    &luma,
                    DEFAULT_MULTISCALE_BLOCK_SIZE,
                    DEFAULT_MULTISCALE_STRIDE,
                    DEFAULT_MAX_CLIPPED_FRACTION,
                );
                let elapsed_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
                let color_img = render_multiscale_overlay(&luma, &res);
                let summary = ForensicsSummary::MultiScale {
                    global_median_s0: res.global_median_s0,
                    global_median_s1: res.global_median_s1,
                    scale_ratio: res.global_scale_ratio,
                    max_anomaly_sigma: res.max_anomaly_sigma,
                    edge_overlap: res.edge_overlap,
                    masked_blocks: res.masked_blocks,
                    total_blocks: res.total_blocks,
                    elapsed_ms,
                };
                (color_img, None, summary)
            },
            ForensicsMode::ResidualSpectrum => {
                let res = analyze_residual_spectrum(
                    &luma,
                    DEFAULT_SPECTRUM_BLOCK_SIZE,
                    DEFAULT_SPECTRUM_STRIDE,
                    DEFAULT_MAX_CLIPPED_FRACTION,
                );
                let elapsed_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
                let color_img = render_spectrum_heatmap_overlay(&luma, &res.heatmap);
                let inset_img = render_spectrum_inset_color(&res.spectrum_map);
                let summary = ForensicsSummary::Spectrum {
                    peak_ratio: res.peak_ratio,
                    grid_score: res.grid_score,
                    max_deviation: res.max_deviation,
                    masked_blocks: res.masked_blocks,
                    total_blocks: res.total_blocks,
                    elapsed_ms,
                };
                (color_img, Some(inset_img), summary)
            },
            ForensicsMode::ClonePatch => {
                let cfg = CloneDetectionConfig {
                    illumination_invariant: latest.variant_flag,
                    ..CloneDetectionConfig::default()
                };
                let res = analyze_clone_patches(&luma, cfg);
                let elapsed_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
                let color_img = render_clone_overlay(&luma, &res);
                let matched_blocks = res.clusters.iter().map(|c| c.matched_blocks).sum();
                let summary = ForensicsSummary::Clone {
                    cluster_count: res.clusters.len(),
                    matched_blocks,
                    affected_ratio: res.affected_ratio,
                    illum_invariant: latest.variant_flag,
                    elapsed_ms,
                };
                (color_img, None, summary)
            },
        };

        let ctx = latest.ctx;
        if result_tx
            .send(ForensicsResponse::Ready {
                path: latest.path,
                mode: latest.mode,
                variant_flag: latest.variant_flag,
                image,
                spectrum_inset,
                summary,
            })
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

/// Renders the signed Wavelet Multi-Scale anomaly map blended over a dimmed grayscale backdrop:
/// - Negative values (smoothed, upscaled, or AI-inpainted) tint cool cyan-blue.
/// - Positive values (sharpened or excess HF noise) tint warm amber-red.
/// - Small values inside the dead zone stay neutral dimmed grayscale.
fn render_multiscale_overlay(luma: &GrayImage, res: &MultiScaleNoiseResult) -> egui::ColorImage {
    let w = res.width as usize;
    let h = res.height as usize;
    let len = w.saturating_mul(h);
    let raw = luma.as_raw();
    let mut pixels = Vec::with_capacity(len);

    const DEAD_ZONE: f32 = 0.14;
    for idx in 0..len {
        let y_val = f32::from(raw.get(idx).copied().unwrap_or(0));
        let base = y_val * 0.48;
        let signed = res.signed_map.get(idx).copied().unwrap_or(0.0);
        let mag = signed.abs();
        if mag <= DEAD_ZONE {
            let g = base.round().clamp(0.0, 255.0) as u8;
            pixels.push(egui::Color32::from_gray(g));
            continue;
        }

        let t = ((mag - DEAD_ZONE) / (1.0 - DEAD_ZONE)).clamp(0.0, 1.0);
        let alpha = 0.15 + 0.72 * t;
        let (cr, cg, cb) = if signed < 0.0 {
            // Cool cyan-blue for smoothed / upscaled / inpainted regions.
            (35.0_f32, 195.0_f32, 255.0_f32)
        } else {
            // Warm amber-red for sharpened / HF-noisy regions.
            (255.0_f32, 95.0_f32, 45.0_f32)
        };
        let r = (base * (1.0 - alpha) + cr * alpha).round().clamp(0.0, 255.0) as u8;
        let g = (base * (1.0 - alpha) + cg * alpha).round().clamp(0.0, 255.0) as u8;
        let b = (base * (1.0 - alpha) + cb * alpha).round().clamp(0.0, 255.0) as u8;
        pixels.push(egui::Color32::from_rgb(r, g, b));
    }

    egui::ColorImage::new([w, h], pixels)
}

/// Renders the spatial local-periodicity heatmap blended over dimmed grayscale luma using a
/// magma-style palette so periodic/grid anomalies stand out clearly over the underlying scene.
fn render_spectrum_heatmap_overlay(luma: &GrayImage, heatmap: &GrayImage) -> egui::ColorImage {
    let (w_u32, h_u32) = luma.dimensions();
    let w = w_u32 as usize;
    let h = h_u32 as usize;
    let len = w.saturating_mul(h);
    let raw = luma.as_raw();
    let heat = heatmap.as_raw();
    let mut pixels = Vec::with_capacity(len);

    for idx in 0..len {
        let base = f32::from(raw.get(idx).copied().unwrap_or(0)) * 0.45;
        let h_norm = f32::from(heat.get(idx).copied().unwrap_or(0)) / 255.0;
        if h_norm < 0.12 {
            let g = base.round().clamp(0.0, 255.0) as u8;
            pixels.push(egui::Color32::from_gray(g));
            continue;
        }
        let t = ((h_norm - 0.12) / 0.88).clamp(0.0, 1.0);
        let [cr, cg, cb] = magma_lut(t);
        let alpha = 0.20 + 0.72 * t;
        let r = (base * (1.0 - alpha) + f32::from(cr) * alpha).round().clamp(0.0, 255.0) as u8;
        let g = (base * (1.0 - alpha) + f32::from(cg) * alpha).round().clamp(0.0, 255.0) as u8;
        let b = (base * (1.0 - alpha) + f32::from(cb) * alpha).round().clamp(0.0, 255.0) as u8;
        pixels.push(egui::Color32::from_rgb(r, g, b));
    }

    egui::ColorImage::new([w, h], pixels)
}

/// Colorizes the global 2D DCT-II residual log-magnitude spectrum for the corner inset card.
fn render_spectrum_inset_color(spectrum: &GrayImage) -> egui::ColorImage {
    let (w, h) = spectrum.dimensions();
    let mut pixels = Vec::with_capacity((w as usize).saturating_mul(h as usize));
    for &v in spectrum.as_raw() {
        let [r, g, b] = magma_lut(f32::from(v) / 255.0);
        pixels.push(egui::Color32::from_rgb(r, g, b));
    }
    egui::ColorImage::new([w as usize, h as usize], pixels)
}

/// Compact 5-stop scientific magma colormap (`t in [0.0, 1.0]`).
#[inline]
fn magma_lut(t: f32) -> [u8; 3] {
    const STOPS: [[f32; 3]; 5] = [
        [10.0, 8.0, 28.0],     // 0.00: deep indigo-black
        [95.0, 24.0, 127.0],   // 0.25: violet
        [196.0, 60.0, 117.0],  // 0.50: magenta-crimson
        [249.0, 142.0, 45.0],  // 0.75: bright amber
        [252.0, 250.0, 195.0], // 1.00: pale yellow-white
    ];
    let scaled = t.clamp(0.0, 1.0) * 4.0;
    let idx = (scaled.floor() as usize).min(3);
    let frac = scaled - idx as f32;
    let c0 = STOPS.get(idx).copied().unwrap_or([0.0, 0.0, 0.0]);
    let c1 = STOPS.get(idx + 1).copied().unwrap_or([255.0, 255.0, 255.0]);
    [
        (c0[0] + (c1[0] - c0[0]) * frac).round().clamp(0.0, 255.0) as u8,
        (c0[1] + (c1[1] - c0[1]) * frac).round().clamp(0.0, 255.0) as u8,
        (c0[2] + (c1[2] - c0[2]) * frac).round().clamp(0.0, 255.0) as u8,
    ]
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

/// Renders the compact bottom-left 2D DCT-II residual spectrum inset in `ResidualSpectrum` mode.
pub(super) fn render_spectrum_inset(
    ui: &mut egui::Ui,
    available_rect: egui::Rect,
    tex: &egui::TextureHandle,
) {
    let inset_side = 136.0_f32.min((available_rect.width() * 0.25).max(88.0));
    let total_h = inset_side + 38.0;
    let pos = egui::pos2(
        available_rect.min.x + 10.0,
        (available_rect.max.y - total_h - 30.0).max(available_rect.min.y + 10.0),
    );

    egui::Area::new(egui::Id::unique("phdupes_forensics_spectrum_inset"))
        .fixed_pos(pos)
        .interactable(false)
        .order(egui::Order::Foreground)
        .show(ui.ctx(), |ui| {
            egui::Frame::new()
                .fill(egui::Color32::from_rgba_unmultiplied(14, 16, 22, 225))
                .stroke(egui::Stroke::new(1.0, egui::Color32::from_rgb(190, 110, 210)))
                .corner_radius(5.0)
                .inner_margin(egui::Margin::symmetric(6, 5))
                .show(ui, |ui| {
                    ui.spacing_mut().item_spacing.y = 3.0;
                    ui.label(
                        egui::RichText::new("2D DCT RESIDUAL (w₀)")
                            .size(9.5)
                            .strong()
                            .color(egui::Color32::from_rgb(235, 175, 255)),
                    );
                    ui.add(
                        egui::Image::from_texture((tex.id(), egui::vec2(inset_side, inset_side)))
                            .fit_to_exact_size(egui::vec2(inset_side, inset_side)),
                    );
                    ui.label(
                        egui::RichText::new("DC ↘ High Freq · Bright = periodic peak")
                            .size(8.5)
                            .color(egui::Color32::GRAY),
                    );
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
        assert_eq!(mode, ForensicsMode::WaveletMultiScale);
        assert!(mode.is_active());

        mode = mode.next();
        assert_eq!(mode, ForensicsMode::ResidualSpectrum);
        assert!(mode.is_active());

        mode = mode.next();
        assert_eq!(mode, ForensicsMode::ClonePatch);
        assert!(mode.is_active());

        mode = mode.next();
        assert_eq!(mode, ForensicsMode::Off);
        assert!(!mode.is_active());
    }
}

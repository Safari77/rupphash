use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::mpsc,
    thread,
};

use eframe::egui;
use image::{GrayImage, Luma};
use ndarray::Array2;
use rupphash::{
    forensics::{haar_hh_subband, mad_sigma},
    image_dwt::{ATrousTransform, Kernel, WaveletLayerBuffer},
};

const ANALYSIS_MAX_SIDE: u32 = 1600;
const TRACK_MAX_SIDE: usize = 192;
const MAX_SHIFT_FRAC: f32 = 0.15;
const MIN_NCC_CONFIDENCE: f32 = 0.25;
const MIN_ROI_FRAC: f32 = 0.04;
const MIN_HF_ROI_SIDE: usize = 32;
const HF_NOISE_EPS: f32 = 0.25;
const HF_NOISE_RATIO_WARN: f32 = 1.8;
const HF_NOISE_MIN_SIGMA: f32 = 2.0;
const HF_SCALE_RATIO_WARN: f32 = 1.6;
const HF_SCALE_MIN_RATIO: f32 = 0.85;

/// Normalized ROI coordinates in `[0.0, 1.0]` relative to the visually oriented image.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct NormRoi {
    pub x0: f32,
    pub y0: f32,
    pub x1: f32,
    pub y1: f32,
}

impl Default for NormRoi {
    fn default() -> Self {
        Self::center_40()
    }
}

impl NormRoi {
    #[must_use]
    pub const fn center_40() -> Self {
        Self { x0: 0.30, y0: 0.30, x1: 0.70, y1: 0.70 }
    }

    #[must_use]
    pub fn clamped(self) -> Self {
        let mut x0 = self.x0.clamp(0.0, 1.0);
        let mut x1 = self.x1.clamp(0.0, 1.0);
        let mut y0 = self.y0.clamp(0.0, 1.0);
        let mut y1 = self.y1.clamp(0.0, 1.0);
        if x0 > x1 {
            std::mem::swap(&mut x0, &mut x1);
        }
        if y0 > y1 {
            std::mem::swap(&mut y0, &mut y1);
        }
        if (x1 - x0) < MIN_ROI_FRAC {
            let mid = (x0 + x1) * 0.5;
            x0 = (mid - MIN_ROI_FRAC * 0.5).clamp(0.0, 1.0 - MIN_ROI_FRAC);
            x1 = x0 + MIN_ROI_FRAC;
        }
        if (y1 - y0) < MIN_ROI_FRAC {
            let mid = (y0 + y1) * 0.5;
            y0 = (mid - MIN_ROI_FRAC * 0.5).clamp(0.0, 1.0 - MIN_ROI_FRAC);
            y1 = y0 + MIN_ROI_FRAC;
        }
        Self { x0, y0, x1, y1 }
    }

    #[must_use]
    pub fn translated(self, dx: f32, dy: f32) -> Self {
        let w = (self.x1 - self.x0).clamp(MIN_ROI_FRAC, 1.0);
        let h = (self.y1 - self.y0).clamp(MIN_ROI_FRAC, 1.0);
        let x0 = (self.x0 + dx).clamp(0.0, 1.0 - w);
        let y0 = (self.y0 + dy).clamp(0.0, 1.0 - h);
        Self { x0, y0, x1: x0 + w, y1: y0 + h }
    }

    #[must_use]
    pub fn to_screen_rect(self, img_rect: egui::Rect) -> egui::Rect {
        let min = egui::pos2(
            img_rect.min.x + self.x0 * img_rect.width(),
            img_rect.min.y + self.y0 * img_rect.height(),
        );
        let max = egui::pos2(
            img_rect.min.x + self.x1 * img_rect.width(),
            img_rect.min.y + self.y1 * img_rect.height(),
        );
        egui::Rect::from_min_max(min, max)
    }

    #[must_use]
    pub fn from_screen_rect(r: egui::Rect, img_rect: egui::Rect) -> Self {
        let w = img_rect.width().max(1.0);
        let h = img_rect.height().max(1.0);
        Self {
            x0: (r.min.x - img_rect.min.x) / w,
            y0: (r.min.y - img_rect.min.y) / h,
            x1: (r.max.x - img_rect.min.x) / w,
            y1: (r.max.y - img_rect.min.y) / h,
        }
        .clamped()
    }
}

#[derive(Debug, Clone)]
pub(super) struct GrayBuf {
    pub width: usize,
    pub height: usize,
    pub data: Vec<f32>,
}

impl GrayBuf {
    #[must_use]
    fn from_color_image(img: &egui::ColorImage) -> Self {
        let w = img.width();
        let h = img.height();
        let mut data = Vec::with_capacity(w.saturating_mul(h));
        for px in img.pixels() {
            let [r, g, b, _] = px.to_srgba_unmultiplied();
            data.push(0.299 * f32::from(r) + 0.587 * f32::from(g) + 0.114 * f32::from(b));
        }
        Self { width: w, height: h, data }
    }

    #[must_use]
    fn get(&self, x: usize, y: usize) -> f32 {
        y.checked_mul(self.width)
            .and_then(|row| row.checked_add(x))
            .and_then(|idx| self.data.get(idx))
            .copied()
            .unwrap_or(0.0)
    }

    #[must_use]
    fn downsample(&self, max_side: usize) -> Self {
        let cur_max = self.width.max(self.height);
        if cur_max <= max_side || self.width == 0 || self.height == 0 {
            return self.clone();
        }
        let scale = max_side as f32 / cur_max as f32;
        let nw = ((self.width as f32 * scale).round() as usize).max(1);
        let nh = ((self.height as f32 * scale).round() as usize).max(1);
        let mut out = Vec::with_capacity(nw.saturating_mul(nh));
        for y in 0..nh {
            let sy = (y.saturating_mul(self.height) / nh).min(self.height.saturating_sub(1));
            for x in 0..nw {
                let sx = (x.saturating_mul(self.width) / nw).min(self.width.saturating_sub(1));
                out.push(self.get(sx, sy));
            }
        }
        Self { width: nw, height: nh, data: out }
    }
}

/// 4-neighbor discrete Laplacian variance inside normalized `roi`.
#[must_use]
pub(super) fn laplacian_variance(gray: &GrayBuf, roi: NormRoi) -> f32 {
    if gray.width < 3 || gray.height < 3 {
        return 0.0;
    }
    let roi = roi.clamped();
    let max_x = gray.width.saturating_sub(2);
    let max_y = gray.height.saturating_sub(2);
    let x0 = ((roi.x0 * gray.width as f32).floor() as usize).clamp(1, max_x);
    let y0 = ((roi.y0 * gray.height as f32).floor() as usize).clamp(1, max_y);
    let x1 = ((roi.x1 * gray.width as f32).ceil() as usize)
        .clamp(x0.saturating_add(1), gray.width.saturating_sub(1));
    let y1 = ((roi.y1 * gray.height as f32).ceil() as usize)
        .clamp(y0.saturating_add(1), gray.height.saturating_sub(1));

    let mut count = 0u64;
    let mut mean = 0.0f64;
    let mut m2 = 0.0f64;
    for y in y0..y1 {
        for x in x0..x1 {
            let c = gray.get(x, y);
            let lap = f64::from(
                gray.get(x, y.saturating_sub(1))
                    + gray.get(x, y.saturating_add(1))
                    + gray.get(x.saturating_sub(1), y)
                    + gray.get(x.saturating_add(1), y)
                    - 4.0 * c,
            );
            count = count.saturating_add(1);
            let delta = lap - mean;
            mean += delta / count as f64;
            let delta2 = lap - mean;
            m2 += delta * delta2;
        }
    }
    if count < 4 { 0.0 } else { (m2 / count as f64) as f32 }
}

/// Normalized cross-correlation template search within `±max_shift_frac` on downsampled luma.
/// Returns `(tracked_roi, confidence)`. Falls back to `anchor_roi` when confidence is low.
#[must_use]
pub(super) fn track_roi_ncc_with_max_shift(
    anchor: &GrayBuf,
    anchor_roi: NormRoi,
    target: &GrayBuf,
    max_shift_frac: f32,
) -> (NormRoi, f32) {
    let roi = anchor_roi.clamped();
    let a = anchor.downsample(TRACK_MAX_SIDE);
    let t = target.downsample(TRACK_MAX_SIDE);
    if a.width < 12 || a.height < 12 || t.width < 12 || t.height < 12 {
        return (roi, 0.0);
    }

    let tw = ((roi.x1 - roi.x0) * a.width as f32).round() as usize;
    let th = ((roi.y1 - roi.y0) * a.height as f32).round() as usize;
    let tw = tw.clamp(4, t.width.saturating_sub(2));
    let th = th.clamp(4, t.height.saturating_sub(2));

    let ax0 = ((roi.x0 * a.width as f32).round() as usize).min(a.width.saturating_sub(tw));
    let ay0 = ((roi.y0 * a.height as f32).round() as usize).min(a.height.saturating_sub(th));

    let mut tmpl = Vec::with_capacity(tw.saturating_mul(th));
    let mut sum = 0.0f64;
    for dy in 0..th {
        for dx in 0..tw {
            let v = f64::from(a.get(ax0.saturating_add(dx), ay0.saturating_add(dy)));
            tmpl.push(v);
            sum += v;
        }
    }
    let n = tmpl.len() as f64;
    if n < 16.0 {
        return (roi, 0.0);
    }
    let mean = sum / n;
    let mut norm_sq = 0.0f64;
    for v in &mut tmpl {
        *v -= mean;
        norm_sq += *v * *v;
    }
    if norm_sq < 1e-3 {
        return (roi, 0.0);
    }
    let tmpl_norm = norm_sq.sqrt();

    let base_tx =
        ((roi.x0 * t.width as f32).round() as isize).clamp(0, t.width.saturating_sub(tw) as isize);
    let base_ty = ((roi.y0 * t.height as f32).round() as isize)
        .clamp(0, t.height.saturating_sub(th) as isize);
    let shift_frac = max_shift_frac.clamp(0.02, 0.45);
    let max_dx = ((t.width as f32 * shift_frac).round() as isize).max(2);
    let max_dy = ((t.height as f32 * shift_frac).round() as isize).max(2);
    let limit_x = t.width.saturating_sub(tw) as isize;
    let limit_y = t.height.saturating_sub(th) as isize;

    let ncc_at = |tx: isize, ty: isize| -> f32 {
        let tx = tx as usize;
        let ty = ty as usize;
        let mut tsum = 0.0f64;
        for dy in 0..th {
            for dx in 0..tw {
                tsum += f64::from(t.get(tx.saturating_add(dx), ty.saturating_add(dy)));
            }
        }
        let tmean = tsum / n;
        let mut dot = 0.0f64;
        let mut tnorm_sq = 0.0f64;
        let mut idx = 0usize;
        for dy in 0..th {
            for dx in 0..tw {
                let tv = f64::from(t.get(tx.saturating_add(dx), ty.saturating_add(dy))) - tmean;
                let av = tmpl.get(idx).copied().unwrap_or(0.0);
                dot += av * tv;
                tnorm_sq += tv * tv;
                idx = idx.saturating_add(1);
            }
        }
        if tnorm_sq < 1e-3 { -1.0 } else { (dot / (tmpl_norm * tnorm_sq.sqrt())) as f32 }
    };

    let mut best_x = base_tx;
    let mut best_y = base_ty;
    let mut best_score = ncc_at(base_tx, base_ty);

    // Coarse search (step 2), then local 1px refinement.
    let mut dy = -max_dy;
    while dy <= max_dy {
        let cy = (base_ty + dy).clamp(0, limit_y);
        let mut dx = -max_dx;
        while dx <= max_dx {
            let cx = (base_tx + dx).clamp(0, limit_x);
            let s = ncc_at(cx, cy);
            if s > best_score {
                best_score = s;
                best_x = cx;
                best_y = cy;
            }
            dx += 2;
        }
        dy += 2;
    }

    let cx0 = best_x;
    let cy0 = best_y;
    for ry in -1..=1isize {
        for rx in -1..=1isize {
            let cx = (cx0 + rx).clamp(0, limit_x);
            let cy = (cy0 + ry).clamp(0, limit_y);
            let s = ncc_at(cx, cy);
            if s > best_score {
                best_score = s;
                best_x = cx;
                best_y = cy;
            }
        }
    }

    if best_score < MIN_NCC_CONFIDENCE {
        return (roi, best_score.max(0.0));
    }

    let shift_x = (best_x - base_tx) as f32 / t.width as f32;
    let shift_y = (best_y - base_ty) as f32 / t.height as f32;
    (roi.translated(shift_x, shift_y), best_score)
}

/// Normalized cross-correlation template search within `±15%` shift on downsampled luma.
#[must_use]
pub(super) fn track_roi_ncc(
    anchor: &GrayBuf,
    anchor_roi: NormRoi,
    target: &GrayBuf,
) -> (NormRoi, f32) {
    track_roi_ncc_with_max_shift(anchor, anchor_roi, target, MAX_SHIFT_FRAC)
}

/// Reason a frame's ROI was flagged for suspicious high-frequency energy relative to group peers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HfWarningReason {
    ElevatedNoise,
    Oversharpened,
    Both,
}

impl HfWarningReason {
    #[must_use]
    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::ElevatedNoise => "Elevated HF noise vs peers",
            Self::Oversharpened => "Possible oversharpening vs peers",
            Self::Both => "Elevated HF noise & oversharpening vs peers",
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct SharpnessEntry {
    pub raw_variance: f32,
    pub relative_score: u8,
    pub is_sharpest: bool,
    pub effective_roi: NormRoi,
    pub ncc_confidence: f32,
    pub is_manual: bool,
    pub is_anchor: bool,
    pub roi_noise_sigma: f32,
    pub roi_hf_ratio: f32,
    pub hf_noise_warning: Option<HfWarningReason>,
}

/// Computes ROI-scoped Haar `HH` `mad_sigma` and À Trous `(s0 + eps) / (s1 + eps)` ratio.
/// Returns `None` when the cropped ROI is smaller than `MIN_HF_ROI_SIDE` on either axis.
#[must_use]
fn analyze_roi_hf(gray: &GrayBuf, roi: NormRoi) -> Option<(f32, f32)> {
    if gray.width < MIN_HF_ROI_SIDE || gray.height < MIN_HF_ROI_SIDE {
        return None;
    }
    let roi = roi.clamped();
    let x0 = ((roi.x0 * gray.width as f32).floor() as usize).min(gray.width.saturating_sub(1));
    let y0 = ((roi.y0 * gray.height as f32).floor() as usize).min(gray.height.saturating_sub(1));
    let x1 = ((roi.x1 * gray.width as f32).ceil() as usize).clamp(x0, gray.width);
    let y1 = ((roi.y1 * gray.height as f32).ceil() as usize).clamp(y0, gray.height);
    let cw = x1.saturating_sub(x0);
    let ch = y1.saturating_sub(y0);
    if cw < MIN_HF_ROI_SIDE || ch < MIN_HF_ROI_SIDE {
        return None;
    }

    let len = cw.saturating_mul(ch);
    let mut u8_crop = Vec::with_capacity(len);
    let mut f32_crop = Vec::with_capacity(len);
    for y in y0..y1 {
        for x in x0..x1 {
            let v = gray.get(x, y);
            f32_crop.push(v);
            u8_crop.push(v.round().clamp(0.0, 255.0) as u8);
        }
    }

    let crop_img = GrayImage::from_raw(cw as u32, ch as u32, u8_crop)
        .unwrap_or_else(|| GrayImage::from_pixel(cw as u32, ch as u32, Luma([0])));
    let hh = haar_hh_subband(&crop_img);
    let mut hh_vals: Vec<f32> = hh.iter().copied().collect();
    let noise_sigma = mad_sigma(&mut hh_vals);

    let arr = Array2::from_shape_vec((ch, cw), f32_crop).ok()?;
    let mut s0 = 0.0_f32;
    let mut s1 = 0.0_f32;
    for layer in ATrousTransform::from_luma_array(arr, 2, Kernel::B3SplineKernel) {
        if let Some(scale) = layer.pixel_scale {
            let WaveletLayerBuffer::Grayscale { data } = layer.buffer;
            let mut vals: Vec<f32> = data.iter().copied().collect();
            let sigma = mad_sigma(&mut vals);
            match scale {
                0 => s0 = sigma,
                1 => s1 = sigma,
                _ => {},
            }
        }
    }

    let hf_ratio = (s0 + HF_NOISE_EPS) / (s1 + HF_NOISE_EPS);
    Some((noise_sigma, hf_ratio))
}

fn lower_median(values: &mut [f32]) -> Option<f32> {
    if values.is_empty() {
        return None;
    }
    values.sort_by(f32::total_cmp);
    values.get((values.len() - 1) / 2).copied()
}

/// Flags frames whose ROI noise floor or `w_0 / w_1` ratio stands out relative to group peers.
/// Uses the lower median so 2-frame duplicate pairs compare against the cleaner frame.
fn apply_hf_warnings(entries: &mut HashMap<PathBuf, SharpnessEntry>) {
    let mut noises = Vec::with_capacity(entries.len());
    let mut ratios = Vec::with_capacity(entries.len());
    for entry in entries.values() {
        if entry.roi_hf_ratio > 0.0 {
            noises.push(entry.roi_noise_sigma);
            ratios.push(entry.roi_hf_ratio);
        }
    }
    if noises.len() < 2 {
        return;
    }
    let (Some(base_noise), Some(base_ratio)) =
        (lower_median(&mut noises), lower_median(&mut ratios))
    else {
        return;
    };

    for entry in entries.values_mut() {
        if entry.roi_hf_ratio <= 0.0 {
            continue;
        }
        let high_noise = entry.roi_noise_sigma > base_noise * HF_NOISE_RATIO_WARN
            && entry.roi_noise_sigma > HF_NOISE_MIN_SIGMA;
        let oversharpened = entry.roi_hf_ratio > base_ratio * HF_SCALE_RATIO_WARN
            && entry.roi_hf_ratio > HF_SCALE_MIN_RATIO;
        entry.hf_noise_warning = match (high_noise, oversharpened) {
            (true, true) => Some(HfWarningReason::Both),
            (true, false) => Some(HfWarningReason::ElevatedNoise),
            (false, true) => Some(HfWarningReason::Oversharpened),
            (false, false) => None,
        };
    }
}

struct SharpnessJob {
    generation: u64,
    group_idx: usize,
    paths: Vec<PathBuf>,
    anchor_path: PathBuf,
    anchor_roi: NormRoi,
    manual_rois: HashMap<PathBuf, NormRoi>,
    ctx: Option<egui::Context>,
}

struct SharpnessResult {
    generation: u64,
    group_idx: usize,
    entries: HashMap<PathBuf, SharpnessEntry>,
}

#[derive(Debug, Clone, Copy)]
enum DragKind {
    MoveBox { start_pos: egui::Pos2, orig_roi: NormRoi },
    DrawNew { start_pos: egui::Pos2 },
}

/// Manages ROI selection, NCC template tracking, and background Laplacian variance scoring
/// for the active duplicate finder group (`F4`).
#[derive(Default)]
pub(super) struct SharpnessState {
    pub active: bool,
    pub active_group_idx: Option<usize>,
    pub anchor_path: Option<PathBuf>,
    pub anchor_roi: NormRoi,
    pub manual_rois: HashMap<PathBuf, NormRoi>,
    pub results: HashMap<PathBuf, SharpnessEntry>,
    pub computing: bool,
    generation: u64,
    last_requested_key: Option<(usize, u64)>,
    drag: Option<DragKind>,
    job_tx: Option<mpsc::Sender<SharpnessJob>>,
    res_rx: Option<mpsc::Receiver<SharpnessResult>>,
    pub pdf_config: crate::db::PdfConfig,
    pub svg_config: crate::db::SvgConfig,
}

impl SharpnessState {
    pub fn toggle(&mut self) -> bool {
        self.active = !self.active;
        if !self.active {
            self.drag = None;
        } else {
            self.bump_generation();
        }
        self.active
    }

    pub fn deactivate(&mut self) {
        self.active = false;
        self.drag = None;
    }

    fn bump_generation(&mut self) {
        self.generation = self.generation.saturating_add(1);
    }

    pub fn reset_to_center(&mut self) {
        self.anchor_roi = NormRoi::center_40();
        self.manual_rois.clear();
        self.bump_generation();
    }

    pub fn reset_manual_for(&mut self, path: &Path) {
        if self.manual_rois.remove(path).is_some() {
            self.bump_generation();
        }
    }

    fn ensure_worker(&mut self) {
        if self.job_tx.is_some() {
            return;
        }
        let (job_tx, job_rx) = mpsc::channel::<SharpnessJob>();
        let (res_tx, res_rx) = mpsc::channel::<SharpnessResult>();
        let pdf_config = self.pdf_config;
        let svg_config = self.svg_config;

        let _ = thread::Builder::new().name("phdupes-sharpness".to_string()).spawn(move || {
            let mut decoded_cache: HashMap<PathBuf, GrayBuf> = HashMap::new();
            let mut cached_group: Option<usize> = None;

            while let Ok(mut job) = job_rx.recv() {
                while let Ok(newer) = job_rx.try_recv() {
                    job = newer;
                }
                if cached_group != Some(job.group_idx) {
                    decoded_cache.clear();
                    cached_group = Some(job.group_idx);
                }
                decoded_cache.retain(|p, _| job.paths.contains(p));

                for p in &job.paths {
                    if !decoded_cache.contains_key(p)
                        && let Ok(color_img) = super::image::load_preview_thumbnail(
                            p,
                            ANALYSIS_MAX_SIDE,
                            pdf_config,
                            svg_config,
                        )
                    {
                        decoded_cache.insert(p.clone(), GrayBuf::from_color_image(&color_img));
                    }
                }

                let anchor_gray = decoded_cache.get(&job.anchor_path);
                let mut raw_map: HashMap<PathBuf, SharpnessEntry> = HashMap::new();
                let mut max_var = 0.0f32;

                for p in &job.paths {
                    let Some(gray) = decoded_cache.get(p) else {
                        continue;
                    };
                    let is_anchor = p == &job.anchor_path;
                    let (effective_roi, ncc_confidence, is_manual) = if is_anchor {
                        (job.anchor_roi.clamped(), 1.0, false)
                    } else if let Some(&manual) = job.manual_rois.get(p) {
                        (manual.clamped(), 1.0, true)
                    } else if let Some(ag) = anchor_gray {
                        let (tracked, conf) = track_roi_ncc(ag, job.anchor_roi, gray);
                        (tracked, conf, false)
                    } else {
                        (job.anchor_roi.clamped(), 0.0, false)
                    };
                    let var = laplacian_variance(gray, effective_roi);
                    let (roi_noise_sigma, roi_hf_ratio) =
                        analyze_roi_hf(gray, effective_roi).unwrap_or((0.0, 0.0));
                    if var > max_var {
                        max_var = var;
                    }
                    raw_map.insert(
                        p.clone(),
                        SharpnessEntry {
                            raw_variance: var,
                            relative_score: 0,
                            is_sharpest: false,
                            effective_roi,
                            ncc_confidence,
                            is_manual,
                            is_anchor,
                            roi_noise_sigma,
                            roi_hf_ratio,
                            hf_noise_warning: None,
                        },
                    );
                }

                let mut best_path: Option<PathBuf> = None;
                let mut best_var = -1.0f32;
                for (p, entry) in &mut raw_map {
                    entry.relative_score = if max_var > 0.0 {
                        ((entry.raw_variance / max_var) * 100.0).round().clamp(0.0, 100.0) as u8
                    } else {
                        0
                    };
                    if entry.raw_variance > best_var {
                        best_var = entry.raw_variance;
                        best_path = Some(p.clone());
                    }
                }
                if let Some(bp) = best_path
                    && max_var > 0.0
                    && let Some(entry) = raw_map.get_mut(&bp)
                {
                    entry.is_sharpest = true;
                }
                apply_hf_warnings(&mut raw_map);

                let notify = job.ctx.clone();
                if res_tx
                    .send(SharpnessResult {
                        generation: job.generation,
                        group_idx: job.group_idx,
                        entries: raw_map,
                    })
                    .is_err()
                {
                    return;
                }
                if let Some(c) = notify {
                    c.request_repaint();
                }
            }
        });

        self.job_tx = Some(job_tx);
        self.res_rx = Some(res_rx);
    }

    pub fn poll(&mut self) {
        let Some(ref rx) = self.res_rx else {
            return;
        };
        while let Ok(res) = rx.try_recv() {
            if res.generation == self.generation && Some(res.group_idx) == self.active_group_idx {
                self.results = res.entries;
                self.computing = false;
            }
        }
    }

    pub fn ensure_group_analyzed(
        &mut self,
        group_idx: usize,
        group_paths: &[PathBuf],
        current_path: &Path,
        ctx: &egui::Context,
    ) {
        if !self.active || group_paths.is_empty() {
            return;
        }
        self.poll();

        if self.active_group_idx != Some(group_idx) {
            self.active_group_idx = Some(group_idx);
            self.anchor_path = Some(current_path.to_path_buf());
            self.anchor_roi = NormRoi::center_40();
            self.manual_rois.clear();
            self.results.clear();
            self.bump_generation();
        } else if self.anchor_path.as_deref().is_none_or(|p| !group_paths.iter().any(|gp| gp == p))
        {
            self.anchor_path = Some(current_path.to_path_buf());
            self.bump_generation();
        }

        let key = (group_idx, self.generation);
        if self.last_requested_key == Some(key) {
            return;
        }
        self.ensure_worker();
        if let Some(ref tx) = self.job_tx
            && let Some(ref anchor) = self.anchor_path
        {
            let job = SharpnessJob {
                generation: self.generation,
                group_idx,
                paths: group_paths.to_vec(),
                anchor_path: anchor.clone(),
                anchor_roi: self.anchor_roi,
                manual_rois: self.manual_rois.clone(),
                ctx: Some(ctx.clone()),
            };
            if tx.send(job).is_ok() {
                self.last_requested_key = Some(key);
                self.computing = true;
            }
        }
    }

    #[must_use]
    pub fn entry_for(&self, path: &Path) -> Option<&SharpnessEntry> {
        self.active.then(|| self.results.get(path)).flatten()
    }

    #[must_use]
    pub fn badge_for(&self, path: &Path) -> Option<(String, bool)> {
        let e = self.entry_for(path)?;
        let warn = if e.hf_noise_warning.is_some() { "!" } else { "" };
        let label = if e.is_sharpest {
            format!("★{}{warn}", e.relative_score)
        } else {
            format!("{}{warn}", e.relative_score)
        };
        Some((label, e.is_sharpest))
    }

    /// Render the interactive ROI box, drag/draw handling, and compact top-left HUD pill.
    pub fn render_overlay(
        &mut self,
        ui: &mut egui::Ui,
        panel_rect: egui::Rect,
        img_rect: egui::Rect,
        current_path: &Path,
    ) {
        if !self.active || img_rect.width() < 8.0 || img_rect.height() < 8.0 {
            return;
        }

        let entry = self.results.get(current_path).cloned();
        let is_anchor = self.anchor_path.as_deref() == Some(current_path);
        let cur_roi = entry.as_ref().map_or(self.anchor_roi, |e| e.effective_roi);
        let is_manual = entry.as_ref().is_some_and(|e| e.is_manual);

        let visible_img_rect = img_rect.intersect(panel_rect);
        let shift_held = ui.input(|i| i.modifiers.shift);
        let roi_screen = cur_roi.to_screen_rect(img_rect);

        // Hold Shift to pan the underlying image in zoomed modes; otherwise drag selects/moves ROI.
        let mut preview_rect = roi_screen;
        if (!shift_held || self.drag.is_some()) && visible_img_rect.is_positive() {
            let resp = ui.interact(
                visible_img_rect,
                ui.scope_id().with("sharpness_roi_layer"),
                egui::Sense::drag(),
            );

            if resp.drag_started()
                && let Some(pos) = resp.interact_pointer_pos()
            {
                if roi_screen.expand(6.0).contains(pos) {
                    self.drag = Some(DragKind::MoveBox { start_pos: pos, orig_roi: cur_roi });
                } else {
                    self.drag = Some(DragKind::DrawNew { start_pos: pos });
                }
            }

            if let Some(drag) = self.drag
                && let Some(pos) = ui.input(|i| i.pointer.interact_pos())
            {
                match drag {
                    DragKind::MoveBox { start_pos, orig_roi } => {
                        let dx = (pos.x - start_pos.x) / img_rect.width().max(1.0);
                        let dy = (pos.y - start_pos.y) / img_rect.height().max(1.0);
                        preview_rect = orig_roi.translated(dx, dy).to_screen_rect(img_rect);
                    },
                    DragKind::DrawNew { start_pos } => {
                        preview_rect = egui::Rect::from_two_pos(start_pos, pos).intersect(img_rect);
                    },
                }
            }

            if resp.drag_stopped()
                && let Some(drag) = self.drag.take()
            {
                let updated = NormRoi::from_screen_rect(preview_rect, img_rect);
                match drag {
                    DragKind::MoveBox { .. } if !is_anchor => {
                        self.manual_rois.insert(current_path.to_path_buf(), updated);
                    },
                    DragKind::MoveBox { .. } | DragKind::DrawNew { .. } => {
                        self.anchor_path = Some(current_path.to_path_buf());
                        self.anchor_roi = updated;
                        self.manual_rois.clear();
                    },
                }
                self.bump_generation();
            }
        }

        let box_color = if is_anchor {
            egui::Color32::from_rgb(80, 210, 255)
        } else if is_manual {
            egui::Color32::from_rgb(255, 195, 75)
        } else {
            egui::Color32::from_rgb(100, 240, 145)
        };
        let painter = ui.painter().with_clip_rect(visible_img_rect);
        painter.rect_stroke(
            preview_rect,
            2.0,
            egui::Stroke::new(2.0, box_color),
            egui::StrokeKind::Inside,
        );
        let tag = if is_anchor {
            "ROI [anchor]"
        } else if is_manual {
            "ROI [manual]"
        } else {
            "ROI [NCC tracked]"
        };
        painter.text(
            preview_rect.min + egui::vec2(4.0, -14.0),
            egui::Align2::LEFT_TOP,
            tag,
            egui::FontId::monospace(10.0),
            box_color,
        );

        // Top-left compact HUD pill
        let mut reset_center = false;
        let mut reset_frame = false;
        let mut turn_off = false;
        egui::Area::new(egui::Id::unique("sharpness_hud_area"))
            .order(egui::Order::Foreground)
            .fixed_pos(panel_rect.min + egui::vec2(10.0, 10.0))
            .show(ui.ctx(), |ui| {
                egui::Frame::new()
                    .fill(egui::Color32::from_black_alpha(205))
                    .corner_radius(6.0)
                    .inner_margin(egui::Margin::symmetric(8, 5))
                    .stroke(egui::Stroke::new(1.0, box_color))
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            ui.label(
                                egui::RichText::new("Sharpness [F4]")
                                    .strong()
                                    .small()
                                    .color(box_color),
                            );
                            if self.computing {
                                ui.label(
                                    egui::RichText::new("scoring...")
                                        .small()
                                        .color(egui::Color32::GRAY),
                                );
                            } else if let Some(ref e) = entry {
                                let score_col = if e.is_sharpest {
                                    egui::Color32::from_rgb(120, 250, 150)
                                } else {
                                    egui::Color32::WHITE
                                };
                                let star = if e.is_sharpest { "★ " } else { "" };
                                let track_info = if e.is_anchor {
                                    "anchor".to_string()
                                } else if e.is_manual {
                                    "manual".to_string()
                                } else {
                                    format!("NCC {}%", (e.ncc_confidence * 100.0).round() as u32)
                                };
                                ui.label(
                                    egui::RichText::new(format!(
                                        "{star}{}/100  (var {:.1}, {track_info})",
                                        e.relative_score, e.raw_variance
                                    ))
                                    .monospace()
                                    .small()
                                    .color(score_col),
                                );
                            }
                            if ui.small_button("Center").clicked() {
                                reset_center = true;
                            }
                            if is_manual && ui.small_button("Auto").clicked() {
                                reset_frame = true;
                            }
                            if ui.small_button("Off").clicked() {
                                turn_off = true;
                            }
                        });
                        if let Some(ref e) = entry
                            && let Some(reason) = e.hf_noise_warning
                        {
                            ui.label(
                                egui::RichText::new(format!("⚠ {}", reason.label()))
                                    .small()
                                    .color(egui::Color32::from_rgb(255, 195, 90)),
                            )
                            .on_hover_text(format!(
                                "ROI HH σ={:.2}, w₀/w₁={:.2}. Variance may reflect noise or sharpening halos rather than optical focus.",
                                e.roi_noise_sigma, e.roi_hf_ratio
                            ));
                        }
                        ui.label(
                            egui::RichText::new(
                                "Drag: move ROI (or draw new outside box) · Shift+drag: pan zoomed image",
                            )
                            .small()
                            .color(egui::Color32::from_gray(175)),
                        );
                    });
            });

        if reset_center {
            self.reset_to_center();
        }
        if reset_frame {
            self.reset_manual_for(current_path);
        }
        if turn_off {
            self.deactivate();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn synthetic_checkerboard(w: usize, h: usize, blur: bool) -> GrayBuf {
        let mut data = vec![0.0f32; w * h];
        for y in 0..h {
            for x in 0..w {
                let on = ((x / 4) + (y / 4)).is_multiple_of(2);
                if let Some(cell) = data.get_mut(y * w + x) {
                    *cell = if on { 255.0 } else { 0.0 };
                }
            }
        }
        let mut buf = GrayBuf { width: w, height: h, data };
        if blur {
            let mut out = buf.data.clone();
            for y in 1..h.saturating_sub(1) {
                for x in 1..w.saturating_sub(1) {
                    let sum = buf.get(x, y)
                        + buf.get(x - 1, y)
                        + buf.get(x + 1, y)
                        + buf.get(x, y - 1)
                        + buf.get(x, y + 1);
                    if let Some(cell) = out.get_mut(y * w + x) {
                        *cell = sum / 5.0;
                    }
                }
            }
            buf.data = out;
        }
        buf
    }

    #[test]
    fn laplacian_variance_ranks_sharp_above_blurred() {
        let sharp = synthetic_checkerboard(96, 96, false);
        let soft = synthetic_checkerboard(96, 96, true);
        let roi = NormRoi::center_40();
        let v_sharp = laplacian_variance(&sharp, roi);
        let v_soft = laplacian_variance(&soft, roi);
        assert!(v_sharp > v_soft * 2.0, "sharp={v_sharp} soft={v_soft}");
    }

    #[test]
    fn ncc_tracker_follows_shifted_subject() {
        let w = 128;
        let h = 128;
        let make_scene = |cx: usize, cy: usize| -> GrayBuf {
            let mut data = vec![20.0f32; w * h];
            for y in 0..h {
                for x in 0..w {
                    let dx = x as f32 - cx as f32;
                    let dy = y as f32 - cy as f32;
                    let dist = (dx * dx + dy * dy).sqrt();
                    if dist < 12.0
                        && let Some(cell) = data.get_mut(y * w + x)
                    {
                        *cell = if dist < 5.0 { 240.0 } else { 110.0 };
                    }
                }
            }
            GrayBuf { width: w, height: h, data }
        };

        let anchor = make_scene(64, 64);
        let shifted = make_scene(74, 58);
        let anchor_roi = NormRoi { x0: 0.375, y0: 0.375, x1: 0.625, y1: 0.625 };
        let (tracked, conf) = track_roi_ncc(&anchor, anchor_roi, &shifted);
        assert!(conf > 0.85, "expected high NCC confidence, got {conf}");
        let tracked_cx = (tracked.x0 + tracked.x1) * 0.5 * w as f32;
        let tracked_cy = (tracked.y0 + tracked.y1) * 0.5 * h as f32;
        assert!((tracked_cx - 74.0).abs() <= 2.5, "tracked_cx={tracked_cx}");
        assert!((tracked_cy - 58.0).abs() <= 2.5, "tracked_cy={tracked_cy}");
    }

    #[test]
    fn hf_warning_flags_noisy_winner_and_leaves_clean_sharp_unflagged() {
        let clean = synthetic_checkerboard(128, 128, false);
        let soft = synthetic_checkerboard(128, 128, true);
        let mut noisy = soft.clone();
        let mut seed = 0xCAFE_BABEu32;
        for px in &mut noisy.data {
            seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            let n = ((seed >> 16) % 61) as f32 - 30.0;
            *px = (*px + n).clamp(0.0, 255.0);
        }

        let roi = NormRoi { x0: 0.2, y0: 0.2, x1: 0.8, y1: 0.8 };
        let (clean_sigma, clean_ratio) = analyze_roi_hf(&clean, roi).unwrap_or((0.0, 0.0));
        let (soft_sigma, soft_ratio) = analyze_roi_hf(&soft, roi).unwrap_or((0.0, 0.0));
        let (noisy_sigma, noisy_ratio) = analyze_roi_hf(&noisy, roi).unwrap_or((0.0, 0.0));

        let make_entry = |sigma: f32, ratio: f32, var: f32| SharpnessEntry {
            raw_variance: var,
            relative_score: 0,
            is_sharpest: false,
            effective_roi: roi,
            ncc_confidence: 1.0,
            is_manual: false,
            is_anchor: false,
            roi_noise_sigma: sigma,
            roi_hf_ratio: ratio,
            hf_noise_warning: None,
        };

        // Clean sharp vs blurred: neither should warn.
        let mut sharp_vs_soft = HashMap::new();
        sharp_vs_soft.insert(
            PathBuf::from("clean.jpg"),
            make_entry(clean_sigma, clean_ratio, laplacian_variance(&clean, roi)),
        );
        sharp_vs_soft.insert(
            PathBuf::from("soft.jpg"),
            make_entry(soft_sigma, soft_ratio, laplacian_variance(&soft, roi)),
        );
        apply_hf_warnings(&mut sharp_vs_soft);
        assert_eq!(
            sharp_vs_soft.get(&PathBuf::from("clean.jpg")).and_then(|e| e.hf_noise_warning),
            None,
            "clean sharp flagged vs soft: clean=({clean_sigma:.2},{clean_ratio:.2}) soft=({soft_sigma:.2},{soft_ratio:.2})"
        );

        // Noisy vs clean: noisy frame gets flagged for elevated HF noise.
        let mut noisy_vs_clean = HashMap::new();
        noisy_vs_clean.insert(
            PathBuf::from("clean.jpg"),
            make_entry(clean_sigma, clean_ratio, laplacian_variance(&clean, roi)),
        );
        noisy_vs_clean.insert(
            PathBuf::from("noisy.jpg"),
            make_entry(noisy_sigma, noisy_ratio, laplacian_variance(&noisy, roi)),
        );
        apply_hf_warnings(&mut noisy_vs_clean);
        assert!(
            matches!(
                noisy_vs_clean.get(&PathBuf::from("noisy.jpg")).and_then(|e| e.hf_noise_warning),
                Some(HfWarningReason::ElevatedNoise | HfWarningReason::Both)
            ),
            "expected noisy warning: clean=({clean_sigma:.2},{clean_ratio:.2}) noisy=({noisy_sigma:.2},{noisy_ratio:.2})"
        );
        assert_eq!(
            noisy_vs_clean.get(&PathBuf::from("clean.jpg")).and_then(|e| e.hf_noise_warning),
            None
        );
    }

    #[test]
    fn hf_warning_flags_oversharpened_halo_frame() {
        // Textured scene with subtle grain so MAD scales are non-degenerate, plus an
        // unsharp-masked oversharpened twin.
        let w = 128usize;
        let h = 128usize;
        let mut base = vec![100.0f32; w * h];
        let mut seed = 0x51A7_E991u32;
        for y in 0..h {
            for x in 0..w {
                seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                let grain = ((seed >> 16) % 9) as f32 - 4.0;
                let wave = (x as f32 * 0.25).sin() * 22.0 + (y as f32 * 0.22).cos() * 22.0;
                let block = if ((x / 8) + (y / 8)).is_multiple_of(2) { 25.0 } else { -25.0 };
                if let Some(slot) = base.get_mut(y * w + x) {
                    *slot = (128.0 + wave + block + grain).clamp(0.0, 255.0);
                }
            }
        }
        let soft_buf = {
            let mut out = base.clone();
            for y in 1..h - 1 {
                for x in 1..w - 1 {
                    let g = |xx: usize, yy: usize| base.get(yy * w + xx).copied().unwrap_or(128.0);
                    let avg =
                        (g(x, y) + g(x - 1, y) + g(x + 1, y) + g(x, y - 1) + g(x, y + 1)) / 5.0;
                    if let Some(slot) = out.get_mut(y * w + x) {
                        *slot = avg;
                    }
                }
            }
            GrayBuf { width: w, height: h, data: out }
        };
        let over_buf = {
            let mut out = base.clone();
            for y in 1..h - 1 {
                for x in 1..w - 1 {
                    let g = |xx: usize, yy: usize| base.get(yy * w + xx).copied().unwrap_or(128.0);
                    let lap = 4.0 * g(x, y) - g(x - 1, y) - g(x + 1, y) - g(x, y - 1) - g(x, y + 1);
                    if let Some(slot) = out.get_mut(y * w + x) {
                        *slot = (g(x, y) + 1.8 * lap).clamp(0.0, 255.0);
                    }
                }
            }
            GrayBuf { width: w, height: h, data: out }
        };

        let roi = NormRoi { x0: 0.15, y0: 0.15, x1: 0.85, y1: 0.85 };
        let (soft_s, soft_r) = analyze_roi_hf(&soft_buf, roi).unwrap_or((0.0, 0.0));
        let (over_s, over_r) = analyze_roi_hf(&over_buf, roi).unwrap_or((0.0, 0.0));
        assert!(
            over_r > soft_r * HF_SCALE_RATIO_WARN,
            "expected oversharpened w0/w1 ratio ({over_r:.2}) > {HF_SCALE_RATIO_WARN}x soft ({soft_r:.2}); sigmas=({over_s:.2},{soft_s:.2})"
        );
        let mut entries = HashMap::new();
        let make = |s: f32, r: f32| SharpnessEntry {
            raw_variance: 1.0,
            relative_score: 0,
            is_sharpest: false,
            effective_roi: roi,
            ncc_confidence: 1.0,
            is_manual: false,
            is_anchor: false,
            roi_noise_sigma: s,
            roi_hf_ratio: r,
            hf_noise_warning: None,
        };
        entries.insert(PathBuf::from("soft.jpg"), make(soft_s, soft_r));
        entries.insert(PathBuf::from("over.jpg"), make(over_s, over_r));
        apply_hf_warnings(&mut entries);
        assert!(
            matches!(
                entries.get(&PathBuf::from("over.jpg")).and_then(|e| e.hf_noise_warning),
                Some(HfWarningReason::Oversharpened | HfWarningReason::Both)
            ),
            "expected oversharpening warning: over=({over_s:.2},{over_r:.2}) soft=({soft_s:.2},{soft_r:.2})"
        );
    }
}

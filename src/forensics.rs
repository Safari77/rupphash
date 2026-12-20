//! Digital image forensics detectors.
//!
//! Provides five blind tampering detectors operating on 8-bit grayscale luminance (`GrayImage`):
//!
//! 1. **Mahdian & Saic Blind Local Noise Inconsistency (Standard)**: extracts the level-1 2D Haar
//!    wavelet `HH` diagonal subband, estimates local Gaussian noise standard deviation per
//!    non-overlapping block via the Median Absolute Deviation (MAD) estimator, and builds a global
//!    baseline deviation heatmap.
//! 2. **Mahdian & Saic (Hardened)**: extends the baseline detector with saturation masking
//!    (excluding windows where more than 5% of source pixels are clipped to `0` or `255`) and
//!    overlapping sliding windows (default stride `4` over `16x16` `HH` blocks) for sharper
//!    localization along irregular splice boundaries.
//! 3. **Wavelet Multi-Scale Noise & Upscaling Inconsistency**: decomposes full-resolution luma via
//!    the shift-invariant À Trous B3-spline wavelet transform (`w_0` and `w_1`, with low-pass
//!    residual `c_2`), computes per-window robust MAD noise floors and scale ratios
//!    `sigma(w_0) / sigma(w_1)` with saturation masking, and builds a signed anomaly map
//!    distinguishing smoothed/upscaled/inpainted regions from sharpened/noisy regions.
//! 4. **Pre-Filtered Residual Spectrum & Local Periodicity**: strips low-frequency scene content
//!    with À Trous `w_0`, computes a Welch-averaged 2D DCT-II residual spectrum via `rustdct` to
//!    expose periodic artifacts (8x8 JPEG grids, resampling peaks, checkerboard artifacts), and
//!    maps local periodicity anomalies spatially across the image.
//! 5. **Clone Patch Detection (Copy-Move)**: detects copied identical or near-identical patches via
//!    quantized low-frequency 2D DCT descriptors, lexicographic neighbor matching, sub-stride
//!    direct verification, and shift-vector clustering while filtering out flat or smoothly graded
//!    regions such as skies. Supports an optional illumination-invariant mode operating on
//!    À Trous mid-scale layers (`w_1 + w_2`) with contrast-normalized descriptors and NCC
//!    verification.

use std::collections::HashMap;

use image::{GrayImage, Luma};
use ndarray::Array2;
use rayon::prelude::*;
use rustdct::DctPlanner;

use crate::{
    image_dwt::{ATrousTransform, Kernel, WaveletLayerBuffer},
    similarity::{continuous_tanimoto, dice_similarity},
};

/// Default block side in the `HH` subband (`16x16` `HH` samples = `32x32` source pixels).
pub const DEFAULT_NOISE_BLOCK_SIZE: usize = 16;

/// Default sliding-window stride in the `HH` subband for hardened noise analysis
/// (`4` `HH` samples = `8` source pixels).
pub const DEFAULT_HARDENED_STRIDE: usize = 4;

/// Default block side in source pixels for full-resolution multi-scale wavelet forensics.
pub const DEFAULT_MULTISCALE_BLOCK_SIZE: usize = 32;

/// Default sliding-window stride in source pixels for full-resolution multi-scale wavelet forensics.
pub const DEFAULT_MULTISCALE_STRIDE: usize = 8;

/// Default window side in source pixels for local 2D DCT residual periodicity analysis.
pub const DEFAULT_SPECTRUM_BLOCK_SIZE: usize = 32;

/// Default sliding-window stride in source pixels for local 2D DCT residual periodicity analysis.
pub const DEFAULT_SPECTRUM_STRIDE: usize = 16;

/// Default maximum fraction of clipped (`0` or `255`) source pixels allowed in an unmasked window.
pub const DEFAULT_MAX_CLIPPED_FRACTION: f32 = 0.05;

/// 75th percentile of the standard normal distribution used to convert MAD to Gaussian sigma.
const NORMAL_MAD_SCALE: f32 = 0.6745;

/// Epsilon below which maximum deviation is treated as uniform zero.
const DEVIATION_EPSILON: f32 = 1e-6;

/// Minimum robust z-score normalization denominator so uniform images stay calm.
const MIN_ZSCORE_FLOOR: f32 = 2.5;

/// Minimum MAD-scaled dispersion floor (in sigma units) for noise z-scores.
const MIN_NOISE_SCALE_FLOOR: f32 = 0.25;

/// Minimum tile-mean Sobel magnitude normalization floor so flat images yield zero edge energy.
const MIN_EDGE_NORM_FLOOR: f32 = 8.0;

/// Default normalized `[0.0, 1.0]` threshold above which a detector votes active in consensus.
pub const DEFAULT_CONSENSUS_THRESHOLD: f32 = 0.35;

/// Minimum peak robust z-score required before a noise/wavelet/spectrum detector votes in consensus.
const CONSENSUS_MIN_PEAK_Z: f32 = 3.5;

/// Minimum per-tile robust z-score required for a z-score detector tile to vote in consensus.
const CONSENSUS_MIN_TILE_Z: f32 = 2.2;

/// Output of the Mahdian & Saic local noise inconsistency detector.
#[derive(Debug, Clone)]
pub struct NoiseAnalysisResult {
    /// 8-bit grayscale robust z-score heatmap upscaled to the original source image dimensions.
    /// Brighter pixels indicate larger robust deviation from the global median noise level.
    pub heatmap: GrayImage,
    /// Global baseline median noise standard deviation across all unmasked windows.
    pub global_median_sigma: f32,
    /// Maximum raw absolute deviation `max(|sigma - median_sigma|)` across all unmasked tiles.
    pub max_deviation: f32,
    /// Maximum robust MAD-scaled z-score across all unmasked tiles.
    pub max_z_score: f32,
    /// Continuous tile-grid anomaly scores normalized to `[0.0, 1.0]` with floor `2.5` sigma.
    pub z_score_map: Vec<f32>,
    /// Width of `z_score_map` in tiles.
    pub map_width: usize,
    /// Height of `z_score_map` in tiles.
    pub map_height: usize,
    /// Source image pixels represented by one tile side.
    pub map_cell_px: usize,
    /// Continuous Tanimoto overlap between tile-aligned Sobel edge energy and `z_score_map`.
    pub edge_overlap: f32,
    /// Total number of analysis windows evaluated.
    pub total_blocks: usize,
    /// Number of windows excluded by saturation masking (`0` in standard mode).
    pub masked_blocks: usize,
}

/// Computes the level-1 2D Haar `HH` (diagonal high-pass) subband from 8-bit luminance.
///
/// Each non-overlapping `2x2` pixel block yields one high-frequency residual sample:
/// `HH(y, x) = (I(2y, 2x) - I(2y, 2x+1) - I(2y+1, 2x) + I(2y+1, 2x+1)) / 2`.
#[must_use]
pub fn haar_hh_subband(luma: &GrayImage) -> Array2<f32> {
    let (w, h) = luma.dimensions();
    let sub_w = (w / 2) as usize;
    let sub_h = (h / 2) as usize;
    if sub_w == 0 || sub_h == 0 {
        return Array2::zeros((0, 0));
    }

    let stride = w as usize;
    let raw = luma.as_raw();
    let mut data = Vec::with_capacity(sub_h.saturating_mul(sub_w));

    for row_pair in raw.chunks_exact(stride.saturating_mul(2)).take(sub_h) {
        let Some((top, bottom)) = row_pair.split_at_checked(stride) else {
            break;
        };
        for (&[a, b], &[c, d]) in
            top.as_chunks::<2>().0.iter().zip(bottom.as_chunks::<2>().0.iter()).take(sub_w)
        {
            let residual = (f32::from(a) - f32::from(b) - f32::from(c) + f32::from(d)) * 0.5;
            data.push(residual);
        }
    }

    Array2::from_shape_vec((sub_h, sub_w), data).unwrap_or_else(|_| Array2::zeros((0, 0)))
}

/// Estimates Gaussian noise standard deviation in a block using the MAD estimator.
///
/// Computes `median(|values|) / 0.6745` in-place in linear expected time via selection.
#[must_use]
pub fn mad_sigma(values: &mut [f32]) -> f32 {
    if values.is_empty() {
        return 0.0;
    }
    for v in values.iter_mut() {
        *v = v.abs();
    }
    median_in_place(values) / NORMAL_MAD_SCALE
}

/// Computes the exact median of a non-empty mutable float slice in-place using `total_cmp`.
fn median_in_place(values: &mut [f32]) -> f32 {
    let len = values.len();
    if len == 0 {
        return 0.0;
    }
    let mid = len / 2;
    let (left, mid_val, _) = values.select_nth_unstable_by(mid, f32::total_cmp);
    if len.is_multiple_of(2) {
        let prev = left.iter().copied().max_by(f32::total_cmp).unwrap_or(*mid_val);
        (prev + *mid_val) * 0.5
    } else {
        *mid_val
    }
}

/// Builds a non-overlapping block-wise local noise standard deviation map from an `HH` subband.
#[must_use]
pub fn noise_variance_map(hh: &Array2<f32>, block_size: usize) -> Array2<f32> {
    let (h, w) = hh.dim();
    if block_size == 0 || h < block_size || w < block_size {
        return Array2::zeros((0, 0));
    }

    let grid_h = h / block_size;
    let grid_w = w / block_size;
    let hh_slice = hh.as_slice();

    let rows: Vec<Vec<f32>> = (0..grid_h)
        .into_par_iter()
        .map_init(
            || Vec::with_capacity(block_size.saturating_mul(block_size)),
            |buf, by| {
                let mut row_out = Vec::with_capacity(grid_w);
                let y0 = by.saturating_mul(block_size);
                for bx in 0..grid_w {
                    buf.clear();
                    let x0 = bx.saturating_mul(block_size);
                    collect_window(hh, hh_slice, w, y0, x0, block_size, buf);
                    row_out.push(mad_sigma(buf));
                }
                row_out
            },
        )
        .collect();

    let mut flat = Vec::with_capacity(grid_h.saturating_mul(grid_w));
    for row in rows {
        flat.extend(row);
    }

    Array2::from_shape_vec((grid_h, grid_w), flat).unwrap_or_else(|_| Array2::zeros((0, 0)))
}

/// Copies a `block_size x block_size` window from `hh` into `buf` without panicking indexing.
fn collect_window(
    hh: &Array2<f32>,
    hh_slice: Option<&[f32]>,
    width: usize,
    y0: usize,
    x0: usize,
    block_size: usize,
    buf: &mut Vec<f32>,
) {
    if let Some(slice) = hh_slice {
        for dy in 0..block_size {
            let start = (y0.saturating_add(dy)).saturating_mul(width).saturating_add(x0);
            let end = start.saturating_add(block_size);
            if let Some(row_seg) = slice.get(start..end) {
                buf.extend_from_slice(row_seg);
            }
        }
    } else {
        for dy in 0..block_size {
            let y = y0.saturating_add(dy);
            for dx in 0..block_size {
                if let Some(&v) = hh.get((y, x0.saturating_add(dx))) {
                    buf.push(v);
                }
            }
        }
    }
}

/// Runs the standard Mahdian & Saic blind local noise inconsistency detector.
///
/// Uses non-overlapping `block_size x block_size` blocks in the `HH` subband (default `16`,
/// corresponding to `32x32` source pixels), computes the global median sigma, normalizes absolute
/// deviations to `[0, 255]`, and upscales back to the source image dimensions.
#[must_use]
pub fn analyze_noise_standard(luma: &GrayImage, block_size: usize) -> NoiseAnalysisResult {
    let (w, h) = luma.dimensions();
    let hh = haar_hh_subband(luma);
    let sigma_map = noise_variance_map(&hh, block_size);
    let (grid_h, grid_w) = sigma_map.dim();
    let total_blocks = grid_h.saturating_mul(grid_w);

    if total_blocks == 0 || w == 0 || h == 0 {
        return NoiseAnalysisResult {
            heatmap: GrayImage::from_pixel(w, h, Luma([0])),
            global_median_sigma: 0.0,
            max_deviation: 0.0,
            max_z_score: 0.0,
            z_score_map: Vec::new(),
            map_width: 0,
            map_height: 0,
            map_cell_px: 0,
            edge_overlap: 0.0,
            total_blocks: 0,
            masked_blocks: 0,
        };
    }

    let mut all_sigmas: Vec<f32> = sigma_map.iter().copied().collect();
    let global_median_sigma = median_in_place(&mut all_sigmas);

    let mut centered: Vec<f32> = sigma_map.iter().map(|&s| s - global_median_sigma).collect();
    let robust_scale = mad_sigma(&mut centered).max(MIN_NOISE_SCALE_FLOOR);

    let mut z_scores = Vec::with_capacity(total_blocks);
    let mut max_deviation = 0.0_f32;
    let mut max_z_score = 0.0_f32;
    for &sigma in &sigma_map {
        let dev = (sigma - global_median_sigma).abs();
        if dev > max_deviation {
            max_deviation = dev;
        }
        let z = dev / robust_scale;
        if z > max_z_score {
            max_z_score = z;
        }
        z_scores.push(z);
    }

    let norm_denom = max_z_score.max(MIN_ZSCORE_FLOOR);
    let z_score_map = normalize_grid(&z_scores, norm_denom);
    let src_block = block_size.saturating_mul(2).max(1);
    let heatmap = upscale_deviation_grid(&z_scores, grid_w, grid_h, norm_denom, src_block, w, h);
    let edge_map = compute_tile_edge_magnitude_map(luma, grid_w, grid_h, src_block);
    let edge_overlap = continuous_tanimoto(&edge_map, &z_score_map);

    NoiseAnalysisResult {
        heatmap,
        global_median_sigma,
        max_deviation,
        max_z_score,
        z_score_map,
        map_width: grid_w,
        map_height: grid_h,
        map_cell_px: src_block,
        edge_overlap,
        total_blocks,
        masked_blocks: 0,
    }
}

/// Runs the hardened Mahdian & Saic detector with saturation masking and overlapping windows.
///
/// - **Saturation Masking**: windows where strictly more than `max_clipped_fraction` (default
///   `0.05`, i.e. 5%) of source pixels are clipped (`0` or `255`) are excluded from the global
///   median baseline and assigned zero deviation.
/// - **Sliding Window Overlap**: steps by `stride` in the `HH` subband (default `4` over `16x16`
///   blocks, corresponding to `8px` steps in source space) and averages overlapping unmasked
///   window deviations per stride tile.
#[must_use]
pub fn analyze_noise_hardened(
    luma: &GrayImage,
    block_size: usize,
    stride: usize,
    max_clipped_fraction: f32,
) -> NoiseAnalysisResult {
    let (w, h) = luma.dimensions();
    let hh = haar_hh_subband(luma);
    let (sub_h, sub_w) = hh.dim();

    if block_size == 0 || sub_h < block_size || sub_w < block_size || w == 0 || h == 0 {
        return NoiseAnalysisResult {
            heatmap: GrayImage::from_pixel(w, h, Luma([0])),
            global_median_sigma: 0.0,
            max_deviation: 0.0,
            max_z_score: 0.0,
            z_score_map: Vec::new(),
            map_width: 0,
            map_height: 0,
            map_cell_px: 0,
            edge_overlap: 0.0,
            total_blocks: 0,
            masked_blocks: 0,
        };
    }

    let eff_stride = stride.clamp(1, block_size);
    let win_h = (sub_h.saturating_sub(block_size)) / eff_stride + 1;
    let win_w = (sub_w.saturating_sub(block_size)) / eff_stride + 1;
    let total_blocks = win_h.saturating_mul(win_w);

    // 2D summed-area table of clipped source pixels (0 or 255) for O(1) per-window clipping ratio.
    let clipped_sat = build_clipped_integral(luma);
    let sat_w = (w as usize).saturating_add(1);
    let src_block = block_size.saturating_mul(2);
    let src_window_pixels = src_block.saturating_mul(src_block) as f32;
    let max_clipped_limit = max_clipped_fraction.clamp(0.0, 1.0);
    let hh_slice = hh.as_slice();

    // Evaluate all sliding windows in parallel: Some(sigma) for unmasked, None for clipped.
    let window_rows: Vec<Vec<Option<f32>>> = (0..win_h)
        .into_par_iter()
        .map_init(
            || Vec::with_capacity(block_size.saturating_mul(block_size)),
            |buf, wy| {
                let mut row_out = Vec::with_capacity(win_w);
                let y0 = wy.saturating_mul(eff_stride);
                let sy0 = y0.saturating_mul(2);
                let sy1 = sy0.saturating_add(src_block);

                for wx in 0..win_w {
                    let x0 = wx.saturating_mul(eff_stride);
                    let sx0 = x0.saturating_mul(2);
                    let sx1 = sx0.saturating_add(src_block);

                    let clipped = query_integral_u32(&clipped_sat, sat_w, sx0, sy0, sx1, sy1);
                    if (clipped as f32) / src_window_pixels > max_clipped_limit {
                        row_out.push(None);
                    } else {
                        buf.clear();
                        collect_window(&hh, hh_slice, sub_w, y0, x0, block_size, buf);
                        row_out.push(Some(mad_sigma(buf)));
                    }
                }
                row_out
            },
        )
        .collect();

    let mut valid_sigmas = Vec::with_capacity(total_blocks);
    let mut masked_blocks = 0usize;
    for row in &window_rows {
        for &entry in row {
            if let Some(sigma) = entry {
                valid_sigmas.push(sigma);
            } else {
                masked_blocks = masked_blocks.saturating_add(1);
            }
        }
    }

    if valid_sigmas.is_empty() {
        return NoiseAnalysisResult {
            heatmap: GrayImage::from_pixel(w, h, Luma([0])),
            global_median_sigma: 0.0,
            max_deviation: 0.0,
            max_z_score: 0.0,
            z_score_map: Vec::new(),
            map_width: 0,
            map_height: 0,
            map_cell_px: 0,
            edge_overlap: 0.0,
            total_blocks,
            masked_blocks,
        };
    }

    let global_median_sigma = median_in_place(&mut valid_sigmas);
    let mut centered: Vec<f32> = valid_sigmas.iter().map(|&s| s - global_median_sigma).collect();
    let robust_scale = mad_sigma(&mut centered).max(MIN_NOISE_SCALE_FLOOR);

    // Accumulate overlapping unmasked window deviations onto a stride-resolution tile grid.
    let tiles_per_block = block_size.div_ceil(eff_stride);
    let tile_h = win_h.saturating_add(tiles_per_block).saturating_sub(1);
    let tile_w = win_w.saturating_add(tiles_per_block).saturating_sub(1);
    let tile_count = tile_h.saturating_mul(tile_w);

    let mut dev_sum = vec![0.0_f32; tile_count];
    let mut dev_cnt = vec![0_u32; tile_count];

    for (wy, row) in window_rows.iter().enumerate() {
        for (wx, &entry) in row.iter().enumerate() {
            let Some(sigma) = entry else {
                continue;
            };
            let dev = (sigma - global_median_sigma).abs();
            let ty_end = wy.saturating_add(tiles_per_block).min(tile_h);
            let tx_end = wx.saturating_add(tiles_per_block).min(tile_w);
            for ty in wy..ty_end {
                let row_base = ty.saturating_mul(tile_w);
                for tx in wx..tx_end {
                    let idx = row_base.saturating_add(tx);
                    if let (Some(sum_slot), Some(cnt_slot)) =
                        (dev_sum.get_mut(idx), dev_cnt.get_mut(idx))
                    {
                        *sum_slot += dev;
                        *cnt_slot = cnt_slot.saturating_add(1);
                    }
                }
            }
        }
    }

    let mut tile_z = Vec::with_capacity(tile_count);
    let mut max_deviation = 0.0_f32;
    let mut max_z_score = 0.0_f32;
    for (&sum, &cnt) in dev_sum.iter().zip(dev_cnt.iter()) {
        let avg = if cnt > 0 { sum / (cnt as f32) } else { 0.0 };
        if avg > max_deviation {
            max_deviation = avg;
        }
        let z = avg / robust_scale;
        if z > max_z_score {
            max_z_score = z;
        }
        tile_z.push(z);
    }

    let norm_denom = max_z_score.max(MIN_ZSCORE_FLOOR);
    let z_score_map = normalize_grid(&tile_z, norm_denom);
    let src_tile = eff_stride.saturating_mul(2).max(1);
    let heatmap = upscale_deviation_grid(&tile_z, tile_w, tile_h, norm_denom, src_tile, w, h);
    let edge_map = compute_tile_edge_magnitude_map(luma, tile_w, tile_h, src_tile);
    let edge_overlap = continuous_tanimoto(&edge_map, &z_score_map);

    NoiseAnalysisResult {
        heatmap,
        global_median_sigma,
        max_deviation,
        max_z_score,
        z_score_map,
        map_width: tile_w,
        map_height: tile_h,
        map_cell_px: src_tile,
        edge_overlap,
        total_blocks,
        masked_blocks,
    }
}

/// Normalizes a deviation grid against `max_deviation` into `[0, 255]` and upscales each grid cell
/// to `cell_px x cell_px` source pixels, clamping trailing edge pixels to the last valid cell.
fn upscale_deviation_grid(
    deviations: &[f32],
    grid_w: usize,
    grid_h: usize,
    max_deviation: f32,
    cell_px: usize,
    out_w: u32,
    out_h: u32,
) -> GrayImage {
    let width = out_w as usize;
    let height = out_h as usize;
    if width == 0 || height == 0 || grid_w == 0 || grid_h == 0 || max_deviation <= DEVIATION_EPSILON
    {
        return GrayImage::from_pixel(out_w, out_h, Luma([0]));
    }

    let scale = 255.0_f32 / max_deviation;
    let normalized: Vec<u8> = deviations
        .iter()
        .map(|&d| {
            let scaled = (d * scale).round();
            if scaled.is_finite() { scaled.clamp(0.0, 255.0) as u8 } else { 0 }
        })
        .collect();

    let max_gx = grid_w.saturating_sub(1);
    let max_gy = grid_h.saturating_sub(1);
    let mut pixels = vec![0_u8; height.saturating_mul(width)];

    pixels.par_chunks_exact_mut(width).enumerate().for_each(|(y, row)| {
        let gy = (y / cell_px).min(max_gy);
        let grid_row_base = gy.saturating_mul(grid_w);
        for (x, px) in row.iter_mut().enumerate() {
            let gx = (x / cell_px).min(max_gx);
            if let Some(&val) = normalized.get(grid_row_base.saturating_add(gx)) {
                *px = val;
            }
        }
    });

    GrayImage::from_raw(out_w, out_h, pixels)
        .unwrap_or_else(|| GrayImage::from_pixel(out_w, out_h, Luma([0])))
}

/// Builds a `(h + 1) x (w + 1)` integral image counting pixels clipped to `0` or `255`.
fn build_clipped_integral(luma: &GrayImage) -> Vec<u32> {
    let (w, h) = luma.dimensions();
    let width = w as usize;
    let height = h as usize;
    let sat_w = width.saturating_add(1);
    let mut sat = vec![0_u32; height.saturating_add(1).saturating_mul(sat_w)];
    let raw = luma.as_raw();

    for (y, src_row) in raw.chunks_exact(width).enumerate() {
        let prev_base = y.saturating_mul(sat_w);
        let curr_base = (y.saturating_add(1)).saturating_mul(sat_w);
        let mut row_acc = 0_u32;
        for (x, &px) in src_row.iter().enumerate() {
            if px == 0 || px == u8::MAX {
                row_acc = row_acc.saturating_add(1);
            }
            let above =
                sat.get(prev_base.saturating_add(x).saturating_add(1)).copied().unwrap_or(0);
            if let Some(slot) = sat.get_mut(curr_base.saturating_add(x).saturating_add(1)) {
                *slot = above.saturating_add(row_acc);
            }
        }
    }

    sat
}

/// Queries the sum inside `[x0, x1) x [y0, y1)` from a `(h + 1) x (w + 1)` `u32` integral image.
#[inline]
fn query_integral_u32(
    sat: &[u32],
    sat_w: usize,
    x0: usize,
    y0: usize,
    x1: usize,
    y1: usize,
) -> u32 {
    let br = sat.get(y1.saturating_mul(sat_w).saturating_add(x1)).copied().unwrap_or(0);
    let tr = sat.get(y0.saturating_mul(sat_w).saturating_add(x1)).copied().unwrap_or(0);
    let bl = sat.get(y1.saturating_mul(sat_w).saturating_add(x0)).copied().unwrap_or(0);
    let tl = sat.get(y0.saturating_mul(sat_w).saturating_add(x0)).copied().unwrap_or(0);
    br.saturating_add(tl).saturating_sub(tr).saturating_sub(bl)
}

// ============================================================================
// Clone Patch Detection (Copy-Move Forgery Detector)
// ============================================================================

/// Configuration for copy-move clone patch detection.
#[derive(Debug, Clone, Copy)]
pub struct CloneDetectionConfig {
    /// Longest side in pixels for the analysis working buffer (larger images are area-downscaled).
    pub max_work_side: u32,
    /// Patch side length in pixels at working resolution (must be even and `>= 8`).
    pub block_size: usize,
    /// Sampling stride in pixels at working resolution (`1` avoids odd-offset phase misses).
    pub stride: usize,
    /// Minimum local luminance standard deviation to consider a patch textured (rejects flat sky).
    pub min_std_dev: f32,
    /// Minimum mean gradient required on EACH axis (`|gx|` and `|gy|`) to reject smooth skies
    /// and 1D straight edges such as horizons.
    pub min_axis_gradient: f32,
    /// Minimum fraction of pixels in a patch with local gradient `|gx| + |gy| >= 4` (rejects
    /// mostly-flat patches that only graze an edge).
    pub min_active_fraction: f32,
    /// Maximum fraction of clipped (`0` or `255`) pixels allowed inside a candidate patch.
    pub max_clipped_fraction: f32,
    /// Minimum Euclidean distance (in working pixels) between matched patches.
    pub min_spatial_distance: f32,
    /// Maximum L1 distance between quantized 16-element low-frequency DCT descriptors.
    pub max_feature_l1: i32,
    /// Maximum direct patch mean absolute pixel difference (`0..255`) during verification.
    pub max_pixel_mad: f32,
    /// Minimum number of verified matching blocks sharing a shift vector to form a clone cluster.
    pub min_cluster_blocks: usize,
    /// When `true`, extract contrast-normalized DCT descriptors from À Trous mid-scale layers
    /// (`w_1 + w_2`) and verify candidates using Normalized Cross-Correlation (NCC) so clones that
    /// were relit, brightened/darkened, or contrast-adjusted still match.
    pub illumination_invariant: bool,
    /// Minimum Pearson Normalized Cross-Correlation required during illumination-invariant
    /// verification (`0.0..=1.0`).
    pub min_ncc: f32,
}

impl Default for CloneDetectionConfig {
    fn default() -> Self {
        Self {
            max_work_side: 640,
            block_size: 16,
            stride: 1,
            min_std_dev: 6.0,
            min_axis_gradient: 2.5,
            min_active_fraction: 0.50,
            max_clipped_fraction: 0.20,
            min_spatial_distance: 24.0,
            max_feature_l1: 16,
            max_pixel_mad: 7.0,
            min_cluster_blocks: 24,
            illumination_invariant: false,
            min_ncc: 0.88,
        }
    }
}

/// Summary of one detected copy-move shift cluster (source and destination share the same ID).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CloneCluster {
    /// 1-based label written into `CloneDetectionResult::label_mask`.
    pub id: u8,
    /// Horizontal displacement between cloned patches in source image pixels.
    pub shift_dx: i32,
    /// Vertical displacement between cloned patches in source image pixels.
    pub shift_dy: i32,
    /// Number of verified matching block pairs supporting this displacement.
    pub matched_blocks: usize,
}

/// Output of the copy-move clone patch detector.
#[derive(Debug, Clone)]
pub struct CloneDetectionResult {
    /// Width of `label_mask` (matches source image width).
    pub width: u32,
    /// Height of `label_mask` (matches source image height).
    pub height: u32,
    /// Per-pixel cluster ID at source resolution: `0` = unflagged, `1..=clusters.len()` = cluster.
    pub label_mask: Vec<u8>,
    /// Detected clone clusters ordered from largest to smallest.
    pub clusters: Vec<CloneCluster>,
    /// Fraction of source pixels belonging to any detected clone cluster (`0.0..=1.0`).
    pub affected_ratio: f32,
    /// Number of candidate blocks that passed flat-region / sky texture filtering.
    pub textured_blocks: usize,
    /// Total number of sampled candidate blocks before filtering.
    pub total_blocks: usize,
}

/// Quantized low-frequency 2D DCT descriptor for one textured block.
#[derive(Debug, Clone, Copy)]
struct BlockDescriptor {
    /// Zigzag-ordered quantized 4x4 low-frequency DCT coefficients.
    key: [i16; 16],
    x: u16,
    y: u16,
}

/// Verified copy-move block pair at working resolution.
#[derive(Debug, Clone, Copy)]
struct VerifiedPair {
    x1: u16,
    y1: u16,
    x2: u16,
    y2: u16,
    dx: i32,
    dy: i32,
}

/// Number of lexicographically adjacent descriptors checked per block.
const LEX_SEARCH_WINDOW: usize = 20;

/// Shift-vector quantization bin width in working pixels for clustering.
const SHIFT_BIN: i32 = 2;

/// Maximum distinct clone clusters emitted (keeps cluster IDs within `u8` and visual palette clear).
const MAX_CLONE_CLUSTERS: usize = 32;

/// Zigzag indices mapping `(u, v)` in `0..4 x 0..4` to 1D key order (lowest frequency first).
const ZIGZAG_4X4: [(usize, usize); 16] = [
    (0, 0),
    (0, 1),
    (1, 0),
    (2, 0),
    (1, 1),
    (0, 2),
    (0, 3),
    (1, 2),
    (2, 1),
    (3, 0),
    (3, 1),
    (2, 2),
    (1, 3),
    (2, 3),
    (3, 2),
    (3, 3),
];

/// Precomputed 4x8 orthogonal DCT-II basis rows for frequencies `k = 0..4` over `n = 0..8`.
fn dct4x8_basis() -> [[f32; 8]; 4] {
    let mut basis = [[0.0_f32; 8]; 4];
    for (k, row) in basis.iter_mut().enumerate() {
        let alpha = if k == 0 { (1.0_f32 / 8.0_f32).sqrt() } else { (2.0_f32 / 8.0_f32).sqrt() };
        for (n, slot) in row.iter_mut().enumerate() {
            let angle = std::f32::consts::PI * ((2 * n + 1) as f32) * (k as f32) / 16.0;
            *slot = alpha * angle.cos();
        }
    }
    basis
}

/// Detects copied/cloned patches in an 8-bit grayscale luminance image while ignoring flat regions.
///
/// Flat regions and smooth gradients (such as clear skies or blank walls) are rejected via local
/// variance, gradient energy, and saturation integral checks before descriptor extraction.
#[must_use]
pub fn analyze_clone_patches(
    luma: &GrayImage,
    config: CloneDetectionConfig,
) -> CloneDetectionResult {
    let (src_w, src_h) = luma.dimensions();
    let src_len = (src_w as usize).saturating_mul(src_h as usize);
    let block_size = config.block_size.max(8);
    let stride = config.stride.max(1);

    if src_w == 0 || src_h == 0 || src_len == 0 {
        return empty_clone_result(src_w, src_h);
    }

    // Area-downscale large images to keep block count bounded while preserving textures.
    let (work_img, scale_x, scale_y) = prepare_working_luma(luma, config.max_work_side.max(64));
    let (ww_u32, wh_u32) = work_img.dimensions();
    let ww = ww_u32 as usize;
    let wh = wh_u32 as usize;

    if ww < block_size.saturating_mul(2) || wh < block_size.saturating_mul(2) {
        return empty_clone_result(src_w, src_h);
    }

    let stats = BlockIntegralStats::build(&work_img);
    let stats_ref = &stats;
    let basis = dct4x8_basis();
    let basis_ref = &basis;
    let raw = work_img.as_raw();
    let mid_band =
        if config.illumination_invariant { Some(extract_atrous_mid_band(&work_img)) } else { None };
    let mid_band_ref = mid_band.as_deref();

    let ys: Vec<usize> = (0..=wh.saturating_sub(block_size)).step_by(stride).collect();
    let xs: Vec<usize> = (0..=ww.saturating_sub(block_size)).step_by(stride).collect();
    let total_blocks = ys.len().saturating_mul(xs.len());
    let min_var = config.min_std_dev * config.min_std_dev;
    let max_clip = config.max_clipped_fraction.clamp(0.0, 1.0);
    let min_active = config.min_active_fraction.clamp(0.0, 1.0);

    // Extract quantized DCT descriptors only for textured, non-flat, non-saturated patches.
    let mut descriptors: Vec<BlockDescriptor> = ys
        .par_iter()
        .flat_map_iter(|&y| {
            xs.iter().filter_map(move |&x| {
                if !stats_ref.is_textured_block(
                    x,
                    y,
                    block_size,
                    min_var,
                    config.min_axis_gradient,
                    min_active,
                    max_clip,
                ) {
                    return None;
                }
                let key = if let Some(band) = mid_band_ref {
                    compute_block_dct_key_normalized(band, ww, x, y, block_size, basis_ref)?
                } else {
                    compute_block_dct_key(raw, ww, x, y, block_size, basis_ref)
                };
                let (Ok(xu), Ok(yu)) = (u16::try_from(x), u16::try_from(y)) else {
                    return None;
                };
                Some(BlockDescriptor { key, x: xu, y: yu })
            })
        })
        .collect();

    let textured_blocks = descriptors.len();
    if textured_blocks < 2 {
        return CloneDetectionResult {
            width: src_w,
            height: src_h,
            label_mask: vec![0; src_len],
            clusters: Vec::new(),
            affected_ratio: 0.0,
            textured_blocks,
            total_blocks,
        };
    }

    descriptors.par_sort_unstable_by(|a, b| a.key.cmp(&b.key));

    let min_dist_sq = config.min_spatial_distance * config.min_spatial_distance;
    let max_l1 = config.max_feature_l1;
    let max_mad = config.max_pixel_mad;
    let min_ncc = config.min_ncc.clamp(0.5, 0.999);

    // Scan lexicographic neighbors in parallel and verify candidates directly in pixel space.
    let verified_pairs: Vec<VerifiedPair> = (0..descriptors.len())
        .into_par_iter()
        .flat_map_iter(|i| {
            let desc_slice = &descriptors;
            let a = desc_slice.get(i).copied();
            let end = i.saturating_add(1).saturating_add(LEX_SEARCH_WINDOW).min(desc_slice.len());
            let mut local = Vec::new();
            let Some(a) = a else {
                return local;
            };
            for j in i.saturating_add(1)..end {
                let Some(&b) = desc_slice.get(j) else {
                    break;
                };
                if (i32::from(b.key[0]) - i32::from(a.key[0])).abs() > max_l1 {
                    break;
                }
                if key_l1_distance(&a.key, &b.key) > max_l1 {
                    continue;
                }
                let dx_raw = i32::from(b.x) - i32::from(a.x);
                let dy_raw = i32::from(b.y) - i32::from(a.y);
                let dist_sq = (dx_raw as f32) * (dx_raw as f32) + (dy_raw as f32) * (dy_raw as f32);
                if dist_sq < min_dist_sq {
                    continue;
                }

                // Direct verification with +/-1px refinement to handle sub-pixel shifts from
                // downscaling large images.
                let matched_pos = if let Some(band) = mid_band_ref {
                    verify_patch_match_ncc(
                        band,
                        ww,
                        wh,
                        usize::from(a.x),
                        usize::from(a.y),
                        usize::from(b.x),
                        usize::from(b.y),
                        block_size,
                        min_ncc,
                    )
                } else {
                    verify_patch_match(
                        raw,
                        ww,
                        wh,
                        usize::from(a.x),
                        usize::from(a.y),
                        usize::from(b.x),
                        usize::from(b.y),
                        block_size,
                        max_mad,
                    )
                };

                if let Some((rx2, ry2)) = matched_pos {
                    let (p1x, p1y, p2x, p2y, cdx, cdy) = canonicalize_pair(
                        a.x,
                        a.y,
                        u16::try_from(rx2).unwrap_or(b.x),
                        u16::try_from(ry2).unwrap_or(b.y),
                    );
                    local.push(VerifiedPair {
                        x1: p1x,
                        y1: p1y,
                        x2: p2x,
                        y2: p2y,
                        dx: cdx,
                        dy: cdy,
                    });
                }
            }
            local
        })
        .collect();

    if verified_pairs.len() < config.min_cluster_blocks {
        return CloneDetectionResult {
            width: src_w,
            height: src_h,
            label_mask: vec![0; src_len],
            clusters: Vec::new(),
            affected_ratio: 0.0,
            textured_blocks,
            total_blocks,
        };
    }

    // Group verified pairs into quantized shift-vector bins.
    let mut bins: HashMap<(i32, i32), Vec<usize>> = HashMap::new();
    for (idx, pair) in verified_pairs.iter().enumerate() {
        let bin = (pair.dx.div_euclid(SHIFT_BIN), pair.dy.div_euclid(SHIFT_BIN));
        bins.entry(bin).or_default().push(idx);
    }

    // Rank bins by local 3x3 neighborhood support and greedily extract non-overlapping clusters.
    let mut candidate_bins: Vec<((i32, i32), usize)> = bins
        .keys()
        .map(|&(bx, by)| {
            let mut support = 0usize;
            for oy in -1..=1 {
                for ox in -1..=1 {
                    if let Some(list) = bins.get(&(bx.saturating_add(ox), by.saturating_add(oy))) {
                        support = support.saturating_add(list.len());
                    }
                }
            }
            ((bx, by), support)
        })
        .filter(|&(_, support)| support >= config.min_cluster_blocks)
        .collect();

    candidate_bins.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

    let mut consumed_bins = std::collections::HashSet::new();
    let mut clusters = Vec::new();
    let mut work_mask = vec![0_u8; wh.saturating_mul(ww)];

    for ((bx, by), _) in candidate_bins {
        if clusters.len() >= MAX_CLONE_CLUSTERS {
            break;
        }
        if consumed_bins.contains(&(bx, by)) {
            continue;
        }

        let mut cluster_indices = Vec::new();
        for oy in -1..=1 {
            for ox in -1..=1 {
                let nb = (bx.saturating_add(ox), by.saturating_add(oy));
                if !consumed_bins.contains(&nb)
                    && let Some(list) = bins.get(&nb)
                {
                    cluster_indices.extend_from_slice(list);
                }
            }
        }

        if cluster_indices.len() < config.min_cluster_blocks {
            continue;
        }

        for oy in -1..=1 {
            for ox in -1..=1 {
                consumed_bins.insert((bx.saturating_add(ox), by.saturating_add(oy)));
            }
        }

        let Ok(cluster_id) = u8::try_from(clusters.len().saturating_add(1)) else {
            break;
        };

        let mut sum_dx = 0_i64;
        let mut sum_dy = 0_i64;
        for &pair_idx in &cluster_indices {
            if let Some(pair) = verified_pairs.get(pair_idx) {
                sum_dx = sum_dx.saturating_add(i64::from(pair.dx));
                sum_dy = sum_dy.saturating_add(i64::from(pair.dy));
                paint_block(
                    &mut work_mask,
                    ww,
                    wh,
                    usize::from(pair.x1),
                    usize::from(pair.y1),
                    block_size,
                    cluster_id,
                );
                paint_block(
                    &mut work_mask,
                    ww,
                    wh,
                    usize::from(pair.x2),
                    usize::from(pair.y2),
                    block_size,
                    cluster_id,
                );
            }
        }

        let count_i64 = cluster_indices.len() as i64;
        let mean_dx = (sum_dx as f32 / count_i64 as f32) * scale_x;
        let mean_dy = (sum_dy as f32 / count_i64 as f32) * scale_y;
        clusters.push(CloneCluster {
            id: cluster_id,
            shift_dx: mean_dx.round() as i32,
            shift_dy: mean_dy.round() as i32,
            matched_blocks: cluster_indices.len(),
        });
    }

    let label_mask = upscale_label_mask(&work_mask, ww, wh, src_w as usize, src_h as usize);
    let flagged_pixels = label_mask.iter().filter(|&&v| v != 0).count();
    let affected_ratio = if src_len > 0 { (flagged_pixels as f32) / (src_len as f32) } else { 0.0 };

    CloneDetectionResult {
        width: src_w,
        height: src_h,
        label_mask,
        clusters,
        affected_ratio,
        textured_blocks,
        total_blocks,
    }
}

fn empty_clone_result(width: u32, height: u32) -> CloneDetectionResult {
    CloneDetectionResult {
        width,
        height,
        label_mask: vec![0; (width as usize).saturating_mul(height as usize)],
        clusters: Vec::new(),
        affected_ratio: 0.0,
        textured_blocks: 0,
        total_blocks: 0,
    }
}

/// Area-downscales `luma` if its longest side exceeds `max_side`; returns `(working, scale_x, scale_y)`.
fn prepare_working_luma(luma: &GrayImage, max_side: u32) -> (GrayImage, f32, f32) {
    let (w, h) = luma.dimensions();
    let longest = w.max(h);
    if longest <= max_side {
        return (luma.clone(), 1.0, 1.0);
    }

    let ratio = (max_side as f32) / (longest as f32);
    let new_w = ((w as f32) * ratio).round().clamp(1.0, max_side as f32) as u32;
    let new_h = ((h as f32) * ratio).round().clamp(1.0, max_side as f32) as u32;

    let src_w = w as usize;
    let src_h = h as usize;
    let dst_w = new_w as usize;
    let dst_h = new_h as usize;
    let raw = luma.as_raw();
    let mut out = vec![0_u8; dst_h.saturating_mul(dst_w)];

    out.par_chunks_exact_mut(dst_w).enumerate().for_each(|(dy, out_row)| {
        let y0 = (dy.saturating_mul(src_h)) / dst_h;
        let y1 = ((dy.saturating_add(1)).saturating_mul(src_h) / dst_h)
            .max(y0.saturating_add(1))
            .min(src_h);
        for (dx, slot) in out_row.iter_mut().enumerate() {
            let x0 = (dx.saturating_mul(src_w)) / dst_w;
            let x1 = ((dx.saturating_add(1)).saturating_mul(src_w) / dst_w)
                .max(x0.saturating_add(1))
                .min(src_w);
            let mut sum = 0_u32;
            let mut cnt = 0_u32;
            for sy in y0..y1 {
                let row_start = sy.saturating_mul(src_w);
                if let Some(seg) =
                    raw.get(row_start.saturating_add(x0)..row_start.saturating_add(x1))
                {
                    for &px in seg {
                        sum = sum.saturating_add(u32::from(px));
                        cnt = cnt.saturating_add(1);
                    }
                }
            }
            *slot = sum.checked_div(cnt).unwrap_or(0).min(255) as u8;
        }
    });

    let work = GrayImage::from_raw(new_w, new_h, out).unwrap_or_else(|| luma.clone());
    (work, (w as f32) / (new_w as f32), (h as f32) / (new_h as f32))
}

/// Integral images used to evaluate block variance, directional gradients, active texture
/// coverage, and saturation in O(1).
struct BlockIntegralStats {
    sat_w: usize,
    sum_i: Vec<u64>,
    sum_i2: Vec<u64>,
    sum_gx: Vec<u64>,
    sum_gy: Vec<u64>,
    sum_active: Vec<u32>,
    sum_clip: Vec<u32>,
}

impl BlockIntegralStats {
    fn build(luma: &GrayImage) -> Self {
        let (w_u32, h_u32) = luma.dimensions();
        let w = w_u32 as usize;
        let h = h_u32 as usize;
        let sat_w = w.saturating_add(1);
        let len = h.saturating_add(1).saturating_mul(sat_w);

        let mut sum_i = vec![0_u64; len];
        let mut sum_i2 = vec![0_u64; len];
        let mut sum_gx = vec![0_u64; len];
        let mut sum_gy = vec![0_u64; len];
        let mut sum_active = vec![0_u32; len];
        let mut sum_clip = vec![0_u32; len];
        let raw = luma.as_raw();

        for y in 0..h {
            let prev_base = y.saturating_mul(sat_w);
            let curr_base = (y.saturating_add(1)).saturating_mul(sat_w);
            let row_start = y.saturating_mul(w);
            let next_row_start = (y.saturating_add(1)).min(h.saturating_sub(1)).saturating_mul(w);

            let mut acc_i = 0_u64;
            let mut acc_i2 = 0_u64;
            let mut acc_gx = 0_u64;
            let mut acc_gy = 0_u64;
            let mut acc_act = 0_u32;
            let mut acc_c = 0_u32;

            for x in 0..w {
                let p = raw.get(row_start.saturating_add(x)).copied().unwrap_or(0);
                let pr = raw
                    .get(row_start.saturating_add(x.saturating_add(1).min(w.saturating_sub(1))))
                    .copied()
                    .unwrap_or(p);
                let pd = raw.get(next_row_start.saturating_add(x)).copied().unwrap_or(p);

                let p_u64 = u64::from(p);
                let gx = p.abs_diff(pr);
                let gy = p.abs_diff(pd);

                acc_i = acc_i.saturating_add(p_u64);
                acc_i2 = acc_i2.saturating_add(p_u64.saturating_mul(p_u64));
                acc_gx = acc_gx.saturating_add(u64::from(gx));
                acc_gy = acc_gy.saturating_add(u64::from(gy));
                if u16::from(gx).saturating_add(u16::from(gy)) >= 4 {
                    acc_act = acc_act.saturating_add(1);
                }
                if p == 0 || p == u8::MAX {
                    acc_c = acc_c.saturating_add(1);
                }

                let dst = curr_base.saturating_add(x).saturating_add(1);
                let up = prev_base.saturating_add(x).saturating_add(1);

                let up_i = sum_i.get(up).copied().unwrap_or(0);
                let up_i2 = sum_i2.get(up).copied().unwrap_or(0);
                let up_gx = sum_gx.get(up).copied().unwrap_or(0);
                let up_gy = sum_gy.get(up).copied().unwrap_or(0);
                let up_act = sum_active.get(up).copied().unwrap_or(0);
                let up_c = sum_clip.get(up).copied().unwrap_or(0);

                if let Some(s) = sum_i.get_mut(dst) {
                    *s = up_i.saturating_add(acc_i);
                }
                if let Some(s) = sum_i2.get_mut(dst) {
                    *s = up_i2.saturating_add(acc_i2);
                }
                if let Some(s) = sum_gx.get_mut(dst) {
                    *s = up_gx.saturating_add(acc_gx);
                }
                if let Some(s) = sum_gy.get_mut(dst) {
                    *s = up_gy.saturating_add(acc_gy);
                }
                if let Some(s) = sum_active.get_mut(dst) {
                    *s = up_act.saturating_add(acc_act);
                }
                if let Some(s) = sum_clip.get_mut(dst) {
                    *s = up_c.saturating_add(acc_c);
                }
            }
        }

        Self { sat_w, sum_i, sum_i2, sum_gx, sum_gy, sum_active, sum_clip }
    }

    #[inline]
    #[allow(clippy::too_many_arguments)]
    fn is_textured_block(
        &self,
        x0: usize,
        y0: usize,
        block_size: usize,
        min_var: f32,
        min_axis_grad: f32,
        min_active_fraction: f32,
        max_clip_fraction: f32,
    ) -> bool {
        let x1 = x0.saturating_add(block_size);
        let y1 = y0.saturating_add(block_size);
        let area = block_size.saturating_mul(block_size) as f32;

        let clip = query_integral_u32(&self.sum_clip, self.sat_w, x0, y0, x1, y1);
        if (clip as f32) / area > max_clip_fraction {
            return false;
        }

        let active = query_integral_u32(&self.sum_active, self.sat_w, x0, y0, x1, y1);
        if (active as f32) / area < min_active_fraction {
            return false;
        }

        let s_gx = query_integral_u64(&self.sum_gx, self.sat_w, x0, y0, x1, y1);
        if (s_gx as f32) / area < min_axis_grad {
            return false;
        }

        let s_gy = query_integral_u64(&self.sum_gy, self.sat_w, x0, y0, x1, y1);
        if (s_gy as f32) / area < min_axis_grad {
            return false;
        }

        let s_i = query_integral_u64(&self.sum_i, self.sat_w, x0, y0, x1, y1) as f64;
        let s_i2 = query_integral_u64(&self.sum_i2, self.sat_w, x0, y0, x1, y1) as f64;
        let area_f64 = f64::from(area);
        let mean = s_i / area_f64;
        let var = (s_i2 / area_f64) - mean * mean;
        var >= f64::from(min_var)
    }
}

#[inline]
fn query_integral_u64(
    sat: &[u64],
    sat_w: usize,
    x0: usize,
    y0: usize,
    x1: usize,
    y1: usize,
) -> u64 {
    let br = sat.get(y1.saturating_mul(sat_w).saturating_add(x1)).copied().unwrap_or(0);
    let tr = sat.get(y0.saturating_mul(sat_w).saturating_add(x1)).copied().unwrap_or(0);
    let bl = sat.get(y1.saturating_mul(sat_w).saturating_add(x0)).copied().unwrap_or(0);
    let tl = sat.get(y0.saturating_mul(sat_w).saturating_add(x0)).copied().unwrap_or(0);
    br.saturating_add(tl).saturating_sub(tr).saturating_sub(bl)
}

/// Computes the quantized 16-coefficient low-frequency 2D DCT descriptor of a `block_size^2` patch.
///
/// The patch is first box-reduced onto an `8x8` grid so the descriptor is robust to mild
/// recompression and 1-pixel sub-stride shifts.
fn compute_block_dct_key(
    raw: &[u8],
    width: usize,
    x0: usize,
    y0: usize,
    block_size: usize,
    basis: &[[f32; 8]; 4],
) -> [i16; 16] {
    let cell = (block_size / 8).max(1);
    let inv_cell_area = 1.0_f32 / ((cell.saturating_mul(cell)) as f32);

    // 1. Reduce block_size x block_size -> 8x8 averaged patch.
    let mut patch8 = [[0.0_f32; 8]; 8];
    for (by, patch_row) in patch8.iter_mut().enumerate() {
        let py0 = y0.saturating_add(by.saturating_mul(cell));
        for (bx, slot) in patch_row.iter_mut().enumerate() {
            let px0 = x0.saturating_add(bx.saturating_mul(cell));
            let mut sum = 0.0_f32;
            for dy in 0..cell {
                let row_off = py0.saturating_add(dy).saturating_mul(width).saturating_add(px0);
                if let Some(seg) = raw.get(row_off..row_off.saturating_add(cell)) {
                    for &p in seg {
                        sum += f32::from(p);
                    }
                }
            }
            *slot = sum * inv_cell_area;
        }
    }

    // 2. Separable 1D DCT along rows (keep first 4 horizontal frequencies).
    let mut tmp = [[0.0_f32; 4]; 8];
    for (r, (p_row, t_row)) in patch8.iter().zip(tmp.iter_mut()).enumerate() {
        let _ = r;
        for (u, t_slot) in t_row.iter_mut().enumerate() {
            if let Some(b_row) = basis.get(u) {
                let mut acc = 0.0_f32;
                for (&val, &coeff) in p_row.iter().zip(b_row.iter()) {
                    acc += val * coeff;
                }
                *t_slot = acc;
            }
        }
    }

    // 3. Separable 1D DCT along columns (keep first 4 vertical frequencies).
    let mut dct4 = [[0.0_f32; 4]; 4];
    for (v, d_row) in dct4.iter_mut().enumerate() {
        if let Some(b_row) = basis.get(v) {
            for (u, d_slot) in d_row.iter_mut().enumerate() {
                let mut acc = 0.0_f32;
                for (r, &coeff) in b_row.iter().enumerate() {
                    if let Some(val) = tmp.get(r).and_then(|tr| tr.get(u)) {
                        acc += *val * coeff;
                    }
                }
                *d_slot = acc;
            }
        }
    }

    // 4. Quantize in zigzag order: DC with step 4.0, AC with step 3.0.
    let mut key = [0_i16; 16];
    for (idx, &(v, u)) in ZIGZAG_4X4.iter().enumerate() {
        let coeff = dct4.get(v).and_then(|row| row.get(u)).copied().unwrap_or(0.0);
        let q = if idx == 0 { 4.0_f32 } else { 3.0_f32 };
        let quant = (coeff / q).round();
        let val = if quant.is_finite() {
            quant.clamp(f32::from(i16::MIN), f32::from(i16::MAX)) as i16
        } else {
            0
        };
        if let Some(slot) = key.get_mut(idx) {
            *slot = val;
        }
    }
    key
}

#[inline]
fn key_l1_distance(a: &[i16; 16], b: &[i16; 16]) -> i32 {
    a.iter().zip(b.iter()).map(|(&x, &y)| (i32::from(x) - i32::from(y)).abs()).sum()
}

/// Directly verifies two candidate patches in pixel space, checking exact alignment first
/// and then `+/-1px` neighbors to absorb sub-pixel shift from area downscaling.
#[allow(clippy::too_many_arguments)]
fn verify_patch_match(
    raw: &[u8],
    width: usize,
    height: usize,
    x1: usize,
    y1: usize,
    x2: usize,
    y2: usize,
    block_size: usize,
    max_mad: f32,
) -> Option<(usize, usize)> {
    let max_total_diff = (max_mad * (block_size.saturating_mul(block_size) as f32)) as u32;

    if patch_abs_diff(raw, width, x1, y1, x2, y2, block_size, max_total_diff) <= max_total_diff {
        return Some((x2, y2));
    }

    let max_x = width.saturating_sub(block_size);
    let max_y = height.saturating_sub(block_size);
    let mut best_diff = max_total_diff.saturating_add(1);
    let mut best_pos = None;

    for oy in -1_isize..=1 {
        for ox in -1_isize..=1 {
            if ox == 0 && oy == 0 {
                continue;
            }
            let Some(nx) = x2.checked_add_signed(ox) else {
                continue;
            };
            let Some(ny) = y2.checked_add_signed(oy) else {
                continue;
            };
            if nx > max_x || ny > max_y {
                continue;
            }
            let diff = patch_abs_diff(raw, width, x1, y1, nx, ny, block_size, best_diff);
            if diff < best_diff {
                best_diff = diff;
                best_pos = Some((nx, ny));
            }
        }
    }

    if best_diff <= max_total_diff { best_pos } else { None }
}

/// Computes sum of absolute pixel differences between two `block_size x block_size` patches,
/// returning `limit + 1` early if total difference exceeds `limit` or if any of the four
/// quadrants exceeds `1.4x` the per-quadrant budget (preventing half-flat/half-different
/// horizon blocks from diluting their mismatch over flat sky pixels).
#[inline]
#[allow(clippy::too_many_arguments)]
fn patch_abs_diff(
    raw: &[u8],
    width: usize,
    x1: usize,
    y1: usize,
    x2: usize,
    y2: usize,
    block_size: usize,
    limit: u32,
) -> u32 {
    let half = block_size / 2;
    let quad_limit = ((f64::from(limit) * 0.25) * 1.4).ceil() as u32;
    let mut total = 0_u32;
    let mut quad_diff = [0_u32; 4];

    for dy in 0..block_size {
        let off1 = y1.saturating_add(dy).saturating_mul(width).saturating_add(x1);
        let off2 = y2.saturating_add(dy).saturating_mul(width).saturating_add(x2);
        let (Some(r1), Some(r2)) = (
            raw.get(off1..off1.saturating_add(block_size)),
            raw.get(off2..off2.saturating_add(block_size)),
        ) else {
            return limit.saturating_add(1);
        };
        let (Some((r1_l, r1_r)), Some((r2_l, r2_r))) =
            (r1.split_at_checked(half), r2.split_at_checked(half))
        else {
            return limit.saturating_add(1);
        };

        let left_sum: u32 =
            r1_l.iter().zip(r2_l.iter()).map(|(&a, &b)| u32::from(a.abs_diff(b))).sum();
        let right_sum: u32 =
            r1_r.iter().zip(r2_r.iter()).map(|(&a, &b)| u32::from(a.abs_diff(b))).sum();

        let q_row = usize::from(dy >= half).saturating_mul(2);
        if let Some(ql) = quad_diff.get_mut(q_row) {
            *ql = ql.saturating_add(left_sum);
            if *ql > quad_limit {
                return limit.saturating_add(1);
            }
        }
        if let Some(qr) = quad_diff.get_mut(q_row.saturating_add(1)) {
            *qr = qr.saturating_add(right_sum);
            if *qr > quad_limit {
                return limit.saturating_add(1);
            }
        }

        total = total.saturating_add(left_sum).saturating_add(right_sum);
        if total > limit {
            return total;
        }
    }
    total
}

/// Orders a matched block pair canonically so `(dx, dy)` always points into the positive half-plane.
#[inline]
fn canonicalize_pair(x1: u16, y1: u16, x2: u16, y2: u16) -> (u16, u16, u16, u16, i32, i32) {
    let dx = i32::from(x2) - i32::from(x1);
    let dy = i32::from(y2) - i32::from(y1);
    if dx > 0 || (dx == 0 && dy > 0) {
        (x1, y1, x2, y2, dx, dy)
    } else {
        (x2, y2, x1, y1, -dx, -dy)
    }
}

fn paint_block(
    mask: &mut [u8],
    width: usize,
    height: usize,
    x0: usize,
    y0: usize,
    block_size: usize,
    label: u8,
) {
    let y_end = y0.saturating_add(block_size).min(height);
    let x_end = x0.saturating_add(block_size).min(width);
    for y in y0..y_end {
        let row_base = y.saturating_mul(width);
        if let Some(seg) = mask.get_mut(row_base.saturating_add(x0)..row_base.saturating_add(x_end))
        {
            for px in seg {
                if *px == 0 {
                    *px = label;
                }
            }
        }
    }
}

fn upscale_label_mask(
    work_mask: &[u8],
    work_w: usize,
    work_h: usize,
    dst_w: usize,
    dst_h: usize,
) -> Vec<u8> {
    if work_w == dst_w && work_h == dst_h {
        return work_mask.to_vec();
    }
    if work_w == 0 || work_h == 0 || dst_w == 0 || dst_h == 0 {
        return vec![0; dst_w.saturating_mul(dst_h)];
    }

    let mut out = vec![0_u8; dst_h.saturating_mul(dst_w)];
    out.par_chunks_exact_mut(dst_w).enumerate().for_each(|(y, row)| {
        let wy = (y.saturating_mul(work_h) / dst_h).min(work_h.saturating_sub(1));
        let work_row_base = wy.saturating_mul(work_w);
        for (x, slot) in row.iter_mut().enumerate() {
            let wx = (x.saturating_mul(work_w) / dst_w).min(work_w.saturating_sub(1));
            if let Some(&v) = work_mask.get(work_row_base.saturating_add(wx)) {
                *slot = v;
            }
        }
    });
    out
}

/// Extracts the illumination-stripped mid-scale band (`w_1 + w_2`) via the À Trous B3-spline DWT.
///
/// Discards both the coarse illumination residual (`c_3`) and pixel-level noise (`w_0`), leaving
/// structural texture that is invariant to additive brightness shifts and linear in contrast.
fn extract_atrous_mid_band(luma: &GrayImage) -> Vec<f32> {
    let (w, h) = luma.dimensions();
    let len = (w as usize).saturating_mul(h as usize);
    if len == 0 {
        return Vec::new();
    }
    let arr = luma_to_f32_array(luma);
    let mut w1: Option<Vec<f32>> = None;
    let mut w2: Option<Vec<f32>> = None;
    for layer in ATrousTransform::from_luma_array(arr, 3, Kernel::B3SplineKernel) {
        if let Some(scale) = layer.pixel_scale {
            let WaveletLayerBuffer::Grayscale { data } = layer.buffer;
            let flat = array2_into_vec(data);
            match scale {
                1 => w1 = Some(flat),
                2 => w2 = Some(flat),
                _ => {},
            }
        }
    }
    match (w1, w2) {
        (Some(a), Some(b)) => a.par_iter().zip(b.par_iter()).map(|(&x, &y)| x + y).collect(),
        (Some(a), None) => a,
        _ => vec![0.0; len],
    }
}

/// Computes a brightness- and contrast-invariant 15-AC DCT descriptor from an À Trous mid-scale band.
///
/// The `block_size x block_size` patch is box-reduced to `8x8`, zero-meaned, normalized to unit
/// standard deviation, transformed by the orthonormal 4x4 DCT basis, and quantized with AC
/// coefficients packed starting at index `0` so lexicographic sorting and `key[0]` early exit
/// operate on the strongest AC component.
fn compute_block_dct_key_normalized(
    band: &[f32],
    width: usize,
    x0: usize,
    y0: usize,
    block_size: usize,
    basis: &[[f32; 8]; 4],
) -> Option<[i16; 16]> {
    let cell = (block_size / 8).max(1);
    let inv_cell_area = 1.0_f32 / ((cell.saturating_mul(cell)) as f32);

    let mut patch8 = [[0.0_f32; 8]; 8];
    let mut sum_all = 0.0_f32;
    for (by, patch_row) in patch8.iter_mut().enumerate() {
        let py0 = y0.saturating_add(by.saturating_mul(cell));
        for (bx, slot) in patch_row.iter_mut().enumerate() {
            let px0 = x0.saturating_add(bx.saturating_mul(cell));
            let mut sum = 0.0_f32;
            for dy in 0..cell {
                let row_off = py0.saturating_add(dy).saturating_mul(width).saturating_add(px0);
                if let Some(seg) = band.get(row_off..row_off.saturating_add(cell)) {
                    for &v in seg {
                        sum += v;
                    }
                }
            }
            let avg = sum * inv_cell_area;
            *slot = avg;
            sum_all += avg;
        }
    }

    let mean = sum_all / 64.0_f32;
    let mut var_sum = 0.0_f32;
    for row in &mut patch8 {
        for v in row.iter_mut() {
            *v -= mean;
            var_sum += *v * *v;
        }
    }
    let std_dev = (var_sum / 64.0_f32).sqrt();
    // Reject patches with negligible mid-scale structure (smooth illumination gradients).
    if !std_dev.is_finite() || std_dev < 0.75 {
        return None;
    }
    let inv_std = 1.0_f32 / std_dev;
    for row in &mut patch8 {
        for v in row.iter_mut() {
            *v *= inv_std;
        }
    }

    let mut tmp = [[0.0_f32; 4]; 8];
    for (p_row, t_row) in patch8.iter().zip(tmp.iter_mut()) {
        for (u, t_slot) in t_row.iter_mut().enumerate() {
            if let Some(b_row) = basis.get(u) {
                let mut acc = 0.0_f32;
                for (&val, &coeff) in p_row.iter().zip(b_row.iter()) {
                    acc += val * coeff;
                }
                *t_slot = acc;
            }
        }
    }

    let mut dct4 = [[0.0_f32; 4]; 4];
    for (v, d_row) in dct4.iter_mut().enumerate() {
        if let Some(b_row) = basis.get(v) {
            for (u, d_slot) in d_row.iter_mut().enumerate() {
                let mut acc = 0.0_f32;
                for (r, &coeff) in b_row.iter().enumerate() {
                    if let Some(val) = tmp.get(r).and_then(|tr| tr.get(u)) {
                        acc += *val * coeff;
                    }
                }
                *d_slot = acc;
            }
        }
    }

    // Pack the 15 AC coefficients starting at index 0 (DC is zero after zero-meaning).
    let mut key = [0_i16; 16];
    for (dst_idx, &(v, u)) in ZIGZAG_4X4.iter().skip(1).enumerate() {
        let coeff = dct4.get(v).and_then(|row| row.get(u)).copied().unwrap_or(0.0);
        let quant = (coeff * 4.0_f32).round();
        let val = if quant.is_finite() {
            quant.clamp(f32::from(i16::MIN), f32::from(i16::MAX)) as i16
        } else {
            0
        };
        if let Some(slot) = key.get_mut(dst_idx) {
            *slot = val;
        }
    }
    Some(key)
}

/// Verifies two candidate patches on the À Trous mid-scale band using Normalized Cross-Correlation
/// (NCC) with `+/-1px` sub-pixel refinement and quadrant consistency checks.
#[allow(clippy::too_many_arguments)]
fn verify_patch_match_ncc(
    band: &[f32],
    width: usize,
    height: usize,
    x1: usize,
    y1: usize,
    x2: usize,
    y2: usize,
    block_size: usize,
    min_ncc: f32,
) -> Option<(usize, usize)> {
    if patch_ncc_with_quadrants(band, width, x1, y1, x2, y2, block_size, min_ncc) >= min_ncc {
        return Some((x2, y2));
    }

    let max_x = width.saturating_sub(block_size);
    let max_y = height.saturating_sub(block_size);
    let mut best_ncc = min_ncc;
    let mut best_pos = None;

    for oy in -1_isize..=1 {
        for ox in -1_isize..=1 {
            if ox == 0 && oy == 0 {
                continue;
            }
            let Some(nx) = x2.checked_add_signed(ox) else {
                continue;
            };
            let Some(ny) = y2.checked_add_signed(oy) else {
                continue;
            };
            if nx > max_x || ny > max_y {
                continue;
            }
            let ncc = patch_ncc_with_quadrants(band, width, x1, y1, nx, ny, block_size, min_ncc);
            if ncc > best_ncc {
                best_ncc = ncc;
                best_pos = Some((nx, ny));
            }
        }
    }

    best_pos
}

/// Computes whole-patch and per-quadrant Pearson NCC on the mid-scale wavelet band.
///
/// Returns `-1.0` if either patch has negligible mid-scale variance or any active quadrant falls
/// below the quadrant correlation threshold (preventing half-flat horizon mismatches).
#[allow(clippy::too_many_arguments)]
fn patch_ncc_with_quadrants(
    band: &[f32],
    width: usize,
    x1: usize,
    y1: usize,
    x2: usize,
    y2: usize,
    block_size: usize,
    min_ncc: f32,
) -> f32 {
    let n = block_size.saturating_mul(block_size);
    if n == 0 {
        return -1.0;
    }
    let half = block_size / 2;
    let quad_n = (half.saturating_mul(half)).max(1) as f64;

    let mut q_sum_a = [0.0_f64; 4];
    let mut q_sum_b = [0.0_f64; 4];
    let mut q_sum_aa = [0.0_f64; 4];
    let mut q_sum_bb = [0.0_f64; 4];
    let mut q_sum_ab = [0.0_f64; 4];

    for dy in 0..block_size {
        let off1 = y1.saturating_add(dy).saturating_mul(width).saturating_add(x1);
        let off2 = y2.saturating_add(dy).saturating_mul(width).saturating_add(x2);
        let (Some(r1), Some(r2)) = (
            band.get(off1..off1.saturating_add(block_size)),
            band.get(off2..off2.saturating_add(block_size)),
        ) else {
            return -1.0;
        };
        let (Some((r1_l, r1_r)), Some((r2_l, r2_r))) =
            (r1.split_at_checked(half), r2.split_at_checked(half))
        else {
            return -1.0;
        };
        let q_row = usize::from(dy >= half).saturating_mul(2);

        for (q_off, (s1, s2)) in [(0usize, (r1_l, r2_l)), (1usize, (r1_r, r2_r))] {
            let qi = q_row.saturating_add(q_off);
            let mut sa = 0.0_f64;
            let mut sb = 0.0_f64;
            let mut saa = 0.0_f64;
            let mut sbb = 0.0_f64;
            let mut sab = 0.0_f64;
            for (&a, &b) in s1.iter().zip(s2.iter()) {
                let fa = f64::from(a);
                let fb = f64::from(b);
                sa += fa;
                sb += fb;
                saa += fa * fa;
                sbb += fb * fb;
                sab += fa * fb;
            }
            if let (Some(da), Some(db), Some(daa), Some(dbb), Some(dab)) = (
                q_sum_a.get_mut(qi),
                q_sum_b.get_mut(qi),
                q_sum_aa.get_mut(qi),
                q_sum_bb.get_mut(qi),
                q_sum_ab.get_mut(qi),
            ) {
                *da += sa;
                *db += sb;
                *daa += saa;
                *dbb += sbb;
                *dab += sab;
            }
        }
    }

    let nf = n as f64;
    let sum_a: f64 = q_sum_a.iter().sum();
    let sum_b: f64 = q_sum_b.iter().sum();
    let sum_aa: f64 = q_sum_aa.iter().sum();
    let sum_bb: f64 = q_sum_bb.iter().sum();
    let sum_ab: f64 = q_sum_ab.iter().sum();

    let var_a = (sum_aa - (sum_a * sum_a) / nf).max(0.0);
    let var_b = (sum_bb - (sum_b * sum_b) / nf).max(0.0);
    let min_patch_var = 0.64 * nf;
    if var_a < min_patch_var || var_b < min_patch_var {
        return -1.0;
    }

    let cov = sum_ab - (sum_a * sum_b) / nf;
    let ncc = (cov / (var_a * var_b).sqrt()) as f32;
    if !ncc.is_finite() || ncc < min_ncc {
        return -1.0;
    }

    // Require active quadrants to also correlate strongly so localized mismatches cannot hide.
    let quad_floor = (min_ncc - 0.18).max(0.65);
    let min_q_var = 0.20 * (var_a.min(var_b) / 4.0);
    for qi in 0..4 {
        let (Some(&sa), Some(&sb), Some(&saa), Some(&sbb), Some(&sab)) = (
            q_sum_a.get(qi),
            q_sum_b.get(qi),
            q_sum_aa.get(qi),
            q_sum_bb.get(qi),
            q_sum_ab.get(qi),
        ) else {
            return -1.0;
        };
        let qva = (saa - (sa * sa) / quad_n).max(0.0);
        let qvb = (sbb - (sb * sb) / quad_n).max(0.0);
        if qva > min_q_var && qvb > min_q_var {
            let qcov = sab - (sa * sb) / quad_n;
            let qncc = (qcov / (qva * qvb).sqrt()) as f32;
            if !qncc.is_finite() || qncc < quad_floor {
                return -1.0;
            }
        }
    }

    ncc
}

// ============================================================================
// Multi-Scale Wavelet Noise & Upscaling/Inpainting Inconsistency
// ============================================================================

/// Output of the shift-invariant À Trous multi-scale noise and upscaling/inpainting detector.
#[derive(Debug, Clone)]
pub struct MultiScaleNoiseResult {
    /// Source image width in pixels.
    pub width: u32,
    /// Source image height in pixels.
    pub height: u32,
    /// Signed normalized anomaly map (`width * height` samples in `[-1.0, 1.0]`).
    /// Negative values indicate smoothed, upscaled, or AI-inpainted regions (dropped `w_0` energy or
    /// shifted `sigma(w_0)/sigma(w_1)` ratio); positive values indicate sharpened or HF-noisy
    /// regions.
    pub signed_map: Vec<f32>,
    /// Global baseline median noise standard deviation at finest À Trous scale `w_0`.
    pub global_median_s0: f32,
    /// Global baseline median noise standard deviation at mid-fine À Trous scale `w_1`.
    pub global_median_s1: f32,
    /// Global baseline scale ratio `global_median_s0 / global_median_s1`.
    pub global_scale_ratio: f32,
    /// Maximum absolute robust anomaly z-score observed across unmasked tiles.
    pub max_anomaly_sigma: f32,
    /// Continuous Tanimoto overlap between tile-aligned Sobel edge energy and normalized
    /// absolute multi-scale anomaly scores.
    pub edge_overlap: f32,
    /// Total number of sliding windows evaluated.
    pub total_blocks: usize,
    /// Number of windows excluded by saturation masking.
    pub masked_blocks: usize,
}

/// Runs shift-invariant À Trous multi-scale noise & upscaling/inpainting inconsistency analysis.
///
/// Decomposes full-resolution luma into À Trous B3-spline layers `w_0` and `w_1` (plus low-pass
/// residual `c_2`), then evaluates per-window robust MAD noise floors and the scale ratio
/// `sigma(w_0) / sigma(w_1)` across saturation-masked sliding windows.
#[must_use]
pub fn analyze_wavelet_multiscale(
    luma: &GrayImage,
    block_size: usize,
    stride: usize,
    max_clipped_fraction: f32,
) -> MultiScaleNoiseResult {
    let (w, h) = luma.dimensions();
    let wi = w as usize;
    let hi = h as usize;
    let len = wi.saturating_mul(hi);

    if block_size == 0 || wi < block_size || hi < block_size || len == 0 {
        return empty_multiscale_result(w, h, 0, 0);
    }

    let Some((w0, w1)) = extract_atrous_w0_w1(luma) else {
        return empty_multiscale_result(w, h, 0, 0);
    };

    analyze_wavelet_multiscale_with_layers(
        luma,
        &w0,
        &w1,
        block_size,
        stride,
        max_clipped_fraction,
        true,
    )
    .0
}

/// Tile-resolution signed multi-scale anomaly scores normalized by `max_anomaly_sigma.max(2.5)`.
struct MultiScaleTileGrid {
    signed_norm: Vec<f32>,
    tile_w: usize,
    tile_h: usize,
    cell_px: usize,
    norm_denom: f32,
}

fn empty_multiscale_result(
    w: u32,
    h: u32,
    total_blocks: usize,
    masked_blocks: usize,
) -> MultiScaleNoiseResult {
    let len = (w as usize).saturating_mul(h as usize);
    MultiScaleNoiseResult {
        width: w,
        height: h,
        signed_map: vec![0.0; len],
        global_median_s0: 0.0,
        global_median_s1: 0.0,
        global_scale_ratio: 0.0,
        max_anomaly_sigma: 0.0,
        edge_overlap: 0.0,
        total_blocks,
        masked_blocks,
    }
}

fn extract_atrous_w0_w1(luma: &GrayImage) -> Option<(Vec<f32>, Vec<f32>)> {
    let arr = luma_to_f32_array(luma);
    let mut w0_opt: Option<Vec<f32>> = None;
    let mut w1_opt: Option<Vec<f32>> = None;
    for layer in ATrousTransform::from_luma_array(arr, 2, Kernel::B3SplineKernel) {
        if let Some(scale) = layer.pixel_scale {
            let WaveletLayerBuffer::Grayscale { data } = layer.buffer;
            let flat = array2_into_vec(data);
            match scale {
                0 => w0_opt = Some(flat),
                1 => w1_opt = Some(flat),
                _ => {},
            }
        }
    }
    Some((w0_opt?, w1_opt?))
}

fn analyze_wavelet_multiscale_with_layers(
    luma: &GrayImage,
    w0: &[f32],
    w1: &[f32],
    block_size: usize,
    stride: usize,
    max_clipped_fraction: f32,
    emit_full_signed_map: bool,
) -> (MultiScaleNoiseResult, MultiScaleTileGrid) {
    let (w, h) = luma.dimensions();
    let wi = w as usize;
    let hi = h as usize;
    let len = wi.saturating_mul(hi);
    let empty_grid = MultiScaleTileGrid {
        signed_norm: Vec::new(),
        tile_w: 0,
        tile_h: 0,
        cell_px: 0,
        norm_denom: MIN_ZSCORE_FLOOR,
    };

    if block_size == 0
        || wi < block_size
        || hi < block_size
        || len == 0
        || w0.len() < len
        || w1.len() < len
    {
        return (empty_multiscale_result(w, h, 0, 0), empty_grid);
    }

    let eff_stride = stride.clamp(1, block_size);
    let win_h = (hi.saturating_sub(block_size)) / eff_stride + 1;
    let win_w = (wi.saturating_sub(block_size)) / eff_stride + 1;
    let total_blocks = win_h.saturating_mul(win_w);

    let clipped_sat = build_clipped_integral(luma);
    let sat_w = wi.saturating_add(1);
    let window_pixels = block_size.saturating_mul(block_size) as f32;
    let max_clipped_limit = max_clipped_fraction.clamp(0.0, 1.0);

    const NOISE_EPS: f32 = 0.25;

    #[derive(Clone, Copy)]
    struct MultiScaleWindowSample {
        s0: f32,
        s1: f32,
        log_s0: f32,
        log_ratio: f32,
    }

    // Evaluate per-window (s0, s1, log_s0, log_ratio) in parallel.
    let window_rows: Vec<Vec<Option<MultiScaleWindowSample>>> = (0..win_h)
        .into_par_iter()
        .map_init(
            || {
                (
                    Vec::with_capacity(block_size.saturating_mul(block_size)),
                    Vec::with_capacity(block_size.saturating_mul(block_size)),
                )
            },
            |(buf0, buf1), wy| {
                let mut row_out = Vec::with_capacity(win_w);
                let y0 = wy.saturating_mul(eff_stride);
                let y1 = y0.saturating_add(block_size);

                for wx in 0..win_w {
                    let x0 = wx.saturating_mul(eff_stride);
                    let x1 = x0.saturating_add(block_size);
                    let clipped = query_integral_u32(&clipped_sat, sat_w, x0, y0, x1, y1);
                    if (clipped as f32) / window_pixels > max_clipped_limit {
                        row_out.push(None);
                        continue;
                    }

                    buf0.clear();
                    buf1.clear();
                    collect_slice_window(w0, wi, y0, x0, block_size, buf0);
                    collect_slice_window(w1, wi, y0, x0, block_size, buf1);

                    let s0 = mad_sigma(buf0);
                    let s1 = mad_sigma(buf1);
                    let log_s0 = (s0 + NOISE_EPS).ln();
                    let log_ratio = ((s0 + NOISE_EPS) / (s1 + NOISE_EPS)).ln();
                    row_out.push(Some(MultiScaleWindowSample { s0, s1, log_s0, log_ratio }));
                }
                row_out
            },
        )
        .collect();

    let mut all_s0 = Vec::with_capacity(total_blocks);
    let mut all_s1 = Vec::with_capacity(total_blocks);
    let mut all_log_s0 = Vec::with_capacity(total_blocks);
    let mut all_log_ratio = Vec::with_capacity(total_blocks);
    let mut masked_blocks = 0usize;

    for row in &window_rows {
        for &entry in row {
            if let Some(sample) = entry {
                all_s0.push(sample.s0);
                all_s1.push(sample.s1);
                all_log_s0.push(sample.log_s0);
                all_log_ratio.push(sample.log_ratio);
            } else {
                masked_blocks = masked_blocks.saturating_add(1);
            }
        }
    }

    if all_s0.is_empty() {
        return (empty_multiscale_result(w, h, total_blocks, masked_blocks), empty_grid);
    }

    let global_median_s0 = median_in_place(&mut all_s0);
    let global_median_s1 = median_in_place(&mut all_s1);
    let global_scale_ratio = global_median_s0 / global_median_s1.max(0.05);

    let med_log_s0 = median_in_place(&mut all_log_s0);
    let med_log_ratio = median_in_place(&mut all_log_ratio);

    let mut dev_log_s0: Vec<f32> = all_log_s0.iter().map(|&v| v - med_log_s0).collect();
    let mut dev_log_ratio: Vec<f32> = all_log_ratio.iter().map(|&v| v - med_log_ratio).collect();
    let scale_log_s0 = mad_sigma(&mut dev_log_s0).max(0.15);
    let scale_log_ratio = mad_sigma(&mut dev_log_ratio).max(0.15);

    // Accumulate signed z-scores onto a stride-resolution tile grid.
    let tiles_per_block = block_size.div_ceil(eff_stride);
    let tile_h = win_h.saturating_add(tiles_per_block).saturating_sub(1);
    let tile_w = win_w.saturating_add(tiles_per_block).saturating_sub(1);
    let tile_count = tile_h.saturating_mul(tile_w);

    let mut score_sum = vec![0.0_f32; tile_count];
    let mut score_cnt = vec![0_u32; tile_count];

    for (wy, row) in window_rows.iter().enumerate() {
        for (wx, &entry) in row.iter().enumerate() {
            let Some(sample) = entry else {
                continue;
            };
            let z_s0 = (sample.log_s0 - med_log_s0) / scale_log_s0;
            let z_ratio = (sample.log_ratio - med_log_ratio) / scale_log_ratio;
            let signed_z = 0.55 * z_s0 + 0.45 * z_ratio;

            let ty_end = wy.saturating_add(tiles_per_block).min(tile_h);
            let tx_end = wx.saturating_add(tiles_per_block).min(tile_w);
            for ty in wy..ty_end {
                let row_base = ty.saturating_mul(tile_w);
                for tx in wx..tx_end {
                    let idx = row_base.saturating_add(tx);
                    if let (Some(sum_slot), Some(cnt_slot)) =
                        (score_sum.get_mut(idx), score_cnt.get_mut(idx))
                    {
                        *sum_slot += signed_z;
                        *cnt_slot = cnt_slot.saturating_add(1);
                    }
                }
            }
        }
    }

    let mut tile_scores = Vec::with_capacity(tile_count);
    let mut max_anomaly_sigma = 0.0_f32;
    for (&sum, &cnt) in score_sum.iter().zip(score_cnt.iter()) {
        let avg = if cnt > 0 { sum / (cnt as f32) } else { 0.0 };
        let abs_v = avg.abs();
        if abs_v > max_anomaly_sigma {
            max_anomaly_sigma = abs_v;
        }
        tile_scores.push(avg);
    }

    // Floor normalization at 2.5 sigma so uniform authentic images stay calm and unhighlighted.
    let norm_denom = max_anomaly_sigma.max(MIN_ZSCORE_FLOOR);
    let inv_norm = 1.0_f32 / norm_denom;
    let signed_norm: Vec<f32> = tile_scores
        .iter()
        .map(|&v| {
            let s = v * inv_norm;
            if s.is_finite() { s.clamp(-1.0, 1.0) } else { 0.0 }
        })
        .collect();
    let tile_abs_norm: Vec<f32> = signed_norm.iter().map(|&v| v.abs()).collect();
    let edge_map = compute_tile_edge_magnitude_map(luma, tile_w, tile_h, eff_stride);
    let edge_overlap = continuous_tanimoto(&edge_map, &tile_abs_norm);
    let signed_map = if emit_full_signed_map {
        upscale_signed_grid(&tile_scores, tile_w, tile_h, norm_denom, eff_stride, w, h)
    } else {
        Vec::new()
    };

    let result = MultiScaleNoiseResult {
        width: w,
        height: h,
        signed_map,
        global_median_s0,
        global_median_s1,
        global_scale_ratio,
        max_anomaly_sigma,
        edge_overlap,
        total_blocks,
        masked_blocks,
    };
    let grid = MultiScaleTileGrid { signed_norm, tile_w, tile_h, cell_px: eff_stride, norm_denom };
    (result, grid)
}

// ============================================================================
// Pre-Filtered Residual Spectrum & Local Periodicity Forensics
// ============================================================================

/// Output of the À Trous `w_0` pre-filtered 2D DCT-II residual spectrum & periodicity detector.
#[derive(Debug, Clone)]
pub struct ResidualSpectrumResult {
    /// Spatial local-periodicity anomaly heatmap upscaled to source image dimensions (`0..=255`).
    pub heatmap: GrayImage,
    /// Welch-averaged global 2D log-magnitude DCT-II spectrum of the `w_0` residual (e.g. `128x128`).
    pub spectrum_map: GrayImage,
    /// Global AC peak-to-median power ratio in the 2D residual spectrum (high = strong periodicity).
    pub peak_ratio: f32,
    /// Mean power along 8-pixel JPEG grid harmonic lines relative to median AC power.
    pub grid_score: f32,
    /// Maximum local periodicity anomaly z-score across unmasked spatial tiles.
    pub max_deviation: f32,
    /// Continuous tile-grid anomaly scores normalized to `[0.0, 1.0]` with floor `2.5` sigma.
    pub z_score_map: Vec<f32>,
    /// Width of `z_score_map` in tiles.
    pub map_width: usize,
    /// Height of `z_score_map` in tiles.
    pub map_height: usize,
    /// Source image pixels represented by one tile side.
    pub map_cell_px: usize,
    /// Total spatial sliding windows evaluated.
    pub total_blocks: usize,
    /// Number of spatial windows excluded by saturation masking.
    pub masked_blocks: usize,
}

/// Strips low-frequency scene content with À Trous `w_0`, computes a global Welch-averaged 2D
/// DCT-II residual spectrum via `rustdct`, and maps local periodicity anomalies spatially.
#[must_use]
pub fn analyze_residual_spectrum(
    luma: &GrayImage,
    block_size: usize,
    stride: usize,
    max_clipped_fraction: f32,
) -> ResidualSpectrumResult {
    let (w, h) = luma.dimensions();
    let wi = w as usize;
    let hi = h as usize;
    let block = block_size.max(16);

    if wi < block || hi < block || wi == 0 || hi == 0 {
        return empty_spectrum_result(w, h);
    }

    // Pre-filter low-frequency scene content using level-0 À Trous B3-spline detail layer w_0.
    let arr = luma_to_f32_array(luma);
    let w0 = ATrousTransform::from_luma_array(arr, 1, Kernel::B3SplineKernel)
        .next()
        .map(|layer| {
            let WaveletLayerBuffer::Grayscale { data } = layer.buffer;
            array2_into_vec(data)
        })
        .unwrap_or_default();

    analyze_residual_spectrum_with_w0(luma, &w0, block_size, stride, max_clipped_fraction)
}

fn empty_spectrum_result(w: u32, h: u32) -> ResidualSpectrumResult {
    ResidualSpectrumResult {
        heatmap: GrayImage::from_pixel(w, h, Luma([0])),
        spectrum_map: GrayImage::from_pixel(32, 32, Luma([0])),
        peak_ratio: 1.0,
        grid_score: 1.0,
        max_deviation: 0.0,
        z_score_map: Vec::new(),
        map_width: 0,
        map_height: 0,
        map_cell_px: 0,
        total_blocks: 0,
        masked_blocks: 0,
    }
}

fn analyze_residual_spectrum_with_w0(
    luma: &GrayImage,
    w0: &[f32],
    block_size: usize,
    stride: usize,
    max_clipped_fraction: f32,
) -> ResidualSpectrumResult {
    let (w, h) = luma.dimensions();
    let wi = w as usize;
    let hi = h as usize;
    let block = block_size.max(16);

    if wi < block || hi < block || wi == 0 || hi == 0 || w0.len() < wi.saturating_mul(hi) {
        return empty_spectrum_result(w, h);
    }

    let clipped_sat = build_clipped_integral(luma);
    let sat_w = wi.saturating_add(1);
    let max_clipped_limit = max_clipped_fraction.clamp(0.0, 1.0);

    // 1. Global Welch-averaged 2D DCT-II spectrum of w_0 (compact corner inset + global metrics).
    let (spectrum_map, peak_ratio, grid_score) =
        compute_global_residual_spectrum(w0, wi, hi, &clipped_sat, sat_w, max_clipped_limit);

    // 2. Spatial local-periodicity heatmap via sliding Hann-windowed 2D DCT-II over w_0.
    // Auto-scale stride slightly on very large images so window count stays responsive.
    let auto_min_stride = ((wi.max(hi) / 256).saturating_mul(8)).min(block);
    let eff_stride = stride.max(auto_min_stride).clamp(1, block);
    let win_h = (hi.saturating_sub(block)) / eff_stride + 1;
    let win_w = (wi.saturating_sub(block)) / eff_stride + 1;
    let total_blocks = win_h.saturating_mul(win_w);
    let window_pixels = block.saturating_mul(block) as f32;

    let hann = hann_window_1d(block);
    let mut planner = DctPlanner::<f32>::new();
    let dct = planner.plan_dct2(block);
    let grid_bins = jpeg_grid_dct_bins(block);

    let window_rows: Vec<Vec<Option<f32>>> = (0..win_h)
        .into_par_iter()
        .map_init(
            || {
                (
                    vec![0.0_f32; block.saturating_mul(block)],
                    vec![0.0_f32; block],
                    Vec::with_capacity(block.saturating_mul(block)),
                )
            },
            |(tile, col_buf, ac_buf), wy| {
                let mut row_out = Vec::with_capacity(win_w);
                let y0 = wy.saturating_mul(eff_stride);
                let y1 = y0.saturating_add(block);

                for wx in 0..win_w {
                    let x0 = wx.saturating_mul(eff_stride);
                    let x1 = x0.saturating_add(block);
                    let clipped = query_integral_u32(&clipped_sat, sat_w, x0, y0, x1, y1);
                    if (clipped as f32) / window_pixels > max_clipped_limit {
                        row_out.push(None);
                        continue;
                    }

                    fill_windowed_tile(w0, wi, x0, y0, block, &hann, tile);
                    dct2_2d_in_place(tile, block, &*dct, col_buf);
                    let score = local_periodicity_score(tile, block, &grid_bins, ac_buf);
                    row_out.push(Some(score));
                }
                row_out
            },
        )
        .collect();

    let mut valid_scores = Vec::with_capacity(total_blocks);
    let mut masked_blocks = 0usize;
    for row in &window_rows {
        for &entry in row {
            if let Some(score) = entry {
                valid_scores.push(score);
            } else {
                masked_blocks = masked_blocks.saturating_add(1);
            }
        }
    }

    if valid_scores.is_empty() {
        return ResidualSpectrumResult {
            heatmap: GrayImage::from_pixel(w, h, Luma([0])),
            spectrum_map,
            peak_ratio,
            grid_score,
            max_deviation: 0.0,
            z_score_map: Vec::new(),
            map_width: 0,
            map_height: 0,
            map_cell_px: 0,
            total_blocks,
            masked_blocks,
        };
    }

    let global_median = median_in_place(&mut valid_scores);
    let mut centered: Vec<f32> = valid_scores.iter().map(|&v| v - global_median).collect();
    let robust_scale = mad_sigma(&mut centered).max(0.25);

    let tiles_per_block = block.div_ceil(eff_stride);
    let tile_h = win_h.saturating_add(tiles_per_block).saturating_sub(1);
    let tile_w = win_w.saturating_add(tiles_per_block).saturating_sub(1);
    let tile_count = tile_h.saturating_mul(tile_w);

    let mut dev_sum = vec![0.0_f32; tile_count];
    let mut dev_cnt = vec![0_u32; tile_count];

    for (wy, row) in window_rows.iter().enumerate() {
        for (wx, &entry) in row.iter().enumerate() {
            let Some(score) = entry else {
                continue;
            };
            let dev = (score - global_median).abs() / robust_scale;
            let ty_end = wy.saturating_add(tiles_per_block).min(tile_h);
            let tx_end = wx.saturating_add(tiles_per_block).min(tile_w);
            for ty in wy..ty_end {
                let row_base = ty.saturating_mul(tile_w);
                for tx in wx..tx_end {
                    let idx = row_base.saturating_add(tx);
                    if let (Some(sum_slot), Some(cnt_slot)) =
                        (dev_sum.get_mut(idx), dev_cnt.get_mut(idx))
                    {
                        *sum_slot += dev;
                        *cnt_slot = cnt_slot.saturating_add(1);
                    }
                }
            }
        }
    }

    let mut tile_devs = Vec::with_capacity(tile_count);
    let mut max_deviation = 0.0_f32;
    for (&sum, &cnt) in dev_sum.iter().zip(dev_cnt.iter()) {
        let avg = if cnt > 0 { sum / (cnt as f32) } else { 0.0 };
        if avg > max_deviation {
            max_deviation = avg;
        }
        tile_devs.push(avg);
    }

    let norm_denom = max_deviation.max(MIN_ZSCORE_FLOOR);
    let z_score_map = normalize_grid(&tile_devs, norm_denom);
    let heatmap = upscale_deviation_grid(&tile_devs, tile_w, tile_h, norm_denom, eff_stride, w, h);

    ResidualSpectrumResult {
        heatmap,
        spectrum_map,
        peak_ratio,
        grid_score,
        max_deviation,
        z_score_map,
        map_width: tile_w,
        map_height: tile_h,
        map_cell_px: eff_stride,
        total_blocks,
        masked_blocks,
    }
}

/// Computes the global Welch-averaged 2D DCT-II log-magnitude spectrum of `w_0` plus peak/grid scores.
fn compute_global_residual_spectrum(
    w0: &[f32],
    width: usize,
    height: usize,
    clipped_sat: &[u32],
    sat_w: usize,
    max_clipped_limit: f32,
) -> (GrayImage, f32, f32) {
    let tile_n = if width >= 128 && height >= 128 {
        128usize
    } else if width >= 64 && height >= 64 {
        64usize
    } else {
        32usize
    };

    if width < tile_n || height < tile_n {
        return (GrayImage::from_pixel(tile_n as u32, tile_n as u32, Luma([0])), 1.0, 1.0);
    }

    // Sample up to an 8x8 evenly distributed grid of tiles (max 64 tiles) for Welch averaging.
    let nx = (width / tile_n).clamp(1, 8);
    let ny = (height / tile_n).clamp(1, 8);
    let step_x = if nx > 1 { (width - tile_n) / (nx - 1) } else { 0 };
    let step_y = if ny > 1 { (height - tile_n) / (ny - 1) } else { 0 };
    let tile_pixels = tile_n.saturating_mul(tile_n) as f32;

    let mut all_coords = Vec::with_capacity(nx.saturating_mul(ny));
    let mut unmasked_coords = Vec::with_capacity(nx.saturating_mul(ny));
    for iy in 0..ny {
        let y0 = iy.saturating_mul(step_y);
        for ix in 0..nx {
            let x0 = ix.saturating_mul(step_x);
            all_coords.push((x0, y0));
            let clipped = query_integral_u32(
                clipped_sat,
                sat_w,
                x0,
                y0,
                x0.saturating_add(tile_n),
                y0.saturating_add(tile_n),
            );
            if (clipped as f32) / tile_pixels <= max_clipped_limit {
                unmasked_coords.push((x0, y0));
            }
        }
    }
    let coords = if unmasked_coords.is_empty() { all_coords } else { unmasked_coords };

    let hann = hann_window_1d(tile_n);
    let mut planner = DctPlanner::<f32>::new();
    let dct = planner.plan_dct2(tile_n);
    let tile_len = tile_n.saturating_mul(tile_n);

    let tile_powers: Vec<Vec<f32>> = coords
        .par_iter()
        .map_init(
            || (vec![0.0_f32; tile_len], vec![0.0_f32; tile_n]),
            |(tile, col_buf), &(x0, y0)| {
                fill_windowed_tile(w0, width, x0, y0, tile_n, &hann, tile);
                dct2_2d_in_place(tile, tile_n, &*dct, col_buf);
                tile.iter().map(|&v| v * v).collect()
            },
        )
        .collect();

    let mut avg_power = vec![0.0_f32; tile_len];
    let inv_tiles = 1.0_f32 / (tile_powers.len().max(1) as f32);
    for tp in &tile_powers {
        for (dst, &val) in avg_power.iter_mut().zip(tp.iter()) {
            *dst += val * inv_tiles;
        }
    }

    // Evaluate global AC peak-to-median ratio and 8x8 JPEG harmonic grid score.
    let low_cut = (tile_n / 16).max(2);
    let grid_bins = jpeg_grid_dct_bins(tile_n);
    let mut ac_values = Vec::with_capacity(tile_len);
    let mut max_ac = 0.0_f32;
    let mut grid_sum = 0.0_f64;
    let mut grid_cnt = 0usize;

    for v in 0..tile_n {
        let row_base = v.saturating_mul(tile_n);
        let v_on_grid = is_near_grid_bin(v, &grid_bins);
        for u in 0..tile_n {
            if u < low_cut && v < low_cut {
                continue;
            }
            let p = avg_power.get(row_base.saturating_add(u)).copied().unwrap_or(0.0);
            ac_values.push(p);
            if p > max_ac {
                max_ac = p;
            }
            if v_on_grid || is_near_grid_bin(u, &grid_bins) {
                grid_sum += f64::from(p);
                grid_cnt = grid_cnt.saturating_add(1);
            }
        }
    }

    let median_ac = median_in_place(&mut ac_values).max(1e-6);
    let peak_ratio = (max_ac / median_ac).max(1.0);
    let grid_mean = if grid_cnt > 0 { (grid_sum / (grid_cnt as f64)) as f32 } else { median_ac };
    let grid_score = (grid_mean / median_ac).max(1.0);

    // Render normalized log-magnitude spectrum image.
    let log_power: Vec<f32> = avg_power.iter().map(|&p| (p / median_ac).max(0.0).ln_1p()).collect();
    let max_log = log_power.iter().copied().fold(0.0_f32, f32::max);
    let norm = if max_log > DEVIATION_EPSILON { 255.0_f32 / max_log } else { 0.0_f32 };

    let mut raw = Vec::with_capacity(tile_len);
    for &lp in &log_power {
        raw.push((lp * norm).round().clamp(0.0, 255.0) as u8);
    }
    let spectrum_map = GrayImage::from_raw(tile_n as u32, tile_n as u32, raw)
        .unwrap_or_else(|| GrayImage::from_pixel(tile_n as u32, tile_n as u32, Luma([0])));

    (spectrum_map, peak_ratio, grid_score)
}

/// Normalizes non-negative tile scores into `[0.0, 1.0]` using `norm_denom`.
fn normalize_grid(values: &[f32], norm_denom: f32) -> Vec<f32> {
    if norm_denom <= DEVIATION_EPSILON || !norm_denom.is_finite() {
        return vec![0.0; values.len()];
    }
    let inv_denom = 1.0_f32 / norm_denom;
    values
        .iter()
        .map(|&v| {
            let scaled = v * inv_denom;
            if scaled.is_finite() { scaled.clamp(0.0, 1.0) } else { 0.0 }
        })
        .collect()
}

/// Computes a tile-aligned normalized `[0.0, 1.0]` Sobel edge-magnitude map directly from `luma`
/// without allocating a full-resolution float buffer.
///
/// Trailing edge tiles extend to the image boundary to match `upscale_deviation_grid`.
fn compute_tile_edge_magnitude_map(
    luma: &GrayImage,
    grid_w: usize,
    grid_h: usize,
    cell_px: usize,
) -> Vec<f32> {
    let tile_count = grid_w.saturating_mul(grid_h);
    let (w_u32, h_u32) = luma.dimensions();
    let w = w_u32 as usize;
    let h = h_u32 as usize;
    if tile_count == 0 || w == 0 || h == 0 || cell_px == 0 {
        return vec![0.0; tile_count];
    }

    let raw = luma.as_raw();
    let max_x = w.saturating_sub(1);
    let max_y = h.saturating_sub(1);
    let sample = |x: usize, y: usize| -> f32 {
        let cx = x.min(max_x);
        let cy = y.min(max_y);
        f32::from(raw.get(cy.saturating_mul(w).saturating_add(cx)).copied().unwrap_or(0))
    };

    let rows: Vec<Vec<f32>> = (0..grid_h)
        .into_par_iter()
        .map(|gy| {
            let y0 = gy.saturating_mul(cell_px).min(h);
            let y1 =
                if gy.saturating_add(1) == grid_h { h } else { y0.saturating_add(cell_px).min(h) };
            let mut row_out = Vec::with_capacity(grid_w);

            for gx in 0..grid_w {
                let x0 = gx.saturating_mul(cell_px).min(w);
                let x1 = if gx.saturating_add(1) == grid_w {
                    w
                } else {
                    x0.saturating_add(cell_px).min(w)
                };

                let mut sum = 0.0_f64;
                let mut cnt = 0_usize;
                for y in y0..y1 {
                    let ym = y.saturating_sub(1);
                    let yp = y.saturating_add(1);
                    for x in x0..x1 {
                        let xm = x.saturating_sub(1);
                        let xp = x.saturating_add(1);

                        let tl = sample(xm, ym);
                        let tc = sample(x, ym);
                        let tr = sample(xp, ym);
                        let ml = sample(xm, y);
                        let mr = sample(xp, y);
                        let bl = sample(xm, yp);
                        let bc = sample(x, yp);
                        let br = sample(xp, yp);

                        let grad_x = (tr - tl) + 2.0 * (mr - ml) + (br - bl);
                        let grad_y = (bl + 2.0 * bc + br) - (tl + 2.0 * tc + tr);
                        sum += f64::from((grad_x * grad_x + grad_y * grad_y).sqrt());
                        cnt = cnt.saturating_add(1);
                    }
                }
                row_out.push(if cnt > 0 { (sum / (cnt as f64)) as f32 } else { 0.0 });
            }
            row_out
        })
        .collect();

    let mut tile_means = Vec::with_capacity(tile_count);
    let mut max_mag = 0.0_f32;
    for row in rows {
        for mag in row {
            if mag > max_mag {
                max_mag = mag;
            }
            tile_means.push(mag);
        }
    }

    let norm_denom = max_mag.max(MIN_EDGE_NORM_FLOOR);
    normalize_grid(&tile_means, norm_denom)
}

#[inline]
fn luma_to_f32_array(luma: &GrayImage) -> Array2<f32> {
    let (w, h) = luma.dimensions();
    let data: Vec<f32> = luma.as_raw().iter().map(|&p| f32::from(p)).collect();
    Array2::from_shape_vec((h as usize, w as usize), data)
        .unwrap_or_else(|_| Array2::zeros((h as usize, w as usize)))
}

#[inline]
fn array2_into_vec(data: Array2<f32>) -> Vec<f32> {
    if data.is_standard_layout() {
        data.into_raw_vec_and_offset().0
    } else {
        data.iter().copied().collect()
    }
}

#[inline]
fn collect_slice_window(
    buf: &[f32],
    width: usize,
    y0: usize,
    x0: usize,
    block_size: usize,
    out: &mut Vec<f32>,
) {
    for dy in 0..block_size {
        let start = y0.saturating_add(dy).saturating_mul(width).saturating_add(x0);
        if let Some(row) = buf.get(start..start.saturating_add(block_size)) {
            out.extend_from_slice(row);
        }
    }
}

/// Normalizes a signed deviation grid into `[-1.0, 1.0]` and upscales each grid cell to
/// `cell_px x cell_px` source pixels.
fn upscale_signed_grid(
    grid: &[f32],
    grid_w: usize,
    grid_h: usize,
    norm_denom: f32,
    cell_px: usize,
    dst_w: u32,
    dst_h: u32,
) -> Vec<f32> {
    let w = dst_w as usize;
    let h = dst_h as usize;
    let len = w.saturating_mul(h);
    if len == 0 || grid_w == 0 || grid_h == 0 || norm_denom <= DEVIATION_EPSILON {
        return vec![0.0; len];
    }

    let step = cell_px.max(1);
    let inv_denom = 1.0_f32 / norm_denom;
    let mut out = vec![0.0_f32; len];

    out.par_chunks_exact_mut(w).enumerate().for_each(|(y, row)| {
        let gy = (y / step).min(grid_h.saturating_sub(1));
        let grid_row_base = gy.saturating_mul(grid_w);
        for (x, slot) in row.iter_mut().enumerate() {
            let gx = (x / step).min(grid_w.saturating_sub(1));
            let val = grid.get(grid_row_base.saturating_add(gx)).copied().unwrap_or(0.0);
            *slot = (val * inv_denom).clamp(-1.0, 1.0);
        }
    });
    out
}

fn hann_window_1d(n: usize) -> Vec<f32> {
    if n <= 1 {
        return vec![1.0; n];
    }
    let denom = (n - 1) as f32;
    (0..n)
        .map(|i| 0.5_f32 * (1.0_f32 - (2.0_f32 * std::f32::consts::PI * (i as f32) / denom).cos()))
        .collect()
}

/// DCT-II indices corresponding to 8-pixel periodic harmonics (`lambda = 8, 4, 8/3`, i.e., `u = k * N / 4`).
fn jpeg_grid_dct_bins(n: usize) -> [usize; 3] {
    [n / 4, n / 2, (3 * n) / 4]
}

#[inline]
fn is_near_grid_bin(idx: usize, grid_bins: &[usize; 3]) -> bool {
    grid_bins.iter().any(|&b| idx.abs_diff(b) <= 1)
}

fn fill_windowed_tile(
    src: &[f32],
    width: usize,
    x0: usize,
    y0: usize,
    n: usize,
    hann: &[f32],
    dst: &mut [f32],
) {
    for dy in 0..n {
        let wy = hann.get(dy).copied().unwrap_or(1.0);
        let src_start = y0.saturating_add(dy).saturating_mul(width).saturating_add(x0);
        let dst_start = dy.saturating_mul(n);
        if let (Some(in_row), Some(out_row)) = (
            src.get(src_start..src_start.saturating_add(n)),
            dst.get_mut(dst_start..dst_start.saturating_add(n)),
        ) {
            for ((out, &val), &wx) in out_row.iter_mut().zip(in_row.iter()).zip(hann.iter()) {
                *out = val * wy * wx;
            }
        }
    }
}

/// Runs a separable 2D DCT-II in place on an `n x n` row-major buffer using `rustdct`.
fn dct2_2d_in_place(
    buf: &mut [f32],
    n: usize,
    dct: &dyn rustdct::TransformType2And3<f32>,
    col: &mut [f32],
) {
    if n == 0 || buf.len() < n.saturating_mul(n) || col.len() < n {
        return;
    }
    for row in buf.chunks_exact_mut(n) {
        dct.process_dct2(row);
    }
    for x in 0..n {
        for (y, slot) in col.iter_mut().take(n).enumerate() {
            *slot = buf.get(y.saturating_mul(n).saturating_add(x)).copied().unwrap_or(0.0);
        }
        if let Some(col_slice) = col.get_mut(..n) {
            dct.process_dct2(col_slice);
        }
        for (y, &val) in col.iter().take(n).enumerate() {
            if let Some(slot) = buf.get_mut(y.saturating_mul(n).saturating_add(x)) {
                *slot = val;
            }
        }
    }
}

// ============================================================================
// Multi-Detector Consensus Fusion
// ============================================================================

/// Configuration for multi-detector forensic consensus fusion.
#[derive(Debug, Clone, Copy)]
pub struct ConsensusConfig {
    /// Block size in `HH` samples for hardened noise analysis.
    pub noise_block_size: usize,
    /// Stride in `HH` samples for hardened noise analysis.
    pub noise_stride: usize,
    /// Block size in source pixels for multi-scale wavelet analysis.
    pub multiscale_block_size: usize,
    /// Stride in source pixels for multi-scale wavelet analysis.
    pub multiscale_stride: usize,
    /// Window size in source pixels for local periodicity analysis.
    pub spectrum_block_size: usize,
    /// Stride in source pixels for local periodicity analysis.
    pub spectrum_stride: usize,
    /// Maximum clipped (`0` or `255`) pixel fraction allowed in unmasked windows.
    pub max_clipped_fraction: f32,
    /// Clone detection settings (honors `illumination_invariant`).
    pub clone_config: CloneDetectionConfig,
    /// Normalized `[0.0, 1.0]` threshold above which a detector marks a tile active.
    pub active_threshold: f32,
}

impl Default for ConsensusConfig {
    fn default() -> Self {
        Self {
            noise_block_size: DEFAULT_NOISE_BLOCK_SIZE,
            noise_stride: DEFAULT_HARDENED_STRIDE,
            multiscale_block_size: DEFAULT_MULTISCALE_BLOCK_SIZE,
            multiscale_stride: DEFAULT_MULTISCALE_STRIDE,
            spectrum_block_size: DEFAULT_SPECTRUM_BLOCK_SIZE,
            spectrum_stride: DEFAULT_SPECTRUM_STRIDE,
            max_clipped_fraction: DEFAULT_MAX_CLIPPED_FRACTION,
            clone_config: CloneDetectionConfig::default(),
            active_threshold: DEFAULT_CONSENSUS_THRESHOLD,
        }
    }
}

/// Pairwise Continuous Tanimoto and Sorensen-Dice agreement between two detector maps.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct DetectorAgreement {
    pub tanimoto: f32,
    pub dice: f32,
}

/// Pairwise spatial agreement scores across active detectors in a consensus run.
#[derive(Debug, Clone, Copy, Default)]
pub struct ConsensusAgreement {
    pub noise_multiscale: DetectorAgreement,
    pub noise_spectrum: DetectorAgreement,
    pub multiscale_spectrum: DetectorAgreement,
    /// Populated when clone detection identifies at least one cluster.
    pub clone_noise: Option<DetectorAgreement>,
    /// Populated when clone detection identifies at least one cluster.
    pub clone_multiscale: Option<DetectorAgreement>,
    /// Populated when clone detection identifies at least one cluster.
    pub clone_spectrum: Option<DetectorAgreement>,
    /// Mean Continuous Tanimoto across significant pairwise comparisons.
    pub mean_tanimoto: f32,
    /// Mean Sorensen-Dice across significant pairwise comparisons.
    pub mean_dice: f32,
}

/// Output of multi-detector consensus fusion combining Noise Hardened, Wavelet Multi-Scale,
/// Residual Spectrum, and Clone Patch evidence on a common tile grid.
#[derive(Debug, Clone)]
pub struct ConsensusResult {
    /// Source image width in pixels.
    pub width: u32,
    /// Source image height in pixels.
    pub height: u32,
    /// Common fusion grid width in tiles.
    pub grid_width: usize,
    /// Common fusion grid height in tiles.
    pub grid_height: usize,
    /// Source image pixels represented by one tile side.
    pub cell_px: usize,
    /// Per-tile count of detectors voting active (`0..=4`).
    pub support_count: Vec<u8>,
    /// Per-tile corroborated strength in `[0.0, 1.0]` (`0.0` where fewer than 2 detectors agree).
    pub corroborated_map: Vec<f32>,
    /// Per-tile maximum single-detector evidence in `[0.0, 1.0]`.
    pub max_single_map: Vec<f32>,
    /// Sign of the multi-scale anomaly per tile (`-1` smooth/upscaled, `0`, `+1` sharp/noisy).
    pub multiscale_sign: Vec<i8>,
    /// Fraction of fusion tiles corroborated by 2+ independent detectors.
    pub corroborated_ratio: f32,
    /// Maximum detector support count observed on any tile (`0..=4`).
    pub max_support: u8,
    /// Pairwise agreement metrics across detectors.
    pub agreement: ConsensusAgreement,
    /// Underlying detector summary metrics.
    pub noise_max_z: f32,
    pub noise_edge_overlap: f32,
    pub multiscale_max_sigma: f32,
    pub multiscale_edge_overlap: f32,
    pub spectrum_map: GrayImage,
    pub spectrum_peak_ratio: f32,
    pub spectrum_grid_score: f32,
    pub spectrum_max_z: f32,
    pub clone_clusters: usize,
    pub clone_affected_ratio: f32,
    pub illum_invariant: bool,
    pub masked_blocks: usize,
    pub total_blocks: usize,
}

/// Runs Noise Hardened, Wavelet Multi-Scale, Residual Spectrum, and Clone Patch detectors,
/// sharing one À Trous `w_0`/`w_1` decomposition between the full-resolution wavelet detectors
/// and fusing their outputs on a common tile grid.
#[must_use]
pub fn analyze_consensus(luma: &GrayImage, config: ConsensusConfig) -> ConsensusResult {
    let (w, h) = luma.dimensions();
    let wi = w as usize;
    let hi = h as usize;
    let empty_spectrum = GrayImage::from_pixel(32, 32, Luma([0]));

    if wi == 0 || hi == 0 {
        return ConsensusResult {
            width: w,
            height: h,
            grid_width: 0,
            grid_height: 0,
            cell_px: 0,
            support_count: Vec::new(),
            corroborated_map: Vec::new(),
            max_single_map: Vec::new(),
            multiscale_sign: Vec::new(),
            corroborated_ratio: 0.0,
            max_support: 0,
            agreement: ConsensusAgreement::default(),
            noise_max_z: 0.0,
            noise_edge_overlap: 0.0,
            multiscale_max_sigma: 0.0,
            multiscale_edge_overlap: 0.0,
            spectrum_map: empty_spectrum,
            spectrum_peak_ratio: 1.0,
            spectrum_grid_score: 1.0,
            spectrum_max_z: 0.0,
            clone_clusters: 0,
            clone_affected_ratio: 0.0,
            illum_invariant: config.clone_config.illumination_invariant,
            masked_blocks: 0,
            total_blocks: 0,
        };
    }

    // 1. Single shared À Trous B3-spline decomposition for full-res wavelet + spectrum detectors.
    let (ms_res, ms_grid, spec_res) = if let Some((w0, w1)) = extract_atrous_w0_w1(luma) {
        let (ms_r, ms_g) = analyze_wavelet_multiscale_with_layers(
            luma,
            &w0,
            &w1,
            config.multiscale_block_size,
            config.multiscale_stride,
            config.max_clipped_fraction,
            false,
        );
        let spec_r = analyze_residual_spectrum_with_w0(
            luma,
            &w0,
            config.spectrum_block_size,
            config.spectrum_stride,
            config.max_clipped_fraction,
        );
        // Drop w0 and w1 here before running noise and clone detectors.
        (ms_r, ms_g, spec_r)
    } else {
        let empty_grid = MultiScaleTileGrid {
            signed_norm: Vec::new(),
            tile_w: 0,
            tile_h: 0,
            cell_px: 0,
            norm_denom: MIN_ZSCORE_FLOOR,
        };
        (empty_multiscale_result(w, h, 0, 0), empty_grid, empty_spectrum_result(w, h))
    };

    // 2. Run Noise Hardened (Haar HH) and Clone Patch (downscaled working buffer).
    let noise_res = analyze_noise_hardened(
        luma,
        config.noise_block_size,
        config.noise_stride,
        config.max_clipped_fraction,
    );
    let clone_res = analyze_clone_patches(luma, config.clone_config);

    // 3. Choose the finest available tile grid as the common fusion space.
    let (grid_w, grid_h, cell_px) = if noise_res.map_width > 0 && noise_res.map_height > 0 {
        (noise_res.map_width, noise_res.map_height, noise_res.map_cell_px.max(1))
    } else if ms_grid.tile_w > 0 && ms_grid.tile_h > 0 {
        (ms_grid.tile_w, ms_grid.tile_h, ms_grid.cell_px.max(1))
    } else if spec_res.map_width > 0 && spec_res.map_height > 0 {
        (spec_res.map_width, spec_res.map_height, spec_res.map_cell_px.max(1))
    } else {
        let fallback_cell = 8usize;
        (wi.div_ceil(fallback_cell), hi.div_ceil(fallback_cell), fallback_cell)
    };
    let tile_count = grid_w.saturating_mul(grid_h);

    let noise_map = resample_grid_bilinear(
        &noise_res.z_score_map,
        noise_res.map_width,
        noise_res.map_height,
        noise_res.map_cell_px,
        grid_w,
        grid_h,
        cell_px,
    );
    let ms_signed = resample_grid_bilinear(
        &ms_grid.signed_norm,
        ms_grid.tile_w,
        ms_grid.tile_h,
        ms_grid.cell_px,
        grid_w,
        grid_h,
        cell_px,
    );
    let ms_abs: Vec<f32> = ms_signed.iter().map(|&v| v.abs()).collect();
    let spec_map = resample_grid_bilinear(
        &spec_res.z_score_map,
        spec_res.map_width,
        spec_res.map_height,
        spec_res.map_cell_px,
        grid_w,
        grid_h,
        cell_px,
    );
    let clone_map = if clone_res.clusters.is_empty() {
        vec![0.0_f32; tile_count]
    } else {
        downsample_clone_mask_to_grid(&clone_res.label_mask, wi, hi, grid_w, grid_h, cell_px)
    };

    // 4. Pairwise agreement between continuous normalized detector maps.
    let pair = |a: &[f32], b: &[f32]| DetectorAgreement {
        tanimoto: continuous_tanimoto(a, b),
        dice: dice_similarity(a, b),
    };
    let noise_sig = noise_res.max_z_score >= CONSENSUS_MIN_PEAK_Z;
    let ms_sig = ms_res.max_anomaly_sigma >= CONSENSUS_MIN_PEAK_Z;
    let spec_sig = spec_res.max_deviation >= CONSENSUS_MIN_PEAK_Z;
    let clone_sig = !clone_res.clusters.is_empty();

    let noise_multiscale = pair(&noise_map, &ms_abs);
    let noise_spectrum = pair(&noise_map, &spec_map);
    let multiscale_spectrum = pair(&ms_abs, &spec_map);
    let clone_noise = clone_sig.then(|| pair(&clone_map, &noise_map));
    let clone_multiscale = clone_sig.then(|| pair(&clone_map, &ms_abs));
    let clone_spectrum = clone_sig.then(|| pair(&clone_map, &spec_map));

    let mut active_pairs = Vec::with_capacity(6);
    if noise_sig && ms_sig {
        active_pairs.push(noise_multiscale);
    }
    if noise_sig && spec_sig {
        active_pairs.push(noise_spectrum);
    }
    if ms_sig && spec_sig {
        active_pairs.push(multiscale_spectrum);
    }
    if noise_sig && let Some(p) = clone_noise {
        active_pairs.push(p);
    }
    if ms_sig && let Some(p) = clone_multiscale {
        active_pairs.push(p);
    }
    if spec_sig && let Some(p) = clone_spectrum {
        active_pairs.push(p);
    }
    let (mean_tanimoto, mean_dice) = if active_pairs.is_empty() {
        (0.0, 0.0)
    } else {
        let count = active_pairs.len() as f32;
        (
            active_pairs.iter().map(|p| p.tanimoto).sum::<f32>() / count,
            active_pairs.iter().map(|p| p.dice).sum::<f32>() / count,
        )
    };
    let agreement = ConsensusAgreement {
        noise_multiscale,
        noise_spectrum,
        multiscale_spectrum,
        clone_noise,
        clone_multiscale,
        clone_spectrum,
        mean_tanimoto,
        mean_dice,
    };

    // 5. Fuse per-tile corroboration using peak + per-tile z-score gates to suppress noise tails.
    let active_thr = config.active_threshold.clamp(0.05, 0.95);
    let noise_denom = noise_res.max_z_score.max(MIN_ZSCORE_FLOOR);
    let ms_denom = ms_grid.norm_denom.max(MIN_ZSCORE_FLOOR);
    let spec_denom = spec_res.max_deviation.max(MIN_ZSCORE_FLOOR);

    let mut support_count = Vec::with_capacity(tile_count);
    let mut corroborated_map = Vec::with_capacity(tile_count);
    let mut max_single_map = Vec::with_capacity(tile_count);
    let mut multiscale_sign = Vec::with_capacity(tile_count);
    let mut corroborated_tiles = 0_usize;
    let mut max_support = 0_u8;

    for idx in 0..tile_count {
        let nv = noise_map.get(idx).copied().unwrap_or(0.0);
        let mv_signed = ms_signed.get(idx).copied().unwrap_or(0.0);
        let mv = mv_signed.abs();
        let sv = spec_map.get(idx).copied().unwrap_or(0.0);
        let cv = clone_map.get(idx).copied().unwrap_or(0.0);

        let n_active = noise_sig && nv >= active_thr && (nv * noise_denom) >= CONSENSUS_MIN_TILE_Z;
        let m_active = ms_sig && mv >= active_thr && (mv * ms_denom) >= CONSENSUS_MIN_TILE_Z;
        let s_active = spec_sig && sv >= active_thr && (sv * spec_denom) >= CONSENSUS_MIN_TILE_Z;
        let c_active = clone_sig && cv >= active_thr;

        let mut count = 0_u8;
        let mut active_sum = 0.0_f32;
        if n_active {
            count = count.saturating_add(1);
            active_sum += nv;
        }
        if m_active {
            count = count.saturating_add(1);
            active_sum += mv;
        }
        if s_active {
            count = count.saturating_add(1);
            active_sum += sv;
        }
        if c_active {
            count = count.saturating_add(1);
            active_sum += cv;
        }

        if count > max_support {
            max_support = count;
        }
        let max_one = nv.max(mv).max(sv).max(cv);
        max_single_map.push(max_one);
        support_count.push(count);
        multiscale_sign.push(if mv_signed < -active_thr {
            -1
        } else if mv_signed > active_thr {
            1
        } else {
            0
        });

        if count >= 2 {
            corroborated_tiles = corroborated_tiles.saturating_add(1);
            let mean_active = active_sum / f32::from(count);
            let weight = (f32::from(count) / 3.0).min(1.0);
            corroborated_map.push((mean_active * (0.55 + 0.45 * weight)).clamp(0.0, 1.0));
        } else {
            corroborated_map.push(0.0);
        }
    }

    let corroborated_ratio =
        if tile_count > 0 { corroborated_tiles as f32 / tile_count as f32 } else { 0.0 };

    ConsensusResult {
        width: w,
        height: h,
        grid_width: grid_w,
        grid_height: grid_h,
        cell_px,
        support_count,
        corroborated_map,
        max_single_map,
        multiscale_sign,
        corroborated_ratio,
        max_support,
        agreement,
        noise_max_z: noise_res.max_z_score,
        noise_edge_overlap: noise_res.edge_overlap,
        multiscale_max_sigma: ms_res.max_anomaly_sigma,
        multiscale_edge_overlap: ms_res.edge_overlap,
        spectrum_map: spec_res.spectrum_map,
        spectrum_peak_ratio: spec_res.peak_ratio,
        spectrum_grid_score: spec_res.grid_score,
        spectrum_max_z: spec_res.max_deviation,
        clone_clusters: clone_res.clusters.len(),
        clone_affected_ratio: clone_res.affected_ratio,
        illum_invariant: config.clone_config.illumination_invariant,
        masked_blocks: noise_res.masked_blocks,
        total_blocks: noise_res.total_blocks,
    }
}

/// Bilinearly resamples a tile-resolution grid onto `(dst_w, dst_h)` at `dst_cell` pixels/tile.
fn resample_grid_bilinear(
    src: &[f32],
    src_w: usize,
    src_h: usize,
    src_cell: usize,
    dst_w: usize,
    dst_h: usize,
    dst_cell: usize,
) -> Vec<f32> {
    let dst_len = dst_w.saturating_mul(dst_h);
    if dst_len == 0 || src_w == 0 || src_h == 0 || src_cell == 0 || src.is_empty() {
        return vec![0.0; dst_len];
    }
    if src_w == dst_w && src_h == dst_h && src_cell == dst_cell && src.len() >= dst_len {
        return src.get(..dst_len).unwrap_or(src).to_vec();
    }

    let max_sx = (src_w.saturating_sub(1)) as f32;
    let max_sy = (src_h.saturating_sub(1)) as f32;
    let ratio = dst_cell as f32 / src_cell as f32;
    let sample = |x: usize, y: usize| -> f32 {
        src.get(y.saturating_mul(src_w).saturating_add(x)).copied().unwrap_or(0.0)
    };

    let mut out = Vec::with_capacity(dst_len);
    for dy in 0..dst_h {
        let sy = (((dy as f32) + 0.5) * ratio - 0.5).clamp(0.0, max_sy);
        let y0 = sy.floor() as usize;
        let y1 = y0.saturating_add(1).min(src_h.saturating_sub(1));
        let fy = sy - y0 as f32;
        for dx in 0..dst_w {
            let sx = (((dx as f32) + 0.5) * ratio - 0.5).clamp(0.0, max_sx);
            let x0 = sx.floor() as usize;
            let x1 = x0.saturating_add(1).min(src_w.saturating_sub(1));
            let fx = sx - x0 as f32;

            let v00 = sample(x0, y0);
            let v10 = sample(x1, y0);
            let v01 = sample(x0, y1);
            let v11 = sample(x1, y1);
            let top = v00 + (v10 - v00) * fx;
            let bot = v01 + (v11 - v01) * fx;
            out.push(top + (bot - top) * fy);
        }
    }
    out
}

/// Computes per-tile fraction `[0.0, 1.0]` of non-zero pixels from a full-res clone label mask.
fn downsample_clone_mask_to_grid(
    mask: &[u8],
    img_w: usize,
    img_h: usize,
    grid_w: usize,
    grid_h: usize,
    cell_px: usize,
) -> Vec<f32> {
    let tile_count = grid_w.saturating_mul(grid_h);
    if tile_count == 0 || img_w == 0 || img_h == 0 || cell_px == 0 || mask.is_empty() {
        return vec![0.0; tile_count];
    }

    let mut out = Vec::with_capacity(tile_count);
    for gy in 0..grid_h {
        let y0 = gy.saturating_mul(cell_px).min(img_h);
        let y1 = if gy.saturating_add(1) == grid_h {
            img_h
        } else {
            y0.saturating_add(cell_px).min(img_h)
        };
        for gx in 0..grid_w {
            let x0 = gx.saturating_mul(cell_px).min(img_w);
            let x1 = if gx.saturating_add(1) == grid_w {
                img_w
            } else {
                x0.saturating_add(cell_px).min(img_w)
            };
            let mut flagged = 0_usize;
            let mut total = 0_usize;
            for y in y0..y1 {
                let row_start = y.saturating_mul(img_w).saturating_add(x0);
                let seg_len = x1.saturating_sub(x0);
                if let Some(seg) = mask.get(row_start..row_start.saturating_add(seg_len)) {
                    for &v in seg {
                        if v != 0 {
                            flagged = flagged.saturating_add(1);
                        }
                        total = total.saturating_add(1);
                    }
                }
            }
            out.push(if total > 0 { flagged as f32 / total as f32 } else { 0.0 });
        }
    }
    out
}

/// Computes a scalar local-periodicity signature from one `n x n` 2D DCT-II tile.
fn local_periodicity_score(
    dct_tile: &[f32],
    n: usize,
    grid_bins: &[usize; 3],
    ac_buf: &mut Vec<f32>,
) -> f32 {
    ac_buf.clear();
    let mut max_ac = 0.0_f32;
    let mut grid_sum = 0.0_f64;
    let mut grid_cnt = 0usize;

    for v in 0..n {
        let row_base = v.saturating_mul(n);
        let v_on_grid = is_near_grid_bin(v, grid_bins);
        for u in 0..n {
            if u < 4 && v < 4 {
                continue;
            }
            let val = dct_tile.get(row_base.saturating_add(u)).copied().unwrap_or(0.0);
            let p = val * val;
            ac_buf.push(p);
            if p > max_ac {
                max_ac = p;
            }
            if v_on_grid || is_near_grid_bin(u, grid_bins) {
                grid_sum += f64::from(p);
                grid_cnt = grid_cnt.saturating_add(1);
            }
        }
    }

    let median_ac = median_in_place(ac_buf).max(1e-6);
    let peak_log = (max_ac / median_ac).max(1.0).ln();
    let grid_mean = if grid_cnt > 0 { (grid_sum / (grid_cnt as f64)) as f32 } else { median_ac };
    let grid_log = (grid_mean / median_ac).max(1.0).ln();
    0.55 * peak_log + 0.45 * grid_log
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Deterministic xorshift32 PRNG for reproducible synthetic test images.
    struct XorShift32(u32);

    impl XorShift32 {
        fn next_u32(&mut self) -> u32 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            self.0 = x;
            x
        }

        /// Uniform integer in `[-amp, +amp]`.
        fn signed_noise(&mut self, amp: i32) -> i32 {
            let span = (amp * 2 + 1) as u32;
            (self.next_u32() % span) as i32 - amp
        }
    }

    fn make_noisy_image(width: u32, height: u32, base: i32, amp: i32, seed: u32) -> GrayImage {
        let mut rng = XorShift32(seed);
        GrayImage::from_fn(width, height, |_, _| {
            let v = (base + rng.signed_noise(amp)).clamp(0, 255) as u8;
            Luma([v])
        })
    }

    #[test]
    fn synthetic_noiseless_splice_has_high_center_deviation() {
        // Arrange: 256x256 image with uniform baseline noise (+/-8 around 128)
        // and a 64x64 noiseless flat patch (constant 128) spliced into the center [96..160).
        let mut img = make_noisy_image(256, 256, 128, 8, 0xCAFE_BABE);
        for y in 96..160 {
            for x in 96..160 {
                img.put_pixel(x, y, Luma([128]));
            }
        }

        // Act
        let hh = haar_hh_subband(&img);
        assert_eq!(hh.dim(), (128, 128));

        let sigma_map = noise_variance_map(&hh, DEFAULT_NOISE_BLOCK_SIZE);
        assert_eq!(sigma_map.dim(), (8, 8));

        let mut all: Vec<f32> = sigma_map.iter().copied().collect();
        let global_median = median_in_place(&mut all);

        let mut center_devs = Vec::new();
        let mut bg_devs = Vec::new();
        for by in 0..8 {
            for bx in 0..8 {
                let sigma = sigma_map.get((by, bx)).copied().unwrap_or(0.0);
                let dev = (sigma - global_median).abs();
                // Center 64x64 patch [96..160) in source corresponds to block indices [3..5).
                if (3..5).contains(&by) && (3..5).contains(&bx) {
                    center_devs.push(dev);
                } else {
                    bg_devs.push(dev);
                }
            }
        }

        let mean_center = center_devs.iter().sum::<f32>() / (center_devs.len() as f32);
        let mean_bg = bg_devs.iter().sum::<f32>() / (bg_devs.len() as f32);

        // Assert: center flat splice diverges sharply from global baseline noise.
        assert!(
            mean_center > mean_bg * 4.0 && mean_center > 2.0,
            "expected center deviation ({mean_center:.3}) >> background ({mean_bg:.3}), median={global_median:.3}"
        );

        let res = analyze_noise_standard(&img, DEFAULT_NOISE_BLOCK_SIZE);
        assert_eq!(res.heatmap.dimensions(), (256, 256));
        assert!(res.heatmap.get_pixel(128, 128)[0] >= 200);
        assert!(res.heatmap.get_pixel(16, 16)[0] < 80);
    }

    #[test]
    fn synthetic_high_noise_splice_has_high_center_deviation() {
        // Arrange: 256x256 baseline (+/-8) with a 64x64 high-noise (+/-30) splice in the center.
        let mut img = make_noisy_image(256, 256, 128, 8, 0x1234_5678);
        let mut rng = XorShift32(0x9E37_79B9);
        for y in 96..160 {
            for x in 96..160 {
                let v = (128 + rng.signed_noise(30)).clamp(0, 255) as u8;
                img.put_pixel(x, y, Luma([v]));
            }
        }

        // Act
        let hh = haar_hh_subband(&img);
        let sigma_map = noise_variance_map(&hh, DEFAULT_NOISE_BLOCK_SIZE);
        let mut all: Vec<f32> = sigma_map.iter().copied().collect();
        let global_median = median_in_place(&mut all);

        let mut center_devs = Vec::new();
        let mut bg_devs = Vec::new();
        for by in 0..8 {
            for bx in 0..8 {
                let sigma = sigma_map.get((by, bx)).copied().unwrap_or(0.0);
                let dev = (sigma - global_median).abs();
                if (3..5).contains(&by) && (3..5).contains(&bx) {
                    center_devs.push(dev);
                } else {
                    bg_devs.push(dev);
                }
            }
        }

        let mean_center = center_devs.iter().sum::<f32>() / (center_devs.len() as f32);
        let mean_bg = bg_devs.iter().sum::<f32>() / (bg_devs.len() as f32);

        // Assert
        assert!(
            mean_center > mean_bg * 5.0 && mean_center > 5.0,
            "expected high-noise center deviation ({mean_center:.3}) >> background ({mean_bg:.3})"
        );
    }

    #[test]
    fn hardened_mode_masks_clipped_sky_and_localizes_splice() {
        // Arrange: 256x256 noisy image with top 64px overexposed clipped sky (255)
        // and a 48x48 flat spliced patch at [144..192, 144..192).
        let mut img = make_noisy_image(256, 256, 128, 10, 0xABCD_EF01);
        for y in 0..64 {
            for x in 0..256 {
                img.put_pixel(x, y, Luma([255]));
            }
        }
        for y in 144..192 {
            for x in 144..192 {
                img.put_pixel(x, y, Luma([128]));
            }
        }

        // Act
        let res = analyze_noise_hardened(
            &img,
            DEFAULT_NOISE_BLOCK_SIZE,
            DEFAULT_HARDENED_STRIDE,
            DEFAULT_MAX_CLIPPED_FRACTION,
        );

        // Assert: clipped sky was masked out (pixel at (128, 16) stays dark) while splice is bright.
        assert!(res.masked_blocks > 0);
        assert_eq!(res.heatmap.dimensions(), (256, 256));
        assert_eq!(res.heatmap.get_pixel(128, 16)[0], 0);
        assert!(
            res.heatmap.get_pixel(168, 168)[0] >= 180,
            "expected splice center to be bright, got {}",
            res.heatmap.get_pixel(168, 168)[0]
        );
    }

    #[test]
    fn clone_detector_finds_copied_textured_patch_and_ignores_flat_sky() {
        // Arrange: 256x256 image where top half is a smooth blue-sky-like gradient (180..220)
        // and bottom half has rich textured noise; copy a 48x48 textured patch at an odd offset.
        let mut img = GrayImage::new(256, 256);
        let mut rng = XorShift32(0x55AA_33CC);
        for y in 0..256 {
            for x in 0..256 {
                let val = if y < 112 {
                    // Smooth sky gradient (no texture)
                    (180 + (y * 40) / 112) as u8
                } else {
                    // Rich multi-frequency texture
                    let wave = ((x * 7 + y * 5) % 40) as i32 - 20;
                    (120 + wave + rng.signed_noise(25)).clamp(10, 245) as u8
                };
                img.put_pixel(x, y, Luma([val]));
            }
        }

        // Clone 48x48 patch from (24, 136) -> (151, 173) (odd dx=127, dy=37).
        for dy in 0..48 {
            for dx in 0..48 {
                let p = *img.get_pixel(24 + dx, 136 + dy);
                img.put_pixel(151 + dx, 173 + dy, p);
            }
        }

        // Act
        let res = analyze_clone_patches(&img, CloneDetectionConfig::default());

        // Assert: detected clone cluster with expected shift, both patches labeled, sky & horizon clean.
        assert!(!res.clusters.is_empty(), "expected cloned patch cluster to be detected");
        let top = res.clusters.first().copied();
        assert!(
            top.is_some_and(|c| (c.shift_dx - 127).abs() <= 2 && (c.shift_dy - 37).abs() <= 2),
            "unexpected shift vector: {:?}",
            res.clusters
        );

        let src_label = res.label_mask.get(160 * 256 + 48).copied().unwrap_or(0);
        let dst_label = res.label_mask.get(197 * 256 + 175).copied().unwrap_or(0);
        let sky_label = res.label_mask.get(40 * 256 + 100).copied().unwrap_or(0);
        let horizon_label = res.label_mask.get(104 * 256 + 100).copied().unwrap_or(0);
        assert_ne!(src_label, 0, "source patch should be flagged");
        assert_eq!(src_label, dst_label, "source and destination should share cluster ID");
        assert_eq!(sky_label, 0, "smooth sky gradient must not be flagged");
        assert_eq!(horizon_label, 0, "sky-horizon border must not be flagged");
    }

    #[test]
    fn clone_detector_finds_near_identical_perturbed_clone() {
        // Arrange: 256x256 textured image with a 48x48 patch cloned and perturbed by +/-3
        // (simulating JPEG recompression after copy-move tampering).
        let mut img = make_noisy_image(256, 256, 128, 40, 0xDEAD_BEEF);
        let mut jitter = XorShift32(0x1122_3344);
        for dy in 0..48 {
            for dx in 0..48 {
                let p = i32::from(img.get_pixel(32 + dx, 32 + dy)[0]);
                let noisy = (p + jitter.signed_noise(3)).clamp(0, 255) as u8;
                img.put_pixel(140 + dx, 150 + dy, Luma([noisy]));
            }
        }

        // Act
        let res = analyze_clone_patches(&img, CloneDetectionConfig::default());

        // Assert
        assert!(!res.clusters.is_empty(), "expected near-identical clone cluster to be detected");
        assert!(
            res.clusters
                .iter()
                .any(|c| (c.shift_dx - 108).abs() <= 2 && (c.shift_dy - 118).abs() <= 2),
            "expected shift (~108, ~118), got {:?}",
            res.clusters
        );
    }

    #[test]
    fn clone_detector_produces_zero_false_positives_on_flat_and_gradient_sky() {
        // Arrange: smooth sky gradient + sharp horizon line + uniform ground (no cloned objects).
        let img = GrayImage::from_fn(256, 256, |x, y| {
            let v = if y < 128 { 200u8 } else { (80 + ((x + y) / 10).min(40)) as u8 };
            Luma([v])
        });

        // Act
        let res = analyze_clone_patches(&img, CloneDetectionConfig::default());

        // Assert
        assert!(
            res.clusters.is_empty(),
            "flat/gradient/horizon image should have 0 clone clusters"
        );
        assert_eq!(res.textured_blocks, 0);
        assert_eq!(res.affected_ratio, 0.0);
    }

    #[test]
    fn multiscale_detects_upscaled_patch_as_negative_and_noisy_patch_as_positive() {
        // Arrange: 256x256 noisy image (amp 14) with:
        // - Top-left 64x64 patch [16..80)x[16..80): 2x upscaled noise (smoothed w_0, intact w_1)
        // - Bottom-right 64x64 patch [160..224)x[160..224): excess high-frequency noise (amp 36)
        let mut img = make_noisy_image(256, 256, 128, 14, 0xA1B2_C3D4);
        let coarse = make_noisy_image(32, 32, 128, 22, 0x5566_7788);
        for dy in 0..64u32 {
            for dx in 0..64u32 {
                let p = coarse.get_pixel(dx / 2, dy / 2)[0];
                img.put_pixel(16 + dx, 16 + dy, Luma([p]));
            }
        }
        let mut hi_rng = XorShift32(0x99AA_BBCC);
        for dy in 0..64u32 {
            for dx in 0..64u32 {
                let v = (128 + hi_rng.signed_noise(36)).clamp(0, 255) as u8;
                img.put_pixel(160 + dx, 160 + dy, Luma([v]));
            }
        }

        // Act
        let res = analyze_wavelet_multiscale(
            &img,
            DEFAULT_MULTISCALE_BLOCK_SIZE,
            DEFAULT_MULTISCALE_STRIDE,
            DEFAULT_MAX_CLIPPED_FRACTION,
        );

        let region_mean = |x0: u32, y0: u32, x1: u32, y1: u32| -> f32 {
            let mut sum = 0.0_f32;
            let mut cnt = 0usize;
            for y in y0..y1 {
                for x in x0..x1 {
                    let idx = (y * 256 + x) as usize;
                    sum += res.signed_map.get(idx).copied().unwrap_or(0.0);
                    cnt += 1;
                }
            }
            if cnt > 0 { sum / cnt as f32 } else { 0.0 }
        };

        let upscaled_mean = region_mean(24, 24, 72, 72);
        let noisy_mean = region_mean(168, 168, 216, 216);
        let bg_mean = region_mean(168, 24, 232, 88);

        // Assert
        assert!(
            upscaled_mean < -0.35,
            "expected upscaled/smoothed splice to score strongly negative, got {upscaled_mean:.3}"
        );
        assert!(
            noisy_mean > 0.35,
            "expected excess HF noise splice to score strongly positive, got {noisy_mean:.3}"
        );
        assert!(bg_mean.abs() < 0.25, "expected authentic background near 0, got {bg_mean:.3}");
        assert!(res.global_median_s0 > 0.0);
        assert!(res.global_scale_ratio > 0.0);
    }

    #[test]
    fn multiscale_masks_clipped_sky_while_highlighting_smoothed_splice() {
        // Arrange: top 80 rows pure clipped white sky (255), bottom rows noisy with a smoothed splice
        let mut img = make_noisy_image(256, 256, 120, 14, 0x3344_5566);
        for y in 0..80 {
            for x in 0..256 {
                img.put_pixel(x, y, Luma([255]));
            }
        }
        for y in 140..204 {
            for x in 96..160 {
                img.put_pixel(x, y, Luma([120]));
            }
        }

        // Act
        let res = analyze_wavelet_multiscale(
            &img,
            DEFAULT_MULTISCALE_BLOCK_SIZE,
            DEFAULT_MULTISCALE_STRIDE,
            DEFAULT_MAX_CLIPPED_FRACTION,
        );

        let mut sky_abs_sum = 0.0_f32;
        let mut sky_cnt = 0usize;
        for y in 0..48 {
            for x in 0..256 {
                sky_abs_sum +=
                    res.signed_map.get((y * 256 + x) as usize).copied().unwrap_or(0.0).abs();
                sky_cnt += 1;
            }
        }
        let sky_mean_abs = sky_abs_sum / sky_cnt as f32;

        let mut splice_sum = 0.0_f32;
        let mut splice_cnt = 0usize;
        for y in 152..192 {
            for x in 108..148 {
                splice_sum += res.signed_map.get((y * 256 + x) as usize).copied().unwrap_or(0.0);
                splice_cnt += 1;
            }
        }
        let splice_mean = splice_sum / splice_cnt as f32;

        // Assert
        assert!(res.masked_blocks > 0, "expected clipped sky blocks to be masked");
        assert!(
            sky_mean_abs < 0.05,
            "expected clipped sky to stay unhighlighted, got {sky_mean_abs:.3}"
        );
        assert!(
            splice_mean < -0.45,
            "expected smoothed splice to score strongly negative, got {splice_mean:.3}"
        );
    }

    #[test]
    fn residual_spectrum_detects_8x8_periodic_grid_and_localized_periodic_splice() {
        // Arrange A: smooth gradient + noise vs. same image with an 8x8 periodic grid overlay.
        let base_grad = GrayImage::from_fn(256, 256, |x, y| {
            let grad = ((x + y) / 4).min(120) as i32 + 60;
            Luma([grad.clamp(0, 255) as u8])
        });
        let mut rng_a = XorShift32(0x1357_2468);
        let clean = GrayImage::from_fn(256, 256, |x, y| {
            let b = i32::from(base_grad.get_pixel(x, y)[0]);
            Luma([(b + rng_a.signed_noise(5)).clamp(0, 255) as u8])
        });
        let mut gridded = clean.clone();
        for y in 0..256u32 {
            for x in 0..256u32 {
                if x % 8 == 0 || y % 8 == 0 {
                    let b = i32::from(gridded.get_pixel(x, y)[0]);
                    gridded.put_pixel(x, y, Luma([(b + 10).clamp(0, 255) as u8]));
                }
            }
        }

        // Act A
        let res_clean = analyze_residual_spectrum(
            &clean,
            DEFAULT_SPECTRUM_BLOCK_SIZE,
            DEFAULT_SPECTRUM_STRIDE,
            DEFAULT_MAX_CLIPPED_FRACTION,
        );
        let res_grid = analyze_residual_spectrum(
            &gridded,
            DEFAULT_SPECTRUM_BLOCK_SIZE,
            DEFAULT_SPECTRUM_STRIDE,
            DEFAULT_MAX_CLIPPED_FRACTION,
        );

        // Assert A: w_0 pre-filtering strips the smooth gradient so 8x8 periodicity spikes sharply
        assert!(
            res_grid.grid_score > res_clean.grid_score * 2.0,
            "expected 8x8 grid score to rise sharply: clean={:.2}, gridded={:.2}",
            res_clean.grid_score,
            res_grid.grid_score
        );
        assert!(
            res_grid.peak_ratio > res_clean.peak_ratio * 2.0,
            "expected global peak ratio to jump on periodic grid: clean={:.2}, gridded={:.2}",
            res_clean.peak_ratio,
            res_grid.peak_ratio
        );

        // Arrange B: localized 64x64 periodic checkerboard/grid splice inside authentic noise
        let mut spliced = make_noisy_image(256, 256, 128, 12, 0x2468_ACE0);
        for y in 96..160u32 {
            for x in 96..160u32 {
                let periodic = if x % 8 == 0 || y % 8 == 0 { 16 } else { -2 };
                let b = i32::from(spliced.get_pixel(x, y)[0]);
                spliced.put_pixel(x, y, Luma([(b + periodic).clamp(0, 255) as u8]));
            }
        }

        // Act B
        let res_splice = analyze_residual_spectrum(
            &spliced,
            DEFAULT_SPECTRUM_BLOCK_SIZE,
            DEFAULT_SPECTRUM_STRIDE,
            DEFAULT_MAX_CLIPPED_FRACTION,
        );

        let mean_heat = |x0: u32, y0: u32, x1: u32, y1: u32| -> f32 {
            let mut s = 0.0_f32;
            let mut n = 0usize;
            for y in y0..y1 {
                for x in x0..x1 {
                    s += f32::from(res_splice.heatmap.get_pixel(x, y)[0]);
                    n += 1;
                }
            }
            if n > 0 { s / n as f32 } else { 0.0 }
        };

        let center_heat = mean_heat(104, 104, 152, 152);
        let corner_heat = mean_heat(8, 8, 64, 64);

        // Assert B
        assert!(
            center_heat > corner_heat + 40.0,
            "expected periodic splice to stand out on spatial heatmap: center={center_heat:.1}, corner={corner_heat:.1}"
        );
    }

    #[test]
    fn illumination_invariant_clone_detects_relit_and_contrast_shifted_patch() {
        // Arrange: 256x256 textured scene with a 48x48 patch copied and modified by both
        // contrast scaling (0.65x) and brightness darkening (-42).
        let mut img = make_noisy_image(256, 256, 150, 48, 0xCAFE_1234);
        for dy in 0..48u32 {
            for dx in 0..48u32 {
                let orig = f32::from(img.get_pixel(28 + dx, 28 + dy)[0]);
                let relit = ((orig - 150.0) * 0.65 + 108.0).round().clamp(0.0, 255.0) as u8;
                img.put_pixel(148 + dx, 156 + dy, Luma([relit]));
            }
        }

        // Act: standard raw-luma clone misses the relit copy; illumination-invariant detects it.
        let res_raw = analyze_clone_patches(&img, CloneDetectionConfig::default());
        let res_illum = analyze_clone_patches(
            &img,
            CloneDetectionConfig {
                illumination_invariant: true,
                ..CloneDetectionConfig::default()
            },
        );

        // Assert
        assert!(
            res_raw.clusters.is_empty(),
            "raw-luma clone should miss heavily darkened/contrast-shifted patch"
        );
        assert!(
            !res_illum.clusters.is_empty(),
            "illumination-invariant clone should detect relit and contrast-shifted patch"
        );
        assert!(
            res_illum
                .clusters
                .iter()
                .any(|c| (c.shift_dx - 120).abs() <= 2 && (c.shift_dy - 128).abs() <= 2),
            "expected shift (~120, ~128), got {:?}",
            res_illum.clusters
        );
    }

    #[test]
    fn illumination_invariant_clone_produces_zero_false_positives_on_flat_and_gradient_sky() {
        let img = GrayImage::from_fn(256, 256, |x, y| {
            let v = if y < 128 { 200u8 } else { (80 + ((x + y) / 10).min(40)) as u8 };
            Luma([v])
        });

        let res = analyze_clone_patches(
            &img,
            CloneDetectionConfig {
                illumination_invariant: true,
                ..CloneDetectionConfig::default()
            },
        );

        assert!(
            res.clusters.is_empty(),
            "flat/gradient/horizon image should have 0 illumination-invariant clone clusters"
        );
        assert_eq!(res.affected_ratio, 0.0);
    }

    #[test]
    fn noise_detectors_stay_calm_on_uniform_noisy_image() {
        // Tiny uniform noise ripples stay strongly attenuated by the scale and 2.5 sigma floors.
        let subtle = make_noisy_image(256, 256, 128, 1, 0x7F4A_7C15);
        let subtle_std = analyze_noise_standard(&subtle, DEFAULT_NOISE_BLOCK_SIZE);
        let subtle_hard = analyze_noise_hardened(
            &subtle,
            DEFAULT_NOISE_BLOCK_SIZE,
            DEFAULT_HARDENED_STRIDE,
            DEFAULT_MAX_CLIPPED_FRACTION,
        );
        let subtle_max_std = subtle_std.heatmap.as_raw().iter().copied().max().unwrap_or(0);
        let subtle_max_hard = subtle_hard.heatmap.as_raw().iter().copied().max().unwrap_or(0);
        assert!(
            subtle_max_std < 120 && subtle_max_hard < 120,
            "subtle uniform noise stretched: std={subtle_max_std} hard={subtle_max_hard}"
        );

        // Moderate uniform noise stays below the 3.5 sigma alarm threshold with calm mean output.
        let img = make_noisy_image(256, 256, 128, 8, 0x7F4A_7C15);
        let res_std = analyze_noise_standard(&img, DEFAULT_NOISE_BLOCK_SIZE);
        let res_hard = analyze_noise_hardened(
            &img,
            DEFAULT_NOISE_BLOCK_SIZE,
            DEFAULT_HARDENED_STRIDE,
            DEFAULT_MAX_CLIPPED_FRACTION,
        );

        let mean_std: f32 = res_std.heatmap.as_raw().iter().map(|&p| f32::from(p)).sum::<f32>()
            / (res_std.heatmap.as_raw().len() as f32);
        let mean_hard: f32 = res_hard.heatmap.as_raw().iter().map(|&p| f32::from(p)).sum::<f32>()
            / (res_hard.heatmap.as_raw().len() as f32);
        assert!(
            res_std.max_z_score < 3.5
                && res_hard.max_z_score < 3.5
                && mean_std < 100.0
                && mean_hard < 100.0,
            "uniform noise not calm: std(mean={mean_std:.1}, max_z={:.2}) hard(mean={mean_hard:.1}, max_z={:.2})",
            res_std.max_z_score,
            res_hard.max_z_score
        );
        assert_eq!(res_std.z_score_map.len(), res_std.map_width * res_std.map_height);
        assert_eq!(res_hard.z_score_map.len(), res_hard.map_width * res_hard.map_height);
        assert!(res_std.z_score_map.iter().all(|&v| v.is_finite() && (0.0..=1.0).contains(&v)));
        assert!(res_hard.z_score_map.iter().all(|&v| v.is_finite() && (0.0..=1.0).contains(&v)));
    }

    #[test]
    fn residual_spectrum_exposes_normalized_z_score_map() {
        let mut spliced = make_noisy_image(256, 256, 128, 12, 0x2468_ACE0);
        for y in 96..160u32 {
            for x in 96..160u32 {
                let periodic = if x % 8 == 0 || y % 8 == 0 { 16 } else { -2 };
                let b = i32::from(spliced.get_pixel(x, y)[0]);
                spliced.put_pixel(x, y, Luma([(b + periodic).clamp(0, 255) as u8]));
            }
        }

        let res = analyze_residual_spectrum(
            &spliced,
            DEFAULT_SPECTRUM_BLOCK_SIZE,
            DEFAULT_SPECTRUM_STRIDE,
            DEFAULT_MAX_CLIPPED_FRACTION,
        );

        assert_eq!(res.z_score_map.len(), res.map_width * res.map_height);
        assert!(res.map_width > 0 && res.map_height > 0 && res.map_cell_px > 0);
        assert!(res.z_score_map.iter().all(|&v| v.is_finite() && (0.0..=1.0).contains(&v)));
        let max_z_norm = res.z_score_map.iter().copied().fold(0.0_f32, f32::max);
        let max_heat_norm =
            f32::from(res.heatmap.as_raw().iter().copied().max().unwrap_or(0)) / 255.0;
        assert!(
            (max_z_norm - max_heat_norm).abs() <= 0.02,
            "z_score_map peak ({max_z_norm:.3}) diverged from heatmap ({max_heat_norm:.3})"
        );
    }

    #[test]
    fn edge_overlap_distinguishes_sharp_edges_from_interior_splice() {
        // High-contrast diagonal and 2px grid strokes on low-noise background so Haar HH and w_0
        // actually fire on real edge structure (pure axis-aligned bars produce zero HH residual).
        let edged = GrayImage::from_fn(256, 256, |x, y| {
            let in_patch = (80..176).contains(&x) && (80..176).contains(&y);
            let stroke = in_patch && (((x + y) % 6 < 2) || (x % 8 < 2 && y % 4 < 2));
            Luma([if stroke { 240 } else { 40 }])
        });

        // Uniform noise image with an interior smooth flat splice (low interior edge energy).
        let mut spliced = make_noisy_image(256, 256, 128, 12, 0xBEEF_CAFE);
        for y in 64..192u32 {
            for x in 64..192u32 {
                spliced.put_pixel(x, y, Luma([128]));
            }
        }

        let flat = GrayImage::from_pixel(128, 128, Luma([128]));

        let h_edged = analyze_noise_hardened(
            &edged,
            DEFAULT_NOISE_BLOCK_SIZE,
            DEFAULT_HARDENED_STRIDE,
            DEFAULT_MAX_CLIPPED_FRACTION,
        );
        let h_spliced = analyze_noise_hardened(
            &spliced,
            DEFAULT_NOISE_BLOCK_SIZE,
            DEFAULT_HARDENED_STRIDE,
            DEFAULT_MAX_CLIPPED_FRACTION,
        );
        let h_flat = analyze_noise_hardened(
            &flat,
            DEFAULT_NOISE_BLOCK_SIZE,
            DEFAULT_HARDENED_STRIDE,
            DEFAULT_MAX_CLIPPED_FRACTION,
        );
        let m_edged = analyze_wavelet_multiscale(
            &edged,
            DEFAULT_MULTISCALE_BLOCK_SIZE,
            DEFAULT_MULTISCALE_STRIDE,
            DEFAULT_MAX_CLIPPED_FRACTION,
        );
        let m_spliced = analyze_wavelet_multiscale(
            &spliced,
            DEFAULT_MULTISCALE_BLOCK_SIZE,
            DEFAULT_MULTISCALE_STRIDE,
            DEFAULT_MAX_CLIPPED_FRACTION,
        );

        assert!(
            h_edged.edge_overlap > h_spliced.edge_overlap,
            "hardened edge_overlap: edged={:.3} vs spliced={:.3}",
            h_edged.edge_overlap,
            h_spliced.edge_overlap
        );
        assert!(
            m_edged.edge_overlap > m_spliced.edge_overlap,
            "multiscale edge_overlap: edged={:.3} vs spliced={:.3}",
            m_edged.edge_overlap,
            m_spliced.edge_overlap
        );
        assert!(h_flat.edge_overlap.is_finite() && (0.0..=1.0).contains(&h_flat.edge_overlap));
    }

    #[test]
    fn consensus_corroborates_splice_and_stays_calm_on_uniform_noise() {
        // Uniform noise image: peak z-scores stay below CONSENSUS_MIN_PEAK_Z -> zero corroboration.
        let clean = make_noisy_image(256, 256, 128, 8, 0x7F4A_7C15);
        let res_clean = analyze_consensus(&clean, ConsensusConfig::default());
        assert_eq!(res_clean.grid_width * res_clean.grid_height, res_clean.support_count.len());
        assert_eq!(res_clean.corroborated_ratio, 0.0);
        assert!(res_clean.max_support <= 1);
        assert_eq!(res_clean.agreement.clone_noise, None);

        // Noisy image with a 64x64 flat+periodic splice in the center: noise, multi-scale, and
        // spectrum detectors all fire inside the splice region.
        let mut spliced = make_noisy_image(256, 256, 128, 14, 0x1122_3344);
        for y in 96..160u32 {
            for x in 96..160u32 {
                let periodic = if x % 8 == 0 || y % 8 == 0 { 16 } else { 0 };
                spliced.put_pixel(x, y, Luma([(128 + periodic).clamp(0, 255) as u8]));
            }
        }
        let res_spliced = analyze_consensus(&spliced, ConsensusConfig::default());
        assert!(
            res_spliced.corroborated_ratio > 0.01 && res_spliced.max_support >= 2,
            "expected corroborated splice: ratio={:.4}, max_support={}, n_z={:.2}, m_z={:.2}, s_z={:.2}",
            res_spliced.corroborated_ratio,
            res_spliced.max_support,
            res_spliced.noise_max_z,
            res_spliced.multiscale_max_sigma,
            res_spliced.spectrum_max_z
        );
        assert!(
            res_spliced.agreement.mean_tanimoto > 0.15 && res_spliced.agreement.mean_dice > 0.25,
            "expected positive agreement: tanimoto={:.3}, dice={:.3}",
            res_spliced.agreement.mean_tanimoto,
            res_spliced.agreement.mean_dice
        );
        assert!(res_spliced.agreement.mean_tanimoto <= res_spliced.agreement.mean_dice + 1e-5);
    }

    #[test]
    fn consensus_propagates_clone_illumination_invariant_flag() {
        let mut img = GrayImage::new(256, 256);
        let mut rng = XorShift32(0x4242_1337);
        for y in 0..256u32 {
            for x in 0..256u32 {
                let wave = (((x * 7 + y * 5) % 40) as i32) - 20;
                let v = (115 + wave + rng.signed_noise(22)).clamp(10, 245) as u8;
                img.put_pixel(x, y, Luma([v]));
            }
        }
        // Copy a 48x48 patch with +35 brightness shift (invisible to raw clone, caught when illum-invariant).
        for dy in 0..48u32 {
            for dx in 0..48u32 {
                let src = i32::from(img.get_pixel(24 + dx, 40 + dy)[0]);
                img.put_pixel(152 + dx, 148 + dy, Luma([(src + 35).clamp(0, 255) as u8]));
            }
        }

        let res_raw = analyze_consensus(
            &img,
            ConsensusConfig {
                clone_config: CloneDetectionConfig {
                    illumination_invariant: false,
                    ..CloneDetectionConfig::default()
                },
                ..ConsensusConfig::default()
            },
        );
        let res_illum = analyze_consensus(
            &img,
            ConsensusConfig {
                clone_config: CloneDetectionConfig {
                    illumination_invariant: true,
                    ..CloneDetectionConfig::default()
                },
                ..ConsensusConfig::default()
            },
        );

        assert!(!res_raw.illum_invariant);
        assert!(res_illum.illum_invariant);
        assert!(
            res_illum.clone_clusters > 0 && res_illum.clone_affected_ratio > 0.0,
            "expected illum-invariant consensus to detect relit clone"
        );
        assert!(res_illum.agreement.clone_noise.is_some());
    }

    #[test]
    fn clone_descriptor_perturbation_boundary_probe() {
        // Textured background with a 48x48 copied patch subjected to moderate JPEG-like
        // quantization (step 8) plus additive uniform noise (+/-6).
        let mut img = GrayImage::new(256, 256);
        let mut rng = XorShift32(0x600D_F00D);
        for y in 0..256u32 {
            for x in 0..256u32 {
                let wave = (((x * 7 + y * 5) % 40) as i32) - 20;
                let v = (120 + wave + rng.signed_noise(22)).clamp(10, 245) as u8;
                img.put_pixel(x, y, Luma([v]));
            }
        }
        let mut p_rng = XorShift32(0x1357_9BDF);
        for dy in 0..48u32 {
            for dx in 0..48u32 {
                let src = i32::from(img.get_pixel(24 + dx, 40 + dy)[0]);
                let quant = ((src + 4) / 8) * 8;
                let perturbed = (quant + p_rng.signed_noise(6)).clamp(0, 255) as u8;
                img.put_pixel(152 + dx, 148 + dy, Luma([perturbed]));
            }
        }

        let res_default = analyze_clone_patches(&img, CloneDetectionConfig::default());
        assert!(
            !res_default.clusters.is_empty(),
            "clone detector missed quantized+noisy clone under default LEX_SEARCH_WINDOW={LEX_SEARCH_WINDOW} (textured_blocks={})",
            res_default.textured_blocks
        );
    }
}

//! Digital image forensics detectors.
//!
//! Provides three blind tampering detectors operating on 8-bit grayscale luminance (`GrayImage`):
//!
//! 1. **Mahdian & Saic Blind Local Noise Inconsistency (Standard)**: extracts the level-1 2D Haar
//!    wavelet `HH` diagonal subband, estimates local Gaussian noise standard deviation per
//!    non-overlapping block via the Median Absolute Deviation (MAD) estimator, and builds a global
//!    baseline deviation heatmap.
//! 2. **Mahdian & Saic (Hardened)**: extends the baseline detector with saturation masking
//!    (excluding windows where more than 5% of source pixels are clipped to `0` or `255`) and
//!    overlapping sliding windows (default stride `4` over `16x16` `HH` blocks) for sharper
//!    localization along irregular splice boundaries.
//! 3. **Clone Patch Detection (Copy-Move)**: detects copied identical or near-identical patches via
//!    quantized low-frequency 2D DCT descriptors, lexicographic neighbor matching, sub-stride
//!    direct pixel verification, and shift-vector clustering while filtering out flat or smoothly
//!    graded regions such as skies.

use std::collections::HashMap;

use image::{GrayImage, Luma};
use ndarray::Array2;
use rayon::prelude::*;

/// Default block side in the `HH` subband (`16x16` `HH` samples = `32x32` source pixels).
pub const DEFAULT_NOISE_BLOCK_SIZE: usize = 16;

/// Default sliding-window stride in the `HH` subband for hardened noise analysis
/// (`4` `HH` samples = `8` source pixels).
pub const DEFAULT_HARDENED_STRIDE: usize = 4;

/// Default maximum fraction of clipped (`0` or `255`) source pixels allowed in an unmasked window.
pub const DEFAULT_MAX_CLIPPED_FRACTION: f32 = 0.05;

/// 75th percentile of the standard normal distribution used to convert MAD to Gaussian sigma.
const NORMAL_MAD_SCALE: f32 = 0.6745;

/// Epsilon below which maximum deviation is treated as uniform zero.
const DEVIATION_EPSILON: f32 = 1e-6;

/// Output of the Mahdian & Saic local noise inconsistency detector.
#[derive(Debug, Clone)]
pub struct NoiseAnalysisResult {
    /// 8-bit grayscale deviation heatmap upscaled to the original source image dimensions.
    /// Brighter pixels indicate larger absolute deviation `|sigma - median_sigma|`.
    pub heatmap: GrayImage,
    /// Global baseline median noise standard deviation across all unmasked windows.
    pub global_median_sigma: f32,
    /// Maximum absolute deviation `max(|sigma - median_sigma|)` across all unmasked windows.
    pub max_deviation: f32,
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
            total_blocks: 0,
            masked_blocks: 0,
        };
    }

    let mut all_sigmas: Vec<f32> = sigma_map.iter().copied().collect();
    let global_median_sigma = median_in_place(&mut all_sigmas);

    let mut deviations = Vec::with_capacity(total_blocks);
    let mut max_deviation = 0.0_f32;
    for &sigma in &sigma_map {
        let dev = (sigma - global_median_sigma).abs();
        if dev > max_deviation {
            max_deviation = dev;
        }
        deviations.push(dev);
    }

    let src_block = block_size.saturating_mul(2).max(1);
    let heatmap =
        upscale_deviation_grid(&deviations, grid_w, grid_h, max_deviation, src_block, w, h);

    NoiseAnalysisResult {
        heatmap,
        global_median_sigma,
        max_deviation,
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
            total_blocks,
            masked_blocks,
        };
    }

    let global_median_sigma = median_in_place(&mut valid_sigmas);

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

    let mut tile_devs = Vec::with_capacity(tile_count);
    let mut max_deviation = 0.0_f32;
    for (&sum, &cnt) in dev_sum.iter().zip(dev_cnt.iter()) {
        let avg = if cnt > 0 { sum / (cnt as f32) } else { 0.0 };
        if avg > max_deviation {
            max_deviation = avg;
        }
        tile_devs.push(avg);
    }

    let src_tile = eff_stride.saturating_mul(2).max(1);
    let heatmap = upscale_deviation_grid(&tile_devs, tile_w, tile_h, max_deviation, src_tile, w, h);

    NoiseAnalysisResult { heatmap, global_median_sigma, max_deviation, total_blocks, masked_blocks }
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
                let key = compute_block_dct_key(raw, ww, x, y, block_size, basis_ref);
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

                // Direct pixel-space verification with +/-1px refinement to handle
                // sub-pixel alignment shifts from downscaling large images.
                if let Some((rx2, ry2)) = verify_patch_match(
                    raw,
                    ww,
                    wh,
                    usize::from(a.x),
                    usize::from(a.y),
                    usize::from(b.x),
                    usize::from(b.y),
                    block_size,
                    max_mad,
                ) {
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
}

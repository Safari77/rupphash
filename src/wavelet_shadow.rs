//! Wavelet-based shadow contrast and HDR lifting via the À Trous Discrete Wavelet Transform.
//!
//! Operates on Rec. 709 linear-light luminance so chromaticity stays stable in lifted shadows,
//! applying:
//! - Residual-only monotonic HDR shadow lifting (preserving local micro-contrast and anchoring
//!   highlights near `1.0`),
//! - Scale-0 (`w_0`) soft-thresholding shrinkage in dark areas to suppress high-frequency shadow
//!   noise rather than amplifying it,
//! - Mid-scale (`w_1`..`w_4`) tapered local contrast boosting weighted by a smooth residual shadow
//!   mask, and
//! - Cached decomposition layers so slider changes run only a fast parallel per-pixel recomposition
//!   pass without re-running À Trous convolutions.

use std::{
    fs::{self, OpenOptions},
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
    sync::OnceLock,
};

use image::{ColorType, ImageEncoder, codecs::png::PngEncoder};
use ndarray::Array2;
use rayon::prelude::*;

use crate::image_dwt::{ATrousTransform, Kernel, WaveletLayerBuffer};

/// Default number of À Trous wavelet decomposition levels.
pub const DEFAULT_WAVELET_LEVELS: usize = 6;
/// Minimum user-selectable wavelet levels.
pub const MIN_WAVELET_LEVELS: usize = 4;
/// Maximum user-selectable wavelet levels.
pub const MAX_WAVELET_LEVELS: usize = 7;

/// Minimum allowed `shadow_lift` parameter.
pub const SHADOW_LIFT_MIN: f32 = 0.0;
/// Maximum allowed `shadow_lift` parameter.
pub const SHADOW_LIFT_MAX: f32 = 1.0;

/// Minimum allowed `shadow_detail` parameter.
pub const SHADOW_DETAIL_MIN: f32 = 0.0;
/// Maximum allowed `shadow_detail` parameter.
pub const SHADOW_DETAIL_MAX: f32 = 2.0;

/// Minimum allowed `shadow_range` mask falloff exponent.
pub const SHADOW_RANGE_MIN: f32 = 1.0;
/// Maximum allowed `shadow_range` mask falloff exponent.
pub const SHADOW_RANGE_MAX: f32 = 5.0;
/// Default `shadow_range` mask falloff exponent.
pub const SHADOW_RANGE_DEFAULT: f32 = 2.5;

/// Minimum allowed `shadow_denoise` parameter.
pub const SHADOW_DENOISE_MIN: f32 = 0.0;
/// Maximum allowed `shadow_denoise` parameter.
pub const SHADOW_DENOISE_MAX: f32 = 1.0;
/// Default `shadow_denoise` parameter.
pub const SHADOW_DENOISE_DEFAULT: f32 = 0.25;

/// Linear-light base threshold for scale-0 (`w_0`) soft-thresholding shrinkage.
const BASE_NOISE_THRESHOLD: f32 = 0.02;

/// Minimum luminance denominator when computing the `y_out / y_orig` chromaticity ratio.
const MIN_Y_DENOM: f32 = 1e-4;

/// Linear luminance below which lifted pixels smoothly taper chroma toward achromatic luminance
/// to prevent near-black sensor noise from exploding into colored speckles.
const NEAR_BLACK_THRESHOLD: f32 = 0.005;

/// Upper bound on linear RGB luminance-ratio scaling.
const MAX_CHROMA_RATIO: f32 = 8.0;

/// Mid-scale local contrast boost taper weights indexed by wavelet scale `j`.
/// Scale `0` (`w_0`) is reserved for denoising; scales `>= 5` keep unity gain (`0.0` boost) to
/// avoid broad halos.
const DETAIL_SCALE_WEIGHTS: [f32; 5] = [0.0, 0.7, 1.0, 0.85, 0.4];

/// Rec. 709 linear-light luminance coefficients.
const LUMA_R: f32 = 0.2126;
const LUMA_G: f32 = 0.7152;
const LUMA_B: f32 = 0.0722;

/// Interactive tuning parameters for wavelet shadow lifting and local contrast enhancement.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WaveletShadowParams {
    /// Master enable flag; when `false`, recomposition returns the unmodified input pixels.
    pub enabled: bool,
    /// HDR shadow lifting applied strictly to the coarse residual (`0.0..=1.0`).
    pub shadow_lift: f32,
    /// Mid-scale local contrast boost weighted by the smooth shadow mask (`0.0..=2.0`).
    pub shadow_detail: f32,
    /// Falloff exponent `p` controlling how tightly the mask focuses on shadows (`1.0..=5.0`).
    pub shadow_range: f32,
    /// Scale-0 soft-thresholding noise suppression strength in shadows (`0.0..=1.0`).
    pub shadow_denoise: f32,
    /// Requested À Trous decomposition depth (`4..=7`).
    pub levels: usize,
}

impl Default for WaveletShadowParams {
    fn default() -> Self {
        Self {
            enabled: false,
            shadow_lift: 0.0,
            shadow_detail: 0.0,
            shadow_range: SHADOW_RANGE_DEFAULT,
            shadow_denoise: SHADOW_DENOISE_DEFAULT,
            levels: DEFAULT_WAVELET_LEVELS,
        }
    }
}

impl WaveletShadowParams {
    /// Returns a sanitized copy with all fields clamped to valid finite bounds.
    #[must_use]
    pub fn clamped(self) -> Self {
        Self {
            enabled: self.enabled,
            shadow_lift: sanitize_clamped(self.shadow_lift, SHADOW_LIFT_MIN, SHADOW_LIFT_MAX, 0.0),
            shadow_detail: sanitize_clamped(
                self.shadow_detail,
                SHADOW_DETAIL_MIN,
                SHADOW_DETAIL_MAX,
                0.0,
            ),
            shadow_range: sanitize_clamped(
                self.shadow_range,
                SHADOW_RANGE_MIN,
                SHADOW_RANGE_MAX,
                SHADOW_RANGE_DEFAULT,
            ),
            shadow_denoise: sanitize_clamped(
                self.shadow_denoise,
                SHADOW_DENOISE_MIN,
                SHADOW_DENOISE_MAX,
                SHADOW_DENOISE_DEFAULT,
            ),
            levels: self.levels.clamp(MIN_WAVELET_LEVELS, MAX_WAVELET_LEVELS),
        }
    }

    /// Returns `true` when processing is disabled or all active adjustments are zero.
    #[must_use]
    pub fn is_noop(&self) -> bool {
        !self.enabled
            || (self.shadow_lift.abs() < 1e-6
                && self.shadow_detail.abs() < 1e-6
                && self.shadow_denoise.abs() < 1e-6)
    }

    /// Returns `true` if two parameter sets agree within UI slider precision.
    #[must_use]
    pub fn approx_eq(&self, other: &Self) -> bool {
        self.enabled == other.enabled
            && self.levels == other.levels
            && (self.shadow_lift - other.shadow_lift).abs() < 1e-4
            && (self.shadow_detail - other.shadow_detail).abs() < 1e-4
            && (self.shadow_range - other.shadow_range).abs() < 1e-4
            && (self.shadow_denoise - other.shadow_denoise).abs() < 1e-4
    }
}

/// Built-in enhancement strength presets cycled with key `8` in the GUI.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum ShadowEnhancePreset {
    /// Enhancement disabled.
    #[default]
    Off,
    /// Gentle shadow lift and crisp micro-contrast with light noise suppression.
    Subtle,
    /// Balanced HDR shadow recovery, local contrast boost, and shadow denoising.
    Medium,
    /// Strong deep-shadow recovery with pronounced contrast and stronger noise suppression.
    Strong,
}

impl ShadowEnhancePreset {
    /// All active (non-`Off`) presets in cycling order.
    pub const ALL_ACTIVE: [Self; 3] = [Self::Subtle, Self::Medium, Self::Strong];

    /// Advances to the next preset: `Off -> Subtle -> Medium -> Strong -> Off`.
    #[must_use]
    pub const fn next(self) -> Self {
        match self {
            Self::Off => Self::Subtle,
            Self::Subtle => Self::Medium,
            Self::Medium => Self::Strong,
            Self::Strong => Self::Off,
        }
    }

    /// Returns `true` if this preset enables enhancement.
    #[must_use]
    pub const fn is_active(self) -> bool {
        !matches!(self, Self::Off)
    }

    /// Short compact label for HUD buttons.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Off => "Off",
            Self::Subtle => "Subtle",
            Self::Medium => "Medium",
            Self::Strong => "Strong",
        }
    }

    /// Descriptive label for status bar messages.
    #[must_use]
    pub const fn full_name(self) -> &'static str {
        match self {
            Self::Off => "Off",
            Self::Subtle => "Subtle (Wavelet Shadow HDR)",
            Self::Medium => "Medium (Wavelet Shadow HDR)",
            Self::Strong => "Strong (Wavelet Shadow HDR)",
        }
    }

    /// Returns the default [`WaveletShadowParams`] associated with this preset.
    #[must_use]
    pub const fn params(self) -> WaveletShadowParams {
        match self {
            Self::Off => WaveletShadowParams {
                enabled: false,
                shadow_lift: 0.0,
                shadow_detail: 0.0,
                shadow_range: SHADOW_RANGE_DEFAULT,
                shadow_denoise: SHADOW_DENOISE_DEFAULT,
                levels: DEFAULT_WAVELET_LEVELS,
            },
            Self::Subtle => WaveletShadowParams {
                enabled: true,
                shadow_lift: 0.25,
                shadow_detail: 0.45,
                shadow_range: 2.8,
                shadow_denoise: 0.20,
                levels: DEFAULT_WAVELET_LEVELS,
            },
            Self::Medium => WaveletShadowParams {
                enabled: true,
                shadow_lift: 0.50,
                shadow_detail: 0.85,
                shadow_range: 2.5,
                shadow_denoise: 0.30,
                levels: DEFAULT_WAVELET_LEVELS,
            },
            Self::Strong => WaveletShadowParams {
                enabled: true,
                shadow_lift: 0.78,
                shadow_detail: 1.30,
                shadow_range: 2.2,
                shadow_denoise: 0.45,
                levels: DEFAULT_WAVELET_LEVELS,
            },
        }
    }
}

/// Cached À Trous wavelet decomposition and linear-light source buffers for one image.
///
/// Recomposition via [`Self::recompose_rgb8`] or [`Self::recompose_rgba8`] reuses these layers
/// directly without re-running the À Trous convolutions.
#[derive(Debug, Clone)]
pub struct WaveletShadowCache {
    width: u32,
    height: u32,
    requested_levels: usize,
    effective_levels: usize,
    detail_layers: Vec<Vec<f32>>,
    residual: Vec<f32>,
    linear_rgb: Vec<[f32; 3]>,
    alpha: Vec<u8>,
    orig_y: Vec<f32>,
}

impl WaveletShadowCache {
    /// Decomposes a packed 8-bit sRGB `RGB` buffer (`width * height * 3` bytes).
    ///
    /// Returns `None` if dimensions are zero or `rgb.len()` is smaller than `width * height * 3`.
    #[must_use]
    pub fn from_srgb_rgb8(width: u32, height: u32, rgb: &[u8], levels: usize) -> Option<Self> {
        let pixel_count = (width as usize).checked_mul(height as usize)?;
        if pixel_count == 0 || rgb.len() < pixel_count.checked_mul(3)? {
            return None;
        }
        let lut = srgb_u8_to_linear_lut();
        let linear_rgb: Vec<[f32; 3]> = rgb
            .as_chunks::<3>()
            .0
            .par_iter()
            .take(pixel_count)
            .map(|&[r, g, b]| [lut_lookup(lut, r), lut_lookup(lut, g), lut_lookup(lut, b)])
            .collect();
        let alpha = vec![255u8; pixel_count];
        Some(Self::from_linear_rgb(width, height, linear_rgb, alpha, levels))
    }

    /// Decomposes a packed 8-bit sRGB `RGBA` buffer (`width * height * 4` bytes).
    ///
    /// Returns `None` if dimensions are zero or `rgba.len()` is smaller than `width * height * 4`.
    #[must_use]
    pub fn from_srgb_rgba8(width: u32, height: u32, rgba: &[u8], levels: usize) -> Option<Self> {
        let pixel_count = (width as usize).checked_mul(height as usize)?;
        if pixel_count == 0 || rgba.len() < pixel_count.checked_mul(4)? {
            return None;
        }
        let lut = srgb_u8_to_linear_lut();
        let (linear_rgb, alpha): (Vec<[f32; 3]>, Vec<u8>) = rgba
            .as_chunks::<4>()
            .0
            .par_iter()
            .take(pixel_count)
            .map(|&[r, g, b, a]| ([lut_lookup(lut, r), lut_lookup(lut, g), lut_lookup(lut, b)], a))
            .unzip();
        Some(Self::from_linear_rgb(width, height, linear_rgb, alpha, levels))
    }

    /// Decomposes normalized sRGB `RGBA` float pixels (`[0.0, 1.0]` per channel, e.g. from 10/16-bit
    /// deep buffers).
    ///
    /// Returns `None` if dimensions are zero or `pixels.len() < width * height`.
    #[must_use]
    pub fn from_srgb_norm_rgba(
        width: u32,
        height: u32,
        pixels: &[[f32; 4]],
        levels: usize,
    ) -> Option<Self> {
        let pixel_count = (width as usize).checked_mul(height as usize)?;
        if pixel_count == 0 || pixels.len() < pixel_count {
            return None;
        }
        let (linear_rgb, alpha): (Vec<[f32; 3]>, Vec<u8>) = pixels
            .par_iter()
            .take(pixel_count)
            .map(|&[r, g, b, a]| {
                let lin = [srgb_to_linear_f32(r), srgb_to_linear_f32(g), srgb_to_linear_f32(b)];
                let a8 = (sanitize_unit(a) * 255.0).round() as u8;
                (lin, a8)
            })
            .unzip();
        Some(Self::from_linear_rgb(width, height, linear_rgb, alpha, levels))
    }

    fn from_linear_rgb(
        width: u32,
        height: u32,
        linear_rgb: Vec<[f32; 3]>,
        alpha: Vec<u8>,
        levels: usize,
    ) -> Self {
        let requested_levels = levels.clamp(MIN_WAVELET_LEVELS, MAX_WAVELET_LEVELS);
        let effective_levels = clamp_levels_for_dimensions(requested_levels, width, height);

        let orig_y: Vec<f32> = linear_rgb
            .par_iter()
            .map(|&[r, g, b]| (LUMA_R * r + LUMA_G * g + LUMA_B * b).clamp(0.0, 1.0))
            .collect();

        let luma_array = Array2::from_shape_vec((height as usize, width as usize), orig_y.clone())
            .unwrap_or_else(|_| Array2::zeros((height as usize, width as usize)));

        let mut detail_layers = Vec::with_capacity(effective_levels);
        let mut residual = Vec::new();

        for layer in
            ATrousTransform::from_luma_array(luma_array, effective_levels, Kernel::B3SplineKernel)
        {
            let WaveletLayerBuffer::Grayscale { data } = layer.buffer;
            let flat = if data.is_standard_layout() {
                data.into_raw_vec_and_offset().0
            } else {
                data.iter().copied().collect()
            };
            if layer.pixel_scale.is_some() {
                detail_layers.push(flat);
            } else {
                residual = flat;
            }
        }

        if residual.len() != orig_y.len() {
            residual = orig_y.clone();
        }

        Self {
            width,
            height,
            requested_levels,
            effective_levels,
            detail_layers,
            residual,
            linear_rgb,
            alpha,
            orig_y,
        }
    }

    /// Image dimensions `(width, height)` in pixels.
    #[must_use]
    pub const fn dimensions(&self) -> (u32, u32) {
        (self.width, self.height)
    }

    /// User-requested wavelet decomposition levels stored in this cache entry.
    #[must_use]
    pub const fn requested_levels(&self) -> usize {
        self.requested_levels
    }

    /// Actual À Trous decomposition levels computed after clamping for small images.
    #[must_use]
    pub const fn effective_levels(&self) -> usize {
        self.effective_levels
    }

    /// Fine-to-coarse detail layers (`w_0, w_1, ..., w_{N-1}`).
    #[must_use]
    pub fn detail_layers(&self) -> &[Vec<f32>] {
        &self.detail_layers
    }

    /// Final low-pass residual layer (`c_N`).
    #[must_use]
    pub fn residual(&self) -> &[f32] {
        &self.residual
    }

    /// Reconstructs an 8-bit sRGB `RGB` buffer (`width * height * 3` bytes) from cached layers.
    #[must_use]
    pub fn recompose_rgb8(&self, params: &WaveletShadowParams) -> Vec<u8> {
        let count = self.orig_y.len();
        let mut out = vec![0u8; count.saturating_mul(3)];
        self.recompose_rgb8_into(params, &mut out);
        out
    }

    /// Reconstructs an 8-bit sRGB `RGB` buffer in-place into `out`, reusing its allocation.
    pub fn recompose_rgb8_into(&self, params: &WaveletShadowParams, out: &mut Vec<u8>) {
        let count = self.orig_y.len();
        let needed = count.saturating_mul(3);
        out.resize(needed, 0);

        let p = params.clamped();
        if !p.enabled {
            out.par_chunks_exact_mut(3).zip(self.linear_rgb.par_iter()).for_each(
                |(dst, &[r, g, b])| {
                    if let [dr, dg, db] = dst {
                        *dr = linear_to_srgb_u8(r);
                        *dg = linear_to_srgb_u8(g);
                        *db = linear_to_srgb_u8(b);
                    }
                },
            );
            return;
        }

        let gamma = 1.0 / (1.0 + 1.8 * p.shadow_lift);
        let detail_layers = &self.detail_layers;

        out.par_chunks_exact_mut(3).enumerate().for_each(|(idx, dst)| {
            let [r, g, b] = self.recompose_pixel_linear(idx, &p, gamma, detail_layers);
            if let [dr, dg, db] = dst {
                *dr = linear_to_srgb_u8(r);
                *dg = linear_to_srgb_u8(g);
                *db = linear_to_srgb_u8(b);
            }
        });
    }

    /// Reconstructs an 8-bit sRGB `RGBA` buffer (`width * height * 4` bytes) from cached layers.
    #[must_use]
    pub fn recompose_rgba8(&self, params: &WaveletShadowParams) -> Vec<u8> {
        let count = self.orig_y.len();
        let mut out = vec![0u8; count.saturating_mul(4)];
        self.recompose_rgba8_into(params, &mut out);
        out
    }

    /// Reconstructs an 8-bit sRGB `RGBA` buffer in-place into `out`, reusing its allocation.
    pub fn recompose_rgba8_into(&self, params: &WaveletShadowParams, out: &mut Vec<u8>) {
        let count = self.orig_y.len();
        let needed = count.saturating_mul(4);
        out.resize(needed, 0);

        let p = params.clamped();
        if !p.enabled {
            out.par_chunks_exact_mut(4)
                .zip(self.linear_rgb.par_iter())
                .zip(self.alpha.par_iter())
                .for_each(|((dst, &[r, g, b]), &a)| {
                    if let [dr, dg, db, da] = dst {
                        *dr = linear_to_srgb_u8(r);
                        *dg = linear_to_srgb_u8(g);
                        *db = linear_to_srgb_u8(b);
                        *da = a;
                    }
                });
            return;
        }

        let gamma = 1.0 / (1.0 + 1.8 * p.shadow_lift);
        let detail_layers = &self.detail_layers;

        out.par_chunks_exact_mut(4).enumerate().for_each(|(idx, dst)| {
            let [r, g, b] = self.recompose_pixel_linear(idx, &p, gamma, detail_layers);
            let a = self.alpha.get(idx).copied().unwrap_or(255);
            if let [dr, dg, db, da] = dst {
                *dr = linear_to_srgb_u8(r);
                *dg = linear_to_srgb_u8(g);
                *db = linear_to_srgb_u8(b);
                *da = a;
            }
        });
    }

    #[inline]
    fn recompose_pixel_linear(
        &self,
        idx: usize,
        params: &WaveletShadowParams,
        gamma: f32,
        detail_layers: &[Vec<f32>],
    ) -> [f32; 3] {
        let c = sanitize_unit(self.residual.get(idx).copied().unwrap_or(0.0));
        let mask = (1.0 - c).powf(params.shadow_range);

        // Residual-only monotonic HDR shadow lift anchored smoothly at 0.0 and 1.0.
        let c_out = if params.shadow_lift > 0.0 && c > 0.0 {
            let c_lifted = c.powf(gamma);
            c + (c_lifted - c) * mask
        } else {
            c
        };

        // Scale-selective detail manipulation:
        // - w_0: soft-thresholding shrinkage (never boosted)
        // - w_1..=w_4: tapered local contrast boost in shadows
        // - w_5+: unity gain to prevent wide halos
        let mut detail_sum = 0.0f32;
        for (scale, layer) in detail_layers.iter().enumerate() {
            let w = layer.get(idx).copied().unwrap_or(0.0);
            let w_out = if scale == 0 {
                let thresh = params.shadow_denoise * mask * BASE_NOISE_THRESHOLD;
                if thresh > 0.0 { w.signum() * (w.abs() - thresh).max(0.0) } else { w }
            } else if let Some(&weight) = DETAIL_SCALE_WEIGHTS.get(scale) {
                w * (1.0 + params.shadow_detail * weight * mask)
            } else {
                w
            };
            detail_sum += w_out;
        }

        let y_out = sanitize_unit(c_out + detail_sum);
        let y_orig = sanitize_unit(self.orig_y.get(idx).copied().unwrap_or(0.0));
        let [r, g, b] = self.linear_rgb.get(idx).copied().unwrap_or([0.0, 0.0, 0.0]);

        let ratio = (y_out / y_orig.max(MIN_Y_DENOM)).min(MAX_CHROMA_RATIO);
        let r_scaled = r * ratio;
        let g_scaled = g * ratio;
        let b_scaled = b * ratio;

        // Guard near-black pixels against chroma noise amplification when lifting (`ratio > 1.0`),
        // while remaining an exact identity when `ratio <= 1.0`.
        let chroma_keep = if y_orig < NEAR_BLACK_THRESHOLD && ratio > 1.0 {
            let t = (y_orig / NEAR_BLACK_THRESHOLD).clamp(0.0, 1.0);
            let smooth = t * t * (3.0 - 2.0 * t);
            smooth + (1.0 - smooth) / ratio
        } else {
            1.0
        };

        [
            sanitize_unit(y_out + (r_scaled - y_out) * chroma_keep),
            sanitize_unit(y_out + (g_scaled - y_out) * chroma_keep),
            sanitize_unit(y_out + (b_scaled - y_out) * chroma_keep),
        ]
    }
}

/// Computes the maximum safe À Trous decomposition depth so `2^levels <= min(width, height)`.
#[must_use]
pub fn clamp_levels_for_dimensions(requested: usize, width: u32, height: u32) -> usize {
    let min_dim = width.min(height);
    if min_dim < 2 {
        return 0;
    }
    let max_safe = (u32::BITS - 1 - min_dim.leading_zeros()) as usize;
    requested.min(max_safe)
}

/// Evaluates the monotonic residual shadow-lifting curve for a single residual sample `c` in `[0, 1]`.
#[must_use]
pub fn lift_residual_sample(c: f32, shadow_lift: f32, shadow_range: f32) -> f32 {
    let c = sanitize_unit(c);
    let lift = sanitize_clamped(shadow_lift, SHADOW_LIFT_MIN, SHADOW_LIFT_MAX, 0.0);
    let range =
        sanitize_clamped(shadow_range, SHADOW_RANGE_MIN, SHADOW_RANGE_MAX, SHADOW_RANGE_DEFAULT);
    if lift <= 0.0 || c <= 0.0 {
        return c;
    }
    let mask = (1.0 - c).powf(range);
    let gamma = 1.0 / (1.0 + 1.8 * lift);
    let lifted = c.powf(gamma);
    sanitize_unit(c + (lifted - c) * mask)
}

/// Converts a single normalized sRGB channel value (`0.0..=1.0`) to linear light (`0.0..=1.0`).
#[inline]
#[must_use]
pub fn srgb_to_linear_f32(c: f32) -> f32 {
    let c = sanitize_unit(c);
    if c <= 0.04045 { c / 12.92 } else { ((c + 0.055) / 1.055).powf(2.4) }
}

/// Converts a single linear-light channel value (`0.0..=1.0`) to 8-bit sRGB (`0..=255`).
#[inline]
#[must_use]
pub fn linear_to_srgb_u8(c: f32) -> u8 {
    let c = sanitize_unit(c);
    let srgb = if c <= 0.003_130_8 { 12.92 * c } else { 1.055 * c.powf(1.0 / 2.4) - 0.055 };
    (sanitize_unit(srgb) * 255.0).round() as u8
}

/// Atomically exports an 8-bit RGBA image as a PNG file in `dest`'s parent directory.
///
/// Creates a unique `0600` temporary file via `O_CREAT | O_EXCL` (`OpenOptions::create_new(true)`),
/// writes the encoded PNG payload, calls `sync_all()`, and atomically renames it into place.
///
/// # Errors
///
/// Returns an [`io::Error`] if the dimensions/buffer length are invalid, temporary file creation
/// fails, PNG encoding fails, or writing/syncing/renaming fails.
pub fn export_rgba8_png_atomic(
    dest: &Path,
    width: u32,
    height: u32,
    rgba: &[u8],
) -> io::Result<()> {
    let expected = (width as usize)
        .checked_mul(height as usize)
        .and_then(|n| n.checked_mul(4))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "image dimensions overflow"))?;
    if width == 0 || height == 0 || rgba.len() != expected {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid dimensions or RGBA buffer length",
        ));
    }

    let parent =
        dest.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or_else(|| Path::new("."));
    let stem = dest.file_stem().and_then(|s| s.to_str()).unwrap_or("export");
    let pid = std::process::id();

    let mut tmp_path: Option<PathBuf> = None;
    let mut file = None;
    let mut random_bytes = [0u8; 8];
    for attempt in 0u32..32 {
        let suffix = if getrandom::fill(&mut random_bytes).is_ok() {
            u64::from_le_bytes(random_bytes)
        } else {
            u64::from(attempt)
        };
        let candidate = parent.join(format!(".{stem}.{pid}.{suffix:016x}.tmp"));
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        match opts.open(&candidate) {
            Ok(f) => {
                tmp_path = Some(candidate);
                file = Some(f);
                break;
            },
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }

    let (Some(tmp_path), Some(f)) = (tmp_path, file) else {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "could not create unique temporary export file",
        ));
    };

    let write_res = (|| -> io::Result<()> {
        let mut writer = BufWriter::new(f);
        let encoder = PngEncoder::new(&mut writer);
        encoder
            .write_image(rgba, width, height, ColorType::Rgba8.into())
            .map_err(|e| io::Error::other(format!("png encode failed: {e}")))?;
        writer.flush()?;
        let inner = writer.into_inner().map_err(io::IntoInnerError::into_error)?;
        inner.sync_all()?;
        Ok(())
    })();

    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }

    if let Err(err) = fs::rename(&tmp_path, dest) {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }

    Ok(())
}

/// Builds a non-colliding export path next to `source_path` (e.g. `photo_shadow.png`).
#[must_use]
pub fn next_export_png_path(source_path: &Path) -> PathBuf {
    let parent = source_path.parent().unwrap_or_else(|| Path::new("."));
    let stem = source_path.file_stem().and_then(|s| s.to_str()).unwrap_or("image");
    let first = parent.join(format!("{stem}_shadow.png"));
    if !first.exists() {
        return first;
    }
    for n in 1u32..10_000 {
        let candidate = parent.join(format!("{stem}_shadow_{n}.png"));
        if !candidate.exists() {
            return candidate;
        }
    }
    parent.join(format!("{stem}_shadow_export.png"))
}

#[inline]
fn sanitize_unit(v: f32) -> f32 {
    if v.is_finite() { v.clamp(0.0, 1.0) } else { 0.0 }
}

#[inline]
fn sanitize_clamped(v: f32, min: f32, max: f32, fallback: f32) -> f32 {
    if v.is_finite() { v.clamp(min, max) } else { fallback }
}

fn srgb_u8_to_linear_lut() -> &'static [f32; 256] {
    static LUT: OnceLock<[f32; 256]> = OnceLock::new();
    LUT.get_or_init(|| {
        let mut table = [0.0f32; 256];
        for (i, slot) in table.iter_mut().enumerate() {
            *slot = srgb_to_linear_f32(i as f32 / 255.0);
        }
        table
    })
}

#[inline]
fn lut_lookup(lut: &[f32; 256], v: u8) -> f32 {
    lut.get(usize::from(v)).copied().unwrap_or(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mean_and_std(values: &[f32]) -> (f32, f32) {
        if values.is_empty() {
            return (0.0, 0.0);
        }
        let n = values.len() as f32;
        let mean = values.iter().copied().sum::<f32>() / n;
        let var = values.iter().map(|&v| (v - mean).powi(2)).sum::<f32>() / n;
        (mean, var.sqrt())
    }

    fn rgb8_linear_y(rgb: &[u8]) -> Vec<f32> {
        rgb.as_chunks::<3>()
            .0
            .iter()
            .map(|&[r, g, b]| {
                let lr = srgb_to_linear_f32(f32::from(r) / 255.0);
                let lg = srgb_to_linear_f32(f32::from(g) / 255.0);
                let lb = srgb_to_linear_f32(f32::from(b) / 255.0);
                LUMA_R * lr + LUMA_G * lg + LUMA_B * lb
            })
            .collect()
    }

    #[test]
    fn zeroed_params_reconstruct_gradient_and_texture_within_one_lsb() -> Result<(), &'static str> {
        // Arrange: synthetic 64x64 colorful gradient + multi-frequency texture
        let (w, h) = (64u32, 64u32);
        let mut src = Vec::with_capacity((w * h * 3) as usize);
        for y in 0..h {
            for x in 0..w {
                let fx = x as f32 / (w - 1) as f32;
                let fy = y as f32 / (h - 1) as f32;
                let tex = 0.08 * (x as f32 * 0.6).sin() * (y as f32 * 0.45).cos();
                let r = ((0.15 + 0.7 * fx + tex).clamp(0.0, 1.0) * 255.0).round() as u8;
                let g = ((0.10 + 0.6 * fy - tex).clamp(0.0, 1.0) * 255.0).round() as u8;
                let b =
                    ((0.20 + 0.5 * (1.0 - fx) + 0.5 * tex).clamp(0.0, 1.0) * 255.0).round() as u8;
                src.extend_from_slice(&[r, g, b]);
            }
        }

        // Act: decompose and recompose with zeroed enhancement parameters
        let cache = WaveletShadowCache::from_srgb_rgb8(w, h, &src, DEFAULT_WAVELET_LEVELS)
            .ok_or("cache construction failed")?;
        let params = WaveletShadowParams {
            enabled: true,
            shadow_lift: 0.0,
            shadow_detail: 0.0,
            shadow_range: SHADOW_RANGE_DEFAULT,
            shadow_denoise: 0.0,
            levels: DEFAULT_WAVELET_LEVELS,
        };
        let out = cache.recompose_rgb8(&params);

        // Assert: every channel matches input within <= 1 LSB
        assert_eq!(out.len(), src.len());
        let max_diff = src.iter().zip(out.iter()).map(|(&a, &b)| a.abs_diff(b)).max().unwrap_or(0);
        assert!(max_diff <= 1, "expected <= 1 LSB reconstruction error, got {max_diff}");
        Ok(())
    }

    #[test]
    fn shadow_lift_and_detail_boost_dark_half_while_keeping_bright_half_stable()
    -> Result<(), &'static str> {
        // Arrange: 128x64 split image — left half dark (linear ~0.06 + wave),
        // right half bright (linear ~0.85 + wave)
        let (w, h) = (128u32, 64u32);
        let mut src = Vec::with_capacity((w * h * 3) as usize);
        for y in 0..h {
            for x in 0..w {
                let wave = (x as f32 * 0.45).sin() * (y as f32 * 0.45).cos();
                let lin = if x < w / 2 { 0.06 + 0.015 * wave } else { 0.85 + 0.03 * wave };
                let srgb = linear_to_srgb_u8(lin);
                src.extend_from_slice(&[srgb, srgb, srgb]);
            }
        }

        let cache =
            WaveletShadowCache::from_srgb_rgb8(w, h, &src, 5).ok_or("cache construction failed")?;
        let params = WaveletShadowParams {
            enabled: true,
            shadow_lift: 0.65,
            shadow_detail: 1.1,
            shadow_range: 2.5,
            shadow_denoise: 0.0,
            levels: 5,
        };

        // Act
        let out = cache.recompose_rgb8(&params);
        let y_in = rgb8_linear_y(&src);
        let y_out = rgb8_linear_y(&out);

        // Sample interior of each half (away from the split boundary at x = 64)
        let mut dark_in = Vec::new();
        let mut dark_out = Vec::new();
        let mut bright_in = Vec::new();
        let mut bright_out = Vec::new();

        for y in 8..(h - 8) {
            for x in 8..(w / 2 - 12) {
                let idx = (y * w + x) as usize;
                if let (Some(&a), Some(&b)) = (y_in.get(idx), y_out.get(idx)) {
                    dark_in.push(a);
                    dark_out.push(b);
                }
            }
            for x in (w / 2 + 12)..(w - 8) {
                let idx = (y * w + x) as usize;
                if let (Some(&a), Some(&b)) = (y_in.get(idx), y_out.get(idx)) {
                    bright_in.push(a);
                    bright_out.push(b);
                }
            }
        }

        let (dark_mean_in, dark_std_in) = mean_and_std(&dark_in);
        let (dark_mean_out, dark_std_out) = mean_and_std(&dark_out);
        let (bright_mean_in, _) = mean_and_std(&bright_in);
        let (bright_mean_out, _) = mean_and_std(&bright_out);

        // Assert: dark mean and local std both increase substantially; bright mean barely shifts
        assert!(
            dark_mean_out > dark_mean_in + 0.08,
            "expected substantial dark lift: in={dark_mean_in:.4}, out={dark_mean_out:.4}"
        );
        assert!(
            dark_std_out > dark_std_in * 1.35,
            "expected dark local contrast boost: in={dark_std_in:.4}, out={dark_std_out:.4}"
        );
        assert!(
            (bright_mean_out - bright_mean_in).abs() < 0.015,
            "expected minimal bright shift: in={bright_mean_in:.4}, out={bright_mean_out:.4}"
        );
        Ok(())
    }

    #[test]
    fn scale_zero_denoise_suppresses_high_frequency_shadow_noise() -> Result<(), &'static str> {
        // Arrange: 64x64 dark patch (linear 0.05) with alternating high-frequency checkerboard noise
        let (w, h) = (64u32, 64u32);
        let mut src = Vec::with_capacity((w * h * 3) as usize);
        for y in 0..h {
            for x in 0..w {
                let sign = if (x + y) % 2 == 0 { 1.0f32 } else { -1.0f32 };
                let lin = (0.05 + 0.012 * sign).clamp(0.0, 1.0);
                let v = linear_to_srgb_u8(lin);
                src.extend_from_slice(&[v, v, v]);
            }
        }

        let cache =
            WaveletShadowCache::from_srgb_rgb8(w, h, &src, 5).ok_or("cache construction failed")?;

        let no_denoise = WaveletShadowParams {
            enabled: true,
            shadow_lift: 0.4,
            shadow_detail: 0.6,
            shadow_range: 2.5,
            shadow_denoise: 0.0,
            levels: 5,
        };
        let with_denoise = WaveletShadowParams { shadow_denoise: 0.85, ..no_denoise };

        // Act
        let out_raw = cache.recompose_rgb8(&no_denoise);
        let out_clean = cache.recompose_rgb8(&with_denoise);

        // Measure high-frequency adjacent-pixel variance
        let hf_var = |rgb: &[u8]| -> f32 {
            let y_vals = rgb8_linear_y(rgb);
            let mut sum_sq = 0.0f32;
            let mut count = 0usize;
            for row in y_vals.chunks_exact(w as usize) {
                for pair in row.windows(2) {
                    if let [a, b] = pair {
                        let d = b - a;
                        sum_sq += d * d;
                        count += 1;
                    }
                }
            }
            if count > 0 { sum_sq / count as f32 } else { 0.0 }
        };

        let var_raw = hf_var(&out_raw);
        let var_clean = hf_var(&out_clean);

        // Assert: denoising strongly reduces high-frequency variance in shadows
        assert!(
            var_clean < var_raw * 0.25,
            "expected scale-0 denoise to cut HF noise variance: raw={var_raw:.6}, clean={var_clean:.6}"
        );
        Ok(())
    }

    #[test]
    fn edge_cases_tiny_black_white_do_not_panic_or_produce_nan() -> Result<(), &'static str> {
        let params = ShadowEnhancePreset::Strong.params();

        // 8x8 tiny image
        let tiny_rgb: Vec<u8> = (0..(8 * 8 * 3)).map(|i| ((i * 37) % 256) as u8).collect();
        let cache_tiny =
            WaveletShadowCache::from_srgb_rgb8(8, 8, &tiny_rgb, 6).ok_or("tiny cache failed")?;
        assert_eq!(cache_tiny.effective_levels(), 3);
        let out_tiny = cache_tiny.recompose_rgb8(&params);
        assert_eq!(out_tiny.len(), tiny_rgb.len());

        // 1x1 image
        let one_px = [10u8, 20, 30];
        let cache_one =
            WaveletShadowCache::from_srgb_rgb8(1, 1, &one_px, 6).ok_or("1x1 cache failed")?;
        assert_eq!(cache_one.effective_levels(), 0);
        let out_one = cache_one.recompose_rgb8(&params);
        assert_eq!(out_one.len(), 3);

        // Pure black 16x16 stays pure black
        let black = vec![0u8; 16 * 16 * 3];
        let cache_black =
            WaveletShadowCache::from_srgb_rgb8(16, 16, &black, 6).ok_or("black cache failed")?;
        let out_black = cache_black.recompose_rgb8(&params);
        assert!(out_black.iter().all(|&v| v == 0));

        // Pure white 16x16 stays pure white
        let white = vec![255u8; 16 * 16 * 3];
        let cache_white =
            WaveletShadowCache::from_srgb_rgb8(16, 16, &white, 6).ok_or("white cache failed")?;
        let out_white = cache_white.recompose_rgb8(&params);
        assert!(out_white.iter().all(|&v| v == 255));
        Ok(())
    }

    #[test]
    fn residual_lift_curve_is_monotonic_across_parameter_grid() {
        for lift_step in 0..=10 {
            let lift = lift_step as f32 * 0.1;
            for range_step in 2..=10 {
                let range = range_step as f32 * 0.5;
                let mut prev = -1.0f32;
                for i in 0..=1000 {
                    let c = i as f32 / 1000.0;
                    let y = lift_residual_sample(c, lift, range);
                    assert!(y.is_finite());
                    assert!(
                        y >= prev - 1e-6,
                        "non-monotonic curve at lift={lift}, range={range}, c={c}: {y} < {prev}"
                    );
                    prev = y;
                }
            }
        }
    }

    #[test]
    fn preset_cycles_all_levels_and_returns_to_off() {
        let mut preset = ShadowEnhancePreset::Off;
        assert!(!preset.is_active());

        preset = preset.next();
        assert_eq!(preset, ShadowEnhancePreset::Subtle);
        assert!(preset.is_active());

        preset = preset.next();
        assert_eq!(preset, ShadowEnhancePreset::Medium);
        assert!(preset.is_active());

        preset = preset.next();
        assert_eq!(preset, ShadowEnhancePreset::Strong);
        assert!(preset.is_active());

        preset = preset.next();
        assert_eq!(preset, ShadowEnhancePreset::Off);
        assert!(!preset.is_active());
    }

    #[test]
    fn atomic_png_export_writes_decodable_image() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let out_path = dir.path().join("enhanced.png");
        let rgba: Vec<u8> = [20u8, 40, 80, 255].repeat(16);

        export_rgba8_png_atomic(&out_path, 4, 4, &rgba)?;

        assert!(out_path.exists());
        let decoded = image::open(&out_path).map_err(io::Error::other)?.to_rgba8();
        assert_eq!(decoded.dimensions(), (4, 4));
        assert_eq!(decoded.as_raw(), &rgba);
        Ok(())
    }
}

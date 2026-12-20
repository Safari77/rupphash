//! Compact OKLab histogram and downsampled RGB descriptors for Stage-2 color, tint, and
//! exposure verification.

use oklab::{LinearRgb, linear_srgb_to_oklab};
use serde::{Deserialize, Serialize};

use crate::similarity::{continuous_tanimoto, weighted_jaccard};

/// Histogram bins per OKLab channel (`L`, `a`, `b`); odd count `<= 32` centers neutral gray
/// (`0.0`) on bin `15` instead of a half-bin rounding boundary while keeping serde array derive.
pub const COLOR_HIST_BINS: usize = 31;

/// Side length of the downsampled RGB thumbnail vector (`16x16x3 = 768` floats).
pub const COLOR_THUMB_SIDE: usize = 16;

/// Maximum sample grid side used when accumulating OKLab histograms from arbitrary image sizes.
const MAX_HIST_SAMPLE_SIDE: usize = 128;

/// Compact color, chroma, and exposure descriptor extracted from full-color pixels.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColorDescriptor {
    /// L1-normalized OKLab lightness histogram (`L in [0.0, 1.0]`).
    pub hist_l: [f32; COLOR_HIST_BINS],
    /// L1-normalized OKLab green-red opponent histogram (`a in [-0.3, 0.3]`).
    pub hist_a: [f32; COLOR_HIST_BINS],
    /// L1-normalized OKLab blue-yellow opponent histogram (`b in [-0.3, 0.3]`).
    pub hist_b: [f32; COLOR_HIST_BINS],
    /// Mean OKLab `[L, a, b]` over sampled pixels.
    pub mean_oklab: [f32; 3],
    /// Flattened `16x16` sRGB thumbnail values in `[0.0, 1.0]` (`R, G, B` interleaved).
    pub thumb_rgb: Vec<f32>,
}

/// Pairwise color, tint, and exposure comparison metrics between two [`ColorDescriptor`]s.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ColorSimilarity {
    /// Weighted Jaccard overlap of L1-normalized OKLab lightness histograms (`[0.0, 1.0]`).
    pub luma_jaccard: f32,
    /// Mean weighted Jaccard overlap of OKLab `a` and `b` opponent histograms (`[0.0, 1.0]`).
    pub chroma_jaccard: f32,
    /// Magnitude-sensitive Continuous Tanimoto over the `16x16` RGB thumbnails (`[0.0, 1.0]`).
    pub exposure_tanimoto: f32,
    /// Signed lightness shift `other.mean_oklab[0] - self.mean_oklab[0]`.
    pub delta_luma: f32,
}

#[inline]
fn srgb_to_linear(c: f32) -> f32 {
    if c <= 0.04045 { c / 12.92 } else { ((c + 0.055) / 1.055).powf(2.4) }
}

impl ColorDescriptor {
    /// Builds a descriptor from any full-color image via a normalized sRGB pixel reader
    /// returning `[r, g, b]` in `[0.0, 1.0]`.
    #[must_use]
    pub fn from_srgb_reader<F>(width: usize, height: usize, pixel_at: F) -> Self
    where
        F: Fn(usize, usize) -> [f32; 3],
    {
        if width == 0 || height == 0 {
            return Self {
                hist_l: [0.0; COLOR_HIST_BINS],
                hist_a: [0.0; COLOR_HIST_BINS],
                hist_b: [0.0; COLOR_HIST_BINS],
                mean_oklab: [0.0; 3],
                thumb_rgb: vec![0.0; COLOR_THUMB_SIDE * COLOR_THUMB_SIDE * 3],
            };
        }

        // 1. Sample up to 128x128 grid for OKLab histograms and mean chromaticity.
        let sample_w = width.min(MAX_HIST_SAMPLE_SIDE);
        let sample_h = height.min(MAX_HIST_SAMPLE_SIDE);
        let mut hist_l = [0.0_f32; COLOR_HIST_BINS];
        let mut hist_a = [0.0_f32; COLOR_HIST_BINS];
        let mut hist_b = [0.0_f32; COLOR_HIST_BINS];
        let mut sum_l = 0.0_f64;
        let mut sum_a = 0.0_f64;
        let mut sum_b = 0.0_f64;
        let mut count = 0_u64;
        let max_bin = (COLOR_HIST_BINS - 1) as f32;

        for sy in 0..sample_h {
            let y = (sy.saturating_mul(height) / sample_h).min(height.saturating_sub(1));
            for sx in 0..sample_w {
                let x = (sx.saturating_mul(width) / sample_w).min(width.saturating_sub(1));
                let [r, g, b] = pixel_at(x, y);
                let lr = srgb_to_linear(r.clamp(0.0, 1.0));
                let lg = srgb_to_linear(g.clamp(0.0, 1.0));
                let lb = srgb_to_linear(b.clamp(0.0, 1.0));
                let lab = linear_srgb_to_oklab(LinearRgb { r: lr, g: lg, b: lb });

                let bin_l = (lab.l.clamp(0.0, 1.0) * max_bin).round() as usize;
                // Match `gui::image::histogram` opponent bounds: [-0.3, 0.3] -> [0.0, 1.0].
                let bin_a = (((lab.a + 0.3) / 0.6).clamp(0.0, 1.0) * max_bin).round() as usize;
                let bin_b = (((lab.b + 0.3) / 0.6).clamp(0.0, 1.0) * max_bin).round() as usize;

                if let Some(slot) = hist_l.get_mut(bin_l) {
                    *slot += 1.0;
                }
                if let Some(slot) = hist_a.get_mut(bin_a) {
                    *slot += 1.0;
                }
                if let Some(slot) = hist_b.get_mut(bin_b) {
                    *slot += 1.0;
                }
                sum_l += f64::from(lab.l);
                sum_a += f64::from(lab.a);
                sum_b += f64::from(lab.b);
                count = count.saturating_add(1);
            }
        }

        let inv_count = if count > 0 { 1.0_f32 / (count as f32) } else { 0.0 };
        for v in &mut hist_l {
            *v *= inv_count;
        }
        for v in &mut hist_a {
            *v *= inv_count;
        }
        for v in &mut hist_b {
            *v *= inv_count;
        }
        let mean_oklab = if count > 0 {
            let n = count as f64;
            [(sum_l / n) as f32, (sum_a / n) as f32, (sum_b / n) as f32]
        } else {
            [0.0; 3]
        };

        // 2. Build 16x16 box-averaged sRGB thumbnail for magnitude-sensitive exposure comparison.
        let mut thumb_rgb = Vec::with_capacity(COLOR_THUMB_SIDE * COLOR_THUMB_SIDE * 3);
        for ty in 0..COLOR_THUMB_SIDE {
            let y0 = ty.saturating_mul(height) / COLOR_THUMB_SIDE;
            let y1 = ((ty.saturating_add(1)).saturating_mul(height) / COLOR_THUMB_SIDE)
                .clamp(y0.saturating_add(1), height);
            for tx in 0..COLOR_THUMB_SIDE {
                let x0 = tx.saturating_mul(width) / COLOR_THUMB_SIDE;
                let x1 = ((tx.saturating_add(1)).saturating_mul(width) / COLOR_THUMB_SIDE)
                    .clamp(x0.saturating_add(1), width);
                let step_y = (y1.saturating_sub(y0) / 4).max(1);
                let step_x = (x1.saturating_sub(x0) / 4).max(1);
                let mut sr = 0.0_f64;
                let mut sg = 0.0_f64;
                let mut sb = 0.0_f64;
                let mut cell_n = 0_u64;
                let mut y = y0;
                while y < y1 {
                    let mut x = x0;
                    while x < x1 {
                        let [r, g, b] = pixel_at(x, y);
                        sr += f64::from(r.clamp(0.0, 1.0));
                        sg += f64::from(g.clamp(0.0, 1.0));
                        sb += f64::from(b.clamp(0.0, 1.0));
                        cell_n = cell_n.saturating_add(1);
                        x = x.saturating_add(step_x);
                    }
                    y = y.saturating_add(step_y);
                }
                let inv = if cell_n > 0 { 1.0 / cell_n as f64 } else { 0.0 };
                thumb_rgb.push((sr * inv) as f32);
                thumb_rgb.push((sg * inv) as f32);
                thumb_rgb.push((sb * inv) as f32);
            }
        }

        Self { hist_l, hist_a, hist_b, mean_oklab, thumb_rgb }
    }

    /// Builds a descriptor from a packed 8-bit sRGB `RGB` byte slice (`len >= width * height * 3`).
    #[must_use]
    pub fn from_rgb8(rgb: &[u8], width: usize, height: usize) -> Self {
        Self::from_srgb_reader(width, height, |x, y| {
            let base = y.saturating_mul(width).saturating_add(x).saturating_mul(3);
            let r = f32::from(rgb.get(base).copied().unwrap_or(0)) / 255.0;
            let g = f32::from(rgb.get(base.saturating_add(1)).copied().unwrap_or(0)) / 255.0;
            let b = f32::from(rgb.get(base.saturating_add(2)).copied().unwrap_or(0)) / 255.0;
            [r, g, b]
        })
    }

    /// Compares `self` against `other` using Weighted Jaccard on OKLab histograms and
    /// magnitude-sensitive Continuous Tanimoto on the `16x16` RGB thumbnails.
    #[must_use]
    pub fn compare(&self, other: &Self) -> ColorSimilarity {
        let luma_jaccard = weighted_jaccard(&self.hist_l, &other.hist_l);
        let a_jac = weighted_jaccard(&self.hist_a, &other.hist_a);
        let b_jac = weighted_jaccard(&self.hist_b, &other.hist_b);
        let chroma_jaccard = 0.5 * (a_jac + b_jac);
        let exposure_tanimoto = continuous_tanimoto(&self.thumb_rgb, &other.thumb_rgb);
        let delta_luma = other.mean_oklab[0] - self.mean_oklab[0];
        ColorSimilarity { luma_jaccard, chroma_jaccard, exposure_tanimoto, delta_luma }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_rgb(w: usize, h: usize, f: impl Fn(usize, usize) -> [u8; 3]) -> Vec<u8> {
        let mut out = Vec::with_capacity(w * h * 3);
        for y in 0..h {
            for x in 0..w {
                out.extend_from_slice(&f(x, y));
            }
        }
        out
    }

    #[test]
    fn identical_images_score_one_and_zero_delta() {
        let img =
            make_rgb(64, 64, |x, y| [(x * 4) as u8, (y * 4) as u8, (((x + y) * 2) % 256) as u8]);
        let desc = ColorDescriptor::from_rgb8(&img, 64, 64);
        let sim = desc.compare(&desc);
        assert!((sim.luma_jaccard - 1.0).abs() < 1e-5);
        assert!((sim.chroma_jaccard - 1.0).abs() < 1e-5);
        assert!((sim.exposure_tanimoto - 1.0).abs() < 1e-5);
        assert!(sim.delta_luma.abs() < 1e-6);
    }

    #[test]
    fn exposure_shift_drops_tanimoto_more_than_chroma() {
        let base = make_rgb(64, 64, |x, y| {
            let v = (100 + ((x + y) % 100)) as u8;
            [v, v, v]
        });
        let dark = make_rgb(64, 64, |x, y| {
            let v = ((100 + ((x + y) % 100)) as f32 * 0.55) as u8;
            [v, v, v]
        });
        let sim = ColorDescriptor::from_rgb8(&base, 64, 64)
            .compare(&ColorDescriptor::from_rgb8(&dark, 64, 64));
        assert!(
            sim.exposure_tanimoto < 0.85,
            "expected exposure Tanimoto drop, got {}",
            sim.exposure_tanimoto
        );
        assert!(sim.delta_luma < -0.1, "expected negative delta_luma, got {}", sim.delta_luma);
        assert!(
            sim.chroma_jaccard > 0.99,
            "neutral darkening should preserve chroma: {}",
            sim.chroma_jaccard
        );
    }

    #[test]
    fn tint_shift_drops_chroma_jaccard() {
        let base = make_rgb(64, 64, |x, y| {
            let v = (90 + ((x * 2 + y) % 90)) as u8;
            [v, v, v]
        });
        let warm = make_rgb(64, 64, |x, y| {
            let v = (90 + ((x * 2 + y) % 90)) as i32;
            [(v + 35).clamp(0, 255) as u8, v.clamp(0, 255) as u8, (v - 35).clamp(0, 255) as u8]
        });
        let sim = ColorDescriptor::from_rgb8(&base, 64, 64)
            .compare(&ColorDescriptor::from_rgb8(&warm, 64, 64));
        assert!(
            sim.chroma_jaccard < 0.25,
            "expected sharp chroma drop, got {}",
            sim.chroma_jaccard
        );
        assert!(sim.luma_jaccard > 0.5, "expected luma mostly preserved, got {}", sim.luma_jaccard);
    }

    #[test]
    fn ok_histograms_are_rotation_invariant() {
        let a =
            make_rgb(32, 32, |x, y| [(x * 7) as u8, (y * 6) as u8, ((x * 3 + y * 5) % 256) as u8]);
        let rot90 = make_rgb(32, 32, |x, y| {
            let sx = y;
            let sy = 31 - x;
            [(sx * 7) as u8, (sy * 6) as u8, ((sx * 3 + sy * 5) % 256) as u8]
        });
        let sim = ColorDescriptor::from_rgb8(&a, 32, 32)
            .compare(&ColorDescriptor::from_rgb8(&rot90, 32, 32));
        assert!((sim.luma_jaccard - 1.0).abs() < 1e-5);
        assert!((sim.chroma_jaccard - 1.0).abs() < 1e-5);
    }
}

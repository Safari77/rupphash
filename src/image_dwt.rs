// SPDX-License-Identifier: GPL-3.0-only AND Apache-2.0
//
// Copyright 2025 Anshul Sanghi
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// -------------------------------------------------------------------------
//
// Modifications Copyright 2026 Sami Farin
//
// Modified on 2026-12-09: merged needed functions from image-dwt
// commit 147396519e45298378794ab4879b1381c99320e7 at
// https://github.com/anshap1719/image-dwt
//
//! À Trous Discrete Wavelet Transform (DWT) built on `ndarray` and `rayon`.
//!
//! Adapted from the `image-dwt` crate's API (`ATrousTransform`, `Kernel`, `WaveletLayer`,
//! `WaveletLayerBuffer`) with a parallel, allocation-frugal separable strided convolution
//! using symmetric mirror reflection at image borders.

use image::DynamicImage;
use ndarray::Array2;
use rayon::prelude::*;

/// Supported 1D separable scaling kernels for the À Trous wavelet transform.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Kernel {
    /// 3-tap linear interpolation kernel `[1/4, 1/2, 1/4]`.
    LinearInterpolationKernel,
    /// 5-tap B3-spline scaling kernel `[1/16, 1/4, 3/8, 1/4, 1/16]`.
    B3SplineKernel,
}

/// Pixel buffer stored inside a [`WaveletLayer`].
#[derive(Debug, Clone)]
pub enum WaveletLayerBuffer {
    /// Single-channel floating-point layer with shape `(height, width)`.
    Grayscale {
        /// Row-major `(height, width)` wavelet coefficients or residual intensities.
        data: Array2<f32>,
    },
}

/// A single detail or residual layer emitted by [`ATrousTransform`].
#[derive(Debug, Clone)]
pub struct WaveletLayer {
    /// Wavelet coefficients (for detail layers) or low-pass residual (for the final layer).
    pub buffer: WaveletLayerBuffer,
    /// Zero-based scale index `j` (convolution stride `2^j`), or `None` for the final residual.
    pub pixel_scale: Option<usize>,
}

impl WaveletLayer {
    /// Returns `true` if this layer is the final low-pass residual (`pixel_scale.is_none()`).
    #[must_use]
    pub const fn is_residue_layer(&self) -> bool {
        self.pixel_scale.is_none()
    }
}

/// Iterative À Trous Discrete Wavelet Transform over a 2D grayscale luminance buffer.
///
/// Yields `levels` detail layers (`pixel_scale = Some(0)..Some(levels - 1)`) followed by one
/// residual layer (`pixel_scale = None`). Their element-wise sum reconstructs the input buffer.
#[derive(Debug, Clone)]
pub struct ATrousTransform {
    current: Vec<f32>,
    scratch: Vec<f32>,
    width: usize,
    height: usize,
    levels: usize,
    kernel: Kernel,
    current_level: usize,
}

impl ATrousTransform {
    /// Creates an À Trous transform from an existing `ndarray::Array2<f32>` in `(height, width)` layout.
    #[must_use]
    pub fn from_luma_array(data: Array2<f32>, levels: usize, kernel: Kernel) -> Self {
        let (height, width) = data.dim();
        let len = height.saturating_mul(width);
        let current = if data.is_standard_layout() {
            data.into_raw_vec_and_offset().0
        } else {
            data.iter().copied().collect()
        };
        Self { current, scratch: vec![0.0; len], width, height, levels, kernel, current_level: 0 }
    }

    /// Creates an À Trous transform from a [`DynamicImage`], converting it to `f32` luma in `[0.0, 1.0]`.
    #[must_use]
    pub fn new(input: &DynamicImage, levels: usize, kernel: Kernel) -> Self {
        let luma = input.to_luma32f();
        let width = luma.width() as usize;
        let height = luma.height() as usize;
        let raw = luma.into_raw();
        let array = Array2::from_shape_vec((height, width), raw)
            .unwrap_or_else(|_| Array2::zeros((height, width)));
        Self::from_luma_array(array, levels, kernel)
    }

    /// Convenience constructor using [`Kernel::B3SplineKernel`].
    #[must_use]
    pub fn b_spline(input: &DynamicImage, levels: usize) -> Self {
        Self::new(input, levels, Kernel::B3SplineKernel)
    }

    /// Convenience constructor using [`Kernel::LinearInterpolationKernel`].
    #[must_use]
    pub fn linear(input: &DynamicImage, levels: usize) -> Self {
        Self::new(input, levels, Kernel::LinearInterpolationKernel)
    }
}

impl Iterator for ATrousTransform {
    type Item = WaveletLayer;

    fn next(&mut self) -> Option<Self::Item> {
        let pixel_scale = self.current_level;
        if pixel_scale > self.levels {
            return None;
        }
        self.current_level = self.current_level.saturating_add(1);

        let len = self.height.saturating_mul(self.width);
        if pixel_scale == self.levels {
            let residual_vec = std::mem::take(&mut self.current);
            let data = Array2::from_shape_vec((self.height, self.width), residual_vec)
                .unwrap_or_else(|_| Array2::zeros((self.height, self.width)));
            return Some(WaveletLayer {
                buffer: WaveletLayerBuffer::Grayscale { data },
                pixel_scale: None,
            });
        }

        if len == 0 {
            return Some(WaveletLayer {
                buffer: WaveletLayerBuffer::Grayscale {
                    data: Array2::zeros((self.height, self.width)),
                },
                pixel_scale: Some(pixel_scale),
            });
        }

        let shift = u32::try_from(pixel_scale).unwrap_or(usize::BITS - 1).min(usize::BITS - 1);
        let stride = 1usize.checked_shl(shift).unwrap_or(usize::MAX);

        let mut smoothed = vec![0.0f32; len];
        convolve_separable_atrous(
            &self.current,
            &mut self.scratch,
            &mut smoothed,
            self.width,
            self.height,
            stride,
            self.kernel,
        );

        let detail_vec: Vec<f32> = self
            .current
            .par_iter()
            .zip(smoothed.par_iter())
            .map(|(&orig, &smooth)| orig - smooth)
            .collect();

        self.current = smoothed;

        let data = Array2::from_shape_vec((self.height, self.width), detail_vec)
            .unwrap_or_else(|_| Array2::zeros((self.height, self.width)));
        Some(WaveletLayer {
            buffer: WaveletLayerBuffer::Grayscale { data },
            pixel_scale: Some(pixel_scale),
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let total = self.levels.saturating_add(1);
        let remaining = total.saturating_sub(self.current_level);
        (remaining, Some(remaining))
    }
}

impl ExactSizeIterator for ATrousTransform {}

/// Reflects an arbitrary signed coordinate symmetrically into `0..len` in O(1) time.
#[inline]
fn reflect_index(pos: isize, len: usize) -> usize {
    if len <= 1 {
        return 0;
    }
    let period = (len - 1).saturating_mul(2);
    if period == 0 {
        return 0;
    }
    let period_i = period as isize;
    let rem = pos.rem_euclid(period_i) as usize;
    if rem < len { rem } else { period.saturating_sub(rem) }
}

/// Runs a 2D separable strided À Trous convolution (`src -> tmp -> dst`).
fn convolve_separable_atrous(
    src: &[f32],
    tmp: &mut [f32],
    dst: &mut [f32],
    width: usize,
    height: usize,
    stride: usize,
    kernel: Kernel,
) {
    if width == 0 || height == 0 {
        return;
    }
    match kernel {
        Kernel::B3SplineKernel => {
            convolve_horizontal_b3(src, tmp, width, stride);
            convolve_vertical_b3(tmp, dst, width, height, stride);
        },
        Kernel::LinearInterpolationKernel => {
            convolve_horizontal_linear(src, tmp, width, stride);
            convolve_vertical_linear(tmp, dst, width, height, stride);
        },
    }
}

fn convolve_horizontal_b3(src: &[f32], dst: &mut [f32], width: usize, stride: usize) {
    const W0: f32 = 1.0 / 16.0;
    const W1: f32 = 1.0 / 4.0;
    const W2: f32 = 3.0 / 8.0;

    let s1 = stride as isize;
    let s2 = stride.saturating_mul(2);
    let s2_i = s2 as isize;

    src.par_chunks_exact(width).zip(dst.par_chunks_exact_mut(width)).for_each(
        |(in_row, out_row)| {
            if width > s2.saturating_mul(2) {
                let interior_end = width - s2;
                // Left border
                if let Some(left) = out_row.get_mut(..s2) {
                    for (x, out) in left.iter_mut().enumerate() {
                        let xi = x as isize;
                        let a = in_row.get(reflect_index(xi - s2_i, width)).copied().unwrap_or(0.0);
                        let b = in_row.get(reflect_index(xi - s1, width)).copied().unwrap_or(0.0);
                        let c = in_row.get(x).copied().unwrap_or(0.0);
                        let d = in_row.get(reflect_index(xi + s1, width)).copied().unwrap_or(0.0);
                        let e = in_row.get(reflect_index(xi + s2_i, width)).copied().unwrap_or(0.0);
                        *out = W0 * (a + e) + W1 * (b + d) + W2 * c;
                    }
                }
                // Fast branchless interior
                let interior_len = interior_end - s2;
                if let (Some(out_mid), Some(sm2), Some(sm1), Some(s0), Some(sp1), Some(sp2)) = (
                    out_row.get_mut(s2..interior_end),
                    in_row.get(0..interior_len),
                    in_row.get(stride..stride + interior_len),
                    in_row.get(s2..s2 + interior_len),
                    in_row.get(s2 + stride..s2 + stride + interior_len),
                    in_row.get(s2 * 2..s2 * 2 + interior_len),
                ) {
                    for (out, (&a, (&b, (&c, (&d, &e))))) in out_mid.iter_mut().zip(
                        sm2.iter().zip(sm1.iter().zip(s0.iter().zip(sp1.iter().zip(sp2.iter())))),
                    ) {
                        *out = W0 * (a + e) + W1 * (b + d) + W2 * c;
                    }
                }
                // Right border
                if let Some(right) = out_row.get_mut(interior_end..width) {
                    for (offset, out) in right.iter_mut().enumerate() {
                        let x = interior_end + offset;
                        let xi = x as isize;
                        let a = in_row.get(reflect_index(xi - s2_i, width)).copied().unwrap_or(0.0);
                        let b = in_row.get(reflect_index(xi - s1, width)).copied().unwrap_or(0.0);
                        let c = in_row.get(x).copied().unwrap_or(0.0);
                        let d = in_row.get(reflect_index(xi + s1, width)).copied().unwrap_or(0.0);
                        let e = in_row.get(reflect_index(xi + s2_i, width)).copied().unwrap_or(0.0);
                        *out = W0 * (a + e) + W1 * (b + d) + W2 * c;
                    }
                }
            } else {
                for (x, out) in out_row.iter_mut().enumerate() {
                    let xi = x as isize;
                    let a = in_row.get(reflect_index(xi - s2_i, width)).copied().unwrap_or(0.0);
                    let b = in_row.get(reflect_index(xi - s1, width)).copied().unwrap_or(0.0);
                    let c = in_row.get(x).copied().unwrap_or(0.0);
                    let d = in_row.get(reflect_index(xi + s1, width)).copied().unwrap_or(0.0);
                    let e = in_row.get(reflect_index(xi + s2_i, width)).copied().unwrap_or(0.0);
                    *out = W0 * (a + e) + W1 * (b + d) + W2 * c;
                }
            }
        },
    );
}

fn convolve_vertical_b3(src: &[f32], dst: &mut [f32], width: usize, height: usize, stride: usize) {
    const W0: f32 = 1.0 / 16.0;
    const W1: f32 = 1.0 / 4.0;
    const W2: f32 = 3.0 / 8.0;

    let s1 = stride as isize;
    let s2 = stride.saturating_mul(2) as isize;

    dst.par_chunks_exact_mut(width).enumerate().for_each(|(y, out_row)| {
        let yi = y as isize;
        let r_m2 = reflect_index(yi - s2, height);
        let r_m1 = reflect_index(yi - s1, height);
        let r_0 = y;
        let r_p1 = reflect_index(yi + s1, height);
        let r_p2 = reflect_index(yi + s2, height);

        if let (Some(rm2), Some(rm1), Some(r0), Some(rp1), Some(rp2)) = (
            row_slice(src, width, r_m2),
            row_slice(src, width, r_m1),
            row_slice(src, width, r_0),
            row_slice(src, width, r_p1),
            row_slice(src, width, r_p2),
        ) {
            for (out, (&a, (&b, (&c, (&d, &e))))) in out_row
                .iter_mut()
                .zip(rm2.iter().zip(rm1.iter().zip(r0.iter().zip(rp1.iter().zip(rp2.iter())))))
            {
                *out = W0 * (a + e) + W1 * (b + d) + W2 * c;
            }
        }
    });
}

fn convolve_horizontal_linear(src: &[f32], dst: &mut [f32], width: usize, stride: usize) {
    const W0: f32 = 1.0 / 4.0;
    const W1: f32 = 1.0 / 2.0;

    let s1 = stride as isize;

    src.par_chunks_exact(width).zip(dst.par_chunks_exact_mut(width)).for_each(
        |(in_row, out_row)| {
            if width > stride.saturating_mul(2) {
                let interior_end = width - stride;
                if let Some(left) = out_row.get_mut(..stride) {
                    for (x, out) in left.iter_mut().enumerate() {
                        let xi = x as isize;
                        let a = in_row.get(reflect_index(xi - s1, width)).copied().unwrap_or(0.0);
                        let b = in_row.get(x).copied().unwrap_or(0.0);
                        let c = in_row.get(reflect_index(xi + s1, width)).copied().unwrap_or(0.0);
                        *out = W0 * (a + c) + W1 * b;
                    }
                }
                let interior_len = interior_end - stride;
                if let (Some(out_mid), Some(sm1), Some(s0), Some(sp1)) = (
                    out_row.get_mut(stride..interior_end),
                    in_row.get(0..interior_len),
                    in_row.get(stride..stride + interior_len),
                    in_row.get(stride * 2..stride * 2 + interior_len),
                ) {
                    for (out, (&a, (&b, &c))) in
                        out_mid.iter_mut().zip(sm1.iter().zip(s0.iter().zip(sp1.iter())))
                    {
                        *out = W0 * (a + c) + W1 * b;
                    }
                }
                if let Some(right) = out_row.get_mut(interior_end..width) {
                    for (offset, out) in right.iter_mut().enumerate() {
                        let x = interior_end + offset;
                        let xi = x as isize;
                        let a = in_row.get(reflect_index(xi - s1, width)).copied().unwrap_or(0.0);
                        let b = in_row.get(x).copied().unwrap_or(0.0);
                        let c = in_row.get(reflect_index(xi + s1, width)).copied().unwrap_or(0.0);
                        *out = W0 * (a + c) + W1 * b;
                    }
                }
            } else {
                for (x, out) in out_row.iter_mut().enumerate() {
                    let xi = x as isize;
                    let a = in_row.get(reflect_index(xi - s1, width)).copied().unwrap_or(0.0);
                    let b = in_row.get(x).copied().unwrap_or(0.0);
                    let c = in_row.get(reflect_index(xi + s1, width)).copied().unwrap_or(0.0);
                    *out = W0 * (a + c) + W1 * b;
                }
            }
        },
    );
}

fn convolve_vertical_linear(
    src: &[f32],
    dst: &mut [f32],
    width: usize,
    height: usize,
    stride: usize,
) {
    const W0: f32 = 1.0 / 4.0;
    const W1: f32 = 1.0 / 2.0;

    let s1 = stride as isize;

    dst.par_chunks_exact_mut(width).enumerate().for_each(|(y, out_row)| {
        let yi = y as isize;
        let r_m1 = reflect_index(yi - s1, height);
        let r_0 = y;
        let r_p1 = reflect_index(yi + s1, height);

        if let (Some(rm1), Some(r0), Some(rp1)) =
            (row_slice(src, width, r_m1), row_slice(src, width, r_0), row_slice(src, width, r_p1))
        {
            for (out, (&a, (&b, &c))) in
                out_row.iter_mut().zip(rm1.iter().zip(r0.iter().zip(rp1.iter())))
            {
                *out = W0 * (a + c) + W1 * b;
            }
        }
    });
}

#[inline]
fn row_slice(buf: &[f32], width: usize, row: usize) -> Option<&[f32]> {
    let start = row.checked_mul(width)?;
    let end = start.checked_add(width)?;
    buf.get(start..end)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reflect_index_stays_in_bounds_and_mirrors_edges() {
        assert_eq!(reflect_index(0, 1), 0);
        assert_eq!(reflect_index(-5, 1), 0);
        assert_eq!(reflect_index(5, 1), 0);

        // len = 5 -> indices 0, 1, 2, 3, 4
        assert_eq!(reflect_index(-2, 5), 2);
        assert_eq!(reflect_index(-1, 5), 1);
        assert_eq!(reflect_index(0, 5), 0);
        assert_eq!(reflect_index(4, 5), 4);
        assert_eq!(reflect_index(5, 5), 3);
        assert_eq!(reflect_index(6, 5), 2);
    }

    #[test]
    fn atrous_b3_spline_reconstructs_input_exactly() {
        let (h, w) = (32usize, 48usize);
        let orig = Array2::from_shape_fn((h, w), |(y, x)| {
            let fx = x as f32 / w as f32;
            let fy = y as f32 / h as f32;
            (0.5 * fx + 0.3 * fy + 0.1 * ((x as f32 * 0.7).sin() * (y as f32 * 0.5).cos()))
                .clamp(0.0, 1.0)
        });

        let layers: Vec<WaveletLayer> =
            ATrousTransform::from_luma_array(orig.clone(), 4, Kernel::B3SplineKernel).collect();
        assert_eq!(layers.len(), 5);
        assert!(layers.last().is_some_and(WaveletLayer::is_residue_layer));

        let mut sum = Array2::<f32>::zeros((h, w));
        for layer in &layers {
            let WaveletLayerBuffer::Grayscale { data } = &layer.buffer;
            sum += data;
        }

        let max_err =
            orig.iter().zip(sum.iter()).map(|(&a, &b)| (a - b).abs()).fold(0.0f32, f32::max);
        assert!(max_err < 1e-5, "max reconstruction error {max_err} exceeded tolerance");
    }

    #[test]
    fn atrous_constant_image_produces_zero_detail_layers() {
        let orig = Array2::from_elem((16, 16), 0.42f32);
        let layers: Vec<WaveletLayer> =
            ATrousTransform::from_luma_array(orig, 3, Kernel::B3SplineKernel).collect();
        assert_eq!(layers.len(), 4);

        for layer in &layers {
            let WaveletLayerBuffer::Grayscale { data } = &layer.buffer;
            if layer.is_residue_layer() {
                for &v in data {
                    assert!((v - 0.42).abs() < 1e-6);
                }
            } else {
                for &v in data {
                    assert!(v.abs() < 1e-6);
                }
            }
        }
    }
}

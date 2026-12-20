// ---------------------------------------------------------------------------
// COMPATIBILITY WITH REFERENCE PDQ (facebook/ThreatExchange)
//
// Reference does not pre-downsample to 512px.
//
// ---------------------------------------------------------------------------

use std::{borrow::Cow, cell::RefCell, f32::consts::PI, sync::LazyLock};

use fast_image_resize as fr;
use fast_image_resize::{
    FilterType, ResizeAlg, ResizeOptions,
    images::{Image, ImageRef},
};
pub use image;

const MIN_HASHABLE_DIM: u32 = 5;
const PDQ_NUM_JAROSZ_XY_PASSES: usize = 2;
const DOWNSAMPLE_DIMS: u32 = 512;
const BUFFER_W_H: usize = 64;
const DCT_OUTPUT_W_H: usize = 16;
const DCT_OUTPUT_MATRIX_SIZE: usize = DCT_OUTPUT_W_H * DCT_OUTPUT_W_H;
const HASH_LENGTH: usize = DCT_OUTPUT_MATRIX_SIZE / 8;

// Jarosz box filter window = ceil(dim / JAROSZ_WINDOW_DIVISOR).
// BUFFER_W_H matches reference PDQ.
const JAROSZ_WINDOW_DIVISOR: usize = BUFFER_W_H;

// Lowest DCT frequency kept in the 16x16 output. 0 keeps the DC term,
// 1 matches reference PDQ.
const DCT_FREQ_OFFSET: usize = 1;

// Pre-downsample filter. Lanczos3 is the fast_image_resize default; Box is
// roughly 3x faster for large grayscale downscales and, since the next step is
// a box blur down to 64x64 anyway, visually equivalent.
const RESIZE_ALG: ResizeAlg = ResizeAlg::Convolution(FilterType::Box);

struct PdqScratch {
    resizer: fr::Resizer,
    luma_buf: Vec<f32>,
    tmp_buf: Vec<f32>,
}

impl PdqScratch {
    fn new() -> Self {
        const CAP: usize = (DOWNSAMPLE_DIMS as usize) * (DOWNSAMPLE_DIMS as usize);
        Self {
            resizer: fr::Resizer::new(),
            luma_buf: Vec::with_capacity(CAP),
            tmp_buf: Vec::with_capacity(CAP),
        }
    }
}

thread_local! {
    // Reusing resizer and float filter buffers across images avoids
    // re-allocating ~2 MB of scratch memory for every file scanned.
    static SCRATCH: RefCell<PdqScratch> = RefCell::new(PdqScratch::new());
}

// The DCT matrix only depends on constants
static DCT_MATRIX: LazyLock<[[f32; BUFFER_W_H]; DCT_OUTPUT_W_H]> =
    LazyLock::new(compute_dct_matrix);

#[derive(Clone, Debug)]
pub struct PdqFeatures {
    pub coefficients: [f32; DCT_OUTPUT_MATRIX_SIZE],
}

impl PdqFeatures {
    fn new(buffer64x64: &[[f32; BUFFER_W_H]; BUFFER_W_H]) -> Self {
        let coefficients = dct64_to_16(buffer64x64);
        Self { coefficients }
    }

    pub fn to_hash(&self) -> [u8; HASH_LENGTH] {
        pack_bit_rows(&self.bit_rows(false, false))
    }

    /// The eight dihedral variants, in canonical order:
    /// identity, rot90, rot180, rot270, mirror-x, mirror-y, transpose, anti-transpose.
    ///
    /// Each variant is a sign pattern optionally followed by a transpose. A
    /// transpose only permutes coefficients and leaves the median unchanged,
    /// so each transposed hash is the bit-transpose of its plain counterpart,
    /// requiring only 4 medians and no intermediate 256-float copies.
    pub fn generate_dihedral_hashes(&self) -> [[u8; HASH_LENGTH]; 8] {
        let id = self.bit_rows(false, false);
        let neg_cols = self.bit_rows(false, true);
        let neg_rows = self.bit_rows(true, false);
        let neg_both = self.bit_rows(true, true);

        [
            pack_bit_rows(&id),
            pack_bit_rows(&transpose_bit_rows(&neg_rows)),
            pack_bit_rows(&neg_both),
            pack_bit_rows(&transpose_bit_rows(&neg_cols)),
            pack_bit_rows(&neg_cols),
            pack_bit_rows(&neg_rows),
            pack_bit_rows(&transpose_bit_rows(&id)),
            pack_bit_rows(&transpose_bit_rows(&neg_both)),
        ]
    }

    /// One packed bit per coefficient, row r of the 16x16 matrix in rows[r],
    /// bit c = (coefficient(r, c) > median).
    fn bit_rows(&self, neg_rows: bool, neg_cols: bool) -> [u16; DCT_OUTPUT_W_H] {
        let median = self.coefficient_median(neg_rows, neg_cols);
        let mut rows = [0u16; DCT_OUTPUT_W_H];
        for ((r, row), coeffs_row) in
            rows.iter_mut().enumerate().zip(self.coefficients.as_chunks::<DCT_OUTPUT_W_H>().0)
        {
            let mut bits = 0u16;
            for (c, &coeff) in coeffs_row.iter().enumerate() {
                // Compare all coeffs (including DC) against the median
                if apply_sign(coeff, r, c, neg_rows, neg_cols) > median {
                    bits |= 1 << c;
                }
            }
            *row = bits;
        }
        rows
    }

    /// Median over all 256 coefficients, matching reference PDQ's torben().
    /// For an even count torben returns the *lower* of the two middle values -
    /// the 128th smallest of 256 - so the index is (len - 1) / 2, not len / 2.
    ///
    /// A transpose only permutes coefficients, so it cannot move the median;
    /// that is what lets generate_dihedral_hashes() share one median between
    /// each variant and its transpose. select_nth_unstable is O(n) vs O(n log n)
    /// for a sort, and total_cmp is a real total order (unlike partial_cmp).
    fn coefficient_median(&self, neg_rows: bool, neg_cols: bool) -> f32 {
        let mut buffer = [0.0f32; DCT_OUTPUT_MATRIX_SIZE];
        for ((idx, slot), &coeff) in buffer.iter_mut().enumerate().zip(self.coefficients.iter()) {
            let (r, c) = (idx / DCT_OUTPUT_W_H, idx % DCT_OUTPUT_W_H);
            *slot = apply_sign(coeff, r, c, neg_rows, neg_cols);
        }
        const MID: usize = (DCT_OUTPUT_MATRIX_SIZE - 1) / 2;
        *buffer.select_nth_unstable_by(MID, f32::total_cmp).1
    }
}

#[inline(always)]
fn apply_sign(v: f32, r: usize, c: usize, neg_rows: bool, neg_cols: bool) -> f32 {
    // Row r of the kept block is DCT frequency r + DCT_FREQ_OFFSET, and a
    // mirror negates the odd *frequencies*, not the odd array indices. With
    // DCT_FREQ_OFFSET = 1 the DC term is dropped, so the parity is inverted
    // relative to the index; getting this wrong complements the hash of every
    // variant built from an odd number of mirrors.
    let flip_r = neg_rows && !r.wrapping_add(DCT_FREQ_OFFSET).is_multiple_of(2);
    let flip_c = neg_cols && !c.wrapping_add(DCT_FREQ_OFFSET).is_multiple_of(2);
    if flip_r ^ flip_c { -v } else { v }
}

/// Bit (r, c) of the transposed matrix is bit (c, r) of the original.
fn transpose_bit_rows(rows: &[u16; DCT_OUTPUT_W_H]) -> [u16; DCT_OUTPUT_W_H] {
    let mut out = [0u16; DCT_OUTPUT_W_H];
    for (r, &row) in rows.iter().enumerate() {
        let mut bits = row;
        while bits != 0 {
            let c = bits.trailing_zeros() as usize;
            if let Some(slot) = out.get_mut(c) {
                *slot |= 1 << r;
            }
            bits &= bits.wrapping_sub(1);
        }
    }
    out
}

/// Coefficient i*8+j lands in bit j of byte HASH_LENGTH-1-i, i.e. the low byte
/// of matrix row r goes to hash[31 - 2r] and the high byte to hash[30 - 2r].
fn pack_bit_rows(rows: &[u16; DCT_OUTPUT_W_H]) -> [u8; HASH_LENGTH] {
    let mut hash = [0u8; HASH_LENGTH];
    for (&row, dst) in rows.iter().zip(hash.as_chunks_mut::<2>().0.iter_mut().rev()) {
        *dst = row.to_be_bytes();
    }
    hash
}

/// Human-readable label for a canonical PDQ dihedral variant index (`0..=7`).
#[must_use]
pub const fn dihedral_label(variant: u8) -> &'static str {
    match variant {
        0 => "id",
        1 => "rot90",
        2 => "rot180",
        3 => "rot270",
        4 => "flipH",
        5 => "flipV",
        6 => "transpose",
        7 => "anti-transpose",
        _ => "unknown",
    }
}

/// Returns the inverse canonical PDQ dihedral variant index (`0..=7`).
#[must_use]
pub const fn inverse_dihedral_variant(variant: u8) -> u8 {
    match variant {
        1 => 3,
        3 => 1,
        v if v <= 7 => v,
        _ => 0,
    }
}

/// Applies canonical PDQ dihedral transform `variant` (`0..=7`) to a row-major `w x h` grid.
/// Returns `(transformed_data, out_w, out_h)`.
#[must_use]
pub fn apply_dihedral_grid<T: Copy + Default>(
    src: &[T],
    w: usize,
    h: usize,
    variant: u8,
) -> (Vec<T>, usize, usize) {
    let len = w.saturating_mul(h);
    if len == 0 || src.len() < len {
        return (Vec::new(), 0, 0);
    }
    let (out_w, out_h) = match variant {
        1 | 3 | 6 | 7 => (h, w),
        _ => (w, h),
    };
    let mut out = vec![T::default(); len];
    for r in 0..out_h {
        let dst_row = r.saturating_mul(out_w);
        for c in 0..out_w {
            let (sr, sc) = match variant {
                1 => (h.saturating_sub(1).saturating_sub(c), r), // rot90 CW
                2 => (h.saturating_sub(1).saturating_sub(r), w.saturating_sub(1).saturating_sub(c)),
                3 => (c, w.saturating_sub(1).saturating_sub(r)), // rot270 CW
                4 => (r, w.saturating_sub(1).saturating_sub(c)), // flipH (mirror cols)
                5 => (h.saturating_sub(1).saturating_sub(r), c), // flipV (mirror rows)
                6 => (c, r),                                     // transpose
                7 => (h.saturating_sub(1).saturating_sub(c), w.saturating_sub(1).saturating_sub(r)),
                _ => (r, c), // identity
            };
            if let (Some(val), Some(dst)) =
                (src.get(sr.saturating_mul(w).saturating_add(sc)), out.get_mut(dst_row + c))
            {
                *dst = *val;
            }
        }
    }
    (out, out_w, out_h)
}

// --- PUBLIC API ---

pub fn generate_pdq_features(image: &image::DynamicImage) -> Option<(PdqFeatures, f32)> {
    if image.width() < MIN_HASHABLE_DIM || image.height() < MIN_HASHABLE_DIM {
        return None;
    }

    // Resizing 1 channel is 3x faster than resizing 3 channels (RGB).
    let luma_image: Cow<image::GrayImage> = match image {
        image::DynamicImage::ImageLuma8(x) => Cow::Borrowed(x),
        other => Cow::Owned(to_luma601(other)?),
    };

    let w = luma_image.width();
    let h = luma_image.height();

    // Resize if larger than 512x512
    let processed_image = if w > DOWNSAMPLE_DIMS || h > DOWNSAMPLE_DIMS {
        // Calculate new dimensions maintaining aspect ratio (thumbnail behavior)
        let (new_w, new_h) = calculate_target_dimensions(w, h, DOWNSAMPLE_DIMS);
        // On failure, hash at full resolution rather than panicking.
        match resize_luma_fast(&luma_image, new_w, new_h) {
            Some(resized) => Cow::Owned(resized),
            None => luma_image,
        }
    } else {
        luma_image
    };

    // We can pass the Luma8 directly to a specialized internal function
    // to avoid re-converting it in the next step.
    Some(generate_pdq_from_luma(&processed_image))
}

#[allow(unused)]
pub fn generate_pdq(image: &image::DynamicImage) -> Option<([u8; HASH_LENGTH], f32)> {
    generate_pdq_features(image).map(|(feats, quality)| (feats.to_hash(), quality))
}

fn resize_luma_fast(img: &image::GrayImage, w: u32, h: u32) -> Option<image::GrayImage> {
    if w == 0 || h == 0 {
        return None;
    }

    let src_view =
        ImageRef::new(img.width(), img.height(), img.as_raw(), fr::PixelType::U8).ok()?;

    // Create container for destination
    let mut dst_view = Image::new(w, h, fr::PixelType::U8);

    let options = ResizeOptions::new().resize_alg(RESIZE_ALG);
    SCRATCH.with(|s| s.borrow_mut().resizer.resize(&src_view, &mut dst_view, &options)).ok()?;

    // Convert back to image::GrayImage
    image::GrayImage::from_raw(w, h, dst_view.into_vec())
}

/// Computes aspect-preserving integer target dimensions, clamped to at least 1px
/// so extreme aspect ratios (e.g. 4000x5) never produce 0 and panic in resize.
fn calculate_target_dimensions(w: u32, h: u32, max_dim: u32) -> (u32, u32) {
    if w == 0 || h == 0 {
        return (w.max(1), h.max(1));
    }
    if w > h {
        let new_h = u64::from(h)
            .saturating_mul(u64::from(max_dim))
            .checked_div(u64::from(w))
            .unwrap_or(1)
            .max(1) as u32;
        (max_dim, new_h)
    } else {
        let new_w = u64::from(w)
            .saturating_mul(u64::from(max_dim))
            .checked_div(u64::from(h))
            .unwrap_or(1)
            .max(1) as u32;
        (new_w, max_dim)
    }
}

// accepts GrayImage directly
fn generate_pdq_from_luma(img: &image::GrayImage) -> (PdqFeatures, f32) {
    let num_cols = img.width() as usize;
    let num_rows = img.height() as usize;
    let window_size_along_rows = num_cols.div_ceil(JAROSZ_WINDOW_DIVISOR);
    let window_size_along_cols = num_rows.div_ceil(JAROSZ_WINDOW_DIVISOR);

    let buffer64x64 = SCRATCH.with(|s| {
        let mut scratch = s.borrow_mut();
        let PdqScratch { luma_buf, tmp_buf, .. } = &mut *scratch;

        // Reuse thread-local float scratch buffers across images to avoid per-call allocations.
        luma_buf.clear();
        luma_buf.extend(img.as_raw().iter().map(|&p| f32::from(p)));

        tmp_buf.clear();
        tmp_buf.resize(luma_buf.len(), 0.0);

        jarosz_filter_float(
            luma_buf,
            tmp_buf,
            num_rows,
            num_cols,
            window_size_along_rows,
            window_size_along_cols,
            PDQ_NUM_JAROSZ_XY_PASSES,
        );

        decimate_float::<BUFFER_W_H, BUFFER_W_H>(luma_buf, num_rows, num_cols)
    });

    let quality = pdq_image_domain_quality_metric(&buffer64x64);
    let features = PdqFeatures::new(&buffer64x64);
    (features, quality)
}

// --- INTERNAL HELPERS ---

/// Rec.601 luma (0.299/0.587/0.114), as used by reference PDQ. The `image`
/// crate's to_luma8() is hardcoded to Rec.709, so this has to be done by hand.
fn to_luma601(img: &image::DynamicImage) -> Option<image::GrayImage> {
    #[inline(always)]
    fn luma601([r, g, b]: [u8; 3]) -> u8 {
        // (299r + 587g + 114b + 500) / 1000, rounded, integer only
        let sum = 299u32
            .wrapping_mul(u32::from(r))
            .wrapping_add(587u32.wrapping_mul(u32::from(g)))
            .wrapping_add(114u32.wrapping_mul(u32::from(b)))
            .wrapping_add(500);
        (sum / 1000) as u8
    }

    let (w, h) = (img.width(), img.height());
    let mut buf = Vec::with_capacity((w as usize).saturating_mul(h as usize));
    match img {
        image::DynamicImage::ImageRgb8(src) => buf.extend(src.pixels().map(|p| luma601(p.0))),
        image::DynamicImage::ImageRgba8(src) => {
            buf.extend(src.pixels().map(|p| luma601([p.0[0], p.0[1], p.0[2]])))
        },
        image::DynamicImage::ImageLuma8(src) => buf.extend_from_slice(src.as_raw()),
        other => buf.extend(other.to_rgb8().pixels().map(|p| luma601(p.0))),
    }
    image::GrayImage::from_raw(w, h, buf)
}

// Computed once and cached in DCT_MATRIX.
fn compute_dct_matrix() -> [[f32; BUFFER_W_H]; DCT_OUTPUT_W_H] {
    let mut matrix = [[0.0; BUFFER_W_H]; DCT_OUTPUT_W_H];
    let num_cols = BUFFER_W_H;
    let inv_sqrt_cols = 1.0 / (num_cols as f32).sqrt();
    let sqrt_2 = 2.0_f32.sqrt();

    for (i, row) in matrix.iter_mut().enumerate() {
        // Rows (Frequency)
        let freq_idx = i.saturating_add(DCT_FREQ_OFFSET);
        let freq = freq_idx as f32;
        let normalization = if freq_idx == 0 { inv_sqrt_cols } else { inv_sqrt_cols * sqrt_2 };
        for (j, cell) in row.iter_mut().enumerate() {
            // Cols (Space)
            let angle = (PI * freq * (2.0 * (j as f32) + 1.0)) / (2.0 * (num_cols as f32));
            *cell = normalization * angle.cos();
        }
    }
    matrix
}

fn dct64_to_16(input: &[[f32; BUFFER_W_H]; BUFFER_W_H]) -> [f32; DCT_OUTPUT_MATRIX_SIZE] {
    let dct_mat = &*DCT_MATRIX;

    let mut intermediate = [[0.0f32; BUFFER_W_H]; DCT_OUTPUT_W_H];

    // Pass 1: Rows. Iterate `k` in the outer loop so both operands are walked
    // row-major while preserving standard `k`-order floating-point accumulation.
    for (inter_row, dct_row) in intermediate.iter_mut().zip(dct_mat.iter()) {
        for (in_row, &coeff) in input.iter().zip(dct_row.iter()) {
            for (inter_val, &in_val) in inter_row.iter_mut().zip(in_row.iter()) {
                *inter_val += coeff * in_val;
            }
        }
    }

    let mut output = [0.0; DCT_OUTPUT_MATRIX_SIZE];

    // Pass 2: Columns (Using same matrix, effectively Transposed * Matrix)
    for (inter_row, out_row) in
        intermediate.iter().zip(output.as_chunks_mut::<DCT_OUTPUT_W_H>().0.iter_mut())
    {
        for (out_val, dct_row) in out_row.iter_mut().zip(dct_mat.iter()) {
            let mut sum = 0.0;
            for (&inter_val, &dct_val) in inter_row.iter().zip(dct_row.iter()) {
                sum += inter_val * dct_val;
            }
            *out_val = sum;
        }
    }
    output
}

// --- Filters & Decimation ---

#[inline(always)]
fn box_one_d_float(
    invec: &[f32],
    in_start: usize,
    outvec: &mut [f32],
    out_start: usize,
    vec_len: usize,
    stride: usize,
    win_size: usize,
) {
    if stride == 0 || vec_len == 0 {
        return;
    }
    // A window wider than the vector would read past the end of the line.
    let win_size = win_size.clamp(1, vec_len.max(1));
    let half_win = win_size.saturating_add(2) / 2;

    let phase_1 = half_win.saturating_sub(1);
    let phase_2 = win_size.saturating_sub(half_win).saturating_add(1);
    let phase_3 = vec_len.saturating_sub(win_size);
    let phase_4 = half_win.saturating_sub(1);

    let in_slice = invec.get(in_start..).unwrap_or(&[]);
    let out_slice = outvec.get_mut(out_start..).unwrap_or(&mut []);
    let mut r_iter = in_slice.iter().step_by(stride);
    let mut l_iter = in_slice.iter().step_by(stride);
    let mut o_iter = out_slice.iter_mut().step_by(stride);
    let mut sum = 0.0;
    let mut curr_win = 0.0;

    // Accumulate the leading half window without emitting anything.
    for &v in r_iter.by_ref().take(phase_1) {
        sum += v;
        curr_win += 1.0;
    }
    // Grow the window up to full size.
    for (&v, out) in r_iter.by_ref().zip(o_iter.by_ref()).take(phase_2) {
        sum += v;
        curr_win += 1.0;
        *out = sum / curr_win;
    }
    // Slide the full window.
    for ((&rv, &lv), out) in r_iter.by_ref().zip(l_iter.by_ref()).zip(o_iter.by_ref()).take(phase_3)
    {
        sum += rv;
        sum -= lv;
        *out = sum / curr_win;
    }
    // Shrink the trailing half window.
    for (&lv, out) in l_iter.by_ref().zip(o_iter.by_ref()).take(phase_4) {
        sum -= lv;
        curr_win -= 1.0;
        *out = sum / curr_win;
    }
}

fn box_along_rows_float(input: &[f32], output: &mut [f32], rows: usize, cols: usize, win: usize) {
    if cols == 0 {
        return;
    }
    for (in_row, out_row) in input.chunks_exact(cols).zip(output.chunks_exact_mut(cols)).take(rows)
    {
        box_one_d_float(in_row, 0, out_row, 0, cols, 1, win);
    }
}

fn box_along_cols_float(input: &[f32], output: &mut [f32], rows: usize, cols: usize, win: usize) {
    for j in 0..cols {
        box_one_d_float(input, j, output, j, rows, cols, win);
    }
}

fn jarosz_filter_float(
    buf: &mut [f32],
    tmp: &mut [f32],
    rows: usize,
    cols: usize,
    w_rows: usize,
    w_cols: usize,
    nreps: usize,
) {
    // Walk rows contiguously and columns with a stride using the caller's
    // thread-local `tmp` scratch buffer to avoid transposing between passes.
    for _ in 0..nreps {
        box_along_rows_float(buf, tmp, rows, cols, w_rows);
        box_along_cols_float(tmp, buf, rows, cols, w_cols);
    }
}

fn decimate_float<const R: usize, const C: usize>(
    input: &[f32],
    in_r: usize,
    in_c: usize,
) -> [[f32; C]; R] {
    let mut out = [[0.0; C]; R];
    if R == 0 || C == 0 || in_r == 0 || in_c == 0 {
        return out;
    }
    let r_den = R.saturating_mul(2);
    let c_den = C.saturating_mul(2);
    for (i, out_row) in out.iter_mut().enumerate() {
        let ini = i
            .saturating_mul(2)
            .saturating_add(1)
            .saturating_mul(in_r)
            .checked_div(r_den)
            .unwrap_or(0);
        let row_start = ini.saturating_mul(in_c);
        let Some(in_row) = input.get(row_start..row_start.saturating_add(in_c)) else {
            continue;
        };
        for (j, out_px) in out_row.iter_mut().enumerate() {
            let inj = j
                .saturating_mul(2)
                .saturating_add(1)
                .saturating_mul(in_c)
                .checked_div(c_den)
                .unwrap_or(0);
            if let Some(&px) = in_row.get(inj) {
                *out_px = px;
            }
        }
    }
    out
}

fn pdq_image_domain_quality_metric<const R: usize, const C: usize>(buf: &[[f32; C]; R]) -> f32 {
    // Reference PDQ scales each gradient by 100/255 and truncates it to an
    // integer before summing.
    //
    // Vertical gradients (each row against the next) come first, then the
    // horizontal ones; f32 addition is not associative, so the order of the
    // chain has to stay as it is to keep the sum bit-identical to reference.
    let vertical = buf.iter().zip(buf.iter().skip(1)).flat_map(|(r0, r1)| r0.iter().zip(r1.iter()));
    let horizontal = buf.iter().flat_map(|row| row.iter().zip(row.iter().skip(1)));

    let sum: f32 =
        vertical.chain(horizontal).map(|(a, b)| (((a - b) * 100.0) / 255.0).abs().trunc()).sum();

    (sum / 90.0).min(1.0)
}

// --- CORRECTNESS TESTS ---

#[cfg(test)]
mod tests {
    use super::*;

    // Reference implementations used as ground truth for the packed-bit fast path.
    fn naive_to_hash(f: &PdqFeatures) -> [u8; HASH_LENGTH] {
        let mut buffer = f.coefficients;
        buffer.sort_unstable_by(f32::total_cmp);
        const MID: usize = (DCT_OUTPUT_MATRIX_SIZE - 1) / 2;
        let median = buffer[MID];

        let mut hash = [0; HASH_LENGTH];
        for (i, chunk) in f.coefficients.as_chunks::<8>().0.iter().enumerate() {
            let mut byte = 0;
            for (j, &coeff) in chunk.iter().enumerate() {
                if coeff > median {
                    byte |= 1 << j;
                }
            }
            hash[HASH_LENGTH.saturating_sub(i).saturating_sub(1)] = byte;
        }
        hash
    }

    fn naive_transpose(f: &PdqFeatures) -> PdqFeatures {
        let mut new_coeffs = [0.0; DCT_OUTPUT_MATRIX_SIZE];
        for r in 0..DCT_OUTPUT_W_H {
            for c in 0..DCT_OUTPUT_W_H {
                let dst = c.saturating_mul(DCT_OUTPUT_W_H).saturating_add(r);
                let src = r.saturating_mul(DCT_OUTPUT_W_H).saturating_add(c);
                new_coeffs[dst] = f.coefficients[src];
            }
        }
        PdqFeatures { coefficients: new_coeffs }
    }

    fn naive_flip_x(f: &PdqFeatures) -> PdqFeatures {
        let mut new_coeffs = f.coefficients;
        for row in new_coeffs.as_chunks_mut::<DCT_OUTPUT_W_H>().0 {
            for (c, val) in row.iter_mut().enumerate() {
                if !c.wrapping_add(DCT_FREQ_OFFSET).is_multiple_of(2) {
                    *val = -*val;
                }
            }
        }
        PdqFeatures { coefficients: new_coeffs }
    }

    fn naive_flip_y(f: &PdqFeatures) -> PdqFeatures {
        let mut new_coeffs = f.coefficients;
        for (r, row) in new_coeffs.as_chunks_mut::<DCT_OUTPUT_W_H>().0.iter_mut().enumerate() {
            if !r.wrapping_add(DCT_FREQ_OFFSET).is_multiple_of(2) {
                for val in row.iter_mut() {
                    *val = -*val;
                }
            }
        }
        PdqFeatures { coefficients: new_coeffs }
    }

    fn naive_dihedral(f: &PdqFeatures) -> Vec<[u8; HASH_LENGTH]> {
        vec![
            naive_to_hash(f),
            naive_to_hash(&naive_flip_x(&naive_transpose(f))),
            naive_to_hash(&naive_flip_y(&naive_flip_x(f))),
            naive_to_hash(&naive_flip_y(&naive_transpose(f))),
            naive_to_hash(&naive_flip_x(f)),
            naive_to_hash(&naive_flip_y(f)),
            naive_to_hash(&naive_transpose(f)),
            naive_to_hash(&naive_flip_y(&naive_flip_x(&naive_transpose(f)))),
        ]
    }

    fn pseudo_random_features(seed: u32) -> PdqFeatures {
        let mut state = seed;
        let mut coefficients = [0.0f32; DCT_OUTPUT_MATRIX_SIZE];
        for c in coefficients.iter_mut() {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            *c = (state >> 8) as f32 / 65_536.0 - 128.0;
        }
        PdqFeatures { coefficients }
    }

    #[test]
    fn fast_dihedral_matches_naive() {
        for seed in [1u32, 42, 0x1234_5678, 0xDEAD_BEEF] {
            let f = pseudo_random_features(seed);
            assert_eq!(f.to_hash(), naive_to_hash(&f), "to_hash mismatch, seed {seed}");
            assert_eq!(
                f.generate_dihedral_hashes().to_vec(),
                naive_dihedral(&f),
                "dihedral mismatch, seed {seed}"
            );
        }
    }

    #[test]
    fn dihedral_set_is_the_full_group() {
        // Eight distinct variants; random coefficients should not collide.
        let f = pseudo_random_features(7);
        let hashes = f.generate_dihedral_hashes();
        for i in 0..8 {
            for j in (i + 1)..8 {
                assert_ne!(hashes[i], hashes[j], "variants {i} and {j} collided");
            }
        }
    }

    /// Verifies that `generate_dihedral_hashes` flips signs using DCT *frequency*
    /// parity (`index + DCT_FREQ_OFFSET`). Raw-index parity complements the four
    /// variants built from an odd number of mirrors, which the cross-check above
    /// cannot detect because it shares the same formula.
    ///
    /// Here the ground truth is independent: physically transform the 64x64
    /// buffer and re-run the real DCT over it. No resampling is involved, so
    /// the hashes must match exactly, slot for slot.
    #[test]
    fn dihedral_hashes_match_physically_transformed_buffer() {
        const N: usize = BUFFER_W_H;
        type Buf = [[f32; N]; N];

        fn transform(input: &Buf, variant: usize) -> Buf {
            let mut out = [[0.0f32; N]; N];
            for (x, row) in out.iter_mut().enumerate() {
                for (y, px) in row.iter_mut().enumerate() {
                    *px = match variant {
                        0 => input[x][y],                 // identity
                        1 => input[N - 1 - y][x],         // rotate 90 cw
                        2 => input[N - 1 - x][N - 1 - y], // rotate 180
                        3 => input[y][N - 1 - x],         // rotate 270 cw
                        4 => input[x][N - 1 - y],         // mirror columns
                        5 => input[N - 1 - x][y],         // mirror rows
                        6 => input[y][x],                 // transpose
                        _ => input[N - 1 - y][N - 1 - x], // anti-transpose
                    };
                }
            }
            out
        }

        for seed in [1u32, 42, 0xDEAD_BEEF] {
            let mut state = seed;
            let mut buf = [[0.0f32; N]; N];
            for row in buf.iter_mut() {
                for px in row.iter_mut() {
                    state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                    *px = ((state >> 16) & 0xFF) as f32;
                }
            }

            let predicted = PdqFeatures::new(&buf).generate_dihedral_hashes();

            for (variant, expected) in predicted.iter().enumerate() {
                let actual = PdqFeatures::new(&transform(&buf, variant)).to_hash();
                let dist: u32 =
                    actual.iter().zip(expected).map(|(a, b)| (a ^ b).count_ones()).sum();
                assert_eq!(
                    dist, 0,
                    "variant {variant} (seed {seed}) is {dist} bits from the real transform"
                );
            }
        }
    }

    #[test]
    fn quality_metric_scaling() {
        // Flat image: no gradient at all.
        let flat = [[128.0f32; BUFFER_W_H]; BUFFER_W_H];
        assert_eq!(pdq_image_domain_quality_metric(&flat), 0.0);

        // Two horizontal gradients of 10, each trunc(10 * 100 / 255) = 3.
        let buf = [[0.0f32, 10.0], [0.0f32, 10.0]];
        assert!((pdq_image_domain_quality_metric(&buf) - 6.0 / 90.0).abs() < 1e-6);
    }

    #[test]
    fn target_dimensions_never_collapse_to_zero() {
        assert_eq!(calculate_target_dimensions(4000, 5, 512), (512, 1));
        assert_eq!(calculate_target_dimensions(5, 4000, 512), (1, 512));
        assert_eq!(calculate_target_dimensions(1024, 1024, 512), (512, 512));
        assert_eq!(calculate_target_dimensions(1024, 512, 512), (512, 256));
    }

    #[test]
    fn apply_dihedral_grid_roundtrips_non_square_and_matches_pdq_order() {
        let w = 12usize;
        let h = 8usize;
        let grid: Vec<usize> = (0..(w * h)).collect();
        for variant in 0..=7u8 {
            let (tx, tw, th) = apply_dihedral_grid(&grid, w, h, variant);
            let inv = inverse_dihedral_variant(variant);
            let (rt, rw, rh) = apply_dihedral_grid(&tx, tw, th, inv);
            assert_eq!((rw, rh), (w, h), "variant {variant} roundtrip dims");
            assert_eq!(rt, grid, "variant {variant} roundtrip data");
        }

        const N: usize = BUFFER_W_H;
        let mut state = 0x1234_5678u32;
        let mut flat = vec![0.0_f32; N * N];
        let mut buf = [[0.0_f32; N]; N];
        for (r, row) in buf.iter_mut().enumerate() {
            for (c, px) in row.iter_mut().enumerate() {
                state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                let val = ((state >> 16) & 0xFF) as f32;
                *px = val;
                if let Some(slot) = flat.get_mut(r * N + c) {
                    *slot = val;
                }
            }
        }
        let predicted = PdqFeatures::new(&buf).generate_dihedral_hashes();
        for (variant, expected) in predicted.iter().enumerate() {
            let (tx_flat, tw, th) = apply_dihedral_grid(&flat, N, N, variant as u8);
            assert_eq!((tw, th), (N, N));
            let mut tx_buf = [[0.0_f32; N]; N];
            for (r, row) in tx_buf.iter_mut().enumerate() {
                for (c, px) in row.iter_mut().enumerate() {
                    *px = tx_flat.get(r * N + c).copied().unwrap_or(0.0);
                }
            }
            let actual = PdqFeatures::new(&tx_buf).to_hash();
            assert_eq!(actual, *expected, "apply_dihedral_grid mismatch for variant {variant}");
        }
    }
}

// --- BENCHMARK TESTS ---

#[cfg(test)]
mod benchmarks {
    use std::{path::Path, time::Instant};

    use super::*;

    #[test]
    #[ignore = "slow test"]
    fn bench_pdq_performance() {
        let path = Path::new("./tests/bench.jpg");
        let img = image::open(path)
            .expect("Failed to open './tests/bench.jpg'. Please ensure the test image exists.");

        // Number of iterations for the benchmark
        let iterations_feats = 100;
        let iterations_dihed = 30000;

        // ---------------------------------------------------------
        // Benchmark 1: generate_pdq_features
        // Measures full pipeline: resize -> luma -> filter -> DCT
        // ---------------------------------------------------------

        // Warmup (ensure code is loaded/caches warm)
        let _ = generate_pdq_features(&img);

        let start = Instant::now();
        for _ in 0..iterations_feats {
            // Use black_box to prevent compiler from optimizing away the loop
            std::hint::black_box(generate_pdq_features(&img));
        }
        let duration = start.elapsed();
        let avg_time = duration / iterations_feats;

        println!("\n=== Benchmark Results ===");
        println!("generate_pdq_features ({iterations_feats} iterations):");
        println!("  Total time: {duration:?}");
        println!("  Avg time:   {avg_time:?}");

        // ---------------------------------------------------------
        // Benchmark 2: generate_dihedral_hashes
        // Measures hashing and bit manipulations on existing features
        // ---------------------------------------------------------

        let (features, _) = generate_pdq_features(&img).expect("Failed to generate features");

        let start = Instant::now();
        for _ in 0..iterations_dihed {
            std::hint::black_box(features.generate_dihedral_hashes());
        }
        let duration = start.elapsed();
        let avg_time = duration / iterations_dihed;

        println!("generate_dihedral_hashes ({iterations_dihed} iterations):");
        println!("  Total time: {duration:?}");
        println!("  Avg time:   {avg_time:?}");
        println!("=========================\n");
    }
}

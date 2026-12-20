//! Allocation-free similarity metrics with `f64` accumulation and deterministic edge handling.

/// Sanitizes an input scalar to a non-negative finite `f64`, mapping negative and non-finite
/// values (`NaN`, `+/-inf`) to `0.0`.
#[inline]
fn sanitize_non_neg(value: f32) -> f64 {
    if value.is_finite() && value > 0.0 { f64::from(value) } else { 0.0 }
}

/// Computes Continuous Tanimoto similarity over non-negative slices:
/// `T(a, b) = (a . b) / (||a||_2^2 + ||b||_2^2 - a . b)`.
///
/// Negative and non-finite inputs are clamped to `0.0`. Missing elements on the shorter slice are
/// treated as `0.0`. Returns `1.0` when both vectors are all-zero, and clamps outputs to
/// `[0.0, 1.0]`.
#[must_use]
pub fn continuous_tanimoto(a: &[f32], b: &[f32]) -> f32 {
    let len = a.len().max(b.len());
    let mut dot = 0.0_f64;
    let mut norm_a = 0.0_f64;
    let mut norm_b = 0.0_f64;

    for i in 0..len {
        let av = sanitize_non_neg(a.get(i).copied().unwrap_or(0.0));
        let bv = sanitize_non_neg(b.get(i).copied().unwrap_or(0.0));
        dot += av * bv;
        norm_a += av * av;
        norm_b += bv * bv;
    }

    if norm_a == 0.0 && norm_b == 0.0 {
        return 1.0;
    }
    let denom = norm_a + norm_b - dot;
    if denom <= 0.0 {
        return if dot > 0.0 { 1.0 } else { 0.0 };
    }
    (dot / denom).clamp(0.0, 1.0) as f32
}

/// Computes Weighted Jaccard (Ruzicka) similarity over non-negative slices:
/// `J_w(a, b) = sum(min(a_i, b_i)) / sum(max(a_i, b_i))`.
///
/// Preferred over L2 Tanimoto for L1-normalized histograms where a single dominant bin would
/// otherwise outweigh the rest of the distribution. Negative and non-finite inputs are clamped to
/// `0.0`, missing elements on the shorter slice are treated as `0.0`, and both-zero inputs return
/// `1.0`.
#[must_use]
pub fn weighted_jaccard(a: &[f32], b: &[f32]) -> f32 {
    let len = a.len().max(b.len());
    let mut min_sum = 0.0_f64;
    let mut max_sum = 0.0_f64;

    for i in 0..len {
        let av = sanitize_non_neg(a.get(i).copied().unwrap_or(0.0));
        let bv = sanitize_non_neg(b.get(i).copied().unwrap_or(0.0));
        min_sum += av.min(bv);
        max_sum += av.max(bv);
    }

    if max_sum <= 0.0 {
        return 1.0;
    }
    (min_sum / max_sum).clamp(0.0, 1.0) as f32
}

/// Computes Sorensen-Dice similarity over non-negative slices:
/// `D(a, b) = 2 * (a . b) / (||a||_2^2 + ||b||_2^2)`.
///
/// Negative and non-finite inputs are clamped to `0.0`. Missing elements on the shorter slice are
/// treated as `0.0`. Returns `1.0` when both vectors are all-zero, and clamps outputs to
/// `[0.0, 1.0]`.
#[must_use]
pub fn dice_similarity(a: &[f32], b: &[f32]) -> f32 {
    let len = a.len().max(b.len());
    let mut dot = 0.0_f64;
    let mut norm_a = 0.0_f64;
    let mut norm_b = 0.0_f64;

    for i in 0..len {
        let av = sanitize_non_neg(a.get(i).copied().unwrap_or(0.0));
        let bv = sanitize_non_neg(b.get(i).copied().unwrap_or(0.0));
        dot += av * bv;
        norm_a += av * av;
        norm_b += bv * bv;
    }

    let denom = norm_a + norm_b;
    if denom <= 0.0 {
        return 1.0;
    }
    ((2.0 * dot) / denom).clamp(0.0, 1.0) as f32
}

/// Computes binary Tanimoto (Jaccard) similarity over bit-packed `u64` slices using POPCNT.
///
/// Missing tail words on the shorter slice are treated as `0`. Returns `1.0` when both bitsets
/// are empty (all-zero).
#[must_use]
pub fn binary_tanimoto_bitpacked(a: &[u64], b: &[u64]) -> f32 {
    let len = a.len().max(b.len());
    let mut intersection = 0_u64;
    let mut union = 0_u64;

    for i in 0..len {
        let wa = a.get(i).copied().unwrap_or(0);
        let wb = b.get(i).copied().unwrap_or(0);
        intersection = intersection.saturating_add(u64::from((wa & wb).count_ones()));
        union = union.saturating_add(u64::from((wa | wb).count_ones()));
    }

    if union == 0 {
        return 1.0;
    }
    (intersection as f64 / union as f64).clamp(0.0, 1.0) as f32
}

#[cfg(debug_assertions)]
fn is_strictly_sorted<T: Ord>(items: &[T]) -> bool {
    let mut prev: Option<&T> = None;
    for item in items {
        if let Some(p) = prev
            && p >= item
        {
            return false;
        }
        prev = Some(item);
    }
    true
}

/// Computes binary Tanimoto (Jaccard) similarity over strictly sorted, deduplicated slices.
///
/// Returns `1.0` when both sets are empty. Callers must provide strictly ascending slices without
/// duplicates (checked by `debug_assert!`).
#[must_use]
pub fn binary_tanimoto_sets<T: Ord>(a: &[T], b: &[T]) -> f32 {
    debug_assert!(is_strictly_sorted(a), "binary_tanimoto_sets input `a` must be strictly sorted");
    debug_assert!(is_strictly_sorted(b), "binary_tanimoto_sets input `b` must be strictly sorted");

    let mut i = 0_usize;
    let mut j = 0_usize;
    let mut intersection = 0_usize;
    let mut union = 0_usize;

    while let (Some(av), Some(bv)) = (a.get(i), b.get(j)) {
        match av.cmp(bv) {
            std::cmp::Ordering::Equal => {
                intersection = intersection.saturating_add(1);
                union = union.saturating_add(1);
                i = i.saturating_add(1);
                j = j.saturating_add(1);
            },
            std::cmp::Ordering::Less => {
                union = union.saturating_add(1);
                i = i.saturating_add(1);
            },
            std::cmp::Ordering::Greater => {
                union = union.saturating_add(1);
                j = j.saturating_add(1);
            },
        }
    }

    union =
        union.saturating_add(a.len().saturating_sub(i)).saturating_add(b.len().saturating_sub(j));
    if union == 0 {
        return 1.0;
    }
    (intersection as f64 / union as f64).clamp(0.0, 1.0) as f32
}

#[cfg(test)]
mod tests {
    use super::*;

    fn approx_eq(actual: f32, expected: f32, eps: f32) {
        assert!(
            (actual - expected).abs() <= eps,
            "expected {expected:.6}, got {actual:.6} (diff {:.6} > {eps})",
            (actual - expected).abs()
        );
    }

    #[test]
    fn continuous_metrics_identity_disjoint_and_zero() {
        let v = [0.2_f32, 0.5, 0.8, 1.0];
        approx_eq(continuous_tanimoto(&v, &v), 1.0, 1e-6);
        approx_eq(weighted_jaccard(&v, &v), 1.0, 1e-6);
        approx_eq(dice_similarity(&v, &v), 1.0, 1e-6);

        let a = [1.0_f32, 0.0, 2.0, 0.0];
        let b = [0.0_f32, 3.0, 0.0, 4.0];
        approx_eq(continuous_tanimoto(&a, &b), 0.0, 1e-6);
        approx_eq(weighted_jaccard(&a, &b), 0.0, 1e-6);
        approx_eq(dice_similarity(&a, &b), 0.0, 1e-6);

        let zeros = [0.0_f32; 4];
        approx_eq(continuous_tanimoto(&zeros, &zeros), 1.0, 1e-6);
        approx_eq(weighted_jaccard(&zeros, &zeros), 1.0, 1e-6);
        approx_eq(dice_similarity(&zeros, &zeros), 1.0, 1e-6);
        approx_eq(continuous_tanimoto(&[], &[]), 1.0, 1e-6);
        approx_eq(weighted_jaccard(&[], &[]), 1.0, 1e-6);
        approx_eq(dice_similarity(&[], &[]), 1.0, 1e-6);

        approx_eq(continuous_tanimoto(&v, &zeros), 0.0, 1e-6);
        approx_eq(weighted_jaccard(&v, &zeros), 0.0, 1e-6);
        approx_eq(dice_similarity(&v, &zeros), 0.0, 1e-6);
    }

    #[test]
    fn continuous_tanimoto_is_magnitude_sensitive_unlike_cosine() {
        let low = [1.0_f32, 1.0];
        let high = [10.0_f32, 10.0];
        // T = 20 / (2 + 200 - 20) = 20 / 182 ~= 0.109890 (cosine would be 1.0).
        approx_eq(continuous_tanimoto(&low, &high), 20.0 / 182.0, 1e-6);
        // D = 40 / (2 + 200) = 40 / 202 ~= 0.198020.
        approx_eq(dice_similarity(&low, &high), 40.0 / 202.0, 1e-6);
        // J_w = 2 / 20 = 0.1.
        approx_eq(weighted_jaccard(&low, &high), 0.1, 1e-6);
    }

    #[test]
    fn weighted_jaccard_differs_from_tanimoto_on_peaked_histograms() {
        // A dominant shared bin masks tail differences in L2 Tanimoto more than in L1 Ruzicka.
        let h1 = [0.8_f32, 0.2, 0.0];
        let h2 = [0.8_f32, 0.0, 0.2];
        let jw = weighted_jaccard(&h1, &h2);
        let ct = continuous_tanimoto(&h1, &h2);
        approx_eq(jw, 0.8 / 1.2, 1e-6);
        approx_eq(ct, 0.64 / (0.68 + 0.68 - 0.64), 1e-6);
        assert!(ct > jw, "expected L2 Tanimoto ({ct}) > L1 Ruzicka ({jw}) on peaked histograms");
    }

    #[test]
    fn continuous_metrics_sanitize_negative_and_non_finite_values() {
        let bad = [-5.0_f32, f32::NAN, f32::INFINITY, f32::NEG_INFINITY, 1.0];
        let clean = [0.0_f32, 0.0, 0.0, 0.0, 1.0];
        approx_eq(continuous_tanimoto(&bad, &clean), 1.0, 1e-6);
        approx_eq(weighted_jaccard(&bad, &clean), 1.0, 1e-6);
        approx_eq(dice_similarity(&bad, &clean), 1.0, 1e-6);

        let all_bad = [-1.0_f32, f32::NAN, f32::NEG_INFINITY];
        approx_eq(continuous_tanimoto(&all_bad, &all_bad), 1.0, 1e-6);
        approx_eq(weighted_jaccard(&all_bad, &all_bad), 1.0, 1e-6);
        approx_eq(dice_similarity(&all_bad, &all_bad), 1.0, 1e-6);
    }

    #[test]
    fn mismatched_slice_lengths_zero_pad_without_panicking() {
        let short = [1.0_f32];
        let long = [1.0_f32, 1.0];
        approx_eq(continuous_tanimoto(&short, &long), 0.5, 1e-6);
        approx_eq(weighted_jaccard(&short, &long), 0.5, 1e-6);
        approx_eq(dice_similarity(&short, &long), 2.0 / 3.0, 1e-6);
        approx_eq(continuous_tanimoto(&long, &short), 0.5, 1e-6);
        approx_eq(weighted_jaccard(&long, &short), 0.5, 1e-6);
        approx_eq(dice_similarity(&long, &short), 2.0 / 3.0, 1e-6);
    }

    #[test]
    fn binary_tanimoto_bitpacked_and_sets_agree() {
        let a_bits = [0b1011_u64, 0b0100];
        let b_bits = [0b1101_u64];
        // Words 0: intersection={0,3} (2), union={0,1,2,3} (4).
        // Word 1: a has bit 2 set (1), b padded with 0 -> union=+1.
        // Total = 2 / 5 = 0.4.
        approx_eq(binary_tanimoto_bitpacked(&a_bits, &b_bits), 0.4, 1e-6);

        let a_set: [u16; 4] = [0, 1, 3, 66];
        let b_set: [u16; 3] = [0, 2, 3];
        approx_eq(binary_tanimoto_sets(&a_set, &b_set), 0.4, 1e-6);

        approx_eq(binary_tanimoto_bitpacked(&[], &[]), 1.0, 1e-6);
        approx_eq(binary_tanimoto_bitpacked(&[0, 0], &[0]), 1.0, 1e-6);
        approx_eq(binary_tanimoto_sets::<u16>(&[], &[]), 1.0, 1e-6);
        approx_eq(binary_tanimoto_sets(&[1_u16, 2], &[3, 4]), 0.0, 1e-6);
        approx_eq(binary_tanimoto_sets(&[1_u16, 2, 5], &[1, 2, 5]), 1.0, 1e-6);
    }
}

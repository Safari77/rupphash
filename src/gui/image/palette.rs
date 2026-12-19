use eframe::egui;
use oklab::{LinearRgb, Oklab, linear_srgb_to_oklab, oklab_to_linear_srgb};

/// Gaussian sigma in thumbnail pixels.
const BLUR_SIGMA: f32 = 1.666;

/// Separable Gaussian blur, run in linear light on alpha-weighted colour.
///
/// Blurring gamma-encoded values darkens the result, and blurring straight
/// colour bleeds transparent pixels' RGB into their neighbours, so this
/// premultiplies into linear space, blurs, then divides the alpha back out.
pub(super) fn blur_backdrop(px: &[egui::Color32], w: usize, h: usize) -> egui::ColorImage {
    let n = w.saturating_mul(h);
    let Some(px_slice) = px.get(..n).filter(|_| n > 0) else {
        return egui::ColorImage::filled([1, 1], egui::Color32::TRANSPARENT);
    };

    let mut buf: Vec<[f32; 4]> = Vec::with_capacity(n);
    for &c in px_slice {
        let [r, g, b, a] = c.to_srgba_unmultiplied();
        let a = a as f32 / 255.0;
        buf.push([
            srgb_to_linear(r as f32 / 255.0) * a,
            srgb_to_linear(g as f32 / 255.0) * a,
            srgb_to_linear(b as f32 / 255.0) * a,
            a,
        ]);
    }

    // Three sigma each side is where a Gaussian is worth truncating.
    let radius = (BLUR_SIGMA * 3.0).ceil() as isize;
    let mut kernel: Vec<f32> = (radius.saturating_neg()..=radius)
        .map(|i| {
            let x = i as f32 / BLUR_SIGMA;
            (-0.5 * x * x).exp()
        })
        .collect();
    let sum: f32 = kernel.iter().sum();
    for k in &mut kernel {
        *k /= sum;
    }

    // Horizontal, then vertical. Edges clamp, which stops the border fading
    // out against nothing where the kernel runs off the thumbnail.
    let mut tmp = vec![[0.0f32; 4]; n];
    let w_max = (w as isize).saturating_sub(1);
    let h_max = (h as isize).saturating_sub(1);
    for (src_row, dst_row) in buf.chunks_exact(w).zip(tmp.chunks_exact_mut(w)) {
        for (x, dst_px) in dst_row.iter_mut().enumerate() {
            let mut acc = [0.0f32; 4];
            for (ki, &kv) in kernel.iter().enumerate() {
                let sx =
                    (x as isize).saturating_add(ki as isize).saturating_sub(radius).clamp(0, w_max)
                        as usize;
                if let Some(&s) = src_row.get(sx) {
                    for (a, &sv) in acc.iter_mut().zip(s.iter()) {
                        *a += sv * kv;
                    }
                }
            }
            *dst_px = acc;
        }
    }
    for x in 0..w {
        for y in 0..h {
            let mut acc = [0.0f32; 4];
            for (ki, &kv) in kernel.iter().enumerate() {
                let sy =
                    (y as isize).saturating_add(ki as isize).saturating_sub(radius).clamp(0, h_max)
                        as usize;
                if let Some(&s) = tmp.get(sy.saturating_mul(w).saturating_add(x)) {
                    for (a, &sv) in acc.iter_mut().zip(s.iter()) {
                        *a += sv * kv;
                    }
                }
            }
            if let Some(dst_px) = buf.get_mut(y.saturating_mul(w).saturating_add(x)) {
                *dst_px = acc;
            }
        }
    }

    let pixels = buf
        .iter()
        .map(|p| {
            let a = p[3].clamp(0.0, 1.0);
            if a <= 1.0 / 255.0 {
                return egui::Color32::TRANSPARENT;
            }
            let enc = |v: f32| (linear_to_srgb((v / a).clamp(0.0, 1.0)) * 255.0).round() as u8;
            egui::Color32::from_rgba_unmultiplied(
                enc(p[0]),
                enc(p[1]),
                enc(p[2]),
                (a * 255.0).round() as u8,
            )
        })
        .collect();

    egui::ColorImage::new([w, h], pixels)
}

#[inline(always)]
pub(super) fn srgb_to_linear(c: f32) -> f32 {
    if c <= 0.04045 { c / 12.92 } else { ((c + 0.055) / 1.055).powf(2.4) }
}

#[inline(always)]
fn linear_to_srgb(c: f32) -> f32 {
    if c <= 0.0031308 { c * 12.92 } else { 1.055 * c.powf(1.0 / 2.4) - 0.055 }
}

/// Undo egui's alpha premultiplication, or `None` for a fully transparent
/// pixel — one that carries no colour at all and would only drag the analysis
/// towards black.
///
/// `ColorImage` stores premultiplied `Color32`, so a half-transparent red is
/// held at half intensity. Reading those bytes as if they were straight sRGB
/// reports it as a dark red, which skews both the histogram and the palette.
#[inline]
pub(super) fn straight_rgb(px: egui::Color32) -> Option<(u8, u8, u8)> {
    if px.a() == 0 {
        return None;
    }
    let [r, g, b, _] = px.to_srgba_unmultiplied();
    Some((r, g, b))
}

/// `straight_rgb` for a raw premultiplied RGBA quad, carried on into Oklab.
#[inline]
pub(super) fn oklab_from_premultiplied([r, g, b, a]: [u8; 4]) -> Option<Oklab> {
    let (r, g, b) = straight_rgb(egui::Color32::from_rgba_premultiplied(r, g, b, a))?;
    let lr = srgb_to_linear(r as f32 / 255.0);
    let lg = srgb_to_linear(g as f32 / 255.0);
    let lb = srgb_to_linear(b as f32 / 255.0);
    Some(linear_srgb_to_oklab(LinearRgb { r: lr, g: lg, b: lb }))
}

/// Compute a contrasting border color by inverting lightness and rotating hue 180° in Oklab.
pub(super) fn opposite_color(color: egui::Color32) -> egui::Color32 {
    let lr = srgb_to_linear(color.r() as f32 / 255.0);
    let lg = srgb_to_linear(color.g() as f32 / 255.0);
    let lb = srgb_to_linear(color.b() as f32 / 255.0);
    let ok = linear_srgb_to_oklab(LinearRgb { r: lr, g: lg, b: lb });
    let opp = Oklab {
        l: 1.0 - ok.l, // invert lightness
        a: -ok.a,      // rotate hue 180°
        b: -ok.b,
    };
    let lin = oklab_to_linear_srgb(opp);
    let r = (linear_to_srgb(lin.r).clamp(0.0, 1.0) * 255.0).round() as u8;
    let g = (linear_to_srgb(lin.g).clamp(0.0, 1.0) * 255.0).round() as u8;
    let b = (linear_to_srgb(lin.b).clamp(0.0, 1.0) * 255.0).round() as u8;
    egui::Color32::from_rgb(r, g, b)
}

/// K-means++ clustering with Logarithmic Culling and Oklch Distance.
pub(super) fn kmeans_palette(
    pixels: &[Oklab],
    dominant_colors: usize,
    sat_bias: f32,
    pal_sort: crate::db::PaletteSort,
) -> Vec<(egui::Color32, f32)> {
    let k = dominant_colors.clamp(1, 25);

    if pixels.is_empty() {
        return vec![(egui::Color32::BLACK, 1.0 / k as f32); k];
    }

    let mut working_pixels = Vec::with_capacity(pixels.len());
    let mut weights = Vec::with_capacity(pixels.len());

    let dark_tuning = 8.0;

    for &p in pixels {
        if p.l < 0.05 {
            continue;
        }

        let chroma = (p.a.powi(2) + p.b.powi(2)).sqrt();
        let l_weight = (p.l * dark_tuning).log10();

        if l_weight > 0.0 {
            let color_boost = 1.0 + (chroma * 15.0).powf(1.5) * sat_bias;

            working_pixels.push(p);
            weights.push(l_weight * color_boost);
        }
    }

    if working_pixels.len() < k {
        working_pixels = pixels.to_vec();
        weights = vec![1.0; pixels.len()];
    }

    // We group every pixel into one of 4 dominant color zones using Oklab's native axes
    let mut zone_weights = [0.0f32; 4];

    for (p, &w) in working_pixels.iter().zip(weights.iter()) {
        if p.a.abs() > p.b.abs() {
            if p.a > 0.0 {
                zone_weights[0] += w;
            } else {
                zone_weights[1] += w;
            }
        } else if p.b > 0.0 {
            zone_weights[2] += w;
        } else {
            zone_weights[3] += w;
        }
    }

    let active_zones = zone_weights.iter().filter(|&&w| w > 0.0).count() as f32;
    let avg_zone_weight =
        if active_zones > 0.0 { zone_weights.iter().sum::<f32>() / active_zones } else { 1.0 };

    // Equalizing
    for (p, w) in working_pixels.iter().zip(weights.iter_mut()) {
        let zw = if p.a.abs() > p.b.abs() {
            if p.a > 0.0 { zone_weights[0] } else { zone_weights[1] }
        } else if p.b > 0.0 {
            zone_weights[2]
        } else {
            zone_weights[3]
        };

        if zw > 0.0 {
            let equalization_factor = (avg_zone_weight / zw).sqrt();
            *w *= equalization_factor;
        }
    }

    #[derive(Clone, Copy)]
    struct PackedPixel {
        l: f32,
        a: f32,
        b: f32,
        c: f32,
        h: f32,
        weight: f32,
        is_dark: bool,
    }

    let packed_pixels: Vec<PackedPixel> = working_pixels
        .iter()
        .zip(weights.iter())
        .map(|(p, &w)| PackedPixel {
            l: p.l,
            a: p.a,
            b: p.b,
            c: (p.a.powi(2) + p.b.powi(2)).sqrt(),
            h: p.b.atan2(p.a),
            weight: w,
            is_dark: p.l < 0.6,
        })
        .collect();

    let Some(&first_px) = working_pixels.first() else {
        return vec![(egui::Color32::BLACK, 1.0 / k as f32); k];
    };
    let mut centroids = vec![first_px; k];
    let mut centroid_chromas = vec![0.0f32; k];
    let mut centroid_hues = vec![0.0f32; k];
    let mut min_dists = vec![f32::MAX; packed_pixels.len()];

    let mut rng_state: u64 = 0x5EED_C0DE_1234_5678;
    let mut xorshift = || -> u64 {
        rng_state ^= rng_state << 13;
        rng_state ^= rng_state >> 7;
        rng_state ^= rng_state << 17;
        rng_state
    };

    let total_w: f32 = packed_pixels.iter().map(|p| p.weight).sum();
    let mut threshold = (xorshift() as f32 / u64::MAX as f32) * total_w;
    for (p, &wp) in packed_pixels.iter().zip(working_pixels.iter()) {
        threshold -= p.weight;
        if threshold <= 0.0 {
            if let Some(c0) = centroids.first_mut() {
                *c0 = wp;
            }
            break;
        }
    }

    #[derive(Clone, Copy)]
    struct CentroidData {
        l: f32,
        c: f32,
        h: f32,
        is_dark: bool,
    }

    let c0 = centroids.first().copied().unwrap_or(first_px);
    let c0_chroma = (c0.a.powi(2) + c0.b.powi(2)).sqrt();
    let c0_hue = c0.b.atan2(c0.a);
    if let Some(slot) = centroid_chromas.first_mut() {
        *slot = c0_chroma;
    }
    if let Some(slot) = centroid_hues.first_mut() {
        *slot = c0_hue;
    }
    let mut new_cd = CentroidData { l: c0.l, c: c0_chroma, h: c0_hue, is_dark: c0.l < 0.6 };

    let calc_packed_dist = |p: &PackedPixel, cd: &CentroidData| -> f32 {
        let dl = (p.l - cd.l) * 2.0;
        let dc = (p.c - cd.c) * 4.0;
        let mut d_h_angle = (p.h - cd.h).abs();
        if d_h_angle > std::f32::consts::PI {
            d_h_angle = std::f32::consts::PI * 2.0 - d_h_angle;
        }
        let mut eff_chroma = p.c.max(cd.c);
        if p.is_dark && cd.is_dark && eff_chroma > 0.015 {
            eff_chroma = eff_chroma.max(0.04);
        }
        eff_chroma = eff_chroma.min(0.25);
        let dh_weighted = d_h_angle * eff_chroma * 3.0;

        dl * dl + dc * dc + dh_weighted * dh_weighted
    };

    for (md, p) in min_dists.iter_mut().zip(packed_pixels.iter()) {
        *md = calc_packed_dist(p, &new_cd);
    }

    for ki in 1..k {
        let total: f32 =
            min_dists.iter().zip(packed_pixels.iter()).map(|(&d, p)| d * p.weight).sum();

        let chosen = if total <= 0.0 || !total.is_finite() {
            let pick = (xorshift() as usize).checked_rem(working_pixels.len()).unwrap_or(0);
            working_pixels.get(pick).copied().unwrap_or(first_px)
        } else {
            let mut target = (xorshift() as f32 / u64::MAX as f32) * total;
            let mut picked = centroids.get(ki).copied().unwrap_or(first_px);
            for ((&d, p), &wp) in
                min_dists.iter().zip(packed_pixels.iter()).zip(working_pixels.iter())
            {
                target -= d * p.weight;
                if target <= 0.0 {
                    picked = wp;
                    break;
                }
            }
            picked
        };

        if let Some(slot) = centroids.get_mut(ki) {
            *slot = chosen;
        }
        let chroma = (chosen.a.powi(2) + chosen.b.powi(2)).sqrt();
        let hue = chosen.b.atan2(chosen.a);
        if let Some(slot) = centroid_chromas.get_mut(ki) {
            *slot = chroma;
        }
        if let Some(slot) = centroid_hues.get_mut(ki) {
            *slot = hue;
        }
        new_cd = CentroidData { l: chosen.l, c: chroma, h: hue, is_dark: chosen.l < 0.6 };

        for (md, p) in min_dists.iter_mut().zip(packed_pixels.iter()) {
            let d = calc_packed_dist(p, &new_cd);
            if d < *md {
                *md = d;
            }
        }
    }

    let calc_dist_centroids = |p: &Oklab, c: &Oklab| -> f32 {
        let p_c = (p.a.powi(2) + p.b.powi(2)).sqrt();
        let c_c = (c.a.powi(2) + c.b.powi(2)).sqrt();
        let mut d_h_angle = (p.b.atan2(p.a) - c.b.atan2(c.a)).abs();
        if d_h_angle > std::f32::consts::PI {
            d_h_angle = std::f32::consts::PI * 2.0 - d_h_angle;
        }
        let mut effective_chroma = p_c.max(c_c);
        if p.l < 0.6 && c.l < 0.6 && effective_chroma > 0.015 {
            effective_chroma = effective_chroma.max(0.04);
        }
        effective_chroma = effective_chroma.min(0.25);
        let dl = (p.l - c.l) * 2.0;
        let dc = (p_c - c_c) * 4.0;
        let dh_weighted = d_h_angle * effective_chroma * 3.0;
        dl * dl + dc * dc + dh_weighted * dh_weighted
    };

    // K-Means iterations
    let mut final_counts = vec![0.0f32; k];
    for _ in 0..20 {
        let mut counts = vec![0.0f32; k];
        let mut sums = vec![(0.0f32, 0.0f32, 0.0f32); k];

        let cent_data: Vec<CentroidData> = centroids
            .iter()
            .map(|c| CentroidData {
                l: c.l,
                c: (c.a.powi(2) + c.b.powi(2)).sqrt(),
                h: c.b.atan2(c.a),
                is_dark: c.l < 0.6,
            })
            .collect();
        let cd_slice = &cent_data[..];

        for p in &packed_pixels {
            let mut min_dist = f32::MAX;
            let mut best_idx = 0;

            for (i, cd) in cd_slice.iter().enumerate() {
                let dl = (p.l - cd.l) * 2.0;
                let dl_sq = dl * dl;
                if dl_sq >= min_dist {
                    continue;
                }

                let dc = (p.c - cd.c) * 4.0;
                let dc_sq = dc * dc;
                let base_dist = dl_sq + dc_sq;
                if base_dist >= min_dist {
                    continue;
                }

                let mut d_h_angle = (p.h - cd.h).abs();
                if d_h_angle > std::f32::consts::PI {
                    d_h_angle = std::f32::consts::PI * 2.0 - d_h_angle;
                }

                let mut eff_chroma = p.c.max(cd.c);
                if p.is_dark && cd.is_dark && eff_chroma > 0.015 {
                    eff_chroma = eff_chroma.max(0.04);
                }
                eff_chroma = eff_chroma.min(0.25);

                let dh_weighted = d_h_angle * eff_chroma * 3.0;
                let dist_sq = base_dist + dh_weighted * dh_weighted;

                if dist_sq < min_dist {
                    min_dist = dist_sq;
                    best_idx = i;
                }
            }

            if let (Some(c_slot), Some(s_slot)) = (counts.get_mut(best_idx), sums.get_mut(best_idx))
            {
                *c_slot += p.weight;
                s_slot.0 += p.l * p.weight;
                s_slot.1 += p.a * p.weight;
                s_slot.2 += p.b * p.weight;
            }
        }

        let mut max_shift = 0.0f32;
        for ((centroid, &count), &(sum_l, sum_a, sum_b)) in
            centroids.iter_mut().zip(counts.iter()).zip(sums.iter())
        {
            if count > 0.0 {
                let new_l = sum_l / count;
                let new_a = sum_a / count;
                let new_b = sum_b / count;

                let shift = calc_dist_centroids(centroid, &Oklab { l: new_l, a: new_a, b: new_b });

                max_shift = max_shift.max(shift);
                centroid.l = new_l;
                centroid.a = new_a;
                centroid.b = new_b;
            }
        }
        if max_shift < 1e-6 {
            final_counts = counts;
            break;
        }
        final_counts = counts;
    }

    let mut clusters: Vec<(f32, Oklab)> =
        centroids.into_iter().zip(final_counts.iter().copied()).map(|(c, cnt)| (cnt, c)).collect();

    clusters.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));

    let mut unique_centroids: Vec<(f32, Oklab)> = Vec::new();
    let total_pixels: f32 = clusters.iter().map(|(count, _)| count).sum();

    for (count, c) in clusters {
        if count <= 0.0 {
            continue;
        }

        let mut too_close = false;
        let is_tiny_spot = count < (total_pixels * 0.015);

        for &(kept_count, kept_c) in &unique_centroids {
            let dist = calc_dist_centroids(&c, &kept_c);
            let is_dark_collision = c.l < 0.35 && kept_c.l < 0.35;

            let tiny_merge_dist = if is_dark_collision { 0.0005 } else { 0.0015 };
            let standard_merge_dist = if is_dark_collision { 0.0001 } else { 0.0003 };

            if dist < standard_merge_dist
                || (is_tiny_spot && dist < tiny_merge_dist && count < kept_count * 0.5)
            {
                too_close = true;
                break;
            }
        }

        if !too_close {
            unique_centroids.push((count, c));
        }
    }

    if unique_centroids.is_empty() {
        return vec![(egui::Color32::BLACK, 1.0 / k as f32); k];
    }

    let final_k = unique_centroids.len();
    let grey_threshold = 0.01;

    let mut chromatic_buckets: std::collections::HashSet<i32> = std::collections::HashSet::new();
    let mut bucket_counts: [u32; 8] = [0; 8];
    for (_, c) in &unique_centroids {
        let chroma = (c.a.powi(2) + c.b.powi(2)).sqrt();
        if chroma >= grey_threshold {
            let mut h = c.b.atan2(c.a);
            if h < 0.0 {
                h += std::f32::consts::PI * 2.0;
            }
            let bucket = (((h * 8.0) / (std::f32::consts::PI * 2.0)).round() as i32).rem_euclid(8);
            chromatic_buckets.insert(bucket);
            if let Some(slot) = bucket_counts.get_mut(bucket as usize) {
                *slot = slot.saturating_add(1);
            }
        }
    }

    let use_lightness_only =
        pal_sort == crate::db::PaletteSort::Luminance || chromatic_buckets.len() <= 2;

    let dominant_bucket = bucket_counts
        .iter()
        .enumerate()
        .max_by_key(|&(_, cnt)| cnt)
        .map(|(i, _)| i as i32)
        .unwrap_or(0);

    let total_weight: f32 = unique_centroids.iter().map(|(w, _)| w).sum();
    let total_weight = if total_weight > 0.0 { total_weight } else { 1.0 };

    let mut result: Vec<(egui::Color32, f32)> = Vec::with_capacity(final_k);
    let mut sort_keys: Vec<(i32, u32)> = Vec::with_capacity(final_k);

    for &(weight, ref centroid) in unique_centroids.iter().take(final_k) {
        let l_key = (centroid.l.clamp(0.0, 1.0) * 1000.0) as u32;

        if use_lightness_only {
            sort_keys.push((0, l_key));
        } else {
            let chroma = (centroid.a.powi(2) + centroid.b.powi(2)).sqrt();
            if chroma < grey_threshold {
                sort_keys.push((dominant_bucket, l_key));
            } else {
                let mut h = centroid.b.atan2(centroid.a);
                if h < 0.0 {
                    h += std::f32::consts::PI * 2.0;
                }
                let hue_bucket =
                    (((h * 8.0) / (std::f32::consts::PI * 2.0)).round() as i32).rem_euclid(8);
                sort_keys.push((hue_bucket, l_key));
            }
        }

        let srgb_linear = oklab_to_linear_srgb(*centroid);
        let r = (linear_to_srgb(srgb_linear.r).clamp(0.0, 1.0) * 255.0).round() as u8;
        let g = (linear_to_srgb(srgb_linear.g).clamp(0.0, 1.0) * 255.0).round() as u8;
        let b = (linear_to_srgb(srgb_linear.b).clamp(0.0, 1.0) * 255.0).round() as u8;
        result.push((egui::Color32::from_rgb(r, g, b), weight / total_weight));
    }

    let mut keyed: Vec<((i32, u32), (egui::Color32, f32))> =
        sort_keys.into_iter().zip(result).collect();
    keyed.sort_by_key(|&(key, _)| key);
    keyed.into_iter().map(|(_, entry)| entry).collect()
}

use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::Arc,
    thread,
};

use crossbeam_channel::{Receiver, Sender, unbounded};
use eframe::egui;
use image::{DynamicImage, GrayImage, Luma};
use rupphash::{
    color_descriptor::{ColorDescriptor, ColorSimilarity},
    hamminghash::HammingHash,
    image_features::ImageFeatures,
    pdqhash::{apply_dihedral_grid, generate_pdq_features},
    similarity::{binary_tanimoto_sets, continuous_tanimoto},
};

use super::{
    gpu_tools::DecodedPixelBuffer,
    image::DeepPixels,
    sharpness::{GrayBuf, NormRoi, track_roi_ncc_with_max_shift},
    similar::min_dihedral_distance_with_variant,
};
use crate::db::AppContext;

/// Working side length used for dihedral detection, NCC alignment, and tile diffing.
const PAIR_WORK_MAX_SIDE: usize = 384;

/// Grid resolution (`8x8` tiles) for non-blind luminance patch diffing.
const DIFF_GRID_SIDE: usize = 8;

/// Maximum translational shift fraction searched via `track_roi_ncc_with_max_shift`.
const PAIR_MAX_SHIFT_FRAC: f32 = 0.20;

/// Minimum NCC confidence required to trust translational alignment.
const PAIR_MIN_NCC_CONF: f32 = 0.25;

/// Upper bound of cached pair analyses kept in memory.
const MAX_CACHED_PAIRS: usize = 24;

/// First derived tag ID assigned by `phdupes` (`0xF000+`), excluded from standard EXIF Jaccard.
const FIRST_DERIVED_TAG_ID: u16 = 0xF000;

/// High-level interpretation of aligned patch-wise Tanimoto differences between two duplicates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PairDiffKind {
    UniformRecompression,
    LocalizedEdit,
    GlobalChange,
    Misaligned,
}

impl PairDiffKind {
    #[must_use]
    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::UniformRecompression => "Uniform (recompress)",
            Self::LocalizedEdit => "Localized edit",
            Self::GlobalChange => "Global change",
            Self::Misaligned => "Misaligned",
        }
    }
}

/// EXIF standard-tag set similarity between two images (`tag_id < 0xF000`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct MetadataSimilarity {
    pub jaccard: f32,
    pub shared_tags: usize,
    pub only_in_a: usize,
    pub only_in_b: usize,
}

/// Summary of Stage-2 non-blind alignment, tile diffing, color/exposure comparison, and EXIF
/// tag overlap for an active A/B duplicate pair.
#[derive(Debug, Clone)]
pub(super) struct PairAnalysisSummary {
    pub kind: PairDiffKind,
    /// Canonical PDQ dihedral transform applied to image A to match image B (`0..=7`).
    pub dihedral_variant: u8,
    pub pdq_distance: u32,
    /// Recovered translational shift `(dx, dy)` in working-grid pixels (A relative to B).
    pub shift_px: (i32, i32),
    pub ncc_confidence: f32,
    pub median_tile: f32,
    pub p10_tile: f32,
    pub min_tile: f32,
    /// Per-tile Continuous Tanimoto scores (`DIFF_GRID_SIDE * DIFF_GRID_SIDE`).
    pub _tile_scores: Vec<f32>,
    pub color: ColorSimilarity,
    pub metadata: Option<MetadataSimilarity>,
}

type PairKey = (PathBuf, PathBuf);

struct PairRequest {
    path_a: PathBuf,
    path_b: PathBuf,
    hash_a: Option<[u8; 32]>,
    hash_b: Option<[u8; 32]>,
    buf_a: Arc<DecodedPixelBuffer>,
    buf_b: Arc<DecodedPixelBuffer>,
    db_ctx: Arc<AppContext>,
    egui_ctx: Option<egui::Context>,
}

enum PairResponse {
    Ready { key: PairKey, summary: PairAnalysisSummary },
    Skipped { key: PairKey },
}

/// Background worker and bounded cache for non-blind A/B duplicate pair verification.
pub(super) struct PairDiffState {
    cache: HashMap<PairKey, PairAnalysisSummary>,
    pending: HashSet<PairKey>,
    request_tx: Sender<PairRequest>,
    result_rx: Receiver<PairResponse>,
}

impl PairDiffState {
    #[must_use]
    pub(super) fn new() -> Self {
        let (request_tx, request_rx) = unbounded::<PairRequest>();
        let (result_tx, result_rx) = unbounded::<PairResponse>();
        let _ = thread::Builder::new()
            .name("phdupes-pair-diff".to_string())
            .spawn(move || pair_diff_worker_loop(request_rx, result_tx));
        Self { cache: HashMap::new(), pending: HashSet::new(), request_tx, result_rx }
    }

    pub(super) fn poll_results(&mut self, ctx: &egui::Context) {
        while let Ok(resp) = self.result_rx.try_recv() {
            match resp {
                PairResponse::Ready { key, summary } => {
                    self.pending.remove(&key);
                    if self.cache.len() >= MAX_CACHED_PAIRS
                        && let Some(evict_key) = self.cache.keys().next().cloned()
                    {
                        self.cache.remove(&evict_key);
                    }
                    self.cache.insert(key, summary);
                    ctx.request_repaint();
                },
                PairResponse::Skipped { key } => {
                    self.pending.remove(&key);
                },
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn ensure_requested(
        &mut self,
        path_a: &Path,
        path_b: &Path,
        hash_a: Option<[u8; 32]>,
        hash_b: Option<[u8; 32]>,
        buf_a: &Arc<DecodedPixelBuffer>,
        buf_b: &Arc<DecodedPixelBuffer>,
        db_ctx: &Arc<AppContext>,
        egui_ctx: Option<egui::Context>,
    ) {
        let key = (path_a.to_path_buf(), path_b.to_path_buf());
        if self.cache.contains_key(&key) || !self.pending.insert(key.clone()) {
            return;
        }
        let req = PairRequest {
            path_a: key.0.clone(),
            path_b: key.1.clone(),
            hash_a,
            hash_b,
            buf_a: Arc::clone(buf_a),
            buf_b: Arc::clone(buf_b),
            db_ctx: Arc::clone(db_ctx),
            egui_ctx,
        };
        if self.request_tx.send(req).is_err() {
            self.pending.remove(&key);
        }
    }

    #[must_use]
    pub(super) fn summary_for(&self, path_a: &Path, path_b: &Path) -> Option<&PairAnalysisSummary> {
        self.cache.get(&(path_a.to_path_buf(), path_b.to_path_buf()))
    }

    #[must_use]
    pub(super) fn is_pending(&self, path_a: &Path, path_b: &Path) -> bool {
        self.pending.contains(&(path_a.to_path_buf(), path_b.to_path_buf()))
    }

    pub(super) fn remove_path(&mut self, path: &Path) {
        self.cache.retain(|(a, b), _| a != path && b != path);
        self.pending.retain(|(a, b)| a != path && b != path);
    }

    pub(super) fn clear_cache(&mut self) {
        self.cache.clear();
        self.pending.clear();
    }
}

fn pair_diff_worker_loop(request_rx: Receiver<PairRequest>, result_tx: Sender<PairResponse>) {
    while let Ok(mut latest) = request_rx.recv() {
        while let Ok(newer) = request_rx.try_recv() {
            let _ = result_tx.send(PairResponse::Skipped { key: (latest.path_a, latest.path_b) });
            latest = newer;
        }

        let gray_a = buffer_to_work_gray(&latest.buf_a, PAIR_WORK_MAX_SIDE);
        let gray_b = buffer_to_work_gray(&latest.buf_b, PAIR_WORK_MAX_SIDE);
        let (variant, pdq_distance) = detect_dihedral_alignment(&gray_a, &gray_b);
        let desc_a = buffer_to_color_descriptor(&latest.buf_a, variant);
        let desc_b = buffer_to_color_descriptor(&latest.buf_b, 0);
        let color = desc_a.compare(&desc_b);

        let metadata = match (latest.hash_a, latest.hash_b) {
            (Some(ha), Some(hb)) => {
                let fa = latest.db_ctx.get_features(&ha).ok().flatten();
                let fb = latest.db_ctx.get_features(&hb).ok().flatten();
                match (fa, fb) {
                    (Some(ref a), Some(ref b)) => Some(exif_metadata_jaccard(a, b)),
                    _ => None,
                }
            },
            _ => None,
        };

        let mut summary = analyze_aligned_gray_pair(&gray_a, &gray_b, variant, pdq_distance, color);
        summary.metadata = metadata;

        let notify = latest.egui_ctx;
        let key = (latest.path_a, latest.path_b);
        if result_tx.send(PairResponse::Ready { key, summary }).is_err() {
            break;
        }
        if let Some(ctx) = notify {
            ctx.request_repaint();
        }
    }
}

/// Computes `ColorDescriptor` from any `DecodedPixelBuffer`, applying optional canonical PDQ
/// dihedral transform `variant` so thumbnail vectors align with the partner image.
fn buffer_to_color_descriptor(buf: &DecodedPixelBuffer, variant: u8) -> ColorDescriptor {
    let (sw, sh) = buf.dimensions();
    let w = sw as usize;
    let h = sh as usize;
    let (out_w, out_h) = match variant {
        1 | 3 | 6 | 7 => (h, w),
        _ => (w, h),
    };
    let read_src = |sx: usize, sy: usize| -> [f32; 3] {
        let idx = sy.saturating_mul(w).saturating_add(sx);
        match buf {
            DecodedPixelBuffer::Srgb8(img) => {
                let [r, g, b, _] =
                    img.pixels().get(idx).map_or([0, 0, 0, 255], |p| p.to_srgba_unmultiplied());
                [f32::from(r) / 255.0, f32::from(g) / 255.0, f32::from(b) / 255.0]
            },
            DecodedPixelBuffer::Deep { pixels: DeepPixels::Rgb10a2(words), .. } => {
                let word = words.get(idx).copied().unwrap_or(0);
                let r = (word & 0x3FF) as f32 / 1023.0;
                let g = ((word >> 10) & 0x3FF) as f32 / 1023.0;
                let b = ((word >> 20) & 0x3FF) as f32 / 1023.0;
                [r, g, b]
            },
            DecodedPixelBuffer::Deep { pixels: DeepPixels::Rgba16(samples), .. } => {
                let base = idx.saturating_mul(4);
                let r = f32::from(samples.get(base).copied().unwrap_or(0)) / 65535.0;
                let g =
                    f32::from(samples.get(base.saturating_add(1)).copied().unwrap_or(0)) / 65535.0;
                let b =
                    f32::from(samples.get(base.saturating_add(2)).copied().unwrap_or(0)) / 65535.0;
                [r, g, b]
            },
        }
    };

    ColorDescriptor::from_srgb_reader(out_w, out_h, |c, r| {
        let (sr, sc) = match variant {
            1 => (h.saturating_sub(1).saturating_sub(c), r),
            2 => (h.saturating_sub(1).saturating_sub(r), w.saturating_sub(1).saturating_sub(c)),
            3 => (c, w.saturating_sub(1).saturating_sub(r)),
            4 => (r, w.saturating_sub(1).saturating_sub(c)),
            5 => (h.saturating_sub(1).saturating_sub(r), c),
            6 => (c, r),
            7 => (h.saturating_sub(1).saturating_sub(c), w.saturating_sub(1).saturating_sub(r)),
            _ => (r, c),
        };
        read_src(sc, sr)
    })
}

/// Downsamples a `DecodedPixelBuffer` directly to a Rec. 601 `GrayBuf` capped at `max_side`.
fn buffer_to_work_gray(buf: &DecodedPixelBuffer, max_side: usize) -> GrayBuf {
    let (sw_u32, sh_u32) = buf.dimensions();
    let sw = sw_u32 as usize;
    let sh = sh_u32 as usize;
    if sw == 0 || sh == 0 || max_side == 0 {
        return GrayBuf { width: 0, height: 0, data: Vec::new() };
    }
    let cur_max = sw.max(sh);
    let (dw, dh) = if cur_max > max_side {
        let scale = max_side as f32 / cur_max as f32;
        (
            ((sw as f32 * scale).round() as usize).max(1),
            ((sh as f32 * scale).round() as usize).max(1),
        )
    } else {
        (sw, sh)
    };
    let mut data = Vec::with_capacity(dw.saturating_mul(dh));
    for y in 0..dh {
        let sy = (y.saturating_mul(sh) / dh).min(sh.saturating_sub(1));
        for x in 0..dw {
            let sx = (x.saturating_mul(sw) / dw).min(sw.saturating_sub(1));
            let idx = sy.saturating_mul(sw).saturating_add(sx);
            let luma = match buf {
                DecodedPixelBuffer::Srgb8(img) => {
                    let [r, g, b, _] =
                        img.pixels().get(idx).map_or([0, 0, 0, 255], |p| p.to_srgba_unmultiplied());
                    0.299 * f32::from(r) + 0.587 * f32::from(g) + 0.114 * f32::from(b)
                },
                DecodedPixelBuffer::Deep { pixels: DeepPixels::Rgb10a2(words), .. } => {
                    let word = words.get(idx).copied().unwrap_or(0);
                    let r = (word & 0x3FF) as f32 * (255.0 / 1023.0);
                    let g = ((word >> 10) & 0x3FF) as f32 * (255.0 / 1023.0);
                    let b = ((word >> 20) & 0x3FF) as f32 * (255.0 / 1023.0);
                    0.299 * r + 0.587 * g + 0.114 * b
                },
                DecodedPixelBuffer::Deep { pixels: DeepPixels::Rgba16(samples), .. } => {
                    let base = idx.saturating_mul(4);
                    let r = f32::from(samples.get(base).copied().unwrap_or(0)) * (255.0 / 65535.0);
                    let g = f32::from(samples.get(base.saturating_add(1)).copied().unwrap_or(0))
                        * (255.0 / 65535.0);
                    let b = f32::from(samples.get(base.saturating_add(2)).copied().unwrap_or(0))
                        * (255.0 / 65535.0);
                    0.299 * r + 0.587 * g + 0.114 * b
                },
            };
            data.push(luma.clamp(0.0, 255.0));
        }
    }
    GrayBuf { width: dw, height: dh, data }
}

fn gray_buf_to_dynamic_luma8(gray: &GrayBuf) -> DynamicImage {
    let raw: Vec<u8> = gray.data.iter().map(|&v| v.round().clamp(0.0, 255.0) as u8).collect();
    let img = GrayImage::from_raw(gray.width as u32, gray.height as u32, raw)
        .unwrap_or_else(|| GrayImage::from_pixel(gray.width as u32, gray.height as u32, Luma([0])));
    DynamicImage::ImageLuma8(img)
}

/// Determines the best canonical PDQ dihedral variant (`0..=7`) mapping `gray_a` onto `gray_b`.
fn detect_dihedral_alignment(gray_a: &GrayBuf, gray_b: &GrayBuf) -> (u8, u32) {
    let img_a = gray_buf_to_dynamic_luma8(gray_a);
    let img_b = gray_buf_to_dynamic_luma8(gray_b);
    let (Some((feats_a, _)), Some((feats_b, _))) =
        (generate_pdq_features(&img_a), generate_pdq_features(&img_b))
    else {
        return (0, 256);
    };
    let variants = feats_a.generate_dihedral_hashes();
    let hash_b = feats_b.to_hash();
    let (dist, variant) = min_dihedral_distance_with_variant(&variants, &hash_b);
    // Prefer identity if it ties or is within 2 bits of another symmetric variant.
    let id_dist = variants.first().map_or(256, |h| h.hamming_distance(&hash_b));
    if id_dist <= dist.saturating_add(2) { (0, id_dist) } else { (variant, dist) }
}

/// Computes aligned tile-wise Continuous Tanimoto diffing between `gray_a` (transformed by
/// `variant`) and `gray_b`, using `track_roi_ncc_with_max_shift` for coarse shift recovery.
fn analyze_aligned_gray_pair(
    gray_a: &GrayBuf,
    gray_b: &GrayBuf,
    variant: u8,
    pdq_distance: u32,
    color: ColorSimilarity,
) -> PairAnalysisSummary {
    let (tx_data, aw, ah) = apply_dihedral_grid(&gray_a.data, gray_a.width, gray_a.height, variant);
    let aligned_a = GrayBuf { width: aw, height: ah, data: tx_data };

    if aligned_a.width < 16 || aligned_a.height < 16 || gray_b.width < 16 || gray_b.height < 16 {
        return PairAnalysisSummary {
            kind: PairDiffKind::Misaligned,
            dihedral_variant: variant,
            pdq_distance,
            shift_px: (0, 0),
            ncc_confidence: 0.0,
            median_tile: 0.0,
            p10_tile: 0.0,
            min_tile: 0.0,
            _tile_scores: Vec::new(),
            color,
            metadata: None,
        };
    }

    let center_roi = NormRoi { x0: 0.25, y0: 0.25, x1: 0.75, y1: 0.75 };
    let (tracked, ncc_conf) =
        track_roi_ncc_with_max_shift(&aligned_a, center_roi, gray_b, PAIR_MAX_SHIFT_FRAC);
    let (dx_px, dy_px) = if ncc_conf >= PAIR_MIN_NCC_CONF {
        (
            ((tracked.x0 - center_roi.x0) * gray_b.width as f32).round() as i32,
            ((tracked.y0 - center_roi.y0) * gray_b.height as f32).round() as i32,
        )
    } else {
        (0, 0)
    };

    // Resize aligned_a to gray_b's dimensions if needed before applying shift overlap.
    let resampled_a = resample_gray_nearest(&aligned_a, gray_b.width, gray_b.height);
    let w = gray_b.width as isize;
    let h = gray_b.height as isize;
    let x0 = dx_px.max(0) as usize;
    let y0 = dy_px.max(0) as usize;
    let x1 = (w + dx_px.min(0) as isize).max(0) as usize;
    let y1 = (h + dy_px.min(0) as isize).max(0) as usize;
    let ov_w = x1.saturating_sub(x0);
    let ov_h = y1.saturating_sub(y0);

    let aspect_a = aligned_a.width as f32 / aligned_a.height.max(1) as f32;
    let aspect_b = gray_b.width as f32 / gray_b.height.max(1) as f32;
    let aspect_diff = (aspect_a - aspect_b).abs() / aspect_b.max(0.01);

    if ov_w < DIFF_GRID_SIDE
        || ov_h < DIFF_GRID_SIDE
        || (ncc_conf < PAIR_MIN_NCC_CONF && aspect_diff > 0.15)
    {
        return PairAnalysisSummary {
            kind: PairDiffKind::Misaligned,
            dihedral_variant: variant,
            pdq_distance,
            shift_px: (dx_px, dy_px),
            ncc_confidence: ncc_conf,
            median_tile: 0.0,
            p10_tile: 0.0,
            min_tile: 0.0,
            _tile_scores: Vec::new(),
            color,
            metadata: None,
        };
    }

    let mut tile_scores = Vec::with_capacity(DIFF_GRID_SIDE * DIFF_GRID_SIDE);
    let mut tile_a = Vec::new();
    let mut tile_b = Vec::new();
    for gy in 0..DIFF_GRID_SIDE {
        let ty0 = y0.saturating_add(gy.saturating_mul(ov_h) / DIFF_GRID_SIDE);
        let ty1 = y0.saturating_add((gy.saturating_add(1)).saturating_mul(ov_h) / DIFF_GRID_SIDE);
        for gx in 0..DIFF_GRID_SIDE {
            let tx0 = x0.saturating_add(gx.saturating_mul(ov_w) / DIFF_GRID_SIDE);
            let tx1 =
                x0.saturating_add((gx.saturating_add(1)).saturating_mul(ov_w) / DIFF_GRID_SIDE);
            tile_a.clear();
            tile_b.clear();
            for by in ty0..ty1 {
                let ay = by as isize - dy_px as isize;
                if ay < 0 || ay >= h {
                    continue;
                }
                let ay_u = ay as usize;
                for bx in tx0..tx1 {
                    let ax = bx as isize - dx_px as isize;
                    if ax < 0 || ax >= w {
                        continue;
                    }
                    let ax_u = ax as usize;
                    let va = resampled_a
                        .data
                        .get(ay_u.saturating_mul(resampled_a.width).saturating_add(ax_u))
                        .copied()
                        .unwrap_or(0.0);
                    let vb = gray_b
                        .data
                        .get(by.saturating_mul(gray_b.width).saturating_add(bx))
                        .copied()
                        .unwrap_or(0.0);
                    tile_a.push(va / 255.0);
                    tile_b.push(vb / 255.0);
                }
            }
            tile_scores.push(continuous_tanimoto(&tile_a, &tile_b));
        }
    }

    let mut sorted = tile_scores.clone();
    sorted.sort_by(f32::total_cmp);
    let n = sorted.len();
    let min_tile = sorted.first().copied().unwrap_or(0.0);
    let p10_tile = sorted.get(n / 10).copied().unwrap_or(min_tile);
    let median_tile = sorted.get(n / 2).copied().unwrap_or(0.0);

    let kind = if median_tile >= 0.88 && (median_tile - min_tile) >= 0.20 {
        PairDiffKind::LocalizedEdit
    } else if median_tile >= 0.85
        && (median_tile - p10_tile) < 0.12
        && (median_tile - min_tile) < 0.22
    {
        PairDiffKind::UniformRecompression
    } else {
        PairDiffKind::GlobalChange
    };

    PairAnalysisSummary {
        kind,
        dihedral_variant: variant,
        pdq_distance,
        shift_px: (dx_px, dy_px),
        ncc_confidence: ncc_conf,
        median_tile,
        p10_tile,
        min_tile,
        _tile_scores: tile_scores,
        color,
        metadata: None,
    }
}

fn resample_gray_nearest(src: &GrayBuf, dst_w: usize, dst_h: usize) -> GrayBuf {
    if src.width == dst_w && src.height == dst_h {
        return src.clone();
    }
    let mut data = Vec::with_capacity(dst_w.saturating_mul(dst_h));
    for y in 0..dst_h {
        let sy = (y.saturating_mul(src.height) / dst_h.max(1)).min(src.height.saturating_sub(1));
        for x in 0..dst_w {
            let sx = (x.saturating_mul(src.width) / dst_w.max(1)).min(src.width.saturating_sub(1));
            data.push(
                src.data
                    .get(sy.saturating_mul(src.width).saturating_add(sx))
                    .copied()
                    .unwrap_or(0.0),
            );
        }
    }
    GrayBuf { width: dst_w, height: dst_h, data }
}

/// Computes binary Tanimoto (Jaccard) overlap over standard TIFF/EXIF tags (`< 0xF000`),
/// excluding `phdupes` derived tags (`0xF000+`).
#[must_use]
pub(super) fn exif_metadata_jaccard(a: &ImageFeatures, b: &ImageFeatures) -> MetadataSimilarity {
    let keys_a: Vec<u16> = a.tags.keys().copied().filter(|&k| k < FIRST_DERIVED_TAG_ID).collect();
    let keys_b: Vec<u16> = b.tags.keys().copied().filter(|&k| k < FIRST_DERIVED_TAG_ID).collect();
    let jaccard = binary_tanimoto_sets(&keys_a, &keys_b);

    let mut i = 0usize;
    let mut j = 0usize;
    let mut shared = 0usize;
    while let (Some(&ka), Some(&kb)) = (keys_a.get(i), keys_b.get(j)) {
        match ka.cmp(&kb) {
            std::cmp::Ordering::Equal => {
                shared = shared.saturating_add(1);
                i = i.saturating_add(1);
                j = j.saturating_add(1);
            },
            std::cmp::Ordering::Less => i = i.saturating_add(1),
            std::cmp::Ordering::Greater => j = j.saturating_add(1),
        }
    }

    MetadataSimilarity {
        jaccard,
        shared_tags: shared,
        only_in_a: keys_a.len().saturating_sub(shared),
        only_in_b: keys_b.len().saturating_sub(shared),
    }
}

#[cfg(test)]
mod tests {
    use rupphash::exif_types::{ExifValue, TAG_DERIVED_PDQ_QUALITY, TAG_ISO, TAG_MAKE, TAG_MODEL};

    use super::*;

    fn synthetic_scene(w: usize, h: usize) -> GrayBuf {
        let mut data = vec![0.0_f32; w * h];
        let mut seed = 0xDEAD_BEEFu32;
        for y in 0..h {
            for x in 0..w {
                seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                let n = ((seed >> 16) % 21) as f32 - 10.0;
                let rings = (((x as f32 - w as f32 * 0.5).hypot(y as f32 - h as f32 * 0.5)) * 0.25)
                    .sin()
                    * 45.0;
                let checker = if ((x / 16) + (y / 16)).is_multiple_of(2) { 30.0 } else { -30.0 };
                if let Some(slot) = data.get_mut(y * w + x) {
                    *slot = (128.0 + rings + checker + n).clamp(0.0, 255.0);
                }
            }
        }
        GrayBuf { width: w, height: h, data }
    }

    fn neutral_color_sim() -> ColorSimilarity {
        ColorSimilarity {
            luma_jaccard: 1.0,
            chroma_jaccard: 1.0,
            exposure_tanimoto: 1.0,
            delta_luma: 0.0,
        }
    }

    #[test]
    fn uniform_perturbation_classifies_as_uniform_recompression() {
        let a = synthetic_scene(160, 160);
        let mut b = a.clone();
        let mut seed = 0x1122_3344u32;
        for px in &mut b.data {
            seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            let n = ((seed >> 16) % 9) as f32 - 4.0;
            *px = (*px + n).clamp(0.0, 255.0);
        }

        let summary = analyze_aligned_gray_pair(&a, &b, 0, 2, neutral_color_sim());
        assert_eq!(summary.kind, PairDiffKind::UniformRecompression, "{summary:?}");
        assert!(summary.median_tile > 0.95);
        assert!(summary.min_tile > 0.90);
    }

    #[test]
    fn localized_patch_edit_classifies_as_localized_edit() {
        let a = synthetic_scene(160, 160);
        let mut b = a.clone();
        // Paint a dark watermark/occluded block inside one region.
        for y in 20..52 {
            for x in 20..52 {
                if let Some(slot) = b.data.get_mut(y * 160 + x) {
                    *slot = 10.0;
                }
            }
        }

        let summary = analyze_aligned_gray_pair(&a, &b, 0, 4, neutral_color_sim());
        assert_eq!(summary.kind, PairDiffKind::LocalizedEdit, "{summary:?}");
        assert!(summary.median_tile > 0.95);
        assert!(summary.min_tile < 0.70);
    }

    #[test]
    fn dihedral_and_ncc_shift_align_rotated_and_translated_duplicates() {
        // Asymmetric smooth-to-mid-frequency scene so Jarosz/decimation and all 8 dihedral
        // orientations are unambiguous (like real camera photos).
        let a = {
            let (w, h) = (192usize, 192usize);
            let mut data = vec![0.0_f32; w * h];
            for y in 0..h {
                for x in 0..w {
                    let fx = x as f32 / w as f32;
                    let fy = y as f32 / h as f32;
                    let grad = fx * 90.0 + fy * 45.0;
                    let blob1 = (-((fx - 0.25).powi(2) + (fy - 0.30).powi(2)) * 28.0).exp() * 110.0;
                    let blob2 = (-((fx - 0.72).powi(2) + (fy - 0.65).powi(2)) * 45.0).exp() * -90.0;
                    let wave = (fx * 18.0).sin() * 20.0 + (fy * 11.0).cos() * 16.0;
                    if let Some(slot) = data.get_mut(y * w + x) {
                        *slot = (80.0 + grad + blob1 + blob2 + wave).clamp(0.0, 255.0);
                    }
                }
            }
            GrayBuf { width: w, height: h, data }
        };
        let (rot_data, rw, rh) = apply_dihedral_grid(&a.data, a.width, a.height, 1);
        let b_rot = GrayBuf { width: rw, height: rh, data: rot_data };
        let (variant, dist) = detect_dihedral_alignment(&a, &b_rot);
        assert_eq!(variant, 1, "expected rot90 variant=1, got {variant} (dist={dist})");
        assert!(dist <= 22, "expected low PDQ distance after rot90, got {dist}");
        let rot_summary = analyze_aligned_gray_pair(&a, &b_rot, variant, dist, neutral_color_sim());
        assert_eq!(rot_summary.kind, PairDiffKind::UniformRecompression, "{rot_summary:?}");

        // Shift right by +12 and up by -8 pixels on textured scene.
        let t = synthetic_scene(128, 128);
        let mut shifted = vec![128.0_f32; 128 * 128];
        for y in 0..128usize {
            for x in 0..128usize {
                let sx = x as isize - 12;
                let sy = y as isize + 8;
                if (0..128).contains(&sx)
                    && (0..128).contains(&sy)
                    && let Some(slot) = shifted.get_mut(y * 128 + x)
                {
                    *slot = t.data.get(sy as usize * 128 + sx as usize).copied().unwrap_or(128.0);
                }
            }
        }
        let b_shift = GrayBuf { width: 128, height: 128, data: shifted };
        let shift_summary = analyze_aligned_gray_pair(&t, &b_shift, 0, 10, neutral_color_sim());
        assert!(shift_summary.ncc_confidence > 0.75, "ncc={}", shift_summary.ncc_confidence);
        assert!((shift_summary.shift_px.0 - 12).abs() <= 2, "dx={}", shift_summary.shift_px.0);
        assert!((shift_summary.shift_px.1 + 8).abs() <= 2, "dy={}", shift_summary.shift_px.1);
        assert!(shift_summary.median_tile > 0.95, "median={}", shift_summary.median_tile);
    }

    #[test]
    fn exif_metadata_jaccard_excludes_derived_tags_and_reports_deltas() {
        let mut a = ImageFeatures::new(100, 100);
        a.insert_tag(TAG_MAKE, ExifValue::String("Canon".to_string()));
        a.insert_tag(TAG_MODEL, ExifValue::String("R5".to_string()));
        a.insert_tag(TAG_DERIVED_PDQ_QUALITY, ExifValue::Short(90));

        let mut b = ImageFeatures::new(100, 100);
        b.insert_tag(TAG_MAKE, ExifValue::String("Canon".to_string()));
        b.insert_tag(TAG_ISO, ExifValue::Short(100));

        let m = exif_metadata_jaccard(&a, &b);
        assert!((m.jaccard - (1.0 / 3.0)).abs() < 1e-6);
        assert_eq!(m.shared_tags, 1);
        assert_eq!(m.only_in_a, 1);
        assert_eq!(m.only_in_b, 1);

        let same = exif_metadata_jaccard(&a, &a);
        assert!((same.jaccard - 1.0).abs() < 1e-6);
        assert_eq!(same.only_in_a, 0);
        assert_eq!(same.only_in_b, 0);
    }
}

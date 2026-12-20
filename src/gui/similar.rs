use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use crossbeam_channel::Receiver;
use eframe::egui;

use crate::{
    FileMetadata,
    hamminghash::HammingHash,
    scanner::{self, PdqHashResult},
};

/// Upper bound for the live Hamming distance slider in Find Similar mode.
pub(super) const SIMILAR_THRESHOLD_MAX: u32 = 128;

/// Active in-place Find Similar filter state for `--view` and `--view-flatten`.
pub(super) struct SimilarFilterState {
    pub(super) anchor_path: PathBuf,
    pub(super) anchor_dihedral_hashes: Option<[[u8; 32]; 8]>,
    pub(super) anchor_quality: Option<u16>,
    pub(super) anchor_hash_failed: bool,
    pub(super) threshold: u32,
    pub(super) backup_files: Vec<FileMetadata>,
    pub(super) distances: HashMap<PathBuf, u32>,
    pub(super) hashing_total: usize,
    pub(super) hashing_done: usize,
    pub(super) hashing_rx: Option<Receiver<PdqHashResult>>,
    pub(super) hashing_cancel: Arc<AtomicBool>,
}

impl SimilarFilterState {
    /// Stop any in-flight background PDQ hashing worker.
    pub(super) fn cancel_hashing(&mut self) {
        self.hashing_cancel.store(true, Ordering::Relaxed);
        self.hashing_rx = None;
    }

    /// Cancel hashing and extract the backed-up full file list without cloning.
    #[must_use]
    pub(super) fn into_backup_files(mut self) -> Vec<FileMetadata> {
        self.cancel_hashing();
        std::mem::take(&mut self.backup_files)
    }

    /// Remove deleted or moved paths from the backed-up full file list.
    pub(super) fn sync_removed_paths(&mut self, removed: &HashSet<PathBuf>) {
        if removed.is_empty() {
            return;
        }
        self.backup_files.retain(|f| !removed.contains(&f.path));
        self.distances.retain(|p, _| !removed.contains(p));
    }

    /// Update a renamed path across the backed-up list, anchor reference, and distance map.
    pub(super) fn sync_renamed_path(&mut self, old_path: &Path, new_path: &Path) {
        for file in &mut self.backup_files {
            if file.path == old_path {
                file.path = new_path.to_path_buf();
            }
        }
        if self.anchor_path == old_path {
            self.anchor_path = new_path.to_path_buf();
        }
        if let Some(dist) = self.distances.remove(old_path) {
            self.distances.insert(new_path.to_path_buf(), dist);
        }
    }

    /// Recompute the filtered file list (anchor pinned first, remaining matches sorted by
    /// ascending dihedral Hamming distance) and update `self.distances`.
    #[must_use]
    pub(super) fn rebuild_filtered(&mut self) -> Vec<FileMetadata> {
        let (filtered, distances) = build_filtered_similar_list(
            &self.backup_files,
            &self.anchor_path,
            self.anchor_dihedral_hashes.as_ref(),
            self.threshold,
        );
        self.distances = distances;
        filtered
    }

    /// Number of matched files excluding the pinned anchor.
    #[must_use]
    pub(super) fn match_count(&self, active_len: usize) -> usize {
        if self.backup_files.iter().any(|f| f.path == self.anchor_path) {
            active_len.saturating_sub(1)
        } else {
            active_len
        }
    }
}

impl Drop for SimilarFilterState {
    fn drop(&mut self) {
        self.cancel_hashing();
    }
}

/// Minimum Hamming distance and matching canonical dihedral variant index (`0..=7`)
/// between any of the anchor's 8 dihedral PDQ variants and a candidate file's PDQ hash.
#[must_use]
pub(super) fn min_dihedral_distance_with_variant(
    anchor_hashes: &[[u8; 32]; 8],
    candidate: &[u8; 32],
) -> (u32, u8) {
    anchor_hashes
        .iter()
        .enumerate()
        .map(|(idx, h)| (h.hamming_distance(candidate), idx as u8))
        .min_by_key(|&(dist, _)| dist)
        .unwrap_or((256, 0))
}

/// Minimum Hamming distance between any of the anchor's 8 dihedral PDQ variants
/// and a candidate file's PDQ hash.
#[must_use]
pub(super) fn min_dihedral_distance(anchor_hashes: &[[u8; 32]; 8], candidate: &[u8; 32]) -> u32 {
    min_dihedral_distance_with_variant(anchor_hashes, candidate).0
}

/// Build the filtered similar-image list from `backup_files`.
///
/// The anchor image (if still present in `backup_files`) is pinned at index 0 with
/// distance `0`. Every other file with a known PDQ hash whose minimum dihedral
/// Hamming distance is `<= threshold` is included and sorted by `(distance, original_idx)`.
#[must_use]
pub(super) fn build_filtered_similar_list(
    backup_files: &[FileMetadata],
    anchor_path: &Path,
    anchor_hashes: Option<&[[u8; 32]; 8]>,
    threshold: u32,
) -> (Vec<FileMetadata>, HashMap<PathBuf, u32>) {
    let mut filtered = Vec::new();
    let mut distances = HashMap::new();
    let mut matches: Vec<(u32, usize, &FileMetadata)> = Vec::new();

    for (idx, file) in backup_files.iter().enumerate() {
        if file.path == anchor_path {
            filtered.push(file.clone());
            distances.insert(file.path.clone(), 0);
            continue;
        }
        if let Some(hashes) = anchor_hashes
            && let Some(cand_hash) = file.pdqhash
        {
            let dist = min_dihedral_distance(hashes, &cand_hash);
            if dist <= threshold {
                matches.push((dist, idx, file));
            }
        }
    }

    matches.sort_unstable_by_key(|&(dist, idx, _)| (dist, idx));

    filtered.reserve(matches.len());
    distances.reserve(matches.len());
    for (dist, _, file) in matches {
        distances.insert(file.path.clone(), dist);
        filtered.push(file.clone());
    }

    (filtered, distances)
}

/// Compact fixed-width badge text and color for the sidebar row in Find Similar mode.
#[must_use]
pub(super) fn distance_badge(is_anchor: bool, dist: Option<u32>) -> (String, egui::Color32) {
    if is_anchor {
        return ("REF ".to_string(), egui::Color32::from_rgb(100, 210, 255));
    }
    match dist {
        Some(0) => ("d0  ".to_string(), egui::Color32::GREEN),
        Some(d) if d <= 15 => (format!("d{d:<2} "), egui::Color32::LIGHT_GREEN),
        Some(d) if d <= 40 => (format!("d{d:<2} "), egui::Color32::YELLOW),
        Some(d) if d < 100 => (format!("d{d:<2} "), egui::Color32::from_rgb(255, 165, 60)),
        Some(d) => (format!("d{d:<3}"), egui::Color32::from_rgb(255, 130, 80)),
        None => ("    ".to_string(), egui::Color32::GRAY),
    }
}

/// Render the pinned Find Similar banner at the top of the left sidebar.
///
/// Returns `(exit_requested, repivot_requested, threshold_changed)`.
pub(super) fn render_similar_banner(
    ui: &mut egui::Ui,
    filter: &mut SimilarFilterState,
    active_count: usize,
    selected_is_anchor: bool,
) -> (bool, bool, bool) {
    let mut exit_requested = false;
    let mut repivot_requested = false;
    let mut threshold_changed = false;

    egui::Frame::new()
        .fill(egui::Color32::from_rgb(26, 40, 52))
        .stroke(egui::Stroke::new(1.0, egui::Color32::from_rgb(60, 130, 175)))
        .corner_radius(4.0)
        .inner_margin(egui::Margin::symmetric(6, 5))
        .show(ui, |ui| {
            ui.set_min_width(ui.available_width());

            let anchor_name = filter
                .anchor_path
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_else(|| filter.anchor_path.to_string_lossy().into_owned());

            ui.horizontal(|ui| {
                ui.label(
                    egui::RichText::new("Similar:")
                        .size(11.0)
                        .strong()
                        .color(egui::Color32::from_rgb(100, 210, 255)),
                );
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui
                        .small_button("Back (Esc)")
                        .on_hover_text("Exit Find Similar and return to all files (J or Esc)")
                        .clicked()
                    {
                        exit_requested = true;
                    }
                    if !selected_is_anchor
                        && ui
                            .small_button("Pivot")
                            .on_hover_text(
                                "Search for images similar to the currently selected match (Shift+J)",
                            )
                            .clicked()
                    {
                        repivot_requested = true;
                    }
                    ui.add(
                        egui::Label::new(
                            egui::RichText::new(anchor_name)
                                .size(11.0)
                                .family(egui::FontFamily::Monospace)
                                .color(egui::Color32::WHITE),
                        )
                        .wrap_mode(egui::TextWrapMode::Truncate),
                    );
                });
            });

            // Threshold slider row
            ui.horizontal(|ui| {
                ui.label(
                    egui::RichText::new("Max dist:")
                        .size(10.5)
                        .color(egui::Color32::LIGHT_GRAY),
                );
                let prev = filter.threshold;
                ui.add(
                    egui::Slider::new(&mut filter.threshold, 0..=SIMILAR_THRESHOLD_MAX)
                        .clamping(egui::SliderClamping::Always),
                );
                if filter.threshold != prev {
                    threshold_changed = true;
                }
            });

            // Status / progress / low-quality warning row
            let matches = filter.match_count(active_count);
            let is_hashing = filter.hashing_rx.is_some();

            ui.horizontal(|ui| {
                let match_text = if matches == 1 {
                    "1 match".to_string()
                } else {
                    format!("{matches} matches")
                };
                ui.label(
                    egui::RichText::new(match_text)
                        .size(10.5)
                        .color(egui::Color32::LIGHT_GREEN),
                );

                if filter.anchor_hash_failed {
                    ui.label(
                        egui::RichText::new("Could not hash query image")
                            .size(10.5)
                            .color(egui::Color32::from_rgb(255, 110, 110)),
                    );
                } else if is_hashing {
                    let progress_label = if filter.anchor_dihedral_hashes.is_none() {
                        "Hashing query...".to_string()
                    } else if filter.hashing_total > 0 {
                        format!("Hashing {}/{}...", filter.hashing_done, filter.hashing_total)
                    } else {
                        "Hashing...".to_string()
                    };
                    ui.label(
                        egui::RichText::new(progress_label)
                            .size(10.5)
                            .color(egui::Color32::YELLOW),
                    );
                }
            });

            if is_hashing && filter.hashing_total > 0 {
                let frac = (filter.hashing_done as f32 / filter.hashing_total as f32).clamp(0.0, 1.0);
                ui.add(egui::ProgressBar::new(frac).desired_height(4.0));
            }

            if let Some(q) = filter.anchor_quality
                && scanner::is_low_pdq_quality(Some(q))
            {
                ui.label(
                    egui::RichText::new(format!(
                        "Low PDQ quality ({q}) — fuzzy matches may be noisy"
                    ))
                    .size(10.0)
                    .color(egui::Color32::from_rgb(255, 175, 75)),
                );
            }
        });

    ui.separator();

    (exit_requested, repivot_requested, threshold_changed)
}

#[cfg(test)]
mod tests {
    use jiff::Timestamp;

    use super::*;

    fn make_file(name: &str, uid: u128, hash: Option<[u8; 32]>) -> FileMetadata {
        FileMetadata {
            path: PathBuf::from(name),
            size: 1024,
            modified: Timestamp::UNIX_EPOCH,
            pdqhash: hash,
            pdq_quality: Some(90),
            resolution: Some((1000, 800)),
            content_hash: [0u8; 32],
            pixel_hash: None,
            orientation: 1,
            gps_pos: None,
            unique_file_id: uid,
            exif_timestamp: None,
        }
    }

    fn hash_with_flipped_bits(base: [u8; 32], num_bits: usize) -> [u8; 32] {
        let mut out = base;
        for bit in 0..num_bits {
            let byte_idx = bit / 8;
            let bit_idx = bit % 8;
            if let Some(byte) = out.get_mut(byte_idx) {
                *byte ^= 1u8 << bit_idx;
            }
        }
        out
    }

    #[test]
    fn test_min_dihedral_distance_picks_best_variant() {
        let h0 = [0x00u8; 32];
        let h_rot = [0xFFu8; 32];
        let mut anchor_variants = [h0; 8];
        if let Some(slot) = anchor_variants.get_mut(3) {
            *slot = h_rot;
        }

        // Candidate differs from h_rot by only 3 bits (and from h0 by 253 bits).
        let candidate = hash_with_flipped_bits(h_rot, 3);
        assert_eq!(min_dihedral_distance(&anchor_variants, &candidate), 3);
    }

    #[test]
    fn test_build_filtered_similar_list_pins_anchor_and_sorts_by_distance() {
        let base = [0xAAu8; 32];
        let anchor_variants = [base; 8];

        let files = vec![
            make_file("/img/far.jpg", 1, Some(hash_with_flipped_bits(base, 50))),
            make_file("/img/mid.jpg", 2, Some(hash_with_flipped_bits(base, 12))),
            make_file("/img/anchor.jpg", 3, Some(base)),
            make_file("/img/exact.jpg", 4, Some(base)),
            make_file("/img/unhashed.jpg", 5, None),
            make_file("/img/close.jpg", 6, Some(hash_with_flipped_bits(base, 4))),
        ];

        let (filtered, dists) = build_filtered_similar_list(
            &files,
            Path::new("/img/anchor.jpg"),
            Some(&anchor_variants),
            40,
        );

        let names: Vec<&str> = filtered.iter().filter_map(|f| f.path.to_str()).collect();
        assert_eq!(
            names,
            vec!["/img/anchor.jpg", "/img/exact.jpg", "/img/close.jpg", "/img/mid.jpg"]
        );
        assert_eq!(dists.get(Path::new("/img/anchor.jpg")), Some(&0));
        assert_eq!(dists.get(Path::new("/img/exact.jpg")), Some(&0));
        assert_eq!(dists.get(Path::new("/img/close.jpg")), Some(&4));
        assert_eq!(dists.get(Path::new("/img/mid.jpg")), Some(&12));
        assert!(!dists.contains_key(Path::new("/img/far.jpg")));
    }

    #[test]
    fn test_threshold_change_expands_and_narrows_matches() {
        let base = [0x11u8; 32];
        let anchor_variants = [base; 8];
        let files = vec![
            make_file("/a.jpg", 1, Some(base)),
            make_file("/b.jpg", 2, Some(hash_with_flipped_bits(base, 10))),
            make_file("/c.jpg", 3, Some(hash_with_flipped_bits(base, 60))),
        ];

        let mut filter = SimilarFilterState {
            anchor_path: PathBuf::from("/a.jpg"),
            anchor_dihedral_hashes: Some(anchor_variants),
            anchor_quality: Some(90),
            anchor_hash_failed: false,
            threshold: 5,
            backup_files: files,
            distances: HashMap::new(),
            hashing_total: 0,
            hashing_done: 0,
            hashing_rx: None,
            hashing_cancel: Arc::new(AtomicBool::new(false)),
        };

        assert_eq!(filter.rebuild_filtered().len(), 1);
        filter.threshold = 20;
        assert_eq!(filter.rebuild_filtered().len(), 2);
        filter.threshold = 80;
        assert_eq!(filter.rebuild_filtered().len(), 3);
    }

    #[test]
    fn test_sync_removed_and_renamed_paths() {
        let base = [0x22u8; 32];
        let mut filter = SimilarFilterState {
            anchor_path: PathBuf::from("/a.jpg"),
            anchor_dihedral_hashes: Some([base; 8]),
            anchor_quality: Some(90),
            anchor_hash_failed: false,
            threshold: 40,
            backup_files: vec![
                make_file("/a.jpg", 1, Some(base)),
                make_file("/b.jpg", 2, Some(base)),
            ],
            distances: HashMap::new(),
            hashing_total: 0,
            hashing_done: 0,
            hashing_rx: None,
            hashing_cancel: Arc::new(AtomicBool::new(false)),
        };
        let _ = filter.rebuild_filtered();

        filter.sync_renamed_path(Path::new("/a.jpg"), Path::new("/a_renamed.jpg"));
        assert_eq!(filter.anchor_path, PathBuf::from("/a_renamed.jpg"));
        assert!(filter.distances.contains_key(Path::new("/a_renamed.jpg")));

        let mut removed = HashSet::new();
        removed.insert(PathBuf::from("/b.jpg"));
        filter.sync_removed_paths(&removed);
        assert_eq!(filter.backup_files.len(), 1);
        assert!(!filter.distances.contains_key(Path::new("/b.jpg")));
    }
}

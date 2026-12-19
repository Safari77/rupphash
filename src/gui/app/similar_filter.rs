use std::{
    collections::HashMap,
    fs,
    path::PathBuf,
    sync::{Arc, atomic::AtomicBool},
};

use crossbeam_channel::unbounded;
use eframe::egui;

use super::GuiApp;
use crate::{FileMetadata, GroupInfo, GroupStatus, scanner};

impl GuiApp {
    fn try_load_cached_dihedral_hashes(
        &self,
        file: &FileMetadata,
    ) -> Option<([[u8; 32]; 8], Option<u16>)> {
        let mut session = self.ctx.read_session().ok()?;
        let ch = if file.content_hash != [0u8; 32] {
            file.content_hash
        } else {
            let meta = fs::metadata(&file.path).ok()?;
            let meta_key = crate::db::compute_meta_key_from_metadata(
                &self.ctx.meta_key,
                &meta,
                file.unique_file_id,
            );
            let ch = session.get_content_hash(&meta_key).ok()??;
            if ch == [0u8; 32] {
                return None;
            }
            ch
        };
        let coeffs = session.get_coefficients(&ch).ok()??;
        let arr = <[f32; 256]>::try_from(coeffs.as_slice()).ok()?;
        let dihedral = crate::pdqhash::PdqFeatures { coefficients: arr }.generate_dihedral_hashes();
        let quality = file
            .pdq_quality
            .or_else(|| session.get_features(&ch).ok().flatten().and_then(|f| f.pdq_quality()));
        Some((dihedral, quality))
    }

    /// Start in-place Find Similar filtering anchored on the currently selected image.
    pub(in crate::gui) fn enter_similar_filter(&mut self) {
        if !self.state.view_mode || self.state.is_loading {
            return;
        }
        let Some(anchor) =
            self.state.groups.first().and_then(|g| g.get(self.state.current_file_idx)).cloned()
        else {
            self.set_status("No image selected for Find Similar.".to_string(), true);
            return;
        };

        let backup_files = if let Some(existing) = self.similar_filter.take() {
            existing.into_backup_files()
        } else {
            self.state.groups.first().cloned().unwrap_or_default()
        };

        let threshold = self.scan_config.similarity.min(crate::gui::similar::SIMILAR_THRESHOLD_MAX);
        self.start_similar_filter_with_backup(anchor, backup_files, threshold);
    }

    /// Re-pivot an active Find Similar filter onto the currently selected match.
    pub(in crate::gui) fn repivot_similar_filter(&mut self) {
        if !self.state.view_mode || self.state.is_loading {
            return;
        }
        let Some(anchor) =
            self.state.groups.first().and_then(|g| g.get(self.state.current_file_idx)).cloned()
        else {
            return;
        };

        let (backup_files, threshold) = if let Some(existing) = self.similar_filter.take() {
            let t = existing.threshold;
            (existing.into_backup_files(), t)
        } else {
            let files = self.state.groups.first().cloned().unwrap_or_default();
            let t = self.scan_config.similarity.min(crate::gui::similar::SIMILAR_THRESHOLD_MAX);
            (files, t)
        };

        self.start_similar_filter_with_backup(anchor, backup_files, threshold);
    }

    fn start_similar_filter_with_backup(
        &mut self,
        anchor: FileMetadata,
        backup_files: Vec<FileMetadata>,
        threshold: u32,
    ) {
        let cached_dihedral = self.try_load_cached_dihedral_hashes(&anchor);
        let (anchor_dihedral_hashes, anchor_quality) = match cached_dihedral {
            Some((hashes, quality)) => (Some(hashes), quality.or(anchor.pdq_quality)),
            None => (None, anchor.pdq_quality),
        };

        let uncached_candidates: Vec<(PathBuf, u128)> = backup_files
            .iter()
            .filter(|f| f.path != anchor.path && f.pdqhash.is_none())
            .map(|f| (f.path.clone(), f.unique_file_id))
            .collect();

        let anchor_to_hash = if anchor_dihedral_hashes.is_none() {
            Some((anchor.path.clone(), anchor.unique_file_id))
        } else {
            None
        };

        let hashing_total = uncached_candidates.len();
        let hashing_cancel = Arc::new(AtomicBool::new(false));
        let hashing_rx = if anchor_to_hash.is_some() || !uncached_candidates.is_empty() {
            let (tx, rx) = unbounded();
            scanner::spawn_background_pdq_hashing(
                anchor_to_hash,
                uncached_candidates,
                Arc::clone(&self.ctx),
                self.db_tx.clone(),
                Arc::clone(&hashing_cancel),
                tx,
                self.egui_ctx.clone(),
            );
            Some(rx)
        } else {
            None
        };

        let mut filter = crate::gui::similar::SimilarFilterState {
            anchor_path: anchor.path.clone(),
            anchor_dihedral_hashes,
            anchor_quality,
            anchor_hash_failed: false,
            threshold,
            backup_files,
            distances: HashMap::new(),
            hashing_total,
            hashing_done: 0,
            hashing_rx,
            hashing_cancel,
        };

        let filtered = filter.rebuild_filtered();
        let match_count = filter.match_count(filtered.len());
        self.file_index =
            filtered.iter().enumerate().map(|(idx, f)| (f.unique_file_id, idx)).collect();
        self.state.groups = vec![filtered];
        self.state.group_infos = vec![GroupInfo { max_dist: 0, status: GroupStatus::None }];
        self.state.current_group_idx = 0;
        self.state.current_file_idx = 0;
        self.dir_selection_idx = None;
        self.state.last_file_count = self.state.groups.first().map_or(0, Vec::len);
        self.state.selection_changed = true;
        self.last_preload_pos = None;
        self.cache_dirty = true;
        self.timeline.mark_dirty();

        let hashing_note = if filter.hashing_rx.is_some() {
            format!(" (hashing {hashing_total} uncached...)")
        } else {
            String::new()
        };
        self.similar_filter = Some(filter);
        self.set_status(
            format!("Find Similar: {match_count} matches (max dist {threshold}){hashing_note}"),
            false,
        );
    }

    /// Exit Find Similar mode, restoring the full file list and keeping selection on the
    /// currently viewed image.
    pub(in crate::gui) fn exit_similar_filter(&mut self) {
        let Some(filter) = self.similar_filter.take() else {
            return;
        };

        let selected_path = self.state.get_current_image_path().cloned();
        let restored = filter.into_backup_files();
        let target_idx = selected_path
            .as_deref()
            .and_then(|p| restored.iter().position(|f| f.path == p))
            .unwrap_or(0)
            .min(restored.len().saturating_sub(1));

        self.file_index =
            restored.iter().enumerate().map(|(idx, f)| (f.unique_file_id, idx)).collect();
        self.state.groups = vec![restored];
        self.state.group_infos = vec![GroupInfo { max_dist: 0, status: GroupStatus::None }];
        self.state.current_group_idx = 0;
        self.state.current_file_idx = target_idx;
        self.dir_selection_idx = None;
        self.state.last_file_count = self.state.groups.first().map_or(0, Vec::len);
        self.state.selection_changed = true;
        self.last_preload_pos = None;
        self.cache_dirty = true;
        self.timeline.mark_dirty();
        self.set_status("Returned to all files.".to_string(), false);
    }

    /// Cancel Find Similar mode without restoring `backup_files` (used on folder switch / full rescan).
    pub(super) fn cancel_similar_filter(&mut self) {
        if let Some(mut filter) = self.similar_filter.take() {
            filter.cancel_hashing();
        }
    }

    /// Rebuild the active filtered list from `similar_filter.backup_files`, preserving the
    /// currently selected image if it still matches.
    pub(super) fn apply_similar_filter_rebuild(&mut self) {
        let selected_path = self.state.get_current_image_path().cloned();
        let Some(ref mut filter) = self.similar_filter else {
            return;
        };
        let filtered = filter.rebuild_filtered();
        let target_idx = selected_path
            .as_deref()
            .and_then(|p| filtered.iter().position(|f| f.path == p))
            .unwrap_or(0)
            .min(filtered.len().saturating_sub(1));

        self.file_index =
            filtered.iter().enumerate().map(|(idx, f)| (f.unique_file_id, idx)).collect();
        self.state.groups = vec![filtered];
        self.state.group_infos = vec![GroupInfo { max_dist: 0, status: GroupStatus::None }];
        self.state.current_group_idx = 0;
        self.state.current_file_idx = target_idx;
        self.state.last_file_count = self.state.groups.first().map_or(0, Vec::len);
        self.state.selection_changed = true;
        self.last_preload_pos = None;
        self.cache_dirty = true;
        self.timeline.mark_dirty();
    }

    pub(super) fn poll_similar_hashing_results(&mut self, ctx: &egui::Context) {
        let mut needs_rebuild = false;
        let mut received_any = false;
        let mut hashing_finished = false;

        if let Some(ref mut filter) = self.similar_filter
            && let Some(ref rx) = filter.hashing_rx
        {
            loop {
                match rx.try_recv() {
                    Ok(res) => {
                        received_any = true;
                        if res.is_anchor {
                            if let Some(dihedral) = res.dihedral_hashes {
                                filter.anchor_dihedral_hashes = Some(dihedral);
                                filter.anchor_quality = res.pdq_quality.or(filter.anchor_quality);
                                filter.anchor_hash_failed = false;
                            } else {
                                filter.anchor_hash_failed = true;
                            }
                            for backup in &mut filter.backup_files {
                                if backup.unique_file_id == res.unique_file_id {
                                    if res.pdqhash.is_some() {
                                        backup.pdqhash = res.pdqhash;
                                    }
                                    if res.pdq_quality.is_some() {
                                        backup.pdq_quality = res.pdq_quality;
                                    }
                                }
                            }
                            needs_rebuild = true;
                        } else {
                            filter.hashing_done = filter.hashing_done.saturating_add(1);
                            let mut matched_new = false;
                            for backup in &mut filter.backup_files {
                                if backup.unique_file_id == res.unique_file_id {
                                    if let Some(h) = res.pdqhash {
                                        backup.pdqhash = Some(h);
                                        if let Some(ref anchor_hashes) =
                                            filter.anchor_dihedral_hashes
                                            && crate::gui::similar::min_dihedral_distance(
                                                anchor_hashes,
                                                &h,
                                            ) <= filter.threshold
                                        {
                                            matched_new = true;
                                        }
                                    }
                                    if res.pdq_quality.is_some() {
                                        backup.pdq_quality = res.pdq_quality;
                                    }
                                }
                            }
                            if matched_new {
                                needs_rebuild = true;
                            }
                        }
                    },
                    Err(crossbeam_channel::TryRecvError::Empty) => break,
                    Err(crossbeam_channel::TryRecvError::Disconnected) => {
                        hashing_finished = true;
                        break;
                    },
                }
            }
            if hashing_finished {
                filter.hashing_rx = None;
                needs_rebuild = true;
            }
        }

        if needs_rebuild {
            self.apply_similar_filter_rebuild();
        }
        if received_any || hashing_finished {
            ctx.request_repaint();
        }
    }
}

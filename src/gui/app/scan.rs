use std::{
    thread,
    time::{Duration, Instant},
};

use crossbeam_channel::unbounded;
use eframe::egui;

use super::{GroupHashEntry, GuiApp};
use crate::{FileMetadata, GroupInfo, GroupStatus, db::EnrichmentResult, scanner};

impl GuiApp {
    pub fn build_search_index(&mut self) {
        use std::time::Instant;
        let start = Instant::now();

        self.search_index.clear();
        let mut indexed = 0usize;
        let mut missing_features = 0usize;

        for group in &self.state.groups {
            for file in group {
                // Skip files without content hash (not yet scanned)
                if file.content_hash == [0u8; 32] {
                    continue;
                }

                // Try to get features from database
                match self.ctx.get_features(&file.content_hash) {
                    Ok(Some(features)) => {
                        self.search_index.insert(file.unique_file_id, &features);
                        indexed = indexed.saturating_add(1);
                    },
                    Ok(None) => {
                        missing_features = missing_features.saturating_add(1);
                    },
                    Err(e) => {
                        eprintln!(
                            "[SEARCH] Error getting features for {:?}: {}",
                            file.path.file_name().unwrap_or_default(),
                            e
                        );
                    },
                }
            }
        }

        self.search_index.finalize();
        self.search_index_dirty = false;

        let stats = self.search_index.stats();
        let elapsed = start.elapsed();
        eprintln!(
            "[SEARCH] Index built: {} files indexed, {} missing features, took {:?} ({})",
            indexed, missing_features, elapsed, stats
        );
        self.state.search_index_stats = Some(stats);

        // Debug: show what tags were indexed
        #[cfg(debug_assertions)]
        {
            let tags = self.search_index.get_indexed_tags();
            eprintln!("[SEARCH] Indexed {} unique tags", tags.len());
            // Uncomment for full debug: self.search_index.debug_dump();
        }
    }

    /// Filter out ignored files from groups (duplicate finder mode only).
    fn filter_ignored_groups(
        &self,
        groups: &mut Vec<Vec<FileMetadata>>,
        infos: &mut Vec<GroupInfo>,
    ) {
        if self.state.view_mode {
            return;
        }

        let mut total_removed = 0usize;
        let mut kept_groups = Vec::with_capacity(groups.len());
        let mut kept_infos = Vec::with_capacity(infos.len());
        let mut info_iter = infos.drain(..);
        for mut group in groups.drain(..) {
            let info = info_iter.next();
            let before = group.len();
            group.retain(|f| {
                if f.content_hash != [0u8; 32] && self.ctx.is_ignored(&f.content_hash) {
                    eprintln!(
                        "[DEBUG-IGNORE] Filtering ignored file: {:?}",
                        f.path.file_name().unwrap_or_default()
                    );
                    false
                } else {
                    true
                }
            });
            let removed = before.saturating_sub(group.len());
            total_removed = total_removed.saturating_add(removed);
            if group.len() >= 2 {
                if let Some(existing_info) = info {
                    let updated = if removed > 0 {
                        scanner::analyze_group(
                            &mut group,
                            &self.state.group_by,
                            &self.state.ext_priorities,
                        )
                    } else {
                        existing_info
                    };
                    kept_infos.push(updated);
                }
                kept_groups.push(group);
            }
        }
        drop(info_iter);
        *groups = kept_groups;
        *infos = kept_infos;

        if total_removed > 0 {
            scanner::sort_duplicate_groups(
                groups,
                infos,
                self.state.group_sort,
                self.state.identical_first,
            );
            eprintln!(
                "[DEBUG-IGNORE] Filtered {} ignored files, {} groups remain",
                total_removed,
                groups.len()
            );
        }
    }

    // Handles streaming batches for instant feedback
    pub(super) fn check_reload(&mut self, ctx: &egui::Context) {
        // 1. Start Scan if needed
        if self.state.is_loading && self.scan_rx.is_none() && self.dir_scan_rx.is_none() {
            let cfg = self.scan_config.clone();
            let (tx, rx) = unbounded();
            let (prog_tx, prog_rx) = unbounded();
            // Channel for streaming batch results (view mode)
            let (batch_tx, batch_rx) = unbounded();

            self.scan_rx = Some(rx);
            self.scan_progress_rx = Some(prog_rx);
            self.scan_batch_rx = Some(batch_rx);
            self.scan_progress = (0, 0);

            if let Some(ref sort_order) = self.view_mode_sort {
                let sort = sort_order.clone();
                let paths = cfg.paths.clone();
                thread::spawn(move || {
                    let res = scanner::scan_for_view(&paths, &sort, Some(prog_tx), Some(batch_tx));
                    let _ = tx.send(res);
                });
            } else {
                // Duplicate Finder Mode
                let ctx_clone = self.ctx.clone();
                thread::spawn(move || {
                    // Note: scan_and_group doesn't use batch_tx yet, but progress will work
                    let (groups, infos) = scanner::scan_and_group(&cfg, &ctx_clone, Some(prog_tx));
                    let _ = tx.send((groups, infos, Vec::new()));
                });
            }
        }

        let mut needs_repaint = false;

        // 2. Process Partial Batches (Streaming View)
        if let Some(batch_rx) = &self.scan_batch_rx.clone() {
            while let Ok(new_files) = batch_rx.try_recv() {
                for file in &new_files {
                    // If file already has cached features, index it immediately
                    if file.content_hash != [0u8; 32]
                        && let Ok(Some(features)) = self.ctx.get_features(&file.content_hash)
                    {
                        self.search_index.insert(file.unique_file_id, &features);
                        self.state.search_index_stats = None;
                    }
                }

                self.ingest_gps_markers(&new_files);

                if self.state.groups.is_empty() {
                    self.state.groups.push(Vec::new());
                    self.state
                        .group_infos
                        .push(GroupInfo { max_dist: 0, status: GroupStatus::None });
                }
                if let Some(first_group) = self.state.groups.first_mut() {
                    first_group.extend(new_files);
                }
                self.cache_dirty = true;
                needs_repaint = true;
            }

            if needs_repaint {
                self.state.last_file_count = self.state.groups.first().map_or(0, Vec::len);
            }
        }

        // 3. Process Progress Updates
        if let Some(prog_rx) = &self.scan_progress_rx {
            while let Ok(progress) = prog_rx.try_recv() {
                self.scan_progress = progress;
                needs_repaint = true;
            }
        }

        // 4. Process Final Result
        if let Some(rx) = &self.scan_rx
            && let Ok((mut new_groups, mut new_infos, new_subdirs)) = rx.try_recv()
        {
            eprintln!(
                "[DEBUG-RELOAD] Replacing groups! Old groups count: {}, New groups count: {}",
                self.state.groups.len(),
                new_groups.len()
            );

            // Filter out files on the ignored list (duplicate finder mode)
            self.filter_ignored_groups(&mut new_groups, &mut new_infos);

            // Register all duplicate groups in the ignored database (ignored=false).
            // This generates UUIDs visible in tooltips and context menus.
            if !self.state.view_mode {
                let group_data: Vec<Vec<GroupHashEntry>> = new_groups
                    .iter()
                    .map(|g| {
                        g.iter()
                            .filter(|f| f.content_hash != [0u8; 32])
                            .map(|f| (f.content_hash, f.pdqhash))
                            .collect()
                    })
                    .collect();

                if let Err(e) = self.ctx.register_duplicate_groups(&group_data) {
                    eprintln!("[ERROR-IGNORE] Failed to register groups: {:?}", e);
                }
            }

            // Ensure markers are added for non-streaming modes (Duplicate Finder)
            for group in &new_groups {
                self.ingest_gps_markers(group);
            }

            // Only replace if we have results (duplicate mode) or finished view mode
            self.state.groups = new_groups;
            if self.state.view_mode
                && let Some(group) = self.state.groups.first()
            {
                self.file_index =
                    group.iter().enumerate().map(|(idx, f)| (f.unique_file_id, idx)).collect();
            }

            if self.view_mode_sort.as_deref() == Some("location")
                || (!self.state.view_mode && self.state.group_by == "location")
            {
                // We must ingest markers first (already done by self.ingest_gps_markers)
                self.apply_location_sort();
            }
            self.cache_dirty = true;
            self.state.group_infos = new_infos;
            self.subdirs = new_subdirs;

            self.refresh_dir_cache(false);
            self.state.last_file_count = self.state.groups.iter().map(|g| g.len()).sum();

            // Clamp or reset indices to prevent panic if new list is smaller
            if self.state.groups.is_empty() {
                self.state.current_group_idx = 0;
                self.state.current_file_idx = 0;
            } else {
                if self.state.current_group_idx >= self.state.groups.len() {
                    self.state.current_group_idx = self.state.groups.len().saturating_sub(1);
                    self.state.current_file_idx = 0; // Reset file index if we jumped groups
                }
                // Also check file index bounds for the current group
                let group_len =
                    self.state.groups.get(self.state.current_group_idx).map_or(0, Vec::len);
                if self.state.current_file_idx >= group_len {
                    self.state.current_file_idx = group_len.saturating_sub(1);
                }
            }

            self.state.is_loading = false;
            self.build_search_index();
            self.scan_rx = None;
            self.scan_progress_rx = None;
            self.scan_batch_rx = None;
            needs_repaint = true;
        }

        // FORCE UI WAKE-UP
        if needs_repaint {
            ctx.request_repaint();
        }

        // Crucial: If we are still loading, request another frame soon
        // to keep polling the channels even if the user isn't moving the mouse.
        if self.state.is_loading {
            ctx.request_repaint_after(std::time::Duration::from_millis(100));
        }
    }

    pub(super) fn poll_dir_scan_results(&mut self, ctx: &egui::Context) {
        let Some(rx) = self.dir_scan_rx.clone() else {
            return;
        };
        let mut received_any = false;
        loop {
            match rx.try_recv() {
                Ok(batch) => {
                    received_any = true;
                    self.ingest_gps_markers(&batch);
                    if let Some(group) = self.state.groups.first_mut() {
                        let start_idx = group.len();
                        group.extend(batch);
                        // Update file_index for new files
                        for (i, file) in group.iter().skip(start_idx).enumerate() {
                            self.file_index
                                .insert(file.unique_file_id, start_idx.saturating_add(i));
                        }
                    }
                    self.cache_dirty = true;
                },
                Err(crossbeam_channel::TryRecvError::Empty) => break,
                Err(crossbeam_channel::TryRecvError::Disconnected) => {
                    // Scan complete - start enrichment for files missing GPS
                    self.state.is_loading = false;
                    self.dir_scan_rx = None;
                    self.scan_progress_rx = None;
                    self.state.last_file_count = self.state.groups.first().map_or(0, Vec::len);
                    self.build_search_index();

                    if self.view_mode_sort.as_deref() == Some("location") {
                        self.apply_location_sort();
                    }

                    if let Some(snapshot) = self.pending_selection_restore.take() {
                        let group_len = self.state.groups.first().map_or(0, Vec::len);
                        if let Some(new_idx) =
                            self.state.groups.first().and_then(|g| snapshot.resolve_index(g))
                        {
                            self.state.current_file_idx = new_idx;
                        } else if self.state.current_file_idx >= group_len {
                            self.state.current_file_idx = group_len.saturating_sub(1);
                        }
                        self.state.selection_changed = true;
                        self.last_preload_pos = None;
                    }

                    // Collect files needing enrichment
                    if let Some(group) = self.state.groups.first() {
                        let mut files_to_enrich: Vec<_> = group
                            .iter()
                            .filter(|f| f.content_hash == [0u8; 32])
                            .map(|f| {
                                (f.path.clone(), f.unique_file_id, f.resolution, f.orientation)
                            })
                            .collect();

                        let current_idx = self.state.current_file_idx;
                        files_to_enrich.sort_by_key(|(_, uid, _, _)| {
                            let f_idx = self.file_index.get(uid).copied().unwrap_or(0);
                            f_idx.abs_diff(current_idx)
                        });

                        if !files_to_enrich.is_empty() {
                            let (result_tx, result_rx) = unbounded::<EnrichmentResult>();
                            scanner::spawn_background_enrichment(
                                files_to_enrich,
                                self.ctx.content_key,
                                self.ctx.meta_key,
                                self.db_tx.clone(),
                                result_tx,
                            );
                            self.enrichment_rx = Some(result_rx);
                        }
                    }

                    // Collapse RAW + companion pairs after enrichment collection so hidden
                    // companions are still enriched and searchable.
                    self.apply_stacking_after_scan();
                    self.timeline.mark_dirty();

                    self.dir_scan_rx = None;
                    break;
                },
            }
        }
        if received_any {
            self.last_preload_pos = None;
            ctx.request_repaint();
        }
    }

    pub(super) fn poll_enrichment_results(&mut self) {
        // Process background enrichment results (view mode)
        // This updates FileMetadata with computed content_hash and GPS coordinates
        // Database writing is handled by scanner::spawn_background_enrichment
        let mut enrichment_done = false;
        if let Some(ref rx) = self.enrichment_rx {
            let mut got_new_gps = false;

            loop {
                match rx.try_recv() {
                    Ok(result) => {
                        if let Some(features) = &result.features {
                            self.search_index.remove(result.unique_file_id); // Prevent dupes
                            self.search_index.insert(result.unique_file_id, features);

                            // Re-sort numeric indices only if search is open
                            if self.state.show_search {
                                self.search_index.finalize();
                                self.state.search_index_stats = Some(self.search_index.stats());
                            } else {
                                self.state.search_index_stats = None;
                            }
                        } else if let Ok(Some(features)) =
                            self.ctx.get_features(&result.content_hash)
                        {
                            // Fallback: load features from the database when the enrichment result omits them.
                            self.search_index.remove(result.unique_file_id);
                            self.search_index.insert(result.unique_file_id, &features);

                            if self.state.show_search {
                                self.search_index.finalize();
                                self.state.search_index_stats = Some(self.search_index.stats());
                            } else {
                                self.state.search_index_stats = None;
                            }
                        }

                        // O(1) lookup using file_index
                        if let Some(&file_idx) = self.file_index.get(&result.unique_file_id)
                            && let Some(group) = self.state.groups.first_mut()
                            && let Some(file) = group.get_mut(file_idx)
                        {
                            file.content_hash = result.content_hash;
                            if result.gps_pos.is_some() {
                                file.gps_pos = result.gps_pos;
                                got_new_gps = true;
                            }
                            if result.exif_timestamp.is_some() {
                                file.exif_timestamp = result.exif_timestamp;
                                self.timeline.mark_dirty();
                            }

                            // Add GPS marker if we found coordinates
                            if let Some(pos) = result.gps_pos {
                                self.gps_map.add_marker(
                                    file.path.clone(),
                                    pos.y(),
                                    pos.x(),
                                    result.exif_timestamp,
                                );
                            }
                        }

                        // Keep backed-up full list synced while Find Similar filter is active
                        if let Some(ref mut filter) = self.similar_filter
                            && let Some(backup) = filter
                                .backup_files
                                .iter_mut()
                                .find(|f| f.unique_file_id == result.unique_file_id)
                        {
                            backup.content_hash = result.content_hash;
                            if result.gps_pos.is_some() {
                                backup.gps_pos = result.gps_pos;
                            }
                            if result.exif_timestamp.is_some() {
                                backup.exif_timestamp = result.exif_timestamp;
                            }
                        }

                        // Keep unstacked full_files and stack members synced when RAW stacking is on
                        if self.stack_state.enabled {
                            for full in &mut self.stack_state.full_files {
                                if full.unique_file_id == result.unique_file_id {
                                    full.content_hash = result.content_hash;
                                    if result.gps_pos.is_some() {
                                        full.gps_pos = result.gps_pos;
                                    }
                                    if result.exif_timestamp.is_some() {
                                        full.exif_timestamp = result.exif_timestamp;
                                    }
                                }
                            }
                            for stack in self.stack_state.stacks.values_mut() {
                                for member in &mut stack.members {
                                    if member.unique_file_id == result.unique_file_id {
                                        member.content_hash = result.content_hash;
                                        if result.gps_pos.is_some() {
                                            member.gps_pos = result.gps_pos;
                                        }
                                        if result.exif_timestamp.is_some() {
                                            member.exif_timestamp = result.exif_timestamp;
                                        }
                                    }
                                }
                            }
                        }
                    },
                    Err(crossbeam_channel::TryRecvError::Empty) => break,
                    Err(crossbeam_channel::TryRecvError::Disconnected) => {
                        enrichment_done = true;
                        break;
                    },
                }
            }

            // --- Debounced Spatial Sort ---
            // Only sort if we got new coordinates AND we are in location sort mode
            if got_new_gps && self.view_mode_sort.as_deref() == Some("location") {
                // Sort immediately if enrichment finished, otherwise debounce to once/sec
                let time_since_last = self.last_fs_refresh.elapsed();
                if enrichment_done || time_since_last > Duration::from_millis(1000) {
                    eprintln!("[GPS] apply_location_sort (Debounced)");
                    self.apply_location_sort();
                    self.last_fs_refresh = Instant::now(); // Reset timer
                }
            }
        }

        // Clean up the channel handle once fully processed
        if enrichment_done {
            self.enrichment_rx = None;
        }
    }
}

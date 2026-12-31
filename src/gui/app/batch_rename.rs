use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
};

use super::GuiApp;

impl GuiApp {
    /// Toggle rename category tag `1..=5` on `path` (or all members of its RAW stack).
    pub(super) fn toggle_rename_tag_path(&mut self, path: &std::path::Path, tag: u8) {
        let paths: Vec<PathBuf> = self
            .stack_state
            .stack_for_path(path)
            .map_or_else(|| vec![path.to_path_buf()], |s| s.all_paths());
        let tagged = self.batch_rename.toggle_tag_paths(&paths, tag);
        let counts = self.batch_rename.tag_counts();
        let bucket_count =
            tag.checked_sub(1).and_then(|i| counts.get(usize::from(i)).copied()).unwrap_or(0);
        let prefix = self.batch_rename.prefix_for_tag(tag).trim();
        let prefix_hint =
            if prefix.is_empty() { String::new() } else { format!(" (\"{prefix}\")") };
        if tagged {
            let suffix = if paths.len() > 1 {
                format!(" (stack: {} files)", paths.len())
            } else {
                String::new()
            };
            self.set_status(
                format!("Tagged [{tag}]{prefix_hint}{suffix} — {bucket_count} file(s) in [{tag}]"),
                false,
            );
        } else {
            self.set_status(
                format!("Cleared tag [{tag}] — {bucket_count} file(s) remaining in [{tag}]"),
                false,
            );
        }
    }

    /// Assign rename category tag `1..=5` unconditionally on `path` (or all members of its RAW
    /// stack). Used by inline `[1..5]` buttons inside the Batch Rename preview rows.
    pub(in crate::gui) fn assign_rename_tag_path(&mut self, path: &std::path::Path, tag: u8) {
        let paths: Vec<PathBuf> = self
            .stack_state
            .stack_for_path(path)
            .map_or_else(|| vec![path.to_path_buf()], |s| s.all_paths());
        self.batch_rename.assign_tag_paths(&paths, tag);
    }

    /// Toggle rename category tag `1..=5` on the currently selected file or stack.
    pub(in crate::gui) fn toggle_rename_tag_current(&mut self, tag: u8) {
        if let Some(cur_path) = self.state.get_current_image_path().cloned() {
            self.toggle_rename_tag_path(&cur_path, tag);
        }
    }

    /// Clear any rename category tag on `path` (or all members of its RAW stack).
    pub(in crate::gui) fn clear_rename_tag_path(&mut self, path: &std::path::Path) {
        let paths: Vec<PathBuf> = self
            .stack_state
            .stack_for_path(path)
            .map_or_else(|| vec![path.to_path_buf()], |s| s.all_paths());
        if self.batch_rename.clear_tag_paths(&paths) {
            self.set_status("Cleared rename tag.".to_string(), false);
        }
    }

    /// Clear any rename category tag on the currently selected file or stack.
    pub(in crate::gui) fn clear_rename_tag_current(&mut self) {
        if let Some(cur_path) = self.state.get_current_image_path().cloned() {
            self.clear_rename_tag_path(&cur_path);
        }
    }

    /// Return the cached 1..=5 star rating for a BLAKE3 `content_hash` (`0` if unrated).
    #[must_use]
    pub(in crate::gui) fn rating_for_hash(&self, content_hash: &[u8; 32]) -> u8 {
        if *content_hash == [0u8; 32] {
            return 0;
        }
        self.ratings_cache.get(content_hash).copied().unwrap_or(0)
    }

    /// Return the cached 1..=5 star rating for the currently selected file (`0` if unrated).
    #[must_use]
    pub(in crate::gui) fn current_file_rating(&self) -> u8 {
        self.state
            .groups
            .get(self.state.current_group_idx)
            .and_then(|g| g.get(self.state.current_file_idx))
            .map_or(0, |f| self.rating_for_hash(&f.content_hash))
    }

    /// Cycle the active `Alt+[1-5]` mode (`Rename -> Move -> Rate -> Rename`).
    pub(in crate::gui) fn cycle_alt_tag_mode(&mut self) {
        self.alt_tag_mode = self.alt_tag_mode.next();
        self.set_status(format!("Mode switched: {}", self.alt_tag_mode.header_label()), false);
    }

    /// Dispatch `Alt+1..5` according to the active `Alt+[1-5]` mode.
    pub(in crate::gui) fn handle_alt_slot(&mut self, slot: u8) {
        match self.alt_tag_mode {
            crate::gui::alt_modes::AltTagMode::Rename => {
                self.toggle_rename_tag_current(slot);
            },
            crate::gui::alt_modes::AltTagMode::Move => {
                let Some(cur_path) = self.state.get_current_image_path().cloned() else {
                    return;
                };
                let paths: Vec<PathBuf> = self
                    .stack_state
                    .stack_for_path(&cur_path)
                    .map_or_else(|| vec![cur_path], |s| s.all_paths());
                let assigned = self.move_buckets.toggle_tag_paths(&paths, slot);
                let counts = self.move_buckets.counts();
                let count = slot
                    .checked_sub(1)
                    .and_then(|i| counts.get(usize::from(i)).copied())
                    .unwrap_or(0);
                let dir = self.move_buckets.dir_for_slot(slot);
                let dir_hint =
                    if dir.is_empty() { " (unset dir)".to_string() } else { format!(" -> {dir}") };
                if assigned {
                    self.set_status(
                        format!("Queued Move [{slot}]{dir_hint} — {count} file(s) in [{slot}]"),
                        false,
                    );
                } else {
                    self.set_status(
                        format!("Cleared Move [{slot}] — {count} file(s) remaining in [{slot}]"),
                        false,
                    );
                }
            },
            crate::gui::alt_modes::AltTagMode::Rate => {
                let current = self.current_file_rating();
                let target = if current == slot { 0 } else { slot };
                self.set_rating_current(target);
            },
        }
    }

    /// Dispatch `Alt+0` according to the active `Alt+[1-5]` mode.
    pub(in crate::gui) fn clear_alt_slot(&mut self) {
        match self.alt_tag_mode {
            crate::gui::alt_modes::AltTagMode::Rename => self.clear_rename_tag_current(),
            crate::gui::alt_modes::AltTagMode::Move => {
                let Some(cur_path) = self.state.get_current_image_path().cloned() else {
                    return;
                };
                let paths: Vec<PathBuf> = self
                    .stack_state
                    .stack_for_path(&cur_path)
                    .map_or_else(|| vec![cur_path], |s| s.all_paths());
                if self.move_buckets.clear_tag_paths(&paths) {
                    self.set_status("Cleared move bucket tag.".to_string(), false);
                }
            },
            crate::gui::alt_modes::AltTagMode::Rate => self.set_rating_current(0),
        }
    }

    /// Persist star rating `0..=5` for the selected file (or all hashed members of its RAW stack).
    pub(in crate::gui) fn set_rating_current(&mut self, rating: u8) {
        let Some(cur_file) = self
            .state
            .groups
            .get(self.state.current_group_idx)
            .and_then(|g| g.get(self.state.current_file_idx))
            .cloned()
        else {
            return;
        };

        let mut target_hashes: Vec<[u8; 32]> = Vec::new();
        if let Some(stack) = self.stack_state.stack_for_path(&cur_file.path) {
            for p in stack.all_paths() {
                if let Some(meta) = self.stack_state.full_files.iter().find(|f| f.path == p)
                    && meta.content_hash != [0u8; 32]
                    && !target_hashes.contains(&meta.content_hash)
                {
                    target_hashes.push(meta.content_hash);
                }
            }
        }
        if target_hashes.is_empty() && cur_file.content_hash != [0u8; 32] {
            target_hashes.push(cur_file.content_hash);
        }

        if target_hashes.is_empty() {
            self.set_status(
                "Cannot rate: file hash not computed yet (still indexing).".to_string(),
                true,
            );
            return;
        }

        let clamped = rating.min(5);
        for hash in &target_hashes {
            if let Err(e) = self.ctx.set_rating(hash, clamped) {
                self.set_status(format!("Failed to save rating: {e}"), true);
                return;
            }
            if clamped == 0 {
                self.ratings_cache.remove(hash);
            } else {
                self.ratings_cache.insert(*hash, clamped);
            }
        }
        self.search_index_dirty = true;
        if clamped == 0 {
            self.set_status("Cleared star rating.".to_string(), false);
        } else {
            let stars = crate::gui::alt_modes::rating_stars_text(clamped);
            self.set_status(format!("Rated {stars}({clamped}/5)"), false);
        }
    }

    /// Persist the 5 Move bucket directories into `phdupes.toml`.
    pub(in crate::gui) fn save_move_dirs_to_config(&mut self) {
        let mut updated = self.ctx.gui_config.clone();
        updated.move_dirs = Some(self.move_buckets.dirs.to_vec());
        match crate::configs::save_gui_config(&updated) {
            Ok(()) => {
                self.set_status(
                    "Saved Move bucket directories to phdupes.toml.".to_string(),
                    false,
                );
            },
            Err(e) => {
                self.set_status(format!("Failed to save Move directories: {e}"), true);
            },
        }
    }

    /// Save a single category prefix into `[rename].prefixes` in `phdupes.toml`.
    pub(in crate::gui) fn save_rename_prefix_to_config(&mut self, raw: &str) {
        let norm = match crate::configs::normalize_rename_prefix(raw) {
            Ok(p) => p,
            Err(msg) => {
                self.set_status(msg, true);
                return;
            },
        };
        if self.batch_rename.saved_prefixes.contains(&norm) {
            self.set_status(format!("Prefix \"{norm}\" is already saved in phdupes.toml."), false);
            return;
        }
        let mut next = self.batch_rename.saved_prefixes.clone();
        next.push(norm.clone());
        match self.ctx.save_rename_config(&crate::configs::RenameConfig { prefixes: next.clone() })
        {
            Ok(()) => {
                self.batch_rename.saved_prefixes = next;
                self.set_status(format!("Saved prefix \"{norm}\" to phdupes.toml."), false);
            },
            Err(e) => {
                self.set_status(format!("Failed to save prefix: {e}"), true);
            },
        }
    }

    /// Merge all non-empty category prefixes from the Batch Rename dialog into `[rename].prefixes`.
    pub(in crate::gui) fn save_all_rename_prefixes_to_config(&mut self) {
        let mut next = self.batch_rename.saved_prefixes.clone();
        let mut added = 0usize;

        let candidates = self.batch_rename.tag_prefixes.iter().map(String::as_str).chain(
            self.batch_rename
                .include_space_marked
                .then_some(self.batch_rename.marked_prefix.as_str()),
        );

        for raw in candidates {
            if raw.trim().is_empty() {
                continue;
            }
            let norm = match crate::configs::normalize_rename_prefix(raw) {
                Ok(p) => p,
                Err(msg) => {
                    self.set_status(msg, true);
                    return;
                },
            };
            if !next.contains(&norm) {
                next.push(norm);
                added = added.saturating_add(1);
            }
        }

        if added == 0 {
            self.set_status(
                "All current category prefixes are already saved in phdupes.toml.".to_string(),
                false,
            );
            return;
        }

        match self.ctx.save_rename_config(&crate::configs::RenameConfig { prefixes: next.clone() })
        {
            Ok(()) => {
                self.batch_rename.saved_prefixes = next;
                self.set_status(format!("Saved {added} prefix(es) to phdupes.toml."), false);
            },
            Err(e) => {
                self.set_status(format!("Failed to save prefixes: {e}"), true);
            },
        }
    }

    /// Remove a saved category prefix from `[rename].prefixes` in `phdupes.toml`.
    pub(in crate::gui) fn delete_saved_rename_prefix(&mut self, prefix: &str) {
        let mut next = self.batch_rename.saved_prefixes.clone();
        let before = next.len();
        next.retain(|p| p != prefix);
        if next.len() == before {
            return;
        }
        match self.ctx.save_rename_config(&crate::configs::RenameConfig { prefixes: next.clone() })
        {
            Ok(()) => {
                self.batch_rename.saved_prefixes = next;
                self.set_status(
                    format!("Removed saved prefix \"{prefix}\" from phdupes.toml."),
                    false,
                );
            },
            Err(e) => {
                self.set_status(format!("Failed to update phdupes.toml: {e}"), true);
            },
        }
    }

    /// Execute queued Move bucket operations `[1..=5]`, sync GUI state, and record `Ctrl+Z` undo.
    pub(in crate::gui) fn perform_batch_move_buckets(&mut self) {
        let mut by_slot: HashMap<u8, Vec<PathBuf>> = HashMap::new();
        for (path, &slot) in &self.move_buckets.tags {
            by_slot.entry(slot).or_default().push(path.clone());
        }
        if by_slot.is_empty() {
            return;
        }

        let all_candidates: HashSet<PathBuf> =
            by_slot.values().flat_map(|v| v.iter().cloned()).collect();
        let mut snapshot_files: HashMap<PathBuf, (usize, crate::FileMetadata)> = HashMap::new();
        let mut saved_groups: Vec<(usize, Vec<crate::FileMetadata>, Option<crate::GroupInfo>)> =
            Vec::new();
        for (g_idx, group) in self.state.groups.iter().enumerate() {
            let mut touched = false;
            for f in group {
                if all_candidates.contains(&f.path) {
                    snapshot_files.insert(f.path.clone(), (g_idx, f.clone()));
                    touched = true;
                }
            }
            if touched && !self.state.view_mode {
                saved_groups.push((
                    g_idx,
                    group.clone(),
                    self.state.group_infos.get(g_idx).copied(),
                ));
            }
        }
        if self.stack_state.enabled {
            for f in &self.stack_state.full_files {
                if all_candidates.contains(&f.path) {
                    snapshot_files.entry(f.path.clone()).or_insert_with(|| (0, f.clone()));
                }
            }
        }

        let mut moved_pairs: Vec<(PathBuf, PathBuf)> = Vec::new();
        let mut moved_set: HashSet<PathBuf> = HashSet::new();
        let mut errors: Vec<String> = Vec::new();

        for slot in 1..=crate::gui::alt_modes::SLOT_COUNT as u8 {
            let Some(sources) = by_slot.remove(&slot) else {
                continue;
            };
            let dir_str = self.move_buckets.dir_for_slot(slot).to_string();
            let Some(dest) = self.move_buckets.take_opened_dir(slot) else {
                errors
                    .push(format!("[{slot}] {dir_str}: destination directory handle unavailable"));
                continue;
            };
            for res in crate::fileops::move_files_into(&dest, &sources) {
                match res.outcome {
                    Ok(()) => {
                        self.state.marked_for_deletion.remove(&res.source);
                        self.gps_map.remove_marker(&res.source);
                        self.invalidate_image_cache(&res.source);
                        moved_pairs.push((res.source.clone(), res.destination));
                        moved_set.insert(res.source);
                    },
                    Err(e) => {
                        errors.push(format!(
                            "[{slot}] {}: {e}",
                            res.source.file_name().unwrap_or_default().to_string_lossy()
                        ));
                    },
                }
            }
        }

        if !moved_set.is_empty() {
            self.move_buckets.remove_paths(&moved_set);
            self.batch_rename.remove_paths(&moved_set);
            if self.stack_state.enabled {
                self.sync_stack_after_removals(&moved_set);
            } else {
                for group in &mut self.state.groups {
                    group.retain(|f| !moved_set.contains(&f.path));
                }
                if !self.state.view_mode {
                    self.state.prune_empty_groups_and_reanalyze();
                }
                self.state.clamp_selection();
            }
            if let Some(ref mut filter) = self.similar_filter {
                filter.sync_removed_paths(&moved_set);
            }
            self.state.last_file_count = self.state.groups.iter().map(Vec::len).sum();
            self.state.selection_changed = true;
            self.last_preload_pos = None;
            self.cache_dirty = true;
            self.search_index_dirty = true;
            self.timeline.mark_dirty();
            if self.state.view_mode
                && let Some(group) = self.state.groups.first()
            {
                self.file_index =
                    group.iter().enumerate().map(|(i, f)| (f.unique_file_id, i)).collect();
            }
            self.record_move_undo(moved_pairs, &snapshot_files, saved_groups);
        }

        if errors.is_empty() {
            self.move_buckets.close_dialog();
            self.set_status(
                format!("Moved {} file(s) across Move buckets (Ctrl+Z to undo).", moved_set.len()),
                false,
            );
        } else {
            self.move_buckets.refresh_opened_dirs();
            self.state.error_popup = Some(format!(
                "Moved {} file(s), {} failed:\n\n{}\n\n(Press any key to dismiss)",
                moved_set.len(),
                errors.len(),
                errors.iter().take(8).cloned().collect::<Vec<_>>().join("\n")
            ));
        }
    }

    /// Synchronize GUI state, caches, active groups, and RAW stacks after a batch of filesystem
    /// renames `(old_path, new_path)` completes.
    fn apply_completed_renames(&mut self, completed: &[(PathBuf, PathBuf)], log_tag: &str) {
        if completed.is_empty() {
            return;
        }
        let current_path = self.state.get_current_image_path().cloned();
        let rename_map: HashMap<PathBuf, PathBuf> = completed.iter().cloned().collect();
        for (old_path, new_path) in completed {
            eprintln!("[{log_tag}] OK {} -> {}", old_path.display(), new_path.display());
            self.migrate_renamed_path(old_path, new_path);
        }

        for group in &mut self.state.groups {
            for file in group {
                if let Some(new_path) = rename_map.get(&file.path) {
                    file.path = new_path.clone();
                }
            }
        }

        let new_active_path =
            current_path.as_ref().map(|p| rename_map.get(p).cloned().unwrap_or_else(|| p.clone()));

        if self.stack_state.enabled {
            self.stack_state.sync_renamed_paths(completed);
            let collapsed = self.stack_state.rebuild_from_full();
            if let Some(ref mut filter) = self.similar_filter {
                let filtered = filter.rebuild_filtered();
                let target_idx = new_active_path
                    .as_deref()
                    .and_then(|p| filtered.iter().position(|f| f.path == p))
                    .unwrap_or(self.state.current_file_idx)
                    .min(filtered.len().saturating_sub(1));
                self.file_index =
                    filtered.iter().enumerate().map(|(idx, f)| (f.unique_file_id, idx)).collect();
                self.state.groups = vec![filtered];
                self.state.current_file_idx = target_idx;
            } else {
                let target_idx = new_active_path
                    .as_deref()
                    .and_then(|p| collapsed.iter().position(|f| f.path == p))
                    .unwrap_or(self.state.current_file_idx)
                    .min(collapsed.len().saturating_sub(1));
                self.file_index =
                    collapsed.iter().enumerate().map(|(idx, f)| (f.unique_file_id, idx)).collect();
                self.state.groups = vec![collapsed];
                self.state.current_file_idx = target_idx;
            }
        }

        self.search_index_dirty = true;
        self.timeline.mark_dirty();
        self.state.selection_changed = true;
        self.last_preload_pos = None;
        self.cache_dirty = true;
    }

    /// Execute a validated batch rename plan, keep the dialog open with a full outcome report,
    /// and synchronize all GUI state, caches, and stacks.
    pub(in crate::gui) fn perform_batch_rename(
        &mut self,
        plan: &crate::gui::batch_rename::BatchRenamePlan,
    ) {
        let marked_bucket_sources: HashSet<PathBuf> = plan
            .items
            .iter()
            .filter(|it| {
                it.bucket == crate::gui::batch_rename::RenameBucket::Marked
                    && it.old_path != it.new_path
            })
            .map(|it| it.old_path.clone())
            .collect();
        let separator_used = self.batch_rename.rules.separator.clone();

        let completed = match crate::gui::batch_rename::execute_batch_rename(plan) {
            Ok(done) => done,
            Err(msg) => {
                let entries: Vec<crate::gui::batch_rename::RenameOutcomeEntry> = plan
                    .items
                    .iter()
                    .filter(|it| it.old_path != it.new_path)
                    .map(|it| crate::gui::batch_rename::RenameOutcomeEntry {
                        old_path: it.old_path.clone(),
                        new_path: it.new_path.clone(),
                        error: Some(msg.clone()),
                    })
                    .collect();
                self.batch_rename.last_report = Some(crate::gui::batch_rename::LastRenameReport {
                    title: "Batch Rename Failed (Changes Rolled Back)".to_string(),
                    entries,
                    succeeded: Vec::new(),
                    separator_used,
                    is_undoable: false,
                });
                self.batch_rename.show_result_view = true;
                self.batch_rename.invalidate_dir_cache();
                self.set_status("Batch rename failed (rolled back).".to_string(), true);
                return;
            },
        };

        if completed.is_empty() {
            self.set_status("Batch rename: no filenames changed.".to_string(), false);
            return;
        }

        let rename_map: HashMap<PathBuf, PathBuf> = completed.iter().cloned().collect();
        self.apply_completed_renames(&completed, "BATCH-RENAME");

        if self.batch_rename.rules.clear_tags_after_rename {
            let renamed_new_paths: HashSet<PathBuf> =
                completed.iter().map(|(_, new_p)| new_p.clone()).collect();
            self.batch_rename.remove_paths(&renamed_new_paths);
            for old_marked in &marked_bucket_sources {
                if let Some(new_p) = rename_map.get(old_marked) {
                    self.state.marked_for_deletion.remove(new_p);
                }
            }
        }
        self.batch_rename.manual_order_overrides.clear();
        self.batch_rename.invalidate_dir_cache();

        let entries: Vec<crate::gui::batch_rename::RenameOutcomeEntry> = completed
            .iter()
            .map(|(old_p, new_p)| crate::gui::batch_rename::RenameOutcomeEntry {
                old_path: old_p.clone(),
                new_path: new_p.clone(),
                error: None,
            })
            .collect();
        let count = completed.len();
        self.batch_rename.last_report = Some(crate::gui::batch_rename::LastRenameReport {
            title: format!("Batch Rename Complete ({count} file(s))"),
            entries,
            succeeded: completed,
            separator_used,
            is_undoable: true,
        });
        // Keep the dialog open to show all renamed/errored files + Undo + Auto-fix Zero-Pad.
        self.batch_rename.dialog_open = true;
        self.batch_rename.show_result_view = true;
        self.last_undo_kind = super::LastUndoKind::BatchRename;
        self.set_status(format!("Batch renamed {count} file(s)."), false);
    }

    /// Capture successful move pairs so `Ctrl+Z` can restore them.
    pub(in crate::gui) fn record_move_undo(
        &mut self,
        pairs: Vec<(PathBuf, PathBuf)>,
        snapshot_files: &HashMap<PathBuf, (usize, crate::FileMetadata)>,
        saved_groups: Vec<(usize, Vec<crate::FileMetadata>, Option<crate::GroupInfo>)>,
    ) {
        if pairs.is_empty() {
            return;
        }
        let mut restored_files = Vec::with_capacity(pairs.len());
        for (orig, _) in &pairs {
            if let Some((g_idx, meta)) = snapshot_files.get(orig) {
                restored_files.push((*g_idx, meta.clone()));
            }
        }
        self.last_move_undo = Some(super::MoveUndoState { pairs, restored_files, saved_groups });
        self.last_undo_kind = super::LastUndoKind::Move;
    }

    /// Undo whichever undoable operation (move or batch rename) happened most recently.
    pub(in crate::gui) fn perform_undo_last_op(&mut self) {
        match self.last_undo_kind {
            super::LastUndoKind::Move if self.last_move_undo.is_some() => {
                self.perform_undo_move();
            },
            super::LastUndoKind::BatchRename if self.batch_rename.can_undo() => {
                self.perform_undo_batch_rename();
            },
            _ => {
                if self.last_move_undo.is_some() {
                    self.perform_undo_move();
                } else if self.batch_rename.can_undo() {
                    self.perform_undo_batch_rename();
                } else {
                    self.set_status("Nothing to undo.".to_string(), true);
                }
            },
        }
    }

    /// Restore files moved by the most recent move operation back to their original directories.
    fn perform_undo_move(&mut self) {
        let Some(undo) = self.last_move_undo.take() else {
            self.set_status("Nothing to undo.".to_string(), true);
            return;
        };

        let mut by_dest_dir: HashMap<PathBuf, Vec<(PathBuf, PathBuf)>> = HashMap::new();
        for (orig, moved_to) in undo.pairs {
            let parent = orig.parent().unwrap_or_else(|| std::path::Path::new(".")).to_path_buf();
            by_dest_dir.entry(parent).or_default().push((orig, moved_to));
        }

        let mut restored_orig_paths: HashSet<PathBuf> = HashSet::new();
        let mut failed_msgs: Vec<String> = Vec::new();

        for (dest_dir_path, entries) in by_dest_dir {
            let dest_handle = match crate::fileops::DestinationDir::open(&dest_dir_path) {
                Ok(d) => Some(d),
                Err(e) => {
                    failed_msgs.push(format!("{}: {e}", dest_dir_path.display()));
                    None
                },
            };

            let mut same_name_sources: Vec<PathBuf> = Vec::new();
            let mut src_to_orig: HashMap<PathBuf, PathBuf> = HashMap::new();
            for (orig, moved_to) in entries {
                if orig.file_name() == moved_to.file_name() && dest_handle.is_some() {
                    src_to_orig.insert(moved_to.clone(), orig);
                    same_name_sources.push(moved_to);
                } else if let Err(e) = crate::fileops::rename_noreplace(&moved_to, &orig) {
                    failed_msgs.push(format!("{}: {e}", orig.display()));
                } else {
                    restored_orig_paths.insert(orig);
                }
            }

            if let Some(dest) = dest_handle
                && !same_name_sources.is_empty()
            {
                for res in crate::fileops::move_files_into(&dest, &same_name_sources) {
                    match res.outcome {
                        Ok(()) => {
                            if let Some(orig) = src_to_orig.get(&res.source) {
                                restored_orig_paths.insert(orig.clone());
                            }
                        },
                        Err(e) => {
                            failed_msgs.push(format!("{}: {e}", res.source.display()));
                        },
                    }
                }
            }
        }

        if !restored_orig_paths.is_empty() {
            if self.state.view_mode {
                let first_restored = restored_orig_paths.iter().next().cloned();
                let mut existing: HashSet<PathBuf> = self
                    .state
                    .groups
                    .first()
                    .map(|g| g.iter().map(|f| f.path.clone()).collect())
                    .unwrap_or_default();
                let mut inserted_any = false;
                let mut restored_metas: Vec<crate::FileMetadata> = Vec::new();
                for (_, meta) in undo.restored_files {
                    if restored_orig_paths.contains(&meta.path)
                        && existing.insert(meta.path.clone())
                    {
                        restored_metas.push(meta.clone());
                        if let Some(group) = self.state.groups.first_mut() {
                            group.push(meta);
                            inserted_any = true;
                        } else {
                            self.state.groups.push(vec![meta]);
                            inserted_any = true;
                        }
                    }
                }
                if self.stack_state.enabled && !restored_metas.is_empty() {
                    let mut existing_full: HashSet<PathBuf> =
                        self.stack_state.full_files.iter().map(|f| f.path.clone()).collect();
                    for meta in restored_metas {
                        if existing_full.insert(meta.path.clone()) {
                            self.stack_state.full_files.push(meta);
                        }
                    }
                    let collapsed = self.stack_state.rebuild_from_full();
                    self.state.groups = vec![collapsed];
                }
                if inserted_any && let Some(group) = self.state.groups.first_mut() {
                    crate::scanner::sort_files(group, &self.state.group_by);
                }
                if let Some(group) = self.state.groups.first() {
                    self.file_index =
                        group.iter().enumerate().map(|(i, f)| (f.unique_file_id, i)).collect();
                    if let Some(target) = first_restored
                        && let Some(pos) = group.iter().position(|f| f.path == target)
                    {
                        self.state.current_group_idx = 0;
                        self.state.current_file_idx = pos;
                    }
                }
            } else {
                // In duplicate mode, re-insert any dropped groups in original index order,
                // otherwise restore individual moved files into their surviving groups.
                let existing_paths: HashSet<PathBuf> = self
                    .state
                    .groups
                    .iter()
                    .flat_map(|g| g.iter().map(|f| f.path.clone()))
                    .collect();
                for (g_idx, group_files, info) in undo.saved_groups {
                    let has_restored =
                        group_files.iter().any(|f| restored_orig_paths.contains(&f.path));
                    if !has_restored {
                        continue;
                    }
                    let overlaps_existing =
                        group_files.iter().any(|f| existing_paths.contains(&f.path));
                    if overlaps_existing {
                        if let Some(target_group) = self.state.groups.get_mut(g_idx) {
                            let mut present: HashSet<PathBuf> =
                                target_group.iter().map(|f| f.path.clone()).collect();
                            for f in group_files {
                                if restored_orig_paths.contains(&f.path)
                                    && present.insert(f.path.clone())
                                {
                                    target_group.push(f);
                                }
                            }
                        }
                    } else {
                        let insert_at = g_idx.min(self.state.groups.len());
                        self.state.groups.insert(insert_at, group_files);
                        if let Some(gi) = info {
                            let info_at = g_idx.min(self.state.group_infos.len());
                            self.state.group_infos.insert(info_at, gi);
                        }
                    }
                }
                self.state.clamp_selection();
            }

            self.state.last_file_count = self.state.groups.iter().map(Vec::len).sum();
            self.state.selection_changed = true;
            self.last_preload_pos = None;
            self.cache_dirty = true;
            self.search_index_dirty = true;
        }

        self.last_undo_kind = if self.batch_rename.can_undo() {
            super::LastUndoKind::BatchRename
        } else {
            super::LastUndoKind::None
        };

        let ok = restored_orig_paths.len();
        if failed_msgs.is_empty() {
            self.set_status(format!("Undid move for {ok} file(s)."), false);
        } else {
            self.set_status(
                format!(
                    "Undo move restored {ok} file(s), {} failed: {}",
                    failed_msgs.len(),
                    failed_msgs.first().map_or("", String::as_str)
                ),
                true,
            );
        }
    }

    /// Copy the image at `path` into the OS clipboard as an 8-bit bitmap.
    pub(in crate::gui) fn copy_image_to_clipboard(
        &mut self,
        ctx: &eframe::egui::Context,
        path: &std::path::Path,
    ) {
        let color_img = if let Some(buf) = self.pixel_cache.get(path) {
            Ok(buf.to_color_image())
        } else {
            std::fs::read(path)
                .map_err(|e| e.to_string())
                .and_then(|bytes| {
                    crate::scanner::load_image_fast_with_configs(
                        path,
                        &bytes,
                        self.ctx.pdf_config,
                        self.ctx.svg_config,
                    )
                })
                .map(|dyn_img| {
                    let rgba = dyn_img.to_rgba8();
                    let size = [rgba.width() as usize, rgba.height() as usize];
                    eframe::egui::ColorImage::from_rgba_unmultiplied(size, rgba.as_raw())
                })
        };

        match color_img {
            Ok(img) => {
                ctx.copy_image(img);
                let name = path.file_name().unwrap_or_default().to_string_lossy();
                self.set_status(format!("Copied image to clipboard: {name}"), false);
            },
            Err(e) => {
                self.set_status(format!("Copy image failed: {e}"), true);
            },
        }
    }

    /// Best-effort undo of the most recent batch rename (and any zero-pad fix applied to it).
    pub(in crate::gui) fn perform_undo_batch_rename(&mut self) {
        let Some((pairs, separator_used)) = self
            .batch_rename
            .last_report
            .as_ref()
            .filter(|r| r.is_undoable && !r.succeeded.is_empty())
            .map(|r| (r.succeeded.clone(), r.separator_used.clone()))
        else {
            self.set_status("Nothing to undo.".to_string(), true);
            return;
        };

        let outcome = crate::gui::batch_rename::execute_undo_best_effort(&pairs);
        self.apply_completed_renames(&outcome.restored, "BATCH-UNDO");
        self.batch_rename.invalidate_dir_cache();

        let restored_count = outcome.restored.len();
        let failed_count = outcome.failed.len();

        let mut entries: Vec<crate::gui::batch_rename::RenameOutcomeEntry> =
            Vec::with_capacity(restored_count.saturating_add(failed_count));
        for (cur, orig) in &outcome.restored {
            entries.push(crate::gui::batch_rename::RenameOutcomeEntry {
                old_path: cur.clone(),
                new_path: orig.clone(),
                error: None,
            });
        }
        for (cur, orig, err) in &outcome.failed {
            eprintln!("[BATCH-UNDO] FAIL {} -> {}: {err}", cur.display(), orig.display());
            entries.push(crate::gui::batch_rename::RenameOutcomeEntry {
                old_path: cur.clone(),
                new_path: orig.clone(),
                error: Some(err.clone()),
            });
        }

        let title = if failed_count == 0 {
            format!("Undo Complete ({restored_count} file(s) restored)")
        } else {
            format!("Undo Partial ({restored_count} restored, {failed_count} failed)")
        };

        self.batch_rename.last_report = Some(crate::gui::batch_rename::LastRenameReport {
            title,
            entries,
            succeeded: Vec::new(),
            separator_used,
            is_undoable: false,
        });

        if failed_count > 0 || self.batch_rename.dialog_open {
            self.batch_rename.dialog_open = true;
            self.batch_rename.show_result_view = true;
        }

        self.last_undo_kind = if self.last_move_undo.is_some() {
            super::LastUndoKind::Move
        } else {
            super::LastUndoKind::None
        };

        if failed_count == 0 {
            self.set_status(format!("Undid rename for {restored_count} file(s)."), false);
        } else {
            self.set_status(
                format!("Undo restored {restored_count} file(s), {failed_count} failed."),
                true,
            );
        }
    }

    /// Execute the post-rename Auto-Fix Zero-Pad plan and fold its moves into the Undo history.
    pub(in crate::gui) fn perform_autofix_zeropad(
        &mut self,
        pad_plan: &crate::gui::batch_rename::AutoFixPadPlan,
    ) {
        let completed = match crate::gui::batch_rename::execute_autofix_zeropad(pad_plan) {
            Ok(done) => done,
            Err(msg) => {
                self.state.error_popup =
                    Some(format!("Auto-fix zero-pad failed (rolled back):\n\n{msg}"));
                return;
            },
        };
        if completed.is_empty() {
            return;
        }

        self.apply_completed_renames(&completed, "BATCH-ZEROPAD");
        self.batch_rename.invalidate_dir_cache();

        let count = completed.len();
        let pad_map: HashMap<PathBuf, PathBuf> = completed.iter().cloned().collect();
        let mut updated_succeeded: Vec<(PathBuf, PathBuf)> =
            self.batch_rename.last_report.as_ref().map(|r| r.succeeded.clone()).unwrap_or_default();
        let mut tracked_sources: HashSet<PathBuf> = HashSet::new();
        for (_, cur) in &mut updated_succeeded {
            if let Some(new_p) = pad_map.get(cur) {
                tracked_sources.insert(cur.clone());
                *cur = new_p.clone();
            }
        }
        for (old_p, new_p) in &completed {
            if !tracked_sources.contains(old_p) {
                updated_succeeded.push((old_p.clone(), new_p.clone()));
            }
        }

        let sep = self.batch_rename.last_report.as_ref().map_or_else(
            || self.batch_rename.rules.separator.clone(),
            |r| r.separator_used.clone(),
        );
        let entries: Vec<crate::gui::batch_rename::RenameOutcomeEntry> = completed
            .iter()
            .map(|(old_p, new_p)| crate::gui::batch_rename::RenameOutcomeEntry {
                old_path: old_p.clone(),
                new_path: new_p.clone(),
                error: None,
            })
            .collect();

        self.batch_rename.last_report = Some(crate::gui::batch_rename::LastRenameReport {
            title: format!("Zero-Pad Fix Applied ({count} file(s))"),
            entries,
            succeeded: updated_succeeded,
            separator_used: sep,
            is_undoable: true,
        });
        self.batch_rename.show_result_view = true;
        self.set_status(format!("Zero-padded {count} file(s)."), false);
    }

    /// Apply the `Ctrl+A` Bulk Tag action across `matched_paths` (expanding RAW stacks atomically).
    pub(in crate::gui) fn apply_bulk_tag(
        &mut self,
        matched_paths: &[PathBuf],
        target: crate::gui::batch_rename::BulkTagTarget,
    ) {
        let mut expanded: Vec<PathBuf> = Vec::with_capacity(matched_paths.len());
        let mut seen: HashSet<PathBuf> = HashSet::with_capacity(matched_paths.len());
        for p in matched_paths {
            if let Some(stack) = self.stack_state.stack_for_path(p) {
                for sp in stack.all_paths() {
                    if seen.insert(sp.clone()) {
                        expanded.push(sp);
                    }
                }
            } else if seen.insert(p.clone()) {
                expanded.push(p.clone());
            }
        }

        let count = expanded.len();
        match target {
            crate::gui::batch_rename::BulkTagTarget::Tag(tag) => {
                for p in &expanded {
                    self.batch_rename.assign_tag_paths(std::slice::from_ref(p), tag);
                }
                self.set_status(format!("Bulk tagged {count} file(s) with [{tag}]."), false);
            },
            crate::gui::batch_rename::BulkTagTarget::ClearTags => {
                self.batch_rename.clear_tag_paths(&expanded);
                self.set_status(format!("Cleared tags on {count} file(s)."), false);
            },
            crate::gui::batch_rename::BulkTagTarget::SpaceMark => {
                for p in expanded {
                    self.state.marked_for_deletion.insert(p);
                }
                self.set_status(format!("Marked {count} file(s) with [M]."), false);
            },
        }
        self.batch_rename.bulk_tag.open = false;
    }
}

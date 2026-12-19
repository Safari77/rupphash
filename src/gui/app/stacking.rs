use std::{collections::HashSet, fs, path::PathBuf};

use super::GuiApp;
use crate::{FileMetadata, GroupInfo, GroupStatus, scanner, state::InputIntent};

impl GuiApp {
    /// Collapse RAW + companion pairs after a view-mode scan finishes.
    pub(super) fn apply_stacking_after_scan(&mut self) {
        if !self.state.view_mode || !self.stack_state.enabled {
            return;
        }
        let selected_path = self.state.get_current_image_path().cloned();
        let all_files = self.state.groups.first().cloned().unwrap_or_default();
        self.stack_state.full_files = all_files;
        let collapsed = self.stack_state.rebuild_from_full();
        let target_idx = self.resolve_stacked_selection_index(&collapsed, selected_path.as_deref());

        self.file_index =
            collapsed.iter().enumerate().map(|(idx, f)| (f.unique_file_id, idx)).collect();
        self.state.groups = vec![collapsed];
        self.state.group_infos = vec![GroupInfo { max_dist: 0, status: GroupStatus::None }];
        self.state.current_group_idx = 0;
        self.state.current_file_idx = target_idx;
        self.state.last_file_count = self.state.groups.first().map_or(0, Vec::len);
        self.state.selection_changed = true;
        self.last_preload_pos = None;
        self.cache_dirty = true;
    }

    fn resolve_stacked_selection_index(
        &self,
        list: &[FileMetadata],
        selected_path: Option<&std::path::Path>,
    ) -> usize {
        let Some(sel) = selected_path else {
            return 0;
        };
        if let Some(idx) = list.iter().position(|f| f.path == sel) {
            return idx;
        }
        if let Some(key) = self.stack_state.path_to_key.get(sel)
            && let Some(stack) = self.stack_state.stacks.get(key)
            && let Some(active) = stack.active()
            && let Some(idx) = list.iter().position(|f| f.path == active.path)
        {
            return idx;
        }
        self.state.current_file_idx.min(list.len().saturating_sub(1))
    }

    /// Toggle RAW + companion (JPEG/HEIC/JXL) stacking on or off in view mode (`K`).
    pub(in crate::gui) fn toggle_raw_stacking(&mut self) {
        if !self.state.view_mode || self.state.is_loading {
            return;
        }
        if self.similar_filter.is_some() {
            self.set_status(
                "Exit Find Similar (Esc) before toggling RAW stacking.".to_string(),
                true,
            );
            return;
        }

        let selected_path = self.state.get_current_image_path().cloned();
        let new_enabled = !self.stack_state.enabled;
        self.stack_state.enabled = new_enabled;
        self.stack_raw_persisted = new_enabled;

        if new_enabled {
            let full = self.state.groups.first().cloned().unwrap_or_default();
            let orig_count = full.len();
            self.stack_state.full_files = full;
            let collapsed = self.stack_state.rebuild_from_full();
            let stack_count = self.stack_state.stacks.len();
            let collapsed_count = collapsed.len();
            let target_idx =
                self.resolve_stacked_selection_index(&collapsed, selected_path.as_deref());

            self.file_index =
                collapsed.iter().enumerate().map(|(idx, f)| (f.unique_file_id, idx)).collect();
            self.state.groups = vec![collapsed];
            self.state.group_infos = vec![GroupInfo { max_dist: 0, status: GroupStatus::None }];
            self.state.current_group_idx = 0;
            self.state.current_file_idx = target_idx;
            self.state.last_file_count = collapsed_count;
            self.state.selection_changed = true;
            self.last_preload_pos = None;
            self.cache_dirty = true;
            self.timeline.mark_dirty();
            self.set_status(
                format!(
                    "RAW stacking ON ({stack_count} stacks, {orig_count} -> {collapsed_count} items)"
                ),
                false,
            );
        } else {
            let restored = std::mem::take(&mut self.stack_state.full_files);
            self.stack_state.stacks.clear();
            self.stack_state.path_to_key.clear();
            let target_idx = selected_path
                .as_deref()
                .and_then(|p| restored.iter().position(|f| f.path == p))
                .unwrap_or(0)
                .min(restored.len().saturating_sub(1));
            let count = restored.len();

            self.file_index =
                restored.iter().enumerate().map(|(idx, f)| (f.unique_file_id, idx)).collect();
            self.state.groups = vec![restored];
            self.state.group_infos = vec![GroupInfo { max_dist: 0, status: GroupStatus::None }];
            self.state.current_group_idx = 0;
            self.state.current_file_idx = target_idx;
            self.state.last_file_count = count;
            self.state.selection_changed = true;
            self.last_preload_pos = None;
            self.cache_dirty = true;
            self.timeline.mark_dirty();
            self.set_status(format!("RAW stacking OFF ({count} files)"), false);
        }
    }

    /// Flip/cycle the active member (RAW <-> companion) of the currently selected stack (`Shift+K`).
    pub(in crate::gui) fn cycle_current_stack_member(&mut self) {
        if !self.state.view_mode || !self.stack_state.enabled {
            return;
        }
        let Some(cur_path) = self.state.get_current_image_path().cloned() else {
            return;
        };

        let Some((key, new_active, active_pos, total_members)) =
            self.stack_state.stack_for_path_mut(&cur_path).and_then(|(k, stack)| {
                let key = k.clone();
                let total = stack.members.len();
                let next = stack.cycle_next()?.clone();
                let pos = stack.active_idx.saturating_add(1);
                Some((key, next, pos, total))
            })
        else {
            self.set_status(
                "Current image is not part of a RAW+companion stack.".to_string(),
                false,
            );
            return;
        };

        self.stack_state.active_overrides.insert(key, new_active.path.clone());

        if let Some(group) = self.state.groups.first_mut()
            && let Some(slot) = group.get_mut(self.state.current_file_idx)
        {
            *slot = new_active.clone();
            self.file_index =
                group.iter().enumerate().map(|(idx, f)| (f.unique_file_id, idx)).collect();
        }

        if let Some(ref mut filter) = self.similar_filter
            && let Some(dist) = filter.distances.get(&cur_path).copied()
        {
            filter.distances.insert(new_active.path.clone(), dist);
        }

        self.last_preload_pos = None;
        self.cached_exif = None;
        let kind = if scanner::is_raw_ext(&new_active.path) { "RAW" } else { "companion" };
        let fname = new_active.path.file_name().unwrap_or_default().to_string_lossy();
        self.set_status(format!("Stack [{active_pos}/{total_members}]: {fname} ({kind})"), false);
    }

    /// Toggle marking on the currently selected entry; if stacked, marks/unmarks all members
    /// of the stack atomically.
    pub(in crate::gui) fn toggle_mark_current(&mut self) {
        let Some(cur_path) = self.state.get_current_image_path().cloned() else {
            return;
        };
        if let Some(stack) = self.stack_state.stack_for_path(&cur_path) {
            let paths = stack.all_paths();
            let any_marked = paths.iter().any(|p| self.state.marked_for_deletion.contains(p));
            if any_marked {
                for p in &paths {
                    self.state.marked_for_deletion.remove(p);
                }
            } else {
                for p in paths {
                    self.state.marked_for_deletion.insert(p);
                }
            }
        } else {
            self.state.handle_input(InputIntent::ToggleMark);
        }
    }

    /// Delete all files belonging to the currently selected RAW+companion stack.
    pub(in crate::gui) fn perform_stack_delete_immediate(&mut self) {
        let Some(cur_path) = self.state.get_current_image_path().cloned() else {
            return;
        };
        let Some(paths) = self.stack_state.stack_for_path(&cur_path).map(|s| s.all_paths()) else {
            self.state.handle_input(InputIntent::ConfirmDeleteImmediate);
            return;
        };

        let mut deleted = HashSet::new();
        let mut errors = Vec::new();
        for path in &paths {
            let res = if self.state.use_trash {
                trash::delete(path).map_err(|e| e.to_string())
            } else {
                fs::remove_file(path).map_err(|e| e.to_string())
            };
            match res {
                Ok(()) => {
                    let action = if self.state.use_trash { "TRASHED " } else { "DELETED " };
                    eprintln!("[DELETE] {action}{}", path.display());
                    deleted.insert(path.clone());
                    self.state.marked_for_deletion.remove(path);
                    self.gps_map.remove_marker(path);
                    self.invalidate_image_cache(path);
                },
                Err(e) => {
                    errors.push(format!("• {:?}: {e}", path.file_name().unwrap_or_default()));
                },
            }
        }

        self.state.show_delete_immediate_confirmation = false;

        if !deleted.is_empty() {
            self.sync_stack_after_removals(&deleted);
        }

        if errors.is_empty() {
            let action = if self.state.use_trash { "Trashed" } else { "Deleted" };
            self.set_status(format!("{action} stack ({} files).", deleted.len()), false);
        } else {
            self.state.error_popup = Some(format!(
                "Failed to delete {} file(s) in stack:\n\n{}\n\n(Press any key to dismiss)",
                errors.len(),
                errors.join("\n")
            ));
        }
    }

    /// Move all files belonging to the currently selected RAW+companion stack into `move_dest_info`.
    pub(in crate::gui) fn perform_stack_move_current(&mut self) {
        let Some(cur_path) = self.state.get_current_image_path().cloned() else {
            return;
        };
        let Some(paths) = self.stack_state.stack_for_path(&cur_path).map(|s| s.all_paths()) else {
            self.state.handle_input(InputIntent::ConfirmMoveMarked);
            return;
        };
        let Some(dest) = self.state.move_dest_info.take() else {
            self.state.show_move_confirmation = false;
            self.set_status("No move target opened".to_string(), true);
            return;
        };
        let target_dir = dest.path.clone();

        let mut file_snapshot: std::collections::HashMap<PathBuf, (usize, crate::FileMetadata)> =
            std::collections::HashMap::new();
        for p in &paths {
            if let Some(meta) = self.stack_state.full_files.iter().find(|f| &f.path == p) {
                file_snapshot.insert(p.clone(), (0, meta.clone()));
            }
        }

        let results = crate::fileops::move_files_into(&dest, &paths);
        let mut moved = HashSet::new();
        let mut moved_pairs: Vec<(PathBuf, PathBuf)> = Vec::new();
        let mut errors = Vec::new();
        for res in results {
            match res.outcome {
                Ok(()) => {
                    eprintln!(
                        "[MOVE]   OK   {}  ->  {}",
                        res.source.display(),
                        res.destination.display()
                    );
                    self.state.marked_for_deletion.remove(&res.source);
                    self.gps_map.remove_marker(&res.source);
                    self.invalidate_image_cache(&res.source);
                    moved_pairs.push((res.source.clone(), res.destination));
                    moved.insert(res.source);
                },
                Err(e) => {
                    errors.push(format!("• {:?}: {e}", res.source.file_name().unwrap_or_default()));
                },
            }
        }

        self.state.show_move_confirmation = false;

        if !moved.is_empty() {
            self.record_move_undo(moved_pairs, &file_snapshot, Vec::new());
            self.sync_stack_after_removals(&moved);
        }

        if errors.is_empty() {
            self.set_status(
                format!("Moved stack ({} files) to {target_dir:?}", moved.len()),
                false,
            );
        } else {
            self.state.error_popup = Some(format!(
                "Failed to move {} file(s) in stack:\n\n{}\n\n(Press any key to dismiss)",
                errors.len(),
                errors.join("\n")
            ));
        }
    }

    /// Synchronize `stack_state`, `similar_filter`, and active `state.groups` after paths are
    /// deleted or moved.
    pub(in crate::gui) fn sync_stack_after_removals(&mut self, removed: &HashSet<PathBuf>) {
        if removed.is_empty() {
            return;
        }
        if let Some(ref mut filter) = self.similar_filter {
            filter.sync_removed_paths(removed);
        }
        self.compare.sync_removed_paths(removed);
        self.batch_rename.remove_paths(removed);
        self.move_buckets.remove_paths(removed);
        if self.stack_state.enabled {
            self.stack_state.sync_removed_paths(removed);
            if let Some(ref mut filter) = self.similar_filter {
                let filtered = filter.rebuild_filtered();
                self.file_index =
                    filtered.iter().enumerate().map(|(idx, f)| (f.unique_file_id, idx)).collect();
                self.state.groups = vec![filtered];
            } else {
                let collapsed = self.stack_state.rebuild_from_full();
                self.file_index =
                    collapsed.iter().enumerate().map(|(idx, f)| (f.unique_file_id, idx)).collect();
                self.state.groups = vec![collapsed];
            }
            self.state.group_infos = vec![GroupInfo { max_dist: 0, status: GroupStatus::None }];
            let len = self.state.groups.first().map_or(0, Vec::len);
            if self.state.current_file_idx >= len {
                self.state.current_file_idx = len.saturating_sub(1);
            }
            self.state.last_file_count = len;
            self.state.selection_changed = true;
            self.last_preload_pos = None;
            self.cache_dirty = true;
        }
    }

    /// Atomically rename all members of the currently selected stack, preserving each file's
    /// original extension.
    pub(in crate::gui) fn perform_stack_rename(&mut self, new_stem: &str) {
        let Some(rename_state) = self.state.renaming.take() else {
            return;
        };
        let Some(stack) = self.stack_state.stack_for_path(&rename_state.original_path).cloned()
        else {
            self.state.renaming = Some(rename_state);
            self.state.handle_input(InputIntent::SubmitRename(new_stem.to_string()));
            return;
        };

        let planned = match crate::gui::stacking::plan_stack_rename(&stack, new_stem) {
            Ok(p) => p,
            Err(msg) => {
                self.state.error_popup = Some(format!("Failed to rename stack:\n{msg}"));
                return;
            },
        };

        let mut completed: Vec<(PathBuf, PathBuf)> = Vec::with_capacity(planned.len());
        for (old_path, new_path) in &planned {
            if old_path == new_path {
                completed.push((old_path.clone(), new_path.clone()));
                continue;
            }
            if let Err(e) = fs::rename(old_path, new_path) {
                // Best-effort rollback of already-renamed members
                for (prev_old, prev_new) in completed.into_iter().rev() {
                    if prev_old != prev_new {
                        let _ = fs::rename(&prev_new, &prev_old);
                    }
                }
                self.state.error_popup = Some(format!(
                    "Failed to rename {:?}:\n{e}",
                    old_path.file_name().unwrap_or_default()
                ));
                return;
            }
            completed.push((old_path.clone(), new_path.clone()));
        }

        // Migrate caches, marks, GPS markers, and Find Similar references for all renamed members
        for (old_path, new_path) in &completed {
            if old_path != new_path {
                self.migrate_renamed_path(old_path, new_path);
            }
        }

        let new_active_path = completed
            .iter()
            .find(|(o, _)| o == &rename_state.original_path)
            .map(|(_, n)| n.clone());

        self.stack_state.sync_renamed_paths(&completed);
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

        self.state.selection_changed = true;
        self.last_preload_pos = None;
        self.cache_dirty = true;
        let trimmed = new_stem.trim();
        self.set_status(format!("Renamed stack ({} files) to '{trimmed}'", completed.len()), false);
    }
}

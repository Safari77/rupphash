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
        self.set_status(format!("Batch renamed {count} file(s)."), false);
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

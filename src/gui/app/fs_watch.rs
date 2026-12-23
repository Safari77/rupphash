use std::{
    collections::{HashMap, HashSet},
    fs,
    path::PathBuf,
    sync::mpsc::channel,
    time::{Duration, Instant},
};

use crossbeam_channel::unbounded;
use eframe::egui;
use jiff::Timestamp;
use notify::{Event, RecursiveMode, Result as NotifyResult, Watcher};

use super::{DirCacheEntry, GuiApp, SelectionSnapshot};
use crate::{FileMetadata, GroupInfo, GroupStatus, scanner};

pub(super) fn should_wake_for_fs_event(res: &NotifyResult<Event>) -> bool {
    let Ok(event) = res else { return false };
    matches!(
        event.kind,
        notify::EventKind::Create(_)
            | notify::EventKind::Remove(_)
            | notify::EventKind::Access(notify::event::AccessKind::Close(
                notify::event::AccessMode::Write,
            ))
            | notify::EventKind::Modify(_)
    ) && !matches!(
        event.kind,
        notify::EventKind::Modify(notify::event::ModifyKind::Metadata(
            notify::event::MetadataKind::AccessTime,
        ))
    )
}

impl GuiApp {
    // 1. Helper to build cache entry (does the stat() call ONCE)
    pub(super) fn create_dir_cache_entry(
        path: &std::path::Path,
        show_relative: bool,
    ) -> DirCacheEntry {
        let modified_display = fs::metadata(path)
            .ok()
            .and_then(|meta| meta.modified().ok())
            .and_then(|modified| Timestamp::try_from(modified).ok())
            .map(|ts| crate::format_timestamp(ts, show_relative, "%Y-%m-%d %H:%M"))
            .unwrap_or_default();

        let display_name = path
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| path.to_string_lossy().to_string());

        DirCacheEntry { path: path.to_path_buf(), display_name, modified_display }
    }

    // Setup filesystem watcher for current directory
    pub(super) fn setup_watcher(&mut self) {
        if !self.state.view_mode || self.state.view_mode_flatten {
            return;
        }
        let Some(dir) = &self.current_dir else { return };

        let (tx, rx) = channel();
        let repaint_ctx = self.egui_ctx.clone();
        match notify::recommended_watcher(move |res| {
            let should_wake = should_wake_for_fs_event(&res);
            let _ = tx.send(res);
            if should_wake && let Some(ref ctx) = repaint_ctx {
                ctx.request_repaint();
            }
        }) {
            Ok(mut watcher) => {
                if let Err(e) = watcher.watch(dir, RecursiveMode::NonRecursive) {
                    eprintln!("Notify watch error: {:?}", e);
                }
                self.watcher = Some(watcher);
                self.fs_event_rx = Some(rx);
            },
            Err(e) => eprintln!("Failed to create watcher: {:?}", e),
        }
    }

    // Setup watcher and populate cache
    pub(in crate::gui) fn change_directory(&mut self, new_dir: std::path::PathBuf) {
        if !self.state.view_mode {
            return;
        }

        if let Ok(canonical) = new_dir.canonicalize() {
            self.current_dir = Some(canonical.clone());
            self.scan_config.paths = vec![canonical.to_string_lossy().to_string()];

            // Change process working directory so relative paths work
            let _ = std::env::set_current_dir(&canonical);

            self.setup_watcher();

            // Clear caches first
            self.raw_cache.clear();
            self.gpu_cache.clear();
            self.pixel_cache.clear();
            self.forensics.clear_cache();
            self.pair_diff.clear_cache();
            self.shadow_enhance.clear_cache();
            self.animation_cache.clear();
            self.cached_histogram.clear();
            self.blur_textures.clear();
            self.histogram_pending.clear();
            self.raw_loading.clear();
            self.failed_images.clear();
            self.transient_retry_counts.clear();
            self.cached_exif = None;
            self.exif_search_cache.clear();
            self.gps_map.clear_markers();
            if let Ok(mut w) = self.active_window.write() {
                w.clear();
            }
            self.last_preload_pos = None;
            self.file_index.clear();
            self.enrichment_rx = None;
            self.pending_selection_restore = None;
            self.cancel_similar_filter();
            self.stack_state.clear_files();
            self.timeline.mark_dirty();
            self.compare.clear_paths();
            self.batch_rename.clear_tags();
            self.batch_rename.clear_preview_cache();
            self.pdf_browser.clear();

            // Background directory scanning with batch database lookups
            let sort_order = self.view_mode_sort.clone().unwrap_or_else(|| "name".to_string());
            let (batch_tx, batch_rx) = unbounded::<Vec<FileMetadata>>();
            let (subdirs, count) =
                scanner::spawn_background_dir_scan(canonical, sort_order, &self.ctx, batch_tx);

            self.subdirs = subdirs;
            self.dir_total_count = Some(count);
            self.dir_scan_rx = Some(batch_rx);

            // Set up empty initial state - files will stream in from background
            self.state.groups = vec![Vec::new()];
            self.state.group_infos = vec![GroupInfo { max_dist: 0, status: GroupStatus::None }];
            self.state.current_group_idx = 0;
            self.state.current_file_idx = 0;
            self.state.is_loading = count > 0;
            self.scan_rx = None;
            self.scan_progress_rx = None;
            self.scan_progress = (0, 0);

            // Refresh directory cache for display
            self.refresh_dir_cache(false);
            self.cache_dirty = true;

            // If this directory has no files, position the sidebar selection on a directory entry
            if count == 0 {
                let has_parent = self.current_dir.as_ref().and_then(|c| c.parent()).is_some();
                if !self.subdirs.is_empty() {
                    self.dir_selection_idx = Some(if has_parent { 1 } else { 0 });
                    self.dir_scroll_to_selection = true;
                } else if has_parent {
                    self.dir_selection_idx = Some(0);
                    self.dir_scroll_to_selection = true;
                }
                // No subdirs and no parent: leave dir_selection_idx alone.
            }
        }
    }

    pub(in crate::gui) fn refresh_dir_cache(&mut self, rescan_fs: bool) {
        self.subdirs_cache.clear();
        self.parent_cache = None;

        let Some(current) = &self.current_dir else {
            return;
        };
        let current = current.clone();
        let show_relative = self.state.show_relative_times;

        if let Some(parent) = current.parent() {
            self.parent_cache = Some(Self::create_dir_cache_entry(parent, show_relative));
        }

        if rescan_fs {
            // Save current selection (path + FileId) so external renames keep the
            // same file selected after re-sorting.
            let prev_selection = self
                .state
                .groups
                .first()
                .and_then(|g| SelectionSnapshot::capture(g, self.state.current_file_idx));

            let prev_paths: HashSet<PathBuf> = self
                .state
                .groups
                .first()
                .map(|g| g.iter().map(|f| f.path.clone()).collect())
                .unwrap_or_default();

            // Snapshot existing metadata by inode to preserve resolution/hashes across refreshes.
            // When Find Similar or RAW stacking is active, snapshot from the full backing list so
            // hidden files are not lost or re-read from disk.
            let existing: HashMap<u128, FileMetadata> = if let Some(ref filter) =
                self.similar_filter
            {
                filter.backup_files.iter().map(|f| (f.unique_file_id, f.clone())).collect()
            } else if self.stack_state.enabled && !self.stack_state.full_files.is_empty() {
                self.stack_state.full_files.iter().map(|f| (f.unique_file_id, f.clone())).collect()
            } else {
                self.state
                    .groups
                    .first()
                    .map(|g| g.iter().map(|f| (f.unique_file_id, f.clone())).collect())
                    .unwrap_or_default()
            };

            self.subdirs.clear();
            let mut new_files = Vec::new();

            if let Ok(entries) = fs::read_dir(&current) {
                for entry in entries.flatten() {
                    let entry_path = entry.path();
                    // Canonicalize each entry path to ensure absolute paths
                    if let Ok(canonical) = entry_path.canonicalize() {
                        if canonical.is_dir() {
                            self.subdirs.push(canonical);
                        } else if self.state.view_mode
                            && crate::scanner::is_image_ext(&canonical)
                            && let Ok(meta) = entry.metadata()
                        {
                            let size = meta.len();
                            let modified = meta
                                .modified()
                                .ok()
                                .map_or(Timestamp::UNIX_EPOCH, crate::system_time_to_timestamp);

                            if let Some(unique_file_id) = crate::fileops::get_file_key(&canonical) {
                                if let Some(old) = existing.get(&unique_file_id) {
                                    // Preserve resolution/hashes from session, update path/size/modified
                                    let mut recovered = old.clone();
                                    recovered.path = canonical;
                                    recovered.size = size;
                                    recovered.modified = modified;
                                    new_files.push(recovered);
                                } else {
                                    let cached =
                                        self.ctx.lookup_cached_view_entry(&meta, unique_file_id);

                                    let (
                                        resolution,
                                        orientation,
                                        gps_pos,
                                        exif_timestamp,
                                        pdq_quality,
                                        pdqhash,
                                        content_hash,
                                    ) = if let Some(entry) = cached {
                                        let (res, orient, gps, ts, qual) =
                                            if let Some(ref feats) = entry.features {
                                                (
                                                    feats.resolution(),
                                                    feats.orientation(),
                                                    feats.gps_pos(),
                                                    feats.exif_timestamp(),
                                                    feats.pdq_quality(),
                                                )
                                            } else {
                                                (None, 1, None, None, None)
                                            };
                                        let ch = if entry.features.is_some() {
                                            entry.content_hash
                                        } else {
                                            [0u8; 32]
                                        };
                                        (res, orient, gps, ts, qual, entry.pdqhash, ch)
                                    } else {
                                        (None, 1, None, None, None, None, [0u8; 32])
                                    };

                                    new_files.push(FileMetadata {
                                        path: canonical,
                                        size,
                                        modified,
                                        pdqhash,
                                        pdq_quality,
                                        resolution,
                                        content_hash,
                                        pixel_hash: None,
                                        orientation,
                                        gps_pos,
                                        unique_file_id,
                                        exif_timestamp,
                                    });
                                }
                            }
                        }
                    }
                }
            }

            crate::scanner::sort_directories(&mut self.subdirs, &self.state.group_by);

            if self.state.view_mode {
                if let Some(sort_order) = &self.view_mode_sort {
                    crate::scanner::sort_files(&mut new_files, sort_order);
                }

                // Migrate caches and path-keyed state for files whose path changed while
                // keeping the same FileId (external renames).
                let new_paths: HashSet<&std::path::Path> =
                    new_files.iter().map(|f| f.path.as_path()).collect();
                let mut renames: Vec<(PathBuf, PathBuf)> = Vec::new();
                for (old_id, old_meta) in &existing {
                    if !new_paths.contains(old_meta.path.as_path())
                        && let Some(renamed) = new_files
                            .iter()
                            .find(|f| f.unique_file_id == *old_id && !prev_paths.contains(&f.path))
                    {
                        renames.push((old_meta.path.clone(), renamed.path.clone()));
                    }
                }
                for (old_path, new_path) in renames {
                    self.migrate_renamed_path(&old_path, &new_path);
                }

                if let Some(ref mut filter) = self.similar_filter {
                    filter.backup_files = new_files;
                    let filtered = filter.rebuild_filtered();
                    self.file_index = filtered
                        .iter()
                        .enumerate()
                        .map(|(idx, f)| (f.unique_file_id, idx))
                        .collect();
                    self.state.groups = vec![filtered];
                    self.state.group_infos =
                        vec![GroupInfo { max_dist: 0, status: GroupStatus::None }];
                    self.state.last_file_count = self.state.groups.first().map_or(0, |g| g.len());
                    self.cache_dirty = true;
                } else if self.stack_state.enabled {
                    self.stack_state.full_files = new_files;
                    let collapsed = self.stack_state.rebuild_from_full();
                    self.file_index = collapsed
                        .iter()
                        .enumerate()
                        .map(|(idx, f)| (f.unique_file_id, idx))
                        .collect();
                    self.state.groups = vec![collapsed];
                    self.state.group_infos =
                        vec![GroupInfo { max_dist: 0, status: GroupStatus::None }];
                    self.state.last_file_count = self.state.groups.first().map_or(0, |g| g.len());
                    self.cache_dirty = true;
                } else {
                    // Rebuild file_index for O(1) lookup
                    self.file_index = new_files
                        .iter()
                        .enumerate()
                        .map(|(idx, f)| (f.unique_file_id, idx))
                        .collect();
                    self.state.groups = vec![new_files];
                    self.state.group_infos =
                        vec![GroupInfo { max_dist: 0, status: GroupStatus::None }];
                    self.state.last_file_count = self.state.groups.first().map_or(0, |g| g.len());
                    // File list changed — force layout cache + scroll area rebuild
                    self.cache_dirty = true;
                }

                // Restore selection: follow the previously-viewed file by path or FileId
                let group_len = self.state.groups.first().map_or(0, |g| g.len());
                if let Some(ref snapshot) = prev_selection {
                    if let Some(new_idx) =
                        self.state.groups.first().and_then(|g| snapshot.resolve_index(g))
                    {
                        self.state.current_file_idx = new_idx;
                    } else if self.state.current_file_idx >= group_len {
                        // File was removed — clamp index to stay in bounds
                        self.state.current_file_idx = group_len.saturating_sub(1);
                    }
                } else if self.state.current_file_idx >= group_len {
                    self.state.current_file_idx = group_len.saturating_sub(1);
                }

                self.state.selection_changed = true;
            }
        }

        for dir in &self.subdirs {
            self.subdirs_cache.push(Self::create_dir_cache_entry(dir, show_relative));
        }
    }

    fn drain_fs_summary(
        set: &mut HashSet<String>,
        prefix: &str,
        noun: &str,
        limit: usize,
    ) -> Option<String> {
        if set.is_empty() {
            return None;
        }
        let count = set.len();
        let mut sorted: Vec<String> = set.drain().collect();
        sorted.sort();
        sorted.truncate(limit);
        let extra = if count > limit { ", ..." } else { "" };
        Some(format!("{prefix}{count} {noun} ({}{extra})", sorted.join(", ")))
    }

    pub(super) fn check_fs_events(&mut self, ctx: &egui::Context) {
        let mut events = Vec::new();

        // ---- Phase 1: drain notify events (immutable borrow only) ----
        if let Some(rx) = self.fs_event_rx.as_ref() {
            while let Ok(res) = rx.try_recv() {
                events.push(res);
            }
        } else {
            return;
        }

        let current = self.failed_images.len();
        if current != self.last_failed_images_len {
            eprintln!("[DEBUG] failed_images size now {}", current);
            self.last_failed_images_len = current;
        }

        // Helper: Decide if a path name "looks like" an image file or is a directory.
        let classify = |path: &std::path::Path| -> bool {
            if path.exists() && path.is_dir() {
                return false;
            }
            crate::scanner::is_image_ext(path)
        };

        // ---- Phase 2: process events (mutable self allowed) ----
        for res in events {
            let Ok(event) = res else { continue };

            // 1. Handle atomic rename (source -> dest)
            if let notify::EventKind::Modify(notify::event::ModifyKind::Name(
                notify::event::RenameMode::Both,
            )) = event.kind
            {
                if let (Some(source), Some(dest)) = (event.paths.first(), event.paths.get(1)) {
                    self.failed_images.remove(source);
                    self.raw_loading.remove(source);
                    self.transient_retry_counts.remove(source);
                    if let Some(src_name) = source.file_name() {
                        let src_name_str = src_name.to_string_lossy();
                        self.fs_rem_files.remove(src_name_str.as_ref());
                        self.fs_rem_dirs.remove(src_name_str.as_ref());
                    }
                    if let Some(name) = dest.file_name() {
                        let name_str = name.to_string_lossy().to_string();
                        if classify(dest) {
                            self.fs_mod_files.insert(name_str);
                        } else {
                            self.fs_mod_dirs.insert(name_str);
                        }
                    }
                    self.clear_failed_under(dest);
                    self.invalidate_image_cache(dest);
                    self.last_preload_pos = None;
                }
                continue;
            }

            // 2. Handle other events
            match event.kind {
                // Rename source (inotify MOVED_FROM): keep cached texture/EXIF intact until
                // refresh_dir_cache runs so an in-directory rename migrates them cleanly
                // without flashing a transient missing-file error during debounce.
                notify::EventKind::Modify(notify::event::ModifyKind::Name(
                    notify::event::RenameMode::From,
                )) => {
                    for path in &event.paths {
                        self.failed_images.remove(path);
                        self.raw_loading.remove(path);
                        self.transient_retry_counts.remove(path);
                        if let Some(name) = path.file_name() {
                            let name_str = name.to_string_lossy().to_string();
                            if classify(path) {
                                self.fs_rem_files.insert(name_str);
                            } else {
                                self.fs_rem_dirs.insert(name_str);
                            }
                        }
                    }
                },
                notify::EventKind::Remove(_) => {
                    for path in &event.paths {
                        self.clear_retry_state_for_path(path);
                        self.clear_failed_under(path);
                        self.invalidate_image_cache(path);

                        if let Some(name) = path.file_name() {
                            let name_str = name.to_string_lossy().to_string();
                            if classify(path) {
                                self.fs_rem_files.insert(name_str);
                                self.gps_map.remove_marker(path);
                            } else {
                                self.fs_rem_dirs.insert(name_str);
                            }
                        }
                    }
                },
                notify::EventKind::Modify(notify::event::ModifyKind::Metadata(
                    notify::event::MetadataKind::AccessTime,
                )) => {},
                // Permission/ownership/metadata changes (e.g. chmod/chown) do not emit
                // Access(Close(Write)). Retry failed files immediately without evicting
                // already-loaded healthy textures.
                notify::EventKind::Modify(notify::event::ModifyKind::Metadata(_)) => {
                    for path in &event.paths {
                        if classify(path) {
                            if self.failed_images.contains_key(path) {
                                self.clear_retry_state_for_path(path);
                                self.last_preload_pos = None;
                            }
                            if let Some(name) = path.file_name() {
                                self.fs_mod_files.insert(name.to_string_lossy().to_string());
                            }
                        } else {
                            if self.clear_failed_under(path) {
                                self.last_preload_pos = None;
                            }
                            if let Some(name) = path.file_name() {
                                self.fs_mod_dirs.insert(name.to_string_lossy().to_string());
                            }
                        }
                    }
                },
                // File finished being written (inotify CLOSE_WRITE).
                notify::EventKind::Access(notify::event::AccessKind::Close(
                    notify::event::AccessMode::Write,
                )) => {
                    for path in &event.paths {
                        if classify(path) {
                            self.invalidate_image_cache(path);
                            self.clear_retry_state_for_path(path);
                            eprintln!("[DEBUG-NOTIFY] CloseWrite — loading image: {:?}", path);
                            self.enqueue_image_load(path, 0, 0);
                            if let Some(name) = path.file_name() {
                                self.fs_mod_files.insert(name.to_string_lossy().to_string());
                            }
                        } else {
                            if self.clear_failed_under(path) {
                                self.last_preload_pos = None;
                            }
                            if let Some(name) = path.file_name() {
                                self.fs_mod_dirs.insert(name.to_string_lossy().to_string());
                            }
                        }
                    }
                },
                notify::EventKind::Create(_) | notify::EventKind::Modify(_) => {
                    for path in &event.paths {
                        if classify(path) {
                            // Invalidate cache — do NOT load here, file may be incomplete.
                            // Actual reload triggered by Access(Close(Write)) above.
                            self.invalidate_image_cache(path);
                            self.clear_retry_state_for_path(path);
                            if let Some(name) = path.file_name() {
                                self.fs_mod_files.insert(name.to_string_lossy().to_string());
                            }
                        } else {
                            if self.clear_failed_under(path) {
                                self.last_preload_pos = None;
                            }
                            if let Some(name) = path.file_name() {
                                self.fs_mod_dirs.insert(name.to_string_lossy().to_string());
                            }
                        }
                    }
                },
                _ => {},
            }
        }

        // ---- Phase 3: debounce + refresh ----
        let has_pending = !self.fs_mod_files.is_empty()
            || !self.fs_mod_dirs.is_empty()
            || !self.fs_rem_files.is_empty()
            || !self.fs_rem_dirs.is_empty();

        if has_pending {
            let debounce_dur = Duration::from_millis(500);
            let time_since = self.last_fs_refresh.elapsed();

            if time_since >= debounce_dur {
                self.refresh_dir_cache(true);
                self.last_preload_pos = None;
                self.last_fs_refresh = Instant::now();

                let list_limit = 8;
                let parts: Vec<String> = [
                    Self::drain_fs_summary(&mut self.fs_mod_files, "", "files", list_limit),
                    Self::drain_fs_summary(&mut self.fs_rem_files, "removed ", "files", list_limit),
                    Self::drain_fs_summary(&mut self.fs_mod_dirs, "", "dirs", list_limit),
                    Self::drain_fs_summary(&mut self.fs_rem_dirs, "removed ", "dirs", list_limit),
                ]
                .into_iter()
                .flatten()
                .collect();

                if !parts.is_empty() && self.state.status_message.is_none() {
                    self.set_status(format!("FS: {}", parts.join("; ")), false);
                }
            } else {
                let remaining = debounce_dur.saturating_sub(time_since);
                ctx.request_repaint_after(remaining);
            }
        }
    }

    /// Get list of subdirectories for directory picker (including "..")
    pub(super) fn get_subdirectories(&self) -> Vec<std::path::PathBuf> {
        let mut dirs = Vec::new();

        // Add parent directory if it exists
        if let Some(ref current) = self.current_dir
            && let Some(parent) = current.parent()
        {
            dirs.push(parent.to_path_buf());
        }

        // Add stored subdirectories
        dirs.extend(self.subdirs.clone());
        dirs
    }

    /// Open directory picker dialog
    pub(in crate::gui) fn open_dir_picker(&mut self) {
        self.dir_list = self.get_subdirectories();
        // Stat each entry once here so the dialog doesn't have to stat every
        // entry every frame just to render the mtime column.
        self.dir_list_mtime = self
            .dir_list
            .iter()
            .map(|p| {
                fs::metadata(p)
                    .ok()
                    .and_then(|m| m.modified().ok())
                    .and_then(|t| Timestamp::try_from(t).ok())
            })
            .collect();
        self.dir_picker_selection = 0;
        self.show_dir_picker = true;
    }

    /// Go up one directory level
    pub(in crate::gui) fn go_up_directory(&mut self) {
        if let Some(parent) =
            self.current_dir.as_deref().and_then(std::path::Path::parent).map(PathBuf::from)
        {
            self.change_directory(parent);
        }
    }

    pub(super) fn handle_refresh_intent(&mut self) {
        self.failed_images.clear();
        self.transient_retry_counts.clear();
        self.cached_exif = None;
        if self.state.view_mode && !self.state.view_mode_flatten {
            self.refresh_dir_cache(true);
            self.cache_dirty = true;
            // Force re-preload in case current file changed (e.g., after rename)
            self.last_preload_pos = None;
        } else if self.state.view_mode_flatten {
            // Preserve selection (by path or FileId) across flatten rescan
            self.pending_selection_restore = self
                .state
                .groups
                .first()
                .and_then(|g| SelectionSnapshot::capture(g, self.state.current_file_idx));
            // Flatten mode: trigger background flatten rescan
            let (progress_tx, progress_rx) = unbounded::<(usize, usize)>();
            let (batch_tx, batch_rx) = unbounded::<Vec<FileMetadata>>();
            let sort_order = self.view_mode_sort.clone().unwrap_or_else(|| "name".to_string());
            let count = scanner::spawn_background_flatten_scan(
                &self.scan_config.paths,
                sort_order,
                &self.ctx,
                batch_tx,
                Some(progress_tx),
            );
            self.dir_total_count = Some(count);
            self.dir_scan_rx = Some(batch_rx);
            self.scan_progress_rx = Some(progress_rx);
            self.scan_progress = (0, 0);
            self.state.groups = vec![Vec::new()];
            self.state.group_infos = vec![GroupInfo { max_dist: 0, status: GroupStatus::None }];
            self.file_index.clear();
            self.enrichment_rx = None;
            self.cancel_similar_filter();
            self.stack_state.clear_files();
            self.timeline.mark_dirty();
            self.compare.clear_paths();
            self.batch_rename.clear_tags();
            self.batch_rename.clear_preview_cache();
            self.pdf_browser.clear();
            self.state.is_loading = count > 0;
            self.cache_dirty = true;
            self.last_preload_pos = None;
        } else {
            // Duplicate mode: trigger full rescan
            self.state.marked_for_deletion.clear();
            self.batch_rename.clear_tags();
            self.batch_rename.clear_preview_cache();
            self.pdf_browser.clear();
            self.state.is_loading = true;
        }
    }
}

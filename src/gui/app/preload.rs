use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use eframe::egui;

use super::{GuiApp, LoadFailureState};
use crate::gui::image::{ImageLoadFailureKind, ImageLoadResult};

pub(super) const UNREADABLE_PROBE_INTERVAL: Duration = Duration::from_secs(1);
const TRANSIENT_RETRY_DELAY: Duration = Duration::from_millis(500);
pub(super) const MAX_TRANSIENT_RETRIES: u8 = 5;

impl GuiApp {
    #[inline]
    pub(super) fn enqueue_image_load(
        &mut self,
        path: &std::path::Path,
        g_idx: usize,
        f_idx: usize,
    ) -> bool {
        if self.is_cached(path) || self.raw_loading.contains(path) {
            return false;
        }
        if self.failed_images.contains_key(path) {
            return false;
        }
        self.raw_loading.insert(path.to_path_buf());
        eprintln!("[DEBUG] enqueue_image_load sending to preload: {:?}", path);
        if self.image_preload_tx.send((path.to_path_buf(), g_idx, f_idx)).is_err() {
            self.raw_loading.remove(path);
            return false;
        }
        true
    }

    pub(super) fn clear_retry_state_for_path(&mut self, path: &std::path::Path) {
        self.failed_images.remove(path);
        self.raw_loading.remove(path);
        self.transient_retry_counts.remove(path);
        self.histogram_pending.remove(path);
        self.exif_search_cache.remove(path);
        if self.cached_exif.as_ref().is_some_and(|(p, _)| p == path) {
            self.cached_exif = None;
        }
    }

    pub(super) fn poll_pending_retries_at<F>(
        &mut self,
        now: Instant,
        mut probe_readable: F,
    ) -> (bool, Option<Duration>)
    where
        F: FnMut(&std::path::Path) -> std::io::Result<()>,
    {
        if self.failed_images.is_empty() {
            return (false, None);
        }

        // Only probe/retry paths in the active preload window or currently displayed,
        // so large recursive --view-flatten trees never poll off-screen files.
        let mut candidates: Vec<PathBuf> =
            self.active_window.read().map(|w| w.iter().cloned().collect()).unwrap_or_default();
        if let Some(current) = self.state.get_current_image_path()
            && !candidates.contains(current)
        {
            candidates.push(current.clone());
        }

        let mut ready_to_reload: Vec<(PathBuf, usize, usize)> = Vec::new();
        let mut next_wakeup: Option<Duration> = None;
        let mut schedule_wakeup = |deadline: Instant| {
            let remaining = deadline.saturating_duration_since(now);
            next_wakeup = Some(match next_wakeup {
                Some(prev) => prev.min(remaining),
                None => remaining,
            });
        };

        for path in candidates {
            match self.failed_images.get_mut(&path) {
                Some(LoadFailureState::Unreadable { next_probe, g_idx, f_idx, .. }) => {
                    if now < *next_probe {
                        schedule_wakeup(*next_probe);
                        continue;
                    }
                    let (g, f) = (*g_idx, *f_idx);
                    match probe_readable(&path) {
                        Ok(()) => {
                            ready_to_reload.push((path, g, f));
                        },
                        Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
                            let next = now.checked_add(UNREADABLE_PROBE_INTERVAL).unwrap_or(now);
                            *next_probe = next;
                            schedule_wakeup(next);
                        },
                        Err(err) => {
                            let message = format!("Failed to read file: {err}");
                            self.failed_images
                                .insert(path, LoadFailureState::Permanent { message });
                        },
                    }
                },
                Some(LoadFailureState::Transient { retry_at, g_idx, f_idx }) => {
                    if now < *retry_at {
                        schedule_wakeup(*retry_at);
                    } else {
                        ready_to_reload.push((path, *g_idx, *f_idx));
                    }
                },
                Some(LoadFailureState::Permanent { .. }) | None => {},
            }
        }

        let mut triggered_reload = false;
        for (path, g_idx, f_idx) in ready_to_reload {
            self.failed_images.remove(&path);
            self.raw_loading.remove(&path);
            self.histogram_pending.remove(&path);
            self.exif_search_cache.remove(&path);
            if self.cached_exif.as_ref().is_some_and(|(p, _)| p == &path) {
                self.cached_exif = None;
            }
            if self.enqueue_image_load(&path, g_idx, f_idx) {
                triggered_reload = true;
            }
        }

        (triggered_reload, next_wakeup)
    }

    pub(super) fn poll_pending_retries(&mut self, ctx: &egui::Context) {
        let (triggered_reload, next_wakeup) = self
            .poll_pending_retries_at(Instant::now(), |path| std::fs::File::open(path).map(|_| ()));
        if triggered_reload {
            ctx.request_repaint();
        }
        if let Some(delay) = next_wakeup {
            ctx.request_repaint_after(delay);
        }
    }

    pub(super) fn clear_failed_under(&mut self, path: &std::path::Path) -> bool {
        let before = self.failed_images.len();
        self.failed_images.retain(|p, _| !p.starts_with(path));
        self.raw_loading.retain(|p| !p.starts_with(path));
        self.transient_retry_counts.retain(|p, _| !p.starts_with(path));
        self.failed_images.len() != before
    }

    pub(super) fn migrate_renamed_path(
        &mut self,
        old_path: &std::path::Path,
        new_path: &std::path::Path,
    ) {
        if old_path == new_path {
            return;
        }
        let new_buf = new_path.to_path_buf();

        if let Some(tex) = self.raw_cache.remove(old_path) {
            self.raw_cache.entry(new_buf.clone()).or_insert(tex);
        }
        if let Some(gpu) = self.gpu_cache.remove(old_path) {
            self.gpu_cache.entry(new_buf.clone()).or_insert(gpu);
        }
        if let Some(px) = self.pixel_cache.remove(old_path) {
            self.pixel_cache.entry(new_buf.clone()).or_insert(px);
        }
        if let Some(anim) = self.animation_cache.remove(old_path) {
            self.animation_cache.entry(new_buf.clone()).or_insert(anim);
        }
        if let Some(hist) = self.cached_histogram.remove(old_path) {
            self.cached_histogram.entry(new_buf.clone()).or_insert(hist);
        }
        if let Some(blur) = self.blur_textures.remove(old_path) {
            self.blur_textures.entry(new_buf.clone()).or_insert(blur);
        }
        if let Some(exif) = self.exif_search_cache.remove(old_path) {
            self.exif_search_cache.entry(new_buf.clone()).or_insert(exif);
        }
        if let Some((cached_path, _)) = self.cached_exif.as_mut()
            && cached_path == old_path
        {
            *cached_path = new_buf.clone();
        }
        if self.state.marked_for_deletion.remove(old_path) {
            self.state.marked_for_deletion.insert(new_buf.clone());
        }
        if let Some(ref mut filter) = self.similar_filter {
            filter.sync_renamed_path(old_path, new_path);
        }
        if self.stack_state.enabled {
            self.stack_state
                .sync_renamed_paths(&[(old_path.to_path_buf(), new_path.to_path_buf())]);
        }
        self.gps_map.rename_marker(old_path, new_buf);
        self.compare.sync_renamed_path(old_path, new_path);
        self.forensics.rename_path(old_path, new_path);
        self.pair_diff.remove_path(old_path);
        self.shadow_enhance.rename_path(old_path, new_path);
        self.batch_rename.migrate_path(old_path, new_path);
        self.move_buckets.migrate_path(old_path, new_path);
        self.thumb_grid.rename_path(old_path, new_path);
        self.pdf_browser.migrate_renamed_path(old_path, new_path);
        self.clear_retry_state_for_path(old_path);
    }

    pub(super) fn invalidate_image_cache(&mut self, path: &std::path::Path) {
        self.raw_cache.remove(path);
        self.gpu_cache.remove(path);
        self.pixel_cache.remove(path);
        self.forensics.remove_path(path);
        self.pair_diff.remove_path(path);
        self.thumb_grid.invalidate_path(path);
        self.pdf_browser.invalidate_path(path);
        self.shadow_enhance.remove_path(path);
        self.animation_cache.remove(path);
        self.cached_histogram.remove(path);
        self.blur_textures.clear();
        self.histogram_pending.remove(path);
        self.exif_search_cache.remove(path);
        if self.cached_exif.as_ref().is_some_and(|(p, _)| p == path) {
            self.cached_exif = None;
        }
    }

    /// Handles both standard image preloading (via egui) and Raw preloading (via worker pool)
    /// In duplicate mode (multiple groups), preloads files from current and nearby groups.
    pub(super) fn perform_preload(&mut self, _ctx: &egui::Context) {
        if self.state.groups.is_empty() {
            return;
        }

        let current_g = self.state.current_group_idx;
        let current_f = self.state.current_file_idx;

        if let Some((lg, lf)) = self.last_preload_pos
            && lg == current_g
            && lf == current_f
        {
            return;
        }
        self.last_preload_pos = Some((current_g, current_f));

        let preload_limit = self.ctx.gui_config.preload_count.unwrap_or(10);
        let mut active_window_paths = HashSet::new();

        // Collect paths to preload, respecting preload_limit across all groups
        let mut paths_to_preload: Vec<(std::path::PathBuf, bool, usize, usize)> = Vec::new(); // (path, is_current)

        // Single group mode (--view) or multiple groups mode (duplicate finder)
        if let [group] = self.state.groups.as_slice() {
            // Single group (--view): preload a window centered on the current file.
            let half = preload_limit / 2;
            let start = current_f.saturating_sub(half);
            let end = start.saturating_add(preload_limit).min(group.len());
            let start = if end.saturating_sub(start) < preload_limit {
                end.saturating_sub(preload_limit)
            } else {
                start
            };

            for (i, file) in group.iter().enumerate().take(end).skip(start) {
                paths_to_preload.push((file.path.clone(), i == current_f, 0, i));
            }
        } else if let Some(current_group) = self.state.groups.get(current_g) {
            // Multiple groups: preload current group + files from nearby groups
            // Add all files from current group (these are most important)
            for (i, file) in current_group.iter().enumerate() {
                paths_to_preload.push((file.path.clone(), i == current_f, current_g, i));
            }

            // Calculate remaining preload slots after current group
            let remaining = preload_limit.saturating_sub(current_group.len());

            if remaining > 0 {
                // Preload from adjacent groups (next group first, then previous)
                let mut extra_paths = Vec::new();

                // Next group(s)
                let mut next_g = current_g.saturating_add(1);
                let mut slots_left = (remaining / 2).saturating_add(remaining % 2); // Give slightly more to next
                while let Some(group) = self.state.groups.get(next_g)
                    && slots_left > 0
                {
                    for (i, file) in group.iter().enumerate().take(slots_left) {
                        extra_paths.push((file.path.clone(), false, next_g, i));
                        slots_left = slots_left.saturating_sub(1);
                    }
                    next_g = next_g.saturating_add(1);
                }

                // Previous group(s)
                slots_left = remaining / 2;
                let mut prev_g = current_g.saturating_sub(1);
                while prev_g < current_g && slots_left > 0 {
                    if let Some(group) = self.state.groups.get(prev_g) {
                        for (i, file) in group.iter().enumerate().take(slots_left) {
                            extra_paths.push((file.path.clone(), false, prev_g, i));
                            slots_left = slots_left.saturating_sub(1);
                        }
                    }
                    if prev_g == 0 {
                        break;
                    }
                    prev_g = prev_g.saturating_sub(1);
                }

                paths_to_preload.extend(extra_paths);
            }
        }

        // Build active window set
        for (path, _, _, _) in &paths_to_preload {
            active_window_paths.insert(path.clone());
        }

        // Keep comparison paths (pinned [A], paired B, previous image) pinned in the
        // preload and retention windows so A/B switching and diffing never stall or evict.
        let compare_protected: Vec<PathBuf> =
            self.compare.protected_cache_paths().map(Path::to_path_buf).collect();
        for path in &compare_protected {
            active_window_paths.insert(path.clone());
        }
        if self.thumb_grid.enabled
            && let Some(ref hover_path) = self.thumb_grid.hover_preview_path
        {
            active_window_paths.insert(hover_path.clone());
        }

        // Update shared active window
        if let Ok(mut w) = self.active_window.write() {
            w.clone_from(&active_window_paths);
        }

        for (path, is_current, g_idx, f_idx) in &paths_to_preload {
            if *is_current {
                // Enqueue the current file first on the worker pool.
                self.enqueue_image_load(path, *g_idx, *f_idx);
                break;
            }
        }

        // Then other files
        for (path, is_current, g_idx, f_idx) in &paths_to_preload {
            if *is_current {
                continue;
            }
            self.enqueue_image_load(path, *g_idx, *f_idx);
        }

        // Ensure comparison reference paths outside the local neighborhood are decoded too
        for path in &compare_protected {
            if !self.is_cached(path) {
                let (g_idx, f_idx) =
                    self.find_file_location(path).unwrap_or((current_g, current_f));
                self.enqueue_image_load(path, g_idx, f_idx);
            }
        }
        if self.thumb_grid.enabled
            && let Some(hover_path) = self.thumb_grid.hover_preview_path.clone()
            && !self.is_cached(&hover_path)
        {
            let (g_idx, f_idx) =
                self.find_file_location(&hover_path).unwrap_or((current_g, current_f));
            self.enqueue_image_load(&hover_path, g_idx, f_idx);
        }

        // Active worker tasks should still be cancelled strictly based on the active window
        self.raw_loading.retain(|k| active_window_paths.contains(k));

        // --- Cache Eviction with Hysteresis ---
        // We preload a tight window (active_window_paths) to save CPU,
        // but we RETAIN a much wider window in RAM so going backwards doesn't thrash.
        let mut retention_paths = active_window_paths;
        let retention_limit = preload_limit.saturating_mul(3); // Keep 3x as many files in RAM as we actively preload

        if let [group] = self.state.groups.as_slice() {
            let half_ret = retention_limit / 2;
            let start = current_f.saturating_sub(half_ret);
            let end = start.saturating_add(retention_limit).min(group.len());

            for file in group.iter().take(end).skip(start) {
                retention_paths.insert(file.path.clone());
            }
        } else {
            // Multiple groups (Duplicate Mode): Retain current group + 2 groups adjacent
            let start_g = current_g.saturating_sub(2);
            let end_g = current_g.saturating_add(3).min(self.state.groups.len());
            for group in self.state.groups.iter().take(end_g).skip(start_g) {
                for file in group {
                    retention_paths.insert(file.path.clone());
                }
            }
        }

        // Evict from memory only if it falls completely outside the wider retention window.
        // Dropping a GpuImage releases its wgpu::Texture, and with it the VRAM.
        self.raw_cache.retain(|k, _| retention_paths.contains(k));
        self.gpu_cache.retain(|k, _| retention_paths.contains(k));
        self.pixel_cache.retain(|k, _| retention_paths.contains(k));
        self.forensics.retain_paths(&retention_paths);
        self.shadow_enhance.retain_paths(&retention_paths);
        self.animation_cache.retain(|k, _| retention_paths.contains(k));
        self.cached_histogram.retain(|k, _| retention_paths.contains(k));
        self.blur_textures.retain(|k, _| retention_paths.contains(k));
        // Dropping the pending marker with the cache entry is what allows a
        // compute that failed (unreadable file, unsupported codec) to be tried
        // again the next time the user navigates back to it.
        self.histogram_pending.retain(|k| retention_paths.contains(k));
        // Keep slideshow texture cache synchronized with retention window
        if let Some(sm) = self.slideshow_manager.as_mut() {
            sm.prune_cache(&retention_paths);
        }
    }

    /// True when the image is already decoded, in either backing store.
    #[inline]
    pub(super) fn is_cached(&self, path: &std::path::Path) -> bool {
        self.raw_cache.contains_key(path) || self.gpu_cache.contains_key(path)
    }

    pub(super) fn poll_image_preload_results(&mut self, ctx: &egui::Context) {
        self.forensics.poll_results(ctx);
        self.pair_diff.poll_results(ctx);
        if let Some(outcome) = self.shadow_enhance.poll_results(ctx) {
            self.set_status(outcome.message, outcome.is_error);
        }

        // Receive finished histogram/palette cache-miss results from the worker pool.
        // A None result leaves the path in histogram_pending so it is not re-queued every frame.
        while let Ok((path, data)) = self.histogram_result_rx.try_recv() {
            if let Some(hp) = data {
                self.cached_histogram.insert(path.clone(), hp);
                self.histogram_pending.remove(&path);
                ctx.request_repaint();
            }
        }

        // Receive finished raw images from worker thread pool
        // Use try_recv() which returns Err on empty OR disconnected channel
        loop {
            match self.image_preload_rx.try_recv() {
                Ok(((path, g_idx, f_idx), result)) => {
                    match result {
                        ImageLoadResult::Loaded(
                            color_image,
                            actual_resolution,
                            orientation,
                            content_hash,
                            exif_timestamp,
                            hist_palette,
                        ) => {
                            crate::gui::image::update_file_metadata(
                                self,
                                &path,
                                g_idx,
                                f_idx,
                                crate::gui::image::LoadedFileMeta {
                                    resolution: actual_resolution,
                                    orientation,
                                    content_hash,
                                    exif_timestamp,
                                },
                            );

                            // Store precomputed histogram+palette in the cache
                            if let Some(hp) = hist_palette {
                                self.cached_histogram.insert(path.clone(), hp);
                            }

                            // Upload 8-bit image to VRAM when LUTs, GPU inspection, or diff compare need it
                            if (self.gpu_tools.needs_gpu_shader(self.state.has_lut)
                                || self.compare.mode.is_active()
                                || self.compare.pinned_a.is_some())
                                && let Some(rs) = self.render_state.as_ref()
                                && let Some(gpu) =
                                    crate::gui::image::upload_gpu_image_8bit(rs, &color_image)
                            {
                                self.gpu_cache.insert(path.clone(), gpu);
                            }

                            // Upload texture to slideshow GPU cache before color_image is consumed
                            if let (Some(sm), Some(rs)) =
                                (self.slideshow_manager.as_mut(), self.render_state.as_ref())
                            {
                                sm.register_color_image(&rs.device, &rs.queue, &path, &color_image);
                            }

                            if self
                                .pixel_cache
                                .insert(
                                    path.clone(),
                                    Arc::new(crate::gui::gpu_tools::DecodedPixelBuffer::Srgb8(
                                        color_image.clone(),
                                    )),
                                )
                                .is_some()
                            {
                                self.forensics.remove_path(&path);
                                self.pair_diff.remove_path(&path);
                                self.shadow_enhance.remove_path(&path);
                            }

                            let name = format!("img_{}", path.display());
                            let texture = ctx.load_texture(name, color_image, Default::default());
                            self.raw_cache.insert(path.clone(), texture);
                            self.failed_images.remove(&path);
                            self.transient_retry_counts.remove(&path);
                            self.histogram_pending.remove(&path);
                        },
                        ImageLoadResult::LoadedDeep {
                            pixels,
                            width,
                            height,
                            resolution,
                            orientation,
                            content_hash,
                            exif_timestamp,
                            hist_palette,
                        } => {
                            crate::gui::image::update_file_metadata(
                                self,
                                &path,
                                g_idx,
                                f_idx,
                                crate::gui::image::LoadedFileMeta {
                                    resolution,
                                    orientation,
                                    content_hash,
                                    exif_timestamp,
                                },
                            );

                            if let Some(hp) = hist_palette {
                                self.cached_histogram.insert(path.clone(), hp);
                            }

                            // Upload 10-bit texture to slideshow GPU cache
                            if let (Some(sm), Some(rs)) =
                                (self.slideshow_manager.as_mut(), self.render_state.as_ref())
                            {
                                sm.register_deep_image(
                                    &rs.device, &rs.queue, &path, &pixels, width, height,
                                );
                            }

                            // Hoisted out of the match so the borrow of
                            // self.render_state ends before gpu_cache is touched.
                            let uploaded = self.render_state.as_ref().and_then(|rs| {
                                crate::gui::image::upload_gpu_image(rs, &pixels, width, height)
                            });

                            match uploaded {
                                Some(gpu) => {
                                    self.gpu_cache.insert(path.clone(), gpu);
                                    if self
                                        .pixel_cache
                                        .insert(
                                            path.clone(),
                                            Arc::new(
                                                crate::gui::gpu_tools::DecodedPixelBuffer::Deep {
                                                    width,
                                                    height,
                                                    pixels,
                                                },
                                            ),
                                        )
                                        .is_some()
                                    {
                                        self.forensics.remove_path(&path);
                                        self.pair_diff.remove_path(&path);
                                        self.shadow_enhance.remove_path(&path);
                                    }
                                    self.failed_images.remove(&path);
                                    self.transient_retry_counts.remove(&path);
                                    self.histogram_pending.remove(&path);
                                },
                                None => {
                                    eprintln!(
                                        "[GPU] texture upload failed for {:?} ({}x{})",
                                        path, width, height
                                    );
                                    self.failed_images.insert(
                                        path.clone(),
                                        LoadFailureState::Permanent {
                                            message: "GPU texture upload failed".to_string(),
                                        },
                                    );
                                },
                            }
                        },
                        ImageLoadResult::AnimatedLoaded {
                            frames,
                            durations,
                            resolution,
                            orientation,
                            content_hash,
                            exif_timestamp,
                        } => {
                            crate::gui::image::update_file_metadata(
                                self,
                                &path,
                                g_idx,
                                f_idx,
                                crate::gui::image::LoadedFileMeta {
                                    resolution,
                                    orientation,
                                    content_hash,
                                    exif_timestamp,
                                },
                            );

                            // Upload all frames as textures
                            let frame_textures: Vec<egui::TextureHandle> = frames
                                .into_iter()
                                .enumerate()
                                .map(|(i, frame)| {
                                    let name = format!("anim_{}_{}", path.display(), i);
                                    ctx.load_texture(name, frame, Default::default())
                                })
                                .collect();

                            // Also insert first frame into raw_cache so static
                            // rendering paths (histogram, EXIF overlay) work
                            if let Some(first) = frame_textures.first() {
                                self.raw_cache.insert(path.clone(), first.clone());
                            }

                            self.animation_cache.insert(
                                path.clone(),
                                crate::gui::image::AnimationState {
                                    frames: frame_textures,
                                    frame_durations: durations,
                                    current_frame: 0,
                                    last_frame_time: Instant::now(),
                                },
                            );
                            self.failed_images.remove(&path);
                            self.transient_retry_counts.remove(&path);
                            self.histogram_pending.remove(&path);
                        },
                        ImageLoadResult::Failed(failure) => {
                            let now = Instant::now();
                            match failure.kind {
                                ImageLoadFailureKind::PermissionDenied => {
                                    eprintln!(
                                        "[DEBUG-RETRY] unreadable file {:?}: {}",
                                        path, failure.message
                                    );
                                    self.transient_retry_counts.remove(&path);
                                    self.failed_images.insert(
                                        path.clone(),
                                        LoadFailureState::Unreadable {
                                            message: failure.message,
                                            next_probe: now
                                                .checked_add(UNREADABLE_PROBE_INTERVAL)
                                                .unwrap_or(now),
                                            g_idx,
                                            f_idx,
                                        },
                                    );
                                },
                                ImageLoadFailureKind::Transient => {
                                    let count = self
                                        .transient_retry_counts
                                        .entry(path.clone())
                                        .or_insert(0);
                                    *count = count.saturating_add(1);
                                    if *count <= MAX_TRANSIENT_RETRIES {
                                        eprintln!(
                                            "[DEBUG-RETRY] transient failure ({}/{}) for {:?}: {}",
                                            *count, MAX_TRANSIENT_RETRIES, path, failure.message
                                        );
                                        self.failed_images.insert(
                                            path.clone(),
                                            LoadFailureState::Transient {
                                                retry_at: now
                                                    .checked_add(TRANSIENT_RETRY_DELAY)
                                                    .unwrap_or(now),
                                                g_idx,
                                                f_idx,
                                            },
                                        );
                                    } else {
                                        self.transient_retry_counts.remove(&path);
                                        self.failed_images.insert(
                                            path.clone(),
                                            LoadFailureState::Permanent {
                                                message: failure.message,
                                            },
                                        );
                                    }
                                },
                                ImageLoadFailureKind::Permanent => {
                                    self.transient_retry_counts.remove(&path);
                                    self.failed_images.insert(
                                        path.clone(),
                                        LoadFailureState::Permanent { message: failure.message },
                                    );
                                },
                            }
                        },
                    }

                    // Always remove from loading set
                    self.raw_loading.remove(&path);
                    ctx.request_repaint();
                },
                Err(crossbeam_channel::TryRecvError::Empty) => {
                    break;
                },
                Err(crossbeam_channel::TryRecvError::Disconnected) => {
                    // Channel disconnected (worker threads terminated)
                    eprintln!(
                        "[WARN] Image preload channel disconnected - worker threads may have terminated"
                    );
                    break;
                },
            }
        }
    }

    /// Lazily upload an 8-bit decoded image from `pixel_cache` into `gpu_cache` if needed.
    pub(super) fn ensure_gpu_uploaded(&mut self, path: &Path) -> bool {
        if self.gpu_cache.contains_key(path) {
            return true;
        }
        if let Some(rs) = self.render_state.as_ref()
            && let Some(buf) = self.pixel_cache.get(path)
            && let crate::gui::gpu_tools::DecodedPixelBuffer::Srgb8(color_img) = buf.as_ref()
            && let Some(gpu) = crate::gui::image::upload_gpu_image_8bit(rs, color_img)
        {
            self.gpu_cache.insert(path.to_path_buf(), gpu);
            return true;
        }
        false
    }
}

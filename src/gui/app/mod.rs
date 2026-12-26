mod batch_rename;
mod compare;
mod fs_watch;
mod gps;
mod lifecycle;
mod panels;
mod preload;
mod scan;
mod similar_filter;
mod stacking;
mod timeline;

#[cfg(test)] mod tests;

use std::{
    cell::RefCell,
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{Arc, RwLock, atomic::AtomicBool, mpsc::Receiver as StdReceiver},
    time::{Duration, Instant},
};

use crossbeam_channel::{Receiver, Sender};
use eframe::egui;
use jiff::Timestamp;
use notify::{Event, RecommendedWatcher, Result as NotifyResult};

use crate::{
    FileMetadata, GroupInfo,
    db::{AppContext, EnrichmentResult},
    gui::{APP_TITLE, gps_map::GpsMapState, image::GroupViewState},
    scanner::ScanConfig,
    state::{AppState, InputIntent},
};

// Cache struct for directory entry display metadata.
#[derive(Clone)]
pub struct DirCacheEntry {
    pub path: std::path::PathBuf,
    pub display_name: String,
    pub modified_display: String,
}

pub(super) type ScanResult = (Vec<Vec<FileMetadata>>, Vec<GroupInfo>, Vec<std::path::PathBuf>);
pub(super) type GroupHashEntry = ([u8; 32], Option<[u8; 32]>);

#[derive(Debug, Clone)]
pub(super) struct SelectionSnapshot {
    path: PathBuf,
    unique_file_id: u128,
    /// All paths in the previous file list that shared `unique_file_id`
    /// (distinguishes a renamed path from an already-existing hardlink).
    prev_paths_for_id: HashSet<PathBuf>,
}

impl SelectionSnapshot {
    pub(super) fn capture(group: &[FileMetadata], current_idx: usize) -> Option<Self> {
        let current = group.get(current_idx)?;
        let unique_file_id = current.unique_file_id;
        let prev_paths_for_id = group
            .iter()
            .filter(|f| f.unique_file_id == unique_file_id)
            .map(|f| f.path.clone())
            .collect();
        Some(Self { path: current.path.clone(), unique_file_id, prev_paths_for_id })
    }

    pub(super) fn resolve_index(&self, new_group: &[FileMetadata]) -> Option<usize> {
        // 1. Exact path + FileId match (unchanged file, including hardlinks).
        if let Some(idx) = new_group
            .iter()
            .position(|f| f.path == self.path && f.unique_file_id == self.unique_file_id)
        {
            return Some(idx);
        }
        // 2. Same FileId at a path that was not present before (external rename,
        //    even if another file took the old name or a hardlink already existed).
        if let Some(idx) = new_group.iter().position(|f| {
            f.unique_file_id == self.unique_file_id && !self.prev_paths_for_id.contains(&f.path)
        }) {
            return Some(idx);
        }
        // 3. Same path with a new FileId (atomic save-and-replace).
        if let Some(idx) = new_group.iter().position(|f| f.path == self.path) {
            return Some(idx);
        }
        // 4. Fallback: any remaining entry with the same FileId (e.g. surviving hardlink).
        new_group.iter().position(|f| f.unique_file_id == self.unique_file_id)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum LastUndoKind {
    #[default]
    None,
    BatchRename,
    Move,
}

#[derive(Debug, Clone)]
pub(super) struct SearchFilterState {
    pub label: String,
    pub backup_groups: Vec<Vec<FileMetadata>>,
    pub backup_infos: Vec<GroupInfo>,
    pub match_count: usize,
}

#[derive(Debug, Clone)]
pub(super) struct MoveUndoState {
    pub pairs: Vec<(PathBuf, PathBuf)>,
    pub restored_files: Vec<(usize, FileMetadata)>,
    pub saved_groups: Vec<(usize, Vec<FileMetadata>, Option<GroupInfo>)>,
}

#[derive(Debug, Clone)]
pub(super) enum LoadFailureState {
    /// Temporarily unreadable (e.g. mode 600 owned by another user).
    /// Displays `message` while probing readability periodically whenever the
    /// path is in the active window or currently selected.
    Unreadable { message: String, next_probe: Instant, g_idx: usize, f_idx: usize },
    /// Transient read/decode error (e.g. file still being written / premature EOF).
    /// Shows the loading spinner and retries automatically after `retry_at`.
    Transient { retry_at: Instant, g_idx: usize, f_idx: usize },
    /// Non-transient failure (corrupt/unsupported format, missing file, GPU upload error).
    Permanent { message: String },
}

pub struct GuiApp {
    pub(super) state: AppState,
    pub(super) group_views: HashMap<usize, GroupViewState>,
    pub(super) initial_scale_applied: bool,
    pub(super) initial_panel_width_applied: bool,
    pub(super) ctx: Arc<AppContext>,
    pub(super) scan_config: ScanConfig,
    pub(super) scan_rx: Option<Receiver<ScanResult>>,
    pub(super) scan_progress_rx: Option<Receiver<(usize, usize)>>,
    pub(super) scan_progress: (usize, usize),
    pub(super) rename_input: String,
    pub(super) show_move_input: bool,
    pub(super) move_input: String,
    pub(super) move_completion_candidates: Vec<String>,
    pub(super) move_completion_index: usize,
    pub(super) last_preload_pos: Option<(usize, usize)>,
    pub(super) slideshow_last_advance: Option<std::time::Instant>,
    pub(super) slideshow_manager: Option<crate::gui::slideshow::SlideshowManager>,
    // View mode: if Some, use scan_for_view with this sort order instead of scan_and_group
    pub(super) view_mode_sort: Option<String>,
    // --- Raw Preloading ---
    // Cache for raw images (Path -> Texture)
    pub(super) raw_cache: HashMap<std::path::PathBuf, egui::TextureHandle>,
    // Set of paths currently being processed by the worker to avoid dupes
    pub(super) raw_loading: HashSet<std::path::PathBuf>,
    // Channel to send paths to the worker
    pub(super) image_preload_tx: Sender<crate::gui::image::ImageLoadRequest>,
    // Channel to receive decoded images from the worker.
    pub(super) image_preload_rx: Receiver<crate::gui::image::ImageLoadResponse>,
    pub(super) scan_batch_rx: Option<Receiver<Vec<FileMetadata>>>,

    // --- 10-bit GPU image path ---
    // wgpu handles captured in run(). None when the wgpu backend is unavailable
    // or the swapchain turned out to be 8-bit, in which case everything stays on
    // the dithered ColorImage path.
    pub(super) render_state: Option<egui_wgpu::RenderState>,
    // Textures for images decoded at 10 bits. Same lifecycle as raw_cache.
    pub(super) gpu_cache: HashMap<std::path::PathBuf, crate::gui::image::GpuImage>,
    // CPU-resident decoded pixels for Pixel Inspector, Forensics, and lazy 8-bit GPU upload.
    pub(super) pixel_cache:
        HashMap<std::path::PathBuf, Arc<crate::gui::gpu_tools::DecodedPixelBuffer>>,
    // GPU inspection overlays, LUT intensity, and Pixel Inspector state.
    pub(super) gpu_tools: crate::gui::gpu_tools::GpuToolsState,
    // What the GPU can display, shared with the worker pool so it only packs
    // formats that can actually be shown.
    pub(super) deep_caps: Arc<crate::gui::image::DeepColorCaps>,

    // Shared state to tell workers which files are still relevant.
    // If a file is not in this set, workers will skip decoding it.
    pub(super) active_window: Arc<RwLock<HashSet<std::path::PathBuf>>>,
    // Track window size and panel width for saving on exit
    pub(super) last_window_size: Option<(u32, u32)>,
    pub(super) panel_width: f32,
    pub(super) saved_panel_width: f32, // Original loaded value, preserved until applied
    pub(super) last_row_height: f32,
    // Directory browsing (view mode only)
    pub(super) current_dir: Option<std::path::PathBuf>,
    pub(super) show_dir_picker: bool,
    pub(super) dir_list: Vec<std::path::PathBuf>,
    /// Cached modification times for `dir_list`, populated alongside it in `open_dir_picker`.
    pub(super) dir_list_mtime: Vec<Option<Timestamp>>,
    pub(super) dir_picker_selection: usize,
    pub(super) dir_picker_scroll_to_selection: bool, /* True when keyboard nav should scroll to selection */
    pub(super) subdirs: Vec<std::path::PathBuf>,     // Subdirectories in current directory
    pub(super) dir_selection_idx: Option<usize>, /* None = files selected, Some(idx) = directory idx selected */
    pub(super) dir_scroll_to_selection: bool, /* True when keyboard nav should scroll to dir in main panel */
    // Tab Completion State
    pub(super) completion_candidates: Vec<String>,
    pub(super) completion_index: usize,
    // Histogram display
    pub(super) histogram_mode: u8,
    // Shared flag so worker threads skip histogram+palette when disabled
    pub(super) histogram_enabled: Arc<AtomicBool>,
    // EXIF info display
    pub(super) show_exif: bool,
    // Cache for histogram, palette and frosted backdrop, keyed by path
    // (lifecycle matches raw_cache)
    pub(super) cached_histogram: HashMap<std::path::PathBuf, crate::gui::image::HistPalette>,
    pub(super) luts3d: Vec<crate::gui::image::CubeLut3d>,
    pub(super) lut_gpu_resources: Vec<crate::gui::image::LutGpuResource>,
    // Uploaded backdrops. Separate from cached_histogram because turning a
    // ColorImage into a texture needs a Context, which the worker has no access
    // to. Pruned wherever cached_histogram is.
    pub(super) blur_textures: HashMap<std::path::PathBuf, egui::TextureHandle>,
    // Where render_image_texture put the image this frame, for overlays that
    // are drawn after it. Cleared at the top of every frame so a stale
    // placement cannot outlive the image it described.
    pub(super) last_image_placement: Option<crate::gui::image::ImagePlacement>,
    pub(super) histogram_channel: usize, // 0 = L, 1 = A, 2 = B
    // Histogram/palette misses are computed off-thread so render_histogram
    // never blocks the paint pass with image/RAW decoding.
    pub(super) histogram_request_tx: Sender<std::path::PathBuf>,
    pub(super) histogram_result_rx:
        Receiver<(std::path::PathBuf, Option<crate::gui::image::HistPalette>)>,
    // Paths already queued on the pool, so a miss does not re-send every frame.
    // Entries are dropped only when a result lands or when cached_histogram is
    // pruned, which is what lets a failed compute be retried after navigating
    // away and back rather than spinning on it.
    pub(super) histogram_pending: std::collections::HashSet<std::path::PathBuf>,
    pub(super) cached_exif: Option<(std::path::PathBuf, Vec<(String, String)>)>,
    pub(super) search_input: String,
    pub(super) search_focus_requested: bool,
    pub(super) rename_focus_requested: bool,
    pub(super) move_focus_requested: bool,
    // EXIF cache for search (persists across searches)
    pub(super) exif_search_cache: HashMap<std::path::PathBuf, Vec<(String, String)>>,
    // GPS Map state
    pub(super) gps_map: GpsMapState,

    // UI Virtualization State
    pub(super) group_y_offsets: Vec<f32>, // Cached Y position of every group
    pub(super) total_content_height: f32, // Total scrollable height
    pub(super) cache_dirty: bool,         // Flag to rebuild offsets
    //
    pub(super) watcher: Option<RecommendedWatcher>,
    pub(super) fs_event_rx: Option<StdReceiver<NotifyResult<Event>>>,
    pub(super) egui_ctx: Option<egui::Context>,
    pub(super) subdirs_cache: Vec<DirCacheEntry>,
    pub(super) parent_cache: Option<DirCacheEntry>,

    // --- FS Event Debouncing ---
    pub(super) fs_mod_files: HashSet<String>,
    pub(super) fs_mod_dirs: HashSet<String>,
    pub(super) fs_rem_files: HashSet<String>,
    pub(super) fs_rem_dirs: HashSet<String>,
    pub(super) last_fs_refresh: Instant,
    // View mode: Channel to receive enrichment results (content_hash, GPS, etc.)
    pub(super) enrichment_rx: Option<Receiver<EnrichmentResult>>,
    // View mode: Maps unique_file_id -> file_idx within the single group
    pub(super) file_index: HashMap<u128, usize>,
    // Map of images that failed to load -> typed failure/retry state
    pub(super) failed_images: HashMap<PathBuf, LoadFailureState>,
    // Animation state for animated images (e.g. animated WebP)
    pub(super) animation_cache: HashMap<PathBuf, crate::gui::image::AnimationState>,
    // View mode: Track size of failed_images to detect changes
    pub(super) last_failed_images_len: usize,
    // Search index for EXIF-based filtering
    pub(super) search_filename_input: String,
    pub(super) search_exif_input: String,
    pub(super) search_or_mode: bool,
    pub(super) search_min_rating: u8,
    pub(super) search_filter_in_place: bool,
    pub(super) search_save_name: String,
    pub(super) saved_searches: HashMap<String, crate::configs::SavedSearch>,
    pub(super) search_filter: Option<SearchFilterState>,
    pub(super) search_index: crate::search_index::SearchIndex,
    pub(super) search_index_dirty: bool,
    // Consecutive transient retry attempts per path so permanently truncated/empty
    // files promote to Permanent after MAX_TRANSIENT_RETRIES.
    pub(super) transient_retry_counts: HashMap<PathBuf, u8>,
    // Channel to send database updates (view mode caches features without coefficients)
    pub(super) db_tx: Option<Sender<crate::db::DbUpdate>>,
    // Background db-writer join handle, joined in Drop after dropping db_tx
    pub(super) db_handle: Option<std::thread::JoinHandle<()>>,
    // Channel to receive file batches from background directory scan
    pub(super) dir_scan_rx: Option<Receiver<Vec<FileMetadata>>>,
    // Total file count from directory (for progress display)
    pub(super) dir_total_count: Option<usize>,
    // Selection snapshot preserved across async view-flatten refreshes
    pub(super) pending_selection_restore: Option<SelectionSnapshot>,

    // In-place Find Similar filter (view / view-flatten mode)
    pub(super) similar_filter: Option<crate::gui::similar::SimilarFilterState>,

    // RAW + companion (JPEG/HEIC/JXL) stacking (view / view-flatten mode)
    pub(super) stack_state: crate::gui::stacking::StackState,
    // Persisted preference saved to phdupes.toml on exit (updated only on explicit K toggle)
    pub(super) stack_raw_persisted: bool,

    // Timeline / Date Scrubber state (view / view-flatten mode)
    pub(super) timeline: crate::gui::timeline::TimelineState,

    // A/B image comparison & GPU difference highlighting state
    pub(super) compare: crate::gui::compare::CompareState,
    // Non-blind Stage-2 alignment, tile diffing, color/exposure & EXIF Jaccard for A/B pairs
    pub(super) pair_diff: crate::gui::pair_diff::PairDiffState,
    // Digital image forensics state (noise inconsistency & clone patch detection)
    pub(super) forensics: crate::gui::forensics::ForensicsState,
    // Interactive Wavelet Shadow / HDR enhancement state (key '8')
    pub(super) shadow_enhance: crate::gui::shadow_enhance::ShadowEnhanceState,
    // Session-scoped category-tagged batch rename state (Alt+1..5, R / Shift+R)
    pub(super) batch_rename: crate::gui::batch_rename::BatchRenameState,
    // Active Alt+[1-5] mode (Rename / Move / Rate), Move bucket queue, and encrypted redb star cache
    pub(super) alt_tag_mode: crate::gui::alt_modes::AltTagMode,
    pub(super) move_buckets: crate::gui::alt_modes::MoveBucketsState,
    pub(super) ratings_cache: HashMap<[u8; 32], u8>,
    // Right-panel virtualized Thumbnail Grid / Contact Sheet state (key '9')
    pub(super) thumb_grid: crate::gui::thumb_grid::ThumbGridState,
    // Duplicate-group Laplacian variance sharpness scorer with NCC-tracked ROI (key 'F4')
    pub(super) sharpness: crate::gui::sharpness::SharpnessState,
    // Multi-page PDF browser (mouse-wheel page stepping, cached Pdf worker, floating page bar)
    pub(in crate::gui) pdf_browser: crate::gui::pdf_browser::PdfBrowserState,
    // Most recent undoable move operation and which undo kind Ctrl+Z triggers next
    pub(super) last_move_undo: Option<MoveUndoState>,
    pub(super) last_undo_kind: LastUndoKind,
    // Ctrl+K fuzzy command palette and F1/? shortcuts overlay
    pub(super) command_palette: crate::gui::palette::CommandPaletteState,
    pub(super) shortcuts_overlay: crate::gui::palette::ShortcutsOverlayState,
    // Last frame's top-right HUD rect, used so right-clicking the HUD doesn't trigger Peek A
    pub(super) last_hud_rect: Option<egui::Rect>,

    // --- Fullscreen ---
    // Last `state.is_fullscreen` value we pushed to the windowing system.
    // None until the first frame, where we adopt whatever the window already is
    // instead of forcing our default onto it.
    pub(super) fullscreen_applied: Option<bool>,
    // Set while our own Fullscreen command is still in flight. The backend keeps
    // reporting the old value for a frame or two after the request; feeding that
    // stale value back into state.is_fullscreen would undo the toggle instantly.
    pub(super) fullscreen_sent_at: Option<Instant>,
}

impl GuiApp {
    /// Keep the OS window in sync with `state.is_fullscreen`.
    ///
    /// The key handler only flips the flag; this is the single place that turns
    /// it into a real `ViewportCommand::Fullscreen`. It also notices when the
    /// window manager changed the state without going through us (a WM
    /// fullscreen shortcut, or a compositor that refused our request) and
    /// follows it instead of fighting it.
    pub(super) fn sync_fullscreen(&mut self, ctx: &egui::Context) {
        // What the backend currently reports. None on platforms that don't
        // report it, and during the first frames before the event lands.
        let reported = ctx.input(|i| i.viewport().fullscreen);
        let wanted = self.state.is_fullscreen;

        // First frame: adopt the window's actual state rather than pushing our
        // default onto it, so launching fullscreen from NativeOptions still works.
        let Some(applied) = self.fullscreen_applied else {
            let actual = reported.unwrap_or(wanted);
            self.state.is_fullscreen = actual;
            self.fullscreen_applied = Some(actual);
            return;
        };

        // 1. Our flag changed -> push it to the window.
        if applied != wanted {
            ctx.send_viewport_cmd(egui::ViewportCommand::Fullscreen(wanted));

            // Only Windows keeps native decorations; everywhere else we already
            // run undecorated and draw the title bar ourselves (see the
            // custom_title_bar panel below). Drop them for the fullscreen span so
            // no window frame is left around the image.
            if cfg!(target_os = "windows") {
                ctx.send_viewport_cmd(egui::ViewportCommand::Decorations(!wanted));
            }

            self.fullscreen_applied = Some(wanted);
            self.fullscreen_sent_at = Some(Instant::now());
            // A resize + relayout is coming; make sure we get frames for it.
            ctx.request_repaint();
            return;
        }

        // 2. While our own request is in flight the backend still reports the old
        //    value. Ignore it until it agrees, or until we give up waiting.
        if let Some(sent_at) = self.fullscreen_sent_at {
            if reported == Some(wanted) {
                self.fullscreen_sent_at = None; // confirmed
            } else if sent_at.elapsed() < Duration::from_millis(500) {
                ctx.request_repaint_after(Duration::from_millis(16));
                return;
            } else {
                // Never confirmed: the backend either doesn't report the flag or
                // refused the request. Stop waiting and let step 3 decide.
                self.fullscreen_sent_at = None;
            }
        }

        // 3. Steady state: follow the window manager if it changed things behind
        //    our back, so our panels match what the window actually looks like.
        if let Some(actual) = reported
            && actual != wanted
        {
            self.state.is_fullscreen = actual;
            self.fullscreen_applied = Some(actual);
        }
    }

    /// Set status message with automatic 5-second timeout
    pub(in crate::gui) fn set_status(&mut self, msg: String, is_error: bool) {
        self.state.set_status(msg, is_error);
    }

    pub(super) fn get_title_string(&self) -> String {
        if self.state.view_mode {
            let has_parent = self.current_dir.as_ref().and_then(|c| c.parent()).is_some();
            let dir_count = self.subdirs.len().saturating_add(usize::from(has_parent));
            if dir_count > 0 {
                format!(
                    "{} | Dirs: {} | Files: {}",
                    APP_TITLE, dir_count, self.state.last_file_count
                )
            } else {
                format!("{} | Files: {}", APP_TITLE, self.state.last_file_count)
            }
        } else {
            format!(
                "{} | Groups: {} | Files: {}",
                APP_TITLE,
                self.state.groups.len(),
                self.state.last_file_count
            )
        }
    }

    pub(in crate::gui) fn update_view_state<F>(&mut self, f: F)
    where
        F: FnOnce(&mut GroupViewState),
    {
        let idx = self.state.current_group_idx;
        let entry = self.group_views.entry(idx).or_default();
        f(entry);
    }

    fn render_custom_title_bar(&self, ui: &mut egui::Ui, ctx: &egui::Context) {
        egui::Panel::top("custom_title_bar").show(ui, |ui| {
            ui.horizontal(|ui| {
                let height = 12.0;
                ui.label(egui::RichText::new(&self.state.last_title).strong());

                // --- Window Dragging Logic ---
                let available_width = ui.available_width() - 60.0;
                let response = ui.allocate_response(
                    egui::vec2(available_width, height),
                    egui::Sense::click_and_drag(),
                );

                if response.drag_started_by(egui::PointerButton::Primary) {
                    ctx.send_viewport_cmd(egui::ViewportCommand::StartDrag);
                    // Release egui's drag lock and reset pointer state immediately so the
                    // missing Wayland button-release event doesn't leave the UI in a stuck drag.
                    ctx.stop_dragging();
                    ctx.input_mut(|i| i.pointer = egui::PointerState::default());
                }

                if response.double_clicked() {
                    let is_maximized = ctx.input(|i| i.viewport().maximized.unwrap_or(false));
                    ctx.send_viewport_cmd(egui::ViewportCommand::Maximized(!is_maximized));
                }

                // --- Window Controls ---
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui.button("\u{274c}").clicked() {
                        ctx.send_viewport_cmd(egui::ViewportCommand::Close);
                    }
                    if ui.button("\u{1f5d6}").clicked() {
                        let is_maximized = ctx.input(|i| i.viewport().maximized.unwrap_or(false));
                        ctx.send_viewport_cmd(egui::ViewportCommand::Maximized(!is_maximized));
                    }
                    if ui.button("\u{1f5d5}").clicked() {
                        ctx.send_viewport_cmd(egui::ViewportCommand::Minimized(true));
                    }
                });
            });
        });
    }

    /// Locate a file's `(group_idx, file_idx)` in the currently visible groups.
    pub(super) fn find_file_location(&self, target: &Path) -> Option<(usize, usize)> {
        for (g_idx, group) in self.state.groups.iter().enumerate() {
            if let Some(f_idx) = group.iter().position(|f| f.path == target) {
                return Some((g_idx, f_idx));
            }
        }
        None
    }

    /// Look up EXIF orientation and manual rotation/flip transform for `path`
    /// (falling back to hidden RAW stack members).
    pub(super) fn file_orientation_and_transform(
        &self,
        path: &Path,
    ) -> (u8, crate::state::FileTransform) {
        let lookup = self
            .find_file_location(path)
            .and_then(|(g_idx, f_idx)| self.state.groups.get(g_idx).and_then(|g| g.get(f_idx)))
            .or_else(|| {
                self.stack_state
                    .stack_for_path(path)
                    .and_then(|stack| stack.members.iter().find(|m| m.path == path))
            });
        match lookup {
            Some(file) => (
                file.orientation,
                self.state.file_transforms.get(&file.unique_file_id).copied().unwrap_or_default(),
            ),
            None => (1, crate::state::FileTransform::default()),
        }
    }

    fn record_window_size(&mut self, ctx: &egui::Context) {
        // Track window size for saving on exit
        // Use InputState::content_rect because viewport().inner_rect/outer_rect can
        // be None on Wayland and some other platforms (egui issue #5215).
        let ppp = ctx.pixels_per_point();

        // Check if window is maximized or fullscreen (don't save size in these states)
        let is_maximized = ctx.input(|i| {
            i.viewport().maximized.unwrap_or(false) || i.viewport().fullscreen.unwrap_or(false)
        });

        // content_rect is in logical points; multiply by ppp to get physical pixels.
        let screen = ctx.input(|i| i.content_rect());
        let size = ((screen.width() * ppp) as u32, (screen.height() * ppp) as u32);

        // Gate on ppp > 0.0 (valid at default font_scale 1.0, where physical
        // pixels equal logical points).
        if size.0 > 100 && size.1 > 100 && ppp > 0.0 && ppp.is_finite() && !is_maximized {
            self.last_window_size = Some(size);
        }
    }
}

impl eframe::App for GuiApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        let ctx_owned = ui.ctx().clone();
        let ctx = &ctx_owned;
        if self.egui_ctx.is_none() {
            self.egui_ctx = Some(ctx_owned.clone());
        }
        // Invalidated every frame; render_image_texture re-stashes it whenever
        // an image is actually drawn.
        self.last_image_placement = None;
        self.check_fs_events(ctx);

        // Push state.is_fullscreen to the actual window before anything lays out,
        // so the panels below and the window geometry agree within this frame.
        self.sync_fullscreen(ctx);

        // Initial setup for view mode: create watcher (but don't refresh while scanning)
        if self.state.view_mode
            && !self.state.view_mode_flatten
            && self.current_dir.is_some()
            && self.watcher.is_none()
        {
            self.setup_watcher();
            // Only refresh cache if not currently scanning (scan will populate groups)
            if !self.state.is_loading {
                self.refresh_dir_cache(true);
            }
        }

        // 1. Determine what the title SHOULD be
        let current_title = if self.state.is_loading {
            format!("{} | Scanning... {}/{}", APP_TITLE, self.scan_progress.0, self.scan_progress.1)
        } else {
            self.get_title_string()
        };

        // 2. Only update the OS if the title actually changed
        if self.state.last_title != current_title {
            ctx.send_viewport_cmd(egui::ViewportCommand::Title(current_title.clone()));
            self.state.last_title = current_title;
        }

        // 3. Use the title string for the internal label (doesn't trigger OS events)
        if !cfg!(target_os = "windows") && !self.state.is_fullscreen {
            self.render_custom_title_bar(ui, ctx);
        }

        // Local flag to force egui to respect our manual resize this frame
        let mut force_panel_resize = false;

        if !self.initial_scale_applied {
            let user_scale = self.ctx.gui_config.font_scale.unwrap_or(1.0);
            ctx.set_pixels_per_point(ctx.pixels_per_point() * user_scale);
            self.initial_scale_applied = true;
        }

        if let Some(set_time) = self.state.status_set_time
            && set_time.elapsed() > std::time::Duration::from_secs(2)
        {
            self.state.status_message = None;
            self.state.status_set_time = None;
        }

        self.poll_image_preload_results(ctx);
        self.pdf_browser.poll_results(ctx);
        self.poll_dir_scan_results(ctx);
        self.poll_enrichment_results();
        self.poll_similar_hashing_results(ctx);

        self.check_reload(ctx);
        self.perform_preload(ctx);
        self.poll_pending_retries(ctx);

        let intent = RefCell::new(None::<InputIntent>);

        // Handle input and dialogs
        crate::gui::dialogs::handle_input(self, ctx, &intent, &mut force_panel_resize);
        crate::gui::dialogs::handle_dialogs(self, ctx, &mut force_panel_resize, &intent);

        // Handle RefreshDirCache (Ctrl+L) - preserves resolution data
        if let Some(InputIntent::RefreshDirCache) = *intent.borrow() {
            self.handle_refresh_intent();
        }

        // --- RENDER ---
        let current_image_path = self.state.get_current_image_path().cloned();
        let current_file_id = self
            .state
            .groups
            .get(self.state.current_group_idx)
            .and_then(|g| g.get(self.state.current_file_idx))
            .map(|f| f.unique_file_id);
        self.pdf_browser.observe_current(
            current_image_path.as_deref(),
            current_file_id,
            self.egui_ctx.clone(),
        );
        if self.compare.observe_current(current_image_path.as_deref(), Instant::now())
            && self.compare.mode == crate::gui::compare::DiffMode::SwitchPulse
        {
            ctx.request_repaint();
        }
        let current_group_idx = self.state.current_group_idx;
        let current_view_mode =
            *self.group_views.get(&current_group_idx).unwrap_or(&GroupViewState::default());

        let dropped_db_writes = self.ctx.dropped_db_writes();
        if dropped_db_writes > 0 {
            egui::Panel::top("db_write_drop_warning").show(ui, |ui| {
                ui.horizontal(|ui| {
                    ui.colored_label(
                        egui::Color32::from_rgb(255, 190, 60),
                        format!(
                            "Warning: {dropped_db_writes} background cache write(s) were dropped (check disk space or database lock)."
                        ),
                    );
                });
            });
        }

        if !self.state.is_fullscreen {
            self.render_status_bar(ui, current_image_path.as_deref(), current_view_mode);

            // Restore Detailed File List
            // Get actual window width in logical points. Use InputState::content_rect
            // because viewport().inner_rect/outer_rect can be None on Wayland and
            // some other platforms (egui issue #5215). content_rect is always populated.
            // We still filter for sane values just in case.
            let window_width = ctx.input(|i| i.content_rect().width());
            let window_width = if window_width > 100.0 {
                window_width
            } else {
                // Final fallback for first frames before content_rect is set.
                ctx.globally_used_rect().width()
            };
            let window_ready = window_width > 100.0;

            let panel_id = egui::Id::unique("list_panel");
            self.update_panel_width(ctx, panel_id, window_width, window_ready, force_panel_resize);
            // 2. Always pin the panel to our authoritative width. exact_size sets
            //    width_range = point(width), so egui cannot shrink or grow it.
            let panel = egui::Panel::left(panel_id).resizable(true).exact_size(self.panel_width);

            let panel_response = panel.show(ui, |ui| {
                // Belt-and-suspenders: force the inner ui to fill the panel width.
                // (Not strictly necessary with exact_size, but cheap insurance.)
                ui.set_min_width(ui.available_width());

                // Persistent Alt+[1-5] mode bar (Rename / Move / Rate)
                let cur_rating = self.current_file_rating();
                let has_cur = self.state.get_current_image_path().is_some();
                let mode_actions = crate::gui::alt_modes::render_alt_mode_bar(
                    ui,
                    self.alt_tag_mode,
                    self.batch_rename.tag_counts(),
                    self.move_buckets.counts(),
                    &self.move_buckets.dirs,
                    cur_rating,
                    has_cur,
                );
                if let Some(next_mode) = mode_actions.set_mode {
                    self.alt_tag_mode = next_mode;
                }
                if mode_actions.open_rename_dialog {
                    let has_marked = !self.state.marked_for_deletion.is_empty();
                    self.batch_rename.open_dialog(false, has_marked);
                }
                if mode_actions.open_move_dialog {
                    self.move_buckets.open_dialog();
                }
                if let Some(r) = mode_actions.set_rating {
                    self.set_rating_current(r);
                }

                // Show current directory header in view mode
                if self.state.view_mode
                    && let Some(ref current_dir) = self.current_dir
                {
                    ui.horizontal(|ui| {
                        ui.label(egui::RichText::new("\u{1f4c1}").size(16.0));
                        ui.add(
                            egui::Label::new(
                                egui::RichText::new(current_dir.to_string_lossy())
                                    .size(12.0)
                                    .family(egui::FontFamily::Monospace)
                                    .color(egui::Color32::LIGHT_BLUE),
                            )
                            .wrap_mode(egui::TextWrapMode::Truncate),
                        );
                    });
                    // Only show directory navigation hints when not in flatten mode
                    if !self.state.view_mode_flatten {
                        ui.horizontal(|ui| {
                            ui.label(
                                egui::RichText::new("[C] Change dir  [.] Go down")
                                    .size(10.0)
                                    .color(egui::Color32::GRAY),
                            );
                        });
                    }
                    ui.separator();
                }

                // Pinned Search Filter banner (when Search Filter-in-place is active)
                if self.search_filter.is_some() {
                    let mut clear_filter = false;
                    let mut edit_filter = false;
                    if let Some(ref filter) = self.search_filter {
                        egui::Frame::new()
                            .fill(egui::Color32::from_rgb(35, 50, 74))
                            .corner_radius(4.0)
                            .inner_margin(egui::Margin::symmetric(6, 4))
                            .show(ui, |ui| {
                                ui.horizontal_wrapped(|ui| {
                                    ui.label(
                                        egui::RichText::new(format!(
                                            "Filter: {} ({} shown)",
                                            filter.label, filter.match_count
                                        ))
                                        .small()
                                        .strong()
                                        .color(egui::Color32::from_rgb(155, 210, 255)),
                                    );
                                    if ui.small_button("Edit...").clicked() {
                                        edit_filter = true;
                                    }
                                    if ui.small_button("Clear (Esc)").clicked() {
                                        clear_filter = true;
                                    }
                                });
                            });
                        ui.add_space(3.0);
                    }
                    if clear_filter {
                        self.clear_search_filter();
                    } else if edit_filter {
                        self.state.show_search = true;
                        self.search_focus_requested = false;
                    }
                }

                // Pinned Find Similar banner (stays above the ScrollArea while scrolling)
                if self.similar_filter.is_some() {
                    let active_count = self.state.groups.first().map_or(0, Vec::len);
                    let selected_path = self.state.get_current_image_path().cloned();
                    let (exit_req, repivot_req, thresh_changed) =
                        if let Some(ref mut filter) = self.similar_filter {
                            let selected_is_anchor = selected_path
                                .as_deref()
                                .is_some_and(|p| p == filter.anchor_path.as_path());
                            crate::gui::similar::render_similar_banner(
                                ui,
                                filter,
                                active_count,
                                selected_is_anchor,
                            )
                        } else {
                            (false, false, false)
                        };
                    if exit_req {
                        self.exit_similar_filter();
                    } else if repivot_req {
                        self.repivot_similar_filter();
                    } else if thresh_changed {
                        self.apply_similar_filter_rebuild();
                    }
                }

                // Calculate target scroll offset if we need to scroll to selected item
                let scroll_to_file =
                    self.state.selection_changed && self.dir_selection_idx.is_none();
                let scroll_to_dir = self.dir_scroll_to_selection;

                egui::ScrollArea::vertical()
                    .id_salt("file_list_scroll")
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        ui.set_min_width(ui.available_width());

                        let no_files = self.state.groups.is_empty()
                            || self.state.groups.iter().all(Vec::is_empty);
                        let no_dirs = self.subdirs.is_empty()
                            && self.current_dir.as_ref().and_then(|c| c.parent()).is_none();

                        if no_files && no_dirs {
                            // Subtract 16.0 to account for egui's frame margins
                            ui.set_min_width((self.panel_width - 16.0).max(100.0));
                            ui.label(if self.state.view_mode {
                                "No images found."
                            } else {
                                "No duplicates found."
                            });
                            return;
                        }

                        let mut dir_to_open: Option<std::path::PathBuf> = None;

                        // Calculate offset caused by directories
                        // In flatten mode or Find Similar mode, skip directory rendering
                        let files_start_offset = if self.state.view_mode
                            && !self.state.is_loading
                            && !self.state.view_mode_flatten
                            && self.similar_filter.is_none()
                            && self.search_filter.is_none()
                        {
                            self.render_sidebar_directories(ui, scroll_to_dir, &mut dir_to_open)
                        } else {
                            0.0
                        };

                        // Clear the scroll flag after rendering directories
                        self.dir_scroll_to_selection = false;

                        self.render_sidebar_file_list(ui, ctx, files_start_offset, scroll_to_file);

                        // Defer directory change to avoid borrow conflict
                        if let Some(dir) = dir_to_open {
                            self.dir_selection_idx = None;
                            self.change_directory(dir);
                        }
                    });
            });

            if window_width > 400.0 {
                let egui_reported = panel_response.response.rect.width();
                if (egui_reported - self.panel_width).abs() > 1.0 {
                    eprintln!(
                        "[PANEL-DBG] frame end: our panel_width={:.1}, egui reported={:.1} (DIVERGED)",
                        self.panel_width, egui_reported
                    );
                }
                // NOTE: Do NOT overwrite self.panel_width from the response in egui 0.34.2.
                // The response rect can read as the inner content's shrunk width, not the
                // panel's actual rendered width, which causes the panel to collapse next frame.
                // `self.panel_width` is the authoritative source.
            }
        }

        // GPS Map Panel (right side, when visible)
        self.render_gps_map_panel(ui, ctx);

        // Timeline / Date Scrubber Panel (bottom of image canvas, above status bar)
        self.render_timeline_panel(ui);

        // Docked PDF page/search/reveal bar below the PDF canvas so controls never overlap the
        // page. Hidden in fullscreen when idle, and docked whenever PDF search is open.
        if self.pdf_browser.is_active_pdf()
            && (!self.state.is_fullscreen || self.pdf_browser.search_open)
        {
            let page0_buf =
                current_image_path.as_ref().and_then(|p| self.pixel_cache.get(p)).map(Arc::as_ref);
            self.pdf_browser.render_page_bar(ui, page0_buf);
        } else if !self.pdf_browser.search_open {
            self.pdf_browser.search_input_focused = false;
        }

        // Central Image Panel
        self.render_central_image_panel(ui, ctx, current_image_path, current_group_idx);

        // Track window size for saving on exit
        self.record_window_size(ctx);
    }
    /// Colour the framebuffer is cleared to before any panel paints.
    ///
    /// Black in fullscreen, so the resize transition (and any frame where the
    /// central panel hasn't painted yet) never flashes the theme's panel colour.
    fn clear_color(&self, visuals: &egui::Visuals) -> [f32; 4] {
        if self.state.is_fullscreen {
            egui::Color32::BLACK.to_normalized_gamma_f32()
        } else {
            visuals.panel_fill.to_normalized_gamma_f32()
        }
    }
}

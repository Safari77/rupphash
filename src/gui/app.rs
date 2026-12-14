use std::{
    cell::RefCell,
    collections::{HashMap, HashSet},
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
        mpsc::{Receiver as StdReceiver, channel},
    },
    thread,
    time::{Duration, Instant},
};

use crossbeam_channel::{Receiver, Sender, unbounded};
use eframe::egui;
use egui_wgpu::wgpu;
use geo::Point;
use jiff::Timestamp;
use notify::{Event, RecommendedWatcher, RecursiveMode, Result as NotifyResult, Watcher};

use super::{
    gps_map::GpsMapState,
    image::{GroupViewState, ViewMode},
};
use crate::{
    FileMetadata, GroupInfo, GroupStatus,
    configs::GroupSortOrder,
    db::{AppContext, EnrichmentResult},
    gui::{
        APP_TITLE,
        image::{ImageLoadFailureKind, ImageLoadResult, MAX_TEXTURE_SIDE},
        slideshow::SlideshowEffectChoice,
    },
    img_debug, position,
    scanner::{self, ScanConfig},
    state::{
        AppState, InputIntent, format_path_depth, get_bit_identical_counts, get_content_subgroups,
        get_hardlink_groups,
    },
};

// Define a cache struct to hold the data we previously fetched every frame
#[derive(Clone)]
pub struct DirCacheEntry {
    pub path: std::path::PathBuf,
    pub display_name: String,
    pub modified_display: String,
}

fn truncate_to_width(
    text: &str,
    max_width: f32,
    font_id: &egui::FontId,
    ui: &egui::Ui,
) -> (String, bool) {
    // 1. Layout the FULL text once
    let full_galley =
        ui.painter().layout_no_wrap(text.to_string(), font_id.clone(), egui::Color32::WHITE);

    // If it fits, return immediately
    if full_galley.rect.width() <= max_width {
        return (text.to_string(), false);
    }

    // Using 0.8 is conservative (leaves a tiny bit of extra space).
    let estimated_ellipsis_width = font_id.size * 0.8;

    // 3. Iterate over glyphs to find the cut-off point
    if let Some(row) = full_galley.rows.first() {
        let mut byte_offset = 0;
        for glyph in &row.glyphs {
            let right_edge = glyph.pos.x + glyph.advance_width;

            // Check if this character + estimated ellipsis exceeds the width
            if right_edge + estimated_ellipsis_width > max_width {
                let cut_index = byte_offset;
                if cut_index == 0 {
                    return ("…".to_string(), true);
                }
                let truncated = format!("{}…", &text[..cut_index]);
                return (truncated, true);
            }
            byte_offset = byte_offset.saturating_add(glyph.chr.len_utf8());
        }
    }

    ("…".to_string(), true)
}
type ScanResult = (Vec<Vec<FileMetadata>>, Vec<GroupInfo>, Vec<std::path::PathBuf>);
type GroupHashEntry = ([u8; 32], Option<[u8; 32]>);

const UNREADABLE_PROBE_INTERVAL: Duration = Duration::from_secs(1);
const TRANSIENT_RETRY_DELAY: Duration = Duration::from_millis(500);
const MAX_TRANSIENT_RETRIES: u8 = 5;

#[derive(Debug, Clone)]
struct SelectionSnapshot {
    path: PathBuf,
    unique_file_id: u128,
    /// All paths in the previous file list that shared `unique_file_id`
    /// (distinguishes a renamed path from an already-existing hardlink).
    prev_paths_for_id: HashSet<PathBuf>,
}

impl SelectionSnapshot {
    fn capture(group: &[FileMetadata], current_idx: usize) -> Option<Self> {
        let current = group.get(current_idx)?;
        let unique_file_id = current.unique_file_id;
        let prev_paths_for_id = group
            .iter()
            .filter(|f| f.unique_file_id == unique_file_id)
            .map(|f| f.path.clone())
            .collect();
        Some(Self { path: current.path.clone(), unique_file_id, prev_paths_for_id })
    }

    fn resolve_index(&self, new_group: &[FileMetadata]) -> Option<usize> {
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

#[derive(Debug, Clone)]
enum LoadFailureState {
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

fn should_wake_for_fs_event(res: &NotifyResult<Event>) -> bool {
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
    pub(super) slideshow_manager: Option<super::slideshow::SlideshowManager>,
    // View mode: if Some, use scan_for_view with this sort order instead of scan_and_group
    pub(super) view_mode_sort: Option<String>,
    // --- Raw Preloading ---
    // Cache for raw images (Path -> Texture)
    pub(super) raw_cache: HashMap<std::path::PathBuf, egui::TextureHandle>,
    // Set of paths currently being processed by the worker to avoid dupes
    pub(super) raw_loading: HashSet<std::path::PathBuf>,
    // Channel to send paths to the worker
    pub(super) image_preload_tx: Sender<super::image::ImageLoadRequest>,
    // Channel to receive decoded images from the worker.
    pub(super) image_preload_rx: Receiver<super::image::ImageLoadResponse>,
    pub(super) scan_batch_rx: Option<Receiver<Vec<FileMetadata>>>,

    // --- 10-bit GPU image path ---
    // wgpu handles captured in run(). None when the wgpu backend is unavailable
    // or the swapchain turned out to be 8-bit, in which case everything stays on
    // the dithered ColorImage path.
    pub(super) render_state: Option<egui_wgpu::RenderState>,
    // Textures for images decoded at 10 bits. Same lifecycle as raw_cache.
    pub(super) gpu_cache: HashMap<std::path::PathBuf, super::image::GpuImage>,
    // CPU-resident decoded pixels for Pixel Inspector, Forensics, and lazy 8-bit GPU upload.
    pub(super) pixel_cache: HashMap<std::path::PathBuf, Arc<super::gpu_tools::DecodedPixelBuffer>>,
    // GPU inspection overlays, LUT intensity, and Pixel Inspector state.
    pub(super) gpu_tools: super::gpu_tools::GpuToolsState,
    // What the GPU can display, shared with the worker pool so it only packs
    // formats that can actually be shown.
    pub(super) deep_caps: Arc<super::image::DeepColorCaps>,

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
    pub(super) cached_histogram: HashMap<std::path::PathBuf, super::image::HistPalette>,
    pub(super) luts3d: Vec<super::image::CubeLut3d>,
    pub(super) lut_gpu_resources: Vec<super::image::LutGpuResource>,
    // Uploaded backdrops. Separate from cached_histogram because turning a
    // ColorImage into a texture needs a Context, which the worker has no access
    // to. Pruned wherever cached_histogram is.
    pub(super) blur_textures: HashMap<std::path::PathBuf, egui::TextureHandle>,
    // Where render_image_texture put the image this frame, for overlays that
    // are drawn after it. Cleared at the top of every frame so a stale
    // placement cannot outlive the image it described.
    pub(super) last_image_placement: Option<super::image::ImagePlacement>,
    pub(super) histogram_channel: usize, // 0 = L, 1 = A, 2 = B
    // Histogram/palette misses are computed off-thread: render_histogram must
    // never decode inside the paint pass (a RAW fallback there meant a full
    // unpack + process before the frame could finish).
    pub(super) histogram_request_tx: Sender<std::path::PathBuf>,
    pub(super) histogram_result_rx:
        Receiver<(std::path::PathBuf, Option<super::image::HistPalette>)>,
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
    failed_images: HashMap<PathBuf, LoadFailureState>,
    // Animation state for animated images (e.g. animated WebP)
    pub(super) animation_cache: HashMap<PathBuf, super::image::AnimationState>,
    // View mode: Track size of failed_images to detect changes
    last_failed_images_len: usize,
    // Search index for EXIF-based filtering
    pub(super) search_filename_input: String,
    pub(super) search_exif_input: String,
    pub(super) search_or_mode: bool,
    pub(super) search_index: crate::search_index::SearchIndex,
    pub(super) search_index_dirty: bool,
    // Consecutive transient retry attempts per path so permanently truncated/empty
    // files promote to Permanent after MAX_TRANSIENT_RETRIES.
    transient_retry_counts: HashMap<PathBuf, u8>,
    // Channel to send database updates (view mode caches features without coefficients)
    pub(super) db_tx: Option<Sender<crate::db::DbUpdate>>,
    // Channel to receive file batches from background directory scan
    pub(super) dir_scan_rx: Option<Receiver<Vec<FileMetadata>>>,
    // Total file count from directory (for progress display)
    pub(super) dir_total_count: Option<usize>,
    // Selection snapshot preserved across async view-flatten refreshes
    pending_selection_restore: Option<SelectionSnapshot>,

    // In-place Find Similar filter (view / view-flatten mode)
    pub(super) similar_filter: Option<super::similar::SimilarFilterState>,

    // RAW + companion (JPEG/HEIC/JXL) stacking (view / view-flatten mode)
    pub(super) stack_state: super::stacking::StackState,
    // Persisted preference saved to phdupes.conf on exit (updated only on explicit K toggle)
    pub(super) stack_raw_persisted: bool,

    // Timeline / Date Scrubber state (view / view-flatten mode)
    pub(super) timeline: super::timeline::TimelineState,

    // A/B image comparison & GPU difference highlighting state
    pub(super) compare: super::compare::CompareState,
    // Digital image forensics state (noise inconsistency & clone patch detection)
    pub(super) forensics: super::forensics::ForensicsState,
    // Interactive Wavelet Shadow / HDR enhancement state (key '8')
    pub(super) shadow_enhance: super::shadow_enhance::ShadowEnhanceState,
    // Session-scoped category-tagged batch rename state (Alt+1..5, R / Shift+R)
    pub(super) batch_rename: super::batch_rename::BatchRenameState,
    // Last frame's top-right HUD rect, used so right-clicking the HUD doesn't trigger Peek A
    last_hud_rect: Option<egui::Rect>,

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
    /// Applies spatial sorting based on the GPS map's optimized path
    pub(super) fn apply_location_sort(&mut self) {
        if self.state.groups.is_empty() {
            return;
        }

        // 1. Ensure map uses spatial optimization and rebuild the path
        self.gps_map.sort_by_exif_timestamp = false;
        self.gps_map.optimize_path();

        // 2. Save current selection to restore it after sorting
        let current_path = self.state.get_current_image_path().cloned();

        // 3. Sort groups using the map's optimized path_to_marker indices
        // Files without GPS data are pushed to the end (usize::MAX)
        for group in &mut self.state.groups {
            group.sort_by_key(|f| {
                self.gps_map.path_to_marker.get(&f.path).copied().unwrap_or(usize::MAX)
            });
        }

        if self.state.view_mode
            && let Some(group) = self.state.groups.first()
        {
            self.file_index =
                group.iter().enumerate().map(|(idx, f)| (f.unique_file_id, idx)).collect();
        }

        // 4. Restore selection index
        if let Some(path) = current_path
            && let Some(group) = self.state.groups.get(self.state.current_group_idx)
            && let Some(new_idx) = group.iter().position(|f| f.path == path)
        {
            self.state.current_file_idx = new_idx;
        }

        self.last_preload_pos = None;
        self.cache_dirty = true;
        self.state.selection_changed = true;
    }

    #[must_use]
    pub fn with_slideshow_effect(mut self, effects: Vec<SlideshowEffectChoice>) -> Self {
        self.state.slideshow_effect = effects.clone();
        if let Some(ref mut manager) = self.slideshow_manager {
            manager.set_effect_choices(effects);
        }
        self
    }

    #[must_use]
    pub fn with_slideshow_interval(mut self, interval: Option<f32>) -> Self {
        self.state.slideshow_interval = interval;
        self
    }

    #[must_use]
    pub fn with_luts(mut self, luts3d: Vec<super::image::CubeLut3d>) -> Self {
        let has_lut = !luts3d.is_empty();
        self.state.has_lut = has_lut;
        self.state.lut_enabled = has_lut;
        self.state.lut_names = luts3d.iter().map(|l| l.name.clone()).collect();
        self.state.lut_index = 0;
        self.luts3d = luts3d;
        self
    }

    /// Enable RAW + companion stacking for this session when `--stack-raw` is passed.
    #[must_use]
    pub fn with_stack_raw(mut self, force_enable: bool) -> Self {
        if force_enable && self.state.view_mode {
            self.stack_state.enabled = true;
        }
        self
    }

    #[must_use]
    pub fn get_point(&self, name: &str) -> Option<Point<f64>> {
        self.ctx.locations.get(name).copied()
    }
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

    fn from_parts(
        ctx: AppContext,
        state: AppState,
        scan_config: ScanConfig,
        use_raw_thumbnails: bool,
    ) -> Self {
        let active_window = Arc::new(RwLock::new(HashSet::new()));

        // Initialize memory limits early, before any parallel image work
        scanner::init_smart_limits();

        let palette_config = crate::db::PaletteConfig::from_gui_config(&ctx.gui_config);
        let hdr_config = crate::db::HdrConfig::from_gui_config(&ctx.gui_config);
        let histogram_enabled = Arc::new(AtomicBool::new(false));

        // Populated in run() once the swapchain format and device features are known.
        let deep_caps = Arc::new(super::image::DeepColorCaps::default());
        let (tx, rx) = super::image::spawn_image_loader_pool(
            use_raw_thumbnails,
            ctx.content_key,
            palette_config,
            hdr_config,
            Arc::clone(&histogram_enabled),
            Arc::clone(&deep_caps),
        );
        let (histogram_request_tx, histogram_result_rx) =
            super::image::spawn_histogram_pool(palette_config);

        // panel_width is saved in logical points (after font_scale applied)
        let panel_width = ctx.gui_config.panel_width.unwrap_or(450.0);
        // Initialize with configured size so we have a fallback if window size isn't captured
        let initial_window_size =
            Some((ctx.gui_config.width.unwrap_or(1280), ctx.gui_config.height.unwrap_or(720)));

        // Extract values before moving ctx to Arc
        let tile_cache_path = ctx.tile_cache_path.clone();
        let selected_provider = ctx.selected_provider.clone();
        let provider_url = ctx.map_providers.get(&selected_provider).cloned().unwrap_or_default();

        let persisted_stack_raw = ctx.gui_config.stack_raw.unwrap_or(false);
        let initial_stack_enabled = state.view_mode && persisted_stack_raw;
        Self {
            state,
            group_views: HashMap::new(),
            initial_scale_applied: false,
            initial_panel_width_applied: false,
            ctx: Arc::new(ctx),
            scan_config,
            scan_rx: None,
            scan_progress_rx: None,
            scan_progress: (0, 0),
            rename_input: String::new(),
            show_move_input: false,
            move_input: String::new(),
            move_completion_candidates: Vec::new(),
            move_completion_index: 0,
            last_preload_pos: None,
            slideshow_last_advance: None,
            slideshow_manager: None,
            view_mode_sort: None,
            raw_cache: HashMap::new(),
            raw_loading: HashSet::new(),
            scan_batch_rx: None,
            image_preload_tx: tx,
            image_preload_rx: rx,
            render_state: None,
            gpu_cache: HashMap::new(),
            pixel_cache: HashMap::new(),
            gpu_tools: super::gpu_tools::GpuToolsState::default(),
            deep_caps,
            active_window,
            last_window_size: initial_window_size,
            panel_width,
            saved_panel_width: panel_width,
            last_row_height: 0.0,
            current_dir: None,
            show_dir_picker: false,
            dir_list: Vec::new(),
            dir_list_mtime: Vec::new(),
            dir_picker_selection: 0,
            dir_picker_scroll_to_selection: false,
            subdirs: Vec::new(),
            dir_selection_idx: None,
            dir_scroll_to_selection: false,
            completion_candidates: Vec::new(),
            completion_index: 0,
            histogram_mode: 0,
            histogram_channel: 0,
            histogram_enabled,
            show_exif: false,
            cached_histogram: HashMap::new(),
            blur_textures: HashMap::new(),
            last_image_placement: None,
            histogram_request_tx,
            histogram_result_rx,
            histogram_pending: HashSet::new(),
            cached_exif: None,
            search_input: String::new(),
            search_focus_requested: false,
            rename_focus_requested: false,
            move_focus_requested: false,
            exif_search_cache: HashMap::new(),
            group_y_offsets: Vec::new(),
            total_content_height: 0.0,
            cache_dirty: true,
            watcher: None,
            fs_event_rx: None,
            egui_ctx: None,
            subdirs_cache: Vec::new(),
            parent_cache: None,
            fs_mod_files: HashSet::new(),
            fs_mod_dirs: HashSet::new(),
            fs_rem_files: HashSet::new(),
            fs_rem_dirs: HashSet::new(),
            last_fs_refresh: Instant::now(),
            gps_map: GpsMapState::new(tile_cache_path, selected_provider, provider_url),
            enrichment_rx: None,
            file_index: HashMap::new(),
            failed_images: HashMap::new(),
            animation_cache: HashMap::new(),
            last_failed_images_len: 0,
            search_filename_input: String::new(),
            search_exif_input: String::new(),
            search_or_mode: false,
            search_index: crate::search_index::SearchIndex::new(),
            search_index_dirty: true,
            transient_retry_counts: HashMap::new(),
            db_tx: None,
            dir_scan_rx: None,
            dir_total_count: None,
            pending_selection_restore: None,
            fullscreen_applied: None,
            fullscreen_sent_at: None,
            luts3d: Vec::new(),
            lut_gpu_resources: Vec::new(),
            similar_filter: None,
            stack_state: super::stacking::StackState {
                enabled: initial_stack_enabled,
                ..super::stacking::StackState::default()
            },
            stack_raw_persisted: persisted_stack_raw,
            timeline: super::timeline::TimelineState::default(),
            compare: super::compare::CompareState::default(),
            forensics: super::forensics::ForensicsState::new(),
            shadow_enhance: super::shadow_enhance::ShadowEnhanceState::new(),
            batch_rename: super::batch_rename::BatchRenameState::new(),
            last_hud_rect: None,
        }
    }

    /// Create a new GuiApp for duplicate detection mode
    #[must_use]
    pub fn new(
        ctx: AppContext,
        scan_config: ScanConfig,
        show_relative_times: bool,
        use_trash: bool,
        ext_priorities: HashMap<String, usize>,
        use_raw_thumbnails: bool,
    ) -> Self {
        let mut state = AppState::new(
            Vec::new(),
            Vec::new(),
            show_relative_times,
            use_trash,
            scan_config.group_by.clone(),
            ext_priorities,
        )
        .with_group_sort(scan_config.group_sort, scan_config.identical_first);
        state.is_loading = true;

        eprintln!(
            "[DEBUG-CONFIG] new() - config values: width={:?}, height={:?}, panel_width={:?}",
            ctx.gui_config.width, ctx.gui_config.height, ctx.gui_config.panel_width
        );

        Self::from_parts(ctx, state, scan_config, use_raw_thumbnails)
    }

    /// Create a new GuiApp for view mode (image browser without duplicate detection)
    pub fn new_view_mode(
        paths: Vec<String>,
        sort_order: String,
        show_relative_times: bool,
        use_trash: bool,
        use_raw_thumbnails: bool,
        view_flatten: bool,
    ) -> anyhow::Result<Self> {
        let mut state = AppState::new(
            Vec::new(),
            Vec::new(),
            show_relative_times,
            use_trash,
            sort_order.clone(),
            HashMap::new(),
        );
        state.view_mode = true;
        state.view_mode_flatten = view_flatten;

        // Canonicalize all input paths to ensure absolute paths throughout
        let canonical_paths: Vec<String> = paths
            .iter()
            .filter_map(|p| {
                let path = std::path::Path::new(p);
                path.canonicalize().ok().map(|c| c.to_string_lossy().to_string())
            })
            .collect();

        // Determine initial directory from paths (use canonicalized paths)
        // In flatten mode, current_dir is None since we are viewing a recursive list
        let current_dir = if view_flatten {
            None
        } else {
            canonical_paths.first().map(std::path::PathBuf::from).and_then(|p| {
                if p.is_dir() { Some(p) } else { p.parent().map(std::path::Path::to_path_buf) }
            })
        };

        let paths_for_flatten = canonical_paths.clone();
        let scan_config = ScanConfig {
            paths: canonical_paths,
            rehash: false,
            similarity: 0,
            group_by: sort_order.clone(),
            group_sort: GroupSortOrder::default(),
            identical_first: true,
            extensions: Vec::new(),
            ignore_same_stem: false,
            calc_pixel_hash: false,
        };

        let ctx = crate::db::AppContext::new()?;
        let mut app = Self::from_parts(ctx, state, scan_config, use_raw_thumbnails);

        // Start database writer for view mode
        let (db_tx_send, db_rx) = unbounded::<crate::db::DbUpdate>();
        let _db_handle = app.ctx.start_db_writer(db_rx);
        app.db_tx = Some(db_tx_send);

        // Background directory scanning with batch database lookups
        // In flatten mode, use recursive scanning instead of single-directory scan
        let (subdirs, dir_total_count, dir_scan_rx, scan_progress_rx) = if view_flatten {
            let (progress_tx, progress_rx) = unbounded::<(usize, usize)>();
            let (batch_tx, batch_rx) = unbounded::<Vec<FileMetadata>>();
            let count = scanner::spawn_background_flatten_scan(
                &paths_for_flatten,
                sort_order.clone(),
                &app.ctx,
                batch_tx,
                Some(progress_tx),
            );
            (Vec::new(), Some(count), Some(batch_rx), Some(progress_rx))
        } else if let Some(ref dir) = current_dir {
            let (batch_tx, batch_rx) = unbounded::<Vec<FileMetadata>>();
            let (subdirs, count) = scanner::spawn_background_dir_scan(
                dir.clone(),
                sort_order.clone(),
                &app.ctx,
                batch_tx,
            );
            (subdirs, Some(count), Some(batch_rx), None)
        } else {
            (Vec::new(), None, None, None)
        };

        app.subdirs_cache = subdirs
            .iter()
            .map(|dir| Self::create_dir_cache_entry(dir, show_relative_times))
            .collect();
        app.parent_cache = if view_flatten {
            None
        } else {
            current_dir
                .as_deref()
                .and_then(std::path::Path::parent)
                .map(|p| Self::create_dir_cache_entry(p, show_relative_times))
        };

        // Set up empty initial state - files will stream in from background
        app.state.groups = vec![Vec::new()];
        app.state.group_infos = vec![GroupInfo { max_dist: 0, status: GroupStatus::None }];
        app.state.is_loading = dir_total_count.is_some_and(|c| c > 0);
        app.gps_map.sort_by_exif_timestamp =
            sort_order == "exif-date" || sort_order == "exif-date-desc";
        app.view_mode_sort = Some(sort_order);
        app.current_dir = current_dir;
        app.subdirs = subdirs;
        app.dir_scan_rx = dir_scan_rx;
        app.dir_total_count = dir_total_count;
        app.scan_progress_rx = scan_progress_rx;

        Ok(app)
    }

    #[must_use]
    pub fn with_move_target(mut self, target: Option<std::path::PathBuf>) -> Self {
        self.state.move_target = target;
        self
    }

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
    pub(super) fn set_status(&mut self, msg: String, is_error: bool) {
        self.state.set_status(msg, is_error);
    }

    #[inline]
    fn enqueue_image_load(&mut self, path: &std::path::Path, g_idx: usize, f_idx: usize) -> bool {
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

    fn clear_retry_state_for_path(&mut self, path: &std::path::Path) {
        self.failed_images.remove(path);
        self.raw_loading.remove(path);
        self.transient_retry_counts.remove(path);
        self.histogram_pending.remove(path);
        self.exif_search_cache.remove(path);
        if self.cached_exif.as_ref().is_some_and(|(p, _)| p == path) {
            self.cached_exif = None;
        }
    }

    fn poll_pending_retries_at<F>(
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

    fn poll_pending_retries(&mut self, ctx: &egui::Context) {
        let (triggered_reload, next_wakeup) = self
            .poll_pending_retries_at(Instant::now(), |path| std::fs::File::open(path).map(|_| ()));
        if triggered_reload {
            ctx.request_repaint();
        }
        if let Some(delay) = next_wakeup {
            ctx.request_repaint_after(delay);
        }
    }

    /// Helper to batch-process files and add them to the GPS map if they have coordinates.
    fn ingest_gps_markers(&mut self, files: &[FileMetadata]) {
        for file in files {
            if let Some(pos) = file.gps_pos {
                self.gps_map.add_marker(file.path.clone(), pos.y(), pos.x(), file.exif_timestamp);
            }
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

    /// Get GPS coordinates for a file, using cache for O(1) access.
    /// Returns cached result if available, otherwise reads EXIF.
    /// Uses file_index for O(1) in-memory update when reading from EXIF.
    pub(super) fn get_gps_coords(
        &mut self,
        path: &std::path::Path,
        content_hash: &[u8; 32],
        unique_file_id: Option<u128>,
    ) -> Option<(f64, f64)> {
        // Fast path: query the database using the content hash (only works if content_hash is non-zero)
        if *content_hash != [0u8; 32]
            && let Ok(Some(features)) = self.ctx.get_features(content_hash)
            && let Some(coords) = features.gps_pos()
        {
            // coords is geo::Point<f64>, y() = lat, x() = lon
            let lat = coords.y();
            let lon = coords.x();
            self.gps_map.add_marker(path.to_path_buf(), lat, lon, None);
            return Some((lat, lon));
        }

        // Slow fallback: Read EXIF directly from disk
        if let Some(exif) = crate::exif_extract::read_exif_data(path, None)
            && let Some((lat, lon)) = crate::exif_extract::extract_gps_lat_lon(&exif)
        {
            let exif_ts = crate::exif_extract::get_exif_timestamp(&exif);
            self.gps_map.add_marker(path.to_path_buf(), lat, lon, exif_ts);

            // O(1) update via file_index if unique_file_id provided
            if let Some(uid) = unique_file_id
                && let Some(&file_idx) = self.file_index.get(&uid)
                && let Some(group) = self.state.groups.first_mut()
                && let Some(file) = group.get_mut(file_idx)
            {
                file.gps_pos = Some(geo::Point::new(lon, lat));
            }

            return Some((lat, lon));
        }

        None
    }

    /// Get distance and bearing string from current image to selected location
    /// Returns None if no GPS data or no location selected
    /// Format: "image to home: 1919.99 km @ 88° E" or "home to image: 1919.99 km @ 279° W"
    pub(super) fn get_distance_to_location(&mut self) -> Option<String> {
        // Get current file's content_hash and unique_file_id
        let current_path = self.state.get_current_image_path()?.clone();
        let current_file = self
            .state
            .groups
            .get(self.state.current_group_idx)?
            .get(self.state.current_file_idx)?;
        let content_hash = current_file.content_hash;
        let unique_file_id = current_file.unique_file_id;

        // Get GPS coords for current file
        let (img_lat, img_lon) =
            self.get_gps_coords(&current_path, &content_hash, Some(unique_file_id))?;

        // Get selected location from config
        let (loc_name, loc_point) = self.gps_map.selected_location.as_ref()?;
        let loc_lat = loc_point.y();
        let loc_lon = loc_point.x();

        // Calculate distance and bearing based on direction toggle
        let (distance, bearing) = if self.gps_map.direction_to_image {
            // Location to image
            position::distance_and_bearing((loc_lat, loc_lon), (img_lat, img_lon))
        } else {
            // Image to location
            position::distance_and_bearing((img_lat, img_lon), (loc_lat, loc_lon))
        };

        // Format the result
        let dist_str = super::gps_map::format_distance(distance);
        let bearing_str = super::gps_map::format_bearing(bearing);
        let direction_str = if self.gps_map.direction_to_image {
            format!("{} to image", loc_name)
        } else {
            format!("image to {}", loc_name)
        };

        Some(format!("{}: {} @ {}", direction_str, dist_str, bearing_str))
    }

    /// Toggle the direction of distance/bearing display
    pub(super) fn toggle_distance_direction(&mut self) {
        self.gps_map.direction_to_image = !self.gps_map.direction_to_image;
    }

    // 1. Helper to build cache entry (does the stat() call ONCE)
    fn create_dir_cache_entry(path: &std::path::Path, show_relative: bool) -> DirCacheEntry {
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
    fn setup_watcher(&mut self) {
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
    pub(super) fn change_directory(&mut self, new_dir: std::path::PathBuf) {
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

    pub(super) fn refresh_dir_cache(&mut self, rescan_fs: bool) {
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

    fn clear_failed_under(&mut self, path: &std::path::Path) -> bool {
        let before = self.failed_images.len();
        self.failed_images.retain(|p, _| !p.starts_with(path));
        self.raw_loading.retain(|p| !p.starts_with(path));
        self.transient_retry_counts.retain(|p, _| !p.starts_with(path));
        self.failed_images.len() != before
    }

    fn migrate_renamed_path(&mut self, old_path: &std::path::Path, new_path: &std::path::Path) {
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
        self.shadow_enhance.rename_path(old_path, new_path);
        self.batch_rename.migrate_path(old_path, new_path);
        self.clear_retry_state_for_path(old_path);
    }

    fn invalidate_image_cache(&mut self, path: &std::path::Path) {
        self.raw_cache.remove(path);
        self.gpu_cache.remove(path);
        self.pixel_cache.remove(path);
        self.forensics.remove_path(path);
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

    fn check_fs_events(&mut self, ctx: &egui::Context) {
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

    pub(super) fn update_view_state<F>(&mut self, f: F)
    where
        F: FnOnce(&mut GroupViewState),
    {
        let idx = self.state.current_group_idx;
        let entry = self.group_views.entry(idx).or_default();
        f(entry);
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
            // Original behavior: preload within the single group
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

        // Update shared active window
        if let Ok(mut w) = self.active_window.write() {
            w.clone_from(&active_window_paths);
        }

        for (path, is_current, g_idx, f_idx) in &paths_to_preload {
            if *is_current {
                // Load EVERYTHING via the pool, not just RAW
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
    fn is_cached(&self, path: &std::path::Path) -> bool {
        self.raw_cache.contains_key(path) || self.gpu_cache.contains_key(path)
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
    pub(super) fn open_dir_picker(&mut self) {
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
    pub(super) fn go_up_directory(&mut self) {
        if let Some(parent) =
            self.current_dir.as_deref().and_then(std::path::Path::parent).map(PathBuf::from)
        {
            self.change_directory(parent);
        }
    }

    pub fn run(self) -> Result<(), eframe::Error> {
        // Config stores physical pixels (screen_rect * ppp after font_scale applied)
        // with_inner_size is called BEFORE font_scale, when ppp=1.0
        // So physical pixels = logical points at that moment
        let width = self.ctx.gui_config.width.unwrap_or(1280) as f32;
        let height = self.ctx.gui_config.height.unwrap_or(720) as f32;

        // eprintln!("[DEBUG-RUN] Setting window size to {}x{} (physical pixels = logical points at ppp=1)", width, height);

        let is_windows = cfg!(target_os = "windows");

        // Ask for 16-bit normalized textures when the adapter offers them. They
        // back the Rgba16Unorm path used for images with real transparency,
        // which Rgb10a2Unorm's 2-bit alpha cannot represent. Absent support is
        // handled at decode time by falling back to the dithered 8-bit path.
        let mut wgpu_options = egui_wgpu::WgpuConfiguration::default();
        if let egui_wgpu::WgpuSetup::CreateNew(ref mut setup) = wgpu_options.wgpu_setup {
            let base = setup.device_descriptor.clone();
            setup.device_descriptor = Arc::new(move |adapter: &wgpu::Adapter| {
                let mut desc = base(adapter);
                if adapter.features().contains(wgpu::Features::TEXTURE_FORMAT_16BIT_NORM) {
                    desc.required_features |= wgpu::Features::TEXTURE_FORMAT_16BIT_NORM;
                }
                desc
            });
        }

        let options = eframe::NativeOptions {
            renderer: eframe::Renderer::Wgpu,
            wgpu_options,
            viewport: egui::ViewportBuilder::default()
                .with_inner_size([width, height])
                .with_decorations(is_windows)
                .with_resizable(true),
            ..Default::default()
        };

        eframe::run_native(
            "phdupes",
            options,
            Box::new(move |cc| {
                // `self` is moved into this FnOnce; rebind so the wgpu setup below
                // can mutate it before it becomes the boxed App.
                let mut app = self;

                egui_extras::install_image_loaders(&cc.egui_ctx);

                let mut fonts = egui::FontDefinitions::default();

                // Orthography preference, e.g. font_orthography = "j,sc" in the config.
                let orth_owned: Vec<String> = app
                    .ctx
                    .gui_config
                    .font_orthography
                    .as_deref()
                    .map(|s| s.split(',').map(|t| t.trim().to_ascii_lowercase()).collect())
                    .unwrap_or_default();
                let orthography: Vec<&str> = if orth_owned.is_empty() {
                    super::fonts::DEFAULT_ORTHOGRAPHY.to_vec()
                } else {
                    orth_owned.iter().map(String::as_str).collect()
                };

                #[cfg(feature = "embed-fonts")]
                {
                    const SARASA_TTC: &[u8] =
                        include_bytes!("../../assets/fonts/Sarasa-Regular.ttc");
                    eprintln!("[INFO] Compiling with embedded Sarasa fonts.");
                    super::fonts::install_font_file(
                        &mut fonts,
                        "sarasa-embedded",
                        SARASA_TTC,
                        &orthography,
                    );
                }

                // User-specified fonts win over the embedded one (installed later => inserted in front).
                for (role, cfg_path) in [
                    (super::fonts::FontRole::Proportional, app.ctx.gui_config.font_ui.as_deref()),
                    (
                        super::fonts::FontRole::Monospace,
                        app.ctx.gui_config.font_monospace.as_deref(),
                    ),
                ] {
                    if let Some(path) = cfg_path
                        && let Some(data) = super::fonts::load_font_data(std::path::Path::new(path))
                    {
                        super::fonts::install_role(&mut fonts, path, data, role, &orthography);
                    }
                }

                cc.egui_ctx.set_fonts(fonts);

                // --- 10-bit image path ---
                // Only worth taking when the swapchain can actually carry 10 bits.
                // On an 8-bit surface the GPU would truncate our 10-bit texture with
                // no dither, which is worse than the dithered CPU path in hdr.rs.
                if let Some(rs) = cc.wgpu_render_state.as_ref() {
                    // Initialize walkers vector tile renderer with egui-wgpu
                    walkers::install_renderer(Some(rs));

                    eprintln!("[GPU] target_format={:?}", rs.target_format);
                    let rgba16 = super::image::init_gpu_image_pipeline(rs);
                    app.render_state = Some(rs.clone()); // MUST be set unconditionally

                    if rs.target_format == wgpu::TextureFormat::Rgb10a2Unorm {
                        app.deep_caps.enabled.store(true, Ordering::Relaxed);
                        app.deep_caps.rgba16.store(rgba16, Ordering::Relaxed);
                        eprintln!("[GPU] deep-colour image path enabled (Rgba16Unorm: {})", rgba16);
                        if !rgba16 {
                            eprintln!(
                                "[GPU] no TEXTURE_FORMAT_16BIT_NORM; transparent 16-bit images \
                                 will use the dithered 8-bit path"
                            );
                        }
                    } else {
                        eprintln!("[GPU] Standard surface ({:?})", rs.target_format);
                    }

                    let effect_choice = app.state.slideshow_effect.clone();
                    app.slideshow_manager = Some(super::slideshow::SlideshowManager::new(
                        &rs.device,
                        rs.target_format,
                        effect_choice,
                    ));

                    // Upload all valid 3D LUTs into GPU memory
                    app.lut_gpu_resources = app
                        .luts3d
                        .iter()
                        .filter_map(|lut| {
                            let res = super::image::upload_lut_to_gpu(rs, lut);
                            if res.is_some() {
                                eprintln!(
                                    "[GPU] Uploaded 3D LUT [{}] (size: {}x{}x{}) to VRAM",
                                    lut.name, lut.size, lut.size, lut.size
                                );
                            } else {
                                eprintln!("[GPU] Failed to upload 3D LUT [{}] to VRAM", lut.name);
                            }
                            res
                        })
                        .collect();

                    // Rebuild lut_names from successfully uploaded resources to stay 1:1 in sync
                    app.state.lut_names =
                        app.lut_gpu_resources.iter().map(|r| r.name.clone()).collect();
                    app.state.has_lut = !app.state.lut_names.is_empty();
                    app.state.lut_enabled = app.state.has_lut;
                    app.state.lut_index = 0;

                    // Free CPU memory after GPU upload
                    app.luts3d.clear();
                }

                Ok(Box::new(app))
            }),
        )
    }
}

impl Drop for GuiApp {
    fn drop(&mut self) {
        // Save window size and panel width to config
        let mut gui_config = self.ctx.gui_config.clone();

        if let Some((w, h)) = self.last_window_size {
            gui_config.width = Some(w);
            gui_config.height = Some(h);
        }

        // panel_width is in current logical points (after font_scale)
        // Save it directly - we'll scale when loading
        gui_config.panel_width = Some(self.panel_width);
        gui_config.stack_raw = Some(self.stack_raw_persisted);

        eprintln!(
            "[DEBUG-EXIT] Calling save_gui_config with width={:?}, height={:?}, panel_width={:?}",
            gui_config.width, gui_config.height, gui_config.panel_width
        );

        if let Err(e) = self.ctx.save_gui_config(&gui_config) {
            eprintln!("Error saving config: {}", e);
        } else {
            eprintln!("[DEBUG-EXIT] save_gui_config succeeded");
        }
    }
}

impl GuiApp {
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

    fn poll_image_preload_results(&mut self, ctx: &egui::Context) {
        self.forensics.poll_results(ctx);
        if let Some(outcome) = self.shadow_enhance.poll_results(ctx) {
            self.set_status(outcome.message, outcome.is_error);
        }

        // Receive finished histogram/palette work. These are the overlay's
        // cache misses, computed on the histogram pool instead of inline in
        // render_histogram, which used to mean a full RAW decode in the paint
        // pass. A None result leaves the path in histogram_pending so it is
        // not re-queued every frame.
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
                            super::image::update_file_metadata(
                                self,
                                &path,
                                g_idx,
                                f_idx,
                                super::image::LoadedFileMeta {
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
                                    super::image::upload_gpu_image_8bit(rs, &color_image)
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
                                    Arc::new(super::gpu_tools::DecodedPixelBuffer::Srgb8(
                                        color_image.clone(),
                                    )),
                                )
                                .is_some()
                            {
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
                            super::image::update_file_metadata(
                                self,
                                &path,
                                g_idx,
                                f_idx,
                                super::image::LoadedFileMeta {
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
                                super::image::upload_gpu_image(rs, &pixels, width, height)
                            });

                            match uploaded {
                                Some(gpu) => {
                                    self.gpu_cache.insert(path.clone(), gpu);
                                    if self
                                        .pixel_cache
                                        .insert(
                                            path.clone(),
                                            Arc::new(super::gpu_tools::DecodedPixelBuffer::Deep {
                                                width,
                                                height,
                                                pixels,
                                            }),
                                        )
                                        .is_some()
                                    {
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
                            super::image::update_file_metadata(
                                self,
                                &path,
                                g_idx,
                                f_idx,
                                super::image::LoadedFileMeta {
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
                                super::image::AnimationState {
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

    fn poll_dir_scan_results(&mut self, ctx: &egui::Context) {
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

    fn poll_enrichment_results(&mut self) {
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
                            // Fallback only if strictly necessary (e.g. legacy logic)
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

    fn handle_refresh_intent(&mut self) {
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
            self.state.is_loading = count > 0;
            self.cache_dirty = true;
            self.last_preload_pos = None;
        } else {
            // Duplicate mode: trigger full rescan
            self.state.marked_for_deletion.clear();
            self.batch_rename.clear_tags();
            self.batch_rename.clear_preview_cache();
            self.state.is_loading = true;
        }
    }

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
    pub(super) fn enter_similar_filter(&mut self) {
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

        let threshold = self.scan_config.similarity.min(super::similar::SIMILAR_THRESHOLD_MAX);
        self.start_similar_filter_with_backup(anchor, backup_files, threshold);
    }

    /// Re-pivot an active Find Similar filter onto the currently selected match.
    pub(super) fn repivot_similar_filter(&mut self) {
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
            let t = self.scan_config.similarity.min(super::similar::SIMILAR_THRESHOLD_MAX);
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

        let mut filter = super::similar::SimilarFilterState {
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
    pub(super) fn exit_similar_filter(&mut self) {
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

    fn poll_similar_hashing_results(&mut self, ctx: &egui::Context) {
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
                                            && super::similar::min_dihedral_distance(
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

    /// Collapse RAW + companion pairs after a view-mode scan finishes.
    fn apply_stacking_after_scan(&mut self) {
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
    pub(super) fn toggle_raw_stacking(&mut self) {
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
    pub(super) fn cycle_current_stack_member(&mut self) {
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
    pub(super) fn toggle_mark_current(&mut self) {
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
    pub(super) fn perform_stack_delete_immediate(&mut self) {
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
    pub(super) fn perform_stack_move_current(&mut self) {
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

        let results = crate::fileops::move_files_into(&dest, &paths);
        let mut moved = HashSet::new();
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
                    moved.insert(res.source);
                },
                Err(e) => {
                    errors.push(format!("• {:?}: {e}", res.source.file_name().unwrap_or_default()));
                },
            }
        }

        self.state.show_move_confirmation = false;

        if !moved.is_empty() {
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
    pub(super) fn sync_stack_after_removals(&mut self, removed: &HashSet<PathBuf>) {
        if removed.is_empty() {
            return;
        }
        if let Some(ref mut filter) = self.similar_filter {
            filter.sync_removed_paths(removed);
        }
        self.compare.sync_removed_paths(removed);
        self.batch_rename.remove_paths(removed);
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
    pub(super) fn perform_stack_rename(&mut self, new_stem: &str) {
        let Some(rename_state) = self.state.renaming.take() else {
            return;
        };
        let Some(stack) = self.stack_state.stack_for_path(&rename_state.original_path).cloned()
        else {
            self.state.renaming = Some(rename_state);
            self.state.handle_input(InputIntent::SubmitRename(new_stem.to_string()));
            return;
        };

        let planned = match super::stacking::plan_stack_rename(&stack, new_stem) {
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
    pub(super) fn assign_rename_tag_path(&mut self, path: &std::path::Path, tag: u8) {
        let paths: Vec<PathBuf> = self
            .stack_state
            .stack_for_path(path)
            .map_or_else(|| vec![path.to_path_buf()], |s| s.all_paths());
        self.batch_rename.assign_tag_paths(&paths, tag);
    }

    /// Toggle rename category tag `1..=5` on the currently selected file or stack.
    pub(super) fn toggle_rename_tag_current(&mut self, tag: u8) {
        if let Some(cur_path) = self.state.get_current_image_path().cloned() {
            self.toggle_rename_tag_path(&cur_path, tag);
        }
    }

    /// Clear any rename category tag on `path` (or all members of its RAW stack).
    pub(super) fn clear_rename_tag_path(&mut self, path: &std::path::Path) {
        let paths: Vec<PathBuf> = self
            .stack_state
            .stack_for_path(path)
            .map_or_else(|| vec![path.to_path_buf()], |s| s.all_paths());
        if self.batch_rename.clear_tag_paths(&paths) {
            self.set_status("Cleared rename tag.".to_string(), false);
        }
    }

    /// Clear any rename category tag on the currently selected file or stack.
    pub(super) fn clear_rename_tag_current(&mut self) {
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
    pub(super) fn perform_batch_rename(&mut self, plan: &super::batch_rename::BatchRenamePlan) {
        let marked_bucket_sources: HashSet<PathBuf> = plan
            .items
            .iter()
            .filter(|it| {
                it.bucket == super::batch_rename::RenameBucket::Marked && it.old_path != it.new_path
            })
            .map(|it| it.old_path.clone())
            .collect();
        let separator_used = self.batch_rename.rules.separator.clone();

        let completed = match super::batch_rename::execute_batch_rename(plan) {
            Ok(done) => done,
            Err(msg) => {
                let entries: Vec<super::batch_rename::RenameOutcomeEntry> = plan
                    .items
                    .iter()
                    .filter(|it| it.old_path != it.new_path)
                    .map(|it| super::batch_rename::RenameOutcomeEntry {
                        old_path: it.old_path.clone(),
                        new_path: it.new_path.clone(),
                        error: Some(msg.clone()),
                    })
                    .collect();
                self.batch_rename.last_report = Some(super::batch_rename::LastRenameReport {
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

        let entries: Vec<super::batch_rename::RenameOutcomeEntry> = completed
            .iter()
            .map(|(old_p, new_p)| super::batch_rename::RenameOutcomeEntry {
                old_path: old_p.clone(),
                new_path: new_p.clone(),
                error: None,
            })
            .collect();
        let count = completed.len();
        self.batch_rename.last_report = Some(super::batch_rename::LastRenameReport {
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
    pub(super) fn perform_undo_batch_rename(&mut self) {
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

        let outcome = super::batch_rename::execute_undo_best_effort(&pairs);
        self.apply_completed_renames(&outcome.restored, "BATCH-UNDO");
        self.batch_rename.invalidate_dir_cache();

        let restored_count = outcome.restored.len();
        let failed_count = outcome.failed.len();

        let mut entries: Vec<super::batch_rename::RenameOutcomeEntry> =
            Vec::with_capacity(restored_count.saturating_add(failed_count));
        for (cur, orig) in &outcome.restored {
            entries.push(super::batch_rename::RenameOutcomeEntry {
                old_path: cur.clone(),
                new_path: orig.clone(),
                error: None,
            });
        }
        for (cur, orig, err) in &outcome.failed {
            eprintln!("[BATCH-UNDO] FAIL {} -> {}: {err}", cur.display(), orig.display());
            entries.push(super::batch_rename::RenameOutcomeEntry {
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

        self.batch_rename.last_report = Some(super::batch_rename::LastRenameReport {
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
    pub(super) fn perform_autofix_zeropad(
        &mut self,
        pad_plan: &super::batch_rename::AutoFixPadPlan,
    ) {
        let completed = match super::batch_rename::execute_autofix_zeropad(pad_plan) {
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
        let entries: Vec<super::batch_rename::RenameOutcomeEntry> = completed
            .iter()
            .map(|(old_p, new_p)| super::batch_rename::RenameOutcomeEntry {
                old_path: old_p.clone(),
                new_path: new_p.clone(),
                error: None,
            })
            .collect();

        self.batch_rename.last_report = Some(super::batch_rename::LastRenameReport {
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
    pub(super) fn apply_bulk_tag(
        &mut self,
        matched_paths: &[PathBuf],
        target: super::batch_rename::BulkTagTarget,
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
            super::batch_rename::BulkTagTarget::Tag(tag) => {
                for p in &expanded {
                    self.batch_rename.assign_tag_paths(std::slice::from_ref(p), tag);
                }
                self.set_status(format!("Bulk tagged {count} file(s) with [{tag}]."), false);
            },
            super::batch_rename::BulkTagTarget::ClearTags => {
                self.batch_rename.clear_tag_paths(&expanded);
                self.set_status(format!("Cleared tags on {count} file(s)."), false);
            },
            super::batch_rename::BulkTagTarget::SpaceMark => {
                for p in expanded {
                    self.state.marked_for_deletion.insert(p);
                }
                self.set_status(format!("Marked {count} file(s) with [M]."), false);
            },
        }
        self.batch_rename.bulk_tag.open = false;
    }

    /// Jump to the next (`forward = true`) or previous (`forward = false`) sort-aware section
    /// in view / view-flatten mode (`Tab` / `Shift+Tab`).
    pub(super) fn jump_section(&mut self, forward: bool) {
        if !self.state.view_mode || self.state.is_loading {
            return;
        }
        let Some(files) = self.state.groups.first() else {
            return;
        };
        if files.is_empty() {
            return;
        }

        let sort_order = self.view_mode_sort.as_deref().unwrap_or(self.state.group_by.as_str());
        let ctx = super::timeline::SectionJumpContext {
            sort_order,
            similar_distances: self.similar_filter.as_ref().map(|f| &f.distances),
            similar_anchor: self.similar_filter.as_ref().map(|f| f.anchor_path.as_path()),
        };

        if let Some(target) =
            super::timeline::find_section_jump(files, self.state.current_file_idx, forward, &ctx)
        {
            let total = files.len();
            self.dir_selection_idx = None;
            self.state.current_group_idx = 0;
            self.state.current_file_idx = target.index;
            self.state.manual_rotation = 0;
            self.state.selection_changed = true;
            self.last_preload_pos = None;
            self.set_status(
                format!(
                    "{} [{}/{}] ({}/{total})",
                    target.label,
                    target.section_num,
                    target.total_sections,
                    target.index.saturating_add(1),
                ),
                false,
            );
        } else {
            self.set_status("Single section only.".to_string(), false);
        }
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

    /// Lazily upload an 8-bit decoded image from `pixel_cache` into `gpu_cache` if needed.
    pub(super) fn ensure_gpu_uploaded(&mut self, path: &Path) -> bool {
        if self.gpu_cache.contains_key(path) {
            return true;
        }
        if let Some(rs) = self.render_state.as_ref()
            && let Some(buf) = self.pixel_cache.get(path)
            && let super::gpu_tools::DecodedPixelBuffer::Srgb8(color_img) = buf.as_ref()
            && let Some(gpu) = super::image::upload_gpu_image_8bit(rs, color_img)
        {
            self.gpu_cache.insert(path.to_path_buf(), gpu);
            return true;
        }
        false
    }

    /// Pin or unpin the currently selected image as Compare Reference `[A]` (`1` key).
    pub(super) fn pin_compare_a_current(&mut self) {
        let Some(path) = self.state.get_current_image_path().cloned() else {
            return;
        };
        let name = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
        match self.compare.toggle_pin_a(&path) {
            super::compare::PinAction::Pinned => {
                self.last_preload_pos = None;
                self.set_status(format!("Pinned [A]: {name}  ([2] toggle A↔B)"), false);
            },
            super::compare::PinAction::Unpinned => {
                self.set_status(format!("Unpinned [A]: {name}"), false);
            },
        }
    }

    /// Pin a specific path as Compare Reference `[A]` (used by sidebar context menu).
    pub(super) fn pin_compare_a_path(&mut self, path: &Path) {
        let name = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
        if self.compare.is_pinned_a(path) {
            self.compare.clear_pin_a();
            self.set_status(format!("Unpinned [A]: {name}"), false);
        } else {
            self.compare.set_pin_a(path);
            self.last_preload_pos = None;
            self.set_status(format!("Pinned [A]: {name}  ([2] toggle A↔B)"), false);
        }
    }

    /// Jump selection between Compare Reference `[A]` and partner `B` (or previous image) (`2` key),
    /// keeping zoom and pan synchronized even across different duplicate groups.
    pub(super) fn toggle_compare_ab(&mut self) {
        let current = self.state.get_current_image_path().cloned();
        let Some(target) =
            self.compare.toggle_target_for(current.as_deref()).map(Path::to_path_buf)
        else {
            self.set_status(
                "No compare image yet — view another image or press [1] to pin [A].".to_string(),
                false,
            );
            return;
        };

        let old_group = self.state.current_group_idx;
        let old_view = *self.group_views.get(&old_group).unwrap_or(&GroupViewState::default());

        if let Some((target_g, target_f)) = self.find_file_location(&target) {
            if target_g != old_group {
                self.group_views.insert(target_g, old_view);
            }
            self.state.current_group_idx = target_g;
            self.state.current_file_idx = target_f;
            self.dir_selection_idx = None;
            self.state.selection_changed = true;
            if self.gps_map.visible {
                self.gps_map.center_on_path(&target);
            }
            return;
        }

        // Handle jumping to a non-active member of a collapsed RAW+companion stack.
        if self.stack_state.enabled
            && let Some((stack_key, stack)) = self.stack_state.stack_for_path_mut(&target)
            && let Some(member_idx) = stack.members.iter().position(|m| m.path == target)
        {
            let key_owned = stack_key.clone();
            stack.active_idx = member_idx;
            let Some(new_active) = stack.active().cloned() else {
                return;
            };
            let stack_paths: HashSet<PathBuf> = stack.all_paths().into_iter().collect();
            self.stack_state.active_overrides.insert(key_owned, new_active.path.clone());

            if let Some(group) = self.state.groups.first_mut()
                && let Some(f_idx) = group.iter().position(|f| stack_paths.contains(&f.path))
                && let Some(slot) = group.get_mut(f_idx)
            {
                let old_id = slot.unique_file_id;
                let new_id = new_active.unique_file_id;
                *slot = new_active;
                self.file_index.remove(&old_id);
                self.file_index.insert(new_id, f_idx);
                self.state.current_group_idx = 0;
                self.state.current_file_idx = f_idx;
                self.dir_selection_idx = None;
                self.state.selection_changed = true;
                self.last_preload_pos = None;
                if self.gps_map.visible {
                    self.gps_map.center_on_path(&target);
                }
                return;
            }
        }

        self.set_status("Compare target is not in the current file list.".to_string(), true);
    }

    /// Cycle GPU difference highlight mode (`Ctrl+2`).
    pub(super) fn cycle_diff_mode(&mut self) {
        let current = self.state.get_current_image_path().cloned();
        let next = self.compare.cycle_mode(current.as_deref(), Instant::now());
        self.set_status(format!("Diff Mode: {}", next.full_name()), false);
    }

    /// Toggle the Timeline / Date Scrubber bar (`7` key in view mode).
    pub(super) fn toggle_timeline(&mut self) {
        if !self.state.view_mode {
            return;
        }
        let sort_order = self.view_mode_sort.as_deref().unwrap_or(self.state.group_by.as_str());
        let file_count = self.state.groups.first().map_or(0, Vec::len);
        let currently_visible = self.timeline.is_visible(
            self.state.view_mode,
            self.state.view_mode_flatten,
            self.state.is_fullscreen,
            self.state.is_loading,
            sort_order,
            file_count,
        );
        let now_on = self.timeline.toggle(currently_visible);
        self.set_status(
            if now_on {
                "Timeline Scrubber: ON".to_string()
            } else {
                "Timeline Scrubber: OFF".to_string()
            },
            false,
        );
    }

    fn render_timeline_panel(&mut self, ui: &mut egui::Ui) {
        let sort_order =
            self.view_mode_sort.as_deref().unwrap_or(self.state.group_by.as_str()).to_string();
        let file_count = self.state.groups.first().map_or(0, Vec::len);
        if !self.timeline.is_visible(
            self.state.view_mode,
            self.state.view_mode_flatten,
            self.state.is_fullscreen,
            self.state.is_loading,
            &sort_order,
            file_count,
        ) {
            return;
        }

        let Some(files) = self.state.groups.first() else {
            return;
        };

        if let Some(target_idx) = super::timeline::render_timeline_scrubber(
            ui,
            &mut self.timeline,
            files,
            self.state.current_file_idx,
            &sort_order,
        ) && target_idx != self.state.current_file_idx
        {
            self.dir_selection_idx = None;
            self.state.current_group_idx = 0;
            self.state.current_file_idx = target_idx;
            self.state.manual_rotation = 0;
            self.state.selection_changed = true;
            self.last_preload_pos = None;
        }
    }

    fn render_status_bar(
        &mut self,
        ui: &mut egui::Ui,
        current_image_path: Option<&std::path::Path>,
        current_view_mode: GroupViewState,
    ) {
        egui::Panel::bottom("status").show(ui, |ui| {
            if let Some((msg, is_error)) = &self.state.status_message {
                ui.horizontal(|ui| {
                    ui.colored_label(
                        if *is_error { egui::Color32::RED } else { egui::Color32::GREEN },
                        msg,
                    );
                    if !*is_error
                        && !self.state.search_results.is_empty()
                        && self.state.search_index_stats.is_some()
                    {
                        super::dialogs::render_index_stats_badge(
                            ui,
                            self.state.search_index_stats.as_ref(),
                        );
                    }
                });
            } else {
                let mode_str = match current_view_mode.mode {
                    ViewMode::FitWindow => "Fit Window",
                    ViewMode::FitWidth => "Fit Width",
                    ViewMode::FitHeight => "Fit Height",
                    ViewMode::ManualZoom(_) => "Zoom",
                };

                let extra = match current_view_mode.mode {
                    ViewMode::ManualZoom(z) if (z - 1.0).abs() < 0.1 => {
                        if self.state.zoom_relative {
                            " 1x".to_string()
                        } else {
                            " 1:1".to_string()
                        }
                    },
                    ViewMode::ManualZoom(z) => format!(" {:.0}x", z),
                    _ => String::new(),
                };

                let rel_tag = if self.state.zoom_relative { " [REL]" } else { " [ABS]" };

                let filename = current_image_path
                    .map(|p| p.file_name().unwrap_or_default().to_string_lossy().into_owned())
                    .unwrap_or_default();

                // Format filename with [current_3dlut] prefix if --3dlut is enabled
                let filename_display = if self.state.lut_enabled
                    && self.state.has_lut
                    && let Some(current_lut_name) = self.state.lut_names.get(self.state.lut_index)
                {
                    format!("[{}] {}", current_lut_name, filename)
                } else {
                    filename
                };

                let slideshow_status = if self.state.slideshow_interval.is_some() {
                    if self.state.slideshow_paused {
                        " | [S]lideshow: PAUSED"
                    } else {
                        " | [S]lideshow: ON"
                    }
                } else {
                    ""
                };

                let move_status = if self.state.move_target.is_some() { " | [M]ove" } else { "" };
                let del_key = if self.state.view_mode { " | [Del]ete" } else { "" };

                let rot_str = if !self.state.manual_rotation.is_multiple_of(4) {
                    format!(
                        " | [O] Rot: {}°",
                        u16::from(self.state.manual_rotation % 4).saturating_mul(90)
                    )
                } else {
                    String::new()
                };

                let sort_str = if self.state.view_mode { " | [T] Sort" } else { "" };
                let hist_str = if self.histogram_mode > 0 { " | [I] Hist" } else { "" };
                let exif_str = if self.show_exif { " | [E] EXIF" } else { "" };

                let pos_str = if !self.state.groups.is_empty() {
                    let total: usize = self.state.groups.iter().map(Vec::len).sum();
                    let current: usize = self
                        .state
                        .groups
                        .iter()
                        .take(self.state.current_group_idx)
                        .map(Vec::len)
                        .fold(0usize, usize::saturating_add)
                        .saturating_add(self.state.current_file_idx)
                        .saturating_add(1);
                    format!(" [{}/{}]", current, total)
                } else {
                    String::new()
                };

                // GPS map toggle indicator
                let gps_map_str = if self.gps_map.visible { " | [N] Map" } else { "" };

                // Get distance to selected location (right-justified)
                let distance_str = self.get_distance_to_location();

                let lut_status = if self.state.has_lut {
                    if self.state.lut_enabled {
                        let pct = (self.gpu_tools.lut_intensity * 100.0).round() as u32;
                        format!(" | [3] LUT: {pct}%  [4] Next")
                    } else {
                        " | [3] LUT: OFF".to_string()
                    }
                } else {
                    String::new()
                };

                let inspect_status = match self.gpu_tools.inspection {
                    super::gpu_tools::GpuInspectionMode::Off => String::new(),
                    super::gpu_tools::GpuInspectionMode::FocusPeaking => {
                        " | [L] Peaking".to_string()
                    },
                    super::gpu_tools::GpuInspectionMode::ZebrasExposure => {
                        format!(" | [L] Zebras ({:+.2} EV)", self.gpu_tools.exposure_ev)
                    },
                };

                let eye_status = match self.gpu_tools.eyedropper {
                    super::gpu_tools::EyedropperMode::Off => "",
                    super::gpu_tools::EyedropperMode::SinglePixel => " | [5] Pick: 1px",
                    super::gpu_tools::EyedropperMode::Circle5Px => " | [5] Pick: 5px",
                };

                let stack_status = if self.state.view_mode && self.stack_state.enabled {
                    if let Some(cur_path) = current_image_path
                        && let Some(stack) = self.stack_state.stack_for_path(cur_path)
                    {
                        let pos = stack.active_idx.saturating_add(1);
                        let total = stack.members.len();
                        let ext = cur_path
                            .extension()
                            .map(|e| e.to_string_lossy().to_ascii_uppercase())
                            .unwrap_or_default();
                        format!(" | [K] Stack  [Shift+K] Flip ({pos}/{total} {ext})")
                    } else {
                        " | [K] Stack: ON".to_string()
                    }
                } else {
                    String::new()
                };

                let compare_status =
                    match (self.compare.pinned_a.as_deref(), self.compare.mode.is_active()) {
                        (Some(pinned), true) => {
                            let name = pinned.file_name().unwrap_or_default().to_string_lossy();
                            format!(" | [1] A:{name} [Ctrl+2] {}", self.compare.mode.label())
                        },
                        (Some(pinned), false) => {
                            let name = pinned.file_name().unwrap_or_default().to_string_lossy();
                            format!(" | [1] A:{name} [2] A↔B")
                        },
                        (None, true) => {
                            format!(" | [Ctrl+2] Diff: {}", self.compare.mode.label())
                        },
                        (None, false) => String::new(),
                    };

                let tags_status = if self.batch_rename.has_any_tags() {
                    let counts = self.batch_rename.tag_counts();
                    let parts: Vec<String> = counts
                        .iter()
                        .enumerate()
                        .filter(|&(_, &c)| c > 0)
                        .map(|(i, c)| format!("[{}]:{c}", i.saturating_add(1)))
                        .collect();
                    format!(" | Tags: {} [R: rename]", parts.join(" "))
                } else {
                    String::new()
                };

                ui.horizontal(|ui| {
                    ui.label(format!(
                        "W: {}{} | Z: Zoom{}{}{}{}{}{}{}{}{}{}{}{}{}{}{}",
                        mode_str,
                        extra,
                        rel_tag,
                        slideshow_status,
                        move_status,
                        del_key,
                        sort_str,
                        rot_str,
                        hist_str,
                        exif_str,
                        gps_map_str,
                        lut_status,
                        inspect_status,
                        eye_status,
                        stack_status,
                        compare_status,
                        tags_status
                    ));
                    ui.separator();
                    ui.label(pos_str);
                    if !self.state.search_results.is_empty()
                        && self.state.search_index_stats.is_some()
                    {
                        super::dialogs::render_index_stats_badge(
                            ui,
                            self.state.search_index_stats.as_ref(),
                        );
                    }
                    if !filename_display.is_empty() {
                        ui.separator();
                        ui.label(
                            egui::RichText::new(filename_display)
                                .size(14.0)
                                .family(egui::FontFamily::Monospace)
                                .strong(),
                        );
                    }

                    // Right-justify the distance/bearing info (clickable to toggle direction)
                    if let Some(dist) = distance_str {
                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            let response = ui.add(
                                egui::Label::new(
                                    egui::RichText::new(&dist)
                                        .size(12.0)
                                        .family(egui::FontFamily::Monospace)
                                        .color(egui::Color32::LIGHT_BLUE),
                                )
                                .sense(egui::Sense::click()),
                            );
                            if response.clicked() {
                                self.toggle_distance_direction();
                            }
                            response.on_hover_text("Click to toggle direction");
                        });
                    }
                });
            }
        });
    }

    fn update_panel_width(
        &mut self,
        ctx: &egui::Context,
        panel_id: egui::Id,
        window_width: f32,
        window_ready: bool,
        force_panel_resize: bool,
    ) {
        // Safe upper bound: never below 160 (so clamp's max>=min holds), and never
        // below the live panel_width (so a transient small window can't shrink it).
        let panel_max_width = (window_width * 0.5).max(160.0).max(self.panel_width);

        let should_apply_saved_width = !self.initial_panel_width_applied && window_ready;
        if should_apply_saved_width {
            self.initial_panel_width_applied = true;
            // On the very first ready frame, install saved_panel_width as the live width
            self.panel_width = self.saved_panel_width;
            eprintln!(
                "[PANEL-DBG] initial apply: panel_width={:.1}, window_width={:.1}",
                self.panel_width, window_width
            );
        }

        // egui 0.34.2 changed how SidePanel::show stores its width in PanelState
        // via the inner content's response.rect, which interacts badly with our
        // ScrollArea contents and made the panel collapse to width_range.min every
        // frame. Rather than fight egui's internal state machine, we drive the
        // panel width ourselves: always pass `exact_size(self.panel_width)` and
        // detect mouse-drag resize manually by reading the resize handle response.
        //
        // 1. Detect & apply mouse-drag resize from the previous frame BEFORE building
        //    the panel, so this frame uses the new width. Only do this when the
        //    window is in a sensible state, otherwise pointer.x.clamp(min, max)
        //    can panic if max collapses to 0 mid-resize.
        let resize_id = panel_id.with("__resize");

        if window_ready && let Some(resize_resp) = ctx.read_response(resize_id) {
            let is_dragged = resize_resp.dragged();
            let is_hovered = resize_resp.hovered();
            if is_hovered || is_dragged {
                img_debug!(
                    "[PANEL-DBG] resize handle: hovered={} dragged={}",
                    is_hovered,
                    is_dragged
                );
            }
            if is_dragged && let Some(pointer) = resize_resp.interact_pointer_pos() {
                // Left panel: width = pointer.x - panel_left_x. panel.left edge is 0
                // in screen coords for a top-level left panel inside the central area.
                let new_w = pointer.x.clamp(160.0, panel_max_width);
                if (new_w - self.panel_width).abs() > 0.5 {
                    img_debug!(
                        "[PANEL-DBG] mouse-drag width: {:.1} -> {:.1} (pointer.x={:.1}, max={:.1})",
                        self.panel_width,
                        new_w,
                        pointer.x,
                        panel_max_width
                    );
                    self.panel_width = new_w;
                }
            }
        }
        // Clamp panel_width to the valid range every frame, but ONLY when the
        // window is in a sensible state. When window_width is unknown/tiny we
        // leave panel_width alone so a transient resize event can't reset it.
        if window_ready {
            self.panel_width = self.panel_width.clamp(160.0, panel_max_width);
        } else if !self.panel_width.is_finite() || self.panel_width < 160.0 {
            // Sanity floor only — guard against NaN or stale negatives.
            self.panel_width = 160.0;
        }

        if force_panel_resize {
            eprintln!(
                "[PANEL-DBG] force_panel_resize=true, applying panel_width={:.1} (window_ready={}, window_width={:.1}, max={:.1})",
                self.panel_width, window_ready, window_width, panel_max_width
            );
        }
    }

    fn render_sidebar_directories(
        &mut self,
        ui: &mut egui::Ui,
        scroll_to_dir: bool,
        dir_to_open: &mut Option<PathBuf>,
    ) -> f32 {
        let start_cursor_y = ui.cursor().min.y;
        let mut dir_idx: usize = 0;
        let available_w = ui.available_width();

        // --- 1. Render Parent ".." ---
        if let Some(ref entry) = self.parent_cache {
            let is_selected = self.dir_selection_idx == Some(dir_idx);
            let mod_time_str = &entry.modified_display;

            let row_height = ui.text_style_height(&egui::TextStyle::Body) + 4.0;
            let (base_rect, _) =
                ui.allocate_exact_size(egui::vec2(0.0, row_height), egui::Sense::hover());

            let rect =
                egui::Rect::from_min_size(base_rect.min, egui::vec2(available_w, row_height));

            let resp = ui.interact(rect, ui.scope_id().with("dir_parent"), egui::Sense::click());

            if is_selected {
                ui.painter().rect_filled(rect, 2.0, ui.visuals().selection.bg_fill);
            } else if resp.hovered() {
                ui.painter().rect_filled(rect, 2.0, ui.visuals().widgets.hovered.bg_fill);
            }

            let lc = rect.left_center();
            ui.painter().text(
                egui::pos2(lc.x + 4.0, lc.y),
                egui::Align2::LEFT_CENTER,
                "\u{1f4c1} ..",
                egui::FontId::default(),
                egui::Color32::YELLOW,
            );
            let rc = rect.right_center();
            ui.painter().text(
                egui::pos2(rc.x - 4.0, rc.y),
                egui::Align2::RIGHT_CENTER,
                mod_time_str,
                egui::FontId::new(10.0, egui::FontFamily::Monospace),
                egui::Color32::GRAY,
            );

            if resp.clicked() {
                *dir_to_open = Some(entry.path.clone());
            }
            if is_selected && scroll_to_dir {
                resp.scroll_to_me(Some(egui::Align::Center));
            }
            dir_idx = dir_idx.saturating_add(1);
        }

        // --- 2. Render Subdirectories ---
        for entry in &self.subdirs_cache {
            let is_selected = self.dir_selection_idx == Some(dir_idx);
            let dir_name = &entry.display_name;
            let mod_time_str = &entry.modified_display;

            let row_height = ui.text_style_height(&egui::TextStyle::Body) + 4.0;
            let (base_rect, _) =
                ui.allocate_exact_size(egui::vec2(0.0, row_height), egui::Sense::hover());

            // Manually create interaction rect
            let rect =
                egui::Rect::from_min_size(base_rect.min, egui::vec2(available_w, row_height));

            let resp =
                ui.interact(rect, ui.scope_id().with("dir").with(dir_idx), egui::Sense::click());

            if is_selected {
                ui.painter().rect_filled(rect, 2.0, ui.visuals().selection.bg_fill);
            } else if resp.hovered() {
                ui.painter().rect_filled(rect, 2.0, ui.visuals().widgets.hovered.bg_fill);
            }

            // Calculate available width for directory name
            // Account for: folder icon prefix, time suffix, and padding
            let font_id = egui::FontId::default();
            let time_font = egui::FontId::new(10.0, egui::FontFamily::Monospace);
            let folder_prefix = "\u{1f4c1} ";
            let prefix_galley = ui.painter().layout_no_wrap(
                folder_prefix.to_string(),
                font_id.clone(),
                egui::Color32::WHITE,
            );
            let time_galley = ui.painter().layout_no_wrap(
                mod_time_str.to_string(),
                time_font.clone(),
                egui::Color32::WHITE,
            );
            let dir_name_max_width =
                (rect.width() - prefix_galley.rect.width() - time_galley.rect.width() - 16.0)
                    .max(20.0);

            let (display_dir_name, was_truncated) =
                truncate_to_width(dir_name, dir_name_max_width, &font_id, ui);

            // Render directory name with truncation
            if was_truncated && let Some(main_part) = display_dir_name.strip_suffix('…') {
                // Draw main part in color, ellipsis in grey
                let main_galley = ui.painter().layout_no_wrap(
                    format!("{}{}", folder_prefix, main_part),
                    font_id.clone(),
                    egui::Color32::LIGHT_BLUE,
                );
                let lc = rect.left_center();
                ui.painter().galley(
                    egui::pos2(lc.x + 4.0, lc.y - main_galley.rect.height() / 2.0),
                    main_galley,
                    egui::Color32::LIGHT_BLUE,
                );
                let ellipsis_x = rect.left()
                    + 4.0
                    + prefix_galley.rect.width()
                    + ui.painter()
                        .layout_no_wrap(
                            main_part.to_string(),
                            font_id.clone(),
                            egui::Color32::WHITE,
                        )
                        .rect
                        .width();
                ui.painter().text(
                    egui::pos2(ellipsis_x, rect.center().y),
                    egui::Align2::LEFT_CENTER,
                    "…",
                    font_id,
                    egui::Color32::GRAY,
                );
            } else {
                let lc = rect.left_center();
                ui.painter().text(
                    egui::pos2(lc.x + 4.0, lc.y),
                    egui::Align2::LEFT_CENTER,
                    format!("{}{}", folder_prefix, display_dir_name),
                    font_id,
                    egui::Color32::LIGHT_BLUE,
                );
            }

            let rc = rect.right_center();
            ui.painter().text(
                egui::pos2(rc.x - 4.0, rc.y),
                egui::Align2::RIGHT_CENTER,
                mod_time_str,
                time_font,
                egui::Color32::GRAY,
            );

            if resp.clicked() {
                *dir_to_open = Some(entry.path.clone());
            }
            if is_selected && scroll_to_dir {
                resp.scroll_to_me(Some(egui::Align::Center));
            }
            dir_idx = dir_idx.saturating_add(1);
        }

        if !self.subdirs_cache.is_empty() || self.parent_cache.is_some() {
            ui.separator();
        }

        self.dir_scroll_to_selection = false;

        // Return the height consumed by directories
        ui.cursor().min.y - start_cursor_y
    }

    fn render_file_tooltip(&self, ui: &mut egui::Ui, file: &FileMetadata, is_low_quality: bool) {
        ui.label(format!("filename: {}", file.path.display()));
        ui.label(format!("unique_file_id: {:032x}", file.unique_file_id));
        ui.label(format!("size: {} bytes", file.size));
        ui.label(format!("modified: {}", file.modified.strftime("%Y-%m-%d %H:%M:%S.%9f")));
        ui.label(format!(
            "exif_timestamp: {}",
            file.exif_timestamp
                .map(|ts| {
                    Timestamp::from_second(ts)
                        .map(|t| t.strftime("%Y-%m-%d %H:%M:%S").to_string())
                        .unwrap_or_else(|_| ts.to_string())
                })
                .unwrap_or_else(|| "None".to_string())
        ));

        // Keyed blake3 and group UUID
        if file.content_hash != [0u8; 32] {
            ui.label(format!("blake3: {}", hex::encode(file.content_hash)));
            if let Some(uuid) = self.ctx.get_group_uuid(&file.content_hash) {
                ui.label(format!("group_uuid: {}", crate::db::AppContext::format_uuid(&uuid)));
            }
        }

        // PDQ hash and the quality that decides whether
        // it is trusted for fuzzy matching.
        ui.label(format!(
            "pdqhash: {}",
            file.pdqhash.map(hex::encode).unwrap_or_else(|| "None".to_string())
        ));
        ui.label(format!(
            "pdq_quality: {}",
            match file.pdq_quality {
                Some(q) if is_low_quality => format!(
                    "{} (below {}, exact matches only)",
                    q,
                    crate::scanner::PDQ_MIN_QUALITY
                ),
                Some(q) => q.to_string(),
                None => "n/a".to_string(),
            }
        ));

        // Rename category tag info
        if let Some(tag) = self.batch_rename.tag_for(&file.path) {
            let prefix = self.batch_rename.prefix_for_tag(tag).trim();
            let text = if prefix.is_empty() {
                format!("rename tag: [{tag}]")
            } else {
                format!("rename tag: [{tag}] (prefix: \"{prefix}\")")
            };
            ui.colored_label(super::batch_rename::tag_color(tag), text);
        }

        // Stack companions info when RAW stacking is active
        if let Some(stack) = self.stack_state.stack_for_path(&file.path) {
            let names: Vec<String> = stack
                .members
                .iter()
                .map(|m| m.path.file_name().unwrap_or_default().to_string_lossy().into_owned())
                .collect();
            ui.label(format!(
                "stack ({} files, Shift+K to flip): {}",
                stack.members.len(),
                names.join(" + ")
            ));
        }

        // Calculate and display distance to location selected in GPS map
        if let Some((loc_name, loc_point)) = self.gps_map.selected_location.as_ref()
            && let Some(img_pos) = file.gps_pos
        {
            // position::distance returns meters
            let (dist_m, bearing) = crate::position::distance_and_bearing(
                (img_pos.y(), img_pos.x()),
                (loc_point.y(), loc_point.x()),
            );
            ui.label(format!(
                "distance to {}: {:.3} km, bearing: {:.3}°",
                loc_name,
                dist_m / 1000.0,
                bearing,
            ));
        }
    }

    fn render_file_metadata(
        &self,
        ui: &mut egui::Ui,
        file: &FileMetadata,
        meta_rect: egui::Rect,
        is_selected: bool,
    ) {
        let size_str = if file.size < 1024 {
            format!("{} B", file.size)
        } else if file.size < 1_048_576 {
            format!("{:.2} KiB", file.size as f32 / 1024.0)
        } else {
            format!("{:.2} MiB", file.size as f32 / 1_048_576.0)
        };

        // Check if EXIF timestamp sort is in effect
        let use_exif_time = self
            .view_mode_sort
            .as_deref()
            .is_some_and(|s| s == "exif-date" || s == "exif-date-desc");

        // Determine which timestamp to display:
        // - If EXIF sort is active and file has EXIF timestamp, use it
        // - Otherwise use file modification time
        let display_time = if use_exif_time {
            file.exif_timestamp
                .and_then(|ts| Timestamp::from_second(ts).ok())
                .unwrap_or(file.modified)
        } else {
            file.modified
        };

        let time_str = crate::format_timestamp(
            display_time,
            self.state.show_relative_times,
            "%Y-%m-%d %H:%M:%S",
        );

        let max_side = u32::try_from(MAX_TEXTURE_SIDE).unwrap_or(u32::MAX);
        let res_str = file
            .resolution
            .map(|(w, h)| {
                if w > max_side || h > max_side {
                    format!("<{}x{}  ", w, h)
                } else {
                    format!(" {}x{}  ", w, h)
                }
            })
            .unwrap_or_default();

        let w_meta = meta_rect.width();
        let h_meta = meta_rect.height();
        let x_meta = meta_rect.min.x;
        let y_meta = meta_rect.min.y;

        let w_date = w_meta * 0.50;
        let w_col = w_meta * 0.25;

        let r_date =
            egui::Rect::from_min_size(egui::pos2(x_meta, y_meta), egui::vec2(w_date, h_meta));
        let r_size = egui::Rect::from_min_size(
            egui::pos2(x_meta + w_date, y_meta),
            egui::vec2(w_col, h_meta),
        );
        let r_res = egui::Rect::from_min_size(
            egui::pos2(x_meta + w_date + w_col, y_meta),
            egui::vec2(w_col, h_meta),
        );

        let meta_color = if is_selected { egui::Color32::WHITE } else { egui::Color32::GRAY };

        let make_text = |s| {
            egui::RichText::new(s).size(10.0).family(egui::FontFamily::Monospace).color(meta_color)
        };

        ui.scope_builder(
            egui::UiBuilder::new()
                .max_rect(r_date)
                .layout(egui::Layout::left_to_right(egui::Align::Center)),
            |ui| {
                ui.label(make_text(time_str));
            },
        );

        ui.scope_builder(
            egui::UiBuilder::new()
                .max_rect(r_size)
                .layout(egui::Layout::right_to_left(egui::Align::Center)),
            |ui| {
                ui.label(make_text(size_str));
            },
        );

        ui.scope_builder(
            egui::UiBuilder::new()
                .max_rect(r_res)
                .layout(egui::Layout::right_to_left(egui::Align::Center)),
            |ui| {
                ui.label(make_text(res_str));
            },
        );
    }

    fn render_sidebar_file_list(
        &mut self,
        ui: &mut egui::Ui,
        ctx: &egui::Context,
        files_start_offset: f32,
        scroll_to_file: bool,
    ) {
        // --- 1. LAYOUT CONSTANTS ---
        let spacing = ui.spacing().item_spacing.y;
        let header_height = ui.text_style_height(&egui::TextStyle::Body) + spacing;

        // Calculate precise row height
        let font_id_main = egui::TextStyle::Monospace.resolve(ui.style());
        let font_id_meta = egui::FontId::monospace(10.0);

        let row_btn_h = ui
            .painter()
            .layout_no_wrap("Ij".to_string(), font_id_main, egui::Color32::default())
            .rect
            .height()
            + (ui.spacing().button_padding.y * 2.0);

        let row_meta_h = ui
            .painter()
            .layout_no_wrap("Ij".to_string(), font_id_meta, egui::Color32::default())
            .rect
            .height();

        let file_row_total_h = row_btn_h + spacing + row_meta_h + spacing;
        let separator_h = 10.0;

        // Store the row height used for the cache
        if (self.last_row_height - file_row_total_h).abs() > 0.1 {
            self.cache_dirty = true;
            self.last_row_height = file_row_total_h;
        }

        let show_headers = !self.state.view_mode;

        // --- 2. REBUILD LAYOUT CACHE (Once per update if dirty) ---
        if self.cache_dirty || self.group_y_offsets.len() != self.state.groups.len() {
            self.group_y_offsets.clear();
            self.group_y_offsets.reserve(self.state.groups.len());
            let mut y = 0.0;

            for group in &self.state.groups {
                self.group_y_offsets.push(y);
                let header = if show_headers { header_height } else { 0.0 };
                let body = group.len() as f32 * file_row_total_h;
                let sep = if show_headers { separator_h } else { 0.0 };
                y += header + body + sep;
            }
            self.total_content_height = y;
            self.cache_dirty = false;
        }

        // --- 3. HANDLE AUTO-SCROLL (Keyboard Nav) ---
        if self.state.selection_changed
            && let Some(group_start_y) = self.group_y_offsets.get(self.state.current_group_idx)
        {
            let header_offset = if show_headers { header_height } else { 0.0 };
            let file_offset = self.state.current_file_idx as f32 * file_row_total_h;

            // Offset relative to content top (including directories)
            let target_y_offset = files_start_offset + group_start_y + header_offset + file_offset;

            // Convert to SCREEN COORDINATES
            let scroll_top = ui.min_rect().min;
            let target_screen_pos = egui::pos2(scroll_top.x, scroll_top.y + target_y_offset);

            ui.scroll_to_rect(
                egui::Rect::from_min_size(target_screen_pos, egui::vec2(100.0, file_row_total_h)),
                Some(egui::Align::Center),
            );

            // Center GPS map on new selection if visible
            if self.gps_map.visible
                && let Some(file) = self
                    .state
                    .groups
                    .get(self.state.current_group_idx)
                    .and_then(|g| g.get(self.state.current_file_idx))
            {
                self.gps_map.center_on_path(&file.path);
            }

            self.state.selection_changed = false;
        }

        let files_start_pos = ui.cursor().min;
        let list_width = ui.available_width();

        // --- 4. ALLOCATE SCROLL SPACE ---
        // This creates the scrollbar thumb at the correct size
        // Note: ui.cursor() is now *after* the directories.
        // total_content_height contains only files. Directories are already accounted for by cursor position.
        ui.allocate_rect(
            egui::Rect::from_min_size(files_start_pos, egui::vec2(0.0, self.total_content_height)),
            egui::Sense::hover(),
        );

        // --- 5. VISIBILITY CULLING ---
        let clip_rect = ui.clip_rect();

        // Calculate scroll relative to our safe, captured starting Y
        let scroll_y = clip_rect.min.y - files_start_pos.y;

        // Binary search for the first visible group
        let start_idx = if scroll_y <= 0.0 {
            0
        } else {
            self.group_y_offsets.partition_point(|&y| y <= scroll_y).saturating_sub(1)
        };

        let mut action_rename = false;
        let mut action_batch_rename = false;
        let mut action_delete = false;
        let mut copy_path_target: Option<String> = None;
        let mut copy_extended_target: Option<String> = None;
        let mut pin_compare_target: Option<PathBuf> = None;
        let mut tag_action_target: Option<(PathBuf, Option<u8>)> = None;
        let tag_prefixes_snapshot = self.batch_rename.tag_prefixes.clone();
        let has_any_rename_tags = self.batch_rename.has_any_tags();

        // --- 6. RENDER LOOP ---
        // Base absolute Y uses our safe captured coordinate
        let start_y = files_start_pos.y;

        for (g_idx, group) in self.state.groups.iter().enumerate().skip(start_idx) {
            let Some(&group_y) = self.group_y_offsets.get(g_idx) else {
                break;
            };
            let mut current_y = start_y + group_y;

            if current_y > clip_rect.max.y {
                break;
            }

            // Render Header
            if show_headers && let Some(info) = self.state.group_infos.get(g_idx) {
                let header_rect = egui::Rect::from_min_size(
                    egui::pos2(files_start_pos.x, current_y),
                    egui::vec2(list_width, header_height),
                );

                if ui.is_rect_visible(header_rect) {
                    let g_num = g_idx.saturating_add(1);
                    let (mut txt, col) = match info.status {
                        GroupStatus::AllIdentical => {
                            (format!("Group {g_num} - Bit-identical"), egui::Color32::GREEN)
                        },
                        GroupStatus::SomeIdentical => {
                            (format!("Group {g_num} - Some Identical"), egui::Color32::LIGHT_GREEN)
                        },
                        GroupStatus::None => (
                            format!("Group {g_num} (Dist: {})", info.max_dist),
                            egui::Color32::YELLOW,
                        ),
                    };

                    // A featureless hash anywhere in the group means
                    // its members were only allowed to pair up on an
                    // exact match. Say so, so the distance is not read
                    // as evidence of a fuzzy match.
                    if !self.state.view_mode
                        && group.iter().any(|f| crate::scanner::is_low_pdq_quality(f.pdq_quality))
                    {
                        txt.push_str("  [low quality: exact match only]");
                    }

                    ui.put(header_rect, egui::Label::new(egui::RichText::new(txt).color(col)));
                }
                current_y += header_height;
            }

            // --- JUMP TO FIRST VISIBLE FILE ---
            let group_content_start_y = current_y;
            let group_rel_scroll_y = (clip_rect.min.y - group_content_start_y).max(0.0);
            let start_f_idx = (group_rel_scroll_y / file_row_total_h) as usize;

            // Jump the cursor to the first visible file position
            current_y += start_f_idx as f32 * file_row_total_h;

            // Render Files
            let counts = get_bit_identical_counts(group);
            let hardlink_groups = get_hardlink_groups(group);

            // Pre-calculate subgroups for this group
            let content_subgroups = get_content_subgroups(group);

            for (f_idx, file) in group.iter().enumerate().skip(start_f_idx) {
                // 1. Calculate Rects
                let file_rect = egui::Rect::from_min_size(
                    egui::pos2(files_start_pos.x, current_y),
                    egui::vec2(list_width, file_row_total_h),
                );

                if current_y > clip_rect.max.y {
                    break;
                }

                if current_y + file_row_total_h > clip_rect.min.y {
                    let is_selected = self.dir_selection_idx.is_none()
                        && g_idx == self.state.current_group_idx
                        && f_idx == self.state.current_file_idx;
                    let is_marked = self.state.marked_for_deletion.contains(&file.path);

                    // Status Checks
                    let is_bit_identical = *counts.get(&file.content_hash).unwrap_or(&0) > 1;
                    let is_hardlinked = hardlink_groups.contains_key(&file.unique_file_id);
                    // Cached quality is now populated in view mode too, but
                    // "low quality" only means "excluded from fuzzy matching",
                    // and view mode does no matching at all.
                    let is_low_quality = !self.state.view_mode
                        && crate::scanner::is_low_pdq_quality(file.pdq_quality);

                    // Content Group ID
                    let content_id = file.pixel_hash.and_then(|ph| content_subgroups.get(&ph));
                    let is_content_identical = content_id.is_some();

                    // --- LAYOUT ---
                    // Two main rects: header_rect (marker + filename) and meta_rect (details)
                    let header_rect = egui::Rect::from_min_size(
                        egui::pos2(file_rect.min.x, current_y),
                        egui::vec2(file_rect.width(), row_btn_h),
                    );

                    let meta_rect = egui::Rect::from_min_size(
                        egui::pos2(file_rect.min.x, current_y + row_btn_h + spacing),
                        egui::vec2(file_rect.width(), row_meta_h),
                    );

                    // In view mode, show Find Similar distance badge and/or RAW stack badge.
                    let (c_label, similar_badge_color) =
                        if let Some(ref filter) = self.similar_filter {
                            let is_anchor = file.path == filter.anchor_path;
                            let dist = filter.distances.get(&file.path).copied();
                            let (mut label, col) = super::similar::distance_badge(is_anchor, dist);
                            if let Some(stack) = self.stack_state.stack_for_path(&file.path) {
                                label.push_str(&stack.badge().0);
                            }
                            (label, Some(col))
                        } else if let Some(stack) = self.stack_state.stack_for_path(&file.path) {
                            let (label, col) = stack.badge();
                            (label, Some(col))
                        } else if self.state.view_mode {
                            (String::new(), None)
                        } else if let Some(id) = content_id {
                            (format!("C{:<2} ", id), None) // e.g., "C4  "
                        } else {
                            ("    ".to_string(), None)
                        };

                    let marker_text = format!(
                        "{} {} {} ",
                        if is_marked { "M" } else { " " },
                        if is_hardlinked { "L" } else { " " },
                        c_label
                    );

                    // Fixed width so the filename column stays aligned
                    // whether or not the flag is present.
                    let quality_flag = if is_low_quality { "! " } else { "  " };
                    let rename_tag = self.batch_rename.tag_for(&file.path);
                    let tag_badge = rename_tag.map(|t| format!("[{t}] ")).unwrap_or_default();
                    let is_pinned_a = self.compare.is_pinned_a(&file.path);
                    let pin_badge = if is_pinned_a { "[A] " } else { "" };

                    let filename_text =
                        format_path_depth(&file.path, self.state.path_display_depth);

                    // --- COLORS ---
                    let (marker_color, filename_color) = if is_selected {
                        (None, None)
                    } else if is_marked {
                        (Some(egui::Color32::MAGENTA), Some(egui::Color32::MAGENTA))
                    } else if is_hardlinked {
                        (Some(egui::Color32::LIGHT_BLUE), Some(egui::Color32::LIGHT_BLUE))
                    } else if is_bit_identical {
                        (Some(egui::Color32::GREEN), Some(egui::Color32::GREEN))
                    } else if is_content_identical {
                        (Some(egui::Color32::GOLD), Some(egui::Color32::GOLD))
                    } else {
                        (None, None)
                    };

                    // --- RICH TEXT ---
                    let mut marker_rich =
                        egui::RichText::new(&marker_text).family(egui::FontFamily::Monospace);
                    let quality_rich = egui::RichText::new(quality_flag)
                        .family(egui::FontFamily::Monospace)
                        .color(egui::Color32::from_rgb(255, 150, 0));
                    if let Some(col) = marker_color.or(similar_badge_color) {
                        marker_rich = marker_rich.color(col);
                    }

                    // Calculate available width for filename (header_rect minus marker width minus padding)
                    let font_id = egui::TextStyle::Monospace.resolve(ui.style());
                    let marker_galley = ui.painter().layout_no_wrap(
                        format!("{}{}{}{}", marker_text, quality_flag, tag_badge, pin_badge),
                        font_id.clone(),
                        egui::Color32::WHITE,
                    );
                    let marker_width = marker_galley.rect.width();
                    let padding = 8.0; // Small padding for scroll bar and margins
                    let available_filename_width =
                        (header_rect.width() - marker_width - padding).max(20.0);

                    // Truncate filename if needed
                    let (display_filename, was_truncated) =
                        truncate_to_width(&filename_text, available_filename_width, &font_id, ui);

                    let mut filename_rich =
                        egui::RichText::new(&display_filename).family(egui::FontFamily::Monospace);
                    if let Some(col) = filename_color {
                        filename_rich = filename_rich.color(col);
                    }

                    // Highlight peers
                    let is_peer = g_idx == self.state.current_group_idx
                        && !is_selected
                        && group.get(self.state.current_file_idx).is_some_and(|cf| {
                            cf.pixel_hash.is_some() && cf.pixel_hash == file.pixel_hash
                        });

                    if is_peer {
                        let bg = egui::Color32::from_black_alpha(40);
                        marker_rich = marker_rich.strong().background_color(bg);
                        filename_rich = filename_rich.strong().background_color(bg);
                    }

                    // --- RENDER ---
                    // 1. Draw Selection Backgrounds
                    if is_selected {
                        // Draw one solid block for the header (Marker + Filename)
                        ui.painter().rect_filled(
                            header_rect,
                            0.0,
                            egui::Color32::from_rgb(0, 92, 128),
                        );
                        // Draw block for metadata
                        ui.painter().rect_filled(
                            meta_rect,
                            0.0,
                            egui::Color32::from_rgb(0, 76, 108),
                        );

                        // Update text color for contrast
                        marker_rich = marker_rich.color(egui::Color32::WHITE);
                        // For truncated filenames, keep the ellipsis grey even when selected
                        if was_truncated && let Some(main_part) = display_filename.strip_suffix('…')
                        {
                            // Split off the ellipsis and make it grey
                            filename_rich = egui::RichText::new(main_part)
                                .family(egui::FontFamily::Monospace)
                                .color(egui::Color32::WHITE);
                        } else {
                            filename_rich = filename_rich.color(egui::Color32::WHITE);
                        }
                    }

                    // 2. Draw Text Content inside Header Rect
                    ui.scope_builder(egui::UiBuilder::new().max_rect(header_rect), |ui| {
                        // We use a horizontal layout to put marker and filename side-by-side
                        ui.horizontal(|ui| {
                            ui.spacing_mut().item_spacing.x = 0.0;
                            ui.label(marker_rich);
                            ui.label(quality_rich);
                            if let Some(tag) = rename_tag {
                                ui.label(
                                    egui::RichText::new(&tag_badge)
                                        .family(egui::FontFamily::Monospace)
                                        .strong()
                                        .color(super::batch_rename::tag_color(tag)),
                                );
                            }
                            if is_pinned_a {
                                ui.label(
                                    egui::RichText::new("[A] ")
                                        .family(egui::FontFamily::Monospace)
                                        .strong()
                                        .color(egui::Color32::from_rgb(90, 220, 255)),
                                );
                            }
                            if was_truncated
                                && let Some(main_part) = display_filename.strip_suffix('…')
                            {
                                let mut main_rich = egui::RichText::new(main_part)
                                    .family(egui::FontFamily::Monospace);
                                if let Some(col) = filename_color {
                                    main_rich = main_rich.color(col);
                                }
                                if is_selected {
                                    main_rich = main_rich.color(egui::Color32::WHITE);
                                }
                                // Apply background for peer highlighting
                                if is_peer {
                                    let bg = egui::Color32::from_black_alpha(40);
                                    main_rich = main_rich.strong().background_color(bg);
                                }
                                ui.label(main_rich);
                                ui.label(
                                    egui::RichText::new("…")
                                        .family(egui::FontFamily::Monospace)
                                        .color(egui::Color32::GRAY),
                                );
                            } else {
                                ui.label(filename_rich);
                            }
                        });
                    });

                    // 3. Create Interactions
                    let header_resp = ui.interact(
                        header_rect,
                        ui.scope_id().with("hdr").with(g_idx).with(f_idx),
                        egui::Sense::click(),
                    );
                    let meta_resp = ui.interact(
                        meta_rect,
                        ui.scope_id().with("meta").with(g_idx).with(f_idx),
                        egui::Sense::click(),
                    );

                    // --- INTERACTION HANDLING ---
                    let any_clicked = header_resp.clicked() || meta_resp.clicked();
                    let any_sec_clicked =
                        header_resp.secondary_clicked() || meta_resp.secondary_clicked();

                    if is_selected && scroll_to_file {
                        header_resp.scroll_to_me(Some(egui::Align::Center));
                    }

                    if any_clicked || any_sec_clicked {
                        self.state.current_group_idx = g_idx;
                        self.state.current_file_idx = f_idx;
                        self.dir_selection_idx = None;
                        // Center GPS map on clicked file if visible
                        if self.gps_map.visible
                            && let Some(file) =
                                self.state.groups.get(g_idx).and_then(|g| g.get(f_idx))
                        {
                            self.gps_map.center_on_path(&file.path);
                        }
                        ctx.request_repaint();
                    }

                    if header_resp.hovered() || meta_resp.hovered() {
                        ui.ctx().set_cursor_icon(egui::CursorIcon::PointingHand);
                    }

                    // Show tooltip with file details on filename hover
                    let header_resp = header_resp.on_hover_ui(|ui| {
                        self.render_file_tooltip(ui, file, is_low_quality);
                    });

                    // Context Menu (Shared)
                    let ctx_arc = self.ctx.clone();
                    let context_menu_logic =
                        |ui: &mut egui::Ui,
                         action_rename: &mut bool,
                         action_batch_rename: &mut bool,
                         action_delete: &mut bool,
                         copy_target: &mut Option<String>,
                         copy_extended: &mut Option<String>,
                         pin_target: &mut Option<PathBuf>,
                         tag_target: &mut Option<(PathBuf, Option<u8>)>,
                         is_pinned: bool,
                         current_tag: Option<u8>,
                         path: &std::path::Path,
                         content_hash: &[u8; 32],
                         pdqhash: Option<[u8; 32]>| {
                            let pin_label = if is_pinned {
                                "Unpin Compare [A] (1)"
                            } else {
                                "Pin as Compare [A] (1)"
                            };
                            if ui.button(pin_label).clicked() {
                                ui.close();
                                *pin_target = Some(path.to_path_buf());
                            }
                            if ui.button("Rename (R)").clicked() {
                                ui.close();
                                *action_rename = true;
                            }
                            if has_any_rename_tags
                                && ui.button("Batch Rename... (Shift+R)").clicked()
                            {
                                ui.close();
                                *action_batch_rename = true;
                            }
                            ui.menu_button("Rename Tag (Alt+1..5)", |ui| {
                                for tag_idx in 1..=super::batch_rename::TAG_COUNT as u8 {
                                    let prefix = tag_prefixes_snapshot
                                        .get(usize::from(tag_idx.saturating_sub(1)))
                                        .map_or("", String::as_str)
                                        .trim();
                                    let check =
                                        if current_tag == Some(tag_idx) { "✓ " } else { "  " };
                                    let label = if prefix.is_empty() {
                                        format!("{check}[{tag_idx}] (Alt+{tag_idx})")
                                    } else {
                                        format!("{check}[{tag_idx}] {prefix} (Alt+{tag_idx})")
                                    };
                                    if ui
                                        .button(
                                            egui::RichText::new(label)
                                                .color(super::batch_rename::tag_color(tag_idx)),
                                        )
                                        .clicked()
                                    {
                                        ui.close();
                                        *tag_target = Some((path.to_path_buf(), Some(tag_idx)));
                                    }
                                }
                                if current_tag.is_some() {
                                    ui.separator();
                                    if ui.button("Clear Tag (Alt+0)").clicked() {
                                        ui.close();
                                        *tag_target = Some((path.to_path_buf(), None));
                                    }
                                }
                            });
                            if ui.button("Copy full path").clicked() {
                                ui.close();
                                *copy_target = Some(path.to_string_lossy().into_owned());
                            }
                            if *content_hash != [0u8; 32]
                                && ui.button("Copy path + UUID + b3sum").clicked()
                            {
                                ui.close();
                                let b3 = hex::encode(content_hash);
                                let uuid_str = ctx_arc
                                    .get_group_uuid(content_hash)
                                    .map(|u| crate::db::AppContext::format_uuid(&u))
                                    .unwrap_or_else(|| "unknown".to_string());
                                *copy_extended = Some(format!(
                                    "{}\nuuid: {}\nblake3: {}",
                                    path.display(),
                                    uuid_str,
                                    b3
                                ));
                            }
                            if let Some(pdq) = pdqhash
                                && ui.button("Copy PDQ hash").clicked()
                            {
                                // Accepted by `phdupes --unignore <hash>`.
                                ui.close();
                                *copy_target = Some(hex::encode(pdq));
                            }
                            if ui.button("Delete (Del)").clicked() {
                                ui.close();
                                *action_delete = true;
                            }
                        };

                    // Attach context menu to both rects
                    header_resp.context_menu(|ui| {
                        context_menu_logic(
                            ui,
                            &mut action_rename,
                            &mut action_batch_rename,
                            &mut action_delete,
                            &mut copy_path_target,
                            &mut copy_extended_target,
                            &mut pin_compare_target,
                            &mut tag_action_target,
                            is_pinned_a,
                            rename_tag,
                            &file.path,
                            &file.content_hash,
                            file.pdqhash,
                        )
                    });

                    meta_resp.context_menu(|ui| {
                        context_menu_logic(
                            ui,
                            &mut action_rename,
                            &mut action_batch_rename,
                            &mut action_delete,
                            &mut copy_path_target,
                            &mut copy_extended_target,
                            &mut pin_compare_target,
                            &mut tag_action_target,
                            is_pinned_a,
                            rename_tag,
                            &file.path,
                            &file.content_hash,
                            file.pdqhash,
                        )
                    });

                    // --- RENDER METADATA ---
                    self.render_file_metadata(ui, file, meta_rect, is_selected);
                }

                current_y += file_row_total_h;
            }
        }

        // Execute Context Menu Actions (Outside Loop)
        if let Some(text) = copy_extended_target {
            ctx.copy_text(text);
        } else if let Some(path) = copy_path_target {
            ctx.copy_text(path);
        }

        if action_rename {
            if let Some(path) = self.state.get_current_image_path() {
                if self.stack_state.stack_for_path(path).is_some() {
                    self.rename_input =
                        path.file_stem().unwrap_or_default().to_string_lossy().into_owned();
                } else {
                    self.rename_input =
                        path.file_name().unwrap_or_default().to_string_lossy().into_owned();
                }
            }
            self.completion_candidates.clear();
            self.completion_index = 0;
            self.rename_focus_requested = false;
            self.state.handle_input(InputIntent::StartRename);
        }
        if action_batch_rename {
            let has_marked = !self.state.marked_for_deletion.is_empty();
            self.batch_rename.open_dialog(false, has_marked);
        }
        if let Some((target_path, tag_opt)) = tag_action_target {
            if let Some(tag) = tag_opt {
                self.toggle_rename_tag_path(&target_path, tag);
            } else {
                self.clear_rename_tag_path(&target_path);
            }
        }
        if action_delete {
            self.state.handle_input(InputIntent::DeleteImmediate);
        }
        if let Some(pin_path) = pin_compare_target {
            self.pin_compare_a_path(&pin_path);
        }
    }

    fn render_gps_map_panel(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        if !self.gps_map.visible {
            return;
        }
        let mut map_clicked_path: Option<std::path::PathBuf> = None;
        egui::Panel::right("gps_map_panel")
            .resizable(true)
            .default_size(400.0)
            .min_size(200.0)
            .show(ui, |ui| {
                ui.heading("GPS Map");
                ui.separator();

                // Provider selector dropdown
                ui.horizontal(|ui| {
                    ui.label("Provider:");
                    let current_provider = self.gps_map.provider_name.clone();
                    egui::ComboBox::from_id_salt("provider_selector")
                        .selected_text(&current_provider)
                        .show_ui(ui, |ui| {
                            for (name, url) in &self.ctx.map_providers {
                                let is_selected = current_provider == *name;
                                if ui.selectable_label(is_selected, name).clicked() {
                                    self.gps_map.set_provider(name.clone(), url.clone(), ctx);
                                    // Save selection to config
                                    let _ = self.ctx.save_map_selection(name);
                                }
                            }
                        });
                });

                // Location selector dropdown
                ui.horizontal(|ui| {
                    ui.label("Location:");
                    let current_loc = self
                        .gps_map
                        .selected_location
                        .as_ref()
                        .map(|(name, _)| name.clone())
                        .unwrap_or_else(|| "None".to_string());
                    egui::ComboBox::from_id_salt("location_selector")
                        .selected_text(&current_loc)
                        .show_ui(ui, |ui| {
                            if ui.selectable_label(current_loc == "None", "None").clicked() {
                                self.gps_map.selected_location = None;
                            }
                            for (name, point) in &self.ctx.locations {
                                let is_selected = self
                                    .gps_map
                                    .selected_location
                                    .as_ref()
                                    .is_some_and(|(n, _)| n == name);
                                if ui.selectable_label(is_selected, name).clicked() {
                                    self.gps_map.selected_location = Some((name.clone(), *point));
                                }
                            }
                        });
                });

                ui.separator();

                // Display movement info from previous image
                if let Some(ref move_text) = self.gps_map.move_text {
                    ui.horizontal(|ui| {
                        ui.spacing_mut().item_spacing.x = 4.0;
                        ui.label(egui::RichText::new("➡").color(egui::Color32::LIGHT_BLUE));
                        ui.label(
                            egui::RichText::new(move_text)
                                .strong()
                                .color(egui::Color32::LIGHT_BLUE),
                        );
                    });
                    ui.separator();
                }

                // Map area
                let map_rect = ui.available_rect_before_wrap();

                // Get current file's path for highlighting (works in both view mode and duplicate mode)
                let current_path = self
                    .state
                    .groups
                    .get(self.state.current_group_idx)
                    .and_then(|g| g.get(self.state.current_file_idx))
                    .map(|f| f.path.clone());

                // Collect search match paths when search mode is active
                let search_match_paths: Option<rustc_hash::FxHashSet<&std::path::Path>> =
                    if self.state.search_results.is_empty() {
                        None
                    } else {
                        Some(
                            self.state
                                .search_results
                                .iter()
                                .filter_map(|(g_idx, f_idx, _)| {
                                    self.state
                                        .groups
                                        .get(*g_idx)
                                        .and_then(|g| g.get(*f_idx))
                                        .map(|f| f.path.as_path())
                                })
                                .collect(),
                        )
                    };

                // Render the map
                map_clicked_path = super::gps_map::render_gps_map(
                    &mut self.gps_map,
                    ui,
                    map_rect,
                    current_path.as_deref(),
                    search_match_paths.as_ref(),
                );

                // Statistics
                ui.with_layout(egui::Layout::bottom_up(egui::Align::LEFT), |ui| {
                    ui.label(format!("Markers: {}", self.gps_map.markers.len()));
                });
            });

        // Handle map click navigation
        if let Some(clicked_path) = map_clicked_path {
            for (g_idx, group) in self.state.groups.iter().enumerate() {
                if let Some(f_idx) = group.iter().position(|file| file.path == clicked_path) {
                    self.state.current_group_idx = g_idx;
                    self.state.current_file_idx = f_idx;
                    self.dir_selection_idx = None;
                    self.state.selection_changed = true;
                    break;
                }
            }
        }
    }

    fn render_central_image_panel(
        &mut self,
        ui: &mut egui::Ui,
        ctx: &egui::Context,
        current_image_path: Option<PathBuf>,
        current_group_idx: usize,
    ) {
        // In fullscreen the image owns the whole screen: pure black fill and no
        // frame margin, so nothing of the theme's panel colour shows around the
        // picture and available_rect below spans the entire display. Outside
        // fullscreen we leave the frame untouched so it keeps tracking whatever
        // the current theme's default central-panel frame is.
        let mut central_panel = egui::CentralPanel::default();
        if self.state.is_fullscreen {
            central_panel = central_panel.frame(egui::Frame::NONE.fill(egui::Color32::BLACK));
        }

        central_panel.show(ui, |ui| {
            let available_rect = ui.available_rect_before_wrap();
            let legend_current_path = current_image_path.clone();
            let mut gpu_hud_rect: Option<egui::Rect> = None;

            if let Some(path) = current_image_path {
                // 0a. Check Slideshow Shader Transitions (Ken Burns / Swirl Out)
                let is_slideshow_transition = self.state.slideshow_interval.is_some()
                    && !self.state.slideshow_paused
                    && self.slideshow_manager.as_ref().is_some_and(|sm| sm.is_transition_active());

                if is_slideshow_transition
                    && let (Some(sm), Some(rs)) =
                        (self.slideshow_manager.as_mut(), self.render_state.as_ref())
                {
                    sm.render(&rs.queue, &rs.device, ui, available_rect);
                    ctx.request_repaint_after(Duration::from_millis(16));
                } else {
                    // 0b. Check Animation Cache (animated WebP etc.)
                    // Extract animation frame data first to avoid borrow conflicts
                    let anim_frame_info = if let Some(anim) = self.animation_cache.get_mut(&path)
                        && !anim.frames.is_empty()
                    {
                        // Advance frame based on elapsed time
                        let now = Instant::now();
                        let elapsed = now.duration_since(anim.last_frame_time);
                        let current_duration = anim
                            .frame_durations
                            .get(anim.current_frame)
                            .copied()
                            .unwrap_or_else(|| Duration::from_millis(100));

                        if elapsed >= current_duration {
                            anim.current_frame = anim
                                .current_frame
                                .saturating_add(1)
                                .checked_rem(anim.frames.len())
                                .unwrap_or(0);
                            anim.last_frame_time = now;
                        }

                        if let Some(frame) = anim.frames.get(anim.current_frame) {
                            let texture_id = frame.id();
                            let texture_size = frame.resolution_vec2();
                            let next_duration = anim
                                .frame_durations
                                .get(anim.current_frame)
                                .copied()
                                .unwrap_or(current_duration);
                            let last_frame_time = anim.last_frame_time;
                            Some((texture_id, texture_size, next_duration, last_frame_time))
                        } else {
                            None
                        }
                    } else {
                        None
                    };

                    if let Some((texture_id, texture_size, next_duration, last_frame_time)) =
                        anim_frame_info
                    {
                        self.compare.peek_a_held = false;
                        // Animations are always 8-bit, so they stay on the egui path.
                        super::image::render_image_texture(
                            self,
                            ui,
                            super::image::ImageSource::Egui { id: texture_id, size: texture_size },
                            available_rect,
                            current_group_idx,
                            None,
                        );

                        // Schedule repaint for next frame transition
                        let since_last = Instant::now().duration_since(last_frame_time);
                        let remaining = next_duration.saturating_sub(since_last);
                        ctx.request_repaint_after(remaining);
                    } else {
                        let now = Instant::now();
                        let ref_path =
                            self.compare.reference_for(Some(&path)).map(Path::to_path_buf);

                        // Hold Right-Mouse on the image canvas (outside the HUD) to Peek A in-place
                        let pointer_pos = ctx.input(|i| i.pointer.interact_pos());
                        let over_hud = pointer_pos
                            .is_some_and(|p| self.last_hud_rect.is_some_and(|r| r.contains(p)));
                        let in_canvas =
                            pointer_pos.is_some_and(|p| available_rect.contains(p)) && !over_hud;
                        let secondary_down =
                            ctx.input(|i| i.pointer.button_down(egui::PointerButton::Secondary));
                        let can_peek = !self.state.is_any_dialog_open()
                            && !self.show_dir_picker
                            && !self.show_move_input
                            && !self.batch_rename.dialog_open
                            && !self.batch_rename.bulk_tag.open
                            && ref_path.is_some();
                        self.compare.peek_a_held = in_canvas && secondary_down && can_peek;

                        // Determine active GPU comparison shader mode & repaint timing
                        let mut blink_showing_ref = false;
                        let active_diff: Option<(f32, f32)> =
                            if self.compare.peek_a_held && ref_path.is_some() {
                                Some((super::compare::SHADER_DIFF_SHOW_REF, 1.0))
                            } else if ref_path.is_some() {
                                match self.compare.mode {
                                    super::compare::DiffMode::Off => None,
                                    super::compare::DiffMode::SwitchPulse => {
                                        if self.compare.is_pulse_active_or_pending(now) {
                                            ctx.request_repaint_after(Duration::from_millis(16));
                                            Some((
                                                super::compare::SHADER_DIFF_PULSE,
                                                self.compare.pulse_strength(now),
                                            ))
                                        } else {
                                            None
                                        }
                                    },
                                    super::compare::DiffMode::HeatmapOverlay => {
                                        Some((super::compare::SHADER_DIFF_HEATMAP_OVERLAY, 1.0))
                                    },
                                    super::compare::DiffMode::HeatmapIsolated => {
                                        Some((super::compare::SHADER_DIFF_HEATMAP_ISOLATED, 1.0))
                                    },
                                    super::compare::DiffMode::Blink => {
                                        ctx.request_repaint_after(
                                            self.compare.time_until_next_blink(now),
                                        );
                                        if self.compare.blink_showing_ref(now) {
                                            blink_showing_ref = true;
                                            Some((super::compare::SHADER_DIFF_SHOW_REF, 1.0))
                                        } else {
                                            None
                                        }
                                    },
                                }
                            } else {
                                None
                            };

                        let need_gpu = self.gpu_tools.needs_gpu_shader(self.state.lut_enabled)
                            || active_diff.is_some();
                        if need_gpu {
                            self.ensure_gpu_uploaded(&path);
                        }

                        // Prepare dual-texture compare parameters when a diff/peek/blink mode is active
                        let compare_params = if let (Some((shader_mode, strength)), Some(ref_p)) =
                            (active_diff, ref_path.as_deref())
                        {
                            if !self.ensure_gpu_uploaded(ref_p) && !self.is_cached(ref_p) {
                                let (rg, rf) = self
                                    .find_file_location(ref_p)
                                    .unwrap_or((current_group_idx, self.state.current_file_idx));
                                self.enqueue_image_load(ref_p, rg, rf);
                            }
                            if self.gpu_cache.contains_key(&path)
                                && self.gpu_cache.contains_key(ref_p)
                            {
                                self.compare.arm_pulse_if_pending(now);
                            }
                            self.gpu_cache.get(ref_p).map(|ref_gpu| {
                                let (ref_orientation, ref_transform) =
                                    self.file_orientation_and_transform(ref_p);
                                super::image::CompareRenderParams {
                                    ref_bind_group: ref_gpu.bind_group.clone(),
                                    ref_size: ref_gpu.size,
                                    ref_orientation,
                                    ref_transform,
                                    diff_mode: shader_mode,
                                    diff_gain: self.compare.gain,
                                    diff_strength: strength,
                                    diff_threshold: super::compare::DIFF_NOISE_THRESHOLD,
                                }
                            })
                        } else {
                            None
                        };

                        let showing_ref_on_canvas = compare_params.is_some()
                            && (self.compare.peek_a_held || blink_showing_ref);

                        // Forensics overlay: when active (and not temporarily holding Orig or Peek A),
                        // queue background analysis from pixel_cache and render the resulting map.
                        let forensics_display_active = self.forensics.is_active()
                            && !self.forensics.hold_original
                            && !self.compare.peek_a_held;
                        let forensics_src = if forensics_display_active {
                            if let Some(tex) = self.forensics.texture_for(&path) {
                                Some(super::image::ImageSource::Egui {
                                    id: tex.id(),
                                    size: tex.resolution_vec2(),
                                })
                            } else {
                                if let Some(buf) = self.pixel_cache.get(&path) {
                                    let buf = Arc::clone(buf);
                                    self.forensics.ensure_requested(
                                        &path,
                                        &buf,
                                        self.egui_ctx.clone(),
                                    );
                                }
                                None
                            }
                        } else {
                            None
                        };

                        // Wavelet Shadow / HDR enhancement: when active (and not shadowed by
                        // Forensics, Orig/Compare Original, or Peek A), ensure the worker has
                        // decomposed/recomposed the current image and display its texture.
                        let shadow_display_active = !forensics_display_active
                            && self.shadow_enhance.is_active()
                            && !self.shadow_enhance.is_comparing_original()
                            && !self.compare.peek_a_held;
                        let shadow_src = if shadow_display_active {
                            if let Some(buf) = self.pixel_cache.get(&path) {
                                let buf = Arc::clone(buf);
                                self.shadow_enhance.ensure_requested(
                                    &path,
                                    &buf,
                                    self.egui_ctx.clone(),
                                );
                            }
                            self.shadow_enhance.texture_for(&path).map(|tex| {
                                super::image::ImageSource::Egui {
                                    id: tex.id(),
                                    size: tex.resolution_vec2(),
                                }
                            })
                        } else {
                            None
                        };

                        if let Some(src) = forensics_src.or(shadow_src) {
                            super::image::render_image_texture(
                                self,
                                ui,
                                src,
                                available_rect,
                                current_group_idx,
                                None,
                            );
                        } else if let Some(src) = self.gpu_cache.get(&path).map(|gpu| {
                            // Cloned out of the map so the borrow of self ends here and
                            // render_image_texture can take &mut self.
                            super::image::ImageSource::Gpu {
                                bind_group: gpu.bind_group.clone(),
                                size: gpu.size,
                            }
                        }) {
                            // 1a. GPU shader texture (10/16-bit deep or 8-bit with LUT/inspection/diff)
                            super::image::render_image_texture(
                                self,
                                ui,
                                src,
                                available_rect,
                                current_group_idx,
                                compare_params,
                            );
                        } else if let Some(src) = self.raw_cache.get(&path).map(|texture| {
                            super::image::ImageSource::Egui {
                                id: texture.id(),
                                size: texture.resolution_vec2(),
                            }
                        }) {
                            // 1b. 8-bit egui texture
                            super::image::render_image_texture(
                                self,
                                ui,
                                src,
                                available_rect,
                                current_group_idx,
                                None,
                            );
                        } else if let Some(
                            LoadFailureState::Unreadable { message: err_msg, .. }
                            | LoadFailureState::Permanent { message: err_msg },
                        ) = self.failed_images.get(&path)
                        {
                            // 2. Failed to load - display error message
                            ui.centered_and_justified(|ui| {
                                ui.vertical_centered(|ui| {
                                    ui.add_space(20.0);
                                    ui.label(
                                        egui::RichText::new("⚠ Failed to load image")
                                            .size(18.0)
                                            .color(egui::Color32::from_rgb(255, 160, 0)),
                                    );
                                    ui.add_space(10.0);
                                    ui.label(
                                        egui::RichText::new(err_msg)
                                            .size(14.0)
                                            .color(egui::Color32::LIGHT_GRAY),
                                    );
                                    ui.add_space(10.0);
                                    ui.label(
                                        egui::RichText::new(
                                            path.file_name().unwrap_or_default().to_string_lossy(),
                                        )
                                        .size(12.0)
                                        .color(egui::Color32::DARK_GRAY),
                                    );
                                });
                            });
                        } else {
                            // 3. Not in cache and not failed? It's loading (or waiting on transient retry).
                            ui.centered_and_justified(|ui| {
                                ui.spinner();
                                ui.label("Loading...");
                            });

                            // Trigger load if missed (failsafe)
                            self.enqueue_image_load(
                                &path,
                                current_group_idx,
                                self.state.current_file_idx,
                            );
                        }

                        // Analyzing indicator while forensics computes in the background
                        if forensics_display_active && self.forensics.is_pending(&path) {
                            super::forensics::render_forensics_analyzing_badge(
                                ui,
                                available_rect,
                                self.forensics.mode,
                            );
                        } else if forensics_display_active
                            && let Some(inset_tex) = self.forensics.spectrum_inset_for(&path)
                        {
                            super::forensics::render_spectrum_inset(ui, available_rect, inset_tex);
                        } else if shadow_display_active
                            && self.shadow_enhance.is_computing_layers(&path)
                        {
                            super::shadow_enhance::render_shadow_computing_badge(
                                ui,
                                available_rect,
                                self.shadow_enhance.preset,
                            );
                        }

                        // Compact top-left A/B indicator during Peek A or Blink Comparator
                        if let Some(ref ref_p) = ref_path {
                            if showing_ref_on_canvas {
                                let tag = if self.compare.peek_a_held {
                                    if self.compare.is_pinned_a(ref_p) {
                                        "PEEK [A]"
                                    } else {
                                        "PEEK [PREV]"
                                    }
                                } else if self.compare.is_pinned_a(ref_p) {
                                    "BLINK [A]"
                                } else {
                                    "BLINK [PREV]"
                                };
                                super::compare::render_compare_canvas_badge(
                                    ui,
                                    available_rect,
                                    tag,
                                    ref_p,
                                    egui::Color32::from_rgb(90, 220, 255),
                                );
                            } else if self.compare.mode == super::compare::DiffMode::Blink {
                                let tag = if self.compare.is_pinned_a(&path) {
                                    "BLINK [A]"
                                } else {
                                    "BLINK [B]"
                                };
                                super::compare::render_compare_canvas_badge(
                                    ui,
                                    available_rect,
                                    tag,
                                    &path,
                                    egui::Color32::from_rgb(255, 210, 90),
                                );
                            }
                        }
                    }
                }

                // Filename Overlay
                if self.state.is_fullscreen {
                    let name = path.file_name().unwrap_or_default().to_string_lossy();
                    let overlay_rect = egui::Rect::from_min_size(
                        egui::pos2(available_rect.min.x + 10.0, available_rect.max.y - 25.0),
                        egui::vec2(available_rect.width() - 20.0, 20.0),
                    );
                    ui.put(
                        overlay_rect,
                        egui::Label::new(
                            egui::RichText::new(name)
                                .size(12.0)
                                .color(egui::Color32::WHITE)
                                .background_color(egui::Color32::from_black_alpha(150)),
                        ),
                    );
                }

                // Histogram Overlay (toggle with 'I' key)
                if self.histogram_mode > 0 {
                    super::image::render_histogram(self, ui, available_rect, &path);
                }

                // EXIF Info Overlay (toggle with 'E' key)
                if self.show_exif {
                    super::image::render_exif(self, ui, available_rect, &path);
                }

                // Translucent top-right GPU Tools HUD (LUT, Peaking, Zebras+EV, Eyedropper, Compare/Diff, Forensics)
                let lut_active = self.state.has_lut && self.state.lut_enabled;
                let lut_name = self.state.lut_names.get(self.state.lut_index).map(String::as_str);
                let lut_count = self.lut_gpu_resources.len();
                let hud_actions = super::gpu_tools::render_gpu_tools_hud(
                    ui,
                    available_rect,
                    &mut self.gpu_tools,
                    &mut self.compare,
                    &mut self.forensics,
                    &mut self.shadow_enhance,
                    Some(path.as_path()),
                    lut_active,
                    lut_name,
                    lut_count,
                );
                gpu_hud_rect = hud_actions.hud_rect;
                self.last_hud_rect = hud_actions.hud_rect;
                if hud_actions.cycle_lut && !self.state.lut_names.is_empty() {
                    self.state.handle_input(InputIntent::CycleLut);
                } else if hud_actions.prev_lut && !self.state.lut_names.is_empty() {
                    let n = self.state.lut_names.len();
                    self.state.lut_index =
                        self.state.lut_index.checked_sub(1).unwrap_or(n.saturating_sub(1));
                    if let Some(name) = self.state.lut_names.get(self.state.lut_index) {
                        self.set_status(format!("3D LUT: {name}"), false);
                    }
                }
                if hud_actions.clear_pin_a {
                    self.compare.clear_pin_a();
                    self.set_status("Compare reference [A] unpinned.".to_string(), false);
                }
                if let Some(selected_mode) = hud_actions.diff_mode_selected {
                    self.compare.set_mode(selected_mode, Some(&path), Instant::now());
                    self.set_status(format!("Diff Mode: {}", selected_mode.full_name()), false);
                    ctx.request_repaint();
                }
                if hud_actions.toggle_ab {
                    self.toggle_compare_ab();
                    ctx.request_repaint();
                }
                if let Some(selected_forensics) = hud_actions.forensics_mode_selected {
                    self.forensics.set_mode(selected_forensics);
                    self.set_status(
                        format!("Forensics: {}", selected_forensics.full_name()),
                        false,
                    );
                    ctx.request_repaint();
                }
                if let Some(selected_shadow) = hud_actions.shadow_preset_selected {
                    self.shadow_enhance.apply_preset(selected_shadow);
                    self.set_status(
                        format!("Shadow Contrast: {}", selected_shadow.full_name()),
                        false,
                    );
                    ctx.request_repaint();
                }
                if hud_actions.shadow_export_clicked {
                    if let Some(buf) = self.pixel_cache.get(&path) {
                        let buf = Arc::clone(buf);
                        self.shadow_enhance.request_export(&path, &buf, self.egui_ctx.clone());
                        self.set_status("Exporting shadow-enhanced PNG...".to_string(), false);
                    } else {
                        self.set_status(
                            "Image pixels not yet loaded for export.".to_string(),
                            true,
                        );
                    }
                }

                // Pixel Inspector / Eyedropper reticle & readout card
                if self.gpu_tools.eyedropper != super::gpu_tools::EyedropperMode::Off
                    && let Some(placement) = self.last_image_placement
                    && let Some(buf) = self.pixel_cache.get(&path)
                    && let Some((hex, status)) = super::gpu_tools::render_eyedropper_overlay(
                        ui,
                        available_rect,
                        placement,
                        buf,
                        self.gpu_tools.eyedropper,
                        hud_actions.hud_rect,
                    )
                {
                    ctx.copy_text(hex);
                    self.set_status(status, false);
                }
            } else {
                self.last_hud_rect = None;
                ui.centered_and_justified(|ui| ui.label("No image selected"));
            }

            // Optional top-right Rename Tag Legend HUD (shown when prefixes are defined or files
            // are tagged and the Batch Rename dialog is closed).
            let legend_actions = super::batch_rename::render_tag_legend_hud(
                ui,
                available_rect,
                gpu_hud_rect,
                &mut self.batch_rename,
                legend_current_path.as_deref(),
            );
            if let Some(lr) = legend_actions.hud_rect {
                self.last_hud_rect = Some(match self.last_hud_rect {
                    Some(existing) => existing.union(lr),
                    None => lr,
                });
            }
            if let Some(tag) = legend_actions.toggle_tag {
                self.toggle_rename_tag_current(tag);
            }
            if let Some(force_all) = legend_actions.open_dialog_force_all {
                let has_marked = !self.state.marked_for_deletion.is_empty();
                self.batch_rename.open_dialog(force_all, has_marked);
            }
            if legend_actions.undo_clicked {
                self.perform_undo_batch_rename();
            }
        });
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

        // Gate on ppp > 0.0 (was ppp > 1.0, which silently disabled saves whenever
        // font_scale is at the default 1.0). Saving at ppp=1.0 is fine because
        // physical pixels == logical points in that case.
        if size.0 > 100 && size.1 > 100 && ppp > 0.0 && ppp.is_finite() && !is_maximized {
            self.last_window_size = Some(size);
        }
    }
}

impl eframe::App for GuiApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        // egui 0.34 deprecated App::update in favor of App::ui (which provides
        // a root &mut Ui). We bind ctx from ui.ctx() so the rest of the body —
        // and all closures below — keep using `ctx: &egui::Context` unchanged.
        // ctx_owned keeps the cloned Context alive for the whole frame; ctx is
        // just a reference into it.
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
        self.poll_dir_scan_results(ctx);
        self.poll_enrichment_results();
        self.poll_similar_hashing_results(ctx);

        self.check_reload(ctx);
        self.perform_preload(ctx);
        self.poll_pending_retries(ctx);

        let intent = RefCell::new(None::<InputIntent>);

        // Handle input and dialogs
        super::dialogs::handle_input(self, ctx, &intent, &mut force_panel_resize);
        super::dialogs::handle_dialogs(self, ctx, &mut force_panel_resize, &intent);

        // Handle RefreshDirCache (Ctrl+L) - preserves resolution data
        if let Some(InputIntent::RefreshDirCache) = *intent.borrow() {
            self.handle_refresh_intent();
        }

        // --- RENDER ---
        let current_image_path = self.state.get_current_image_path().cloned();
        if self.compare.observe_current(current_image_path.as_deref(), Instant::now())
            && self.compare.mode == super::compare::DiffMode::SwitchPulse
        {
            ctx.request_repaint();
        }
        let current_group_idx = self.state.current_group_idx;
        let current_view_mode =
            *self.group_views.get(&current_group_idx).unwrap_or(&GroupViewState::default());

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

                // Pinned Find Similar banner (stays above the ScrollArea while scrolling)
                if self.similar_filter.is_some() {
                    let active_count = self.state.groups.first().map_or(0, Vec::len);
                    let selected_path = self.state.get_current_image_path().cloned();
                    let (exit_req, repivot_req, thresh_changed) =
                        if let Some(ref mut filter) = self.similar_filter {
                            let selected_is_anchor = selected_path
                                .as_deref()
                                .is_some_and(|p| p == filter.anchor_path.as_path());
                            super::similar::render_similar_banner(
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
                // We're the authoritative source for panel_width now.
            }
        }

        // GPS Map Panel (right side, when visible)
        self.render_gps_map_panel(ui, ctx);

        // Timeline / Date Scrubber Panel (bottom of image canvas, above status bar)
        self.render_timeline_panel(ui);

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gui::image::ImageLoadFailure;

    fn make_test_app(
        temp_dir: &std::path::Path,
        view_flatten: bool,
        files: Vec<PathBuf>,
    ) -> Result<(GuiApp, Receiver<super::super::image::ImageLoadRequest>), Box<dyn std::error::Error>>
    {
        let ctx = AppContext::open_for_test(&temp_dir.join("test.redb"), [7u8; 32])?;
        let group: Vec<FileMetadata> = files
            .into_iter()
            .enumerate()
            .map(|(i, path)| FileMetadata {
                path,
                size: 128,
                modified: Timestamp::UNIX_EPOCH,
                pdqhash: None,
                pdq_quality: None,
                resolution: None,
                content_hash: [0u8; 32],
                pixel_hash: None,
                orientation: 1,
                gps_pos: None,
                unique_file_id: i as u128 + 1,
                exif_timestamp: None,
            })
            .collect();

        let mut state = AppState::new(
            vec![group],
            vec![GroupInfo { max_dist: 0, status: GroupStatus::None }],
            false,
            false,
            "name".to_string(),
            HashMap::new(),
        );
        state.view_mode = true;
        state.view_mode_flatten = view_flatten;

        let scan_config = ScanConfig {
            paths: vec![temp_dir.to_string_lossy().to_string()],
            rehash: false,
            similarity: 0,
            group_by: "name".to_string(),
            group_sort: GroupSortOrder::default(),
            identical_first: true,
            extensions: Vec::new(),
            ignore_same_stem: false,
            calc_pixel_hash: false,
        };

        let mut app = GuiApp::from_parts(ctx, state, scan_config, false);
        // Replace preload channel with a test channel so we can observe enqueued requests directly.
        let (test_tx, test_rx) = unbounded();
        app.image_preload_tx = test_tx;
        Ok((app, test_rx))
    }

    #[test]
    fn enqueue_image_load_does_not_strand_path_in_raw_loading()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let img = dir.path().join("secret.jpg");
        let (mut app, rx) = make_test_app(dir.path(), false, vec![img.clone()])?;

        let now = Instant::now();
        app.failed_images.insert(
            img.clone(),
            LoadFailureState::Unreadable {
                message: "Failed to read file: permission denied".to_string(),
                next_probe: now + UNREADABLE_PROBE_INTERVAL,
                g_idx: 0,
                f_idx: 0,
            },
        );

        assert!(!app.enqueue_image_load(&img, 0, 0));
        assert!(
            !app.raw_loading.contains(&img),
            "rejected enqueue must not strand path in raw_loading"
        );
        assert!(rx.try_recv().is_err());

        // Once failure state is cleared, enqueue succeeds and records in raw_loading.
        app.failed_images.remove(&img);
        assert!(app.enqueue_image_load(&img, 0, 0));
        assert!(app.raw_loading.contains(&img));
        let (queued_path, g_idx, f_idx) = rx.try_recv()?;
        assert_eq!(queued_path, img);
        assert_eq!((g_idx, f_idx), (0, 0));

        // Duplicate enqueue while in-flight is suppressed.
        assert!(!app.enqueue_image_load(&img, 0, 0));
        assert!(rx.try_recv().is_err());
        Ok(())
    }

    #[test]
    fn unreadable_file_retries_automatically_in_view_and_flatten_modes()
    -> Result<(), Box<dyn std::error::Error>> {
        for view_flatten in [false, true] {
            let dir = tempfile::tempdir()?;
            let img = dir.path().join("locked.jpg");
            let (mut app, rx) = make_test_app(dir.path(), view_flatten, vec![img.clone()])?;
            let t0 = Instant::now();

            app.failed_images.insert(
                img.clone(),
                LoadFailureState::Unreadable {
                    message: "Failed to read file: Permission denied".to_string(),
                    next_probe: t0 + UNREADABLE_PROBE_INTERVAL,
                    g_idx: 0,
                    f_idx: 0,
                },
            );
            app.histogram_pending.insert(img.clone());
            app.cached_exif = Some((img.clone(), Vec::new()));

            // Before deadline: does not probe and schedules wakeup.
            let mut probe_calls = 0usize;
            let (triggered, wakeup) =
                app.poll_pending_retries_at(t0 + Duration::from_millis(200), |_| {
                    probe_calls += 1;
                    Ok(())
                });
            assert!(!triggered);
            assert_eq!(probe_calls, 0);
            assert!(wakeup.is_some_and(|d| d <= UNREADABLE_PROBE_INTERVAL));
            assert!(rx.try_recv().is_err());

            // At deadline, still unreadable: stays Unreadable, advances next_probe, does not enqueue.
            let t1 = t0 + UNREADABLE_PROBE_INTERVAL;
            let (triggered, wakeup) = app.poll_pending_retries_at(t1, |_| {
                probe_calls += 1;
                Err(std::io::Error::new(std::io::ErrorKind::PermissionDenied, "denied"))
            });
            assert!(!triggered);
            assert_eq!(probe_calls, 1);
            assert_eq!(wakeup, Some(UNREADABLE_PROBE_INTERVAL));
            assert!(matches!(
                app.failed_images.get(&img),
                Some(LoadFailureState::Unreadable { .. })
            ));
            assert!(rx.try_recv().is_err());

            // Next deadline, now readable: clears failure/stale caches and enqueues image load.
            let t2 = t1 + UNREADABLE_PROBE_INTERVAL;
            let (triggered, wakeup) = app.poll_pending_retries_at(t2, |_| {
                probe_calls += 1;
                Ok(())
            });
            assert!(triggered);
            assert_eq!(probe_calls, 2);
            assert!(wakeup.is_none());
            assert!(!app.failed_images.contains_key(&img));
            assert!(!app.histogram_pending.contains(&img));
            assert!(app.cached_exif.is_none());
            assert!(app.raw_loading.contains(&img));
            let (queued_path, g_idx, f_idx) = rx.try_recv()?;
            assert_eq!(queued_path, img);
            assert_eq!((g_idx, f_idx), (0, 0));
        }
        Ok(())
    }

    #[test]
    fn unreadable_file_off_active_window_is_not_probed_until_active()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let current_img = dir.path().join("a.jpg");
        let far_img = dir.path().join("z.jpg");
        let (mut app, rx) =
            make_test_app(dir.path(), true, vec![current_img.clone(), far_img.clone()])?;
        let t0 = Instant::now();

        if let Ok(mut w) = app.active_window.write() {
            w.insert(current_img);
        }
        app.failed_images.insert(
            far_img.clone(),
            LoadFailureState::Unreadable {
                message: "Permission denied".to_string(),
                next_probe: t0,
                g_idx: 0,
                f_idx: 1,
            },
        );

        let mut probed = Vec::new();
        let (triggered, wakeup) = app.poll_pending_retries_at(t0 + Duration::from_secs(5), |p| {
            probed.push(p.to_path_buf());
            Ok(())
        });
        assert!(!triggered);
        assert!(wakeup.is_none());
        assert!(probed.is_empty());

        // Once far_img becomes active, it is probed and enqueued immediately.
        if let Ok(mut w) = app.active_window.write() {
            w.insert(far_img.clone());
        }
        let (triggered, _) = app.poll_pending_retries_at(t0 + Duration::from_secs(5), |p| {
            probed.push(p.to_path_buf());
            Ok(())
        });
        assert!(triggered);
        assert_eq!(probed, vec![far_img.clone()]);
        assert_eq!(rx.try_recv()?.0, far_img);
        Ok(())
    }

    #[test]
    fn unreadable_file_promotes_to_permanent_if_missing() -> Result<(), Box<dyn std::error::Error>>
    {
        let dir = tempfile::tempdir()?;
        let img = dir.path().join("vanished.jpg");
        let (mut app, rx) = make_test_app(dir.path(), true, vec![img.clone()])?;
        let t0 = Instant::now();

        app.failed_images.insert(
            img.clone(),
            LoadFailureState::Unreadable {
                message: "Permission denied".to_string(),
                next_probe: t0,
                g_idx: 0,
                f_idx: 0,
            },
        );

        let (triggered, wakeup) = app.poll_pending_retries_at(t0, |_| {
            Err(std::io::Error::new(std::io::ErrorKind::NotFound, "not found"))
        });
        assert!(!triggered);
        assert!(wakeup.is_none());
        assert!(matches!(app.failed_images.get(&img), Some(LoadFailureState::Permanent { .. })));
        assert!(rx.try_recv().is_err());
        Ok(())
    }

    #[test]
    fn transient_failure_retries_until_cap_then_becomes_permanent()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let img = dir.path().join("truncated.jpg");
        let (mut app, _preload_rx) = make_test_app(dir.path(), false, vec![img.clone()])?;
        let (res_tx, res_rx) = unbounded();
        app.image_preload_rx = res_rx;
        let egui_ctx = egui::Context::default();

        for attempt in 1..=MAX_TRANSIENT_RETRIES {
            res_tx.send((
                (img.clone(), 0, 0),
                ImageLoadResult::Failed(ImageLoadFailure {
                    kind: ImageLoadFailureKind::Transient,
                    message: "Premature EOF".to_string(),
                }),
            ))?;
            app.poll_image_preload_results(&egui_ctx);
            assert!(
                matches!(app.failed_images.get(&img), Some(LoadFailureState::Transient { .. })),
                "attempt {attempt} should schedule transient retry"
            );
        }

        // One more failure exceeds MAX_TRANSIENT_RETRIES and promotes to Permanent.
        res_tx.send((
            (img.clone(), 0, 0),
            ImageLoadResult::Failed(ImageLoadFailure {
                kind: ImageLoadFailureKind::Transient,
                message: "Premature EOF".to_string(),
            }),
        ))?;
        app.poll_image_preload_results(&egui_ctx);
        assert!(matches!(app.failed_images.get(&img), Some(LoadFailureState::Permanent { .. })));
        Ok(())
    }

    #[test]
    fn fs_metadata_event_clears_unreadable_and_resets_preload()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let locked = dir.path().join("locked.jpg");
        let (mut app, _rx) = make_test_app(dir.path(), false, vec![locked.clone()])?;
        let (fs_tx, fs_rx) = channel();
        app.fs_event_rx = Some(fs_rx);
        app.last_preload_pos = Some((0, 0));
        app.failed_images.insert(
            locked.clone(),
            LoadFailureState::Unreadable {
                message: "Permission denied".to_string(),
                next_probe: Instant::now() + UNREADABLE_PROBE_INTERVAL,
                g_idx: 0,
                f_idx: 0,
            },
        );

        let mut event = notify::Event::new(notify::EventKind::Modify(
            notify::event::ModifyKind::Metadata(notify::event::MetadataKind::Permissions),
        ));
        event.paths.push(locked.clone());
        fs_tx.send(Ok(event))?;

        let egui_ctx = egui::Context::default();
        app.check_fs_events(&egui_ctx);

        assert!(!app.failed_images.contains_key(&locked));
        assert!(app.last_preload_pos.is_none());
        Ok(())
    }

    #[test]
    fn should_wake_for_fs_event_filters_access_time_and_wakes_on_metadata_permissions() {
        let perms = notify::Event::new(notify::EventKind::Modify(
            notify::event::ModifyKind::Metadata(notify::event::MetadataKind::Permissions),
        ));
        assert!(should_wake_for_fs_event(&Ok(perms)));

        let atime = notify::Event::new(notify::EventKind::Modify(
            notify::event::ModifyKind::Metadata(notify::event::MetadataKind::AccessTime),
        ));
        assert!(!should_wake_for_fs_event(&Ok(atime)));

        let close_write = notify::Event::new(notify::EventKind::Access(
            notify::event::AccessKind::Close(notify::event::AccessMode::Write),
        ));
        assert!(should_wake_for_fs_event(&Ok(close_write)));

        let open = notify::Event::new(notify::EventKind::Access(notify::event::AccessKind::Open(
            notify::event::AccessMode::Read,
        )));
        assert!(!should_wake_for_fs_event(&Ok(open)));
    }

    #[cfg(unix)]
    #[test]
    fn view_and_flatten_scans_include_unreadable_file_and_retry_loads_after_chmod()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::PermissionsExt;

        struct RestoreModeGuard {
            path: PathBuf,
        }
        impl Drop for RestoreModeGuard {
            fn drop(&mut self) {
                let _ =
                    std::fs::set_permissions(&self.path, std::fs::Permissions::from_mode(0o644));
            }
        }

        let dir = tempfile::tempdir()?;
        let sub = dir.path().join("sub");
        std::fs::create_dir(&sub)?;
        let img_path = sub.join("secret.png");
        let img = image::RgbImage::from_pixel(2, 2, image::Rgb([100, 150, 200]));
        img.save(&img_path)?;
        let canonical_img = img_path.canonicalize()?;

        let _guard = RestoreModeGuard { path: canonical_img.clone() };
        std::fs::set_permissions(&canonical_img, std::fs::Permissions::from_mode(0o000))?;

        // Root ignores mode 000 on Unix; skip when running as root.
        if std::fs::File::open(&canonical_img).is_ok() {
            return Ok(());
        }

        let ctx = AppContext::open_for_test(&dir.path().join("scan.redb"), [9u8; 32])?;

        // 1. --view scan (spawn_background_dir_scan) includes unreadable file
        let (view_tx, view_rx) = unbounded();
        let (_subdirs, view_count) =
            scanner::spawn_background_dir_scan(sub.clone(), "name".to_string(), &ctx, view_tx);
        assert_eq!(view_count, 1);
        let view_files: Vec<FileMetadata> = view_rx.into_iter().flatten().collect();
        assert_eq!(view_files.len(), 1);
        assert_eq!(view_files.first().map(|f| f.path.as_path()), Some(canonical_img.as_path()));

        // 2. --view-flatten scan (spawn_background_flatten_scan) includes unreadable file
        let (flat_tx, flat_rx) = unbounded();
        let flat_count = scanner::spawn_background_flatten_scan(
            &[dir.path().to_string_lossy().to_string()],
            "name".to_string(),
            &ctx,
            flat_tx,
            None,
        );
        assert_eq!(flat_count, 1);
        let flat_files: Vec<FileMetadata> = flat_rx.into_iter().flatten().collect();
        assert_eq!(flat_files.len(), 1);
        assert_eq!(flat_files.first().map(|f| f.path.as_path()), Some(canonical_img.as_path()));

        // 3. End-to-end retry with real File::open probe + real image loader pool
        let (mut app, _dummy_rx) = make_test_app(dir.path(), true, vec![canonical_img.clone()])?;
        let gui_cfg = crate::configs::GuiConfig::default();
        let (loader_tx, loader_rx) = super::super::image::spawn_image_loader_pool(
            false,
            [0u8; 32],
            crate::db::PaletteConfig::from_gui_config(&gui_cfg),
            crate::db::HdrConfig::from_gui_config(&gui_cfg),
            Arc::new(AtomicBool::new(false)),
            Arc::new(super::super::image::DeepColorCaps::default()),
        );
        app.image_preload_tx = loader_tx;
        app.image_preload_rx = loader_rx;
        let egui_ctx = egui::Context::default();

        // Initial load fails with PermissionDenied -> Unreadable state
        assert!(app.enqueue_image_load(&canonical_img, 0, 0));
        let deadline = Instant::now() + Duration::from_secs(5);
        while app.failed_images.is_empty() && Instant::now() < deadline {
            app.poll_image_preload_results(&egui_ctx);
            thread::sleep(Duration::from_millis(10));
        }
        assert!(matches!(
            app.failed_images.get(&canonical_img),
            Some(LoadFailureState::Unreadable { .. })
        ));

        // Probe while still 000 keeps it Unreadable
        let probe_time = Instant::now() + UNREADABLE_PROBE_INTERVAL + Duration::from_millis(10);
        let (triggered, wakeup) =
            app.poll_pending_retries_at(probe_time, |p| std::fs::File::open(p).map(|_| ()));
        assert!(!triggered);
        assert_eq!(wakeup, Some(UNREADABLE_PROBE_INTERVAL));

        // Make readable -> probe detects it, enqueues load, worker returns Loaded
        std::fs::set_permissions(&canonical_img, std::fs::Permissions::from_mode(0o644))?;
        let next_probe_time = probe_time + UNREADABLE_PROBE_INTERVAL + Duration::from_millis(10);
        let (triggered, _) =
            app.poll_pending_retries_at(next_probe_time, |p| std::fs::File::open(p).map(|_| ()));
        assert!(triggered);
        assert!(!app.failed_images.contains_key(&canonical_img));

        let deadline = Instant::now() + Duration::from_secs(5);
        while !app.is_cached(&canonical_img) && Instant::now() < deadline {
            app.poll_image_preload_results(&egui_ctx);
            thread::sleep(Duration::from_millis(10));
        }
        assert!(app.is_cached(&canonical_img), "image should load automatically once readable");
        Ok(())
    }

    #[test]
    fn selection_snapshot_follows_external_rename_by_file_id() {
        let make_file = |name: &str, id: u128| FileMetadata {
            path: PathBuf::from(format!("/tmp/{name}")),
            size: 100,
            modified: Timestamp::UNIX_EPOCH,
            pdqhash: None,
            pdq_quality: None,
            resolution: None,
            content_hash: [0u8; 32],
            pixel_hash: None,
            orientation: 1,
            gps_pos: None,
            unique_file_id: id,
            exif_timestamp: None,
        };

        // c.jpg (selected, idx 0) renamed to z.jpg while h.webp remains -> follows z.jpg (idx 1)
        let before = vec![make_file("c.jpg", 100), make_file("h.webp", 200)];
        let snap = SelectionSnapshot::capture(&before, 0);
        let after_rename = vec![make_file("h.webp", 200), make_file("z.jpg", 100)];
        assert_eq!(snap.as_ref().and_then(|s| s.resolve_index(&after_rename)), Some(1));

        // Swap/chain rename: c.jpg -> z.jpg AND h.webp -> c.jpg -> still follows z.jpg (FileId 100)
        let after_swap = vec![make_file("c.jpg", 200), make_file("z.jpg", 100)];
        assert_eq!(snap.as_ref().and_then(|s| s.resolve_index(&after_swap)), Some(1));

        // Atomic save-and-replace: c.jpg gets a brand-new FileId 300 while old FileId 100 is gone
        let after_replace = vec![make_file("c.jpg", 300), make_file("h.webp", 200)];
        assert_eq!(snap.as_ref().and_then(|s| s.resolve_index(&after_replace)), Some(0));

        // Hardlink case: c.jpg + link.jpg both share FileId 100; renaming c.jpg -> z.jpg follows z.jpg
        let before_hl =
            vec![make_file("c.jpg", 100), make_file("h.webp", 200), make_file("link.jpg", 100)];
        let snap_hl = SelectionSnapshot::capture(&before_hl, 0);
        let after_hl_rename =
            vec![make_file("h.webp", 200), make_file("link.jpg", 100), make_file("z.jpg", 100)];
        assert_eq!(snap_hl.as_ref().and_then(|s| s.resolve_index(&after_hl_rename)), Some(2));

        // Deleted file -> returns None so caller clamps index
        let after_delete = vec![make_file("h.webp", 200)];
        assert_eq!(snap.as_ref().and_then(|s| s.resolve_index(&after_delete)), None);
    }

    #[test]
    fn refresh_dir_cache_follows_external_rename_and_migrates_state()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let c_path = dir.path().join("c.jpg");
        let h_path = dir.path().join("h.webp");
        let z_path = dir.path().join("z.jpg");
        std::fs::write(&c_path, b"img-c")?;
        std::fs::write(&h_path, b"img-h")?;
        let c_canon = c_path.canonicalize()?;
        let h_canon = h_path.canonicalize()?;

        let (mut app, _rx) = make_test_app(dir.path(), false, Vec::new())?;
        app.current_dir = Some(dir.path().canonicalize()?);
        app.view_mode_sort = Some("name".to_string());
        app.refresh_dir_cache(true);

        // Initially c.jpg is at index 0 and h.webp is at index 1.
        app.state.current_file_idx = 0;
        assert_eq!(
            app.state.get_current_image_path().map(PathBuf::as_path),
            Some(c_canon.as_path())
        );

        // Populate path-keyed caches/state for c.jpg before external rename.
        let egui_ctx = egui::Context::default();
        let tex = egui_ctx.load_texture(
            "test_c",
            egui::ColorImage::new([1, 1], vec![egui::Color32::RED]),
            Default::default(),
        );
        app.raw_cache.insert(c_canon.clone(), tex);
        app.state.marked_for_deletion.insert(c_canon.clone());
        app.cached_exif = Some((c_canon.clone(), vec![("Make".to_string(), "Cam".to_string())]));
        app.gps_map.add_marker(c_canon.clone(), 60.0, 24.0, None);

        // Simulate RenameMode::From arriving before debounce — must keep raw_cache intact.
        let (fs_tx, fs_rx) = channel();
        app.fs_event_rx = Some(fs_rx);
        let mut from_evt = notify::Event::new(notify::EventKind::Modify(
            notify::event::ModifyKind::Name(notify::event::RenameMode::From),
        ));
        from_evt.paths.push(c_canon.clone());
        fs_tx.send(Ok(from_evt))?;
        app.last_fs_refresh = Instant::now(); // keep within debounce window
        app.check_fs_events(&egui_ctx);
        assert!(
            app.raw_cache.contains_key(&c_canon),
            "RenameMode::From must not evict cached texture before refresh_dir_cache migrates it"
        );

        // Perform the real external rename: c.jpg -> z.jpg.
        std::fs::rename(&c_canon, &z_path)?;
        let z_canon = z_path.canonicalize()?;

        // Refresh directory cache and verify selection stays on z.jpg (index 1, after h.webp).
        app.refresh_dir_cache(true);
        assert_eq!(app.state.current_file_idx, 1);
        assert_eq!(
            app.state.get_current_image_path().map(PathBuf::as_path),
            Some(z_canon.as_path())
        );
        assert_eq!(
            app.state.groups.first().and_then(|g| g.first()).map(|f| f.path.as_path()),
            Some(h_canon.as_path())
        );

        // Verify caches and path-keyed metadata migrated from c.jpg to z.jpg.
        assert!(!app.raw_cache.contains_key(&c_canon));
        assert!(app.raw_cache.contains_key(&z_canon));
        assert!(!app.state.marked_for_deletion.contains(&c_canon));
        assert!(app.state.marked_for_deletion.contains(&z_canon));
        assert_eq!(app.cached_exif.as_ref().map(|(p, _)| p.as_path()), Some(z_canon.as_path()));
        assert!(app.gps_map.get_marker_by_path(&c_canon).is_none());
        assert!(app.gps_map.get_marker_by_path(&z_canon).is_some());
        Ok(())
    }

    #[test]
    fn flatten_refresh_follows_external_rename_by_file_id() -> Result<(), Box<dyn std::error::Error>>
    {
        let dir = tempfile::tempdir()?;
        let sub = dir.path().join("sub");
        std::fs::create_dir(&sub)?;
        let c_path = sub.join("c.jpg");
        let h_path = sub.join("h.webp");
        let z_path = sub.join("z.jpg");
        std::fs::write(&c_path, b"img-c")?;
        std::fs::write(&h_path, b"img-h")?;
        let c_canon = c_path.canonicalize()?;
        let h_canon = h_path.canonicalize()?;

        let c_id = crate::fileops::get_file_key(&c_canon).ok_or("missing file id for c.jpg")?;
        let h_id = crate::fileops::get_file_key(&h_canon).ok_or("missing file id for h.webp")?;

        let (mut app, _rx) =
            make_test_app(dir.path(), true, vec![c_canon.clone(), h_canon.clone()])?;
        if let Some(group) = app.state.groups.first_mut() {
            if let Some(f0) = group.get_mut(0) {
                f0.unique_file_id = c_id;
            }
            if let Some(f1) = group.get_mut(1) {
                f1.unique_file_id = h_id;
            }
        }
        app.view_mode_sort = Some("name".to_string());
        app.state.current_file_idx = 0;

        // Rename externally: c.jpg -> z.jpg, then trigger flatten refresh (Ctrl+L).
        std::fs::rename(&c_canon, &z_path)?;
        let z_canon = z_path.canonicalize()?;
        app.handle_refresh_intent();

        // Poll until background flatten scan completes.
        let egui_ctx = egui::Context::default();
        let deadline = Instant::now() + Duration::from_secs(5);
        while app.dir_scan_rx.is_some() && Instant::now() < deadline {
            app.poll_dir_scan_results(&egui_ctx);
            thread::sleep(Duration::from_millis(10));
        }

        assert_eq!(app.state.current_file_idx, 1);
        assert_eq!(
            app.state.get_current_image_path().map(PathBuf::as_path),
            Some(z_canon.as_path())
        );
        Ok(())
    }

    #[test]
    fn batch_rename_updates_groups_marks_and_tags() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let p_old = dir.path().join("img_old.jpg");
        let p_new = dir.path().join("img_new.jpg");
        let p_cat2 = dir.path().join("other.png");
        std::fs::write(&p_old, b"old-bytes")?;
        std::fs::write(&p_new, b"new-bytes")?;
        std::fs::write(&p_cat2, b"cat2-bytes")?;

        let (mut app, _rx) =
            make_test_app(dir.path(), false, vec![p_new.clone(), p_old.clone(), p_cat2.clone()])?;
        if let Some(group) = app.state.groups.first_mut() {
            if let Some(f0) = group.get_mut(0) {
                f0.modified = Timestamp::from_second(2000)?;
                f0.exif_timestamp = Some(2000);
            }
            if let Some(f1) = group.get_mut(1) {
                f1.modified = Timestamp::from_second(1000)?;
                f1.exif_timestamp = Some(1000);
            }
            if let Some(f2) = group.get_mut(2) {
                f2.modified = Timestamp::from_second(3000)?;
            }
        }

        // Tag p_new and p_old as category [1], and p_cat2 as category [2].
        // Also Space-mark p_old to verify marked_for_deletion migrates cleanly without being cleared.
        app.state.marked_for_deletion.insert(p_old.clone());
        app.toggle_rename_tag_path(&p_new, 1);
        app.toggle_rename_tag_path(&p_old, 1);
        app.toggle_rename_tag_path(&p_cat2, 2);

        if let Some(p) =
            app.batch_rename.prefix_for_bucket_mut(super::super::batch_rename::RenameBucket::Tag(1))
        {
            *p = "holiday".to_string();
        }
        if let Some(p) =
            app.batch_rename.prefix_for_bucket_mut(super::super::batch_rename::RenameBucket::Tag(2))
        {
            *p = "cover".to_string();
        }

        let plan = super::super::batch_rename::plan_batch_rename(
            &mut app.batch_rename,
            &app.state.groups,
            &app.state.marked_for_deletion,
            &app.stack_state,
        );
        assert!(plan.can_execute());
        app.perform_batch_rename(&plan);

        // Dialog stays open in result view after executing, with undo enabled.
        assert!(app.batch_rename.dialog_open);
        assert!(app.batch_rename.show_result_view);
        assert!(app.batch_rename.can_undo());

        let expected_1 = dir.path().join("holiday_1.jpg");
        let expected_2 = dir.path().join("holiday_2.jpg");
        let expected_3 = dir.path().join("cover_1.png");
        assert_eq!(std::fs::read(&expected_1)?, b"old-bytes");
        assert_eq!(std::fs::read(&expected_2)?, b"new-bytes");
        assert_eq!(std::fs::read(&expected_3)?, b"cat2-bytes");

        // Groups updated in place, tags cleared (default clear_tags_after_rename = true),
        // and Space-mark migrated to the new path.
        assert!(!app.batch_rename.has_any_tags());
        assert!(app.state.marked_for_deletion.contains(&expected_1));
        assert!(!app.state.marked_for_deletion.contains(&p_old));
        let group_paths: Vec<PathBuf> = app
            .state
            .groups
            .first()
            .map(|g| g.iter().map(|f| f.path.clone()).collect())
            .unwrap_or_default();
        assert_eq!(group_paths, vec![expected_2.clone(), expected_1.clone(), expected_3]);

        // Apply Auto-Fix Zero-Pad (2 digits) on top of the rename, then Undo all in one step!
        app.batch_rename.autofix_pad_mode = super::super::batch_rename::ZeroPadMode::Fixed(2);
        app.batch_rename.autofix_include_siblings = false;
        let pad_plan = super::super::batch_rename::plan_autofix_zeropad(&mut app.batch_rename);
        assert!(pad_plan.can_execute());
        app.perform_autofix_zeropad(&pad_plan);
        assert!(dir.path().join("holiday_01.jpg").exists());
        assert!(dir.path().join("holiday_02.jpg").exists());
        assert!(dir.path().join("cover_01.png").exists());

        // Undo reverses BOTH the zero-pad fix AND the original rename back to original filenames!
        app.perform_undo_batch_rename();
        assert_eq!(std::fs::read(&p_old)?, b"old-bytes");
        assert_eq!(std::fs::read(&p_new)?, b"new-bytes");
        assert_eq!(std::fs::read(&p_cat2)?, b"cat2-bytes");
        assert!(app.state.marked_for_deletion.contains(&p_old));
        Ok(())
    }
}

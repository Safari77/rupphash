use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
    thread,
    time::{Duration, Instant},
};

use crossbeam_channel::{Receiver, Sender, unbounded};
use eframe::egui;
use fast_image_resize::{PixelType, Resizer, images::Image as FastImage};
use sysinfo::{MemoryRefreshKind, RefreshKind, System};

use crate::{
    configs::PdfConfig,
    gui::{
        gpu_tools::DecodedPixelBuffer,
        image::{GpuImage, ImagePlacement, ImageSource, MAX_TEXTURE_SIDE, upload_gpu_image_8bit},
    },
    pdf_search::{
        ActivePdfSearchCache, CachedQueryMatches, PageText, PdfSearchOptions, SEARCH_COUNT_CAP,
        WordBox, compile_search_regex, extract_page_text_from_doc, extract_page_words,
        is_broad_auto_regex, is_match_low_contrast, match_snippet,
    },
};

/// Default GPU/egui resident texture budget (256 MiB). Pages evicted from VRAM remain in the
/// CPU RAM tier so returning to them re-uploads in a few milliseconds without re-rendering.
const DEFAULT_VRAM_BUDGET_BYTES: usize = 256 * 1024 * 1024;
/// Minimum number of textures kept resident in VRAM regardless of individual page size.
const MIN_VRAM_TEXTURES: usize = 4;
/// Minimum auto-capped RAM floor (when `page_cache_mb > 0`) on very low-RAM systems.
const MIN_AUTO_RAM_FLOOR_BYTES: usize = 64 * 1024 * 1024;
/// Maximum number of parsed `Pdf` documents cached on the worker thread.
const MAX_CACHED_DOCS: usize = 3;
/// Maximum number of PDFs kept in the session RAM text-index LRU cache.
const MAX_TEXT_CACHE_DOCS: usize = 16;
/// Maximum number of PDFs remembered in the session page-position and page-count maps.
const MAX_REMEMBERED_FILES: usize = 256;
/// Touchpad smooth-scroll point threshold per page step.
const POINT_STEP_THRESHOLD: f32 = 48.0;
/// Inactivity window after which accumulated touchpad scroll points decay.
const SCROLL_ACCUM_RESET: Duration = Duration::from_millis(250);
/// Typing debounce before auto-running in-document PDF search.
const SEARCH_DEBOUNCE: Duration = Duration::from_millis(300);

type PageKey = (PathBuf, usize);

static TOTAL_SYSTEM_RAM_BYTES: OnceLock<u64> = OnceLock::new();

fn total_system_ram_bytes() -> u64 {
    *TOTAL_SYSTEM_RAM_BYTES.get_or_init(|| {
        match System::new_with_specifics(
            RefreshKind::nothing().with_memory(MemoryRefreshKind::nothing().with_ram()),
        ) {
            Ok(mut sys) => {
                sys.refresh_memory();
                sys.total_memory()
            },
            Err(_) => 0,
        }
    })
}

fn compute_ram_budget_bytes(page_cache_mb: u32, total_system_ram: u64) -> usize {
    if page_cache_mb == 0 {
        return 0;
    }
    let configured = (page_cache_mb as usize).saturating_mul(1024 * 1024);
    let quarter_ram = usize::try_from(total_system_ram / 4).unwrap_or(usize::MAX);
    if quarter_ram > 0 {
        configured.min(quarter_ram.max(MIN_AUTO_RAM_FLOOR_BYTES))
    } else {
        configured
    }
}

fn color_image_byte_size(img: &egui::ColorImage) -> usize {
    img.width().saturating_mul(img.height()).saturating_mul(4)
}

/// Returns true when `path` has a `.pdf` extension (case-insensitive).
#[must_use]
pub(super) fn is_pdf_path(path: &Path) -> bool {
    path.extension().and_then(|e| e.to_str()).is_some_and(|e| e.eq_ignore_ascii_case("pdf"))
}

enum WorkerCommand {
    Open { path: PathBuf },
    RenderPage { path: PathBuf, page_idx: usize, priority: bool },
    Promote { path: PathBuf, page_idx: usize },
    PrunePrefetch { path: PathBuf, keep_pages: Vec<usize> },
    ExtractText { path: PathBuf },
    Invalidate { path: PathBuf },
    Clear,
}

enum WorkerResponse {
    Opened { path: PathBuf, page_count: usize },
    PageReady { path: PathBuf, page_idx: usize, image: egui::ColorImage, resolution: (u32, u32) },
    PageFailed { path: PathBuf, page_idx: usize, message: String },
    TextPageExtracted { path: PathBuf, page_idx: usize, total_pages: usize, text: PageText },
    TextIndexComplete { path: PathBuf, total_pages: usize },
}

struct RamCachedPage {
    pixels: Arc<DecodedPixelBuffer>,
    resolution: (u32, u32),
    byte_size: usize,
    last_used: u64,
}

struct VramCachedPage {
    texture: egui::TextureHandle,
    gpu: Option<GpuImage>,
    byte_size: usize,
    last_used: u64,
}

struct CachedTextDoc {
    pages: Vec<Option<PageText>>,
    extracted_count: usize,
    complete: bool,
    last_used: u64,
}

/// Which PDF text spans are overlaid visibly on the canvas.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum TextRevealMode {
    #[default]
    Off,
    /// PDF-invisible text (`3 Tr` OCR layer or transparent `alpha <= 8`).
    PdfInvisible,
    /// Low-contrast / zero-contrast text detected from rendered pixels (e.g. white-on-white).
    ZeroContrast,
    /// Either PDF-invisible or zero-contrast text.
    HiddenBoth,
    /// All extracted PDF text (both visible and invisible).
    AllText,
}

impl TextRevealMode {
    #[must_use]
    pub(super) fn next(self) -> Self {
        match self {
            Self::Off => Self::PdfInvisible,
            Self::PdfInvisible => Self::ZeroContrast,
            Self::ZeroContrast => Self::HiddenBoth,
            Self::HiddenBoth => Self::AllText,
            Self::AllText => Self::Off,
        }
    }

    #[must_use]
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Off => "Text: Off",
            Self::PdfInvisible => "Text: PDF-inv",
            Self::ZeroContrast => "Text: 0-contrast",
            Self::HiddenBoth => "Text: Hidden",
            Self::AllText => "Text: All",
        }
    }

    #[must_use]
    pub(super) fn tooltip(self) -> &'static str {
        match self {
            Self::Off => {
                "Reveal hidden PDF text (click to cycle: PDF-inv → 0-contrast → Hidden → All)"
            },
            Self::PdfInvisible => {
                "Showing PDF-invisible text (3 Tr / alpha=0) • Click for 0-contrast, right-click for Off"
            },
            Self::ZeroContrast => {
                "Showing zero-contrast text (e.g. white-on-white) • Click for Hidden (both), right-click for Off"
            },
            Self::HiddenBoth => {
                "Showing PDF-invisible + zero-contrast text • Click for All text, right-click for Off"
            },
            Self::AllText => "Showing all extracted PDF text • Click for Off",
        }
    }

    #[must_use]
    pub(super) fn matches(self, invisible_draw: bool, low_contrast: bool) -> bool {
        match self {
            Self::Off => false,
            Self::PdfInvisible => invisible_draw,
            Self::ZeroContrast => low_contrast,
            Self::HiddenBoth => invisible_draw || low_contrast,
            Self::AllText => true,
        }
    }
}

/// Visual presentation style for revealed PDF text overlays.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum TextRevealStyle {
    /// High-contrast text on a semi-transparent dark backing pill.
    #[default]
    Pill,
    /// Colored text + thin dashed bounding box with transparent fill.
    Box,
}

impl TextRevealStyle {
    #[must_use]
    pub(super) fn toggle(self) -> Self {
        match self {
            Self::Pill => Self::Box,
            Self::Box => Self::Pill,
        }
    }

    #[must_use]
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Pill => "Pill",
            Self::Box => "Box",
        }
    }

    #[must_use]
    pub(super) fn tooltip(self) -> &'static str {
        match self {
            Self::Pill => "Dark backing pill style — click to switch to colored text + dashed box",
            Self::Box => "Colored text + dashed box style — click to switch to dark backing pill",
        }
    }
}

fn page_color_image_from_ram<'a>(
    ram_pages: &'a HashMap<PageKey, RamCachedPage>,
    path: &Path,
    page_idx: usize,
    page0_pixels: Option<&'a DecodedPixelBuffer>,
) -> Option<&'a egui::ColorImage> {
    if page_idx == 0 {
        page0_pixels.and_then(|b| match b {
            DecodedPixelBuffer::Srgb8(img) => Some(img),
            DecodedPixelBuffer::Deep { .. } => None,
        })
    } else {
        ram_pages.get(&(path.to_path_buf(), page_idx)).and_then(|ram| match ram.pixels.as_ref() {
            DecodedPixelBuffer::Srgb8(img) => Some(img),
            DecodedPixelBuffer::Deep { .. } => None,
        })
    }
}

struct PagePixelSource<'a> {
    ram_pages: &'a HashMap<PageKey, RamCachedPage>,
    path: &'a Path,
    page0_pixels: Option<&'a DecodedPixelBuffer>,
}

impl<'a> PagePixelSource<'a> {
    fn get(&self, page_idx: usize) -> Option<&'a egui::ColorImage> {
        page_color_image_from_ram(self.ram_pages, self.path, page_idx, self.page0_pixels)
    }
}

fn find_matching_page_in_cache(
    entry: &mut CachedQueryMatches,
    pages: &[Option<PageText>],
    pixels: &PagePixelSource<'_>,
    start_page: usize,
    forward: bool,
    skip_hidden: bool,
) -> Option<(usize, usize)> {
    let total_pages = pages.len();
    if total_pages == 0 {
        return None;
    }

    let mut probe = start_page % total_pages;
    let mut first_seen: Option<usize> = None;
    for _ in 0..total_pages {
        let cand_page = entry.next_matching_page(pages, skip_hidden, probe, forward)?;
        if first_seen == Some(cand_page) {
            return None;
        }
        first_seen.get_or_insert(cand_page);

        let color_img = pixels.get(cand_page);
        let len = entry.page_matches(pages, cand_page, skip_hidden, color_img).len();
        if len > 0 {
            return Some((cand_page, len));
        }

        probe = if forward {
            (cand_page + 1) % total_pages
        } else {
            (cand_page + total_pages - 1) % total_pages
        };
    }
    None
}

struct CachedRevealWords {
    path: PathBuf,
    page_idx: usize,
    had_pixels: bool,
    words: Vec<(WordBox, bool)>,
}

/// Manages multi-page PDF browsing and in-document text search in the GUI, backed by a
/// shared two-tier (CPU RAM + VRAM) true-LRU render cache and a session text-index LRU cache.
pub(super) struct PdfBrowserState {
    pub(super) pdf_config: PdfConfig,
    ram_budget_bytes: usize,
    vram_budget_bytes: usize,
    ram_used_bytes: usize,
    vram_used_bytes: usize,
    access_tick: u64,
    active_path: Option<PathBuf>,
    active_file_id: Option<u128>,
    page_count: Option<usize>,
    current_page: usize,
    last_shown_page: Option<usize>,
    scroll_dir: isize,
    last_page_by_path: HashMap<PathBuf, usize>,
    page_count_by_path: HashMap<PathBuf, usize>,
    ram_pages: HashMap<PageKey, RamCachedPage>,
    vram_pages: HashMap<PageKey, VramCachedPage>,
    failed_pages: HashMap<PageKey, String>,
    in_flight: HashSet<PageKey>,
    text_cache: HashMap<PathBuf, CachedTextDoc>,
    text_in_flight: HashSet<PathBuf>,
    cmd_tx: Option<Sender<WorkerCommand>>,
    res_rx: Option<Receiver<WorkerResponse>>,
    scroll_accum_pts: f32,
    last_scroll_time: Option<Instant>,
    pub(super) jump_input_active: bool,
    jump_input_buf: String,
    jump_focus_requested: bool,
    // --- In-document PDF text search ---
    pub(super) search_open: bool,
    pub(super) search_input_focused: bool,
    search_focus_requested: bool,
    search_query: String,
    search_options: PdfSearchOptions,
    /// Trigram index + CSR match cache scoped strictly to the currently active PDF.
    active_search_cache: Option<ActivePdfSearchCache>,
    active_query_key: Option<(String, PdfSearchOptions)>,
    active_broad_allowed: bool,
    search_error: Option<String>,
    active_match: Option<(usize, usize)>,
    active_match_is_hidden: bool,
    pending_pan_target: Option<(usize, (f32, f32))>,
    search_debounce_deadline: Option<Instant>,
    search_awaiting_enter: bool,
    search_dirty: bool,
    // --- Invisible/hidden text reveal overlay (remembered in memory per unique_file_id) ---
    reveal_mode: TextRevealMode,
    reveal_style: TextRevealStyle,
    reveal_prefs_by_file_id: HashMap<u128, (TextRevealMode, TextRevealStyle)>,
    cached_reveal_words: Option<CachedRevealWords>,
    #[cfg(test)]
    render_responses_received: usize,
    #[cfg(test)]
    text_pages_extracted: usize,
}

impl PdfBrowserState {
    #[must_use]
    pub(super) fn new(pdf_config: PdfConfig) -> Self {
        let ram_budget_bytes =
            compute_ram_budget_bytes(pdf_config.page_cache_mb, total_system_ram_bytes());
        Self::with_budgets(pdf_config, ram_budget_bytes, DEFAULT_VRAM_BUDGET_BYTES)
    }

    #[must_use]
    fn with_budgets(
        pdf_config: PdfConfig,
        ram_budget_bytes: usize,
        vram_budget_bytes: usize,
    ) -> Self {
        Self {
            pdf_config,
            ram_budget_bytes,
            vram_budget_bytes,
            ram_used_bytes: 0,
            vram_used_bytes: 0,
            access_tick: 0,
            active_path: None,
            active_file_id: None,
            page_count: None,
            current_page: 0,
            last_shown_page: None,
            scroll_dir: 1,
            last_page_by_path: HashMap::new(),
            page_count_by_path: HashMap::new(),
            ram_pages: HashMap::new(),
            vram_pages: HashMap::new(),
            failed_pages: HashMap::new(),
            in_flight: HashSet::new(),
            text_cache: HashMap::new(),
            text_in_flight: HashSet::new(),
            cmd_tx: None,
            res_rx: None,
            scroll_accum_pts: 0.0,
            last_scroll_time: None,
            jump_input_active: false,
            jump_input_buf: String::new(),
            jump_focus_requested: false,
            search_open: false,
            search_input_focused: false,
            search_focus_requested: false,
            search_query: String::new(),
            search_options: PdfSearchOptions::default(),
            active_search_cache: None,
            active_query_key: None,
            active_broad_allowed: false,
            search_error: None,
            active_match: None,
            active_match_is_hidden: false,
            pending_pan_target: None,
            search_debounce_deadline: None,
            search_awaiting_enter: false,
            search_dirty: false,
            reveal_mode: TextRevealMode::Off,
            reveal_style: TextRevealStyle::Pill,
            reveal_prefs_by_file_id: HashMap::new(),
            cached_reveal_words: None,
            #[cfg(test)]
            render_responses_received: 0,
            #[cfg(test)]
            text_pages_extracted: 0,
        }
    }

    fn next_tick(&mut self) -> u64 {
        self.access_tick = self.access_tick.saturating_add(1);
        self.access_tick
    }

    /// True when any PDF (single-page or multi-page) is currently selected.
    #[must_use]
    pub(super) fn is_active_pdf(&self) -> bool {
        self.active_path.is_some()
    }

    /// True when the active file is a PDF with more than 1 page.
    #[must_use]
    pub(super) fn is_multi_page(&self) -> bool {
        self.active_path.is_some() && self.page_count.is_some_and(|n| n > 1)
    }

    /// True when an inline text input inside the PDF bar (page jump or search box) owns keyboard focus.
    #[must_use]
    pub(super) fn wants_text_input(&self) -> bool {
        self.jump_input_active || self.search_input_focused
    }

    /// Current 0-based page index for the active PDF.
    #[cfg(test)]
    #[must_use]
    pub(super) fn current_page(&self) -> usize {
        self.current_page
    }

    /// Total page count for the active PDF, if known.
    #[cfg(test)]
    #[must_use]
    pub(super) fn page_count(&self) -> Option<usize> {
        self.page_count
    }

    /// Returns `Some((current_1based, total))` when viewing a multi-page PDF matching `path`.
    #[must_use]
    pub(super) fn status_info_for(&self, path: Option<&Path>) -> Option<(usize, usize)> {
        let p = path?;
        if self.active_path.as_deref() != Some(p) {
            return None;
        }
        let total = self.page_count.filter(|&n| n > 1)?;
        Some((self.current_page.saturating_add(1).min(total), total))
    }

    /// True when `path` is the active PDF and a non-first page (`> 0`) is currently selected.
    #[must_use]
    pub(super) fn is_browsing_secondary_page(&self, path: &Path) -> bool {
        self.active_path.as_deref() == Some(path) && self.current_page > 0
    }

    /// True when the currently selected page (`> 0`) is still rendering in the background.
    #[must_use]
    pub(super) fn is_current_page_loading(&self) -> bool {
        let Some(ref path) = self.active_path else {
            return false;
        };
        if self.current_page == 0 {
            return false;
        }
        let key = (path.clone(), self.current_page);
        !self.ram_pages.contains_key(&key) && !self.failed_pages.contains_key(&key)
    }

    /// Error message if the currently selected page failed to render.
    #[must_use]
    pub(super) fn current_page_error(&self) -> Option<&str> {
        let path = self.active_path.as_ref()?;
        self.failed_pages.get(&(path.clone(), self.current_page)).map(String::as_str)
    }

    /// Active or fallback cached secondary page index and RAM entry for `path`.
    fn display_ram_entry(&self, path: &Path) -> Option<(usize, &RamCachedPage)> {
        if self.active_path.as_deref() != Some(path) || self.current_page == 0 {
            return None;
        }
        let cur_key = (path.to_path_buf(), self.current_page);
        if let Some(entry) = self.ram_pages.get(&cur_key) {
            return Some((self.current_page, entry));
        }
        if let Some(prev) = self.last_shown_page
            && prev > 0
        {
            let prev_key = (path.to_path_buf(), prev);
            if let Some(entry) = self.ram_pages.get(&prev_key) {
                return Some((prev, entry));
            }
        }
        None
    }

    /// Resolution of the currently displayed secondary PDF page, if available.
    #[must_use]
    pub(super) fn current_page_resolution(&self, path: &Path) -> Option<(u32, u32)> {
        self.display_ram_entry(path).map(|(_, p)| p.resolution)
    }

    /// Pixel buffer of the currently displayed secondary PDF page (for eyedropper/tools).
    #[must_use]
    pub(super) fn current_page_pixels(&self, path: &Path) -> Option<Arc<DecodedPixelBuffer>> {
        self.display_ram_entry(path).map(|(_, p)| Arc::clone(&p.pixels))
    }

    /// Record which page index was just drawn to screen (used to keep the previous page visible
    /// while the next page renders).
    pub(super) fn note_displayed_page(&mut self, page_idx: usize) {
        self.last_shown_page = Some(page_idx);
    }

    /// Resolve a drawable `ImageSource` for the currently selected secondary PDF page (`> 0`),
    /// touching its LRU recency and lazily uploading its CPU bitmap into VRAM if evicted.
    pub(super) fn resolve_display_source(
        &mut self,
        ctx: &egui::Context,
        render_state: Option<&egui_wgpu::RenderState>,
        path: &Path,
        need_gpu: bool,
    ) -> Option<(usize, ImageSource)> {
        let shown_idx = self.display_ram_entry(path).map(|(idx, _)| idx)?;
        let key = (path.to_path_buf(), shown_idx);
        let tick = self.next_tick();

        if let Some(ram) = self.ram_pages.get_mut(&key) {
            ram.last_used = tick;
        }

        // Upload from CPU RAM tier into VRAM tier on demand (no PDF re-render).
        if !self.vram_pages.contains_key(&key) {
            self.upload_vram_from_ram(ctx, &key, tick);
        } else if let Some(vram) = self.vram_pages.get_mut(&key) {
            vram.last_used = tick;
        }

        if need_gpu
            && let Some(vram) = self.vram_pages.get_mut(&key)
            && vram.gpu.is_none()
            && let Some(rs) = render_state
            && let Some(ram) = self.ram_pages.get(&key)
            && let DecodedPixelBuffer::Srgb8(color_img) = ram.pixels.as_ref()
            && let Some(gpu) = upload_gpu_image_8bit(rs, color_img)
        {
            vram.gpu = Some(gpu);
        }

        self.last_shown_page = Some(shown_idx);

        let vram = self.vram_pages.get(&key)?;
        let src = if need_gpu && let Some(ref gpu) = vram.gpu {
            ImageSource::Gpu { bind_group: gpu.bind_group.clone(), size: gpu.size }
        } else {
            ImageSource::Egui { id: vram.texture.id(), size: vram.texture.resolution_vec2() }
        };
        Some((shown_idx, src))
    }

    fn upload_vram_from_ram(&mut self, ctx: &egui::Context, key: &PageKey, tick: u64) {
        let Some((color_img, byte_size)) = self.ram_pages.get(key).and_then(|ram| {
            let DecodedPixelBuffer::Srgb8(img) = ram.pixels.as_ref() else {
                return None;
            };
            Some((img.clone(), ram.byte_size))
        }) else {
            return;
        };

        let tex_name = format!("pdf_{}_p{}", key.0.display(), key.1);
        let texture = ctx.load_texture(tex_name, color_img, Default::default());
        if let Some(old) = self
            .vram_pages
            .insert(key.clone(), VramCachedPage { texture, gpu: None, byte_size, last_used: tick })
        {
            self.vram_used_bytes = self.vram_used_bytes.saturating_sub(old.byte_size);
        }
        self.vram_used_bytes = self.vram_used_bytes.saturating_add(byte_size);
        self.evict_vram();
    }

    fn ensure_worker(&mut self, egui_ctx: Option<egui::Context>) {
        if self.cmd_tx.is_some() {
            return;
        }
        let (cmd_tx, cmd_rx) = unbounded::<WorkerCommand>();
        let (res_tx, res_rx) = unbounded::<WorkerResponse>();
        let pdf_config = self.pdf_config;

        let spawned =
            thread::Builder::new().name("phdupes-pdf-browser".to_string()).spawn(move || {
                pdf_worker_loop(cmd_rx, res_tx, pdf_config, egui_ctx);
            });
        if spawned.is_ok() {
            self.cmd_tx = Some(cmd_tx);
            self.res_rx = Some(res_rx);
        }
    }

    /// Sync active PDF state whenever the selected file changes, preserving rendered pages,
    /// extracted text indices, and per-`unique_file_id` text-reveal preferences in memory.
    pub(super) fn observe_current(
        &mut self,
        path: Option<&Path>,
        unique_file_id: Option<u128>,
        egui_ctx: Option<egui::Context>,
    ) {
        let target_pdf = path.filter(|p| is_pdf_path(p));
        let clean_file_id = unique_file_id.filter(|&id| id != 0);
        if self.active_path.as_deref() == target_pdf {
            if self.active_file_id.is_none() && clean_file_id.is_some() {
                self.active_file_id = clean_file_id;
                if let Some(id) = clean_file_id
                    && let Some(&(mode, style)) = self.reveal_prefs_by_file_id.get(&id)
                {
                    self.reveal_mode = mode;
                    self.reveal_style = style;
                    if self.reveal_mode != TextRevealMode::Off {
                        self.ensure_text_extraction();
                    }
                }
            }
            return;
        }

        // Remember outgoing PDF's page position and text-reveal preference in memory.
        if let Some(prev_path) = self.active_path.take()
            && self.page_count.is_some_and(|n| n > 1)
        {
            self.remember_page(prev_path, self.current_page);
        }
        if let Some(prev_id) = self.active_file_id.take() {
            self.remember_reveal_pref(prev_id, self.reveal_mode, self.reveal_style);
        }

        self.page_count = None;
        self.last_shown_page = None;
        self.scroll_dir = 1;
        self.scroll_accum_pts = 0.0;
        self.last_scroll_time = None;
        self.jump_input_active = false;
        self.jump_input_buf.clear();
        self.jump_focus_requested = false;
        self.search_input_focused = false;
        self.search_focus_requested = false;
        self.search_error = None;
        self.search_debounce_deadline = None;
        self.search_awaiting_enter = false;
        self.search_dirty = false;
        self.active_search_cache = None;
        self.clear_search_results();
        self.cached_reveal_words = None;

        if let Some(pdf_path) = target_pdf {
            let owned = pdf_path.to_path_buf();
            self.current_page = self.last_page_by_path.get(&owned).copied().unwrap_or(0);
            self.active_path = Some(owned.clone());
            self.active_file_id = clean_file_id;
            let (mode, style) = clean_file_id
                .and_then(|id| self.reveal_prefs_by_file_id.get(&id).copied())
                .unwrap_or((TextRevealMode::Off, TextRevealStyle::Pill));
            self.reveal_mode = mode;
            self.reveal_style = style;
            self.ensure_worker(egui_ctx);

            if let Some(&known_count) = self.page_count_by_path.get(&owned) {
                self.page_count = Some(known_count);
                if known_count == 0 {
                    self.current_page = 0;
                } else if self.current_page >= known_count {
                    self.current_page = known_count.saturating_sub(1);
                }
                if known_count > 1 {
                    self.queue_needed_pages();
                }
            } else if let Some(ref tx) = self.cmd_tx {
                let _ = tx.send(WorkerCommand::Open { path: owned });
            }

            if self.search_open || self.reveal_mode != TextRevealMode::Off {
                self.ensure_text_extraction();
            }
            if self.search_open {
                self.execute_search(false, false, None);
            }
        } else {
            self.current_page = 0;
            self.search_open = false;
            self.reveal_mode = TextRevealMode::Off;
            self.reveal_style = TextRevealStyle::Pill;
        }
    }

    fn remember_reveal_pref(
        &mut self,
        file_id: u128,
        mode: TextRevealMode,
        style: TextRevealStyle,
    ) {
        if mode == TextRevealMode::Off && style == TextRevealStyle::Pill {
            self.reveal_prefs_by_file_id.remove(&file_id);
            return;
        }
        if self.reveal_prefs_by_file_id.len() >= MAX_REMEMBERED_FILES
            && !self.reveal_prefs_by_file_id.contains_key(&file_id)
        {
            self.reveal_prefs_by_file_id.clear();
        }
        self.reveal_prefs_by_file_id.insert(file_id, (mode, style));
    }

    fn set_reveal_mode(&mut self, mode: TextRevealMode, egui_ctx: Option<egui::Context>) {
        self.reveal_mode = mode;
        if let Some(id) = self.active_file_id {
            self.remember_reveal_pref(id, self.reveal_mode, self.reveal_style);
        }
        if mode != TextRevealMode::Off && self.active_path.is_some() {
            self.ensure_worker(egui_ctx);
            self.ensure_text_extraction();
        }
    }

    fn toggle_reveal_style(&mut self) {
        self.reveal_style = self.reveal_style.toggle();
        if let Some(id) = self.active_file_id {
            self.remember_reveal_pref(id, self.reveal_mode, self.reveal_style);
        }
    }

    fn remember_page(&mut self, path: PathBuf, page: usize) {
        if self.last_page_by_path.len() >= MAX_REMEMBERED_FILES
            && !self.last_page_by_path.contains_key(&path)
        {
            self.last_page_by_path.clear();
        }
        self.last_page_by_path.insert(path, page);
    }

    fn remember_page_count(&mut self, path: PathBuf, count: usize) {
        if self.page_count_by_path.len() >= MAX_REMEMBERED_FILES
            && !self.page_count_by_path.contains_key(&path)
        {
            self.page_count_by_path.clear();
        }
        self.page_count_by_path.insert(path, count);
    }

    /// Open the in-document PDF search bar for the currently active PDF (single-page or multi-page)
    /// and start lazy background text extraction if not yet cached.
    pub(super) fn open_search(&mut self, egui_ctx: Option<egui::Context>) -> bool {
        if self.active_path.is_none() {
            return false;
        }
        self.search_open = true;
        self.search_focus_requested = true;
        self.jump_input_active = false;
        self.ensure_worker(egui_ctx);
        self.ensure_text_extraction();
        self.execute_search(false, false, None);
        true
    }

    /// Close the in-document PDF search bar and clear canvas highlights.
    pub(super) fn close_search(&mut self) {
        self.search_open = false;
        self.search_input_focused = false;
        self.search_focus_requested = false;
        self.search_debounce_deadline = None;
        self.pending_pan_target = None;
    }

    fn ensure_text_extraction(&mut self) {
        let Some(path) = self.active_path.clone() else {
            return;
        };
        if let Some(cached) = self.text_cache.get_mut(&path) {
            let tick = self.access_tick.saturating_add(1);
            self.access_tick = tick;
            cached.last_used = tick;
            if cached.complete {
                return;
            }
        }
        if self.text_in_flight.contains(&path) {
            return;
        }
        if let Some(ref tx) = self.cmd_tx
            && tx.send(WorkerCommand::ExtractText { path: path.clone() }).is_ok()
        {
            self.text_in_flight.insert(path);
        }
    }

    fn evict_text_cache(&mut self) {
        while self.text_cache.len() > MAX_TEXT_CACHE_DOCS {
            let victim = self
                .text_cache
                .iter()
                .filter(|(p, _)| self.active_path.as_deref() != Some(p.as_path()))
                .min_by_key(|(_, doc)| doc.last_used)
                .map(|(p, _)| p.clone());
            let Some(victim_path) = victim else {
                break;
            };
            self.text_cache.remove(&victim_path);
        }
    }

    fn clear_search_results(&mut self) {
        self.active_query_key = None;
        self.active_broad_allowed = false;
        self.active_match = None;
        self.active_match_is_hidden = false;
        self.pending_pan_target = None;
    }

    fn active_cached_query(&self) -> Option<&CachedQueryMatches> {
        let key = self.active_query_key.as_ref()?;
        self.active_search_cache.as_ref()?.get(key)
    }

    fn ensure_current_page_geometry(
        &mut self,
        path: &Path,
        page0_pixels: Option<&DecodedPixelBuffer>,
    ) {
        let Some(ref key) = self.active_query_key else {
            return;
        };
        let Some(ref mut cache) = self.active_search_cache else {
            return;
        };
        if cache.path() != path {
            return;
        }
        let Some(doc) = self.text_cache.get(path) else {
            return;
        };
        let Some(entry) = cache.get_mut(key) else {
            return;
        };
        let color_img =
            page_color_image_from_ram(&self.ram_pages, path, self.current_page, page0_pixels);
        let _ = entry.page_matches(&doc.pages, self.current_page, key.1.skip_hidden, color_img);
    }

    fn schedule_pan_for_active_match(&mut self) {
        let Some((page_idx, match_idx)) = self.active_match else {
            return;
        };
        if page_idx != self.current_page {
            return;
        }
        if let Some(first_rect) = self
            .active_cached_query()
            .and_then(|entry| entry.cached_page_matches(page_idx))
            .and_then(|matches| matches.get(match_idx))
            .and_then(|m| m.rects.first())
        {
            self.pending_pan_target = Some((page_idx, first_rect.center()));
        }
    }

    fn schedule_search_debounce(&mut self, now: Instant) {
        if self.search_query.is_empty() {
            self.search_debounce_deadline = None;
            self.search_awaiting_enter = false;
            self.search_dirty = false;
            self.search_error = None;
            self.clear_search_results();
        } else {
            self.search_dirty = true;
            self.search_awaiting_enter = false;
            self.search_error = None;
            self.search_debounce_deadline = Some(now + SEARCH_DEBOUNCE);
        }
    }

    /// Fire a pending typing-debounce search once its deadline has elapsed; returns remaining
    /// time if still waiting so callers can schedule a repaint.
    fn tick_search_debounce(
        &mut self,
        now: Instant,
        page0_pixels: Option<&DecodedPixelBuffer>,
    ) -> Option<Duration> {
        let deadline = self.search_debounce_deadline?;
        if now >= deadline {
            self.search_debounce_deadline = None;
            self.execute_search(true, false, page0_pixels);
            None
        } else {
            Some(deadline.saturating_duration_since(now))
        }
    }

    fn execute_search(
        &mut self,
        jump_to_match: bool,
        allow_broad_regex: bool,
        page0_pixels: Option<&DecodedPixelBuffer>,
    ) {
        self.execute_search_with_cap(
            jump_to_match,
            allow_broad_regex,
            page0_pixels,
            SEARCH_COUNT_CAP,
        );
    }

    fn execute_search_with_cap(
        &mut self,
        jump_to_match: bool,
        allow_broad_regex: bool,
        page0_pixels: Option<&DecodedPixelBuffer>,
        count_cap: usize,
    ) {
        self.search_debounce_deadline = None;
        let Some(path) = self.active_path.clone() else {
            self.search_awaiting_enter = false;
            self.search_dirty = false;
            self.search_error = None;
            self.clear_search_results();
            return;
        };

        if self.search_query.is_empty() {
            self.search_awaiting_enter = false;
            self.search_dirty = false;
            self.search_error = None;
            self.clear_search_results();
            return;
        }

        if !allow_broad_regex
            && self.search_options.regex
            && is_broad_auto_regex(&self.search_query)
        {
            self.search_awaiting_enter = true;
            self.search_dirty = true;
            self.search_error = None;
            self.clear_search_results();
            return;
        }

        self.search_awaiting_enter = false;
        self.search_dirty = false;
        self.active_broad_allowed = allow_broad_regex;

        let Some(doc) = self.text_cache.get(&path) else {
            match compile_search_regex(&self.search_query, self.search_options) {
                Ok(_) => self.search_error = None,
                Err(err) => self.search_error = Some(err),
            }
            self.active_query_key = None;
            self.active_match = None;
            self.active_match_is_hidden = false;
            return;
        };

        let cache =
            self.active_search_cache.get_or_insert_with(|| ActivePdfSearchCache::new(path.clone()));
        if cache.path() != path.as_path() {
            *cache = ActivePdfSearchCache::new(path.clone());
        }

        let skip_hidden = self.search_options.skip_hidden;
        let cur_page = self.current_page;
        let query_key = (self.search_query.clone(), self.search_options);

        let entry = match cache.query_or_compute(
            &doc.pages,
            &self.search_query,
            self.search_options,
            count_cap,
        ) {
            Ok(entry) => entry,
            Err(err) => {
                self.search_error = Some(err);
                self.clear_search_results();
                return;
            },
        };

        self.search_error = None;
        self.active_query_key = Some(query_key);

        let cur_color_img =
            page_color_image_from_ram(&self.ram_pages, &path, cur_page, page0_pixels);
        let cur_page_len =
            entry.page_matches(&doc.pages, cur_page, skip_hidden, cur_color_img).len();

        if entry.total == 0 {
            self.active_match = None;
            self.active_match_is_hidden = false;
            self.pending_pan_target = None;
            return;
        }

        let keep_existing = !jump_to_match
            && self.active_match.is_some_and(|(ap, ai)| {
                if ap == cur_page {
                    ai < cur_page_len
                } else {
                    entry.page_has_match_fast(&doc.pages, ap, skip_hidden)
                }
            });
        if keep_existing {
            return;
        }

        let pixels = PagePixelSource { ram_pages: &self.ram_pages, path: &path, page0_pixels };
        let found =
            find_matching_page_in_cache(entry, &doc.pages, &pixels, cur_page, true, skip_hidden);
        if let Some((target_page, _)) = found {
            self.active_match = Some((target_page, 0));
            if jump_to_match {
                if target_page != self.current_page {
                    let _ = self.set_page(target_page);
                }
                self.schedule_pan_for_active_match();
            }
        } else {
            self.active_match = None;
            self.active_match_is_hidden = false;
            self.pending_pan_target = None;
        }
    }

    fn format_search_counter(&self) -> Option<(String, egui::Color32)> {
        if self.search_query.is_empty() || self.search_error.is_some() {
            return None;
        }
        if self.search_awaiting_enter {
            return Some(("Press Enter".to_string(), egui::Color32::from_rgb(245, 200, 100)));
        }
        if self.search_debounce_deadline.is_some() {
            return Some(("…".to_string(), egui::Color32::GRAY));
        }
        let Some(entry) = self.active_cached_query() else {
            return Some(("0/0".to_string(), egui::Color32::from_rgb(255, 130, 110)));
        };
        let total = entry.total;
        if total == 0 {
            return Some(("0/0".to_string(), egui::Color32::from_rgb(255, 130, 110)));
        }

        let global_pos = self.active_match.and_then(|(active_page, active_idx)| {
            entry.global_index_1based(active_page, active_idx)
        });

        let text = if !entry.capped {
            match global_pos {
                Some(pos) => format!("{pos}/{total}"),
                None => format!("0/{total}"),
            }
        } else {
            match (global_pos, self.active_match) {
                (Some(pos), _) => format!("{pos}/{total}+"),
                (None, Some((active_page, active_idx))) => {
                    format!(
                        "p.{} #{} ({total}+)",
                        active_page.saturating_add(1),
                        active_idx.saturating_add(1)
                    )
                },
                (None, None) => format!("0/{total}+"),
            }
        };
        Some((text, egui::Color32::LIGHT_GRAY))
    }

    /// Step to the next (`forward == true`) or previous (`forward == false`) search match,
    /// wrapping around document ends and scheduling auto-pan to the match.
    pub(super) fn step_match(&mut self, forward: bool) -> bool {
        self.step_match_with_pixels(forward, None)
    }

    fn step_match_with_pixels(
        &mut self,
        forward: bool,
        page0_pixels: Option<&DecodedPixelBuffer>,
    ) -> bool {
        if self.search_query.is_empty() {
            return false;
        }
        if self.search_dirty
            || self.search_debounce_deadline.is_some()
            || self.search_awaiting_enter
        {
            self.execute_search(true, true, page0_pixels);
            return self.active_match.is_some();
        }
        let Some(path) = self.active_path.clone() else {
            return false;
        };
        let Some(key) = self.active_query_key.clone() else {
            return false;
        };
        let skip_hidden = key.1.skip_hidden;

        let next_selection: Option<(usize, usize)> = {
            let Some(doc) = self.text_cache.get(&path) else {
                return false;
            };
            let total_pages = doc.pages.len();
            if total_pages == 0 {
                return false;
            }
            let Some(entry) = self.active_search_cache.as_mut().and_then(|c| c.get_mut(&key))
            else {
                return false;
            };
            if entry.total == 0 {
                return false;
            }

            if let Some((active_page, active_idx)) = self.active_match
                && active_page == self.current_page
            {
                let color_img =
                    page_color_image_from_ram(&self.ram_pages, &path, active_page, page0_pixels);
                let page_len =
                    entry.page_matches(&doc.pages, active_page, skip_hidden, color_img).len();
                if forward && active_idx.saturating_add(1) < page_len {
                    Some((active_page, active_idx.saturating_add(1)))
                } else if !forward && active_idx > 0 && page_len > 0 {
                    Some((
                        active_page,
                        active_idx.saturating_sub(1).min(page_len.saturating_sub(1)),
                    ))
                } else if total_pages == 1 {
                    if page_len == 0 {
                        None
                    } else {
                        let wrapped = if forward { 0 } else { page_len.saturating_sub(1) };
                        Some((0, wrapped))
                    }
                } else {
                    let start_page = if forward {
                        (active_page + 1) % total_pages
                    } else {
                        (active_page + total_pages - 1) % total_pages
                    };
                    let pixels =
                        PagePixelSource { ram_pages: &self.ram_pages, path: &path, page0_pixels };
                    find_matching_page_in_cache(
                        entry,
                        &doc.pages,
                        &pixels,
                        start_page,
                        forward,
                        skip_hidden,
                    )
                    .map(|(next_page, len)| {
                        let idx = if forward { 0 } else { len.saturating_sub(1) };
                        (next_page, idx)
                    })
                }
            } else {
                let pixels =
                    PagePixelSource { ram_pages: &self.ram_pages, path: &path, page0_pixels };
                find_matching_page_in_cache(
                    entry,
                    &doc.pages,
                    &pixels,
                    self.current_page,
                    forward,
                    skip_hidden,
                )
                .map(|(target_page, len)| {
                    let idx = if forward { 0 } else { len.saturating_sub(1) };
                    (target_page, idx)
                })
            }
        };

        let Some((target_page, target_idx)) = next_selection else {
            return false;
        };
        if target_page != self.current_page {
            let _ = self.set_page(target_page);
        }
        self.active_match = Some((target_page, target_idx));
        self.schedule_pan_for_active_match();
        true
    }

    /// If a match jump queued an auto-pan target and its page is currently ready on screen,
    /// returns the target `(u, v)` center in normalized texture coordinates once.
    pub(super) fn take_pending_pan_uv(&mut self, path: &Path) -> Option<(f32, f32)> {
        let (target_page, uv) = self.pending_pan_target?;
        if self.active_path.as_deref() != Some(path) || self.current_page != target_page {
            return None;
        }
        let ready =
            target_page == 0 || self.ram_pages.contains_key(&(path.to_path_buf(), target_page));
        if !ready {
            return None;
        }
        self.pending_pan_target = None;
        Some(uv)
    }

    /// Drain finished worker responses and store rendered pages & extracted text into caches.
    pub(super) fn poll_results(&mut self, ctx: &egui::Context) {
        let mut received = Vec::new();
        if let Some(ref rx) = self.res_rx {
            while let Ok(resp) = rx.try_recv() {
                received.push(resp);
            }
        }

        let mut need_repaint = false;
        let mut active_text_updated = false;
        for resp in received {
            match resp {
                WorkerResponse::Opened { path, page_count } => {
                    self.remember_page_count(path.clone(), page_count);
                    if self.active_path.as_deref() != Some(path.as_path()) {
                        continue;
                    }
                    self.page_count = Some(page_count);
                    if page_count == 0 {
                        self.current_page = 0;
                    } else if self.current_page >= page_count {
                        self.current_page = page_count.saturating_sub(1);
                    }
                    if page_count > 1 {
                        self.queue_needed_pages();
                        need_repaint = true;
                    }
                },
                WorkerResponse::PageReady { path, page_idx, image, resolution } => {
                    #[cfg(test)]
                    {
                        self.render_responses_received =
                            self.render_responses_received.saturating_add(1);
                    }
                    let key = (path.clone(), page_idx);
                    self.in_flight.remove(&key);
                    self.failed_pages.remove(&key);

                    let is_active_doc = self.active_path.as_deref() == Some(path.as_path());
                    if self.ram_budget_bytes == 0
                        && (!is_active_doc || page_idx != self.current_page)
                    {
                        continue;
                    }

                    let byte_size = color_image_byte_size(&image);
                    let tick = self.next_tick();
                    let pixels = Arc::new(DecodedPixelBuffer::Srgb8(image));
                    if let Some(old) = self.ram_pages.insert(
                        key.clone(),
                        RamCachedPage { pixels, resolution, byte_size, last_used: tick },
                    ) {
                        self.ram_used_bytes = self.ram_used_bytes.saturating_sub(old.byte_size);
                    }
                    self.ram_used_bytes = self.ram_used_bytes.saturating_add(byte_size);

                    if is_active_doc && page_idx.abs_diff(self.current_page) <= 1 {
                        self.upload_vram_from_ram(ctx, &key, tick);
                    }

                    self.evict_ram();
                    self.evict_vram();
                    if is_active_doc {
                        if let Some(ref mut cache) = self.active_search_cache {
                            cache.invalidate_page_pixels(page_idx);
                        }
                        if page_idx == self.current_page {
                            self.cached_reveal_words = None;
                        }
                        need_repaint = true;
                    }
                },
                WorkerResponse::PageFailed { path, page_idx, message } => {
                    let key = (path.clone(), page_idx);
                    self.in_flight.remove(&key);
                    self.failed_pages.insert(key, message);
                    if self.active_path.as_deref() == Some(path.as_path()) {
                        need_repaint = true;
                    }
                },
                WorkerResponse::TextPageExtracted { path, page_idx, total_pages, text } => {
                    #[cfg(test)]
                    {
                        self.text_pages_extracted = self.text_pages_extracted.saturating_add(1);
                    }
                    let tick = self.next_tick();
                    let entry =
                        self.text_cache.entry(path.clone()).or_insert_with(|| CachedTextDoc {
                            pages: vec![None; total_pages],
                            extracted_count: 0,
                            complete: false,
                            last_used: tick,
                        });
                    if entry.pages.len() < total_pages {
                        entry.pages.resize(total_pages, None);
                    }
                    entry.last_used = tick;
                    if let Some(slot) = entry.pages.get_mut(page_idx) {
                        if slot.is_none() {
                            entry.extracted_count = entry.extracted_count.saturating_add(1);
                        }
                        *slot = Some(text);
                    }
                    self.evict_text_cache();
                    if self.active_path.as_deref() == Some(path.as_path()) {
                        if page_idx == self.current_page {
                            self.cached_reveal_words = None;
                        }
                        active_text_updated = true;
                        need_repaint = true;
                    }
                },
                WorkerResponse::TextIndexComplete { path, total_pages } => {
                    self.text_in_flight.remove(&path);
                    let tick = self.next_tick();
                    let entry =
                        self.text_cache.entry(path.clone()).or_insert_with(|| CachedTextDoc {
                            pages: vec![None; total_pages],
                            extracted_count: 0,
                            complete: true,
                            last_used: tick,
                        });
                    entry.complete = true;
                    entry.last_used = tick;
                    self.evict_text_cache();
                    if self.active_path.as_deref() == Some(path.as_path()) {
                        self.cached_reveal_words = None;
                        active_text_updated = true;
                        need_repaint = true;
                    }
                },
            }
        }

        if active_text_updated
            && self.search_open
            && !self.search_query.is_empty()
            && !self.search_awaiting_enter
            && self.search_debounce_deadline.is_none()
        {
            let had_match = self.active_match.is_some();
            let allow_broad = self.active_broad_allowed;
            self.execute_search(!had_match, allow_broad, None);
        }

        if need_repaint {
            ctx.request_repaint();
        }
    }

    fn is_protected_key(&self, key: &PageKey) -> bool {
        let Some(ref active) = self.active_path else {
            return false;
        };
        if key.0 != *active {
            return false;
        }
        key.1 == self.current_page || self.last_shown_page == Some(key.1)
    }

    fn evict_ram(&mut self) {
        while self.ram_used_bytes > self.ram_budget_bytes {
            let victim = self
                .ram_pages
                .iter()
                .filter(|(k, _)| !self.is_protected_key(k))
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(k, _)| k.clone());
            let Some(victim_key) = victim else {
                break;
            };
            if let Some(removed) = self.ram_pages.remove(&victim_key) {
                self.ram_used_bytes = self.ram_used_bytes.saturating_sub(removed.byte_size);
            }
            if let Some(vram) = self.vram_pages.remove(&victim_key) {
                self.vram_used_bytes = self.vram_used_bytes.saturating_sub(vram.byte_size);
            }
        }
    }

    fn evict_vram(&mut self) {
        while self.vram_pages.len() > MIN_VRAM_TEXTURES
            && self.vram_used_bytes > self.vram_budget_bytes
        {
            let victim = self
                .vram_pages
                .iter()
                .filter(|(k, _)| !self.is_protected_key(k))
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(k, _)| k.clone());
            let Some(victim_key) = victim else {
                break;
            };
            if let Some(removed) = self.vram_pages.remove(&victim_key) {
                self.vram_used_bytes = self.vram_used_bytes.saturating_sub(removed.byte_size);
            }
        }
    }

    /// Compute directional prefetch targets (`+dir`, `-dir`, `+2*dir`) within `1..total`.
    fn directional_prefetch_targets(&self, total: usize) -> Vec<usize> {
        if self.ram_budget_bytes == 0 || total <= 1 {
            return Vec::new();
        }
        let dir = if self.scroll_dir < 0 { -1isize } else { 1isize };
        let offsets = [dir, -dir, dir.saturating_mul(2)];
        let mut out = Vec::with_capacity(offsets.len());
        for off in offsets {
            if let Some(idx) = self.current_page.checked_add_signed(off)
                && idx > 0
                && idx < total
                && !out.contains(&idx)
            {
                out.push(idx);
            }
        }
        out
    }

    fn queue_needed_pages(&mut self) {
        let Some(total) = self.page_count.filter(|&n| n > 1) else {
            return;
        };
        let Some(path) = self.active_path.clone() else {
            return;
        };
        let Some(tx) = self.cmd_tx.clone() else {
            return;
        };

        let cur = self.current_page;
        let prefetch = self.directional_prefetch_targets(total);

        let mut keep_pages = Vec::with_capacity(prefetch.len().saturating_add(1));
        if cur > 0 {
            keep_pages.push(cur);
        }
        for &p in &prefetch {
            if !keep_pages.contains(&p) {
                keep_pages.push(p);
            }
        }

        let _ = tx.send(WorkerCommand::PrunePrefetch {
            path: path.clone(),
            keep_pages: keep_pages.clone(),
        });
        self.in_flight.retain(|(p, idx)| *p == path && keep_pages.contains(idx));

        // Promote an already-in-flight active page without re-enqueuing a duplicate render, or
        // enqueue it at the front if it is not yet in flight.
        if cur > 0 {
            let key = (path.clone(), cur);
            if !self.ram_pages.contains_key(&key) && !self.failed_pages.contains_key(&key) {
                if self.in_flight.contains(&key) {
                    let _ = tx.send(WorkerCommand::Promote { path: path.clone(), page_idx: cur });
                } else if tx
                    .send(WorkerCommand::RenderPage {
                        path: path.clone(),
                        page_idx: cur,
                        priority: true,
                    })
                    .is_ok()
                {
                    self.in_flight.insert(key);
                }
            }
        }

        for page_idx in prefetch {
            let key = (path.clone(), page_idx);
            if self.ram_pages.contains_key(&key)
                || self.in_flight.contains(&key)
                || self.failed_pages.contains_key(&key)
            {
                continue;
            }
            if tx
                .send(WorkerCommand::RenderPage { path: path.clone(), page_idx, priority: false })
                .is_ok()
            {
                self.in_flight.insert(key);
            }
        }
    }

    /// Jump to a 0-based page index (clamped to the document's page range).
    pub(super) fn set_page(&mut self, target_page: usize) -> bool {
        let Some(total) = self.page_count.filter(|&n| n > 1) else {
            return false;
        };
        let clamped = target_page.min(total.saturating_sub(1));
        if clamped == self.current_page {
            return false;
        }
        self.scroll_dir = if clamped > self.current_page { 1 } else { -1 };
        self.current_page = clamped;
        self.jump_input_active = false;
        if let Some(path) = self.active_path.clone() {
            self.remember_page(path.clone(), clamped);
            let key = (path, clamped);
            if self.ram_pages.contains_key(&key) {
                let tick = self.next_tick();
                if let Some(ram) = self.ram_pages.get_mut(&key) {
                    ram.last_used = tick;
                }
            }
        }
        self.evict_ram();
        self.queue_needed_pages();
        true
    }

    /// Step forward (`delta > 0`) or backward (`delta < 0`) by `delta` pages.
    pub(super) fn step_pages(&mut self, delta: isize) -> bool {
        if delta == 0 {
            return false;
        }
        let target = if delta > 0 {
            self.current_page.saturating_add(delta.unsigned_abs())
        } else {
            self.current_page.saturating_sub(delta.unsigned_abs())
        };
        self.set_page(target)
    }

    /// Process raw `egui::Event::MouseWheel` events to flip pages.
    pub(super) fn handle_wheel_events(&mut self, events: &[egui::Event], now: Instant) -> bool {
        if !self.is_multi_page() {
            return false;
        }

        if self
            .last_scroll_time
            .is_some_and(|prev| now.saturating_duration_since(prev) > SCROLL_ACCUM_RESET)
        {
            self.scroll_accum_pts = 0.0;
        }

        let mut net_steps: isize = 0;
        let mut saw_wheel = false;

        for event in events {
            let egui::Event::MouseWheel { unit, delta, modifiers, .. } = event else {
                continue;
            };
            if modifiers.ctrl || modifiers.command || delta.y == 0.0 {
                continue;
            }
            saw_wheel = true;
            match unit {
                egui::MouseWheelUnit::Line | egui::MouseWheelUnit::Page => {
                    if delta.y < 0.0 {
                        net_steps = net_steps.saturating_add(1);
                    } else {
                        net_steps = net_steps.saturating_sub(1);
                    }
                    self.scroll_accum_pts = 0.0;
                },
                egui::MouseWheelUnit::Point => {
                    self.scroll_accum_pts += delta.y;
                    while self.scroll_accum_pts <= -POINT_STEP_THRESHOLD {
                        net_steps = net_steps.saturating_add(1);
                        self.scroll_accum_pts += POINT_STEP_THRESHOLD;
                    }
                    while self.scroll_accum_pts >= POINT_STEP_THRESHOLD {
                        net_steps = net_steps.saturating_sub(1);
                        self.scroll_accum_pts -= POINT_STEP_THRESHOLD;
                    }
                },
            }
        }

        if saw_wheel {
            self.last_scroll_time = Some(now);
        }

        if net_steps != 0 { self.step_pages(net_steps) } else { false }
    }

    /// Paint word-level overlays revealing hidden/invisible (or all) PDF text on the active page.
    pub(super) fn render_text_reveal_overlay(
        &mut self,
        ui: &mut egui::Ui,
        available_rect: egui::Rect,
        placement: ImagePlacement,
        path: &Path,
        page0_pixels: Option<&DecodedPixelBuffer>,
    ) {
        if self.reveal_mode == TextRevealMode::Off || self.active_path.as_deref() != Some(path) {
            return;
        }

        let cur_page = self.current_page;
        let active_color_img: Option<&egui::ColorImage> = if cur_page == 0 {
            page0_pixels.and_then(|b| match b {
                DecodedPixelBuffer::Srgb8(img) => Some(img),
                DecodedPixelBuffer::Deep { .. } => None,
            })
        } else {
            self.ram_pages.get(&(path.to_path_buf(), cur_page)).and_then(|ram| {
                match ram.pixels.as_ref() {
                    DecodedPixelBuffer::Srgb8(img) => Some(img),
                    DecodedPixelBuffer::Deep { .. } => None,
                }
            })
        };
        let had_pixels = active_color_img.is_some();

        let cache_valid = self.cached_reveal_words.as_ref().is_some_and(|c| {
            c.path == path && c.page_idx == cur_page && c.had_pixels == had_pixels
        });
        if !cache_valid {
            let Some(page_text) = self
                .text_cache
                .get(path)
                .and_then(|doc| doc.pages.get(cur_page))
                .and_then(Option::as_ref)
            else {
                return;
            };
            let words = extract_page_words(page_text)
                .into_iter()
                .map(|w| {
                    let low_contrast =
                        active_color_img.is_some_and(|img| is_match_low_contrast(img, &[w.rect]));
                    (w, low_contrast)
                })
                .collect();
            self.cached_reveal_words = Some(CachedRevealWords {
                path: path.to_path_buf(),
                page_idx: cur_page,
                had_pixels,
                words,
            });
        }

        let Some(ref cached) = self.cached_reveal_words else {
            return;
        };

        let painter = ui.painter().with_clip_rect(available_rect);
        let mode = self.reveal_mode;
        let style = self.reveal_style;

        for (word, low_contrast) in &cached.words {
            if !mode.matches(word.invisible_draw, *low_contrast) {
                continue;
            }
            let screen_rect =
                placement.uv_rect_to_screen(word.rect.x0, word.rect.y0, word.rect.x1, word.rect.y1);
            if !screen_rect.intersects(available_rect) || screen_rect.height() < 2.0 {
                continue;
            }

            let accent = if word.invisible_draw {
                egui::Color32::from_rgb(95, 235, 255)
            } else if *low_contrast {
                egui::Color32::from_rgb(255, 210, 75)
            } else {
                egui::Color32::from_rgb(140, 245, 165)
            };

            let font_size = (screen_rect.height() * 0.78).clamp(8.0, 42.0);
            let font_id = egui::FontId::monospace(font_size);

            match style {
                TextRevealStyle::Pill => {
                    let galley = painter.layout_no_wrap(word.text.clone(), font_id, accent);
                    let pad = egui::vec2(3.0, 1.0);
                    let pill_w = screen_rect.width().max(galley.size().x + pad.x * 2.0);
                    let pill_h = screen_rect.height().max(galley.size().y + pad.y * 2.0);
                    let pill_rect = egui::Rect::from_center_size(
                        screen_rect.center(),
                        egui::vec2(pill_w, pill_h),
                    );
                    painter.rect(
                        pill_rect,
                        3.0,
                        egui::Color32::from_rgba_unmultiplied(16, 18, 24, 212),
                        egui::Stroke::new(
                            1.0,
                            egui::Color32::from_rgba_unmultiplied(
                                accent.r(),
                                accent.g(),
                                accent.b(),
                                180,
                            ),
                        ),
                        egui::StrokeKind::Inside,
                    );
                    let text_pos = egui::pos2(
                        pill_rect.min.x + (pill_rect.width() - galley.size().x) * 0.5,
                        pill_rect.min.y + (pill_rect.height() - galley.size().y) * 0.5,
                    );
                    painter.galley(text_pos, galley, accent);
                },
                TextRevealStyle::Box => {
                    draw_dashed_rect(
                        &painter,
                        screen_rect.expand(1.0),
                        egui::Stroke::new(1.0, accent),
                        4.0,
                        3.0,
                    );
                    let shadow = painter.layout_no_wrap(
                        word.text.clone(),
                        font_id.clone(),
                        egui::Color32::from_black_alpha(190),
                    );
                    let galley = painter.layout_no_wrap(word.text.clone(), font_id, accent);
                    let text_pos = egui::pos2(
                        screen_rect.min.x,
                        screen_rect.min.y + (screen_rect.height() - galley.size().y) * 0.5,
                    );
                    painter.galley(text_pos + egui::vec2(1.0, 1.0), shadow, egui::Color32::BLACK);
                    painter.galley(text_pos, galley, accent);
                },
            }
        }
    }

    /// Paint yellow/orange highlight boxes for search matches on the current page, plus a
    /// floating high-contrast callout above the active match when zero-contrast/hidden text
    /// is detected.
    pub(super) fn render_search_highlights(
        &mut self,
        ui: &mut egui::Ui,
        available_rect: egui::Rect,
        placement: ImagePlacement,
        path: &Path,
        page0_pixels: Option<&DecodedPixelBuffer>,
    ) {
        if !self.search_open || self.active_path.as_deref() != Some(path) {
            self.active_match_is_hidden = false;
            return;
        }

        let _ = self.tick_search_debounce(Instant::now(), page0_pixels);
        self.ensure_current_page_geometry(path, page0_pixels);

        let cur_page = self.current_page;
        let Some(matches) =
            self.active_cached_query().and_then(|entry| entry.cached_page_matches(cur_page))
        else {
            self.active_match_is_hidden = false;
            return;
        };
        if matches.is_empty() {
            self.active_match_is_hidden = false;
            return;
        }

        let painter = ui.painter().with_clip_rect(available_rect);
        let active_color_img =
            page_color_image_from_ram(&self.ram_pages, path, cur_page, page0_pixels);
        let page_text = self
            .text_cache
            .get(path)
            .and_then(|doc| doc.pages.get(cur_page))
            .and_then(Option::as_ref);

        let mut active_callout: Option<(egui::Rect, String)> = None;
        let mut active_is_hidden = false;

        for (match_idx, m) in matches.iter().enumerate() {
            let is_active = self.active_match == Some((cur_page, match_idx));
            let (fill, stroke) = if is_active {
                (
                    egui::Color32::from_rgba_unmultiplied(255, 145, 0, 125),
                    egui::Stroke::new(1.5, egui::Color32::from_rgb(255, 175, 20)),
                )
            } else {
                (
                    egui::Color32::from_rgba_unmultiplied(255, 230, 50, 85),
                    egui::Stroke::new(1.0, egui::Color32::from_rgba_unmultiplied(230, 185, 0, 150)),
                )
            };

            let mut union_rect: Option<egui::Rect> = None;
            for r in &m.rects {
                let screen_rect = placement.uv_rect_to_screen(r.x0, r.y0, r.x1, r.y1).expand(1.5);
                if !screen_rect.intersects(available_rect) {
                    continue;
                }
                painter.rect(screen_rect, 2.0, fill, stroke, egui::StrokeKind::Outside);
                union_rect = Some(match union_rect {
                    Some(prev) => prev.union(screen_rect),
                    None => screen_rect,
                });
            }

            if is_active {
                let low_contrast = active_color_img
                    .map_or(m.invisible_draw, |img| is_match_low_contrast(img, &m.rects));
                active_is_hidden = low_contrast;
                if low_contrast
                    && let Some(anchor) = union_rect
                    && let Some(pt) = page_text
                {
                    let (_, matched, _) = match_snippet(pt, m.byte_start, m.byte_end);
                    active_callout = Some((anchor, matched));
                }
            }
        }

        self.active_match_is_hidden = active_is_hidden;

        // Floating high-contrast callout above the active zero-contrast match box.
        if let Some((anchor, matched_text)) = active_callout {
            let label = format!("[hidden] \"{matched_text}\"");
            let font_id = egui::FontId::monospace(12.0);
            let galley =
                painter.layout_no_wrap(label, font_id, egui::Color32::from_rgb(255, 235, 170));
            let pad = egui::vec2(8.0, 4.0);
            let box_size = galley.size() + pad * 2.0;

            let min_x = available_rect.min.x + 6.0;
            let max_x = (available_rect.max.x - box_size.x - 6.0).max(min_x);
            let x = (anchor.center().x - box_size.x * 0.5).clamp(min_x, max_x);

            let above_y = anchor.min.y - box_size.y - 6.0;
            let y = if above_y >= available_rect.min.y + 6.0 {
                above_y
            } else {
                (anchor.max.y + 6.0)
                    .min((available_rect.max.y - box_size.y - 6.0).max(available_rect.min.y + 6.0))
            };

            let callout_rect = egui::Rect::from_min_size(egui::pos2(x, y), box_size);
            painter.rect(
                callout_rect,
                4.0,
                egui::Color32::from_rgba_unmultiplied(24, 22, 16, 242),
                egui::Stroke::new(1.5, egui::Color32::from_rgb(255, 195, 50)),
                egui::StrokeKind::Inside,
            );
            painter.galley(callout_rect.min + pad, galley, egui::Color32::WHITE);
        }
    }

    /// Render the floating bottom-center PDF bar (shown on both single-page and multi-page PDFs)
    /// and/or inline PDF search bar.
    ///
    /// Returns the bar's screen rect so canvas drag/pan/Peek-A ignores clicks on the controls.
    pub(super) fn render_page_bar(
        &mut self,
        ui: &mut egui::Ui,
        available_rect: egui::Rect,
        bottom_inset: f32,
        page0_pixels: Option<&DecodedPixelBuffer>,
    ) -> Option<egui::Rect> {
        let path = self.active_path.clone()?;
        if self.search_open {
            if let Some(remaining) = self.tick_search_debounce(Instant::now(), page0_pixels) {
                ui.ctx().request_repaint_after(remaining);
            }
            self.ensure_current_page_geometry(&path, page0_pixels);
        }
        let is_multi = self.page_count.is_some_and(|n| n > 1);

        let total = self.page_count.unwrap_or(1);
        let cur = self.current_page;
        let cur_1 = cur.saturating_add(1);
        let can_prev = cur > 0;
        let can_next = cur.saturating_add(1) < total;
        let loading = self.is_current_page_loading();

        let indexing_progress = self.text_cache.get(&path).and_then(|doc| {
            if doc.complete {
                None
            } else {
                Some((doc.extracted_count, doc.pages.len().max(total)))
            }
        });
        let indexing_pending = self.text_in_flight.contains(&path) && indexing_progress.is_none();

        let area_pos = egui::pos2(available_rect.center().x, available_rect.max.y - bottom_inset);

        let mut requested_page: Option<usize> = None;
        let mut query_edited = false;
        let mut options_toggled = false;
        let mut enter_pressed: Option<bool> = None;
        let mut step_dir: Option<bool> = None;
        let mut close_search = false;
        let mut toggle_search = false;
        let mut next_reveal_mode: Option<TextRevealMode> = None;
        let mut toggle_style = false;

        let active_snippet = if self.search_open {
            self.active_match.and_then(|(active_page, active_idx)| {
                if active_page != self.current_page {
                    return None;
                }
                let m = self
                    .active_cached_query()
                    .and_then(|entry| entry.cached_page_matches(active_page))
                    .and_then(|matches| matches.get(active_idx))?;
                let page_text = self
                    .text_cache
                    .get(&path)
                    .and_then(|doc| doc.pages.get(active_page))
                    .and_then(Option::as_ref)?;
                let (before, matched, after) = match_snippet(page_text, m.byte_start, m.byte_end);
                Some((before, matched, after, self.active_match_is_hidden || m.invisible_draw))
            })
        } else {
            None
        };
        let search_counter = self.format_search_counter();
        let has_matches = self.active_cached_query().is_some_and(|e| e.total > 0);

        let resp = egui::Area::new(egui::Id::unique("pdf_page_browser_bar"))
            .pivot(egui::Align2::CENTER_BOTTOM)
            .fixed_pos(area_pos)
            .order(egui::Order::Foreground)
            .interactable(true)
            .show(ui.ctx(), |ui| {
                egui::Frame::new()
                    .fill(egui::Color32::from_rgba_unmultiplied(18, 20, 26, 228))
                    .stroke(egui::Stroke::new(1.0, egui::Color32::from_rgb(75, 85, 105)))
                    .corner_radius(6.0)
                    .inner_margin(egui::Margin::symmetric(8, 5))
                    .show(ui, |ui| {
                        ui.vertical_centered(|ui| {
                            ui.spacing_mut().item_spacing.y = 4.0;

                            if self.search_open {
                                ui.horizontal(|ui| {
                                    ui.spacing_mut().item_spacing.x = 4.0;

                                    let edit = ui.add(
                                        egui::TextEdit::singleline(&mut self.search_query)
                                            .desired_width(180.0)
                                            .hint_text("Search PDF…"),
                                    );
                                    if self.search_focus_requested {
                                        edit.request_focus();
                                        self.search_focus_requested = false;
                                    }
                                    self.search_input_focused = edit.has_focus();
                                    if edit.changed() {
                                        query_edited = true;
                                    }
                                    if edit.has_focus()
                                        && ui.input(|i| i.key_pressed(egui::Key::Enter))
                                    {
                                        let shift = ui.input(|i| i.modifiers.shift);
                                        enter_pressed = Some(!shift);
                                        edit.request_focus();
                                    }

                                    let toggle_btn = |ui: &mut egui::Ui,
                                                      label: &str,
                                                      active: bool,
                                                      tip: &str|
                                     -> bool {
                                        let text = egui::RichText::new(label).monospace().size(11.0);
                                        let btn = if active {
                                            egui::Button::new(text.color(egui::Color32::BLACK))
                                                .fill(egui::Color32::from_rgb(255, 195, 70))
                                                .small()
                                        } else {
                                            egui::Button::new(text).small()
                                        };
                                        ui.add(btn).on_hover_text(tip).clicked()
                                    };

                                    if toggle_btn(
                                        ui,
                                        "Aa",
                                        self.search_options.case_sensitive,
                                        "Case-sensitive search",
                                    ) {
                                        self.search_options.case_sensitive =
                                            !self.search_options.case_sensitive;
                                        options_toggled = true;
                                    }
                                    if toggle_btn(
                                        ui,
                                        ".*",
                                        self.search_options.regex,
                                        "Regular expression search",
                                    ) {
                                        self.search_options.regex = !self.search_options.regex;
                                        options_toggled = true;
                                    }
                                    if toggle_btn(
                                        ui,
                                        "Vis",
                                        self.search_options.skip_hidden,
                                        "Skip invisible / zero-contrast text",
                                    ) {
                                        self.search_options.skip_hidden =
                                            !self.search_options.skip_hidden;
                                        options_toggled = true;
                                    }

                                    if let Some(ref err) = self.search_error {
                                        ui.label(
                                            egui::RichText::new("Regex err")
                                                .monospace()
                                                .size(11.0)
                                                .color(egui::Color32::from_rgb(255, 110, 110)),
                                        )
                                        .on_hover_text(err);
                                    } else {
                                        if let Some((done, all)) = indexing_progress {
                                            ui.add(egui::Spinner::new().size(11.0));
                                            ui.label(
                                                egui::RichText::new(format!("idx {done}/{all}"))
                                                    .monospace()
                                                    .size(10.5)
                                                    .color(egui::Color32::GRAY),
                                            );
                                        } else if indexing_pending {
                                            ui.add(egui::Spinner::new().size(11.0));
                                        }

                                        if let Some((counter, color)) = search_counter.as_ref() {
                                            ui.label(
                                                egui::RichText::new(counter)
                                                    .monospace()
                                                    .size(11.5)
                                                    .color(*color),
                                            );
                                        }
                                    }

                                    if ui
                                        .add_enabled(has_matches, egui::Button::new("▲").small())
                                        .on_hover_text("Previous match (Shift+Enter / Shift+F3)")
                                        .clicked()
                                    {
                                        step_dir = Some(false);
                                    }
                                    if ui
                                        .add_enabled(has_matches, egui::Button::new("▼").small())
                                        .on_hover_text("Next match (Enter / F3)")
                                        .clicked()
                                    {
                                        step_dir = Some(true);
                                    }
                                    if ui
                                        .add(egui::Button::new("×").small())
                                        .on_hover_text("Close PDF search (Esc)")
                                        .clicked()
                                    {
                                        close_search = true;
                                    }
                                });

                                if let Some((before, matched, after, is_hidden)) = active_snippet {
                                    ui.horizontal(|ui| {
                                        ui.spacing_mut().item_spacing.x = 3.0;
                                        if is_hidden {
                                            ui.label(
                                                egui::RichText::new("[hidden]")
                                                    .monospace()
                                                    .size(10.5)
                                                    .strong()
                                                    .color(egui::Color32::from_rgb(255, 195, 70)),
                                            );
                                        }
                                        if !before.is_empty() {
                                            ui.label(
                                                egui::RichText::new(before)
                                                    .monospace()
                                                    .size(10.5)
                                                    .color(egui::Color32::GRAY),
                                            );
                                        }
                                        ui.label(
                                            egui::RichText::new(matched)
                                                .monospace()
                                                .size(10.5)
                                                .strong()
                                                .color(egui::Color32::from_rgb(255, 200, 70)),
                                        );
                                        if !after.is_empty() {
                                            ui.label(
                                                egui::RichText::new(after)
                                                    .monospace()
                                                    .size(10.5)
                                                    .color(egui::Color32::GRAY),
                                            );
                                        }
                                    });
                                }
                            } else {
                                self.search_input_focused = false;
                            }

                            ui.horizontal(|ui| {
                                ui.spacing_mut().item_spacing.x = 4.0;

                                if is_multi {
                                    if ui
                                        .add_enabled(can_prev, egui::Button::new("|<").small())
                                        .on_hover_text("First page")
                                        .clicked()
                                    {
                                        requested_page = Some(0);
                                    }
                                    if ui
                                        .add_enabled(can_prev, egui::Button::new("<").small())
                                        .on_hover_text("Previous page (scroll wheel up)")
                                        .clicked()
                                    {
                                        requested_page = Some(cur.saturating_sub(1));
                                    }

                                    if self.jump_input_active {
                                        let edit_resp = ui.add(
                                            egui::TextEdit::singleline(&mut self.jump_input_buf)
                                                .desired_width(48.0)
                                                .align(egui::Align2::CENTER_CENTER),
                                        );
                                        if self.jump_focus_requested {
                                            edit_resp.request_focus();
                                            self.jump_focus_requested = false;
                                        }
                                        let enter = ui.input(|i| i.key_pressed(egui::Key::Enter));
                                        let esc = ui.input(|i| i.key_pressed(egui::Key::Escape));
                                        if esc {
                                            self.jump_input_active = false;
                                        } else if enter || edit_resp.lost_focus() {
                                            if let Ok(parsed) =
                                                self.jump_input_buf.trim().parse::<usize>()
                                                && parsed >= 1
                                            {
                                                requested_page = Some(parsed.saturating_sub(1));
                                            }
                                            self.jump_input_active = false;
                                        }
                                        ui.label(
                                            egui::RichText::new(format!("/ {total}"))
                                                .monospace()
                                                .size(12.0)
                                                .color(egui::Color32::LIGHT_GRAY),
                                        );
                                    } else {
                                        let label = format!("Page {cur_1} / {total}");
                                        let btn = ui
                                            .add(
                                                egui::Button::new(
                                                    egui::RichText::new(label)
                                                        .monospace()
                                                        .size(12.0)
                                                        .color(egui::Color32::WHITE),
                                                )
                                                .frame(false),
                                            )
                                            .on_hover_text(
                                                "Click to jump to page • Scroll mouse wheel to change pages",
                                            );
                                        if btn.clicked() {
                                            self.jump_input_active = true;
                                            self.jump_input_buf = cur_1.to_string();
                                            self.jump_focus_requested = true;
                                        }
                                    }

                                    if loading {
                                        ui.add(egui::Spinner::new().size(12.0));
                                    }

                                    if ui
                                        .add_enabled(can_next, egui::Button::new(">").small())
                                        .on_hover_text("Next page (scroll wheel down)")
                                        .clicked()
                                    {
                                        requested_page = Some(cur.saturating_add(1));
                                    }
                                    if ui
                                        .add_enabled(can_next, egui::Button::new(">|").small())
                                        .on_hover_text("Last page")
                                        .clicked()
                                    {
                                        requested_page = Some(total.saturating_sub(1));
                                    }

                                    ui.separator();
                                }

                                let find_label = egui::RichText::new("Find").monospace().size(11.0);
                                let find_btn = if self.search_open {
                                    egui::Button::new(find_label.color(egui::Color32::BLACK))
                                        .fill(egui::Color32::from_rgb(255, 195, 70))
                                        .small()
                                } else {
                                    egui::Button::new(find_label).small()
                                };
                                if ui
                                    .add(find_btn)
                                    .on_hover_text("Search inside PDF (/)")
                                    .clicked()
                                {
                                    toggle_search = true;
                                }

                                let reveal_active = self.reveal_mode != TextRevealMode::Off;
                                let reveal_label = egui::RichText::new(self.reveal_mode.label())
                                    .monospace()
                                    .size(11.0);
                                let reveal_btn = if reveal_active {
                                    egui::Button::new(reveal_label.color(egui::Color32::BLACK))
                                        .fill(egui::Color32::from_rgb(95, 225, 245))
                                        .small()
                                } else {
                                    egui::Button::new(reveal_label).small()
                                };
                                let reveal_resp =
                                    ui.add(reveal_btn).on_hover_text(self.reveal_mode.tooltip());
                                if reveal_resp.clicked() {
                                    next_reveal_mode = Some(self.reveal_mode.next());
                                } else if reveal_resp.secondary_clicked() && reveal_active {
                                    next_reveal_mode = Some(TextRevealMode::Off);
                                }

                                if reveal_active {
                                    let style_label =
                                        egui::RichText::new(self.reveal_style.label())
                                            .monospace()
                                            .size(11.0);
                                    if ui
                                        .add(egui::Button::new(style_label).small())
                                        .on_hover_text(self.reveal_style.tooltip())
                                        .clicked()
                                    {
                                        toggle_style = true;
                                    }
                                    if !self.search_open
                                        && (indexing_progress.is_some() || indexing_pending)
                                    {
                                        ui.add(egui::Spinner::new().size(11.0));
                                    }
                                }
                            });
                        });
                    });
            });

        if close_search {
            self.close_search();
        } else if toggle_search {
            if self.search_open {
                self.close_search();
            } else {
                let _ = self.open_search(Some(ui.ctx().clone()));
            }
        } else {
            if query_edited {
                self.schedule_search_debounce(Instant::now());
                if self.search_debounce_deadline.is_some() {
                    ui.ctx().request_repaint_after(SEARCH_DEBOUNCE);
                }
            }
            if options_toggled {
                self.execute_search(true, false, page0_pixels);
            }
            if let Some(forward) = enter_pressed {
                if self.search_dirty
                    || self.search_debounce_deadline.is_some()
                    || self.search_awaiting_enter
                {
                    self.execute_search(true, true, page0_pixels);
                } else {
                    let _ = self.step_match_with_pixels(forward, page0_pixels);
                }
            } else if let Some(forward) = step_dir {
                let _ = self.step_match_with_pixels(forward, page0_pixels);
            }
        }

        if let Some(mode) = next_reveal_mode {
            self.set_reveal_mode(mode, Some(ui.ctx().clone()));
        }
        if toggle_style {
            self.toggle_reveal_style();
        }

        if let Some(target) = requested_page {
            self.set_page(target);
        }

        Some(resp.response.rect)
    }

    fn remove_cached_pages_for_path(&mut self, path: &Path) {
        self.ram_pages.retain(|(p, _), entry| {
            if p == path {
                self.ram_used_bytes = self.ram_used_bytes.saturating_sub(entry.byte_size);
                false
            } else {
                true
            }
        });
        self.vram_pages.retain(|(p, _), entry| {
            if p == path {
                self.vram_used_bytes = self.vram_used_bytes.saturating_sub(entry.byte_size);
                false
            } else {
                true
            }
        });
        self.failed_pages.retain(|(p, _), _| p != path);
        self.in_flight.retain(|(p, _)| p != path);
        self.text_cache.remove(path);
        self.text_in_flight.remove(path);
    }

    /// Invalidate cached pages, text index, and worker document for `path` (e.g. after edit/reload).
    pub(super) fn invalidate_path(&mut self, path: &Path) {
        self.last_page_by_path.remove(path);
        self.page_count_by_path.remove(path);
        self.remove_cached_pages_for_path(path);
        if self.active_path.as_deref() == Some(path) {
            self.page_count = None;
            self.last_shown_page = None;
            self.current_page = 0;
            self.search_debounce_deadline = None;
            self.search_awaiting_enter = false;
            self.search_dirty = false;
            self.active_search_cache = None;
            self.clear_search_results();
            self.cached_reveal_words = None;
            if let Some(ref tx) = self.cmd_tx {
                let _ = tx.send(WorkerCommand::Invalidate { path: path.to_path_buf() });
                let _ = tx.send(WorkerCommand::Open { path: path.to_path_buf() });
                if self.search_open || self.reveal_mode != TextRevealMode::Off {
                    let _ = tx.send(WorkerCommand::ExtractText { path: path.to_path_buf() });
                    self.text_in_flight.insert(path.to_path_buf());
                }
            }
        } else if let Some(ref tx) = self.cmd_tx {
            let _ = tx.send(WorkerCommand::Invalidate { path: path.to_path_buf() });
        }
    }

    /// Migrate cached pages, text index, and session state when a PDF file is renamed in place.
    pub(super) fn migrate_renamed_path(&mut self, old_path: &Path, new_path: &Path) {
        if old_path == new_path {
            return;
        }
        let new_buf = new_path.to_path_buf();
        if let Some(page) = self.last_page_by_path.remove(old_path) {
            self.last_page_by_path.insert(new_buf.clone(), page);
        }
        if let Some(count) = self.page_count_by_path.remove(old_path) {
            self.page_count_by_path.insert(new_buf.clone(), count);
        }
        if let Some(text_doc) = self.text_cache.remove(old_path) {
            self.text_cache.insert(new_buf.clone(), text_doc);
        }
        self.text_in_flight.remove(old_path);

        let ram_keys: Vec<PageKey> =
            self.ram_pages.keys().filter(|(p, _)| p == old_path).cloned().collect();
        for key in ram_keys {
            if let Some(entry) = self.ram_pages.remove(&key) {
                self.ram_pages.insert((new_buf.clone(), key.1), entry);
            }
        }

        let vram_keys: Vec<PageKey> =
            self.vram_pages.keys().filter(|(p, _)| p == old_path).cloned().collect();
        for key in vram_keys {
            if let Some(entry) = self.vram_pages.remove(&key) {
                self.vram_pages.insert((new_buf.clone(), key.1), entry);
            }
        }

        self.failed_pages.retain(|(p, _), _| p != old_path);
        self.in_flight.retain(|(p, _)| p != old_path);

        if self.active_path.as_deref() == Some(old_path) {
            self.active_path = Some(new_buf.clone());
            if let Some(ref mut cache) = self.active_search_cache {
                cache.rename_path(new_buf.clone());
            }
            self.cached_reveal_words = None;
            if let Some(ref tx) = self.cmd_tx {
                let _ = tx.send(WorkerCommand::Invalidate { path: old_path.to_path_buf() });
                let _ = tx.send(WorkerCommand::Open { path: new_buf });
            }
        } else if let Some(ref tx) = self.cmd_tx {
            let _ = tx.send(WorkerCommand::Invalidate { path: old_path.to_path_buf() });
        }
    }

    /// Clear all cached pages, text indices, and worker documents (e.g. on directory change).
    pub(super) fn clear(&mut self) {
        self.active_path = None;
        self.active_file_id = None;
        self.page_count = None;
        self.current_page = 0;
        self.last_shown_page = None;
        self.scroll_dir = 1;
        self.ram_pages.clear();
        self.vram_pages.clear();
        self.ram_used_bytes = 0;
        self.vram_used_bytes = 0;
        self.failed_pages.clear();
        self.in_flight.clear();
        self.text_cache.clear();
        self.text_in_flight.clear();
        self.page_count_by_path.clear();
        self.scroll_accum_pts = 0.0;
        self.last_scroll_time = None;
        self.jump_input_active = false;
        self.jump_input_buf.clear();
        self.jump_focus_requested = false;
        self.search_open = false;
        self.search_input_focused = false;
        self.search_focus_requested = false;
        self.search_error = None;
        self.search_debounce_deadline = None;
        self.search_awaiting_enter = false;
        self.search_dirty = false;
        self.active_search_cache = None;
        self.clear_search_results();
        self.reveal_mode = TextRevealMode::Off;
        self.reveal_style = TextRevealStyle::Pill;
        self.cached_reveal_words = None;
        if let Some(ref tx) = self.cmd_tx {
            let _ = tx.send(WorkerCommand::Clear);
        }
    }
}

fn draw_dashed_segment(
    painter: &egui::Painter,
    start: egui::Pos2,
    end: egui::Pos2,
    stroke: egui::Stroke,
    dash: f32,
    gap: f32,
) {
    let delta = end - start;
    let total = delta.length();
    if total <= f32::EPSILON {
        return;
    }
    let dir = delta / total;
    let step = (dash + gap).max(1.0);
    let mut dist = 0.0;
    while dist < total {
        let seg_end = (dist + dash).min(total);
        painter.line_segment([start + dir * dist, start + dir * seg_end], stroke);
        dist += step;
    }
}

fn draw_dashed_rect(
    painter: &egui::Painter,
    rect: egui::Rect,
    stroke: egui::Stroke,
    dash: f32,
    gap: f32,
) {
    let tl = rect.left_top();
    let tr = rect.right_top();
    let br = rect.right_bottom();
    let bl = rect.left_bottom();
    draw_dashed_segment(painter, tl, tr, stroke, dash, gap);
    draw_dashed_segment(painter, tr, br, stroke, dash, gap);
    draw_dashed_segment(painter, br, bl, stroke, dash, gap);
    draw_dashed_segment(painter, bl, tl, stroke, dash, gap);
}

fn cap_color_image_to_max_texture(mut color_image: egui::ColorImage) -> egui::ColorImage {
    let w = color_image.width();
    let h = color_image.height();
    if w <= MAX_TEXTURE_SIDE && h <= MAX_TEXTURE_SIDE {
        return color_image;
    }

    let scale = (MAX_TEXTURE_SIDE as f32) / (w.max(h) as f32);
    let new_w = ((w as f32 * scale).round() as usize).clamp(1, MAX_TEXTURE_SIDE);
    let new_h = ((h as f32 * scale).round() as usize).clamp(1, MAX_TEXTURE_SIDE);

    let resized = {
        let raw_pixels = color_image.as_raw_mut();
        FastImage::from_slice_u8(w as u32, h as u32, raw_pixels, PixelType::U8x4).ok().and_then(
            |src_image| {
                let mut dst_image = FastImage::new(new_w as u32, new_h as u32, PixelType::U8x4);
                let mut resizer = Resizer::new();
                resizer.resize(&src_image, &mut dst_image, None).ok().map(|_| dst_image)
            },
        )
    };

    if let Some(dst_image) = resized {
        egui::ColorImage::from_rgba_premultiplied([new_w, new_h], dst_image.buffer())
    } else {
        color_image
    }
}

fn get_or_load_doc<'a>(
    doc_cache: &'a mut VecDeque<(PathBuf, hayro::hayro_syntax::Pdf)>,
    path: &Path,
) -> Result<&'a hayro::hayro_syntax::Pdf, String> {
    if let Some(pos) = doc_cache.iter().position(|(p, _)| p == path) {
        if pos != 0
            && let Some(entry) = doc_cache.remove(pos)
        {
            doc_cache.push_front(entry);
        }
        return doc_cache
            .front()
            .map(|(_, doc)| doc)
            .ok_or_else(|| "PDF document cache empty".to_string());
    }

    let bytes = fs::read(path).map_err(|e| format!("Failed to read PDF: {e}"))?;
    let doc = crate::pdf_render::parse_pdf(bytes)?;
    doc_cache.push_front((path.to_path_buf(), doc));
    while doc_cache.len() > MAX_CACHED_DOCS {
        let _ = doc_cache.pop_back();
    }
    doc_cache.front().map(|(_, doc)| doc).ok_or_else(|| "PDF document cache empty".to_string())
}

fn pdf_worker_loop(
    cmd_rx: Receiver<WorkerCommand>,
    res_tx: Sender<WorkerResponse>,
    pdf_config: PdfConfig,
    egui_ctx: Option<egui::Context>,
) {
    let mut doc_cache: VecDeque<(PathBuf, hayro::hayro_syntax::Pdf)> = VecDeque::new();
    let mut queue: VecDeque<PageKey> = VecDeque::new();
    let mut text_queue: VecDeque<(PathBuf, usize, usize)> = VecDeque::new();

    let enqueue =
        |queue: &mut VecDeque<PageKey>, path: PathBuf, page_idx: usize, priority: bool| {
            if priority {
                queue.retain(|(p, idx)| !(*p == path && *idx == page_idx));
                queue.push_front((path, page_idx));
            } else if !queue.iter().any(|(p, idx)| *p == path && *idx == page_idx) {
                queue.push_back((path, page_idx));
            }
        };

    loop {
        let first_cmd = if queue.is_empty() && text_queue.is_empty() {
            match cmd_rx.recv() {
                Ok(cmd) => Some(cmd),
                Err(_) => return,
            }
        } else {
            match cmd_rx.try_recv() {
                Ok(cmd) => Some(cmd),
                Err(crossbeam_channel::TryRecvError::Empty) => None,
                Err(crossbeam_channel::TryRecvError::Disconnected) => return,
            }
        };

        let mut latest_open: Option<PathBuf> = None;
        let mut latest_extract: Option<PathBuf> = None;
        let handle_cmd = |cmd: WorkerCommand,
                          doc_cache: &mut VecDeque<(PathBuf, hayro::hayro_syntax::Pdf)>,
                          queue: &mut VecDeque<PageKey>,
                          text_queue: &mut VecDeque<(PathBuf, usize, usize)>,
                          latest_open: &mut Option<PathBuf>,
                          latest_extract: &mut Option<PathBuf>| {
            match cmd {
                WorkerCommand::Open { path } => {
                    queue.retain(|(p, _)| *p == path);
                    *latest_open = Some(path);
                },
                WorkerCommand::RenderPage { path, page_idx, priority } => {
                    enqueue(queue, path, page_idx, priority);
                },
                WorkerCommand::Promote { path, page_idx } => {
                    if let Some(pos) =
                        queue.iter().position(|(p, idx)| *p == path && *idx == page_idx)
                        && pos != 0
                        && let Some(item) = queue.remove(pos)
                    {
                        queue.push_front(item);
                    }
                },
                WorkerCommand::PrunePrefetch { path, keep_pages } => {
                    queue.retain(|(p, idx)| *p == path && keep_pages.contains(idx));
                },
                WorkerCommand::ExtractText { path } => {
                    text_queue.clear();
                    *latest_extract = Some(path);
                },
                WorkerCommand::Invalidate { path } => {
                    doc_cache.retain(|(p, _)| *p != path);
                    queue.retain(|(p, _)| *p != path);
                    text_queue.retain(|(p, _, _)| *p != path);
                    if latest_open.as_ref() == Some(&path) {
                        *latest_open = None;
                    }
                    if latest_extract.as_ref() == Some(&path) {
                        *latest_extract = None;
                    }
                },
                WorkerCommand::Clear => {
                    doc_cache.clear();
                    queue.clear();
                    text_queue.clear();
                    *latest_open = None;
                    *latest_extract = None;
                },
            }
        };

        if let Some(cmd) = first_cmd {
            handle_cmd(
                cmd,
                &mut doc_cache,
                &mut queue,
                &mut text_queue,
                &mut latest_open,
                &mut latest_extract,
            );
            while let Ok(cmd) = cmd_rx.try_recv() {
                handle_cmd(
                    cmd,
                    &mut doc_cache,
                    &mut queue,
                    &mut text_queue,
                    &mut latest_open,
                    &mut latest_extract,
                );
            }
        }

        if let Some(open_path) = latest_open {
            let page_count = match get_or_load_doc(&mut doc_cache, &open_path) {
                Ok(doc) => doc.pages().len(),
                Err(_) => 0,
            };
            if res_tx.send(WorkerResponse::Opened { path: open_path, page_count }).is_err() {
                return;
            }
            if let Some(ref ctx) = egui_ctx {
                ctx.request_repaint();
            }
        }

        if let Some(extract_path) = latest_extract {
            let total_pages = match get_or_load_doc(&mut doc_cache, &extract_path) {
                Ok(doc) => doc.pages().len(),
                Err(_) => 0,
            };
            if total_pages == 0 {
                if res_tx
                    .send(WorkerResponse::TextIndexComplete { path: extract_path, total_pages: 0 })
                    .is_err()
                {
                    return;
                }
                if let Some(ref ctx) = egui_ctx {
                    ctx.request_repaint();
                }
            } else {
                for page_idx in 0..total_pages {
                    text_queue.push_back((extract_path.clone(), page_idx, total_pages));
                }
            }
        }

        // Always prioritize interactive page renders over background text extraction.
        if let Some((path, page_idx)) = queue.pop_front() {
            let mem_limit = crate::scanner::get_image_memory_limit();
            let render_result = get_or_load_doc(&mut doc_cache, &path).and_then(|doc| {
                crate::pdf_render::render_pdf_page_from_doc(doc, page_idx, pdf_config, mem_limit)
            });

            let response = match render_result {
                Ok(dyn_img) => {
                    let resolution = (dyn_img.width(), dyn_img.height());
                    let rgba = dyn_img.to_rgba8();
                    let color_image = egui::ColorImage::from_rgba_unmultiplied(
                        [rgba.width() as usize, rgba.height() as usize],
                        rgba.as_flat_samples().as_slice(),
                    );
                    let image = cap_color_image_to_max_texture(color_image);
                    WorkerResponse::PageReady { path, page_idx, image, resolution }
                },
                Err(message) => WorkerResponse::PageFailed { path, page_idx, message },
            };

            if res_tx.send(response).is_err() {
                return;
            }
            if let Some(ref ctx) = egui_ctx {
                ctx.request_repaint();
            }
            continue;
        }

        if let Some((path, page_idx, total_pages)) = text_queue.pop_front() {
            let text = get_or_load_doc(&mut doc_cache, &path)
                .ok()
                .and_then(|doc| extract_page_text_from_doc(doc, page_idx))
                .unwrap_or_default();

            if res_tx
                .send(WorkerResponse::TextPageExtracted {
                    path: path.clone(),
                    page_idx,
                    total_pages,
                    text,
                })
                .is_err()
            {
                return;
            }

            let finished_doc = !text_queue.iter().any(|(p, _, _)| *p == path);
            if finished_doc
                && res_tx.send(WorkerResponse::TextIndexComplete { path, total_pages }).is_err()
            {
                return;
            }
            if let Some(ref ctx) = egui_ctx {
                ctx.request_repaint();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use super::*;

    fn wheel_event(unit: egui::MouseWheelUnit, dy: f32, ctrl: bool) -> egui::Event {
        egui::Event::MouseWheel {
            unit,
            delta: egui::vec2(0.0, dy),
            phase: egui::TouchPhase::Move,
            source: egui::MouseWheelSource::Wheel,
            modifiers: egui::Modifiers { ctrl, ..egui::Modifiers::NONE },
        }
    }

    fn build_n_page_pdf(page_dims: &[(u32, u32, u8)]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(b"%PDF-1.4\n");
        let stream_obj = |data: &[u8]| {
            let mut obj = format!("<< /Length {} >>\nstream\n", data.len()).into_bytes();
            obj.extend_from_slice(data);
            obj.extend_from_slice(b"\nendstream");
            obj
        };
        let gray_obj = |w: u32, h: u32, val: u8| {
            let px = vec![val; (w * h) as usize];
            let mut obj = format!(
                "<< /Type /XObject /Subtype /Image /Width {w} /Height {h} /ColorSpace /DeviceGray /BitsPerComponent 8 /Length {} >>\nstream\n",
                px.len()
            )
            .into_bytes();
            obj.extend_from_slice(&px);
            obj.extend_from_slice(b"\nendstream");
            obj
        };

        let mut kids = String::new();
        let mut objects: Vec<Vec<u8>> =
            vec![b"<< /Type /Catalog /Pages 2 0 R >>".to_vec(), Vec::new()];
        for (i, &(w, h, val)) in page_dims.iter().enumerate() {
            let page_obj_id = 3 + i * 3;
            let content_obj_id = page_obj_id + 1;
            let img_obj_id = page_obj_id + 2;
            if !kids.is_empty() {
                kids.push(' ');
            }
            kids.push_str(&format!("{page_obj_id} 0 R"));
            objects.push(
                format!(
                    "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 {w} {h}] /Resources << /XObject << /Im0 {img_obj_id} 0 R >> >> /Contents {content_obj_id} 0 R >>"
                )
                .into_bytes(),
            );
            objects.push(stream_obj(format!("q {w} 0 0 {h} 0 0 cm /Im0 Do Q").as_bytes()));
            objects.push(gray_obj(w, h, val));
        }
        objects[1] =
            format!("<< /Type /Pages /Kids [{kids}] /Count {} >>", page_dims.len()).into_bytes();

        let mut offsets = Vec::with_capacity(objects.len());
        for (idx, body) in objects.iter().enumerate() {
            offsets.push(out.len());
            let _ = writeln!(&mut out, "{} 0 obj", idx + 1);
            out.extend_from_slice(body);
            out.extend_from_slice(b"\nendobj\n");
        }
        let xref_offset = out.len();
        let _ = writeln!(&mut out, "xref\n0 {}", objects.len() + 1);
        out.extend_from_slice(b"0000000000 65535 f \n");
        for off in offsets {
            let _ = writeln!(&mut out, "{off:010} 00000 n ");
        }
        let _ = write!(
            &mut out,
            "trailer\n<< /Size {} /Root 1 0 R >>\nstartxref\n{xref_offset}\n%%EOF\n",
            objects.len() + 1
        );
        out
    }

    fn build_searchable_pdf(page_streams: &[&str]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(b"%PDF-1.4\n");
        let mut kids = String::new();
        let mut objects: Vec<Vec<u8>> = vec![
            b"<< /Type /Catalog /Pages 2 0 R >>".to_vec(),
            Vec::new(),
            b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>".to_vec(),
        ];
        for (i, stream) in page_streams.iter().enumerate() {
            let page_id = 4 + i * 2;
            let content_id = page_id + 1;
            if !kids.is_empty() {
                kids.push(' ');
            }
            kids.push_str(&format!("{page_id} 0 R"));
            objects.push(
                format!(
                    "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 200 100] /Resources << /Font << /F1 3 0 R >> >> /Contents {content_id} 0 R >>"
                )
                .into_bytes(),
            );
            let mut content = format!("<< /Length {} >>\nstream\n", stream.len()).into_bytes();
            content.extend_from_slice(stream.as_bytes());
            content.extend_from_slice(b"\nendstream");
            objects.push(content);
        }
        objects[1] =
            format!("<< /Type /Pages /Kids [{kids}] /Count {} >>", page_streams.len()).into_bytes();

        let mut offsets = Vec::with_capacity(objects.len());
        for (idx, body) in objects.iter().enumerate() {
            offsets.push(out.len());
            let _ = writeln!(&mut out, "{} 0 obj", idx + 1);
            out.extend_from_slice(body);
            out.extend_from_slice(b"\nendobj\n");
        }
        let xref_offset = out.len();
        let _ = writeln!(&mut out, "xref\n0 {}", objects.len() + 1);
        out.extend_from_slice(b"0000000000 65535 f \n");
        for off in offsets {
            let _ = writeln!(&mut out, "{off:010} 00000 n ");
        }
        let _ = write!(
            &mut out,
            "trailer\n<< /Size {} /Root 1 0 R >>\nstartxref\n{xref_offset}\n%%EOF\n",
            objects.len() + 1
        );
        out
    }

    #[test]
    fn ram_budget_auto_caps_to_quarter_of_system_ram() {
        let gib = 1024 * 1024 * 1024u64;
        assert_eq!(compute_ram_budget_bytes(0, 16 * gib), 0);
        assert_eq!(compute_ram_budget_bytes(1024, 16 * gib), 1024 * 1024 * 1024);
        assert_eq!(compute_ram_budget_bytes(1024, 2 * gib), 512 * 1024 * 1024);
    }

    #[test]
    fn wheel_scroll_steps_discrete_lines_and_accumulates_touchpad_points() {
        let mut browser = PdfBrowserState::new(PdfConfig::default());
        browser.active_path = Some(PathBuf::from("doc.pdf"));
        browser.page_count = Some(5);

        let t0 = Instant::now();
        assert!(
            browser
                .handle_wheel_events(&[wheel_event(egui::MouseWheelUnit::Line, -3.0, false)], t0)
        );
        assert_eq!(browser.current_page(), 1);

        assert!(
            !browser
                .handle_wheel_events(&[wheel_event(egui::MouseWheelUnit::Line, -1.0, true)], t0)
        );
        assert_eq!(browser.current_page(), 1);

        assert!(
            !browser
                .handle_wheel_events(&[wheel_event(egui::MouseWheelUnit::Point, -20.0, false)], t0)
        );
        assert_eq!(browser.current_page(), 1);
        assert!(
            !browser
                .handle_wheel_events(&[wheel_event(egui::MouseWheelUnit::Point, -20.0, false)], t0)
        );
        assert_eq!(browser.current_page(), 1);
        assert!(
            browser
                .handle_wheel_events(&[wheel_event(egui::MouseWheelUnit::Point, -10.0, false)], t0)
        );
        assert_eq!(browser.current_page(), 2);

        assert!(
            browser.handle_wheel_events(&[wheel_event(egui::MouseWheelUnit::Line, 1.0, false)], t0)
        );
        assert_eq!(browser.current_page(), 1);
        assert!(
            browser.handle_wheel_events(&[wheel_event(egui::MouseWheelUnit::Line, 1.0, false)], t0)
        );
        assert_eq!(browser.current_page(), 0);
        assert!(
            !browser
                .handle_wheel_events(&[wheel_event(egui::MouseWheelUnit::Line, 1.0, false)], t0)
        );
        assert_eq!(browser.current_page(), 0);

        browser.page_count = Some(1);
        assert!(
            !browser
                .handle_wheel_events(&[wheel_event(egui::MouseWheelUnit::Line, -1.0, false)], t0)
        );
    }

    #[test]
    fn two_tier_lru_cache_survives_vram_eviction_and_file_switches_without_rerender()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let pdf_path = dir.path().join("six.pdf");
        let pdf_bytes = build_n_page_pdf(&[
            (20, 10, 10),
            (20, 10, 40),
            (20, 10, 80),
            (20, 10, 120),
            (20, 10, 160),
            (20, 10, 200),
        ]);
        fs::write(&pdf_path, pdf_bytes)?;

        let egui_ctx = egui::Context::default();
        let mut browser = PdfBrowserState::with_budgets(PdfConfig::default(), 64 * 1024, 1600);
        browser.observe_current(Some(&pdf_path), Some(101), Some(egui_ctx.clone()));

        let deadline = Instant::now() + Duration::from_secs(5);
        while browser.page_count().is_none() && Instant::now() < deadline {
            browser.poll_results(&egui_ctx);
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(browser.page_count(), Some(6));

        for page_idx in 1..=5 {
            assert!(browser.set_page(page_idx));
            while browser.resolve_display_source(&egui_ctx, None, &pdf_path, false).map(|(i, _)| i)
                != Some(page_idx)
                && Instant::now() < deadline
            {
                browser.poll_results(&egui_ctx);
                thread::sleep(Duration::from_millis(10));
            }
            assert_eq!(
                browser.resolve_display_source(&egui_ctx, None, &pdf_path, false).map(|(i, _)| i),
                Some(page_idx)
            );
        }

        assert_eq!(browser.ram_pages.len(), 5);
        assert_eq!(browser.vram_pages.len(), MIN_VRAM_TEXTURES);
        assert!(!browser.vram_pages.contains_key(&(pdf_path.clone(), 1)));

        let renders_after_first_pass = browser.render_responses_received;
        assert_eq!(renders_after_first_pass, 5, "each secondary page should render at most once");

        assert!(browser.set_page(1));
        assert_eq!(
            browser.resolve_display_source(&egui_ctx, None, &pdf_path, false).map(|(i, _)| i),
            Some(1)
        );
        assert!(browser.vram_pages.contains_key(&(pdf_path.clone(), 1)));

        let other = dir.path().join("other.png");
        browser.observe_current(Some(&other), Some(202), Some(egui_ctx.clone()));
        assert!(!browser.is_multi_page());
        browser.observe_current(Some(&pdf_path), Some(101), Some(egui_ctx.clone()));
        assert_eq!(browser.current_page(), 1);
        assert_eq!(
            browser.resolve_display_source(&egui_ctx, None, &pdf_path, false).map(|(i, _)| i),
            Some(1)
        );
        thread::sleep(Duration::from_millis(50));
        browser.poll_results(&egui_ctx);
        assert_eq!(browser.render_responses_received, renders_after_first_pass);
        Ok(())
    }

    #[test]
    fn true_lru_evicts_least_recently_used_ram_page_and_zero_budget_disables_prefetch() {
        let egui_ctx = egui::Context::default();
        let path = PathBuf::from("lru.pdf");
        let mut browser = PdfBrowserState::with_budgets(PdfConfig::default(), 800, 4096);
        browser.active_path = Some(path.clone());
        browser.page_count = Some(6);

        let insert_fake = |b: &mut PdfBrowserState, idx: usize| {
            let img = egui::ColorImage::new([10, 10], vec![egui::Color32::GRAY; 100]);
            let tick = b.next_tick();
            let byte_size = color_image_byte_size(&img);
            b.ram_pages.insert(
                (path.clone(), idx),
                RamCachedPage {
                    pixels: Arc::new(DecodedPixelBuffer::Srgb8(img)),
                    resolution: (10, 10),
                    byte_size,
                    last_used: tick,
                },
            );
            b.ram_used_bytes = b.ram_used_bytes.saturating_add(byte_size);
        };

        insert_fake(&mut browser, 1);
        insert_fake(&mut browser, 2);
        browser.current_page = 1;
        let _ = browser.resolve_display_source(&egui_ctx, None, &path, false);

        browser.current_page = 5;
        insert_fake(&mut browser, 5);
        browser.evict_ram();
        assert!(browser.ram_pages.contains_key(&(path.clone(), 5)));
        assert!(browser.ram_pages.contains_key(&(path.clone(), 1)));
        assert!(!browser.ram_pages.contains_key(&(path.clone(), 2)));

        browser.current_page = 3;
        browser.scroll_dir = 1;
        assert_eq!(browser.directional_prefetch_targets(6), vec![4, 2, 5]);
        browser.scroll_dir = -1;
        assert_eq!(browser.directional_prefetch_targets(6), vec![2, 4, 1]);

        let mut zero_browser = PdfBrowserState::with_budgets(PdfConfig::default(), 0, 4096);
        zero_browser.active_path = Some(path);
        zero_browser.page_count = Some(6);
        zero_browser.current_page = 3;
        assert!(zero_browser.directional_prefetch_targets(6).is_empty());
    }

    #[test]
    fn lazy_text_search_caches_extracted_text_and_steps_matches_across_pages()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let pdf_path = dir.path().join("notes.pdf");
        fs::write(
            &pdf_path,
            build_searchable_pdf(&[
                "BT /F1 12 Tf 10 80 Td (Alpha target on page one) Tj ET",
                "BT /F1 12 Tf 20 40 Td (Beta target on page two) Tj ET",
            ]),
        )?;

        let egui_ctx = egui::Context::default();
        let mut browser = PdfBrowserState::new(PdfConfig::default());
        browser.observe_current(Some(&pdf_path), Some(101), Some(egui_ctx.clone()));

        let deadline = Instant::now() + Duration::from_secs(5);
        while browser.page_count().is_none() && Instant::now() < deadline {
            browser.poll_results(&egui_ctx);
            thread::sleep(Duration::from_millis(10));
        }
        // Lazy extraction: opening the PDF without opening search extracts 0 pages.
        assert_eq!(browser.text_pages_extracted, 0);

        // Open search -> triggers lazy extraction across both pages.
        assert!(browser.open_search(Some(egui_ctx.clone())));
        while !browser.text_cache.get(&pdf_path).is_some_and(|d| d.complete)
            && Instant::now() < deadline
        {
            browser.poll_results(&egui_ctx);
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(browser.text_pages_extracted, 2);

        browser.search_query = "target".to_string();
        browser.execute_search(true, false, None);
        assert_eq!(browser.active_cached_query().map(|e| e.total), Some(2));
        assert_eq!(browser.active_cached_query().map(|e| e.capped), Some(false));
        assert_eq!(
            browser.active_cached_query().and_then(|e| e.cached_page_matches(0)).map(<[_]>::len),
            Some(1)
        );
        assert_eq!(browser.active_match, Some((0, 0)));
        assert_eq!(browser.current_page(), 0);
        assert!(browser.take_pending_pan_uv(&pdf_path).is_some());

        // Stepping forward jumps to page 2 (index 1); wrapping forward returns to page 1 (index 0).
        assert!(browser.step_match(true));
        assert_eq!(browser.current_page(), 1);
        assert_eq!(browser.active_match, Some((1, 0)));
        assert!(browser.step_match(true));
        assert_eq!(browser.current_page(), 0);
        assert_eq!(browser.active_match, Some((0, 0)));

        // Re-running the same query hits the current PDF's match cache without recomputing.
        assert_eq!(browser.active_search_cache.as_ref().map(|c| c.compute_count), Some(1));
        browser.execute_search(true, false, None);
        assert_eq!(browser.active_search_cache.as_ref().map(|c| c.compute_count), Some(1));

        // Switching away drops the current-PDF search match cache immediately, while text cache persists.
        let other = dir.path().join("other.png");
        browser.observe_current(Some(&other), Some(202), Some(egui_ctx.clone()));
        assert!(browser.active_search_cache.is_none());
        browser.observe_current(Some(&pdf_path), Some(101), Some(egui_ctx.clone()));
        assert!(browser.open_search(Some(egui_ctx.clone())));
        thread::sleep(Duration::from_millis(40));
        browser.poll_results(&egui_ctx);
        assert_eq!(browser.text_pages_extracted, 2);
        Ok(())
    }

    #[test]
    fn search_debounce_broad_regex_guard_and_unlimited_stepping_past_count_cap()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let pdf_path = dir.path().join("many.pdf");
        fs::write(
            &pdf_path,
            build_searchable_pdf(&[
                "BT /F1 12 Tf 10 80 Td (aa bb cc) Tj ET",
                "BT /F1 12 Tf 10 80 Td (dd ee) Tj ET",
                "BT /F1 12 Tf 10 80 Td (ff gg) Tj ET",
            ]),
        )?;

        let egui_ctx = egui::Context::default();
        let mut browser = PdfBrowserState::new(PdfConfig::default());
        browser.observe_current(Some(&pdf_path), Some(303), Some(egui_ctx.clone()));

        let deadline = Instant::now() + Duration::from_secs(5);
        while browser.page_count().is_none() && Instant::now() < deadline {
            browser.poll_results(&egui_ctx);
            thread::sleep(Duration::from_millis(10));
        }
        assert!(browser.open_search(Some(egui_ctx.clone())));
        while !browser.text_cache.get(&pdf_path).is_some_and(|d| d.complete)
            && Instant::now() < deadline
        {
            browser.poll_results(&egui_ctx);
            thread::sleep(Duration::from_millis(10));
        }

        // Typing schedules debounce without immediately scanning; clearing resets immediately.
        let t0 = Instant::now();
        browser.search_query = "dd".to_string();
        browser.schedule_search_debounce(t0);
        assert!(browser.active_cached_query().is_none());
        assert_eq!(browser.format_search_counter().map(|(s, _)| s), Some("…".to_string()));
        assert!(browser.tick_search_debounce(t0 + Duration::from_millis(100), None).is_some());
        assert!(browser.active_cached_query().is_none());
        assert!(browser.tick_search_debounce(t0 + SEARCH_DEBOUNCE, None).is_none());
        assert_eq!(browser.active_cached_query().map(|e| e.total), Some(1));
        assert_eq!(browser.current_page(), 1);

        // Broad regex "." after debounce prompts "Press Enter" instead of auto-scanning.
        browser.search_options.regex = true;
        browser.search_query = ".".to_string();
        browser.schedule_search_debounce(t0);
        assert!(browser.tick_search_debounce(t0 + SEARCH_DEBOUNCE, None).is_none());
        assert!(browser.search_awaiting_enter);
        assert!(browser.active_cached_query().is_none());
        assert_eq!(
            browser.format_search_counter().map(|(s, _)| s),
            Some("Press Enter".to_string())
        );

        // Explicitly running with a small cap reports "cap+" while stepping visits all pages.
        browser.set_page(0);
        browser.search_query = "[a-z]{2}".to_string();
        browser.execute_search_with_cap(true, true, None, 4);
        assert_eq!(browser.active_cached_query().map(|e| e.capped), Some(true));
        assert_eq!(browser.active_cached_query().map(|e| e.total), Some(4));
        assert_eq!(browser.active_match, Some((0, 0)));
        assert_eq!(browser.format_search_counter().map(|(s, _)| s), Some("1/4+".to_string()));

        // Page 0 has 3 matches (aa, bb, cc), page 1 has 2 (dd, ee), page 2 has 2 (ff, gg) = 7 total.
        let mut visited_positions = vec![browser.active_match.unwrap()];
        for _ in 0..6 {
            assert!(browser.step_match(true));
            visited_positions.push(browser.active_match.unwrap());
        }
        assert_eq!(visited_positions, vec![(0, 0), (0, 1), (0, 2), (1, 0), (1, 1), (2, 0), (2, 1)]);
        // On page 2 (beyond the 4-match count cap), counter shows page-relative index + "4+".
        assert_eq!(
            browser.format_search_counter().map(|(s, _)| s),
            Some("p.3 #2 (4+)".to_string())
        );
        // Stepping forward once more wraps cleanly back to (0, 0); backward wraps to (2, 1).
        assert!(browser.step_match(true));
        assert_eq!(browser.active_match, Some((0, 0)));
        assert!(browser.step_match(false));
        assert_eq!(browser.active_match, Some((2, 1)));
        Ok(())
    }

    #[test]
    fn text_reveal_modes_styles_and_per_file_id_memory() {
        // Verify 5-mode cycle order.
        let mut m = TextRevealMode::Off;
        let mut seen = Vec::new();
        for _ in 0..5 {
            seen.push(m);
            m = m.next();
        }
        assert_eq!(
            seen,
            vec![
                TextRevealMode::Off,
                TextRevealMode::PdfInvisible,
                TextRevealMode::ZeroContrast,
                TextRevealMode::HiddenBoth,
                TextRevealMode::AllText,
            ]
        );
        assert_eq!(m, TextRevealMode::Off);

        // Verify filter truth table across (invisible_draw, low_contrast).
        assert!(!TextRevealMode::Off.matches(true, true));
        assert!(TextRevealMode::PdfInvisible.matches(true, false));
        assert!(!TextRevealMode::PdfInvisible.matches(false, true));
        assert!(TextRevealMode::ZeroContrast.matches(false, true));
        assert!(!TextRevealMode::ZeroContrast.matches(true, false));
        assert!(TextRevealMode::HiddenBoth.matches(true, false));
        assert!(TextRevealMode::HiddenBoth.matches(false, true));
        assert!(!TextRevealMode::HiddenBoth.matches(false, false));
        assert!(TextRevealMode::AllText.matches(false, false));

        // Verify per-PDF in-memory persistence keyed by unique_file_id (survives renames).
        let mut browser = PdfBrowserState::new(PdfConfig::default());
        let pdf_a = PathBuf::from("a.pdf");
        let pdf_a_renamed = PathBuf::from("a_renamed.pdf");
        let pdf_b = PathBuf::from("b.pdf");

        browser.observe_current(Some(&pdf_a), Some(111), None);
        assert_eq!(browser.reveal_mode, TextRevealMode::Off);
        assert_eq!(browser.reveal_style, TextRevealStyle::Pill);

        browser.set_reveal_mode(TextRevealMode::HiddenBoth, None);
        browser.toggle_reveal_style();
        assert_eq!(browser.reveal_mode, TextRevealMode::HiddenBoth);
        assert_eq!(browser.reveal_style, TextRevealStyle::Box);

        // Switching to a different PDF starts at Off + Pill.
        browser.observe_current(Some(&pdf_b), Some(222), None);
        assert_eq!(browser.reveal_mode, TextRevealMode::Off);
        assert_eq!(browser.reveal_style, TextRevealStyle::Pill);

        // Returning to PDF A (even with a new path) restores HiddenBoth + Box via file_id 111.
        browser.observe_current(Some(&pdf_a_renamed), Some(111), None);
        assert_eq!(browser.reveal_mode, TextRevealMode::HiddenBoth);
        assert_eq!(browser.reveal_style, TextRevealStyle::Box);
    }
}

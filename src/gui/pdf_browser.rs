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
        image::{GpuImage, ImageSource, MAX_TEXTURE_SIDE, upload_gpu_image_8bit},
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
/// Maximum number of PDFs remembered in the session page-position and page-count maps.
const MAX_REMEMBERED_FILES: usize = 256;
/// Touchpad smooth-scroll point threshold per page step.
const POINT_STEP_THRESHOLD: f32 = 48.0;
/// Inactivity window after which accumulated touchpad scroll points decay.
const SCROLL_ACCUM_RESET: Duration = Duration::from_millis(250);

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
    Invalidate { path: PathBuf },
    Clear,
}

enum WorkerResponse {
    Opened { path: PathBuf, page_count: usize },
    PageReady { path: PathBuf, page_idx: usize, image: egui::ColorImage, resolution: (u32, u32) },
    PageFailed { path: PathBuf, page_idx: usize, message: String },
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

/// Manages multi-page PDF browsing in the GUI with a shared two-tier (CPU RAM + VRAM)
/// true-LRU render cache, directional background prefetching, and a floating page bar.
pub(super) struct PdfBrowserState {
    pub(super) pdf_config: PdfConfig,
    ram_budget_bytes: usize,
    vram_budget_bytes: usize,
    ram_used_bytes: usize,
    vram_used_bytes: usize,
    access_tick: u64,
    active_path: Option<PathBuf>,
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
    cmd_tx: Option<Sender<WorkerCommand>>,
    res_rx: Option<Receiver<WorkerResponse>>,
    scroll_accum_pts: f32,
    last_scroll_time: Option<Instant>,
    pub(super) jump_input_active: bool,
    jump_input_buf: String,
    jump_focus_requested: bool,
    #[cfg(test)]
    render_responses_received: usize,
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
            cmd_tx: None,
            res_rx: None,
            scroll_accum_pts: 0.0,
            last_scroll_time: None,
            jump_input_active: false,
            jump_input_buf: String::new(),
            jump_focus_requested: false,
            #[cfg(test)]
            render_responses_received: 0,
        }
    }

    fn next_tick(&mut self) -> u64 {
        self.access_tick = self.access_tick.saturating_add(1);
        self.access_tick
    }

    /// True when the active file is a PDF with more than 1 page.
    #[must_use]
    pub(super) fn is_multi_page(&self) -> bool {
        self.active_path.is_some() && self.page_count.is_some_and(|n| n > 1)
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

    /// Sync active PDF state whenever the selected file changes, preserving rendered pages
    /// in the shared two-tier LRU cache so switching away and back is instant.
    pub(super) fn observe_current(&mut self, path: Option<&Path>, egui_ctx: Option<egui::Context>) {
        let target_pdf = path.filter(|p| is_pdf_path(p));
        if self.active_path.as_deref() == target_pdf {
            return;
        }

        // Remember last viewed page for the outgoing multi-page PDF.
        if let Some(prev_path) = self.active_path.take()
            && self.page_count.is_some_and(|n| n > 1)
        {
            self.remember_page(prev_path, self.current_page);
        }

        self.page_count = None;
        self.last_shown_page = None;
        self.scroll_dir = 1;
        self.scroll_accum_pts = 0.0;
        self.last_scroll_time = None;
        self.jump_input_active = false;
        self.jump_input_buf.clear();
        self.jump_focus_requested = false;

        if let Some(pdf_path) = target_pdf {
            let owned = pdf_path.to_path_buf();
            self.current_page = self.last_page_by_path.get(&owned).copied().unwrap_or(0);
            self.active_path = Some(owned.clone());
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
        } else {
            self.current_page = 0;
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

    /// Drain finished worker responses and store rendered pages into the two-tier LRU cache.
    pub(super) fn poll_results(&mut self, ctx: &egui::Context) {
        let mut received = Vec::new();
        if let Some(ref rx) = self.res_rx {
            while let Ok(resp) = rx.try_recv() {
                received.push(resp);
            }
        }

        let mut need_repaint = false;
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

                    // Eagerly upload active and immediately adjacent pages to VRAM for zero-jank
                    // flips; keep farther pages in CPU RAM until actually viewed.
                    if is_active_doc && page_idx.abs_diff(self.current_page) <= 1 {
                        self.upload_vram_from_ram(ctx, &key, tick);
                    }

                    self.evict_ram();
                    self.evict_vram();
                    if is_active_doc {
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
            }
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

        // Prune stale queued prefetches outside the active directional window.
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
    ///
    /// Scroll down (`delta.y < 0`) advances to the next page; scroll up (`delta.y > 0`) returns
    /// to the previous page. Discrete mouse wheel ticks (`Line` / `Page`) step one page per
    /// event, while touchpad pixel deltas (`Point`) accumulate against `POINT_STEP_THRESHOLD`.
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
                    // One page per notched wheel click regardless of OS lines-per-notch setting.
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

    /// Render the floating bottom-center PDF page navigation bar when viewing a multi-page PDF.
    ///
    /// Returns the bar's screen rect so canvas drag/pan/Peek-A ignores clicks on the controls.
    pub(super) fn render_page_bar(
        &mut self,
        ui: &mut egui::Ui,
        available_rect: egui::Rect,
        bottom_inset: f32,
    ) -> Option<egui::Rect> {
        let total = self.page_count.filter(|&n| n > 1)?;
        self.active_path.as_ref()?;

        let cur = self.current_page;
        let cur_1 = cur.saturating_add(1);
        let can_prev = cur > 0;
        let can_next = cur.saturating_add(1) < total;
        let loading = self.is_current_page_loading();

        let area_pos = egui::pos2(available_rect.center().x, available_rect.max.y - bottom_inset);

        let mut requested_page: Option<usize> = None;

        let resp = egui::Area::new(egui::Id::unique("pdf_page_browser_bar"))
            .pivot(egui::Align2::CENTER_BOTTOM)
            .fixed_pos(area_pos)
            .order(egui::Order::Foreground)
            .interactable(true)
            .show(ui.ctx(), |ui| {
                egui::Frame::new()
                    .fill(egui::Color32::from_rgba_unmultiplied(18, 20, 26, 220))
                    .stroke(egui::Stroke::new(1.0, egui::Color32::from_rgb(75, 85, 105)))
                    .corner_radius(6.0)
                    .inner_margin(egui::Margin::symmetric(8, 4))
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            ui.spacing_mut().item_spacing.x = 4.0;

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
                                    if let Ok(parsed) = self.jump_input_buf.trim().parse::<usize>()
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
                        });
                    });
            });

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
    }

    /// Invalidate cached pages and worker document for `path` (e.g. after file edit/reload).
    pub(super) fn invalidate_path(&mut self, path: &Path) {
        self.last_page_by_path.remove(path);
        self.page_count_by_path.remove(path);
        self.remove_cached_pages_for_path(path);
        if self.active_path.as_deref() == Some(path) {
            self.page_count = None;
            self.last_shown_page = None;
            self.current_page = 0;
            if let Some(ref tx) = self.cmd_tx {
                let _ = tx.send(WorkerCommand::Invalidate { path: path.to_path_buf() });
                let _ = tx.send(WorkerCommand::Open { path: path.to_path_buf() });
            }
        } else if let Some(ref tx) = self.cmd_tx {
            let _ = tx.send(WorkerCommand::Invalidate { path: path.to_path_buf() });
        }
    }

    /// Migrate cached pages and session state when a PDF file is renamed in place.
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
            if let Some(ref tx) = self.cmd_tx {
                let _ = tx.send(WorkerCommand::Invalidate { path: old_path.to_path_buf() });
                let _ = tx.send(WorkerCommand::Open { path: new_buf });
            }
        } else if let Some(ref tx) = self.cmd_tx {
            let _ = tx.send(WorkerCommand::Invalidate { path: old_path.to_path_buf() });
        }
    }

    /// Clear all cached pages and drop cached PDF documents (e.g. on directory change).
    pub(super) fn clear(&mut self) {
        self.active_path = None;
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
        self.page_count_by_path.clear();
        self.scroll_accum_pts = 0.0;
        self.last_scroll_time = None;
        self.jump_input_active = false;
        self.jump_input_buf.clear();
        self.jump_focus_requested = false;
        if let Some(ref tx) = self.cmd_tx {
            let _ = tx.send(WorkerCommand::Clear);
        }
    }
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
        let first_cmd = if queue.is_empty() {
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
        let handle_cmd = |cmd: WorkerCommand,
                          doc_cache: &mut VecDeque<(PathBuf, hayro::hayro_syntax::Pdf)>,
                          queue: &mut VecDeque<PageKey>,
                          latest_open: &mut Option<PathBuf>| {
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
                WorkerCommand::Invalidate { path } => {
                    doc_cache.retain(|(p, _)| *p != path);
                    queue.retain(|(p, _)| *p != path);
                    if latest_open.as_ref() == Some(&path) {
                        *latest_open = None;
                    }
                },
                WorkerCommand::Clear => {
                    doc_cache.clear();
                    queue.clear();
                    *latest_open = None;
                },
            }
        };

        if let Some(cmd) = first_cmd {
            handle_cmd(cmd, &mut doc_cache, &mut queue, &mut latest_open);
            while let Ok(cmd) = cmd_rx.try_recv() {
                handle_cmd(cmd, &mut doc_cache, &mut queue, &mut latest_open);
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
            continue;
        }

        let Some((path, page_idx)) = queue.pop_front() else {
            continue;
        };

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
        let mut objects: Vec<Vec<u8>> = vec![
            b"<< /Type /Catalog /Pages 2 0 R >>".to_vec(),
            Vec::new(), // placeholder for /Pages
        ];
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

    #[test]
    fn ram_budget_auto_caps_to_quarter_of_system_ram() {
        let gib = 1024 * 1024 * 1024u64;
        assert_eq!(compute_ram_budget_bytes(0, 16 * gib), 0);
        // 16 GiB RAM: 1024 MiB configured < 4 GiB quarter -> keeps full 1024 MiB.
        assert_eq!(compute_ram_budget_bytes(1024, 16 * gib), 1024 * 1024 * 1024);
        // 2 GiB RAM: 1024 MiB configured > 512 MiB quarter -> caps to 512 MiB.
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
        // 6 pages of 20x10 = 800 bytes RGBA each.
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
        // Generous RAM budget (holds all 5 secondary pages = 4000 bytes), tight VRAM budget
        // (1600 bytes => caps to MIN_VRAM_TEXTURES = 4 textures).
        let mut browser = PdfBrowserState::with_budgets(PdfConfig::default(), 64 * 1024, 1600);
        browser.observe_current(Some(&pdf_path), Some(egui_ctx.clone()));

        let deadline = Instant::now() + Duration::from_secs(5);
        while browser.page_count().is_none() && Instant::now() < deadline {
            browser.poll_results(&egui_ctx);
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(browser.page_count(), Some(6));

        // Visit every secondary page 1..=5 so all 5 are cached in RAM.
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

        // All 5 secondary pages remain in RAM; VRAM evicted oldest down to MIN_VRAM_TEXTURES (4).
        assert_eq!(browser.ram_pages.len(), 5);
        assert_eq!(browser.vram_pages.len(), MIN_VRAM_TEXTURES);
        assert!(!browser.vram_pages.contains_key(&(pdf_path.clone(), 1)));

        let renders_after_first_pass = browser.render_responses_received;
        assert_eq!(renders_after_first_pass, 5, "each secondary page should render at most once");

        // Going back to page 1 (evicted from VRAM, still in RAM) re-uploads with ZERO re-render!
        assert!(browser.set_page(1));
        assert_eq!(
            browser.resolve_display_source(&egui_ctx, None, &pdf_path, false).map(|(i, _)| i),
            Some(1)
        );
        assert!(browser.vram_pages.contains_key(&(pdf_path.clone(), 1)));

        // Switching to another file and returning preserves the RAM cache with ZERO re-renders!
        let other = dir.path().join("other.png");
        browser.observe_current(Some(&other), Some(egui_ctx.clone()));
        assert!(!browser.is_multi_page());
        browser.observe_current(Some(&pdf_path), Some(egui_ctx.clone()));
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
        // Each 10x10 RGBA page = 400 bytes; RAM budget 800 bytes fits 2 pages.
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
        // Touch page 1 so page 2 becomes the least recently used.
        browser.current_page = 1;
        let _ = browser.resolve_display_source(&egui_ctx, None, &path, false);

        // Insert page 5 while viewing page 5 -> page 2 (oldest LRU) is evicted, page 1 survives.
        browser.current_page = 5;
        insert_fake(&mut browser, 5);
        browser.evict_ram();
        assert!(browser.ram_pages.contains_key(&(path.clone(), 5)));
        assert!(browser.ram_pages.contains_key(&(path.clone(), 1)));
        assert!(!browser.ram_pages.contains_key(&(path.clone(), 2)));

        // Directional prefetch: scrolling down prefetches +1, -1, +2; scrolling up prefetches -1, +1, -2.
        browser.current_page = 3;
        browser.scroll_dir = 1;
        assert_eq!(browser.directional_prefetch_targets(6), vec![4, 2, 5]);
        browser.scroll_dir = -1;
        assert_eq!(browser.directional_prefetch_targets(6), vec![2, 4, 1]);

        // Zero RAM budget disables background prefetch completely.
        let mut zero_browser = PdfBrowserState::with_budgets(PdfConfig::default(), 0, 4096);
        zero_browser.active_path = Some(path);
        zero_browser.page_count = Some(6);
        zero_browser.current_page = 3;
        assert!(zero_browser.directional_prefetch_targets(6).is_empty());
    }
}

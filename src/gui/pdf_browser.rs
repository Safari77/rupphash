use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use crossbeam_channel::{Receiver, Sender, unbounded};
use eframe::egui;
use fast_image_resize::{PixelType, Resizer, images::Image as FastImage};

use crate::{
    configs::PdfConfig,
    gui::{
        gpu_tools::DecodedPixelBuffer,
        image::{GpuImage, MAX_TEXTURE_SIDE, upload_gpu_image_8bit},
    },
};

/// Maximum number of rendered pages kept in RAM/VRAM for the active PDF.
const MAX_CACHED_PAGES: usize = 16;
/// Maximum number of PDFs remembered in the session page-position map.
const MAX_REMEMBERED_FILES: usize = 256;
/// Touchpad smooth-scroll point threshold per page step.
const POINT_STEP_THRESHOLD: f32 = 48.0;
/// Inactivity window after which accumulated touchpad scroll points decay.
const SCROLL_ACCUM_RESET: Duration = Duration::from_millis(250);

/// Returns true when `path` has a `.pdf` extension (case-insensitive).
#[must_use]
pub(super) fn is_pdf_path(path: &Path) -> bool {
    path.extension().and_then(|e| e.to_str()).is_some_and(|e| e.eq_ignore_ascii_case("pdf"))
}

enum WorkerCommand {
    Open { path: PathBuf },
    RenderPage { path: PathBuf, page_idx: usize, priority: bool },
    Invalidate { path: PathBuf },
    Clear,
}

enum WorkerResponse {
    Opened { path: PathBuf, page_count: usize },
    PageReady { path: PathBuf, page_idx: usize, image: egui::ColorImage, resolution: (u32, u32) },
    PageFailed { path: PathBuf, page_idx: usize, message: String },
}

pub(super) struct CachedPdfPage {
    pub(super) texture: egui::TextureHandle,
    pub(super) gpu: Option<GpuImage>,
    pub(super) pixels: Arc<DecodedPixelBuffer>,
    pub(super) resolution: (u32, u32),
}

/// Manages multi-page PDF browsing in the GUI (mouse-wheel page stepping, background
/// rendering with cached `Pdf` document, adjacent-page prefetching, and bottom page bar).
pub(super) struct PdfBrowserState {
    pub(super) pdf_config: PdfConfig,
    active_path: Option<PathBuf>,
    page_count: Option<usize>,
    current_page: usize,
    last_shown_page: Option<usize>,
    last_page_by_path: HashMap<PathBuf, usize>,
    pages: HashMap<usize, CachedPdfPage>,
    failed_pages: HashMap<usize, String>,
    in_flight: HashSet<usize>,
    cmd_tx: Option<Sender<WorkerCommand>>,
    res_rx: Option<Receiver<WorkerResponse>>,
    scroll_accum_pts: f32,
    last_scroll_time: Option<Instant>,
    pub(super) jump_input_active: bool,
    jump_input_buf: String,
    jump_focus_requested: bool,
}

impl PdfBrowserState {
    #[must_use]
    pub(super) fn new(pdf_config: PdfConfig) -> Self {
        Self {
            pdf_config,
            active_path: None,
            page_count: None,
            current_page: 0,
            last_shown_page: None,
            last_page_by_path: HashMap::new(),
            pages: HashMap::new(),
            failed_pages: HashMap::new(),
            in_flight: HashSet::new(),
            cmd_tx: None,
            res_rx: None,
            scroll_accum_pts: 0.0,
            last_scroll_time: None,
            jump_input_active: false,
            jump_input_buf: String::new(),
            jump_focus_requested: false,
        }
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
        self.current_page > 0
            && !self.pages.contains_key(&self.current_page)
            && !self.failed_pages.contains_key(&self.current_page)
    }

    /// Error message if the currently selected page failed to render.
    #[must_use]
    pub(super) fn current_page_error(&self) -> Option<&str> {
        self.failed_pages.get(&self.current_page).map(String::as_str)
    }

    /// Cached page entry for the current page, falling back to `last_shown_page` while the
    /// newly selected page finishes rendering so rapid scrolling never flashes blank.
    #[must_use]
    pub(super) fn display_page_for(&self, path: &Path) -> Option<(usize, &CachedPdfPage)> {
        if self.active_path.as_deref() != Some(path) || self.current_page == 0 {
            return None;
        }
        if let Some(entry) = self.pages.get(&self.current_page) {
            return Some((self.current_page, entry));
        }
        if let Some(prev) = self.last_shown_page
            && prev > 0
            && let Some(entry) = self.pages.get(&prev)
        {
            return Some((prev, entry));
        }
        None
    }

    /// Resolution of the currently displayed secondary PDF page, if available.
    #[must_use]
    pub(super) fn current_page_resolution(&self, path: &Path) -> Option<(u32, u32)> {
        self.display_page_for(path).map(|(_, p)| p.resolution)
    }

    /// Pixel buffer of the currently displayed secondary PDF page (for eyedropper/tools).
    #[must_use]
    pub(super) fn current_page_pixels(&self, path: &Path) -> Option<Arc<DecodedPixelBuffer>> {
        self.display_page_for(path).map(|(_, p)| Arc::clone(&p.pixels))
    }

    /// Record which page index was just drawn to screen (used to keep the previous page visible
    /// while the next page renders).
    pub(super) fn note_displayed_page(&mut self, page_idx: usize) {
        self.last_shown_page = Some(page_idx);
    }

    /// Lazily upload an 8-bit GPU texture for `page_idx` when GPU shaders/LUT/diff are active.
    pub(super) fn ensure_gpu_uploaded(
        &mut self,
        render_state: Option<&egui_wgpu::RenderState>,
        page_idx: usize,
    ) -> bool {
        let Some(entry) = self.pages.get_mut(&page_idx) else {
            return false;
        };
        if entry.gpu.is_some() {
            return true;
        }
        if let Some(rs) = render_state
            && let DecodedPixelBuffer::Srgb8(color_img) = entry.pixels.as_ref()
            && let Some(gpu) = upload_gpu_image_8bit(rs, color_img)
        {
            entry.gpu = Some(gpu);
            return true;
        }
        false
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

    /// Sync active PDF state whenever the selected file changes.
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

        self.pages.clear();
        self.failed_pages.clear();
        self.in_flight.clear();
        self.page_count = None;
        self.last_shown_page = None;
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
            if let Some(ref tx) = self.cmd_tx {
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

    /// Drain finished worker responses and upload newly rendered page textures.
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
                    if self.active_path.as_deref() != Some(path.as_path()) {
                        continue;
                    }
                    self.in_flight.remove(&page_idx);
                    self.failed_pages.remove(&page_idx);
                    let pixels = Arc::new(DecodedPixelBuffer::Srgb8(image.clone()));
                    let tex_name = format!("pdf_{}_p{}", path.display(), page_idx);
                    let texture = ctx.load_texture(tex_name, image, Default::default());
                    self.pages
                        .insert(page_idx, CachedPdfPage { texture, gpu: None, pixels, resolution });
                    self.evict_distant_pages();
                    need_repaint = true;
                },
                WorkerResponse::PageFailed { path, page_idx, message } => {
                    if self.active_path.as_deref() != Some(path.as_path()) {
                        continue;
                    }
                    self.in_flight.remove(&page_idx);
                    self.failed_pages.insert(page_idx, message);
                    need_repaint = true;
                },
            }
        }

        if need_repaint {
            ctx.request_repaint();
        }
    }

    fn evict_distant_pages(&mut self) {
        while self.pages.len() > MAX_CACHED_PAGES {
            let current = self.current_page;
            let last_shown = self.last_shown_page;
            let farthest = self
                .pages
                .keys()
                .copied()
                .filter(|&idx| idx != current && Some(idx) != last_shown)
                .max_by_key(|&idx| idx.abs_diff(current));
            let Some(victim) = farthest else {
                break;
            };
            self.pages.remove(&victim);
        }
    }

    fn queue_needed_pages(&mut self) {
        let Some(total) = self.page_count.filter(|&n| n > 1) else {
            return;
        };
        let Some(ref path) = self.active_path else {
            return;
        };
        let Some(ref tx) = self.cmd_tx else {
            return;
        };

        let cur = self.current_page;
        // Request the active page first (priority = true), then adjacent prefetch pages.
        let mut targets: Vec<(usize, bool)> = Vec::with_capacity(4);
        if cur > 0 {
            targets.push((cur, true));
        }
        if cur.saturating_add(1) < total {
            targets.push((cur.saturating_add(1), false));
        }
        if cur > 1 {
            targets.push((cur.saturating_sub(1), false));
        }
        if cur.saturating_add(2) < total {
            targets.push((cur.saturating_add(2), false));
        }

        for (page_idx, priority) in targets {
            if page_idx == 0
                || self.pages.contains_key(&page_idx)
                || self.in_flight.contains(&page_idx)
                || self.failed_pages.contains_key(&page_idx)
            {
                continue;
            }
            if tx.send(WorkerCommand::RenderPage { path: path.clone(), page_idx, priority }).is_ok()
            {
                self.in_flight.insert(page_idx);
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
        self.current_page = clamped;
        self.jump_input_active = false;
        if let Some(path) = self.active_path.clone() {
            self.remember_page(path, clamped);
        }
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

    /// Invalidate cached pages and worker document for `path` (e.g. after file edit/reload).
    pub(super) fn invalidate_path(&mut self, path: &Path) {
        self.last_page_by_path.remove(path);
        if self.active_path.as_deref() == Some(path) {
            self.pages.clear();
            self.failed_pages.clear();
            self.in_flight.clear();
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

    /// Migrate state when a PDF file is renamed in place.
    pub(super) fn migrate_renamed_path(&mut self, old_path: &Path, new_path: &Path) {
        if let Some(page) = self.last_page_by_path.remove(old_path) {
            self.last_page_by_path.insert(new_path.to_path_buf(), page);
        }
        if self.active_path.as_deref() == Some(old_path) {
            self.active_path = Some(new_path.to_path_buf());
            self.in_flight.clear();
            if let Some(ref tx) = self.cmd_tx {
                let _ = tx.send(WorkerCommand::Invalidate { path: old_path.to_path_buf() });
                let _ = tx.send(WorkerCommand::Open { path: new_path.to_path_buf() });
            }
        }
    }

    /// Clear all cached pages and drop the cached PDF document (e.g. on directory change).
    pub(super) fn clear(&mut self) {
        self.active_path = None;
        self.page_count = None;
        self.current_page = 0;
        self.last_shown_page = None;
        self.pages.clear();
        self.failed_pages.clear();
        self.in_flight.clear();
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

fn pdf_worker_loop(
    cmd_rx: Receiver<WorkerCommand>,
    res_tx: Sender<WorkerResponse>,
    pdf_config: PdfConfig,
    egui_ctx: Option<egui::Context>,
) {
    let mut cached_doc: Option<(PathBuf, hayro::hayro_syntax::Pdf)> = None;
    let mut queue: VecDeque<(PathBuf, usize)> = VecDeque::new();

    let enqueue =
        |queue: &mut VecDeque<(PathBuf, usize)>, path: PathBuf, page_idx: usize, priority: bool| {
            if priority {
                queue.retain(|(p, idx)| !(*p == path && *idx == page_idx));
                queue.push_front((path, page_idx));
            } else if !queue.iter().any(|(p, idx)| *p == path && *idx == page_idx) {
                queue.push_back((path, page_idx));
            }
        };

    loop {
        // Block for the next command only when no render work is queued.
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
                          cached_doc: &mut Option<(PathBuf, hayro::hayro_syntax::Pdf)>,
                          queue: &mut VecDeque<(PathBuf, usize)>,
                          latest_open: &mut Option<PathBuf>| {
            match cmd {
                WorkerCommand::Open { path } => {
                    queue.retain(|(p, _)| *p == path);
                    *latest_open = Some(path);
                },
                WorkerCommand::RenderPage { path, page_idx, priority } => {
                    enqueue(queue, path, page_idx, priority);
                },
                WorkerCommand::Invalidate { path } => {
                    if cached_doc.as_ref().is_some_and(|(p, _)| *p == path) {
                        *cached_doc = None;
                    }
                    queue.retain(|(p, _)| *p != path);
                    if latest_open.as_ref() == Some(&path) {
                        *latest_open = None;
                    }
                },
                WorkerCommand::Clear => {
                    *cached_doc = None;
                    queue.clear();
                    *latest_open = None;
                },
            }
        };

        if let Some(cmd) = first_cmd {
            handle_cmd(cmd, &mut cached_doc, &mut queue, &mut latest_open);
            while let Ok(cmd) = cmd_rx.try_recv() {
                handle_cmd(cmd, &mut cached_doc, &mut queue, &mut latest_open);
            }
        }

        if let Some(open_path) = latest_open {
            let page_count = if let Some((ref cached_path, ref doc)) = cached_doc
                && *cached_path == open_path
            {
                doc.pages().len()
            } else {
                match fs::read(&open_path)
                    .map_err(|e| e.to_string())
                    .and_then(crate::pdf_render::parse_pdf)
                {
                    Ok(doc) => {
                        let count = doc.pages().len();
                        cached_doc = Some((open_path.clone(), doc));
                        count
                    },
                    Err(_) => 0,
                }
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

        // Ensure the target document is loaded in the worker cache.
        let need_load = cached_doc.as_ref().is_none_or(|(p, _)| *p != path);
        if need_load {
            match fs::read(&path)
                .map_err(|e| format!("Failed to read PDF: {e}"))
                .and_then(crate::pdf_render::parse_pdf)
            {
                Ok(doc) => {
                    cached_doc = Some((path.clone(), doc));
                },
                Err(message) => {
                    if res_tx.send(WorkerResponse::PageFailed { path, page_idx, message }).is_err()
                    {
                        return;
                    }
                    if let Some(ref ctx) = egui_ctx {
                        ctx.request_repaint();
                    }
                    continue;
                },
            }
        }

        let mem_limit = crate::scanner::get_image_memory_limit();
        let render_result = if let Some((_, ref doc)) = cached_doc {
            crate::pdf_render::render_pdf_page_from_doc(doc, page_idx, pdf_config, mem_limit)
        } else {
            Err("PDF document unavailable".to_string())
        };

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

    fn build_three_page_pdf() -> Vec<u8> {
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
        let objects: Vec<Vec<u8>> = vec![
            b"<< /Type /Catalog /Pages 2 0 R >>".to_vec(),
            b"<< /Type /Pages /Kids [3 0 R 6 0 R 9 0 R] /Count 3 >>".to_vec(),
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 20 10] /Resources << /XObject << /Im0 5 0 R >> >> /Contents 4 0 R >>".to_vec(),
            stream_obj(b"q 20 0 0 10 0 0 cm /Im0 Do Q"),
            gray_obj(20, 10, 10),
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 30 15] /Resources << /XObject << /Im0 8 0 R >> >> /Contents 7 0 R >>".to_vec(),
            stream_obj(b"q 30 0 0 15 0 0 cm /Im0 Do Q"),
            gray_obj(30, 15, 120),
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 40 20] /Resources << /XObject << /Im0 11 0 R >> >> /Contents 10 0 R >>".to_vec(),
            stream_obj(b"q 40 0 0 20 0 0 cm /Im0 Do Q"),
            gray_obj(40, 20, 240),
        ];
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
    fn wheel_scroll_steps_discrete_lines_and_accumulates_touchpad_points() {
        let mut browser = PdfBrowserState::new(PdfConfig::default());
        browser.active_path = Some(PathBuf::from("doc.pdf"));
        browser.page_count = Some(5);

        let t0 = Instant::now();
        // Scroll down (negative dy) with 3-line detent steps exactly 1 page.
        assert!(
            browser
                .handle_wheel_events(&[wheel_event(egui::MouseWheelUnit::Line, -3.0, false)], t0)
        );
        assert_eq!(browser.current_page(), 1);

        // Ctrl+wheel is ignored.
        assert!(
            !browser
                .handle_wheel_events(&[wheel_event(egui::MouseWheelUnit::Line, -1.0, true)], t0)
        );
        assert_eq!(browser.current_page(), 1);

        // Touchpad smooth points accumulate until threshold (48pt) is crossed.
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

        // Scroll up (positive dy) returns to previous page, clamping at 0.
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

        // Single-page PDF ignores wheel events.
        browser.page_count = Some(1);
        assert!(
            !browser
                .handle_wheel_events(&[wheel_event(egui::MouseWheelUnit::Line, -1.0, false)], t0)
        );
    }

    #[test]
    fn worker_opens_multi_page_pdf_and_renders_requested_page()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let pdf_path = dir.path().join("multi.pdf");
        fs::write(&pdf_path, build_three_page_pdf())?;

        let egui_ctx = egui::Context::default();
        let mut browser = PdfBrowserState::new(PdfConfig::default());
        browser.observe_current(Some(&pdf_path), Some(egui_ctx.clone()));

        let deadline = Instant::now() + Duration::from_secs(5);
        while browser.page_count().is_none() && Instant::now() < deadline {
            browser.poll_results(&egui_ctx);
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(browser.page_count(), Some(3));
        assert!(browser.is_multi_page());

        // Step to page 2 (index 1) and wait for its rendered texture.
        assert!(browser.step_pages(1));
        assert_eq!(browser.current_page(), 1);
        while browser.current_page_resolution(&pdf_path) != Some((30, 15))
            && Instant::now() < deadline
        {
            browser.poll_results(&egui_ctx);
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(browser.current_page_resolution(&pdf_path), Some((30, 15)));
        assert_eq!(browser.status_info_for(Some(&pdf_path)), Some((2, 3)));

        // Switching to a non-PDF remembers page 1 and restores it on return.
        let other = dir.path().join("photo.png");
        browser.observe_current(Some(&other), Some(egui_ctx.clone()));
        assert!(!browser.is_multi_page());
        browser.observe_current(Some(&pdf_path), Some(egui_ctx.clone()));
        assert_eq!(browser.current_page(), 1);
        Ok(())
    }
}

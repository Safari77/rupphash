use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::Arc,
    thread,
    time::Instant,
};

use crossbeam_channel::{Receiver, Sender, unbounded};
use eframe::egui;
use rupphash::wavelet_shadow::{
    ShadowEnhancePreset, WaveletShadowCache, WaveletShadowParams, export_rgba8_png_atomic,
    next_export_png_path,
};

use super::{gpu_tools::DecodedPixelBuffer, image::DeepPixels};

/// Maximum number of decomposed images retained in the background worker's wavelet layer cache.
const WORKER_CACHE_CAPACITY: usize = 4;

/// Timing and decomposition stats displayed in the Wavelet Shadow HUD.
#[derive(Debug, Clone, Copy)]
pub(super) struct ShadowEnhanceSummary {
    pub(super) effective_levels: usize,
    pub(super) decompose_ms: Option<u64>,
    pub(super) recompose_ms: u64,
}

/// Result of a background atomic PNG export.
#[derive(Debug, Clone)]
pub(super) struct ShadowExportOutcome {
    pub(super) message: String,
    pub(super) is_error: bool,
}

struct RenderedShadowTexture {
    path: PathBuf,
    params: WaveletShadowParams,
    texture: egui::TextureHandle,
    summary: ShadowEnhanceSummary,
}

struct ShadowRequest {
    path: PathBuf,
    pixels: Arc<DecodedPixelBuffer>,
    params: WaveletShadowParams,
    generation: u64,
    ctx: Option<egui::Context>,
}

enum ShadowWorkerMsg {
    Process(ShadowRequest),
    Export {
        path: PathBuf,
        dest: PathBuf,
        pixels: Arc<DecodedPixelBuffer>,
        params: WaveletShadowParams,
        ctx: Option<egui::Context>,
    },
    InvalidatePath(PathBuf),
    RenamePath {
        old_path: PathBuf,
        new_path: PathBuf,
    },
    RetainPaths(HashSet<PathBuf>),
    ClearCache,
}

enum ShadowResponse {
    Ready {
        path: PathBuf,
        params: WaveletShadowParams,
        generation: u64,
        image: egui::ColorImage,
        summary: ShadowEnhanceSummary,
    },
    Skipped {
        generation: u64,
    },
    Exported(ShadowExportOutcome),
}

/// Session state, rendered texture, and background worker handle for Wavelet Shadow / HDR mode.
pub(super) struct ShadowEnhanceState {
    pub(super) preset: ShadowEnhancePreset,
    pub(super) params: WaveletShadowParams,
    /// Keeps the Wavelet Shadow HUD panel open while the user toggles the enable checkbox.
    pub(super) panel_open: bool,
    /// Momentary hold-to-preview original button in the HUD.
    pub(super) hold_original: bool,
    /// Toggleable compare-original switch in the HUD.
    pub(super) compare_original: bool,
    /// True while a full-resolution PNG export is running in the background.
    pub(super) export_in_progress: bool,
    rendered: Option<RenderedShadowTexture>,
    last_requested: Option<(PathBuf, WaveletShadowParams)>,
    next_generation: u64,
    in_flight_generation: Option<u64>,
    decomposed_keys: HashSet<(PathBuf, usize)>,
    request_tx: Sender<ShadowWorkerMsg>,
    result_rx: Receiver<ShadowResponse>,
}

impl ShadowEnhanceState {
    #[must_use]
    pub(super) fn new() -> Self {
        let (request_tx, request_rx) = unbounded::<ShadowWorkerMsg>();
        let (result_tx, result_rx) = unbounded::<ShadowResponse>();

        thread::spawn(move || shadow_worker_loop(request_rx, result_tx));

        Self {
            preset: ShadowEnhancePreset::Off,
            params: WaveletShadowParams::default(),
            panel_open: false,
            hold_original: false,
            compare_original: false,
            export_in_progress: false,
            rendered: None,
            last_requested: None,
            next_generation: 0,
            in_flight_generation: None,
            decomposed_keys: HashSet::new(),
            request_tx,
            result_rx,
        }
    }

    /// Returns `true` when the Wavelet Shadow HUD panel should be shown.
    #[must_use]
    pub(super) const fn is_panel_visible(&self) -> bool {
        self.panel_open || self.params.enabled
    }

    /// Returns `true` when enhancement is enabled and should be rendered on the canvas.
    #[must_use]
    pub(super) const fn is_active(&self) -> bool {
        self.params.enabled
    }

    /// Returns `true` when the user is temporarily viewing the unmodified original image.
    #[must_use]
    pub(super) const fn is_comparing_original(&self) -> bool {
        self.hold_original || self.compare_original
    }

    /// Cycles key `8`: `Off -> Subtle -> Medium -> Strong -> Off`.
    pub(super) fn cycle_preset(&mut self) -> ShadowEnhancePreset {
        let next = self.preset.next();
        self.apply_preset(next);
        next
    }

    /// Applies a specific preset (including [`ShadowEnhancePreset::Off`]).
    pub(super) fn apply_preset(&mut self, preset: ShadowEnhancePreset) {
        self.preset = preset;
        if preset.is_active() {
            let current_levels = self.params.levels;
            let mut next_params = preset.params();
            // Keep the user's chosen decomposition depth when stepping between active presets so
            // cached wavelet layers are reused immediately without re-running À Trous.
            if self.panel_open {
                next_params.levels = current_levels;
            }
            self.params = next_params.clamped();
            self.panel_open = true;
            self.compare_original = false;
        } else {
            self.params.enabled = false;
            self.panel_open = false;
            self.hold_original = false;
            self.compare_original = false;
            self.last_requested = None;
            self.in_flight_generation = None;
        }
    }

    /// Resets sliders back to the current preset's defaults (or neutral enabled defaults).
    pub(super) fn reset_params(&mut self) {
        if self.preset.is_active() {
            self.params = self.preset.params();
        } else {
            self.params = WaveletShadowParams { enabled: true, ..WaveletShadowParams::default() };
        }
        self.compare_original = false;
    }

    /// Turns off shadow enhancement on `Esc`, returning a status message if it was active.
    pub(super) fn clear_on_escape(&mut self) -> Option<&'static str> {
        if self.is_panel_visible() {
            self.apply_preset(ShadowEnhancePreset::Off);
            Some("Shadow Contrast: Off")
        } else {
            None
        }
    }

    /// Drains completed results from the background worker and uploads the latest enhanced texture.
    pub(super) fn poll_results(&mut self, ctx: &egui::Context) -> Option<ShadowExportOutcome> {
        let mut export_outcome = None;
        while let Ok(resp) = self.result_rx.try_recv() {
            match resp {
                ShadowResponse::Ready { path, params, generation, image, summary } => {
                    self.decomposed_keys.insert((path.clone(), params.levels));
                    if self.in_flight_generation == Some(generation) {
                        self.in_flight_generation = None;
                    }
                    let tex_name = format!("wavelet_shadow_{}", path.display());
                    let texture = ctx.load_texture(tex_name, image, egui::TextureOptions::LINEAR);
                    self.rendered = Some(RenderedShadowTexture { path, params, texture, summary });
                    ctx.request_repaint();
                },
                ShadowResponse::Skipped { generation } => {
                    if self.in_flight_generation == Some(generation) {
                        self.in_flight_generation = None;
                    }
                },
                ShadowResponse::Exported(outcome) => {
                    self.export_in_progress = false;
                    export_outcome = Some(outcome);
                    ctx.request_repaint();
                },
            }
        }
        export_outcome
    }

    /// Ensures the enhanced texture for `(path, self.params)` is rendered or queued on the worker.
    pub(super) fn ensure_requested(
        &mut self,
        path: &Path,
        pixels: &Arc<DecodedPixelBuffer>,
        ctx: Option<egui::Context>,
    ) {
        if !self.params.enabled {
            return;
        }
        let clamped = self.params.clamped();
        if self.rendered.as_ref().is_some_and(|r| r.path == path && r.params.approx_eq(&clamped)) {
            return;
        }
        if self
            .last_requested
            .as_ref()
            .is_some_and(|(p, req_params)| p == path && req_params.approx_eq(&clamped))
        {
            return;
        }

        self.next_generation = self.next_generation.wrapping_add(1);
        let generation = self.next_generation;
        self.in_flight_generation = Some(generation);
        self.last_requested = Some((path.to_path_buf(), clamped));

        let req = ShadowRequest {
            path: path.to_path_buf(),
            pixels: Arc::clone(pixels),
            params: clamped,
            generation,
            ctx,
        };
        if self.request_tx.send(ShadowWorkerMsg::Process(req)).is_err() {
            self.in_flight_generation = None;
            self.last_requested = None;
        }
    }

    /// Schedules an atomic full-resolution PNG export on the background worker.
    pub(super) fn request_export(
        &mut self,
        path: &Path,
        pixels: &Arc<DecodedPixelBuffer>,
        ctx: Option<egui::Context>,
    ) {
        if self.export_in_progress {
            return;
        }
        let dest = next_export_png_path(path);
        self.export_in_progress = true;
        let msg = ShadowWorkerMsg::Export {
            path: path.to_path_buf(),
            dest,
            pixels: Arc::clone(pixels),
            params: self.params.clamped(),
            ctx,
        };
        if self.request_tx.send(msg).is_err() {
            self.export_in_progress = false;
        }
    }

    /// Returns the enhanced texture for `path` when available (including the most recent slider frame
    /// while a newer slider drag is still recomposing to avoid flicker).
    #[must_use]
    pub(super) fn texture_for(&self, path: &Path) -> Option<&egui::TextureHandle> {
        if !self.params.enabled {
            return None;
        }
        self.rendered.as_ref().filter(|r| r.path == path).map(|r| &r.texture)
    }

    /// Returns timing/level summary for `path` if it has been rendered.
    #[must_use]
    pub(super) fn summary_for(&self, path: &Path) -> Option<ShadowEnhanceSummary> {
        self.rendered.as_ref().filter(|r| r.path == path).map(|r| r.summary)
    }

    /// Returns `true` when À Trous wavelet layer decomposition is currently running for `path`.
    #[must_use]
    pub(super) fn is_computing_layers(&self, path: &Path) -> bool {
        self.params.enabled
            && self.in_flight_generation.is_some()
            && !self.decomposed_keys.contains(&(path.to_path_buf(), self.params.levels))
    }

    /// Returns `true` if any background work (decomposition or slider recomposition) is pending.
    #[must_use]
    pub(super) const fn is_pending(&self) -> bool {
        self.params.enabled && self.in_flight_generation.is_some()
    }

    pub(super) fn retain_paths(&mut self, keep: &HashSet<PathBuf>) {
        if self.rendered.as_ref().is_some_and(|r| !keep.contains(&r.path)) {
            self.rendered = None;
        }
        if self.last_requested.as_ref().is_some_and(|(p, _)| !keep.contains(p)) {
            self.last_requested = None;
        }
        self.decomposed_keys.retain(|(p, _)| keep.contains(p));
        let _ = self.request_tx.send(ShadowWorkerMsg::RetainPaths(keep.clone()));
    }

    pub(super) fn remove_path(&mut self, path: &Path) {
        if self.rendered.as_ref().is_some_and(|r| r.path == path) {
            self.rendered = None;
        }
        if self.last_requested.as_ref().is_some_and(|(p, _)| p == path) {
            self.last_requested = None;
        }
        self.decomposed_keys.retain(|(p, _)| p != path);
        let _ = self.request_tx.send(ShadowWorkerMsg::InvalidatePath(path.to_path_buf()));
    }

    pub(super) fn rename_path(&mut self, old_path: &Path, new_path: &Path) {
        if let Some(rendered) = self.rendered.as_mut()
            && rendered.path == old_path
        {
            rendered.path = new_path.to_path_buf();
        }
        if let Some((req_path, _)) = self.last_requested.as_mut()
            && req_path == old_path
        {
            *req_path = new_path.to_path_buf();
        }
        let moved_levels: Vec<usize> = self
            .decomposed_keys
            .iter()
            .filter_map(|(p, lv)| if p == old_path { Some(*lv) } else { None })
            .collect();
        self.decomposed_keys.retain(|(p, _)| p != old_path);
        for lv in moved_levels {
            self.decomposed_keys.insert((new_path.to_path_buf(), lv));
        }
        let _ = self.request_tx.send(ShadowWorkerMsg::RenamePath {
            old_path: old_path.to_path_buf(),
            new_path: new_path.to_path_buf(),
        });
    }

    pub(super) fn clear_cache(&mut self) {
        self.rendered = None;
        self.last_requested = None;
        self.in_flight_generation = None;
        self.decomposed_keys.clear();
        let _ = self.request_tx.send(ShadowWorkerMsg::ClearCache);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct WorkerCacheKey {
    path: PathBuf,
    width: u32,
    height: u32,
    levels: usize,
}

/// Dedicated background worker for À Trous wavelet decomposition and fast slider recomposition.
///
/// Intermediate `Process` requests queued during rapid slider drags or fast browsing are coalesced
/// so only the newest request executes. Decomposed wavelet layers are cached by
/// `(path, width, height, levels)` so slider drags never re-run À Trous convolutions.
fn shadow_worker_loop(request_rx: Receiver<ShadowWorkerMsg>, result_tx: Sender<ShadowResponse>) {
    let mut cache: Vec<(WorkerCacheKey, WaveletShadowCache)> =
        Vec::with_capacity(WORKER_CACHE_CAPACITY);
    let mut rgba_scratch: Vec<u8> = Vec::new();

    while let Ok(first_msg) = request_rx.recv() {
        let mut pending_process: Option<ShadowRequest> = None;
        let mut pending_exports = Vec::new();

        handle_control_or_queue(
            first_msg,
            &mut cache,
            &mut pending_process,
            &mut pending_exports,
            &result_tx,
        );

        // Coalesce any additional queued requests before doing heavy work.
        while let Ok(next_msg) = request_rx.try_recv() {
            handle_control_or_queue(
                next_msg,
                &mut cache,
                &mut pending_process,
                &mut pending_exports,
                &result_tx,
            );
        }

        if let Some(req) = pending_process {
            let (width, height) = req.pixels.dimensions();
            let key =
                WorkerCacheKey { path: req.path.clone(), width, height, levels: req.params.levels };

            let (entry_idx, decompose_ms) =
                match get_or_decompose(&mut cache, key, &req.pixels, req.params.levels) {
                    Some(res) => res,
                    None => {
                        let _ =
                            result_tx.send(ShadowResponse::Skipped { generation: req.generation });
                        continue;
                    },
                };

            let recompose_started = Instant::now();
            let Some((_, layer_cache)) = cache.get(entry_idx) else {
                let _ = result_tx.send(ShadowResponse::Skipped { generation: req.generation });
                continue;
            };
            layer_cache.recompose_rgba8_into(&req.params, &mut rgba_scratch);
            let effective_levels = layer_cache.effective_levels();
            let recompose_ms =
                recompose_started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;

            let image = egui::ColorImage::from_rgba_unmultiplied(
                [width as usize, height as usize],
                &rgba_scratch,
            );
            let summary = ShadowEnhanceSummary { effective_levels, decompose_ms, recompose_ms };

            let ctx = req.ctx;
            if result_tx
                .send(ShadowResponse::Ready {
                    path: req.path,
                    params: req.params,
                    generation: req.generation,
                    image,
                    summary,
                })
                .is_err()
            {
                break;
            }
            if let Some(egui_ctx) = ctx {
                egui_ctx.request_repaint();
            }
        }

        for export in pending_exports {
            let outcome = run_export(&mut cache, &export, &mut rgba_scratch);
            let ctx = export.ctx;
            if result_tx.send(ShadowResponse::Exported(outcome)).is_err() {
                return;
            }
            if let Some(egui_ctx) = ctx {
                egui_ctx.request_repaint();
            }
        }
    }
}

struct ExportJob {
    path: PathBuf,
    dest: PathBuf,
    pixels: Arc<DecodedPixelBuffer>,
    params: WaveletShadowParams,
    ctx: Option<egui::Context>,
}

fn handle_control_or_queue(
    msg: ShadowWorkerMsg,
    cache: &mut Vec<(WorkerCacheKey, WaveletShadowCache)>,
    pending_process: &mut Option<ShadowRequest>,
    pending_exports: &mut Vec<ExportJob>,
    result_tx: &Sender<ShadowResponse>,
) {
    match msg {
        ShadowWorkerMsg::Process(req) => {
            if let Some(stale) = pending_process.replace(req) {
                let _ = result_tx.send(ShadowResponse::Skipped { generation: stale.generation });
            }
        },
        ShadowWorkerMsg::Export { path, dest, pixels, params, ctx } => {
            pending_exports.push(ExportJob { path, dest, pixels, params, ctx });
        },
        ShadowWorkerMsg::InvalidatePath(path) => {
            cache.retain(|(k, _)| k.path != path);
        },
        ShadowWorkerMsg::RenamePath { old_path, new_path } => {
            for (k, _) in cache.iter_mut() {
                if k.path == old_path {
                    k.path = new_path.clone();
                }
            }
        },
        ShadowWorkerMsg::RetainPaths(keep) => {
            cache.retain(|(k, _)| keep.contains(&k.path));
        },
        ShadowWorkerMsg::ClearCache => {
            cache.clear();
        },
    }
}

fn get_or_decompose(
    cache: &mut Vec<(WorkerCacheKey, WaveletShadowCache)>,
    key: WorkerCacheKey,
    pixels: &DecodedPixelBuffer,
    levels: usize,
) -> Option<(usize, Option<u64>)> {
    if let Some(pos) = cache.iter().position(|(k, _)| *k == key) {
        let entry = cache.remove(pos);
        cache.push(entry);
        return Some((cache.len().saturating_sub(1), None));
    }

    let started = Instant::now();
    let decomposed = decompose_decoded_buffer(pixels, levels)?;
    let decompose_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;

    if cache.len() >= WORKER_CACHE_CAPACITY {
        cache.remove(0);
    }
    cache.push((key, decomposed));
    Some((cache.len().saturating_sub(1), Some(decompose_ms)))
}

fn run_export(
    cache: &mut Vec<(WorkerCacheKey, WaveletShadowCache)>,
    job: &ExportJob,
    rgba_scratch: &mut Vec<u8>,
) -> ShadowExportOutcome {
    let (width, height) = job.pixels.dimensions();
    let key = WorkerCacheKey { path: job.path.clone(), width, height, levels: job.params.levels };
    let Some((idx, _)) = get_or_decompose(cache, key, &job.pixels, job.params.levels) else {
        return ShadowExportOutcome {
            message: "Shadow export failed: empty image buffer".to_string(),
            is_error: true,
        };
    };
    let Some((_, layer_cache)) = cache.get(idx) else {
        return ShadowExportOutcome {
            message: "Shadow export failed: cache unavailable".to_string(),
            is_error: true,
        };
    };
    layer_cache.recompose_rgba8_into(&job.params, rgba_scratch);

    match export_rgba8_png_atomic(&job.dest, width, height, rgba_scratch) {
        Ok(()) => {
            let name = job.dest.file_name().unwrap_or_default().to_string_lossy();
            ShadowExportOutcome {
                message: format!("Saved shadow-enhanced PNG: {name}"),
                is_error: false,
            }
        },
        Err(err) => ShadowExportOutcome {
            message: format!("Failed to export enhanced PNG: {err}"),
            is_error: true,
        },
    }
}

/// Converts a CPU-resident [`DecodedPixelBuffer`] into a cached [`WaveletShadowCache`].
fn decompose_decoded_buffer(buf: &DecodedPixelBuffer, levels: usize) -> Option<WaveletShadowCache> {
    let (w, h) = buf.dimensions();
    let len = (w as usize).checked_mul(h as usize)?;
    if len == 0 {
        return None;
    }

    match buf {
        DecodedPixelBuffer::Srgb8(img) => {
            let mut rgba = Vec::with_capacity(len.checked_mul(4)?);
            for px in img.pixels().iter().take(len) {
                rgba.extend_from_slice(&px.to_srgba_unmultiplied());
            }
            if rgba.len() < len.saturating_mul(4) {
                rgba.resize(len.saturating_mul(4), 255);
            }
            WaveletShadowCache::from_srgb_rgba8(w, h, &rgba, levels)
        },
        DecodedPixelBuffer::Deep { pixels: DeepPixels::Rgb10a2(words), .. } => {
            let mut norm = Vec::with_capacity(len);
            for &word in words.iter().take(len) {
                let r = (word & 0x3FF) as f32 / 1023.0;
                let g = ((word >> 10) & 0x3FF) as f32 / 1023.0;
                let b = ((word >> 20) & 0x3FF) as f32 / 1023.0;
                let a = ((word >> 30) & 0x3) as f32 / 3.0;
                norm.push([r, g, b, a]);
            }
            if norm.len() < len {
                norm.resize(len, [0.0, 0.0, 0.0, 1.0]);
            }
            WaveletShadowCache::from_srgb_norm_rgba(w, h, &norm, levels)
        },
        DecodedPixelBuffer::Deep { pixels: DeepPixels::Rgba16(samples), .. } => {
            let mut norm = Vec::with_capacity(len);
            for &[r16, g16, b16, a16] in samples.as_chunks::<4>().0.iter().take(len) {
                norm.push([
                    f32::from(r16) / 65535.0,
                    f32::from(g16) / 65535.0,
                    f32::from(b16) / 65535.0,
                    f32::from(a16) / 65535.0,
                ]);
            }
            if norm.len() < len {
                norm.resize(len, [0.0, 0.0, 0.0, 1.0]);
            }
            WaveletShadowCache::from_srgb_norm_rgba(w, h, &norm, levels)
        },
    }
}

/// Renders a subtle top-left canvas badge while À Trous wavelet layers are decomposing.
pub(super) fn render_shadow_computing_badge(
    ui: &mut egui::Ui,
    available_rect: egui::Rect,
    preset: ShadowEnhancePreset,
) {
    let pos = egui::pos2(available_rect.min.x + 10.0, available_rect.min.y + 10.0);
    egui::Area::new(egui::Id::unique("phdupes_shadow_computing_badge"))
        .fixed_pos(pos)
        .interactable(false)
        .order(egui::Order::Foreground)
        .show(ui.ctx(), |ui| {
            egui::Frame::new()
                .fill(egui::Color32::from_rgba_unmultiplied(16, 20, 26, 215))
                .stroke(egui::Stroke::new(1.0, egui::Color32::from_rgb(120, 210, 255)))
                .corner_radius(5.0)
                .inner_margin(egui::Margin::symmetric(8, 4))
                .show(ui, |ui| {
                    ui.horizontal(|ui| {
                        ui.spinner();
                        let tag = if preset.is_active() { preset.label() } else { "Custom" };
                        ui.label(
                            egui::RichText::new(format!(
                                "SHADOW HDR · {tag} · Computing wavelet layers..."
                            ))
                            .size(11.0)
                            .strong()
                            .color(egui::Color32::from_rgb(160, 225, 255)),
                        );
                    });
                });
        });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shadow_state_cycles_presets_and_escape_turns_off() {
        let mut state = ShadowEnhanceState::new();
        assert!(!state.is_active());
        assert!(!state.is_panel_visible());

        assert_eq!(state.cycle_preset(), ShadowEnhancePreset::Subtle);
        assert!(state.is_active());
        assert!(state.is_panel_visible());

        assert_eq!(state.cycle_preset(), ShadowEnhancePreset::Medium);
        assert_eq!(state.cycle_preset(), ShadowEnhancePreset::Strong);
        assert_eq!(state.cycle_preset(), ShadowEnhancePreset::Off);
        assert!(!state.is_active());
        assert!(!state.is_panel_visible());

        state.apply_preset(ShadowEnhancePreset::Medium);
        assert!(state.clear_on_escape().is_some());
        assert!(!state.is_active());
        assert!(state.clear_on_escape().is_none());
    }
}

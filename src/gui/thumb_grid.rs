use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use crossbeam_channel::{Receiver, Sender, unbounded};
use eframe::egui;

use crate::FileMetadata;

pub(super) const THUMB_GRID_MAX_SIDE: u32 = 320;
const MAX_GRID_TEXTURES: usize = 400;
const WORKER_COUNT: usize = 3;

type DecodeOutcome = (PathBuf, Result<egui::ColorImage, String>);

/// Background thumbnail cache + virtualized grid state for the right central panel.
pub(super) struct ThumbGridState {
    pub enabled: bool,
    pub tile_size: f32,
    pub current_group_only: bool,
    pub scroll_to_selected: bool,
    pub hover_preview_path: Option<PathBuf>,
    hover_preview_tex: Option<(PathBuf, egui::TextureHandle)>,
    textures: HashMap<PathBuf, egui::TextureHandle>,
    lru: VecDeque<PathBuf>,
    failed: HashSet<PathBuf>,
    pending: HashSet<PathBuf>,
    req_tx: Option<Sender<PathBuf>>,
    res_rx: Option<Receiver<DecodeOutcome>>,
    pub pdf_config: crate::db::PdfConfig,
    pub svg_config: crate::db::SvgConfig,
}

impl Default for ThumbGridState {
    fn default() -> Self {
        Self {
            enabled: false,
            tile_size: 180.0,
            current_group_only: false,
            scroll_to_selected: false,
            hover_preview_path: None,
            hover_preview_tex: None,
            textures: HashMap::new(),
            lru: VecDeque::new(),
            failed: HashSet::new(),
            pending: HashSet::new(),
            req_tx: None,
            res_rx: None,
            pdf_config: crate::db::PdfConfig::default(),
            svg_config: crate::db::SvgConfig::default(),
        }
    }
}

impl ThumbGridState {
    pub fn toggle(&mut self) -> bool {
        self.enabled = !self.enabled;
        if self.enabled {
            self.scroll_to_selected = true;
        } else {
            self.clear_hover_preview();
        }
        self.enabled
    }

    pub fn clear_hover_preview(&mut self) {
        self.hover_preview_path = None;
        self.hover_preview_tex = None;
    }

    pub fn cached_thumb(&self, path: &Path) -> Option<&egui::TextureHandle> {
        self.textures.get(path)
    }

    pub fn resolve_deep_hover_texture(
        &mut self,
        ctx: &egui::Context,
        path: &Path,
        buf: &crate::gui::gpu_tools::DecodedPixelBuffer,
    ) -> &egui::TextureHandle {
        let needs_upload = self.hover_preview_tex.as_ref().is_none_or(|(p, _)| p != path);
        if needs_upload {
            let color_img = buf.to_color_image();
            let handle = ctx.load_texture(
                format!("grid_hover_full:{}", path.display()),
                color_img,
                egui::TextureOptions::LINEAR,
            );
            self.hover_preview_tex = Some((path.to_path_buf(), handle));
        }
        // Unreachable only if the line above didn't set Some.
        if let Some((_, ref tex)) = self.hover_preview_tex {
            tex
        } else {
            let color_img = buf.to_color_image();
            let handle =
                ctx.load_texture("grid_hover_fallback", color_img, egui::TextureOptions::LINEAR);
            &self.hover_preview_tex.insert((path.to_path_buf(), handle)).1
        }
    }

    pub fn invalidate_path(&mut self, path: &Path) {
        self.textures.remove(path);
        self.failed.remove(path);
        self.lru.retain(|p| p != path);
        if self.hover_preview_tex.as_ref().is_some_and(|(p, _)| p == path) {
            self.hover_preview_tex = None;
        }
    }

    pub fn rename_path(&mut self, old_path: &Path, new_path: &Path) {
        if let Some(tex) = self.textures.remove(old_path) {
            self.textures.insert(new_path.to_path_buf(), tex);
        }
        if self.failed.remove(old_path) {
            self.failed.insert(new_path.to_path_buf());
        }
        for p in &mut self.lru {
            if p == old_path {
                *p = new_path.to_path_buf();
            }
        }
    }

    fn ensure_workers(&mut self, ctx: &egui::Context) {
        if self.req_tx.is_some() {
            return;
        }
        let (req_tx, req_rx) = unbounded::<PathBuf>();
        let (res_tx, res_rx) = unbounded::<DecodeOutcome>();
        let shared_rx = Arc::new(Mutex::new(req_rx));
        let pdf_config = self.pdf_config;
        let svg_config = self.svg_config;

        for worker_idx in 0..WORKER_COUNT {
            let rx = Arc::clone(&shared_rx);
            let tx = res_tx.clone();
            let egui_ctx = ctx.clone();
            let _ = std::thread::Builder::new()
                .name(format!("phdupes-grid-thumb-{worker_idx}"))
                .spawn(move || {
                    loop {
                        let next_path = {
                            let Ok(guard) = rx.lock() else {
                                return;
                            };
                            guard.recv()
                        };
                        let Ok(path) = next_path else {
                            return;
                        };
                        let decoded = super::image::load_preview_thumbnail(
                            &path,
                            THUMB_GRID_MAX_SIDE,
                            pdf_config,
                            svg_config,
                        );
                        if tx.send((path, decoded)).is_err() {
                            return;
                        }
                        egui_ctx.request_repaint();
                    }
                });
        }

        self.req_tx = Some(req_tx);
        self.res_rx = Some(res_rx);
    }

    pub fn poll(&mut self, ctx: &egui::Context) {
        let Some(ref rx) = self.res_rx else {
            return;
        };
        while let Ok((path, outcome)) = rx.try_recv() {
            self.pending.remove(&path);
            match outcome {
                Ok(color_img) => {
                    while self.textures.len() >= MAX_GRID_TEXTURES {
                        if let Some(evicted) = self.lru.pop_front() {
                            self.textures.remove(&evicted);
                        } else {
                            break;
                        }
                    }
                    let tex_name = format!("grid_thumb:{}", path.display());
                    let handle =
                        ctx.load_texture(tex_name, color_img, egui::TextureOptions::LINEAR);
                    self.textures.insert(path.clone(), handle);
                    self.lru.push_back(path);
                },
                Err(_) => {
                    self.failed.insert(path);
                },
            }
        }
    }

    fn request(&mut self, path: &Path, ctx: &egui::Context) {
        if self.textures.contains_key(path)
            || self.failed.contains(path)
            || self.pending.contains(path)
        {
            return;
        }
        self.ensure_workers(ctx);
        if let Some(ref tx) = self.req_tx
            && tx.send(path.to_path_buf()).is_ok()
        {
            self.pending.insert(path.to_path_buf());
        }
    }
}

pub(super) struct GridTileItem<'a> {
    pub g_idx: usize,
    pub f_idx: usize,
    pub file: &'a FileMetadata,
    pub is_selected: bool,
    pub is_marked: bool,
    pub rename_tag: Option<u8>,
    pub move_tag: Option<u8>,
    pub rating: u8,
    pub badge_text: Option<String>,
}

#[derive(Debug, Default)]
pub(super) struct ThumbGridActions {
    pub select: Option<(usize, usize)>,
    pub open_full: Option<(usize, usize)>,
    pub toggle_mark: Option<(usize, usize)>,
    pub hovered: Option<(usize, usize)>,
    pub close_grid: bool,
}

/// Compute column count and row count for a virtualized thumbnail grid.
#[must_use]
pub(super) fn grid_layout(
    total_items: usize,
    available_width: f32,
    tile_size: f32,
) -> (usize, usize) {
    let spacing = 8.0;
    let cell_w = tile_size + spacing;
    let cols = ((available_width + spacing) / cell_w).floor().max(1.0) as usize;
    let rows = total_items.div_ceil(cols);
    (cols, rows)
}

/// Renders the virtualized Thumbnail Grid / Contact Sheet inside the full right central panel.
pub(super) fn render_thumbnail_grid(
    ui: &mut egui::Ui,
    ctx: &egui::Context,
    grid: &mut ThumbGridState,
    items: &[GridTileItem<'_>],
    view_mode: bool,
    active_group_idx: usize,
) -> ThumbGridActions {
    grid.poll(ctx);
    let mut actions = ThumbGridActions::default();

    // Top toolbar
    ui.horizontal(|ui| {
        ui.label(egui::RichText::new("Thumbnail Grid").strong());
        ui.label(
            egui::RichText::new(format!("({} images)", items.len()))
                .small()
                .color(egui::Color32::GRAY),
        );
        ui.separator();
        ui.label(egui::RichText::new("Size:").small());
        ui.add(egui::Slider::new(&mut grid.tile_size, 110.0..=360.0).show_value(false));
        if !view_mode {
            ui.separator();
            ui.checkbox(
                &mut grid.current_group_only,
                format!("Group {} only", active_group_idx.saturating_add(1)),
            );
        }
        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
            if ui.small_button("Full View (9 / Enter)").clicked() {
                actions.close_grid = true;
            }
        });
    });
    ui.separator();

    if items.is_empty() {
        ui.centered_and_justified(|ui| {
            ui.label(egui::RichText::new("No images to display.").color(egui::Color32::GRAY));
        });
        return actions;
    }

    let spacing = 8.0;
    let caption_h = 34.0;
    let tile_size = grid.tile_size.clamp(110.0, 360.0);
    let avail_w = ui.available_width().max(tile_size);
    let (cols, total_rows) = grid_layout(items.len(), avail_w, tile_size);
    let row_h = tile_size + caption_h + spacing;

    let mut scroll =
        egui::ScrollArea::vertical().id_salt("central_thumb_grid").auto_shrink([false, false]);
    if grid.scroll_to_selected
        && let Some(sel_pos) = items.iter().position(|it| it.is_selected)
    {
        let sel_row = sel_pos / cols;
        scroll = scroll.vertical_scroll_offset((sel_row as f32 * row_h - row_h).max(0.0));
        grid.scroll_to_selected = false;
    }

    let pointer_pos = ctx.input(|i| i.pointer.hover_pos());

    scroll.show_rows(ui, row_h, total_rows, |ui, row_range| {
        let viewport_rect = ui.clip_rect();
        for row_idx in row_range {
            let start = row_idx.saturating_mul(cols);
            let end = start.saturating_add(cols).min(items.len());
            let Some(row_slice) = items.get(start..end) else {
                continue;
            };
            ui.horizontal(|ui| {
                ui.spacing_mut().item_spacing.x = spacing;
                for item in row_slice {
                    grid.request(&item.file.path, ctx);
                    let border_col = if item.is_selected {
                        egui::Color32::from_rgb(70, 200, 255)
                    } else if item.is_marked {
                        egui::Color32::MAGENTA
                    } else {
                        egui::Color32::from_gray(55)
                    };
                    let fill_col = if item.is_selected {
                        egui::Color32::from_rgb(28, 52, 70)
                    } else if item.is_marked {
                        egui::Color32::from_rgb(56, 26, 52)
                    } else {
                        egui::Color32::from_rgb(28, 30, 36)
                    };

                    let (rect, resp) = ui.allocate_exact_size(
                        egui::vec2(tile_size, tile_size + caption_h),
                        egui::Sense::click(),
                    );
                    let painter = ui.painter();
                    painter.rect_filled(rect, 5.0, fill_col);
                    painter.rect_stroke(
                        rect,
                        5.0,
                        egui::Stroke::new(if item.is_selected { 2.0 } else { 1.0 }, border_col),
                        egui::StrokeKind::Inside,
                    );

                    let img_area = egui::Rect::from_min_size(
                        rect.min + egui::vec2(4.0, 4.0),
                        egui::vec2((tile_size - 8.0).max(16.0), (tile_size - 8.0).max(16.0)),
                    );

                    if let Some(tex) = grid.textures.get(&item.file.path) {
                        let [tw, th] = tex.resolution();
                        let aspect = if th > 0 { tw as f32 / th as f32 } else { 1.0 };
                        let box_aspect = img_area.width() / img_area.height().max(1.0);
                        let fit_size = if aspect > box_aspect {
                            egui::vec2(img_area.width(), img_area.width() / aspect.max(0.01))
                        } else {
                            egui::vec2(img_area.height() * aspect, img_area.height())
                        };
                        let fit_rect = egui::Rect::from_center_size(img_area.center(), fit_size);
                        painter.image(
                            tex.id(),
                            fit_rect,
                            egui::Rect::from_min_max(egui::pos2(0.0, 0.0), egui::pos2(1.0, 1.0)),
                            egui::Color32::WHITE,
                        );
                    } else if grid.failed.contains(&item.file.path) {
                        painter.text(
                            img_area.center(),
                            egui::Align2::CENTER_CENTER,
                            "Preview\nunavailable",
                            egui::FontId::proportional(11.0),
                            egui::Color32::from_rgb(200, 110, 110),
                        );
                    } else {
                        painter.text(
                            img_area.center(),
                            egui::Align2::CENTER_CENTER,
                            "Loading...",
                            egui::FontId::proportional(11.0),
                            egui::Color32::from_gray(130),
                        );
                    }

                    // Top-left compact badge chips (group index / tags / sharpness)
                    let mut chip_x = img_area.min.x + 2.0;
                    let chip_y = img_area.min.y + 2.0;
                    let mut draw_chip = |text: &str, col: egui::Color32| {
                        let galley = painter.layout_no_wrap(
                            text.to_string(),
                            egui::FontId::monospace(10.0),
                            col,
                        );
                        let chip_rect = egui::Rect::from_min_size(
                            egui::pos2(chip_x, chip_y),
                            galley.size() + egui::vec2(6.0, 2.0),
                        );
                        painter.rect_filled(chip_rect, 3.0, egui::Color32::from_black_alpha(190));
                        painter.galley(chip_rect.min + egui::vec2(3.0, 1.0), galley, col);
                        chip_x = chip_rect.max.x + 3.0;
                    };
                    if !view_mode && !grid.current_group_only {
                        draw_chip(
                            &format!("G{}", item.g_idx.saturating_add(1)),
                            egui::Color32::from_rgb(170, 210, 255),
                        );
                    }
                    if let Some(t) = item.rename_tag {
                        draw_chip(&format!("[{t}]"), crate::gui::batch_rename::tag_color(t));
                    }
                    if let Some(mt) = item.move_tag {
                        draw_chip(&format!("[M{mt}]"), crate::gui::alt_modes::move_slot_color(mt));
                    }
                    if let Some(ref b) = item.badge_text {
                        draw_chip(b, egui::Color32::from_rgb(120, 240, 150));
                    }

                    // Caption lines: filename + stars/mark
                    let cap_rect = egui::Rect::from_min_size(
                        egui::pos2(rect.min.x + 5.0, img_area.max.y + 2.0),
                        egui::vec2((tile_size - 10.0).max(16.0), caption_h - 4.0),
                    );
                    let fname = item.file.path.file_name().unwrap_or_default().to_string_lossy();
                    let name_galley = painter.layout(
                        fname.into_owned(),
                        egui::FontId::monospace(10.0),
                        if item.is_selected {
                            egui::Color32::WHITE
                        } else {
                            egui::Color32::from_gray(215)
                        },
                        cap_rect.width(),
                    );
                    painter.with_clip_rect(cap_rect).galley(
                        cap_rect.min,
                        name_galley,
                        egui::Color32::WHITE,
                    );

                    let meta_y = cap_rect.min.y + 14.0;
                    if item.rating > 0 {
                        let stars = crate::gui::alt_modes::rating_stars_text(item.rating);
                        painter.text(
                            egui::pos2(cap_rect.min.x, meta_y),
                            egui::Align2::LEFT_TOP,
                            stars.trim_end(),
                            egui::FontId::monospace(10.0),
                            egui::Color32::from_rgb(255, 205, 85),
                        );
                    }
                    if item.is_marked {
                        painter.text(
                            egui::pos2(cap_rect.max.x, meta_y),
                            egui::Align2::RIGHT_TOP,
                            "[M]",
                            egui::FontId::monospace(10.0),
                            egui::Color32::MAGENTA,
                        );
                    }

                    if resp.double_clicked() {
                        actions.open_full = Some((item.g_idx, item.f_idx));
                    } else if resp.clicked() {
                        actions.select = Some((item.g_idx, item.f_idx));
                    } else if resp.middle_clicked() {
                        actions.toggle_mark = Some((item.g_idx, item.f_idx));
                    }
                    if let Some(pos) = pointer_pos
                        && viewport_rect.contains(pos)
                        && rect.contains(pos)
                    {
                        actions.hovered = Some((item.g_idx, item.f_idx));
                    }
                }
            });
            ui.add_space(spacing);
        }
    });

    actions
}

/// Compute the 4 transformed UV coordinates for `(steps CW, flip_h, flip_v)`.
#[must_use]
fn oriented_uv_corners(steps: u8, flip_h: bool, flip_v: bool) -> [egui::Pos2; 4] {
    let corners = [
        egui::pos2(0.0, 0.0), // TL
        egui::pos2(1.0, 0.0), // TR
        egui::pos2(1.0, 1.0), // BR
        egui::pos2(0.0, 1.0), // BL
    ];
    corners.map(|p| {
        // Flip in output space first (inverse of render.rs forward flip-after-rotate).
        let x = if flip_h { 1.0 - p.x } else { p.x };
        let y = if flip_v { 1.0 - p.y } else { p.y };
        // Map output corner back to unrotated texture UV for clockwise steps.
        let (u, v) = match steps % 4 {
            1 => (y, 1.0 - x),
            2 => (1.0 - x, 1.0 - y),
            3 => (1.0 - y, x),
            _ => (x, y),
        };
        egui::pos2(u, v)
    })
}

pub(super) struct HoverPreviewMeta<'a> {
    pub file: &'a FileMetadata,
    pub rating: u8,
    pub tex_id: egui::TextureId,
    pub tex_size: [usize; 2],
    pub is_full_res: bool,
    pub orientation: u8,
    pub transform: crate::state::FileTransform,
    pub apply_orientation: bool,
}

/// Paint a non-blocking fit-to-panel preview overlay on the foreground layer so moving
/// the mouse across grid tiles while holding `Shift` swaps previews continuously.
pub(super) fn render_hover_preview_overlay(
    ctx: &egui::Context,
    panel_rect: egui::Rect,
    meta: HoverPreviewMeta<'_>,
) {
    let painter = ctx
        .layer_painter(egui::LayerId::new(
            egui::Order::Foreground,
            egui::Id::unique("thumb_grid_hover_preview"),
        ))
        .with_clip_rect(panel_rect);

    painter.rect_filled(panel_rect, 0.0, egui::Color32::from_black_alpha(232));

    let caption_h = 30.0;
    let margin = 12.0;
    let img_area = egui::Rect::from_min_max(
        panel_rect.min + egui::vec2(margin, margin),
        panel_rect.max - egui::vec2(margin, margin + caption_h),
    );
    if img_area.width() <= 4.0 || img_area.height() <= 4.0 {
        return;
    }

    let (steps, flip_h, flip_v) = if meta.apply_orientation {
        let manual = meta.transform.rotation.rem_euclid(4);
        let (exif_steps, efh, efv): (u8, bool, bool) = match meta.orientation {
            2 => (0, true, false),
            3 => (2, false, false),
            4 => (0, false, true),
            5 => (3, true, false),
            6 => (1, false, false),
            7 => (1, true, false),
            8 => (3, false, false),
            _ => (0, false, false),
        };
        (
            exif_steps.wrapping_add(manual).rem_euclid(4),
            efh ^ meta.transform.flip_horizontal,
            efv ^ meta.transform.flip_vertical,
        )
    } else {
        (0, false, false)
    };

    let [tw, th] = meta.tex_size;
    let (vis_w, vis_h) = if steps == 1 || steps == 3 { (th, tw) } else { (tw, th) };
    let aspect = if vis_h > 0 { vis_w as f32 / vis_h as f32 } else { 1.0 };
    let box_aspect = img_area.width() / img_area.height().max(1.0);
    let fit_size = if aspect > box_aspect {
        egui::vec2(img_area.width(), img_area.width() / aspect.max(0.01))
    } else {
        egui::vec2(img_area.height() * aspect, img_area.height())
    };
    let fit_rect = egui::Rect::from_center_size(img_area.center(), fit_size);

    let [uv0, uv1, uv2, uv3] = oriented_uv_corners(steps, flip_h, flip_v);
    let mut mesh = egui::Mesh::with_texture(meta.tex_id);
    let c = egui::Color32::WHITE;
    mesh.vertices.push(egui::epaint::Vertex { pos: fit_rect.left_top(), uv: uv0, color: c });
    mesh.vertices.push(egui::epaint::Vertex { pos: fit_rect.right_top(), uv: uv1, color: c });
    mesh.vertices.push(egui::epaint::Vertex { pos: fit_rect.right_bottom(), uv: uv2, color: c });
    mesh.vertices.push(egui::epaint::Vertex { pos: fit_rect.left_bottom(), uv: uv3, color: c });
    mesh.add_triangle(0, 1, 2);
    mesh.add_triangle(0, 2, 3);
    painter.add(egui::Shape::mesh(mesh));

    // Compact bottom caption bar (filename, resolution, size, rating, load state)
    let bar_rect = egui::Rect::from_min_max(
        egui::pos2(panel_rect.min.x, panel_rect.max.y - caption_h),
        panel_rect.max,
    );
    painter.rect_filled(bar_rect, 0.0, egui::Color32::from_black_alpha(220));

    let fname = meta.file.path.file_name().unwrap_or_default().to_string_lossy();
    let res = meta
        .file
        .resolution
        .map(|(w, h)| format!("{w}x{h}"))
        .unwrap_or_else(|| format!("{tw}x{th}"));
    let size_mb = if meta.file.size < 1_048_576 {
        format!("{:.1} KiB", meta.file.size as f32 / 1024.0)
    } else {
        format!("{:.2} MiB", meta.file.size as f32 / 1_048_576.0)
    };
    let stars = if meta.rating > 0 {
        format!("  {}", crate::gui::alt_modes::rating_stars_text(meta.rating).trim_end())
    } else {
        String::new()
    };
    let left_text = format!("{fname}   {res}   {size_mb}{stars}");
    painter.text(
        egui::pos2(bar_rect.min.x + 12.0, bar_rect.center().y),
        egui::Align2::LEFT_CENTER,
        left_text,
        egui::FontId::monospace(12.0),
        egui::Color32::WHITE,
    );

    let state_text = if meta.is_full_res { "Full-res" } else { "Loading full-res..." };
    let state_col = if meta.is_full_res {
        egui::Color32::from_rgb(130, 225, 160)
    } else {
        egui::Color32::from_rgb(255, 205, 110)
    };
    painter.text(
        egui::pos2(bar_rect.max.x - 12.0, bar_rect.center().y),
        egui::Align2::RIGHT_CENTER,
        state_text,
        egui::FontId::monospace(11.0),
        state_col,
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grid_layout_computes_columns_and_rows() {
        assert_eq!(grid_layout(0, 800.0, 180.0), (4, 0));
        assert_eq!(grid_layout(10, 800.0, 180.0), (4, 3));
        assert_eq!(grid_layout(5, 100.0, 180.0), (1, 5));
    }
}

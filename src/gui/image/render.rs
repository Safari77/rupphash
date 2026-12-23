use std::{f32::consts::PI, path::Path, sync::Arc};

use eframe::egui;
use egui_wgpu::wgpu;

use super::{
    gpu::{GpuImagePipeline, ImageCallback, NEAREST_ZOOM_THRESHOLD, gpu_debug_mode, log_changed},
    types::{GroupViewState, ImagePlacement, ViewMode},
};
use crate::{gui::app::GuiApp, scanner};

/// What `render_image_texture` should draw.
pub(in crate::gui) enum ImageSource {
    /// An ordinary 8-bit texture owned by egui.
    Egui { id: egui::TextureId, size: egui::Vec2 },
    /// A 10-bit texture owned by us, drawn through a wgpu paint callback.
    Gpu { bind_group: Arc<wgpu::BindGroup>, size: egui::Vec2 },
}

impl ImageSource {
    fn size(&self) -> egui::Vec2 {
        match self {
            Self::Egui { size, .. } | Self::Gpu { size, .. } => *size,
        }
    }
}

/// Optional dual-texture GPU comparison parameters passed to `render_image_texture`.
pub(in crate::gui) struct CompareRenderParams {
    pub(in crate::gui) ref_bind_group: Arc<wgpu::BindGroup>,
    pub(in crate::gui) ref_size: egui::Vec2,
    pub(in crate::gui) ref_orientation: u8,
    pub(in crate::gui) ref_transform: crate::state::FileTransform,
    pub(in crate::gui) diff_mode: f32,
    pub(in crate::gui) diff_gain: f32,
    pub(in crate::gui) diff_strength: f32,
    pub(in crate::gui) diff_threshold: f32,
}

/// Quad-space -> texture-UV transform for the deep-colour blit: rotation and
/// flips only.
///
/// The quad is placed directly over the image rect in clip space, so `q` and `uv`
/// are the same square, possibly rotated or flipped. Cropping is left to
/// egui's scissor rect.
///
/// Returned as a row-major 2x2 `[m00, m01, m10, m11]` plus an offset.
fn image_uv_transform(steps: u32, flip_h: bool, flip_v: bool) -> ([f32; 4], [f32; 2]) {
    // Clockwise, matching the EXIF convention (orientation 6 => one quarter
    // turn CW).
    let (r, roff) = match steps % 4 {
        1 => ([0.0, 1.0, -1.0, 0.0], [0.0, 1.0]),
        2 => ([-1.0, 0.0, 0.0, -1.0], [1.0, 1.0]),
        3 => ([0.0, -1.0, 1.0, 0.0], [1.0, 0.0]),
        _ => ([1.0, 0.0, 0.0, 1.0], [0.0, 0.0]),
    };
    let mut r: [f32; 4] = r;
    let mut roff: [f32; 2] = roff;

    // Flips are applied after rotation (u -> 1-u negates that output row).
    if flip_h {
        r[0] = -r[0];
        r[1] = -r[1];
        roff[0] = 1.0 - roff[0];
    }
    if flip_v {
        r[2] = -r[2];
        r[3] = -r[3];
        roff[1] = 1.0 - roff[1];
    }

    (r, roff)
}

/// Combine EXIF orientation and manual rotation/flip into `(total_steps, flip_h, flip_v, visual_size)`.
fn resolved_orientation_and_size(
    orientation: u8,
    file_transform: crate::state::FileTransform,
    texture_size: egui::Vec2,
) -> (u8, bool, bool, egui::Vec2, f32) {
    let manual_rot = file_transform.rotation.rem_euclid(4);
    let (exif_steps, exif_flip_h, exif_flip_v): (u8, bool, bool) = match orientation {
        2 => (0, true, false),
        3 => (2, false, false),
        4 => (0, false, true),
        5 => (3, true, false),
        6 => (1, false, false),
        7 => (1, true, false),
        8 => (3, false, false),
        _ => (0, false, false),
    };
    let total_angle = (exif_steps as f32 + manual_rot as f32) * (PI / 2.0);
    let total_steps = exif_steps.wrapping_add(manual_rot).rem_euclid(4);
    let is_rotated_90_270 = total_steps == 1 || total_steps == 3;
    let flip_h = exif_flip_h ^ file_transform.flip_horizontal;
    let flip_v = exif_flip_v ^ file_transform.flip_vertical;
    let visual_size =
        if is_rotated_90_270 { egui::vec2(texture_size.y, texture_size.x) } else { texture_size };
    (total_steps, flip_h, flip_v, visual_size, total_angle)
}

pub(in crate::gui) fn render_image_texture(
    app: &mut GuiApp,
    ui: &mut egui::Ui,
    source: ImageSource,
    available_rect: egui::Rect,
    current_group_idx: usize,
    compare_params: Option<CompareRenderParams>,
) {
    let texture_size = source.size();
    if texture_size.x <= 0.0 || texture_size.y <= 0.0 || !available_rect.is_positive() {
        return;
    }

    let orientation = if let Some(group) = app.state.groups.get(app.state.current_group_idx) {
        if let Some(file) = group.get(app.state.current_file_idx) { file.orientation } else { 1 }
    } else {
        1
    };

    let file_transform = app.state.get_current_file_transform();
    let (total_steps, flip_h, flip_v, visual_size, total_angle) =
        resolved_orientation_and_size(orientation, file_transform, texture_size);
    let is_rotated_90_270 = total_steps == 1 || total_steps == 3;
    // Calculate Zoom & Layout
    let (screen_w, screen_h) = (available_rect.width(), available_rect.height());
    let view_state = *app.group_views.get(&current_group_idx).unwrap_or(&GroupViewState::default());

    let zoom_factor = match view_state.mode {
        ViewMode::FitWindow => (screen_w / visual_size.x).min(screen_h / visual_size.y).min(2.0),
        ViewMode::FitWidth => screen_w / visual_size.x,
        ViewMode::FitHeight => screen_h / visual_size.y,
        ViewMode::ManualZoom(z) => {
            if app.state.zoom_relative {
                // Relative zoom implicitly handles texture downscaling
                let fit_scale = (screen_w / visual_size.x).min(screen_h / visual_size.y);
                z * fit_scale
            } else {
                let ppp = ui.ctx().pixels_per_point().max(f32::EPSILON);
                let tex_max = texture_size.x.max(texture_size.y).max(1.0);
                let resolution_scale = app
                    .state
                    .groups
                    .get(app.state.current_group_idx)
                    .and_then(|g| g.get(app.state.current_file_idx))
                    .and_then(|f| app.pdf_browser.current_page_resolution(&f.path).or(f.resolution))
                    .map(|(w, h)| {
                        let res_max = w.max(h) as f32;
                        if res_max > 0.0 { res_max / tex_max } else { 1.0 }
                    })
                    .unwrap_or(1.0);

                (z * resolution_scale) / ppp
            }
        },
    };

    let zoom_factor = if zoom_factor.is_finite() && zoom_factor > 0.0 { zoom_factor } else { 1.0 };
    let virtual_visual_size = egui::vec2(visual_size.x * zoom_factor, visual_size.y * zoom_factor);

    let screen_center = available_rect.center();
    // Offset from screen center to image center.
    let offset_x = (0.5 - view_state.pan_center.x) * virtual_visual_size.x;
    let offset_y = (0.5 - view_state.pan_center.y) * virtual_visual_size.y;
    let visual_center = egui::pos2(screen_center.x + offset_x, screen_center.y + offset_y);
    // If image is smaller than screen, force centering (override pan)
    let final_center = egui::pos2(
        if virtual_visual_size.x <= screen_w { screen_center.x } else { visual_center.x },
        if virtual_visual_size.y <= screen_h { screen_center.y } else { visual_center.y },
    );
    // The target rect represents the bounds of the ROTATED image on screen.
    let target_rect = egui::Rect::from_center_size(final_center, virtual_visual_size);
    // Determine Paint Rect
    let paint_size = if is_rotated_90_270 {
        egui::vec2(target_rect.height(), target_rect.width())
    } else {
        target_rect.size()
    };
    let paint_rect = egui::Rect::from_center_size(target_rect.center(), paint_size);
    // Allocate space for the WHOLE available area to catch mouse events everywhere
    let response = ui.allocate_rect(available_rect, egui::Sense::click_and_drag());

    let (uv_mat, uv_off) = image_uv_transform(total_steps as u32, flip_h, flip_v);
    app.last_image_placement = Some(ImagePlacement { rect: target_rect, uv_mat, uv_off });

    match source {
        ImageSource::Egui { id, size } => {
            // Calculate UV coordinates for flipping (EXIF mirror + manual)
            let (u_min, u_max) = if flip_h { (1.0, 0.0) } else { (0.0, 1.0) };
            let (v_min, v_max) = if flip_v { (1.0, 0.0) } else { (0.0, 1.0) };
            let uv = egui::Rect::from_min_max(egui::pos2(u_min, v_min), egui::pos2(u_max, v_max));
            // Paint the image into the calculated paint_rect, applying rotation and flips
            egui::Image::from_texture((id, size))
                .uv(uv)
                .rotate(total_angle, egui::Vec2::splat(0.5))
                .paint_at(ui, paint_rect);
        },
        ImageSource::Gpu { bind_group, .. } => {
            let painter = ui.painter();
            let clip_rect = painter.clip_rect();
            let draw_rect = target_rect.intersect(clip_rect);

            if draw_rect.is_positive() {
                if gpu_debug_mode() > 0 {
                    static LAST: std::sync::Mutex<String> = std::sync::Mutex::new(String::new());
                    log_changed(
                        &LAST,
                        format!(
                            "[GPU-DBG] layout   tex={:?} visual={:?} zoom={:.4} steps={}\n\
                             [GPU-DBG]          avail={:?}  (frame content, NOT the clip rect)\n\
                             [GPU-DBG]          clip={:?}   (painter clip -> scissor)\n\
                             [GPU-DBG]          target={:?}\n\
                             [GPU-DBG]          draw={:?}",
                            texture_size,
                            visual_size,
                            zoom_factor,
                            total_steps,
                            available_rect,
                            clip_rect,
                            target_rect,
                            draw_rect,
                        ),
                    );
                }
                let (lut_bind_group, lut_size, domain_min, domain_scale) = if app.state.lut_enabled
                    && let Some(res) = app.lut_gpu_resources.get(app.state.lut_index)
                {
                    (res.bind_group.clone(), res.lut_size, res.domain_min, res.domain_scale)
                } else {
                    let fallback = app.render_state.as_ref().and_then(|rs| {
                        let r = rs.renderer.read();
                        r.callback_resources
                            .get::<GpuImagePipeline>()
                            .map(|p| (p.dummy_lut_bind_group.clone(), 0, [0.0; 3], [1.0; 3]))
                    });
                    if let Some(fb) = fallback {
                        fb
                    } else {
                        return;
                    }
                };

                let (
                    ref_bind_group,
                    diff_mode,
                    ref_uv_mat,
                    ref_uv_off,
                    ref_fit_scale,
                    diff_gain,
                    diff_strength,
                    diff_threshold,
                ) = if let Some(cmp) = compare_params {
                    let (ref_steps, ref_flip_h, ref_flip_v, ref_visual_size, _) =
                        resolved_orientation_and_size(
                            cmp.ref_orientation,
                            cmp.ref_transform,
                            cmp.ref_size,
                        );
                    let (r_mat, r_off) =
                        image_uv_transform(u32::from(ref_steps), ref_flip_h, ref_flip_v);
                    let fit = crate::gui::compare::aspect_fit_scale(visual_size, ref_visual_size);
                    (
                        Some(cmp.ref_bind_group),
                        cmp.diff_mode,
                        r_mat,
                        r_off,
                        fit,
                        cmp.diff_gain,
                        cmp.diff_strength,
                        cmp.diff_threshold,
                    )
                } else {
                    (
                        None,
                        crate::gui::compare::SHADER_DIFF_OFF,
                        [1.0, 0.0, 0.0, 1.0],
                        [0.0, 0.0],
                        [1.0, 1.0],
                        1.0,
                        0.0,
                        0.0,
                    )
                };

                painter.add(egui_wgpu::Callback::new_paint_callback(
                    draw_rect,
                    ImageCallback {
                        bind_group,
                        lut_bind_group,
                        ref_bind_group,
                        target_rect,
                        uv_mat,
                        uv_off,
                        nearest: zoom_factor >= NEAREST_ZOOM_THRESHOLD,
                        lut_enabled: app.state.lut_enabled,
                        lut_size,
                        lut_intensity: app.gpu_tools.effective_lut_intensity(),
                        inspect_mode: app.gpu_tools.inspection.shader_code(),
                        exposure_ev: app.gpu_tools.exposure_ev,
                        peaking_threshold: app.gpu_tools.peaking_threshold,
                        peaking_color: app.gpu_tools.peaking_color.rgb_f32(),
                        domain_min,
                        domain_scale,
                        diff_mode,
                        ref_uv_mat,
                        ref_uv_off,
                        ref_fit_scale,
                        diff_gain,
                        diff_strength,
                        diff_threshold,
                    },
                ));
            }
        },
    }

    let allow_pan = app.state.view_mode || !app.sharpness.active || ui.input(|i| i.modifiers.shift);
    if allow_pan
        && response.dragged_by(egui::PointerButton::Primary)
        && virtual_visual_size.x > f32::EPSILON
        && virtual_visual_size.y > f32::EPSILON
    {
        let d = response.drag_delta();
        let uv_dx = -d.x / virtual_visual_size.x;
        let uv_dy = -d.y / virtual_visual_size.y;

        let new_cx = (view_state.pan_center.x + uv_dx).clamp(0.0, 1.0);
        let new_cy = (view_state.pan_center.y + uv_dy).clamp(0.0, 1.0);

        app.group_views.entry(current_group_idx).or_default().pan_center =
            egui::Pos2::new(new_cx, new_cy);
    }
}

/// Render EXIF information overlay, using cached data if available
/// Position: to the right of histogram if shown, otherwise bottom-left corner
pub(in crate::gui) fn render_exif(
    app: &mut GuiApp,
    ui: &mut egui::Ui,
    available_rect: egui::Rect,
    path: &Path,
) {
    let exif_tags = &app.ctx.gui_config.exif_tags;
    if exif_tags.is_empty() {
        return;
    }

    let decimal_mode = &app.ctx.gui_config.decimal_coords.unwrap_or(false);
    let use_gps = app.state.use_gps_utc;

    // Check cache first
    let tags = if let Some((cached_path, cached_tags)) = &app.cached_exif {
        if cached_path == path {
            cached_tags.clone()
        } else {
            // Cache miss (or invalidated by 'G')
            let new_tags = scanner::get_exif_tags(path, exif_tags, *decimal_mode, use_gps);
            app.cached_exif = Some((path.to_path_buf(), new_tags.clone()));
            // Check fallback warning during load
            if use_gps && !crate::exif_extract::has_gps_time(path) {
                // We only warn if the user explicitly wanted Sun Position
                if exif_tags.iter().any(|t| t.eq_ignore_ascii_case("DerivedSunPosition")) {
                    app.state.status_message =
                        Some(("Sun Position: GPS Time missing, using Local.".to_string(), true));
                    app.state.status_set_time = Some(std::time::Instant::now());
                }
            }

            new_tags
        }
    } else {
        let new_tags = scanner::get_exif_tags(path, exif_tags, *decimal_mode, use_gps);
        app.cached_exif = Some((path.to_path_buf(), new_tags.clone()));
        new_tags
    };

    if tags.is_empty() {
        return;
    }

    // Extract Sun Position if present and update GPS map
    if let Some((_, val_str)) = tags.iter().find(|(k, _)| k == "Sun Position")
        && let Some((elevation, azimuth)) = crate::position::parse_sun_pos_string(val_str)
    {
        app.gps_map.set_sun_position(path, elevation, azimuth);
    }

    // Get window width for positioning
    let window_width = ui.ctx().input(|i| {
        i.viewport()
            .inner_rect
            .or(i.viewport().outer_rect)
            .map(|r| r.width())
            .unwrap_or(available_rect.width())
    });

    let padding = 10.0;
    let line_height = 14.0;
    let exif_height = (tags.len() as f32) * line_height + 8.0;

    // Calculate position: to the right of histogram if shown, else bottom-left
    let exif_x = if app.histogram_mode > 0 {
        let hist_width = window_width * 0.10;
        available_rect.min.x + padding + hist_width + padding
    } else {
        available_rect.min.x + padding
    };

    // Estimate width based on content
    let max_label_width = tags
        .iter()
        .map(|(name, value)| name.len().saturating_add(value.len()).saturating_add(2))
        .max()
        .unwrap_or(20) as f32
        * 7.0;
    let exif_width = max_label_width.clamp(150.0, 300.0);

    let exif_rect = egui::Rect::from_min_size(
        egui::pos2(exif_x, available_rect.max.y - exif_height - padding),
        egui::vec2(exif_width, exif_height),
    );

    let painter = ui.painter();

    // Draw background
    painter.rect_filled(exif_rect, 4.0, egui::Color32::from_black_alpha(200));

    // Draw EXIF tags
    let text_x = exif_rect.min.x + 6.0;
    let mut text_y = exif_rect.min.y + 4.0;

    for (name, value) in &tags {
        // Draw tag name in gray
        painter.text(
            egui::pos2(text_x, text_y),
            egui::Align2::LEFT_TOP,
            format!("{}: ", name),
            egui::FontId::new(11.0, egui::FontFamily::Monospace),
            egui::Color32::GRAY,
        );

        // Calculate offset for value (approximate)
        let name_width = name.len().saturating_add(2) as f32 * 6.5;

        // Draw value in white
        painter.text(
            egui::pos2(text_x + name_width, text_y),
            egui::Align2::LEFT_TOP,
            value,
            egui::FontId::new(11.0, egui::FontFamily::Monospace),
            egui::Color32::WHITE,
        );

        text_y += line_height;
    }

    // Draw border
    painter.rect_stroke(
        exif_rect,
        4.0,
        egui::Stroke::new(1.0, egui::Color32::DARK_GRAY),
        egui::StrokeKind::Outside,
    );

    // Shield: register a click_and_drag widget over the entire overlay so that
    // image-pan drags (allocated earlier in this frame) don't bleed through.
    // Allocated last on this Ui, so it wins egui's hit-test against the pan rect.
    let _ = ui.interact(
        exif_rect,
        egui::Id::unique("exif_overlay_shield"),
        egui::Sense::click_and_drag(),
    );
}

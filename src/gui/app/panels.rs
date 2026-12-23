use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use eframe::egui;
use jiff::Timestamp;

use super::{GuiApp, LoadFailureState};
use crate::{
    FileMetadata, GroupStatus,
    gui::image::{GroupViewState, MAX_TEXTURE_SIDE, ViewMode},
    img_debug,
    state::{
        InputIntent, format_path_depth, get_bit_identical_counts, get_content_subgroups,
        get_hardlink_groups,
    },
};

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

impl GuiApp {
    pub(super) fn render_status_bar(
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
                        crate::gui::dialogs::render_index_stats_badge(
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
                    crate::gui::gpu_tools::GpuInspectionMode::Off => String::new(),
                    crate::gui::gpu_tools::GpuInspectionMode::FocusPeaking => {
                        " | [L] Peaking".to_string()
                    },
                    crate::gui::gpu_tools::GpuInspectionMode::ZebrasExposure => {
                        format!(" | [L] Zebras ({:+.2} EV)", self.gpu_tools.exposure_ev)
                    },
                };

                let eye_status = match self.gpu_tools.eyedropper {
                    crate::gui::gpu_tools::EyedropperMode::Off => "",
                    crate::gui::gpu_tools::EyedropperMode::SinglePixel => " | [5] Pick: 1px",
                    crate::gui::gpu_tools::EyedropperMode::Circle5Px => " | [5] Pick: 5px",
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

                let pdf_page_status = self
                    .pdf_browser
                    .status_info_for(current_image_path)
                    .map(|(cur, total)| format!(" | Page {cur}/{total}"))
                    .unwrap_or_default();

                ui.horizontal(|ui| {
                    ui.label(format!(
                        "W: {}{} | Z: Zoom{}{}{}{}{}{}{}{}{}{}{}{}{}{}{}{}",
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
                        tags_status,
                        pdf_page_status
                    ));
                    ui.separator();
                    ui.label(pos_str);
                    if !self.state.search_results.is_empty()
                        && self.state.search_index_stats.is_some()
                    {
                        crate::gui::dialogs::render_index_stats_badge(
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

    pub(super) fn update_panel_width(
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

    pub(super) fn render_sidebar_directories(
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
            ui.colored_label(crate::gui::batch_rename::tag_color(tag), text);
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

        let star_rating = self.rating_for_hash(&file.content_hash);
        let star_badge = crate::gui::alt_modes::rating_stars_text(star_rating);

        ui.scope_builder(
            egui::UiBuilder::new()
                .max_rect(r_date)
                .layout(egui::Layout::left_to_right(egui::Align::Center)),
            |ui| {
                ui.spacing_mut().item_spacing.x = 4.0;
                ui.label(make_text(time_str));
                if star_rating > 0 {
                    ui.label(
                        egui::RichText::new(star_badge.trim_end())
                            .size(10.0)
                            .family(egui::FontFamily::Monospace)
                            .color(egui::Color32::from_rgb(255, 205, 85)),
                    );
                }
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

    pub(super) fn render_sidebar_file_list(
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
        let mut copy_image_target: Option<PathBuf> = None;
        let mut reveal_target: Option<PathBuf> = None;
        let mut open_external_target: Option<PathBuf> = None;
        let mut pin_compare_target: Option<PathBuf> = None;
        let mut tag_action_target: Option<(PathBuf, Option<u8>)> = None;
        let tag_prefixes_snapshot = self.batch_rename.tag_prefixes.clone();
        let has_any_rename_tags = self.batch_rename.has_any_tags();
        let external_editor_label = self
            .ctx
            .gui_config
            .external_editor
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|s| crate::fileops::split_command_line(s).into_iter().next())
            .map(|bin| {
                std::path::Path::new(&bin)
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .into_owned()
            })
            .unwrap_or_else(|| "default app".to_string());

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
                    // View mode does no fuzzy matching, so ignore low PDQ quality even when
                    // cached quality is populated.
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
                    let (c_label, similar_badge_color) = if let Some(ref filter) =
                        self.similar_filter
                    {
                        let is_anchor = file.path == filter.anchor_path;
                        let dist = filter.distances.get(&file.path).copied();
                        let (mut label, col) = crate::gui::similar::distance_badge(is_anchor, dist);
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
                    let move_tag = self.move_buckets.tag_for(&file.path);
                    let move_badge = move_tag.map(|t| format!("[M{t}] ")).unwrap_or_default();
                    let is_pinned_a = self.compare.is_pinned_a(&file.path);
                    let pin_badge = if is_pinned_a { "[A] " } else { "" };
                    let sharp_badge_opt = (!self.state.view_mode
                        && g_idx == self.state.current_group_idx)
                        .then(|| self.sharpness.badge_for(&file.path))
                        .flatten();
                    let sharp_badge = sharp_badge_opt
                        .as_ref()
                        .map(|(s, _)| format!("[{s}] "))
                        .unwrap_or_default();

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
                        format!(
                            "{}{}{}{}{}{}",
                            marker_text,
                            quality_flag,
                            tag_badge,
                            move_badge,
                            pin_badge,
                            sharp_badge
                        ),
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
                                        .color(crate::gui::batch_rename::tag_color(tag)),
                                );
                            }
                            if let Some(mtag) = move_tag {
                                ui.label(
                                    egui::RichText::new(&move_badge)
                                        .family(egui::FontFamily::Monospace)
                                        .strong()
                                        .color(crate::gui::alt_modes::move_slot_color(mtag)),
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
                            if let Some((ref label, is_best)) = sharp_badge_opt {
                                let col = if label.ends_with('!') {
                                    egui::Color32::from_rgb(255, 195, 90)
                                } else if is_best {
                                    egui::Color32::from_rgb(110, 245, 145)
                                } else {
                                    egui::Color32::from_rgb(145, 200, 235)
                                };
                                ui.label(
                                    egui::RichText::new(&sharp_badge)
                                        .family(egui::FontFamily::Monospace)
                                        .strong()
                                        .color(col),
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
                         copy_image: &mut Option<PathBuf>,
                         reveal: &mut Option<PathBuf>,
                         open_ext: &mut Option<PathBuf>,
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
                                for tag_idx in 1..=crate::gui::batch_rename::TAG_COUNT as u8 {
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
                                            egui::RichText::new(label).color(
                                                crate::gui::batch_rename::tag_color(tag_idx),
                                            ),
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
                            if ui.button("Copy image").clicked() {
                                ui.close();
                                *copy_image = Some(path.to_path_buf());
                            }
                            if ui.button("Reveal in file manager").clicked() {
                                ui.close();
                                *reveal = Some(path.to_path_buf());
                            }
                            if ui.button(format!("Open with {external_editor_label}")).clicked() {
                                ui.close();
                                *open_ext = Some(path.to_path_buf());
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
                            &mut copy_image_target,
                            &mut reveal_target,
                            &mut open_external_target,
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
                            &mut copy_image_target,
                            &mut reveal_target,
                            &mut open_external_target,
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
        if let Some(path) = copy_image_target {
            self.copy_image_to_clipboard(ctx, &path);
        }
        if let Some(path) = reveal_target
            && let Err(e) = crate::fileops::reveal_in_file_manager(&path)
        {
            self.set_status(format!("Reveal failed: {e}"), true);
        }
        if let Some(path) = open_external_target {
            let editor = self.ctx.gui_config.external_editor.clone();
            if let Err(e) = crate::fileops::open_with_external_app(&path, editor.as_deref()) {
                self.set_status(format!("Open external app failed: {e}"), true);
            }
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

    pub(super) fn render_central_image_panel(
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
            // Keep duplicate-group sharpness scoring fresh when F4 mode is active.
            if !self.state.view_mode
                && self.sharpness.active
                && let Some(cur_path) = current_image_path.clone()
                && let Some(group) = self.state.groups.get(current_group_idx)
            {
                let group_paths: Vec<PathBuf> = group.iter().map(|f| f.path.clone()).collect();
                self.sharpness.ensure_group_analyzed(
                    current_group_idx,
                    &group_paths,
                    &cur_path,
                    ctx,
                );
            }

            if self.thumb_grid.enabled {
                let panel_rect = ui.available_rect_before_wrap();
                let shift_held = ctx.input(|i| i.modifiers.shift);
                let active_g = self.state.current_group_idx;
                let active_f = self.state.current_file_idx;
                let view_mode = self.state.view_mode;
                let group_only = !view_mode && self.thumb_grid.current_group_only;
                let mut items = Vec::new();
                for (g_idx, group) in self.state.groups.iter().enumerate() {
                    if group_only && g_idx != active_g {
                        continue;
                    }
                    for (f_idx, file) in group.iter().enumerate() {
                        items.push(crate::gui::thumb_grid::GridTileItem {
                            g_idx,
                            f_idx,
                            file,
                            is_selected: self.dir_selection_idx.is_none()
                                && g_idx == active_g
                                && f_idx == active_f,
                            is_marked: self.state.marked_for_deletion.contains(&file.path),
                            rename_tag: self.batch_rename.tag_for(&file.path),
                            move_tag: self.move_buckets.tag_for(&file.path),
                            rating: self.rating_for_hash(&file.content_hash),
                            badge_text: (!view_mode && g_idx == active_g)
                                .then(|| self.sharpness.badge_for(&file.path).map(|(s, _)| s))
                                .flatten(),
                        });
                    }
                }
                let actions = crate::gui::thumb_grid::render_thumbnail_grid(
                    ui,
                    ctx,
                    &mut self.thumb_grid,
                    &items,
                    view_mode,
                    active_g,
                );
                drop(items);

                if shift_held
                    && let Some((hg, hf)) = actions.hovered
                    && let Some(hover_file) =
                        self.state.groups.get(hg).and_then(|g| g.get(hf)).cloned()
                {
                    let hover_path = hover_file.path.clone();
                    let changed =
                        self.thumb_grid.hover_preview_path.as_deref() != Some(hover_path.as_path());
                    if changed {
                        self.thumb_grid.hover_preview_path = Some(hover_path.clone());
                        if let Ok(mut w) = self.active_window.write() {
                            w.insert(hover_path.clone());
                        }
                        self.enqueue_image_load(&hover_path, hg, hf);
                        self.last_preload_pos = None;
                    }

                    let (orientation, transform) = self.file_orientation_and_transform(&hover_path);
                    let rating = self.rating_for_hash(&hover_file.content_hash);
                    let resolved = if let Some(tex) = self.raw_cache.get(&hover_path) {
                        Some((tex.id(), tex.resolution(), true, true))
                    } else if let Some(buf) = self.pixel_cache.get(&hover_path).cloned() {
                        let tex =
                            self.thumb_grid.resolve_deep_hover_texture(ctx, &hover_path, &buf);
                        Some((tex.id(), tex.resolution(), true, true))
                    } else {
                        self.thumb_grid
                            .cached_thumb(&hover_path)
                            .map(|tex| (tex.id(), tex.resolution(), false, false))
                    };
                    if let Some((tex_id, tex_size, is_full_res, apply_orientation)) = resolved {
                        crate::gui::thumb_grid::render_hover_preview_overlay(
                            ctx,
                            panel_rect,
                            crate::gui::thumb_grid::HoverPreviewMeta {
                                file: &hover_file,
                                rating,
                                tex_id,
                                tex_size,
                                is_full_res,
                                orientation,
                                transform,
                                apply_orientation,
                            },
                        );
                    }
                } else if self.thumb_grid.hover_preview_path.is_some() {
                    self.thumb_grid.clear_hover_preview();
                }

                if let Some((g_idx, f_idx)) = actions.open_full {
                    self.dir_selection_idx = None;
                    self.state.current_group_idx = g_idx;
                    self.state.current_file_idx = f_idx;
                    self.state.selection_changed = true;
                    self.thumb_grid.enabled = false;
                    self.thumb_grid.clear_hover_preview();
                } else if let Some((g_idx, f_idx)) = actions.select {
                    self.dir_selection_idx = None;
                    self.state.current_group_idx = g_idx;
                    self.state.current_file_idx = f_idx;
                    self.state.selection_changed = true;
                } else if let Some((g_idx, f_idx)) = actions.toggle_mark
                    && let Some(path) = self
                        .state
                        .groups
                        .get(g_idx)
                        .and_then(|g| g.get(f_idx))
                        .map(|f| f.path.clone())
                    && !self.state.marked_for_deletion.remove(&path)
                {
                    self.state.marked_for_deletion.insert(path);
                }
                if actions.close_grid {
                    self.thumb_grid.enabled = false;
                    self.thumb_grid.clear_hover_preview();
                }
                return;
            }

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
                        crate::gui::image::render_image_texture(
                            self,
                            ui,
                            crate::gui::image::ImageSource::Egui {
                                id: texture_id,
                                size: texture_size,
                            },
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
                        let active_diff: Option<(f32, f32)> = if self.compare.peek_a_held
                            && ref_path.is_some()
                        {
                            Some((crate::gui::compare::SHADER_DIFF_SHOW_REF, 1.0))
                        } else if ref_path.is_some() {
                            match self.compare.mode {
                                crate::gui::compare::DiffMode::Off => None,
                                crate::gui::compare::DiffMode::SwitchPulse => {
                                    if self.compare.is_pulse_active_or_pending(now) {
                                        ctx.request_repaint_after(Duration::from_millis(16));
                                        Some((
                                            crate::gui::compare::SHADER_DIFF_PULSE,
                                            self.compare.pulse_strength(now),
                                        ))
                                    } else {
                                        None
                                    }
                                },
                                crate::gui::compare::DiffMode::HeatmapOverlay => {
                                    Some((crate::gui::compare::SHADER_DIFF_HEATMAP_OVERLAY, 1.0))
                                },
                                crate::gui::compare::DiffMode::HeatmapIsolated => {
                                    Some((crate::gui::compare::SHADER_DIFF_HEATMAP_ISOLATED, 1.0))
                                },
                                crate::gui::compare::DiffMode::Blink => {
                                    ctx.request_repaint_after(
                                        self.compare.time_until_next_blink(now),
                                    );
                                    if self.compare.blink_showing_ref(now) {
                                        blink_showing_ref = true;
                                        Some((crate::gui::compare::SHADER_DIFF_SHOW_REF, 1.0))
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
                                crate::gui::image::CompareRenderParams {
                                    ref_bind_group: ref_gpu.bind_group.clone(),
                                    ref_size: ref_gpu.size,
                                    ref_orientation,
                                    ref_transform,
                                    diff_mode: shader_mode,
                                    diff_gain: self.compare.gain,
                                    diff_strength: strength,
                                    diff_threshold: crate::gui::compare::DIFF_NOISE_THRESHOLD,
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
                                Some(crate::gui::image::ImageSource::Egui {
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
                                crate::gui::image::ImageSource::Egui {
                                    id: tex.id(),
                                    size: tex.resolution_vec2(),
                                }
                            })
                        } else {
                            None
                        };

                        let pdf_secondary = self.pdf_browser.is_browsing_secondary_page(&path);
                        let pdf_secondary_src = if pdf_secondary {
                            self.pdf_browser.resolve_display_source(
                                ctx,
                                self.render_state.as_ref(),
                                &path,
                                need_gpu,
                            )
                        } else {
                            None
                        };
                        let pdf_secondary_err = if pdf_secondary && pdf_secondary_src.is_none() {
                            self.pdf_browser.current_page_error().map(str::to_string)
                        } else {
                            None
                        };

                        if let Some((_shown_idx, src)) = pdf_secondary_src {
                            let cmp = if matches!(src, crate::gui::image::ImageSource::Gpu { .. }) {
                                compare_params
                            } else {
                                None
                            };
                            crate::gui::image::render_image_texture(
                                self,
                                ui,
                                src,
                                available_rect,
                                current_group_idx,
                                cmp,
                            );
                        } else if let Some(err_msg) = pdf_secondary_err {
                            ui.centered_and_justified(|ui| {
                                ui.vertical_centered(|ui| {
                                    ui.add_space(20.0);
                                    ui.label(
                                        egui::RichText::new("⚠ Failed to render PDF page")
                                            .size(18.0)
                                            .color(egui::Color32::from_rgb(255, 160, 0)),
                                    );
                                    ui.add_space(10.0);
                                    ui.label(
                                        egui::RichText::new(err_msg)
                                            .size(14.0)
                                            .color(egui::Color32::LIGHT_GRAY),
                                    );
                                });
                            });
                        } else if let Some(src) = forensics_src.or(shadow_src) {
                            crate::gui::image::render_image_texture(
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
                            crate::gui::image::ImageSource::Gpu {
                                bind_group: gpu.bind_group.clone(),
                                size: gpu.size,
                            }
                        }) {
                            if !pdf_secondary && self.pdf_browser.is_multi_page() {
                                self.pdf_browser.note_displayed_page(0);
                            }
                            // 1a. GPU shader texture (10/16-bit deep or 8-bit with LUT/inspection/diff)
                            crate::gui::image::render_image_texture(
                                self,
                                ui,
                                src,
                                available_rect,
                                current_group_idx,
                                compare_params,
                            );
                        } else if let Some(src) = self.raw_cache.get(&path).map(|texture| {
                            crate::gui::image::ImageSource::Egui {
                                id: texture.id(),
                                size: texture.resolution_vec2(),
                            }
                        }) {
                            if !pdf_secondary && self.pdf_browser.is_multi_page() {
                                self.pdf_browser.note_displayed_page(0);
                            }
                            // 1b. 8-bit egui texture
                            crate::gui::image::render_image_texture(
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
                            crate::gui::forensics::render_forensics_analyzing_badge(
                                ui,
                                available_rect,
                                self.forensics.mode,
                            );
                        } else if forensics_display_active
                            && let Some(inset_tex) = self.forensics.spectrum_inset_for(&path)
                        {
                            crate::gui::forensics::render_spectrum_inset(
                                ui,
                                available_rect,
                                inset_tex,
                            );
                        } else if shadow_display_active
                            && self.shadow_enhance.is_computing_layers(&path)
                        {
                            crate::gui::shadow_enhance::render_shadow_computing_badge(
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
                                crate::gui::compare::render_compare_canvas_badge(
                                    ui,
                                    available_rect,
                                    tag,
                                    ref_p,
                                    egui::Color32::from_rgb(90, 220, 255),
                                );
                            } else if self.compare.mode == crate::gui::compare::DiffMode::Blink {
                                let tag = if self.compare.is_pinned_a(&path) {
                                    "BLINK [A]"
                                } else {
                                    "BLINK [B]"
                                };
                                crate::gui::compare::render_compare_canvas_badge(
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
                let hist_rect = if self.histogram_mode > 0 {
                    crate::gui::image::render_histogram(self, ui, available_rect, &path)
                } else {
                    None
                };

                // EXIF Info Overlay (toggle with 'E' key)
                if self.show_exif {
                    crate::gui::image::render_exif(self, ui, available_rect, &path);
                }

                // Translucent top-right GPU Tools HUD (LUT, Peaking, Zebras+EV, Eyedropper, Compare/Diff, Forensics)
                let lut_active = self.state.has_lut && self.state.lut_enabled;
                let lut_name = self.state.lut_names.get(self.state.lut_index).map(String::as_str);
                let lut_count = self.lut_gpu_resources.len();
                let compare_ref = self.compare.reference_for(Some(&path)).map(Path::to_path_buf);
                let (pair_summary, pair_pending) = if (self.compare.mode.is_active()
                    || self.compare.pinned_a.is_some())
                    && let Some(ref ref_p) = compare_ref
                {
                    if let (Some(buf_a), Some(buf_b)) =
                        (self.pixel_cache.get(ref_p), self.pixel_cache.get(&path))
                    {
                        let lookup_hash = |target: &Path| -> Option<[u8; 32]> {
                            self.state.groups.iter().find_map(|g| {
                                g.iter().find(|f| f.path == target).map(|f| f.content_hash)
                            })
                        };
                        let ch_a = lookup_hash(ref_p);
                        let ch_b = lookup_hash(&path);
                        let buf_a = Arc::clone(buf_a);
                        let buf_b = Arc::clone(buf_b);
                        self.pair_diff.ensure_requested(
                            ref_p,
                            &path,
                            ch_a,
                            ch_b,
                            &buf_a,
                            &buf_b,
                            &self.ctx,
                            self.egui_ctx.clone(),
                        );
                    }
                    (
                        self.pair_diff.summary_for(ref_p, &path),
                        self.pair_diff.is_pending(ref_p, &path),
                    )
                } else {
                    (None, false)
                };
                let hud_actions = crate::gui::gpu_tools::render_gpu_tools_hud(
                    ui,
                    available_rect,
                    &mut self.gpu_tools,
                    &mut self.compare,
                    &mut self.forensics,
                    &mut self.shadow_enhance,
                    pair_summary,
                    pair_pending,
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

                // Duplicate-group ROI Sharpness overlay (F4)
                if !self.state.view_mode
                    && self.sharpness.active
                    && let Some(placement) = self.last_image_placement
                {
                    self.sharpness.render_overlay(ui, available_rect, placement.rect, &path);
                }

                // Pixel Inspector / Eyedropper reticle & readout card
                let eyedropper_buf = self
                    .pdf_browser
                    .current_page_pixels(&path)
                    .or_else(|| self.pixel_cache.get(&path).cloned());
                if self.gpu_tools.eyedropper != crate::gui::gpu_tools::EyedropperMode::Off
                    && let Some(placement) = self.last_image_placement
                    && let Some(ref buf) = eyedropper_buf
                    && let Some((hex, status)) = crate::gui::gpu_tools::render_eyedropper_overlay(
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

                // Auto-pan to the active PDF search match when zoomed in, draw hidden-text reveal
                // overlays, and draw match highlights + zero-contrast floating callouts.
                if let Some(placement) = self.last_image_placement {
                    if let Some((u, v)) = self.pdf_browser.take_pending_pan_uv(&path) {
                        let q = placement.uv_to_quad(u, v);
                        self.group_views.entry(current_group_idx).or_default().pan_center =
                            egui::pos2(q.x.clamp(0.0, 1.0), q.y.clamp(0.0, 1.0));
                        ctx.request_repaint();
                    }
                    let page0_buf = self.pixel_cache.get(&path).map(Arc::as_ref);
                    self.pdf_browser.render_text_reveal_overlay(
                        ui,
                        available_rect,
                        placement,
                        &path,
                        page0_buf,
                    );
                    if self.pdf_browser.search_open {
                        self.pdf_browser.render_search_highlights(
                            ui,
                            available_rect,
                            placement,
                            &path,
                            page0_buf,
                        );
                    }
                }

                // PDF page browser, search, and hidden-text reveal bar (single-page & multi-page PDFs)
                // + mouse-wheel page turning on multi-page PDFs.
                if self.pdf_browser.is_active_pdf() {
                    let bottom_inset = if self.state.is_fullscreen { 32.0 } else { 12.0 };
                    let page0_buf = self.pixel_cache.get(&path).map(Arc::as_ref);
                    let pdf_bar_rect = self.pdf_browser.render_page_bar(
                        ui,
                        available_rect,
                        bottom_inset,
                        page0_buf,
                    );
                    if let Some(bar_rect) = pdf_bar_rect {
                        self.last_hud_rect = Some(match self.last_hud_rect {
                            Some(existing) => existing.union(bar_rect),
                            None => bar_rect,
                        });
                    }

                    if self.pdf_browser.is_multi_page() {
                        let modal_open = self.state.is_any_dialog_open()
                            || self.show_dir_picker
                            || self.show_move_input
                            || self.batch_rename.dialog_open
                            || self.batch_rename.bulk_tag.open
                            || self.move_buckets.dialog_open
                            || self.command_palette.open
                            || self.shortcuts_overlay.open
                            || self.pdf_browser.jump_input_active;

                        if !modal_open {
                            let pointer_pos = ctx.input(|i| i.pointer.hover_pos());
                            let over_hist = pointer_pos
                                .is_some_and(|p| hist_rect.is_some_and(|r| r.contains(p)));
                            let over_gpu_hud = pointer_pos
                                .is_some_and(|p| gpu_hud_rect.is_some_and(|r| r.contains(p)));
                            let in_canvas = pointer_pos.is_some_and(|p| available_rect.contains(p))
                                && !over_hist
                                && !over_gpu_hud;
                            if in_canvas {
                                let events = ctx.input(|i| i.events.clone());
                                if self.pdf_browser.handle_wheel_events(&events, Instant::now()) {
                                    ctx.request_repaint();
                                }
                            }
                        }
                    }
                }
            } else {
                self.last_hud_rect = None;
                ui.centered_and_justified(|ui| ui.label("No image selected"));
            }

            // Optional top-right Rename Tag Legend HUD (shown when prefixes are defined or files
            // are tagged and the Batch Rename dialog is closed).
            let legend_actions = crate::gui::batch_rename::render_tag_legend_hud(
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
}

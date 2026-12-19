use eframe::egui;

use super::GuiApp;

impl GuiApp {
    /// Jump to the next (`forward = true`) or previous (`forward = false`) sort-aware section
    /// in view / view-flatten mode (`Tab` / `Shift+Tab`).
    pub(in crate::gui) fn jump_section(&mut self, forward: bool) {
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
        let ctx = crate::gui::timeline::SectionJumpContext {
            sort_order,
            similar_distances: self.similar_filter.as_ref().map(|f| &f.distances),
            similar_anchor: self.similar_filter.as_ref().map(|f| f.anchor_path.as_path()),
        };

        if let Some(target) = crate::gui::timeline::find_section_jump(
            files,
            self.state.current_file_idx,
            forward,
            &ctx,
        ) {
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

    /// Toggle the Timeline / Date Scrubber bar (`7` key in view mode).
    pub(in crate::gui) fn toggle_timeline(&mut self) {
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

    pub(super) fn render_timeline_panel(&mut self, ui: &mut egui::Ui) {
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

        if let Some(target_idx) = crate::gui::timeline::render_timeline_scrubber(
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
}

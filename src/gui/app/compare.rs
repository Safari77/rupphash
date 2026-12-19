use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    time::Instant,
};

use super::GuiApp;
use crate::gui::image::GroupViewState;

impl GuiApp {
    /// Pin or unpin the currently selected image as Compare Reference `[A]` (`1` key).
    pub(in crate::gui) fn pin_compare_a_current(&mut self) {
        let Some(path) = self.state.get_current_image_path().cloned() else {
            return;
        };
        let name = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
        match self.compare.toggle_pin_a(&path) {
            crate::gui::compare::PinAction::Pinned => {
                self.last_preload_pos = None;
                self.set_status(format!("Pinned [A]: {name}  ([2] toggle A↔B)"), false);
            },
            crate::gui::compare::PinAction::Unpinned => {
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
    pub(in crate::gui) fn toggle_compare_ab(&mut self) {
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
    pub(in crate::gui) fn cycle_diff_mode(&mut self) {
        let current = self.state.get_current_image_path().cloned();
        let next = self.compare.cycle_mode(current.as_deref(), Instant::now());
        self.set_status(format!("Diff Mode: {}", next.full_name()), false);
    }
}

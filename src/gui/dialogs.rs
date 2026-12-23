use std::{cell::RefCell, fs, path::Path};

use eframe::egui;
use regex::RegexBuilder;

use super::{app::GuiApp, image::ViewMode};
use crate::{
    configs::GroupSortOrder,
    format_relative_time, format_timestamp,
    keybindings::{
        BindId, pressed_gui, pressed_gui_alt, pressed_gui_primary, pressed_shortcuts_overlay,
    },
    position::GeoDistanceFilter,
    scanner,
    search_index::{SearchCriterion, parse_search_query},
    state::InputIntent,
};

/// Handle keyboard input
pub(super) fn handle_input(
    app: &mut GuiApp,
    ctx: &egui::Context,
    intent: &RefCell<Option<InputIntent>>,
    force_panel_resize: &mut bool,
) {
    // Universal Quit shortcut (Ctrl+Q or Cmd+Q)
    if ctx.input(|i| pressed_gui(i, BindId::Quit)) {
        *intent.borrow_mut() = Some(InputIntent::Quit);
        return;
    }

    // Command Palette (Ctrl+K) and Shortcuts Overlay (F1 / ?)
    if !app.batch_rename.dialog_open
        && !app.batch_rename.bulk_tag.open
        && !app.move_buckets.dialog_open
        && !app.show_move_input
        && !app.show_dir_picker
        && !app.state.show_search
        && app.state.renaming.is_none()
        && !app.pdf_browser.wants_text_input()
    {
        if ctx.input(|i| pressed_gui(i, BindId::CommandPalette)) {
            app.shortcuts_overlay.close();
            app.command_palette.toggle();
            return;
        }
        if !app.command_palette.open && ctx.input(pressed_shortcuts_overlay) {
            app.shortcuts_overlay.toggle();
            return;
        }
    }

    // Input handling
    if ctx.input(|i| pressed_gui(i, BindId::Escape)) {
        if app.command_palette.open {
            app.command_palette.close();
            return;
        }
        if app.shortcuts_overlay.open {
            app.shortcuts_overlay.close();
            return;
        }
        if app.batch_rename.bulk_tag.open {
            app.batch_rename.bulk_tag.open = false;
            return;
        }
        if app.batch_rename.dialog_open {
            app.batch_rename.close_dialog();
            return;
        }
        if app.move_buckets.dialog_open {
            app.move_buckets.dialog_open = false;
            return;
        }
        if app.pdf_browser.jump_input_active {
            app.pdf_browser.jump_input_active = false;
            return;
        }
        if app.pdf_browser.search_open {
            app.pdf_browser.close_search();
            return;
        }
        if app.show_move_input {
            app.show_move_input = false;
            // Completion state is per-dialog-session; leaving it behind makes
            // the next Tab resume mid-cycle on a stale candidate list.
            app.move_completion_candidates.clear();
            app.move_completion_index = 0;
            return;
        }
        if app.show_dir_picker {
            app.show_dir_picker = false;
        } else if app.state.show_search {
            *intent.borrow_mut() = Some(InputIntent::CancelSearch);
        } else if app.state.show_confirmation
            || app.state.show_move_confirmation
            || app.state.show_delete_immediate_confirmation
            || app.state.show_ignore_group_confirmation
            || app.state.error_popup.is_some()
            || app.state.renaming.is_some()
            || app.state.show_sort_selection
        {
            *intent.borrow_mut() = Some(InputIntent::Cancel);
        } else if app.similar_filter.is_some() {
            app.exit_similar_filter();
        } else if app.search_filter.is_some() {
            app.clear_search_filter();
        } else if app.thumb_grid.enabled {
            app.thumb_grid.enabled = false;
            app.set_status("Thumbnail Grid: Off".to_string(), false);
        } else if app.sharpness.active {
            app.sharpness.deactivate();
            app.set_status("Sharpness ROI: Off".to_string(), false);
        } else if app.compare.has_active_state() {
            if let Some(msg) = app.compare.clear_on_escape() {
                app.set_status(msg.to_string(), false);
            }
        } else if app.forensics.is_active() {
            if let Some(msg) = app.forensics.clear_on_escape() {
                app.set_status(msg.to_string(), false);
            }
        } else if app.shadow_enhance.is_panel_visible() {
            if let Some(msg) = app.shadow_enhance.clear_on_escape() {
                app.set_status(msg.to_string(), false);
            }
        } else {
            *intent.borrow_mut() = Some(InputIntent::Quit);
        }
    }
    if app.pdf_browser.search_open {
        if ctx.input(|i| pressed_gui(i, BindId::PrevSearchResult)) {
            let _ = app.pdf_browser.step_match(false);
            return;
        }
        if ctx.input(|i| pressed_gui(i, BindId::NextSearchResult)) {
            let _ = app.pdf_browser.step_match(true);
            return;
        }
    }

    if app.command_palette.open
        || app.shortcuts_overlay.open
        || app.show_move_input
        || app.batch_rename.dialog_open
        || app.batch_rename.bulk_tag.open
        || app.move_buckets.dialog_open
        || app.pdf_browser.wants_text_input()
    {
        return;
    }

    // Directory picker navigation
    if app.show_dir_picker {
        if ctx.input(|i| i.key_pressed(egui::Key::ArrowUp)) && app.dir_picker_selection > 0 {
            app.dir_picker_selection = app.dir_picker_selection.saturating_sub(1);
            app.dir_picker_scroll_to_selection = true;
        }
        if ctx.input(|i| i.key_pressed(egui::Key::ArrowDown))
            && app.dir_picker_selection.saturating_add(1) < app.dir_list.len()
        {
            app.dir_picker_selection = app.dir_picker_selection.saturating_add(1);
            app.dir_picker_scroll_to_selection = true;
        }
        // PageUp - move up by 10 items
        if ctx.input(|i| i.key_pressed(egui::Key::PageUp)) {
            app.dir_picker_selection = app.dir_picker_selection.saturating_sub(10);
            app.dir_picker_scroll_to_selection = true;
        }
        // PageDown - move down by 10 items
        if ctx.input(|i| i.key_pressed(egui::Key::PageDown)) {
            let max_idx = app.dir_list.len().saturating_sub(1);
            app.dir_picker_selection = app.dir_picker_selection.saturating_add(10).min(max_idx);
            app.dir_picker_scroll_to_selection = true;
        }
        // Home - go to first item
        if ctx.input(|i| i.key_pressed(egui::Key::Home)) {
            app.dir_picker_selection = 0;
            app.dir_picker_scroll_to_selection = true;
        }
        // End - go to last item
        if ctx.input(|i| i.key_pressed(egui::Key::End)) {
            app.dir_picker_selection = app.dir_list.len().saturating_sub(1);
            app.dir_picker_scroll_to_selection = true;
        }
        if ctx.input(|i| i.key_pressed(egui::Key::Enter))
            && let Some(selected_dir) = app.dir_list.get(app.dir_picker_selection).cloned()
        {
            app.show_dir_picker = false;
            app.change_directory(selected_dir);
        }
    } else if !app.state.is_loading
        && app.state.renaming.is_none()
        && !app.state.show_sort_selection
        && !app.state.show_search
        && !app.state.show_confirmation
        && !app.state.show_move_confirmation
        && !app.state.show_delete_immediate_confirmation
        && !app.state.show_ignore_group_confirmation
        && app.state.error_popup.is_none()
    {
        // Calculate total directory count (parent + subdirs) for view mode navigation
        // In flatten mode or Find Similar filter mode, directories are hidden
        let show_dirs = app.state.view_mode
            && !app.state.view_mode_flatten
            && app.similar_filter.is_none()
            && app.search_filter.is_none();
        let has_parent = show_dirs && app.current_dir.as_ref().and_then(|c| c.parent()).is_some();
        let total_dirs =
            if show_dirs { usize::from(has_parent).saturating_add(app.subdirs.len()) } else { 0 };
        let has_files = app.state.groups.first().is_some_and(|g| !g.is_empty());

        // Handle Up/Left navigation
        if ctx.input(|i| pressed_gui(i, BindId::PrevItem)) {
            if app.state.view_mode && total_dirs > 0 {
                if let Some(dir_idx) = app.dir_selection_idx {
                    // Already in directory list, move up
                    if dir_idx > 0 {
                        app.dir_selection_idx = Some(dir_idx.saturating_sub(1));
                        app.dir_scroll_to_selection = true;
                    }
                    // At top of directory list, stay there
                } else if app.state.current_file_idx == 0 {
                    // At first file, move to directory list (last directory)
                    app.dir_selection_idx = Some(total_dirs.saturating_sub(1));
                    app.dir_scroll_to_selection = true;
                } else {
                    // Normal file navigation
                    *intent.borrow_mut() = Some(InputIntent::PrevItem);
                }
            } else {
                *intent.borrow_mut() = Some(InputIntent::PrevItem);
            }
        }

        if ctx.input(|i| pressed_gui(i, BindId::FindInMap))
            && !app.state.is_any_dialog_open()
            && !app.show_move_input
            && !app.show_dir_picker
        {
            *intent.borrow_mut() = Some(InputIntent::FindInMap);
        }

        // Handle Down/Right navigation
        if ctx.input(|i| pressed_gui(i, BindId::NextItem)) {
            if app.state.view_mode
                && let Some(dir_idx) = app.dir_selection_idx
            {
                let next_idx = dir_idx.saturating_add(1);
                if next_idx < total_dirs {
                    // Move down in directory list
                    app.dir_selection_idx = Some(next_idx);
                    app.dir_scroll_to_selection = true;
                } else if has_files {
                    // At bottom of directory list, move to first file
                    app.dir_selection_idx = None;
                    app.state.current_file_idx = 0;
                    app.state.selection_changed = true;
                }
                // If no files, stay at last directory
            } else {
                *intent.borrow_mut() = Some(InputIntent::NextItem);
            }
        }

        // Handle Enter to open selected directory (disabled in flatten mode) or exit Thumbnail Grid
        if ctx.input(|i| i.key_pressed(egui::Key::Enter))
            && app.thumb_grid.enabled
            && app.dir_selection_idx.is_none()
        {
            app.thumb_grid.enabled = false;
            app.set_status("Thumbnail Grid: Off".to_string(), false);
        } else if ctx.input(|i| i.key_pressed(egui::Key::Enter))
            && app.state.view_mode
            && !app.state.view_mode_flatten
            && let Some(dir_idx) = app.dir_selection_idx
        {
            let is_going_up = has_parent && dir_idx == 0;
            // Determine which directory to open
            let dir_to_open = if has_parent {
                if dir_idx == 0 {
                    // Parent directory
                    app.current_dir.as_ref().and_then(|c| c.parent()).map(|p| p.to_path_buf())
                } else {
                    // Subdirectory (index adjusted for parent)
                    app.subdirs.get(dir_idx.saturating_sub(1)).cloned()
                }
            } else {
                // No parent, subdirs start at index 0
                app.subdirs.get(dir_idx).cloned()
            };
            if let Some(dir) = dir_to_open {
                let old_dir = app.current_dir.clone();
                app.dir_selection_idx = None;
                app.change_directory(dir);

                // If we went up, find the folder we just left and select it
                if is_going_up
                    && let Some(old) = old_dir
                    && let Some(old_name) = old.file_name()
                    && let Some(pos) =
                        app.subdirs.iter().position(|d| d.file_name() == Some(old_name))
                {
                    let new_has_parent =
                        app.current_dir.as_ref().and_then(|c| c.parent()).is_some();
                    app.dir_selection_idx =
                        Some(if new_has_parent { pos.saturating_add(1) } else { pos });
                    app.dir_scroll_to_selection = true;
                    app.state.selection_changed = false; // Prevent auto-scroll to file 0
                }
            }
        }

        // PageDown - in view mode, handle directories too (disabled in flatten / Find Similar)
        if ctx.input(|i| pressed_gui(i, BindId::PageDown)) {
            if show_dirs {
                let has_parent = app.current_dir.as_ref().and_then(|c| c.parent()).is_some();
                let total_dirs = usize::from(has_parent).saturating_add(app.subdirs.len());
                let total_files = app.state.groups.first().map(|g| g.len()).unwrap_or(0);
                let page_size = 15usize;

                if let Some(dir_idx) = app.dir_selection_idx {
                    // Currently in directories
                    let new_idx = dir_idx.saturating_add(page_size);
                    if new_idx < total_dirs {
                        app.dir_selection_idx = Some(new_idx);
                        app.dir_scroll_to_selection = true;
                    } else if total_files > 0 {
                        // Jump to files
                        app.dir_selection_idx = None;
                        let file_offset = new_idx.saturating_sub(total_dirs);
                        app.state.current_file_idx = file_offset.min(total_files.saturating_sub(1));
                        app.state.selection_changed = true;
                    } else {
                        // No files, stay at last directory
                        app.dir_selection_idx = Some(total_dirs.saturating_sub(1));
                        app.dir_scroll_to_selection = true;
                    }
                } else {
                    // Currently in files, use normal behavior
                    *intent.borrow_mut() = Some(InputIntent::PageDown);
                }
            } else {
                *intent.borrow_mut() = Some(InputIntent::PageDown);
            }
        }
        if ctx.input(|i| pressed_gui(i, BindId::NextGroupByDist)) {
            *intent.borrow_mut() = Some(InputIntent::NextGroupByDist);
        }

        // PageUp - in view mode, handle directories too (disabled in flatten / Find Similar)
        if ctx.input(|i| pressed_gui(i, BindId::PageUp)) {
            if show_dirs {
                let has_parent = app.current_dir.as_ref().and_then(|c| c.parent()).is_some();
                let total_dirs = usize::from(has_parent).saturating_add(app.subdirs.len());
                let page_size = 15usize;

                if let Some(dir_idx) = app.dir_selection_idx {
                    // Currently in directories
                    app.dir_selection_idx = Some(dir_idx.saturating_sub(page_size));
                    app.dir_scroll_to_selection = true;
                } else if app.state.current_file_idx == 0 && total_dirs > 0 {
                    // At first file, jump to directories
                    app.dir_selection_idx = Some(total_dirs.saturating_sub(1));
                    app.dir_scroll_to_selection = true;
                } else if app.state.current_file_idx < page_size && total_dirs > 0 {
                    // Would go past first file, jump to directories
                    let remaining = page_size.saturating_sub(app.state.current_file_idx);
                    app.dir_selection_idx = Some(total_dirs.saturating_sub(remaining));
                    app.dir_scroll_to_selection = true;
                } else {
                    // Normal file navigation
                    *intent.borrow_mut() = Some(InputIntent::PageUp);
                }
            } else {
                *intent.borrow_mut() = Some(InputIntent::PageUp);
            }
        }
        if ctx.input(|i| pressed_gui(i, BindId::PrevGroupByDist)) {
            *intent.borrow_mut() = Some(InputIntent::PreviousGroupByDist);
        }

        // Home - in view mode, go to first directory (or first file if no dirs)
        // In flatten / Find Similar mode, just go to first file
        if ctx.input(|i| pressed_gui(i, BindId::Home)) {
            if show_dirs {
                let has_parent = app.current_dir.as_ref().and_then(|c| c.parent()).is_some();
                let total_dirs = usize::from(has_parent).saturating_add(app.subdirs.len());
                if total_dirs > 0 {
                    app.dir_selection_idx = Some(0);
                    app.dir_scroll_to_selection = true;
                } else {
                    *intent.borrow_mut() = Some(InputIntent::Home);
                }
            } else {
                *intent.borrow_mut() = Some(InputIntent::Home);
            }
        }

        // End - in view mode, go to last file (or last directory if no files)
        // In flatten / Find Similar mode, just go to last file
        if ctx.input(|i| pressed_gui(i, BindId::End)) {
            if show_dirs {
                let total_files = app.state.groups.first().map(|g| g.len()).unwrap_or(0);
                if total_files > 0 {
                    app.dir_selection_idx = None;
                    *intent.borrow_mut() = Some(InputIntent::End);
                } else {
                    let has_parent = app.current_dir.as_ref().and_then(|c| c.parent()).is_some();
                    let total_dirs = usize::from(has_parent).saturating_add(app.subdirs.len());
                    if total_dirs > 0 {
                        app.dir_selection_idx = Some(total_dirs.saturating_sub(1));
                        app.dir_scroll_to_selection = true;
                    }
                }
            } else {
                *intent.borrow_mut() = Some(InputIntent::End);
            }
        }
        if ctx.input(|i| pressed_gui(i, BindId::PrevGroup)) {
            *intent.borrow_mut() = Some(InputIntent::PrevGroup);
        } else if ctx.input(|i| pressed_gui(i, BindId::NextGroup)) {
            *intent.borrow_mut() = Some(InputIntent::NextGroup);
        }
        if ctx.input(|i| pressed_gui(i, BindId::ToggleMark)) {
            *intent.borrow_mut() = Some(InputIntent::ToggleMark);
        }
        if ctx.input(|i| pressed_gui(i, BindId::ExecuteDelete)) {
            *intent.borrow_mut() = Some(InputIntent::ExecuteDelete);
        }
        if ctx.input(|i| pressed_gui(i, BindId::ToggleRelativeTime)) {
            *intent.borrow_mut() = Some(InputIntent::ToggleRelativeTime);
        }
        if ctx.input(|i| pressed_gui(i, BindId::CycleViewMode)) {
            *intent.borrow_mut() = Some(InputIntent::CycleViewMode);
        }
        if ctx.input(|i| pressed_gui(i, BindId::CycleZoom)) {
            *intent.borrow_mut() = Some(InputIntent::CycleZoom);
        }
        if ctx.input(|i| pressed_gui(i, BindId::OpenBatchRename)) {
            *intent.borrow_mut() = Some(InputIntent::OpenBatchRename { force_all_tags: true });
        } else if ctx.input(|i| pressed_gui(i, BindId::Rename)) {
            if app.batch_rename.has_any_tags() || app.state.marked_for_deletion.len() >= 2 {
                *intent.borrow_mut() = Some(InputIntent::OpenBatchRename { force_all_tags: false });
            } else {
                *intent.borrow_mut() = Some(InputIntent::StartRename);
            }
        }
        // Alt+1..5: toggle rename category tags 1..5; Alt+0: clear tag on current file/stack
        if !app.state.is_any_dialog_open() && !app.show_move_input && !app.show_dir_picker {
            if ctx.input(|i| pressed_gui(i, BindId::CycleAltTagMode)) {
                *intent.borrow_mut() = Some(InputIntent::CycleAltTagMode);
            } else if ctx.input(|i| pressed_gui(i, BindId::OpenMoveBuckets)) {
                *intent.borrow_mut() = Some(InputIntent::OpenMoveBuckets);
            } else if ctx.input(|i| pressed_gui(i, BindId::ClearRenameTag)) {
                *intent.borrow_mut() = Some(InputIntent::ClearRenameTag);
            } else if ctx.input(|i| {
                i.modifiers.alt && !i.modifiers.ctrl && !i.modifiers.command && !i.modifiers.shift
            }) {
                let tag_key = ctx.input(|i| {
                    if i.key_pressed(egui::Key::Num1) {
                        Some(1)
                    } else if i.key_pressed(egui::Key::Num2) {
                        Some(2)
                    } else if i.key_pressed(egui::Key::Num3) {
                        Some(3)
                    } else if i.key_pressed(egui::Key::Num4) {
                        Some(4)
                    } else if i.key_pressed(egui::Key::Num5) {
                        Some(5)
                    } else {
                        None
                    }
                });
                if let Some(t) = tag_key {
                    *intent.borrow_mut() = Some(InputIntent::ToggleRenameTag(t));
                }
            }
        }
        if ctx.input(|i| pressed_gui(i, BindId::UndoLastBatchRename))
            && !app.state.is_any_dialog_open()
            && !app.show_move_input
            && !app.show_dir_picker
        {
            *intent.borrow_mut() = Some(InputIntent::UndoLastBatchRename);
        }
        if ctx.input(|i| pressed_gui(i, BindId::OpenBulkTag))
            && !app.state.is_any_dialog_open()
            && !app.show_move_input
            && !app.show_dir_picker
        {
            *intent.borrow_mut() = Some(InputIntent::OpenBulkTag);
        }
        if ctx.input(|i| pressed_gui(i, BindId::RefreshDirCache)) {
            *intent.borrow_mut() = Some(InputIntent::RefreshDirCache);
        }
        if ctx.input(|i| pressed_gui(i, BindId::ToggleZoomRelative)) {
            *intent.borrow_mut() = Some(InputIntent::ToggleZoomRelative);
        }
        if ctx.input(|i| pressed_gui(i, BindId::TogglePathVisibility)) {
            *intent.borrow_mut() = Some(InputIntent::TogglePathVisibility);
        }
        if ctx.input(|i| pressed_gui(i, BindId::DeleteImmediate)) {
            *intent.borrow_mut() = Some(InputIntent::DeleteImmediate);
        }
        if ctx.input(|i| pressed_gui(i, BindId::PinCompareA))
            && !app.state.is_any_dialog_open()
            && !app.show_move_input
            && !app.show_dir_picker
        {
            *intent.borrow_mut() = Some(InputIntent::PinCompareA);
        }
        if ctx.input(|i| pressed_gui(i, BindId::CycleDiffMode))
            && !app.state.is_any_dialog_open()
            && !app.show_move_input
            && !app.show_dir_picker
        {
            *intent.borrow_mut() = Some(InputIntent::CycleDiffMode);
        } else if ctx.input(|i| pressed_gui(i, BindId::ToggleCompareAB))
            && !app.state.is_any_dialog_open()
            && !app.show_move_input
            && !app.show_dir_picker
        {
            *intent.borrow_mut() = Some(InputIntent::ToggleCompareAB);
        }
        if ctx.input(|i| pressed_gui(i, BindId::ToggleLut))
            && !app.state.is_any_dialog_open()
            && !app.show_move_input
            && !app.show_dir_picker
        {
            *intent.borrow_mut() = Some(InputIntent::ToggleLut);
        }
        if ctx.input(|i| pressed_gui(i, BindId::CycleLut))
            && !app.state.is_any_dialog_open()
            && !app.show_move_input
            && !app.show_dir_picker
        {
            *intent.borrow_mut() = Some(InputIntent::CycleLut);
        }
        if ctx.input(|i| pressed_gui(i, BindId::CycleGpuInspection))
            && !app.state.is_any_dialog_open()
            && !app.show_move_input
            && !app.show_dir_picker
        {
            *intent.borrow_mut() = Some(InputIntent::CycleGpuInspection);
        }
        if ctx.input(|i| pressed_gui(i, BindId::CycleEyedropper))
            && !app.state.is_any_dialog_open()
            && !app.show_move_input
            && !app.show_dir_picker
        {
            *intent.borrow_mut() = Some(InputIntent::CycleEyedropper);
        }
        if ctx.input(|i| pressed_gui(i, BindId::CycleForensics))
            && !app.state.is_any_dialog_open()
            && !app.show_move_input
            && !app.show_dir_picker
        {
            *intent.borrow_mut() = Some(InputIntent::CycleForensics);
        }
        if app.state.view_mode
            && ctx.input(|i| pressed_gui(i, BindId::ToggleTimeline))
            && !app.state.is_any_dialog_open()
            && !app.show_move_input
            && !app.show_dir_picker
        {
            *intent.borrow_mut() = Some(InputIntent::ToggleTimeline);
        }
        if ctx.input(|i| pressed_gui(i, BindId::CycleShadowEnhance))
            && !app.state.is_any_dialog_open()
            && !app.show_move_input
            && !app.show_dir_picker
        {
            *intent.borrow_mut() = Some(InputIntent::CycleShadowEnhance);
        }
        if ctx.input(|i| pressed_gui(i, BindId::ToggleThumbGrid))
            && !app.state.is_any_dialog_open()
            && !app.show_move_input
            && !app.show_dir_picker
        {
            *intent.borrow_mut() = Some(InputIntent::ToggleThumbGrid);
        }
        if !app.state.view_mode
            && ctx.input(|i| pressed_gui(i, BindId::ToggleSharpness))
            && !app.state.is_any_dialog_open()
            && !app.show_move_input
            && !app.show_dir_picker
        {
            *intent.borrow_mut() = Some(InputIntent::ToggleSharpness);
        }
        if app.gpu_tools.inspection == super::gpu_tools::GpuInspectionMode::ZebrasExposure
            && !app.state.is_any_dialog_open()
            && !app.show_move_input
            && !app.show_dir_picker
        {
            if ctx.input(|i| pressed_gui_primary(i, BindId::AdjustExposure)) {
                *intent.borrow_mut() =
                    Some(InputIntent::AdjustExposure(-super::gpu_tools::EXPOSURE_EV_STEP));
            } else if ctx.input(|i| pressed_gui_alt(i, BindId::AdjustExposure)) {
                *intent.borrow_mut() =
                    Some(InputIntent::AdjustExposure(super::gpu_tools::EXPOSURE_EV_STEP));
            } else if ctx.input(|i| pressed_gui(i, BindId::ResetExposure)) {
                *intent.borrow_mut() = Some(InputIntent::ResetExposure);
            }
        }
        // Q key: Ignore files (duplicate mode only)
        if !app.state.view_mode
            && !app.state.is_any_dialog_open()
            && !app.show_move_input
            && !app.show_dir_picker
        {
            if ctx.input(|i| pressed_gui(i, BindId::IgnoreGroup)) {
                *intent.borrow_mut() = Some(InputIntent::IgnoreGroup);
            } else if ctx.input(|i| pressed_gui(i, BindId::IgnoreCurrent)) {
                *intent.borrow_mut() = Some(InputIntent::IgnoreCurrent);
            }
        }
        // Intercept MoveMarked intent (M) or edit target (Shift+M)
        if ctx
            .input(|i| pressed_gui(i, BindId::MoveMarked) || pressed_gui(i, BindId::MoveMarkedEdit))
        {
            let force_edit = ctx.input(|i| pressed_gui(i, BindId::MoveMarkedEdit));
            if !force_edit
                && app.alt_tag_mode == crate::gui::alt_modes::AltTagMode::Move
                && app.move_buckets.has_any_tags()
            {
                app.move_buckets.dialog_open = true;
            } else {
                open_or_trigger_move(app, force_edit, intent);
            }
        }
        if ctx.input(|i| pressed_gui(i, BindId::ToggleSlideshow)) {
            *intent.borrow_mut() = Some(InputIntent::ToggleSlideshow);
        }
        if ctx.input(|i| pressed_gui(i, BindId::ToggleFullscreen)) {
            *intent.borrow_mut() = Some(InputIntent::ToggleFullscreen);
        }
        if ctx.input(|i| pressed_gui(i, BindId::RotateCW)) {
            *intent.borrow_mut() = Some(InputIntent::RotateCW);
        }
        if ctx.input(|i| pressed_gui(i, BindId::FlipHorizontal)) {
            *intent.borrow_mut() = Some(InputIntent::FlipHorizontal);
        }
        if ctx.input(|i| pressed_gui(i, BindId::FlipVertical)) {
            *intent.borrow_mut() = Some(InputIntent::FlipVertical);
        }
        if ctx.input(|i| pressed_gui(i, BindId::ResetTransform)) {
            *intent.borrow_mut() = Some(InputIntent::ResetTransform);
        }
        if ctx.input(|i| pressed_gui(i, BindId::ToggleHistogram)) {
            toggle_histogram_mode(app);
        }
        if ctx.input(|i| pressed_gui(i, BindId::ToggleExif)) {
            app.show_exif = !app.show_exif;
        }
        if ctx.input(|i| pressed_gui(i, BindId::ToggleGpsMap))
            && !app.state.show_confirmation
            && !app.state.show_move_confirmation
            && !app.state.show_delete_immediate_confirmation
            && !app.state.show_ignore_group_confirmation
        {
            cycle_gps_map_panel(app);
        }
        if ctx.input(|i| pressed_gui(i, BindId::ToggleSunTimeSource)) {
            toggle_sun_time_source(app);
        }

        // View Mode Only: Find Similar to current image (J toggles, Shift+J re-pivots)
        if app.state.view_mode {
            if ctx.input(|i| pressed_gui(i, BindId::RepivotFindSimilar)) {
                *intent.borrow_mut() = Some(InputIntent::RepivotFindSimilar);
            } else if ctx.input(|i| pressed_gui(i, BindId::ToggleFindSimilar)) {
                *intent.borrow_mut() = Some(InputIntent::ToggleFindSimilar);
            }
        }

        // View Mode Only: RAW + companion stacking (K toggles, Shift+K flips active member)
        if app.state.view_mode {
            if ctx.input(|i| pressed_gui(i, BindId::CycleStackMember)) {
                *intent.borrow_mut() = Some(InputIntent::CycleStackMember);
            } else if ctx.input(|i| pressed_gui(i, BindId::ToggleRawStacking)) {
                *intent.borrow_mut() = Some(InputIntent::ToggleRawStacking);
            }
        }

        // View Mode Only (directory navigation disabled in flatten mode)
        if app.state.view_mode && !app.state.view_mode_flatten {
            if ctx.input(|i| pressed_gui(i, BindId::OpenDirPicker)) {
                app.open_dir_picker();
            }
            if ctx.input(|i| pressed_gui(i, BindId::GoUpDirectory)) {
                navigate_up_directory(app);
            }
        }

        // Sort selection is available in both view mode and duplicate finder mode
        if ctx.input(|i| pressed_gui(i, BindId::ShowSortSelection)) {
            *intent.borrow_mut() = Some(InputIntent::ShowSortSelection);
        }

        // Use InputState::content_rect (always populated) instead of
        // viewport().inner_rect (None on Wayland — egui issue #5215).
        let window_width = ctx.input(|i| i.content_rect().width());
        let window_width = if window_width > 100.0 { window_width } else { 1000.0 };
        let delta = window_width * 0.02;

        // V to Shrink panel
        if ctx.input(|i| pressed_gui(i, BindId::ShrinkPanel)) {
            resize_panel_by(app, -delta, window_width, force_panel_resize);
        }
        // B to Expand
        if ctx.input(|i| pressed_gui(i, BindId::ExpandPanel)) {
            resize_panel_by(app, delta, window_width, force_panel_resize);
        }
        // Search
        if ctx.input(|i| pressed_gui(i, BindId::StartSearch)) {
            *intent.borrow_mut() = Some(InputIntent::StartSearch);
            app.search_input.clear();
            app.search_focus_requested = false;
        }
        let pdf_search_key = ctx.input(|i| {
            pressed_gui(i, BindId::PdfSearch)
                || (!i.modifiers.ctrl
                    && !i.modifiers.command
                    && !i.modifiers.alt
                    && i.events.iter().any(|e| matches!(e, egui::Event::Text(t) if t == "/")))
        });
        if pdf_search_key && app.pdf_browser.is_active_pdf() {
            let _ = app.pdf_browser.open_search(app.egui_ctx.clone());
        }
        if ctx.input(|i| pressed_gui(i, BindId::PrevSearchResult)) {
            *intent.borrow_mut() = Some(InputIntent::PrevSearchResult);
        } else if ctx.input(|i| pressed_gui(i, BindId::NextSearchResult)) {
            *intent.borrow_mut() = Some(InputIntent::NextSearchResult);
        }
    }
}

fn open_or_trigger_move(app: &mut GuiApp, force_edit: bool, intent: &RefCell<Option<InputIntent>>) {
    let has_marked = !app.state.marked_for_deletion.is_empty();
    let has_current = app.state.get_current_image_path().is_some();

    if !has_marked && !has_current {
        app.state.status_message =
            Some(("No files marked and no file selected.".to_string(), true));
        app.state.status_set_time = Some(std::time::Instant::now());
        return;
    }

    if app.state.move_target.is_some() && !force_edit {
        *intent.borrow_mut() = Some(InputIntent::MoveMarked);
    } else {
        app.show_move_input = true;
        app.move_focus_requested = false;
        if let Some(ref current) = app.state.move_target {
            app.move_input = current.to_string_lossy().to_string();
        } else {
            app.move_input.clear();
        }
    }
}

fn toggle_histogram_mode(app: &mut GuiApp) {
    app.histogram_mode = app.histogram_mode.wrapping_add(1) % 3;
    app.histogram_enabled.store(app.histogram_mode > 0, std::sync::atomic::Ordering::Relaxed);
}

fn cycle_gps_map_panel(app: &mut GuiApp) {
    if !app.gps_map.visible {
        app.gps_map.visible = true;
        app.gps_map.show_path_lines = false;
        app.gps_map.last_pos = None;
        app.gps_map.move_text = None;

        if app.gps_map.selected_location.is_none()
            && let Some((name, point)) = app.ctx.locations.iter().next()
        {
            app.gps_map.selected_location = Some((name.clone(), *point));
        }

        let current_file_data = app
            .state
            .groups
            .get(app.state.current_group_idx)
            .and_then(|g| g.get(app.state.current_file_idx))
            .map(|f| (f.path.clone(), f.content_hash, f.gps_pos, f.unique_file_id));

        if let Some((path, content_hash, gps_pos, unique_file_id)) = current_file_data {
            if let Some(pos) = gps_pos {
                app.gps_map.set_initial_center(pos.y(), pos.x());
            } else if let Some((lat, lon)) =
                app.get_gps_coords(&path, &content_hash, Some(unique_file_id))
            {
                app.gps_map.set_initial_center(lat, lon);
            } else if let Some(first_marker) = app.gps_map.markers.first() {
                app.gps_map.set_initial_center(first_marker.lat, first_marker.lon);
            }
        } else if let Some(first_marker) = app.gps_map.markers.first() {
            app.gps_map.set_initial_center(first_marker.lat, first_marker.lon);
        }
        let count = app.gps_map.markers.len();
        app.set_status(format!("GPS Map enabled. {} markers.", count), false);
    } else if !app.gps_map.show_path_lines {
        app.gps_map.show_path_lines = true;
        let dist = app.gps_map.optimize_path();
        let dist_str = crate::gui::gps_map::format_distance(dist);
        app.set_status(format!("GPS Map: Path lines enabled. Total distance: {}", dist_str), false);
        app.state.selection_changed = true;
    } else {
        app.gps_map.visible = false;
        app.gps_map.show_path_lines = false;
        app.set_status("GPS Map disabled.".to_string(), false);
    }
}

fn toggle_sun_time_source(app: &mut GuiApp) {
    app.state.use_gps_utc = !app.state.use_gps_utc;
    app.cached_exif = None;
    app.exif_search_cache.clear();
    let mode = if app.state.use_gps_utc { "GPS (UTC)" } else { "EXIF (Local)" };
    app.state.status_message = Some((format!("Sun Position Time: {}", mode), false));
    app.state.status_set_time = Some(std::time::Instant::now());

    if app.state.use_gps_utc
        && let Some(path) = app.state.get_current_image_path()
        && !crate::scanner::has_gps_time(path)
    {
        app.state.status_message =
            Some(("Sun Position: GPS Time missing, falling back to Local time.".to_string(), true));
        app.state.status_set_time = Some(std::time::Instant::now());
    }
}

fn navigate_up_directory(app: &mut GuiApp) {
    let old_dir = app.current_dir.clone();
    app.go_up_directory();

    if let Some(old) = old_dir
        && let Some(old_name) = old.file_name()
        && let Some(pos) = app.subdirs.iter().position(|d| d.file_name() == Some(old_name))
    {
        let new_has_parent = app.current_dir.as_ref().and_then(|c| c.parent()).is_some();
        app.dir_selection_idx = Some(if new_has_parent { pos.saturating_add(1) } else { pos });
        app.dir_scroll_to_selection = true;
        app.state.selection_changed = false;
    }
}

fn resize_panel_by(app: &mut GuiApp, delta: f32, window_width: f32, force_panel_resize: &mut bool) {
    let old = app.panel_width;
    app.panel_width = (app.panel_width + delta).clamp(160.0, window_width * 0.8);
    eprintln!(
        "[PANEL-DBG] panel resize: window_width={:.1}, delta={:.1}, panel_width {:.1} -> {:.1}",
        window_width, delta, old, app.panel_width
    );
    *force_panel_resize = true;
}

fn dispatch_palette_action(
    app: &mut GuiApp,
    ctx: &egui::Context,
    id: BindId,
    intent: &RefCell<Option<InputIntent>>,
    force_panel_resize: &mut bool,
) {
    let window_width = ctx.input(|i| i.content_rect().width());
    let window_width = if window_width > 100.0 { window_width } else { 1000.0 };
    let delta = window_width * 0.02;

    match id {
        BindId::NextGroupByDist => *intent.borrow_mut() = Some(InputIntent::NextGroupByDist),
        BindId::PrevGroupByDist => *intent.borrow_mut() = Some(InputIntent::PreviousGroupByDist),
        BindId::Home => *intent.borrow_mut() = Some(InputIntent::Home),
        BindId::End => *intent.borrow_mut() = Some(InputIntent::End),
        BindId::NextGroup => *intent.borrow_mut() = Some(InputIntent::NextGroup),
        BindId::PrevGroup => *intent.borrow_mut() = Some(InputIntent::PrevGroup),
        BindId::ToggleMark => *intent.borrow_mut() = Some(InputIntent::ToggleMark),
        BindId::ExecuteDelete => *intent.borrow_mut() = Some(InputIntent::ExecuteDelete),
        BindId::MoveMarked => open_or_trigger_move(app, false, intent),
        BindId::MoveMarkedEdit => open_or_trigger_move(app, true, intent),
        BindId::DeleteImmediate => *intent.borrow_mut() = Some(InputIntent::DeleteImmediate),
        BindId::ClearRenameTag => *intent.borrow_mut() = Some(InputIntent::ClearRenameTag),
        BindId::CycleAltTagMode => *intent.borrow_mut() = Some(InputIntent::CycleAltTagMode),
        BindId::OpenMoveBuckets => *intent.borrow_mut() = Some(InputIntent::OpenMoveBuckets),
        BindId::OpenBulkTag => *intent.borrow_mut() = Some(InputIntent::OpenBulkTag),
        BindId::UndoLastBatchRename => {
            *intent.borrow_mut() = Some(InputIntent::UndoLastBatchRename);
        },
        BindId::Rename => {
            if app.batch_rename.has_any_tags() || app.state.marked_for_deletion.len() >= 2 {
                *intent.borrow_mut() = Some(InputIntent::OpenBatchRename { force_all_tags: false });
            } else {
                *intent.borrow_mut() = Some(InputIntent::StartRename);
            }
        },
        BindId::OpenBatchRename => {
            *intent.borrow_mut() = Some(InputIntent::OpenBatchRename { force_all_tags: true });
        },
        BindId::RefreshDirCache => *intent.borrow_mut() = Some(InputIntent::RefreshDirCache),
        BindId::StartSearch => {
            *intent.borrow_mut() = Some(InputIntent::StartSearch);
            app.search_input.clear();
            app.search_focus_requested = false;
        },
        BindId::NextSearchResult => *intent.borrow_mut() = Some(InputIntent::NextSearchResult),
        BindId::PrevSearchResult => *intent.borrow_mut() = Some(InputIntent::PrevSearchResult),
        BindId::PdfSearch => {
            if !app.pdf_browser.open_search(app.egui_ctx.clone()) {
                app.set_status(
                    "PDF search is only available when viewing a PDF.".to_string(),
                    true,
                );
            }
        },
        BindId::FindInMap => *intent.borrow_mut() = Some(InputIntent::FindInMap),
        BindId::CycleViewMode => *intent.borrow_mut() = Some(InputIntent::CycleViewMode),
        BindId::CycleZoom => *intent.borrow_mut() = Some(InputIntent::CycleZoom),
        BindId::ToggleZoomRelative => *intent.borrow_mut() = Some(InputIntent::ToggleZoomRelative),
        BindId::RotateCW => *intent.borrow_mut() = Some(InputIntent::RotateCW),
        BindId::FlipHorizontal => *intent.borrow_mut() = Some(InputIntent::FlipHorizontal),
        BindId::FlipVertical => *intent.borrow_mut() = Some(InputIntent::FlipVertical),
        BindId::ResetTransform => *intent.borrow_mut() = Some(InputIntent::ResetTransform),
        BindId::ToggleFullscreen => *intent.borrow_mut() = Some(InputIntent::ToggleFullscreen),
        BindId::ToggleSlideshow => *intent.borrow_mut() = Some(InputIntent::ToggleSlideshow),
        BindId::PinCompareA => *intent.borrow_mut() = Some(InputIntent::PinCompareA),
        BindId::ToggleCompareAB => *intent.borrow_mut() = Some(InputIntent::ToggleCompareAB),
        BindId::CycleDiffMode => *intent.borrow_mut() = Some(InputIntent::CycleDiffMode),
        BindId::ToggleLut => *intent.borrow_mut() = Some(InputIntent::ToggleLut),
        BindId::CycleLut => *intent.borrow_mut() = Some(InputIntent::CycleLut),
        BindId::CycleEyedropper => *intent.borrow_mut() = Some(InputIntent::CycleEyedropper),
        BindId::CycleForensics => *intent.borrow_mut() = Some(InputIntent::CycleForensics),
        BindId::CycleShadowEnhance => *intent.borrow_mut() = Some(InputIntent::CycleShadowEnhance),
        BindId::ToggleThumbGrid => *intent.borrow_mut() = Some(InputIntent::ToggleThumbGrid),
        BindId::CycleGpuInspection => *intent.borrow_mut() = Some(InputIntent::CycleGpuInspection),
        BindId::ResetExposure => *intent.borrow_mut() = Some(InputIntent::ResetExposure),
        BindId::ToggleHistogram => toggle_histogram_mode(app),
        BindId::ToggleExif => app.show_exif = !app.show_exif,
        BindId::ToggleGpsMap => cycle_gps_map_panel(app),
        BindId::ToggleSunTimeSource => toggle_sun_time_source(app),
        BindId::ToggleRelativeTime => *intent.borrow_mut() = Some(InputIntent::ToggleRelativeTime),
        BindId::TogglePathVisibility => {
            *intent.borrow_mut() = Some(InputIntent::TogglePathVisibility);
        },
        BindId::ShowSortSelection => *intent.borrow_mut() = Some(InputIntent::ShowSortSelection),
        BindId::ShrinkPanel => resize_panel_by(app, -delta, window_width, force_panel_resize),
        BindId::ExpandPanel => resize_panel_by(app, delta, window_width, force_panel_resize),
        BindId::OpenDirPicker => app.open_dir_picker(),
        BindId::GoUpDirectory => navigate_up_directory(app),
        BindId::ToggleFindSimilar => *intent.borrow_mut() = Some(InputIntent::ToggleFindSimilar),
        BindId::RepivotFindSimilar => *intent.borrow_mut() = Some(InputIntent::RepivotFindSimilar),
        BindId::ToggleRawStacking => *intent.borrow_mut() = Some(InputIntent::ToggleRawStacking),
        BindId::CycleStackMember => *intent.borrow_mut() = Some(InputIntent::CycleStackMember),
        BindId::ToggleTimeline => *intent.borrow_mut() = Some(InputIntent::ToggleTimeline),
        BindId::IgnoreCurrent => *intent.borrow_mut() = Some(InputIntent::IgnoreCurrent),
        BindId::IgnoreGroup => *intent.borrow_mut() = Some(InputIntent::IgnoreGroup),
        BindId::ToggleSharpness => *intent.borrow_mut() = Some(InputIntent::ToggleSharpness),
        BindId::ShortcutsOverlay => app.shortcuts_overlay.toggle(),
        BindId::Quit => *intent.borrow_mut() = Some(InputIntent::Quit),
        BindId::PrevItem
        | BindId::NextItem
        | BindId::PageUp
        | BindId::PageDown
        | BindId::RenameTagRange
        | BindId::ContextMenu
        | BindId::PeekCompareA
        | BindId::AdjustExposure
        | BindId::PanImage
        | BindId::CommandPalette
        | BindId::Escape => {},
    }
}

/// Handle dialogs and apply intents
pub(super) fn handle_dialogs(
    app: &mut GuiApp,
    ctx: &egui::Context,
    force_panel_resize: &mut bool,
    intent: &RefCell<Option<InputIntent>>,
) {
    if let Some(chosen) = super::palette::render_command_palette(
        ctx,
        &mut app.command_palette,
        app.state.view_mode,
        app.state.view_mode_flatten,
    ) {
        dispatch_palette_action(app, ctx, chosen, intent, force_panel_resize);
    }
    super::palette::render_shortcuts_overlay(ctx, &mut app.shortcuts_overlay, app.state.view_mode);
    let rebuild_view_index = |app: &mut GuiApp| {
        if app.state.view_mode
            && let Some(group) = app.state.groups.first()
        {
            app.file_index =
                group.iter().enumerate().map(|(idx, f)| (f.unique_file_id, idx)).collect();
        }
        app.last_preload_pos = None;
        app.cache_dirty = true;
    };

    let handle_removal_intent = |app: &mut GuiApp, removal_intent: InputIntent| {
        if matches!(removal_intent, InputIntent::ConfirmDeleteImmediate)
            && app
                .state
                .get_current_image_path()
                .is_some_and(|p| app.stack_state.stack_for_path(p).is_some())
        {
            app.perform_stack_delete_immediate();
            rebuild_view_index(app);
            return;
        }
        if matches!(removal_intent, InputIntent::ConfirmMoveMarked)
            && app.state.marked_for_deletion.is_empty()
            && app
                .state
                .get_current_image_path()
                .is_some_and(|p| app.stack_state.stack_for_path(p).is_some())
        {
            app.perform_stack_move_current();
            rebuild_view_index(app);
            return;
        }

        let track_removals = app.similar_filter.is_some() || app.stack_state.enabled;
        let before_active: Option<std::collections::HashSet<std::path::PathBuf>> = track_removals
            .then(|| {
                app.state
                    .groups
                    .first()
                    .map(|g| g.iter().map(|f| f.path.clone()).collect())
                    .unwrap_or_default()
            });
        let marked_before: Option<std::collections::HashSet<std::path::PathBuf>> =
            track_removals.then(|| app.state.marked_for_deletion.clone());

        let is_move = matches!(removal_intent, InputIntent::ConfirmMoveMarked);
        let mut move_file_snapshot: std::collections::HashMap<
            std::path::PathBuf,
            (usize, crate::FileMetadata),
        > = std::collections::HashMap::new();
        let mut move_group_snapshot: Vec<(
            usize,
            Vec<crate::FileMetadata>,
            Option<crate::GroupInfo>,
        )> = Vec::new();
        if is_move {
            let candidates: std::collections::HashSet<std::path::PathBuf> =
                if app.state.marked_for_deletion.is_empty() {
                    app.state.get_current_image_path().cloned().into_iter().collect()
                } else {
                    app.state.marked_for_deletion.clone()
                };
            for (g_idx, group) in app.state.groups.iter().enumerate() {
                let mut touched = false;
                for f in group {
                    if candidates.contains(&f.path) {
                        move_file_snapshot.insert(f.path.clone(), (g_idx, f.clone()));
                        touched = true;
                    }
                }
                if touched && !app.state.view_mode {
                    move_group_snapshot.push((
                        g_idx,
                        group.clone(),
                        app.state.group_infos.get(g_idx).copied(),
                    ));
                }
            }
        }

        app.state.handle_input(removal_intent);

        if is_move && !app.state.last_moved_ok.is_empty() {
            let pairs = std::mem::take(&mut app.state.last_moved_ok);
            app.record_move_undo(pairs, &move_file_snapshot, move_group_snapshot);
        }

        if let Some(prev) = before_active {
            let after: std::collections::HashSet<&std::path::Path> = app
                .state
                .groups
                .first()
                .map(|g| g.iter().map(|f| f.path.as_path()).collect())
                .unwrap_or_default();
            let mut removed: std::collections::HashSet<std::path::PathBuf> =
                prev.into_iter().filter(|p| !after.contains(p.as_path())).collect();
            // Also include companion paths that were in marked_for_deletion and successfully removed
            if let Some(prev_marked) = marked_before {
                for p in prev_marked {
                    if !app.state.marked_for_deletion.contains(&p) {
                        removed.insert(p);
                    }
                }
            }
            app.sync_stack_after_removals(&removed);
        }
        // Keep rename category tags pruned of any deleted or moved files in all modes.
        if app.batch_rename.has_any_tags() {
            let live_paths: std::collections::HashSet<&std::path::Path> = if app.stack_state.enabled
            {
                app.stack_state.full_files.iter().map(|f| f.path.as_path()).collect()
            } else {
                app.state.groups.iter().flat_map(|g| g.iter().map(|f| f.path.as_path())).collect()
            };
            app.batch_rename.tags.retain(|p, _| live_paths.contains(p.as_path()));
        }
        rebuild_view_index(app);
    };

    let pending = intent.borrow().clone();
    if let Some(i) = pending {
        let requires_cache_rebuild = matches!(
            i,
            InputIntent::DeleteImmediate
                | InputIntent::ConfirmDelete
                | InputIntent::ConfirmDeleteImmediate
                | InputIntent::ConfirmMoveMarked
                | InputIntent::ChangeSortOrder(_)
                | InputIntent::ChangeGroupSort { .. }
                | InputIntent::SubmitRename(_)
                | InputIntent::RefreshDirCache
        );

        if requires_cache_rebuild {
            app.cache_dirty = true;
        }

        match i {
            InputIntent::CycleViewMode => {
                app.update_view_state(|v| {
                    v.mode = match v.mode {
                        ViewMode::FitWindow => ViewMode::FitWidth,
                        ViewMode::FitWidth => ViewMode::FitHeight,
                        _ => ViewMode::FitWindow,
                    };
                });
            },
            InputIntent::CycleZoom => {
                app.update_view_state(|v| {
                    v.mode = match v.mode {
                        ViewMode::FitWindow => ViewMode::ManualZoom(1.0), // 1:1 native pixels
                        ViewMode::ManualZoom(z) if (z - 1.0).abs() < 0.1 => {
                            ViewMode::ManualZoom(2.0)
                        },
                        ViewMode::ManualZoom(z) if (z - 2.0).abs() < 0.1 => {
                            ViewMode::ManualZoom(4.0)
                        },
                        ViewMode::ManualZoom(z) if (z - 4.0).abs() < 0.1 => {
                            ViewMode::ManualZoom(8.0)
                        },
                        ViewMode::ManualZoom(_) => ViewMode::FitWindow,
                        _ => ViewMode::ManualZoom(1.0),
                    };
                });
            },
            InputIntent::StartRename => {
                if let Some(path) = app.state.get_current_image_path() {
                    if app.stack_state.stack_for_path(path).is_some() {
                        app.rename_input =
                            path.file_stem().unwrap_or_default().to_string_lossy().to_string();
                    } else {
                        app.rename_input =
                            path.file_name().unwrap_or_default().to_string_lossy().to_string();
                    }
                    app.completion_candidates.clear();
                    app.completion_index = 0;
                    app.rename_focus_requested = false;
                    app.state.handle_input(i);
                }
            },
            InputIntent::FindInMap => {
                if let Some(group) = app.state.groups.get(app.state.current_group_idx) {
                    let positions: Vec<_> = group
                        .iter()
                        .filter_map(|f| app.gps_map.get_marker_by_path(&f.path))
                        .map(|m| m.position())
                        .collect();

                    if !positions.is_empty() {
                        app.gps_map.visible = true;
                        app.gps_map.fit_positions(&positions);
                        app.set_status(
                            format!("Map fitted to {} group markers", positions.len()),
                            false,
                        );
                    } else {
                        app.set_status("No GPS markers found in current group".to_string(), true);
                    }
                }
            },
            InputIntent::IgnoreCurrent => {
                // Q key in duplicate finder mode:
                // If files are marked → ignore all marked files
                // If nothing marked → ignore just the current file
                //
                // Groups are pre-registered with UUIDs on scan completion,
                // so we just flip the `ignored` flag to true.
                if !app.state.view_mode {
                    let has_marked = !app.state.marked_for_deletion.is_empty();

                    // Collect content_hashes to ignore
                    let mut hashes_to_ignore: Vec<[u8; 32]> = Vec::new();

                    if has_marked {
                        let marked_set: std::collections::HashSet<_> =
                            app.state.marked_for_deletion.iter().cloned().collect();
                        for group in &app.state.groups {
                            for f in group {
                                if marked_set.contains(&f.path) && f.content_hash != [0u8; 32] {
                                    hashes_to_ignore.push(f.content_hash);
                                }
                            }
                        }
                    } else if let Some(group) = app.state.groups.get(app.state.current_group_idx)
                        && let Some(file) = group.get(app.state.current_file_idx)
                        && file.content_hash != [0u8; 32]
                    {
                        hashes_to_ignore.push(file.content_hash);
                    }

                    if hashes_to_ignore.is_empty() {
                        app.set_status(
                            "Cannot ignore: no files with content hash".to_string(),
                            true,
                        );
                    } else {
                        match app.ctx.set_files_ignored(&hashes_to_ignore) {
                            Ok(count) => {
                                for ch in &hashes_to_ignore {
                                    let uuid_str = app
                                        .ctx
                                        .get_group_uuid(ch)
                                        .map(|u| crate::db::AppContext::format_uuid(&u))
                                        .unwrap_or_else(|| "unknown".to_string());
                                    eprintln!(
                                        "[DEBUG-IGNORE] Set ignored=true: blake3={} uuid={}",
                                        hex::encode(ch),
                                        uuid_str,
                                    );
                                }

                                // Remove ignored files from groups
                                let ignored_set: std::collections::HashSet<[u8; 32]> =
                                    hashes_to_ignore.iter().cloned().collect();
                                for group in app.state.groups.iter_mut() {
                                    group.retain(|f| !ignored_set.contains(&f.content_hash));
                                }
                                // Remove groups with < 2 members
                                let mut kept_groups = Vec::with_capacity(app.state.groups.len());
                                let mut kept_infos =
                                    Vec::with_capacity(app.state.group_infos.len());
                                let mut info_iter = app.state.group_infos.drain(..);
                                for group in app.state.groups.drain(..) {
                                    let info = info_iter.next();
                                    if group.len() >= 2 {
                                        kept_groups.push(group);
                                        if let Some(i) = info {
                                            kept_infos.push(i);
                                        }
                                    }
                                }
                                drop(info_iter);
                                app.state.groups = kept_groups;
                                app.state.group_infos = kept_infos;
                                // Clamp indices
                                if app.state.groups.is_empty() {
                                    app.state.current_group_idx = 0;
                                    app.state.current_file_idx = 0;
                                } else {
                                    if app.state.current_group_idx >= app.state.groups.len() {
                                        app.state.current_group_idx =
                                            app.state.groups.len().saturating_sub(1);
                                    }
                                    let glen = app
                                        .state
                                        .groups
                                        .get(app.state.current_group_idx)
                                        .map_or(0, Vec::len);
                                    if app.state.current_file_idx >= glen {
                                        app.state.current_file_idx = glen.saturating_sub(1);
                                    }
                                }
                                app.state.marked_for_deletion.clear();
                                app.state.selection_changed = true;
                                app.last_preload_pos = None;
                                app.cache_dirty = true;
                                app.state.last_file_count =
                                    app.state.groups.iter().map(|g| g.len()).sum();
                                app.set_status(format!("Ignored {} files", count), false);
                            },
                            Err(e) => {
                                app.set_status(format!("Ignore failed: {}", e), true);
                            },
                        }
                    }
                }
            },
            InputIntent::NextGroup => {
                if app.state.view_mode {
                    app.jump_section(true);
                } else {
                    app.state.handle_input(i);
                }
            },
            InputIntent::PrevGroup => {
                if app.state.view_mode {
                    app.jump_section(false);
                } else {
                    app.state.handle_input(i);
                }
            },
            InputIntent::ToggleTimeline => {
                app.toggle_timeline();
            },
            InputIntent::ToggleMark => {
                app.toggle_mark_current();
            },
            InputIntent::ToggleFindSimilar => {
                if app.similar_filter.is_some() {
                    app.exit_similar_filter();
                } else {
                    app.enter_similar_filter();
                }
            },
            InputIntent::RepivotFindSimilar => {
                app.repivot_similar_filter();
            },
            InputIntent::ToggleRawStacking => {
                app.toggle_raw_stacking();
            },
            InputIntent::CycleStackMember => {
                app.cycle_current_stack_member();
            },
            InputIntent::CycleGpuInspection => {
                app.gpu_tools.inspection = app.gpu_tools.inspection.next();
                let msg = match app.gpu_tools.inspection {
                    super::gpu_tools::GpuInspectionMode::Off => "GPU Inspection: Off".to_string(),
                    super::gpu_tools::GpuInspectionMode::FocusPeaking => {
                        "GPU Inspection: Focus Peaking (Sobel)".to_string()
                    },
                    super::gpu_tools::GpuInspectionMode::ZebrasExposure => format!(
                        "GPU Inspection: Clipping Zebras + Exposure ({:+.2} EV)",
                        app.gpu_tools.exposure_ev
                    ),
                };
                app.set_status(msg, false);
            },
            InputIntent::AdjustExposure(delta) => {
                app.gpu_tools.adjust_exposure(delta);
                app.set_status(format!("Exposure: {:+.2} EV", app.gpu_tools.exposure_ev), false);
            },
            InputIntent::ResetExposure => {
                app.gpu_tools.reset_exposure();
                app.set_status("Exposure: 0.00 EV".to_string(), false);
            },
            InputIntent::CycleEyedropper => {
                app.gpu_tools.eyedropper = app.gpu_tools.eyedropper.next();
                app.set_status(
                    format!("Pixel Inspector: {}", app.gpu_tools.eyedropper.label()),
                    false,
                );
            },
            InputIntent::CycleForensics => {
                let next_mode = app.forensics.cycle_mode();
                app.set_status(format!("Forensics: {}", next_mode.full_name()), false);
            },
            InputIntent::CycleShadowEnhance => {
                let next_preset = app.shadow_enhance.cycle_preset();
                app.set_status(format!("Shadow Contrast: {}", next_preset.full_name()), false);
            },
            InputIntent::ToggleThumbGrid => {
                let on = app.thumb_grid.toggle();
                app.set_status(
                    format!("Thumbnail Grid: {}", if on { "On (9 / Esc to exit)" } else { "Off" }),
                    false,
                );
            },
            InputIntent::ToggleSharpness => {
                if app.state.view_mode {
                    app.set_status(
                        "Sharpness ROI is only available in duplicate mode.".to_string(),
                        true,
                    );
                } else {
                    let on = app.sharpness.toggle();
                    app.set_status(
                        format!(
                            "Sharpness ROI: {}",
                            if on { "On (drag ROI; F4 / Esc exits)" } else { "Off" }
                        ),
                        false,
                    );
                }
            },
            InputIntent::PinCompareA => {
                app.pin_compare_a_current();
            },
            InputIntent::ToggleCompareAB => {
                app.toggle_compare_ab();
            },
            InputIntent::CycleDiffMode => {
                app.cycle_diff_mode();
            },
            InputIntent::ToggleRenameTag(tag) => {
                app.handle_alt_slot(tag);
            },
            InputIntent::ClearRenameTag => {
                app.clear_alt_slot();
            },
            InputIntent::CycleAltTagMode => {
                app.cycle_alt_tag_mode();
            },
            InputIntent::OpenMoveBuckets => {
                app.move_buckets.dialog_open = true;
            },
            InputIntent::OpenBatchRename { force_all_tags } => {
                let has_marked = !app.state.marked_for_deletion.is_empty();
                app.batch_rename.open_dialog(force_all_tags, has_marked);
            },
            InputIntent::UndoLastBatchRename => {
                app.perform_undo_last_op();
            },
            InputIntent::OpenBulkTag => {
                app.batch_rename.bulk_tag.open = true;
                app.batch_rename.bulk_tag.focus_requested = false;
            },
            InputIntent::ConfirmDelete
            | InputIntent::ConfirmDeleteImmediate
            | InputIntent::ConfirmMoveMarked => {
                handle_removal_intent(app, i);
            },
            InputIntent::DeleteImmediate | InputIntent::ChangeSortOrder(_) => {
                app.state.handle_input(i);
                rebuild_view_index(app);
            },
            InputIntent::ChangeGroupSort { order, identical_first } => {
                app.scan_config.group_sort = order;
                app.scan_config.identical_first = identical_first;
                app.state.handle_input(InputIntent::ChangeGroupSort { order, identical_first });
                app.group_views.clear();
                rebuild_view_index(app);
            },
            InputIntent::NextSearchResult | InputIntent::PrevSearchResult => {
                app.state.handle_input(i);
                app.dir_selection_idx = None;
            },
            _ => app.state.handle_input(i),
        }
    }

    // Dialogs (Confirmation, Rename, etc.)
    // Handle Y/N keys for confirmation dialogs
    if app.state.show_confirmation {
        if ctx.input(|i| i.key_pressed(egui::Key::Y)) {
            handle_removal_intent(app, InputIntent::ConfirmDelete);
        } else if ctx.input(|i| i.key_pressed(egui::Key::N)) {
            app.state.handle_input(InputIntent::Cancel);
        }
        egui::Window::new("Confirm Deletion").collapsible(false).show(ctx, |ui| {
            let marked_count = app.state.marked_for_deletion.len();
            let use_trash = app.state.use_trash;
            ui.label(format!(
                "Are you sure you want to {} {} files?",
                if use_trash { "trash" } else { "permanently delete" },
                marked_count
            ));
            ui.horizontal(|ui| {
                if ui.button("Yes (y)").clicked() {
                    handle_removal_intent(app, InputIntent::ConfirmDelete);
                }
                if ui.button("No (n)").clicked() {
                    app.state.handle_input(InputIntent::Cancel);
                }
            });
        });
    }

    if app.state.show_delete_immediate_confirmation {
        if ctx.input(|i| i.key_pressed(egui::Key::Y)) {
            handle_removal_intent(app, InputIntent::ConfirmDeleteImmediate);
        } else if ctx.input(|i| i.key_pressed(egui::Key::N)) {
            app.state.handle_input(InputIntent::Cancel);
        }
        egui::Window::new("Confirm Delete").collapsible(false).show(ctx, |ui| {
            let prompt = if let Some(cur) = app.state.get_current_image_path()
                && let Some(stack) = app.stack_state.stack_for_path(cur)
            {
                let names: Vec<String> = stack
                    .members
                    .iter()
                    .map(|m| {
                        format!("• {}", m.path.file_name().unwrap_or_default().to_string_lossy())
                    })
                    .collect();
                format!(
                    "Delete stacked pair ({} files)?\n{}",
                    stack.members.len(),
                    names.join("\n")
                )
            } else {
                let filename = app
                    .state
                    .get_current_image_path()
                    .map(|p| p.file_name().unwrap_or_default().to_string_lossy().to_string())
                    .unwrap_or_default();
                format!("Delete current file?\n{filename}")
            };
            ui.label(prompt);
            ui.horizontal(|ui| {
                if ui.button("Yes (y)").clicked() {
                    handle_removal_intent(app, InputIntent::ConfirmDeleteImmediate);
                }
                if ui.button("No (n)").clicked() {
                    app.state.handle_input(InputIntent::Cancel);
                }
            });
        });
    }

    // Ignore Group Confirmation Dialog (Shift+Q in duplicate mode)
    if app.state.show_ignore_group_confirmation {
        let group_len =
            app.state.groups.get(app.state.current_group_idx).map(|g| g.len()).unwrap_or(0);

        if ctx.input(|i| i.key_pressed(egui::Key::Y)) {
            perform_ignore_group(app);
        } else if ctx.input(|i| i.key_pressed(egui::Key::N)) {
            app.state.show_ignore_group_confirmation = false;
        }
        egui::Window::new("Confirm Ignore Group").collapsible(false).show(ctx, |ui| {
            ui.label(format!("Ignore {} files? (y/n)", group_len));
            ui.small("All files in this group will be added to the ignore list.");
            ui.horizontal(|ui| {
                if ui.button("Yes (y)").clicked() {
                    perform_ignore_group(app);
                }
                if ui.button("No (n)").clicked() {
                    app.state.show_ignore_group_confirmation = false;
                }
            });
        });
    }

    if app.state.show_move_confirmation {
        if ctx.input(|i| i.key_pressed(egui::Key::Y)) {
            handle_removal_intent(app, InputIntent::ConfirmMoveMarked);
        } else if ctx.input(|i| i.key_pressed(egui::Key::N)) {
            app.state.handle_input(InputIntent::Cancel);
        }
        let mut switch_to_change_target = false;
        egui::Window::new("Confirm Move").collapsible(false).show(ctx, |ui| {
            let target =
                app.state.move_target.as_ref().map(|p| p.display().to_string()).unwrap_or_default();

            let msg = if app.state.marked_for_deletion.is_empty() {
                if let Some(p) = app.state.get_current_image_path() {
                    if let Some(stack) = app.stack_state.stack_for_path(p) {
                        let names: Vec<String> = stack
                            .members
                            .iter()
                            .map(|m| {
                                format!(
                                    "• {}",
                                    m.path.file_name().unwrap_or_default().to_string_lossy()
                                )
                            })
                            .collect();
                        format!(
                            "Move stacked pair ({} files) to:\n{}\n{}",
                            stack.members.len(),
                            target,
                            names.join("\n")
                        )
                    } else {
                        let name = p.file_name().unwrap_or_default().to_string_lossy();
                        format!("Move current file '{}' to:\n{}", name, target)
                    }
                } else {
                    format!("Move 0 files to:\n{}", target)
                }
            } else {
                format!("Move {} marked files to:\n{}", app.state.marked_for_deletion.len(), target)
            };

            // Append destination directory metadata read from the kept-open
            // dirfd: modification time and filesystem type. Lets the user
            // confirm they're actually about to write to the directory they
            // think they are.
            let info = if let Some(d) = app.state.move_dest_info.as_ref() {
                let modified = d
                    .mtime_timestamp()
                    .map(format_relative_time)
                    .unwrap_or_else(|| "?".to_string());
                format!("\nDest modified: {}\nFilesystem: {}", modified, d.fs_type)
            } else {
                String::new()
            };

            ui.label(format!("{}{}", msg, info));
            ui.horizontal(|ui| {
                if ui.button("Yes (y)").clicked() {
                    handle_removal_intent(app, InputIntent::ConfirmMoveMarked);
                }
                if ui.button("No (n)").clicked() {
                    app.state.handle_input(InputIntent::Cancel);
                }

                // Add "Change Target" button
                if ui.button("Change Target...").clicked() {
                    switch_to_change_target = true;
                }
            });
        });
        if switch_to_change_target {
            // Pre-fill input with the current (bad) target so it can be edited
            app.move_input =
                app.state.move_target.as_ref().map(|p| p.display().to_string()).unwrap_or_default();
            // Close this confirmation
            app.state.show_move_confirmation = false;
            // Drop the open dirfd; we'll reopen against whatever target the
            // user picks next.
            app.state.move_dest_info = None;
            // Open input dialog
            app.show_move_input = true;
            app.move_focus_requested = false;
        }
    }

    // Move Input Dialog
    if app.show_move_input {
        let mut submit = false;
        let mut cancel = false;
        let mut request_focus_back = false;

        egui::Window::new("Move to Directory").collapsible(false).show(ctx, |ui| {
            ui.label("Enter destination directory:");

            // Color logic: RED if directory doesn't exist, Default (text color) otherwise
            // Resolve relative paths against current_dir just like submit does
            let check_path = {
                let p = Path::new(&app.move_input);
                if p.is_absolute() {
                    p.to_path_buf()
                } else if let Some(ref current) = app.current_dir {
                    current.join(p)
                } else {
                    p.to_path_buf()
                }
            };
            let path_exists = check_path.is_dir();
            let text_color = if !path_exists && !app.move_input.is_empty() {
                egui::Color32::RED
            } else {
                ui.visuals().text_color()
            };

            let res = ui.add(
                egui::TextEdit::singleline(&mut app.move_input)
                    .text_color(text_color)
                    .desired_width(300.0),
            );

            if !app.move_focus_requested
                && !app.state.show_sort_selection
                && !app.state.show_confirmation
            {
                res.request_focus();
                app.move_focus_requested = true;
            }

            // Tab Completion (DIRECTORIES ONLY)
            if ui.input(|i| i.key_pressed(egui::Key::Tab)) {
                request_focus_back = true;
                // Resolve relative input against current_dir (matching the submit handler)
                // so bare names yield a real parent directory for read_dir.
                let base = app.current_dir.clone().unwrap_or_else(|| std::path::PathBuf::from("."));
                let typed = std::path::PathBuf::from(&app.move_input);
                let path_buf = if typed.is_absolute() { typed } else { base.join(&typed) };

                let (parent, prefix) = if app.move_input.is_empty()
                    || app.move_input.ends_with(std::path::MAIN_SEPARATOR)
                {
                    (Some(path_buf.clone()), String::new())
                } else {
                    (
                        path_buf.parent().map(|p| p.to_path_buf()),
                        path_buf.file_name().unwrap_or_default().to_string_lossy().to_string(),
                    )
                };

                if let Some(parent_dir) = parent {
                    // Check if we need to refresh candidates
                    let prev_idx = app
                        .move_completion_index
                        .checked_sub(1)
                        .unwrap_or_else(|| app.move_completion_candidates.len().saturating_sub(1));

                    let input_matches_candidate = app
                        .move_completion_candidates
                        .get(prev_idx)
                        .is_some_and(|c| c == &app.move_input);

                    if app.move_completion_candidates.is_empty() || !input_matches_candidate {
                        app.move_completion_candidates.clear();
                        app.move_completion_index = 0;
                        if let Ok(entries) = fs::read_dir(&parent_dir) {
                            for entry in entries.flatten() {
                                // Filter: ONLY DIRECTORIES
                                if let Ok(ft) = entry.file_type()
                                    && ft.is_dir()
                                    && entry.file_name().to_string_lossy().starts_with(&prefix)
                                {
                                    // Store full path for convenience
                                    app.move_completion_candidates
                                        .push(entry.path().to_string_lossy().to_string());
                                }
                            }
                            app.move_completion_candidates.sort();
                        }
                    }

                    if let Some(cand) =
                        app.move_completion_candidates.get(app.move_completion_index)
                    {
                        app.move_input.clone_from(cand);
                        app.move_completion_index = app
                            .move_completion_index
                            .saturating_add(1)
                            .checked_rem(app.move_completion_candidates.len())
                            .unwrap_or(0);
                    }
                }
            }

            if ui.input(|i| i.key_pressed(egui::Key::Enter)) {
                submit = true;
            }
            if ui.input(|i| i.key_pressed(egui::Key::Escape)) {
                cancel = true;
            }

            if request_focus_back {
                res.request_focus();
            }

            ui.horizontal(|ui| {
                if ui.button("Move Here").clicked() {
                    submit = true;
                }
                if ui.button("Cancel").clicked() {
                    cancel = true;
                }
            });
        });

        if submit {
            let input_path = std::path::PathBuf::from(&app.move_input);
            // Resolve relative paths against current_dir (currently displayed directory)
            let target_path = if input_path.is_absolute() {
                input_path
            } else if let Some(ref current) = app.current_dir {
                current.join(&input_path)
            } else {
                input_path
            };
            if target_path.is_dir() {
                // Set the target and trigger the standard confirmation flow
                app.state.move_target = Some(target_path);
                app.show_move_input = false;
                app.move_completion_candidates.clear();
                app.move_completion_index = 0;
                app.state.handle_input(InputIntent::MoveMarked);
            } else {
                app.state.error_popup = Some("Target is not a valid directory.".to_string());
                app.move_completion_candidates.clear();
                app.move_completion_index = 0;
            }
        }
        if cancel {
            app.show_move_input = false;
            app.move_completion_candidates.clear();
            app.move_completion_index = 0;
        }
    }

    // Advanced Search Dialog with Filename Regex + EXIF Tag Search
    if app.state.show_search {
        let mut submit = false;
        let mut cancel = false;

        egui::Window::new("🔍 Advanced Search").collapsible(false).default_width(450.0).show(
            ctx,
            |ui| {
                ui.spacing_mut().item_spacing.y = 8.0;

                // --- Filename Regex Input ---
                ui.group(|ui| {
                    ui.label(egui::RichText::new("📁 Filename Filter (Regex)").strong());
                    let filename_res = ui.add(
                        egui::TextEdit::singleline(&mut app.search_filename_input)
                            .hint_text("e.g., IMG_.*\\.jpg  or  DSC  (leave empty to search all)")
                            .desired_width(400.0),
                    );
                    if (filename_res.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter)))
                        || (filename_res.has_focus()
                            && ui.input(|i| i.key_pressed(egui::Key::Enter)))
                    {
                        perform_advanced_search(app);
                        if app.state.show_search {
                            filename_res.request_focus();
                        }
                    }
                    ui.small("Leave empty to search all files. Case-insensitive.");
                });

                ui.add_space(4.0);

                // --- EXIF Tag Search Input ---
                ui.group(|ui| {
                    if app.state.search_index_stats.is_none() && !app.search_index.is_empty() {
                        app.state.search_index_stats = Some(app.search_index.stats());
                    }
                    ui.horizontal(|ui| {
                        ui.label(egui::RichText::new("🏷️ EXIF Tag Search").strong());
                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            render_index_stats_badge(ui, app.state.search_index_stats.as_ref());
                        });
                    });

                    let exif_res = ui.add(
                        egui::TextEdit::singleline(&mut app.search_exif_input)
                            .hint_text("e.g., Make:Canon  or  ISO:>:800  or  Country:Florida")
                            .desired_width(400.0),
                    );

                    // Focus on EXIF input by default
                    if !app.search_focus_requested {
                        exif_res.request_focus();
                        app.search_focus_requested = true;
                    }

                    // Check if Enter was pressed while this input had focus (or just lost it via Enter)
                    if (exif_res.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter)))
                        || (exif_res.has_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter)))
                    {
                        perform_advanced_search(app);

                        // If search failed (dialog is still open), grab focus back immediately.
                        if app.state.show_search {
                            exif_res.request_focus();
                        }
                    }

                    ui.horizontal(|ui| {
                        ui.label("Combine criteria:");
                        ui.radio_value(&mut app.search_or_mode, false, "All (AND)");
                        ui.radio_value(&mut app.search_or_mode, true, "Any (OR)");
                    });

                    ui.horizontal_wrapped(|ui| {
                        ui.label("Min rating:");
                        ui.selectable_value(&mut app.search_min_rating, 0, "Any");
                        for r in 1..=5u8 {
                            ui.selectable_value(&mut app.search_min_rating, r, format!("{r}★+"));
                        }
                    });

                    ui.checkbox(
                        &mut app.search_filter_in_place,
                        "Filter list in-place (Esc restores full list)",
                    );

                    // Show syntax help
                    ui.collapsing("📖 Search Syntax Help", |ui| {
                        ui.spacing_mut().item_spacing.y = 4.0;

                        ui.label(
                            egui::RichText::new(
                                "Format: Tag:Operator:Value — Shift-F3/F3 for prev/next match",
                            )
                            .code(),
                        );
                        ui.add_space(4.0);

                        ui.label(egui::RichText::new("Operators:").strong());
                        ui.horizontal_wrapped(|ui| {
                            ui.label("=  equals");
                            ui.separator();
                            ui.label("~  contains");
                            ui.separator();
                            ui.label("<  less than");
                            ui.separator();
                            ui.label(">  greater than");
                        });
                        ui.horizontal_wrapped(|ui| {
                            ui.label("<=  less or equal");
                            ui.separator();
                            ui.label(">=  greater or equal");
                            ui.separator();
                            ui.label("X-Y  range (between)");
                        });

                        ui.add_space(4.0);
                        ui.label(
                            egui::RichText::new("Examples (case-insensitive keywords):").strong(),
                        );
                        ui.monospace("  Make:Canon             → Make equals 'Canon'");
                        ui.monospace("  Make:~:Nik             → Make contains 'Nik'");
                        ui.monospace("  FNumber:<:1.8          → FNumber smaller than 1.8");
                        ui.monospace("  ISO:1600-              → ISO >= 1600");
                        ui.monospace("  FocalLength:50-85      → Focal length 50-85mm");
                        ui.monospace("  DistanceFrom:home:1-5  → Distance from home [km]");
                        ui.monospace("    ([locations] [home] in phdupes.toml)");
                        ui.monospace(
                            "  DistanceLonLat:-3:39:4 → Distance from lon:-3 lat:39 0-4 km",
                        );
                        ui.monospace("  Country:Sweden         → Derived country");
                        ui.monospace("  SunAzimuth:170-190     → Sun azimuth range");
                        ui.monospace("  SunAltitude:-3-3       → Sun near horizon (golden hour)");

                        ui.add_space(4.0);
                        ui.label(egui::RichText::new("Available Tags:").strong());
                        ui.horizontal_wrapped(|ui| {
                            for tag in &[
                                "Make",
                                "Model",
                                "ISO",
                                "FNumber",
                                "ExposureTime",
                                "FocalLength",
                                "FocalLength35mm",
                                "LensModel",
                            ] {
                                ui.small(*tag);
                            }
                        });
                        ui.horizontal_wrapped(|ui| {
                            for tag in &["DateTimeOriginal", "Software", "Artist", "Copyright"] {
                                ui.small(*tag);
                            }
                        });
                        ui.label(egui::RichText::new("Derived Tags:").italics());
                        ui.horizontal_wrapped(|ui| {
                            for tag in
                                &["Country", "Subdivision", "SunAzimuth", "SunAltitude", "Timezone"]
                            {
                                ui.small(*tag);
                            }
                        });
                    });
                });

                ui.add_space(6.0);

                // --- Saved Smart Filters ([saved_searches] in phdupes.toml) ---
                ui.group(|ui| {
                    ui.label(egui::RichText::new("⭐ Saved Smart Filters").strong());
                    let mut load_preset: Option<crate::configs::SavedSearch> = None;
                    let mut delete_name: Option<String> = None;
                    let mut names: Vec<String> = app.saved_searches.keys().cloned().collect();
                    names.sort();
                    if names.is_empty() {
                        ui.small("No saved filters yet. Save the current query below.");
                    } else {
                        ui.horizontal_wrapped(|ui| {
                            for name in names {
                                ui.horizontal(|ui| {
                                    if ui.small_button(&name).clicked()
                                        && let Some(p) = app.saved_searches.get(&name)
                                    {
                                        load_preset = Some(p.clone());
                                    }
                                    if ui
                                        .small_button("×")
                                        .on_hover_text(format!("Delete \"{name}\""))
                                        .clicked()
                                    {
                                        delete_name = Some(name);
                                    }
                                });
                            }
                        });
                    }
                    ui.horizontal(|ui| {
                        ui.add(
                            egui::TextEdit::singleline(&mut app.search_save_name)
                                .hint_text("Preset name...")
                                .desired_width(220.0),
                        );
                        if ui.small_button("Save").clicked() {
                            let name = app.search_save_name.clone();
                            app.save_current_search_preset(&name);
                        }
                    });
                    if let Some(name) = delete_name {
                        app.delete_saved_search_preset(&name);
                    }
                    if let Some(p) = load_preset {
                        app.search_filename_input = p.filename;
                        app.search_exif_input = p.exif;
                        app.search_or_mode = p.or_mode;
                        app.search_min_rating = p.min_rating.min(5);
                        app.search_filter_in_place = p.filter_in_place;
                        submit = true;
                    }
                });

                ui.add_space(8.0);

                // --- Buttons ---
                ui.horizontal(|ui| {
                    if ui.button("🔍 Search").clicked() {
                        submit = true;
                    }
                    if app.search_filter.is_some() && ui.button("Clear Active Filter").clicked() {
                        app.clear_search_filter();
                    }
                    if ui.button("❌ Cancel").clicked() {
                        cancel = true;
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.small_button("Clear").clicked() {
                            app.search_filename_input.clear();
                            app.search_exif_input.clear();
                            app.search_min_rating = 0;
                        }
                    });
                });
            },
        );

        if submit {
            perform_advanced_search(app);
        }
        if cancel {
            app.state.handle_input(InputIntent::CancelSearch);
        }
    }

    if app.state.renaming.is_some() {
        let mut submit = false;
        let mut cancel = false;
        let mut request_focus_back = false;

        let rename_stack_exts: Option<String> = app
            .state
            .renaming
            .as_ref()
            .and_then(|s| app.stack_state.stack_for_path(&s.original_path))
            .map(|stack| stack.extension_summary());

        let window_title =
            if rename_stack_exts.is_some() { "Rename Stack (Stem)" } else { "Rename" };
        egui::Window::new(window_title).collapsible(false).show(ctx, |ui| {
            if let Some(ref exts) = rename_stack_exts {
                ui.label(
                    egui::RichText::new(format!("Applies to all companions: {exts}"))
                        .size(11.0)
                        .color(egui::Color32::from_rgb(240, 185, 70)),
                );
            }
            let res = ui.text_edit_singleline(&mut app.rename_input);
            if !app.rename_focus_requested
                && !app.state.show_sort_selection
                && !app.state.show_confirmation
            {
                res.request_focus();
                app.rename_focus_requested = true;
            }

            if ui.input(|i| i.key_pressed(egui::Key::Enter)) {
                submit = true;
            }

            if ui.input(|i| i.key_pressed(egui::Key::Tab)) {
                request_focus_back = true;
                let parent = if let Some(state) = &app.state.renaming {
                    state.original_path.parent().map(|p| p.to_path_buf())
                } else {
                    None
                };

                if let Some(parent_dir) = parent {
                    // Calculate previous index to check if input matches what we last auto-completed
                    let prev_idx = app
                        .completion_index
                        .checked_sub(1)
                        .unwrap_or_else(|| app.completion_candidates.len().saturating_sub(1));

                    // Check if the current input matches the candidate we just showed.
                    // This confirms the user hasn't typed something new manually.
                    let input_matches_candidate = app
                        .completion_candidates
                        .get(prev_idx)
                        .is_some_and(|c| c == &app.rename_input);

                    // If empty or user typed something new, scan for new candidates
                    if app.completion_candidates.is_empty() || !input_matches_candidate {
                        app.completion_candidates.clear();
                        app.completion_index = 0;
                        if let Ok(entries) = fs::read_dir(&parent_dir) {
                            let prefix = app.rename_input.clone();
                            for entry in entries.flatten() {
                                let name = entry.file_name().to_string_lossy().to_string();
                                if name.starts_with(&prefix) {
                                    app.completion_candidates.push(name);
                                }
                            }
                            app.completion_candidates.sort();
                        }
                    }

                    // Apply the next completion
                    if let Some(cand) = app.completion_candidates.get(app.completion_index) {
                        app.rename_input.clone_from(cand);
                        app.completion_index = app
                            .completion_index
                            .saturating_add(1)
                            .checked_rem(app.completion_candidates.len())
                            .unwrap_or(0);
                    }
                }
            }

            if request_focus_back {
                res.request_focus();
            }

            if ui.button("Rename").clicked() {
                submit = true;
            }
            if ui.button("Cancel").clicked() {
                cancel = true;
            }
        });

        if submit {
            if rename_stack_exts.is_some() {
                let stem = app.rename_input.clone();
                app.perform_stack_rename(&stem);
                app.completion_candidates.clear();
            } else {
                // Clean up all path-keyed caches for the old path immediately
                let renamed_old_path = app.state.renaming.as_ref().map(|s| s.original_path.clone());
                if let Some(state) = &app.state.renaming {
                    let old_path = &state.original_path;
                    app.raw_cache.remove(old_path);
                    app.gpu_cache.remove(old_path);
                    app.pixel_cache.remove(old_path);
                    app.forensics.remove_path(old_path);
                    app.shadow_enhance.remove_path(old_path);
                    app.animation_cache.remove(old_path);
                    app.cached_histogram.remove(old_path);
                    app.blur_textures.remove(old_path);
                    app.histogram_pending.remove(old_path);
                    app.exif_search_cache.remove(old_path);
                    if app.cached_exif.as_ref().is_some_and(|(p, _)| p == old_path) {
                        app.cached_exif = None;
                    }
                    app.gps_map.remove_marker(old_path);
                }

                app.state.handle_input(InputIntent::SubmitRename(app.rename_input.clone()));
                app.completion_candidates.clear();

                // Sync Find Similar / stack backing list and re-ingest GPS marker at the new path
                if let Some(group) = app.state.groups.get(app.state.current_group_idx)
                    && let Some(file) = group.get(app.state.current_file_idx)
                {
                    let new_path = file.path.clone();
                    let gps_pos = file.gps_pos;
                    let exif_ts = file.exif_timestamp;
                    if let Some(ref old_path) = renamed_old_path
                        && old_path != &new_path
                    {
                        if let Some(ref mut filter) = app.similar_filter {
                            filter.sync_renamed_path(old_path, &new_path);
                        }
                        if app.stack_state.enabled {
                            app.stack_state
                                .sync_renamed_paths(&[(old_path.clone(), new_path.clone())]);
                        }
                        app.batch_rename.migrate_path(old_path, &new_path);
                        app.move_buckets.migrate_path(old_path, &new_path);
                    }
                    if let Some(pos) = gps_pos {
                        app.gps_map.add_marker(new_path, pos.y(), pos.x(), exif_ts);
                    }
                }

                app.last_preload_pos = None;
                app.cache_dirty = true; // Rebuild cache after rename
            }
        }
        if cancel {
            app.state.handle_input(InputIntent::Cancel);
            app.completion_candidates.clear();
        }
    }

    // Session Batch Rename Dialog (R with tags/marks, or Shift+R anytime)
    if app.batch_rename.dialog_open {
        render_batch_rename_dialog(app, ctx);
    }

    // Bulk Tag Dialog (Ctrl+A outside dialogs)
    if app.batch_rename.bulk_tag.open {
        render_bulk_tag_dialog(app, ctx);
    }

    // Move Buckets Dialog (Alt+1..5 in Move mode, or Ctrl+Shift+M anytime)
    if app.move_buckets.dialog_open {
        let action = crate::gui::alt_modes::render_move_buckets_dialog(ctx, &mut app.move_buckets);
        if action.save_dirs {
            app.save_move_dirs_to_config();
        }
        if action.execute {
            app.perform_batch_move_buckets();
        }
    }

    // Sort Selection Dialog
    if app.state.show_sort_selection {
        if app.state.view_mode {
            let mut selected_sort = None;
            let active_sort = app.state.group_by.clone();

            egui::Window::new("Sort Order").collapsible(false).show(ctx, |ui| {
                ui.label("Select sort order (or press 1-9, 0, -, =, R, L):");
                ui.separator();

                let options = [
                    ("1. Name (A-Z)", "name", egui::Key::Num1),
                    ("2. Name (Z-A)", "name-desc", egui::Key::Num2),
                    ("3. Name Natural (A-Z)", "name-natural", egui::Key::Num3),
                    ("4. Name Natural (Z-A)", "name-natural-desc", egui::Key::Num4),
                    ("5. Date (Oldest First)", "date", egui::Key::Num5),
                    ("6. Date (Newest First)", "date-desc", egui::Key::Num6),
                    ("7. Size (Smallest First)", "size", egui::Key::Num7),
                    ("8. Size (Largest First)", "size-desc", egui::Key::Num8),
                    ("9. Random", "random", egui::Key::Num9),
                    ("0. EXIF Date (Oldest First)", "exif-date", egui::Key::Num0),
                    ("-. EXIF Date (Newest First)", "exif-date-desc", egui::Key::Minus),
                    ("=. Resolution (Lowest First)", "resolution", egui::Key::Equals),
                    ("R. Resolution (Highest First)", "resolution-desc", egui::Key::R),
                    ("L. Location (Spatial)", "location", egui::Key::L),
                ];

                // Read all candidate keys with a single input lock (ignoring modified chords)
                let pressed_key: Option<egui::Key> = ctx.input(|i| {
                    if i.modifiers.ctrl || i.modifiers.alt || i.modifiers.command {
                        return None;
                    }
                    options.iter().map(|(_, _, k)| *k).find(|k| i.key_pressed(*k))
                });

                for (label, value, key) in options {
                    let is_active = active_sort == value;
                    if ui.selectable_label(is_active, label).clicked() || pressed_key == Some(key) {
                        selected_sort = Some(value.to_string());
                    }
                }

                ui.separator();
                if ui.button("Cancel (Esc)").clicked() {
                    selected_sort = Some("CANCEL".to_string());
                }
            });

            // Handle the selection after the UI closure to avoid borrow conflicts
            if let Some(sort) = selected_sort {
                if sort == "CANCEL" {
                    app.state.handle_input(InputIntent::Cancel);
                } else {
                    // Update stored preference for future scans
                    app.view_mode_sort = Some(sort.clone());

                    if sort == "location" {
                        app.state.group_by = sort;
                        app.state.show_sort_selection = false;
                        app.apply_location_sort();
                        app.timeline.mark_dirty();
                    } else {
                        // Explicitly sort subdirectories (AppState only handles files)
                        scanner::sort_directories(&mut app.subdirs, &sort);
                        app.refresh_dir_cache(false);
                        // Update GPS map sort mode based on sort order
                        app.gps_map.sort_by_exif_timestamp =
                            sort == "exif-date" || sort == "exif-date-desc";
                        app.gps_map.markers_needs_sort = true; // Force re-sort with new mode
                        if let Some(ref mut filter) = app.similar_filter {
                            // Keep backed-up list sorted in the user's chosen order while
                            // preserving distance order in the active Find Similar view.
                            scanner::sort_files(&mut filter.backup_files, &sort);
                            if app.stack_state.enabled {
                                scanner::sort_files(&mut app.stack_state.full_files, &sort);
                            }
                            app.state.group_by = sort;
                            app.state.show_sort_selection = false;
                        } else if app.stack_state.enabled {
                            let selected_path = app.state.get_current_image_path().cloned();
                            scanner::sort_files(&mut app.stack_state.full_files, &sort);
                            let collapsed = app.stack_state.rebuild_from_full();
                            let target_idx = selected_path
                                .as_deref()
                                .and_then(|p| collapsed.iter().position(|f| f.path == p))
                                .unwrap_or(0)
                                .min(collapsed.len().saturating_sub(1));
                            app.state.groups = vec![collapsed];
                            app.state.current_file_idx = target_idx;
                            app.state.group_by = sort.clone();
                            app.state.show_sort_selection = false;
                            app.state.selection_changed = true;
                            app.state.set_status(format!("Sorted by: {sort}"), false);
                            rebuild_view_index(app);
                        } else {
                            app.state.handle_input(InputIntent::ChangeSortOrder(sort));
                            rebuild_view_index(app);
                        }
                        app.timeline.mark_dirty();
                    }
                    app.cache_dirty = true;
                }
            }
        } else {
            // Duplicate Finder Mode: separate controls for Group Order and Within-Group File Order
            let mut selected_group_sort: Option<(GroupSortOrder, bool)> = None;
            let mut selected_file_sort: Option<String> = None;
            let mut save_defaults = false;
            let mut close_dialog = false;

            let active_group_sort = app.state.group_sort;
            let mut identical_first = app.state.identical_first;
            let active_file_sort = app.state.group_by.clone();

            let group_options: [(&str, GroupSortOrder, egui::Key); 11] = [
                ("D. Hamming Distance (Default)", GroupSortOrder::Distance, egui::Key::D),
                ("R. Resolution (Highest First)", GroupSortOrder::ResolutionDesc, egui::Key::R),
                ("E. Resolution (Lowest First)", GroupSortOrder::Resolution, egui::Key::E),
                ("M. Mod Date (Newest First)", GroupSortOrder::DateDesc, egui::Key::M),
                ("O. Mod Date (Oldest First)", GroupSortOrder::Date, egui::Key::O),
                ("S. Size (Largest First)", GroupSortOrder::SizeDesc, egui::Key::S),
                ("A. Size (Smallest First)", GroupSortOrder::Size, egui::Key::A),
                ("C. Group Size (Most Files)", GroupSortOrder::CountDesc, egui::Key::C),
                ("F. Group Size (Fewest Files)", GroupSortOrder::Count, egui::Key::F),
                ("N. Name Natural (A-Z)", GroupSortOrder::NameNatural, egui::Key::N),
                ("Z. Name Natural (Z-A)", GroupSortOrder::NameNaturalDesc, egui::Key::Z),
            ];

            let file_options: [(&str, &str, egui::Key); 13] = [
                ("1. Name (A-Z)", "name", egui::Key::Num1),
                ("2. Name (Z-A)", "name-desc", egui::Key::Num2),
                ("3. Name Natural (A-Z)", "name-natural", egui::Key::Num3),
                ("4. Name Natural (Z-A)", "name-natural-desc", egui::Key::Num4),
                ("5. Mod Date (Oldest First)", "date", egui::Key::Num5),
                ("6. Mod Date (Newest First)", "date-desc", egui::Key::Num6),
                ("7. Size (Smallest First)", "size", egui::Key::Num7),
                ("8. Size (Largest First)", "size-desc", egui::Key::Num8),
                ("9. Resolution (Lowest First)", "resolution", egui::Key::Num9),
                ("0. Resolution (Highest First)", "resolution-desc", egui::Key::Num0),
                ("-. EXIF Date (Oldest First)", "exif-date", egui::Key::Minus),
                ("=. EXIF Date (Newest First)", "exif-date-desc", egui::Key::Equals),
                ("L. Location (Spatial)", "location", egui::Key::L),
            ];

            // Capture all hotkeys with a single input lock
            let (toggle_identical_key, pressed_group_key, pressed_file_key) = ctx.input(|i| {
                let no_mods = !i.modifiers.ctrl && !i.modifiers.alt && !i.modifiers.command;
                if !no_mods {
                    return (false, None, None);
                }
                let toggle_ident = i.key_pressed(egui::Key::I);
                let g_key = group_options.iter().map(|(_, _, k)| *k).find(|k| i.key_pressed(*k));
                let f_key = file_options.iter().map(|(_, _, k)| *k).find(|k| i.key_pressed(*k));
                (toggle_ident, g_key, f_key)
            });

            egui::Window::new("Sort Order (Duplicate Mode)").collapsible(false).show(ctx, |ui| {
                ui.columns(2, |columns| {
                    if let Some(left) = columns.first_mut() {
                        left.strong("Duplicate Group Order");
                        left.separator();

                        let checkbox_resp =
                            left.checkbox(&mut identical_first, "Identical groups first (I)");
                        if toggle_identical_key {
                            identical_first = !identical_first;
                            selected_group_sort = Some((active_group_sort, identical_first));
                        } else if checkbox_resp.changed() {
                            selected_group_sort = Some((active_group_sort, identical_first));
                        }

                        left.add_space(4.0);
                        for (label, order, key) in group_options {
                            let is_active = active_group_sort == order;
                            if left.selectable_label(is_active, label).clicked()
                                || pressed_group_key == Some(key)
                            {
                                selected_group_sort = Some((order, identical_first));
                            }
                        }
                    }

                    if let Some(right) = columns.get_mut(1) {
                        right.strong("Files Within Each Group");
                        right.separator();

                        for (label, value, key) in file_options {
                            let is_active = active_file_sort == value;
                            if right.selectable_label(is_active, label).clicked()
                                || pressed_file_key == Some(key)
                            {
                                selected_file_sort = Some(value.to_string());
                            }
                        }
                    }
                });

                ui.separator();
                ui.horizontal(|ui| {
                    if ui.button("Save as Default (phdupes.toml)").clicked() {
                        save_defaults = true;
                    }
                    if ui.button("Close (Esc)").clicked() {
                        close_dialog = true;
                    }
                });
            });

            if let Some((order, ident_first)) = selected_group_sort {
                app.scan_config.group_sort = order;
                app.scan_config.identical_first = ident_first;
                app.state.perform_group_sort(order, ident_first);
                app.group_views.clear();
                rebuild_view_index(app);
            }

            if let Some(sort) = selected_file_sort {
                app.scan_config.group_by = sort.clone();
                if sort == "location" {
                    app.state.group_by = sort;
                    app.apply_location_sort();
                    app.set_status("Files in groups sorted by: location".to_string(), false);
                } else {
                    app.gps_map.sort_by_exif_timestamp =
                        sort == "exif-date" || sort == "exif-date-desc";
                    app.gps_map.markers_needs_sort = true;
                    app.state.perform_sort(&sort);
                    rebuild_view_index(app);
                }
                app.cache_dirty = true;
            }

            if save_defaults {
                let mut updated = app.ctx.grouping_config.clone();
                updated.group_sort = app.state.group_sort;
                updated.identical_first = app.state.identical_first;
                updated.file_sort = Some(app.state.group_by.clone());
                match app.ctx.save_grouping_config(&updated) {
                    Ok(()) => {
                        app.set_status(
                            "Saved grouping sort defaults to phdupes.toml".to_string(),
                            false,
                        );
                    },
                    Err(e) => {
                        app.set_status(format!("Failed to save config: {e}"), true);
                    },
                }
            }

            if close_dialog {
                app.state.handle_input(InputIntent::Cancel);
            }
        }
    }

    // Directory picker dialog (view mode)
    if app.show_dir_picker {
        let mut selected_dir: Option<std::path::PathBuf> = None;
        let mut clicked_idx: Option<usize> = None;
        let show_relative = app.state.show_relative_times;
        let scroll_to_sel = app.dir_picker_scroll_to_selection;

        egui::Window::new("Select Directory")
            .collapsible(false)
            .resizable(true)
            .default_width(650.0)
            .min_width(450.0)
            .show(ctx, |ui| {
                ui.label("Use ↑/↓/PgUp/PgDn/Home/End to navigate, Enter to select, Esc to cancel");
                ui.separator();

                egui::ScrollArea::vertical().max_height(400.0).auto_shrink([false, false]).show(
                    ui,
                    |ui| {
                        let available_w = ui.available_width();
                        ui.set_min_width(available_w);

                        for (idx, dir_path) in app.dir_list.iter().enumerate() {
                            let is_selected = idx == app.dir_picker_selection;
                            let is_parent = idx == 0
                                && app.current_dir.as_ref().and_then(|c| c.parent()).is_some();

                            // Use the mtime cache populated in open_dir_picker.
                            let mod_time_str = app
                                .dir_list_mtime
                                .get(idx)
                                .copied()
                                .flatten()
                                .map(|ts| format_timestamp(ts, show_relative, "%Y-%m-%d %H:%M"))
                                .unwrap_or_default();

                            let dir_name = if is_parent {
                                "📁 .. ".to_string()
                            } else {
                                format!(
                                    "📁 {}",
                                    dir_path
                                        .file_name()
                                        .map(|n| n.to_string_lossy().to_string())
                                        .unwrap_or_else(|| dir_path.to_string_lossy().to_string())
                                )
                            };

                            // Layout: directory name (2/3) + modification time (1/3)
                            let row_height = ui.text_style_height(&egui::TextStyle::Body) + 4.0;
                            let (rect, resp) = ui.allocate_exact_size(
                                egui::vec2(available_w, row_height),
                                egui::Sense::click(),
                            );

                            // Draw selection background
                            if is_selected {
                                ui.painter().rect_filled(rect, 2.0, ui.visuals().selection.bg_fill);
                            } else if resp.hovered() {
                                ui.painter().rect_filled(
                                    rect,
                                    2.0,
                                    ui.visuals().widgets.hovered.bg_fill,
                                );
                            }

                            // Draw directory name (left 2/3)
                            let name_rect = egui::Rect::from_min_size(
                                rect.min,
                                egui::vec2(available_w * 0.67, row_height),
                            );
                            let text_color = if is_parent {
                                egui::Color32::YELLOW
                            } else {
                                egui::Color32::LIGHT_BLUE
                            };
                            let name_lc = name_rect.left_center();
                            ui.painter().text(
                                egui::pos2(name_lc.x + 4.0, name_lc.y),
                                egui::Align2::LEFT_CENTER,
                                &dir_name,
                                egui::FontId::default(),
                                text_color,
                            );

                            // Draw modification time (right 1/3)
                            let time_rect = egui::Rect::from_min_size(
                                egui::pos2(rect.min.x + available_w * 0.67, rect.min.y),
                                egui::vec2(available_w * 0.33, row_height),
                            );
                            let time_rc = time_rect.right_center();
                            ui.painter().text(
                                egui::pos2(time_rc.x - 4.0, time_rc.y),
                                egui::Align2::RIGHT_CENTER,
                                &mod_time_str,
                                egui::FontId::new(11.0, egui::FontFamily::Monospace),
                                egui::Color32::GRAY,
                            );

                            // Single click selects, double click opens
                            if resp.clicked() {
                                clicked_idx = Some(idx);
                            }
                            if resp.double_clicked() {
                                selected_dir = Some(dir_path.clone());
                            }

                            // Only scroll to selected item when keyboard navigation triggered it
                            if is_selected && scroll_to_sel {
                                resp.scroll_to_me(Some(egui::Align::Center));
                            }
                        }

                        if app.dir_list.is_empty() {
                            ui.label("No subdirectories found");
                        }
                    },
                );

                ui.separator();
                ui.horizontal(|ui| {
                    if ui.button("Open (Enter)").clicked()
                        && let Some(dir) = app.dir_list.get(app.dir_picker_selection).cloned()
                    {
                        selected_dir = Some(dir);
                    }
                    if ui.button("Cancel (Esc)").clicked() {
                        app.show_dir_picker = false;
                    }
                });
            });

        // Clear scroll flag after rendering
        app.dir_picker_scroll_to_selection = false;

        // Handle single click - update selection index
        if let Some(idx) = clicked_idx {
            app.dir_picker_selection = idx;
        }

        // Apply deferred directory change (from double-click or Enter)
        if let Some(dir) = selected_dir {
            app.show_dir_picker = false;
            app.change_directory(dir);
        }
    }

    // Suspend the slideshow entirely while any dialog or input box is open.
    let dialog_blocking_slideshow =
        app.state.is_any_dialog_open() || app.show_move_input || app.show_dir_picker;

    if let Some(interval) = app.state.slideshow_interval
        && !app.state.slideshow_paused
        && !app.state.is_loading
        && !app.state.groups.is_empty()
        && !dialog_blocking_slideshow
    {
        let is_transition =
            app.slideshow_manager.as_ref().is_some_and(|sm| sm.is_transition_active());

        let should_advance = match app.slideshow_last_advance {
            Some(last) => last.elapsed().as_secs_f32() >= interval,
            None => {
                // Initialize timer on first frame so image 0 is shown for the full interval
                app.slideshow_last_advance = Some(std::time::Instant::now());
                false
            },
        };

        if should_advance {
            let total_files: usize = app.state.groups.iter().map(|g| g.len()).sum();
            if total_files > 1 {
                let prev_path = app.state.get_current_image_path().cloned();
                app.slideshow_last_advance = Some(std::time::Instant::now());

                // Check if we are at the end of the list
                let cur_group_len =
                    app.state.groups.get(app.state.current_group_idx).map_or(0, Vec::len);
                let is_at_end = app.state.current_group_idx.saturating_add(1)
                    >= app.state.groups.len()
                    && app.state.current_file_idx.saturating_add(1) >= cur_group_len;

                if is_at_end {
                    // Wrap around to the start of the slideshow list
                    app.state.current_group_idx = 0;
                    app.state.current_file_idx = 0;
                } else {
                    app.state.next_item();
                }

                let next_path = app.state.get_current_image_path().cloned();
                if prev_path != next_path {
                    if let Some(sm) = app.slideshow_manager.as_mut() {
                        sm.on_slide_change(prev_path, next_path);
                    }
                    app.state.selection_changed = true;
                    ctx.request_repaint();
                }
            }
        } else if is_transition {
            // Animate transition at ~60 FPS
            ctx.request_repaint_after(std::time::Duration::from_millis(16));
        } else if let Some(last) = app.slideshow_last_advance {
            // Sleep until next slide advance is due instead of busy-polling every 16ms
            let elapsed = last.elapsed().as_secs_f32();
            if elapsed < interval {
                let remaining = std::time::Duration::from_secs_f32(interval - elapsed);
                ctx.request_repaint_after(remaining);
            }
        }
    } else if dialog_blocking_slideshow && app.state.slideshow_interval.is_some() {
        // Reset the timer so the slideshow doesn't immediately fire and skip
        // a file the moment the user dismisses the dialog.
        app.slideshow_last_advance = Some(std::time::Instant::now());
    }

    if let Some(err_text) = app.state.error_popup.clone() {
        egui::Window::new("Error").max_width(400.0).show(ctx, |ui| {
            egui::ScrollArea::vertical().max_height(250.0).show(ui, |ui| {
                ui.label(err_text);
            });
            if ui.button("OK").clicked() {
                app.state.handle_input(InputIntent::Cancel);
            }
        });
    }
}

/// Ignore all files in the current group (Ctrl+Q confirmation).
/// Sets ignored=true for all files in the group, then removes the group from display.
fn perform_ignore_group(app: &mut GuiApp) {
    app.state.show_ignore_group_confirmation = false;

    let g_idx = app.state.current_group_idx;
    let group = match app.state.groups.get(g_idx) {
        Some(g) => g,
        None => return,
    };

    let hashes: Vec<[u8; 32]> =
        group.iter().filter(|f| f.content_hash != [0u8; 32]).map(|f| f.content_hash).collect();

    if hashes.is_empty() {
        app.set_status("Cannot ignore: no files with content hash in group".to_string(), true);
        return;
    }

    // Collect display info and paths before mutation
    let file_info: Vec<(String, [u8; 32])> = group
        .iter()
        .filter(|f| f.content_hash != [0u8; 32])
        .map(|f| (f.path.display().to_string(), f.content_hash))
        .collect();
    let group_paths: std::collections::HashSet<_> = group.iter().map(|f| f.path.clone()).collect();

    match app.ctx.set_files_ignored(&hashes) {
        Ok(count) => {
            let uuid_str = hashes
                .first()
                .and_then(|h| app.ctx.get_group_uuid(h))
                .map(|u| crate::db::AppContext::format_uuid(&u))
                .unwrap_or_else(|| "unknown".to_string());
            eprintln!(
                "[DEBUG-IGNORE] Ignored group {}: {} files (uuid={})",
                g_idx, count, uuid_str,
            );
            for (path_display, ch) in &file_info {
                eprintln!("[DEBUG-IGNORE]   {} blake3={}", path_display, hex::encode(ch),);
            }

            // Clear marks belonging to this group
            app.state.marked_for_deletion.retain(|p| !group_paths.contains(p));

            // Remove the group from display
            app.state.groups.remove(g_idx);
            if g_idx < app.state.group_infos.len() {
                app.state.group_infos.remove(g_idx);
            }
            if app.state.groups.is_empty() {
                app.state.current_group_idx = 0;
                app.state.current_file_idx = 0;
            } else {
                if app.state.current_group_idx >= app.state.groups.len() {
                    app.state.current_group_idx = app.state.groups.len().saturating_sub(1);
                }
                app.state.current_file_idx = 0;
            }
            app.state.selection_changed = true;
            app.last_preload_pos = None;
            app.cache_dirty = true;
            app.state.last_file_count = app.state.groups.iter().map(|g| g.len()).sum();
            app.set_status(format!("Ignored {} files (group uuid: {})", count, uuid_str), false);
        },
        Err(e) => {
            app.set_status(format!("Ignore group failed: {}", e), true);
        },
    }
}

/// Render a discreet `(i)` icon whose hover tooltip displays `SearchIndex` statistics.
pub(super) fn render_index_stats_badge(
    ui: &mut egui::Ui,
    stats: Option<&crate::search_index::IndexStats>,
) {
    let text_color = ui.visuals().weak_text_color();
    let response = ui.add(
        egui::Label::new(egui::RichText::new("ℹ️").small().color(text_color))
            .sense(egui::Sense::hover()),
    );
    response.on_hover_ui(|ui| {
        if let Some(stats) = stats {
            ui.label(egui::RichText::new("Search Index Stats").strong());
            ui.separator();
            egui::Grid::new("search_index_stats_grid").num_columns(2).spacing([12.0, 2.0]).show(
                ui,
                |ui| {
                    ui.label("Files:");
                    ui.monospace(stats.file_count.to_string());
                    ui.end_row();

                    ui.label("Tags:");
                    ui.monospace(stats.tag_count.to_string());
                    ui.end_row();

                    ui.label("String values:");
                    ui.monospace(stats.string_table_size.to_string());
                    ui.end_row();

                    ui.label("Exact entries:");
                    ui.monospace(stats.exact_entries.to_string());
                    ui.end_row();

                    ui.label("Numeric entries:");
                    ui.monospace(stats.numeric_entries.to_string());
                    ui.end_row();
                },
            );
        } else {
            ui.label("Search index not built yet (builds on first EXIF search).");
        }
    });
}

/// Perform advanced search with filename regex + EXIF tag filtering using SearchIndex
fn perform_advanced_search(app: &mut GuiApp) {
    app.state.search_results.clear();
    let filename_query_raw = app.search_filename_input.trim().to_string();
    let exif_query_raw = app.search_exif_input.trim().to_string();
    let min_rating = app.search_min_rating.min(5);

    if filename_query_raw.is_empty() && exif_query_raw.is_empty() && min_rating == 0 {
        if app.search_filter.is_some() {
            app.clear_search_filter();
        }
        app.state.show_search = false;
        return;
    }

    let mut standard_query_parts = Vec::new();
    let mut geo_filters: Vec<GeoDistanceFilter> = Vec::new();
    let mut search_errors = Vec::new(); // General list for all parse errors

    let raw_terms = exif_query_raw.split_whitespace();

    for term in raw_terms {
        let term_lc = term.to_lowercase();

        if term_lc.starts_with("distancefrom:") {
            // Parse "DistanceFrom:home:20-50"
            let parts: Vec<&str> = term.split(':').collect();
            if let [_, location_name, range_str, ..] = parts.as_slice() {
                if let Some(target) = app.get_point(location_name) {
                    if !parse_and_add_geo_filter(&mut geo_filters, target, range_str) {
                        search_errors
                            .push(format!("Invalid range '{}' in term '{}'", range_str, term));
                    }
                } else {
                    search_errors.push(format!("Unknown location '{}'", location_name));
                }
            } else {
                search_errors
                    .push(format!("Invalid format '{}'. Expected DistanceFrom:NAME:RANGE", term));
            }
        } else if term_lc.starts_with("distancelonlat:") {
            // Parse "distancelonlat:LON:LAT:RANGE"
            let parts: Vec<&str> = term.split(':').collect();

            let [_, lon_str, lat_str, range_str, ..] = parts.as_slice() else {
                search_errors.push(format!(
                    "Invalid format '{}'. Expected distancelonlat:LON:LAT:RANGE",
                    term
                ));
                continue;
            };

            match (lon_str.parse::<f64>(), lat_str.parse::<f64>()) {
                (Ok(lon), Ok(lat)) => {
                    if !(-90.0..=90.0).contains(&lat) {
                        search_errors
                            .push(format!("Invalid Latitude {}. Must be between -90 and 90.", lat));
                    } else if !(-180.0..=180.0).contains(&lon) {
                        search_errors.push(format!(
                            "Invalid Longitude {}. Must be between -180 and 180.",
                            lon
                        ));
                    } else {
                        let target = geo::Point::new(lon, lat);
                        if !parse_and_add_geo_filter(&mut geo_filters, target, range_str) {
                            search_errors
                                .push(format!("Invalid range '{}' in term '{}'", range_str, term));
                        }
                    }
                },
                _ => {
                    search_errors
                        .push(format!("Invalid coordinates in '{}'. Expected numbers.", term));
                },
            }
        } else {
            standard_query_parts.push(term);
        }
    }

    // Report query parse errors immediately.
    if !search_errors.is_empty() {
        app.state.status_message = Some((format!("Error: {}", search_errors.join("; ")), true));
        app.state.status_set_time = Some(std::time::Instant::now());
        return;
    }

    let clean_exif_query = standard_query_parts.join(" ");

    let filename_regex = if !filename_query_raw.is_empty() {
        match RegexBuilder::new(&filename_query_raw).case_insensitive(true).build() {
            Ok(r) => Some(r),
            Err(e) => {
                app.state.error_popup = Some(format!("Invalid filename regex:\n{}", e));
                return;
            },
        }
    } else {
        None
    };

    let exif_criteria: Vec<SearchCriterion> = if !clean_exif_query.is_empty() {
        match parse_search_query(&clean_exif_query) {
            Ok(criteria) => criteria,
            Err(e) => {
                app.state.error_popup = Some(format!("Invalid EXIF query:\n{}", e));
                return;
            },
        }
    } else {
        Vec::new()
    };

    if !exif_criteria.is_empty() && app.search_index_dirty {
        app.build_search_index();
    }

    // 5. Determine Index Usage
    let use_search_index = !exif_criteria.is_empty() && !app.search_index.is_empty();

    if use_search_index {
        app.search_index.finalize();
        app.state.search_index_stats = Some(app.search_index.stats());
    } else if !app.search_index.is_empty() && app.state.search_index_stats.is_none() {
        app.state.search_index_stats = Some(app.search_index.stats());
    }

    let exif_matching_bitmap = if use_search_index {
        let bitmap = if app.search_or_mode {
            app.search_index.search_or(&exif_criteria)
        } else {
            app.search_index.search_and(&exif_criteria)
        };
        Some(bitmap)
    } else {
        None
    };

    let has_exif = !exif_criteria.is_empty();
    let has_geo = !geo_filters.is_empty();

    // 6. Search (skip full scan when AND-mode EXIF index returned zero matches)
    let skip_scan =
        !app.search_or_mode && exif_matching_bitmap.as_ref().is_some_and(|b| b.is_empty());

    // Search against the original unfiltered list when a filter-in-place view is already active.
    let source_groups: Vec<Vec<crate::FileMetadata>> = if let Some(ref f) = app.search_filter {
        f.backup_groups.clone()
    } else {
        app.state.groups.clone()
    };

    let mut matched_pairs: Vec<(usize, usize)> = Vec::new();
    let mut match_parts: Vec<String> = Vec::new();
    if !filename_query_raw.is_empty() {
        match_parts.push(format!("name:{filename_query_raw}"));
    }
    if !exif_query_raw.is_empty() {
        match_parts.push(exif_query_raw.clone());
    }
    if min_rating > 0 {
        match_parts.push(format!("{min_rating}★+"));
    }
    let match_source_template =
        if match_parts.is_empty() { "All".to_string() } else { match_parts.join(" ") };

    if !skip_scan {
        for (g_idx, group) in source_groups.iter().enumerate() {
            for (f_idx, file) in group.iter().enumerate() {
                if min_rating > 0 && app.rating_for_hash(&file.content_hash) < min_rating {
                    continue;
                }
                if let Some(ref re) = filename_regex {
                    let filename = file.path.file_name().unwrap_or_default().to_string_lossy();
                    if !re.is_match(&filename) {
                        continue;
                    }
                }

                let check_exif = |cache: &mut std::collections::HashMap<
                    std::path::PathBuf,
                    Vec<(String, String)>,
                >| {
                    if let Some(ref bitmap) = exif_matching_bitmap {
                        app.search_index
                            .file_id_to_index(file.unique_file_id)
                            .is_some_and(|idx| bitmap.contains(idx))
                    } else {
                        super::dialogs::check_exif_criteria_fallback(
                            cache,
                            file,
                            &exif_criteria,
                            app.search_or_mode,
                        )
                    }
                };

                let check_geo = || {
                    if let Some(gps_pos) = file.gps_pos {
                        if app.search_or_mode {
                            geo_filters.iter().any(|filter| filter.matches_point(gps_pos))
                        } else {
                            geo_filters.iter().all(|filter| filter.matches_point(gps_pos))
                        }
                    } else {
                        false
                    }
                };

                let query_matches = if app.search_or_mode {
                    match (has_exif, has_geo) {
                        (true, true) => check_exif(&mut app.exif_search_cache) || check_geo(),
                        (true, false) => check_exif(&mut app.exif_search_cache),
                        (false, true) => check_geo(),
                        (false, false) => true,
                    }
                } else {
                    (!has_exif || check_exif(&mut app.exif_search_cache))
                        && (!has_geo || check_geo())
                };

                if !query_matches {
                    continue;
                }

                if !file.path.exists() {
                    app.exif_search_cache.remove(&file.path);
                    continue;
                }

                matched_pairs.push((g_idx, f_idx));
                app.state.search_results.push((g_idx, f_idx, match_source_template.clone()));
            }
        }
    }

    // 7. Update UI
    if !matched_pairs.is_empty() {
        app.state.show_search = false;
        if app.search_filter_in_place {
            let count = matched_pairs.len();
            app.apply_search_filter(match_source_template.clone(), &matched_pairs);
            app.set_status(
                format!("Filtered to {count} match(es) [{match_source_template}] (Esc clears)."),
                false,
            );
        } else {
            if app.search_filter.is_some() {
                app.clear_search_filter();
                app.state.search_results = matched_pairs
                    .iter()
                    .map(|&(g, f)| (g, f, match_source_template.clone()))
                    .collect();
            }
            if let Some(&(g, f)) = matched_pairs.first() {
                app.state.current_search_match = 0;
                app.state.current_group_idx = g;
                app.state.current_file_idx = f;
                app.dir_selection_idx = None;
                app.state.selection_changed = true;
                app.set_status(
                    format!(
                        "Found {} matches. Match 1/{} [{}].",
                        app.state.search_results.len(),
                        app.state.search_results.len(),
                        match_source_template
                    ),
                    false,
                );
            }
        }
    } else {
        app.state.error_popup = Some(format!("No matches found for:\n{match_source_template}"));
    }
}

// Helper to avoid duplication between DistanceFrom and DistanceLonLat
// Returns true if filter was successfully added, false if range was invalid
fn parse_and_add_geo_filter(
    geo_filters: &mut Vec<GeoDistanceFilter>,
    target: geo::Point<f64>,
    range_str: &str,
) -> bool {
    if let Some((min_s, max_s)) = crate::search_index::parse_range_value(range_str) {
        let min_km = min_s.parse::<f64>().unwrap_or(0.0);
        let max_km = max_s.parse::<f64>().unwrap_or(f64::MAX);

        geo_filters.push(GeoDistanceFilter::from_point(target, min_km, max_km));
        true
    } else if let Some(val) = crate::search_index::extract_number_from_string(range_str) {
        geo_filters.push(GeoDistanceFilter::from_point(target, 0.0, val));
        true
    } else {
        false
    }
}

/// Fallback EXIF checking when search index is not available
fn check_exif_criteria_fallback(
    exif_cache: &mut std::collections::HashMap<std::path::PathBuf, Vec<(String, String)>>,
    file: &crate::FileMetadata,
    criteria: &[crate::search_index::SearchCriterion],
    match_any: bool,
) -> bool {
    use crate::{exif_types::*, search_index::SearchOp};

    // Sentinel appended to a cached tag list to record that derived tags were
    // requested when it was built. The cache is keyed by path alone, so without
    // it an entry populated by a plain Make:/ISO: query gets reused by a later
    // Country:/SunAzimuth: query and reports "no match" for every file.
    const DERIVED_MARK: &str = "__derived_fetched";

    // Build tag names to fetch
    let mut tag_names: Vec<String> = vec![
        "Make",
        "Model",
        "LensModel",
        "LensMake",
        "Software",
        "Artist",
        "Copyright",
        "DateTimeOriginal",
        "ExposureTime",
        "FNumber",
        "ISO",
        "FocalLength",
        "FocalLength35mm",
    ]
    .into_iter()
    .map(String::from)
    .collect();

    // Add derived tags if needed
    let needs_derived = criteria.iter().any(|c| c.tag_id >= 0xF000);
    if needs_derived {
        tag_names.push("DerivedSunPosition".to_string());
        tag_names.push("DerivedCountry".to_string());
        tag_names.push("DerivedSubdivision".to_string());
        tag_names.push("DerivedTimezone".to_string());
    }

    // A cache entry is usable only if it was built with at least the tag set
    // this call needs.
    let cached_ok = exif_cache
        .get(&file.path)
        .map(|tags| !needs_derived || tags.iter().any(|(n, _)| n == DERIVED_MARK))
        .unwrap_or(false);

    if !cached_ok {
        let mut tags = crate::scanner::get_exif_tags(&file.path, &tag_names, false, false);
        if needs_derived {
            tags.push((DERIVED_MARK.to_string(), String::new()));
        }
        exif_cache.insert(file.path.clone(), tags);
    }

    // Borrow rather than clone: the entry lives longer than this function's use
    // of it and the cache is not touched again below.
    let Some(exif_tags) = exif_cache.get(&file.path) else {
        return false;
    };

    // Check each criterion
    for criterion in criteria {
        if !criterion.enabled {
            continue;
        }

        // Map tag_id to tag name for lookup
        let tag_name = tag_id_to_name(criterion.tag_id).unwrap_or("Unknown");
        let is_sun_altitude = tag_name.eq_ignore_ascii_case("SunAltitude")
            || tag_name.eq_ignore_ascii_case("DerivedSunAltitude");

        // Find the tag value
        let tag_value = exif_tags
            .iter()
            .find(|(name, _)| {
                name.eq_ignore_ascii_case(tag_name)
                    || (matches!(tag_name, "DerivedCountry" | "Country")
                        && (name.eq_ignore_ascii_case("Country")
                            || name.eq_ignore_ascii_case("DerivedCountry")))
                    || (matches!(tag_name, "DerivedSubdivision" | "Subdivision")
                        && (name.eq_ignore_ascii_case("Subdivision")
                            || name.eq_ignore_ascii_case("DerivedSubdivision")
                            || name.eq_ignore_ascii_case("Country")))
                    || (matches!(tag_name, "DerivedTimezone" | "Timezone")
                        && (name.eq_ignore_ascii_case("Timezone")
                            || name.eq_ignore_ascii_case("DerivedTimezone")))
                    || (matches!(
                        tag_name,
                        "DerivedSunPosition"
                            | "SunAzimuth"
                            | "SunAltitude"
                            | "DerivedSunAzimuth"
                            | "DerivedSunAltitude"
                    ) && (name.eq_ignore_ascii_case("Sun Position")
                        || name.eq_ignore_ascii_case("DerivedSunPosition")
                        || name.eq_ignore_ascii_case(tag_name)))
            })
            .map(|(_, v)| v.as_str());

        let Some(value_str) = tag_value else {
            if match_any {
                continue;
            }
            return false; // Tag not found, criterion not met
        };

        let extract_val = |s: &str| -> Option<f64> {
            if is_sun_altitude {
                // If formatted as combined "Azimuth: X°, Altitude: Y°" or two numbers,
                // extract the second number if present, otherwise fallback to the first.
                if let Some(idx) = s.to_lowercase().find("alt") {
                    crate::search_index::extract_number_from_string(&s[idx..])
                } else if let Some((_, after_comma)) = s.split_once(',') {
                    crate::search_index::extract_number_from_string(after_comma)
                } else {
                    crate::search_index::extract_number_from_string(s)
                }
            } else {
                crate::search_index::extract_number_from_string(s)
            }
        };

        // Evaluate criterion
        let matches = match &criterion.op {
            SearchOp::Equals => {
                // Try numeric equality first so formatted values match raw numbers (e.g. "f/2.8" vs "2.8").
                if let (Some(f_val), Ok(c_val)) =
                    (extract_val(value_str), criterion.value.parse::<f64>())
                {
                    (f_val - c_val).abs() < f64::EPSILON
                } else {
                    value_str.eq_ignore_ascii_case(&criterion.value)
                }
            },
            SearchOp::Contains => {
                value_str.to_lowercase().contains(&criterion.value.to_lowercase())
            },
            SearchOp::LessThan
            | SearchOp::LessOrEqual
            | SearchOp::GreaterThan
            | SearchOp::GreaterOrEqual => {
                if let (Some(file_val), Ok(crit_val)) =
                    (extract_val(value_str), criterion.value.parse::<f64>())
                {
                    let eps = f64::EPSILON;
                    match criterion.op {
                        // "Strictly Less": Ensure it's definitely smaller (not approx equal)
                        SearchOp::LessThan => file_val < crit_val - eps,

                        // "Less or Equal": Allow it to be slightly larger (approx equal)
                        SearchOp::LessOrEqual => file_val < crit_val + eps,

                        // "Strictly Greater": Ensure it's definitely larger
                        SearchOp::GreaterThan => file_val > crit_val + eps,

                        // "Greater or Equal": Allow it to be slightly smaller
                        SearchOp::GreaterOrEqual => file_val > crit_val - eps,

                        _ => false,
                    }
                } else {
                    false
                }
            },
            SearchOp::Between => {
                if let (Some(file_val), Ok(min_val), Some(max_str)) =
                    (extract_val(value_str), criterion.value.parse::<f64>(), &criterion.value2)
                {
                    if let Ok(max_val) = max_str.parse::<f64>() {
                        let eps = f64::EPSILON;
                        file_val > min_val - eps && file_val < max_val + eps
                    } else {
                        false
                    }
                } else {
                    false
                }
            },
            SearchOp::Regex => {
                if let Ok(re) =
                    regex::RegexBuilder::new(&criterion.value).case_insensitive(true).build()
                {
                    re.is_match(value_str)
                } else {
                    false
                }
            },
        };

        if match_any {
            if matches {
                return true;
            }
        } else if !matches {
            return false; // AND logic - all criteria must match
        }
    }

    !match_any
}

/// Render the session-scoped Batch Rename dialog (`R` with tags/marks, or `Shift+R` anytime).
fn render_batch_rename_dialog(app: &mut GuiApp, ctx: &egui::Context) {
    if app.batch_rename.show_result_view && app.batch_rename.last_report.is_some() {
        render_batch_rename_result_view(app, ctx);
        return;
    }

    use super::batch_rename::{
        BatchRenameSort, ExtCaseMode, NumberingScope, RenameBucket, StemMode, TAG_COUNT,
        ZeroPadMode, plan_batch_rename, tag_color,
    };

    // Drain any completed background thumbnail decodes before drawing.
    app.batch_rename.poll_thumbs(ctx);

    let mut execute_now = false;
    let mut save_rules_only = false;
    let mut clear_all_tags = false;
    let mut clear_single_tag: Option<u8> = None;
    let mut switch_to_single_rename = false;
    let mut undo_last_clicked = false;
    let mut open_last_report = false;
    let mut reset_manual_order = false;
    let mut reassign_row_tag: Option<(std::path::PathBuf, u8)> = None;
    let mut untag_row_path: Option<std::path::PathBuf> = None;
    let mut nudge_row_order: Option<(
        RenameBucket,
        std::path::PathBuf,
        isize,
        Vec<std::path::PathBuf>,
    )> = None;
    let mut thumb_to_request: Option<std::path::PathBuf> = None;
    let mut save_single_prefix: Option<String> = None;
    let mut save_all_prefixes = false;
    let mut delete_saved_prefix: Option<String> = None;

    let tag_counts = app.batch_rename.tag_counts();
    let marked_only_count = app
        .state
        .marked_for_deletion
        .iter()
        .filter(|p| !app.batch_rename.tags.contains_key(*p))
        .count();

    // Determine which tag input should receive initial focus when opening the dialog.
    let focus_target_tag: Option<u8> = (1..=TAG_COUNT as u8)
        .find(|&t| {
            let count =
                t.checked_sub(1).and_then(|i| tag_counts.get(usize::from(i)).copied()).unwrap_or(0);
            count > 0 && app.batch_rename.prefix_for_tag(t).trim().is_empty()
        })
        .or_else(|| {
            (1..=TAG_COUNT as u8).find(|&t| {
                let count = t
                    .checked_sub(1)
                    .and_then(|i| tag_counts.get(usize::from(i)).copied())
                    .unwrap_or(0);
                count > 0
            })
        })
        .or(Some(1));

    let mut executed_plan = None;

    egui::Window::new("Batch Rename (Session Rules)")
        .collapsible(false)
        .resizable(true)
        .default_width(1020.0)
        .min_width(740.0)
        .show(ctx, |ui| {
            ui.label(
                egui::RichText::new(
                    "Session-only rules (save reusable prefixes to phdupes.toml below). Tag files with Alt+1..5 (Alt+0 clears) or Ctrl+A for bulk tag.",
                )
                .small()
                .weak(),
            );
            ui.separator();

            // --- 1. Formatting & Numbering Rules ---
            egui::Grid::new("batch_rename_rules_grid")
                .num_columns(2)
                .spacing([12.0, 6.0])
                .show(ui, |ui| {
                    ui.label("Stem mode:");
                    ui.horizontal_wrapped(|ui| {
                        ui.radio_value(
                            &mut app.batch_rename.rules.stem_mode,
                            StemMode::ReplaceStem,
                            "Replace (<prefix>_1.ext)",
                        );
                        ui.radio_value(
                            &mut app.batch_rename.rules.stem_mode,
                            StemMode::KeepStem,
                            "Keep (<prefix>_<orig>_1.ext)",
                        );
                        ui.radio_value(
                            &mut app.batch_rename.rules.stem_mode,
                            StemMode::KeepStemBeforePrefix,
                            "Keep (<orig>_<prefix>_1.ext)",
                        );
                    });
                    ui.end_row();

                    ui.label("Numbering order:");
                    ui.horizontal(|ui| {
                        let prev_sort = app.batch_rename.rules.sort_order;
                        egui::ComboBox::from_id_salt("batch_rename_sort_combo")
                            .selected_text(app.batch_rename.rules.sort_order.label())
                            .width(340.0)
                            .show_ui(ui, |ui| {
                                for sort_opt in BatchRenameSort::ALL {
                                    ui.selectable_value(
                                        &mut app.batch_rename.rules.sort_order,
                                        sort_opt,
                                        sort_opt.label(),
                                    );
                                }
                            });
                        if app.batch_rename.rules.sort_order != prev_sort {
                            app.batch_rename.manual_order_overrides.clear();
                        }
                        if !app.batch_rename.manual_order_overrides.is_empty()
                            && ui
                                .small_button("Reset manual order")
                                .on_hover_text("Discard manual up/down row overrides")
                                .clicked()
                        {
                            reset_manual_order = true;
                        }
                    });
                    ui.end_row();

                    ui.label("Suffix & ext:");
                    ui.horizontal_wrapped(|ui| {
                        ui.label("Separator:");
                        ui.add(
                            egui::TextEdit::singleline(&mut app.batch_rename.rules.separator)
                                .desired_width(40.0),
                        );
                        ui.add_space(6.0);
                        ui.label("Start #:");
                        ui.add(
                            egui::DragValue::new(&mut app.batch_rename.rules.start_number)
                                .range(0..=999_999),
                        );
                        ui.add_space(6.0);
                        ui.label("Zero-pad:");
                        egui::ComboBox::from_id_salt("batch_rename_pad_combo")
                            .selected_text(app.batch_rename.rules.zero_pad.label())
                            .width(165.0)
                            .show_ui(ui, |ui| {
                                for choice in ZeroPadMode::CHOICES {
                                    ui.selectable_value(
                                        &mut app.batch_rename.rules.zero_pad,
                                        choice,
                                        choice.label(),
                                    );
                                }
                            });
                        ui.add_space(6.0);
                        ui.label("Ext:");
                        egui::ComboBox::from_id_salt("batch_rename_ext_combo")
                            .selected_text(app.batch_rename.rules.ext_case.label())
                            .width(92.0)
                            .show_ui(ui, |ui| {
                                for choice in ExtCaseMode::ALL {
                                    ui.selectable_value(
                                        &mut app.batch_rename.rules.ext_case,
                                        choice,
                                        choice.label(),
                                    );
                                }
                            });
                    });
                    ui.end_row();

                    if app.batch_rename.rules.stem_mode != StemMode::ReplaceStem {
                        ui.label("Stem cleanup:");
                        ui.horizontal_wrapped(|ui| {
                            ui.label("Find:");
                            ui.add(
                                egui::TextEdit::singleline(&mut app.batch_rename.rules.stem_find)
                                    .hint_text("e.g. IMG_")
                                    .desired_width(110.0),
                            );
                            ui.label("Replace:");
                            ui.add(
                                egui::TextEdit::singleline(
                                    &mut app.batch_rename.rules.stem_replace,
                                )
                                .hint_text("(empty = strip)")
                                .desired_width(110.0),
                            );
                            ui.checkbox(
                                &mut app.batch_rename.rules.replace_spaces_with_sep,
                                "Spaces -> separator",
                            );
                        });
                        ui.end_row();
                    }

                    ui.label("Options:");
                    ui.horizontal_wrapped(|ui| {
                        ui.checkbox(
                            &mut app.batch_rename.rules.suffix_single_file,
                            "Suffix when 1 file",
                        );
                        ui.checkbox(
                            &mut app.batch_rename.rules.clear_tags_after_rename,
                            "Clear tags after rename",
                        );
                        ui.checkbox(
                            &mut app.batch_rename.rules.auto_continue_numbering,
                            "Auto-continue numbering",
                        )
                        .on_hover_text(
                            "Start numbering after the highest existing matching suffix in the folder",
                        );
                        ui.checkbox(
                            &mut app.batch_rename.show_tag_legend_hud,
                            "Show tag legend HUD",
                        )
                        .on_hover_text(
                            "Show defined tag prefixes in a compact top-right HUD after closing this dialog",
                        );
                    });
                    ui.end_row();
                });

            ui.separator();

            // --- 2. Category Tag Prefixes ([1]..[5] + optional [M]) ---
            // Full-width horizontal rows so each prefix TextEdit spans the entire remaining row width.
            let include_marked_for_save =
                marked_only_count > 0 && app.batch_rename.include_space_marked;
            let has_unsaved_prefixes =
                app.batch_rename.has_unsaved_row_prefixes(include_marked_for_save);
            ui.horizontal_wrapped(|ui| {
                ui.strong("Category Prefixes");
                ui.add_space(8.0);
                ui.checkbox(&mut app.batch_rename.show_unused_tags, "Show all tags [1..5]");
                ui.add_space(8.0);
                if ui
                    .add_enabled(
                        has_unsaved_prefixes,
                        egui::Button::new("Save all to phdupes.toml"),
                    )
                    .on_hover_text(
                        "Save all non-empty category prefixes into [rename].prefixes in phdupes.toml",
                    )
                    .clicked()
                {
                    save_all_prefixes = true;
                }
                ui.add_space(10.0);
                ui.label(
                    egui::RichText::new("Tokens: {date}  {year}  {ym}  {dir}  {camera}")
                        .small()
                        .weak(),
                );
            });
            ui.add_space(4.0);

            let saved_prefixes_snapshot = app.batch_rename.saved_prefixes.clone();
            let mut selected_preset: Option<(RenameBucket, String)> = None;
            let picker_col_w = 72.0;
            let save_col_w = 48.0;
            let clear_col_w = 56.0;
            for tag in 1..=TAG_COUNT as u8 {
                let count = tag
                    .checked_sub(1)
                    .and_then(|i| tag_counts.get(usize::from(i)).copied())
                    .unwrap_or(0);
                if count == 0 && !app.batch_rename.show_unused_tags {
                    continue;
                }

                ui.horizontal(|ui| {
                    ui.add_sized(
                        [28.0, 20.0],
                        egui::Label::new(
                            egui::RichText::new(format!("[{tag}]"))
                                .family(egui::FontFamily::Monospace)
                                .strong()
                                .color(tag_color(tag)),
                        ),
                    );
                    ui.add_sized(
                        [74.0, 20.0],
                        egui::Label::new(
                            egui::RichText::new(format!("{count} file(s)")).small().weak(),
                        ),
                    );

                    let spacing = ui.spacing().item_spacing.x;
                    let edit_w = (ui.available_width()
                        - picker_col_w
                        - save_col_w
                        - clear_col_w
                        - spacing * 3.0)
                        .max(140.0);
                    let bucket = RenameBucket::Tag(tag);
                    if let Some(prefix_buf) = app.batch_rename.prefix_for_bucket_mut(bucket) {
                        let resp = ui.add(
                            egui::TextEdit::singleline(prefix_buf)
                                .hint_text(format!("prefix for tag {tag}..."))
                                .desired_width(edit_w),
                        );
                        if !app.batch_rename.focus_requested && focus_target_tag == Some(tag) {
                            resp.request_focus();
                            app.batch_rename.focus_requested = true;
                        }
                    }

                    ui.push_id(("rename_preset_picker", tag), |ui| {
                        ui.add_enabled_ui(!saved_prefixes_snapshot.is_empty(), |ui| {
                            let menu_resp = ui.menu_button("Presets", |ui| {
                                egui::ScrollArea::vertical().max_height(240.0).show(ui, |ui| {
                                    for preset in &saved_prefixes_snapshot {
                                        ui.horizontal(|ui| {
                                            if ui.button(preset).clicked() {
                                                selected_preset = Some((bucket, preset.clone()));
                                                ui.close();
                                            }
                                            if ui
                                                .small_button("×")
                                                .on_hover_text("Remove from phdupes.toml")
                                                .clicked()
                                            {
                                                delete_saved_prefix = Some(preset.clone());
                                            }
                                        });
                                    }
                                });
                            });
                            if saved_prefixes_snapshot.is_empty() {
                                menu_resp.response.on_disabled_hover_text(
                                    "No saved prefixes in [rename].prefixes yet",
                                );
                            }
                        });
                    });

                    let current_raw = app.batch_rename.prefix_for_bucket(bucket).to_string();
                    let already_saved = app.batch_rename.is_prefix_saved(&current_raw);
                    let can_save = !current_raw.trim().is_empty() && !already_saved;
                    let save_btn = ui.add_enabled(
                        can_save,
                        egui::Button::new("Save").min_size(egui::vec2(save_col_w, 20.0)),
                    );
                    let save_hover = if already_saved {
                        "Already saved in phdupes.toml"
                    } else {
                        "Save prefix to [rename].prefixes in phdupes.toml"
                    };
                    if save_btn.on_hover_text(save_hover).clicked() {
                        save_single_prefix = Some(current_raw);
                    }

                    let clear_btn = ui.add_enabled(
                        count > 0,
                        egui::Button::new("Clear").min_size(egui::vec2(clear_col_w, 20.0)),
                    );
                    if clear_btn.on_hover_text(format!("Untag all files in [{tag}]")).clicked() {
                        clear_single_tag = Some(tag);
                    }
                });
            }

            if marked_only_count > 0 {
                ui.horizontal(|ui| {
                    ui.checkbox(&mut app.batch_rename.include_space_marked, "");
                    ui.add_sized(
                        [82.0, 20.0],
                        egui::Label::new(
                            egui::RichText::new(format!("[M] {marked_only_count} marked"))
                                .color(egui::Color32::MAGENTA),
                        ),
                    );
                    let marked_enabled = app.batch_rename.include_space_marked;
                    let spacing = ui.spacing().item_spacing.x;
                    let edit_w = (ui.available_width()
                        - picker_col_w
                        - save_col_w
                        - clear_col_w
                        - spacing * 3.0)
                        .max(140.0);
                    ui.add_enabled(
                        marked_enabled,
                        egui::TextEdit::singleline(&mut app.batch_rename.marked_prefix)
                            .hint_text("prefix for [M] marked...")
                            .desired_width(edit_w),
                    );

                    ui.push_id("rename_preset_picker_marked", |ui| {
                        ui.add_enabled_ui(
                            marked_enabled && !saved_prefixes_snapshot.is_empty(),
                            |ui| {
                                let menu_resp = ui.menu_button("Presets", |ui| {
                                    egui::ScrollArea::vertical().max_height(240.0).show(
                                        ui,
                                        |ui| {
                                            for preset in &saved_prefixes_snapshot {
                                                ui.horizontal(|ui| {
                                                    if ui.button(preset).clicked() {
                                                        selected_preset = Some((
                                                            RenameBucket::Marked,
                                                            preset.clone(),
                                                        ));
                                                        ui.close();
                                                    }
                                                    if ui
                                                        .small_button("×")
                                                        .on_hover_text("Remove from phdupes.toml")
                                                        .clicked()
                                                    {
                                                        delete_saved_prefix = Some(preset.clone());
                                                    }
                                                });
                                            }
                                        },
                                    );
                                });
                                if saved_prefixes_snapshot.is_empty() {
                                    menu_resp.response.on_disabled_hover_text(
                                        "No saved prefixes in [rename].prefixes yet",
                                    );
                                }
                            },
                        );
                    });

                    let current_raw = app.batch_rename.marked_prefix.clone();
                    let already_saved = app.batch_rename.is_prefix_saved(&current_raw);
                    let can_save = marked_enabled && !current_raw.trim().is_empty() && !already_saved;
                    let save_btn = ui.add_enabled(
                        can_save,
                        egui::Button::new("Save").min_size(egui::vec2(save_col_w, 20.0)),
                    );
                    let save_hover = if already_saved {
                        "Already saved in phdupes.toml"
                    } else {
                        "Save prefix to [rename].prefixes in phdupes.toml"
                    };
                    if save_btn.on_hover_text(save_hover).clicked() {
                        save_single_prefix = Some(current_raw);
                    }

                    ui.add_space(clear_col_w);
                });
            }

            if let Some((bucket, preset)) = selected_preset
                && let Some(buf) = app.batch_rename.prefix_for_bucket_mut(bucket)
            {
                *buf = preset;
            }

            // Recompute live plan after any rule or prefix edit above.
            let mut plan = plan_batch_rename(
                &mut app.batch_rename,
                &app.state.groups,
                &app.state.marked_for_deletion,
                &app.stack_state,
            );

            if plan.spans_multiple_dirs
                || app.batch_rename.rules.scope == NumberingScope::PerTagAndDir
            {
                let mut per_dir = app.batch_rename.rules.scope == NumberingScope::PerTagAndDir;
                if ui
                    .checkbox(&mut per_dir, "Reset numbering per folder (files span multiple dirs)")
                    .changed()
                {
                    app.batch_rename.rules.scope = if per_dir {
                        NumberingScope::PerTagAndDir
                    } else {
                        NumberingScope::PerTag
                    };
                    plan = plan_batch_rename(
                        &mut app.batch_rename,
                        &app.state.groups,
                        &app.state.marked_for_deletion,
                        &app.stack_state,
                    );
                }
            }

            if let Some(ref err) = plan.global_error {
                ui.add_space(4.0);
                ui.colored_label(egui::Color32::RED, err);
            }
            for (_, msg) in &plan.bucket_errors {
                ui.colored_label(egui::Color32::from_rgb(255, 165, 60), msg);
            }

            ui.separator();

            // --- 3. Live Preview Table + Dedicated Right-Hand Image Preview Pane ---
            ui.horizontal(|ui| {
                ui.strong(format!(
                    "Preview ({} file(s), {} change(s))",
                    plan.items.len(),
                    plan.total_changes
                ));
                if plan.conflict_count > 0 {
                    ui.colored_label(
                        egui::Color32::RED,
                        format!("— {} conflict(s)!", plan.conflict_count),
                    );
                }
                if !plan.items.is_empty() {
                    ui.label(
                        egui::RichText::new("  (hover a row to preview; click 1..5 to switch tag)")
                            .small()
                            .weak(),
                    );
                }
            });
            ui.add_space(4.0);

            if plan.items.is_empty() {
                ui.label(
                    egui::RichText::new(
                        "No files tagged yet. Define prefixes above, click 'Save Rules Only' (Esc), and tag files with Alt+1..5 (or mark with Space).",
                    )
                    .weak(),
                );
            } else {
                // Keep sticky preview valid: default to first planned item if unset or removed.
                let current_preview_valid = app
                    .batch_rename
                    .preview_path
                    .as_deref()
                    .is_some_and(|p| plan.items.iter().any(|it| it.old_path.as_path() == p));
                if !current_preview_valid {
                    app.batch_rename.preview_path =
                        plan.items.first().map(|it| it.old_path.clone());
                }

                let total_w = ui.available_width();
                let preview_pane_w = 300.0f32.min((total_w * 0.34).max(240.0));
                let table_w = (total_w - preview_pane_w - 12.0).max(420.0);
                let hover_pos = ctx.input(|i| i.pointer.hover_pos());
                let mut hovered_path: Option<std::path::PathBuf> = None;

                // Fixed 3-column layout inside the rename table so `Original` and right-justified
                // `New Name` start at the exact same horizontal positions on every row and never
                // overlap even with very long filenames.
                let inner_row_w = (table_w - 22.0).max(380.0);
                let controls_col_w = 166.0f32;
                let arrow_col_w = 18.0f32;
                let col_gaps = 18.0f32;
                let names_budget = (inner_row_w - controls_col_w - arrow_col_w - col_gaps).max(160.0);
                let orig_col_w = (names_budget * 0.48).max(80.0);
                let new_col_w = (names_budget - orig_col_w).max(80.0);

                ui.horizontal_top(|ui| {
                    // Left: aligned 3-column rename rows with inline [1..5][x] + up/down controls.
                    ui.vertical(|ui| {
                        ui.set_width(table_w);

                        // Fixed column header matching row column widths.
                        egui::Frame::new()
                            .inner_margin(egui::Margin::symmetric(4, 1))
                            .show(ui, |ui| {
                                ui.horizontal(|ui| {
                                    ui.spacing_mut().item_spacing.x = 6.0;
                                    ui.allocate_ui_with_layout(
                                        egui::vec2(controls_col_w, 16.0),
                                        egui::Layout::left_to_right(egui::Align::Center),
                                        |ui| {
                                            ui.label(
                                                egui::RichText::new("Tag / Order").small().strong(),
                                            );
                                        },
                                    );
                                    ui.allocate_ui_with_layout(
                                        egui::vec2(orig_col_w, 16.0),
                                        egui::Layout::left_to_right(egui::Align::Center),
                                        |ui| {
                                            ui.label(
                                                egui::RichText::new("Original").small().strong(),
                                            );
                                        },
                                    );
                                    ui.allocate_ui_with_layout(
                                        egui::vec2(arrow_col_w, 16.0),
                                        egui::Layout::centered_and_justified(
                                            egui::Direction::LeftToRight,
                                        ),
                                        |ui| {
                                            ui.label(egui::RichText::new("->").small().weak());
                                        },
                                    );
                                    ui.allocate_ui_with_layout(
                                        egui::vec2(new_col_w, 16.0),
                                        egui::Layout::right_to_left(egui::Align::Center),
                                        |ui| {
                                            ui.label(
                                                egui::RichText::new("New Name").small().strong(),
                                            );
                                        },
                                    );
                                });
                            });

                        egui::ScrollArea::vertical()
                            .id_salt("batch_rename_preview_scroll")
                            .max_height(315.0)
                            .auto_shrink([false, true])
                            .show(ui, |ui| {
                                ui.set_width(table_w - 14.0);
                                ui.spacing_mut().item_spacing.y = 2.0;

                                for (row_idx, item) in plan.items.iter().enumerate() {
                                    let is_previewed = app.batch_rename.preview_path.as_deref()
                                        == Some(item.old_path.as_path());
                                    let row_bg = if is_previewed {
                                        egui::Color32::from_rgba_unmultiplied(45, 95, 135, 90)
                                    } else if row_idx % 2 == 1 {
                                        egui::Color32::from_white_alpha(7)
                                    } else {
                                        egui::Color32::TRANSPARENT
                                    };

                                    let row_resp = egui::Frame::new()
                                        .fill(row_bg)
                                        .corner_radius(3.0)
                                        .inner_margin(egui::Margin::symmetric(4, 2))
                                        .show(ui, |ui| {
                                            ui.horizontal(|ui| {
                                                ui.spacing_mut().item_spacing.x = 6.0;

                                                // Column 1: fixed-width inline [1..5][x] + up/down
                                                ui.allocate_ui_with_layout(
                                                    egui::vec2(controls_col_w, 20.0),
                                                    egui::Layout::left_to_right(
                                                        egui::Align::Center,
                                                    ),
                                                    |ui| {
                                                        ui.spacing_mut().item_spacing.x = 2.0;
                                                        for t in 1..=TAG_COUNT as u8 {
                                                            let active =
                                                                item.bucket == RenameBucket::Tag(t);
                                                            let col = tag_color(t);
                                                            let fill = if active {
                                                                col.gamma_multiply(0.35)
                                                            } else {
                                                                egui::Color32::TRANSPARENT
                                                            };
                                                            let stroke = if active {
                                                                egui::Stroke::new(1.0, col)
                                                            } else {
                                                                egui::Stroke::new(
                                                                    0.5,
                                                                    egui::Color32::from_white_alpha(
                                                                        30,
                                                                    ),
                                                                )
                                                            };
                                                            let text_col = if active {
                                                                egui::Color32::WHITE
                                                            } else {
                                                                col.gamma_multiply(0.75)
                                                            };
                                                            let btn = egui::Button::new(
                                                                egui::RichText::new(format!("{t}"))
                                                                    .size(10.0)
                                                                    .family(
                                                                        egui::FontFamily::Monospace,
                                                                    )
                                                                    .strong()
                                                                    .color(text_col),
                                                            )
                                                            .fill(fill)
                                                            .stroke(stroke)
                                                            .min_size(egui::vec2(17.0, 17.0));
                                                            let pref = app
                                                                .batch_rename
                                                                .prefix_for_tag(t)
                                                                .trim();
                                                            let tip = if pref.is_empty() {
                                                                format!("Switch to tag [{t}]")
                                                            } else {
                                                                format!(
                                                                    "Switch to tag [{t}] ({pref})"
                                                                )
                                                            };
                                                            if ui
                                                                .add(btn)
                                                                .on_hover_text(tip)
                                                                .clicked()
                                                            {
                                                                reassign_row_tag = Some((
                                                                    item.old_path.clone(),
                                                                    t,
                                                                ));
                                                            }
                                                        }

                                                        if matches!(
                                                            item.bucket,
                                                            RenameBucket::Tag(_)
                                                        ) {
                                                            let x_btn = egui::Button::new(
                                                                egui::RichText::new("×")
                                                                    .size(10.0)
                                                                    .color(
                                                                        egui::Color32::from_rgb(
                                                                            220, 120, 120,
                                                                        ),
                                                                    ),
                                                            )
                                                            .fill(egui::Color32::TRANSPARENT)
                                                            .stroke(egui::Stroke::new(
                                                                0.5,
                                                                egui::Color32::from_white_alpha(25),
                                                            ))
                                                            .min_size(egui::vec2(17.0, 17.0));
                                                            if ui
                                                                .add(x_btn)
                                                                .on_hover_text("Untag file")
                                                                .clicked()
                                                            {
                                                                untag_row_path =
                                                                    Some(item.old_path.clone());
                                                            }
                                                        } else {
                                                            ui.add_sized(
                                                                [17.0, 17.0],
                                                                egui::Label::new(
                                                                    egui::RichText::new("M")
                                                                        .size(10.0)
                                                                        .family(
                                                                            egui::FontFamily::Monospace,
                                                                        )
                                                                        .strong()
                                                                        .color(
                                                                            egui::Color32::MAGENTA,
                                                                        ),
                                                                ),
                                                            );
                                                        }

                                                        ui.add_space(4.0);
                                                        let can_up = item.unit_index > 0;
                                                        let can_down = item
                                                            .unit_index
                                                            .saturating_add(1)
                                                            < item.unit_count;
                                                        let up_btn = ui
                                                            .add_enabled(
                                                                can_up,
                                                                egui::Button::new(
                                                                    egui::RichText::new("^")
                                                                        .size(10.0)
                                                                        .family(
                                                                            egui::FontFamily::Monospace,
                                                                        ),
                                                                )
                                                                .min_size(egui::vec2(16.0, 17.0)),
                                                            )
                                                            .on_hover_text(
                                                                "Move earlier in numbering order",
                                                            );
                                                        let dn_btn = ui
                                                            .add_enabled(
                                                                can_down,
                                                                egui::Button::new(
                                                                    egui::RichText::new("v")
                                                                        .size(10.0)
                                                                        .family(
                                                                            egui::FontFamily::Monospace,
                                                                        ),
                                                                )
                                                                .min_size(egui::vec2(16.0, 17.0)),
                                                            )
                                                            .on_hover_text(
                                                                "Move later in numbering order",
                                                            );

                                                        if up_btn.clicked() || dn_btn.clicked() {
                                                            let delta = if up_btn.clicked() {
                                                                -1
                                                            } else {
                                                                1
                                                            };
                                                            let mut cur_order: Vec<
                                                                std::path::PathBuf,
                                                            > = Vec::new();
                                                            for it in &plan.items {
                                                                if it.bucket == item.bucket
                                                                    && !cur_order.contains(
                                                                        &it.unit_rep_path,
                                                                    )
                                                                {
                                                                    cur_order.push(
                                                                        it.unit_rep_path.clone(),
                                                                    );
                                                                }
                                                            }
                                                            nudge_row_order = Some((
                                                                item.bucket,
                                                                item.unit_rep_path.clone(),
                                                                delta,
                                                                cur_order,
                                                            ));
                                                        }
                                                    },
                                                );

                                                let old_name = item
                                                    .old_path
                                                    .file_name()
                                                    .unwrap_or_default()
                                                    .to_string_lossy();
                                                let new_name = item
                                                    .new_path
                                                    .file_name()
                                                    .unwrap_or_default()
                                                    .to_string_lossy();

                                                // Column 2: Original filename (fixed width, ellipsized)
                                                ui.allocate_ui_with_layout(
                                                    egui::vec2(orig_col_w, 20.0),
                                                    egui::Layout::left_to_right(
                                                        egui::Align::Center,
                                                    ),
                                                    |ui| {
                                                        ui.add(
                                                            egui::Label::new(
                                                                egui::RichText::new(
                                                                    old_name.as_ref(),
                                                                )
                                                                .family(
                                                                    egui::FontFamily::Monospace,
                                                                ),
                                                            )
                                                            .truncate(),
                                                        );
                                                    },
                                                );

                                                // Column 3a: Fixed-X arrow
                                                ui.allocate_ui_with_layout(
                                                    egui::vec2(arrow_col_w, 20.0),
                                                    egui::Layout::centered_and_justified(
                                                        egui::Direction::LeftToRight,
                                                    ),
                                                    |ui| {
                                                        ui.label(egui::RichText::new("->").weak());
                                                    },
                                                );

                                                let new_color = if item.error.is_some() {
                                                    egui::Color32::RED
                                                } else if item.old_path == item.new_path {
                                                    ui.visuals().weak_text_color()
                                                } else {
                                                    egui::Color32::from_rgb(120, 230, 140)
                                                };

                                                // Column 3b: Right-justified New Name inside exact
                                                // aligned column bounds (truncated cleanly, never
                                                // overlaps Original).
                                                ui.allocate_ui_with_layout(
                                                    egui::vec2(new_col_w, 20.0),
                                                    egui::Layout::right_to_left(
                                                        egui::Align::Center,
                                                    ),
                                                    |ui| {
                                                        if let Some(ref err) = item.error {
                                                            ui.label(
                                                                egui::RichText::new("!")
                                                                    .strong()
                                                                    .color(egui::Color32::RED),
                                                            )
                                                            .on_hover_text(err.message());
                                                        }
                                                        ui.add(
                                                            egui::Label::new(
                                                                egui::RichText::new(
                                                                    new_name.as_ref(),
                                                                )
                                                                .family(
                                                                    egui::FontFamily::Monospace,
                                                                )
                                                                .color(new_color),
                                                            )
                                                            .truncate(),
                                                        );
                                                    },
                                                );
                                            });
                                        });

                                    if let Some(pos) = hover_pos
                                        && row_resp.response.rect.contains(pos)
                                    {
                                        hovered_path = Some(item.old_path.clone());
                                    }
                                }
                            });
                    });

                    if let Some(hp) = hovered_path {
                        app.batch_rename.preview_path = Some(hp);
                    }

                    // Right: dedicated sticky ~300px thumbnail + metadata preview pane.
                    ui.vertical(|ui| {
                        ui.set_width(preview_pane_w);
                        egui::Frame::group(ui.style())
                            .inner_margin(egui::Margin::same(8))
                            .show(ui, |ui| {
                                ui.set_width(preview_pane_w - 18.0);
                                let preview_item = app
                                    .batch_rename
                                    .preview_path
                                    .as_deref()
                                    .and_then(|p| {
                                        plan.items.iter().find(|it| it.old_path.as_path() == p)
                                    })
                                    .or_else(|| plan.items.first());

                                let Some(item) = preview_item else {
                                    ui.centered_and_justified(|ui| {
                                        ui.label(egui::RichText::new("No preview").weak());
                                    });
                                    return;
                                };

                                // Prefer existing orientation-1 main caches for instant display;
                                // otherwise use the async EXIF-oriented thumbnail cache.
                                let tex_handle: Option<&egui::TextureHandle> =
                                    if item.orientation <= 1 {
                                        app.raw_cache
                                            .get(&item.old_path)
                                            .or_else(|| {
                                                app.animation_cache
                                                    .get(&item.old_path)
                                                    .and_then(|a| a.frames.first())
                                            })
                                            .or_else(|| {
                                                app.batch_rename.cached_thumb(&item.old_path)
                                            })
                                    } else {
                                        app.batch_rename.cached_thumb(&item.old_path)
                                    };

                                let img_box_w = (preview_pane_w - 20.0).max(160.0);
                                let img_box_h = 205.0f32;

                                ui.allocate_ui_with_layout(
                                    egui::vec2(img_box_w, img_box_h),
                                    egui::Layout::centered_and_justified(
                                        egui::Direction::TopDown,
                                    ),
                                    |ui| {
                                        if let Some(tex) = tex_handle {
                                            let tex_size = tex.resolution_vec2();
                                            if tex_size.x > 0.0 && tex_size.y > 0.0 {
                                                let scale = (img_box_w / tex_size.x)
                                                    .min(img_box_h / tex_size.y)
                                                    .min(1.0);
                                                let draw_size = tex_size * scale;
                                                ui.add(egui::Image::from_texture((
                                                    tex.id(),
                                                    draw_size,
                                                )));
                                            }
                                        } else if let Some(err_msg) =
                                            app.batch_rename.thumb_error(&item.old_path)
                                        {
                                            ui.colored_label(
                                                egui::Color32::from_rgb(230, 110, 110),
                                                format!("Preview unavailable:\n{err_msg}"),
                                            );
                                        } else {
                                            thumb_to_request = Some(item.old_path.clone());
                                            ui.horizontal(|ui| {
                                                ui.spinner();
                                                ui.label(
                                                    egui::RichText::new("Loading preview...")
                                                        .small()
                                                        .weak(),
                                                );
                                            });
                                        }
                                    },
                                );

                                ui.separator();

                                // Compact metadata caption
                                let old_name = item
                                    .old_path
                                    .file_name()
                                    .unwrap_or_default()
                                    .to_string_lossy();
                                let new_name = item
                                    .new_path
                                    .file_name()
                                    .unwrap_or_default()
                                    .to_string_lossy();

                                ui.horizontal_wrapped(|ui| {
                                    ui.label(
                                        egui::RichText::new(item.bucket.label())
                                            .size(11.0)
                                            .family(egui::FontFamily::Monospace)
                                            .strong()
                                            .color(item.bucket.color()),
                                    );
                                    ui.label(
                                        egui::RichText::new(old_name.as_ref())
                                            .size(11.0)
                                            .family(egui::FontFamily::Monospace),
                                    );
                                });

                                let new_col = if item.error.is_some() {
                                    egui::Color32::RED
                                } else if item.old_path == item.new_path {
                                    ui.visuals().weak_text_color()
                                } else {
                                    egui::Color32::from_rgb(120, 230, 140)
                                };
                                ui.label(
                                    egui::RichText::new(format!("-> {new_name}"))
                                        .size(11.0)
                                        .family(egui::FontFamily::Monospace)
                                        .color(new_col),
                                );

                                let res_str = item
                                    .resolution
                                    .map_or_else(|| "?x?".to_string(), |(w, h)| format!("{w}x{h}"));
                                let size_str = if item.size < 1024 {
                                    format!("{} B", item.size)
                                } else if item.size < 1_048_576 {
                                    format!("{:.1} KiB", item.size as f64 / 1024.0)
                                } else {
                                    format!("{:.2} MiB", item.size as f64 / 1_048_576.0)
                                };
                                ui.label(
                                    egui::RichText::new(format!("{res_str}  •  {size_str}"))
                                        .small()
                                        .weak(),
                                );
                                ui.label(
                                    egui::RichText::new(&item.timestamp_label).small().weak(),
                                );
                                if !item.sort_hint.is_empty()
                                    && item.sort_hint != item.timestamp_label
                                {
                                    ui.label(
                                        egui::RichText::new(format!("Sort key: {}", item.sort_hint))
                                            .small()
                                            .weak(),
                                    );
                                }
                                if plan.spans_multiple_dirs
                                    && let Some(dir_name) =
                                        item.old_path.parent().and_then(|p| p.file_name())
                                {
                                    ui.label(
                                        egui::RichText::new(format!(
                                            "Folder: {}",
                                            dir_name.to_string_lossy()
                                        ))
                                        .small()
                                        .weak(),
                                    );
                                }

                                if let Some(ref err) = item.error {
                                    ui.colored_label(
                                        egui::Color32::RED,
                                        egui::RichText::new(err.message()).small(),
                                    );
                                }
                            });
                    });
                });
            }

            ui.separator();

            // --- 4. Footer Actions ---
            let can_exec = plan.can_execute();
            if can_exec
                && ctx.input(|i| {
                    (i.modifiers.ctrl || i.modifiers.command) && i.key_pressed(egui::Key::Enter)
                })
            {
                execute_now = true;
            }

            ui.horizontal_wrapped(|ui| {
                if ui
                    .add_enabled(
                        can_exec,
                        egui::Button::new(format!(
                            "Rename {} file(s) (Ctrl+Enter)",
                            plan.total_changes
                        )),
                    )
                    .clicked()
                {
                    execute_now = true;
                }
                if ui.button("Save Rules Only (Esc)").clicked() {
                    save_rules_only = true;
                }
                if app.batch_rename.has_any_tags() && ui.button("Clear All Tags").clicked() {
                    clear_all_tags = true;
                }
                if app.batch_rename.can_undo() {
                    let n = app.batch_rename.undo_count();
                    if ui
                        .button(
                            egui::RichText::new(format!("Undo Last ({n})"))
                                .color(egui::Color32::from_rgb(255, 200, 110)),
                        )
                        .clicked()
                    {
                        undo_last_clicked = true;
                    }
                }
                if app.batch_rename.last_report.is_some()
                    && ui.button("Last Report / Zero-Pad...").clicked()
                {
                    open_last_report = true;
                }
                if app.state.get_current_image_path().is_some()
                    && ui
                        .button("Single File Rename...")
                        .on_hover_text(
                            "Close batch rename and rename only the currently selected file",
                        )
                        .clicked()
                {
                    switch_to_single_rename = true;
                }
            });

            if execute_now && can_exec {
                executed_plan = Some(plan);
            }
        });

    if reset_manual_order {
        app.batch_rename.manual_order_overrides.clear();
    }
    if let Some(raw) = save_single_prefix {
        app.save_rename_prefix_to_config(&raw);
    }
    if save_all_prefixes {
        app.save_all_rename_prefixes_to_config();
    }
    if let Some(prefix) = delete_saved_prefix {
        app.delete_saved_rename_prefix(&prefix);
    }
    if let Some((bucket, rep_path, delta, cur_order)) = nudge_row_order {
        app.batch_rename.nudge_unit_order(bucket, &rep_path, delta, &cur_order);
        app.batch_rename.preview_path = Some(rep_path);
    }
    if let Some(path) = thumb_to_request {
        app.batch_rename.request_thumb(&path, ctx);
    }
    if let Some((path, tag)) = reassign_row_tag {
        app.assign_rename_tag_path(&path, tag);
        app.batch_rename.preview_path = Some(path);
    }
    if let Some(path) = untag_row_path {
        app.clear_rename_tag_path(&path);
    }
    if let Some(tag) = clear_single_tag {
        app.batch_rename.clear_tag_bucket(tag);
    }
    if clear_all_tags {
        app.batch_rename.clear_tags();
        app.set_status("Cleared all rename tags.".to_string(), false);
    }
    if undo_last_clicked {
        app.perform_undo_batch_rename();
    } else if open_last_report {
        app.batch_rename.show_result_view = true;
    } else if let Some(plan) = executed_plan {
        app.perform_batch_rename(&plan);
    } else if save_rules_only {
        app.batch_rename.close_dialog();
        app.set_status("Session rename rules saved (valid until exit).".to_string(), false);
    } else if switch_to_single_rename {
        app.batch_rename.close_dialog();
        if let Some(path) = app.state.get_current_image_path() {
            if app.stack_state.stack_for_path(path).is_some() {
                app.rename_input =
                    path.file_stem().unwrap_or_default().to_string_lossy().to_string();
            } else {
                app.rename_input =
                    path.file_name().unwrap_or_default().to_string_lossy().to_string();
            }
            app.completion_candidates.clear();
            app.completion_index = 0;
            app.rename_focus_requested = false;
            app.state.handle_input(InputIntent::StartRename);
        }
    }
}

/// Post-rename / post-undo result panel inside the Batch Rename window.
///
/// Displays every succeeded and errored file, provides one-click Undo for the latest batch, and
/// includes the live Auto-Fix Zero-Pad tool (e.g. `foo_8.jpg -> foo_08.jpg`).
fn render_batch_rename_result_view(app: &mut GuiApp, ctx: &egui::Context) {
    use super::batch_rename::{ZeroPadMode, plan_autofix_zeropad};

    let Some(report) = app.batch_rename.last_report.clone() else {
        app.batch_rename.show_result_view = false;
        return;
    };

    let mut do_undo = false;
    let mut do_back = false;
    let mut do_close = false;
    let mut apply_pad_plan = None;

    egui::Window::new("Batch Rename — Results")
        .collapsible(false)
        .resizable(true)
        .default_width(860.0)
        .min_width(600.0)
        .show(ctx, |ui| {
            ui.horizontal(|ui| {
                ui.strong(&report.title);
                ui.add_space(10.0);
                ui.colored_label(
                    egui::Color32::from_rgb(120, 230, 140),
                    format!("OK: {}", report.success_count()),
                );
                let errs = report.error_count();
                if errs > 0 {
                    ui.colored_label(egui::Color32::RED, format!("Failed: {errs}"));
                }
            });
            ui.separator();

            // Outcome table showing every renamed and failed file.
            let row_w = (ui.available_width() - 18.0).max(460.0);
            let badge_w = 34.0f32;
            let arrow_w = 18.0f32;
            let name_budget = (row_w - badge_w - arrow_w - 24.0).max(200.0);
            let left_name_w = (name_budget * 0.48).max(90.0);
            let right_name_w = (name_budget - left_name_w).max(90.0);

            egui::ScrollArea::vertical()
                .id_salt("batch_rename_result_scroll")
                .max_height(260.0)
                .auto_shrink([false, true])
                .show(ui, |ui| {
                    ui.set_width(row_w);
                    ui.spacing_mut().item_spacing.y = 3.0;
                    for (idx, entry) in report.entries.iter().enumerate() {
                        let bg = if entry.error.is_some() {
                            egui::Color32::from_rgba_unmultiplied(150, 35, 35, 55)
                        } else if idx % 2 == 1 {
                            egui::Color32::from_white_alpha(7)
                        } else {
                            egui::Color32::TRANSPARENT
                        };
                        egui::Frame::new()
                            .fill(bg)
                            .corner_radius(3.0)
                            .inner_margin(egui::Margin::symmetric(4, 2))
                            .show(ui, |ui| {
                                let old_name = entry
                                    .old_path
                                    .file_name()
                                    .unwrap_or_default()
                                    .to_string_lossy();
                                let new_name = entry
                                    .new_path
                                    .file_name()
                                    .unwrap_or_default()
                                    .to_string_lossy();
                                ui.horizontal(|ui| {
                                    ui.spacing_mut().item_spacing.x = 6.0;
                                    ui.allocate_ui_with_layout(
                                        egui::vec2(badge_w, 18.0),
                                        egui::Layout::left_to_right(egui::Align::Center),
                                        |ui| {
                                            if entry.error.is_some() {
                                                ui.colored_label(
                                                    egui::Color32::RED,
                                                    egui::RichText::new("ERR")
                                                        .small()
                                                        .strong()
                                                        .family(egui::FontFamily::Monospace),
                                                );
                                            } else {
                                                ui.colored_label(
                                                    egui::Color32::from_rgb(120, 230, 140),
                                                    egui::RichText::new("OK")
                                                        .small()
                                                        .strong()
                                                        .family(egui::FontFamily::Monospace),
                                                );
                                            }
                                        },
                                    );
                                    ui.allocate_ui_with_layout(
                                        egui::vec2(left_name_w, 18.0),
                                        egui::Layout::left_to_right(egui::Align::Center),
                                        |ui| {
                                            ui.add(
                                                egui::Label::new(
                                                    egui::RichText::new(old_name.as_ref())
                                                        .family(egui::FontFamily::Monospace),
                                                )
                                                .truncate(),
                                            );
                                        },
                                    );
                                    ui.allocate_ui_with_layout(
                                        egui::vec2(arrow_w, 18.0),
                                        egui::Layout::centered_and_justified(
                                            egui::Direction::LeftToRight,
                                        ),
                                        |ui| {
                                            ui.label(egui::RichText::new("->").weak());
                                        },
                                    );
                                    ui.allocate_ui_with_layout(
                                        egui::vec2(right_name_w, 18.0),
                                        egui::Layout::right_to_left(egui::Align::Center),
                                        |ui| {
                                            let col = if entry.error.is_some() {
                                                egui::Color32::from_rgb(240, 130, 130)
                                            } else {
                                                egui::Color32::from_rgb(120, 230, 140)
                                            };
                                            ui.add(
                                                egui::Label::new(
                                                    egui::RichText::new(new_name.as_ref())
                                                        .family(egui::FontFamily::Monospace)
                                                        .color(col),
                                                )
                                                .truncate(),
                                            );
                                        },
                                    );
                                });
                                if let Some(ref err) = entry.error {
                                    ui.colored_label(
                                        egui::Color32::from_rgb(255, 130, 130),
                                        egui::RichText::new(format!("    {err}")).small(),
                                    );
                                }
                            });
                    }
                });

            // --- Auto-Fix Zero-Pad Section ---
            if report.is_undoable && !report.succeeded.is_empty() {
                ui.separator();
                ui.strong("Auto-Fix Zero-Pad (e.g. foo_8.jpg -> foo_08.jpg)");
                ui.add_space(4.0);
                ui.horizontal_wrapped(|ui| {
                    ui.label("Target zero-pad:");
                    egui::ComboBox::from_id_salt("batch_rename_autofix_pad_combo")
                        .selected_text(app.batch_rename.autofix_pad_mode.label())
                        .width(180.0)
                        .show_ui(ui, |ui| {
                            for choice in ZeroPadMode::FIX_CHOICES {
                                ui.selectable_value(
                                    &mut app.batch_rename.autofix_pad_mode,
                                    choice,
                                    choice.label(),
                                );
                            }
                        });
                    ui.checkbox(
                        &mut app.batch_rename.autofix_include_siblings,
                        "Also pad matching sibling files in same folder",
                    );
                });

                let pad_plan = plan_autofix_zeropad(&mut app.batch_rename);
                if pad_plan.items.is_empty() {
                    ui.label(
                        egui::RichText::new("All files already match the target zero-pad width.")
                            .small()
                            .weak(),
                    );
                } else {
                    if pad_plan.conflict_count > 0 {
                        ui.colored_label(
                            egui::Color32::RED,
                            format!(
                                "{} conflict(s) detected in zero-pad fix plan.",
                                pad_plan.conflict_count
                            ),
                        );
                    }
                    egui::ScrollArea::vertical()
                        .id_salt("batch_rename_autofix_scroll")
                        .max_height(130.0)
                        .auto_shrink([false, true])
                        .show(ui, |ui| {
                            for item in &pad_plan.items {
                                let old_n =
                                    item.old_path.file_name().unwrap_or_default().to_string_lossy();
                                let new_n =
                                    item.new_path.file_name().unwrap_or_default().to_string_lossy();
                                ui.horizontal(|ui| {
                                    ui.label(
                                        egui::RichText::new(old_n.as_ref())
                                            .small()
                                            .family(egui::FontFamily::Monospace),
                                    );
                                    ui.label(egui::RichText::new("->").small().weak());
                                    let col = if item.error.is_some() {
                                        egui::Color32::RED
                                    } else {
                                        egui::Color32::from_rgb(120, 215, 255)
                                    };
                                    ui.label(
                                        egui::RichText::new(new_n.as_ref())
                                            .small()
                                            .family(egui::FontFamily::Monospace)
                                            .color(col),
                                    );
                                    if item.is_sibling {
                                        ui.label(
                                            egui::RichText::new("[sibling]")
                                                .small()
                                                .color(egui::Color32::from_rgb(240, 190, 90)),
                                        );
                                    }
                                    if let Some(ref err) = item.error {
                                        ui.colored_label(
                                            egui::Color32::RED,
                                            egui::RichText::new(err.message()).small(),
                                        );
                                    }
                                });
                            }
                        });
                    if ui
                        .add_enabled(
                            pad_plan.can_execute(),
                            egui::Button::new(format!(
                                "Apply Zero-Pad Fix ({} file(s))",
                                pad_plan.items.len()
                            )),
                        )
                        .clicked()
                    {
                        apply_pad_plan = Some(pad_plan);
                    }
                }
            }

            ui.separator();
            ui.horizontal(|ui| {
                if report.is_undoable
                    && !report.succeeded.is_empty()
                    && ui
                        .button(
                            egui::RichText::new(format!(
                                "Undo Last Rename ({}) [Ctrl+Z]",
                                report.succeeded.len()
                            ))
                            .color(egui::Color32::from_rgb(255, 200, 110)),
                        )
                        .clicked()
                {
                    do_undo = true;
                }
                if ui.button("Back to Batch Setup").clicked() {
                    do_back = true;
                }
                if ui.button("Close (Esc)").clicked() {
                    do_close = true;
                }
            });
        });

    if let Some(pad_plan) = apply_pad_plan {
        app.perform_autofix_zeropad(&pad_plan);
    } else if do_undo {
        app.perform_undo_batch_rename();
    } else if do_back {
        app.batch_rename.show_result_view = false;
    } else if do_close {
        app.batch_rename.close_dialog();
    }
}

/// Render the `Ctrl+A` Bulk Tag popup (scope + optional case-insensitive regex -> tag/clear/mark).
fn render_bulk_tag_dialog(app: &mut GuiApp, ctx: &egui::Context) {
    use super::batch_rename::{
        BulkTagScope, BulkTagTarget, TAG_COUNT, collect_bulk_tag_matches, tag_color,
    };

    let mut apply_paths: Option<(Vec<std::path::PathBuf>, BulkTagTarget)> = None;
    let mut cancel = false;

    let has_search = !app.state.search_results.is_empty();
    if app.batch_rename.bulk_tag.scope == BulkTagScope::SearchResults && !has_search {
        app.batch_rename.bulk_tag.scope = BulkTagScope::AllVisible;
    }
    if app.batch_rename.bulk_tag.scope == BulkTagScope::CurrentGroup && app.state.view_mode {
        app.batch_rename.bulk_tag.scope = BulkTagScope::AllVisible;
    }

    egui::Window::new("Bulk Tag Files (Ctrl+A)")
        .collapsible(false)
        .resizable(false)
        .default_width(480.0)
        .show(ctx, |ui| {
            // 1. Scope
            ui.horizontal_wrapped(|ui| {
                ui.label("Scope:");
                ui.radio_value(
                    &mut app.batch_rename.bulk_tag.scope,
                    BulkTagScope::AllVisible,
                    BulkTagScope::AllVisible.label(),
                );
                if !app.state.view_mode {
                    ui.radio_value(
                        &mut app.batch_rename.bulk_tag.scope,
                        BulkTagScope::CurrentGroup,
                        BulkTagScope::CurrentGroup.label(),
                    );
                }
                ui.add_enabled_ui(has_search, |ui| {
                    ui.radio_value(
                        &mut app.batch_rename.bulk_tag.scope,
                        BulkTagScope::SearchResults,
                        format!("Search results ({})", app.state.search_results.len()),
                    );
                });
            });

            ui.add_space(4.0);

            // 2. Optional filename regex
            ui.horizontal(|ui| {
                ui.label("Filename regex:");
                let resp = ui.add(
                    egui::TextEdit::singleline(&mut app.batch_rename.bulk_tag.regex_input)
                        .hint_text("empty = all in scope (case-insensitive regex)")
                        .desired_width(ui.available_width().max(220.0)),
                );
                if !app.batch_rename.bulk_tag.focus_requested {
                    resp.request_focus();
                    app.batch_rename.bulk_tag.focus_requested = true;
                }
            });

            ui.add_space(6.0);

            // 3. Target tag / action
            ui.label("Assign to:");
            ui.horizontal_wrapped(|ui| {
                for t in 1..=TAG_COUNT as u8 {
                    let selected = app.batch_rename.bulk_tag.target == BulkTagTarget::Tag(t);
                    let col = tag_color(t);
                    let pref = app.batch_rename.prefix_for_tag(t).trim();
                    let label =
                        if pref.is_empty() { format!("[{t}]") } else { format!("[{t}] {pref}") };
                    let fill = if selected {
                        col.gamma_multiply(0.35)
                    } else {
                        egui::Color32::TRANSPARENT
                    };
                    let stroke = if selected {
                        egui::Stroke::new(1.2, col)
                    } else {
                        egui::Stroke::new(0.5, egui::Color32::from_white_alpha(35))
                    };
                    if ui
                        .add(
                            egui::Button::new(egui::RichText::new(label).color(if selected {
                                egui::Color32::WHITE
                            } else {
                                col
                            }))
                            .fill(fill)
                            .stroke(stroke),
                        )
                        .clicked()
                    {
                        app.batch_rename.bulk_tag.target = BulkTagTarget::Tag(t);
                    }
                }

                let clear_sel = app.batch_rename.bulk_tag.target == BulkTagTarget::ClearTags;
                if ui.selectable_label(clear_sel, "Clear Tags").clicked() {
                    app.batch_rename.bulk_tag.target = BulkTagTarget::ClearTags;
                }
                let mark_sel = app.batch_rename.bulk_tag.target == BulkTagTarget::SpaceMark;
                if ui
                    .selectable_label(
                        mark_sel,
                        egui::RichText::new("Mark [M]").color(egui::Color32::MAGENTA),
                    )
                    .clicked()
                {
                    app.batch_rename.bulk_tag.target = BulkTagTarget::SpaceMark;
                }
            });

            if matches!(app.batch_rename.bulk_tag.target, BulkTagTarget::Tag(_)) {
                ui.checkbox(
                    &mut app.batch_rename.bulk_tag.skip_already_tagged,
                    "Skip files that already have a tag",
                );
            }

            ui.separator();

            // 4. Live match count & validation
            let match_res = collect_bulk_tag_matches(
                &app.batch_rename.bulk_tag,
                &app.batch_rename.tags,
                &app.state.groups,
                app.state.current_group_idx,
                &app.state.search_results,
            );

            let (can_apply, matched_vec) = match match_res {
                Ok(paths) => {
                    let n = paths.len();
                    ui.colored_label(
                        if n > 0 {
                            egui::Color32::from_rgb(120, 230, 140)
                        } else {
                            ui.visuals().weak_text_color()
                        },
                        format!("Matches {n} file(s)"),
                    );
                    (n > 0, paths)
                },
                Err(err) => {
                    ui.colored_label(egui::Color32::RED, err);
                    (false, Vec::new())
                },
            };

            let enter_pressed = can_apply && ctx.input(|i| i.key_pressed(egui::Key::Enter));
            ui.add_space(4.0);
            ui.horizontal(|ui| {
                let apply_clicked = ui
                    .add_enabled(
                        can_apply,
                        egui::Button::new(format!(
                            "Apply to {} file(s) (Enter)",
                            matched_vec.len()
                        )),
                    )
                    .clicked();
                if (apply_clicked || enter_pressed) && can_apply {
                    apply_paths = Some((matched_vec, app.batch_rename.bulk_tag.target));
                }
                if ui.button("Cancel (Esc)").clicked() {
                    cancel = true;
                }
            });
        });

    if let Some((paths, target)) = apply_paths {
        app.apply_bulk_tag(&paths, target);
    } else if cancel {
        app.batch_rename.bulk_tag.open = false;
    }
}

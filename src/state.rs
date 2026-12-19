use std::{
    collections::{HashMap, HashSet},
    fs,
    path::{Path, PathBuf},
};

use regex::RegexBuilder;

use crate::{
    FileMetadata, GroupInfo,
    configs::GroupSortOrder,
    fileops,
    gui::slideshow::SlideshowEffectChoice,
    scanner::{analyze_group, sort_duplicate_groups, sort_files, sort_group_files},
};

#[derive(Debug, Clone, PartialEq)]
pub enum InputIntent {
    NextItem,
    PrevItem,
    NextGroup,
    PrevGroup,
    PageDown,
    PageUp,
    Home,
    End,
    ToggleMark,
    ConfirmDelete,
    ExecuteDelete,
    DeleteImmediate, // Delete current file without marking (for view mode)
    ConfirmDeleteImmediate,
    MoveMarked, // Move marked files to target directory
    ConfirmMoveMarked,
    Cancel,
    Quit,
    ToggleRelativeTime,
    CycleViewMode,
    CycleZoom,
    StartRename,
    SubmitRename(String),
    RefreshDirCache,
    ToggleZoomRelative,
    TogglePathVisibility,
    ToggleSlideshow, // Pause/resume slideshow
    ToggleFullscreen,
    RotateCW,
    FlipHorizontal, // Flip image left-right (Y key)
    FlipVertical,   // Flip image up-down (U key)
    ResetTransform, // Reset rotation and flip state (Backspace key)
    ShowSortSelection,
    ChangeSortOrder(String),
    ChangeGroupSort { order: GroupSortOrder, identical_first: bool },
    NextGroupByDist,
    PreviousGroupByDist,
    StartSearch,
    SubmitSearch(String),
    NextSearchResult,
    PrevSearchResult,
    CancelSearch,
    FindInMap,
    IgnoreCurrent,       // Q key: ignore marked files or current file (duplicate mode)
    IgnoreGroup,         // Ctrl+Q: ignore all files in current group (duplicate mode)
    ToggleLut,           // Key '3' logic for 3D LUT
    CycleLut,            // Key '4' to switch to next LUT
    ToggleFindSimilar,   // Key 'J' in view mode: toggle in-place Find Similar filter
    RepivotFindSimilar,  // Shift+J in view mode: re-pivot Find Similar to current match
    ToggleRawStacking,   // Key 'K' in view mode: toggle RAW + companion stacking
    CycleStackMember,    // Shift+K in view mode: flip active member (RAW <-> companion)
    CycleGpuInspection,  // Key 'L': Focus Peaking -> Zebras + Exposure -> Off
    AdjustExposure(f32), // Keys '[' / ']': adjust live exposure EV
    ResetExposure,       // Key '0': reset live exposure to 0.0 EV
    CycleEyedropper,     // Key '5': 1px -> 5px circle -> Off
    CycleForensics, // Key '6': Noise Std -> Noise Hard -> Multi-Scale -> Spectrum -> Clone -> Off
    ToggleTimeline, // Key '7' in view mode: toggle Timeline / Date Scrubber bar
    CycleShadowEnhance, // Key '8': Subtle -> Medium -> Strong -> Off (Wavelet Shadow HDR)
    ToggleThumbGrid, // Key '9': toggle right-panel Thumbnail Grid / Contact Sheet view
    ToggleSharpness, // Key 'F4' in duplicate mode: toggle ROI Laplacian variance sharpness scoring
    PinCompareA,    // Key '1': pin or unpin current image as Compare Reference [A]
    ToggleCompareAB, // Key '2': jump/toggle between Reference [A] and partner B (or prev)
    CycleDiffMode,  // Ctrl+2: cycle GPU difference highlight mode
    ToggleRenameTag(u8), // Alt+1..5: apply active Alt mode (Rename / Move / Rate)
    ClearRenameTag, // Alt+0: clear active Alt mode tag/rating on current file/stack
    CycleAltTagMode, // Alt+`: cycle Alt+1..5 mode (Rename -> Move -> Rate)
    OpenMoveBuckets, // Ctrl+Shift+M: open Move Buckets dialog anytime
    OpenBatchRename { force_all_tags: bool }, // R (with tags/marks) or Shift+R: batch rename dialog
    UndoLastBatchRename, // Ctrl+Z: undo the most recent batch rename (best-effort)
    OpenBulkTag,    // Ctrl+A: open Bulk Tag popup (scope + regex -> tag [1..5] / clear / mark)
}

#[derive(Debug, Clone)]
pub struct RenameState {
    pub group_idx: usize,
    pub file_idx: usize,
    pub original_path: PathBuf,
}

/// Per-file transform state (rotation and flips)
#[derive(Debug, Clone, Copy, Default)]
pub struct FileTransform {
    pub rotation: u8,          // 0-3 (90° increments clockwise)
    pub flip_horizontal: bool, // Left-right flip
    pub flip_vertical: bool,   // Up-down flip
}

// --- Shared Helpers ---

/// Formats a path to show only the last `depth + 1` components.
pub fn format_path_depth(path: &Path, depth: usize) -> String {
    let total = path.components().count();
    if total == 0 {
        return String::new();
    }

    let skip = total.saturating_sub(depth.saturating_add(1));
    let out: PathBuf = path.components().skip(skip).collect();
    out.to_string_lossy().into_owned()
}

/// Returns a map of content_hash -> count for a group of files.
/// Used to detect and highlight bit-identical files in UIs.
pub fn get_bit_identical_counts(group: &[FileMetadata]) -> HashMap<[u8; 32], usize> {
    let mut counts = HashMap::with_capacity(group.len());
    for f in group {
        let entry = counts.entry(f.content_hash).or_insert(0usize);
        *entry = entry.saturating_add(1);
    }
    counts
}

pub fn get_content_subgroups(group: &[FileMetadata]) -> HashMap<[u8; 32], usize> {
    let mut counts = HashMap::with_capacity(group.len());
    for f in group {
        if let Some(ph) = f.pixel_hash {
            let entry = counts.entry(ph).or_insert(0usize);
            *entry = entry.saturating_add(1);
        }
    }

    let mut ids = HashMap::new();
    let mut next_id = 1usize;

    // Assign IDs in order of appearance in the list to keep UI stable
    for f in group {
        if let Some(ph) = f.pixel_hash
            && counts.get(&ph).copied().unwrap_or(0) > 1
            && let std::collections::hash_map::Entry::Vacant(e) = ids.entry(ph)
        {
            e.insert(next_id);
            next_id = next_id.saturating_add(1);
        }
    }
    ids
}

// --- AppState ---

pub struct AppState {
    pub groups: Vec<Vec<FileMetadata>>,
    pub group_infos: Vec<GroupInfo>,
    pub current_group_idx: usize,
    pub current_file_idx: usize,
    pub marked_for_deletion: HashSet<PathBuf>,
    pub renaming: Option<RenameState>,
    pub show_relative_times: bool,
    pub use_trash: bool,
    pub group_by: String,
    pub group_sort: GroupSortOrder,
    pub identical_first: bool,
    pub ext_priorities: HashMap<String, usize>,
    pub status_message: Option<(String, bool)>,
    pub status_set_time: Option<std::time::Instant>,
    pub show_confirmation: bool,
    pub show_move_confirmation: bool,
    /// Open handle to the move target directory plus its cached metadata.
    /// Populated when the user triggers MoveMarked, kept alive while the
    /// confirmation dialog is up, consumed by perform_move_marked or
    /// dropped when the user cancels / changes target. Keeping the dirfd
    /// open across the dialog is what makes the move TOCTOU-safe.
    pub move_dest_info: Option<fileops::DestinationDir>,
    pub show_delete_immediate_confirmation: bool,
    pub show_sort_selection: bool,
    pub show_ignore_group_confirmation: bool,
    pub error_popup: Option<String>,
    pub exit_requested: bool,
    pub selection_changed: bool,
    pub is_loading: bool,
    pub last_file_count: usize,
    pub zoom_relative: bool,
    pub path_display_depth: usize,

    // View mode features
    pub view_mode: bool,
    pub view_mode_flatten: bool,
    pub move_target: Option<PathBuf>,
    pub slideshow_interval: Option<f32>,
    pub slideshow_paused: bool,
    pub slideshow_effect: Vec<SlideshowEffectChoice>,
    pub is_fullscreen: bool,
    pub manual_rotation: u8,
    pub show_search: bool,
    pub search_results: Vec<(usize, usize, String)>, // (group_idx, file_idx, match_source)
    pub current_search_match: usize,
    pub search_index_stats: Option<crate::search_index::IndexStats>,
    pub use_gps_utc: bool, // Solar position
    // Per-file transform state (rotation and flips)
    pub file_transforms: HashMap<u128, FileTransform>,
    /// `(original_path, dest_path)` pairs succeeded during the most recent `perform_move_marked`.
    pub last_moved_ok: Vec<(PathBuf, PathBuf)>,
    pub last_title: String,
    pub has_lut: bool,
    pub lut_enabled: bool,
    pub lut_index: usize,
    pub lut_names: Vec<String>,
}

impl AppState {
    pub fn new(
        groups: Vec<Vec<FileMetadata>>,
        group_infos: Vec<GroupInfo>,
        show_relative_times: bool,
        use_trash: bool,
        group_by: String,
        ext_priorities: HashMap<String, usize>,
    ) -> Self {
        let count = groups.iter().map(Vec::len).sum();
        Self {
            groups,
            group_infos,
            current_group_idx: 0,
            current_file_idx: 0,
            marked_for_deletion: HashSet::new(),
            renaming: None,
            show_relative_times,
            use_trash,
            group_by,
            group_sort: GroupSortOrder::default(),
            identical_first: true,
            ext_priorities,
            status_message: None,
            status_set_time: None,
            show_confirmation: false,
            show_move_confirmation: false,
            move_dest_info: None,
            show_delete_immediate_confirmation: false,
            show_sort_selection: false,
            show_ignore_group_confirmation: false,
            error_popup: None,
            exit_requested: false,
            selection_changed: true,
            is_loading: false,
            last_file_count: count,
            zoom_relative: false,
            path_display_depth: 0,
            view_mode: false,
            view_mode_flatten: false,
            move_target: None,
            slideshow_interval: None,
            slideshow_paused: false,
            slideshow_effect: Vec::new(),
            is_fullscreen: false,
            manual_rotation: 0,
            show_search: false,
            search_results: Vec::new(),
            current_search_match: 0,
            search_index_stats: None,
            use_gps_utc: false,
            file_transforms: HashMap::new(),
            last_moved_ok: Vec::new(),
            last_title: String::new(),
            has_lut: false,
            lut_enabled: false,
            lut_index: 0,
            lut_names: Vec::new(),
        }
    }

    #[must_use]
    pub const fn with_group_sort(
        mut self,
        group_sort: GroupSortOrder,
        identical_first: bool,
    ) -> Self {
        self.group_sort = group_sort;
        self.identical_first = identical_first;
        self
    }

    pub fn handle_input(&mut self, intent: InputIntent) {
        self.selection_changed = false;

        if self.error_popup.is_some() {
            self.error_popup = None;
            return;
        }
        // Handle sort selection modal
        if self.show_sort_selection {
            match intent {
                InputIntent::ChangeSortOrder(sort) => {
                    self.show_sort_selection = false;
                    self.perform_sort(&sort);
                },
                InputIntent::ChangeGroupSort { order, identical_first } => {
                    self.perform_group_sort(order, identical_first);
                },
                InputIntent::Cancel | InputIntent::Quit => {
                    self.show_sort_selection = false;
                },
                _ => {},
            }
            return;
        }

        // Handle delete confirmation modal
        if self.show_confirmation {
            match intent {
                InputIntent::ConfirmDelete => {
                    self.show_confirmation = false;
                    self.perform_deletion();
                },
                InputIntent::Cancel | InputIntent::Quit => {
                    self.show_confirmation = false;
                },
                _ => {},
            }
            return;
        }

        // Handle move confirmation modal
        if self.show_move_confirmation {
            match intent {
                InputIntent::ConfirmMoveMarked => {
                    self.show_move_confirmation = false;
                    self.perform_move_marked();
                },
                InputIntent::Cancel | InputIntent::Quit => {
                    self.show_move_confirmation = false;
                    // Drop the open dirfd so we don't hold it longer than needed.
                    self.move_dest_info = None;
                },
                _ => {},
            }
            return;
        }

        // Handle delete-immediate confirmation modal
        if self.show_delete_immediate_confirmation {
            match intent {
                InputIntent::ConfirmDeleteImmediate => {
                    self.show_delete_immediate_confirmation = false;
                    self.perform_delete_immediate();
                },
                InputIntent::Cancel | InputIntent::Quit => {
                    self.show_delete_immediate_confirmation = false;
                },
                _ => {},
            }
            return;
        }

        // Handle ignore-group confirmation modal (confirm handled in dialogs.rs)
        if self.show_ignore_group_confirmation {
            if matches!(intent, InputIntent::Cancel | InputIntent::Quit) {
                self.show_ignore_group_confirmation = false;
            }
            return;
        }

        if self.renaming.is_some() {
            match intent {
                InputIntent::SubmitRename(new_name) => self.perform_rename(&new_name),
                InputIntent::Cancel => self.renaming = None,
                _ => {},
            }
            return;
        }

        match intent {
            InputIntent::Quit => self.exit_requested = true,
            InputIntent::NextItem => {
                self.next_item();
                self.selection_changed = true;
            },
            InputIntent::PrevItem => {
                self.prev_item();
                self.selection_changed = true;
            },
            InputIntent::NextGroup => {
                self.next_group();
                self.selection_changed = true;
            },
            InputIntent::PrevGroup => {
                self.prev_group();
                self.selection_changed = true;
            },
            InputIntent::PageDown => {
                self.move_page(true, 15);
                self.selection_changed = true;
            },
            InputIntent::PageUp => {
                self.move_page(false, 15);
                self.selection_changed = true;
            },
            InputIntent::Home => {
                self.go_home();
                self.selection_changed = true;
            },
            InputIntent::End => {
                self.go_end();
                self.selection_changed = true;
            },
            InputIntent::ToggleMark => self.toggle_delete(),
            InputIntent::ExecuteDelete => {
                if !self.marked_for_deletion.is_empty() {
                    self.show_confirmation = true;
                } else if self.get_current_image_path().is_some() {
                    // If nothing marked, delete current file
                    self.show_delete_immediate_confirmation = true;
                } else {
                    self.set_status("No files to delete.".to_string(), false);
                }
            },
            InputIntent::DeleteImmediate => {
                if self.get_current_image_path().is_some() {
                    self.show_delete_immediate_confirmation = true;
                }
            },
            InputIntent::ConfirmDeleteImmediate => {},
            InputIntent::MoveMarked => {
                let Some(ref target) = self.move_target else {
                    self.set_status("No move target set (use --move-marked)".to_string(), true);
                    return;
                };
                if self.marked_for_deletion.is_empty() {
                    self.set_status("No files marked.".to_string(), false);
                } else {
                    // Open the destination directory now (before the dialog) so
                    // the same fd survives confirm + move, closing the TOCTOU
                    // window between display and the actual rename/copy.
                    match fileops::DestinationDir::open(target) {
                        Ok(dest) => {
                            self.move_dest_info = Some(dest);
                            self.show_move_confirmation = true;
                        },
                        Err(e) => {
                            self.error_popup = Some(format!(
                                "Could not open move target {target:?}:\n{e}\n\n(Press any key to dismiss)"
                            ));
                        },
                    }
                }
            },
            InputIntent::ConfirmMoveMarked => {},
            InputIntent::ToggleRelativeTime => {
                self.show_relative_times = !self.show_relative_times;
                self.selection_changed = true;
            },
            InputIntent::ConfirmDelete => {},
            InputIntent::Cancel => {
                self.status_message = None;
            },
            InputIntent::CycleViewMode | InputIntent::CycleZoom => {},
            InputIntent::StartRename => {
                if let Some(path) = self.get_current_image_path().cloned() {
                    self.renaming = Some(RenameState {
                        group_idx: self.current_group_idx,
                        file_idx: self.current_file_idx,
                        original_path: path,
                    });
                }
            },
            InputIntent::SubmitRename(_) => {},
            InputIntent::RefreshDirCache => {},
            InputIntent::ToggleZoomRelative => {
                self.zoom_relative = !self.zoom_relative;
                self.selection_changed = true;
            },
            InputIntent::TogglePathVisibility => {
                if let Some(path) = self.get_current_image_path() {
                    let total_components = path.components().count();
                    if self.path_display_depth.saturating_add(1) >= total_components {
                        self.path_display_depth = 0;
                    } else {
                        self.path_display_depth = self.path_display_depth.saturating_add(1);
                    }
                    self.selection_changed = true;
                }
            },
            InputIntent::ToggleSlideshow => {
                if self.slideshow_interval.is_none() {
                    // Initialize with 3 second interval if it wasn't set via CLI
                    self.slideshow_interval = Some(3.0);
                    self.slideshow_paused = false;
                } else {
                    self.slideshow_paused = !self.slideshow_paused;
                }

                let status =
                    if self.slideshow_paused { "Slideshow paused" } else { "Slideshow active" };
                self.set_status(status.to_string(), false);
            },
            InputIntent::ToggleFullscreen => {
                self.is_fullscreen = !self.is_fullscreen;
            },
            InputIntent::RotateCW => {
                // Per-file rotation
                if let Some(group) = self.groups.get(self.current_group_idx)
                    && let Some(file) = group.get(self.current_file_idx)
                {
                    let transform = self.file_transforms.entry(file.unique_file_id).or_default();
                    transform.rotation = transform.rotation.wrapping_add(1) % 4;
                }
                // Mirror rotation into manual_rotation for the GUI status bar indicator.
                self.manual_rotation = self.manual_rotation.wrapping_add(1) % 4;
            },
            InputIntent::ToggleLut => {
                if self.has_lut {
                    self.lut_enabled = !self.lut_enabled;
                    let lut_name = self.lut_names.get(self.lut_index).map_or("", String::as_str);
                    let status = if self.lut_enabled {
                        format!("3D LUT: ON [{lut_name}]")
                    } else {
                        "3D LUT: OFF".to_string()
                    };
                    self.set_status(status, false);
                } else {
                    self.set_status("No 3D LUT loaded (use --3dlut <file.cube>)".to_string(), true);
                }
            },
            InputIntent::CycleLut => {
                let count = self.lut_names.len();
                if self.has_lut && count > 0 {
                    self.lut_index =
                        self.lut_index.saturating_add(1).checked_rem(count).unwrap_or(0);
                    let lut_name = self.lut_names.get(self.lut_index).map_or("", String::as_str);
                    let status = if self.lut_enabled {
                        format!(
                            "3D LUT: [{lut_name}] ({}/{count})",
                            self.lut_index.saturating_add(1)
                        )
                    } else {
                        format!("3D LUT Selected: [{lut_name}] (OFF, press '3' to enable)")
                    };
                    self.set_status(status, false);
                } else {
                    self.set_status("No 3D LUT loaded (use --3dlut <file.cube>)".to_string(), true);
                }
            },
            InputIntent::FlipHorizontal => {
                // Per-file horizontal flip (left-right)
                if let Some(group) = self.groups.get(self.current_group_idx)
                    && let Some(file) = group.get(self.current_file_idx)
                {
                    let transform = self.file_transforms.entry(file.unique_file_id).or_default();
                    transform.flip_horizontal = !transform.flip_horizontal;
                }
            },
            InputIntent::FlipVertical => {
                // Per-file vertical flip (up-down)
                if let Some(group) = self.groups.get(self.current_group_idx)
                    && let Some(file) = group.get(self.current_file_idx)
                {
                    let transform = self.file_transforms.entry(file.unique_file_id).or_default();
                    transform.flip_vertical = !transform.flip_vertical;
                }
            },
            InputIntent::ResetTransform => {
                // Reset transforms for ALL files
                self.file_transforms.clear();
                // Reset the global manual_rotation indicator as well.
                self.manual_rotation = 0;
            },
            InputIntent::ShowSortSelection => {
                self.show_sort_selection = true;
            },
            InputIntent::NextGroupByDist => {
                let Some(curr_info) = self.group_infos.get(self.current_group_idx) else {
                    return;
                };
                let current_dist = curr_info.max_dist;

                // Find next group index with strictly greater max_dist
                if let Some((new_idx, new_dist)) = self
                    .group_infos
                    .iter()
                    .enumerate()
                    .skip(self.current_group_idx.saturating_add(1))
                    .find(|(_, info)| info.max_dist > current_dist)
                    .map(|(i, info)| (i, info.max_dist))
                {
                    self.current_group_idx = new_idx;
                    self.current_file_idx = 0;
                    self.manual_rotation = 0;
                    self.selection_changed = true;
                    self.set_status(format!("Jumped to Dist: {new_dist}"), false);
                } else {
                    self.set_status("No groups with higher distance found.".to_string(), false);
                }
            },
            InputIntent::PreviousGroupByDist => {
                let Some(curr_info) = self.group_infos.get(self.current_group_idx) else {
                    return;
                };
                let current_dist = curr_info.max_dist;

                // Find the last group preceding current one that has strictly smaller max_dist
                if let Some((new_idx, new_dist)) = self
                    .group_infos
                    .iter()
                    .enumerate()
                    .take(self.current_group_idx)
                    .rfind(|(_, info)| info.max_dist < current_dist)
                    .map(|(i, info)| (i, info.max_dist))
                {
                    self.current_group_idx = new_idx;
                    self.current_file_idx = 0;
                    self.manual_rotation = 0;
                    self.selection_changed = true;
                    self.set_status(format!("Jumped to Dist: {new_dist}"), false);
                } else {
                    self.set_status("No groups with smaller distance found.".to_string(), false);
                }
            },
            InputIntent::StartSearch => {
                self.show_search = true;
            },
            InputIntent::SubmitSearch(query) => {
                self.perform_search(&query);
            },
            InputIntent::CancelSearch => {
                self.show_search = false;
            },
            InputIntent::NextSearchResult => {
                self.jump_search(true);
            },
            InputIntent::PrevSearchResult => {
                self.jump_search(false);
            },
            InputIntent::FindInMap
            | InputIntent::ToggleFindSimilar
            | InputIntent::RepivotFindSimilar
            | InputIntent::ToggleRawStacking
            | InputIntent::CycleStackMember
            | InputIntent::CycleGpuInspection
            | InputIntent::AdjustExposure(_)
            | InputIntent::ResetExposure
            | InputIntent::CycleEyedropper
            | InputIntent::CycleForensics
            | InputIntent::ToggleTimeline
            | InputIntent::CycleShadowEnhance
            | InputIntent::ToggleThumbGrid
            | InputIntent::ToggleSharpness
            | InputIntent::PinCompareA
            | InputIntent::ToggleCompareAB
            | InputIntent::CycleDiffMode
            | InputIntent::ToggleRenameTag(_)
            | InputIntent::ClearRenameTag
            | InputIntent::CycleAltTagMode
            | InputIntent::OpenMoveBuckets
            | InputIntent::OpenBatchRename { .. }
            | InputIntent::UndoLastBatchRename
            | InputIntent::OpenBulkTag => { // handled in handle_dialogs
            },
            InputIntent::ChangeSortOrder(_) => {},
            InputIntent::ChangeGroupSort { order, identical_first } => {
                self.perform_group_sort(order, identical_first);
            },
            InputIntent::IgnoreCurrent => {}, // handled in dialogs.rs
            InputIntent::IgnoreGroup => {
                // Show confirmation dialog (actual DB work in dialogs.rs)
                if !self.view_mode {
                    self.show_ignore_group_confirmation = true;
                }
            },
        }
    }

    pub fn set_status(&mut self, msg: String, is_error: bool) {
        self.status_message = Some((msg, is_error));
        self.status_set_time = Some(std::time::Instant::now());
    }

    pub fn is_any_dialog_open(&self) -> bool {
        self.show_confirmation
            || self.show_move_confirmation
            || self.show_delete_immediate_confirmation
            || self.show_sort_selection
            || self.show_ignore_group_confirmation
            || self.error_popup.is_some()
            || self.renaming.is_some()
            || self.show_search
    }

    pub fn get_current_image_path(&self) -> Option<&PathBuf> {
        self.groups
            .get(self.current_group_idx)
            .and_then(|group| group.get(self.current_file_idx))
            .map(|f| &f.path)
    }

    /// Get the transform state for the current file (or default if none set)
    pub fn get_current_file_transform(&self) -> FileTransform {
        if let Some(group) = self.groups.get(self.current_group_idx)
            && let Some(file) = group.get(self.current_file_idx)
        {
            return self.file_transforms.get(&file.unique_file_id).copied().unwrap_or_default();
        }
        FileTransform::default()
    }

    fn perform_rename(&mut self, new_name: &str) {
        if let Some(rename_state) = self.renaming.take() {
            let parent = rename_state.original_path.parent().unwrap_or_else(|| Path::new("."));
            let new_path = parent.join(new_name);

            if new_path.exists() {
                self.error_popup =
                    Some(format!("Error: Destination already exists:\n{new_path:?}"));
                return;
            }

            match fs::rename(&rename_state.original_path, &new_path) {
                Ok(()) => {
                    // Keep marked_for_deletion in sync if the renamed file was marked
                    if self.marked_for_deletion.remove(&rename_state.original_path) {
                        self.marked_for_deletion.insert(new_path.clone());
                    }
                    if let Some(group) = self.groups.get_mut(rename_state.group_idx)
                        && let Some(file) = group.get_mut(rename_state.file_idx)
                    {
                        file.path = new_path;
                        self.set_status(format!("Renamed to '{new_name}'"), false);
                    }
                    self.selection_changed = true;
                },
                Err(e) => {
                    self.error_popup = Some(format!("Failed to rename:\n{e}"));
                },
            }
        }
    }

    pub fn perform_sort(&mut self, sort_order: &str) {
        // Capture current file path to preserve selection
        let current_path = self.get_current_image_path().cloned();

        self.group_by = sort_order.to_string();
        if self.view_mode {
            for group in &mut self.groups {
                sort_files(group, sort_order);
            }
        } else {
            for group in &mut self.groups {
                sort_group_files(group, sort_order, &self.ext_priorities);
            }
        }

        // Restore selection
        if let Some(path) = current_path {
            if let Some(group) = self.groups.get(self.current_group_idx) {
                self.current_file_idx = group.iter().position(|f| f.path == path).unwrap_or(0);
            }
        } else {
            self.current_file_idx = 0;
        }

        self.search_results.clear();
        self.current_search_match = 0;

        if self.view_mode {
            self.set_status(format!("Sorted by: {sort_order}"), false);
        } else {
            self.set_status(format!("Files in groups sorted by: {sort_order}"), false);
        }
        self.selection_changed = true;
    }

    pub fn perform_group_sort(&mut self, order: GroupSortOrder, identical_first: bool) {
        let current_path = self.get_current_image_path().cloned();

        self.group_sort = order;
        self.identical_first = identical_first;
        sort_duplicate_groups(&mut self.groups, &mut self.group_infos, order, identical_first);

        if let Some(path) = current_path {
            if let Some((g_idx, f_idx)) = self.groups.iter().enumerate().find_map(|(gi, group)| {
                group.iter().position(|f| f.path == path).map(|fi| (gi, fi))
            }) {
                self.current_group_idx = g_idx;
                self.current_file_idx = f_idx;
            } else {
                self.clamp_selection();
            }
        } else {
            self.clamp_selection();
        }

        self.search_results.clear();
        self.current_search_match = 0;

        let suffix = if identical_first { " (identical first)" } else { "" };
        self.set_status(format!("Groups sorted by: {}{suffix}", order.label()), false);
        self.selection_changed = true;
    }

    pub fn next_item(&mut self) {
        let Some(group) = self.groups.get(self.current_group_idx) else {
            return;
        };
        self.manual_rotation = 0; // Reset rotation
        if self.current_file_idx.saturating_add(1) < group.len() {
            self.current_file_idx = self.current_file_idx.saturating_add(1);
        } else if self.current_group_idx.saturating_add(1) < self.groups.len() {
            self.current_group_idx = self.current_group_idx.saturating_add(1);
            self.current_file_idx = 0;
        }
    }

    fn prev_item(&mut self) {
        if self.groups.is_empty() {
            return;
        }
        self.manual_rotation = 0; // Reset rotation
        if self.current_file_idx > 0 {
            self.current_file_idx = self.current_file_idx.saturating_sub(1);
        } else if self.current_group_idx > 0 {
            self.current_group_idx = self.current_group_idx.saturating_sub(1);
            self.current_file_idx =
                self.groups.get(self.current_group_idx).map_or(0, |g| g.len().saturating_sub(1));
        }
    }

    fn next_group(&mut self) {
        if self.groups.is_empty() {
            return;
        }
        self.manual_rotation = 0;
        self.current_group_idx =
            self.current_group_idx.saturating_add(1).checked_rem(self.groups.len()).unwrap_or(0);
        self.current_file_idx = 0;
    }

    fn prev_group(&mut self) {
        if self.groups.is_empty() {
            return;
        }
        self.manual_rotation = 0;
        if self.current_group_idx == 0 {
            self.current_group_idx = self.groups.len().saturating_sub(1);
        } else {
            self.current_group_idx = self.current_group_idx.saturating_sub(1);
        }
        self.current_file_idx = 0;
    }

    fn go_home(&mut self) {
        if !self.groups.is_empty() {
            self.current_group_idx = 0;
            self.current_file_idx = 0;
            self.manual_rotation = 0;
        }
    }

    fn go_end(&mut self) {
        if let Some(g) = self.groups.last() {
            self.current_group_idx = self.groups.len().saturating_sub(1);
            self.manual_rotation = 0;
            self.current_file_idx = g.len().saturating_sub(1);
        }
    }

    pub fn move_page(&mut self, down: bool, view_size: usize) {
        if self.groups.is_empty() {
            return;
        }
        self.manual_rotation = 0;
        let current_abs: usize = self
            .groups
            .iter()
            .take(self.current_group_idx)
            .map(|g| g.len().saturating_add(1))
            .fold(0usize, usize::saturating_add)
            .saturating_add(1)
            .saturating_add(self.current_file_idx);
        let total_rows: usize = self
            .groups
            .iter()
            .map(|g| g.len().saturating_add(1))
            .fold(0usize, usize::saturating_add);
        let scroll_amount = view_size.max(1);
        let target_abs = if down {
            current_abs.saturating_add(scroll_amount).min(total_rows.saturating_sub(1))
        } else {
            current_abs.saturating_sub(scroll_amount)
        };
        let mut accum = 0usize;
        for (g_idx, group) in self.groups.iter().enumerate() {
            let g_len = group.len().saturating_add(1);
            if target_abs < accum.saturating_add(g_len) {
                let offset = target_abs.saturating_sub(accum);
                if offset == 0 {
                    if down {
                        self.current_group_idx = g_idx;
                        self.current_file_idx = 0;
                    } else if let Some(prev_idx) = g_idx.checked_sub(1) {
                        self.current_group_idx = prev_idx;
                        self.current_file_idx =
                            self.groups.get(prev_idx).map_or(0, |g| g.len().saturating_sub(1));
                    } else {
                        self.current_group_idx = 0;
                        self.current_file_idx = 0;
                    }
                } else {
                    self.current_group_idx = g_idx;
                    self.current_file_idx = offset.saturating_sub(1);
                }
                return;
            }
            accum = accum.saturating_add(g_len);
        }
    }

    fn toggle_delete(&mut self) {
        if let Some(path) = self.get_current_image_path().cloned()
            && !self.marked_for_deletion.remove(&path)
        {
            self.marked_for_deletion.insert(path);
        }
    }

    fn perform_deletion(&mut self) {
        if self.marked_for_deletion.is_empty() {
            return;
        }
        let mut success_count = 0usize;
        let mut failed_paths = HashSet::new();
        let deleted_paths: HashSet<PathBuf> = std::mem::take(&mut self.marked_for_deletion);
        let mut error_details = Vec::new();

        for path in &deleted_paths {
            let res = if self.use_trash {
                trash::delete(path).map_err(|e| e.to_string())
            } else {
                fs::remove_file(path).map_err(|e| e.to_string())
            };
            match res {
                Ok(()) => {
                    success_count = success_count.saturating_add(1);
                    let action = if self.use_trash { "TRASHED " } else { "DELETED " };
                    eprintln!("[DELETE] {action}{}", path.display());
                },
                Err(e) => {
                    error_details
                        .push(format!("• {:?}: {e}", path.file_name().unwrap_or_default(),));
                    failed_paths.insert(path.clone());
                },
            }
        }
        self.marked_for_deletion = failed_paths.clone();
        if success_count > 0 {
            for group in &mut self.groups {
                group
                    .retain(|f| !deleted_paths.contains(&f.path) || failed_paths.contains(&f.path));
            }
            self.prune_empty_groups_and_reanalyze();
            self.clamp_selection();
            self.selection_changed = true;
        }
        if failed_paths.is_empty() {
            let action = if self.use_trash { "trashed" } else { "permanently deleted" };
            self.set_status(format!("Successfully {action} {success_count} files."), false);
        } else {
            let mut full_msg = format!("Failed to delete {} files:\n\n", failed_paths.len());
            full_msg.push_str(&error_details.into_iter().take(5).collect::<Vec<_>>().join("\n"));
            if failed_paths.len() > 5 {
                full_msg.push_str("\n...and others.");
            }
            full_msg.push_str("\n\n(Press any key to dismiss)");
            self.error_popup = Some(full_msg);
        }
    }

    fn perform_delete_immediate(&mut self) {
        let Some(path) = self.get_current_image_path().cloned() else {
            return;
        };

        let res = if self.use_trash {
            trash::delete(&path).map_err(|e| e.to_string())
        } else {
            fs::remove_file(&path).map_err(|e| e.to_string())
        };

        match res {
            Ok(()) => {
                let filename = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
                let action_log = if self.use_trash { "TRASHED " } else { "DELETED " };
                eprintln!("[DELETE] {action_log}{}", path.display());

                let g_idx = self.current_group_idx;

                // Remove from current group and update or remove group_infos
                if let Some(group) = self.groups.get_mut(g_idx) {
                    group.retain(|f| f.path != path);
                    if group.is_empty() {
                        self.groups.remove(g_idx);
                        if g_idx < self.group_infos.len() {
                            self.group_infos.remove(g_idx);
                        }
                    } else if let Some(info) = self.group_infos.get_mut(g_idx) {
                        *info = analyze_group(group, &self.group_by, &self.ext_priorities);
                    }
                }

                self.clamp_selection();

                // Also remove from marked set if it was there
                self.marked_for_deletion.remove(&path);

                let action = if self.use_trash { "Trashed" } else { "Deleted" };
                self.set_status(format!("{action}: {filename}"), false);
                self.selection_changed = true;
            },
            Err(e) => {
                self.error_popup = Some(format!("Failed to delete:\n{e}"));
            },
        }
    }

    pub fn prune_empty_groups_and_reanalyze(&mut self) {
        let mut kept_groups = Vec::with_capacity(self.groups.len());
        let mut kept_infos = Vec::with_capacity(self.group_infos.len());
        let mut removed_before_current = 0usize;

        for (orig_idx, mut group) in self.groups.drain(..).enumerate() {
            if group.is_empty() {
                if orig_idx <= self.current_group_idx {
                    removed_before_current = removed_before_current.saturating_add(1);
                }
            } else {
                let info = analyze_group(&mut group, &self.group_by, &self.ext_priorities);
                kept_groups.push(group);
                kept_infos.push(info);
            }
        }

        self.groups = kept_groups;
        self.group_infos = kept_infos;
        self.current_group_idx = self.current_group_idx.saturating_sub(removed_before_current);
    }

    pub fn clamp_selection(&mut self) {
        if self.groups.is_empty() {
            self.current_group_idx = 0;
            self.current_file_idx = 0;
        } else {
            if self.current_group_idx >= self.groups.len() {
                self.current_group_idx = self.groups.len().saturating_sub(1);
            }
            let group_len = self.groups.get(self.current_group_idx).map_or(0, Vec::len);
            if self.current_file_idx >= group_len {
                self.current_file_idx = group_len.saturating_sub(1);
            }
        }
    }

    fn perform_search(&mut self, query: &str) {
        // EXIF-aware search (using SearchIndex and IndexStats) is handled by
        // gui::dialogs::perform_advanced_search; this is the filename-only fallback.
        self.search_results.clear();
        if query.is_empty() {
            self.show_search = false;
            return;
        }

        let re = match RegexBuilder::new(query).case_insensitive(true).build() {
            Ok(r) => r,
            Err(e) => {
                self.error_popup = Some(format!("Invalid Regex:\n{e}"));
                return;
            },
        };

        for (g_idx, group) in self.groups.iter().enumerate() {
            for (f_idx, file) in group.iter().enumerate() {
                let name = file.path.file_name().unwrap_or_default().to_string_lossy();

                if re.is_match(&name) {
                    self.search_results.push((g_idx, f_idx, "Filename".to_string()));
                }
            }
        }

        if let Some((g, f, match_source)) = self.search_results.first().cloned() {
            self.show_search = false;
            self.current_search_match = 0;
            self.current_group_idx = g;
            self.current_file_idx = f;
            self.selection_changed = true;
            let count = self.search_results.len();
            self.set_status(
                format!("Found {count} matches. Match 1/{count} in [{match_source}]. (F3/Shift+F3 to nav)"),
                false,
            );
        } else {
            self.error_popup = Some(format!("No matches found for:\n'{query}'"));
        }
    }

    fn jump_search(&mut self, next: bool) {
        if self.search_results.is_empty() {
            return;
        }

        if next {
            self.current_search_match = self
                .current_search_match
                .saturating_add(1)
                .checked_rem(self.search_results.len())
                .unwrap_or(0);
        } else if self.current_search_match == 0 {
            self.current_search_match = self.search_results.len().saturating_sub(1);
        } else {
            self.current_search_match = self.current_search_match.saturating_sub(1);
        }

        let Some(&(g, f, ref match_source)) = self.search_results.get(self.current_search_match)
        else {
            return;
        };
        self.current_group_idx = g;
        self.current_file_idx = f;
        self.selection_changed = true;
        self.set_status(
            format!(
                "Match {}/{} in [{match_source}]",
                self.current_search_match.saturating_add(1),
                self.search_results.len(),
            ),
            false,
        );
    }

    fn perform_move_marked(&mut self) {
        // Take ownership of the open DestinationDir so its dirfd lives for the
        // entire move operation and is dropped at the end of this function.
        // Using take() also frees `self` for mutable access below.
        let Some(dest) = self.move_dest_info.take() else {
            self.set_status("No move target opened".to_string(), true);
            return;
        };
        let target_dir = dest.path.clone();

        let paths_to_move: Vec<PathBuf> = if self.marked_for_deletion.is_empty() {
            if let Some(p) = self.get_current_image_path() {
                vec![p.clone()]
            } else {
                return; // Should be handled by InputIntent check, but safety check here
            }
        } else {
            self.marked_for_deletion.iter().cloned().collect()
        };

        if paths_to_move.is_empty() {
            return;
        }
        let mut success_count = 0usize;
        let mut failed_paths = HashSet::new();
        let mut error_details = Vec::new();
        // Track per-path outcomes so we can log them after the command completes.
        let mut moved_ok: Vec<(PathBuf, PathBuf)> = Vec::new();
        let mut moved_failed: Vec<(PathBuf, PathBuf, String)> = Vec::new();

        // Single batch call that reuses the kept-open dirfd for every file.
        self.last_moved_ok.clear();
        let results = fileops::move_files_into(&dest, &paths_to_move);
        for result in results {
            let filename = result.source.file_name().unwrap_or_default().to_os_string();
            match result.outcome {
                Ok(()) => {
                    success_count = success_count.saturating_add(1);
                    moved_ok.push((result.source, result.destination));
                },
                Err(e) => {
                    // e is a standard std::io::Error with a descriptive message
                    error_details.push(format!("• {filename:?}: {e}"));
                    moved_failed.push((result.source.clone(), result.destination, e.to_string()));
                    failed_paths.insert(result.source);
                },
            }
        }
        self.marked_for_deletion.retain(|p| failed_paths.contains(p));

        // Report what happened. Source dirs come from each input path's parent;
        // destination dir is `target_dir` for every entry. We list each unique
        // source dir once, then enumerate moved/failed files with full paths.
        {
            let mut src_dirs: Vec<PathBuf> =
                paths_to_move.iter().filter_map(|p| p.parent().map(Path::to_path_buf)).collect();
            src_dirs.sort();
            src_dirs.dedup();

            if src_dirs.is_empty() {
                eprintln!("[MOVE] source dir(s): (none)");
            } else {
                for d in &src_dirs {
                    eprintln!("[MOVE] source dir:      {}", d.display());
                }
            }
            eprintln!("[MOVE] destination dir: {}", target_dir.display());
            eprintln!(
                "[MOVE] moved {} file(s) successfully, {} failed:",
                moved_ok.len(),
                moved_failed.len()
            );
            for (src, dst) in &moved_ok {
                eprintln!("[MOVE]   OK   {}  ->  {}", src.display(), dst.display());
            }
            for (src, dst, err) in &moved_failed {
                eprintln!("[MOVE]   FAIL {}  ->  {}  ({err})", src.display(), dst.display());
            }
        }

        if success_count > 0 {
            self.last_moved_ok.clone_from(&moved_ok);
            let paths_to_move_set: HashSet<PathBuf> = paths_to_move.into_iter().collect();
            // Remove moved files from groups in O(1) per file
            for group in &mut self.groups {
                group.retain(|f| {
                    !paths_to_move_set.contains(&f.path) || failed_paths.contains(&f.path)
                });
            }

            // Clean up empty groups
            self.prune_empty_groups_and_reanalyze();

            self.clamp_selection();
            self.selection_changed = true;
        }

        if failed_paths.is_empty() {
            self.set_status(format!("Moved {success_count} files to {target_dir:?}"), false);
        } else {
            let mut full_msg = format!("Failed to move {} files:\n\n", failed_paths.len());
            full_msg.push_str(&error_details.into_iter().take(5).collect::<Vec<_>>().join("\n"));
            if failed_paths.len() > 5 {
                full_msg.push_str("\n...and others.");
            }
            if success_count > 0 {
                full_msg.push_str(&format!("\n\n({success_count} files moved successfully)"));
            }
            full_msg.push_str("\n\n(Press any key to dismiss)");
            self.error_popup = Some(full_msg);
        }
    }
}

/// Returns a map of `(dev, ino)` -> `Vec<usize>` for files that are hardlinked
pub fn get_hardlink_groups(group: &[FileMetadata]) -> HashMap<u128, Vec<usize>> {
    let mut groups: HashMap<u128, Vec<usize>> = HashMap::with_capacity(group.len());

    for (idx, f) in group.iter().enumerate() {
        groups.entry(f.unique_file_id).or_default().push(idx);
    }
    // Only keep groups with 2+ files (actual hardlinks)
    groups.retain(|_, v| v.len() > 1);

    groups
}

#[cfg(test)]
mod tests {
    use jiff::Timestamp;

    use super::*;
    use crate::GroupStatus;

    fn make_file(
        name: &str,
        size: u64,
        modified_secs: i64,
        resolution: Option<(u32, u32)>,
    ) -> FileMetadata {
        FileMetadata {
            path: PathBuf::from(name),
            size,
            modified: Timestamp::from_second(modified_secs).unwrap_or(Timestamp::UNIX_EPOCH),
            pdqhash: None,
            pdq_quality: None,
            resolution,
            content_hash: [0u8; 32],
            pixel_hash: None,
            orientation: 1,
            gps_pos: None,
            unique_file_id: 0,
            exif_timestamp: None,
        }
    }

    #[test]
    fn perform_sort_and_group_sort_preserve_selected_file() {
        let g0 = vec![
            make_file("small.jpg", 200, 100, Some((800, 600))),
            make_file("big.jpg", 2_000, 200, Some((4000, 3000))),
        ];
        let g1 = vec![
            make_file("older.jpg", 500, 50, Some((1000, 1000))),
            make_file("newer.jpg", 500, 500, Some((2000, 2000))),
        ];
        let infos = vec![
            GroupInfo { max_dist: 10, status: GroupStatus::None },
            GroupInfo { max_dist: 0, status: GroupStatus::AllIdentical },
        ];

        let mut state =
            AppState::new(vec![g0, g1], infos, false, false, "name".to_string(), HashMap::new());
        // Select "big.jpg" in group 0 (index 1)
        state.current_group_idx = 0;
        state.current_file_idx = 1;
        state.search_results.push((0, 1, "Filename".to_string()));

        // Re-sorting files within groups by resolution-desc moves big.jpg to index 0
        state.perform_sort("resolution-desc");
        assert_eq!(state.group_by, "resolution-desc");
        assert_eq!(state.current_group_idx, 0);
        assert_eq!(state.current_file_idx, 0);
        assert_eq!(state.get_current_image_path(), Some(&PathBuf::from("big.jpg")));
        assert!(state.search_results.is_empty());

        // Re-sorting groups by default (identical first) moves g1 ahead of g0,
        // and selection follows "big.jpg" to group 1, file 0.
        state.perform_group_sort(GroupSortOrder::Distance, true);
        assert_eq!(state.current_group_idx, 1);
        assert_eq!(state.current_file_idx, 0);
        assert_eq!(state.get_current_image_path(), Some(&PathBuf::from("big.jpg")));

        // Re-sorting groups by size-desc with identical_first=false puts g0 (2000B) first again.
        state.perform_group_sort(GroupSortOrder::SizeDesc, false);
        assert_eq!(state.current_group_idx, 0);
        assert_eq!(state.current_file_idx, 0);
        assert_eq!(state.get_current_image_path(), Some(&PathBuf::from("big.jpg")));
    }

    #[test]
    fn perform_sort_matches_analyze_group_with_ext_priorities() {
        let ext_priorities: HashMap<String, usize> =
            [("jpg".to_string(), 0), ("jpeg".to_string(), 1)].into_iter().collect();

        let mut initial = vec![
            make_file("small.jpg", 100, 100, Some((1920, 1080))),
            make_file("tie.png", 500, 100, Some((1920, 1080))),
            make_file("tie.jpg", 500, 100, Some((1920, 1080))),
            make_file("large.png", 2_000, 100, Some((1920, 1080))),
        ];
        for (i, f) in initial.iter_mut().enumerate() {
            f.content_hash = [u8::try_from(i.saturating_add(1)).unwrap_or(1); 32];
        }

        let mut analyzed = initial.clone();
        let info = analyze_group(&mut analyzed, "size-desc", &ext_priorities);

        let mut state = AppState::new(
            vec![initial],
            vec![info],
            false,
            false,
            "name".to_string(),
            ext_priorities,
        );
        state.perform_sort("size-desc");

        let analyzed_names: Vec<&str> = analyzed.iter().filter_map(|f| f.path.to_str()).collect();
        let state_names: Vec<&str> = state
            .groups
            .first()
            .map(|g| g.iter().filter_map(|f| f.path.to_str()).collect())
            .unwrap_or_default();

        assert_eq!(analyzed_names, vec!["large.png", "tie.jpg", "tie.png", "small.jpg"]);
        assert_eq!(state_names, analyzed_names);
    }
}

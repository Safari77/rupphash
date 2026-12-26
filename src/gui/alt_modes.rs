use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
};

use eframe::egui;

use crate::fileops::DestinationDir;

pub(super) const SLOT_COUNT: usize = 5;

/// Active operation targeted by `Alt+1..5` (and cleared by `Alt+0`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum AltTagMode {
    #[default]
    Rename,
    Move,
    Rate,
}

impl AltTagMode {
    #[must_use]
    pub const fn next(self) -> Self {
        match self {
            Self::Rename => Self::Move,
            Self::Move => Self::Rate,
            Self::Rate => Self::Rename,
        }
    }

    #[must_use]
    pub const fn short_label(self) -> &'static str {
        match self {
            Self::Rename => "Rename",
            Self::Move => "Move",
            Self::Rate => "Rate",
        }
    }

    #[must_use]
    pub const fn header_label(self) -> &'static str {
        match self {
            Self::Rename => "Alt+[1-5]: Rename",
            Self::Move => "Alt+[1-5]: Move",
            Self::Rate => "Alt+[1-5]: Rate",
        }
    }

    #[must_use]
    pub const fn accent_color(self) -> egui::Color32 {
        match self {
            Self::Rename => egui::Color32::from_rgb(130, 195, 255),
            Self::Move => egui::Color32::from_rgb(110, 230, 195),
            Self::Rate => egui::Color32::from_rgb(255, 205, 85),
        }
    }
}

#[must_use]
pub(super) const fn move_slot_color(slot: u8) -> egui::Color32 {
    match slot {
        1 => egui::Color32::from_rgb(95, 225, 195),
        2 => egui::Color32::from_rgb(120, 210, 255),
        3 => egui::Color32::from_rgb(185, 235, 130),
        4 => egui::Color32::from_rgb(255, 195, 120),
        _ => egui::Color32::from_rgb(220, 165, 255),
    }
}

/// Session-scoped Move bucket queues `[1..=5]` with editable target directories.
///
/// While `dialog_open` is true, `opened_dirs` retains an open [`DestinationDir`]
/// handle for each valid non-empty slot so moves execute against the exact
/// directory inode/handle confirmed in the dialog (TOCTOU-safe).
#[derive(Debug, Default)]
pub(super) struct MoveBucketsState {
    pub dirs: [String; SLOT_COUNT],
    pub opened_dirs: [Option<DestinationDir>; SLOT_COUNT],
    pub tags: HashMap<PathBuf, u8>,
    pub dialog_open: bool,
}

impl MoveBucketsState {
    #[must_use]
    pub fn new(initial_dirs: [String; SLOT_COUNT]) -> Self {
        Self {
            dirs: initial_dirs,
            opened_dirs: std::array::from_fn(|_| None),
            tags: HashMap::new(),
            dialog_open: false,
        }
    }

    /// Open the Move Buckets dialog and eagerly open [`DestinationDir`] handles
    /// for every configured non-empty slot.
    pub fn open_dialog(&mut self) {
        self.dialog_open = true;
        self.refresh_opened_dirs();
    }

    /// Close the Move Buckets dialog and drop all retained directory handles.
    pub fn close_dialog(&mut self) {
        self.dialog_open = false;
        for slot in &mut self.opened_dirs {
            *slot = None;
        }
    }

    /// Re-open the retained [`DestinationDir`] handle for slot index `idx`.
    pub fn refresh_slot(&mut self, idx: usize) {
        let Some(dir_str) = self.dirs.get(idx) else {
            return;
        };
        let trimmed = dir_str.trim();
        let next =
            if trimmed.is_empty() { None } else { DestinationDir::open(Path::new(trimmed)).ok() };
        if let Some(slot_ref) = self.opened_dirs.get_mut(idx) {
            *slot_ref = next;
        }
    }

    /// Refresh retained [`DestinationDir`] handles for all slots.
    pub fn refresh_opened_dirs(&mut self) {
        for idx in 0..SLOT_COUNT {
            self.refresh_slot(idx);
        }
    }

    /// Take the retained [`DestinationDir`] handle for 1-based `slot`.
    pub fn take_opened_dir(&mut self, slot: u8) -> Option<DestinationDir> {
        let idx = usize::from(slot.checked_sub(1)?);
        self.opened_dirs.get_mut(idx).and_then(Option::take)
    }

    #[must_use]
    pub fn tag_for(&self, path: &Path) -> Option<u8> {
        self.tags.get(path).copied()
    }

    #[must_use]
    pub fn has_any_tags(&self) -> bool {
        !self.tags.is_empty()
    }

    #[must_use]
    pub fn counts(&self) -> [usize; SLOT_COUNT] {
        let mut counts = [0usize; SLOT_COUNT];
        for &slot in self.tags.values() {
            if let Some(c) = slot.checked_sub(1).and_then(|i| counts.get_mut(usize::from(i))) {
                *c = c.saturating_add(1);
            }
        }
        counts
    }

    /// Toggle Move slot `1..=5` across all `paths` (single file or RAW stack).
    /// Returns `true` when assigned, `false` when cleared.
    pub fn toggle_tag_paths(&mut self, paths: &[PathBuf], slot: u8) -> bool {
        if !(1..=SLOT_COUNT as u8).contains(&slot) || paths.is_empty() {
            return false;
        }
        let all_same = paths.iter().all(|p| self.tags.get(p).copied() == Some(slot));
        if all_same {
            for p in paths {
                self.tags.remove(p);
            }
            false
        } else {
            for p in paths {
                self.tags.insert(p.clone(), slot);
            }
            true
        }
    }

    pub fn clear_tag_paths(&mut self, paths: &[PathBuf]) -> bool {
        let mut removed = false;
        for p in paths {
            if self.tags.remove(p).is_some() {
                removed = true;
            }
        }
        removed
    }

    pub fn clear_slot(&mut self, slot: u8) {
        self.tags.retain(|_, &mut s| s != slot);
    }

    pub fn migrate_path(&mut self, old_path: &Path, new_path: &Path) {
        if let Some(slot) = self.tags.remove(old_path) {
            self.tags.insert(new_path.to_path_buf(), slot);
        }
    }

    pub fn remove_paths(&mut self, paths: &HashSet<PathBuf>) {
        self.tags.retain(|p, _| !paths.contains(p));
    }

    #[must_use]
    pub fn dir_for_slot(&self, slot: u8) -> &str {
        slot.checked_sub(1).and_then(|i| self.dirs.get(usize::from(i))).map_or("", |s| s.trim())
    }
}

#[derive(Debug, Default)]
pub(super) struct AltModeBarActions {
    pub set_mode: Option<AltTagMode>,
    pub open_rename_dialog: bool,
    pub open_move_dialog: bool,
    pub set_rating: Option<u8>,
}

/// Persistent header bar pinned at the top of the left sidebar showing the active `Alt+[1-5]` mode.
pub(super) fn render_alt_mode_bar(
    ui: &mut egui::Ui,
    mode: AltTagMode,
    rename_counts: [usize; SLOT_COUNT],
    move_counts: [usize; SLOT_COUNT],
    move_dirs: &[String; SLOT_COUNT],
    current_rating: u8,
    has_current_file: bool,
) -> AltModeBarActions {
    let mut actions = AltModeBarActions::default();

    egui::Frame::new()
        .fill(egui::Color32::from_rgb(30, 34, 42))
        .corner_radius(4.0)
        .inner_margin(egui::Margin::symmetric(6, 4))
        .show(ui, |ui| {
            ui.horizontal_wrapped(|ui| {
                let badge_resp = ui
                    .button(
                        egui::RichText::new(mode.header_label())
                            .strong()
                            .small()
                            .color(mode.accent_color()),
                    )
                    .on_hover_text("Click or press Alt+` to cycle Rename / Move / Rate");
                if badge_resp.clicked() {
                    actions.set_mode = Some(mode.next());
                }

                for candidate in [AltTagMode::Rename, AltTagMode::Move, AltTagMode::Rate] {
                    let selected = candidate == mode;
                    let text = if selected {
                        egui::RichText::new(candidate.short_label())
                            .small()
                            .strong()
                            .color(egui::Color32::BLACK)
                    } else {
                        egui::RichText::new(candidate.short_label())
                            .small()
                            .color(egui::Color32::from_gray(190))
                    };
                    let btn = egui::Button::new(text).fill(if selected {
                        candidate.accent_color()
                    } else {
                        egui::Color32::from_rgb(44, 49, 60)
                    });
                    if ui.add(btn).clicked() {
                        actions.set_mode = Some(candidate);
                    }
                }
            });

            match mode {
                AltTagMode::Rename => {
                    let total: usize = rename_counts.iter().copied().fold(0, usize::saturating_add);
                    if total > 0 {
                        ui.horizontal_wrapped(|ui| {
                            ui.spacing_mut().item_spacing.x = 6.0;
                            for (idx, &count) in rename_counts.iter().enumerate() {
                                if count > 0 {
                                    let slot = idx.saturating_add(1) as u8;
                                    ui.label(
                                        egui::RichText::new(format!("[{slot}]:{count}"))
                                            .small()
                                            .monospace()
                                            .color(crate::gui::batch_rename::tag_color(slot)),
                                    );
                                }
                            }
                            if ui.small_button("Rename...").clicked() {
                                actions.open_rename_dialog = true;
                            }
                        });
                    }
                },
                AltTagMode::Move => {
                    ui.horizontal_wrapped(|ui| {
                        ui.spacing_mut().item_spacing.x = 6.0;
                        for (idx, &count) in move_counts.iter().enumerate() {
                            let slot = idx.saturating_add(1) as u8;
                            let dir = move_dirs.get(idx).map_or("", |s| s.trim());
                            let short_dir = if dir.is_empty() {
                                "(unset)"
                            } else {
                                Path::new(dir).file_name().and_then(|n| n.to_str()).unwrap_or(dir)
                            };
                            if count > 0 || !dir.is_empty() {
                                let label = if count > 0 {
                                    format!("[{slot}]:{short_dir}({count})")
                                } else {
                                    format!("[{slot}]:{short_dir}")
                                };
                                ui.label(
                                    egui::RichText::new(label)
                                        .small()
                                        .monospace()
                                        .color(move_slot_color(slot)),
                                );
                            }
                        }
                        if ui.small_button("Move / Dirs...").clicked() {
                            actions.open_move_dialog = true;
                        }
                    });
                },
                AltTagMode::Rate => {
                    ui.horizontal(|ui| {
                        ui.spacing_mut().item_spacing.x = 2.0;
                        ui.label(
                            egui::RichText::new("Selected:").small().color(egui::Color32::GRAY),
                        );
                        for star in 1..=5u8 {
                            let lit = star <= current_rating;
                            let glyph = if lit { "★" } else { "☆" };
                            let col = if lit {
                                egui::Color32::from_rgb(255, 205, 85)
                            } else {
                                egui::Color32::from_gray(120)
                            };
                            if ui
                                .add_enabled(
                                    has_current_file,
                                    egui::Button::new(egui::RichText::new(glyph).color(col))
                                        .frame(false),
                                )
                                .on_hover_text(format!("Set rating {star} (Alt+{star})"))
                                .clicked()
                            {
                                actions.set_rating =
                                    Some(if current_rating == star { 0 } else { star });
                            }
                        }
                        if current_rating > 0
                            && ui
                                .small_button("Clear")
                                .on_hover_text("Clear rating (Alt+0)")
                                .clicked()
                        {
                            actions.set_rating = Some(0);
                        }
                    });
                },
            }
        });
    ui.add_space(4.0);

    actions
}

#[derive(Debug, Default)]
pub(super) struct MoveDialogAction {
    pub execute: bool,
    pub save_dirs: bool,
}

/// Renders the Move Buckets `[1..5]` dialog with editable target directories and preview list.
pub(super) fn render_move_buckets_dialog(
    ctx: &egui::Context,
    state: &mut MoveBucketsState,
) -> MoveDialogAction {
    let mut action = MoveDialogAction::default();
    if !state.dialog_open {
        return action;
    }

    let counts = state.counts();
    let total_queued: usize = counts.iter().copied().fold(0, usize::saturating_add);
    let mut invalid_queued_slots: Vec<u8> = Vec::new();
    let mut close = false;

    egui::Window::new("Move Buckets (Alt+1..5)")
        .id(egui::Id::unique("move_buckets_window"))
        .collapsible(false)
        .resizable(true)
        .anchor(egui::Align2::CENTER_CENTER, egui::Vec2::ZERO)
        .default_size(egui::vec2(640.0, 440.0))
        .show(ctx, |ui| {
            ui.label(
                egui::RichText::new(
                    "Edit target directories for slots [1]..[5]. Changes apply immediately this session; click \"Save to phdupes.toml\" to persist.",
                )
                .small()
                .color(egui::Color32::from_gray(190)),
            );
            ui.add_space(6.0);

            egui::Grid::new("move_dirs_grid").num_columns(4).spacing([8.0, 6.0]).show(ui, |ui| {
                for idx in 0..SLOT_COUNT {
                    let slot = idx.saturating_add(1) as u8;
                    let count = counts.get(idx).copied().unwrap_or(0);
                    ui.label(
                        egui::RichText::new(format!("[{slot}] ({count})"))
                            .monospace()
                            .strong()
                            .color(move_slot_color(slot)),
                    );
                    let mut edited = false;
                    let mut is_empty_str = true;
                    if let Some(dir_buf) = state.dirs.get_mut(idx) {
                        let resp = ui.add(
                            egui::TextEdit::singleline(dir_buf)
                                .desired_width(370.0)
                                .hint_text("/path/to/destination"),
                        );
                        edited = resp.changed();
                        is_empty_str = dir_buf.trim().is_empty();
                    }
                    if edited {
                        state.refresh_slot(idx);
                    }
                    if is_empty_str {
                        ui.label(
                            egui::RichText::new("unset")
                                .small()
                                .color(egui::Color32::GRAY),
                        );
                        if count > 0 {
                            invalid_queued_slots.push(slot);
                        }
                    } else if state.opened_dirs.get(idx).and_then(Option::as_ref).is_some() {
                        ui.label(
                            egui::RichText::new("OK")
                                .small()
                                .color(egui::Color32::LIGHT_GREEN),
                        );
                    } else {
                        ui.label(
                            egui::RichText::new("missing")
                                .small()
                                .color(egui::Color32::from_rgb(255, 110, 110)),
                        );
                        if count > 0 {
                            invalid_queued_slots.push(slot);
                        }
                    }
                    if count > 0 && ui.small_button("Clear").clicked() {
                        state.clear_slot(slot);
                    } else {
                        ui.label("");
                    }
                    ui.end_row();
                }
            });

            ui.separator();
            ui.label(egui::RichText::new(format!("Queued files: {total_queued}")).strong());
            egui::ScrollArea::vertical().max_height(180.0).show(ui, |ui| {
                for slot in 1..=SLOT_COUNT as u8 {
                    let mut paths: Vec<&PathBuf> = state
                        .tags
                        .iter()
                        .filter_map(|(p, &s)| (s == slot).then_some(p))
                        .collect();
                    if paths.is_empty() {
                        continue;
                    }
                    paths.sort();
                    let dir = state.dir_for_slot(slot);
                    ui.label(
                        egui::RichText::new(format!(
                            "[{slot}] {} file(s) -> {}",
                            paths.len(),
                            if dir.is_empty() { "<unset>" } else { dir }
                        ))
                        .strong()
                        .color(move_slot_color(slot)),
                    );
                    for p in paths.iter().take(40) {
                        ui.label(
                            egui::RichText::new(format!("  {}", p.display()))
                                .small()
                                .monospace(),
                        );
                    }
                    if paths.len() > 40 {
                        ui.label(
                            egui::RichText::new(format!("  ... and {} more", paths.len() - 40))
                                .small()
                                .color(egui::Color32::GRAY),
                        );
                    }
                }
            });

            ui.separator();
            if !invalid_queued_slots.is_empty() {
                ui.colored_label(
                    egui::Color32::from_rgb(255, 120, 120),
                    format!(
                        "Set existing directories for queued slot(s): {:?}",
                        invalid_queued_slots
                    ),
                );
            }
            ui.horizontal(|ui| {
                if ui.button("Save dirs to phdupes.toml").clicked() {
                    action.save_dirs = true;
                }
                let can_exec = total_queued > 0 && invalid_queued_slots.is_empty();
                if ui
                    .add_enabled(can_exec, egui::Button::new(format!("Move {total_queued} file(s)")))
                    .clicked()
                {
                    action.execute = true;
                }
                if ui.button("Close (Esc)").clicked() {
                    close = true;
                }
            });
        });

    if close {
        state.close_dialog();
    }
    action
}

/// Format a 1..=5 rating as a compact amber star badge string.
#[must_use]
pub(super) fn rating_stars_text(rating: u8) -> String {
    match rating {
        1 => "★ ",
        2 => "★★ ",
        3 => "★★★ ",
        4 => "★★★★ ",
        5 => "★★★★★ ",
        _ => "",
    }
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alt_tag_mode_cycles_exhaustively() {
        let mut m = AltTagMode::Rename;
        m = m.next();
        assert_eq!(m, AltTagMode::Move);
        m = m.next();
        assert_eq!(m, AltTagMode::Rate);
        m = m.next();
        assert_eq!(m, AltTagMode::Rename);
    }

    #[test]
    fn move_buckets_toggle_and_counts() {
        let mut st = MoveBucketsState::new(std::array::from_fn(|_| String::new()));
        let p = PathBuf::from("/tmp/a.jpg");
        assert!(st.toggle_tag_paths(std::slice::from_ref(&p), 2));
        assert_eq!(st.counts(), [0, 1, 0, 0, 0]);
        assert!(!st.toggle_tag_paths(std::slice::from_ref(&p), 2));
        assert_eq!(st.counts(), [0, 0, 0, 0, 0]);
        assert!(st.toggle_tag_paths(std::slice::from_ref(&p), 4));
        assert_eq!(st.tag_for(&p), Some(4));
        st.clear_slot(4);
        assert!(!st.has_any_tags());
    }
}

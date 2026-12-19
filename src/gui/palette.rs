use eframe::egui;

use crate::keybindings::{BindId, KEYBINDINGS, KeySection, Keybinding, fuzzy_match};

#[derive(Debug, Default)]
pub(super) struct CommandPaletteState {
    pub open: bool,
    pub query: String,
    pub selected: usize,
    pub focus_requested: bool,
}

impl CommandPaletteState {
    pub fn toggle(&mut self) {
        self.open = !self.open;
        if self.open {
            self.query.clear();
            self.selected = 0;
            self.focus_requested = false;
        }
    }

    pub fn close(&mut self) {
        self.open = false;
    }
}

#[derive(Debug, Default)]
pub(super) struct ShortcutsOverlayState {
    pub open: bool,
    pub filter: String,
}

impl ShortcutsOverlayState {
    pub fn toggle(&mut self) {
        self.open = !self.open;
        if self.open {
            self.filter.clear();
        }
    }

    pub fn close(&mut self) {
        self.open = false;
    }
}

/// Renders the Ctrl+K fuzzy command palette and returns a chosen [`BindId`] when invoked.
pub(super) fn render_command_palette(
    ctx: &egui::Context,
    state: &mut CommandPaletteState,
    view_mode: bool,
    view_flatten: bool,
) -> Option<BindId> {
    if !state.open {
        return None;
    }

    let mut matches: Vec<(i32, &Keybinding)> = KEYBINDINGS
        .iter()
        .filter(|b| {
            b.palette_visible && b.gui_label.is_some() && b.scope.matches(view_mode, view_flatten)
        })
        .filter_map(|b| fuzzy_match(&state.query, b).map(|score| (score, b)))
        .collect();
    matches.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.title.cmp(b.1.title)));

    if matches.is_empty() {
        state.selected = 0;
    } else if state.selected >= matches.len() {
        state.selected = matches.len().saturating_sub(1);
    }

    let mut invoke: Option<BindId> = None;
    let mut close_requested = false;

    if ctx.input(|i| i.key_pressed(egui::Key::ArrowDown)) && !matches.is_empty() {
        state.selected = state.selected.saturating_add(1).min(matches.len().saturating_sub(1));
    }
    if ctx.input(|i| i.key_pressed(egui::Key::ArrowUp)) && state.selected > 0 {
        state.selected = state.selected.saturating_sub(1);
    }
    if ctx.input(|i| i.key_pressed(egui::Key::Enter))
        && let Some((_, binding)) = matches.get(state.selected)
    {
        invoke = Some(binding.id);
        close_requested = true;
    }

    egui::Window::new("Command Palette")
        .id(egui::Id::unique("command_palette_window"))
        .title_bar(false)
        .collapsible(false)
        .resizable(false)
        .anchor(egui::Align2::CENTER_TOP, egui::vec2(0.0, 64.0))
        .fixed_size(egui::vec2(560.0, 400.0))
        .frame(
            egui::Frame::window(&ctx.global_style())
                .fill(egui::Color32::from_rgb(24, 26, 32))
                .stroke(egui::Stroke::new(1.0, egui::Color32::from_rgb(90, 120, 175)))
                .inner_margin(egui::Margin::same(12)),
        )
        .show(ctx, |ui| {
            ui.horizontal(|ui| {
                ui.label(
                    egui::RichText::new("Ctrl+K")
                        .monospace()
                        .small()
                        .color(egui::Color32::from_rgb(130, 175, 255)),
                );
                let resp = ui.add_sized(
                    egui::vec2(ui.available_width() - 48.0, 24.0),
                    egui::TextEdit::singleline(&mut state.query)
                        .hint_text("Type a command or shortcut..."),
                );
                if !state.focus_requested {
                    resp.request_focus();
                    state.focus_requested = true;
                }
                if resp.changed() {
                    state.selected = 0;
                }
                if ui.small_button("Esc").clicked() {
                    close_requested = true;
                }
            });
            ui.separator();

            if matches.is_empty() {
                ui.centered_and_justified(|ui| {
                    ui.label(
                        egui::RichText::new("No matching commands").color(egui::Color32::GRAY),
                    );
                });
                return;
            }

            egui::ScrollArea::vertical().max_height(330.0).show(ui, |ui| {
                for (idx, (_, binding)) in matches.iter().enumerate() {
                    let is_selected = idx == state.selected;
                    let fill = if is_selected {
                        egui::Color32::from_rgb(48, 72, 118)
                    } else {
                        egui::Color32::TRANSPARENT
                    };
                    let row_resp = egui::Frame::new()
                        .fill(fill)
                        .corner_radius(4.0)
                        .inner_margin(egui::Margin::symmetric(8, 5))
                        .show(ui, |ui| {
                            ui.horizontal(|ui| {
                                ui.vertical(|ui| {
                                    ui.label(
                                        egui::RichText::new(binding.title)
                                            .strong()
                                            .color(egui::Color32::WHITE),
                                    );
                                    ui.label(
                                        egui::RichText::new(binding.description)
                                            .small()
                                            .color(egui::Color32::from_gray(180)),
                                    );
                                });
                                ui.with_layout(
                                    egui::Layout::right_to_left(egui::Align::Center),
                                    |ui| {
                                        if let Some(key) = binding.gui_label {
                                            ui.label(
                                                egui::RichText::new(key)
                                                    .monospace()
                                                    .small()
                                                    .color(egui::Color32::from_rgb(180, 210, 255)),
                                            );
                                        }
                                        ui.label(
                                            egui::RichText::new(binding.section.short_name())
                                                .small()
                                                .color(egui::Color32::from_gray(135)),
                                        );
                                    },
                                );
                            });
                        })
                        .response;
                    let click = ui.interact(
                        row_resp.rect,
                        ui.scope_id().with(("palette_row", idx)),
                        egui::Sense::click(),
                    );
                    if is_selected {
                        row_resp.scroll_to_me(Some(egui::Align::Center));
                    }
                    if click.hovered() {
                        state.selected = idx;
                    }
                    if click.clicked() {
                        invoke = Some(binding.id);
                        close_requested = true;
                    }
                }
            });
        });

    if close_requested {
        state.close();
    }
    invoke
}

/// Renders the F1 / ? keyboard shortcut reference overlay from [`KEYBINDINGS`].
pub(super) fn render_shortcuts_overlay(
    ctx: &egui::Context,
    state: &mut ShortcutsOverlayState,
    view_mode: bool,
) {
    if !state.open {
        return;
    }

    let query = state.filter.trim().to_ascii_lowercase();
    let mut close_requested = false;

    egui::Window::new("Keyboard Shortcuts (generated from src/keybindings.rs)")
        .id(egui::Id::unique("shortcuts_overlay_window"))
        .collapsible(false)
        .resizable(true)
        .anchor(egui::Align2::CENTER_CENTER, egui::Vec2::ZERO)
        .default_size(egui::vec2(820.0, 560.0))
        .show(ctx, |ui| {
            ui.horizontal(|ui| {
                ui.add(
                    egui::TextEdit::singleline(&mut state.filter)
                        .hint_text("Filter shortcuts...")
                        .desired_width(280.0),
                );
                let mode_text = if view_mode { "Active mode: View" } else { "Active mode: Dupes" };
                ui.label(egui::RichText::new(mode_text).small().color(egui::Color32::LIGHT_BLUE));
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui.button("Close (Esc / F1 / ?)").clicked() {
                        close_requested = true;
                    }
                });
            });
            ui.separator();

            egui::ScrollArea::vertical().auto_shrink([false, false]).show(ui, |ui| {
                for &section in KeySection::ALL {
                    let entries: Vec<&Keybinding> = KEYBINDINGS
                        .iter()
                        .filter(|b| b.section == section && b.gui_label.is_some())
                        .filter(|b| {
                            query.is_empty()
                                || b.title.to_ascii_lowercase().contains(&query)
                                || b.description.to_ascii_lowercase().contains(&query)
                                || b.gui_label.unwrap_or("").to_ascii_lowercase().contains(&query)
                        })
                        .collect();
                    if entries.is_empty() {
                        continue;
                    }

                    ui.add_space(6.0);
                    ui.label(
                        egui::RichText::new(section.header())
                            .strong()
                            .color(egui::Color32::from_rgb(255, 210, 120)),
                    );
                    egui::Grid::new(("shortcuts_grid", section))
                        .num_columns(2)
                        .spacing([16.0, 4.0])
                        .striped(true)
                        .show(ui, |ui| {
                            for b in entries {
                                ui.label(
                                    egui::RichText::new(b.gui_label.unwrap_or(""))
                                        .monospace()
                                        .color(egui::Color32::from_rgb(165, 210, 255)),
                                );
                                let mut desc = b.description.to_string();
                                if let Some(badge) = b.scope.badge() {
                                    desc.push_str(&format!("  [{badge}]"));
                                }
                                ui.label(desc);
                                ui.end_row();
                            }
                        });
                }
            });
        });

    if close_requested {
        state.close();
    }
}

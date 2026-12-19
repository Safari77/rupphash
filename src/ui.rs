use std::{
    fs,
    io::{self, Stdout},
    path::PathBuf,
    time::Duration,
};

use crossterm::{
    event::{self, Event, KeyCode, KeyEventKind, KeyModifiers},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use ratatui::{
    prelude::*,
    widgets::{Block, Borders, Clear, List, ListItem, ListState, Paragraph, Wrap},
};

use crate::{
    GroupStatus, format_relative_time, format_timestamp,
    keybindings::{BindId, match_tui_bind, render_tui_help_text},
    state::{
        AppState, InputIntent, format_path_depth, get_bit_identical_counts, get_hardlink_groups,
    },
};

/// RAII guard to ensure raw mode and alternate screen are always restored on exit or panic.
struct TerminalGuard;

impl TerminalGuard {
    fn enter() -> io::Result<Self> {
        enable_raw_mode()?;
        if let Err(e) = execute!(io::stdout(), EnterAlternateScreen) {
            let _ = disable_raw_mode();
            return Err(e);
        }
        Ok(Self)
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), LeaveAlternateScreen);
    }
}

pub struct TuiApp {
    state: AppState,
    list_state: ListState,
    view_height: usize,
    rename_buffer: String,
    show_move_input: bool,
    move_buffer: String,
    move_completion_candidates: Vec<String>,
    move_completion_index: usize,
    search_buffer: String,
    show_help: bool,
    // Completion state
    completion_candidates: Vec<String>,
    completion_index: usize,
}

impl TuiApp {
    pub fn new(state: AppState) -> Self {
        let mut list_state = ListState::default();
        if !state.groups.is_empty() {
            list_state.select(Some(0));
        }
        Self {
            state,
            list_state,
            view_height: 0,
            rename_buffer: String::new(),
            show_move_input: false,
            move_buffer: String::new(),
            move_completion_candidates: Vec::new(),
            move_completion_index: 0,
            search_buffer: String::new(),
            show_help: false,
            completion_candidates: Vec::new(),
            completion_index: 0,
        }
    }

    pub fn run(&mut self) -> io::Result<()> {
        let _guard = TerminalGuard::enter()?;
        let mut stdout = io::stdout();
        self.run_loop(&mut stdout)
    }

    fn run_loop(&mut self, terminal: &mut Stdout) -> io::Result<()> {
        let mut tui = Terminal::new(CrosstermBackend::new(terminal))?;

        while !self.state.exit_requested {
            tui.draw(|frame| self.render(frame))?;

            if event::poll(Duration::from_millis(100))?
                && let Event::Key(key) = event::read()?
                && key.kind == KeyEventKind::Press
            {
                self.handle_key(key.code, key.modifiers);
            }

            // Sync list state with app state
            self.sync_list_state();
        }
        Ok(())
    }

    fn sync_list_state(&mut self) {
        if self.state.groups.is_empty() {
            self.list_state.select(None);
            return;
        }
        let abs_idx: usize = self
            .state
            .groups
            .iter()
            .take(self.state.current_group_idx)
            .map(|g| g.len().saturating_add(1))
            .fold(0usize, usize::saturating_add)
            .saturating_add(1)
            .saturating_add(self.state.current_file_idx);
        self.list_state.select(Some(abs_idx));
    }

    fn handle_key(&mut self, code: KeyCode, modifiers: KeyModifiers) {
        // Error Popup
        if self.state.error_popup.is_some() {
            self.state.handle_input(InputIntent::Cancel);
            return;
        }

        // Move
        if self.show_move_input {
            match code {
                KeyCode::Esc => {
                    self.show_move_input = false;
                    self.move_buffer.clear();
                },
                KeyCode::Enter => {
                    let path = PathBuf::from(&self.move_buffer);
                    if path.is_dir() {
                        self.state.move_target = Some(path);
                        self.show_move_input = false;
                        self.state.handle_input(InputIntent::MoveMarked);
                    } else {
                        self.show_move_input = false;
                        self.state.set_status(
                            format!("Move target is not a directory: {}", self.move_buffer),
                            true,
                        );
                    }
                },
                KeyCode::Backspace => {
                    self.move_buffer.pop();
                },
                KeyCode::Char(c) => {
                    self.move_buffer.push(c);
                },
                KeyCode::Tab => {
                    // Similar Directory-Only Completion Logic as GUI
                    let path_buf = PathBuf::from(&self.move_buffer);
                    let (parent, prefix) = if self.move_buffer.ends_with(std::path::MAIN_SEPARATOR)
                    {
                        (Some(path_buf.as_path()), String::new())
                    } else {
                        (
                            path_buf.parent(),
                            path_buf.file_name().unwrap_or_default().to_string_lossy().into_owned(),
                        )
                    };

                    if let Some(parent_dir) = parent {
                        let prev_idx =
                            self.move_completion_index.checked_sub(1).unwrap_or_else(|| {
                                self.move_completion_candidates.len().saturating_sub(1)
                            });
                        let match_candidate = self
                            .move_completion_candidates
                            .get(prev_idx)
                            .is_some_and(|c| c == &self.move_buffer);

                        if self.move_completion_candidates.is_empty() || !match_candidate {
                            self.move_completion_candidates.clear();
                            self.move_completion_index = 0;
                            if let Ok(entries) = fs::read_dir(parent_dir) {
                                for entry in entries.flatten() {
                                    if let Ok(ft) = entry.file_type()
                                        && ft.is_dir()
                                    {
                                        let name = entry.path().to_string_lossy().into_owned();
                                        // Basic prefix check
                                        if name.starts_with(&self.move_buffer)
                                            || entry
                                                .file_name()
                                                .to_string_lossy()
                                                .starts_with(&prefix)
                                        {
                                            self.move_completion_candidates.push(name);
                                        }
                                    }
                                }
                                self.move_completion_candidates.sort();
                            }
                        }
                        if let Some(cand) =
                            self.move_completion_candidates.get(self.move_completion_index)
                        {
                            self.move_buffer.clone_from(cand);
                            self.move_completion_index = self
                                .move_completion_index
                                .saturating_add(1)
                                .checked_rem(self.move_completion_candidates.len())
                                .unwrap_or(0);
                        }
                    }
                },
                _ => {},
            }
            return;
        }

        // Renaming Input
        if self.state.renaming.is_some() {
            match code {
                KeyCode::Esc => {
                    self.state.handle_input(InputIntent::Cancel);
                    self.rename_buffer.clear();
                    self.completion_candidates.clear();
                },
                KeyCode::Enter => {
                    let submitted = std::mem::take(&mut self.rename_buffer);
                    self.state.handle_input(InputIntent::SubmitRename(submitted));
                    self.completion_candidates.clear();
                },
                KeyCode::Backspace => {
                    self.rename_buffer.pop();
                },
                KeyCode::Char(c) => {
                    self.rename_buffer.push(c);
                },
                KeyCode::Tab => {
                    let parent =
                        self.state.renaming.as_ref().and_then(|s| {
                            s.original_path.parent().map(std::path::Path::to_path_buf)
                        });

                    if let Some(parent_dir) = parent {
                        // Calculate previous index to check if input matches what we last auto-completed
                        let prev_idx = self
                            .completion_index
                            .checked_sub(1)
                            .unwrap_or_else(|| self.completion_candidates.len().saturating_sub(1));

                        // Check if the current input matches the candidate we just showed.
                        let input_matches_candidate = self
                            .completion_candidates
                            .get(prev_idx)
                            .is_some_and(|c| c == &self.rename_buffer);

                        // If empty or user typed something new, scan for new candidates
                        if self.completion_candidates.is_empty() || !input_matches_candidate {
                            self.completion_candidates.clear();
                            self.completion_index = 0;
                            if let Ok(entries) = fs::read_dir(&parent_dir) {
                                for entry in entries.flatten() {
                                    let name = entry.file_name().to_string_lossy().into_owned();
                                    if name.starts_with(&self.rename_buffer) {
                                        self.completion_candidates.push(name);
                                    }
                                }
                                self.completion_candidates.sort();
                            }
                        }

                        // Apply the next completion
                        if let Some(cand) = self.completion_candidates.get(self.completion_index) {
                            self.rename_buffer.clone_from(cand);
                            self.completion_index = self
                                .completion_index
                                .saturating_add(1)
                                .checked_rem(self.completion_candidates.len())
                                .unwrap_or(0);
                        }
                    }
                },
                _ => {},
            }
            return;
        }

        // 3. Delete Confirmation
        if self.state.show_confirmation {
            match code {
                KeyCode::Char('y' | 'Y') => self.state.handle_input(InputIntent::ConfirmDelete),
                KeyCode::Char('n' | 'N') | KeyCode::Esc => {
                    self.state.handle_input(InputIntent::Cancel);
                },
                _ => {},
            }
            return;
        }

        // 4. Move Confirmation
        if self.state.show_move_confirmation {
            match code {
                KeyCode::Char('y' | 'Y') => {
                    self.state.handle_input(InputIntent::ConfirmMoveMarked);
                },
                KeyCode::Char('n' | 'N') | KeyCode::Esc => {
                    self.state.handle_input(InputIntent::Cancel);
                },
                _ => {},
            }
            return;
        }

        // 5. Delete Immediate Confirmation
        if self.state.show_delete_immediate_confirmation {
            match code {
                KeyCode::Char('y' | 'Y') => {
                    self.state.handle_input(InputIntent::ConfirmDeleteImmediate);
                },
                KeyCode::Char('n' | 'N') | KeyCode::Esc => {
                    self.state.handle_input(InputIntent::Cancel);
                },
                _ => {},
            }
            return;
        }

        // 6. Sort Selection Menu
        if self.state.show_sort_selection {
            match code {
                KeyCode::Char('1') => {
                    self.state.handle_input(InputIntent::ChangeSortOrder("name".to_string()));
                },
                KeyCode::Char('2') => {
                    self.state.handle_input(InputIntent::ChangeSortOrder("name-desc".to_string()));
                },
                KeyCode::Char('3') => self
                    .state
                    .handle_input(InputIntent::ChangeSortOrder("name-natural".to_string())),
                KeyCode::Char('4') => self
                    .state
                    .handle_input(InputIntent::ChangeSortOrder("name-natural-desc".to_string())),
                KeyCode::Char('5') => {
                    self.state.handle_input(InputIntent::ChangeSortOrder("date".to_string()));
                },
                KeyCode::Char('6') => {
                    self.state.handle_input(InputIntent::ChangeSortOrder("date-desc".to_string()));
                },
                KeyCode::Char('7') => {
                    self.state.handle_input(InputIntent::ChangeSortOrder("size".to_string()));
                },
                KeyCode::Char('8') => {
                    self.state.handle_input(InputIntent::ChangeSortOrder("size-desc".to_string()));
                },
                KeyCode::Char('9') => {
                    self.state.handle_input(InputIntent::ChangeSortOrder("random".to_string()));
                },
                KeyCode::Char('0') => {
                    self.state.handle_input(InputIntent::ChangeSortOrder("resolution".to_string()));
                },
                KeyCode::Char('-') => {
                    self.state
                        .handle_input(InputIntent::ChangeSortOrder("resolution-desc".to_string()));
                },
                KeyCode::Char('g' | 'G') if !self.state.view_mode => {
                    let next_order = self.state.group_sort.next();
                    self.state.handle_input(InputIntent::ChangeGroupSort {
                        order: next_order,
                        identical_first: self.state.identical_first,
                    });
                },
                KeyCode::Char('i' | 'I') if !self.state.view_mode => {
                    self.state.handle_input(InputIntent::ChangeGroupSort {
                        order: self.state.group_sort,
                        identical_first: !self.state.identical_first,
                    });
                },
                KeyCode::Esc | KeyCode::Char('n' | 'N') => {
                    self.state.handle_input(InputIntent::Cancel);
                },
                _ => {},
            }
            return;
        }

        if self.state.show_search {
            match code {
                KeyCode::Esc => {
                    self.state.handle_input(InputIntent::CancelSearch);
                    self.search_buffer.clear();
                },
                KeyCode::Enter => {
                    let query = std::mem::take(&mut self.search_buffer);
                    self.state.handle_input(InputIntent::SubmitSearch(query));
                },
                KeyCode::Backspace => {
                    self.search_buffer.pop();
                },
                KeyCode::Char(c) => {
                    self.search_buffer.push(c);
                },
                _ => {},
            }
            return;
        }

        // Help Overlay (F1 / ?)
        if self.show_help {
            if matches!(code, KeyCode::Esc | KeyCode::F(1) | KeyCode::Char('?' | 'q')) {
                self.show_help = false;
            }
            return;
        }

        // 7. Standard Navigation & Actions (dispatched via shared KEYBINDINGS registry)
        let intent = match match_tui_bind(code, modifiers) {
            Some(BindId::Quit) => Some(InputIntent::Quit),
            Some(BindId::NextItem) => Some(InputIntent::NextItem),
            Some(BindId::PrevItem) => Some(InputIntent::PrevItem),
            Some(BindId::NextGroupByDist) => Some(InputIntent::NextGroupByDist),
            Some(BindId::PrevGroupByDist) => Some(InputIntent::PreviousGroupByDist),
            Some(BindId::PageDown) => Some(InputIntent::PageDown),
            Some(BindId::PageUp) => Some(InputIntent::PageUp),
            Some(BindId::NextGroup) => Some(InputIntent::NextGroup),
            Some(BindId::PrevGroup) => Some(InputIntent::PrevGroup),
            Some(BindId::Home) => Some(InputIntent::Home),
            Some(BindId::End) => Some(InputIntent::End),
            Some(BindId::ToggleMark) => Some(InputIntent::ToggleMark),
            Some(BindId::ExecuteDelete) => Some(InputIntent::ExecuteDelete),
            Some(BindId::MoveMarked) => {
                if self.state.move_target.is_some() {
                    Some(InputIntent::MoveMarked)
                } else {
                    self.show_move_input = true;
                    self.move_buffer.clear();
                    None
                }
            },
            Some(BindId::Rename) => {
                // Pre-fill buffer with current filename
                if let Some(path) = self.state.get_current_image_path() {
                    self.rename_buffer =
                        path.file_name().unwrap_or_default().to_string_lossy().into_owned();
                }
                // Clear any old completion state
                self.completion_candidates.clear();
                self.completion_index = 0;
                Some(InputIntent::StartRename)
            },
            Some(BindId::StartSearch) => Some(InputIntent::StartSearch),
            Some(BindId::PrevSearchResult) => Some(InputIntent::PrevSearchResult),
            Some(BindId::NextSearchResult) => Some(InputIntent::NextSearchResult),
            Some(BindId::ShowSortSelection) => Some(InputIntent::ShowSortSelection),
            Some(BindId::ToggleRelativeTime) => Some(InputIntent::ToggleRelativeTime),
            Some(BindId::TogglePathVisibility) => Some(InputIntent::TogglePathVisibility),
            Some(BindId::ToggleZoomRelative) => Some(InputIntent::ToggleZoomRelative),
            Some(BindId::ShortcutsOverlay) => {
                self.show_help = true;
                None
            },
            _ => None,
        };

        if let Some(i) = intent {
            if matches!(i, InputIntent::PageDown | InputIntent::PageUp) {
                self.state.move_page(i == InputIntent::PageDown, self.view_height);
                self.state.selection_changed = true;
            } else {
                self.state.handle_input(i);
            }
        }
    }

    fn render(&mut self, frame: &mut Frame) {
        let area = frame.area();

        let [list_area, status_area] = Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Min(0),
                Constraint::Length(1), // Status Bar
            ])
            .areas(area);

        self.view_height = (list_area.height.saturating_sub(2) / 2) as usize;

        // --- Status Bar ---
        let status_widget = if let Some((msg, is_error)) = &self.state.status_message {
            let color = if *is_error { Color::Red } else { Color::Green };
            Paragraph::new(Span::styled(msg.as_str(), Style::default().fg(color)))
        } else {
            let mode = if self.state.use_trash { "Trash" } else { "Perm" };
            let time_mode = if self.state.show_relative_times { "Rel" } else { "Abs" };
            Paragraph::new(Span::raw(format!(
                "Mode: {mode} | Time: {time_mode} | [Space]: Mark | [d]: Delete | [m]: Move | [r]: Rename | [s]: Sort | [q]: Quit"
            )))
        };

        frame.render_widget(status_widget, status_area);

        // --- File List ---
        let mut list_items = Vec::new();

        for (g_idx, (group, info)) in
            self.state.groups.iter().zip(self.state.group_infos.iter()).enumerate()
        {
            let g_num = g_idx.saturating_add(1);
            let (header_text, header_color) = match info.status {
                GroupStatus::AllIdentical => (
                    format!("--- Group {g_num} - Bit-identical (hardlinks in magenta) ---"),
                    Color::Green,
                ),
                GroupStatus::SomeIdentical => {
                    (format!("--- Group {g_num} - Some Identical ---"), Color::Green)
                },
                GroupStatus::None => {
                    (format!("--- Group {g_num} (Dist: {}) ---", info.max_dist), Color::Yellow)
                },
            };

            list_items.push(ListItem::new(Line::from(vec![Span::styled(
                header_text,
                Style::default().fg(header_color).add_modifier(Modifier::BOLD),
            )])));

            let counts = get_bit_identical_counts(group);
            let hardlink_groups = get_hardlink_groups(group);

            for (f_idx, file) in group.iter().enumerate() {
                let is_marked = self.state.marked_for_deletion.contains(&file.path);
                let is_selected =
                    g_idx == self.state.current_group_idx && f_idx == self.state.current_file_idx;
                let is_bit_identical = counts.get(&file.content_hash).copied().unwrap_or(0) > 1;
                let is_hardlinked = hardlink_groups.contains_key(&file.unique_file_id);

                let style = if is_selected {
                    Style::default().fg(Color::Blue)
                } else if is_marked {
                    Style::default().fg(Color::Red)
                } else if is_hardlinked {
                    Style::default().fg(Color::Magenta)
                } else if is_bit_identical {
                    Style::default().fg(Color::Green)
                } else {
                    Style::default()
                };

                let marker = if is_marked { "* " } else { "  " };
                let marker_style = if is_marked {
                    Style::default().fg(Color::Red).add_modifier(Modifier::BOLD)
                } else {
                    Style::default()
                };

                let path_display = format_path_depth(&file.path, self.state.path_display_depth);

                let size_kb = file.size / 1024;

                let time_str = format_timestamp(
                    file.modified,
                    self.state.show_relative_times,
                    "%Y-%m-%d %H:%M:%S",
                );

                let res_str = if let Some((w, h)) = file.resolution {
                    format!("{w}x{h}")
                } else {
                    "???x???".to_string()
                };

                let line1 = Line::from(vec![
                    Span::styled(marker, marker_style),
                    Span::styled(path_display, style.add_modifier(Modifier::BOLD)),
                ]);

                let line2 = Line::from(vec![
                    Span::raw("  "),
                    Span::styled(format!("{time_str} | {size_kb} KB | {res_str}"), style),
                ]);

                list_items.push(ListItem::new(vec![line1, line2]));
            }
        }

        let list = List::new(list_items)
            .block(Block::default().borders(Borders::ALL).title("Duplicates"))
            .highlight_symbol(">> ");

        frame.render_stateful_widget(list, list_area, &mut self.list_state);

        // --- Modals / Popups ---

        // 1. Confirmation Popups
        if self.state.show_confirmation {
            let action = if self.state.use_trash { "trash" } else { "delete" };
            let text = format!(
                "Are you sure you want to {action} {} files?\n\n(y) Yes / (n) No",
                self.state.marked_for_deletion.len()
            );
            render_popup(frame, "Confirm Deletion", &text, 60, 20, Color::Red);
        }

        if self.state.show_delete_immediate_confirmation {
            let path = self.state.get_current_image_path();
            let name = path
                .map(|p| p.file_name().unwrap_or_default().to_string_lossy())
                .unwrap_or_default();
            let action = if self.state.use_trash { "trash" } else { "delete" };
            let text = format!("{action} current file?\n{name}\n\n(y) Yes / (n) No");
            render_popup(frame, "Confirm Delete", &text, 60, 20, Color::Red);
        }

        if self.state.show_move_confirmation {
            let target = self
                .state
                .move_target
                .as_ref()
                .map_or_else(|| "???".to_string(), |p| p.display().to_string());
            // Metadata read from the kept-open destination dirfd: mtime + fs
            // type. Same info as the GUI confirm dialog.
            let info = if let Some(d) = self.state.move_dest_info.as_ref() {
                let modified =
                    d.mtime_timestamp().map_or_else(|| "?".to_string(), format_relative_time);
                format!("\nDest modified: {modified}\nFilesystem: {}", d.fs_type)
            } else {
                String::new()
            };
            let text = format!(
                "Move {} files to:\n{target}{info}\n\n(y) Yes / (n) No",
                self.state.marked_for_deletion.len(),
            );
            render_popup(frame, "Confirm Move", &text, 60, 25, Color::Cyan);
        }

        // 2. Sort Menu
        if self.state.show_sort_selection {
            let text = if self.state.view_mode {
                format!(
                    "Select Sort Order (active: {}):\n\n\
                     1. Name (A-Z)\n\
                     2. Name (Z-A)\n\
                     3. Name Natural (A-Z)\n\
                     4. Name Natural (Z-A)\n\
                     5. Date (Oldest)\n\
                     6. Date (Newest)\n\
                     7. Size (Smallest)\n\
                     8. Size (Largest)\n\
                     9. Random\n\
                     0. Resolution (Lowest)\n\
                     -. Resolution (Highest)\n\n\
                     (Esc) Cancel",
                    self.state.group_by
                )
            } else {
                let ident_label = if self.state.identical_first { "ON" } else { "OFF" };
                format!(
                    "Within-Group File Sort (active: {}):\n\
                     1. Name (A-Z)           2. Name (Z-A)\n\
                     3. Name Natural (A-Z)   4. Name Natural (Z-A)\n\
                     5. Date (Oldest)        6. Date (Newest)\n\
                     7. Size (Smallest)      8. Size (Largest)\n\
                     9. Random               0. Resolution (Lowest)\n\
                     -. Resolution (Highest)\n\n\
                     Group Sort: {}\n\
                     (g) Cycle group sort   (i) Identical first: {ident_label}\n\n\
                     (Esc) Close",
                    self.state.group_by,
                    self.state.group_sort.label(),
                )
            };
            render_popup(frame, "Sort Order", &text, 56, 52, Color::Yellow);
        }

        // 3. Rename Input
        if self.state.renaming.is_some() {
            let block = Block::default()
                .title("Rename File")
                .borders(Borders::ALL)
                .style(Style::default().bg(Color::Blue).fg(Color::White));
            let paragraph = Paragraph::new(self.rename_buffer.as_str()).block(block);
            let area = centered_rect(60, 10, area);
            frame.render_widget(Clear, area);
            frame.render_widget(paragraph, area);
        }

        // 4. Error Popup
        if let Some(err_text) = &self.state.error_popup {
            render_popup(frame, "ERROR", err_text, 80, 40, Color::Red);
        }

        if self.state.show_search {
            let block = Block::default()
                .title("Find (Regex)")
                .borders(Borders::ALL)
                .style(Style::default().bg(Color::Blue).fg(Color::White));
            let paragraph = Paragraph::new(self.search_buffer.as_str()).block(block);
            let area = centered_rect(60, 10, frame.area());
            frame.render_widget(Clear, area);
            frame.render_widget(paragraph, area);
        }

        if self.show_help {
            let help_text = format!("{}\n(Esc / F1 / ? / q) Close", render_tui_help_text());
            render_popup(
                frame,
                "Keyboard Shortcuts (from src/keybindings.rs)",
                &help_text,
                74,
                78,
                Color::Cyan,
            );
        }
    }
}

// Helper for generic text popups
fn render_popup(
    frame: &mut Frame,
    title: &str,
    text: &str,
    percent_x: u16,
    percent_y: u16,
    border_color: Color,
) {
    let block = Block::default()
        .title(title)
        .borders(Borders::ALL)
        .style(Style::default().bg(Color::DarkGray).fg(border_color));
    let paragraph =
        Paragraph::new(text).block(block).wrap(Wrap { trim: true }).alignment(Alignment::Center);
    let area = centered_rect(percent_x, percent_y, frame.area());
    frame.render_widget(Clear, area);
    frame.render_widget(paragraph, area);
}

fn centered_rect(percent_x: u16, percent_y: u16, r: Rect) -> Rect {
    let margin_y = 100u16.saturating_sub(percent_y) / 2;
    let [_, vert, _] = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Percentage(margin_y),
            Constraint::Percentage(percent_y),
            Constraint::Percentage(margin_y),
        ])
        .areas(r);
    let margin_x = 100u16.saturating_sub(percent_x) / 2;
    let [_, center, _] = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage(margin_x),
            Constraint::Percentage(percent_x),
            Constraint::Percentage(margin_x),
        ])
        .areas(vert);
    center
}

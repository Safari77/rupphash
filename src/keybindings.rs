use std::fmt::Write as _;

use crossterm::event::{KeyCode, KeyModifiers};
use eframe::egui;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KeySection {
    Navigation,
    FileOps,
    Search,
    Viewing,
    Info,
    Layout,
    ViewMode,
    DuplicateMode,
    System,
}

impl KeySection {
    pub const ALL: &'static [Self] = &[
        Self::Navigation,
        Self::FileOps,
        Self::Search,
        Self::Viewing,
        Self::Info,
        Self::Layout,
        Self::ViewMode,
        Self::DuplicateMode,
        Self::System,
    ];

    #[must_use]
    pub const fn header(self) -> &'static str {
        match self {
            Self::Navigation => "NAVIGATION",
            Self::FileOps => "FILE OPERATIONS",
            Self::Search => "SEARCH",
            Self::Viewing => "IMAGE VIEWING & ZOOM",
            Self::Info => "INFO OVERLAYS & DISPLAY",
            Self::Layout => "INTERFACE LAYOUT",
            Self::ViewMode => "VIEW MODE SPECIFIC (View Mode, --view / --view-flatten)",
            Self::DuplicateMode => "DUPLICATE MODE SPECIFIC (--use-gui)",
            Self::System => "SYSTEM",
        }
    }

    #[must_use]
    pub const fn short_name(self) -> &'static str {
        match self {
            Self::Navigation => "Nav",
            Self::FileOps => "Files",
            Self::Search => "Search",
            Self::Viewing => "View",
            Self::Info => "Info",
            Self::Layout => "Layout",
            Self::ViewMode => "Browser",
            Self::DuplicateMode => "Dupes",
            Self::System => "System",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModeScope {
    All,
    ViewOnly,
    ViewNonFlatten,
    DuplicateOnly,
}

impl ModeScope {
    #[must_use]
    pub const fn matches(self, view_mode: bool, view_flatten: bool) -> bool {
        match self {
            Self::All => true,
            Self::ViewOnly => view_mode,
            Self::ViewNonFlatten => view_mode && !view_flatten,
            Self::DuplicateOnly => !view_mode,
        }
    }

    #[must_use]
    pub const fn badge(self) -> Option<&'static str> {
        match self {
            Self::All => None,
            Self::ViewOnly | Self::ViewNonFlatten => Some("View"),
            Self::DuplicateOnly => Some("Dupes"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyId {
    ArrowUp,
    ArrowDown,
    ArrowLeft,
    ArrowRight,
    PageUp,
    PageDown,
    Home,
    End,
    Tab,
    Space,
    Escape,
    Backspace,
    Delete,
    Period,
    Slash,
    Backtick,
    OpenBracket,
    CloseBracket,
    Num0,
    Num1,
    Num2,
    Num3,
    Num4,
    Num5,
    Num6,
    Num7,
    Num8,
    Num9,
    Char(char),
    F1,
    F3,
    F4,
}

impl KeyId {
    #[must_use]
    const fn to_egui(self) -> Option<egui::Key> {
        match self {
            Self::ArrowUp => Some(egui::Key::ArrowUp),
            Self::ArrowDown => Some(egui::Key::ArrowDown),
            Self::ArrowLeft => Some(egui::Key::ArrowLeft),
            Self::ArrowRight => Some(egui::Key::ArrowRight),
            Self::PageUp => Some(egui::Key::PageUp),
            Self::PageDown => Some(egui::Key::PageDown),
            Self::Home => Some(egui::Key::Home),
            Self::End => Some(egui::Key::End),
            Self::Tab => Some(egui::Key::Tab),
            Self::Space => Some(egui::Key::Space),
            Self::Escape => Some(egui::Key::Escape),
            Self::Backspace => Some(egui::Key::Backspace),
            Self::Delete => Some(egui::Key::Delete),
            Self::Period => Some(egui::Key::Period),
            Self::Slash => Some(egui::Key::Slash),
            Self::Backtick => Some(egui::Key::Backtick),
            Self::OpenBracket => Some(egui::Key::OpenBracket),
            Self::CloseBracket => Some(egui::Key::CloseBracket),
            Self::Num0 => Some(egui::Key::Num0),
            Self::Num1 => Some(egui::Key::Num1),
            Self::Num2 => Some(egui::Key::Num2),
            Self::Num3 => Some(egui::Key::Num3),
            Self::Num4 => Some(egui::Key::Num4),
            Self::Num5 => Some(egui::Key::Num5),
            Self::Num6 => Some(egui::Key::Num6),
            Self::Num7 => Some(egui::Key::Num7),
            Self::Num8 => Some(egui::Key::Num8),
            Self::Num9 => Some(egui::Key::Num9),
            Self::Char(c) => match c.to_ascii_uppercase() {
                'A' => Some(egui::Key::A),
                'B' => Some(egui::Key::B),
                'C' => Some(egui::Key::C),
                'D' => Some(egui::Key::D),
                'E' => Some(egui::Key::E),
                'F' => Some(egui::Key::F),
                'G' => Some(egui::Key::G),
                'H' => Some(egui::Key::H),
                'I' => Some(egui::Key::I),
                'J' => Some(egui::Key::J),
                'K' => Some(egui::Key::K),
                'L' => Some(egui::Key::L),
                'M' => Some(egui::Key::M),
                'N' => Some(egui::Key::N),
                'O' => Some(egui::Key::O),
                'P' => Some(egui::Key::P),
                'Q' => Some(egui::Key::Q),
                'R' => Some(egui::Key::R),
                'S' => Some(egui::Key::S),
                'T' => Some(egui::Key::T),
                'U' => Some(egui::Key::U),
                'V' => Some(egui::Key::V),
                'W' => Some(egui::Key::W),
                'X' => Some(egui::Key::X),
                'Y' => Some(egui::Key::Y),
                'Z' => Some(egui::Key::Z),
                _ => None,
            },
            Self::F1 => Some(egui::Key::F1),
            Self::F3 => Some(egui::Key::F3),
            Self::F4 => Some(egui::Key::F4),
        }
    }

    #[must_use]
    fn matches_crossterm(self, code: KeyCode, mods: KeyModifiers, want: Mods) -> bool {
        let code_ok = match self {
            Self::ArrowUp => code == KeyCode::Up,
            Self::ArrowDown => code == KeyCode::Down,
            Self::ArrowLeft => code == KeyCode::Left,
            Self::ArrowRight => code == KeyCode::Right,
            Self::PageUp => code == KeyCode::PageUp,
            Self::PageDown => code == KeyCode::PageDown,
            Self::Home => code == KeyCode::Home,
            Self::End => code == KeyCode::End,
            Self::Tab => {
                if want.shift {
                    code == KeyCode::BackTab
                        || (code == KeyCode::Tab && mods.contains(KeyModifiers::SHIFT))
                } else {
                    code == KeyCode::Tab && !mods.contains(KeyModifiers::SHIFT)
                }
            },
            Self::Space => code == KeyCode::Char(' '),
            Self::Escape => code == KeyCode::Esc,
            Self::Backspace => code == KeyCode::Backspace,
            Self::Delete => code == KeyCode::Delete,
            Self::Period => code == KeyCode::Char('.'),
            Self::Slash => code == KeyCode::Char('/'),
            Self::Backtick => code == KeyCode::Char('`'),
            Self::OpenBracket => code == KeyCode::Char('['),
            Self::CloseBracket => code == KeyCode::Char(']'),
            Self::Num0 => code == KeyCode::Char('0'),
            Self::Num1 => code == KeyCode::Char('1'),
            Self::Num2 => code == KeyCode::Char('2'),
            Self::Num3 => code == KeyCode::Char('3'),
            Self::Num4 => code == KeyCode::Char('4'),
            Self::Num5 => code == KeyCode::Char('5'),
            Self::Num6 => code == KeyCode::Char('6'),
            Self::Num7 => code == KeyCode::Char('7'),
            Self::Num8 => code == KeyCode::Char('8'),
            Self::Num9 => code == KeyCode::Char('9'),
            Self::Char(c) => match code {
                KeyCode::Char(actual) => {
                    if want.shift && !want.ctrl && !want.alt {
                        actual == c.to_ascii_uppercase()
                    } else if !want.shift && !want.ctrl && !want.alt {
                        actual == c.to_ascii_lowercase()
                    } else {
                        actual.eq_ignore_ascii_case(&c)
                    }
                },
                _ => false,
            },
            Self::F1 => code == KeyCode::F(1),
            Self::F3 => code == KeyCode::F(3),
            Self::F4 => code == KeyCode::F(4),
        };
        if !code_ok {
            return false;
        }
        let ctrl_ok = mods.contains(KeyModifiers::CONTROL) == want.ctrl;
        let alt_ok = mods.contains(KeyModifiers::ALT) == want.alt;
        let shift_ok = match self {
            // BackTab and uppercase/lowercase Char already encode Shift state in crossterm.
            Self::Tab | Self::Char(_) if !want.ctrl && !want.alt => true,
            _ => mods.contains(KeyModifiers::SHIFT) == want.shift,
        };
        ctrl_ok && alt_ok && shift_ok
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mods {
    pub ctrl: bool,
    pub alt: bool,
    pub shift: bool,
}

impl Mods {
    pub const NONE: Self = Self { ctrl: false, alt: false, shift: false };
    pub const CTRL: Self = Self { ctrl: true, alt: false, shift: false };
    pub const ALT: Self = Self { ctrl: false, alt: true, shift: false };
    pub const SHIFT: Self = Self { ctrl: false, alt: false, shift: true };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeySpec {
    pub key: KeyId,
    pub mods: Mods,
    /// When false, Shift state is ignored for GUI matching (e.g. R handles plain and Shift+R separately by callers).
    pub exact_shift: bool,
}

impl KeySpec {
    #[must_use]
    pub const fn new(key: KeyId, mods: Mods) -> Self {
        Self { key, mods, exact_shift: true }
    }

    #[must_use]
    pub const fn any_shift(key: KeyId, mods: Mods) -> Self {
        Self { key, mods, exact_shift: false }
    }

    #[must_use]
    pub fn matches_egui(self, input: &egui::InputState) -> bool {
        let Some(ek) = self.key.to_egui() else {
            return false;
        };
        if !input.key_pressed(ek) {
            return false;
        }
        let ctrl = input.modifiers.ctrl || input.modifiers.command;
        if ctrl != self.mods.ctrl || input.modifiers.alt != self.mods.alt {
            return false;
        }
        if self.exact_shift && input.modifiers.shift != self.mods.shift {
            return false;
        }
        true
    }

    #[must_use]
    pub fn matches_crossterm(self, code: KeyCode, mods: KeyModifiers) -> bool {
        self.key.matches_crossterm(code, mods, self.mods)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BindId {
    // Navigation
    PrevItem,
    NextItem,
    PageUp,
    PageDown,
    NextGroupByDist,
    PrevGroupByDist,
    Home,
    End,
    NextGroup,
    PrevGroup,
    // File Operations
    ToggleMark,
    ExecuteDelete,
    MoveMarked,
    MoveMarkedEdit,
    DeleteImmediate,
    RenameTagRange,
    ClearRenameTag,
    CycleAltTagMode,
    OpenMoveBuckets,
    OpenBulkTag,
    UndoLastBatchRename,
    Rename,
    OpenBatchRename,
    RefreshDirCache,
    ContextMenu,
    // Search
    StartSearch,
    NextSearchResult,
    PrevSearchResult,
    PdfSearch,
    // Image Viewing & Zoom
    FindInMap,
    CycleViewMode,
    CycleZoom,
    ToggleZoomRelative,
    RotateCW,
    FlipHorizontal,
    FlipVertical,
    ResetTransform,
    ToggleFullscreen,
    ToggleSlideshow,
    PinCompareA,
    ToggleCompareAB,
    CycleDiffMode,
    PeekCompareA,
    ToggleLut,
    CycleLut,
    CycleEyedropper,
    CycleForensics,
    CycleShadowEnhance,
    ToggleThumbGrid,
    CycleGpuInspection,
    AdjustExposure,
    ResetExposure,
    PanImage,
    // Info Overlays & Display
    ToggleHistogram,
    ToggleExif,
    ToggleGpsMap,
    ToggleSunTimeSource,
    ToggleRelativeTime,
    TogglePathVisibility,
    ShowSortSelection,
    // Interface Layout
    ShrinkPanel,
    ExpandPanel,
    // View Mode Specific
    OpenDirPicker,
    GoUpDirectory,
    ToggleFindSimilar,
    RepivotFindSimilar,
    ToggleRawStacking,
    CycleStackMember,
    ToggleTimeline,
    // Duplicate Mode Specific
    IgnoreCurrent,
    IgnoreGroup,
    ToggleSharpness,
    // System
    CommandPalette,
    ShortcutsOverlay,
    Escape,
    Quit,
}

pub struct Keybinding {
    pub id: BindId,
    pub section: KeySection,
    pub scope: ModeScope,
    pub gui_key: Option<KeySpec>,
    pub gui_alt_key: Option<KeySpec>,
    pub gui_label: Option<&'static str>,
    pub tui_key: Option<KeySpec>,
    pub tui_alt_key: Option<KeySpec>,
    pub tui_label: Option<&'static str>,
    pub title: &'static str,
    pub description: &'static str,
    pub notes: &'static [&'static str],
    pub palette_visible: bool,
}

pub const KEYBINDINGS: &[Keybinding] = &[
    // --- NAVIGATION ---
    Keybinding {
        id: BindId::PrevItem,
        section: KeySection::Navigation,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::any_shift(KeyId::ArrowUp, Mods::NONE)),
        gui_alt_key: Some(KeySpec::any_shift(KeyId::ArrowLeft, Mods::NONE)),
        gui_label: Some("Arrow Up / Left"),
        tui_key: Some(KeySpec::new(KeyId::ArrowUp, Mods::NONE)),
        tui_alt_key: None,
        tui_label: Some("Up"),
        title: "Previous File",
        description: "Select previous file",
        notes: &[],
        palette_visible: false,
    },
    Keybinding {
        id: BindId::NextItem,
        section: KeySection::Navigation,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::any_shift(KeyId::ArrowDown, Mods::NONE)),
        gui_alt_key: Some(KeySpec::any_shift(KeyId::ArrowRight, Mods::NONE)),
        gui_label: Some("Arrow Down / Right"),
        tui_key: Some(KeySpec::new(KeyId::ArrowDown, Mods::NONE)),
        tui_alt_key: None,
        tui_label: Some("Down"),
        title: "Next File",
        description: "Select next file",
        notes: &[],
        palette_visible: false,
    },
    Keybinding {
        id: BindId::PageUp,
        section: KeySection::Navigation,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::PageUp, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("Page Up"),
        tui_key: Some(KeySpec::new(KeyId::PageUp, Mods::NONE)),
        tui_alt_key: None,
        tui_label: Some("Page Up"),
        title: "Page Up",
        description: "Scroll up one page",
        notes: &[],
        palette_visible: false,
    },
    Keybinding {
        id: BindId::PageDown,
        section: KeySection::Navigation,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::PageDown, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("Page Down"),
        tui_key: Some(KeySpec::new(KeyId::PageDown, Mods::NONE)),
        tui_alt_key: None,
        tui_label: Some("Page Down"),
        title: "Page Down",
        description: "Scroll down one page",
        notes: &[],
        palette_visible: false,
    },
    Keybinding {
        id: BindId::NextGroupByDist,
        section: KeySection::Navigation,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::PageDown, Mods::SHIFT)),
        gui_alt_key: None,
        gui_label: Some("Shift + Page Down"),
        tui_key: Some(KeySpec::new(KeyId::PageDown, Mods::SHIFT)),
        tui_alt_key: None,
        tui_label: Some("Shift + Page Down"),
        title: "Next Distance Group",
        description: "Jump to next duplicate group with a larger Hamming distance",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::PrevGroupByDist,
        section: KeySection::Navigation,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::PageUp, Mods::SHIFT)),
        gui_alt_key: None,
        gui_label: Some("Shift + Page Up"),
        tui_key: Some(KeySpec::new(KeyId::PageUp, Mods::SHIFT)),
        tui_alt_key: None,
        tui_label: Some("Shift + Page Up"),
        title: "Previous Distance Group",
        description: "Jump to previous duplicate group by Hamming distance",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::Home,
        section: KeySection::Navigation,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::any_shift(KeyId::Home, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("Home"),
        tui_key: Some(KeySpec::new(KeyId::Home, Mods::NONE)),
        tui_alt_key: None,
        tui_label: Some("Home"),
        title: "First File",
        description: "Jump to the first file",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::End,
        section: KeySection::Navigation,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::any_shift(KeyId::End, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("End"),
        tui_key: Some(KeySpec::new(KeyId::End, Mods::NONE)),
        tui_alt_key: None,
        tui_label: Some("End"),
        title: "Last File",
        description: "Jump to the last file",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::NextGroup,
        section: KeySection::Navigation,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Tab, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("Tab"),
        tui_key: Some(KeySpec::new(KeyId::Tab, Mods::NONE)),
        tui_alt_key: None,
        tui_label: Some("Tab"),
        title: "Next Group / Section",
        description: "Jump to next duplicate group (or next smart section in view mode)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::PrevGroup,
        section: KeySection::Navigation,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Tab, Mods::SHIFT)),
        gui_alt_key: None,
        gui_label: Some("Shift + Tab"),
        tui_key: Some(KeySpec::new(KeyId::Tab, Mods::SHIFT)),
        tui_alt_key: None,
        tui_label: Some("Shift + Tab"),
        title: "Previous Group / Section",
        description: "Jump to previous duplicate group (or previous section)",
        notes: &[],
        palette_visible: true,
    },
    // --- FILE OPERATIONS ---
    Keybinding {
        id: BindId::ToggleMark,
        section: KeySection::FileOps,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::any_shift(KeyId::Space, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("Space"),
        tui_key: Some(KeySpec::new(KeyId::Space, Mods::NONE)),
        tui_alt_key: None,
        tui_label: Some("Space"),
        title: "Toggle Mark",
        description: "Toggle \"Mark\" status (for bulk deletion/moving)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::ExecuteDelete,
        section: KeySection::FileOps,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('D'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("D"),
        tui_key: Some(KeySpec::new(KeyId::Char('d'), Mods::NONE)),
        tui_alt_key: Some(KeySpec::new(KeyId::Delete, Mods::NONE)),
        tui_label: Some("d / Delete"),
        title: "Delete Marked Files",
        description: "Execute deletion of ALL marked files (with confirm)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::MoveMarked,
        section: KeySection::FileOps,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('M'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("M"),
        tui_key: Some(KeySpec::new(KeyId::Char('m'), Mods::NONE)),
        tui_alt_key: None,
        tui_label: Some("m"),
        title: "Move Marked Files",
        description: "Move ALL marked files to target dir (with confirm)",
        notes: &["Use --move-marked parameter or enter dest directory when prompted."],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::MoveMarkedEdit,
        section: KeySection::FileOps,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('M'), Mods::SHIFT)),
        gui_alt_key: None,
        gui_label: Some("Shift + M"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Change Move Target Directory",
        description: "Force re-enter Move target directory even if already set",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::DeleteImmediate,
        section: KeySection::FileOps,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::any_shift(KeyId::Delete, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("Delete"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Delete Current File",
        description: "Delete the currently selected file immediately",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::RenameTagRange,
        section: KeySection::FileOps,
        scope: ModeScope::All,
        gui_key: None,
        gui_alt_key: None,
        gui_label: Some("Alt + 1..5"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Apply Alt Mode Slot",
        description: "In Rename/Move mode toggle bucket [1]..[5]; in Rate mode set 1..5 stars",
        notes: &["Current mode is shown at the top of the left panel."],
        palette_visible: false,
    },
    Keybinding {
        id: BindId::ClearRenameTag,
        section: KeySection::FileOps,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Num0, Mods::ALT)),
        gui_alt_key: None,
        gui_label: Some("Alt + 0"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Clear Alt Mode Slot / Rating",
        description: "Clear rename tag, move bucket, or star rating on current file/stack",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::CycleAltTagMode,
        section: KeySection::FileOps,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Backtick, Mods::ALT)),
        gui_alt_key: None,
        gui_label: Some("Alt + `"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Cycle Alt+[1-5] Mode",
        description: "Cycle Alt+1..5 mode between Rename, Move, and Rate (1-5 stars)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::OpenMoveBuckets,
        section: KeySection::FileOps,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('M'), Mods { ctrl: true, alt: false, shift: true })),
        gui_alt_key: None,
        gui_label: Some("Ctrl + Shift + M"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Move Buckets Dialog",
        description: "Configure Move preset dirs [1..5] and execute queued bucket moves",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::OpenBulkTag,
        section: KeySection::FileOps,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('A'), Mods::CTRL)),
        gui_alt_key: None,
        gui_label: Some("Ctrl + A"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Bulk Tag Dialog",
        description: "Open Bulk Tag dialog (tag [1]..[5], clear tags, or mark [M] with regex)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::UndoLastBatchRename,
        section: KeySection::FileOps,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('Z'), Mods::CTRL)),
        gui_alt_key: None,
        gui_label: Some("Ctrl + Z"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Undo Last Rename / Move",
        description: "Undo the most recent batch rename or move (best-effort)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::Rename,
        section: KeySection::FileOps,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('R'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("R"),
        tui_key: Some(KeySpec::new(KeyId::Char('r'), Mods::NONE)),
        tui_alt_key: None,
        tui_label: Some("r"),
        title: "Rename / Batch Rename",
        description: "Rename current file/stack, or open Batch Rename when tagged/marked",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::OpenBatchRename,
        section: KeySection::FileOps,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('R'), Mods::SHIFT)),
        gui_alt_key: None,
        gui_label: Some("Shift + R"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Batch Rename / Tag Rules",
        description: "Open Batch Rename / Session Tag Rules dialog anytime",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::RefreshDirCache,
        section: KeySection::FileOps,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::any_shift(KeyId::Char('L'), Mods::CTRL)),
        gui_alt_key: None,
        gui_label: Some("Ctrl + L"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Reload / Rescan Files",
        description: "Reload/Rescan the file list",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::ContextMenu,
        section: KeySection::FileOps,
        scope: ModeScope::All,
        gui_key: None,
        gui_alt_key: None,
        gui_label: Some("Right-Click (List)"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Context Menu",
        description: "Open context menu (Pin, Rename, Tag, Copy image/path, Reveal, Open, Delete)",
        notes: &[],
        palette_visible: false,
    },
    // --- SEARCH ---
    Keybinding {
        id: BindId::StartSearch,
        section: KeySection::Search,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::any_shift(KeyId::Char('F'), Mods::CTRL)),
        gui_alt_key: None,
        gui_label: Some("Ctrl + F"),
        tui_key: Some(KeySpec::new(KeyId::Char('f'), Mods::CTRL)),
        tui_alt_key: None,
        tui_label: Some("Ctrl + f"),
        title: "Advanced Search",
        description: "Open Advanced Search dialog",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::NextSearchResult,
        section: KeySection::Search,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::F3, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("F3"),
        tui_key: Some(KeySpec::new(KeyId::F3, Mods::NONE)),
        tui_alt_key: Some(KeySpec::new(KeyId::Char('n'), Mods::NONE)),
        tui_label: Some("F3 / n"),
        title: "Next Search Result",
        description: "Jump to next search result",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::PrevSearchResult,
        section: KeySection::Search,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::F3, Mods::SHIFT)),
        gui_alt_key: None,
        gui_label: Some("Shift + F3"),
        tui_key: Some(KeySpec::new(KeyId::F3, Mods::SHIFT)),
        tui_alt_key: Some(KeySpec::new(KeyId::Char('N'), Mods::SHIFT)),
        tui_label: Some("Shift + F3 / N"),
        title: "Previous Search Result",
        description: "Jump to previous search result",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::PdfSearch,
        section: KeySection::Search,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Slash, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("/"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Search Inside PDF",
        description: "Search text across all pages of the current PDF (Enter/F3 next, Shift+Enter/Shift+F3 prev)",
        notes: &[],
        palette_visible: true,
    },
    // --- IMAGE VIEWING & ZOOM ---
    Keybinding {
        id: BindId::FindInMap,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('A'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("A"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Autozoom GPS Map",
        description: "Autozoom GPS Map to fit all markers in current group into view",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::CycleViewMode,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('W'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("W"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Cycle View Fit Mode",
        description: "Cycle View Mode (Fit Window -> Fit Width -> Fit Height)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::CycleZoom,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('Z'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("Z"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Cycle Zoom Level",
        description: "Cycle Zoom Level (1:1 -> 2x -> 4x -> 8x -> Fit)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::ToggleZoomRelative,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('X'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("X"),
        tui_key: Some(KeySpec::new(KeyId::Char('x'), Mods::NONE)),
        tui_alt_key: None,
        tui_label: Some("x"),
        title: "Toggle Zoom Type",
        description: "Toggle Zoom Type (Absolute vs Relative to window)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::RotateCW,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('O'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("O"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Rotate 90° Clockwise",
        description: "Rotate image 90° Clockwise (Visual only)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::FlipHorizontal,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('Y'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("Y"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Flip Horizontal",
        description: "Flip image horizontally",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::FlipVertical,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('U'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("U"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Flip Vertical",
        description: "Flip image vertically",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::ResetTransform,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::any_shift(KeyId::Backspace, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("Backspace"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Reset Rotation & Flips",
        description: "Reset manual state of rotations and flips (remembered per file)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::ToggleFullscreen,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('F'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("F"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Toggle Fullscreen",
        description: "Toggle Fullscreen mode",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::ToggleSlideshow,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('S'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("S"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Toggle Slideshow",
        description: "Toggle Slideshow (Pause/Resume)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::PinCompareA,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Num1, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("1"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Pin / Unpin Compare [A]",
        description: "Pin / Unpin current image as Compare Reference [A]",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::ToggleCompareAB,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Num2, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("2"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Toggle Compare A / B",
        description: "Toggle selection between Reference [A] and partner B (synced zoom & pan)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::CycleDiffMode,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Num2, Mods::CTRL)),
        gui_alt_key: None,
        gui_label: Some("Ctrl + 2"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Cycle GPU Diff Mode",
        description: "Cycle GPU Difference Highlight Mode (Pulse -> Overlay -> Isolated -> Blink)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::PeekCompareA,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: None,
        gui_alt_key: None,
        gui_label: Some("Hold Right-Click"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Peek Reference [A]",
        description: "Instant in-place Peek at Reference [A] / previous image (on canvas)",
        notes: &[],
        palette_visible: false,
    },
    Keybinding {
        id: BindId::ToggleLut,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Num3, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("3"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Toggle 3D LUT",
        description: "Toggle 3D LUT on/off (--3dlut; intensity slider in top-right HUD)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::CycleLut,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Num4, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("4"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Next 3D LUT",
        description: "Load next 3D LUT",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::CycleEyedropper,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Num5, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("5"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Cycle Pixel Inspector",
        description: "Cycle Pixel Inspector / Eyedropper (1px -> 5px circle avg -> Off)",
        notes: &["Click image to copy hex color."],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::CycleForensics,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Num6, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("6"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Cycle Forensics Mode",
        description: "Cycle Digital Image Forensics mode (Noise -> Hardened -> Wavelet -> Spectrum -> Clone -> Off)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::CycleShadowEnhance,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Num8, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("8"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Cycle Shadow Contrast / HDR",
        description: "Cycle Wavelet Shadow Contrast / HDR Enhancement (Subtle -> Medium -> Strong -> Off)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::ToggleThumbGrid,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Num9, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("9"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Toggle Thumbnail Grid",
        description: "Toggle full right-panel Thumbnail Grid / Contact Sheet view",
        notes: &[
            "Click selects, double-click or Enter opens full image, middle-click toggles Mark.",
            "Hold Shift over a tile for full-res fit-to-panel preview.",
        ],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::CycleGpuInspection,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('L'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("L"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Cycle GPU Inspection Overlay",
        description: "Cycle GPU Inspection (Focus Peaking Sobel -> Clipping Zebras + Exposure -> Off)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::AdjustExposure,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::OpenBracket, Mods::NONE)),
        gui_alt_key: Some(KeySpec::new(KeyId::CloseBracket, Mods::NONE)),
        gui_label: Some("[ / ]"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Adjust Live Exposure",
        description: "Adjust Live Exposure by -0.25 / +0.25 EV (in Zebras+Exposure mode)",
        notes: &[],
        palette_visible: false,
    },
    Keybinding {
        id: BindId::ResetExposure,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Num0, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("0"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Reset Live Exposure",
        description: "Reset Live Exposure to 0.00 EV (in Zebras+Exposure mode)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::PanImage,
        section: KeySection::Viewing,
        scope: ModeScope::All,
        gui_key: None,
        gui_alt_key: None,
        gui_label: Some("Mouse Drag"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Pan Image",
        description: "Pan image (when zoomed in)",
        notes: &[],
        palette_visible: false,
    },
    // --- INFO OVERLAYS & DISPLAY ---
    Keybinding {
        id: BindId::ToggleHistogram,
        section: KeySection::Info,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('I'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("I"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Toggle Histogram",
        description: "Toggle Histogram overlay (Standard -> Proportional -> Off)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::ToggleExif,
        section: KeySection::Info,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('E'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("E"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Toggle EXIF Overlay",
        description: "Toggle EXIF Info overlay",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::ToggleGpsMap,
        section: KeySection::Info,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('N'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("N"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Toggle GPS Map",
        description: "Cycle GPS Map panel (Map -> Map + Path Lines -> Off)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::ToggleSunTimeSource,
        section: KeySection::Info,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('G'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("G"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Toggle Solar Time Source",
        description: "Toggle EXIF Local time / GPS (UTC) in Solar Position calculations",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::ToggleRelativeTime,
        section: KeySection::Info,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('H'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("H"),
        tui_key: Some(KeySpec::new(KeyId::Char('h'), Mods::NONE)),
        tui_alt_key: None,
        tui_label: Some("h"),
        title: "Toggle Relative Times",
        description: "Toggle Relative Times (e.g., \"1h 20s ago\" vs absolute date)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::TogglePathVisibility,
        section: KeySection::Info,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('P'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("P"),
        tui_key: Some(KeySpec::new(KeyId::Char('p'), Mods::NONE)),
        tui_alt_key: None,
        tui_label: Some("p"),
        title: "Cycle Path Depth",
        description: "Toggle Path Visibility depth in the sidebar",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::ShowSortSelection,
        section: KeySection::Info,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('T'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("T"),
        tui_key: Some(KeySpec::new(KeyId::Char('s'), Mods::NONE)),
        tui_alt_key: None,
        tui_label: Some("s"),
        title: "Sort Order Menu",
        description: "Open Sort Order menu",
        notes: &[],
        palette_visible: true,
    },
    // --- INTERFACE LAYOUT ---
    Keybinding {
        id: BindId::ShrinkPanel,
        section: KeySection::Layout,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('V'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("V"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Shrink Sidebar Panel",
        description: "Shrink the sidebar panel width",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::ExpandPanel,
        section: KeySection::Layout,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('B'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("B"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Expand Sidebar Panel",
        description: "Expand the sidebar panel width",
        notes: &[],
        palette_visible: true,
    },
    // --- VIEW MODE SPECIFIC ---
    Keybinding {
        id: BindId::OpenDirPicker,
        section: KeySection::ViewMode,
        scope: ModeScope::ViewNonFlatten,
        gui_key: Some(KeySpec::new(KeyId::Char('C'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("C"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Open Directory Picker",
        description: "Open Directory Picker to change folders",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::GoUpDirectory,
        section: KeySection::ViewMode,
        scope: ModeScope::ViewNonFlatten,
        gui_key: Some(KeySpec::new(KeyId::Period, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some(". (Period)"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Go Up Directory",
        description: "Go up one directory level",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::ToggleFindSimilar,
        section: KeySection::ViewMode,
        scope: ModeScope::ViewOnly,
        gui_key: Some(KeySpec::new(KeyId::Char('J'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("J"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Find Similar to Current",
        description: "Toggle Find Similar to current image (filters in-place by PDQ distance)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::RepivotFindSimilar,
        section: KeySection::ViewMode,
        scope: ModeScope::ViewOnly,
        gui_key: Some(KeySpec::new(KeyId::Char('J'), Mods::SHIFT)),
        gui_alt_key: None,
        gui_label: Some("Shift + J"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Re-pivot Find Similar",
        description: "Re-pivot Find Similar onto the currently selected match",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::ToggleRawStacking,
        section: KeySection::ViewMode,
        scope: ModeScope::ViewOnly,
        gui_key: Some(KeySpec::new(KeyId::Char('K'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("K"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Toggle RAW + Companion Stacking",
        description: "Toggle RAW + companion (JPEG/HEIC/JXL) stacking on/off",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::CycleStackMember,
        section: KeySection::ViewMode,
        scope: ModeScope::ViewOnly,
        gui_key: Some(KeySpec::new(KeyId::Char('K'), Mods::SHIFT)),
        gui_alt_key: None,
        gui_label: Some("Shift + K"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Flip Active Stack Member",
        description: "Flip active image within the selected stack (RAW <-> companion)",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::ToggleTimeline,
        section: KeySection::ViewMode,
        scope: ModeScope::ViewOnly,
        gui_key: Some(KeySpec::new(KeyId::Num7, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("7"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Toggle Timeline Bar",
        description: "Toggle Timeline / Date Scrubber bar",
        notes: &[],
        palette_visible: true,
    },
    // --- DUPLICATE MODE SPECIFIC ---
    Keybinding {
        id: BindId::IgnoreCurrent,
        section: KeySection::DuplicateMode,
        scope: ModeScope::DuplicateOnly,
        gui_key: Some(KeySpec::new(KeyId::Char('Q'), Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("Q"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Ignore Selected / Marked",
        description: "Add selected/marked images to persistent ignore DB",
        notes: &["See also --show-ignored and --unignore."],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::IgnoreGroup,
        section: KeySection::DuplicateMode,
        scope: ModeScope::DuplicateOnly,
        gui_key: Some(KeySpec::new(KeyId::Char('Q'), Mods::SHIFT)),
        gui_alt_key: None,
        gui_label: Some("Shift + Q"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Ignore Entire Group",
        description: "Add all images in current duplicate group to persistent ignore DB",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::ToggleSharpness,
        section: KeySection::DuplicateMode,
        scope: ModeScope::DuplicateOnly,
        gui_key: Some(KeySpec::new(KeyId::F4, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("F4"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Toggle Sharpness ROI Mode",
        description: "Toggle Laplacian variance sharpness scoring with NCC-tracked ROI",
        notes: &[
            "Drag inside ROI to move (manual sibling override), drag outside to draw new ROI; Shift+drag pans zoomed image.",
        ],
        palette_visible: true,
    },
    // --- SYSTEM ---
    Keybinding {
        id: BindId::CommandPalette,
        section: KeySection::System,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::Char('K'), Mods::CTRL)),
        gui_alt_key: None,
        gui_label: Some("Ctrl + K"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Command Palette",
        description: "Open fuzzy Command Palette",
        notes: &[],
        palette_visible: false,
    },
    Keybinding {
        id: BindId::ShortcutsOverlay,
        section: KeySection::System,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::new(KeyId::F1, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("F1 / ?"),
        tui_key: Some(KeySpec::new(KeyId::F1, Mods::NONE)),
        tui_alt_key: None,
        tui_label: Some("F1 / ?"),
        title: "Keyboard Shortcuts Help",
        description: "Toggle keyboard shortcuts cheat sheet overlay",
        notes: &[],
        palette_visible: true,
    },
    Keybinding {
        id: BindId::Escape,
        section: KeySection::System,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::any_shift(KeyId::Escape, Mods::NONE)),
        gui_alt_key: None,
        gui_label: Some("Esc"),
        tui_key: None,
        tui_alt_key: None,
        tui_label: None,
        title: "Cancel / Back / Quit",
        description: "Cancel action / Close overlay or dialog / Clear active tool / Quit app",
        notes: &[],
        palette_visible: false,
    },
    Keybinding {
        id: BindId::Quit,
        section: KeySection::System,
        scope: ModeScope::All,
        gui_key: Some(KeySpec::any_shift(KeyId::Char('Q'), Mods::CTRL)),
        gui_alt_key: None,
        gui_label: Some("Ctrl + Q / Alt+F4"),
        tui_key: Some(KeySpec::new(KeyId::Char('q'), Mods::NONE)),
        tui_alt_key: Some(KeySpec::new(KeyId::Escape, Mods::NONE)),
        tui_label: Some("q / Esc"),
        title: "Quit Application",
        description: "Quit application and save state",
        notes: &[],
        palette_visible: true,
    },
];

#[must_use]
pub fn get_binding(id: BindId) -> Option<&'static Keybinding> {
    KEYBINDINGS.iter().find(|b| b.id == id)
}

#[must_use]
pub fn pressed_gui(input: &egui::InputState, id: BindId) -> bool {
    let Some(b) = get_binding(id) else {
        return false;
    };
    b.gui_key.is_some_and(|k| k.matches_egui(input))
        || b.gui_alt_key.is_some_and(|k| k.matches_egui(input))
}

#[must_use]
pub fn pressed_gui_primary(input: &egui::InputState, id: BindId) -> bool {
    get_binding(id).and_then(|b| b.gui_key).is_some_and(|k| k.matches_egui(input))
}

#[must_use]
pub fn pressed_gui_alt(input: &egui::InputState, id: BindId) -> bool {
    get_binding(id).and_then(|b| b.gui_alt_key).is_some_and(|k| k.matches_egui(input))
}

#[must_use]
pub fn pressed_shortcuts_overlay(input: &egui::InputState) -> bool {
    pressed_gui(input, BindId::ShortcutsOverlay)
        || (!input.modifiers.ctrl
            && !input.modifiers.command
            && !input.modifiers.alt
            && input.events.iter().any(|e| matches!(e, egui::Event::Text(t) if t == "?")))
}

#[must_use]
pub fn match_tui_bind(code: KeyCode, mods: KeyModifiers) -> Option<BindId> {
    if code == KeyCode::Char('?')
        && !mods.contains(KeyModifiers::CONTROL)
        && !mods.contains(KeyModifiers::ALT)
    {
        return Some(BindId::ShortcutsOverlay);
    }
    KEYBINDINGS.iter().find_map(|b| {
        let hit = b.tui_key.is_some_and(|k| k.matches_crossterm(code, mods))
            || b.tui_alt_key.is_some_and(|k| k.matches_crossterm(code, mods));
        hit.then_some(b.id)
    })
}

#[must_use]
pub fn render_tui_help_text() -> String {
    let mut out = String::new();
    for b in KEYBINDINGS {
        if let Some(label) = b.tui_label {
            let _ = writeln!(out, "{label:<18} : {}", b.description);
        }
    }
    out
}

/// Renders the canonical `KEYS.txt` document directly from [`KEYBINDINGS`].
#[must_use]
pub fn render_keys_txt() -> String {
    const RULE: &str =
        "==============================================================================";
    const SUB: &str =
        "------------------------------------------------------------------------------";
    let mut out = String::with_capacity(4096);
    let _ = writeln!(out, "PHDUPES KEY COMMANDS (generated from src/keybindings.rs)");
    let _ = writeln!(out, "{RULE}");

    for &section in KeySection::ALL {
        let entries: Vec<&Keybinding> =
            KEYBINDINGS.iter().filter(|b| b.section == section && b.gui_label.is_some()).collect();
        if entries.is_empty() {
            continue;
        }
        let _ = writeln!(out);
        let _ = writeln!(out, "{}", section.header());
        let _ = writeln!(out, "{SUB}");
        for b in entries {
            let key = b.gui_label.unwrap_or("");
            let _ = writeln!(out, "{key:<20} : {}", b.description);
            for note in b.notes {
                let _ = writeln!(out, "{:<20}   {note}", "");
            }
        }
    }

    let tui_entries: Vec<&Keybinding> =
        KEYBINDINGS.iter().filter(|b| b.tui_label.is_some()).collect();
    if !tui_entries.is_empty() {
        let _ = writeln!(out);
        let _ = writeln!(out, "TUI MODE (--use-tui)");
        let _ = writeln!(out, "{SUB}");
        for b in tui_entries {
            let key = b.tui_label.unwrap_or("");
            let _ = writeln!(out, "{key:<20} : {}", b.description);
        }
    }

    out
}

/// Subsequence/substring fuzzy scorer for command palette filtering.
#[must_use]
pub fn fuzzy_match(query: &str, binding: &Keybinding) -> Option<i32> {
    let q = query.trim().to_ascii_lowercase();
    if q.is_empty() {
        return Some(0);
    }

    let title = binding.title.to_ascii_lowercase();
    let desc = binding.description.to_ascii_lowercase();
    let key = binding.gui_label.unwrap_or("").to_ascii_lowercase();
    let section = binding.section.short_name().to_ascii_lowercase();

    let mut best: Option<i32> = None;
    let mut consider = |score: i32| {
        best = Some(best.map_or(score, |prev| prev.max(score)));
    };

    if title == q || key == q {
        consider(1000);
    }
    if title.starts_with(&q) {
        consider(800_i32.saturating_sub(title.len() as i32));
    } else if let Some(pos) = title.find(&q) {
        consider(600_i32.saturating_sub(pos as i32));
    }
    if key.contains(&q) {
        consider(450);
    }
    if desc.contains(&q) {
        consider(350);
    }
    if section.contains(&q) {
        consider(200);
    }
    if let Some(sub) = subsequence_score(&q, &title) {
        consider(150_i32.saturating_add(sub));
    }
    if let Some(sub) = subsequence_score(&q, &desc) {
        consider(50_i32.saturating_add(sub));
    }
    best
}

fn subsequence_score(needle: &str, haystack: &str) -> Option<i32> {
    let mut chars = haystack.chars().enumerate().peekable();
    let mut score = 0_i32;
    let mut prev_idx: Option<usize> = None;
    for nc in needle.chars() {
        let mut found = None;
        for (idx, hc) in chars.by_ref() {
            if hc == nc {
                found = Some(idx);
                break;
            }
        }
        let idx = found?;
        if let Some(prev) = prev_idx {
            if idx == prev.saturating_add(1) {
                score = score.saturating_add(8);
            }
        } else if idx == 0 {
            score = score.saturating_add(10);
        }
        prev_idx = Some(idx);
    }
    Some(score)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_txt_matches_registry() -> Result<(), Box<dyn std::error::Error>> {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/KEYS.txt");
        let on_disk = std::fs::read_to_string(path)?;
        let expected = render_keys_txt();
        assert_eq!(
            on_disk, expected,
            "KEYS.txt is out of sync with src/keybindings.rs. Run: cargo run --bin phdupes -- --show-keys > KEYS.txt"
        );
        Ok(())
    }

    #[test]
    fn unique_bind_ids_and_non_colliding_gui_shortcuts() {
        let mut seen_ids = std::collections::HashSet::new();
        for b in KEYBINDINGS {
            assert!(seen_ids.insert(b.id), "duplicate BindId: {:?}", b.id);
        }
        for (i, a) in KEYBINDINGS.iter().enumerate() {
            for b in KEYBINDINGS.iter().skip(i.saturating_add(1)) {
                if !scopes_overlap(a.scope, b.scope) {
                    continue;
                }
                for ka in [a.gui_key, a.gui_alt_key].into_iter().flatten() {
                    for kb in [b.gui_key, b.gui_alt_key].into_iter().flatten() {
                        assert!(
                            !specs_collide(ka, kb),
                            "GUI key collision between {:?} and {:?}: {:?} vs {:?}",
                            a.id,
                            b.id,
                            ka,
                            kb
                        );
                    }
                }
                for ka in [a.tui_key, a.tui_alt_key].into_iter().flatten() {
                    for kb in [b.tui_key, b.tui_alt_key].into_iter().flatten() {
                        assert!(
                            !specs_collide(ka, kb),
                            "TUI key collision between {:?} and {:?}: {:?} vs {:?}",
                            a.id,
                            b.id,
                            ka,
                            kb
                        );
                    }
                }
            }
        }
    }

    fn scopes_overlap(a: ModeScope, b: ModeScope) -> bool {
        if a == ModeScope::All || b == ModeScope::All {
            return true;
        }
        match (a, b) {
            (ModeScope::DuplicateOnly, ModeScope::DuplicateOnly) => true,
            (ModeScope::DuplicateOnly, _) | (_, ModeScope::DuplicateOnly) => false,
            _ => true,
        }
    }

    fn specs_collide(a: KeySpec, b: KeySpec) -> bool {
        if a.key != b.key || a.mods.ctrl != b.mods.ctrl || a.mods.alt != b.mods.alt {
            return false;
        }
        if a.exact_shift && b.exact_shift { a.mods.shift == b.mods.shift } else { true }
    }

    #[test]
    fn tui_key_dispatch_matches_expected_bindings() {
        assert_eq!(
            match_tui_bind(KeyCode::Char('s'), KeyModifiers::NONE),
            Some(BindId::ShowSortSelection)
        );
        assert_eq!(
            match_tui_bind(KeyCode::Char('f'), KeyModifiers::CONTROL),
            Some(BindId::StartSearch)
        );
        assert_eq!(
            match_tui_bind(KeyCode::Char('N'), KeyModifiers::SHIFT),
            Some(BindId::PrevSearchResult)
        );
        assert_eq!(
            match_tui_bind(KeyCode::Char('n'), KeyModifiers::NONE),
            Some(BindId::NextSearchResult)
        );
        assert_eq!(match_tui_bind(KeyCode::BackTab, KeyModifiers::SHIFT), Some(BindId::PrevGroup));
        assert_eq!(match_tui_bind(KeyCode::Tab, KeyModifiers::NONE), Some(BindId::NextGroup));
        assert_eq!(
            match_tui_bind(KeyCode::Char('?'), KeyModifiers::NONE),
            Some(BindId::ShortcutsOverlay)
        );
        assert_eq!(match_tui_bind(KeyCode::Char('q'), KeyModifiers::NONE), Some(BindId::Quit));
    }

    #[test]
    fn fuzzy_match_ranks_title_prefix_above_description() -> Result<(), &'static str> {
        let map = get_binding(BindId::ToggleGpsMap).ok_or("missing ToggleGpsMap")?;
        let solar =
            get_binding(BindId::ToggleSunTimeSource).ok_or("missing ToggleSunTimeSource")?;
        let s_map = fuzzy_match("gps", map).unwrap_or(-1);
        let s_solar = fuzzy_match("gps", solar).unwrap_or(-1);
        assert!(s_map > s_solar, "expected map ({s_map}) > solar ({s_solar})");
        Ok(())
    }
}

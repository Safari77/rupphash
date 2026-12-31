use std::{
    cmp::Ordering,
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
};

use crossbeam_channel::{Receiver, Sender};
use eframe::egui;

use super::stacking::StackState;
use crate::{FileMetadata, fileops};

/// Number of session category tags (`[1]`..`[5]`).
pub(super) const TAG_COUNT: usize = 5;

/// Maximum texture handles kept in the batch-rename thumbnail cache while the dialog is open.
const MAX_THUMB_CACHE_ENTRIES: usize = 64;

/// Maximum pixel dimension for decoded preview thumbnails (crisp on HiDPI inside a ~300px pane).
const PREVIEW_THUMB_MAX_SIDE: u32 = 512;

type ThumbWorkerResult = (PathBuf, Option<Result<egui::ColorImage, String>>);

/// Logical bucket of files participating in a batch rename.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(super) enum RenameBucket {
    /// User category tag `1..=5`.
    Tag(u8),
    /// Fallback bucket for `Space`-marked (`[M]`) files that do not have a category tag.
    Marked,
}

impl RenameBucket {
    #[must_use]
    pub(super) fn label(self) -> String {
        match self {
            Self::Tag(t) => format!("[{t}]"),
            Self::Marked => "[M]".to_string(),
        }
    }

    #[must_use]
    pub(super) const fn color(self) -> egui::Color32 {
        match self {
            Self::Tag(t) => tag_color(t),
            Self::Marked => egui::Color32::MAGENTA,
        }
    }
}

/// Distinct high-contrast color for each category tag `1..=5`.
#[must_use]
pub(super) const fn tag_color(tag: u8) -> egui::Color32 {
    match tag {
        1 => egui::Color32::from_rgb(56, 189, 248),  // Cyan
        2 => egui::Color32::from_rgb(251, 146, 60),  // Amber
        3 => egui::Color32::from_rgb(74, 222, 128),  // Green
        4 => egui::Color32::from_rgb(192, 132, 252), // Violet
        5 => egui::Color32::from_rgb(251, 113, 133), // Coral
        _ => egui::Color32::MAGENTA,
    }
}

/// How the original filename stem is handled when constructing the new name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StemMode {
    /// `<prefix><sep><num>.<ext>` (or `<prefix>.<ext>` when single & suffix disabled).
    ReplaceStem,
    /// `<prefix><sep><original_stem><sep><num>.<ext>` (omits leading `<prefix><sep>` if prefix is empty).
    KeepStem,
    /// `<original_stem><sep><prefix><sep><num>.<ext>` (omits `<sep><prefix>` if prefix is empty).
    KeepStemBeforePrefix,
}

/// Extension case normalization policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ExtCaseMode {
    Keep,
    Lowercase,
    Uppercase,
}

impl ExtCaseMode {
    pub(super) const ALL: [Self; 3] = [Self::Keep, Self::Lowercase, Self::Uppercase];

    #[must_use]
    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::Keep => "Keep ext",
            Self::Lowercase => ".lower",
            Self::Uppercase => ".UPPER",
        }
    }
}

/// Ordering used to assign sequential suffixes (`_1`, `_2`, ...) within each bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BatchRenameSort {
    ExifDateAsc,
    ExifDateDesc,
    MtimeAsc,
    MtimeDesc,
    NameNaturalAsc,
    NameNaturalDesc,
    SizeAsc,
    SizeDesc,
    TagOrderAsc,
    TagOrderDesc,
}

impl BatchRenameSort {
    pub(super) const ALL: [Self; 10] = [
        Self::ExifDateAsc,
        Self::ExifDateDesc,
        Self::MtimeAsc,
        Self::MtimeDesc,
        Self::NameNaturalAsc,
        Self::NameNaturalDesc,
        Self::SizeAsc,
        Self::SizeDesc,
        Self::TagOrderAsc,
        Self::TagOrderDesc,
    ];

    #[must_use]
    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::ExifDateAsc => "EXIF Date (oldest -> newest, mtime fallback)",
            Self::ExifDateDesc => "EXIF Date (newest -> oldest, mtime fallback)",
            Self::MtimeAsc => "File Modified (oldest -> newest)",
            Self::MtimeDesc => "File Modified (newest -> oldest)",
            Self::NameNaturalAsc => "Filename Natural (A -> Z)",
            Self::NameNaturalDesc => "Filename Natural (Z -> A)",
            Self::SizeAsc => "File Size (smallest -> largest)",
            Self::SizeDesc => "File Size (largest -> smallest)",
            Self::TagOrderAsc => "Tag / Mark Order (first -> last)",
            Self::TagOrderDesc => "Tag / Mark Order (last -> first)",
        }
    }
}

/// Zero-padding policy for sequence numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ZeroPadMode {
    None,
    Auto,
    Fixed(u8),
}

impl ZeroPadMode {
    pub(super) const CHOICES: [Self; 5] =
        [Self::None, Self::Auto, Self::Fixed(2), Self::Fixed(3), Self::Fixed(4)];

    pub(super) const FIX_CHOICES: [Self; 4] =
        [Self::Auto, Self::Fixed(2), Self::Fixed(3), Self::Fixed(4)];

    #[must_use]
    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::None => "None (1, 2, 10)",
            Self::Auto => "Auto (match max digits)",
            Self::Fixed(2) => "2 digits (01, 02)",
            Self::Fixed(3) => "3 digits (001, 002)",
            Self::Fixed(4) => "4 digits (0001, 0002)",
            Self::Fixed(_) => "Fixed",
        }
    }
}

/// Whether numbering counters are shared across directories for a tag or reset per directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum NumberingScope {
    PerTag,
    PerTagAndDir,
}

/// Session-only formatting and numbering rules (never persisted to `phdupes.toml`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct BatchRenameRules {
    pub(super) stem_mode: StemMode,
    pub(super) sort_order: BatchRenameSort,
    pub(super) separator: String,
    pub(super) start_number: usize,
    pub(super) zero_pad: ZeroPadMode,
    pub(super) ext_case: ExtCaseMode,
    pub(super) suffix_single_file: bool,
    pub(super) scope: NumberingScope,
    pub(super) clear_tags_after_rename: bool,
    pub(super) auto_continue_numbering: bool,
    pub(super) stem_find: String,
    pub(super) stem_replace: String,
    pub(super) replace_spaces_with_sep: bool,
}

impl Default for BatchRenameRules {
    fn default() -> Self {
        Self {
            stem_mode: StemMode::ReplaceStem,
            sort_order: BatchRenameSort::ExifDateAsc,
            separator: "_".to_string(),
            start_number: 1,
            zero_pad: ZeroPadMode::None,
            ext_case: ExtCaseMode::Keep,
            suffix_single_file: true,
            scope: NumberingScope::PerTag,
            clear_tags_after_rename: true,
            auto_continue_numbering: false,
            stem_find: String::new(),
            stem_replace: String::new(),
            replace_spaces_with_sep: false,
        }
    }
}

/// Per-file outcome entry displayed in the post-rename / post-undo report.
#[derive(Debug, Clone)]
pub(super) struct RenameOutcomeEntry {
    pub(super) old_path: PathBuf,
    pub(super) new_path: PathBuf,
    pub(super) error: Option<String>,
}

/// Report of the most recent batch rename, zero-pad fix, or undo operation.
#[derive(Debug, Clone)]
pub(super) struct LastRenameReport {
    pub(super) title: String,
    pub(super) entries: Vec<RenameOutcomeEntry>,
    /// Cumulative `(true_original_path, current_path_on_disk)` pairs eligible for Undo.
    pub(super) succeeded: Vec<(PathBuf, PathBuf)>,
    pub(super) separator_used: String,
    pub(super) is_undoable: bool,
}

impl LastRenameReport {
    #[must_use]
    pub(super) fn success_count(&self) -> usize {
        self.entries.iter().filter(|e| e.error.is_none()).count()
    }

    #[must_use]
    pub(super) fn error_count(&self) -> usize {
        self.entries.iter().filter(|e| e.error.is_some()).count()
    }
}

/// Scope for the `Ctrl+A` Bulk Tag popup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BulkTagScope {
    AllVisible,
    CurrentGroup,
    SearchResults,
}

impl BulkTagScope {
    #[must_use]
    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::AllVisible => "All visible files",
            Self::CurrentGroup => "Current group",
            Self::SearchResults => "Search results",
        }
    }
}

/// Target action for the `Ctrl+A` Bulk Tag popup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BulkTagTarget {
    Tag(u8),
    ClearTags,
    SpaceMark,
}

/// Session state for the `Ctrl+A` Bulk Tag popup.
#[derive(Debug, Clone)]
pub(super) struct BulkTagState {
    pub(super) open: bool,
    pub(super) scope: BulkTagScope,
    pub(super) regex_input: String,
    pub(super) target: BulkTagTarget,
    pub(super) skip_already_tagged: bool,
    pub(super) focus_requested: bool,
}

impl Default for BulkTagState {
    fn default() -> Self {
        Self {
            open: false,
            scope: BulkTagScope::AllVisible,
            regex_input: String::new(),
            target: BulkTagTarget::Tag(1),
            skip_already_tagged: false,
            focus_requested: false,
        }
    }
}

/// Per-file category tag entry with monotonic insertion sequence for tag-order sorting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TaggedEntry {
    pub(super) tag: u8,
    pub(super) tagged_seq: u64,
}

/// Session-scoped state for category tagging and batch rename configuration.
pub(super) struct BatchRenameState {
    pub(super) tags: HashMap<PathBuf, TaggedEntry>,
    next_seq: u64,
    pub(super) tag_prefixes: [String; TAG_COUNT],
    pub(super) marked_prefix: String,
    pub(super) saved_prefixes: Vec<String>,
    pub(super) include_space_marked: bool,
    pub(super) rules: BatchRenameRules,
    pub(super) dialog_open: bool,
    pub(super) show_unused_tags: bool,
    pub(super) focus_requested: bool,
    pub(super) show_tag_legend_hud: bool,
    pub(super) preview_path: Option<PathBuf>,
    /// Per-bucket manual unit order overrides (representative paths), cleared when sort changes.
    pub(super) manual_order_overrides: HashMap<RenameBucket, Vec<PathBuf>>,
    /// Most recent batch rename / zero-pad fix / undo report (kept for Undo + post-rename view).
    pub(super) last_report: Option<LastRenameReport>,
    /// When true, the Batch Rename window shows `last_report` + Undo + Auto-fix Zero-Pad.
    pub(super) show_result_view: bool,
    /// Target zero-pad mode inside the post-rename Auto-fix Zero-Pad panel.
    pub(super) autofix_pad_mode: ZeroPadMode,
    /// Whether Auto-fix Zero-Pad also scans matching sibling files in the same directory.
    pub(super) autofix_include_siblings: bool,
    /// `Ctrl+A` Bulk Tag popup state.
    pub(super) bulk_tag: BulkTagState,
    /// Lazily populated EXIF camera model cache for `{camera}` token expansion.
    camera_cache: HashMap<PathBuf, String>,
    /// Cached sibling filename lists per directory for `auto_continue_numbering` and zero-pad scan.
    dir_listing_cache: HashMap<PathBuf, Vec<String>>,
    thumb_cache: HashMap<PathBuf, egui::TextureHandle>,
    thumb_failed: HashMap<PathBuf, String>,
    thumb_pending: HashSet<PathBuf>,
    thumb_req_tx: Option<Sender<PathBuf>>,
    thumb_res_rx: Option<Receiver<ThumbWorkerResult>>,
    pub(super) pdf_config: crate::db::PdfConfig,
    pub(super) svg_config: crate::db::SvgConfig,
}

impl Default for BatchRenameState {
    fn default() -> Self {
        Self::new()
    }
}

impl BatchRenameState {
    #[must_use]
    pub(super) fn new() -> Self {
        Self::with_saved_prefixes(Vec::new())
    }

    #[must_use]
    pub(super) fn with_saved_prefixes(saved_prefixes: Vec<String>) -> Self {
        Self {
            tags: HashMap::new(),
            next_seq: 0,
            tag_prefixes: std::array::from_fn(|_| String::new()),
            marked_prefix: String::new(),
            saved_prefixes,
            include_space_marked: false,
            rules: BatchRenameRules::default(),
            dialog_open: false,
            show_unused_tags: false,
            focus_requested: false,
            show_tag_legend_hud: true,
            preview_path: None,
            manual_order_overrides: HashMap::new(),
            last_report: None,
            show_result_view: false,
            autofix_pad_mode: ZeroPadMode::Auto,
            autofix_include_siblings: true,
            bulk_tag: BulkTagState::default(),
            camera_cache: HashMap::new(),
            dir_listing_cache: HashMap::new(),
            thumb_cache: HashMap::new(),
            thumb_failed: HashMap::new(),
            thumb_pending: HashSet::new(),
            thumb_req_tx: None,
            thumb_res_rx: None,
            pdf_config: crate::db::PdfConfig::default(),
            svg_config: crate::db::SvgConfig::default(),
        }
    }

    #[must_use]
    pub(super) fn is_prefix_saved(&self, raw: &str) -> bool {
        crate::configs::normalize_rename_prefix(raw)
            .is_ok_and(|norm| self.saved_prefixes.contains(&norm))
    }

    #[must_use]
    pub(super) fn has_unsaved_row_prefixes(&self, include_marked: bool) -> bool {
        let mut iter = self
            .tag_prefixes
            .iter()
            .map(String::as_str)
            .chain(include_marked.then_some(self.marked_prefix.as_str()));
        iter.any(|raw| {
            crate::configs::normalize_rename_prefix(raw)
                .is_ok_and(|norm| !self.saved_prefixes.contains(&norm))
        })
    }

    #[must_use]
    pub(super) fn tag_for(&self, path: &Path) -> Option<u8> {
        self.tags.get(path).map(|e| e.tag)
    }

    #[must_use]
    pub(super) fn prefix_for_tag(&self, tag: u8) -> &str {
        tag.checked_sub(1)
            .and_then(|idx| self.tag_prefixes.get(usize::from(idx)))
            .map_or("", String::as_str)
    }

    #[must_use]
    pub(super) fn prefix_for_bucket(&self, bucket: RenameBucket) -> &str {
        match bucket {
            RenameBucket::Tag(t) => self.prefix_for_tag(t),
            RenameBucket::Marked => self.marked_prefix.as_str(),
        }
    }

    pub(super) fn prefix_for_bucket_mut(&mut self, bucket: RenameBucket) -> Option<&mut String> {
        match bucket {
            RenameBucket::Tag(t) => {
                t.checked_sub(1).and_then(|idx| self.tag_prefixes.get_mut(usize::from(idx)))
            },
            RenameBucket::Marked => Some(&mut self.marked_prefix),
        }
    }

    #[must_use]
    pub(super) fn has_any_tags(&self) -> bool {
        !self.tags.is_empty()
    }

    #[must_use]
    pub(super) fn has_any_configured_prefixes(&self) -> bool {
        self.tag_prefixes.iter().any(|p| !p.trim().is_empty())
    }

    #[must_use]
    pub(super) fn can_undo(&self) -> bool {
        self.last_report.as_ref().is_some_and(|r| r.is_undoable && !r.succeeded.is_empty())
    }

    #[must_use]
    pub(super) fn undo_count(&self) -> usize {
        self.last_report.as_ref().filter(|r| r.is_undoable).map_or(0, |r| r.succeeded.len())
    }

    /// Reorder a unit inside `bucket` up (`delta = -1`) or down (`delta = 1`).
    pub(super) fn nudge_unit_order(
        &mut self,
        bucket: RenameBucket,
        rep_path: &Path,
        delta: isize,
        current_order: &[PathBuf],
    ) {
        let entry =
            self.manual_order_overrides.entry(bucket).or_insert_with(|| current_order.to_vec());
        // Keep the override list synchronized with the currently active unit list.
        let active_set: HashSet<&Path> = current_order.iter().map(PathBuf::as_path).collect();
        entry.retain(|p| active_set.contains(p.as_path()));
        for p in current_order {
            if !entry.contains(p) {
                entry.push(p.clone());
            }
        }
        let Some(pos) = entry.iter().position(|p| p == rep_path) else {
            return;
        };
        let target = if delta < 0 {
            pos.checked_sub(delta.unsigned_abs())
        } else {
            pos.checked_add(delta.unsigned_abs()).filter(|&t| t < entry.len())
        };
        if let Some(t) = target {
            entry.swap(pos, t);
        }
    }

    /// Clear cached directory listings (call after disk renames/undos/dialog open).
    pub(super) fn invalidate_dir_cache(&mut self) {
        self.dir_listing_cache.clear();
    }

    fn dir_filenames(&mut self, dir: &Path) -> &[String] {
        if !self.dir_listing_cache.contains_key(dir) {
            let mut names = Vec::new();
            if let Ok(entries) = std::fs::read_dir(dir) {
                for entry in entries.flatten() {
                    names.push(entry.file_name().to_string_lossy().into_owned());
                }
            }
            self.dir_listing_cache.insert(dir.to_path_buf(), names);
        }
        self.dir_listing_cache.get(dir).map_or(&[], Vec::as_slice)
    }

    fn camera_model_for(&mut self, path: &Path) -> &str {
        if !self.camera_cache.contains_key(path) {
            let tags = crate::scanner::get_exif_tags(path, &["Model".to_string()], false, false);
            let raw_model = tags
                .into_iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("Model"))
                .map(|(_, v)| v)
                .unwrap_or_default();
            let sanitized = sanitize_token_value(&raw_model);
            self.camera_cache.insert(path.to_path_buf(), sanitized);
        }
        self.camera_cache.get(path).map_or("", String::as_str)
    }

    /// Count tagged paths per category tag `1..=5`.
    #[must_use]
    pub(super) fn tag_counts(&self) -> [usize; TAG_COUNT] {
        let mut counts = [0usize; TAG_COUNT];
        for entry in self.tags.values() {
            if let Some(idx) = entry.tag.checked_sub(1)
                && let Some(slot) = counts.get_mut(usize::from(idx))
            {
                *slot = slot.saturating_add(1);
            }
        }
        counts
    }

    /// Toggle `tag` (`1..=5`) atomically for `paths` (single file or all members of a RAW stack).
    ///
    /// If every path in `paths` already carries `tag`, removes `tag` from all of them and returns
    /// `false`. Otherwise assigns `tag` to all of them with the same sequence number and returns
    /// `true`.
    pub(super) fn toggle_tag_paths(&mut self, paths: &[PathBuf], tag: u8) -> bool {
        if !(1..=TAG_COUNT as u8).contains(&tag) || paths.is_empty() {
            return false;
        }
        let all_have_tag = paths.iter().all(|p| self.tags.get(p).is_some_and(|e| e.tag == tag));
        if all_have_tag {
            for p in paths {
                self.tags.remove(p);
            }
            false
        } else {
            let seq = self.next_seq;
            self.next_seq = self.next_seq.saturating_add(1);
            for p in paths {
                self.tags.insert(p.clone(), TaggedEntry { tag, tagged_seq: seq });
            }
            true
        }
    }

    /// Assign `tag` (`1..=5`) unconditionally for `paths` (never toggles off if already set).
    ///
    /// Preserves existing `tagged_seq` when every path already carries `tag`, so clicking the
    /// active inline pill is a harmless no-op.
    pub(super) fn assign_tag_paths(&mut self, paths: &[PathBuf], tag: u8) {
        if !(1..=TAG_COUNT as u8).contains(&tag) || paths.is_empty() {
            return;
        }
        let all_have_tag = paths.iter().all(|p| self.tags.get(p).is_some_and(|e| e.tag == tag));
        if all_have_tag {
            return;
        }
        let seq = self.next_seq;
        self.next_seq = self.next_seq.saturating_add(1);
        for p in paths {
            self.tags.insert(p.clone(), TaggedEntry { tag, tagged_seq: seq });
        }
    }

    /// Clear any tag from `paths`. Returns `true` if at least one path was untagged.
    pub(super) fn clear_tag_paths(&mut self, paths: &[PathBuf]) -> bool {
        let mut removed_any = false;
        for p in paths {
            if self.tags.remove(p).is_some() {
                removed_any = true;
            }
        }
        removed_any
    }

    /// Clear all files assigned to category `tag` (`1..=5`), keeping its configured prefix.
    pub(super) fn clear_tag_bucket(&mut self, tag: u8) {
        self.tags.retain(|_, entry| entry.tag != tag);
    }

    /// Clear all file tags while preserving session prefixes and formatting rules.
    pub(super) fn clear_tags(&mut self) {
        self.tags.clear();
    }

    /// Migrate a file's tag when the file is renamed (externally or internally).
    pub(super) fn migrate_path(&mut self, old_path: &Path, new_path: &Path) {
        if old_path == new_path {
            return;
        }
        if let Some(entry) = self.tags.remove(old_path) {
            self.tags.entry(new_path.to_path_buf()).or_insert(entry);
        }
    }

    /// Drop tags for deleted or moved paths.
    pub(super) fn remove_paths(&mut self, removed: &HashSet<PathBuf>) {
        if removed.is_empty() {
            return;
        }
        self.tags.retain(|p, _| !removed.contains(p));
    }

    /// Open the batch rename / session rules dialog.
    pub(super) fn open_dialog(&mut self, force_all_tags: bool, has_space_marked: bool) {
        self.dialog_open = true;
        self.show_result_view = false;
        self.show_unused_tags = force_all_tags || self.tags.is_empty();
        self.include_space_marked = self.tags.is_empty() && has_space_marked;
        self.focus_requested = false;
        self.dir_listing_cache.clear();
    }

    /// Close the batch rename dialog and release temporary preview textures.
    pub(super) fn close_dialog(&mut self) {
        self.dialog_open = false;
        self.show_result_view = false;
        self.dir_listing_cache.clear();
        self.clear_preview_cache();
    }

    /// Release all preview thumbnail textures and pending requests.
    pub(super) fn clear_preview_cache(&mut self) {
        self.preview_path = None;
        self.thumb_cache.clear();
        self.thumb_failed.clear();
        self.thumb_pending.clear();
    }

    fn ensure_thumb_worker(&mut self, ctx: &egui::Context) {
        if self.thumb_req_tx.is_some() {
            return;
        }
        let (req_tx, req_rx) = crossbeam_channel::unbounded::<PathBuf>();
        let (res_tx, res_rx) = crossbeam_channel::unbounded::<ThumbWorkerResult>();
        let egui_ctx = ctx.clone();
        let pdf_config = self.pdf_config;
        let svg_config = self.svg_config;

        let spawned =
            std::thread::Builder::new().name("phdupes-rename-thumb".to_string()).spawn(move || {
                while let Ok(mut target) = req_rx.recv() {
                    // Rapid cursor sweeps across rows supersede earlier unstarted requests so
                    // the image the user actually pauses on decodes immediately.
                    let mut skipped = Vec::new();
                    while let Ok(newer) = req_rx.try_recv() {
                        skipped.push(target);
                        target = newer;
                    }
                    for old in skipped {
                        if res_tx.send((old, None)).is_err() {
                            return;
                        }
                    }
                    let decoded = super::image::load_preview_thumbnail(
                        &target,
                        PREVIEW_THUMB_MAX_SIDE,
                        pdf_config,
                        svg_config,
                    );
                    if res_tx.send((target, Some(decoded))).is_err() {
                        break;
                    }
                    egui_ctx.request_repaint();
                }
            });

        if spawned.is_ok() {
            self.thumb_req_tx = Some(req_tx);
            self.thumb_res_rx = Some(res_rx);
        }
    }

    /// Drain finished background thumbnail decodes and upload them as egui textures.
    pub(super) fn poll_thumbs(&mut self, ctx: &egui::Context) {
        let Some(ref rx) = self.thumb_res_rx else {
            return;
        };
        while let Ok((path, outcome)) = rx.try_recv() {
            self.thumb_pending.remove(&path);
            let Some(res) = outcome else {
                continue;
            };
            match res {
                Ok(color_img) => {
                    if self.thumb_cache.len() >= MAX_THUMB_CACHE_ENTRIES {
                        // Keep the currently previewed texture if present; evict the rest.
                        let keep = self.preview_path.clone();
                        self.thumb_cache.retain(|p, _| keep.as_ref().is_some_and(|k| k == p));
                    }
                    let tex_name = format!("batch_rename_thumb:{}", path.display());
                    let handle =
                        ctx.load_texture(tex_name, color_img, egui::TextureOptions::LINEAR);
                    self.thumb_cache.insert(path, handle);
                },
                Err(msg) => {
                    self.thumb_failed.insert(path, msg);
                },
            }
        }
    }

    /// Queue an asynchronous thumbnail decode for `path` if not already cached or in flight.
    pub(super) fn request_thumb(&mut self, path: &Path, ctx: &egui::Context) {
        if self.thumb_cache.contains_key(path)
            || self.thumb_failed.contains_key(path)
            || self.thumb_pending.contains(path)
        {
            return;
        }
        self.ensure_thumb_worker(ctx);
        if let Some(ref tx) = self.thumb_req_tx
            && tx.send(path.to_path_buf()).is_ok()
        {
            self.thumb_pending.insert(path.to_path_buf());
        }
    }

    #[must_use]
    pub(super) fn cached_thumb(&self, path: &Path) -> Option<&egui::TextureHandle> {
        self.thumb_cache.get(path)
    }

    #[must_use]
    pub(super) fn thumb_error(&self, path: &Path) -> Option<&str> {
        self.thumb_failed.get(path).map(String::as_str)
    }
}

/// Actions returned by [`render_tag_legend_hud`].
#[derive(Default)]
pub(super) struct TagLegendHudActions {
    pub(super) toggle_tag: Option<u8>,
    pub(super) open_dialog_force_all: Option<bool>,
    pub(super) undo_clicked: bool,
    pub(super) hud_rect: Option<egui::Rect>,
}

/// Render the optional translucent top-right Rename Tag Legend HUD.
///
/// Anchors directly beneath `gpu_hud_rect` when the GPU tools HUD is visible, or at the top-right
/// of `available_rect` otherwise.
pub(super) fn render_tag_legend_hud(
    ui: &mut egui::Ui,
    available_rect: egui::Rect,
    gpu_hud_rect: Option<egui::Rect>,
    state: &mut BatchRenameState,
    current_path: Option<&Path>,
) -> TagLegendHudActions {
    let mut actions = TagLegendHudActions::default();

    if !state.show_tag_legend_hud
        || state.dialog_open
        || (!state.has_any_configured_prefixes() && !state.has_any_tags() && !state.can_undo())
    {
        return actions;
    }

    let counts = state.tag_counts();
    let active_tag = current_path.and_then(|p| state.tag_for(p));

    let padding = 10.0;
    let hud_width = 250.0f32.min((available_rect.width() - padding * 2.0).max(160.0));
    let anchor_y = gpu_hud_rect.map_or(available_rect.min.y + padding, |r| r.max.y + 8.0);
    let anchor_pos = egui::pos2(available_rect.max.x - hud_width - padding, anchor_y);

    let mut dismiss_clicked = false;

    let area_resp = egui::Area::new(egui::Id::unique("phdupes_rename_tag_legend_hud"))
        .fixed_pos(anchor_pos)
        .order(egui::Order::Foreground)
        .show(ui.ctx(), |ui| {
            egui::Frame::new()
                .fill(egui::Color32::from_rgba_unmultiplied(16, 20, 26, 215))
                .stroke(egui::Stroke::new(
                    1.0,
                    egui::Color32::from_rgba_unmultiplied(110, 140, 170, 140),
                ))
                .corner_radius(6.0)
                .inner_margin(egui::Margin::symmetric(8, 6))
                .show(ui, |ui| {
                    ui.set_width(hud_width - 16.0);
                    ui.spacing_mut().item_spacing.y = 4.0;

                    ui.horizontal(|ui| {
                        ui.label(
                            egui::RichText::new("Rename Tags")
                                .size(11.0)
                                .strong()
                                .color(egui::Color32::from_rgb(180, 210, 240)),
                        );
                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            if ui
                                .small_button("×")
                                .on_hover_text("Hide tag legend HUD (re-enable in Shift+R)")
                                .clicked()
                            {
                                dismiss_clicked = true;
                            }
                            if ui
                                .small_button("Edit")
                                .on_hover_text("Edit session tag prefixes & rules (Shift+R)")
                                .clicked()
                            {
                                actions.open_dialog_force_all = Some(true);
                            }
                        });
                    });

                    ui.separator();

                    for tag in 1..=TAG_COUNT as u8 {
                        let count = tag
                            .checked_sub(1)
                            .and_then(|i| counts.get(usize::from(i)).copied())
                            .unwrap_or(0);
                        let prefix = state.prefix_for_tag(tag).trim();
                        if prefix.is_empty() && count == 0 {
                            continue;
                        }

                        let is_active = active_tag == Some(tag);
                        let color = tag_color(tag);
                        let label_text = if prefix.is_empty() {
                            format!("[{tag}] (no prefix)  ({count})")
                        } else {
                            format!("[{tag}] {prefix}  ({count})")
                        };

                        let fill = if is_active {
                            color.gamma_multiply(0.28)
                        } else {
                            egui::Color32::from_rgba_unmultiplied(28, 34, 42, 160)
                        };
                        let stroke = if is_active {
                            egui::Stroke::new(1.2, color)
                        } else {
                            egui::Stroke::new(0.5, egui::Color32::from_white_alpha(30))
                        };

                        let btn = egui::Button::new(
                            egui::RichText::new(label_text)
                                .size(11.0)
                                .family(egui::FontFamily::Monospace)
                                .color(if is_active { egui::Color32::WHITE } else { color }),
                        )
                        .fill(fill)
                        .stroke(stroke)
                        .min_size(egui::vec2(ui.available_width(), 20.0));

                        let resp = ui.add(btn).on_hover_text(format!(
                            "Click or press Alt+{tag} to toggle tag [{tag}] on current image"
                        ));
                        if resp.clicked() && current_path.is_some() {
                            actions.toggle_tag = Some(tag);
                        }
                    }

                    if state.has_any_tags() {
                        ui.add_space(2.0);
                        let total: usize = counts.iter().copied().sum();
                        if ui
                            .add(
                                egui::Button::new(
                                    egui::RichText::new(format!("Batch Rename ({total}) [R]"))
                                        .size(11.0),
                                )
                                .min_size(egui::vec2(ui.available_width(), 22.0)),
                            )
                            .clicked()
                        {
                            actions.open_dialog_force_all = Some(false);
                        }
                    }

                    if state.can_undo() {
                        let n = state.undo_count();
                        if ui
                            .add(
                                egui::Button::new(
                                    egui::RichText::new(format!("Undo Last ({n}) [Ctrl+Z]"))
                                        .size(11.0)
                                        .color(egui::Color32::from_rgb(255, 200, 110)),
                                )
                                .min_size(egui::vec2(ui.available_width(), 22.0)),
                            )
                            .clicked()
                        {
                            actions.undo_clicked = true;
                        }
                    }
                });
        });

    if dismiss_clicked {
        state.show_tag_legend_hud = false;
    }
    actions.hud_rect = Some(area_resp.response.rect);
    actions
}

/// Per-item validation or collision error discovered during planning.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PlanError {
    InvalidName(String),
    TooLong { bytes: usize },
    DuplicateDestination,
    AlreadyExists,
}

impl PlanError {
    #[must_use]
    pub(super) fn message(&self) -> String {
        match self {
            Self::InvalidName(msg) => msg.clone(),
            Self::TooLong { bytes } => {
                format!("Filename too long ({bytes} > {} bytes)", fileops::MAX_FILENAME_BYTES)
            },
            Self::DuplicateDestination => "Duplicate target in batch".to_string(),
            Self::AlreadyExists => "Target already exists on disk".to_string(),
        }
    }
}

/// Single planned filesystem rename entry.
#[derive(Debug, Clone)]
pub(super) struct PlannedRenameItem {
    pub(super) bucket: RenameBucket,
    /// Representative path of the logical unit (same as `old_path` for unstacked files).
    pub(super) unit_rep_path: PathBuf,
    /// Position of this logical unit within its bucket partition (for `↑` / `↓` reorder controls).
    pub(super) unit_index: usize,
    pub(super) unit_count: usize,
    pub(super) old_path: PathBuf,
    pub(super) new_path: PathBuf,
    /// Secondary display hint for preview (e.g. date/size/stack companion info).
    pub(super) sort_hint: String,
    pub(super) resolution: Option<(u32, u32)>,
    pub(super) size: u64,
    pub(super) orientation: u8,
    pub(super) timestamp_label: String,
    pub(super) error: Option<PlanError>,
}

/// Complete live-computed plan for a batch rename operation.
#[derive(Debug, Clone, Default)]
pub(super) struct BatchRenamePlan {
    pub(super) items: Vec<PlannedRenameItem>,
    pub(super) bucket_errors: Vec<(RenameBucket, String)>,
    pub(super) global_error: Option<String>,
    pub(super) spans_multiple_dirs: bool,
    pub(super) total_changes: usize,
    pub(super) conflict_count: usize,
}

impl BatchRenamePlan {
    #[must_use]
    pub(super) fn can_execute(&self) -> bool {
        self.global_error.is_none()
            && self.bucket_errors.is_empty()
            && self.conflict_count == 0
            && self.total_changes > 0
    }
}

struct RenameUnit<'a> {
    members: Vec<&'a FileMetadata>,
    rep: &'a FileMetadata,
    parent_dir: PathBuf,
    tagged_seq: u64,
}

fn validate_fragment(s: &str, field_name: &str) -> Result<(), String> {
    if s.contains('/') || s.contains('\\') || s.contains('\0') {
        return Err(format!("{field_name} cannot contain path separators or NUL characters."));
    }
    Ok(())
}

fn format_number(num: usize, pad_width: usize) -> String {
    if pad_width > 0 { format!("{num:0pad_width$}") } else { num.to_string() }
}

fn decimal_digits(mut n: usize) -> usize {
    if n == 0 {
        return 1;
    }
    let mut digits = 0usize;
    while n > 0 {
        digits = digits.saturating_add(1);
        n /= 10;
    }
    digits
}

fn effective_exif_timestamp(file: &FileMetadata) -> jiff::Timestamp {
    file.exif_timestamp
        .and_then(|secs| jiff::Timestamp::from_second(secs).ok())
        .unwrap_or(file.modified)
}

fn format_sort_hint(file: &FileMetadata, sort_order: BatchRenameSort, seq: u64) -> String {
    match sort_order {
        BatchRenameSort::ExifDateAsc | BatchRenameSort::ExifDateDesc => {
            if let Some(ts) = file.exif_timestamp.and_then(|s| jiff::Timestamp::from_second(s).ok())
            {
                format!("EXIF {}", ts.strftime("%Y-%m-%d %H:%M:%S"))
            } else {
                format!("mtime {}", file.modified.strftime("%Y-%m-%d %H:%M:%S"))
            }
        },
        BatchRenameSort::MtimeAsc | BatchRenameSort::MtimeDesc => {
            format!("mtime {}", file.modified.strftime("%Y-%m-%d %H:%M:%S"))
        },
        BatchRenameSort::SizeAsc | BatchRenameSort::SizeDesc => {
            if file.size < 1024 {
                format!("{} B", file.size)
            } else if file.size < 1_048_576 {
                format!("{:.1} KiB", file.size as f64 / 1024.0)
            } else {
                format!("{:.2} MiB", file.size as f64 / 1_048_576.0)
            }
        },
        BatchRenameSort::TagOrderAsc | BatchRenameSort::TagOrderDesc => {
            format!("#{}", seq.saturating_add(1))
        },
        BatchRenameSort::NameNaturalAsc | BatchRenameSort::NameNaturalDesc => String::new(),
    }
}

fn compare_units(a: &RenameUnit<'_>, b: &RenameUnit<'_>, sort: BatchRenameSort) -> Ordering {
    let primary = match sort {
        BatchRenameSort::ExifDateAsc => {
            let ta = effective_exif_timestamp(a.rep);
            let tb = effective_exif_timestamp(b.rep);
            ta.cmp(&tb)
        },
        BatchRenameSort::ExifDateDesc => {
            let ta = effective_exif_timestamp(a.rep);
            let tb = effective_exif_timestamp(b.rep);
            tb.cmp(&ta)
        },
        BatchRenameSort::MtimeAsc => a.rep.modified.cmp(&b.rep.modified),
        BatchRenameSort::MtimeDesc => b.rep.modified.cmp(&a.rep.modified),
        BatchRenameSort::NameNaturalAsc => {
            let na = a.rep.path.file_name().unwrap_or_default().to_string_lossy();
            let nb = b.rep.path.file_name().unwrap_or_default().to_string_lossy();
            natord::compare(&na, &nb)
        },
        BatchRenameSort::NameNaturalDesc => {
            let na = a.rep.path.file_name().unwrap_or_default().to_string_lossy();
            let nb = b.rep.path.file_name().unwrap_or_default().to_string_lossy();
            natord::compare(&nb, &na)
        },
        BatchRenameSort::SizeAsc => a.rep.size.cmp(&b.rep.size),
        BatchRenameSort::SizeDesc => b.rep.size.cmp(&a.rep.size),
        BatchRenameSort::TagOrderAsc => a.tagged_seq.cmp(&b.tagged_seq),
        BatchRenameSort::TagOrderDesc => b.tagged_seq.cmp(&a.tagged_seq),
    };

    primary
        .then_with(|| {
            let na = a.rep.path.file_name().unwrap_or_default().to_string_lossy();
            let nb = b.rep.path.file_name().unwrap_or_default().to_string_lossy();
            natord::compare(&na, &nb)
        })
        .then_with(|| a.rep.path.cmp(&b.rep.path))
}

fn build_dest_key(path: &Path) -> PathBuf {
    #[cfg(any(target_os = "windows", target_os = "macos"))]
    {
        let parent = path.parent().unwrap_or_else(|| Path::new(""));
        let lower_name = path.file_name().unwrap_or_default().to_string_lossy().to_lowercase();
        parent.join(lower_name)
    }
    #[cfg(not(any(target_os = "windows", target_os = "macos")))]
    {
        path.to_path_buf()
    }
}

fn sanitize_token_value(raw: &str) -> String {
    raw.trim()
        .chars()
        .map(|c| match c {
            '/' | '\\' | '\0' | ':' => '_',
            other => other,
        })
        .collect()
}

fn expand_prefix_tokens(template: &str, rep: &FileMetadata, camera: &str) -> String {
    if !template.contains('{') {
        return template.to_string();
    }
    let ts = effective_exif_timestamp(rep);
    let date_str = ts.strftime("%Y-%m-%d").to_string();
    let year_str = ts.strftime("%Y").to_string();
    let ym_str = ts.strftime("%Y-%m").to_string();
    let dir_str = rep
        .path
        .parent()
        .and_then(|p| p.file_name())
        .map(|n| sanitize_token_value(&n.to_string_lossy()))
        .unwrap_or_default();

    template
        .replace("{date}", &date_str)
        .replace("{year}", &year_str)
        .replace("{ym}", &ym_str)
        .replace("{dir}", &dir_str)
        .replace("{camera}", camera)
}

fn clean_original_stem(orig: &str, rules: &BatchRenameRules) -> String {
    let mut stem = if rules.stem_find.is_empty() {
        orig.to_string()
    } else {
        orig.replace(&rules.stem_find, &rules.stem_replace)
    };
    if rules.replace_spaces_with_sep {
        stem = stem.replace(' ', &rules.separator);
    }
    stem
}

fn format_extension(ext: &str, mode: ExtCaseMode) -> String {
    match mode {
        ExtCaseMode::Keep => ext.to_string(),
        ExtCaseMode::Lowercase => ext.to_ascii_lowercase(),
        ExtCaseMode::Uppercase => ext.to_ascii_uppercase(),
    }
}

/// Split a filename stem ending in `<sep><ascii_digits>` into `(base_stem, digits_str, num)`.
pub(super) fn split_trailing_number<'a>(
    stem: &'a str,
    sep: &str,
) -> Option<(&'a str, &'a str, usize)> {
    let digit_start =
        stem.char_indices().rev().take_while(|(_, c)| c.is_ascii_digit()).last().map(|(i, _)| i)?;
    let (before_digits, digits_str) = stem.split_at(digit_start);
    let base = if sep.is_empty() { before_digits } else { before_digits.strip_suffix(sep)? };
    let num = digits_str.parse::<usize>().ok()?;
    Some((base, digits_str, num))
}

fn stem_matches_continue_prefix(
    base: &str,
    expanded_prefix: &str,
    stem_mode: StemMode,
    sep: &str,
) -> bool {
    match stem_mode {
        StemMode::ReplaceStem => base == expanded_prefix,
        StemMode::KeepStem => {
            if expanded_prefix.is_empty() {
                true
            } else if !sep.is_empty() && expanded_prefix.ends_with(sep) {
                base.starts_with(expanded_prefix)
            } else {
                base.starts_with(expanded_prefix)
                    && base
                        .get(expanded_prefix.len()..)
                        .is_some_and(|rest| sep.is_empty() || rest.starts_with(sep))
            }
        },
        StemMode::KeepStemBeforePrefix => {
            if expanded_prefix.is_empty() {
                true
            } else if !sep.is_empty() && expanded_prefix.starts_with(sep) {
                base.ends_with(expanded_prefix)
            } else {
                base.ends_with(expanded_prefix)
                    && base
                        .get(..base.len().saturating_sub(expanded_prefix.len()))
                        .is_some_and(|head| sep.is_empty() || head.ends_with(sep))
            }
        },
    }
}

/// Build a complete, validated batch rename plan from the current session state and file list.
#[must_use]
pub(super) fn plan_batch_rename(
    state: &mut BatchRenameState,
    groups: &[Vec<FileMetadata>],
    marked_for_deletion: &HashSet<PathBuf>,
    stack_state: &StackState,
) -> BatchRenamePlan {
    let mut plan = BatchRenamePlan::default();

    if let Err(msg) = validate_fragment(&state.rules.separator, "Separator") {
        plan.global_error = Some(msg);
    }

    // Index all known FileMetadata by path. When RAW stacking is enabled, `full_files` holds
    // both RAW and companion members whereas `groups` only holds the collapsed representative.
    let mut meta_by_path: HashMap<&Path, &FileMetadata> = HashMap::new();
    let mut display_order: Vec<&Path> = Vec::new();
    if stack_state.enabled && !stack_state.full_files.is_empty() {
        for f in &stack_state.full_files {
            if meta_by_path.insert(f.path.as_path(), f).is_none() {
                display_order.push(f.path.as_path());
            }
        }
    }
    for group in groups {
        for f in group {
            if meta_by_path.insert(f.path.as_path(), f).is_none() {
                display_order.push(f.path.as_path());
            }
        }
    }

    // Group logical rename units (single files or RAW+companion stacks) by bucket.
    let mut bucket_units: HashMap<RenameBucket, Vec<RenameUnit<'_>>> = HashMap::new();
    let mut visited: HashSet<&Path> = HashSet::new();

    for (order_idx, path) in display_order.iter().enumerate() {
        if visited.contains(path) {
            continue;
        }
        let Some(&file) = meta_by_path.get(path) else {
            continue;
        };

        // Determine bucket membership: explicit category tag takes priority over Space-mark.
        let (bucket, seq) = if let Some(entry) = state.tags.get(*path) {
            (RenameBucket::Tag(entry.tag), entry.tagged_seq)
        } else if state.include_space_marked && marked_for_deletion.contains(*path) {
            (RenameBucket::Marked, order_idx as u64)
        } else {
            continue;
        };

        // If RAW stacking is active and this file belongs to a stack, group all stack members
        // into one unit so they receive the same stem and sequence number.
        if let Some(stack) = stack_state.stack_for_path(path) {
            let mut members: Vec<&FileMetadata> = Vec::with_capacity(stack.members.len());
            let mut min_seq = seq;
            for m in &stack.members {
                if let Some(&meta) = meta_by_path.get(m.path.as_path()) {
                    visited.insert(meta.path.as_path());
                    if let Some(e) = state.tags.get(&m.path) {
                        min_seq = min_seq.min(e.tagged_seq);
                    }
                    members.push(meta);
                }
            }
            if let Some(&rep) = members.first() {
                let parent_dir =
                    rep.path.parent().map_or_else(|| PathBuf::from("."), Path::to_path_buf);
                bucket_units.entry(bucket).or_default().push(RenameUnit {
                    members,
                    rep,
                    parent_dir,
                    tagged_seq: min_seq,
                });
            }
        } else {
            visited.insert(file.path.as_path());
            let parent_dir =
                file.path.parent().map_or_else(|| PathBuf::from("."), Path::to_path_buf);
            bucket_units.entry(bucket).or_default().push(RenameUnit {
                members: vec![file],
                rep: file,
                parent_dir,
                tagged_seq: seq,
            });
        }
    }

    // Check if any bucket spans multiple directories.
    for units in bucket_units.values() {
        let mut dirs: HashSet<&Path> = HashSet::new();
        for u in units {
            dirs.insert(u.parent_dir.as_path());
            if dirs.len() > 1 {
                plan.spans_multiple_dirs = true;
                break;
            }
        }
        if plan.spans_multiple_dirs {
            break;
        }
    }

    // Process buckets in deterministic order: [1]..[5], then [M].
    let mut ordered_buckets: Vec<RenameBucket> = (1..=TAG_COUNT as u8)
        .map(RenameBucket::Tag)
        .chain(std::iter::once(RenameBucket::Marked))
        .collect();
    ordered_buckets.retain(|b| bucket_units.contains_key(b));

    for bucket in ordered_buckets {
        let Some(units) = bucket_units.remove(&bucket) else {
            continue;
        };
        if units.is_empty() {
            continue;
        }

        let prefix_trimmed = state.prefix_for_bucket(bucket).trim().to_string();
        let needs_camera_token = prefix_trimmed.contains("{camera}");
        let mut bucket_invalid = false;
        if let Err(msg) =
            validate_fragment(&prefix_trimmed, &format!("Prefix for {}", bucket.label()))
        {
            plan.bucket_errors.push((bucket, msg));
            bucket_invalid = true;
        } else if prefix_trimmed == "." || prefix_trimmed == ".." {
            plan.bucket_errors
                .push((bucket, format!("Prefix for {} cannot be '.' or '..'.", bucket.label())));
            bucket_invalid = true;
        } else if state.rules.stem_mode == StemMode::ReplaceStem && prefix_trimmed.is_empty() {
            plan.bucket_errors.push((
                bucket,
                format!("Enter a prefix for {} (required in Replace stem mode).", bucket.label()),
            ));
            bucket_invalid = true;
        }

        // Partition units according to numbering scope.
        let mut partitions: Vec<Vec<RenameUnit<'_>>> = match state.rules.scope {
            NumberingScope::PerTag => vec![units],
            NumberingScope::PerTagAndDir => {
                let mut by_dir: HashMap<PathBuf, Vec<RenameUnit<'_>>> = HashMap::new();
                for u in units {
                    by_dir.entry(u.parent_dir.clone()).or_default().push(u);
                }
                let mut entries: Vec<(PathBuf, Vec<RenameUnit<'_>>)> = by_dir.into_iter().collect();
                entries.sort_by(|(da, _), (db, _)| da.cmp(db));
                entries.into_iter().map(|(_, v)| v).collect()
            },
        };

        let manual_override = state.manual_order_overrides.get(&bucket).cloned();
        let rules_snapshot = state.rules.clone();
        let sep_owned = rules_snapshot.separator.clone();
        let sep = sep_owned.as_str();

        // Collect filenames of all batch sources in this partition for auto-continue exclusion.
        for partition in &mut partitions {
            if let Some(ref custom_order) = manual_override {
                let pos_map: HashMap<&Path, usize> =
                    custom_order.iter().enumerate().map(|(i, p)| (p.as_path(), i)).collect();
                partition.sort_by(|a, b| {
                    let pa = pos_map.get(a.rep.path.as_path()).copied().unwrap_or(usize::MAX);
                    let pb = pos_map.get(b.rep.path.as_path()).copied().unwrap_or(usize::MAX);
                    pa.cmp(&pb).then_with(|| compare_units(a, b, rules_snapshot.sort_order))
                });
            } else {
                partition.sort_by(|a, b| compare_units(a, b, rules_snapshot.sort_order));
            }

            // Pre-expand per-unit prefixes (lazily resolving {camera} only when present).
            let mut unit_prefixes: Vec<String> = Vec::with_capacity(partition.len());
            for unit in partition.iter() {
                let camera = if needs_camera_token {
                    state.camera_model_for(&unit.rep.path).to_string()
                } else {
                    String::new()
                };
                let expanded = expand_prefix_tokens(&prefix_trimmed, unit.rep, &camera);
                unit_prefixes.push(expanded.trim().to_string());
            }

            // Auto-continue numbering: scan sibling filenames on disk to start after highest existing.
            let mut effective_start = rules_snapshot.start_number;
            if rules_snapshot.auto_continue_numbering && !bucket_invalid {
                let batch_names: HashSet<String> = partition
                    .iter()
                    .flat_map(|u| u.members.iter())
                    .map(|m| m.path.file_name().unwrap_or_default().to_string_lossy().into_owned())
                    .collect();
                let mut seen_dir_prefix: HashSet<(PathBuf, String)> = HashSet::new();
                let mut max_existing: Option<usize> = None;

                for (u_idx, unit) in partition.iter().enumerate() {
                    let expanded_pref = unit_prefixes.get(u_idx).map_or("", String::as_str);
                    if !seen_dir_prefix.insert((unit.parent_dir.clone(), expanded_pref.to_string()))
                    {
                        continue;
                    }
                    let filenames = state.dir_filenames(&unit.parent_dir);
                    for fname in filenames {
                        if batch_names.contains(fname) {
                            continue;
                        }
                        let stem =
                            Path::new(fname).file_stem().unwrap_or_default().to_string_lossy();
                        if let Some((base, _, num)) = split_trailing_number(&stem, sep)
                            && stem_matches_continue_prefix(
                                base,
                                expanded_pref,
                                rules_snapshot.stem_mode,
                                sep,
                            )
                        {
                            max_existing = Some(max_existing.map_or(num, |prev| prev.max(num)));
                        }
                    }
                }
                if let Some(m) = max_existing {
                    effective_start = effective_start.max(m.saturating_add(1));
                }
            }

            let count = partition.len();
            let include_suffix = count > 1
                || rules_snapshot.suffix_single_file
                || (rules_snapshot.auto_continue_numbering
                    && effective_start > rules_snapshot.start_number);
            let max_num = effective_start.saturating_add(count.saturating_sub(1));
            let pad_width = match rules_snapshot.zero_pad {
                ZeroPadMode::None => 0,
                ZeroPadMode::Auto => decimal_digits(max_num),
                ZeroPadMode::Fixed(w) => usize::from(w),
            };

            for (idx, unit) in partition.iter().enumerate() {
                let seq_num = effective_start.saturating_add(idx);
                let num_str = format_number(seq_num, pad_width);
                let hint = format_sort_hint(unit.rep, rules_snapshot.sort_order, unit.tagged_seq);
                let expanded_prefix = unit_prefixes.get(idx).map_or("", String::as_str);

                for member in &unit.members {
                    let parent = member.path.parent().unwrap_or_else(|| Path::new("."));
                    let raw_orig_stem =
                        member.path.file_stem().unwrap_or_default().to_string_lossy();
                    let cleaned_orig = clean_original_stem(&raw_orig_stem, &rules_snapshot);
                    let ext_opt = member
                        .path
                        .extension()
                        .map(|e| format_extension(&e.to_string_lossy(), rules_snapshot.ext_case));

                    let (new_path, item_error) = if bucket_invalid || plan.global_error.is_some() {
                        (member.path.clone(), None)
                    } else if rules_snapshot.stem_mode == StemMode::ReplaceStem
                        && expanded_prefix.is_empty()
                    {
                        (
                            member.path.clone(),
                            Some(PlanError::InvalidName(
                                "Expanded prefix is empty (check tokens)".to_string(),
                            )),
                        )
                    } else {
                        let new_stem = match rules_snapshot.stem_mode {
                            StemMode::ReplaceStem => {
                                if include_suffix {
                                    format!("{expanded_prefix}{sep}{num_str}")
                                } else {
                                    expanded_prefix.to_string()
                                }
                            },
                            StemMode::KeepStem => {
                                let base = if expanded_prefix.is_empty() {
                                    cleaned_orig
                                } else if !sep.is_empty() && expanded_prefix.ends_with(sep) {
                                    format!("{expanded_prefix}{cleaned_orig}")
                                } else {
                                    format!("{expanded_prefix}{sep}{cleaned_orig}")
                                };
                                if include_suffix { format!("{base}{sep}{num_str}") } else { base }
                            },
                            StemMode::KeepStemBeforePrefix => {
                                let base = if expanded_prefix.is_empty() {
                                    cleaned_orig
                                } else if !sep.is_empty() && expanded_prefix.starts_with(sep) {
                                    format!("{cleaned_orig}{expanded_prefix}")
                                } else {
                                    format!("{cleaned_orig}{sep}{expanded_prefix}")
                                };
                                if include_suffix { format!("{base}{sep}{num_str}") } else { base }
                            },
                        };

                        let new_filename = match ext_opt {
                            Some(ext) if !ext.is_empty() => format!("{new_stem}.{ext}"),
                            _ => new_stem,
                        };

                        let err = if new_filename.is_empty()
                            || new_filename == "."
                            || new_filename == ".."
                        {
                            Some(PlanError::InvalidName(
                                "Resulting filename is invalid".to_string(),
                            ))
                        } else if new_filename.len() > fileops::MAX_FILENAME_BYTES {
                            Some(PlanError::TooLong { bytes: new_filename.len() })
                        } else {
                            None
                        };

                        (parent.join(&new_filename), err)
                    };

                    let timestamp_label = if let Some(ts) =
                        member.exif_timestamp.and_then(|s| jiff::Timestamp::from_second(s).ok())
                    {
                        format!("EXIF {}", ts.strftime("%Y-%m-%d %H:%M:%S"))
                    } else {
                        format!("mtime {}", member.modified.strftime("%Y-%m-%d %H:%M:%S"))
                    };

                    plan.items.push(PlannedRenameItem {
                        bucket,
                        unit_rep_path: unit.rep.path.clone(),
                        unit_index: idx,
                        unit_count: count,
                        old_path: member.path.clone(),
                        new_path,
                        sort_hint: hint.clone(),
                        resolution: member.resolution,
                        size: member.size,
                        orientation: member.orientation,
                        timestamp_label,
                        error: item_error,
                    });
                }
            }
        }
    }

    // Cross-item collision detection (duplicate targets within batch & existing files on disk).
    if plan.global_error.is_none() && plan.bucket_errors.is_empty() {
        let batch_sources: HashSet<PathBuf> =
            plan.items.iter().map(|it| build_dest_key(&it.old_path)).collect();
        let mut dest_counts: HashMap<PathBuf, usize> = HashMap::with_capacity(plan.items.len());
        for it in &plan.items {
            if it.error.is_none() {
                let key = build_dest_key(&it.new_path);
                let count = dest_counts.entry(key).or_insert(0);
                *count = count.saturating_add(1);
            }
        }

        for it in &mut plan.items {
            if it.error.is_some() {
                continue;
            }
            let dest_key = build_dest_key(&it.new_path);
            if dest_counts.get(&dest_key).copied().unwrap_or(0) > 1 {
                it.error = Some(PlanError::DuplicateDestination);
                continue;
            }
            if it.old_path != it.new_path && !batch_sources.contains(&dest_key) {
                match it.new_path.try_exists() {
                    Ok(true) => it.error = Some(PlanError::AlreadyExists),
                    Ok(false) => {},
                    Err(e) => {
                        it.error =
                            Some(PlanError::InvalidName(format!("Cannot inspect target: {e}")));
                    },
                }
            }
        }
    }

    for it in &plan.items {
        if it.error.is_some() {
            plan.conflict_count = plan.conflict_count.saturating_add(1);
        } else if it.old_path != it.new_path {
            plan.total_changes = plan.total_changes.saturating_add(1);
        }
    }

    plan
}

/// Generate a collision-free sibling temp path in `src`'s parent directory for two-phase renaming.
fn make_temp_sibling_path(src: &Path, idx: usize, nonce: u32) -> PathBuf {
    let parent = src.parent().unwrap_or_else(|| Path::new("."));
    let pid = std::process::id();
    let name = format!(".phdupes_ren_{pid}_{idx}_{nonce}.tmp");
    parent.join(name)
}

/// Execute a validated [`BatchRenamePlan`] safely on disk.
///
/// Automatically uses a two-phase rename via sibling temporary files whenever any target path
/// overlaps a source path in the same batch (handling swap cycles and rename chains safely).
/// Performs best-effort rollback of already-renamed files if any filesystem error occurs.
///
/// # Errors
/// Returns a user-facing error message if the plan is invalid or any rename fails.
pub(super) fn execute_batch_rename(
    plan: &BatchRenamePlan,
) -> Result<Vec<(PathBuf, PathBuf)>, String> {
    if !plan.can_execute() {
        return Err("Batch rename plan has unresolved errors or no changes to apply.".to_string());
    }

    let moves: Vec<(PathBuf, PathBuf)> = plan
        .items
        .iter()
        .filter(|it| it.old_path != it.new_path)
        .map(|it| (it.old_path.clone(), it.new_path.clone()))
        .collect();

    execute_moves_safe(&moves)
}

/// Execute an ordered list of `(src, dst)` moves with automatic two-phase staging on overlap
/// and best-effort rollback on any error.
fn execute_moves_safe(moves: &[(PathBuf, PathBuf)]) -> Result<Vec<(PathBuf, PathBuf)>, String> {
    if moves.is_empty() {
        return Ok(Vec::new());
    }

    let src_keys: HashSet<PathBuf> = moves.iter().map(|(src, _)| build_dest_key(src)).collect();
    let needs_two_phase = moves.iter().any(|(_, dst)| src_keys.contains(&build_dest_key(dst)));

    if !needs_two_phase {
        let mut completed: Vec<(PathBuf, PathBuf)> = Vec::with_capacity(moves.len());
        for (src, dst) in moves {
            if let Err(e) = fileops::rename_noreplace(src, dst) {
                // Best-effort rollback in reverse order.
                for (prev_src, prev_dst) in completed.into_iter().rev() {
                    let _ = std::fs::rename(&prev_dst, &prev_src);
                }
                return Err(format!(
                    "Failed to rename '{}' -> '{}': {e}",
                    src.file_name().unwrap_or_default().to_string_lossy(),
                    dst.file_name().unwrap_or_default().to_string_lossy(),
                ));
            }
            completed.push((src.clone(), dst.clone()));
        }
        return Ok(completed);
    }

    // Two-phase rename:
    // Phase 1: move every source to a unique sibling temporary path.
    let mut staged: Vec<(PathBuf, PathBuf, PathBuf)> = Vec::with_capacity(moves.len());
    for (idx, (src, dst)) in moves.iter().enumerate() {
        let mut moved_tmp: Option<PathBuf> = None;
        let mut last_err: Option<std::io::Error> = None;

        for nonce in 0u32..32 {
            let candidate = make_temp_sibling_path(src, idx, nonce);
            match fileops::rename_noreplace(src, &candidate) {
                Ok(()) => {
                    moved_tmp = Some(candidate);
                    break;
                },
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    last_err = Some(e);
                },
                Err(e) => {
                    last_err = Some(e);
                    break;
                },
            }
        }

        if let Some(tmp) = moved_tmp {
            staged.push((src.clone(), tmp, dst.clone()));
        } else {
            // Roll back Phase 1 moves in reverse order.
            for (prev_src, prev_tmp, _) in staged.into_iter().rev() {
                let _ = std::fs::rename(&prev_tmp, &prev_src);
            }
            let err_msg = last_err.map_or_else(
                || "could not allocate temporary filename".to_string(),
                |e| e.to_string(),
            );
            return Err(format!(
                "Failed to stage '{}': {err_msg}",
                src.file_name().unwrap_or_default().to_string_lossy(),
            ));
        }
    }

    // Phase 2: move every temporary path to its final destination.
    let mut finished_count = 0usize;
    for (idx, (_, tmp, dst)) in staged.iter().enumerate() {
        if let Err(e) = fileops::rename_noreplace(tmp, dst) {
            // Roll back already-completed Phase 2 moves back to their temp paths.
            for (_, prev_tmp, prev_dst) in staged.iter().take(finished_count).rev() {
                let _ = std::fs::rename(prev_dst, prev_tmp);
            }
            // Roll back all temp paths back to their original paths.
            for (orig_src, orig_tmp, _) in staged.iter().rev() {
                let _ = std::fs::rename(orig_tmp, orig_src);
            }
            let src_name = staged
                .get(idx)
                .and_then(|(s, _, _)| s.file_name())
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned();
            return Err(format!(
                "Failed to finalize '{}' -> '{}': {e}",
                src_name,
                dst.file_name().unwrap_or_default().to_string_lossy(),
            ));
        }
        finished_count = finished_count.saturating_add(1);
    }

    Ok(staged.into_iter().map(|(src, _, dst)| (src, dst)).collect())
}

/// Outcome of a best-effort Undo operation on the most recent batch rename.
#[derive(Debug, Default)]
pub(super) struct UndoExecutionResult {
    /// `(current_path_before_undo, restored_original_path)` pairs that succeeded.
    pub(super) restored: Vec<(PathBuf, PathBuf)>,
    /// `(current_path, target_original_path, reason)` pairs that could not be restored.
    pub(super) failed: Vec<(PathBuf, PathBuf, String)>,
}

/// Best-effort undo for `(true_original_path, current_path_on_disk)` pairs.
///
/// Missing or externally-colliding files are reported in `failed` while all remaining valid files
/// are still restored (using two-phase staging automatically when swap cycles or chains exist).
pub(super) fn execute_undo_best_effort(pairs: &[(PathBuf, PathBuf)]) -> UndoExecutionResult {
    let mut out = UndoExecutionResult::default();
    if pairs.is_empty() {
        return out;
    }

    // Desired reverse moves: (current_on_disk -> true_original).
    let reverse_all: Vec<(PathBuf, PathBuf)> = pairs
        .iter()
        .filter(|(orig, cur)| orig != cur)
        .map(|(orig, cur)| (cur.clone(), orig.clone()))
        .collect();

    let existing_sources: HashSet<PathBuf> = reverse_all
        .iter()
        .filter(|(cur, _)| cur.exists())
        .map(|(cur, _)| build_dest_key(cur))
        .collect();

    let mut eligible: Vec<(PathBuf, PathBuf)> = Vec::with_capacity(reverse_all.len());
    for (cur, orig) in reverse_all {
        if !cur.exists() {
            out.failed.push((
                cur,
                orig,
                "Renamed file no longer exists on disk (moved or deleted)".to_string(),
            ));
            continue;
        }
        let orig_key = build_dest_key(&orig);
        if !existing_sources.contains(&orig_key) {
            match orig.try_exists() {
                Ok(true) => {
                    out.failed.push((
                        cur,
                        orig,
                        "Original filename is already occupied on disk".to_string(),
                    ));
                    continue;
                },
                Ok(false) => {},
                Err(e) => {
                    out.failed.push((cur, orig, format!("Cannot inspect target: {e}")));
                    continue;
                },
            }
        }
        eligible.push((cur, orig));
    }

    if eligible.is_empty() {
        return out;
    }

    let eligible_src_keys: HashSet<PathBuf> =
        eligible.iter().map(|(cur, _)| build_dest_key(cur)).collect();
    let has_overlap =
        eligible.iter().any(|(_, orig)| eligible_src_keys.contains(&build_dest_key(orig)));

    if has_overlap {
        match execute_moves_safe(&eligible) {
            Ok(done) => out.restored = done,
            Err(err_msg) => {
                for (cur, orig) in eligible {
                    out.failed.push((cur, orig, err_msg.clone()));
                }
            },
        }
    } else {
        for (cur, orig) in eligible {
            match fileops::rename_noreplace(&cur, &orig) {
                Ok(()) => out.restored.push((cur, orig)),
                Err(e) => out.failed.push((cur, orig, e.to_string())),
            }
        }
    }

    out
}

/// Single planned file rename produced by the post-rename Auto-Fix Zero-Pad tool.
#[derive(Debug, Clone)]
pub(super) struct AutoFixPadItem {
    pub(super) old_path: PathBuf,
    pub(super) new_path: PathBuf,
    pub(super) is_sibling: bool,
    pub(super) error: Option<PlanError>,
}

/// Plan for zero-padding unpadded numbers from the latest rename (plus optional folder siblings).
#[derive(Debug, Clone, Default)]
pub(super) struct AutoFixPadPlan {
    pub(super) items: Vec<AutoFixPadItem>,
    pub(super) conflict_count: usize,
}

impl AutoFixPadPlan {
    #[must_use]
    pub(super) fn can_execute(&self) -> bool {
        self.conflict_count == 0 && !self.items.is_empty()
    }
}

/// Plan zero-padding fixes (e.g. `foo_8.jpg -> foo_08.jpg`) for the latest batch rename and
/// optionally matching sibling files in the same directory.
#[must_use]
pub(super) fn plan_autofix_zeropad(state: &mut BatchRenameState) -> AutoFixPadPlan {
    let mut plan = AutoFixPadPlan::default();
    let Some(report) = state.last_report.as_ref() else {
        return plan;
    };
    if !report.is_undoable || report.succeeded.is_empty() {
        return plan;
    }

    let pad_mode = state.autofix_pad_mode;
    if pad_mode == ZeroPadMode::None {
        return plan;
    }
    let sep = report.separator_used.clone();
    let include_siblings = state.autofix_include_siblings;
    let current_batch_paths: Vec<PathBuf> =
        report.succeeded.iter().map(|(_, cur)| cur.clone()).collect();
    let batch_path_set: HashSet<PathBuf> = current_batch_paths.iter().cloned().collect();

    struct PadCandidate {
        path: PathBuf,
        base: String,
        digits_len: usize,
        num: usize,
        is_sibling: bool,
    }

    let mut candidates: Vec<PadCandidate> = Vec::new();
    let mut seen_paths: HashSet<PathBuf> = HashSet::new();
    let mut dir_base_keys: HashSet<(PathBuf, String)> = HashSet::new();
    let mut max_num_by_dir: HashMap<PathBuf, usize> = HashMap::new();
    let mut max_num_by_dir_base: HashMap<(PathBuf, String), usize> = HashMap::new();

    for path in &current_batch_paths {
        let stem = path.file_stem().unwrap_or_default().to_string_lossy();
        let Some((base, digits_str, num)) = split_trailing_number(&stem, &sep) else {
            continue;
        };
        let parent = path.parent().map_or_else(|| PathBuf::from("."), Path::to_path_buf);
        let base_owned = base.to_string();
        dir_base_keys.insert((parent.clone(), base_owned.clone()));
        let dir_max = max_num_by_dir.entry(parent.clone()).or_insert(0);
        *dir_max = (*dir_max).max(num);
        let grp_max = max_num_by_dir_base.entry((parent, base_owned.clone())).or_insert(0);
        *grp_max = (*grp_max).max(num);

        if seen_paths.insert(path.clone()) {
            candidates.push(PadCandidate {
                path: path.clone(),
                base: base_owned,
                digits_len: digits_str.len(),
                num,
                is_sibling: false,
            });
        }
    }

    if include_siblings {
        let mut sorted_keys: Vec<(PathBuf, String)> = dir_base_keys.into_iter().collect();
        sorted_keys.sort();
        for (dir, base_key) in sorted_keys {
            let filenames: Vec<String> = state.dir_filenames(&dir).to_vec();
            for fname in filenames {
                let full_path = dir.join(&fname);
                if batch_path_set.contains(&full_path) || seen_paths.contains(&full_path) {
                    continue;
                }
                let stem = Path::new(&fname).file_stem().unwrap_or_default().to_string_lossy();
                let Some((base, digits_str, num)) = split_trailing_number(&stem, &sep) else {
                    continue;
                };
                if base != base_key {
                    continue;
                }
                let dir_max = max_num_by_dir.entry(dir.clone()).or_insert(0);
                *dir_max = (*dir_max).max(num);
                let grp_max =
                    max_num_by_dir_base.entry((dir.clone(), base_key.clone())).or_insert(0);
                *grp_max = (*grp_max).max(num);

                seen_paths.insert(full_path.clone());
                candidates.push(PadCandidate {
                    path: full_path,
                    base: base_key.clone(),
                    digits_len: digits_str.len(),
                    num,
                    is_sibling: true,
                });
            }
        }
    }

    // Sort deterministically by (dir, base, num, filename).
    candidates.sort_by(|a, b| {
        a.path
            .parent()
            .cmp(&b.path.parent())
            .then_with(|| a.base.cmp(&b.base))
            .then_with(|| a.num.cmp(&b.num))
            .then_with(|| a.path.cmp(&b.path))
    });

    for cand in candidates {
        let parent = cand.path.parent().map_or_else(|| PathBuf::from("."), Path::to_path_buf);
        let group_max = max_num_by_dir_base
            .get(&(parent.clone(), cand.base.clone()))
            .copied()
            .unwrap_or(cand.num);
        let dir_max = max_num_by_dir.get(&parent).copied().unwrap_or(cand.num);
        // For Auto mode, match the wider of the base-prefix group or the batch's max in this dir
        // (so Keep-stem batches like foo_alpha_8..foo_beta_10 also pad cleanly to 2 digits).
        let effective_max = if cand.is_sibling { group_max } else { group_max.max(dir_max) };
        let target_width = match pad_mode {
            ZeroPadMode::None => 0,
            ZeroPadMode::Auto => decimal_digits(effective_max),
            ZeroPadMode::Fixed(w) => usize::from(w),
        };

        if cand.digits_len >= target_width {
            continue;
        }
        let num_str = format_number(cand.num, target_width);
        let new_stem = format!("{}{sep}{num_str}", cand.base);
        let new_filename = match cand.path.extension() {
            Some(ext) if !ext.is_empty() => format!("{new_stem}.{}", ext.to_string_lossy()),
            _ => new_stem,
        };
        let err = if new_filename.len() > fileops::MAX_FILENAME_BYTES {
            Some(PlanError::TooLong { bytes: new_filename.len() })
        } else {
            None
        };
        let new_path = parent.join(&new_filename);
        if new_path == cand.path {
            continue;
        }
        plan.items.push(AutoFixPadItem {
            old_path: cand.path,
            new_path,
            is_sibling: cand.is_sibling,
            error: err,
        });
    }

    // Validate duplicate targets and existing files on disk.
    let batch_sources: HashSet<PathBuf> =
        plan.items.iter().map(|it| build_dest_key(&it.old_path)).collect();
    let mut dest_counts: HashMap<PathBuf, usize> = HashMap::with_capacity(plan.items.len());
    for it in &plan.items {
        if it.error.is_none() {
            let c = dest_counts.entry(build_dest_key(&it.new_path)).or_insert(0);
            *c = c.saturating_add(1);
        }
    }
    for it in &mut plan.items {
        if it.error.is_some() {
            plan.conflict_count = plan.conflict_count.saturating_add(1);
            continue;
        }
        let dk = build_dest_key(&it.new_path);
        if dest_counts.get(&dk).copied().unwrap_or(0) > 1 {
            it.error = Some(PlanError::DuplicateDestination);
            plan.conflict_count = plan.conflict_count.saturating_add(1);
            continue;
        }
        if !batch_sources.contains(&dk) {
            match it.new_path.try_exists() {
                Ok(true) => {
                    it.error = Some(PlanError::AlreadyExists);
                    plan.conflict_count = plan.conflict_count.saturating_add(1);
                },
                Ok(false) => {},
                Err(e) => {
                    it.error = Some(PlanError::InvalidName(format!("Cannot inspect target: {e}")));
                    plan.conflict_count = plan.conflict_count.saturating_add(1);
                },
            }
        }
    }

    plan
}

/// Execute a validated [`AutoFixPadPlan`] safely on disk.
pub(super) fn execute_autofix_zeropad(
    plan: &AutoFixPadPlan,
) -> Result<Vec<(PathBuf, PathBuf)>, String> {
    if !plan.can_execute() {
        return Err("Zero-pad fix plan has conflicts or no files to update.".to_string());
    }
    let moves: Vec<(PathBuf, PathBuf)> =
        plan.items.iter().map(|it| (it.old_path.clone(), it.new_path.clone())).collect();
    execute_moves_safe(&moves)
}

/// Collect files matching the `Ctrl+A` Bulk Tag criteria (scope + optional case-insensitive regex).
pub(super) fn collect_bulk_tag_matches(
    bulk: &BulkTagState,
    existing_tags: &HashMap<PathBuf, TaggedEntry>,
    groups: &[Vec<FileMetadata>],
    current_group_idx: usize,
    search_results: &[(usize, usize, String)],
) -> Result<Vec<PathBuf>, String> {
    let re = if bulk.regex_input.trim().is_empty() {
        None
    } else {
        Some(
            regex::RegexBuilder::new(bulk.regex_input.trim())
                .case_insensitive(true)
                .build()
                .map_err(|e| format!("Invalid regex: {e}"))?,
        )
    };

    let mut raw_paths: Vec<PathBuf> = Vec::new();
    match bulk.scope {
        BulkTagScope::AllVisible => {
            for group in groups {
                for f in group {
                    raw_paths.push(f.path.clone());
                }
            }
        },
        BulkTagScope::CurrentGroup => {
            if let Some(group) = groups.get(current_group_idx) {
                for f in group {
                    raw_paths.push(f.path.clone());
                }
            }
        },
        BulkTagScope::SearchResults => {
            for &(g_idx, f_idx, _) in search_results {
                if let Some(file) = groups.get(g_idx).and_then(|g| g.get(f_idx)) {
                    raw_paths.push(file.path.clone());
                }
            }
        },
    }

    let mut seen: HashSet<PathBuf> = HashSet::with_capacity(raw_paths.len());
    let mut matched: Vec<PathBuf> = Vec::new();
    for path in raw_paths {
        if !seen.insert(path.clone()) {
            continue;
        }
        if bulk.skip_already_tagged
            && matches!(bulk.target, BulkTagTarget::Tag(_))
            && existing_tags.contains_key(&path)
        {
            continue;
        }
        if let Some(ref regex) = re {
            let fname = path.file_name().unwrap_or_default().to_string_lossy();
            if !regex.is_match(&fname) {
                continue;
            }
        }
        matched.push(path);
    }

    Ok(matched)
}

#[cfg(test)]
mod tests {
    use jiff::Timestamp;

    use super::*;

    fn make_meta(
        path: PathBuf,
        size: u64,
        modified_secs: i64,
        exif_secs: Option<i64>,
        uid: u128,
    ) -> Result<FileMetadata, Box<dyn std::error::Error>> {
        let modified = Timestamp::from_second(modified_secs)?;
        Ok(FileMetadata {
            path,
            size,
            modified,
            pdqhash: None,
            pdq_quality: None,
            resolution: Some((1920, 1080)),
            content_hash: [0u8; 32],
            pixel_hash: None,
            orientation: 1,
            gps_pos: None,
            unique_file_id: uid,
            exif_timestamp: exif_secs,
        })
    }

    #[test]
    fn plan_orders_oldest_exif_with_mtime_fallback_per_tag()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let p_a = dir.path().join("IMG_3.jpg");
        let p_b = dir.path().join("IMG_1.png"); // no EXIF -> uses mtime (oldest!)
        let p_c = dir.path().join("IMG_2.jpg");
        let p_d = dir.path().join("OTHER_1.jpg");
        for p in [&p_a, &p_b, &p_c, &p_d] {
            std::fs::write(p, b"data")?;
        }

        let files = vec![
            make_meta(p_a.clone(), 300, 3000, Some(2000), 1)?,
            make_meta(p_b.clone(), 100, 1000, None, 2)?,
            make_meta(p_c.clone(), 200, 4000, Some(1500), 3)?,
            make_meta(p_d.clone(), 500, 5000, Some(5000), 4)?,
        ];

        let mut state = BatchRenameState::new();
        state.toggle_tag_paths(std::slice::from_ref(&p_a), 1);
        state.toggle_tag_paths(std::slice::from_ref(&p_b), 1);
        state.toggle_tag_paths(std::slice::from_ref(&p_c), 1);
        state.toggle_tag_paths(std::slice::from_ref(&p_d), 2);
        if let Some(p) = state.prefix_for_bucket_mut(RenameBucket::Tag(1)) {
            *p = "trip".to_string();
        }
        if let Some(p) = state.prefix_for_bucket_mut(RenameBucket::Tag(2)) {
            *p = "portrait".to_string();
        }

        let stack_state = StackState::default();
        let plan = plan_batch_rename(&mut state, &[files], &HashSet::new(), &stack_state);

        assert!(plan.can_execute(), "expected valid plan, got {plan:?}");
        assert_eq!(plan.total_changes, 4);

        let pairs: Vec<(String, String)> = plan
            .items
            .iter()
            .map(|it| {
                (
                    it.old_path.file_name().unwrap_or_default().to_string_lossy().into_owned(),
                    it.new_path.file_name().unwrap_or_default().to_string_lossy().into_owned(),
                )
            })
            .collect();

        // Tag 1 oldest -> newest: IMG_1.png (mtime 1000), IMG_2.jpg (EXIF 1500), IMG_3.jpg (EXIF 2000)
        // Tag 2 single file: OTHER_1.jpg -> portrait_1.jpg
        assert_eq!(
            pairs,
            vec![
                ("IMG_1.png".to_string(), "trip_1.png".to_string()),
                ("IMG_2.jpg".to_string(), "trip_2.jpg".to_string()),
                ("IMG_3.jpg".to_string(), "trip_3.jpg".to_string()),
                ("OTHER_1.jpg".to_string(), "portrait_1.jpg".to_string()),
            ]
        );
        Ok(())
    }

    #[test]
    fn plan_keep_stem_padding_tag_order_and_single_suffix_toggle()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let p1 = dir.path().join("alpha.jpg");
        let p2 = dir.path().join("beta.jpg");
        let p3 = dir.path().join("solo.jpg");
        for p in [&p1, &p2, &p3] {
            std::fs::write(p, b"x")?;
        }

        let files = vec![
            make_meta(p1.clone(), 100, 1000, None, 1)?,
            make_meta(p2.clone(), 200, 2000, None, 2)?,
            make_meta(p3.clone(), 300, 3000, None, 3)?,
        ];

        let mut state = BatchRenameState::new();
        // Tag beta first, then alpha -> TagOrderAsc puts beta first
        state.toggle_tag_paths(std::slice::from_ref(&p2), 1);
        state.toggle_tag_paths(std::slice::from_ref(&p1), 1);
        state.toggle_tag_paths(std::slice::from_ref(&p3), 2);
        if let Some(p) = state.prefix_for_bucket_mut(RenameBucket::Tag(1)) {
            *p = "best-".to_string(); // already ends with separator '-'
        }
        if let Some(p) = state.prefix_for_bucket_mut(RenameBucket::Tag(2)) {
            *p = "cover".to_string();
        }
        state.rules.stem_mode = StemMode::KeepStem;
        state.rules.sort_order = BatchRenameSort::TagOrderAsc;
        state.rules.separator = "-".to_string();
        state.rules.zero_pad = ZeroPadMode::Fixed(2);
        state.rules.suffix_single_file = false;

        let stack_state = StackState::default();
        let plan = plan_batch_rename(&mut state, &[files], &HashSet::new(), &stack_state);

        assert!(plan.can_execute(), "expected valid plan, got {plan:?}");
        let new_names: Vec<String> = plan
            .items
            .iter()
            .map(|it| it.new_path.file_name().unwrap_or_default().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            new_names,
            vec![
                "best-beta-01.jpg".to_string(),
                "best-alpha-02.jpg".to_string(),
                "cover-solo.jpg".to_string(),
            ]
        );
        Ok(())
    }

    #[test]
    fn plan_raw_stack_shares_single_sequence_number() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let raw1 = dir.path().join("IMG_0001.CR3");
        let jpg1 = dir.path().join("IMG_0001.JPG");
        let jpg2 = dir.path().join("IMG_0002.JPG");
        for p in [&raw1, &jpg1, &jpg2] {
            std::fs::write(p, b"img")?;
        }

        let full = vec![
            make_meta(raw1.clone(), 5000, 1000, Some(1000), 1)?,
            make_meta(jpg1.clone(), 1000, 1000, Some(1000), 2)?,
            make_meta(jpg2.clone(), 1200, 2000, Some(2000), 3)?,
        ];

        let mut stack_state = StackState { enabled: true, ..StackState::default() };
        stack_state.full_files = full;
        let collapsed = stack_state.rebuild_from_full();

        let mut state = BatchRenameState::new();
        state.toggle_tag_paths(&[raw1, jpg1], 1);
        state.toggle_tag_paths(&[jpg2], 1);
        if let Some(p) = state.prefix_for_bucket_mut(RenameBucket::Tag(1)) {
            *p = "bird".to_string();
        }

        let plan = plan_batch_rename(&mut state, &[collapsed], &HashSet::new(), &stack_state);
        assert!(plan.can_execute(), "expected valid plan, got {plan:?}");
        let new_names: Vec<String> = plan
            .items
            .iter()
            .map(|it| it.new_path.file_name().unwrap_or_default().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            new_names,
            vec!["bird_1.CR3".to_string(), "bird_1.JPG".to_string(), "bird_2.JPG".to_string()]
        );
        Ok(())
    }

    #[test]
    fn plan_detects_existing_and_duplicate_collisions() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let p1 = dir.path().join("a.jpg");
        let p2 = dir.path().join("b.jpg");
        let existing = dir.path().join("taken_1.jpg");
        for p in [&p1, &p2, &existing] {
            std::fs::write(p, b"data")?;
        }

        let files = vec![
            make_meta(p1.clone(), 10, 100, None, 1)?,
            make_meta(p2.clone(), 10, 200, None, 2)?,
        ];

        let mut state = BatchRenameState::new();
        state.toggle_tag_paths(&[p1], 1);
        state.toggle_tag_paths(&[p2], 2);
        if let Some(p) = state.prefix_for_bucket_mut(RenameBucket::Tag(1)) {
            *p = "taken".to_string();
        }
        if let Some(p) = state.prefix_for_bucket_mut(RenameBucket::Tag(2)) {
            *p = "taken".to_string();
        }

        let plan = plan_batch_rename(&mut state, &[files], &HashSet::new(), &StackState::default());
        assert!(!plan.can_execute());
        assert_eq!(plan.conflict_count, 2);
        assert!(plan.items.iter().all(|it| it.error == Some(PlanError::DuplicateDestination)));

        // Change tag 2 to unique prefix; tag 1 should still conflict with pre-existing `taken_1.jpg`.
        if let Some(p) = state.prefix_for_bucket_mut(RenameBucket::Tag(2)) {
            *p = "fresh".to_string();
        }
        let files2 = vec![
            make_meta(dir.path().join("a.jpg"), 10, 100, None, 1)?,
            make_meta(dir.path().join("b.jpg"), 10, 200, None, 2)?,
        ];
        let plan2 =
            plan_batch_rename(&mut state, &[files2], &HashSet::new(), &StackState::default());
        assert!(!plan2.can_execute());
        assert_eq!(plan2.conflict_count, 1);
        assert_eq!(
            plan2.items.first().and_then(|i| i.error.clone()),
            Some(PlanError::AlreadyExists)
        );
        Ok(())
    }

    #[test]
    fn execute_handles_swap_cycle_and_chain_safely() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let p1 = dir.path().join("shot_1.jpg");
        let p2 = dir.path().join("shot_2.jpg");
        let p3 = dir.path().join("shot_3.jpg");
        std::fs::write(&p1, b"newest-content")?;
        std::fs::write(&p2, b"middle-content")?;
        std::fs::write(&p3, b"oldest-content")?;

        // Reverse timestamps so shot_3 -> shot_1, shot_2 -> shot_2 (no-op), shot_1 -> shot_3 (swap cycle!)
        let files = vec![
            make_meta(p1.clone(), 10, 3000, Some(3000), 1)?,
            make_meta(p2.clone(), 10, 2000, Some(2000), 2)?,
            make_meta(p3.clone(), 10, 1000, Some(1000), 3)?,
        ];

        let mut state = BatchRenameState::new();
        state.toggle_tag_paths(std::slice::from_ref(&p1), 1);
        state.toggle_tag_paths(std::slice::from_ref(&p2), 1);
        state.toggle_tag_paths(std::slice::from_ref(&p3), 1);
        if let Some(p) = state.prefix_for_bucket_mut(RenameBucket::Tag(1)) {
            *p = "shot".to_string();
        }

        let plan = plan_batch_rename(&mut state, &[files], &HashSet::new(), &StackState::default());
        assert!(plan.can_execute(), "swap cycle should be valid: {plan:?}");
        assert_eq!(plan.total_changes, 2); // shot_3 <-> shot_1, shot_2 unchanged

        let done = execute_batch_rename(&plan).map_err(std::io::Error::other)?;
        assert_eq!(done.len(), 2);
        assert_eq!(std::fs::read(&p1)?, b"oldest-content");
        assert_eq!(std::fs::read(&p2)?, b"middle-content");
        assert_eq!(std::fs::read(&p3)?, b"newest-content");
        Ok(())
    }

    #[test]
    fn execute_rolls_back_on_mid_batch_collision() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let p1 = dir.path().join("a.jpg");
        let p2 = dir.path().join("b.jpg");
        std::fs::write(&p1, b"first")?;
        std::fs::write(&p2, b"second")?;

        let files = vec![
            make_meta(p1.clone(), 10, 1000, None, 1)?,
            make_meta(p2.clone(), 10, 2000, None, 2)?,
        ];

        let mut state = BatchRenameState::new();
        state.toggle_tag_paths(std::slice::from_ref(&p1), 1);
        state.toggle_tag_paths(std::slice::from_ref(&p2), 1);
        if let Some(p) = state.prefix_for_bucket_mut(RenameBucket::Tag(1)) {
            *p = "out".to_string();
        }

        let plan = plan_batch_rename(&mut state, &[files], &HashSet::new(), &StackState::default());
        assert!(plan.can_execute());

        // Create race condition after planning: `out_2.jpg` appears before execution.
        let blocker = dir.path().join("out_2.jpg");
        std::fs::write(&blocker, b"blocker")?;

        let res = execute_batch_rename(&plan);
        assert!(res.is_err(), "expected execution to fail on collision");
        // Verify full rollback of `a.jpg` and preservation of `b.jpg` and `out_2.jpg`.
        assert_eq!(std::fs::read(&p1)?, b"first");
        assert_eq!(std::fs::read(&p2)?, b"second");
        assert_eq!(std::fs::read(&blocker)?, b"blocker");
        assert!(!dir.path().join("out_1.jpg").exists());
        Ok(())
    }

    #[test]
    fn plan_auto_padding_and_per_dir_scope() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let sub_a = dir.path().join("dir_a");
        let sub_b = dir.path().join("dir_b");
        std::fs::create_dir(&sub_a)?;
        std::fs::create_dir(&sub_b)?;

        let mut files = Vec::new();
        let mut state = BatchRenameState::new();
        // 10 files in dir_a -> Auto pad width 2 ("01".."10")
        for i in 0u64..10 {
            let p = sub_a.join(format!("a_{i}.jpg"));
            std::fs::write(&p, b"a")?;
            state.toggle_tag_paths(std::slice::from_ref(&p), 1);
            files.push(make_meta(p, 10, 1000 + i as i64, None, u128::from(i) + 1)?);
        }
        // 2 files in dir_b -> Auto pad width 1 ("1", "2") when PerTagAndDir
        for i in 0u64..2 {
            let p = sub_b.join(format!("b_{i}.jpg"));
            std::fs::write(&p, b"b")?;
            state.toggle_tag_paths(std::slice::from_ref(&p), 1);
            files.push(make_meta(p, 10, 2000 + i as i64, None, 100 + u128::from(i))?);
        }
        if let Some(p) = state.prefix_for_bucket_mut(RenameBucket::Tag(1)) {
            *p = "pic".to_string();
        }
        state.rules.zero_pad = ZeroPadMode::Auto;
        state.rules.scope = NumberingScope::PerTagAndDir;

        let plan = plan_batch_rename(&mut state, &[files], &HashSet::new(), &StackState::default());
        assert!(plan.spans_multiple_dirs);
        assert!(plan.can_execute(), "expected valid plan, got {plan:?}");

        let first_a = plan
            .items
            .first()
            .and_then(|i| i.new_path.file_name())
            .map(|n| n.to_string_lossy().into_owned());
        let tenth_a = plan
            .items
            .get(9)
            .and_then(|i| i.new_path.file_name())
            .map(|n| n.to_string_lossy().into_owned());
        let first_b = plan
            .items
            .get(10)
            .and_then(|i| i.new_path.file_name())
            .map(|n| n.to_string_lossy().into_owned());
        assert_eq!(first_a.as_deref(), Some("pic_01.jpg"));
        assert_eq!(tenth_a.as_deref(), Some("pic_10.jpg"));
        assert_eq!(first_b.as_deref(), Some("pic_1.jpg"));
        Ok(())
    }

    #[test]
    fn assign_tag_switches_without_untoggling_and_tracks_configured_prefixes() {
        let mut state = BatchRenameState::new();
        assert!(!state.has_any_configured_prefixes());
        if let Some(p) = state.prefix_for_bucket_mut(RenameBucket::Tag(2)) {
            *p = "landscape".to_string();
        }
        assert!(state.has_any_configured_prefixes());

        let path = PathBuf::from("/tmp/example.jpg");
        state.assign_tag_paths(std::slice::from_ref(&path), 1);
        assert_eq!(state.tag_for(&path), Some(1));
        let seq_first = state.tags.get(&path).map(|e| e.tagged_seq);

        // Re-assigning the same tag is a no-op and preserves sequence order.
        state.assign_tag_paths(std::slice::from_ref(&path), 1);
        assert_eq!(state.tag_for(&path), Some(1));
        assert_eq!(state.tags.get(&path).map(|e| e.tagged_seq), seq_first);

        // Switching to tag 2 updates both tag and sequence.
        state.assign_tag_paths(std::slice::from_ref(&path), 2);
        assert_eq!(state.tag_for(&path), Some(2));
        assert_ne!(state.tags.get(&path).map(|e| e.tagged_seq), seq_first);
    }

    #[test]
    fn plan_keep_stem_before_prefix_tokens_cleanup_ext_case_and_auto_continue()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let sub = dir.path().join("Alps");
        std::fs::create_dir(&sub)?;
        // Existing sibling files in folder: 2024-01-01_Alps_9.jpg -> auto-continue starts at 10!
        std::fs::write(sub.join("IMG_001_2024-01-01_Alps_9.jpg"), b"existing")?;
        let p1 = sub.join("IMG_my photo.JPG");
        let p2 = sub.join("IMG_second shot.JPG");
        std::fs::write(&p1, b"a")?;
        std::fs::write(&p2, b"b")?;

        // 2024-01-01T00:00:00Z = 1704067200
        let files = vec![
            make_meta(p1.clone(), 10, 1_704_067_200, Some(1_704_067_200), 1)?,
            make_meta(p2.clone(), 10, 1_704_067_260, Some(1_704_067_260), 2)?,
        ];

        let mut state = BatchRenameState::new();
        state.toggle_tag_paths(std::slice::from_ref(&p1), 1);
        state.toggle_tag_paths(std::slice::from_ref(&p2), 1);
        if let Some(p) = state.prefix_for_bucket_mut(RenameBucket::Tag(1)) {
            *p = "{date}_{dir}".to_string();
        }
        state.rules.stem_mode = StemMode::KeepStemBeforePrefix;
        state.rules.ext_case = ExtCaseMode::Lowercase;
        state.rules.stem_find = "IMG_".to_string();
        state.rules.stem_replace = String::new();
        state.rules.replace_spaces_with_sep = true;
        state.rules.auto_continue_numbering = true;

        let plan = plan_batch_rename(&mut state, &[files], &HashSet::new(), &StackState::default());
        assert!(plan.can_execute(), "expected valid plan, got {plan:?}");
        let names: Vec<String> = plan
            .items
            .iter()
            .map(|i| i.new_path.file_name().unwrap_or_default().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            names,
            vec![
                "my_photo_2024-01-01_Alps_10.jpg".to_string(),
                "second_shot_2024-01-01_Alps_11.jpg".to_string(),
            ]
        );
        Ok(())
    }

    #[test]
    fn manual_reorder_nudge_overrides_sort_order() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let p1 = dir.path().join("a.jpg");
        let p2 = dir.path().join("b.jpg");
        std::fs::write(&p1, b"1")?;
        std::fs::write(&p2, b"2")?;

        let files = vec![
            make_meta(p1.clone(), 10, 1000, Some(1000), 1)?,
            make_meta(p2.clone(), 10, 2000, Some(2000), 2)?,
        ];

        let mut state = BatchRenameState::new();
        state.toggle_tag_paths(std::slice::from_ref(&p1), 1);
        state.toggle_tag_paths(std::slice::from_ref(&p2), 1);
        if let Some(p) = state.prefix_for_bucket_mut(RenameBucket::Tag(1)) {
            *p = "hero".to_string();
        }

        // Move p2 up above p1 manually.
        state.nudge_unit_order(RenameBucket::Tag(1), &p2, -1, &[p1.clone(), p2.clone()]);
        let plan = plan_batch_rename(&mut state, &[files], &HashSet::new(), &StackState::default());
        assert!(plan.can_execute());
        let order: Vec<PathBuf> = plan.items.iter().map(|i| i.old_path.clone()).collect();
        assert_eq!(order, vec![p2, p1]);
        Ok(())
    }

    #[test]
    fn undo_best_effort_restores_valid_and_reports_failures()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let orig_a = dir.path().join("orig_a.jpg");
        let orig_b = dir.path().join("orig_b.jpg");
        let orig_c = dir.path().join("orig_c.jpg");
        let new_a = dir.path().join("new_1.jpg");
        let new_b = dir.path().join("new_2.jpg");
        let new_c = dir.path().join("new_3.jpg");

        // Simulate post-rename state:
        // - new_a exists and orig_a is free -> should undo cleanly
        // - new_b was deleted externally -> should fail with missing error
        // - new_c exists, but orig_c is occupied by another file -> should fail with occupied error
        std::fs::write(&new_a, b"aaa")?;
        std::fs::write(&new_c, b"ccc")?;
        std::fs::write(&orig_c, b"intruder")?;

        let pairs = vec![
            (orig_a.clone(), new_a.clone()),
            (orig_b.clone(), new_b.clone()),
            (orig_c.clone(), new_c.clone()),
        ];

        let outcome = execute_undo_best_effort(&pairs);
        assert_eq!(outcome.restored, vec![(new_a.clone(), orig_a.clone())]);
        assert_eq!(outcome.failed.len(), 2);
        assert_eq!(std::fs::read(&orig_a)?, b"aaa");
        assert!(!new_a.exists());
        assert_eq!(std::fs::read(&orig_c)?, b"intruder");
        assert_eq!(std::fs::read(&new_c)?, b"ccc");
        Ok(())
    }

    #[test]
    fn autofix_zeropad_pads_unpadded_batch_and_siblings() -> Result<(), Box<dyn std::error::Error>>
    {
        let dir = tempfile::tempdir()?;
        // Existing sibling from earlier session + just-renamed batch foo_8..foo_11
        let sib_7 = dir.path().join("foo_7.jpg");
        let f8 = dir.path().join("foo_8.jpg");
        let f9 = dir.path().join("foo_9.jpg");
        let f10 = dir.path().join("foo_10.jpg");
        let f11 = dir.path().join("foo_11.jpg");
        for p in [&sib_7, &f8, &f9, &f10, &f11] {
            std::fs::write(p, b"img")?;
        }

        let mut state = BatchRenameState::new();
        state.last_report = Some(LastRenameReport {
            title: "Last Batch Rename".to_string(),
            entries: Vec::new(),
            succeeded: vec![
                (dir.path().join("raw8.jpg"), f8.clone()),
                (dir.path().join("raw9.jpg"), f9.clone()),
                (dir.path().join("raw10.jpg"), f10.clone()),
                (dir.path().join("raw11.jpg"), f11.clone()),
            ],
            separator_used: "_".to_string(),
            is_undoable: true,
        });
        state.autofix_pad_mode = ZeroPadMode::Auto;
        state.autofix_include_siblings = false;

        // Without siblings: only foo_8 -> foo_08 and foo_9 -> foo_09.
        let plan_batch_only = plan_autofix_zeropad(&mut state);
        assert!(plan_batch_only.can_execute());
        let pairs_only: Vec<(String, String)> = plan_batch_only
            .items
            .iter()
            .map(|i| {
                (
                    i.old_path.file_name().unwrap_or_default().to_string_lossy().into_owned(),
                    i.new_path.file_name().unwrap_or_default().to_string_lossy().into_owned(),
                )
            })
            .collect();
        assert_eq!(
            pairs_only,
            vec![
                ("foo_8.jpg".to_string(), "foo_08.jpg".to_string()),
                ("foo_9.jpg".to_string(), "foo_09.jpg".to_string()),
            ]
        );

        // With siblings: foo_7 -> foo_07 is also included!
        state.autofix_include_siblings = true;
        let plan_with_sibs = plan_autofix_zeropad(&mut state);
        assert!(plan_with_sibs.can_execute());
        assert_eq!(plan_with_sibs.items.len(), 3);
        let done = execute_autofix_zeropad(&plan_with_sibs).map_err(std::io::Error::other)?;
        assert_eq!(done.len(), 3);
        assert!(dir.path().join("foo_07.jpg").exists());
        assert!(dir.path().join("foo_08.jpg").exists());
        assert!(dir.path().join("foo_09.jpg").exists());
        assert!(f10.exists());
        assert!(f11.exists());
        Ok(())
    }

    #[test]
    fn bulk_tag_matches_scope_regex_and_skip_tagged() -> Result<(), Box<dyn std::error::Error>> {
        let p1 = PathBuf::from("/d/DSC_001.JPG");
        let p2 = PathBuf::from("/d/IMG_002.jpg");
        let p3 = PathBuf::from("/d/DSC_003.png");
        let g0 = vec![
            make_meta(p1.clone(), 10, 100, None, 1)?,
            make_meta(p2.clone(), 10, 200, None, 2)?,
        ];
        let g1 = vec![make_meta(p3.clone(), 10, 300, None, 3)?];
        let groups = vec![g0, g1];

        let mut existing = HashMap::new();
        existing.insert(p1.clone(), TaggedEntry { tag: 2, tagged_seq: 0 });

        let mut bulk = BulkTagState {
            open: true,
            scope: BulkTagScope::AllVisible,
            regex_input: "^dsc_".to_string(),
            target: BulkTagTarget::Tag(1),
            skip_already_tagged: true,
            focus_requested: false,
        };
        let matched = collect_bulk_tag_matches(&bulk, &existing, &groups, 0, &[])
            .map_err(std::io::Error::other)?;
        assert_eq!(matched, vec![p3]);

        bulk.skip_already_tagged = false;
        bulk.scope = BulkTagScope::CurrentGroup;
        let matched_g0 = collect_bulk_tag_matches(&bulk, &existing, &groups, 0, &[])
            .map_err(std::io::Error::other)?;
        assert_eq!(matched_g0, vec![p1]);
        Ok(())
    }
}

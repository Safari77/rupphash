use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
};

use eframe::egui;

use crate::{FileMetadata, scanner};

/// Non-RAW camera companion formats that pair with RAW files sharing the same
/// directory and case-insensitive file stem.
const COMPANION_EXTS: &[&str] = &["jpg", "jpeg", "heic", "heif", "jxl"];

/// Check whether `path` has a companion image extension (JPEG, HEIC/HEIF, JXL).
#[must_use]
pub(super) fn is_companion_ext(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| COMPANION_EXTS.iter().any(|&ext| e.eq_ignore_ascii_case(ext)))
}

/// Companion sort priority so JPEG sorts ahead of HEIC/HEIF and JXL when cycling.
#[must_use]
fn companion_ext_priority(path: &Path) -> u8 {
    let Some(ext) = path.extension().and_then(|e| e.to_str()) else {
        return 99;
    };
    if ext.eq_ignore_ascii_case("jpg") || ext.eq_ignore_ascii_case("jpeg") {
        0
    } else if ext.eq_ignore_ascii_case("heic") || ext.eq_ignore_ascii_case("heif") {
        1
    } else if ext.eq_ignore_ascii_case("jxl") {
        2
    } else {
        3
    }
}

/// Single-letter code for a stack member's format (for compact sidebar badges).
#[must_use]
fn format_code(path: &Path) -> char {
    if scanner::is_raw_ext(path) {
        return 'R';
    }
    match path.extension().and_then(|e| e.to_str()).map(str::to_ascii_lowercase).as_deref() {
        Some("jpg" | "jpeg") => 'J',
        Some("heic" | "heif") => 'H',
        Some("jxl") => 'X',
        _ => 'C',
    }
}

/// Grouping key: same parent directory + case-insensitive file stem.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct StackKey {
    pub(super) parent: PathBuf,
    pub(super) stem_lower: String,
}

/// Compute the stacking key for a RAW or companion file.
/// Returns `None` for non-RAW, non-companion formats (e.g. PNG, WebP, GIF).
#[must_use]
pub(super) fn stack_key_for(path: &Path) -> Option<StackKey> {
    if !scanner::is_raw_ext(path) && !is_companion_ext(path) {
        return None;
    }
    let stem = path.file_stem()?.to_string_lossy();
    if stem.is_empty() {
        return None;
    }
    let parent = path.parent().unwrap_or_else(|| Path::new("")).to_path_buf();
    Some(StackKey { parent, stem_lower: stem.to_ascii_lowercase() })
}

/// A stacked RAW + companion group (always contains >= 1 RAW and >= 1 companion).
///
/// `members` is ordered with RAW files first so index `0` displays the RAW by default.
#[derive(Debug, Clone)]
pub(super) struct RawStack {
    pub(super) members: Vec<FileMetadata>,
    pub(super) active_idx: usize,
}

impl RawStack {
    /// Currently active (displayed) member in this stack.
    #[must_use]
    pub(super) fn active(&self) -> Option<&FileMetadata> {
        self.members.get(self.active_idx).or_else(|| self.members.first())
    }

    /// Cycle to the next member in the stack (e.g. RAW -> JPEG -> RAW).
    pub(super) fn cycle_next(&mut self) -> Option<&FileMetadata> {
        if self.members.is_empty() {
            return None;
        }
        self.active_idx =
            self.active_idx.saturating_add(1).checked_rem(self.members.len()).unwrap_or(0);
        self.active()
    }

    /// All file paths belonging to this stack.
    #[must_use]
    pub(super) fn all_paths(&self) -> Vec<PathBuf> {
        self.members.iter().map(|m| m.path.clone()).collect()
    }

    /// Fixed 4-character badge + color for the sidebar row.
    ///
    /// Examples: `"R+J "` when viewing RAW in a RAW+JPG pair, `"J+R "` when flipped
    /// to JPEG, `"R+H "` for RAW+HEIC, `"R+2 "` for 3-member stacks.
    #[must_use]
    pub(super) fn badge(&self) -> (String, egui::Color32) {
        let Some(active) = self.active() else {
            return ("    ".to_string(), egui::Color32::GRAY);
        };
        let active_is_raw = scanner::is_raw_ext(&active.path);
        let active_code = format_code(&active.path);
        let others = self.members.len().saturating_sub(1);

        let text = if others == 1 {
            let other_code = self
                .members
                .iter()
                .enumerate()
                .find(|(idx, _)| *idx != self.active_idx)
                .map_or('?', |(_, m)| format_code(&m.path));
            format!("{active_code}+{other_code} ")
        } else {
            format!("{active_code}+{others:<2}")
        };

        let color = if active_is_raw {
            egui::Color32::from_rgb(240, 185, 70) // Warm amber when viewing RAW
        } else {
            egui::Color32::from_rgb(100, 210, 255) // Cyan when flipped to companion
        };
        (text, color)
    }

    /// Human-readable list of extensions in this stack (e.g. `".CR3, .JPG"`).
    #[must_use]
    pub(super) fn extension_summary(&self) -> String {
        self.members
            .iter()
            .filter_map(|m| m.path.extension().map(|e| format!(".{}", e.to_string_lossy())))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// View-mode RAW + companion stacking state owned by `GuiApp`.
#[derive(Default)]
pub(super) struct StackState {
    pub(super) enabled: bool,
    /// Full unstacked file list (source of truth when `enabled` is true).
    pub(super) full_files: Vec<FileMetadata>,
    /// Multi-member RAW + companion stacks keyed by `(parent_dir, stem_lower)`.
    pub(super) stacks: HashMap<StackKey, RawStack>,
    /// Fast lookup from any member's path to its `StackKey`.
    pub(super) path_to_key: HashMap<PathBuf, StackKey>,
    /// Session-persisted active member path override per stack (set by `Shift+K`).
    pub(super) active_overrides: HashMap<StackKey, PathBuf>,
}

impl StackState {
    /// Look up the stack containing `path`, if stacking is enabled and `path` is stacked.
    #[must_use]
    pub(super) fn stack_for_path(&self, path: &Path) -> Option<&RawStack> {
        if !self.enabled {
            return None;
        }
        let key = self.path_to_key.get(path)?;
        self.stacks.get(key)
    }

    /// Mutable lookup for the stack containing `path`.
    pub(super) fn stack_for_path_mut(&mut self, path: &Path) -> Option<(&StackKey, &mut RawStack)> {
        if !self.enabled {
            return None;
        }
        let key = self.path_to_key.get(path)?;
        let stack = self.stacks.get_mut(key)?;
        Some((key, stack))
    }

    /// Rebuild the collapsed view list from `self.full_files`, updating `stacks` and `path_to_key`.
    #[must_use]
    pub(super) fn rebuild_from_full(&mut self) -> Vec<FileMetadata> {
        let (collapsed, stacks, path_to_key) =
            build_stacked_view(&self.full_files, &self.active_overrides);
        self.stacks = stacks;
        self.path_to_key = path_to_key;
        collapsed
    }

    /// Remove deleted or moved paths from `full_files` and clear stale overrides.
    pub(super) fn sync_removed_paths(&mut self, removed: &HashSet<PathBuf>) {
        if removed.is_empty() {
            return;
        }
        self.full_files.retain(|f| !removed.contains(&f.path));
        self.active_overrides.retain(|_, p| !removed.contains(p));
    }

    /// Update renamed paths `(old_path, new_path)` in `full_files` and `active_overrides`.
    pub(super) fn sync_renamed_paths(&mut self, renames: &[(PathBuf, PathBuf)]) {
        if renames.is_empty() {
            return;
        }
        let rename_map: HashMap<&Path, &Path> =
            renames.iter().map(|(o, n)| (o.as_path(), n.as_path())).collect();

        for file in &mut self.full_files {
            if let Some(&new_path) = rename_map.get(file.path.as_path()) {
                file.path = new_path.to_path_buf();
            }
        }

        // Re-key active_overrides if any overridden path was renamed.
        let old_overrides = std::mem::take(&mut self.active_overrides);
        for (old_key, old_path) in old_overrides {
            if let Some(&new_path) = rename_map.get(old_path.as_path()) {
                if let Some(new_key) = stack_key_for(new_path) {
                    self.active_overrides.insert(new_key, new_path.to_path_buf());
                }
            } else {
                self.active_overrides.insert(old_key, old_path);
            }
        }
    }

    /// Clear per-directory data (keeps `enabled` and `active_overrides`).
    pub(super) fn clear_files(&mut self) {
        self.full_files.clear();
        self.stacks.clear();
        self.path_to_key.clear();
    }
}

/// Collapse `full_files` into a stacked list preserving the original sort order.
///
/// Only groups with at least one RAW file (`scanner::is_raw_ext`) and at least one
/// companion (`is_companion_ext`) sharing the same directory and case-insensitive
/// stem are stacked. Every stack defaults to showing its RAW member (`active_idx = 0`),
/// unless `active_overrides` selects another member.
#[must_use]
pub(super) fn build_stacked_view(
    full_files: &[FileMetadata],
    active_overrides: &HashMap<StackKey, PathBuf>,
) -> (Vec<FileMetadata>, HashMap<StackKey, RawStack>, HashMap<PathBuf, StackKey>) {
    // 1. Bucket file indices by StackKey
    let mut buckets: HashMap<StackKey, Vec<usize>> = HashMap::new();
    for (idx, file) in full_files.iter().enumerate() {
        if let Some(key) = stack_key_for(&file.path) {
            buckets.entry(key).or_default().push(idx);
        }
    }

    // 2. Keep only buckets that have >= 1 RAW and >= 1 companion
    let mut stacks: HashMap<StackKey, RawStack> = HashMap::new();
    let mut path_to_key: HashMap<PathBuf, StackKey> = HashMap::new();

    for (key, indices) in buckets {
        if indices.len() < 2 {
            continue;
        }
        let mut raws: Vec<FileMetadata> = Vec::new();
        let mut companions: Vec<FileMetadata> = Vec::new();
        for idx in indices {
            if let Some(file) = full_files.get(idx) {
                if scanner::is_raw_ext(&file.path) {
                    raws.push(file.clone());
                } else if is_companion_ext(&file.path) {
                    companions.push(file.clone());
                }
            }
        }
        if raws.is_empty() || companions.is_empty() {
            continue;
        }

        // Order companions deterministically: JPG/JPEG -> HEIC/HEIF -> JXL -> name
        companions.sort_by(|a, b| {
            companion_ext_priority(&a.path)
                .cmp(&companion_ext_priority(&b.path))
                .then_with(|| a.path.cmp(&b.path))
        });

        let mut members = Vec::with_capacity(raws.len().saturating_add(companions.len()));
        members.extend(raws);
        members.extend(companions);

        let active_idx = active_overrides
            .get(&key)
            .and_then(|preferred| members.iter().position(|m| m.path == *preferred))
            .unwrap_or(0);

        for m in &members {
            path_to_key.insert(m.path.clone(), key.clone());
        }

        stacks.insert(key, RawStack { members, active_idx });
    }

    // 3. Emit collapsed list in original order, substituting each stack once at its first slot
    let mut collapsed = Vec::with_capacity(full_files.len());
    let mut emitted_keys: HashSet<StackKey> = HashSet::with_capacity(stacks.len());

    for file in full_files {
        if let Some(key) = path_to_key.get(&file.path) {
            if emitted_keys.insert(key.clone())
                && let Some(stack) = stacks.get(key)
                && let Some(active) = stack.active()
            {
                collapsed.push(active.clone());
            }
        } else {
            collapsed.push(file.clone());
        }
    }

    (collapsed, stacks, path_to_key)
}

/// Plan an atomic stem rename for all members of a stack, preserving each file's
/// original extension. Returns `(old_path, new_path)` pairs or a user-facing error.
pub(super) fn plan_stack_rename(
    stack: &RawStack,
    new_stem_input: &str,
) -> Result<Vec<(PathBuf, PathBuf)>, String> {
    let trimmed = new_stem_input.trim();
    if trimmed.is_empty() {
        return Err("New name cannot be empty.".to_string());
    }
    if trimmed.contains('/') || trimmed.contains('\\') || trimmed == "." || trimmed == ".." {
        return Err("New name cannot contain path separators.".to_string());
    }

    let source_set: HashSet<&Path> = stack.members.iter().map(|m| m.path.as_path()).collect();
    let mut planned = Vec::with_capacity(stack.members.len());
    let mut seen_dests: HashSet<PathBuf> = HashSet::with_capacity(stack.members.len());

    for member in &stack.members {
        let parent = member.path.parent().unwrap_or_else(|| Path::new("."));
        let new_file_name = match member.path.extension() {
            Some(ext) => format!("{trimmed}.{}", ext.to_string_lossy()),
            None => trimmed.to_string(),
        };
        let dest = parent.join(new_file_name);

        if !seen_dests.insert(dest.clone()) {
            return Err(format!("Duplicate destination path:\n{dest:?}"));
        }
        if dest != member.path && !source_set.contains(dest.as_path()) && dest.exists() {
            return Err(format!("Destination already exists:\n{dest:?}"));
        }
        planned.push((member.path.clone(), dest));
    }

    Ok(planned)
}

#[cfg(test)]
mod tests {
    use jiff::Timestamp;

    use super::*;

    fn make_file(path: &str, uid: u128) -> FileMetadata {
        FileMetadata {
            path: PathBuf::from(path),
            size: 1024,
            modified: Timestamp::UNIX_EPOCH,
            pdqhash: None,
            pdq_quality: None,
            resolution: Some((4000, 3000)),
            content_hash: [0u8; 32],
            pixel_hash: None,
            orientation: 1,
            gps_pos: None,
            unique_file_id: uid,
            exif_timestamp: None,
        }
    }

    #[test]
    fn test_pairs_raw_and_companions_prefers_raw_and_ignores_cross_dir() {
        let files = vec![
            make_file("/dir_a/IMG_0001.JPG", 1),
            make_file("/dir_a/IMG_0001.cr3", 2),
            make_file("/dir_a/IMG_0002.PNG", 3),
            make_file("/dir_a/IMG_0002.NEF", 4),
            make_file("/dir_b/IMG_0001.JPG", 5),
            make_file("/dir_a/IMG_0003.ARW", 6),
            make_file("/dir_a/IMG_0003.HEIC", 7),
            make_file("/dir_a/IMG_0003.JXL", 8),
        ];

        let (collapsed, stacks, path_to_key) = build_stacked_view(&files, &HashMap::new());

        // Expect:
        // - /dir_a/IMG_0001 stacked (prefers .cr3, emits at first slot)
        // - /dir_a/IMG_0002.PNG + .NEF NOT stacked (PNG is not a camera companion)
        // - /dir_b/IMG_0001.JPG NOT stacked with /dir_a
        // - /dir_a/IMG_0003 stacked (3 members: ARW + HEIC + JXL, prefers ARW)
        let paths: Vec<&str> = collapsed.iter().filter_map(|f| f.path.to_str()).collect();
        assert_eq!(
            paths,
            vec![
                "/dir_a/IMG_0001.cr3",
                "/dir_a/IMG_0002.PNG",
                "/dir_a/IMG_0002.NEF",
                "/dir_b/IMG_0001.JPG",
                "/dir_a/IMG_0003.ARW",
            ]
        );
        assert_eq!(stacks.len(), 2);

        let key1 = path_to_key.get(Path::new("/dir_a/IMG_0001.cr3"));
        assert!(key1.is_some());
        if let Some(k) = key1
            && let Some(s) = stacks.get(k)
        {
            assert_eq!(s.badge().0, "R+J ");
        }

        let key3 = path_to_key.get(Path::new("/dir_a/IMG_0003.ARW"));
        assert!(key3.is_some());
        if let Some(k) = key3
            && let Some(s) = stacks.get(k)
        {
            assert_eq!(s.members.len(), 3);
            assert_eq!(s.badge().0, "R+2 ");
        }
    }

    #[test]
    fn test_cycle_and_override_persistence() {
        let files = vec![make_file("/shoot/DSC0010.ARW", 1), make_file("/shoot/DSC0010.JPG", 2)];
        let mut state = StackState { enabled: true, full_files: files, ..StackState::default() };

        let initial = state.rebuild_from_full();
        assert_eq!(initial.first().and_then(|f| f.path.to_str()), Some("/shoot/DSC0010.ARW"));

        let key = state.path_to_key.get(Path::new("/shoot/DSC0010.ARW")).cloned();
        assert!(key.is_some());
        if let Some(k) = key
            && let Some(stack) = state.stacks.get_mut(&k)
        {
            let next_path = stack.cycle_next().map(|f| f.path.clone());
            assert_eq!(next_path.as_deref().and_then(Path::to_str), Some("/shoot/DSC0010.JPG"));
            assert_eq!(stack.badge().0, "J+R ");
            if let Some(p) = next_path {
                state.active_overrides.insert(k.clone(), p);
            }
        }

        // Rebuilding keeps the flipped JPEG active
        let rebuilt = state.rebuild_from_full();
        assert_eq!(rebuilt.first().and_then(|f| f.path.to_str()), Some("/shoot/DSC0010.JPG"));
    }

    #[test]
    fn test_plan_stack_rename_preserves_extensions_and_rejects_bad_names() {
        let stack = RawStack {
            members: vec![
                make_file("/tmp/nonexistent_dir_phdupes/IMG_10.CR3", 1),
                make_file("/tmp/nonexistent_dir_phdupes/IMG_10.JPG", 2),
            ],
            active_idx: 0,
        };

        assert!(plan_stack_rename(&stack, "").is_err());
        assert!(plan_stack_rename(&stack, "a/b").is_err());
        assert!(plan_stack_rename(&stack, "..").is_err());

        let plan = plan_stack_rename(&stack, "sunset_01");
        assert!(plan.is_ok());
        if let Ok(pairs) = plan {
            assert_eq!(
                pairs,
                vec![
                    (
                        PathBuf::from("/tmp/nonexistent_dir_phdupes/IMG_10.CR3"),
                        PathBuf::from("/tmp/nonexistent_dir_phdupes/sunset_01.CR3"),
                    ),
                    (
                        PathBuf::from("/tmp/nonexistent_dir_phdupes/IMG_10.JPG"),
                        PathBuf::from("/tmp/nonexistent_dir_phdupes/sunset_01.JPG"),
                    ),
                ]
            );
        }
    }

    #[test]
    fn test_removing_companion_dissolves_stack() {
        let files = vec![make_file("/a/shot.NEF", 1), make_file("/a/shot.JPG", 2)];
        let mut state = StackState { enabled: true, full_files: files, ..StackState::default() };
        let collapsed = state.rebuild_from_full();
        assert_eq!(collapsed.len(), 1);
        assert_eq!(state.stacks.len(), 1);

        let mut removed = HashSet::new();
        removed.insert(PathBuf::from("/a/shot.JPG"));
        state.sync_removed_paths(&removed);

        let after = state.rebuild_from_full();
        assert_eq!(after.len(), 1);
        assert!(state.stacks.is_empty());
        assert_eq!(after.first().and_then(|f| f.path.to_str()), Some("/a/shot.NEF"));
    }
}

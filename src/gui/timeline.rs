use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::{Path, PathBuf},
};

use eframe::egui;
use jiff::{Timestamp, tz::TimeZone};

use crate::{FileMetadata, position};

/// Distance threshold (meters) used to split GPS location clusters during `Tab` section jumps.
const LOCATION_CLUSTER_GAP_METERS: f64 = 10_000.0;

/// Maximum bucket count before stepping up to a coarser calendar granularity.
const MAX_TIMELINE_BUCKETS: usize = 180;

/// Returns `true` when `sort_order` orders files chronologically (ascending or descending).
#[must_use]
pub(super) fn is_date_sort(sort_order: &str) -> bool {
    matches!(sort_order, "exif-date" | "exif-date-desc" | "date" | "date-desc")
}

/// Extract the effective Unix timestamp (seconds) for a file under a given sort order.
///
/// For `exif-date` / `exif-date-desc`, returns `file.exif_timestamp` (`None` if undated,
/// matching `scanner::sort_files` which groups undated files at the end).
/// For all other sorts, prefers `exif_timestamp` and falls back to `file.modified`.
#[must_use]
fn effective_timestamp_sec(file: &FileMetadata, sort_order: &str) -> Option<i64> {
    match sort_order {
        "exif-date" | "exif-date-desc" => file.exif_timestamp,
        "date" | "date-desc" => Some(file.modified.as_second()),
        _ => file.exif_timestamp.or_else(|| Some(file.modified.as_second())),
    }
}

/// Calendar bucket granularity chosen automatically from the archive's time span.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum TimelineGranularity {
    Hour,
    #[default]
    Day,
    Month,
    Year,
}

impl TimelineGranularity {
    #[must_use]
    fn key_and_labels(self, ts_sec: i64) -> Option<(i64, String, String)> {
        let zdt = Timestamp::from_second(ts_sec).ok()?.to_zoned_datetime(TimeZone::UTC);
        let y = zdt.year();
        let m = zdt.month();
        let d = zdt.day();
        let h = zdt.hour();
        let (key, label, short) = match self {
            Self::Year => (i64::from(y), format!("{y:04}"), format!("{y:04}")),
            Self::Month => (
                i64::from(y) * 100 + i64::from(m),
                format!("{y:04}-{m:02}"),
                if m == 1 { format!("{y:04}") } else { format!("{y:04}-{m:02}") },
            ),
            Self::Day => (
                i64::from(y) * 10_000 + i64::from(m) * 100 + i64::from(d),
                format!("{y:04}-{m:02}-{d:02}"),
                format!("{y:04}-{m:02}-{d:02}"),
            ),
            Self::Hour => (
                i64::from(y) * 1_000_000
                    + i64::from(m) * 10_000
                    + i64::from(d) * 100
                    + i64::from(h),
                format!("{y:04}-{m:02}-{d:02} {h:02}:00"),
                format!("{h:02}:00"),
            ),
        };
        Some((key, label, short))
    }
}

/// One contiguous or chronological bucket rendered in the Timeline / Date Scrubber.
#[derive(Debug, Clone)]
pub(super) struct TimelineBucket {
    pub(super) label: String,
    pub(super) short_tick: String,
    /// First file index in `groups[0]` belonging to this bucket.
    pub(super) start_idx: usize,
    /// Exclusive end index in `groups[0]` (meaningful when `is_date_sorted` is true).
    pub(super) end_idx: usize,
    pub(super) count: usize,
    pub(super) is_undated: bool,
    /// Calendar key (used to highlight the active bucket when not sorted by date).
    pub(super) calendar_key: Option<i64>,
}

/// Cached Timeline / Date Scrubber state owned by `GuiApp`.
#[derive(Default)]
pub(super) struct TimelineState {
    /// `None` = auto (visible in `--view-flatten` on date sorts); `Some(b)` = user toggle (`6`).
    pub(super) user_override: Option<bool>,
    pub(super) buckets: Vec<TimelineBucket>,
    pub(super) max_bucket_count: usize,
    pub(super) total_files: usize,
    pub(super) is_date_sorted: bool,
    pub(super) granularity: TimelineGranularity,
    pub(super) dirty: bool,
    last_sort_order: String,
    last_file_count: usize,
}

impl TimelineState {
    /// Whether the timeline bar should be rendered this frame.
    #[must_use]
    pub(super) fn is_visible(
        &self,
        view_mode: bool,
        view_mode_flatten: bool,
        is_fullscreen: bool,
        is_loading: bool,
        sort_order: &str,
        file_count: usize,
    ) -> bool {
        if !view_mode || is_fullscreen || is_loading || file_count < 2 {
            return false;
        }
        match self.user_override {
            Some(v) => v,
            None => view_mode_flatten && is_date_sort(sort_order),
        }
    }

    /// Toggle visibility explicitly (`6` key), returning the new effective visibility.
    pub(super) fn toggle(&mut self, currently_visible: bool) -> bool {
        let next = !currently_visible;
        self.user_override = Some(next);
        if next {
            self.dirty = true;
        }
        next
    }

    /// Mark cached buckets stale so they rebuild on the next visible frame.
    pub(super) fn mark_dirty(&mut self) {
        self.dirty = true;
    }

    /// Rebuild timeline buckets if stale, sort order changed, or file count changed.
    pub(super) fn ensure_built(&mut self, files: &[FileMetadata], sort_order: &str) {
        if !self.dirty && self.last_file_count == files.len() && self.last_sort_order == sort_order
        {
            return;
        }

        self.last_file_count = files.len();
        self.last_sort_order = sort_order.to_string();
        self.dirty = false;
        self.total_files = files.len();
        self.is_date_sorted = is_date_sort(sort_order);

        let (granularity, buckets) = build_timeline_buckets(files, sort_order);
        self.granularity = granularity;
        self.max_bucket_count = buckets.iter().map(|b| b.count).max().unwrap_or(1).max(1);
        self.buckets = buckets;
    }

    /// Resolve which bucket index the currently selected file falls into.
    #[must_use]
    pub(super) fn active_bucket_index(
        &self,
        files: &[FileMetadata],
        current_idx: usize,
        sort_order: &str,
    ) -> Option<usize> {
        if self.buckets.is_empty() {
            return None;
        }
        if self.is_date_sorted {
            let pos =
                self.buckets.partition_point(|b| b.start_idx <= current_idx).saturating_sub(1);
            return self.buckets.get(pos).map(|_| pos);
        }
        let file = files.get(current_idx)?;
        let ts = effective_timestamp_sec(file, sort_order);
        let key = ts.and_then(|s| self.granularity.key_and_labels(s).map(|(k, _, _)| k));
        self.buckets.iter().position(|b| b.calendar_key == key)
    }
}

/// Choose the finest granularity (`Hour`, `Day`, `Month`, `Year`) that keeps the number of
/// distinct calendar buckets within `MAX_TIMELINE_BUCKETS`.
#[must_use]
fn choose_granularity(timestamps: &[i64]) -> TimelineGranularity {
    for cand in [
        TimelineGranularity::Hour,
        TimelineGranularity::Day,
        TimelineGranularity::Month,
        TimelineGranularity::Year,
    ] {
        let mut distinct = HashSet::new();
        let mut exceeded = false;
        for &ts in timestamps {
            if let Some((key, _, _)) = cand.key_and_labels(ts) {
                distinct.insert(key);
                if distinct.len() > MAX_TIMELINE_BUCKETS {
                    exceeded = true;
                    break;
                }
            }
        }
        if !exceeded {
            return cand;
        }
    }
    TimelineGranularity::Year
}

/// Build adaptive timeline buckets for `files` under `sort_order`.
///
/// - When `sort_order` is chronological (`exif-date`, `exif-date-desc`, `date`, `date-desc`),
///   contiguous runs of the same bucket are grouped in list order (ascending or descending,
///   with an optional `"No EXIF"` tail bucket) so scrubbing maps 1:1 to `files`.
/// - When `sort_order` is non-chronological, files are bucketed chronologically so clicking
///   a date bucket still jumps straight to the first file from that period.
#[must_use]
pub(super) fn build_timeline_buckets(
    files: &[FileMetadata],
    sort_order: &str,
) -> (TimelineGranularity, Vec<TimelineBucket>) {
    if files.is_empty() {
        return (TimelineGranularity::Day, Vec::new());
    }

    let dated_timestamps: Vec<i64> =
        files.iter().filter_map(|f| effective_timestamp_sec(f, sort_order)).collect();

    if dated_timestamps.is_empty() {
        return (
            TimelineGranularity::Day,
            vec![TimelineBucket {
                label: "No EXIF".to_string(),
                short_tick: "No EXIF".to_string(),
                start_idx: 0,
                end_idx: files.len(),
                count: files.len(),
                is_undated: true,
                calendar_key: None,
            }],
        );
    }

    let granularity = choose_granularity(&dated_timestamps);

    if is_date_sort(sort_order) {
        let mut buckets: Vec<TimelineBucket> = Vec::new();
        for (idx, file) in files.iter().enumerate() {
            let info = effective_timestamp_sec(file, sort_order)
                .and_then(|ts| granularity.key_and_labels(ts));
            let (cal_key, label, short_tick, is_undated) = match info {
                Some((k, lbl, tick)) => (Some(k), lbl, tick, false),
                None => (None, "No EXIF".to_string(), "No EXIF".to_string(), true),
            };

            if let Some(last) = buckets.last_mut()
                && last.calendar_key == cal_key
                && last.is_undated == is_undated
            {
                last.end_idx = idx.saturating_add(1);
                last.count = last.count.saturating_add(1);
            } else {
                buckets.push(TimelineBucket {
                    label,
                    short_tick,
                    start_idx: idx,
                    end_idx: idx.saturating_add(1),
                    count: 1,
                    is_undated,
                    calendar_key: cal_key,
                });
            }
        }
        (granularity, buckets)
    } else {
        // Chronological buckets for non-date sort orders
        let mut by_key: BTreeMap<i64, (String, String, usize, usize)> = BTreeMap::new();
        let mut undated: Option<(usize, usize)> = None;

        for (idx, file) in files.iter().enumerate() {
            if let Some((key, label, tick)) = effective_timestamp_sec(file, sort_order)
                .and_then(|ts| granularity.key_and_labels(ts))
            {
                by_key
                    .entry(key)
                    .and_modify(|e| e.3 = e.3.saturating_add(1))
                    .or_insert((label, tick, idx, 1));
            } else {
                match undated {
                    Some((_, ref mut count)) => *count = count.saturating_add(1),
                    None => undated = Some((idx, 1)),
                }
            }
        }

        let mut buckets: Vec<TimelineBucket> = by_key
            .into_iter()
            .map(|(key, (label, short_tick, first_idx, count))| TimelineBucket {
                label,
                short_tick,
                start_idx: first_idx,
                end_idx: first_idx.saturating_add(1),
                count,
                is_undated: false,
                calendar_key: Some(key),
            })
            .collect();

        if let Some((first_idx, count)) = undated {
            buckets.push(TimelineBucket {
                label: "No EXIF".to_string(),
                short_tick: "No EXIF".to_string(),
                start_idx: first_idx,
                end_idx: first_idx.saturating_add(1),
                count,
                is_undated: true,
                calendar_key: None,
            });
        }

        (granularity, buckets)
    }
}

/// Render the slim horizontal Timeline / Date Scrubber panel docked above the status bar.
///
/// Returns `Some(target_file_idx)` when the user clicks or drags to scrub to a photo.
pub(super) fn render_timeline_scrubber(
    ui: &mut egui::Ui,
    timeline: &mut TimelineState,
    files: &[FileMetadata],
    current_idx: usize,
    sort_order: &str,
) -> Option<usize> {
    timeline.ensure_built(files, sort_order);
    if timeline.buckets.is_empty() || files.is_empty() {
        return None;
    }

    let active_bucket = timeline.active_bucket_index(files, current_idx, sort_order);
    let active_label = active_bucket
        .and_then(|bi| timeline.buckets.get(bi))
        .map(|b| b.label.as_str())
        .unwrap_or("—");

    let mut jump_target: Option<usize> = None;

    egui::Panel::bottom("phdupes_timeline_scrubber")
        .exact_size(40.0)
        .frame(
            egui::Frame::new()
                .fill(egui::Color32::from_rgb(18, 22, 28))
                .stroke(egui::Stroke::new(1.0, egui::Color32::from_gray(50)))
                .inner_margin(egui::Margin::symmetric(8, 4)),
        )
        .show(ui, |ui| {
            ui.horizontal_centered(|ui| {
                // Left current-date pill
                ui.vertical(|ui| {
                    ui.set_width(116.0);
                    ui.spacing_mut().item_spacing.y = 0.0;
                    ui.label(
                        egui::RichText::new(active_label)
                            .size(11.0)
                            .strong()
                            .family(egui::FontFamily::Monospace)
                            .color(egui::Color32::from_rgb(120, 215, 255)),
                    );
                    let kind = if timeline.is_date_sorted { "Timeline" } else { "Dates" };
                    ui.label(
                        egui::RichText::new(format!("{kind} [7] · [Tab]"))
                            .size(9.0)
                            .color(egui::Color32::GRAY),
                    );
                });

                // Interactive density bar track
                let avail = ui.available_size();
                let track_w = avail.x.max(40.0);
                let track_h = 30.0;
                let (track_rect, response) = ui.allocate_exact_size(
                    egui::vec2(track_w, track_h),
                    egui::Sense::click_and_drag(),
                );

                let painter = ui.painter();
                painter.rect_filled(track_rect, 3.0, egui::Color32::from_rgb(26, 31, 38));

                let bars_top = track_rect.min.y + 2.0;
                let bars_bottom = track_rect.max.y - 12.0;
                let bars_max_h = (bars_bottom - bars_top).max(4.0);
                let total_f = timeline.total_files.max(1) as f32;
                let log_max = (1.0 + timeline.max_bucket_count as f32).ln().max(1e-3);

                // Compute horizontal [x0, x1] span for each bucket (index-proportional)
                let mut spans: Vec<(f32, f32)> = Vec::with_capacity(timeline.buckets.len());
                let mut cursor_x = track_rect.min.x;
                for (bi, bucket) in timeline.buckets.iter().enumerate() {
                    let frac = bucket.count as f32 / total_f;
                    let x0 = cursor_x;
                    let x1 = if bi + 1 == timeline.buckets.len() {
                        track_rect.max.x
                    } else {
                        (cursor_x + track_rect.width() * frac).min(track_rect.max.x)
                    };
                    spans.push((x0, x1));
                    cursor_x = x1;
                }

                // Draw density bars + non-overlapping tick labels
                let mut last_label_right = track_rect.min.x - 100.0;
                let tick_font = egui::FontId::monospace(9.0);

                for (bi, (bucket, &(x0, x1))) in
                    timeline.buckets.iter().zip(spans.iter()).enumerate()
                {
                    let is_active = active_bucket == Some(bi);
                    let w = (x1 - x0).max(1.0);
                    let norm_h = ((1.0 + bucket.count as f32).ln() / log_max).clamp(0.15, 1.0);
                    let bar_h = norm_h * bars_max_h;

                    let bar_col = if is_active {
                        egui::Color32::from_rgb(100, 215, 255)
                    } else if bucket.is_undated {
                        egui::Color32::from_rgb(130, 115, 85)
                    } else {
                        egui::Color32::from_rgb(65, 130, 185)
                    };

                    let gap = if w > 3.0 { 0.5 } else { 0.0 };
                    let bar_rect = egui::Rect::from_min_max(
                        egui::pos2(x0 + gap, bars_bottom - bar_h),
                        egui::pos2((x1 - gap).max(x0 + 1.0), bars_bottom),
                    );
                    painter.rect_filled(bar_rect, 1.0, bar_col);

                    // Draw subtle bucket separator
                    if bi > 0 && w >= 4.0 {
                        painter.line_segment(
                            [egui::pos2(x0, bars_top), egui::pos2(x0, bars_bottom)],
                            egui::Stroke::new(
                                0.5,
                                egui::Color32::from_rgba_unmultiplied(0, 0, 0, 90),
                            ),
                        );
                    }

                    // Draw tick label along the bottom strip if enough room since previous tick
                    if x0 >= last_label_right + 8.0 && x0 + 28.0 <= track_rect.max.x {
                        let galley = painter.layout_no_wrap(
                            bucket.short_tick.clone(),
                            tick_font.clone(),
                            egui::Color32::from_gray(165),
                        );
                        let label_w = galley.rect.width();
                        if x0 + label_w <= track_rect.max.x {
                            painter.galley(
                                egui::pos2(x0 + 1.0, bars_bottom + 1.0),
                                galley,
                                egui::Color32::from_gray(165),
                            );
                            last_label_right = x0 + label_w;
                        }
                    }
                }

                // Draw current playhead marker
                let playhead_x = if timeline.is_date_sorted {
                    let denom = timeline.total_files.saturating_sub(1).max(1) as f32;
                    let frac = (current_idx as f32 / denom).clamp(0.0, 1.0);
                    track_rect.min.x + frac * track_rect.width()
                } else if let Some(bi) = active_bucket
                    && let Some(&(x0, x1)) = spans.get(bi)
                {
                    (x0 + x1) * 0.5
                } else {
                    track_rect.min.x
                };

                painter.line_segment(
                    [egui::pos2(playhead_x, track_rect.min.y), egui::pos2(playhead_x, bars_bottom)],
                    egui::Stroke::new(2.0, egui::Color32::WHITE),
                );

                // Hover tooltip & click/drag scrubbing
                let hover_pos = response.hover_pos().or_else(|| {
                    if response.dragged() { response.interact_pointer_pos() } else { None }
                });

                if let Some(pos) = hover_pos {
                    let rel =
                        ((pos.x - track_rect.min.x) / track_rect.width().max(1.0)).clamp(0.0, 1.0);
                    let hovered_bucket = spans
                        .iter()
                        .position(|&(x0, x1)| pos.x >= x0 && pos.x <= x1)
                        .or_else(|| {
                            if pos.x < track_rect.min.x {
                                Some(0)
                            } else {
                                spans.len().checked_sub(1)
                            }
                        });

                    if let Some(bi) = hovered_bucket
                        && let Some(bucket) = timeline.buckets.get(bi)
                    {
                        let photo_word = if bucket.count == 1 { "photo" } else { "photos" };
                        let tip = format!("{} · {} {photo_word}", bucket.label, bucket.count);
                        egui::Area::new(egui::Id::unique("phdupes_timeline_tooltip"))
                            .fixed_pos(egui::pos2(
                                (pos.x - 60.0).clamp(
                                    track_rect.min.x,
                                    (track_rect.max.x - 130.0).max(track_rect.min.x),
                                ),
                                track_rect.min.y - 24.0,
                            ))
                            .order(egui::Order::Tooltip)
                            .interactable(false)
                            .show(ui.ctx(), |ui| {
                                egui::Frame::new()
                                    .fill(egui::Color32::from_rgba_unmultiplied(16, 20, 26, 235))
                                    .stroke(egui::Stroke::new(1.0, egui::Color32::from_gray(100)))
                                    .corner_radius(4.0)
                                    .inner_margin(egui::Margin::symmetric(6, 2))
                                    .show(ui, |ui| {
                                        ui.label(
                                            egui::RichText::new(tip)
                                                .size(10.5)
                                                .family(egui::FontFamily::Monospace)
                                                .color(egui::Color32::WHITE),
                                        );
                                    });
                            });

                        if response.clicked() || response.dragged() {
                            let target = if timeline.is_date_sorted {
                                let max_idx = files.len().saturating_sub(1);
                                ((rel * max_idx as f32).round() as usize).min(max_idx)
                            } else {
                                bucket.start_idx.min(files.len().saturating_sub(1))
                            };
                            jump_target = Some(target);
                        }
                    }
                }
            });
        });

    jump_target
}

// ---------------------------------------------------------------------------
// Smart Section Jumping (`Tab` / `Shift+Tab`)
// ---------------------------------------------------------------------------

/// Context used to compute section boundaries for `Tab` / `Shift+Tab` in view mode.
pub(super) struct SectionJumpContext<'a> {
    pub(super) sort_order: &'a str,
    pub(super) similar_distances: Option<&'a HashMap<PathBuf, u32>>,
    pub(super) similar_anchor: Option<&'a Path>,
}

/// Destination of a smart section jump.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SectionJumpTarget {
    pub(super) index: usize,
    pub(super) label: String,
    pub(super) section_num: usize,
    pub(super) total_sections: usize,
}

#[must_use]
fn short_dir_label(path: &Path) -> String {
    let Some(parent) = path.parent() else {
        return "/".to_string();
    };
    let mut comps: Vec<String> = parent
        .components()
        .rev()
        .take(2)
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect();
    comps.reverse();
    if comps.is_empty() { "/".to_string() } else { comps.join("/") }
}

#[must_use]
fn first_char_section(path: &Path) -> String {
    let Some(ch) = path.file_name().and_then(|n| n.to_str()).and_then(|s| s.chars().next()) else {
        return "*".to_string();
    };
    if ch.is_ascii_alphabetic() {
        ch.to_ascii_uppercase().to_string()
    } else if ch.is_ascii_digit() {
        "0-9".to_string()
    } else {
        "#".to_string()
    }
}

#[must_use]
fn size_tier_label(bytes: u64) -> &'static str {
    const MIB: u64 = 1_048_576;
    if bytes < MIB {
        "< 1 MiB"
    } else if bytes < 5 * MIB {
        "1–5 MiB"
    } else if bytes < 20 * MIB {
        "5–20 MiB"
    } else if bytes < 50 * MIB {
        "20–50 MiB"
    } else {
        "> 50 MiB"
    }
}

#[must_use]
fn resolution_tier_label(res: Option<(u32, u32)>) -> &'static str {
    let Some((w, h)) = res else {
        return "Unknown res";
    };
    let px = u64::from(w).saturating_mul(u64::from(h));
    if px < 2_000_000 {
        "< 2 MP"
    } else if px < 8_000_000 {
        "2–8 MP"
    } else if px < 20_000_000 {
        "8–20 MP"
    } else if px < 50_000_000 {
        "20–50 MP"
    } else {
        "> 50 MP"
    }
}

#[must_use]
fn similar_band_label(
    path: &Path,
    anchor: Option<&Path>,
    distances: &HashMap<PathBuf, u32>,
) -> &'static str {
    if anchor.is_some_and(|a| a == path) {
        return "Anchor (REF)";
    }
    match distances.get(path).copied() {
        Some(0) => "Exact (d=0)",
        Some(1..=15) => "Close (d=1-15)",
        Some(16..=40) => "Similar (d=16-40)",
        Some(_) => "Loose (d=41+)",
        None => "Other",
    }
}

/// Build the list of `(start_index, section_label)` runs for `files` under `ctx`.
#[must_use]
pub(super) fn compute_section_starts(
    files: &[FileMetadata],
    ctx: &SectionJumpContext<'_>,
) -> Vec<(usize, String)> {
    if files.is_empty() {
        return Vec::new();
    }

    // 1. Find Similar mode: group by Hamming distance band
    if let Some(distances) = ctx.similar_distances {
        let mut starts: Vec<(usize, String)> = Vec::new();
        for (idx, file) in files.iter().enumerate() {
            let lbl = similar_band_label(&file.path, ctx.similar_anchor, distances);
            if starts.last().is_none_or(|(_, prev)| prev != lbl) {
                starts.push((idx, lbl.to_string()));
            }
        }
        return starts;
    }

    match ctx.sort_order {
        // 2. Date / EXIF Date sorts: calendar day, falling back to hour if all dated photos share 1 day
        "exif-date" | "exif-date-desc" | "date" | "date-desc" => {
            let mut distinct_days = HashSet::new();
            for file in files {
                if let Some(ts) = effective_timestamp_sec(file, ctx.sort_order)
                    && let Some((day_key, _, _)) = TimelineGranularity::Day.key_and_labels(ts)
                {
                    distinct_days.insert(day_key);
                    if distinct_days.len() > 1 {
                        break;
                    }
                }
            }
            let gran = if distinct_days.len() <= 1 {
                TimelineGranularity::Hour
            } else {
                TimelineGranularity::Day
            };

            let mut starts: Vec<(usize, String)> = Vec::new();
            for (idx, file) in files.iter().enumerate() {
                let lbl = effective_timestamp_sec(file, ctx.sort_order)
                    .and_then(|ts| gran.key_and_labels(ts).map(|(_, l, _)| l))
                    .unwrap_or_else(|| "No EXIF".to_string());
                if starts.last().is_none_or(|(_, prev)| prev != &lbl) {
                    starts.push((idx, lbl));
                }
            }
            starts
        },

        // 3. Location sort: split whenever consecutive GPS coordinates jump > 10 km, or GPS <-> No GPS
        "location" => {
            let mut starts: Vec<(usize, String)> = Vec::new();
            let mut prev_gps: Option<(f64, f64)> = None;
            let mut in_no_gps = false;
            let mut cluster_num = 0usize;

            for (idx, file) in files.iter().enumerate() {
                match file.gps_pos {
                    Some(pt) => {
                        let cur = (pt.y(), pt.x());
                        let new_cluster = match prev_gps {
                            None => true,
                            Some(prev) => {
                                let (dist_m, _) = position::distance_and_bearing(prev, cur);
                                dist_m > LOCATION_CLUSTER_GAP_METERS
                            },
                        };
                        if new_cluster || in_no_gps {
                            cluster_num = cluster_num.saturating_add(1);
                            starts.push((
                                idx,
                                format!("Location #{cluster_num} ({:.2}°, {:.2}°)", cur.0, cur.1),
                            ));
                        }
                        prev_gps = Some(cur);
                        in_no_gps = false;
                    },
                    None => {
                        if !in_no_gps {
                            starts.push((idx, "No GPS".to_string()));
                            in_no_gps = true;
                        }
                        prev_gps = None;
                    },
                }
            }
            starts
        },

        // 4. Size sort: file size tiers
        "size" | "size-desc" => {
            let mut starts: Vec<(usize, String)> = Vec::new();
            for (idx, file) in files.iter().enumerate() {
                let lbl = size_tier_label(file.size);
                if starts.last().is_none_or(|(_, prev)| prev != lbl) {
                    starts.push((idx, lbl.to_string()));
                }
            }
            starts
        },

        // 5. Resolution sort: megapixel tiers
        "resolution" | "resolution-desc" => {
            let mut starts: Vec<(usize, String)> = Vec::new();
            for (idx, file) in files.iter().enumerate() {
                let lbl = resolution_tier_label(file.resolution);
                if starts.last().is_none_or(|(_, prev)| prev != lbl) {
                    starts.push((idx, lbl.to_string()));
                }
            }
            starts
        },

        // 6. Random sort: jump in ~10% chunks (min 10 items)
        "random" => {
            let step = (files.len() / 10).max(10);
            let mut starts = Vec::new();
            let mut idx = 0usize;
            let mut chunk = 1usize;
            while idx < files.len() {
                starts.push((idx, format!("Jump #{chunk}")));
                idx = idx.saturating_add(step);
                chunk = chunk.saturating_add(1);
            }
            starts
        },

        // 7. Name / Natural Name (and fallback): parent directory if multiple dirs exist,
        //    otherwise starting character (A..Z / 0-9 / #).
        _ => {
            let first_parent = files.first().and_then(|f| f.path.parent());
            let multi_dir = files.iter().any(|f| f.path.parent() != first_parent);

            let mut starts: Vec<(usize, String)> = Vec::new();
            let mut prev_dir: Option<&Path> = None;

            for (idx, file) in files.iter().enumerate() {
                if multi_dir {
                    let cur_dir = file.path.parent();
                    if idx == 0 || cur_dir != prev_dir {
                        starts.push((idx, format!("Folder: {}", short_dir_label(&file.path))));
                        prev_dir = cur_dir;
                    }
                } else {
                    let lbl = format!("Name: {}", first_char_section(&file.path));
                    if starts.last().is_none_or(|(_, prev)| prev != &lbl) {
                        starts.push((idx, lbl));
                    }
                }
            }
            starts
        },
    }
}

/// Find the target index and label for a `Tab` (`forward = true`) or `Shift+Tab`
/// (`forward = false`) smart section jump, wrapping cleanly at the ends.
#[must_use]
pub(super) fn find_section_jump(
    files: &[FileMetadata],
    current_idx: usize,
    forward: bool,
    ctx: &SectionJumpContext<'_>,
) -> Option<SectionJumpTarget> {
    let starts = compute_section_starts(files, ctx);
    if starts.len() <= 1 {
        return None;
    }

    let cur_sec = starts.partition_point(|(start, _)| *start <= current_idx).saturating_sub(1);

    let next_sec = if forward {
        cur_sec.saturating_add(1).checked_rem(starts.len()).unwrap_or(0)
    } else {
        cur_sec.checked_sub(1).unwrap_or_else(|| starts.len().saturating_sub(1))
    };

    let (index, label) = starts.get(next_sec)?.clone();
    Some(SectionJumpTarget {
        index,
        label,
        section_num: next_sec.saturating_add(1),
        total_sections: starts.len(),
    })
}

#[cfg(test)]
mod tests {
    use geo::Point;

    use super::*;

    fn make_file(
        path: &str,
        uid: u128,
        size: u64,
        res: Option<(u32, u32)>,
        exif_ts: Option<i64>,
        gps: Option<(f64, f64)>,
    ) -> FileMetadata {
        FileMetadata {
            path: PathBuf::from(path),
            size,
            modified: Timestamp::from_second(exif_ts.unwrap_or(1_700_000_000))
                .unwrap_or(Timestamp::UNIX_EPOCH),
            pdqhash: None,
            pdq_quality: None,
            resolution: res,
            content_hash: [0u8; 32],
            pixel_hash: None,
            orientation: 1,
            gps_pos: gps.map(|(lat, lon)| Point::new(lon, lat)),
            unique_file_id: uid,
            exif_timestamp: exif_ts,
        }
    }

    #[test]
    fn test_section_jump_date_day_and_single_day_hour_fallback() {
        // Two days + undated tail
        let day1 = 1_700_000_000i64; // 2023-11-14
        let day2 = day1 + 86_400; // 2023-11-15
        let files = vec![
            make_file("/a.jpg", 1, 100, None, Some(day1), None),
            make_file("/b.jpg", 2, 100, None, Some(day1 + 60), None),
            make_file("/c.jpg", 3, 100, None, Some(day2), None),
            make_file("/d.jpg", 4, 100, None, None, None),
        ];
        let ctx = SectionJumpContext {
            sort_order: "exif-date",
            similar_distances: None,
            similar_anchor: None,
        };

        let j1 = find_section_jump(&files, 0, true, &ctx);
        assert_eq!(j1.as_ref().map(|t| t.index), Some(2));
        assert_eq!(j1.as_ref().map(|t| t.label.as_str()), Some("2023-11-15"));

        let j2 = find_section_jump(&files, 2, true, &ctx);
        assert_eq!(j2.as_ref().map(|t| t.index), Some(3));
        assert_eq!(j2.as_ref().map(|t| t.label.as_str()), Some("No EXIF"));

        // Wrap around forward -> 0, backward from 0 -> 3
        let j_wrap_fwd = find_section_jump(&files, 3, true, &ctx);
        assert_eq!(j_wrap_fwd.as_ref().map(|t| t.index), Some(0));
        let j_wrap_back = find_section_jump(&files, 0, false, &ctx);
        assert_eq!(j_wrap_back.as_ref().map(|t| t.index), Some(3));

        // Single day with 2 hours falls back to Hour granularity
        let same_day = vec![
            make_file("/h1.jpg", 1, 100, None, Some(day1), None),
            make_file("/h2.jpg", 2, 100, None, Some(day1 + 7200), None),
        ];
        let j_hour = find_section_jump(&same_day, 0, true, &ctx);
        assert_eq!(j_hour.as_ref().map(|t| t.index), Some(1));
    }

    #[test]
    fn test_section_jump_name_multi_dir_and_single_dir_letters() {
        let multi_dir = vec![
            make_file("/trip/day1/a.jpg", 1, 100, None, None, None),
            make_file("/trip/day1/b.jpg", 2, 100, None, None, None),
            make_file("/trip/day2/c.jpg", 3, 100, None, None, None),
        ];
        let ctx = SectionJumpContext {
            sort_order: "name",
            similar_distances: None,
            similar_anchor: None,
        };
        let jump = find_section_jump(&multi_dir, 0, true, &ctx);
        assert_eq!(jump.as_ref().map(|t| t.index), Some(2));
        assert!(jump.as_ref().is_some_and(|t| t.label.contains("day2")));

        let single_dir = vec![
            make_file("/dir/apple.jpg", 1, 100, None, None, None),
            make_file("/dir/apricot.jpg", 2, 100, None, None, None),
            make_file("/dir/banana.jpg", 3, 100, None, None, None),
        ];
        let jump_single = find_section_jump(&single_dir, 0, true, &ctx);
        assert_eq!(jump_single.as_ref().map(|t| t.index), Some(2));
        assert_eq!(jump_single.as_ref().map(|t| t.label.as_str()), Some("Name: B"));
    }

    #[test]
    fn test_section_jump_location_10km_cluster_and_no_gps() {
        let files = vec![
            // Two shots 500m apart in Helsinki
            make_file("/h1.jpg", 1, 100, None, None, Some((60.1699, 24.9384))),
            make_file("/h2.jpg", 2, 100, None, None, Some((60.1720, 24.9400))),
            // Jump to Tampere (~160 km away)
            make_file("/t1.jpg", 3, 100, None, None, Some((61.4978, 23.7610))),
            // Undated/No GPS tail
            make_file("/n1.jpg", 4, 100, None, None, None),
        ];
        let ctx = SectionJumpContext {
            sort_order: "location",
            similar_distances: None,
            similar_anchor: None,
        };
        let j1 = find_section_jump(&files, 0, true, &ctx);
        assert_eq!(j1.as_ref().map(|t| t.index), Some(2));
        let j2 = find_section_jump(&files, 2, true, &ctx);
        assert_eq!(j2.as_ref().map(|t| t.index), Some(3));
        assert_eq!(j2.as_ref().map(|t| t.label.as_str()), Some("No GPS"));
    }

    #[test]
    fn test_section_jump_size_resolution_and_similar_bands() {
        let files = vec![
            make_file("/s1.jpg", 1, 500_000, Some((1000, 1000)), None, None),
            make_file("/s2.jpg", 2, 2_000_000, Some((4000, 3000)), None, None),
            make_file("/s3.jpg", 3, 30_000_000, Some((8000, 6000)), None, None),
        ];
        let size_ctx = SectionJumpContext {
            sort_order: "size",
            similar_distances: None,
            similar_anchor: None,
        };
        assert_eq!(find_section_jump(&files, 0, true, &size_ctx).map(|t| t.index), Some(1));

        let res_ctx = SectionJumpContext {
            sort_order: "resolution",
            similar_distances: None,
            similar_anchor: None,
        };
        assert_eq!(find_section_jump(&files, 0, true, &res_ctx).map(|t| t.index), Some(1));

        let mut dists = HashMap::new();
        dists.insert(PathBuf::from("/s1.jpg"), 0);
        dists.insert(PathBuf::from("/s2.jpg"), 10);
        dists.insert(PathBuf::from("/s3.jpg"), 35);
        let sim_ctx = SectionJumpContext {
            sort_order: "name",
            similar_distances: Some(&dists),
            similar_anchor: Some(Path::new("/s1.jpg")),
        };
        let j = find_section_jump(&files, 0, true, &sim_ctx);
        assert_eq!(j.as_ref().map(|t| t.index), Some(1));
        assert_eq!(j.as_ref().map(|t| t.label.as_str()), Some("Close (d=1-15)"));
    }

    #[test]
    fn test_timeline_buckets_descending_exif_and_undated_tail() {
        let t_old = 1_650_000_000i64; // 2022-04-15
        let t_new = 1_700_000_000i64; // 2023-11-14
        let files = vec![
            make_file("/new1.jpg", 1, 100, None, Some(t_new), None),
            make_file("/new2.jpg", 2, 100, None, Some(t_new - 30), None),
            make_file("/old1.jpg", 3, 100, None, Some(t_old), None),
            make_file("/no_exif.jpg", 4, 100, None, None, None),
        ];
        let (_gran, buckets) = build_timeline_buckets(&files, "exif-date-desc");
        assert_eq!(buckets.len(), 3);
        assert_eq!(buckets.first().map(|b| (b.start_idx, b.end_idx, b.count)), Some((0, 2, 2)));
        assert_eq!(buckets.get(1).map(|b| (b.start_idx, b.end_idx, b.count)), Some((2, 3, 1)));
        assert_eq!(buckets.get(2).map(|b| (b.is_undated, b.start_idx)), Some((true, 3)));
    }
}

use std::path::{Path, PathBuf};

use hayro::{
    hayro_interpret::{
        BlendMode, ClipPath, Context, Device, DrawMode, DrawProps, Image, ImageDrawProps,
        InterpreterCache, InterpreterSettings, Paint, SoftMask,
        font::{Glyph, GlyphRun},
        hayro_cmap::{BfString, WritingMode},
        interpret_page,
        util::TransformExt,
    },
    hayro_syntax::{Pdf, page::Page},
    kurbo::{Affine, BezPath, Point, Rect, Shape},
};
use rayon::prelude::*;
use regex::{Regex, RegexBuilder};
use roaring::RoaringBitmap;
use rustc_hash::FxHashMap;

/// Document-wide match cache and count threshold (`100000+`). Up to this many `(u32, u32)`
/// match byte spans are stored in the current PDF's compact CSR cache (~800 KiB worst case),
/// while stepping still visits every match across all pages without truncation.
pub const SEARCH_COUNT_CAP: usize = 100_000;

/// Maximum number of distinct `(query, options)` match sets kept in the active PDF's LRU cache.
const MAX_CACHED_QUERIES_PER_PDF: usize = 32;
/// Minimum candidate page count before dispatching chunked Rayon parallel page scans.
const PARALLEL_PAGE_THRESHOLD: usize = 16;
/// Number of candidate pages scanned per parallel batch so capped searches stop early.
const PARALLEL_CHUNK_PAGES: usize = 64;

/// Normalized `[0..1, 0..1]` rectangle in rendered page UV space (top-left origin, after
/// `/CropBox` and `/Rotate`, matching `ImagePlacement` texture coordinates).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct NormRect {
    pub x0: f32,
    pub y0: f32,
    pub x1: f32,
    pub y1: f32,
}

impl NormRect {
    #[must_use]
    pub fn union(self, other: Self) -> Self {
        Self {
            x0: self.x0.min(other.x0),
            y0: self.y0.min(other.y0),
            x1: self.x1.max(other.x1),
            y1: self.y1.max(other.y1),
        }
    }

    #[must_use]
    pub fn center(self) -> (f32, f32) {
        ((self.x0 + self.x1) * 0.5, (self.y0 + self.y1) * 0.5)
    }

    #[must_use]
    pub fn height(self) -> f32 {
        (self.y1 - self.y0).max(0.0)
    }
}

/// A single extracted glyph's byte span and normalized bounding box in `PageText::text`.
#[derive(Debug, Clone, Copy)]
pub struct TextSpan {
    pub byte_start: usize,
    pub byte_end: usize,
    pub rect: NormRect,
    pub invisible: bool,
}

/// Extracted searchable Unicode text and glyph positions for one PDF page.
#[derive(Debug, Clone, Default)]
pub struct PageText {
    pub text: String,
    pub spans: Vec<TextSpan>,
}

/// Search options for in-document PDF search.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct PdfSearchOptions {
    pub case_sensitive: bool,
    pub regex: bool,
    pub skip_hidden: bool,
}

/// A single word extracted from a PDF page with its merged normalized bounding box.
#[derive(Debug, Clone)]
pub struct WordBox {
    pub text: String,
    pub rect: NormRect,
    /// True when every glyph in the word was drawn invisibly (e.g. `3 Tr` OCR or alpha == 0).
    pub invisible_draw: bool,
}

/// A materialized match on a single PDF page (no snippet strings allocated until active).
#[derive(Debug, Clone)]
pub struct PageMatch {
    pub byte_start: usize,
    pub byte_end: usize,
    pub rects: Vec<NormRect>,
    /// True when every glyph in the match was drawn invisibly (e.g. `3 Tr` OCR or alpha == 0).
    pub invisible_draw: bool,
}

struct TextExtractDevice {
    page_w: f64,
    page_h: f64,
    text: String,
    spans: Vec<TextSpan>,
    prev_origin: Option<Point>,
    prev_end_x: f64,
    prev_end_y: f64,
    prev_em_h: f64,
}

impl TextExtractDevice {
    fn new(page_w: f64, page_h: f64) -> Self {
        Self {
            page_w: page_w.max(1.0),
            page_h: page_h.max(1.0),
            text: String::new(),
            spans: Vec::new(),
            prev_origin: None,
            prev_end_x: 0.0,
            prev_end_y: 0.0,
            prev_em_h: 0.0,
        }
    }

    fn finish(self) -> PageText {
        PageText { text: self.text, spans: self.spans }
    }

    fn normalize_rect(&self, r: Rect) -> NormRect {
        let x0 = (r.x0 / self.page_w).clamp(0.0, 1.0) as f32;
        let y0 = (r.y0 / self.page_h).clamp(0.0, 1.0) as f32;
        let x1 = (r.x1 / self.page_w).clamp(0.0, 1.0) as f32;
        let y1 = (r.y1 / self.page_h).clamp(0.0, 1.0) as f32;
        NormRect { x0: x0.min(x1), y0: y0.min(y1), x1: x0.max(x1), y1: y0.max(y1) }
    }
}

fn transform_rect_bbox(affine: Affine, r: Rect) -> Rect {
    let p00 = affine * Point::new(r.x0, r.y0);
    let p10 = affine * Point::new(r.x1, r.y0);
    let p01 = affine * Point::new(r.x0, r.y1);
    let p11 = affine * Point::new(r.x1, r.y1);
    let min_x = p00.x.min(p10.x).min(p01.x).min(p11.x);
    let max_x = p00.x.max(p10.x).max(p01.x).max(p11.x);
    let min_y = p00.y.min(p10.y).min(p01.y).min(p11.y);
    let max_y = p00.y.max(p10.y).max(p01.y).max(p11.y);
    Rect::new(min_x, min_y, max_x, max_y)
}

fn glyph_unicode_text(glyph: &Glyph<'_>) -> String {
    match glyph.as_unicode() {
        Some(BfString::Char(c)) => c.to_string(),
        Some(BfString::String(s)) => s,
        None => {
            let code = glyph.char_code();
            if (0x20..=0x7E).contains(&code) || (0xA0..=0xFF).contains(&code) {
                char::from_u32(code).map_or_else(String::new, |c| c.to_string())
            } else {
                String::new()
            }
        },
    }
}

fn glyph_local_box(glyph: &Glyph<'_>, is_whitespace: bool) -> Rect {
    if is_whitespace {
        return Rect::new(0.0, -180.0, 300.0, 780.0);
    }
    match glyph {
        Glyph::Outline(og) => {
            let bbox = og.outline().bounding_box();
            if bbox.width() > 0.0 || bbox.height() > 0.0 {
                Rect::new(
                    bbox.x0.min(0.0),
                    bbox.y0.min(-180.0),
                    bbox.x1.max(250.0),
                    bbox.y1.max(780.0),
                )
            } else {
                // Glyphless OCR fonts have empty outlines; fall back to standard em box.
                Rect::new(0.0, -180.0, 550.0, 820.0)
            }
        },
        Glyph::Type3(t3) => {
            let adv = f64::from(t3.advance_width().unwrap_or(550.0)).max(250.0);
            Rect::new(0.0, -180.0, adv, 820.0)
        },
    }
}

fn is_paint_transparent(paint: &Paint<'_>) -> bool {
    match paint {
        Paint::Color(c) => {
            let [_, _, _, a] = c.to_rgba().to_rgba8();
            a <= 8
        },
        Paint::Pattern(_) => false,
    }
}

impl<'a> Device<'a> for TextExtractDevice {
    fn draw_path(&mut self, _: &BezPath, _: DrawProps<'a>, _: &DrawMode) {}
    fn push_clip_path(&mut self, _: &ClipPath) {}
    fn push_clip_rect(&mut self, _: &Rect) {}
    fn push_transparency_group(
        &mut self,
        _: f32,
        _: Option<SoftMask<'a>>,
        _: BlendMode,
        _: bool,
        _: bool,
    ) {
    }
    fn draw_image(&mut self, _: Image<'a, '_>, _: ImageDrawProps<'a>) {}
    fn pop_clip(&mut self) {}
    fn pop_transparency_group(&mut self) {}
    fn draw_rect(&mut self, _: &Rect, _: DrawProps<'a>, _: &DrawMode) {}

    fn draw_glyph_run(
        &mut self,
        glyph_run: &GlyphRun<'_, 'a>,
        props: DrawProps<'a>,
        draw_mode: &DrawMode,
    ) {
        let invisible =
            matches!(draw_mode, DrawMode::Invisible) || is_paint_transparent(&props.paint);
        let vertical = glyph_run.writing_mode() == WritingMode::Vertical;

        for positioned in glyph_run.glyphs() {
            let text_piece = glyph_unicode_text(positioned);
            if text_piece.is_empty() {
                continue;
            }

            let total_transform = props.transform * positioned.transform();
            let origin = total_transform * Point::ZERO;
            let em_h = (total_transform * Point::new(0.0, 1000.0) - origin).hypot().max(1.0);
            let is_ws = text_piece.chars().all(char::is_whitespace);
            let page_rect =
                transform_rect_bbox(total_transform, glyph_local_box(positioned, is_ws));

            if let Some(prev) = self.prev_origin
                && !is_ws
                && !self.text.is_empty()
                && !self.text.ends_with(char::is_whitespace)
            {
                let ref_em = em_h.max(self.prev_em_h).max(1.0);
                if vertical {
                    if (origin.x - prev.x).abs() > 0.55 * ref_em {
                        self.text.push('\n');
                    } else if origin.y - self.prev_end_y > 0.25 * ref_em {
                        self.text.push(' ');
                    }
                } else if (origin.y - prev.y).abs() > 0.55 * ref_em {
                    self.text.push('\n');
                } else if origin.x - self.prev_end_x > 0.22 * ref_em
                    || origin.x < prev.x - 0.5 * ref_em
                {
                    self.text.push(' ');
                }
            }

            let byte_start = self.text.len();
            self.text.push_str(&text_piece);
            let byte_end = self.text.len();

            if !is_ws {
                self.spans.push(TextSpan {
                    byte_start,
                    byte_end,
                    rect: self.normalize_rect(page_rect),
                    invisible,
                });
            }

            self.prev_origin = Some(origin);
            self.prev_end_x = page_rect.x1;
            self.prev_end_y = page_rect.y1;
            self.prev_em_h = em_h;
        }
    }
}

/// Extract searchable text and normalized glyph boxes for a single PDF page.
#[must_use]
pub fn extract_page_text<'a>(
    page: &'a Page<'a>,
    interpreter_cache: &InterpreterCache<'a>,
    settings: &InterpreterSettings,
) -> PageText {
    let (page_w, page_h) = page.render_dimensions();
    let w = f64::from(page_w).max(1.0);
    let h = f64::from(page_h).max(1.0);
    let target = Rect::new(0.0, 0.0, w, h);
    let initial = page.initial_transform(true).to_kurbo();

    let mut ctx = Context::new(initial, target, interpreter_cache, page.xref(), settings.clone());
    let mut device = TextExtractDevice::new(w, h);
    interpret_page(page, &mut ctx, &mut device);
    device.finish()
}

/// Extract searchable text for a specific 0-based page from an already-parsed [`Pdf`].
#[must_use]
pub fn extract_page_text_from_doc(pdf: &Pdf, page_idx: usize) -> Option<PageText> {
    let page = pdf.pages().get(page_idx)?;
    let cache = InterpreterCache::new();
    let settings = InterpreterSettings::default();
    Some(extract_page_text(page, &cache, &settings))
}

fn merge_line_rects(raw: &[NormRect]) -> Vec<NormRect> {
    let mut merged: Vec<NormRect> = Vec::new();
    for &r in raw {
        if let Some(last) = merged.last_mut() {
            let min_h = last.height().min(r.height()).max(1e-4);
            let overlap_y = (last.y1.min(r.y1) - last.y0.max(r.y0)).max(0.0);
            let horiz_gap = (r.x0 - last.x1).max(last.x0 - r.x1).max(0.0);
            if overlap_y >= 0.35 * min_h && horiz_gap <= 3.0 * min_h {
                *last = last.union(r);
                continue;
            }
        }
        merged.push(r);
    }
    merged
}

fn collapse_whitespace(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut last_ws = false;
    for ch in s.chars() {
        if ch.is_whitespace() {
            if !last_ws && !out.is_empty() {
                out.push(' ');
            }
            last_ws = true;
        } else {
            out.push(ch);
            last_ws = false;
        }
    }
    out
}

fn build_snippet(text: &str, start: usize, end: usize) -> (String, String, String) {
    const CONTEXT_CHARS: usize = 28;
    let before_slice = text.get(..start).unwrap_or("");
    let matched_slice = text.get(start..end).unwrap_or("");
    let after_slice = text.get(end..).unwrap_or("");

    let before_chars: Vec<char> = before_slice.chars().collect();
    let before_trimmed = if before_chars.len() > CONTEXT_CHARS {
        let skip = before_chars.len().saturating_sub(CONTEXT_CHARS);
        let tail: String = before_chars.get(skip..).unwrap_or(&[]).iter().collect();
        format!("…{}", collapse_whitespace(&tail))
    } else {
        collapse_whitespace(before_slice)
    };

    let after_chars: Vec<char> = after_slice.chars().collect();
    let after_trimmed = if after_chars.len() > CONTEXT_CHARS {
        let head: String = after_chars.get(..CONTEXT_CHARS).unwrap_or(&[]).iter().collect();
        format!("{}…", collapse_whitespace(&head))
    } else {
        collapse_whitespace(after_slice)
    };

    let matched = collapse_whitespace(matched_slice);
    (before_trimmed, matched, after_trimmed)
}

/// Group `PageText` glyph spans into word-level bounding boxes, breaking on whitespace,
/// visibility transitions, or large visual jumps across columns/lines.
#[must_use]
pub fn extract_page_words(page: &PageText) -> Vec<WordBox> {
    let mut words = Vec::new();
    let mut cur: Option<(usize, usize, NormRect, bool)> = None;

    let flush = |cur: &mut Option<(usize, usize, NormRect, bool)>, words: &mut Vec<WordBox>| {
        if let Some((start, end, rect, invisible_draw)) = cur.take()
            && let Some(raw) = page.text.get(start..end)
        {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                words.push(WordBox { text: trimmed.to_string(), rect, invisible_draw });
            }
        }
    };

    for span in &page.spans {
        let can_merge = cur.is_some_and(|(_, cur_end, _, cur_inv)| {
            cur_end == span.byte_start && cur_inv == span.invisible
        });

        if can_merge && let Some((_, ref mut cur_end, ref mut cur_rect, _)) = cur {
            *cur_end = span.byte_end;
            *cur_rect = cur_rect.union(span.rect);
        } else {
            flush(&mut cur, &mut words);
            cur = Some((span.byte_start, span.byte_end, span.rect, span.invisible));
        }
    }
    flush(&mut cur, &mut words);
    words
}

/// Returns true for 1-character or pure-wildcard/anchor regex patterns (such as `.`, `.*`,
/// `.+`, `^`, `$`) that should wait for an explicit `Enter` rather than auto-running after typing.
#[must_use]
pub fn is_broad_auto_regex(query: &str) -> bool {
    if query.is_empty() {
        return false;
    }
    if query.chars().count() <= 1 {
        return true;
    }
    let stripped = query.trim_start_matches('^').trim_end_matches('$');
    matches!(stripped, "" | "." | ".*" | ".+" | ".?" | ".*?" | ".+?")
}

/// Compile a reusable [`Regex`] for `query` under `options`.
pub fn compile_search_regex(query: &str, options: PdfSearchOptions) -> Result<Regex, String> {
    let pattern = if options.regex { query.to_string() } else { regex::escape(query) };
    RegexBuilder::new(&pattern)
        .case_insensitive(!options.case_sensitive)
        .size_limit(2 * 1024 * 1024)
        .build()
        .map_err(|e| format!("Invalid regex: {e}"))
}

fn span_is_all_invisible(page: &PageText, start: usize, end: usize) -> bool {
    let first_span = page.spans.partition_point(|s| s.byte_end <= start);
    let mut any_span = false;
    for span in page.spans.get(first_span..).unwrap_or(&[]) {
        if span.byte_start >= end {
            break;
        }
        any_span = true;
        if !span.invisible {
            return false;
        }
    }
    any_span
}

/// Compute the surrounding context snippet `(before, matched, after)` for a single active match.
#[must_use]
pub fn match_snippet(
    page: &PageText,
    byte_start: usize,
    byte_end: usize,
) -> (String, String, String) {
    build_snippet(&page.text, byte_start, byte_end)
}

/// Materialize all matches on a single page (with merged highlight rectangles), respecting
/// `skip_hidden` for both invisible draws and low-contrast rendered pixels when `page_pixels`
/// is available. Uses a monotonic two-pointer sweep over `page.spans` (`O(M + S)`).
#[must_use]
pub fn find_matches_on_page(
    page: &PageText,
    re: &Regex,
    skip_hidden: bool,
    page_pixels: Option<&eframe::egui::ColorImage>,
) -> Vec<PageMatch> {
    if page.text.is_empty() {
        return Vec::new();
    }

    let mut out = Vec::new();
    let mut raw_rects = Vec::new();
    let mut span_cursor = 0usize;
    let spans = page.spans.as_slice();

    for m in re.find_iter(&page.text) {
        if m.start() == m.end() {
            continue;
        }
        while spans.get(span_cursor).is_some_and(|s| s.byte_end <= m.start()) {
            span_cursor = span_cursor.saturating_add(1);
        }

        raw_rects.clear();
        let mut any_span = false;
        let mut all_invisible = true;
        for span in spans.get(span_cursor..).unwrap_or(&[]) {
            if span.byte_start >= m.end() {
                break;
            }
            any_span = true;
            if !span.invisible {
                all_invisible = false;
            }
            raw_rects.push(span.rect);
        }

        let invisible_draw = any_span && all_invisible;
        if skip_hidden && invisible_draw {
            continue;
        }

        let rects = merge_line_rects(&raw_rects);
        if skip_hidden && page_pixels.is_some_and(|img| is_match_low_contrast(img, &rects)) {
            continue;
        }

        out.push(PageMatch { byte_start: m.start(), byte_end: m.end(), rects, invisible_draw });
    }
    out
}

/// Materialize highlight rectangles for precomputed byte spans on a single page using a
/// monotonic two-pointer sweep (`O(M + S)`) without re-executing the regex.
#[must_use]
fn materialize_page_matches_from_spans(
    page: &PageText,
    match_spans: &[(u32, u32)],
    skip_hidden: bool,
    page_pixels: Option<&eframe::egui::ColorImage>,
) -> Vec<PageMatch> {
    if page.text.is_empty() || match_spans.is_empty() {
        return Vec::new();
    }

    let mut out = Vec::with_capacity(match_spans.len());
    let mut raw_rects = Vec::new();
    let mut span_cursor = 0usize;
    let spans = page.spans.as_slice();

    for &(start_u32, end_u32) in match_spans {
        let start = start_u32 as usize;
        let end = end_u32 as usize;
        while spans.get(span_cursor).is_some_and(|s| s.byte_end <= start) {
            span_cursor = span_cursor.saturating_add(1);
        }

        raw_rects.clear();
        let mut any_span = false;
        let mut all_invisible = true;
        for span in spans.get(span_cursor..).unwrap_or(&[]) {
            if span.byte_start >= end {
                break;
            }
            any_span = true;
            if !span.invisible {
                all_invisible = false;
            }
            raw_rects.push(span.rect);
        }

        let invisible_draw = any_span && all_invisible;
        if skip_hidden && invisible_draw {
            continue;
        }

        let rects = merge_line_rects(&raw_rects);
        if skip_hidden && page_pixels.is_some_and(|img| is_match_low_contrast(img, &rects)) {
            continue;
        }

        out.push(PageMatch { byte_start: start, byte_end: end, rects, invisible_draw });
    }
    out
}

/// Scan a single page into compact `(byte_start, byte_end)` `u32` spans with an `O(M + S)`
/// monotonic span cursor for `skip_hidden`. Returns `(spans, hit_budget)`.
fn scan_page_match_spans(
    page: &PageText,
    re: &Regex,
    skip_hidden: bool,
    max_matches: usize,
) -> (Vec<(u32, u32)>, bool) {
    if page.text.is_empty() {
        return (Vec::new(), false);
    }

    let mut out = Vec::new();
    let mut span_cursor = 0usize;
    let spans = page.spans.as_slice();

    for m in re.find_iter(&page.text) {
        if m.start() == m.end() {
            continue;
        }
        if skip_hidden {
            while spans.get(span_cursor).is_some_and(|s| s.byte_end <= m.start()) {
                span_cursor = span_cursor.saturating_add(1);
            }
            let mut any_span = false;
            let mut all_invisible = true;
            for span in spans.get(span_cursor..).unwrap_or(&[]) {
                if span.byte_start >= m.end() {
                    break;
                }
                any_span = true;
                if !span.invisible {
                    all_invisible = false;
                    break;
                }
            }
            if any_span && all_invisible {
                continue;
            }
        }

        if out.len() >= max_matches {
            return (out, true);
        }
        if let (Ok(s), Ok(e)) = (u32::try_from(m.start()), u32::try_from(m.end())) {
            out.push((s, e));
        }
    }
    (out, false)
}

#[inline]
fn pack_trigram_ascii_lower(b0: u8, b1: u8, b2: u8) -> u32 {
    let l0 = u32::from(b0.to_ascii_lowercase());
    let l1 = u32::from(b1.to_ascii_lowercase());
    let l2 = u32::from(b2.to_ascii_lowercase());
    (l0 << 16) | (l1 << 8) | l2
}

/// Sound extractor of required literal runs (length `>= 3` bytes) per top-level regex `|`
/// alternation branch. Returns `None` whenever any branch has no safe required trigram literal
/// (or uses inline flags such as `(?x)`), guaranteeing zero false negatives.
fn extract_regex_required_literal_branches(
    pattern: &str,
    case_sensitive: bool,
) -> Option<Vec<Vec<String>>> {
    let chars: Vec<char> = pattern.chars().collect();
    let len = chars.len();
    let mut branches: Vec<Vec<String>> = Vec::new();
    let mut cur_branch: Vec<String> = Vec::new();
    let mut cur_run = String::new();

    let flush_run = |run: &mut String, branch: &mut Vec<String>| {
        if run.len() >= 3 {
            branch.push(std::mem::take(run));
        } else {
            run.clear();
        }
    };

    let mut i = 0usize;
    let mut paren_depth = 0usize;
    let mut in_char_class = false;
    let mut class_just_started = false;
    let mut saw_inline_case_fold = false;

    while let Some(&ch) = chars.get(i) {
        if in_char_class {
            if ch == '\\' {
                i = i.saturating_add(2);
                class_just_started = false;
                continue;
            }
            if ch == '^' && class_just_started {
                i = i.saturating_add(1);
                continue;
            }
            if ch == ']' && !class_just_started {
                in_char_class = false;
            } else {
                class_just_started = false;
            }
            i = i.saturating_add(1);
            continue;
        }

        if paren_depth > 0 {
            if ch == '\\' {
                i = i.saturating_add(2);
                continue;
            }
            match ch {
                '[' => {
                    in_char_class = true;
                    class_just_started = true;
                },
                '(' => {
                    if chars.get(i.saturating_add(1)) == Some(&'?') {
                        let mut k = i.saturating_add(2);
                        while let Some(&fc) = chars.get(k) {
                            if fc == ')' || fc == ':' {
                                break;
                            }
                            if fc == 'x' {
                                return None;
                            }
                            if fc == 'i' {
                                saw_inline_case_fold = true;
                            }
                            k = k.saturating_add(1);
                        }
                    }
                    paren_depth = paren_depth.saturating_add(1);
                },
                ')' => {
                    paren_depth = paren_depth.saturating_sub(1);
                },
                _ => {},
            }
            i = i.saturating_add(1);
            continue;
        }

        // Top-level token outside groups and character classes.
        match ch {
            '\\' => {
                let &esc = chars.get(i.saturating_add(1))?;
                let is_simple_literal = matches!(
                    esc,
                    '.' | '-'
                        | '/'
                        | '_'
                        | ':'
                        | ';'
                        | ','
                        | '!'
                        | '@'
                        | '#'
                        | '%'
                        | '&'
                        | '='
                        | '~'
                        | '\''
                        | '"'
                        | '`'
                        | '+'
                        | '*'
                        | '?'
                        | '('
                        | ')'
                        | '['
                        | ']'
                        | '{'
                        | '}'
                        | '^'
                        | '$'
                        | '|'
                        | '\\'
                        | ' '
                );
                if is_simple_literal {
                    cur_run.push(esc);
                    i = i.saturating_add(2);
                } else {
                    flush_run(&mut cur_run, &mut cur_branch);
                    i = i.saturating_add(2);
                    // Skip escape arguments like `\p{Greek}`, `\x41`, `\u{1234}`.
                    if matches!(esc, 'p' | 'P' | 'u' | 'U' | 'x') {
                        if chars.get(i) == Some(&'{') {
                            while let Some(&c) = chars.get(i) {
                                i = i.saturating_add(1);
                                if c == '}' {
                                    break;
                                }
                            }
                        } else if esc == 'x' {
                            i = i.saturating_add(2).min(len);
                        }
                    }
                }
            },
            '[' => {
                flush_run(&mut cur_run, &mut cur_branch);
                in_char_class = true;
                class_just_started = true;
                i = i.saturating_add(1);
            },
            '(' => {
                flush_run(&mut cur_run, &mut cur_branch);
                if chars.get(i.saturating_add(1)) == Some(&'?') {
                    let mut k = i.saturating_add(2);
                    while let Some(&fc) = chars.get(k) {
                        if fc == ')' || fc == ':' {
                            break;
                        }
                        if fc == 'x' {
                            return None;
                        }
                        if fc == 'i' {
                            saw_inline_case_fold = true;
                        }
                        k = k.saturating_add(1);
                    }
                }
                paren_depth = 1;
                i = i.saturating_add(1);
            },
            ')' => return None,
            '|' => {
                flush_run(&mut cur_run, &mut cur_branch);
                if cur_branch.is_empty() {
                    return None;
                }
                branches.push(std::mem::take(&mut cur_branch));
                i = i.saturating_add(1);
            },
            '^' | '$' | '.' => {
                flush_run(&mut cur_run, &mut cur_branch);
                i = i.saturating_add(1);
            },
            '+' => {
                // Previous char appears at least once; keep it, then break the run.
                flush_run(&mut cur_run, &mut cur_branch);
                i = i.saturating_add(1);
            },
            '*' | '?' => {
                // Previous literal char is optional (0 occurrences allowed); pop it before flush.
                let _ = cur_run.pop();
                flush_run(&mut cur_run, &mut cur_branch);
                i = i.saturating_add(1);
            },
            '{' => {
                // Conservatively drop the quantified char and skip `{m,n}`.
                let _ = cur_run.pop();
                flush_run(&mut cur_run, &mut cur_branch);
                i = i.saturating_add(1);
                while let Some(&c) = chars.get(i) {
                    i = i.saturating_add(1);
                    if c == '}' {
                        break;
                    }
                }
            },
            _ => {
                cur_run.push(ch);
                i = i.saturating_add(1);
            },
        }
    }

    flush_run(&mut cur_run, &mut cur_branch);
    if cur_branch.is_empty() {
        return None;
    }
    branches.push(cur_branch);

    let effective_case_sensitive = case_sensitive && !saw_inline_case_fold;
    if !effective_case_sensitive && branches.iter().any(|b| b.iter().any(|lit| !lit.is_ascii())) {
        return None;
    }

    Some(branches)
}

/// Incremental compressed trigram inverted index (`FxHashMap<u32, RoaringBitmap>`) for a single
/// active PDF, enabling sub-millisecond candidate page pruning via rarest-trigram-first
/// intersection.
#[derive(Debug, Default)]
pub struct PdfTrigramIndex {
    postings: FxHashMap<u32, RoaringBitmap>,
    non_empty_pages: RoaringBitmap,
    indexed_pages: RoaringBitmap,
}

impl PdfTrigramIndex {
    /// Incrementally index any newly extracted pages in `pages`. Returns `true` if at least one
    /// new page was indexed.
    pub fn sync_pages(&mut self, pages: &[Option<PageText>]) -> bool {
        let mut added = false;
        for (page_idx, maybe_page) in pages.iter().enumerate() {
            let Ok(page_u32) = u32::try_from(page_idx) else {
                break;
            };
            if self.indexed_pages.contains(page_u32) {
                continue;
            }
            let Some(page) = maybe_page else {
                continue;
            };
            self.indexed_pages.insert(page_u32);
            added = true;
            if page.text.is_empty() {
                continue;
            }
            self.non_empty_pages.insert(page_u32);
            let bytes = page.text.as_bytes();
            for win in bytes.windows(3) {
                if let [b0, b1, b2] = *win {
                    let tri = pack_trigram_ascii_lower(b0, b1, b2);
                    self.postings.entry(tri).or_default().insert(page_u32);
                }
            }
        }
        added
    }

    /// Intersect trigram posting lists for `literals` using rarest-trigram-first ordering.
    fn intersect_literals(&self, literals: &[String]) -> Option<RoaringBitmap> {
        let mut trigrams: Vec<u32> = Vec::new();
        for lit in literals {
            for win in lit.as_bytes().windows(3) {
                if let [b0, b1, b2] = *win {
                    trigrams.push(pack_trigram_ascii_lower(b0, b1, b2));
                }
            }
        }
        if trigrams.is_empty() {
            return None;
        }
        trigrams.sort_unstable();
        trigrams.dedup();

        let mut lists: Vec<&RoaringBitmap> = Vec::with_capacity(trigrams.len());
        for tri in trigrams {
            let Some(bm) = self.postings.get(&tri) else {
                // Any required trigram absent from the entire document => 0 candidate pages.
                return Some(RoaringBitmap::new());
            };
            lists.push(bm);
        }
        // Rarest-trigram-first intersection shrinks the working set immediately.
        lists.sort_unstable_by_key(|bm| bm.len());

        let mut iter = lists.into_iter();
        let mut acc = iter.next()?.clone();
        for bm in iter {
            acc &= bm;
            if acc.is_empty() {
                break;
            }
        }
        Some(acc)
    }

    /// Compute the narrowed `RoaringBitmap` of candidate pages that could possibly match
    /// `(query, options)`. Returns `None` when no trigram pruning applies (caller scans
    /// `non_empty_pages`).
    #[must_use]
    pub fn candidate_pages(&self, query: &str, options: PdfSearchOptions) -> Option<RoaringBitmap> {
        if !options.regex {
            if query.len() < 3 || (!options.case_sensitive && !query.is_ascii()) {
                return None;
            }
            return self.intersect_literals(&[query.to_string()]);
        }

        let branches = extract_regex_required_literal_branches(query, options.case_sensitive)?;
        let mut union = RoaringBitmap::new();
        for branch_lits in &branches {
            let branch_bm = self.intersect_literals(branch_lits)?;
            union |= branch_bm;
        }
        Some(union)
    }
}

/// O(1) compressed-bitset next element `>= start` (wrapping around to `min()`).
fn roaring_next_wrapping(bm: &RoaringBitmap, start: u32) -> Option<u32> {
    if bm.is_empty() {
        return None;
    }
    if start == 0 {
        return bm.min();
    }
    let lt_count = bm.rank(start.saturating_sub(1));
    u32::try_from(lt_count).ok().and_then(|idx| bm.select(idx)).or_else(|| bm.min())
}

/// O(1) compressed-bitset previous element `<= start` (wrapping around to `max()`).
fn roaring_prev_wrapping(bm: &RoaringBitmap, start: u32) -> Option<u32> {
    if bm.is_empty() {
        return None;
    }
    let le_count = bm.rank(start);
    if le_count > 0 {
        u32::try_from(le_count.saturating_sub(1)).ok().and_then(|idx| bm.select(idx))
    } else {
        bm.max()
    }
}

#[derive(Debug, Clone)]
struct CachedPageGeometry {
    had_pixels: bool,
    matches: Vec<PageMatch>,
}

/// Cached search results for one `(query, options)` on the currently active PDF.
///
/// Stores all match byte spans up to `count_cap` in a compact Compressed-Sparse-Row (CSR) layout
/// (`page_offsets` + packed `(u32, u32)` `match_spans`), a `RoaringBitmap` of matching pages for
/// `O(1)` rank/select page stepping, and lazily materialized per-page highlight geometry.
#[derive(Debug)]
pub struct CachedQueryMatches {
    pub regex: Regex,
    /// Prefix-sum CSR offsets for pages `0..scanned_pages_end` (length `scanned_pages_end + 1`).
    page_offsets: Vec<u32>,
    /// Number of leading pages whose exact match spans are stored in `match_spans`.
    scanned_pages_end: usize,
    /// Packed `(byte_start, byte_end)` for every cached match across `0..scanned_pages_end`.
    match_spans: Vec<(u32, u32)>,
    /// Exact set of matching pages within `0..scanned_pages_end`.
    matching_pages: RoaringBitmap,
    /// Optional trigram-narrowed candidate bitmap for pages beyond `scanned_pages_end` when capped.
    candidate_pages: Option<RoaringBitmap>,
    pub total: usize,
    pub capped: bool,
    page_geometry: FxHashMap<usize, CachedPageGeometry>,
    last_used: u64,
}

impl CachedQueryMatches {
    /// Build a cached CSR match table for `re` over `pages`, using `index` for trigram pruning
    /// and chunked `rayon` parallelism on larger documents.
    #[must_use]
    fn build(
        pages: &[Option<PageText>],
        index: &PdfTrigramIndex,
        query: &str,
        options: PdfSearchOptions,
        re: Regex,
        count_cap: usize,
        tick: u64,
    ) -> Self {
        let num_pages = pages.len();
        let pruned_candidates = index.candidate_pages(query, options);
        let candidate_bitmap = pruned_candidates.as_ref().unwrap_or(&index.non_empty_pages);

        let candidates: Vec<usize> =
            candidate_bitmap.iter().map(|p| p as usize).filter(|&p| p < num_pages).collect();

        let mut match_spans: Vec<(u32, u32)> = Vec::new();
        let mut page_offsets: Vec<u32> = Vec::with_capacity(num_pages.saturating_add(1));
        page_offsets.push(0);
        let mut matching_pages = RoaringBitmap::new();
        let mut capped = false;
        let mut scanned_pages_end = num_pages;
        let mut next_offset_page = 0usize;

        let push_empty_offsets_up_to = |page_offsets: &mut Vec<u32>,
                                        next_page: &mut usize,
                                        target_page: usize,
                                        cur_len: u32| {
            while *next_page < target_page {
                page_offsets.push(cur_len);
                *next_page = next_page.saturating_add(1);
            }
        };

        struct PageScanResult {
            page_idx: usize,
            spans: Vec<(u32, u32)>,
            hit: bool,
        }

        if candidates.len() >= PARALLEL_PAGE_THRESHOLD {
            for chunk in candidates.chunks(PARALLEL_CHUNK_PAGES) {
                let remaining = count_cap.saturating_sub(match_spans.len());
                let chunk_results: Vec<PageScanResult> = chunk
                    .par_iter()
                    .map(|&page_idx| {
                        let Some(Some(page)) = pages.get(page_idx) else {
                            return PageScanResult { page_idx, spans: Vec::new(), hit: false };
                        };
                        let (spans, hit) =
                            scan_page_match_spans(page, &re, options.skip_hidden, remaining);
                        PageScanResult { page_idx, spans, hit }
                    })
                    .collect();

                for PageScanResult { page_idx, spans, hit } in chunk_results {
                    let cur_len = u32::try_from(match_spans.len()).unwrap_or(u32::MAX);
                    push_empty_offsets_up_to(
                        &mut page_offsets,
                        &mut next_offset_page,
                        page_idx,
                        cur_len,
                    );

                    let space = count_cap.saturating_sub(match_spans.len());
                    if hit || spans.len() > space {
                        capped = true;
                        scanned_pages_end = page_idx;
                        break;
                    }

                    if !spans.is_empty() {
                        if let Ok(p_u32) = u32::try_from(page_idx) {
                            matching_pages.insert(p_u32);
                        }
                        match_spans.extend(spans);
                    }
                    let new_len = u32::try_from(match_spans.len()).unwrap_or(u32::MAX);
                    page_offsets.push(new_len);
                    next_offset_page = page_idx.saturating_add(1);
                }
                if capped {
                    break;
                }
            }
        } else {
            for &page_idx in &candidates {
                let cur_len = u32::try_from(match_spans.len()).unwrap_or(u32::MAX);
                push_empty_offsets_up_to(
                    &mut page_offsets,
                    &mut next_offset_page,
                    page_idx,
                    cur_len,
                );

                let Some(Some(page)) = pages.get(page_idx) else {
                    page_offsets.push(cur_len);
                    next_offset_page = page_idx.saturating_add(1);
                    continue;
                };
                let space = count_cap.saturating_sub(match_spans.len());
                let (spans, hit) = scan_page_match_spans(page, &re, options.skip_hidden, space);
                if hit {
                    capped = true;
                    scanned_pages_end = page_idx;
                    break;
                }
                if !spans.is_empty() {
                    if let Ok(p_u32) = u32::try_from(page_idx) {
                        matching_pages.insert(p_u32);
                    }
                    match_spans.extend(spans);
                }
                let new_len = u32::try_from(match_spans.len()).unwrap_or(u32::MAX);
                page_offsets.push(new_len);
                next_offset_page = page_idx.saturating_add(1);
            }
        }

        if !capped {
            let final_len = u32::try_from(match_spans.len()).unwrap_or(u32::MAX);
            push_empty_offsets_up_to(
                &mut page_offsets,
                &mut next_offset_page,
                num_pages,
                final_len,
            );
            scanned_pages_end = num_pages;
        }

        let total = if capped { count_cap } else { match_spans.len() };
        Self {
            regex: re,
            page_offsets,
            scanned_pages_end,
            match_spans,
            matching_pages,
            candidate_pages: pruned_candidates,
            total,
            capped,
            page_geometry: FxHashMap::default(),
            last_used: tick,
        }
    }

    /// O(1) exact 1-based global match index for `(page_idx, match_idx)` whenever `page_idx`
    /// lies within the CSR prefix (`0..scanned_pages_end`) or immediately at the boundary page.
    #[must_use]
    pub fn global_index_1based(&self, page_idx: usize, match_idx: usize) -> Option<usize> {
        let base = *self.page_offsets.get(page_idx)?;
        Some((base as usize).saturating_add(match_idx).saturating_add(1))
    }

    /// O(1) check whether `page_idx` has at least one match in the CSR prefix, falling back to
    /// `page_has_match` only for pages beyond `scanned_pages_end` on capped queries.
    #[must_use]
    pub fn page_has_match_fast(
        &self,
        pages: &[Option<PageText>],
        page_idx: usize,
        skip_hidden: bool,
    ) -> bool {
        if page_idx < self.scanned_pages_end {
            return u32::try_from(page_idx).is_ok_and(|p| self.matching_pages.contains(p));
        }
        if let Some(ref cands) = self.candidate_pages
            && u32::try_from(page_idx).is_ok_and(|p| !cands.contains(p))
        {
            return false;
        }
        pages
            .get(page_idx)
            .and_then(Option::as_ref)
            .is_some_and(|pt| page_has_match(pt, &self.regex, skip_hidden))
    }

    /// Find the next (or previous) matching page starting at `start_page` (inclusive), wrapping
    /// around the document. Uses `O(1)` `RoaringBitmap` `rank`/`select` when uncapped and
    /// trigram-pruned lookup beyond `scanned_pages_end` when capped.
    #[must_use]
    pub fn next_matching_page(
        &self,
        pages: &[Option<PageText>],
        skip_hidden: bool,
        start_page: usize,
        forward: bool,
    ) -> Option<usize> {
        let n = pages.len();
        if n == 0 {
            return None;
        }
        let start = start_page % n;

        if !self.capped {
            let start_u32 = u32::try_from(start).ok()?;
            let found = if forward {
                roaring_next_wrapping(&self.matching_pages, start_u32)
            } else {
                roaring_prev_wrapping(&self.matching_pages, start_u32)
            };
            return found.map(|p| p as usize);
        }

        // Capped mode: use O(1) matching_pages inside `0..scanned_pages_end` and candidate_pages
        // pruning for `scanned_pages_end..n`, visiting every page with zero truncation.
        for step in 0..n {
            let idx = if forward {
                (start.saturating_add(step)) % n
            } else {
                (start.saturating_add(n).saturating_sub(step)) % n
            };
            if self.page_has_match_fast(pages, idx, skip_hidden) {
                return Some(idx);
            }
        }
        None
    }

    /// Return cached highlight geometry for `page_idx`, materializing it once via the `O(M + S)`
    /// monotonic span sweep (without re-running the regex for any CSR-cached page).
    pub fn page_matches(
        &mut self,
        pages: &[Option<PageText>],
        page_idx: usize,
        skip_hidden: bool,
        page_pixels: Option<&eframe::egui::ColorImage>,
    ) -> &[PageMatch] {
        let had_pixels = page_pixels.is_some();
        let cache_hit = self
            .page_geometry
            .get(&page_idx)
            .is_some_and(|g| !skip_hidden || g.had_pixels == had_pixels);

        if !cache_hit {
            let computed = if let Some(Some(page)) = pages.get(page_idx) {
                if page_idx < self.scanned_pages_end {
                    let s = self.page_offsets.get(page_idx).copied().unwrap_or(0) as usize;
                    let e = self
                        .page_offsets
                        .get(page_idx.saturating_add(1))
                        .copied()
                        .unwrap_or(s as u32) as usize;
                    let span_slice = self.match_spans.get(s..e).unwrap_or(&[]);
                    materialize_page_matches_from_spans(page, span_slice, skip_hidden, page_pixels)
                } else {
                    find_matches_on_page(page, &self.regex, skip_hidden, page_pixels)
                }
            } else {
                Vec::new()
            };
            self.page_geometry
                .insert(page_idx, CachedPageGeometry { had_pixels, matches: computed });
        }

        self.page_geometry.get(&page_idx).map_or(&[], |g| g.matches.as_slice())
    }

    /// Borrow already-cached highlight geometry for `page_idx` without mutating.
    #[must_use]
    pub fn cached_page_matches(&self, page_idx: usize) -> Option<&[PageMatch]> {
        self.page_geometry.get(&page_idx).map(|g| g.matches.as_slice())
    }

    /// Drop cached geometry for a single page (e.g. when rendered pixels arrive for `skip_hidden`).
    pub fn invalidate_page_geometry(&mut self, page_idx: usize) {
        self.page_geometry.remove(&page_idx);
    }

    #[cfg(test)]
    #[must_use]
    pub fn cached_span_count(&self) -> usize {
        self.match_spans.len()
    }
}

/// Active-PDF-only search acceleration cache holding an incremental trigram inverted index and
/// an LRU table of CSR match caches for recent `(query, options)` pairs. Dropped immediately
/// when switching to another PDF so memory is never retained for inactive documents.
#[derive(Debug)]
pub struct ActivePdfSearchCache {
    path: PathBuf,
    trigram_index: PdfTrigramIndex,
    queries: FxHashMap<(String, PdfSearchOptions), CachedQueryMatches>,
    access_tick: u64,
    #[cfg(test)]
    pub compute_count: usize,
}

impl ActivePdfSearchCache {
    #[must_use]
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            trigram_index: PdfTrigramIndex::default(),
            queries: FxHashMap::default(),
            access_tick: 0,
            #[cfg(test)]
            compute_count: 0,
        }
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn rename_path(&mut self, new_path: PathBuf) {
        self.path = new_path;
    }

    /// Incrementally index any newly extracted pages. If new pages were added, clears cached
    /// query results so subsequent lookups include the newly arrived pages.
    pub fn sync_pages(&mut self, pages: &[Option<PageText>]) -> bool {
        let added = self.trigram_index.sync_pages(pages);
        if added {
            self.queries.clear();
        }
        added
    }

    /// Invalidate pixel-dependent geometry for `page_idx` across cached `skip_hidden` queries.
    pub fn invalidate_page_pixels(&mut self, page_idx: usize) {
        for ((_, opts), entry) in &mut self.queries {
            if opts.skip_hidden {
                entry.invalidate_page_geometry(page_idx);
            }
        }
    }

    /// Retrieve cached CSR matches for `(query, options)` in `O(1)`, or compute and cache them
    /// using the trigram index + chunked parallel scanner.
    pub fn query_or_compute(
        &mut self,
        pages: &[Option<PageText>],
        query: &str,
        options: PdfSearchOptions,
        count_cap: usize,
    ) -> Result<&mut CachedQueryMatches, String> {
        self.sync_pages(pages);
        self.access_tick = self.access_tick.saturating_add(1);
        let tick = self.access_tick;
        let key = (query.to_string(), options);

        if !self.queries.contains_key(&key) {
            let re = compile_search_regex(query, options)?;
            #[cfg(test)]
            {
                self.compute_count = self.compute_count.saturating_add(1);
            }
            let built = CachedQueryMatches::build(
                pages,
                &self.trigram_index,
                query,
                options,
                re,
                count_cap,
                tick,
            );
            self.evict_lru_if_full();
            self.queries.insert(key.clone(), built);
        }

        let Some(entry) = self.queries.get_mut(&key) else {
            return Err("Search cache entry missing".to_string());
        };
        entry.last_used = tick;
        Ok(entry)
    }

    #[must_use]
    pub fn get(&self, key: &(String, PdfSearchOptions)) -> Option<&CachedQueryMatches> {
        self.queries.get(key)
    }

    pub fn get_mut(&mut self, key: &(String, PdfSearchOptions)) -> Option<&mut CachedQueryMatches> {
        self.queries.get_mut(key)
    }

    fn evict_lru_if_full(&mut self) {
        while self.queries.len() >= MAX_CACHED_QUERIES_PER_PDF {
            let victim = self
                .queries
                .iter()
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(k, _)| k.clone());
            let Some(victim_key) = victim else {
                break;
            };
            self.queries.remove(&victim_key);
        }
    }
}

/// Returns true if `page` has at least one match under `re` and `skip_hidden`.
#[must_use]
pub fn page_has_match(page: &PageText, re: &Regex, skip_hidden: bool) -> bool {
    if page.text.is_empty() {
        return false;
    }
    for m in re.find_iter(&page.text) {
        if m.start() == m.end() {
            continue;
        }
        if skip_hidden && span_is_all_invisible(page, m.start(), m.end()) {
            continue;
        }
        return true;
    }
    false
}

/// Inspect rendered RGBA pixels inside `rects` to detect zero-contrast / invisible matches
/// (such as white-on-white text, same-color-on-same-color text, or phantom OCR over a blank area).
///
/// Returns `true` when the maximum per-channel RGB spread across all sampled pixels in `rects`
/// is below `24` (out of `255`).
#[must_use]
pub fn is_match_low_contrast(image: &eframe::egui::ColorImage, rects: &[NormRect]) -> bool {
    const CONTRAST_THRESHOLD: u8 = 24;

    let img_w = image.width();
    let img_h = image.height();
    if img_w == 0 || img_h == 0 || rects.is_empty() {
        return false;
    }

    let mut min_r = u8::MAX;
    let mut max_r = 0u8;
    let mut min_g = u8::MAX;
    let mut max_g = 0u8;
    let mut min_b = u8::MAX;
    let mut max_b = 0u8;
    let mut sampled = 0usize;

    for rect in rects {
        let px0 = ((rect.x0.clamp(0.0, 1.0) * img_w as f32).floor() as usize).min(img_w - 1);
        let py0 = ((rect.y0.clamp(0.0, 1.0) * img_h as f32).floor() as usize).min(img_h - 1);
        let px1 = ((rect.x1.clamp(0.0, 1.0) * img_w as f32).ceil() as usize).clamp(px0 + 1, img_w);
        let py1 = ((rect.y1.clamp(0.0, 1.0) * img_h as f32).ceil() as usize).clamp(py0 + 1, img_h);

        let span_w = px1.saturating_sub(px0);
        let span_h = py1.saturating_sub(py0);
        let step_x = (span_w / 32).max(1);
        let step_y = (span_h / 16).max(1);

        let mut y = py0;
        while y < py1 {
            let row_offset = y.saturating_mul(img_w);
            let mut x = px0;
            while x < px1 {
                if let Some(c) = image.pixels().get(row_offset.saturating_add(x)) {
                    min_r = min_r.min(c.r());
                    max_r = max_r.max(c.r());
                    min_g = min_g.min(c.g());
                    max_g = max_g.max(c.g());
                    min_b = min_b.min(c.b());
                    max_b = max_b.max(c.b());
                    sampled = sampled.saturating_add(1);
                }
                x = x.saturating_add(step_x);
            }
            y = y.saturating_add(step_y);
        }
    }

    if sampled == 0 {
        return false;
    }

    let spread_r = max_r.saturating_sub(min_r);
    let spread_g = max_g.saturating_sub(min_g);
    let spread_b = max_b.saturating_sub(min_b);
    spread_r.max(spread_g).max(spread_b) < CONTRAST_THRESHOLD
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use eframe::egui;

    use super::*;

    fn build_text_pdf(page_streams: &[&str]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(b"%PDF-1.4\n");

        let mut kids = String::new();
        let mut objects: Vec<Vec<u8>> = vec![
            b"<< /Type /Catalog /Pages 2 0 R >>".to_vec(),
            Vec::new(),
            b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>".to_vec(),
        ];

        for (i, stream) in page_streams.iter().enumerate() {
            let page_id = 4 + i * 2;
            let content_id = page_id + 1;
            if !kids.is_empty() {
                kids.push(' ');
            }
            kids.push_str(&format!("{page_id} 0 R"));
            objects.push(
                format!(
                    "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 200 100] /Resources << /Font << /F1 3 0 R >> >> /Contents {content_id} 0 R >>"
                )
                .into_bytes(),
            );
            let mut content = format!("<< /Length {} >>\nstream\n", stream.len()).into_bytes();
            content.extend_from_slice(stream.as_bytes());
            content.extend_from_slice(b"\nendstream");
            objects.push(content);
        }

        objects[1] =
            format!("<< /Type /Pages /Kids [{kids}] /Count {} >>", page_streams.len()).into_bytes();

        let mut offsets = Vec::with_capacity(objects.len());
        for (idx, body) in objects.iter().enumerate() {
            offsets.push(out.len());
            let _ = writeln!(&mut out, "{} 0 obj", idx + 1);
            out.extend_from_slice(body);
            out.extend_from_slice(b"\nendobj\n");
        }
        let xref_offset = out.len();
        let _ = writeln!(&mut out, "xref\n0 {}", objects.len() + 1);
        out.extend_from_slice(b"0000000000 65535 f \n");
        for off in offsets {
            let _ = writeln!(&mut out, "{off:010} 00000 n ");
        }
        let _ = write!(
            &mut out,
            "trailer\n<< /Size {} /Root 1 0 R >>\nstartxref\n{xref_offset}\n%%EOF\n",
            objects.len() + 1
        );
        out
    }

    #[test]
    fn extracts_visible_and_invisible_ocr_text_with_boxes_and_searches() {
        let pdf_bytes = build_text_pdf(&[
            "BT /F1 12 Tf 10 80 Td (Hello World) Tj ET",
            "BT /F1 12 Tf 3 Tr 20 50 Td (Hidden OCR Secret) Tj 0 Tr 20 20 Td (Visible Secret) Tj ET",
        ]);
        let doc = crate::pdf_render::parse_pdf(pdf_bytes).unwrap();
        let pages = vec![extract_page_text_from_doc(&doc, 0), extract_page_text_from_doc(&doc, 1)];

        assert!(pages[0].as_ref().unwrap().text.contains("Hello World"));
        assert!(pages[1].as_ref().unwrap().text.contains("Hidden OCR Secret"));

        // Case-insensitive search finds both invisible OCR and visible matches on page 2.
        let re_secret = compile_search_regex("secret", PdfSearchOptions::default()).unwrap();
        let all_p1 = find_matches_on_page(pages[1].as_ref().unwrap(), &re_secret, false, None);
        assert_eq!(all_p1.len(), 2);
        assert!(all_p1[0].invisible_draw);
        assert!(!all_p1[0].rects.is_empty());
        assert!(!all_p1[1].invisible_draw);

        // skip_hidden filters out the 3 Tr invisible OCR match.
        let visible_p1 = find_matches_on_page(pages[1].as_ref().unwrap(), &re_secret, true, None);
        assert_eq!(visible_p1.len(), 1);
        assert!(!visible_p1[0].invisible_draw);

        // Case-sensitive and regex modes work; invalid regex returns Err.
        let mut cache = ActivePdfSearchCache::new(PathBuf::from("test.pdf"));
        let cs = cache
            .query_or_compute(
                &pages,
                "hello",
                PdfSearchOptions { case_sensitive: true, ..PdfSearchOptions::default() },
                SEARCH_COUNT_CAP,
            )
            .unwrap();
        assert_eq!(cs.total, 0);

        let rx = cache
            .query_or_compute(
                &pages,
                r"H\w+\s+World",
                PdfSearchOptions { regex: true, ..PdfSearchOptions::default() },
                SEARCH_COUNT_CAP,
            )
            .unwrap();
        assert_eq!(rx.total, 1);
        assert!(!rx.capped);
        assert_eq!(rx.next_matching_page(&pages, false, 0, true), Some(0));

        assert!(
            compile_search_regex(
                "[unclosed",
                PdfSearchOptions { regex: true, ..PdfSearchOptions::default() },
            )
            .is_err()
        );
    }

    #[test]
    fn broad_auto_regex_detection_and_capped_count_with_unbounded_page_lookup() {
        assert!(is_broad_auto_regex("."));
        assert!(is_broad_auto_regex("a"));
        assert!(is_broad_auto_regex(".*"));
        assert!(is_broad_auto_regex(".+"));
        assert!(is_broad_auto_regex("^.*$"));
        assert!(is_broad_auto_regex("^$"));
        assert!(!is_broad_auto_regex(""));
        assert!(!is_broad_auto_regex("ab"));
        assert!(!is_broad_auto_regex("a.*b"));
        assert!(!is_broad_auto_regex(r"\d+"));

        let pdf_bytes = build_text_pdf(&[
            "BT /F1 12 Tf 10 80 Td (aaaaaaaaaa) Tj ET",
            "BT /F1 12 Tf 10 80 Td (bbbbbbbbbb) Tj ET",
            "BT /F1 12 Tf 10 80 Td (cccccccccc) Tj ET",
        ]);
        let doc = crate::pdf_render::parse_pdf(pdf_bytes).unwrap();
        let pages = vec![
            extract_page_text_from_doc(&doc, 0),
            extract_page_text_from_doc(&doc, 1),
            extract_page_text_from_doc(&doc, 2),
        ];

        let mut cache = ActivePdfSearchCache::new(PathBuf::from("dots.pdf"));
        let entry = cache
            .query_or_compute(
                &pages,
                ".",
                PdfSearchOptions { regex: true, ..PdfSearchOptions::default() },
                12,
            )
            .unwrap();
        // With cap=12, total stops at 12 (capped=true), leaving page 2 outside the CSR prefix.
        assert!(entry.capped);
        assert_eq!(entry.total, 12);
        assert_eq!(entry.global_index_1based(0, 0), Some(1));
        assert_eq!(entry.global_index_1based(2, 0), None);

        // Yet next_matching_page still finds page 2 seamlessly (unlimited stepping).
        assert_eq!(entry.next_matching_page(&pages, false, 2, true), Some(2));
        assert_eq!(entry.next_matching_page(&pages, false, 2, false), Some(2));
    }

    #[test]
    fn low_contrast_detection_catches_white_on_white_and_keeps_visible_text_normal() {
        let rect = [NormRect { x0: 0.1, y0: 0.1, x1: 0.9, y1: 0.9 }];

        // Uniform white-on-white image => low contrast.
        let white = egui::ColorImage::new([32, 32], vec![egui::Color32::WHITE; 32 * 32]);
        assert!(is_match_low_contrast(&white, &rect));

        // White background with dark ink pixel => visible contrast.
        let mut ink_pixels = vec![egui::Color32::WHITE; 32 * 32];
        ink_pixels[16 * 32 + 16] = egui::Color32::BLACK;
        let with_ink = egui::ColorImage::new([32, 32], ink_pixels);
        assert!(!is_match_low_contrast(&with_ink, &rect));

        // Equal-luminance colored text (red on green) => visible channel contrast.
        let mut color_pixels = vec![egui::Color32::from_rgb(0, 128, 0); 32 * 32];
        color_pixels[16 * 32 + 16] = egui::Color32::from_rgb(180, 50, 0);
        let colored = egui::ColorImage::new([32, 32], color_pixels);
        assert!(!is_match_low_contrast(&colored, &rect));
    }

    #[test]
    fn extract_page_words_splits_on_spaces_and_visibility_transitions() {
        let pdf_bytes = build_text_pdf(&[
            "BT /F1 12 Tf 10 80 Td (Hello World) Tj 3 Tr 0 -30 Td (Hidden OCR) Tj ET",
        ]);
        let doc = crate::pdf_render::parse_pdf(pdf_bytes).unwrap();
        let page = extract_page_text_from_doc(&doc, 0).unwrap();
        let words = extract_page_words(&page);

        let pairs: Vec<(&str, bool)> =
            words.iter().map(|w| (w.text.as_str(), w.invisible_draw)).collect();
        assert_eq!(
            pairs,
            vec![("Hello", false), ("World", false), ("Hidden", true), ("OCR", true)]
        );
    }

    #[test]
    fn trigram_index_and_csr_match_cache_prune_parallel_scan_and_step_in_o1() {
        // Build 32 pages so the chunked Rayon parallel scan path (>= 16 candidates) is exercised.
        let streams: Vec<String> = (0..32)
            .map(|i| {
                if i == 3 {
                    "BT /F1 12 Tf 10 80 Td (Alpha v1.2.3 unique_needle) Tj ET".to_string()
                } else if i == 19 {
                    "BT /F1 12 Tf 10 80 Td (Beta UNIQUE_NEEDLE second) Tj ET".to_string()
                } else if i == 27 {
                    "BT /F1 12 Tf 10 80 Td (Gamma alternate_branch hit) Tj ET".to_string()
                } else {
                    format!("BT /F1 12 Tf 10 80 Td (Filler page number {i:02} common text) Tj ET")
                }
            })
            .collect();
        let stream_refs: Vec<&str> = streams.iter().map(String::as_str).collect();
        let doc = crate::pdf_render::parse_pdf(build_text_pdf(&stream_refs)).unwrap();
        let pages: Vec<Option<PageText>> =
            (0..32).map(|i| extract_page_text_from_doc(&doc, i)).collect();

        // Verify trigram candidate pruning narrows 32 pages down to exact candidates.
        let mut idx = PdfTrigramIndex::default();
        assert!(idx.sync_pages(&pages));
        assert!(!idx.sync_pages(&pages));

        let cands_sub = idx.candidate_pages("unique_needle", PdfSearchOptions::default()).unwrap();
        assert_eq!(cands_sub.iter().collect::<Vec<_>>(), vec![3, 19]);

        let cands_alt = idx
            .candidate_pages(
                r"v1\.2\.3|alternate_branch",
                PdfSearchOptions { regex: true, ..PdfSearchOptions::default() },
            )
            .unwrap();
        assert_eq!(cands_alt.iter().collect::<Vec<_>>(), vec![3, 27]);

        // Optional quantifier `foo?bar` drops optional `o`, keeps `bar`; `(?x)` falls back safely.
        assert_eq!(
            extract_regex_required_literal_branches("foo?bar", false),
            Some(vec![vec!["bar".to_string()]])
        );
        assert_eq!(extract_regex_required_literal_branches("(?x) foo", false), None);

        // Verify ActivePdfSearchCache caches CSR spans, hits O(1) on repeat queries, and uses
        // O(1) RoaringBitmap rank/select wrapping navigation.
        let mut cache = ActivePdfSearchCache::new(PathBuf::from("big.pdf"));
        let opts_rx = PdfSearchOptions { regex: true, ..PdfSearchOptions::default() };

        // Parallel scan across all 32 pages (`common` matches 29 filler pages).
        let common =
            cache.query_or_compute(&pages, "common", PdfSearchOptions::default(), 100).unwrap();
        assert_eq!(common.total, 29);
        assert!(!common.capped);
        assert_eq!(common.cached_span_count(), 29);
        assert_eq!(common.global_index_1based(0, 0), Some(1));
        assert_eq!(common.next_matching_page(&pages, false, 3, true), Some(4));
        assert_eq!(common.next_matching_page(&pages, false, 3, false), Some(2));
        assert_eq!(common.next_matching_page(&pages, false, 31, true), Some(31));
        assert_eq!(common.next_matching_page(&pages, false, 0, false), Some(0));

        // Repeat lookup hits LRU cache without recomputing.
        let before_computes = cache.compute_count;
        let common_again =
            cache.query_or_compute(&pages, "common", PdfSearchOptions::default(), 100).unwrap();
        assert_eq!(common_again.total, 29);
        assert_eq!(cache.compute_count, before_computes);

        // Regex alternation query caches exact matches and materializes rects from CSR spans.
        let alt =
            cache.query_or_compute(&pages, r"v1\.2\.3|alternate_branch", opts_rx, 100).unwrap();
        assert_eq!(alt.total, 2);
        assert_eq!(alt.global_index_1based(3, 0), Some(1));
        assert_eq!(alt.global_index_1based(27, 0), Some(2));
        assert_eq!(alt.next_matching_page(&pages, false, 0, true), Some(3));
        assert_eq!(alt.next_matching_page(&pages, false, 4, true), Some(27));
        assert_eq!(alt.next_matching_page(&pages, false, 28, true), Some(3));
        assert_eq!(alt.next_matching_page(&pages, false, 2, false), Some(27));
        let p27 = alt.page_matches(&pages, 27, false, None);
        assert_eq!(p27.len(), 1);
        assert!(!p27[0].rects.is_empty());

        // Capped parallel build stops at cap while still allowing lookup past the cap.
        let capped =
            cache.query_or_compute(&pages, "Filler", PdfSearchOptions::default(), 5).unwrap();
        assert!(capped.capped);
        assert_eq!(capped.total, 5);
        assert_eq!(capped.next_matching_page(&pages, false, 30, true), Some(30));
        assert_eq!(capped.page_matches(&pages, 30, false, None).len(), 1);
    }
}

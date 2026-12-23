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
use regex::{Regex, RegexBuilder};

/// Document-wide match count display threshold (`5000+`). Stepping still visits every match
/// across all pages without truncation.
pub const SEARCH_COUNT_CAP: usize = 5_000;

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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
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

/// Document-wide match count summary capped at [`SEARCH_COUNT_CAP`].
#[derive(Debug, Clone, Default)]
pub struct SearchCountSummary {
    /// Exact match count for pages counted before hitting the cap; `None` for pages beyond it.
    pub per_page: Vec<Option<usize>>,
    pub total: usize,
    pub capped: bool,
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
/// is available.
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
    for m in re.find_iter(&page.text) {
        if m.start() == m.end() {
            continue;
        }
        let first_span = page.spans.partition_point(|s| s.byte_end <= m.start());
        let mut raw_rects = Vec::new();
        let mut any_span = false;
        let mut all_invisible = true;

        for span in page.spans.get(first_span..).unwrap_or(&[]) {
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

/// Fast byte-level match counter across all extracted pages, stopping once `total > cap` so
/// broad patterns like `.` or `.*` never stall the UI.
#[must_use]
pub fn count_matches_capped(
    pages: &[Option<PageText>],
    re: &Regex,
    skip_hidden: bool,
    cap: usize,
) -> SearchCountSummary {
    let mut per_page = vec![None; pages.len()];
    let mut total = 0usize;
    let mut capped = false;

    for (page_idx, maybe_page) in pages.iter().enumerate() {
        let Some(page) = maybe_page else {
            if let Some(slot) = per_page.get_mut(page_idx) {
                *slot = Some(0);
            }
            continue;
        };
        if page.text.is_empty() {
            if let Some(slot) = per_page.get_mut(page_idx) {
                *slot = Some(0);
            }
            continue;
        }

        let mut page_count = 0usize;
        for m in re.find_iter(&page.text) {
            if m.start() == m.end() {
                continue;
            }
            if skip_hidden && span_is_all_invisible(page, m.start(), m.end()) {
                continue;
            }
            page_count = page_count.saturating_add(1);
            total = total.saturating_add(1);
            if total > cap {
                capped = true;
                total = cap;
                break;
            }
        }

        if capped {
            break;
        }
        if let Some(slot) = per_page.get_mut(page_idx) {
            *slot = Some(page_count);
        }
    }

    SearchCountSummary { per_page, total, capped }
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

/// Find the next (or previous) page index that contains at least one match, wrapping around the
/// document with no match-count limit.
#[must_use]
pub fn find_next_matching_page(
    pages: &[Option<PageText>],
    re: &Regex,
    skip_hidden: bool,
    start_page: usize,
    forward: bool,
) -> Option<usize> {
    let n = pages.len();
    if n == 0 {
        return None;
    }
    let start = start_page % n;
    for step in 0..n {
        let idx = if forward {
            (start.saturating_add(step)) % n
        } else {
            (start.saturating_add(n).saturating_sub(step)) % n
        };
        if let Some(Some(page)) = pages.get(idx)
            && page_has_match(page, re, skip_hidden)
        {
            return Some(idx);
        }
    }
    None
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
        let re_cs = compile_search_regex(
            "hello",
            PdfSearchOptions { case_sensitive: true, ..PdfSearchOptions::default() },
        )
        .unwrap();
        assert_eq!(count_matches_capped(&pages, &re_cs, false, SEARCH_COUNT_CAP).total, 0);

        let re_rx = compile_search_regex(
            r"H\w+\s+World",
            PdfSearchOptions { regex: true, ..PdfSearchOptions::default() },
        )
        .unwrap();
        let summary = count_matches_capped(&pages, &re_rx, false, SEARCH_COUNT_CAP);
        assert_eq!(summary.total, 1);
        assert!(!summary.capped);
        assert_eq!(find_next_matching_page(&pages, &re_rx, false, 0, true), Some(0));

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

        let re_dot = compile_search_regex(
            ".",
            PdfSearchOptions { regex: true, ..PdfSearchOptions::default() },
        )
        .unwrap();
        // With cap=12, total stops at 12 (capped=true), leaving page 2 uncounted (`None`).
        let summary = count_matches_capped(&pages, &re_dot, false, 12);
        assert!(summary.capped);
        assert_eq!(summary.total, 12);
        assert_eq!(summary.per_page[0], Some(10));
        assert_eq!(summary.per_page[2], None);

        // Yet find_next_matching_page still finds page 2 seamlessly (unlimited stepping).
        assert_eq!(find_next_matching_page(&pages, &re_dot, false, 2, true), Some(2));
        assert_eq!(find_next_matching_page(&pages, &re_dot, false, 2, false), Some(2));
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
}

use std::sync::Arc;

use hayro::{
    RenderCache, RenderSettings,
    hayro_interpret::{InterpreterSettings, util::TransformExt},
    hayro_syntax::{
        Pdf,
        content::{TypedIter, ops::TypedInstruction},
        object::{
            Array, Dict, Name,
            dict::keys::{
                ANNOTS, AP, F, FORM, H, HEIGHT, IMAGE, MATRIX, RESOURCES, SUBTYPE, W, WIDTH,
            },
        },
        page::{A4, Page, Resources, Rotation},
    },
    kurbo::{Affine, Point},
    vello_cpu::{
        Pixmap, RasterizerSettings, RenderContext, Resources as VelloResources, TargetInit,
        color::palette::css::WHITE,
    },
};

use crate::configs::PdfConfig;

/// Maximum graphics-state save/restore depth tracked while probing a page.
const MAX_GSTATE_DEPTH: usize = 64;
/// Maximum nested Form XObject recursion depth while probing a page.
const MAX_FORM_DEPTH: usize = 8;
/// Relative off-axis tolerance for treating a transformed image as axis-aligned.
const AXIS_TOLERANCE: f64 = 1e-3;
/// Minimum fraction of the page width and height an image must cover to qualify as full-page.
const MIN_FULL_PAGE_COVERAGE: f64 = 0.90;
/// Maximum scale ratio deviation before switching anisotropic DPI images to uniform scaling.
const MAX_ANISOTROPIC_RATIO: f64 = 1.01;

const ANNOTATION_HIDDEN: u32 = 1 << 1;
const ANNOTATION_NO_VIEW: u32 = 1 << 5;

/// Computed rasterization target and scale factors for a PDF page.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PdfRenderPlan {
    pub width: u32,
    pub height: u32,
    pub x_scale: f64,
    pub y_scale: f64,
    pub native_image: bool,
}

#[derive(Clone, Copy)]
struct ProbeState {
    ctm: Affine,
    text_render_mode: i64,
}

#[derive(Clone, Copy)]
struct ImageCandidate {
    width: u32,
    height: u32,
    ctm: Affine,
}

/// Exact `f64` rendered page dimensions in PDF points after crop-box intersection and `/Rotate`.
fn page_render_dimensions_f64(page: &Page<'_>) -> (f64, f64) {
    let crop_box = page.intersected_crop_box();
    let (mut w, mut h) = if crop_box.width().abs() <= f64::from(f32::EPSILON)
        || crop_box.height().abs() <= f64::from(f32::EPSILON)
    {
        (A4.width(), A4.height())
    } else {
        (crop_box.width().max(1.0), crop_box.height().max(1.0))
    };

    if matches!(page.rotation(), Rotation::Horizontal | Rotation::FlippedHorizontal) {
        std::mem::swap(&mut w, &mut h);
    }

    (w, h)
}

/// Returns true if the page has any visible annotation with a renderable appearance stream (`/AP`).
fn has_visible_annotations(page: &Page<'_>) -> bool {
    let Some(annots) = page.raw().get::<Array<'_>>(ANNOTS) else {
        return false;
    };

    for annot in annots.filter_iter::<Dict<'_>>() {
        let flags = annot.get::<u32>(F).unwrap_or(0);
        if flags & (ANNOTATION_HIDDEN | ANNOTATION_NO_VIEW) != 0 {
            continue;
        }
        if annot.get::<Dict<'_>>(AP).is_some() {
            return true;
        }
    }

    false
}

fn image_dimensions(dict: &Dict<'_>) -> Option<(u32, u32)> {
    let w = dict.get::<u32>(W).or_else(|| dict.get::<u32>(WIDTH))?;
    let h = dict.get::<u32>(H).or_else(|| dict.get::<u32>(HEIGHT))?;
    if w == 0 || h == 0 {
        return None;
    }
    Some((w, h))
}

fn record_image(dict: &Dict<'_>, ctm: Affine, candidate: &mut Option<ImageCandidate>) -> bool {
    if candidate.is_some() {
        return false;
    }
    let Some((width, height)) = image_dimensions(dict) else {
        return false;
    };
    *candidate = Some(ImageCandidate { width, height, ctm });
    true
}

fn walk_operations<'a>(
    mut ops: TypedIter<'_>,
    resources: &Resources<'a>,
    state: &mut ProbeState,
    stack: &mut Vec<ProbeState>,
    candidate: &mut Option<ImageCandidate>,
    depth: usize,
) -> bool {
    while let Some(op) = ops.next() {
        match op {
            TypedInstruction::SaveState(_) => {
                if stack.len() >= MAX_GSTATE_DEPTH {
                    return false;
                }
                stack.push(*state);
            },
            TypedInstruction::RestoreState(_) => {
                if let Some(prev) = stack.pop() {
                    *state = prev;
                }
            },
            TypedInstruction::Transform(t) => {
                let coeffs = [
                    t.0.as_f64(),
                    t.1.as_f64(),
                    t.2.as_f64(),
                    t.3.as_f64(),
                    t.4.as_f64(),
                    t.5.as_f64(),
                ];
                if !coeffs.iter().all(|v| v.is_finite()) {
                    return false;
                }
                state.ctm *= Affine::new(coeffs);
            },
            TypedInstruction::TextRenderingMode(tr) => {
                state.text_render_mode = tr.0.as_i64();
            },
            TypedInstruction::ShowText(_)
            | TypedInstruction::NextLineAndShowText(_)
            | TypedInstruction::ShowTextWithParameters(_)
            | TypedInstruction::ShowTexts(_) => {
                // Mode 3 = invisible text (e.g. OCR layer); mode 7 = clip-only without painting.
                if state.text_render_mode != 3 && state.text_render_mode != 7 {
                    return false;
                }
            },
            TypedInstruction::StrokePath(_)
            | TypedInstruction::CloseAndStrokePath(_)
            | TypedInstruction::FillPathNonZero(_)
            | TypedInstruction::FillPathNonZeroCompatibility(_)
            | TypedInstruction::FillPathEvenOdd(_)
            | TypedInstruction::FillAndStrokeNonZero(_)
            | TypedInstruction::FillAndStrokeEvenOdd(_)
            | TypedInstruction::CloseFillAndStrokeNonZero(_)
            | TypedInstruction::CloseFillAndStrokeEvenOdd(_)
            | TypedInstruction::Shading(_) => {
                return false;
            },
            TypedInstruction::InlineImage(inline) => {
                if !record_image(inline.0.dict(), state.ctm, candidate) {
                    return false;
                }
            },
            TypedInstruction::XObject(xobj) => {
                let Some(stream) = resources.get_x_object(xobj.0) else {
                    return false;
                };
                let dict = stream.dict();
                match dict.get::<Name<'_>>(SUBTYPE).as_deref() {
                    Some(IMAGE) => {
                        if !record_image(dict, state.ctm, candidate) {
                            return false;
                        }
                    },
                    Some(FORM) => {
                        if depth >= MAX_FORM_DEPTH {
                            return false;
                        }
                        let Ok(decoded) = stream.decoded_data() else {
                            return false;
                        };
                        let coeffs =
                            dict.get::<[f64; 6]>(MATRIX).unwrap_or([1.0, 0.0, 0.0, 1.0, 0.0, 0.0]);
                        if !coeffs.iter().all(|v| v.is_finite()) {
                            return false;
                        }
                        let form_resources = dict.get::<Dict<'a>>(RESOURCES).map(Resources::new);
                        let saved_state = *state;
                        let saved_stack_len = stack.len();
                        state.ctm *= Affine::new(coeffs);
                        let ok = walk_operations(
                            TypedIter::new(decoded.as_ref()),
                            form_resources.as_ref().unwrap_or(resources),
                            state,
                            stack,
                            candidate,
                            depth + 1,
                        );
                        stack.truncate(saved_stack_len);
                        *state = saved_state;
                        if !ok {
                            return false;
                        }
                    },
                    _ => return false,
                }
            },
            _ => {},
        }
    }

    true
}

/// If `page` contains only a single axis-aligned full-page raster image (plus optional clipping,
/// marked content, Form XObject wrappers, or invisible OCR text), returns the `(x_scale, y_scale)`
/// needed to render at the image's native pixel density.
fn detect_single_full_page_image(page: &Page<'_>, page_w: f64, page_h: f64) -> Option<(f64, f64)> {
    if has_visible_annotations(page) {
        return None;
    }

    let mut state =
        ProbeState { ctm: page.initial_transform(true).to_kurbo(), text_render_mode: 0 };
    let mut stack = Vec::with_capacity(8);
    let mut candidate: Option<ImageCandidate> = None;

    if !walk_operations(
        page.typed_operations(),
        page.resources(),
        &mut state,
        &mut stack,
        &mut candidate,
        0,
    ) {
        return None;
    }

    let cand = candidate?;

    let p00 = cand.ctm * Point::new(0.0, 0.0);
    let p10 = cand.ctm * Point::new(1.0, 0.0);
    let p01 = cand.ctm * Point::new(0.0, 1.0);
    let p11 = cand.ctm * Point::new(1.0, 1.0);

    let vx = p10 - p00;
    let vy = p01 - p00;

    let (x_scale, y_scale) = if vx.x.abs() > 0.0
        && vy.y.abs() > 0.0
        && vx.y.abs() <= AXIS_TOLERANCE * vx.x.abs()
        && vy.x.abs() <= AXIS_TOLERANCE * vy.y.abs()
    {
        (f64::from(cand.width) / vx.x.abs(), f64::from(cand.height) / vy.y.abs())
    } else if vx.y.abs() > 0.0
        && vy.x.abs() > 0.0
        && vx.x.abs() <= AXIS_TOLERANCE * vx.y.abs()
        && vy.y.abs() <= AXIS_TOLERANCE * vy.x.abs()
    {
        // 90° or 270° right-angle rotation: image Y maps to page X, image X maps to page Y.
        (f64::from(cand.height) / vy.x.abs(), f64::from(cand.width) / vx.y.abs())
    } else {
        return None;
    };

    if !x_scale.is_finite() || !y_scale.is_finite() || x_scale <= 0.0 || y_scale <= 0.0 {
        return None;
    }

    let min_x = p00.x.min(p10.x).min(p01.x).min(p11.x);
    let max_x = p00.x.max(p10.x).max(p01.x).max(p11.x);
    let min_y = p00.y.min(p10.y).min(p01.y).min(p11.y);
    let max_y = p00.y.max(p10.y).max(p01.y).max(p11.y);

    let inter_w = (max_x.min(page_w) - min_x.max(0.0)).max(0.0);
    let inter_h = (max_y.min(page_h) - min_y.max(0.0)).max(0.0);

    if inter_w < MIN_FULL_PAGE_COVERAGE * page_w || inter_h < MIN_FULL_PAGE_COVERAGE * page_h {
        return None;
    }

    let ratio = x_scale / y_scale;
    if (1.0 / MAX_ANISOTROPIC_RATIO..=MAX_ANISOTROPIC_RATIO).contains(&ratio) {
        Some((x_scale, y_scale))
    } else {
        // Anisotropic image DPI (e.g. 200x100 fax): preserve visual page aspect ratio without
        // downsampling the sharper axis.
        let uniform = x_scale.max(y_scale);
        Some((uniform, uniform))
    }
}

/// Compute target pixel dimensions and transform scale factors for `page` under `config`.
pub fn plan_page_render(page: &Page<'_>, config: PdfConfig) -> Result<PdfRenderPlan, String> {
    let (page_w, page_h) = page_render_dimensions_f64(page);

    let (raw_x_scale, raw_y_scale, native_image) = if config.native_image_resolution
        && let Some((sx, sy)) = detect_single_full_page_image(page, page_w, page_h)
    {
        (sx, sy, true)
    } else {
        let s = config.effective_scale();
        (s, s, false)
    };

    let target_w_f = (page_w * raw_x_scale).round();
    let target_h_f = (page_h * raw_y_scale).round();

    if !target_w_f.is_finite() || !target_h_f.is_finite() || target_w_f < 1.0 || target_h_f < 1.0 {
        return Err("PDF page produced invalid render dimensions".to_string());
    }

    let max_dim = f64::from(u16::MAX);
    if target_w_f > max_dim || target_h_f > max_dim {
        return Err(format!(
            "PDF page dimensions {}x{} exceed maximum supported render size ({}x{})",
            target_w_f as u64,
            target_h_f as u64,
            u16::MAX,
            u16::MAX
        ));
    }

    let width = target_w_f as u32;
    let height = target_h_f as u32;
    let x_scale = f64::from(width) / page_w;
    let y_scale = f64::from(height) / page_h;

    Ok(PdfRenderPlan { width, height, x_scale, y_scale, native_image })
}

/// Return the planned rendered `(width, height)` of the first page of a PDF without rasterizing it.
pub fn pdf_first_page_resolution(bytes: &[u8], config: PdfConfig) -> Option<(u32, u32)> {
    let pdf = Pdf::new(Arc::new(bytes.to_vec())).ok()?;
    let first_page = pdf.pages().first()?;
    let plan = plan_page_render(first_page, config).ok()?;
    Some((plan.width, plan.height))
}

/// Parse raw PDF bytes into a reusable [`Pdf`] document.
pub fn parse_pdf(bytes: Vec<u8>) -> Result<Pdf, String> {
    Pdf::new(Arc::new(bytes)).map_err(|e| format!("PDF parse failed: {e:?}"))
}

/// Rasterize a specific 0-based page from an already-parsed [`Pdf`] document.
pub fn render_pdf_page_from_doc(
    pdf: &Pdf,
    page_index: usize,
    config: PdfConfig,
    mem_limit: u64,
) -> Result<image::DynamicImage, String> {
    let pages = pdf.pages();
    let Some(page) = pages.get(page_index) else {
        return Err(if pages.is_empty() {
            "PDF document has no pages or render failed".to_string()
        } else {
            format!("PDF page {} out of range (1..={})", page_index.saturating_add(1), pages.len())
        });
    };

    let plan = plan_page_render(page, config)?;
    let estimated_bytes =
        u64::from(plan.width).saturating_mul(u64::from(plan.height)).saturating_mul(4);
    if estimated_bytes > mem_limit {
        return Err(format!(
            "PDF page dimensions {}x{} exceed memory limit",
            plan.width, plan.height
        ));
    }

    let target_w = u16::try_from(plan.width)
        .map_err(|_| format!("PDF width {} exceeds u16::MAX", plan.width))?;
    let target_h = u16::try_from(plan.height)
        .map_err(|_| format!("PDF height {} exceeds u16::MAX", plan.height))?;

    let interpreter_settings = InterpreterSettings::default();
    let cache = RenderCache::new();
    let render_settings = RenderSettings::default();

    let mut ctx = RenderContext::new(target_w, target_h);
    let transform = Affine::scale_non_uniform(plan.x_scale, plan.y_scale)
        * page.initial_transform(true).to_kurbo();
    hayro::render_into(page, &cache, &interpreter_settings, &render_settings, &mut ctx, transform);
    ctx.flush();

    let mut pixmap = Pixmap::new(ctx.width(), ctx.height());
    ctx.render_with(
        &mut pixmap,
        &mut VelloResources::default(),
        RasterizerSettings { target_init: TargetInit::Clear(WHITE), ..Default::default() },
    );

    let width = u32::from(pixmap.width());
    let height = u32::from(pixmap.height());
    let raw_bytes: Vec<u8> = bytemuck::cast_slice(pixmap.data()).to_vec();

    image::RgbaImage::from_raw(width, height, raw_bytes)
        .map(image::DynamicImage::ImageRgba8)
        .ok_or_else(|| "PDF document has no pages or render failed".to_string())
}

/// Rasterize a specific 0-based page of a PDF according to `config` and `mem_limit`.
pub fn render_pdf_page(
    bytes: &[u8],
    page_index: usize,
    config: PdfConfig,
    mem_limit: u64,
) -> Result<image::DynamicImage, String> {
    let pdf = parse_pdf(bytes.to_vec())?;
    render_pdf_page_from_doc(&pdf, page_index, config, mem_limit)
}

/// Rasterize the first page of a PDF according to `config` and `mem_limit`.
pub fn render_pdf_first_page(
    bytes: &[u8],
    config: PdfConfig,
    mem_limit: u64,
) -> Result<image::DynamicImage, String> {
    render_pdf_page(bytes, 0, config, mem_limit)
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use super::*;

    /// Build a minimal valid PDF 1.4 byte buffer from numbered indirect object bodies.
    fn build_pdf(objects: &[Vec<u8>]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(b"%PDF-1.4\n");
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

    fn gray_image_obj(w: u32, h: u32, pixels: &[u8]) -> Vec<u8> {
        let mut obj = format!(
            "<< /Type /XObject /Subtype /Image /Width {w} /Height {h} /ColorSpace /DeviceGray /BitsPerComponent 8 /Interpolate false /Length {} >>\nstream\n",
            pixels.len()
        )
        .into_bytes();
        obj.extend_from_slice(pixels);
        obj.extend_from_slice(b"\nendstream");
        obj
    }

    fn stream_obj(dict_extra: &str, data: &[u8]) -> Vec<u8> {
        let mut obj = format!("<< {dict_extra} /Length {} >>\nstream\n", data.len()).into_bytes();
        obj.extend_from_slice(data);
        obj.extend_from_slice(b"\nendstream");
        obj
    }

    fn single_image_pdf(
        media_box: &str,
        extra_page_entries: &str,
        content: &str,
        img_w: u32,
        img_h: u32,
        pixels: &[u8],
    ) -> Vec<u8> {
        let objs = vec![
            b"<< /Type /Catalog /Pages 2 0 R >>".to_vec(),
            b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>".to_vec(),
            format!(
                "<< /Type /Page /Parent 2 0 R /MediaBox {media_box} {extra_page_entries} /Resources << /XObject << /Im0 5 0 R >> /Font << /F1 << /Type /Font /Subtype /Type1 /BaseFont /Helvetica >> >> >> /Contents 4 0 R >>"
            )
            .into_bytes(),
            stream_obj("", content.as_bytes()),
            gray_image_obj(img_w, img_h, pixels),
        ];
        build_pdf(&objs)
    }

    #[test]
    fn single_image_72_ppi_renders_at_exact_native_resolution_without_resampling() {
        let (w, h) = (32u32, 24u32);
        let mut pixels = Vec::with_capacity((w * h) as usize);
        for y in 0..h {
            for x in 0..w {
                pixels.push(if (x + y) % 2 == 0 { 0 } else { 255 });
            }
        }
        let pdf_bytes =
            single_image_pdf("[0 0 32 24]", "", "q 32 0 0 24 0 0 cm /Im0 Do Q", w, h, &pixels);

        let cfg = PdfConfig::default();
        assert_eq!(pdf_first_page_resolution(&pdf_bytes, cfg), Some((32, 24)));

        let rendered = render_pdf_first_page(&pdf_bytes, cfg, 64 * 1024 * 1024).unwrap();
        let rgba = rendered.to_rgba8();
        assert_eq!(rgba.dimensions(), (32, 24));

        // Verify sharp 1:1 checkerboard pixels without resampling blur.
        for y in 0..h {
            for x in 0..w {
                let expected = if (x + y) % 2 == 0 { 0 } else { 255 };
                let p = rgba.get_pixel(x, y);
                assert_eq!(p.0, [expected, expected, expected, 255], "mismatch at ({x}, {y})");
            }
        }
    }

    #[test]
    fn single_image_300_ppi_fractional_mediabox_avoids_off_by_one_truncation() {
        // 300x318 image at 300 PPI => 72.0 x 76.32 pt MediaBox.
        let (w, h) = (300u32, 318u32);
        let pixels = vec![128u8; (w * h) as usize];
        let pdf_bytes = single_image_pdf(
            "[0 0 72 76.32]",
            "",
            "q 72 0 0 76.32 0 0 cm /Im0 Do Q",
            w,
            h,
            &pixels,
        );

        let cfg = PdfConfig::default();
        assert_eq!(pdf_first_page_resolution(&pdf_bytes, cfg), Some((300, 318)));

        let rendered = render_pdf_first_page(&pdf_bytes, cfg, 64 * 1024 * 1024).unwrap();
        assert_eq!((rendered.width(), rendered.height()), (300, 318));
    }

    #[test]
    fn rotated_90_single_image_page_uses_swapped_native_dimensions() {
        let (w, h) = (40u32, 60u32);
        let pixels = vec![200u8; (w * h) as usize];
        let pdf_bytes = single_image_pdf(
            "[0 0 40 60]",
            "/Rotate 90",
            "q 40 0 0 60 0 0 cm /Im0 Do Q",
            w,
            h,
            &pixels,
        );

        let cfg = PdfConfig::default();
        assert_eq!(pdf_first_page_resolution(&pdf_bytes, cfg), Some((60, 40)));
        let rendered = render_pdf_first_page(&pdf_bytes, cfg, 64 * 1024 * 1024).unwrap();
        assert_eq!((rendered.width(), rendered.height()), (60, 40));
    }

    #[test]
    fn cropped_single_image_page_preserves_native_pixel_density() {
        // 100x80 image at 72 PPI, cropped to the right half [50 0 100 80].
        let (w, h) = (100u32, 80u32);
        let pixels = vec![180u8; (w * h) as usize];
        let pdf_bytes = single_image_pdf(
            "[0 0 100 80]",
            "/CropBox [50 0 100 80]",
            "q 100 0 0 80 0 0 cm /Im0 Do Q",
            w,
            h,
            &pixels,
        );

        let cfg = PdfConfig::default();
        assert_eq!(pdf_first_page_resolution(&pdf_bytes, cfg), Some((50, 80)));
    }

    #[test]
    fn single_image_inside_form_xobject_uses_native_resolution() {
        let (w, h) = (50u32, 40u32);
        let pixels = vec![220u8; (w * h) as usize];
        let objs = vec![
            b"<< /Type /Catalog /Pages 2 0 R >>".to_vec(),
            b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>".to_vec(),
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 50 40] /Resources << /XObject << /Fm0 5 0 R >> >> /Contents 4 0 R >>".to_vec(),
            stream_obj("", b"q /Fm0 Do Q"),
            stream_obj(
                "/Type /XObject /Subtype /Form /BBox [0 0 50 40] /Matrix [1 0 0 1 0 0] /Resources << /XObject << /Im0 6 0 R >> >>",
                b"q 50 0 0 40 0 0 cm /Im0 Do Q",
            ),
            gray_image_obj(w, h, &pixels),
        ];
        let pdf_bytes = build_pdf(&objs);

        let cfg = PdfConfig::default();
        assert_eq!(pdf_first_page_resolution(&pdf_bytes, cfg), Some((50, 40)));
    }

    #[test]
    fn invisible_ocr_text_allows_native_resolution_while_visible_text_uses_render_dpi() {
        let (w, h) = (80u32, 60u32);
        let pixels = vec![240u8; (w * h) as usize];

        let ocr_pdf = single_image_pdf(
            "[0 0 80 60]",
            "",
            "q 80 0 0 60 0 0 cm /Im0 Do Q BT /F1 12 Tf 3 Tr (OCR) Tj ET",
            w,
            h,
            &pixels,
        );
        assert_eq!(pdf_first_page_resolution(&ocr_pdf, PdfConfig::default()), Some((80, 60)));

        let visible_text_pdf = single_image_pdf(
            "[0 0 80 60]",
            "",
            "q 80 0 0 60 0 0 cm /Im0 Do Q BT /F1 12 Tf 0 Tr (Visible) Tj ET",
            w,
            h,
            &pixels,
        );
        // Default 144 DPI = 2.0x => 160x120.
        assert_eq!(
            pdf_first_page_resolution(&visible_text_pdf, PdfConfig::default()),
            Some((160, 120))
        );
        // Custom 216 DPI = 3.0x => 240x180.
        let cfg_216 = PdfConfig { render_dpi: 216.0, ..PdfConfig::default() };
        assert_eq!(pdf_first_page_resolution(&visible_text_pdf, cfg_216), Some((240, 180)));
    }

    #[test]
    fn vector_path_or_disabled_native_resolution_uses_configured_dpi() {
        let (w, h) = (80u32, 60u32);
        let pixels = vec![240u8; (w * h) as usize];

        // Clipping path + `n` (no paint) still qualifies as image-only.
        let clipped_pdf = single_image_pdf(
            "[0 0 80 60]",
            "",
            "q 0 0 80 60 re W n 80 0 0 60 0 0 cm /Im0 Do Q",
            w,
            h,
            &pixels,
        );
        assert_eq!(pdf_first_page_resolution(&clipped_pdf, PdfConfig::default()), Some((80, 60)));

        // Disabling native_image_resolution applies configured DPI.
        let cfg_72 =
            PdfConfig { render_dpi: 72.0, native_image_resolution: false, ..PdfConfig::default() };
        assert_eq!(pdf_first_page_resolution(&clipped_pdf, cfg_72), Some((80, 60)));
        let cfg_144 =
            PdfConfig { render_dpi: 144.0, native_image_resolution: false, ..PdfConfig::default() };
        assert_eq!(pdf_first_page_resolution(&clipped_pdf, cfg_144), Some((160, 120)));

        // Painted vector stroke disqualifies native image detection.
        let vector_pdf = single_image_pdf(
            "[0 0 80 60]",
            "",
            "q 80 0 0 60 0 0 cm /Im0 Do Q 0 0 m 80 60 l S",
            w,
            h,
            &pixels,
        );
        assert_eq!(pdf_first_page_resolution(&vector_pdf, PdfConfig::default()), Some((160, 120)));
    }

    #[test]
    fn anisotropic_dpi_image_uses_uniform_max_scale_for_square_pixels() {
        // 200x100 image mapped onto a 100x100 pt page (x_scale=2.0, y_scale=1.0).
        let (w, h) = (200u32, 100u32);
        let pixels = vec![100u8; (w * h) as usize];
        let pdf_bytes =
            single_image_pdf("[0 0 100 100]", "", "q 100 0 0 100 0 0 cm /Im0 Do Q", w, h, &pixels);
        assert_eq!(pdf_first_page_resolution(&pdf_bytes, PdfConfig::default()), Some((200, 200)));
    }

    #[test]
    fn memory_limit_is_enforced_before_rendering() {
        let (w, h) = (100u32, 100u32);
        let pixels = vec![0u8; (w * h) as usize];
        let pdf_bytes =
            single_image_pdf("[0 0 100 100]", "", "q 100 0 0 100 0 0 cm /Im0 Do Q", w, h, &pixels);
        // 100 * 100 * 4 = 40_000 bytes > 10_000 limit.
        let err = render_pdf_first_page(&pdf_bytes, PdfConfig::default(), 10_000).unwrap_err();
        assert!(err.contains("exceed memory limit"), "unexpected error: {err}");
    }

    #[test]
    fn multi_page_pdf_renders_distinct_pages_and_rejects_out_of_range() {
        let p0_pixels = vec![20u8; 24 * 16];
        let p1_pixels = vec![230u8; 32 * 20];
        let objs = vec![
            b"<< /Type /Catalog /Pages 2 0 R >>".to_vec(),
            b"<< /Type /Pages /Kids [3 0 R 6 0 R] /Count 2 >>".to_vec(),
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 24 16] /Resources << /XObject << /Im0 5 0 R >> >> /Contents 4 0 R >>".to_vec(),
            stream_obj("", b"q 24 0 0 16 0 0 cm /Im0 Do Q"),
            gray_image_obj(24, 16, &p0_pixels),
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 32 20] /Resources << /XObject << /Im0 8 0 R >> >> /Contents 7 0 R >>".to_vec(),
            stream_obj("", b"q 32 0 0 20 0 0 cm /Im0 Do Q"),
            gray_image_obj(32, 20, &p1_pixels),
        ];
        let pdf_bytes = build_pdf(&objs);

        let doc = parse_pdf(pdf_bytes).unwrap();
        assert_eq!(doc.pages().len(), 2);

        let cfg = PdfConfig::default();
        let img0 = render_pdf_page_from_doc(&doc, 0, cfg, 64 * 1024 * 1024).unwrap().to_rgba8();
        assert_eq!(img0.dimensions(), (24, 16));
        assert_eq!(img0.get_pixel(0, 0).0, [20, 20, 20, 255]);

        let img1 = render_pdf_page_from_doc(&doc, 1, cfg, 64 * 1024 * 1024).unwrap().to_rgba8();
        assert_eq!(img1.dimensions(), (32, 20));
        assert_eq!(img1.get_pixel(0, 0).0, [230, 230, 230, 255]);

        let err = render_pdf_page_from_doc(&doc, 2, cfg, 64 * 1024 * 1024).unwrap_err();
        assert!(err.contains("out of range"), "unexpected error: {err}");
    }
}

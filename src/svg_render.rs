use std::{borrow::Cow, io::Read, sync::Arc};

#[cfg(feature = "svg-text")]
use resvg::usvg::fontdb;
use resvg::{
    tiny_skia::{Pixmap, Transform},
    usvg::{ImageHrefResolver, Options, Size, Tree},
};

use crate::configs::SvgConfig;

/// Gzip magic header bytes used by `.svgz` files.
const GZIP_MAGIC: [u8; 2] = [0x1F, 0x8B];

/// Hard cap on uncompressed SVG XML payload size (64 MiB) to guard against gzip/XML bombs.
const MAX_SVG_UNCOMPRESSED_BYTES: usize = 64 * 1024 * 1024;

/// Hard cap on a single embedded `data:` URI image or nested SVG payload (32 MiB).
const MAX_EMBEDDED_DATA_BYTES: usize = 32 * 1024 * 1024;

/// Maximum XML element nesting depth allowed while parsing an SVG.
const MAX_SVG_NESTING_DEPTH: u32 = 256;

/// Computed rasterization target dimensions and scale factors for an SVG document.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SvgRenderPlan {
    pub width: u32,
    pub height: u32,
    pub x_scale: f32,
    pub y_scale: f32,
}

#[cfg(feature = "svg-text")]
struct CachedSystemFonts {
    db: Arc<fontdb::Database>,
    default_family: Option<String>,
}

#[cfg(feature = "svg-text")]
fn system_fonts() -> &'static CachedSystemFonts {
    static SVG_FONTS: std::sync::OnceLock<CachedSystemFonts> = std::sync::OnceLock::new();
    SVG_FONTS.get_or_init(|| {
        let mut db = fontdb::Database::new();
        db.load_system_fonts();

        let preferred = [
            fontdb::Family::SansSerif,
            fontdb::Family::Serif,
            fontdb::Family::Name("Times New Roman"),
        ];
        let mut default_family = preferred.iter().find_map(|family| {
            let query = fontdb::Query { families: &[*family], ..fontdb::Query::default() };
            db.query(&query)?;
            let resolved = db.family_name(family);
            (!resolved.is_empty()).then(|| resolved.to_owned())
        });

        if default_family.is_none() {
            default_family = db.faces().find_map(|face| {
                face.families.first().map(|(name, _)| name.clone()).filter(|name| !name.is_empty())
            });
        }

        CachedSystemFonts { db: Arc::new(db), default_family }
    })
}

/// Decompress gzipped `.svgz` bytes with a strict upper bound on output bytes.
fn decompress_gzip_bounded(bytes: &[u8], max_bytes: usize) -> Result<Vec<u8>, String> {
    let limit = (max_bytes as u64).saturating_add(1);
    let mut decoder = flate2::read::GzDecoder::new(bytes).take(limit);
    let initial_cap = bytes.len().saturating_mul(2).min(max_bytes).min(1024 * 1024);
    let mut out = Vec::new();
    out.try_reserve(initial_cap)
        .map_err(|_| "SVGZ decompression failed: out of memory".to_string())?;
    decoder.read_to_end(&mut out).map_err(|e| format!("SVGZ gzip decompression failed: {e}"))?;
    if out.len() > max_bytes {
        return Err(format!("SVGZ decompressed size exceeds {max_bytes} byte limit"));
    }
    Ok(out)
}

/// Decode raw `.svg` or gzipped `.svgz` bytes into a bounded UTF-8 XML string.
fn decode_svg_utf8(bytes: &[u8], max_bytes: usize) -> Result<Cow<'_, str>, String> {
    if bytes.is_empty() {
        return Err("SVG file is empty".to_string());
    }
    if bytes.starts_with(&GZIP_MAGIC) {
        let decompressed = decompress_gzip_bounded(bytes, max_bytes)?;
        let text = String::from_utf8(decompressed)
            .map_err(|_| "SVGZ payload is not valid UTF-8".to_string())?;
        Ok(Cow::Owned(text))
    } else {
        if bytes.len() > max_bytes {
            return Err(format!(
                "SVG input size {} bytes exceeds {max_bytes} byte limit",
                bytes.len()
            ));
        }
        let text =
            std::str::from_utf8(bytes).map_err(|_| "SVG payload is not valid UTF-8".to_string())?;
        Ok(Cow::Borrowed(text))
    }
}

/// Build hardened [`Options`] that blocks all local filesystem reads and caps embedded data.
fn build_svg_options() -> Options<'static> {
    let default_data = ImageHrefResolver::default_data_resolver();
    let bounded_data = Box::new(move |mime: &str, data: Arc<Vec<u8>>, opts: &Options| {
        if data.len() > MAX_EMBEDDED_DATA_BYTES {
            return None;
        }
        if matches!(mime, "image/svg+xml" | "text/plain") && data.starts_with(&GZIP_MAGIC) {
            let decompressed = decompress_gzip_bounded(&data, MAX_EMBEDDED_DATA_BYTES).ok()?;
            return default_data(mime, Arc::new(decompressed), opts);
        }
        default_data(mime, data, opts)
    });

    let options = Options {
        resources_dir: None,
        max_depth: MAX_SVG_NESTING_DEPTH,
        image_href_resolver: ImageHrefResolver {
            resolve_data: bounded_data,
            // Forbid arbitrary local file reads from untrusted SVG `<image xlink:href="...">`.
            resolve_string: Box::new(|_, _| None),
        },
        ..Options::default()
    };

    #[cfg(feature = "svg-text")]
    let options = {
        let mut options = options;
        let fonts = system_fonts();
        options.fontdb = Arc::clone(&fonts.db);
        if let Some(ref family) = fonts.default_family {
            options.font_family.clone_from(family);
        }
        options
    };

    options
}

/// Parse raw `.svg` or `.svgz` bytes into a [`Tree`] under hardened resource bounds.
fn parse_svg_tree(bytes: &[u8], mem_limit: u64) -> Result<Tree, String> {
    let max_xml_bytes = usize::try_from(mem_limit)
        .unwrap_or(MAX_SVG_UNCOMPRESSED_BYTES)
        .min(MAX_SVG_UNCOMPRESSED_BYTES);
    let xml = decode_svg_utf8(bytes, max_xml_bytes)?;
    let options = build_svg_options();
    Tree::from_str(&xml, &options).map_err(|e| format!("SVG parse failed: {e}"))
}

/// Compute target pixel dimensions and axis scale factors for an SVG of intrinsic `size`.
pub fn plan_svg_render(
    size: Size,
    config: SvgConfig,
    mem_limit: u64,
) -> Result<SvgRenderPlan, String> {
    let intrinsic_w = f64::from(size.width());
    let intrinsic_h = f64::from(size.height());
    if !intrinsic_w.is_finite()
        || !intrinsic_h.is_finite()
        || intrinsic_w <= 0.0
        || intrinsic_h <= 0.0
    {
        return Err("SVG produced invalid intrinsic dimensions".to_string());
    }

    let mut scale = config.effective_scale();
    let min_side = config.effective_min_side();
    let max_side = config.effective_max_side();

    let scaled_longest = (intrinsic_w * scale).max(intrinsic_h * scale);
    if !scaled_longest.is_finite() || scaled_longest <= 0.0 {
        return Err("SVG produced invalid scaled dimensions".to_string());
    }

    if min_side > 0 && scaled_longest < f64::from(min_side) {
        scale *= f64::from(min_side) / scaled_longest;
    }

    let clamped_longest = (intrinsic_w * scale).max(intrinsic_h * scale);
    if clamped_longest > f64::from(max_side) {
        scale *= f64::from(max_side) / clamped_longest;
    }

    let target_w_f = (intrinsic_w * scale).round();
    let target_h_f = (intrinsic_h * scale).round();
    if !target_w_f.is_finite() || !target_h_f.is_finite() || target_w_f < 1.0 || target_h_f < 1.0 {
        return Err("SVG produced invalid render dimensions".to_string());
    }

    let width = (target_w_f as u32).clamp(1, max_side);
    let height = (target_h_f as u32).clamp(1, max_side);

    let estimated_bytes = u64::from(width)
        .checked_mul(u64::from(height))
        .and_then(|px| px.checked_mul(4))
        .ok_or_else(|| "SVG render dimensions overflow memory calculation".to_string())?;
    if estimated_bytes > mem_limit {
        return Err(format!("SVG dimensions {width}x{height} exceed memory limit"));
    }

    let x_scale = (f64::from(width) / intrinsic_w) as f32;
    let y_scale = (f64::from(height) / intrinsic_h) as f32;
    if !x_scale.is_finite() || !y_scale.is_finite() || x_scale <= 0.0 || y_scale <= 0.0 {
        return Err("SVG produced invalid render scale".to_string());
    }

    Ok(SvgRenderPlan { width, height, x_scale, y_scale })
}

/// Return the planned rendered `(width, height)` of an SVG/SVGZ without rasterizing it.
pub fn svg_resolution(bytes: &[u8], config: SvgConfig, mem_limit: u64) -> Option<(u32, u32)> {
    let tree = parse_svg_tree(bytes, mem_limit).ok()?;
    let plan = plan_svg_render(tree.size(), config, mem_limit).ok()?;
    Some((plan.width, plan.height))
}

/// Rasterize an SVG or gzipped SVGZ buffer into an unpremultiplied RGBA8 [`image::DynamicImage`].
pub fn render_svg(
    bytes: &[u8],
    config: SvgConfig,
    mem_limit: u64,
) -> Result<image::DynamicImage, String> {
    let tree = parse_svg_tree(bytes, mem_limit)?;
    let plan = plan_svg_render(tree.size(), config, mem_limit)?;

    let mut pixmap = Pixmap::new(plan.width, plan.height)
        .ok_or_else(|| format!("SVG failed to allocate {}x{} pixmap", plan.width, plan.height))?;

    let transform = Transform::from_scale(plan.x_scale, plan.y_scale);
    resvg::render(&tree, transform, &mut pixmap.as_mut());

    let rgba_bytes = pixmap.take_demultiplied();
    image::RgbaImage::from_raw(plan.width, plan.height, rgba_bytes)
        .map(image::DynamicImage::ImageRgba8)
        .ok_or_else(|| "SVG rasterization produced an invalid pixel buffer".to_string())
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use image::GenericImageView;

    use super::*;

    const TEST_MEM_LIMIT: u64 = 256 * 1024 * 1024;

    fn gzip_bytes(raw: &[u8]) -> Vec<u8> {
        let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        enc.write_all(raw).expect("gzip write");
        enc.finish().expect("gzip finish")
    }

    #[test]
    fn renders_basic_svg_and_preserves_alpha() {
        let svg = br#"<svg xmlns="http://www.w3.org/2000/svg" width="100" height="50">
            <rect x="0" y="0" width="50" height="50" fill="rgb(255,0,0)" />
            <rect x="50" y="0" width="50" height="50" fill="rgb(0,128,255)" fill-opacity="0.5" />
        </svg>"#;

        let cfg = SvgConfig { render_scale: 1.0, min_render_side: 0, max_render_side: 8192 };
        assert_eq!(svg_resolution(svg, cfg, TEST_MEM_LIMIT), Some((100, 50)));

        let img = render_svg(svg, cfg, TEST_MEM_LIMIT).expect("should render SVG");
        assert_eq!(img.dimensions(), (100, 50));

        // Left half: opaque red
        assert_eq!(img.get_pixel(25, 25).0, [255, 0, 0, 255]);

        // Right half: semi-transparent blue (unpremultiplied straight RGBA, not darkened)
        let [r, g, b, a] = img.get_pixel(75, 25).0;
        assert_eq!(r, 0);
        assert!((124..=132).contains(&g), "expected straight green ~128, got {g}");
        assert!((250..=255).contains(&b), "expected straight blue ~255, got {b}");
        assert!((125..=131).contains(&a), "expected alpha ~128, got {a}");
    }

    #[test]
    fn renders_svgz_gzip_payload() {
        let svg = br#"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64">
            <rect width="64" height="64" fill="rgb(0,200,50)" />
        </svg>"#;
        let svgz = gzip_bytes(svg);

        let cfg = SvgConfig { render_scale: 1.0, min_render_side: 0, max_render_side: 8192 };
        assert_eq!(svg_resolution(&svgz, cfg, TEST_MEM_LIMIT), Some((64, 64)));

        let img = render_svg(&svgz, cfg, TEST_MEM_LIMIT).expect("should render SVGZ");
        assert_eq!(img.dimensions(), (64, 64));
        assert_eq!(img.get_pixel(32, 32).0, [0, 200, 50, 255]);
    }

    #[test]
    fn upscales_small_svg_to_min_render_side_and_scales_down_huge_viewbox() {
        let small = br#"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 12">
            <rect width="24" height="12" fill="blue" />
        </svg>"#;

        let default_cfg = SvgConfig::default();
        assert_eq!(svg_resolution(small, default_cfg, TEST_MEM_LIMIT), Some((512, 256)));

        let scaled_cfg = SvgConfig { render_scale: 2.0, min_render_side: 0, max_render_side: 8192 };
        assert_eq!(svg_resolution(small, scaled_cfg, TEST_MEM_LIMIT), Some((48, 24)));

        let huge = br#"<svg xmlns="http://www.w3.org/2000/svg" width="40000" height="20000">
            <rect width="40000" height="20000" fill="green" />
        </svg>"#;
        let capped_cfg = SvgConfig { render_scale: 1.0, min_render_side: 0, max_render_side: 1024 };
        assert_eq!(svg_resolution(huge, capped_cfg, TEST_MEM_LIMIT), Some((1024, 512)));
        let img = render_svg(huge, capped_cfg, TEST_MEM_LIMIT).expect("huge SVG should scale down");
        assert_eq!(img.dimensions(), (1024, 512));
    }

    #[test]
    fn rejects_memory_limit_exceeded_without_panicking() {
        let svg = br#"<svg xmlns="http://www.w3.org/2000/svg" width="400" height="400">
            <rect width="400" height="400" fill="black" />
        </svg>"#;
        let cfg = SvgConfig { render_scale: 1.0, min_render_side: 0, max_render_side: 8192 };
        // 400*400*4 = 640_000 bytes > 100_000 limit
        let err = render_svg(svg, cfg, 100_000).unwrap_err();
        assert!(err.contains("memory limit"), "unexpected error: {err}");
    }

    #[test]
    fn rejects_gzip_decompression_bomb() {
        // Compress a 256 KiB payload of spaces, then enforce a small mem_limit (16 KiB)
        let payload = vec![b' '; 256 * 1024];
        let gz = gzip_bytes(&payload);
        let err = render_svg(&gz, SvgConfig::default(), 16 * 1024).unwrap_err();
        assert!(err.contains("exceeds"), "expected bounded decompression error, got: {err}");
    }

    #[test]
    fn blocks_local_filesystem_image_href() {
        let dir = tempfile::tempdir().expect("tempdir");
        let secret_png = dir.path().join("secret.png");
        let red = image::RgbImage::from_pixel(16, 16, image::Rgb([255, 0, 0]));
        red.save(&secret_png).expect("save png");

        let svg = format!(
            r#"<svg xmlns="http://www.w3.org/2000/svg" xmlns:xlink="http://www.w3.org/1999/xlink" width="16" height="16">
                <image width="16" height="16" xlink:href="{}" />
            </svg>"#,
            secret_png.display()
        );
        let cfg = SvgConfig { render_scale: 1.0, min_render_side: 0, max_render_side: 8192 };
        let img = render_svg(svg.as_bytes(), cfg, TEST_MEM_LIMIT).expect("should parse SVG");
        // Image must remain fully transparent because local file resolution is disabled.
        assert_eq!(img.get_pixel(8, 8).0, [0, 0, 0, 0]);
    }

    #[test]
    fn rejects_malformed_empty_and_zero_dimension_inputs() {
        let cfg = SvgConfig::default();
        assert!(render_svg(b"", cfg, TEST_MEM_LIMIT).is_err());
        assert!(render_svg(b"not xml at all", cfg, TEST_MEM_LIMIT).is_err());
        assert!(render_svg(&[0xFF, 0xFE, 0xFD], cfg, TEST_MEM_LIMIT).is_err());
        assert!(
            render_svg(
                br#"<svg xmlns="http://www.w3.org/2000/svg" width="0" height="0"></svg>"#,
                cfg,
                TEST_MEM_LIMIT
            )
            .is_err()
        );
    }

    #[cfg(feature = "svg-text")]
    #[test]
    fn renders_text_element_when_svg_text_enabled() {
        let svg = br#"<svg xmlns="http://www.w3.org/2000/svg" width="200" height="80">
            <rect width="200" height="80" fill="white" />
            <text x="10" y="55" font-size="40" fill="black">SVG</text>
        </svg>"#;
        let cfg = SvgConfig { render_scale: 1.0, min_render_side: 0, max_render_side: 8192 };
        let img = render_svg(svg, cfg, TEST_MEM_LIMIT).expect("should render SVG with text");
        assert_eq!(img.dimensions(), (200, 80));

        // If any system font is installed, text glyphs must draw non-white pixels.
        if !system_fonts().db.is_empty() {
            let has_dark_pixel = img.to_rgba8().pixels().any(|p| p.0[0] < 128 && p.0[3] > 0);
            assert!(has_dark_pixel, "expected <text> glyphs to render when system fonts exist");
        }
    }
}

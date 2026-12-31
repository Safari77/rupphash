use std::path::Path;

use eframe::egui;

pub(super) fn dynamic_image_to_egui(img: image::DynamicImage) -> egui::ColorImage {
    let rgba = img.to_rgba8();
    egui::ColorImage::from_rgba_unmultiplied(
        [rgba.width() as usize, rgba.height() as usize],
        rgba.as_raw(),
    )
}

/// Fallback: Manually carve out the largest embedded JPEG (PreviewImage)
/// using EXIF/TIFF tags when the RAW decoder completely fails to open the file.
pub(super) fn extract_biggest_exif_preview(
    path: &Path,
    bytes: &[u8],
) -> Option<(egui::ColorImage, u8)> {
    let mut cursor = std::io::Cursor::new(bytes);
    let reader = exif::Reader::new().read_from_container(&mut cursor).ok()?;

    let mut best_offset = 0usize;
    let mut max_length = 0usize;
    let mut best_ifd = exif::In::PRIMARY;

    // Iterate through ALL fields across ALL Image File Directories (IFDs)
    for field in reader.fields() {
        if field.tag == exif::Tag::JPEGInterchangeFormatLength {
            let length = match &field.value {
                exif::Value::Long(v) => match v.first() {
                    Some(&l) => l as usize,
                    None => continue,
                },
                exif::Value::Short(v) => match v.first() {
                    Some(&s) => s as usize,
                    None => continue,
                },
                _ => continue,
            };

            // If this is the biggest one we've seen, find its matching offset
            if length > max_length
                && let Some(offset_field) =
                    reader.get_field(exif::Tag::JPEGInterchangeFormat, field.ifd_num)
            {
                let offset = match &offset_field.value {
                    exif::Value::Long(v) => match v.first() {
                        Some(&l) => l as usize,
                        None => continue,
                    },
                    exif::Value::Short(v) => match v.first() {
                        Some(&s) => s as usize,
                        None => continue,
                    },
                    _ => continue,
                };

                if offset.checked_add(length).is_some_and(|end| end <= bytes.len()) {
                    max_length = length;
                    best_offset = offset;
                    best_ifd = field.ifd_num;
                }
            }
        }
    }

    let end = best_offset.checked_add(max_length)?;
    if max_length == 0 {
        return None;
    }

    // Parse orientation directly from the embedded JPEG bytes
    let jpeg_bytes = bytes.get(best_offset..end)?;
    let orientation = crate::exif_extract::get_orientation(Path::new(""), Some(jpeg_bytes));

    let img = image::load_from_memory(jpeg_bytes).ok()?;
    let rgb = img.to_rgb8();
    let (width, height) = rgb.dimensions();

    eprintln!(
        "[DEBUG] EXIF Fallback extracted thumbnail for {:?}:\n  \
         - IFD Source: {:?}\n  \
         - Byte Offset: {}\n  \
         - File Size: {} bytes\n  \
         - Resolution: {}x{}",
        path, best_ifd, best_offset, max_length, width, height
    );

    Some((egui::ColorImage::from_rgb([width as usize, height as usize], rgb.as_raw()), orientation))
}

/// Extract the best (largest) thumbnail from a RAW file
pub(super) fn extract_best_thumbnail(raw: &mut rsraw::RawImage) -> Option<(egui::ColorImage, u8)> {
    let thumbs = raw.extract_thumbs().ok()?;

    // Find the largest JPEG thumbnail
    let best_thumb = thumbs
        .into_iter()
        .filter(|t| matches!(t.format, rsraw::ThumbFormat::Jpeg))
        .max_by_key(|t| (t.width as u64).saturating_mul(t.height as u64))?;

    // Parse orientation directly from the JPEG thumbnail's EXIF data
    let orientation = crate::exif_extract::get_orientation(Path::new(""), Some(&best_thumb.data));

    // Decode JPEG thumbnail using image crate
    let img = image::load_from_memory(&best_thumb.data).ok()?;
    let rgb = img.to_rgb8();
    let (width, height) = rgb.dimensions();

    Some((egui::ColorImage::from_rgb([width as usize, height as usize], rgb.as_raw()), orientation))
}

/// Apply EXIF orientation `1..=8` to a [`image::DynamicImage`].
fn apply_exif_orientation(img: image::DynamicImage, orientation: u8) -> image::DynamicImage {
    match orientation {
        2 => img.fliph(),
        3 => img.rotate180(),
        4 => img.flipv(),
        5 => img.rotate90().fliph(),
        6 => img.rotate90(),
        7 => img.rotate270().fliph(),
        8 => img.rotate270(),
        _ => img,
    }
}

/// Fast thumbnail decoder for dialog previews (respects EXIF orientation and extracts embedded
/// RAW previews before falling back to full decode).
pub(in crate::gui) fn load_preview_thumbnail(
    path: &Path,
    max_side: u32,
    pdf_config: crate::db::PdfConfig,
    svg_config: crate::db::SvgConfig,
) -> Result<egui::ColorImage, String> {
    let bytes = std::fs::read(path).map_err(|e| format!("Failed to read file: {e}"))?;
    let max_side = max_side.max(32);

    let is_raw = path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| crate::scanner::RAW_EXTS.iter().any(|&r| ext.eq_ignore_ascii_case(r)));

    let (dyn_img, orientation) = if is_raw {
        // Prefer fast embedded JPEG thumbnail for RAW files.
        let embedded = rsraw::RawImage::open(&bytes).ok().and_then(|mut raw| {
            let thumbs = raw.extract_thumbs().ok()?;
            let best = thumbs
                .into_iter()
                .filter(|t| matches!(t.format, rsraw::ThumbFormat::Jpeg))
                .max_by_key(|t| (t.width as u64).saturating_mul(t.height as u64))?;
            let orient = crate::exif_extract::get_orientation(Path::new(""), Some(&best.data));
            let decoded = image::load_from_memory(&best.data).ok()?;
            Some((decoded, orient))
        });

        if let Some(pair) = embedded {
            pair
        } else {
            let decoded =
                crate::scanner::load_image_fast_with_configs(path, &bytes, pdf_config, svg_config)?;
            let orient = if crate::scanner::orientation_baked_into_pixels(path) {
                1
            } else {
                crate::exif_extract::get_orientation(path, Some(&bytes))
            };
            (decoded, orient)
        }
    } else {
        let decoded =
            crate::scanner::load_image_fast_with_configs(path, &bytes, pdf_config, svg_config)?;
        let orient = if crate::scanner::orientation_baked_into_pixels(path) {
            1
        } else {
            crate::exif_extract::get_orientation(path, Some(&bytes))
        };
        (decoded, orient)
    };

    let oriented = apply_exif_orientation(dyn_img, orientation);
    let (w, h) = (oriented.width(), oriented.height());
    let resized = if w > max_side || h > max_side {
        oriented.thumbnail(max_side, max_side)
    } else {
        oriented
    };
    Ok(dynamic_image_to_egui(resized))
}

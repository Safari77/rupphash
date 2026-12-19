use std::{path::Path, time::Duration};

use eframe::egui;

use super::types::MAX_TEXTURE_SIDE;

/// Check if a WebP file contains animation by looking for the ANIM chunk in RIFF header
pub(super) fn is_animated_webp(bytes: &[u8]) -> bool {
    // WebP files start with RIFF....WEBP
    if bytes.get(0..4) != Some(b"RIFF".as_slice()) || bytes.get(8..12) != Some(b"WEBP".as_slice()) {
        return false;
    }
    // VP8X extended header at offset 12, flags byte at offset 20
    // Bit 1 (0x02) of flags indicates animation
    if bytes.get(12..16) == Some(b"VP8X".as_slice())
        && let Some(&flags) = bytes.get(20)
    {
        return flags & 0x02 != 0;
    }
    false
}

/// Check if a GIF file contains multiple frames (animation).
/// Asks the GIF decoder for frames and reports animation when a second frame
/// exists. Lazily decodes at most two frames, so it stays cheap on stills.
pub(super) fn is_animated_gif(bytes: &[u8]) -> bool {
    use image::{AnimationDecoder, codecs::gif::GifDecoder};

    // GIF87a / GIF89a header is 6 bytes
    if bytes.len() < 10 || bytes.get(0..4) != Some(b"GIF8".as_slice()) {
        return false;
    }

    let Ok(decoder) = GifDecoder::new(std::io::Cursor::new(bytes)) else {
        return false;
    };
    // `into_frames()` is a lazy iterator: pull the first frame, then probe for a
    // second; a present second frame means the GIF is animated.
    let mut frames = decoder.into_frames();
    frames.next(); // first frame (None only for an empty/invalid GIF)
    frames.next().is_some()
}

/// Convert a slice of `image::Frame`s into egui ColorImages and durations,
/// resizing any frame that exceeds MAX_TEXTURE_SIDE.
fn convert_animation_frames(raw_frames: &[image::Frame]) -> (Vec<egui::ColorImage>, Vec<Duration>) {
    let mut frames = Vec::with_capacity(raw_frames.len());
    let mut durations = Vec::with_capacity(raw_frames.len());

    // Fastest frame rate we honour.
    const MAX_FPS: u64 = 240;
    const MIN_FRAME_US: u64 = 1_000_000 / MAX_FPS;
    const UNSPECIFIED_US: u64 = 100_000;

    for frame in raw_frames {
        let delay = frame.delay();
        let (numer, denom) = delay.numer_denom_ms();
        // numer/denom is a rational number of milliseconds, so work in
        // microseconds and round instead of truncating.
        let us = (numer as u64)
            .saturating_mul(1000)
            .saturating_add(denom as u64 / 2)
            .checked_div(denom as u64)
            .unwrap_or(UNSPECIFIED_US);
        let us = if us == 0 { UNSPECIFIED_US } else { us.max(MIN_FRAME_US) };
        durations.push(Duration::from_micros(us));

        let rgba = frame.buffer();
        let w = rgba.width() as usize;
        let h = rgba.height() as usize;
        if w == 0 || h == 0 {
            continue;
        }
        let mut color_image = egui::ColorImage::from_rgba_unmultiplied([w, h], rgba.as_raw());

        // Resize individual frames if they exceed texture limits
        if w > MAX_TEXTURE_SIDE || h > MAX_TEXTURE_SIDE {
            let scale = (MAX_TEXTURE_SIDE as f32) / (w.max(h) as f32);
            let new_w = ((w as f32 * scale).round() as usize).clamp(1, MAX_TEXTURE_SIDE);
            let new_h = ((h as f32 * scale).round() as usize).clamp(1, MAX_TEXTURE_SIDE);

            let pixel_type = fast_image_resize::PixelType::U8x4;
            if let Ok(src_image) = fast_image_resize::images::Image::from_vec_u8(
                w as u32,
                h as u32,
                color_image.as_raw().to_vec(),
                pixel_type,
            ) {
                let mut dst_image =
                    fast_image_resize::images::Image::new(new_w as u32, new_h as u32, pixel_type);
                let mut resizer = fast_image_resize::Resizer::new();
                if resizer
                    .resize(
                        &src_image,
                        &mut dst_image,
                        &fast_image_resize::ResizeOptions::default(),
                    )
                    .is_ok()
                {
                    // The resized bytes are already premultiplied Color32
                    color_image = egui::ColorImage::from_rgba_premultiplied(
                        [new_w, new_h],
                        dst_image.buffer(),
                    );
                }
            }
        }

        frames.push(color_image);
    }

    (frames, durations)
}

type DecodedAnimation = (Vec<egui::ColorImage>, Vec<Duration>, (u32, u32), u8);

/// Decode all frames from an animated WebP file using the image crate's decoder
pub(super) fn decode_animated_webp_frames(
    path: &Path,
    bytes: &[u8],
) -> Result<DecodedAnimation, String> {
    use image::{AnimationDecoder, ImageDecoder, codecs::webp::WebPDecoder};

    let orientation = crate::exif_extract::get_orientation(path, Some(bytes));

    let decoder = WebPDecoder::new(std::io::Cursor::new(bytes))
        .map_err(|e| format!("Failed to create WebP decoder: {}", e))?;

    let (img_w, img_h) = decoder.dimensions();
    let dims = (img_w, img_h);

    let raw_frames: Vec<image::Frame> = decoder
        .into_frames()
        .collect_frames()
        .map_err(|e| format!("Failed to decode animated WebP frames: {}", e))?;

    if raw_frames.is_empty() {
        return Err("Animated WebP has no frames".to_string());
    }

    let (frames, durations) = convert_animation_frames(&raw_frames);

    eprintln!(
        "[DEBUG] Decoded animated WebP {:?}: {} frames, dims={}x{}",
        path.file_name().unwrap_or_default(),
        frames.len(),
        dims.0,
        dims.1
    );

    Ok((frames, durations, dims, orientation))
}

/// Decode all frames from an animated GIF file using the image crate's decoder
pub(super) fn decode_animated_gif_frames(
    path: &Path,
    bytes: &[u8],
) -> Result<DecodedAnimation, String> {
    use image::{AnimationDecoder, ImageDecoder, codecs::gif::GifDecoder};

    let orientation = crate::exif_extract::get_orientation(path, Some(bytes));

    let decoder = GifDecoder::new(std::io::Cursor::new(bytes))
        .map_err(|e| format!("Failed to create GIF decoder: {}", e))?;

    let (img_w, img_h) = decoder.dimensions();
    let dims = (img_w, img_h);

    let raw_frames: Vec<image::Frame> = decoder
        .into_frames()
        .collect_frames()
        .map_err(|e| format!("Failed to decode animated GIF frames: {}", e))?;

    if raw_frames.is_empty() {
        return Err("Animated GIF has no frames".to_string());
    }

    let (frames, durations) = convert_animation_frames(&raw_frames);

    eprintln!(
        "[DEBUG] Decoded animated GIF {:?}: {} frames, dims={}x{}",
        path.file_name().unwrap_or_default(),
        frames.len(),
        dims.0,
        dims.1
    );

    Ok((frames, durations, dims, orientation))
}

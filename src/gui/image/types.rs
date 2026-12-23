use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};

use eframe::egui;

pub const MAX_TEXTURE_SIDE: usize = 8192;

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub(in crate::gui) enum ViewMode {
    #[default]
    FitWindow,
    FitWidth,
    FitHeight,
    ManualZoom(f32),
}

#[derive(Clone, Copy)]
pub(in crate::gui) struct GroupViewState {
    pub(in crate::gui) mode: ViewMode,
    pub(in crate::gui) pan_center: egui::Pos2,
}

/// Histogram, dominant-colour palette and frosted backdrop, as produced by the
/// worker pool.
#[derive(Clone)]
pub struct HistPalette {
    pub hist_l: [u32; 256],
    pub hist_a: [u32; 256],
    pub hist_b: [u32; 256],
    pub palette: Vec<(egui::Color32, f32)>,
    /// Pre-blurred copy of the analysis thumbnail, stretched under the overlay.
    pub blur: egui::ColorImage,
}

/// Pixels for a texture with more than 8 bits per channel.
///
/// Both variants are filterable float formats that sample to `vec4<f32>`, so
/// they share one pipeline, one bind group layout and one shader — only the
/// format handed to `create_texture` differs.
pub enum DeepPixels {
    /// Packed 2:10:10:10 for `Rgb10a2Unorm`, 4 bytes per pixel. 10 bits of
    /// colour but only 2 of alpha, so opaque images only.
    Rgb10a2(Vec<u32>),
    /// Four `u16` per pixel for `Rgba16Unorm`, 8 bytes per pixel. Full 16-bit
    /// alpha, at double the VRAM. Needs the TEXTURE_FORMAT_16BIT_NORM feature.
    Rgba16(Vec<u16>),
}

/// What the GPU can actually do, resolved once at startup and shared with the
/// worker pool so it only packs formats that can be displayed.
#[derive(Default)]
pub struct DeepColorCaps {
    /// The swapchain is 10-bit, so a deep decode is worth producing at all.
    pub enabled: AtomicBool,
    /// The device has TEXTURE_FORMAT_16BIT_NORM, so `Rgba16Unorm` is usable.
    pub rgba16: AtomicBool,
}

impl DeepColorCaps {
    #[inline]
    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }
    #[inline]
    pub fn rgba16(&self) -> bool {
        self.rgba16.load(Ordering::Relaxed)
    }
}

/// Where the current image landed on screen this frame, and how quad space maps
/// to texture UV.
///
/// Stashed by `render_image_texture` so overlays drawn later in the frame — the
/// histogram's frosted backdrop — can work out which part of the picture is
/// behind them without redoing the layout.
#[derive(Clone, Copy)]
pub(in crate::gui) struct ImagePlacement {
    pub(in crate::gui) rect: egui::Rect,
    pub(in crate::gui) uv_mat: [f32; 4],
    pub(in crate::gui) uv_off: [f32; 2],
}

impl ImagePlacement {
    /// Screen point -> texture UV: the same mapping the blit's vertex shader
    /// applies, evaluated on the CPU for a handful of corners.
    pub(in crate::gui) fn uv_at(&self, p: egui::Pos2) -> egui::Pos2 {
        let qx = (p.x - self.rect.min.x) / self.rect.width().max(f32::EPSILON);
        let qy = (p.y - self.rect.min.y) / self.rect.height().max(f32::EPSILON);
        egui::pos2(
            self.uv_mat[0] * qx + self.uv_mat[1] * qy + self.uv_off[0],
            self.uv_mat[2] * qx + self.uv_mat[3] * qy + self.uv_off[1],
        )
    }

    /// Texture UV -> normalized visual quad coordinates `[0..1, 0..1]` (exact inverse of
    /// `uv_at`, using the orthogonality of the 90°-step/flip UV matrix).
    #[must_use]
    pub(in crate::gui) fn uv_to_quad(&self, u: f32, v: f32) -> egui::Pos2 {
        let du = u - self.uv_off[0];
        let dv = v - self.uv_off[1];
        egui::pos2(
            self.uv_mat[0] * du + self.uv_mat[2] * dv,
            self.uv_mat[1] * du + self.uv_mat[3] * dv,
        )
    }

    /// Map a normalized `[0..1]` texture UV rectangle into screen space, respecting rotation,
    /// flips, zoom, and pan.
    #[must_use]
    pub(in crate::gui) fn uv_rect_to_screen(
        &self,
        x0: f32,
        y0: f32,
        x1: f32,
        y1: f32,
    ) -> egui::Rect {
        let corners = [
            self.uv_to_quad(x0, y0),
            self.uv_to_quad(x1, y0),
            self.uv_to_quad(x0, y1),
            self.uv_to_quad(x1, y1),
        ];
        let mut min_x = f32::INFINITY;
        let mut max_x = f32::NEG_INFINITY;
        let mut min_y = f32::INFINITY;
        let mut max_y = f32::NEG_INFINITY;
        for c in corners {
            let sx = self.rect.min.x + c.x * self.rect.width();
            let sy = self.rect.min.y + c.y * self.rect.height();
            min_x = min_x.min(sx);
            max_x = max_x.max(sx);
            min_y = min_y.min(sy);
            max_y = max_y.max(sy);
        }
        egui::Rect::from_min_max(egui::pos2(min_x, min_y), egui::pos2(max_x, max_y))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImageLoadFailureKind {
    /// File could not be read due to permissions (e.g. mode 600 owned by another user).
    PermissionDenied,
    /// File appears incomplete or mid-write (premature EOF, empty, truncated).
    Transient,
    /// Non-transient failure (corrupt/unsupported format, missing file, etc.).
    Permanent,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageLoadFailure {
    pub kind: ImageLoadFailureKind,
    pub message: String,
}

impl ImageLoadFailure {
    pub(super) fn from_read_error(err: &std::io::Error) -> Self {
        let kind = match err.kind() {
            std::io::ErrorKind::PermissionDenied => ImageLoadFailureKind::PermissionDenied,
            std::io::ErrorKind::UnexpectedEof
            | std::io::ErrorKind::Interrupted
            | std::io::ErrorKind::WouldBlock => ImageLoadFailureKind::Transient,
            _ => ImageLoadFailureKind::Permanent,
        };
        Self { kind, message: format!("Failed to read file: {err}") }
    }

    pub(super) fn from_decode_error(message: String) -> Self {
        let lower = message.to_lowercase();
        let kind = if lower.contains("premature")
            || lower.contains("eof")
            || lower.contains("unexpected end")
            || lower.contains("0 bytes")
            || lower.contains("empty")
            || lower.contains("truncated")
        {
            ImageLoadFailureKind::Transient
        } else {
            ImageLoadFailureKind::Permanent
        };
        Self { kind, message }
    }
}

pub enum ImageLoadResult {
    Loaded(egui::ColorImage, (u32, u32), u8, [u8; 32], Option<i64>, Option<HistPalette>), /* image, resolution, orientation, content_hash, exif_timestamp, histogram+palette */
    /// Deep-colour variant of `Loaded`. `width`/`height` are the texture
    /// dimensions (possibly downscaled to MAX_TEXTURE_SIDE); `resolution` is
    /// the file's true resolution, as for `Loaded`.
    LoadedDeep {
        pixels: DeepPixels,
        width: u32,
        height: u32,
        resolution: (u32, u32),
        orientation: u8,
        content_hash: [u8; 32],
        exif_timestamp: Option<i64>,
        hist_palette: Option<HistPalette>,
    },
    AnimatedLoaded {
        frames: Vec<egui::ColorImage>,
        durations: Vec<Duration>,
        resolution: (u32, u32),
        orientation: u8,
        content_hash: [u8; 32],
        exif_timestamp: Option<i64>,
    },
    Failed(ImageLoadFailure),
}

/// Playback state for an animated image (e.g. animated WebP)
pub struct AnimationState {
    pub frames: Vec<egui::TextureHandle>,
    pub frame_durations: Vec<Duration>,
    pub current_frame: usize,
    pub last_frame_time: Instant,
}

impl Default for GroupViewState {
    fn default() -> Self {
        Self { mode: ViewMode::FitWindow, pan_center: egui::Pos2::new(0.5, 0.5) }
    }
}

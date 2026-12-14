use std::{
    borrow::Cow,
    f32::consts::PI,
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use crossbeam_channel::{Receiver, Sender, unbounded};
use eframe::egui;
use egui_wgpu::wgpu;
use fast_image_resize::{PixelType, ResizeOptions, Resizer, images::Image as FastImage};
use half::f16;
use oklab::{LinearRgb, Oklab, linear_srgb_to_oklab, oklab_to_linear_srgb};

use super::app::GuiApp;
use crate::{
    exif_types::{
        ExifValue, TAG_DERIVED_TIMESTAMP, TAG_GPS_LATITUDE, TAG_GPS_LONGITUDE, TAG_ORIENTATION,
    },
    image_features::ImageFeatures,
    img_debug, raw_exif, scanner,
    scanner::is_raw_ext,
};

pub const MAX_TEXTURE_SIDE: usize = 8192;

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub(super) enum ViewMode {
    #[default]
    FitWindow,
    FitWidth,
    FitHeight,
    ManualZoom(f32),
}

#[derive(Clone, Copy)]
pub(super) struct GroupViewState {
    pub(super) mode: ViewMode,
    pub(super) pan_center: egui::Pos2,
}

#[derive(Clone)]
pub struct CubeLut3d {
    pub name: String,
    pub size: u32,
    pub domain_min: [f32; 3],
    pub domain_max: [f32; 3],
    pub domain_scale: [f32; 3],
    pub data: Vec<[f32; 3]>,
}

impl std::fmt::Debug for CubeLut3d {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CubeLut3d")
            .field("name", &self.name)
            .field("size", &self.size)
            .field("data_len", &self.data.len())
            .field("domain_min", &self.domain_min)
            .field("domain_max", &self.domain_max)
            .finish()
    }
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

/// The pixel representation a decode produced.
///
/// Sources with more than 8 bits per channel go to a deep texture when the
/// swapchain can carry them; everything else stays on the 8-bit `ColorImage`
/// path that egui uploads for us.
pub(super) enum DecodedImage {
    Srgb8(egui::ColorImage),
    Deep { width: u32, height: u32, pixels: DeepPixels },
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

impl CubeLut3d {
    pub fn parse_file(path: &Path) -> Result<Self, String> {
        let content = fs::read_to_string(path)
            .map_err(|e| format!("Failed to read 3D LUT file {:?}: {}", path, e))?;
        let mut lut = Self::parse_str(&content)?;
        if let Some(filename) = path.file_name() {
            lut.name = filename.to_string_lossy().to_string();
        }
        Ok(lut)
    }

    pub fn parse_str(content: &str) -> Result<Self, String> {
        let name = String::new();
        let mut lut_size: Option<u32> = None;
        let mut domain_min = [0.0f32, 0.0, 0.0];
        let mut domain_max = [1.0f32, 1.0, 1.0];
        let mut data = Vec::new();

        for line in content.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }

            if trimmed.starts_with("LUT_1D_SIZE") {
                return Err("1D LUT formats are not supported; only 3D .cube format is supported."
                    .to_string());
            }

            if trimmed.starts_with("LUT_3D_SIZE") {
                let parts: Vec<&str> = trimmed.split_whitespace().collect();
                if let [_, size_str, ..] = parts.as_slice() {
                    let s = size_str
                        .parse::<u32>()
                        .map_err(|e| format!("Invalid LUT_3D_SIZE: {}", e))?;
                    if !(2..=256).contains(&s) {
                        return Err(format!(
                            "Invalid LUT_3D_SIZE {}; must be between 2 and 256.",
                            s
                        ));
                    }
                    lut_size = Some(s);
                }
                continue;
            }

            if trimmed.starts_with("DOMAIN_MIN") {
                let parts: Vec<&str> = trimmed.split_whitespace().collect();
                if let [_, s0, s1, s2, ..] = parts.as_slice() {
                    for (dst, s) in domain_min.iter_mut().zip([s0, s1, s2]) {
                        if let Ok(v) = s.parse::<f32>() {
                            *dst = v;
                        }
                    }
                }
                continue;
            }

            if trimmed.starts_with("DOMAIN_MAX") {
                let parts: Vec<&str> = trimmed.split_whitespace().collect();
                if let [_, s0, s1, s2, ..] = parts.as_slice() {
                    for (dst, s) in domain_max.iter_mut().zip([s0, s1, s2]) {
                        if let Ok(v) = s.parse::<f32>() {
                            *dst = v;
                        }
                    }
                }
                continue;
            }

            if trimmed.chars().next().is_some_and(|c| c.is_alphabetic()) {
                continue;
            }

            let parts: Vec<&str> = trimmed.split_whitespace().collect();
            if let [rs, gs, bs] = parts.as_slice() {
                let r = rs.parse::<f32>().map_err(|e| format!("Invalid float: {}", e))?;
                let g = gs.parse::<f32>().map_err(|e| format!("Invalid float: {}", e))?;
                let b = bs.parse::<f32>().map_err(|e| format!("Invalid float: {}", e))?;
                // Keep stored output data untouched
                data.push([r, g, b]);
            }
        }

        let size =
            lut_size.ok_or_else(|| "Missing LUT_3D_SIZE header in .cube file".to_string())?;
        let expected_count = (size as usize)
            .checked_mul(size as usize)
            .and_then(|v| v.checked_mul(size as usize))
            .ok_or_else(|| "LUT_3D_SIZE overflow".to_string())?;
        if data.len() != expected_count {
            return Err(format!(
                "Malformed .cube file: expected {} points for LUT_3D_SIZE {}, found {}",
                expected_count,
                size,
                data.len()
            ));
        }

        let domain_scale = [
            if (domain_max[0] - domain_min[0]).abs() > 1e-6 {
                1.0 / (domain_max[0] - domain_min[0])
            } else {
                1.0
            },
            if (domain_max[1] - domain_min[1]).abs() > 1e-6 {
                1.0 / (domain_max[1] - domain_min[1])
            } else {
                1.0
            },
            if (domain_max[2] - domain_min[2]).abs() > 1e-6 {
                1.0 / (domain_max[2] - domain_min[2])
            } else {
                1.0
            },
        ];

        Ok(Self { name, size, domain_min, domain_max, domain_scale, data })
    }
}

pub struct LutGpuResource {
    pub name: String,
    pub bind_group: Arc<wgpu::BindGroup>,
    pub lut_size: u32,
    pub domain_min: [f32; 3],
    pub domain_scale: [f32; 3],
}

/// Rgba16Float's ~11-bit precision is finer than a quarter of a 10-bit output code step —
/// nothing the 10-bit pipeline can show is lost.
pub(super) const LUT_FORMAT: wgpu::TextureFormat = wgpu::TextureFormat::Rgba16Float;
const BYTES_PER_TEXEL: u32 = (4 * std::mem::size_of::<u16>()) as u32; // 8: four f16 components

/// Pack `lut.data` ([r, g, b] triples) into tightly packed RGBA16F texels.
/// Components are stored as raw f16 bit patterns (`u16`) so the slice can be
/// cast with plain `bytemuck` (no need for half's `bytemuck` feature).
fn pack_lut_rgba16f(lut: &CubeLut3d) -> Vec<u16> {
    let size = lut.size as usize;
    debug_assert_eq!(lut.data.len(), size.saturating_mul(size).saturating_mul(size));
    let one = f16::ONE.to_bits();
    let mut buf = Vec::with_capacity(lut.data.len().saturating_mul(4));
    for &[r, g, b] in &lut.data {
        buf.extend_from_slice(&[
            f16::from_f32(r).to_bits(),
            f16::from_f32(g).to_bits(),
            f16::from_f32(b).to_bits(),
            one,
        ]);
    }
    buf
}

pub fn upload_lut_to_gpu(rs: &egui_wgpu::RenderState, lut: &CubeLut3d) -> Option<LutGpuResource> {
    let renderer = rs.renderer.read();
    let pipe = renderer.callback_resources.get::<GpuImagePipeline>()?;

    let size = lut.size;
    let max_dim = rs.device.limits().max_texture_dimension_3d;
    let expected_len = (size as usize).checked_mul(size as usize)?.checked_mul(size as usize)?;
    if size < 2 || size > max_dim || lut.data.len() != expected_len {
        return None;
    }

    let extent = wgpu::Extent3d { width: size, height: size, depth_or_array_layers: size };
    let texture = rs.device.create_texture(&wgpu::TextureDescriptor {
        label: Some("phdupes_3d_lut_texture"),
        size: extent,
        mip_level_count: 1,
        sample_count: 1,
        dimension: wgpu::TextureDimension::D3,
        format: LUT_FORMAT,
        usage: wgpu::TextureUsages::TEXTURE_BINDING | wgpu::TextureUsages::COPY_DST,
        view_formats: &[],
    });

    let texels = pack_lut_rgba16f(lut);
    rs.queue.write_texture(
        wgpu::TexelCopyTextureInfo {
            texture: &texture,
            mip_level: 0,
            origin: wgpu::Origin3d::ZERO,
            aspect: wgpu::TextureAspect::All,
        },
        bytemuck::cast_slice(&texels),
        wgpu::TexelCopyBufferLayout {
            offset: 0,
            bytes_per_row: Some(size.saturating_mul(BYTES_PER_TEXEL)),
            rows_per_image: Some(size),
        },
        extent,
    );

    let view = texture.create_view(&wgpu::TextureViewDescriptor::default());
    let bind_group = rs.device.create_bind_group(&wgpu::BindGroupDescriptor {
        label: Some("phdupes_3d_lut_bind_group"),
        layout: &pipe.lut_layout,
        entries: &[wgpu::BindGroupEntry {
            binding: 0,
            resource: wgpu::BindingResource::TextureView(&view),
        }],
    });

    Some(LutGpuResource {
        name: lut.name.clone(),
        bind_group: Arc::new(bind_group),
        lut_size: size,
        domain_min: lut.domain_min,
        domain_scale: lut.domain_scale,
    })
}

// Shader & Uniform Definition with correct WGSL std140 layout
const IMAGE_SHADER_WGSL: &str = r#"
struct Uniforms {
    rect: vec4<f32>,
    uv_mat: vec4<f32>,
    uv_off: vec2<f32>,
    debug_mode: f32,
    lut_enabled: f32,
    lut_size: f32,
    lut_intensity: f32,
    inspect_mode: f32,
    exposure_ev: f32,
    domain_min: vec3<f32>,
    peaking_threshold: f32,
    domain_scale: vec3<f32>,
    _pad_ds: f32,
    peaking_color: vec3<f32>,
    diff_mode: f32,
    ref_uv_mat: vec4<f32>,
    ref_uv_off: vec2<f32>,
    ref_fit_scale: vec2<f32>,
    diff_gain: f32,
    diff_strength: f32,
    diff_threshold: f32,
    _pad_diff: f32,
};

@group(0) @binding(0) var<uniform> u: Uniforms;
@group(0) @binding(1) var samp: sampler;
@group(1) @binding(0) var tex: texture_2d<f32>;
@group(2) @binding(0) var lut_texture: texture_3d<f32>;
@group(3) @binding(0) var ref_tex: texture_2d<f32>;

struct VsOut {
    @builtin(position) pos: vec4<f32>,
    @location(0) uv: vec2<f32>,
    @location(1) q: vec2<f32>,
};

@vertex
fn vs_main(@builtin(vertex_index) vi: u32) -> VsOut {
    let q = vec2<f32>(f32(vi & 1u), f32((vi >> 1u) & 1u));
    var out: VsOut;
    out.pos = vec4<f32>(
        mix(u.rect.x, u.rect.z, q.x),
        mix(u.rect.y, u.rect.w, q.y),
        0.0,
        1.0,
    );
    out.uv = vec2<f32>(
        u.uv_mat.x * q.x + u.uv_mat.y * q.y + u.uv_off.x,
        u.uv_mat.z * q.x + u.uv_mat.w * q.y + u.uv_off.y,
    );
    out.q = q;
    return out;
}

fn load_lut(coord: vec3<i32>, max_dim: i32) -> vec3<f32> {
    let clamped = clamp(coord, vec3<i32>(0), vec3<i32>(max_dim - 1));
    return textureLoad(lut_texture, clamped, 0).rgb;
}

fn sample_lut_tetrahedral(color: vec3<f32>, lut_size: u32) -> vec3<f32> {
    let max_dim = i32(lut_size);
    let size_f = f32(max_dim - 1);
    let scaled = clamp(color, vec3<f32>(0.0), vec3<f32>(1.0)) * size_f;
    let base_idx = vec3<i32>(floor(scaled));
    let f = fract(scaled);
    let dx = f.x;
    let dy = f.y;
    let dz = f.z;

    let v000 = load_lut(base_idx, max_dim);
    let v111 = load_lut(base_idx + vec3<i32>(1, 1, 1), max_dim);

    if (dx >= dy) {
        if (dy >= dz) {
            let v100 = load_lut(base_idx + vec3<i32>(1, 0, 0), max_dim);
            let v110 = load_lut(base_idx + vec3<i32>(1, 1, 0), max_dim);
            return (1.0 - dx) * v000 + (dx - dy) * v100 + (dy - dz) * v110 + dz * v111;
        } else if (dx >= dz) {
            let v100 = load_lut(base_idx + vec3<i32>(1, 0, 0), max_dim);
            let v101 = load_lut(base_idx + vec3<i32>(1, 0, 1), max_dim);
            return (1.0 - dx) * v000 + (dx - dz) * v100 + (dz - dy) * v101 + dy * v111;
        } else {
            let v001 = load_lut(base_idx + vec3<i32>(0, 0, 1), max_dim);
            let v101 = load_lut(base_idx + vec3<i32>(1, 0, 1), max_dim);
            return (1.0 - dz) * v000 + (dz - dx) * v001 + (dx - dy) * v101 + dy * v111;
        }
    } else {
        if (dx >= dz) {
            let v010 = load_lut(base_idx + vec3<i32>(0, 1, 0), max_dim);
            let v110 = load_lut(base_idx + vec3<i32>(1, 1, 0), max_dim);
            return (1.0 - dy) * v000 + (dy - dx) * v010 + (dx - dz) * v110 + dz * v111;
        } else if (dy >= dz) {
            let v010 = load_lut(base_idx + vec3<i32>(0, 1, 0), max_dim);
            let v011 = load_lut(base_idx + vec3<i32>(0, 1, 1), max_dim);
            return (1.0 - dy) * v000 + (dy - dz) * v010 + (dz - dx) * v011 + dx * v111;
        } else {
            let v001 = load_lut(base_idx + vec3<i32>(0, 0, 1), max_dim);
            let v011 = load_lut(base_idx + vec3<i32>(0, 1, 1), max_dim);
            return (1.0 - dz) * v000 + (dz - dy) * v001 + (dy - dx) * v011 + dx * v111;
        }
    }
}

fn srgb_to_linear_ch(c: f32) -> f32 {
    let x = max(c, 0.0);
    if (x <= 0.04045) {
        return x / 12.92;
    }
    return pow((x + 0.055) / 1.055, 2.4);
}

fn linear_to_srgb_ch(c: f32) -> f32 {
    let x = clamp(c, 0.0, 1.0);
    if (x <= 0.0031308) {
        return x * 12.92;
    }
    return 1.055 * pow(x, 1.0 / 2.4) - 0.055;
}

fn srgb_to_linear_v3(c: vec3<f32>) -> vec3<f32> {
    return vec3<f32>(
        srgb_to_linear_ch(c.r),
        srgb_to_linear_ch(c.g),
        srgb_to_linear_ch(c.b),
    );
}

fn linear_to_srgb_v3(c: vec3<f32>) -> vec3<f32> {
    return vec3<f32>(
        linear_to_srgb_ch(c.r),
        linear_to_srgb_ch(c.g),
        linear_to_srgb_ch(c.b),
    );
}

fn luma_at(uv: vec2<f32>) -> f32 {
    let rgb = textureSampleLevel(tex, samp, uv, 0.0).rgb;
    return dot(rgb, vec3<f32>(0.2126, 0.7152, 0.0722));
}

fn apply_lut(col: vec4<f32>) -> vec4<f32> {
    if (u.lut_enabled > 0.5 && u.lut_size >= 2.0 && u.lut_intensity > 0.0) {
        let c = clamp((col.rgb - u.domain_min) * u.domain_scale, vec3<f32>(0.0), vec3<f32>(1.0));
        let lut_rgb = sample_lut_tetrahedral(c, u32(u.lut_size));
        return vec4<f32>(mix(col.rgb, lut_rgb, clamp(u.lut_intensity, 0.0, 1.0)), col.a);
    }
    return col;
}

fn diff_heatmap_color(t: f32) -> vec3<f32> {
    let x = clamp(t, 0.0, 1.0);
    let c0 = vec3<f32>(0.06, 0.14, 0.48);
    let c1 = vec3<f32>(0.00, 0.80, 1.00);
    let c2 = vec3<f32>(1.00, 0.92, 0.14);
    let c3 = vec3<f32>(1.00, 0.24, 0.06);
    let c4 = vec3<f32>(1.00, 0.88, 0.96);
    if (x < 0.25) {
        return mix(c0, c1, x / 0.25);
    } else if (x < 0.55) {
        return mix(c1, c2, (x - 0.25) / 0.30);
    } else if (x < 0.85) {
        return mix(c2, c3, (x - 0.55) / 0.30);
    }
    return mix(c3, c4, (x - 0.85) / 0.15);
}

@fragment
fn fs_main(in: VsOut) -> @location(0) vec4<f32> {
    if (u.debug_mode > 1.5) {
        return vec4<f32>(in.uv.x, in.uv.y, 0.0, 1.0);
    }
    if (u.debug_mode > 0.5) {
        return vec4<f32>(1.0, 0.0, 1.0, 1.0);
    }
    var col = apply_lut(textureSample(tex, samp, in.uv));

    // Dual-texture comparison & difference highlighting modes
    if (u.diff_mode > 0.5) {
        let q_ref = (in.q - vec2<f32>(0.5, 0.5)) * u.ref_fit_scale + vec2<f32>(0.5, 0.5);
        let ref_in_bounds = q_ref.x >= 0.0 && q_ref.x <= 1.0 && q_ref.y >= 0.0 && q_ref.y <= 1.0;
        let q_clamped = clamp(q_ref, vec2<f32>(0.0), vec2<f32>(1.0));
        let ref_uv = vec2<f32>(
            u.ref_uv_mat.x * q_clamped.x + u.ref_uv_mat.y * q_clamped.y + u.ref_uv_off.x,
            u.ref_uv_mat.z * q_clamped.x + u.ref_uv_mat.w * q_clamped.y + u.ref_uv_off.y,
        );
        let ref_col = apply_lut(textureSampleLevel(ref_tex, samp, ref_uv, 0.0));

        // Mode 4: Show Reference A in-place (Peek A / Blink Comparator A phase)
        if (u.diff_mode > 3.5) {
            if (!ref_in_bounds) {
                return vec4<f32>(0.0, 0.0, 0.0, 1.0);
            }
            return ref_col;
        }

        let d = abs(col.rgb - ref_col.rgb);
        let max_d = max(d.r, max(d.g, d.b));
        let luma_d = dot(d, vec3<f32>(0.299, 0.587, 0.114));
        let raw_diff = mix(luma_d, max_d, 0.65);
        let adj = max(raw_diff - u.diff_threshold, 0.0) / max(1.0 - u.diff_threshold, 0.001);
        let mag = clamp(adj * u.diff_gain, 0.0, 1.0);
        let heat = diff_heatmap_color(mag);
        let luma = dot(col.rgb, vec3<f32>(0.2126, 0.7152, 0.0722));
        let hatch = step(0.5, fract((in.pos.x + in.pos.y) / 10.0));

        // Mode 1: Switch Diff Pulse (auto-fading highlight over current image B)
        if (u.diff_mode < 1.5) {
            let strength = clamp(u.diff_strength, 0.0, 1.0);
            if (!ref_in_bounds) {
                let margin_col = mix(vec3<f32>(0.35, 0.05, 0.35), vec3<f32>(0.90, 0.20, 0.80), hatch);
                let out_rgb = mix(col.rgb, margin_col, 0.55 * strength);
                return vec4<f32>(out_rgb, col.a);
            }
            let bg = mix(col.rgb, vec3<f32>(luma) * 0.52, 0.45 * strength);
            let alpha = smoothstep(0.02, 0.20, mag) * 0.90 * strength;
            return vec4<f32>(mix(bg, heat, alpha), col.a);
        }

        // Mode 2: Continuous Diff Heatmap Overlay on dimmed B
        if (u.diff_mode < 2.5) {
            if (!ref_in_bounds) {
                let margin_col = mix(vec3<f32>(0.30, 0.04, 0.32), vec3<f32>(0.85, 0.18, 0.75), hatch);
                return vec4<f32>(mix(col.rgb * 0.45, margin_col, 0.70), col.a);
            }
            let bg = mix(col.rgb, vec3<f32>(luma) * 0.38, 0.65);
            let alpha = smoothstep(0.015, 0.18, mag) * 0.92;
            return vec4<f32>(mix(bg, heat, alpha), col.a);
        }

        // Mode 3: Continuous Diff Heatmap Isolated on black
        if (!ref_in_bounds) {
            let margin_col = mix(vec3<f32>(0.10, 0.02, 0.14), vec3<f32>(0.36, 0.08, 0.42), hatch);
            return vec4<f32>(margin_col, 1.0);
        }
        let vis = smoothstep(0.0, 0.05, mag);
        return vec4<f32>(heat * vis, 1.0);
    }

    // Mode 1: Focus Peaking (3x3 Sobel luma gradient)
    if (u.inspect_mode > 0.5 && u.inspect_mode < 1.5) {
        let dims = vec2<f32>(textureDimensions(tex, 0));
        let texel = 1.0 / max(dims, vec2<f32>(1.0));
        let tl = luma_at(in.uv + vec2<f32>(-texel.x, -texel.y));
        let tm = luma_at(in.uv + vec2<f32>(0.0, -texel.y));
        let tr = luma_at(in.uv + vec2<f32>(texel.x, -texel.y));
        let ml = luma_at(in.uv + vec2<f32>(-texel.x, 0.0));
        let mr = luma_at(in.uv + vec2<f32>(texel.x, 0.0));
        let bl = luma_at(in.uv + vec2<f32>(-texel.x, texel.y));
        let bm = luma_at(in.uv + vec2<f32>(0.0, texel.y));
        let br = luma_at(in.uv + vec2<f32>(texel.x, texel.y));

        let gx = -tl - 2.0 * ml - bl + tr + 2.0 * mr + br;
        let gy = -tl - 2.0 * tm - tr + bl + 2.0 * bm + br;
        let edge = length(vec2<f32>(gx, gy)) * 0.25;

        let thresh = max(u.peaking_threshold, 0.01);
        let strength = smoothstep(thresh, thresh * 1.8, edge);
        let luma = dot(col.rgb, vec3<f32>(0.2126, 0.7152, 0.0722));
        let bg = mix(col.rgb, vec3<f32>(luma) * 0.72, 0.35);
        col = vec4<f32>(mix(bg, u.peaking_color, strength * 0.92), col.a);
    }

    // Mode 2: Highlight / Shadow Clipping Zebras + Live Linear Exposure Preview
    if (u.inspect_mode > 1.5) {
        let lin = srgb_to_linear_v3(col.rgb) * exp2(u.exposure_ev);
        let exposed_srgb = linear_to_srgb_v3(lin);
        let peak_lin = max(lin.r, max(lin.g, lin.b));
        let peak_srgb = max(exposed_srgb.r, max(exposed_srgb.g, exposed_srgb.b));

        var out_rgb = exposed_srgb;
        if (peak_lin >= 0.992) {
            let stripe = floor((in.pos.x + in.pos.y) / 6.0);
            if (stripe - 2.0 * floor(stripe * 0.5) < 0.5) {
                out_rgb = vec3<f32>(1.0, 0.12, 0.12);
            } else {
                out_rgb = vec3<f32>(1.0, 0.96, 0.96);
            }
        } else if (peak_srgb <= 0.008) {
            let stripe = floor((in.pos.x - in.pos.y) / 6.0);
            if (stripe - 2.0 * floor(stripe * 0.5) < 0.5) {
                out_rgb = vec3<f32>(0.10, 0.45, 1.0);
            } else {
                out_rgb = vec3<f32>(0.02, 0.12, 0.35);
            }
        }
        col = vec4<f32>(out_rgb, col.a);
    }

    return col;
}
"#;

/// Gaussian sigma in thumbnail pixels.
const BLUR_SIGMA: f32 = 1.666;

/// Separable Gaussian blur, run in linear light on alpha-weighted colour.
///
/// Blurring gamma-encoded values darkens the result, and blurring straight
/// colour bleeds transparent pixels' RGB into their neighbours, so this
/// premultiplies into linear space, blurs, then divides the alpha back out.
fn blur_backdrop(px: &[egui::Color32], w: usize, h: usize) -> egui::ColorImage {
    let n = w.saturating_mul(h);
    let Some(px_slice) = px.get(..n).filter(|_| n > 0) else {
        return egui::ColorImage::filled([1, 1], egui::Color32::TRANSPARENT);
    };

    let mut buf: Vec<[f32; 4]> = Vec::with_capacity(n);
    for &c in px_slice {
        let [r, g, b, a] = c.to_srgba_unmultiplied();
        let a = a as f32 / 255.0;
        buf.push([
            srgb_to_linear(r as f32 / 255.0) * a,
            srgb_to_linear(g as f32 / 255.0) * a,
            srgb_to_linear(b as f32 / 255.0) * a,
            a,
        ]);
    }

    // Three sigma each side is where a Gaussian is worth truncating.
    let radius = (BLUR_SIGMA * 3.0).ceil() as isize;
    let mut kernel: Vec<f32> = (radius.saturating_neg()..=radius)
        .map(|i| {
            let x = i as f32 / BLUR_SIGMA;
            (-0.5 * x * x).exp()
        })
        .collect();
    let sum: f32 = kernel.iter().sum();
    for k in &mut kernel {
        *k /= sum;
    }

    // Horizontal, then vertical. Edges clamp, which stops the border fading
    // out against nothing where the kernel runs off the thumbnail.
    let mut tmp = vec![[0.0f32; 4]; n];
    let w_max = (w as isize).saturating_sub(1);
    let h_max = (h as isize).saturating_sub(1);
    for (src_row, dst_row) in buf.chunks_exact(w).zip(tmp.chunks_exact_mut(w)) {
        for (x, dst_px) in dst_row.iter_mut().enumerate() {
            let mut acc = [0.0f32; 4];
            for (ki, &kv) in kernel.iter().enumerate() {
                let sx =
                    (x as isize).saturating_add(ki as isize).saturating_sub(radius).clamp(0, w_max)
                        as usize;
                if let Some(&s) = src_row.get(sx) {
                    for (a, &sv) in acc.iter_mut().zip(s.iter()) {
                        *a += sv * kv;
                    }
                }
            }
            *dst_px = acc;
        }
    }
    for x in 0..w {
        for y in 0..h {
            let mut acc = [0.0f32; 4];
            for (ki, &kv) in kernel.iter().enumerate() {
                let sy =
                    (y as isize).saturating_add(ki as isize).saturating_sub(radius).clamp(0, h_max)
                        as usize;
                if let Some(&s) = tmp.get(sy.saturating_mul(w).saturating_add(x)) {
                    for (a, &sv) in acc.iter_mut().zip(s.iter()) {
                        *a += sv * kv;
                    }
                }
            }
            if let Some(dst_px) = buf.get_mut(y.saturating_mul(w).saturating_add(x)) {
                *dst_px = acc;
            }
        }
    }

    let pixels = buf
        .iter()
        .map(|p| {
            let a = p[3].clamp(0.0, 1.0);
            if a <= 1.0 / 255.0 {
                return egui::Color32::TRANSPARENT;
            }
            let enc = |v: f32| (linear_to_srgb((v / a).clamp(0.0, 1.0)) * 255.0).round() as u8;
            egui::Color32::from_rgba_unmultiplied(
                enc(p[0]),
                enc(p[1]),
                enc(p[2]),
                (a * 255.0).round() as u8,
            )
        })
        .collect();

    egui::ColorImage::new([w, h], pixels)
}

/// Where the current image landed on screen this frame, and how quad space maps
/// to texture UV.
///
/// Stashed by `render_image_texture` so overlays drawn later in the frame — the
/// histogram's frosted backdrop — can work out which part of the picture is
/// behind them without redoing the layout.
#[derive(Clone, Copy)]
pub(super) struct ImagePlacement {
    pub(super) rect: egui::Rect,
    pub(super) uv_mat: [f32; 4],
    pub(super) uv_off: [f32; 2],
}

impl ImagePlacement {
    /// Screen point -> texture UV: the same mapping the blit's vertex shader
    /// applies, evaluated on the CPU for a handful of corners.
    pub(super) fn uv_at(&self, p: egui::Pos2) -> egui::Pos2 {
        let qx = (p.x - self.rect.min.x) / self.rect.width().max(f32::EPSILON);
        let qy = (p.y - self.rect.min.y) / self.rect.height().max(f32::EPSILON);
        egui::pos2(
            self.uv_mat[0] * qx + self.uv_mat[1] * qy + self.uv_off[0],
            self.uv_mat[2] * qx + self.uv_mat[3] * qy + self.uv_off[1],
        )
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

// ---------------------------------------------------------------------------
// 10-bit GPU image path
// ---------------------------------------------------------------------------
//
// egui's own texture API is 8-bit only (`ColorImage` is `Vec<Color32>`), so
// anything deeper has to bypass it. We keep the pixels in an `Rgb10a2Unorm`
// texture and blit it with a paint callback into egui's own render pass.
//
// Both the texture and the surface hold sRGB-*encoded* values (neither format
// is an `*Srgb` format, so no hardware transfer function is applied on either
// read or write). The fragment shader is therefore a straight pass-through.

/// Above this on-screen magnification, switch to nearest-neighbour sampling so
/// individual pixels stay crisp when pixel-peeping. Below it, linear.
const NEAREST_ZOOM_THRESHOLD: f32 = 2.0;

#[repr(C)]
#[derive(Clone, Copy, bytemuck::Pod, bytemuck::Zeroable)]
struct ImageUniform {
    rect: [f32; 4],
    uv_mat: [f32; 4],
    uv_off: [f32; 2],
    debug_mode: f32,
    lut_enabled: f32,
    lut_size: f32,
    lut_intensity: f32,
    inspect_mode: f32,
    exposure_ev: f32,
    domain_min: [f32; 3],
    peaking_threshold: f32,
    domain_scale: [f32; 3],
    _pad_ds: f32,
    peaking_color: [f32; 3],
    diff_mode: f32,
    ref_uv_mat: [f32; 4],
    ref_uv_off: [f32; 2],
    ref_fit_scale: [f32; 2],
    diff_gain: f32,
    diff_strength: f32,
    diff_threshold: f32,
    _pad_diff: f32,
}

const _: () = assert!(std::mem::size_of::<ImageUniform>() == 160);

/// Diagnostic level for the deep-colour blit, from `PHDUPES_GPU_DEBUG`:
///
/// * `1` — log the geometry every time it changes, and fill the quad with solid
///   magenta. If the magenta block has a border, the quad itself is inset and
///   the problem is the viewport, the scissor, or the clip rect. If the magenta
///   reaches every edge, the quad is right and the border is coming from the
///   texture or the UVs.
/// * `2` — log, and render uv as red/green instead of sampling. Black is the
///   image's top-left, yellow its bottom-right. Shows which part of the texture
///   is landing where, independent of the texture's contents.
fn gpu_debug_mode() -> u32 {
    static MODE: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    *MODE.get_or_init(|| {
        std::env::var("PHDUPES_GPU_DEBUG").ok().and_then(|v| v.parse().ok()).unwrap_or(0)
    })
}

/// Print `msg` only when it differs from the last one for this slot, so
/// per-frame diagnostics don't flood the terminal.
fn log_changed(slot: &std::sync::Mutex<String>, msg: String) {
    if let Ok(mut last) = slot.lock()
        && *last != msg
    {
        eprintln!("{}", msg);
        *last = msg;
    }
}

/// Pipeline and shared bindings, created once and stashed in
/// `egui_wgpu::Renderer::callback_resources`.
struct GpuImagePipeline {
    pipeline: wgpu::RenderPipeline,
    /// Layout of group 1 (the per-image texture view).
    texture_layout: wgpu::BindGroupLayout,
    /// 3D LUT
    lut_layout: wgpu::BindGroupLayout,
    uniform_buffer: wgpu::Buffer,
    /// Group 0 with a linear sampler.
    bind_linear: wgpu::BindGroup,
    /// Group 0 with a nearest sampler.
    bind_nearest: wgpu::BindGroup,
    dummy_lut_bind_group: Arc<wgpu::BindGroup>,
}

/// A decoded image living in VRAM as `Rgb10a2Unorm`.
pub struct GpuImage {
    /// Kept alive for as long as the bind group references it.
    _texture: wgpu::Texture,
    pub bind_group: Arc<wgpu::BindGroup>,
    pub size: egui::Vec2,
}

/// What `render_image_texture` should draw.
pub(super) enum ImageSource {
    /// An ordinary 8-bit texture owned by egui.
    Egui { id: egui::TextureId, size: egui::Vec2 },
    /// A 10-bit texture owned by us, drawn through a wgpu paint callback.
    Gpu { bind_group: Arc<wgpu::BindGroup>, size: egui::Vec2 },
}

impl ImageSource {
    fn size(&self) -> egui::Vec2 {
        match self {
            Self::Egui { size, .. } | Self::Gpu { size, .. } => *size,
        }
    }
}

/// Build the 10-bit blit pipeline. Call once, from the `eframe` creation
/// closure, and only when `target_format` is actually 10-bit.
///
/// Returns true when the device also supports `Rgba16Unorm`, which is what
/// backs images with real transparency (10-bit packing only has 2 alpha bits).
pub(super) fn init_gpu_image_pipeline(rs: &egui_wgpu::RenderState) -> bool {
    let device = &rs.device;
    let rgba16_supported = device.features().contains(wgpu::Features::TEXTURE_FORMAT_16BIT_NORM);

    let shader = device.create_shader_module(wgpu::ShaderModuleDescriptor {
        label: Some("phdupes_image_shader"),
        source: wgpu::ShaderSource::Wgsl(Cow::Borrowed(IMAGE_SHADER_WGSL)),
    });

    let shared_layout = device.create_bind_group_layout(&wgpu::BindGroupLayoutDescriptor {
        label: Some("phdupes_image_shared_layout"),
        entries: &[
            wgpu::BindGroupLayoutEntry {
                binding: 0,
                visibility: wgpu::ShaderStages::VERTEX_FRAGMENT,
                ty: wgpu::BindingType::Buffer {
                    ty: wgpu::BufferBindingType::Uniform,
                    has_dynamic_offset: false,
                    min_binding_size: None,
                },
                count: None,
            },
            wgpu::BindGroupLayoutEntry {
                binding: 1,
                visibility: wgpu::ShaderStages::FRAGMENT,
                ty: wgpu::BindingType::Sampler(wgpu::SamplerBindingType::Filtering),
                count: None,
            },
        ],
    });

    let texture_layout = device.create_bind_group_layout(&wgpu::BindGroupLayoutDescriptor {
        label: Some("phdupes_image_texture_layout"),
        entries: &[wgpu::BindGroupLayoutEntry {
            binding: 0,
            visibility: wgpu::ShaderStages::FRAGMENT,
            ty: wgpu::BindingType::Texture {
                sample_type: wgpu::TextureSampleType::Float { filterable: true },
                view_dimension: wgpu::TextureViewDimension::D2,
                multisampled: false,
            },
            count: None,
        }],
    });

    let lut_layout = device.create_bind_group_layout(&wgpu::BindGroupLayoutDescriptor {
        label: Some("phdupes_image_lut_layout"),
        entries: &[wgpu::BindGroupLayoutEntry {
            binding: 0,
            visibility: wgpu::ShaderStages::FRAGMENT,
            ty: wgpu::BindingType::Texture {
                // Rgba16Float is filterable on all backends without any extra
                // device feature; this permits hardware trilinear LUT sampling.
                // textureLoad-based lookups keep working unchanged either way.
                sample_type: wgpu::TextureSampleType::Float { filterable: true },
                view_dimension: wgpu::TextureViewDimension::D3,
                multisampled: false,
            },
            count: None,
        }],
    });

    let dummy_tex = device.create_texture(&wgpu::TextureDescriptor {
        label: Some("phdupes_dummy_lut"),
        size: wgpu::Extent3d { width: 1, height: 1, depth_or_array_layers: 1 },
        mip_level_count: 1,
        sample_count: 1,
        dimension: wgpu::TextureDimension::D3,
        format: LUT_FORMAT,
        usage: wgpu::TextureUsages::TEXTURE_BINDING | wgpu::TextureUsages::COPY_DST,
        view_formats: &[],
    });

    let dummy_bytes = [0u8; 8]; // one Rgba16Float texel
    // Queue::write_texture has no 256-byte row alignment requirement (that
    // applies to buffer-to-texture copies), so a tight stride is fine.
    rs.queue.write_texture(
        wgpu::TexelCopyTextureInfo {
            texture: &dummy_tex,
            mip_level: 0,
            origin: wgpu::Origin3d::ZERO,
            aspect: wgpu::TextureAspect::All,
        },
        &dummy_bytes,
        wgpu::TexelCopyBufferLayout { offset: 0, bytes_per_row: Some(8), rows_per_image: Some(1) },
        wgpu::Extent3d { width: 1, height: 1, depth_or_array_layers: 1 },
    );

    let dummy_view = dummy_tex.create_view(&wgpu::TextureViewDescriptor::default());
    let dummy_lut_bind_group = Arc::new(device.create_bind_group(&wgpu::BindGroupDescriptor {
        label: Some("phdupes_dummy_lut_bind_group"),
        layout: &lut_layout,
        entries: &[wgpu::BindGroupEntry {
            binding: 0,
            resource: wgpu::BindingResource::TextureView(&dummy_view),
        }],
    }));

    let pipeline_layout = device.create_pipeline_layout(&wgpu::PipelineLayoutDescriptor {
        label: Some("phdupes_image_pipeline_layout"),
        bind_group_layouts: &[
            Some(&shared_layout),
            Some(&texture_layout),
            Some(&lut_layout),
            Some(&texture_layout),
        ],
        immediate_size: 0,
    });

    let pipeline = device.create_render_pipeline(&wgpu::RenderPipelineDescriptor {
        label: Some("phdupes_image_pipeline"),
        layout: Some(&pipeline_layout),
        vertex: wgpu::VertexState {
            module: &shader,
            entry_point: Some("vs_main"),
            compilation_options: wgpu::PipelineCompilationOptions::default(),
            buffers: &[],
        },
        fragment: Some(wgpu::FragmentState {
            module: &shader,
            entry_point: Some("fs_main"),
            compilation_options: wgpu::PipelineCompilationOptions::default(),
            targets: &[Some(wgpu::ColorTargetState {
                format: rs.target_format,
                blend: Some(wgpu::BlendState::ALPHA_BLENDING),
                write_mask: wgpu::ColorWrites::ALL,
            })],
        }),
        primitive: wgpu::PrimitiveState {
            topology: wgpu::PrimitiveTopology::TriangleStrip,
            ..Default::default()
        },
        depth_stencil: None,
        multisample: wgpu::MultisampleState::default(),
        multiview_mask: None,
        cache: None,
    });

    let uniform_buffer = device.create_buffer(&wgpu::BufferDescriptor {
        label: Some("phdupes_image_uniform"),
        size: std::mem::size_of::<ImageUniform>() as u64,
        usage: wgpu::BufferUsages::UNIFORM | wgpu::BufferUsages::COPY_DST,
        mapped_at_creation: false,
    });

    let make_sampler = |label: &str, filter: wgpu::FilterMode| {
        device.create_sampler(&wgpu::SamplerDescriptor {
            label: Some(label),
            address_mode_u: wgpu::AddressMode::ClampToEdge,
            address_mode_v: wgpu::AddressMode::ClampToEdge,
            address_mode_w: wgpu::AddressMode::ClampToEdge,
            mag_filter: filter,
            min_filter: filter,
            mipmap_filter: wgpu::MipmapFilterMode::Linear,
            ..Default::default()
        })
    };
    let sampler_linear = make_sampler("phdupes_sampler_linear", wgpu::FilterMode::Linear);
    let sampler_nearest = make_sampler("phdupes_sampler_nearest", wgpu::FilterMode::Nearest);

    let make_shared_bind = |label: &str, sampler: &wgpu::Sampler| {
        device.create_bind_group(&wgpu::BindGroupDescriptor {
            label: Some(label),
            layout: &shared_layout,
            entries: &[
                wgpu::BindGroupEntry { binding: 0, resource: uniform_buffer.as_entire_binding() },
                wgpu::BindGroupEntry {
                    binding: 1,
                    resource: wgpu::BindingResource::Sampler(sampler),
                },
            ],
        })
    };
    let bind_linear = make_shared_bind("phdupes_image_bind_linear", &sampler_linear);
    let bind_nearest = make_shared_bind("phdupes_image_bind_nearest", &sampler_nearest);

    rs.renderer.write().callback_resources.insert(GpuImagePipeline {
        pipeline,
        texture_layout,
        lut_layout,
        uniform_buffer,
        bind_linear,
        bind_nearest,
        dummy_lut_bind_group,
    });

    rgba16_supported
}

/// Upload packed 10-bit pixels to VRAM. Returns `None` if the pipeline was
/// never initialised or the dimensions are degenerate.
pub(super) fn upload_gpu_image(
    rs: &egui_wgpu::RenderState,
    pixels: &DeepPixels,
    width: u32,
    height: u32,
) -> Option<GpuImage> {
    let max_dim = rs.device.limits().max_texture_dimension_2d;
    if width == 0 || height == 0 || width > max_dim || height > max_dim {
        return None;
    }

    let px = (width as usize).checked_mul(height as usize)?;
    let (label, format, stride, bytes): (&str, wgpu::TextureFormat, u32, &[u8]) = match pixels {
        DeepPixels::Rgb10a2(v) => {
            let slice = v.get(..px)?;
            (
                "phdupes_image_rgb10a2",
                wgpu::TextureFormat::Rgb10a2Unorm,
                width.checked_mul(4)?,
                bytemuck::cast_slice(slice),
            )
        },
        DeepPixels::Rgba16(v) => {
            if !rs.device.features().contains(wgpu::Features::TEXTURE_FORMAT_16BIT_NORM) {
                return None;
            }
            let slice = v.get(..px.checked_mul(4)?)?;
            (
                "phdupes_image_rgba16",
                wgpu::TextureFormat::Rgba16Unorm,
                width.checked_mul(8)?,
                bytemuck::cast_slice(slice),
            )
        },
    };

    let renderer = rs.renderer.read();
    let pipe = renderer.callback_resources.get::<GpuImagePipeline>()?;

    let extent = wgpu::Extent3d { width, height, depth_or_array_layers: 1 };
    let texture = rs.device.create_texture(&wgpu::TextureDescriptor {
        label: Some(label),
        size: extent,
        mip_level_count: 1,
        sample_count: 1,
        dimension: wgpu::TextureDimension::D2,
        format,
        usage: wgpu::TextureUsages::TEXTURE_BINDING | wgpu::TextureUsages::COPY_DST,
        view_formats: &[],
    });

    rs.queue.write_texture(
        wgpu::TexelCopyTextureInfo {
            texture: &texture,
            mip_level: 0,
            origin: wgpu::Origin3d::ZERO,
            aspect: wgpu::TextureAspect::All,
        },
        bytes,
        wgpu::TexelCopyBufferLayout {
            offset: 0,
            bytes_per_row: Some(stride),
            rows_per_image: Some(height),
        },
        extent,
    );

    if gpu_debug_mode() > 0 {
        eprintln!(
            "[GPU-DBG] upload   {} {}x{} stride={}B bytes={}",
            label,
            width,
            height,
            stride,
            bytes.len()
        );
    }

    let view = texture.create_view(&wgpu::TextureViewDescriptor::default());
    let bind_group = rs.device.create_bind_group(&wgpu::BindGroupDescriptor {
        label: Some("phdupes_image_bind"),
        layout: &pipe.texture_layout,
        entries: &[wgpu::BindGroupEntry {
            binding: 0,
            resource: wgpu::BindingResource::TextureView(&view),
        }],
    });

    Some(GpuImage {
        _texture: texture,
        bind_group: Arc::new(bind_group),
        size: egui::vec2(width as f32, height as f32),
    })
}

/// Optional dual-texture GPU comparison parameters passed to `render_image_texture`.
pub(super) struct CompareRenderParams {
    pub(super) ref_bind_group: Arc<wgpu::BindGroup>,
    pub(super) ref_size: egui::Vec2,
    pub(super) ref_orientation: u8,
    pub(super) ref_transform: crate::state::FileTransform,
    pub(super) diff_mode: f32,
    pub(super) diff_gain: f32,
    pub(super) diff_strength: f32,
    pub(super) diff_threshold: f32,
}

struct ImageCallback {
    bind_group: Arc<wgpu::BindGroup>,
    lut_bind_group: Arc<wgpu::BindGroup>,
    ref_bind_group: Option<Arc<wgpu::BindGroup>>,
    target_rect: egui::Rect,
    uv_mat: [f32; 4],
    uv_off: [f32; 2],
    nearest: bool,
    lut_enabled: bool,
    lut_size: u32,
    lut_intensity: f32,
    inspect_mode: f32,
    exposure_ev: f32,
    peaking_threshold: f32,
    peaking_color: [f32; 3],
    domain_min: [f32; 3],
    domain_scale: [f32; 3],
    diff_mode: f32,
    ref_uv_mat: [f32; 4],
    ref_uv_off: [f32; 2],
    ref_fit_scale: [f32; 2],
    diff_gain: f32,
    diff_strength: f32,
    diff_threshold: f32,
}

impl egui_wgpu::CallbackTrait for ImageCallback {
    fn prepare(
        &self,
        _device: &wgpu::Device,
        queue: &wgpu::Queue,
        screen_descriptor: &egui_wgpu::ScreenDescriptor,
        _egui_encoder: &mut wgpu::CommandEncoder,
        resources: &mut egui_wgpu::CallbackResources,
    ) -> Vec<wgpu::CommandBuffer> {
        let Some(pipe) = resources.get::<GpuImagePipeline>() else {
            return Vec::new();
        };

        let [w_px, h_px] = screen_descriptor.size_in_pixels;
        let ppp = screen_descriptor.pixels_per_point;
        let (w_px, h_px) = (w_px.max(1) as f32, h_px.max(1) as f32);
        let ndc_x = |x: f32| (x * ppp) / w_px * 2.0 - 1.0;
        let ndc_y = |y: f32| 1.0 - (y * ppp) / h_px * 2.0;

        let uniform = ImageUniform {
            rect: [
                ndc_x(self.target_rect.min.x),
                ndc_y(self.target_rect.min.y),
                ndc_x(self.target_rect.max.x),
                ndc_y(self.target_rect.max.y),
            ],
            uv_mat: self.uv_mat,
            uv_off: self.uv_off,
            debug_mode: gpu_debug_mode() as f32,
            lut_enabled: if self.lut_enabled { 1.0 } else { 0.0 },
            lut_size: self.lut_size as f32,
            lut_intensity: self.lut_intensity,
            inspect_mode: self.inspect_mode,
            exposure_ev: self.exposure_ev,
            domain_min: self.domain_min,
            peaking_threshold: self.peaking_threshold,
            domain_scale: self.domain_scale,
            _pad_ds: 0.0,
            peaking_color: self.peaking_color,
            diff_mode: self.diff_mode,
            ref_uv_mat: self.ref_uv_mat,
            ref_uv_off: self.ref_uv_off,
            ref_fit_scale: self.ref_fit_scale,
            diff_gain: self.diff_gain,
            diff_strength: self.diff_strength,
            diff_threshold: self.diff_threshold,
            _pad_diff: 0.0,
        };

        queue.write_buffer(&pipe.uniform_buffer, 0, bytemuck::bytes_of(&uniform));
        Vec::new()
    }

    fn paint(
        &self,
        info: egui::PaintCallbackInfo,
        render_pass: &mut wgpu::RenderPass<'static>,
        resources: &egui_wgpu::CallbackResources,
    ) {
        let Some(pipe) = resources.get::<GpuImagePipeline>() else {
            return;
        };

        let [w_px, h_px] = info.screen_size_px;
        render_pass.set_viewport(0.0, 0.0, w_px as f32, h_px as f32, 0.0, 1.0);

        let shared = if self.nearest { &pipe.bind_nearest } else { &pipe.bind_linear };
        let ref_bg = self.ref_bind_group.as_deref().unwrap_or(self.bind_group.as_ref());
        render_pass.set_pipeline(&pipe.pipeline);
        render_pass.set_bind_group(0, shared, &[]);
        render_pass.set_bind_group(1, self.bind_group.as_ref(), &[]);
        render_pass.set_bind_group(2, self.lut_bind_group.as_ref(), &[]);
        render_pass.set_bind_group(3, ref_bg, &[]);
        render_pass.draw(0..4, 0..1);
    }
}

/// Unpack deep pixels into an 8-bit `ColorImage`.
///
/// Only for histogram and palette analysis, which downsamples to 128x128 and
/// buckets into 256 bins — the discarded low bits cannot affect the result.
fn deep_to_colorimage(pixels: &DeepPixels, width: u32, height: u32) -> egui::ColorImage {
    let expected = (width as usize).saturating_mul(height as usize);
    let mut px: Vec<egui::Color32> = match pixels {
        DeepPixels::Rgb10a2(data) => data
            .iter()
            .take(expected)
            .map(|&p| {
                let r = ((p & 0x3FF) >> 2) as u8;
                let g = (((p >> 10) & 0x3FF) >> 2) as u8;
                let b = (((p >> 20) & 0x3FF) >> 2) as u8;
                // 2-bit alpha: 0..3 -> 0..255.
                let a = ((p >> 30) & 0x3).saturating_mul(85) as u8;
                egui::Color32::from_rgba_unmultiplied(r, g, b, a)
            })
            .collect(),
        DeepPixels::Rgba16(data) => data
            .as_chunks::<4>()
            .0
            .iter()
            .take(expected)
            .map(|c| {
                egui::Color32::from_rgba_unmultiplied(
                    (c[0] >> 8) as u8,
                    (c[1] >> 8) as u8,
                    (c[2] >> 8) as u8,
                    (c[3] >> 8) as u8,
                )
            })
            .collect(),
    };
    if px.len() < expected {
        px.resize(expected, egui::Color32::TRANSPARENT);
    }
    egui::ColorImage::new([width as usize, height as usize], px)
}

pub(super) type ImageLoadRequest = (PathBuf, usize, usize);
pub(super) type ImageLoadResponse = (ImageLoadRequest, ImageLoadResult);

pub(super) fn spawn_image_loader_pool(
    use_thumbnails: bool,
    content_key: [u8; 32],
    palette_config: crate::db::PaletteConfig,
    hdr_config: crate::db::HdrConfig,
    histogram_enabled: Arc<AtomicBool>,
    deep_caps: Arc<DeepColorCaps>,
) -> (Sender<ImageLoadRequest>, Receiver<ImageLoadResponse>) {
    let (tx, rx) = unbounded::<ImageLoadRequest>();
    let (result_tx, result_rx) = unbounded();

    let num_threads = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4).min(8);

    for _ in 0..num_threads {
        let rx_clone = rx.clone();
        let tx_clone = result_tx.clone();
        let hist_flag = Arc::clone(&histogram_enabled);
        let caps = Arc::clone(&deep_caps);

        let pcfg = palette_config;
        let hcfg = hdr_config;
        thread::spawn(move || {
            while let Ok((path, g_idx, f_idx)) = rx_clone.recv() {
                // Load & Process (Resize + Orientation)
                // Note: We removed the "active window" check here because it caused race conditions
                // where images would fail to load. The cache eviction handles cleanup instead.

                // Check for animated WebP/GIF before standard loading
                let ext_lower = path
                    .extension()
                    .and_then(|e| e.to_str())
                    .map(|e| e.to_ascii_lowercase())
                    .unwrap_or_default();
                let is_webp = ext_lower == "webp";
                let is_gif = ext_lower == "gif";

                // Read once: the animation probe below and the still-image
                // path underneath it both need the bytes, and a still GIF or
                // WebP used to be read from disk twice — once here to look for
                // an ANIM/second frame, then again to hash and decode it.
                let prefetched: Option<Vec<u8>> = if is_webp || is_gif {
                    match std::fs::read(&path) {
                        Ok(bytes) => Some(bytes),
                        Err(err) => {
                            let _ = tx_clone.send((
                                (path, g_idx, f_idx),
                                ImageLoadResult::Failed(ImageLoadFailure::from_read_error(&err)),
                            ));
                            continue;
                        },
                    }
                } else {
                    None
                };

                if let Some(bytes) = prefetched.as_deref() {
                    let animated_result = if is_webp && is_animated_webp(bytes) {
                        Some(decode_animated_webp_frames(&path, bytes))
                    } else if is_gif && is_animated_gif(bytes) {
                        Some(decode_animated_gif_frames(&path, bytes))
                    } else {
                        None
                    };

                    if let Some(decode_result) = animated_result {
                        let result = match decode_result {
                            Ok((frames, durations, dims, orientation)) => {
                                // Compute content_hash
                                let content_hash = {
                                    let mut hasher = blake3::Hasher::new_keyed(&content_key);
                                    hasher.update(bytes);
                                    *hasher.finalize().as_bytes()
                                };
                                let exif_timestamp =
                                    crate::exif_extract::read_exif_data(&path, Some(bytes))
                                        .and_then(|exif| {
                                            crate::exif_extract::get_exif_timestamp(&exif)
                                        });

                                ImageLoadResult::AnimatedLoaded {
                                    frames,
                                    durations,
                                    resolution: dims,
                                    orientation,
                                    content_hash,
                                    exif_timestamp,
                                }
                            },
                            Err(e) => {
                                ImageLoadResult::Failed(ImageLoadFailure::from_decode_error(e))
                            },
                        };
                        let _ = tx_clone.send(((path, g_idx, f_idx), result));
                        continue;
                    }
                }

                let result = match load_and_process_image_with_hash(
                    &path,
                    use_thumbnails,
                    &content_key,
                    hcfg,
                    &caps,
                    prefetched,
                ) {
                    Ok((decoded, dims, orientation, content_hash, exif_timestamp)) => {
                        // Only compute histogram + palette when the overlay is enabled;
                        // if the user toggles it on later, render_histogram queues the
                        // miss on the histogram pool rather than decoding inline.
                        let hist_palette = if hist_flag.load(Ordering::Relaxed) {
                            // The analysis code works on 8-bit ColorImages; a 10-bit
                            // decode is unpacked to one here, which costs nothing in
                            // accuracy since it downsamples to 128x128 anyway.
                            let (analysis_img, pre_resized) = match &decoded {
                                DecodedImage::Srgb8(img) => (
                                    Cow::Borrowed(img),
                                    img.resolution() != [dims.0 as usize, dims.1 as usize],
                                ),
                                DecodedImage::Deep { width, height, pixels } => (
                                    Cow::Owned(deep_to_colorimage(pixels, *width, *height)),
                                    *width != dims.0 || *height != dims.1,
                                ),
                            };
                            let hp =
                                compute_histogram_from_colorimage(&analysis_img, pcfg, pre_resized);

                            // Log dominant colors as gamma-encoded sRGB values
                            let colors_str: Vec<String> = hp
                                .palette
                                .iter()
                                .map(|(c, w)| {
                                    format!("({}, {}, {} {:.0}%)", c.r(), c.g(), c.b(), w * 100.0)
                                })
                                .collect();
                            eprintln!(
                                "[PALETTE] {:?}: [{}]",
                                path.file_name().unwrap_or_default(),
                                colors_str.join(", ")
                            );

                            Some(hp)
                        } else {
                            None
                        };

                        match decoded {
                            DecodedImage::Srgb8(img) => ImageLoadResult::Loaded(
                                img,
                                dims,
                                orientation,
                                content_hash,
                                exif_timestamp,
                                hist_palette,
                            ),
                            DecodedImage::Deep { width, height, pixels } => {
                                ImageLoadResult::LoadedDeep {
                                    pixels,
                                    width,
                                    height,
                                    resolution: dims,
                                    orientation,
                                    content_hash,
                                    exif_timestamp,
                                    hist_palette,
                                }
                            },
                        }
                    },
                    Err(failure) => ImageLoadResult::Failed(failure),
                };
                let _ = tx_clone.send(((path, g_idx, f_idx), result));
            }
        });
    }

    (tx, result_rx)
}

fn dynamic_image_to_egui(img: image::DynamicImage) -> egui::ColorImage {
    let rgba = img.to_rgba8();
    egui::ColorImage::from_rgba_unmultiplied(
        [rgba.width() as usize, rgba.height() as usize],
        rgba.as_raw(),
    )
}

type ProcessedImageWithHash = (DecodedImage, (u32, u32), u8, [u8; 32], Option<i64>);

fn load_and_process_image_with_hash(
    path: &Path,
    use_thumbnails: bool,
    content_key: &[u8; 32],
    hdr_config: crate::db::HdrConfig,
    caps: &DeepColorCaps,
    prefetched: Option<Vec<u8>>,
) -> Result<ProcessedImageWithHash, ImageLoadFailure> {
    // Read file once for both hashing and image processing — or reuse what the
    // caller already read, which the GIF/WebP animation probe in the worker
    // loop has in hand by the time it gets here.
    let bytes = match prefetched {
        Some(b) => b,
        None => fs::read(path).map_err(|e| ImageLoadFailure::from_read_error(&e))?,
    };

    // Compute content_hash using BLAKE3
    let content_hash = {
        let mut hasher = blake3::Hasher::new_keyed(content_key);
        hasher.update(&bytes);
        *hasher.finalize().as_bytes()
    };

    // Read EXIF timestamp - with rsraw fallback for RAW files
    let exif_timestamp = crate::exif_extract::read_exif_data(path, Some(&bytes))
        .and_then(|exif| crate::exif_extract::get_exif_timestamp(&exif))
        .or_else(|| {
            // Fallback to rsraw for RAW files if kamadak-exif failed
            if is_raw_ext(path) {
                rsraw::RawImage::open(&bytes)
                    .ok()
                    .and_then(|raw| raw_exif::get_timestamp_from_raw(&raw))
            } else {
                None
            }
        });

    // Process the image using existing logic
    let (img, dims, orientation) =
        load_and_process_image_from_bytes(path, &bytes, use_thumbnails, hdr_config, caps)
            .map_err(ImageLoadFailure::from_decode_error)?;

    Ok((img, dims, orientation, content_hash, exif_timestamp))
}

/// `maybe_resize_image` for the 8-bit path, wrapped as a `DecodedImage`.
fn srgb8_result(
    color_image: egui::ColorImage,
    real_dims: (u32, u32),
    orientation: u8,
    path: &Path,
) -> (DecodedImage, (u32, u32), u8) {
    eprintln!("[DEBUG-HDR] {:?}: srgb8_result (8-bit sRGB path)", path);
    let (img, dims, orient) = maybe_resize_image(color_image, real_dims, orientation, path);
    (DecodedImage::Srgb8(img), dims, orient)
}

/// MAX_TEXTURE_SIDE guard for the 10-bit path.
///
/// `fast_image_resize` cannot operate on packed 2:10:10:10, so oversized images
/// are downscaled while still a `DynamicImage` — which also keeps the resample
/// itself at the source bit depth.
fn maybe_downscale_dynamic(img: image::DynamicImage, path: &Path) -> image::DynamicImage {
    let (w, h) = (img.width(), img.height());
    if w as usize <= MAX_TEXTURE_SIDE && h as usize <= MAX_TEXTURE_SIDE {
        return img;
    }
    let scale = MAX_TEXTURE_SIDE as f32 / w.max(h) as f32;
    let new_w = ((w as f32 * scale).round() as u32).max(1);
    let new_h = ((h as f32 * scale).round() as u32).max(1);
    eprintln!("[DEBUG] Downscaled (deep) {:?} from {}x{} to {}x{}", path, w, h, new_w, new_h);
    img.resize_exact(new_w, new_h, image::imageops::FilterType::Lanczos3)
}

/// True when the decoded image carries more than 8 bits per channel and is
/// therefore worth keeping in a deep texture. An 8-bit source gains nothing —
/// expanding 256 levels to 1023 adds no information.
fn is_deep_color(img: &image::DynamicImage) -> bool {
    matches!(
        img.color(),
        image::ColorType::L16
            | image::ColorType::La16
            | image::ColorType::Rgb16
            | image::ColorType::Rgba16
            | image::ColorType::Rgb32F
            | image::ColorType::Rgba32F
    )
}

/// True when the image actually uses its alpha channel.
///
/// A fully opaque RGBA source is far more common than a genuinely transparent
/// one, and opaque images can stay on the 4-bytes-per-pixel Rgb10a2 path, so
/// the scan is worth it. Bails at the first non-opaque pixel.
fn has_real_transparency(img: &image::DynamicImage) -> bool {
    use image::DynamicImage as D;
    match img {
        D::ImageRgba16(b) => b.as_raw().as_chunks::<4>().0.iter().any(|p| p[3] != u16::MAX),
        D::ImageLumaA16(b) => b.as_raw().as_chunks::<2>().0.iter().any(|p| p[1] != u16::MAX),
        D::ImageRgba32F(b) => b.as_raw().as_chunks::<4>().0.iter().any(|p| p[3] < 1.0),
        // DynamicImage is non_exhaustive; anything else either has no alpha
        // channel at all or is 8-bit and never reaches the deep path.
        _ => img.color().has_alpha(),
    }
}

/// Choose the deep pixel format for an image that has already been established
/// as deep-colour, or `None` if it has to fall back to the 8-bit path.
///
/// Transparent images cannot use Rgb10a2Unorm: two bits of alpha quantises
/// every pixel to fully transparent, 1/3, 2/3 or opaque, which wrecks soft
/// edges and gradients. They need Rgba16Unorm, and if the device lacks
/// TEXTURE_FORMAT_16BIT_NORM the dithered 8-bit path — with a correct 8-bit
/// alpha channel — is a far better answer than 2-bit alpha.
fn deep_format_for(img: &image::DynamicImage, caps: &DeepColorCaps) -> Option<bool> {
    if !has_real_transparency(img) {
        return Some(false); // opaque -> Rgb10a2
    }
    if caps.rgba16() {
        Some(true) // transparent -> Rgba16
    } else {
        None // transparent, no 16-bit norm support -> 8-bit fallback
    }
}

/// Pick the final pixel representation for a plain (non-HDR) decoded image.
///
/// `cicp` is the source's signalling, if any. Absent signalling means sRGB —
/// that is what an untagged still has always meant — but a cICP that says
/// anything else has to be converted before the pixels can go to an sRGB
/// surface. Transfer 1 (BT.709) is the common case and the easy one to miss:
/// it is a camera OETF whose display counterpart is BT.1886 (γ2.4), not sRGB,
/// so passing those code values through unchanged lifts the shadows by up to
/// ~12 8-bit codes.
fn finish_dynamic(
    dyn_img: image::DynamicImage,
    real_dims: (u32, u32),
    orientation: u8,
    caps: &DeepColorCaps,
    cicp: Option<crate::hdr::Cicp>,
    path: &Path,
) -> (DecodedImage, (u32, u32), u8) {
    let convert = cicp.filter(|c| !c.is_display_ready_srgb());
    if let Some(c) = convert {
        eprintln!(
            "[DEBUG-HDR] {:?}: SDR transfer conversion (primaries={} transfer={} full_range={})",
            path, c.color_primaries, c.transfer_characteristics, c.full_range,
        );
    }

    if caps.enabled()
        && is_deep_color(&dyn_img)
        && let Some(wide) = deep_format_for(&dyn_img, caps)
    {
        let dyn_img = maybe_downscale_dynamic(dyn_img, path);
        let (w, h, pixels) = match (wide, convert) {
            (true, Some(c)) => {
                let (w, h, data) = crate::hdr::convert_sdr_to_srgb_rgba16(&dyn_img, c);
                (w, h, DeepPixels::Rgba16(data))
            },
            (true, None) => {
                let (w, h, data) = crate::hdr::requantize_srgb16_to_rgba16(&dyn_img);
                (w, h, DeepPixels::Rgba16(data))
            },
            (false, Some(c)) => {
                let (w, h, data) = crate::hdr::convert_sdr_to_srgb_rgb10a2(&dyn_img, c);
                (w, h, DeepPixels::Rgb10a2(data))
            },
            (false, None) => {
                let (w, h, data) = crate::hdr::requantize_srgb16_to_rgb10a2(&dyn_img);
                (w, h, DeepPixels::Rgb10a2(data))
            },
        };
        return (DecodedImage::Deep { width: w, height: h, pixels }, real_dims, orientation);
    }

    // 8-bit fallback. The conversion is just as necessary here — an 8-bit
    // BT.709-tagged PNG is exactly as light as the 16-bit one was.
    if let Some(c) = convert {
        let rgba = crate::hdr::convert_sdr_to_srgb8(&dyn_img, c);
        let img = egui::ColorImage::from_rgba_unmultiplied(
            [rgba.width() as usize, rgba.height() as usize],
            rgba.as_flat_samples().as_slice(),
        );
        return srgb8_result(img, real_dims, orientation, path);
    }

    srgb8_result(dynamic_image_to_egui(dyn_img), real_dims, orientation, path)
}

/// Resize image if it exceeds MAX_TEXTURE_SIDE to prevent egui panics
fn maybe_resize_image(
    mut color_image: egui::ColorImage,
    real_dims: (u32, u32),
    orientation: u8,
    path: &Path,
) -> (egui::ColorImage, (u32, u32), u8) {
    let w = color_image.width();
    let h = color_image.height();

    if w > MAX_TEXTURE_SIDE || h > MAX_TEXTURE_SIDE {
        let scale = (MAX_TEXTURE_SIDE as f32) / (w.max(h) as f32);
        let new_w = ((w as f32 * scale).round() as usize).clamp(1, MAX_TEXTURE_SIDE);
        let new_h = ((h as f32 * scale).round() as usize).clamp(1, MAX_TEXTURE_SIDE);

        let pixel_type = PixelType::U8x4;

        let resized = {
            let raw_pixels = color_image.as_raw_mut();
            FastImage::from_slice_u8(w as u32, h as u32, raw_pixels, pixel_type).ok().and_then(
                |src_image| {
                    let mut dst_image = FastImage::new(new_w as u32, new_h as u32, pixel_type);
                    let mut resizer = Resizer::new();
                    resizer
                        .resize(&src_image, &mut dst_image, &ResizeOptions::default())
                        .ok()
                        .map(|_| dst_image)
                },
            )
        };

        if let Some(dst_image) = resized {
            eprintln!("[DEBUG] Fast-Resized {:?} from {}x{} to {}x{}", path, w, h, new_w, new_h);
            color_image =
                egui::ColorImage::from_rgba_premultiplied([new_w, new_h], dst_image.buffer());
        }
    }
    (color_image, real_dims, orientation)
}

/// Fallback: Manually carve out the largest embedded JPEG (PreviewImage)
/// using EXIF/TIFF tags when the RAW decoder completely fails to open the file.
fn extract_biggest_exif_preview(path: &Path, bytes: &[u8]) -> Option<(egui::ColorImage, u8)> {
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

/// Check if a WebP file contains animation by looking for the ANIM chunk in RIFF header
fn is_animated_webp(bytes: &[u8]) -> bool {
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
fn is_animated_gif(bytes: &[u8]) -> bool {
    use image::{AnimationDecoder, codecs::gif::GifDecoder};

    // GIF87a / GIF89a header is 6 bytes
    if bytes.len() < 10 || bytes.get(0..4) != Some(b"GIF8".as_slice()) {
        return false;
    }

    let Ok(decoder) = GifDecoder::new(std::io::Cursor::new(bytes)) else {
        return false;
    };
    // `into_frames()` is a lazy iterator: pull the first frame, then probe for a
    // second; a present second frame means the GIF is animated. Counting raw
    // 0x2C bytes was wrong because that value also occurs in color tables and
    // LZW data, so most single-frame GIFs were misclassified as animated.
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
fn decode_animated_webp_frames(path: &Path, bytes: &[u8]) -> Result<DecodedAnimation, String> {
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
fn decode_animated_gif_frames(path: &Path, bytes: &[u8]) -> Result<DecodedAnimation, String> {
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

/// Wrap a 16-bit LibRaw full decode as a `DynamicImage` so it can go through the
/// same `finish_dynamic` path as every other deep-colour source.
///
/// The `to_vec` is a full copy (~360 MB for a 60 MP RGB decode), unavoidable
/// unless rsraw grows a way to hand over the buffer.
fn raw16_to_dynamic(w: usize, h: usize, samples: &[u16]) -> Result<image::DynamicImage, String> {
    let total_pixels = w.saturating_mul(h);
    let rgb_samples = total_pixels.saturating_mul(3);
    if samples.len() == total_pixels {
        // Monochrome sensor
        image::ImageBuffer::<image::Luma<u16>, _>::from_raw(w as u32, h as u32, samples.to_vec())
            .map(image::DynamicImage::ImageLuma16)
            .ok_or_else(|| "RAW: failed to build 16-bit grayscale buffer".to_string())
    } else if samples.len() == rgb_samples {
        image::ImageBuffer::<image::Rgb<u16>, _>::from_raw(w as u32, h as u32, samples.to_vec())
            .map(image::DynamicImage::ImageRgb16)
            .ok_or_else(|| "RAW: failed to build 16-bit RGB buffer".to_string())
    } else {
        Err(format!(
            "RAW size mismatch: expected {} (Mono) or {} (RGB) u16 samples, got {}. \
             If that is exactly double, ProcessedImage<BIT_DEPTH_16> is handing back \
             bytes rather than u16 and needs a cast at the call site.",
            total_pixels,
            rgb_samples,
            samples.len()
        ))
    }
}

fn load_and_process_image_from_bytes(
    path: &Path,
    bytes: &[u8],
    use_thumbnails: bool,
    hdr_config: crate::db::HdrConfig,
    caps: &DeepColorCaps,
) -> Result<(DecodedImage, (u32, u32), u8), String> {
    if is_raw_ext(path) {
        let exif_orientation = crate::exif_extract::get_orientation(path, Some(bytes));

        let mut raw = match rsraw::RawImage::open(bytes) {
            Ok(r) => r,
            Err(e) => {
                // LibRaw failed
                if use_thumbnails
                    && let Some((thumb, thumb_orient)) = extract_biggest_exif_preview(path, bytes)
                {
                    let dims = (thumb.width() as u32, thumb.height() as u32);
                    let actual_orientation =
                        if thumb_orient != 1 { thumb_orient } else { exif_orientation };
                    return Ok(srgb8_result(thumb, dims, actual_orientation, path));
                }

                return Err(format!("Failed to open RAW file (and EXIF fallback failed): {}", e));
            },
        };

        // Sensor-crop dimensions
        let raw_dims = (raw.width(), raw.height());
        // LibRaw computes the sensor orientation (sizes.flip) even for
        // RAW containers that kamadak-exif can´t parse
        let raw_orientation = crate::raw_exif::get_orientation_from_raw(&raw);
        let raw_fallback_orientation =
            if exif_orientation != 1 { exif_orientation } else { raw_orientation };

        // Try standard rsraw thumbnail extraction first if it managed to open
        if use_thumbnails && let Some((thumb, thumb_orient)) = extract_best_thumbnail(&mut raw) {
            let actual_orientation =
                if thumb_orient != 1 { thumb_orient } else { raw_fallback_orientation };
            return Ok(srgb8_result(thumb, raw_dims, actual_orientation, path));
        }

        raw.set_use_camera_wb(true);
        // Decode at 16 bits only when a deep texture can actually show them
        let full_decode: Result<(DecodedImage, (u32, u32)), String> = match raw.unpack() {
            Ok(_) => {
                if caps.enabled() {
                    raw.process::<{ rsraw::BIT_DEPTH_16 }>()
                        .map_err(|e| format!("Failed to process RAW: {}", e))
                        .and_then(|processed| {
                            let w = processed.width() as usize;
                            let h = processed.height() as usize;
                            raw16_to_dynamic(w, h, &processed)
                                .map(|img| (img, (w as u32, h as u32)))
                        })
                        // RAW carries no alpha, so this always lands on the  4-bytes-per-pixel Rgb10a2 path, never Rgba16.
                        .map(|(dyn_img, dims)| {
                            (finish_dynamic(dyn_img, dims, 1, caps, None, path).0, dims)
                        })
                } else {
                    raw.process::<{ rsraw::BIT_DEPTH_8 }>()
                        .map_err(|e| format!("Failed to process RAW: {}", e))
                        .and_then(|processed| {
                            let w = processed.width() as usize;
                            let h = processed.height() as usize;
                            let total_pixels = w.checked_mul(h).ok_or_else(|| {
                                "RAW dimensions overflow".to_string()
                            })?;
                            let img = if processed.len() == total_pixels {
                                // Monochrome
                                egui::ColorImage::from_gray([w, h], &processed)
                            } else if processed.len() == total_pixels.saturating_mul(3) {
                                // RGB
                                egui::ColorImage::from_rgb([w, h], &processed)
                            } else {
                                return Err(format!(
                                    "RAW size mismatch: expected {} (Mono) or {} (RGB) bytes, got {}",
                                    total_pixels,
                                    total_pixels.saturating_mul(3),
                                    processed.len()
                                ));
                            };
                            Ok((img, (w as u32, h as u32)))
                        })
                        .map(|(img, dims)| {
                            (DecodedImage::Srgb8(maybe_resize_image(img, dims, 1, path).0), dims)
                        })
                }
            },
            Err(e) => Err(format!("Failed to unpack RAW: {}", e)),
        };

        match full_decode {
            Ok((decoded, dims)) => return Ok((decoded, dims, 1)),
            Err(e) => {
                if let Some((thumb, thumb_orient)) = extract_best_thumbnail(&mut raw) {
                    let actual_orientation =
                        if thumb_orient != 1 { thumb_orient } else { raw_fallback_orientation };
                    return Ok(srgb8_result(thumb, raw_dims, actual_orientation, path));
                }
                return Err(e);
            },
        }
    }

    let ext = path
        .extension()
        .and_then(|s| s.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();

    let orientation = if crate::scanner::orientation_baked_into_pixels(path) {
        1
    } else {
        crate::exif_extract::get_orientation(path, Some(bytes))
    };

    let mut final_cicp = crate::hdr::detect_cicp(bytes);
    eprintln!("[DEBUG-IMAGE] {:?}: final detected cICP: {:?}", path, final_cicp);

    let dyn_img = if matches!(
        ext.as_str(),
        "jpg" | "jpeg" | "jxl" | "pdf" | "tif" | "tiff" | "heic" | "heif"
    ) {
        eprintln!("[DEBUG-GUI] attempting scanner decode for {:?}", path);

        match crate::scanner::load_image_fast(path, bytes) {
            Ok(dyn_img) => {
                eprintln!("[DEBUG-GUI] scanner decode SUCCESS for {:?}", path);
                if matches!(ext.as_str(), "heic" | "heif")
                    && let Some(ref mut c) = final_cicp
                {
                    // libheif expands limited-range YCbCr to full-range RGB during matrix conversion
                    c.full_range = true;
                }
                dyn_img
            },
            Err(err_msg) => {
                eprintln!("[DEBUG-GUI] scanner decode FAILED for {:?}: {}", path, err_msg);
                return Err(format!("Failed to decode {} file: {}", ext.to_uppercase(), err_msg));
            },
        }
    } else {
        let mut reader = image::ImageReader::new(std::io::Cursor::new(bytes))
            .with_guessed_format()
            .unwrap_or_else(|_| image::ImageReader::new(std::io::Cursor::new(bytes)));

        if reader.format().is_none()
            && let Ok(fmt) = image::ImageFormat::from_path(path)
        {
            reader.set_format(fmt);
        }

        let format_name =
            reader.format().map(|f| format!("{:?}", f)).unwrap_or_else(|| "unknown".to_string());

        reader.decode().map_err(|e| format!("Failed to decode {}: {}", format_name, e))?
    };

    img_debug!("[DEBUG-IMAGE] Decoded DynamicImage format: {:?}", dyn_img.color());
    let dims = (dyn_img.width(), dyn_img.height());

    if let Some(cicp) = final_cicp.filter(|c| c.is_hdr()) {
        eprintln!(
            "[DEBUG-HDR] {:?}: cICP primaries={} transfer={} matrix={} full_range={}",
            path,
            cicp.color_primaries,
            cicp.transfer_characteristics,
            cicp.matrix_coefficients,
            cicp.full_range,
        );

        if caps.enabled()
            && let Some(wide) = deep_format_for(&dyn_img, caps)
        {
            let dyn_img = maybe_downscale_dynamic(dyn_img, path);
            let peak = hdr_config.sdr_peak_nits;
            let (w, h, pixels) = if wide {
                eprintln!(
                    "[DEBUG-HDR] {:?}: process_hdr_to_rgba16 (HDR -> deep Rgba16Unorm)",
                    path
                );
                let (w, h, data) = crate::hdr::process_hdr_to_rgba16(&dyn_img, cicp, peak);
                (w, h, DeepPixels::Rgba16(data))
            } else {
                eprintln!(
                    "[DEBUG-HDR] {:?}: process_hdr_to_rgb10a2 (HDR -> deep Rgb10a2Unorm)",
                    path
                );
                let (w, h, data) = crate::hdr::process_hdr_to_rgb10a2(&dyn_img, cicp, peak);
                (w, h, DeepPixels::Rgb10a2(data))
            };
            return Ok((DecodedImage::Deep { width: w, height: h, pixels }, dims, orientation));
        }

        // Downscale while still 16-bit
        let dyn_img = maybe_downscale_dynamic(dyn_img, path);
        eprintln!("[DEBUG-HDR] {:?}: process_hdr_to_sdr (HDR tone-mapped to 8-bit sRGB)", path);
        let rgba = crate::hdr::process_hdr_to_sdr(&dyn_img, cicp, hdr_config.sdr_peak_nits);
        let img = egui::ColorImage::from_rgba_unmultiplied(
            [rgba.width() as usize, rgba.height() as usize],
            rgba.as_flat_samples().as_slice(),
        );
        return Ok(srgb8_result(img, dims, orientation, path));
    }

    Ok(finish_dynamic(dyn_img, dims, orientation, caps, final_cicp, path))
}

#[derive(Debug, Clone, Copy)]
pub(super) struct LoadedFileMeta {
    pub(super) resolution: (u32, u32),
    pub(super) orientation: u8,
    pub(super) content_hash: [u8; 32],
    pub(super) exif_timestamp: Option<i64>,
}

type UpdatedFileInfo = (u128, Option<geo::Point<f64>>, Option<i64>, bool);

pub(super) fn update_file_metadata(
    app: &mut GuiApp,
    path: &Path,
    g_idx_hint: usize,
    f_idx_hint: usize,
    meta: LoadedFileMeta,
) {
    let LoadedFileMeta { resolution: (w, h), orientation, content_hash, exif_timestamp } = meta;

    // Helper to find and update the file in the group list
    // Returns Some((unique_file_id, gps_pos, exif_timestamp, changed)) if file was found
    let update_file = |file: &mut crate::FileMetadata| -> Option<UpdatedFileInfo> {
        if file.path == path {
            let mut changed = false;
            if file.resolution.is_none() {
                file.resolution = Some((w, h));
                changed = true;
            }
            // Always update orientation from loader - it knows the correct value
            // (e.g., for RAW full decode it's 1, for RAW thumbnails it's EXIF value)
            if file.orientation != orientation {
                file.orientation = orientation;
                changed = true;
            }
            // Update exif_timestamp if we have a new value and file doesn't have one
            if exif_timestamp.is_some() && file.exif_timestamp.is_none() {
                file.exif_timestamp = exif_timestamp;
                changed = true;
            }
            // Return the exif_timestamp to store in database (prefer new value if available)
            let ts_for_db = exif_timestamp.or(file.exif_timestamp);
            return Some((file.unique_file_id, file.gps_pos, ts_for_db, changed));
        }
        None
    };

    // Check current file first (fast path)
    let mut found_info: Option<UpdatedFileInfo> = None;

    // 1. FAST PATH: Check the hint provided by the background worker (O(1))
    if let Some(group) = app.state.groups.get_mut(g_idx_hint)
        && let Some(file) = group.get_mut(f_idx_hint)
    {
        found_info = update_file(file);
    }

    // 2. BACKUP FAST PATH: Check current active file just in case (O(1))
    if found_info.is_none()
        && let Some(group) = app.state.groups.get_mut(app.state.current_group_idx)
        && let Some(file) = group.get_mut(app.state.current_file_idx)
    {
        found_info = update_file(file);
    }

    // 3. SLOW PATH FALLBACK: Iterate all (O(N)) - Only hits if the list was sorted/mutated mid-load
    if found_info.is_none() {
        for group in &mut app.state.groups {
            for file in group {
                if let Some(info) = update_file(file) {
                    found_info = Some(info);
                    break;
                }
            }
            if found_info.is_some() {
                break;
            }
        }
    }

    // Persist to database if we found the file and something changed
    if let Some((unique_file_id, gps_pos, exif_timestamp, changed)) = found_info {
        if changed && let Some(ref db_tx) = app.db_tx {
            // Build ImageFeatures from the data we have
            let mut features = ImageFeatures::new(w, h);

            // Add orientation if not default
            if orientation != 1 {
                features.insert_tag(TAG_ORIENTATION, ExifValue::Short(orientation as u16));
            }

            // Add GPS position if available
            if let Some(pos) = gps_pos {
                features.insert_tag(TAG_GPS_LATITUDE, ExifValue::Float(pos.y()));
                features.insert_tag(TAG_GPS_LONGITUDE, ExifValue::Float(pos.x()));
            }

            // Add timestamp if available
            if let Some(ts) = exif_timestamp {
                features.insert_tag(TAG_DERIVED_TIMESTAMP, ExifValue::Long64(ts));
            }

            // Use create_feature_update with ImageFeatures
            if let Some(update) = crate::db::create_feature_update(
                &app.ctx.meta_key,
                path,
                unique_file_id,
                content_hash,
                features,
            ) {
                let _ = db_tx.send(update);
                eprintln!(
                    "[DEBUG-UPDATE]   Sent DB update for {:?}: resolution={}x{}, orientation={}, exif_ts={:?}",
                    path.file_name().unwrap_or_default(),
                    w,
                    h,
                    orientation,
                    exif_timestamp,
                );
            }
        }
    } else {
        eprintln!(
            "[DEBUG-UPDATE]   FILE {:?} NOT FOUND in any group",
            path.file_name().unwrap_or_default()
        );
    }
}

/// Extract the best (largest) thumbnail from a RAW file
fn extract_best_thumbnail(raw: &mut rsraw::RawImage) -> Option<(egui::ColorImage, u8)> {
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
pub(super) fn load_preview_thumbnail(
    path: &Path,
    max_side: u32,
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
            let decoded = crate::scanner::load_image_fast(path, &bytes)?;
            let orient = if crate::scanner::orientation_baked_into_pixels(path) {
                1
            } else {
                crate::exif_extract::get_orientation(path, Some(&bytes))
            };
            (decoded, orient)
        }
    } else {
        let decoded = crate::scanner::load_image_fast(path, &bytes)?;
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

/// Quad-space -> texture-UV transform for the deep-colour blit: rotation and
/// flips only.
///
/// The quad is placed directly over the image rect in clip space, so unlike an
/// earlier version of this there is no scale or pan term to get wrong — `q` and
/// `uv` are the same square, just possibly turned over. Cropping is left to
/// egui's scissor rect, exactly as it is for egui's own meshes.
///
/// Returned as a row-major 2x2 `[m00, m01, m10, m11]` plus an offset.
fn image_uv_transform(steps: u32, flip_h: bool, flip_v: bool) -> ([f32; 4], [f32; 2]) {
    // Clockwise, matching the EXIF convention (orientation 6 => one quarter
    // turn CW).
    let (r, roff) = match steps % 4 {
        1 => ([0.0, 1.0, -1.0, 0.0], [0.0, 1.0]),
        2 => ([-1.0, 0.0, 0.0, -1.0], [1.0, 1.0]),
        3 => ([0.0, -1.0, 1.0, 0.0], [1.0, 0.0]),
        _ => ([1.0, 0.0, 0.0, 1.0], [0.0, 0.0]),
    };
    let mut r: [f32; 4] = r;
    let mut roff: [f32; 2] = roff;

    // Flips are applied after rotation (u -> 1-u negates that output row).
    if flip_h {
        r[0] = -r[0];
        r[1] = -r[1];
        roff[0] = 1.0 - roff[0];
    }
    if flip_v {
        r[2] = -r[2];
        r[3] = -r[3];
        roff[1] = 1.0 - roff[1];
    }

    (r, roff)
}

/// Upload an 8-bit ColorImage to VRAM as Rgba8Unorm for 3D LUT processing.
pub(super) fn upload_gpu_image_8bit(
    rs: &egui_wgpu::RenderState,
    color_image: &egui::ColorImage,
) -> Option<GpuImage> {
    let width = color_image.width() as u32;
    let height = color_image.height() as u32;
    let max_dim = rs.device.limits().max_texture_dimension_2d;
    if width == 0 || height == 0 || width > max_dim || height > max_dim {
        return None;
    }

    let expected_bytes = (width as usize).checked_mul(height as usize)?.checked_mul(4)?;
    let raw_bytes = color_image.as_raw().get(..expected_bytes)?;

    let renderer = rs.renderer.read();
    let pipe = renderer.callback_resources.get::<GpuImagePipeline>()?;

    let extent = wgpu::Extent3d { width, height, depth_or_array_layers: 1 };
    let texture = rs.device.create_texture(&wgpu::TextureDescriptor {
        label: Some("phdupes_image_rgba8"),
        size: extent,
        mip_level_count: 1,
        sample_count: 1,
        dimension: wgpu::TextureDimension::D2,
        format: wgpu::TextureFormat::Rgba8Unorm,
        usage: wgpu::TextureUsages::TEXTURE_BINDING | wgpu::TextureUsages::COPY_DST,
        view_formats: &[],
    });

    rs.queue.write_texture(
        wgpu::TexelCopyTextureInfo {
            texture: &texture,
            mip_level: 0,
            origin: wgpu::Origin3d::ZERO,
            aspect: wgpu::TextureAspect::All,
        },
        raw_bytes,
        wgpu::TexelCopyBufferLayout {
            offset: 0,
            bytes_per_row: Some(width.checked_mul(4)?),
            rows_per_image: Some(height),
        },
        extent,
    );

    let view = texture.create_view(&wgpu::TextureViewDescriptor::default());
    let bind_group = rs.device.create_bind_group(&wgpu::BindGroupDescriptor {
        label: Some("phdupes_image_bind_rgba8"),
        layout: &pipe.texture_layout,
        entries: &[wgpu::BindGroupEntry {
            binding: 0,
            resource: wgpu::BindingResource::TextureView(&view),
        }],
    });

    Some(GpuImage {
        _texture: texture,
        bind_group: Arc::new(bind_group),
        size: egui::vec2(width as f32, height as f32),
    })
}

// Helper to render an image with pan/zoom logic, from either backing store.
/// Combine EXIF orientation and manual rotation/flip into `(total_steps, flip_h, flip_v, visual_size)`.
fn resolved_orientation_and_size(
    orientation: u8,
    file_transform: crate::state::FileTransform,
    texture_size: egui::Vec2,
) -> (u8, bool, bool, egui::Vec2, f32) {
    let manual_rot = file_transform.rotation.rem_euclid(4);
    let (exif_steps, exif_flip_h, exif_flip_v): (u8, bool, bool) = match orientation {
        2 => (0, true, false),
        3 => (2, false, false),
        4 => (0, false, true),
        5 => (3, true, false),
        6 => (1, false, false),
        7 => (1, true, false),
        8 => (3, false, false),
        _ => (0, false, false),
    };
    let total_angle = (exif_steps as f32 + manual_rot as f32) * (PI / 2.0);
    let total_steps = exif_steps.wrapping_add(manual_rot).rem_euclid(4);
    let is_rotated_90_270 = total_steps == 1 || total_steps == 3;
    let flip_h = exif_flip_h ^ file_transform.flip_horizontal;
    let flip_v = exif_flip_v ^ file_transform.flip_vertical;
    let visual_size =
        if is_rotated_90_270 { egui::vec2(texture_size.y, texture_size.x) } else { texture_size };
    (total_steps, flip_h, flip_v, visual_size, total_angle)
}

pub(super) fn render_image_texture(
    app: &mut GuiApp,
    ui: &mut egui::Ui,
    source: ImageSource,
    available_rect: egui::Rect,
    current_group_idx: usize,
    compare_params: Option<CompareRenderParams>,
) {
    let texture_size = source.size();
    if texture_size.x <= 0.0 || texture_size.y <= 0.0 || !available_rect.is_positive() {
        return;
    }

    let orientation = if let Some(group) = app.state.groups.get(app.state.current_group_idx) {
        if let Some(file) = group.get(app.state.current_file_idx) { file.orientation } else { 1 }
    } else {
        1
    };

    let file_transform = app.state.get_current_file_transform();
    let (total_steps, flip_h, flip_v, visual_size, total_angle) =
        resolved_orientation_and_size(orientation, file_transform, texture_size);
    let is_rotated_90_270 = total_steps == 1 || total_steps == 3;
    // Calculate Zoom & Layout
    let (screen_w, screen_h) = (available_rect.width(), available_rect.height());
    let view_state = *app.group_views.get(&current_group_idx).unwrap_or(&GroupViewState::default());

    let zoom_factor = match view_state.mode {
        ViewMode::FitWindow => (screen_w / visual_size.x).min(screen_h / visual_size.y).min(2.0),
        ViewMode::FitWidth => screen_w / visual_size.x,
        ViewMode::FitHeight => screen_h / visual_size.y,
        ViewMode::ManualZoom(z) => {
            if app.state.zoom_relative {
                // Relative zoom implicitly handles texture downscaling
                let fit_scale = (screen_w / visual_size.x).min(screen_h / visual_size.y);
                z * fit_scale
            } else {
                let ppp = ui.ctx().pixels_per_point().max(f32::EPSILON);
                let tex_max = texture_size.x.max(texture_size.y).max(1.0);
                let resolution_scale = app
                    .state
                    .groups
                    .get(app.state.current_group_idx)
                    .and_then(|g| g.get(app.state.current_file_idx))
                    .and_then(|f| f.resolution)
                    .map(|(w, h)| {
                        let res_max = w.max(h) as f32;
                        if res_max > 0.0 { res_max / tex_max } else { 1.0 }
                    })
                    .unwrap_or(1.0);

                (z * resolution_scale) / ppp
            }
        },
    };

    let zoom_factor = if zoom_factor.is_finite() && zoom_factor > 0.0 { zoom_factor } else { 1.0 };
    let virtual_visual_size = egui::vec2(visual_size.x * zoom_factor, visual_size.y * zoom_factor);

    let screen_center = available_rect.center();
    // Offset from screen center to image center.
    let offset_x = (0.5 - view_state.pan_center.x) * virtual_visual_size.x;
    let offset_y = (0.5 - view_state.pan_center.y) * virtual_visual_size.y;
    let visual_center = egui::pos2(screen_center.x + offset_x, screen_center.y + offset_y);
    // If image is smaller than screen, force centering (override pan)
    let final_center = egui::pos2(
        if virtual_visual_size.x <= screen_w { screen_center.x } else { visual_center.x },
        if virtual_visual_size.y <= screen_h { screen_center.y } else { visual_center.y },
    );
    // The target rect represents the bounds of the ROTATED image on screen.
    let target_rect = egui::Rect::from_center_size(final_center, virtual_visual_size);
    // Determine Paint Rect
    let paint_size = if is_rotated_90_270 {
        egui::vec2(target_rect.height(), target_rect.width())
    } else {
        target_rect.size()
    };
    let paint_rect = egui::Rect::from_center_size(target_rect.center(), paint_size);
    // Allocate space for the WHOLE available area to catch mouse events everywhere
    let response = ui.allocate_rect(available_rect, egui::Sense::click_and_drag());

    let (uv_mat, uv_off) = image_uv_transform(total_steps as u32, flip_h, flip_v);
    app.last_image_placement = Some(ImagePlacement { rect: target_rect, uv_mat, uv_off });

    match source {
        ImageSource::Egui { id, size } => {
            // Calculate UV coordinates for flipping (EXIF mirror + manual)
            let (u_min, u_max) = if flip_h { (1.0, 0.0) } else { (0.0, 1.0) };
            let (v_min, v_max) = if flip_v { (1.0, 0.0) } else { (0.0, 1.0) };
            let uv = egui::Rect::from_min_max(egui::pos2(u_min, v_min), egui::pos2(u_max, v_max));
            // Paint the image into the calculated paint_rect, applying rotation and flips
            egui::Image::from_texture((id, size))
                .uv(uv)
                .rotate(total_angle, egui::Vec2::splat(0.5))
                .paint_at(ui, paint_rect);
        },
        ImageSource::Gpu { bind_group, .. } => {
            let painter = ui.painter();
            let clip_rect = painter.clip_rect();
            let draw_rect = target_rect.intersect(clip_rect);

            if draw_rect.is_positive() {
                if gpu_debug_mode() > 0 {
                    static LAST: std::sync::Mutex<String> = std::sync::Mutex::new(String::new());
                    log_changed(
                        &LAST,
                        format!(
                            "[GPU-DBG] layout   tex={:?} visual={:?} zoom={:.4} steps={}\n\
                             [GPU-DBG]          avail={:?}  (frame content, NOT the clip rect)\n\
                             [GPU-DBG]          clip={:?}   (painter clip -> scissor)\n\
                             [GPU-DBG]          target={:?}\n\
                             [GPU-DBG]          draw={:?}",
                            texture_size,
                            visual_size,
                            zoom_factor,
                            total_steps,
                            available_rect,
                            clip_rect,
                            target_rect,
                            draw_rect,
                        ),
                    );
                }
                let (lut_bind_group, lut_size, domain_min, domain_scale) = if app.state.lut_enabled
                    && let Some(res) = app.lut_gpu_resources.get(app.state.lut_index)
                {
                    (res.bind_group.clone(), res.lut_size, res.domain_min, res.domain_scale)
                } else {
                    let fallback = app.render_state.as_ref().and_then(|rs| {
                        let r = rs.renderer.read();
                        r.callback_resources
                            .get::<GpuImagePipeline>()
                            .map(|p| (p.dummy_lut_bind_group.clone(), 0, [0.0; 3], [1.0; 3]))
                    });
                    if let Some(fb) = fallback {
                        fb
                    } else {
                        return;
                    }
                };

                let (
                    ref_bind_group,
                    diff_mode,
                    ref_uv_mat,
                    ref_uv_off,
                    ref_fit_scale,
                    diff_gain,
                    diff_strength,
                    diff_threshold,
                ) = if let Some(cmp) = compare_params {
                    let (ref_steps, ref_flip_h, ref_flip_v, ref_visual_size, _) =
                        resolved_orientation_and_size(
                            cmp.ref_orientation,
                            cmp.ref_transform,
                            cmp.ref_size,
                        );
                    let (r_mat, r_off) =
                        image_uv_transform(u32::from(ref_steps), ref_flip_h, ref_flip_v);
                    let fit = super::compare::aspect_fit_scale(visual_size, ref_visual_size);
                    (
                        Some(cmp.ref_bind_group),
                        cmp.diff_mode,
                        r_mat,
                        r_off,
                        fit,
                        cmp.diff_gain,
                        cmp.diff_strength,
                        cmp.diff_threshold,
                    )
                } else {
                    (
                        None,
                        super::compare::SHADER_DIFF_OFF,
                        [1.0, 0.0, 0.0, 1.0],
                        [0.0, 0.0],
                        [1.0, 1.0],
                        1.0,
                        0.0,
                        0.0,
                    )
                };

                painter.add(egui_wgpu::Callback::new_paint_callback(
                    draw_rect,
                    ImageCallback {
                        bind_group,
                        lut_bind_group,
                        ref_bind_group,
                        target_rect,
                        uv_mat,
                        uv_off,
                        nearest: zoom_factor >= NEAREST_ZOOM_THRESHOLD,
                        lut_enabled: app.state.lut_enabled,
                        lut_size,
                        lut_intensity: app.gpu_tools.effective_lut_intensity(),
                        inspect_mode: app.gpu_tools.inspection.shader_code(),
                        exposure_ev: app.gpu_tools.exposure_ev,
                        peaking_threshold: app.gpu_tools.peaking_threshold,
                        peaking_color: app.gpu_tools.peaking_color.rgb_f32(),
                        domain_min,
                        domain_scale,
                        diff_mode,
                        ref_uv_mat,
                        ref_uv_off,
                        ref_fit_scale,
                        diff_gain,
                        diff_strength,
                        diff_threshold,
                    },
                ));
            }
        },
    }

    if response.dragged_by(egui::PointerButton::Primary)
        && virtual_visual_size.x > f32::EPSILON
        && virtual_visual_size.y > f32::EPSILON
    {
        let d = response.drag_delta();
        let uv_dx = -d.x / virtual_visual_size.x;
        let uv_dy = -d.y / virtual_visual_size.y;

        let new_cx = (view_state.pan_center.x + uv_dx).clamp(0.0, 1.0);
        let new_cy = (view_state.pan_center.y + uv_dy).clamp(0.0, 1.0);

        app.group_views.entry(current_group_idx).or_default().pan_center =
            egui::Pos2::new(new_cx, new_cy);
    }
}

#[inline(always)]
fn srgb_to_linear(c: f32) -> f32 {
    if c <= 0.04045 { c / 12.92 } else { ((c + 0.055) / 1.055).powf(2.4) }
}

#[inline(always)]
fn linear_to_srgb(c: f32) -> f32 {
    if c <= 0.0031308 { c * 12.92 } else { 1.055 * c.powf(1.0 / 2.4) - 0.055 }
}

/// Undo egui's alpha premultiplication, or `None` for a fully transparent
/// pixel — one that carries no colour at all and would only drag the analysis
/// towards black.
///
/// `ColorImage` stores premultiplied `Color32`, so a half-transparent red is
/// held at half intensity. Reading those bytes as if they were straight sRGB
/// reports it as a dark red, which skews both the histogram and the palette.
#[inline]
fn straight_rgb(px: egui::Color32) -> Option<(u8, u8, u8)> {
    if px.a() == 0 {
        return None;
    }
    let [r, g, b, _] = px.to_srgba_unmultiplied();
    Some((r, g, b))
}

/// `straight_rgb` for a raw premultiplied RGBA quad, carried on into Oklab.
#[inline]
fn oklab_from_premultiplied([r, g, b, a]: [u8; 4]) -> Option<Oklab> {
    let (r, g, b) = straight_rgb(egui::Color32::from_rgba_premultiplied(r, g, b, a))?;
    let lr = srgb_to_linear(r as f32 / 255.0);
    let lg = srgb_to_linear(g as f32 / 255.0);
    let lb = srgb_to_linear(b as f32 / 255.0);
    Some(linear_srgb_to_oklab(LinearRgb { r: lr, g: lg, b: lb }))
}

/// Compute a contrasting border color by inverting lightness and rotating hue 180° in Oklab.
fn opposite_color(color: egui::Color32) -> egui::Color32 {
    let lr = srgb_to_linear(color.r() as f32 / 255.0);
    let lg = srgb_to_linear(color.g() as f32 / 255.0);
    let lb = srgb_to_linear(color.b() as f32 / 255.0);
    let ok = linear_srgb_to_oklab(LinearRgb { r: lr, g: lg, b: lb });
    let opp = Oklab {
        l: 1.0 - ok.l, // invert lightness
        a: -ok.a,      // rotate hue 180°
        b: -ok.b,
    };
    let lin = oklab_to_linear_srgb(opp);
    let r = (linear_to_srgb(lin.r).clamp(0.0, 1.0) * 255.0).round() as u8;
    let g = (linear_to_srgb(lin.g).clamp(0.0, 1.0) * 255.0).round() as u8;
    let b = (linear_to_srgb(lin.b).clamp(0.0, 1.0) * 255.0).round() as u8;
    egui::Color32::from_rgb(r, g, b)
}

/// Helper to extract L, A, and B channel histograms simultaneously
fn build_histograms(oklab_pixels: &[Oklab]) -> ([u32; 256], [u32; 256], [u32; 256]) {
    let mut hist_l = [0u32; 256];
    let mut hist_a = [0u32; 256];
    let mut hist_b = [0u32; 256];

    for p in oklab_pixels {
        // Lightness [0.0, 1.0]
        let bin_l = (p.l.clamp(0.0, 1.0) * 255.0).round() as usize;

        // A and B for sRGB practically bound between -0.3 and 0.3.
        // We map [-0.3, 0.3] to [0.0, 1.0]. This beautifully keeps pure grey (0.0)
        // exactly centered at bin 127 in the UI.
        let bin_a = (((p.a + 0.3) / 0.6).clamp(0.0, 1.0) * 255.0).round() as usize;
        let bin_b = (((p.b + 0.3) / 0.6).clamp(0.0, 1.0) * 255.0).round() as usize;

        if let Some(slot) = hist_l.get_mut(bin_l) {
            *slot = slot.saturating_add(1);
        }
        if let Some(slot) = hist_a.get_mut(bin_a) {
            *slot = slot.saturating_add(1);
        }
        if let Some(slot) = hist_b.get_mut(bin_b) {
            *slot = slot.saturating_add(1);
        }
    }

    (hist_l, hist_a, hist_b)
}

/// Compute luminance histogram and dominant color palette directly from an egui::ColorImage.
/// Downsamples to 128x128 once, converts to Oklab, then computes both histogram (from L)
/// and palette (via K-means++) from the same pixel buffer. This avoids running expensive
/// srgb_to_oklab_l on every pixel of the full-resolution image.
fn compute_histogram_from_colorimage(
    img: &egui::ColorImage,
    palette_config: crate::db::PaletteConfig,
    pre_resized: bool,
) -> HistPalette {
    let crate::db::PaletteConfig {
        dominant_colors,
        saturation_bias: sat_bias,
        palette_sort: pal_sort,
    } = palette_config;
    let (src_w, src_h) = (img.width() as u32, img.height() as u32);
    let (dst_w, dst_h) = (128u32, 128u32);
    let total_pixels = (src_w as usize).saturating_mul(src_h as usize);

    if src_w == 0 || src_h == 0 || img.pixels().len() < total_pixels {
        let k = dominant_colors.clamp(1, 25);
        return HistPalette {
            hist_l: [0; 256],
            hist_a: [0; 256],
            hist_b: [0; 256],
            palette: vec![(egui::Color32::BLACK, 1.0 / k as f32); k],
            blur: blur_backdrop(&[egui::Color32::TRANSPARENT], 1, 1),
        };
    }

    let k = dominant_colors.clamp(1, 25);
    let low_color_palette: Option<Vec<(egui::Color32, f32)>> = if !pre_resized {
        let sample_count = total_pixels.min(4096);
        let step = total_pixels.checked_div(sample_count).unwrap_or(1).max(1);
        let mut counts: std::collections::HashMap<(u8, u8, u8), u32> =
            std::collections::HashMap::new();
        for &px in img.pixels().iter().take(total_pixels).step_by(step) {
            if let Some(rgb) = straight_rgb(px) {
                let entry = counts.entry(rgb).or_insert(0u32);
                *entry = entry.saturating_add(1);
            }
            if counts.len() > k {
                break;
            }
        }
        if counts.len() <= k && !counts.is_empty() {
            counts.clear();
            for &px in img.pixels().iter().take(total_pixels).step_by(step) {
                if let Some(rgb) = straight_rgb(px) {
                    let entry = counts.entry(rgb).or_insert(0u32);
                    *entry = entry.saturating_add(1);
                }
            }
            let total_sampled: u32 = counts.values().sum::<u32>().max(1);
            let mut colors: Vec<(Oklab, egui::Color32, f32)> = counts
                .iter()
                .map(|(&(r, g, b), &count)| {
                    let lr = srgb_to_linear(r as f32 / 255.0);
                    let lg = srgb_to_linear(g as f32 / 255.0);
                    let lb = srgb_to_linear(b as f32 / 255.0);
                    let ok = linear_srgb_to_oklab(LinearRgb { r: lr, g: lg, b: lb });
                    (ok, egui::Color32::from_rgb(r, g, b), count as f32 / total_sampled as f32)
                })
                .collect();
            colors.sort_by(|a, b| a.0.l.partial_cmp(&b.0.l).unwrap_or(std::cmp::Ordering::Equal));
            Some(colors.into_iter().map(|(_, c, w)| (c, w)).collect())
        } else {
            None
        }
    } else {
        None
    };

    const THUMB_PIXELS: usize = 128 * 128;
    let mut oklab_pixels = Vec::with_capacity(THUMB_PIXELS);
    let mut thumb: Vec<egui::Color32> = Vec::with_capacity(THUMB_PIXELS);
    let pixel_type = PixelType::U8x4;

    let resized_successfully =
        FastImage::from_vec_u8(src_w, src_h, img.as_raw().to_vec(), pixel_type).ok().and_then(
            |src_image| {
                let mut dst_image = FastImage::new(dst_w, dst_h, pixel_type);
                let mut resizer = Resizer::new();

                resizer
                    .resize(&src_image, &mut dst_image, &ResizeOptions::default())
                    .ok()
                    .map(|_| dst_image)
            },
        );

    if let Some(dst_image) = resized_successfully {
        for &chunk in dst_image.buffer().as_chunks::<4>().0 {
            thumb.push(egui::Color32::from_rgba_premultiplied(
                chunk[0], chunk[1], chunk[2], chunk[3],
            ));
            if let Some(ok) = oklab_from_premultiplied(chunk) {
                oklab_pixels.push(ok);
            }
        }
    } else {
        let src_w_usize = src_w as usize;
        let src_h_usize = src_h as usize;
        let dst_w_usize = dst_w as usize;
        let dst_h_usize = dst_h as usize;

        for dy in 0..dst_h_usize {
            let sy = dy.saturating_mul(src_h_usize).checked_div(dst_h_usize).unwrap_or(0);
            let row_offset = sy.saturating_mul(src_w_usize);
            for dx in 0..dst_w_usize {
                let sx = dx.saturating_mul(src_w_usize).checked_div(dst_w_usize).unwrap_or(0);
                if let Some(&px) = img.pixels().get(row_offset.saturating_add(sx)) {
                    thumb.push(px);
                    if let Some(ok) = oklab_from_premultiplied(px.to_array()) {
                        oklab_pixels.push(ok);
                    }
                }
            }
        }
    }

    let (hist_l, hist_a, hist_b) = build_histograms(&oklab_pixels);

    let palette = low_color_palette
        .unwrap_or_else(|| kmeans_palette(&oklab_pixels, dominant_colors, sat_bias, pal_sort));

    HistPalette {
        hist_l,
        hist_a,
        hist_b,
        palette,
        blur: blur_backdrop(&thumb, dst_w as usize, dst_h as usize),
    }
}

/// K-means++ clustering with Logarithmic Culling and Oklch Distance.
fn kmeans_palette(
    pixels: &[Oklab],
    dominant_colors: usize,
    sat_bias: f32,
    pal_sort: crate::db::PaletteSort,
) -> Vec<(egui::Color32, f32)> {
    let k = dominant_colors.clamp(1, 25);

    if pixels.is_empty() {
        return vec![(egui::Color32::BLACK, 1.0 / k as f32); k];
    }

    let mut working_pixels = Vec::with_capacity(pixels.len());
    let mut weights = Vec::with_capacity(pixels.len());

    let dark_tuning = 8.0;

    for &p in pixels {
        if p.l < 0.05 {
            continue;
        }

        let chroma = (p.a.powi(2) + p.b.powi(2)).sqrt();
        let l_weight = (p.l * dark_tuning).log10();

        if l_weight > 0.0 {
            let color_boost = 1.0 + (chroma * 15.0).powf(1.5) * sat_bias;

            working_pixels.push(p);
            weights.push(l_weight * color_boost);
        }
    }

    if working_pixels.len() < k {
        working_pixels = pixels.to_vec();
        weights = vec![1.0; pixels.len()];
    }

    // We group every pixel into one of 4 dominant color zones using Oklab's native axes
    let mut zone_weights = [0.0f32; 4];

    for (p, &w) in working_pixels.iter().zip(weights.iter()) {
        if p.a.abs() > p.b.abs() {
            if p.a > 0.0 {
                zone_weights[0] += w;
            } else {
                zone_weights[1] += w;
            }
        } else if p.b > 0.0 {
            zone_weights[2] += w;
        } else {
            zone_weights[3] += w;
        }
    }

    let active_zones = zone_weights.iter().filter(|&&w| w > 0.0).count() as f32;
    let avg_zone_weight =
        if active_zones > 0.0 { zone_weights.iter().sum::<f32>() / active_zones } else { 1.0 };

    // Equalizing
    for (p, w) in working_pixels.iter().zip(weights.iter_mut()) {
        let zw = if p.a.abs() > p.b.abs() {
            if p.a > 0.0 { zone_weights[0] } else { zone_weights[1] }
        } else if p.b > 0.0 {
            zone_weights[2]
        } else {
            zone_weights[3]
        };

        if zw > 0.0 {
            let equalization_factor = (avg_zone_weight / zw).sqrt();
            *w *= equalization_factor;
        }
    }

    #[derive(Clone, Copy)]
    struct PackedPixel {
        l: f32,
        a: f32,
        b: f32,
        c: f32,
        h: f32,
        weight: f32,
        is_dark: bool,
    }

    let packed_pixels: Vec<PackedPixel> = working_pixels
        .iter()
        .zip(weights.iter())
        .map(|(p, &w)| PackedPixel {
            l: p.l,
            a: p.a,
            b: p.b,
            c: (p.a.powi(2) + p.b.powi(2)).sqrt(),
            h: p.b.atan2(p.a),
            weight: w,
            is_dark: p.l < 0.6,
        })
        .collect();

    let Some(&first_px) = working_pixels.first() else {
        return vec![(egui::Color32::BLACK, 1.0 / k as f32); k];
    };
    let mut centroids = vec![first_px; k];
    let mut centroid_chromas = vec![0.0f32; k];
    let mut centroid_hues = vec![0.0f32; k];
    let mut min_dists = vec![f32::MAX; packed_pixels.len()];

    let mut rng_state: u64 = 0x5EED_C0DE_1234_5678;
    let mut xorshift = || -> u64 {
        rng_state ^= rng_state << 13;
        rng_state ^= rng_state >> 7;
        rng_state ^= rng_state << 17;
        rng_state
    };

    let total_w: f32 = packed_pixels.iter().map(|p| p.weight).sum();
    let mut threshold = (xorshift() as f32 / u64::MAX as f32) * total_w;
    for (p, &wp) in packed_pixels.iter().zip(working_pixels.iter()) {
        threshold -= p.weight;
        if threshold <= 0.0 {
            if let Some(c0) = centroids.first_mut() {
                *c0 = wp;
            }
            break;
        }
    }

    #[derive(Clone, Copy)]
    struct CentroidData {
        l: f32,
        c: f32,
        h: f32,
        is_dark: bool,
    }

    let c0 = centroids.first().copied().unwrap_or(first_px);
    let c0_chroma = (c0.a.powi(2) + c0.b.powi(2)).sqrt();
    let c0_hue = c0.b.atan2(c0.a);
    if let Some(slot) = centroid_chromas.first_mut() {
        *slot = c0_chroma;
    }
    if let Some(slot) = centroid_hues.first_mut() {
        *slot = c0_hue;
    }
    let mut new_cd = CentroidData { l: c0.l, c: c0_chroma, h: c0_hue, is_dark: c0.l < 0.6 };

    let calc_packed_dist = |p: &PackedPixel, cd: &CentroidData| -> f32 {
        let dl = (p.l - cd.l) * 2.0;
        let dc = (p.c - cd.c) * 4.0;
        let mut d_h_angle = (p.h - cd.h).abs();
        if d_h_angle > std::f32::consts::PI {
            d_h_angle = std::f32::consts::PI * 2.0 - d_h_angle;
        }
        let mut eff_chroma = p.c.max(cd.c);
        if p.is_dark && cd.is_dark && eff_chroma > 0.015 {
            eff_chroma = eff_chroma.max(0.04);
        }
        eff_chroma = eff_chroma.min(0.25);
        let dh_weighted = d_h_angle * eff_chroma * 3.0;

        dl * dl + dc * dc + dh_weighted * dh_weighted
    };

    for (md, p) in min_dists.iter_mut().zip(packed_pixels.iter()) {
        *md = calc_packed_dist(p, &new_cd);
    }

    for ki in 1..k {
        let total: f32 =
            min_dists.iter().zip(packed_pixels.iter()).map(|(&d, p)| d * p.weight).sum();

        let chosen = if total <= 0.0 || !total.is_finite() {
            let pick = (xorshift() as usize).checked_rem(working_pixels.len()).unwrap_or(0);
            working_pixels.get(pick).copied().unwrap_or(first_px)
        } else {
            let mut target = (xorshift() as f32 / u64::MAX as f32) * total;
            let mut picked = centroids.get(ki).copied().unwrap_or(first_px);
            for ((&d, p), &wp) in
                min_dists.iter().zip(packed_pixels.iter()).zip(working_pixels.iter())
            {
                target -= d * p.weight;
                if target <= 0.0 {
                    picked = wp;
                    break;
                }
            }
            picked
        };

        if let Some(slot) = centroids.get_mut(ki) {
            *slot = chosen;
        }
        let chroma = (chosen.a.powi(2) + chosen.b.powi(2)).sqrt();
        let hue = chosen.b.atan2(chosen.a);
        if let Some(slot) = centroid_chromas.get_mut(ki) {
            *slot = chroma;
        }
        if let Some(slot) = centroid_hues.get_mut(ki) {
            *slot = hue;
        }
        new_cd = CentroidData { l: chosen.l, c: chroma, h: hue, is_dark: chosen.l < 0.6 };

        for (md, p) in min_dists.iter_mut().zip(packed_pixels.iter()) {
            let d = calc_packed_dist(p, &new_cd);
            if d < *md {
                *md = d;
            }
        }
    }

    let calc_dist_centroids = |p: &Oklab, c: &Oklab| -> f32 {
        let p_c = (p.a.powi(2) + p.b.powi(2)).sqrt();
        let c_c = (c.a.powi(2) + c.b.powi(2)).sqrt();
        let mut d_h_angle = (p.b.atan2(p.a) - c.b.atan2(c.a)).abs();
        if d_h_angle > std::f32::consts::PI {
            d_h_angle = std::f32::consts::PI * 2.0 - d_h_angle;
        }
        let mut effective_chroma = p_c.max(c_c);
        if p.l < 0.6 && c.l < 0.6 && effective_chroma > 0.015 {
            effective_chroma = effective_chroma.max(0.04);
        }
        effective_chroma = effective_chroma.min(0.25);
        let dl = (p.l - c.l) * 2.0;
        let dc = (p_c - c_c) * 4.0;
        let dh_weighted = d_h_angle * effective_chroma * 3.0;
        dl * dl + dc * dc + dh_weighted * dh_weighted
    };

    // K-Means iterations
    let mut final_counts = vec![0.0f32; k];
    for _ in 0..20 {
        let mut counts = vec![0.0f32; k];
        let mut sums = vec![(0.0f32, 0.0f32, 0.0f32); k];

        let cent_data: Vec<CentroidData> = centroids
            .iter()
            .map(|c| CentroidData {
                l: c.l,
                c: (c.a.powi(2) + c.b.powi(2)).sqrt(),
                h: c.b.atan2(c.a),
                is_dark: c.l < 0.6,
            })
            .collect();
        let cd_slice = &cent_data[..];

        for p in &packed_pixels {
            let mut min_dist = f32::MAX;
            let mut best_idx = 0;

            for (i, cd) in cd_slice.iter().enumerate() {
                let dl = (p.l - cd.l) * 2.0;
                let dl_sq = dl * dl;
                if dl_sq >= min_dist {
                    continue;
                }

                let dc = (p.c - cd.c) * 4.0;
                let dc_sq = dc * dc;
                let base_dist = dl_sq + dc_sq;
                if base_dist >= min_dist {
                    continue;
                }

                let mut d_h_angle = (p.h - cd.h).abs();
                if d_h_angle > std::f32::consts::PI {
                    d_h_angle = std::f32::consts::PI * 2.0 - d_h_angle;
                }

                let mut eff_chroma = p.c.max(cd.c);
                if p.is_dark && cd.is_dark && eff_chroma > 0.015 {
                    eff_chroma = eff_chroma.max(0.04);
                }
                eff_chroma = eff_chroma.min(0.25);

                let dh_weighted = d_h_angle * eff_chroma * 3.0;
                let dist_sq = base_dist + dh_weighted * dh_weighted;

                if dist_sq < min_dist {
                    min_dist = dist_sq;
                    best_idx = i;
                }
            }

            if let (Some(c_slot), Some(s_slot)) = (counts.get_mut(best_idx), sums.get_mut(best_idx))
            {
                *c_slot += p.weight;
                s_slot.0 += p.l * p.weight;
                s_slot.1 += p.a * p.weight;
                s_slot.2 += p.b * p.weight;
            }
        }

        let mut max_shift = 0.0f32;
        for ((centroid, &count), &(sum_l, sum_a, sum_b)) in
            centroids.iter_mut().zip(counts.iter()).zip(sums.iter())
        {
            if count > 0.0 {
                let new_l = sum_l / count;
                let new_a = sum_a / count;
                let new_b = sum_b / count;

                let shift = calc_dist_centroids(centroid, &Oklab { l: new_l, a: new_a, b: new_b });

                max_shift = max_shift.max(shift);
                centroid.l = new_l;
                centroid.a = new_a;
                centroid.b = new_b;
            }
        }
        if max_shift < 1e-6 {
            final_counts = counts;
            break;
        }
        final_counts = counts;
    }

    let mut clusters: Vec<(f32, Oklab)> =
        centroids.into_iter().zip(final_counts.iter().copied()).map(|(c, cnt)| (cnt, c)).collect();

    clusters.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));

    let mut unique_centroids: Vec<(f32, Oklab)> = Vec::new();
    let total_pixels: f32 = clusters.iter().map(|(count, _)| count).sum();

    for (count, c) in clusters {
        if count <= 0.0 {
            continue;
        }

        let mut too_close = false;
        let is_tiny_spot = count < (total_pixels * 0.015);

        for &(kept_count, kept_c) in &unique_centroids {
            let dist = calc_dist_centroids(&c, &kept_c);
            let is_dark_collision = c.l < 0.35 && kept_c.l < 0.35;

            let tiny_merge_dist = if is_dark_collision { 0.0005 } else { 0.0015 };
            let standard_merge_dist = if is_dark_collision { 0.0001 } else { 0.0003 };

            if dist < standard_merge_dist
                || (is_tiny_spot && dist < tiny_merge_dist && count < kept_count * 0.5)
            {
                too_close = true;
                break;
            }
        }

        if !too_close {
            unique_centroids.push((count, c));
        }
    }

    if unique_centroids.is_empty() {
        return vec![(egui::Color32::BLACK, 1.0 / k as f32); k];
    }

    let final_k = unique_centroids.len();
    let grey_threshold = 0.01;

    let mut chromatic_buckets: std::collections::HashSet<i32> = std::collections::HashSet::new();
    let mut bucket_counts: [u32; 8] = [0; 8];
    for (_, c) in &unique_centroids {
        let chroma = (c.a.powi(2) + c.b.powi(2)).sqrt();
        if chroma >= grey_threshold {
            let mut h = c.b.atan2(c.a);
            if h < 0.0 {
                h += std::f32::consts::PI * 2.0;
            }
            let bucket = (((h * 8.0) / (std::f32::consts::PI * 2.0)).round() as i32).rem_euclid(8);
            chromatic_buckets.insert(bucket);
            if let Some(slot) = bucket_counts.get_mut(bucket as usize) {
                *slot = slot.saturating_add(1);
            }
        }
    }

    let use_lightness_only =
        pal_sort == crate::db::PaletteSort::Luminance || chromatic_buckets.len() <= 2;

    let dominant_bucket = bucket_counts
        .iter()
        .enumerate()
        .max_by_key(|&(_, cnt)| cnt)
        .map(|(i, _)| i as i32)
        .unwrap_or(0);

    let total_weight: f32 = unique_centroids.iter().map(|(w, _)| w).sum();
    let total_weight = if total_weight > 0.0 { total_weight } else { 1.0 };

    let mut result: Vec<(egui::Color32, f32)> = Vec::with_capacity(final_k);
    let mut sort_keys: Vec<(i32, u32)> = Vec::with_capacity(final_k);

    for &(weight, ref centroid) in unique_centroids.iter().take(final_k) {
        let l_key = (centroid.l.clamp(0.0, 1.0) * 1000.0) as u32;

        if use_lightness_only {
            sort_keys.push((0, l_key));
        } else {
            let chroma = (centroid.a.powi(2) + centroid.b.powi(2)).sqrt();
            if chroma < grey_threshold {
                sort_keys.push((dominant_bucket, l_key));
            } else {
                let mut h = centroid.b.atan2(centroid.a);
                if h < 0.0 {
                    h += std::f32::consts::PI * 2.0;
                }
                let hue_bucket =
                    (((h * 8.0) / (std::f32::consts::PI * 2.0)).round() as i32).rem_euclid(8);
                sort_keys.push((hue_bucket, l_key));
            }
        }

        let srgb_linear = oklab_to_linear_srgb(*centroid);
        let r = (linear_to_srgb(srgb_linear.r).clamp(0.0, 1.0) * 255.0).round() as u8;
        let g = (linear_to_srgb(srgb_linear.g).clamp(0.0, 1.0) * 255.0).round() as u8;
        let b = (linear_to_srgb(srgb_linear.b).clamp(0.0, 1.0) * 255.0).round() as u8;
        result.push((egui::Color32::from_rgb(r, g, b), weight / total_weight));
    }

    let mut keyed: Vec<((i32, u32), (egui::Color32, f32))> =
        sort_keys.into_iter().zip(result).collect();
    keyed.sort_by_key(|&(key, _)| key);
    keyed.into_iter().map(|(_, entry)| entry).collect()
}

/// Compute histogram and palette from a DynamicImage by thumbnailing to 128x128,
/// converting to Oklab once, then computing both histogram (from L) and palette
/// (via K-means++) from the same buffer.
/// Shared by the disk-based fallback paths (standard images and RAW).
fn compute_histogram_from_dynamic_image(
    img: &image::DynamicImage,
    palette_config: crate::db::PaletteConfig,
) -> HistPalette {
    let crate::db::PaletteConfig {
        dominant_colors,
        saturation_bias: sat_bias,
        palette_sort: pal_sort,
    } = palette_config;
    let rgba = img.to_rgba8();
    let (src_w, src_h) = rgba.dimensions();
    let (dst_w, dst_h) = (128u32, 128u32);
    let pixel_type = PixelType::U8x4;
    let total_pixels = (src_w as usize).saturating_mul(src_h as usize);

    if src_w == 0 || src_h == 0 || rgba.as_raw().len() < total_pixels.saturating_mul(4) {
        let k = dominant_colors.clamp(1, 25);
        return HistPalette {
            hist_l: [0; 256],
            hist_a: [0; 256],
            hist_b: [0; 256],
            palette: vec![(egui::Color32::BLACK, 1.0 / k as f32); k],
            blur: blur_backdrop(&[egui::Color32::TRANSPARENT], 1, 1),
        };
    }

    let k = dominant_colors.clamp(1, 25);
    let raw_pixels = rgba.as_raw();
    let sample_count = total_pixels.min(4096);
    let step = total_pixels.checked_div(sample_count).unwrap_or(1).max(1);
    let mut unique_rgb: std::collections::HashMap<(u8, u8, u8), u32> =
        std::collections::HashMap::new();
    for &[r, g, b, a] in raw_pixels.as_chunks::<4>().0.iter().take(total_pixels).step_by(step) {
        if a > 0 {
            let entry = unique_rgb.entry((r, g, b)).or_insert(0u32);
            *entry = entry.saturating_add(1);
        }
        if unique_rgb.len() > k {
            break;
        }
    }

    let low_color_palette: Option<Vec<(egui::Color32, f32)>> = if unique_rgb.len() <= k
        && !unique_rgb.is_empty()
    {
        unique_rgb.clear();
        for &[r, g, b, a] in raw_pixels.as_chunks::<4>().0.iter().take(total_pixels).step_by(step) {
            if a > 0 {
                let entry = unique_rgb.entry((r, g, b)).or_insert(0u32);
                *entry = entry.saturating_add(1);
            }
        }
        let total_sampled: u32 = unique_rgb.values().sum::<u32>().max(1);
        let mut colors: Vec<(Oklab, egui::Color32, f32)> = unique_rgb
            .iter()
            .map(|(&(r, g, b), &count)| {
                let lr = srgb_to_linear(r as f32 / 255.0);
                let lg = srgb_to_linear(g as f32 / 255.0);
                let lb = srgb_to_linear(b as f32 / 255.0);
                let ok = linear_srgb_to_oklab(LinearRgb { r: lr, g: lg, b: lb });
                (ok, egui::Color32::from_rgb(r, g, b), count as f32 / total_sampled as f32)
            })
            .collect();
        colors.sort_by(|a, b| a.0.l.partial_cmp(&b.0.l).unwrap_or(std::cmp::Ordering::Equal));
        Some(colors.into_iter().map(|(_, c, w)| (c, w)).collect())
    } else {
        None
    };

    let resized_successfully = FastImage::from_vec_u8(src_w, src_h, rgba.into_raw(), pixel_type)
        .ok()
        .and_then(|src_image| {
            let mut dst_image = FastImage::new(dst_w, dst_h, pixel_type);
            let mut resizer = Resizer::new();

            resizer
                .resize(&src_image, &mut dst_image, &ResizeOptions::default())
                .ok()
                .map(|_| dst_image)
        });

    const THUMB_PIXELS: usize = 128 * 128;
    let mut thumb: Vec<egui::Color32> = Vec::with_capacity(THUMB_PIXELS);
    let mut oklab_pixels: Vec<Oklab> = Vec::with_capacity(THUMB_PIXELS);

    if let Some(dst_image) = resized_successfully {
        for chunk in dst_image.buffer().as_chunks::<4>().0 {
            thumb.push(egui::Color32::from_rgba_unmultiplied(
                chunk[0], chunk[1], chunk[2], chunk[3],
            ));
            if chunk[3] > 0 {
                let lr = srgb_to_linear(chunk[0] as f32 / 255.0);
                let lg = srgb_to_linear(chunk[1] as f32 / 255.0);
                let lb = srgb_to_linear(chunk[2] as f32 / 255.0);
                oklab_pixels.push(linear_srgb_to_oklab(LinearRgb { r: lr, g: lg, b: lb }));
            }
        }
    } else {
        let thumb_img =
            img.resize_exact(dst_w, dst_h, image::imageops::FilterType::Lanczos3).to_rgba8();
        for p in thumb_img.pixels() {
            thumb.push(egui::Color32::from_rgba_unmultiplied(p[0], p[1], p[2], p[3]));
            if p[3] > 0 {
                let lr = srgb_to_linear(p[0] as f32 / 255.0);
                let lg = srgb_to_linear(p[1] as f32 / 255.0);
                let lb = srgb_to_linear(p[2] as f32 / 255.0);
                oklab_pixels.push(linear_srgb_to_oklab(LinearRgb { r: lr, g: lg, b: lb }));
            }
        }
    }

    let (hist_l, hist_a, hist_b) = build_histograms(&oklab_pixels);

    let palette = low_color_palette
        .unwrap_or_else(|| kmeans_palette(&oklab_pixels, dominant_colors, sat_bias, pal_sort));

    HistPalette {
        hist_l,
        hist_a,
        hist_b,
        palette,
        blur: blur_backdrop(&thumb, dst_w as usize, dst_h as usize),
    }
}

/// Compute histogram and palette from a standard image file
fn compute_histogram_from_image(
    path: &Path,
    palette_config: crate::db::PaletteConfig,
) -> Option<HistPalette> {
    let ext = path
        .extension()
        .and_then(|s| s.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();

    // Fast path for formats the `image` crate doesn't support natively
    if matches!(ext.as_str(), "heic" | "heif" | "jp2" | "j2k" | "jxl" | "pdf" | "tif" | "tiff") {
        if let Ok(bytes) = std::fs::read(path) {
            match crate::scanner::load_image_fast(path, &bytes) {
                Ok(dyn_img) => {
                    // Explicit return here exits the function early with our data
                    return Some(compute_histogram_from_dynamic_image(&dyn_img, palette_config));
                },
                Err(e) => {
                    // Log the actual error that bubbled up and explicitly return None
                    eprintln!(
                        "[DEBUG-HISTOGRAM] scanner::load_image_fast failed for {:?}: {}",
                        path, e
                    );
                    return None;
                },
            }
        } else {
            eprintln!("[DEBUG-HISTOGRAM] Failed to read bytes for {:?}", path);
            return None;
        }
    }

    // Standard fallback using the `image` crate
    let img = match image::open(path) {
        Ok(i) => i,
        Err(e) => {
            eprintln!("[DEBUG-HISTOGRAM] image::open failed for {:?}: {}", path, e);
            return None;
        },
    };

    Some(compute_histogram_from_dynamic_image(&img, palette_config))
}

/// Compute histogram and palette from a RAW file using rsraw
fn compute_histogram_from_raw(
    path: &Path,
    palette_config: crate::db::PaletteConfig,
) -> Option<HistPalette> {
    let data = match fs::read(path) {
        Ok(d) => d,
        Err(e) => {
            eprintln!("[DEBUG-HISTOGRAM] Failed to read RAW file {:?}: {}", path, e);
            return None;
        },
    };

    let mut raw = match rsraw::RawImage::open(&data) {
        Ok(r) => r,
        Err(e) => {
            eprintln!(
                "[DEBUG-HISTOGRAM] rsraw failed to open {:?}: {}. Trying EXIF fallback...",
                path, e
            );
            // Re-use the fallback from the main loader!
            if let Some((color_img, _)) = extract_biggest_exif_preview(path, &data) {
                eprintln!("[DEBUG-HISTOGRAM] EXIF fallback success for {:?}", path);
                return Some(compute_histogram_from_colorimage(&color_img, palette_config, false));
            } else {
                eprintln!("[DEBUG-HISTOGRAM] EXIF fallback also failed for {:?}", path);
                return None;
            }
        },
    };

    // Try to extract thumbnail first (faster)
    match raw.extract_thumbs() {
        Ok(thumbs) => {
            if let Some(best_thumb) = thumbs
                .into_iter()
                .filter(|t| matches!(t.format, rsraw::ThumbFormat::Jpeg))
                .max_by_key(|t| (t.width as u64).saturating_mul(t.height as u64))
            {
                match image::load_from_memory(&best_thumb.data) {
                    Ok(img) => {
                        return Some(compute_histogram_from_dynamic_image(&img, palette_config));
                    },
                    Err(e) => eprintln!(
                        "[DEBUG-HISTOGRAM] image::load_from_memory failed on rsraw thumb for {:?}: {}",
                        path, e
                    ),
                }
            } else {
                eprintln!(
                    "[DEBUG-HISTOGRAM] No suitable JPEG thumbnail found by rsraw for {:?}",
                    path
                );
            }
        },
        Err(e) => eprintln!("[DEBUG-HISTOGRAM] rsraw.extract_thumbs failed for {:?}: {}", path, e),
    }

    // Fallback: process the full RAW (slower)
    eprintln!("[DEBUG-HISTOGRAM] Falling back to full RAW decode for {:?}", path);
    if let Err(e) = raw.unpack() {
        eprintln!("[DEBUG-HISTOGRAM] rsraw.unpack failed for {:?}: {}", path, e);
        return None;
    }

    raw.set_use_camera_wb(true);
    match raw.process::<{ rsraw::BIT_DEPTH_8 }>() {
        Ok(processed) => {
            // Not raw.width()/height(): LibRaw applies sizes.flip during
            // process(), so for a portrait shot those are transposed relative
            // to the buffer and the length checks below fall through to the
            // "size mismatch" arm, leaving the image with no histogram at all.
            let w = processed.width() as usize;
            let h = processed.height() as usize;

            let mono_len = w.saturating_mul(h);
            if processed.len() == mono_len {
                // Monochrome: construct grayscale DynamicImage
                if let Some(gray_buf) =
                    image::GrayImage::from_raw(w as u32, h as u32, processed.to_vec())
                {
                    return Some(compute_histogram_from_dynamic_image(
                        &image::DynamicImage::ImageLuma8(gray_buf),
                        palette_config,
                    ));
                } else {
                    eprintln!("[DEBUG-HISTOGRAM] Failed to create GrayImage buffer for {:?}", path);
                }
            } else if processed.len() == mono_len.saturating_mul(3) {
                // RGB: construct DynamicImage
                if let Some(img_buf) =
                    image::RgbImage::from_raw(w as u32, h as u32, processed.to_vec())
                {
                    return Some(compute_histogram_from_dynamic_image(
                        &image::DynamicImage::ImageRgb8(img_buf),
                        palette_config,
                    ));
                } else {
                    eprintln!("[DEBUG-HISTOGRAM] Failed to create RgbImage buffer for {:?}", path);
                }
            } else {
                eprintln!(
                    "[DEBUG-HISTOGRAM] RAW size mismatch for {:?}: w={}, h={}, len={}",
                    path,
                    w,
                    h,
                    processed.len()
                );
            }
        },
        Err(e) => {
            eprintln!("[DEBUG-HISTOGRAM] rsraw.process failed for {:?}: {}", path, e);
        },
    }

    None
}

/// Worker pool for histogram/palette requests that missed the preload cache.
///
/// `palette_config` is captured once at spawn, exactly as `spawn_image_loader_pool`
/// does, so a config change needs a restart to take effect either way.
pub(super) fn spawn_histogram_pool(
    palette_config: crate::db::PaletteConfig,
) -> (Sender<PathBuf>, Receiver<(PathBuf, Option<HistPalette>)>) {
    let (tx, rx) = unbounded::<PathBuf>();
    let (result_tx, result_rx) = unbounded();

    // Two threads is plenty. Only the image on screen needs an overlay, so a
    // deeper pool would just decode files the user has already left behind.
    for _ in 0..2 {
        let rx_clone = rx.clone();
        let tx_clone = result_tx.clone();
        let pcfg = palette_config;
        thread::spawn(move || {
            while let Ok(path) = rx_clone.recv() {
                let data = if is_raw_ext(&path) {
                    compute_histogram_from_raw(&path, pcfg)
                } else {
                    compute_histogram_from_image(&path, pcfg)
                };

                if let Some(ref d) = data {
                    let colors_str: Vec<String> = d
                        .palette
                        .iter()
                        .map(|(c, w)| {
                            format!("({}, {}, {} {:.0}%)", c.r(), c.g(), c.b(), w * 100.0)
                        })
                        .collect();
                    eprintln!(
                        "[PALETTE-FALLBACK] {:?}: [{}]",
                        path.file_name().unwrap_or_default(),
                        colors_str.join(", ")
                    );
                }

                if tx_clone.send((path, data)).is_err() {
                    break;
                }
            }
        });
    }

    (tx, result_rx)
}

/// Render greyscale histogram and dominant palette from cached data.
///
/// A cache miss queues the work and draws nothing this frame; the result
/// arrives via `histogram_result_rx` and the next frame picks it up.
pub(super) fn render_histogram(
    app: &mut GuiApp,
    ui: &mut egui::Ui,
    available_rect: egui::Rect,
    path: &Path,
) {
    let histogram_mode = app.histogram_mode;

    // Cache first (HashMap keyed by path, populated during preload or by the
    // histogram pool). `histogram_pending` keeps a miss from re-queuing the
    // same path every frame; it is cleared alongside `cached_histogram` when
    // the retention set changes, which is also what lets a failed compute be
    // retried after navigating away and back.
    let Some(hp) = app.cached_histogram.get(path).cloned() else {
        if app.histogram_pending.insert(path.to_path_buf())
            && app.histogram_request_tx.send(path.to_path_buf()).is_err()
        {
            app.histogram_pending.remove(path);
        }
        return;
    };

    let window_width = ui.ctx().input(|i| {
        i.viewport()
            .inner_rect
            .or(i.viewport().outer_rect)
            .map(|r| r.width())
            .unwrap_or(available_rect.width())
    });

    let hist_width = window_width * 0.10;
    let hist_height = hist_width * 0.75;
    let swatch_height = 16.0;

    // Dynamic height: standard grid uses multiple rows, proportional strip uses
    // one row.
    let palette_total_height = if histogram_mode == 2 {
        // Proportional strip: single row
        swatch_height + 4.0
    } else {
        // Standard grid: rows of 5
        let num_rows = hp.palette.len().max(1).div_ceil(5);
        (num_rows as f32) * (swatch_height + 4.0)
    };
    let total_height = hist_height + palette_total_height;
    let padding = 10.0;

    let hist_rect = egui::Rect::from_min_size(
        egui::pos2(available_rect.min.x + padding, available_rect.max.y - total_height - padding),
        egui::vec2(hist_width, hist_height),
    );
    // Shield: register a click_and_drag widget covering the entire histogram
    // overlay (hist + palette below) so image-pan drags don't bleed through.
    // Allocated BEFORE the inner hist_rect/swatch interactions so those land
    // on top of it in egui's z-order and keep working (hover for scroll wheel,
    // hover for swatch tooltips). The shield catches everything else.
    let shield_rect =
        egui::Rect::from_min_size(hist_rect.min, egui::vec2(hist_rect.width(), total_height + 4.0));

    // Frosted backdrop. The pre-blurred thumbnail is painted through the same
    // quad -> UV mapping the image blit uses, so it stays registered with what
    // is actually behind the overlay under pan, zoom, rotation and flips.
    // Clipped to where the image really is: where it isn't, the scrim below is
    // all the background there is to draw.
    if let Some(placement) = app.last_image_placement {
        let blur_rect = shield_rect.intersect(placement.rect).intersect(ui.painter().clip_rect());
        if blur_rect.is_positive() {
            let tex = app.blur_textures.entry(path.to_path_buf()).or_insert_with(|| {
                ui.ctx().load_texture(
                    format!("blur_{}", path.display()),
                    hp.blur.clone(),
                    egui::TextureOptions::LINEAR,
                )
            });
            let mut mesh = egui::Mesh::with_texture(tex.id());
            for corner in [
                blur_rect.left_top(),
                blur_rect.right_top(),
                blur_rect.right_bottom(),
                blur_rect.left_bottom(),
            ] {
                mesh.vertices.push(egui::epaint::Vertex {
                    pos: corner,
                    uv: placement.uv_at(corner),
                    color: egui::Color32::WHITE,
                });
            }
            mesh.indices.extend_from_slice(&[0, 1, 2, 0, 2, 3]);
            ui.painter().add(egui::Shape::mesh(mesh));
        }
    }

    let _ = ui.interact(
        shield_rect,
        egui::Id::unique("histogram_overlay_shield"),
        egui::Sense::click_and_drag(),
    );

    // Use a thread-local timer to debounce scroll wheel events so it doesn't flicker wildly
    thread_local! {
        static LAST_HIST_SWITCH: std::cell::RefCell<std::time::Instant> = std::cell::RefCell::new(std::time::Instant::now());
    }

    let response = ui.interact(hist_rect, ui.scope_id().with("hist_scroll"), egui::Sense::hover());
    if response.hovered() {
        let scroll = ui.input(|i| i.smooth_scroll_delta.y);

        if scroll.abs() > 0.1 {
            LAST_HIST_SWITCH.with(|last| {
                let mut last_mut = last.borrow_mut();
                // 200ms debounce
                if last_mut.elapsed().as_secs_f32() > 0.2 {
                    if scroll > 0.0 {
                        app.histogram_channel = app.histogram_channel.wrapping_add(1) % 3;
                    } else {
                        app.histogram_channel = app.histogram_channel.wrapping_add(2) % 3;
                    }
                    *last_mut = std::time::Instant::now();
                }
            });
        }
    }

    let hist_to_draw = match app.histogram_channel {
        1 => &hp.hist_a,
        2 => &hp.hist_b,
        _ => &hp.hist_l,
    };

    draw_histogram(ui, hist_rect, hist_to_draw, &hp.palette, app.histogram_channel, histogram_mode);
}

/// Draw histogram bars and dominant color palette
fn draw_histogram(
    ui: &mut egui::Ui,
    hist_rect: egui::Rect,
    hist: &[u32; 256],
    palette: &[(egui::Color32, f32)],
    channel: usize,
    histogram_mode: u8,
) {
    // Find max value for normalization
    let max_val = hist[1..255].iter().copied().max().unwrap_or(1).max(1);
    let hist_width = hist_rect.width();
    let hist_height = hist_rect.height();

    // 1. Draw Histogram Background
    // Lighter than it was: there is a blurred backdrop under this now, and at
    // alpha 180 the frost was invisible. This is only what keeps the bars and
    // the channel label legible over a bright image.
    ui.painter().rect_filled(hist_rect, 0.0, egui::Color32::from_black_alpha(110));

    // 2. Draw Histogram Bars
    let bar_width = hist_width / 256.0;
    let usable_height = hist_height - 4.0;

    for (i, &count) in hist.iter().enumerate() {
        if count == 0 {
            continue;
        }

        let normalized = (count as f32 / max_val as f32).min(1.0);
        let bar_height = normalized * usable_height;

        let x = hist_rect.min.x + (i as f32) * bar_width;
        let y_bottom = hist_rect.max.y - 2.0;
        let y_top = y_bottom - bar_height;

        let grey = (i as u8).saturating_add(40).min(220);
        let color = egui::Color32::from_gray(grey);

        ui.painter().rect_filled(
            egui::Rect::from_min_max(
                egui::pos2(x, y_top),
                egui::pos2(x + bar_width.max(1.0), y_bottom),
            ),
            0.0,
            color,
        );
    }

    ui.painter().rect_stroke(
        hist_rect,
        0.0,
        egui::Stroke::new(1.0, egui::Color32::GRAY),
        egui::StrokeKind::Outside,
    );

    // Draw the active channel label on top of the histogram
    let label = match channel {
        1 => "A",
        2 => "B",
        _ => "L",
    };
    ui.painter().text(
        egui::pos2(hist_rect.min.x + 6.0, hist_rect.min.y + 4.0),
        egui::Align2::LEFT_TOP,
        label,
        egui::FontId::new(14.0, egui::FontFamily::Proportional),
        egui::Color32::WHITE,
    );

    // 3. Draw Palette Swatches
    let swatch_height = 16.0;

    if histogram_mode == 2 {
        // Proportional strip: each swatch width is proportional to its pixel weight
        let strip_y = hist_rect.max.y + 4.0;
        let mut x = hist_rect.min.x;

        for &(color, weight) in palette {
            let w = (weight * hist_width).max(1.0);
            let swatch_rect =
                egui::Rect::from_min_size(egui::pos2(x, strip_y), egui::vec2(w, swatch_height));
            ui.painter().rect_filled(swatch_rect, 0.0, color);
            // Allocate the rect for interaction and attach a tooltip
            ui.allocate_rect(swatch_rect, egui::Sense::hover()).on_hover_ui(|tip| {
                tip.horizontal(|tip| {
                    let box_size = swatch_height + 8.0; // 16 + 4px border on each side
                    let (tip_rect, _) = tip
                        .allocate_exact_size(egui::vec2(box_size, box_size), egui::Sense::hover());
                    let border_color = opposite_color(color);
                    let inset = tip_rect.shrink(2.0); // shrink by half the stroke width
                    tip.painter().rect_filled(inset, 0.0, color);
                    tip.painter().rect_stroke(
                        tip_rect,
                        2.0,
                        egui::Stroke::new(4.0, border_color),
                        egui::StrokeKind::Inside,
                    );
                    tip.label(format!(
                        "RGB: {}, {}, {}\n{:.1}%",
                        color.r(),
                        color.g(),
                        color.b(),
                        weight * 100.0
                    ));
                });
            });
            x += w;
        }

        // Border around the full strip
        let strip_rect = egui::Rect::from_min_size(
            egui::pos2(hist_rect.min.x, strip_y),
            egui::vec2(hist_width, swatch_height),
        );
        ui.painter().rect_stroke(
            strip_rect,
            0.0,
            egui::Stroke::new(1.0, egui::Color32::GRAY),
            egui::StrokeKind::Outside,
        );
    } else {
        // Standard grid: rows of 5 equal-width swatches
        let colors_per_row = 5usize;
        let swatch_width = hist_width / colors_per_row as f32;

        for (row, row_palette) in palette.chunks(colors_per_row).enumerate() {
            let row_y = hist_rect.max.y + 4.0 + (row as f32) * (swatch_height + 4.0);

            for (i, &(color, weight)) in row_palette.iter().enumerate() {
                let x = hist_rect.min.x + (i as f32) * swatch_width;

                let swatch_rect = egui::Rect::from_min_size(
                    egui::pos2(x, row_y),
                    egui::vec2(swatch_width, swatch_height),
                );

                ui.painter().rect_filled(swatch_rect, 0.0, color);

                // Allocate the rect for interaction and attach a tooltip
                ui.allocate_rect(swatch_rect, egui::Sense::hover()).on_hover_ui(|tip| {
                    tip.horizontal(|tip| {
                        let box_size = swatch_height + 8.0; // 16 + 4px border on each side
                        let (tip_rect, _) = tip.allocate_exact_size(
                            egui::vec2(box_size, box_size),
                            egui::Sense::hover(),
                        );
                        let border_color = opposite_color(color);
                        let inset = tip_rect.shrink(2.0); // shrink by half the stroke width
                        tip.painter().rect_filled(inset, 0.0, color);
                        tip.painter().rect_stroke(
                            tip_rect,
                            2.0,
                            egui::Stroke::new(4.0, border_color),
                            egui::StrokeKind::Inside,
                        );
                        tip.label(format!(
                            "RGB: {}, {}, {}\n{:.1}%",
                            color.r(),
                            color.g(),
                            color.b(),
                            weight * 100.0
                        ));
                    });
                });
            }

            // Draw a border encompassing this row's color strip
            let row_color_count = row_palette.len();
            let row_strip_width = row_color_count as f32 * swatch_width;
            let palette_rect = egui::Rect::from_min_size(
                egui::pos2(hist_rect.min.x, row_y),
                egui::vec2(row_strip_width, swatch_height),
            );

            ui.painter().rect_stroke(
                palette_rect,
                0.0,
                egui::Stroke::new(1.0, egui::Color32::GRAY),
                egui::StrokeKind::Outside,
            );
        }
    }
}

/// Render EXIF information overlay, using cached data if available
/// Position: to the right of histogram if shown, otherwise bottom-left corner
pub(super) fn render_exif(
    app: &mut GuiApp,
    ui: &mut egui::Ui,
    available_rect: egui::Rect,
    path: &Path,
) {
    let exif_tags = &app.ctx.gui_config.exif_tags;
    if exif_tags.is_empty() {
        return;
    }

    let decimal_mode = &app.ctx.gui_config.decimal_coords.unwrap_or(false);
    let use_gps = app.state.use_gps_utc;

    // Check cache first
    let tags = if let Some((cached_path, cached_tags)) = &app.cached_exif {
        if cached_path == path {
            cached_tags.clone()
        } else {
            // Cache miss (or invalidated by 'G')
            let new_tags = scanner::get_exif_tags(path, exif_tags, *decimal_mode, use_gps);
            app.cached_exif = Some((path.to_path_buf(), new_tags.clone()));
            // Check fallback warning during load
            if use_gps && !crate::exif_extract::has_gps_time(path) {
                // We only warn if the user explicitly wanted Sun Position
                if exif_tags.iter().any(|t| t.eq_ignore_ascii_case("DerivedSunPosition")) {
                    app.state.status_message =
                        Some(("Sun Position: GPS Time missing, using Local.".to_string(), true));
                    app.state.status_set_time = Some(std::time::Instant::now());
                }
            }

            new_tags
        }
    } else {
        let new_tags = scanner::get_exif_tags(path, exif_tags, *decimal_mode, use_gps);
        app.cached_exif = Some((path.to_path_buf(), new_tags.clone()));
        new_tags
    };

    if tags.is_empty() {
        return;
    }

    // Extract Sun Position if present and update GPS map
    if let Some((_, val_str)) = tags.iter().find(|(k, _)| k == "Sun Position")
        && let Some((elevation, azimuth)) = crate::position::parse_sun_pos_string(val_str)
    {
        app.gps_map.set_sun_position(path, elevation, azimuth);
    }

    // Get window width for positioning
    let window_width = ui.ctx().input(|i| {
        i.viewport()
            .inner_rect
            .or(i.viewport().outer_rect)
            .map(|r| r.width())
            .unwrap_or(available_rect.width())
    });

    let padding = 10.0;
    let line_height = 14.0;
    let exif_height = (tags.len() as f32) * line_height + 8.0;

    // Calculate position: to the right of histogram if shown, else bottom-left
    let exif_x = if app.histogram_mode > 0 {
        let hist_width = window_width * 0.10;
        available_rect.min.x + padding + hist_width + padding
    } else {
        available_rect.min.x + padding
    };

    // Estimate width based on content
    let max_label_width = tags
        .iter()
        .map(|(name, value)| name.len().saturating_add(value.len()).saturating_add(2))
        .max()
        .unwrap_or(20) as f32
        * 7.0;
    let exif_width = max_label_width.clamp(150.0, 300.0);

    let exif_rect = egui::Rect::from_min_size(
        egui::pos2(exif_x, available_rect.max.y - exif_height - padding),
        egui::vec2(exif_width, exif_height),
    );

    let painter = ui.painter();

    // Draw background
    painter.rect_filled(exif_rect, 4.0, egui::Color32::from_black_alpha(200));

    // Draw EXIF tags
    let text_x = exif_rect.min.x + 6.0;
    let mut text_y = exif_rect.min.y + 4.0;

    for (name, value) in &tags {
        // Draw tag name in gray
        painter.text(
            egui::pos2(text_x, text_y),
            egui::Align2::LEFT_TOP,
            format!("{}: ", name),
            egui::FontId::new(11.0, egui::FontFamily::Monospace),
            egui::Color32::GRAY,
        );

        // Calculate offset for value (approximate)
        let name_width = name.len().saturating_add(2) as f32 * 6.5;

        // Draw value in white
        painter.text(
            egui::pos2(text_x + name_width, text_y),
            egui::Align2::LEFT_TOP,
            value,
            egui::FontId::new(11.0, egui::FontFamily::Monospace),
            egui::Color32::WHITE,
        );

        text_y += line_height;
    }

    // Draw border
    painter.rect_stroke(
        exif_rect,
        4.0,
        egui::Stroke::new(1.0, egui::Color32::DARK_GRAY),
        egui::StrokeKind::Outside,
    );

    // Shield: register a click_and_drag widget over the entire overlay so that
    // image-pan drags (allocated earlier in this frame) don't bleed through.
    // Allocated last on this Ui, so it wins egui's hit-test against the pan rect.
    let _ = ui.interact(
        exif_rect,
        egui::Id::unique("exif_overlay_shield"),
        egui::Sense::click_and_drag(),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn image_load_failure_classifies_read_errors() {
        let perm = ImageLoadFailure::from_read_error(&std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "permission denied",
        ));
        assert_eq!(perm.kind, ImageLoadFailureKind::PermissionDenied);
        assert!(perm.message.contains("Failed to read file:"));

        for kind in [
            std::io::ErrorKind::UnexpectedEof,
            std::io::ErrorKind::Interrupted,
            std::io::ErrorKind::WouldBlock,
        ] {
            let transient = ImageLoadFailure::from_read_error(&std::io::Error::new(kind, "io"));
            assert_eq!(transient.kind, ImageLoadFailureKind::Transient);
        }

        let missing = ImageLoadFailure::from_read_error(&std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "no such file",
        ));
        assert_eq!(missing.kind, ImageLoadFailureKind::Permanent);
    }

    #[test]
    fn image_load_failure_classifies_decode_errors() {
        for msg in [
            "Premature EOF while reading JPEG",
            "unexpected end of file",
            "image has 0 bytes",
            "empty input buffer",
            "truncated stream",
        ] {
            let failure = ImageLoadFailure::from_decode_error(msg.to_string());
            assert_eq!(failure.kind, ImageLoadFailureKind::Transient, "for message: {msg}");
        }

        let permanent = ImageLoadFailure::from_decode_error("Invalid JPEG header".to_string());
        assert_eq!(permanent.kind, ImageLoadFailureKind::Permanent);
    }

    #[cfg(unix)]
    #[test]
    fn loader_pool_reports_permission_denied_then_loads_after_chmod()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::PermissionsExt;

        struct RestoreModeGuard {
            path: PathBuf,
        }
        impl Drop for RestoreModeGuard {
            fn drop(&mut self) {
                let _ =
                    std::fs::set_permissions(&self.path, std::fs::Permissions::from_mode(0o644));
            }
        }

        let dir = tempfile::tempdir()?;
        let img_path = dir.path().join("sample.png");
        let img = image::RgbImage::from_pixel(2, 2, image::Rgb([10, 20, 30]));
        img.save(&img_path)?;

        let _guard = RestoreModeGuard { path: img_path.clone() };
        std::fs::set_permissions(&img_path, std::fs::Permissions::from_mode(0o000))?;

        // Root ignores mode 000 on Unix; skip the permission assertion in that environment.
        if std::fs::File::open(&img_path).is_ok() {
            return Ok(());
        }

        let gui_cfg = crate::configs::GuiConfig::default();
        let (tx, rx) = spawn_image_loader_pool(
            false,
            [0u8; 32],
            crate::db::PaletteConfig::from_gui_config(&gui_cfg),
            crate::db::HdrConfig::from_gui_config(&gui_cfg),
            Arc::new(AtomicBool::new(false)),
            Arc::new(DeepColorCaps::default()),
        );

        tx.send((img_path.clone(), 0, 0))?;
        let ((resp_path, _, _), result) = rx.recv_timeout(Duration::from_secs(5))?;
        assert_eq!(resp_path, img_path);
        match result {
            ImageLoadResult::Failed(failure) => {
                assert_eq!(failure.kind, ImageLoadFailureKind::PermissionDenied);
            },
            _ => return Err("expected PermissionDenied failure for mode 000 file".into()),
        }

        std::fs::set_permissions(&img_path, std::fs::Permissions::from_mode(0o644))?;
        tx.send((img_path.clone(), 0, 0))?;
        let ((resp_path, _, _), result) = rx.recv_timeout(Duration::from_secs(5))?;
        assert_eq!(resp_path, img_path);
        match result {
            ImageLoadResult::Loaded(_, dims, _, _, _, _) => {
                assert_eq!(dims, (2, 2));
            },
            ImageLoadResult::LoadedDeep { resolution, .. } => {
                assert_eq!(resolution, (2, 2));
            },
            ImageLoadResult::AnimatedLoaded { .. } => {
                return Err("unexpected AnimatedLoaded for static PNG".into());
            },
            ImageLoadResult::Failed(failure) => {
                return Err(format!("expected load success after chmod, got: {:?}", failure).into());
            },
        }

        Ok(())
    }

    #[test]
    fn load_preview_thumbnail_downscales_and_preserves_aspect()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let img_path = dir.path().join("wide.png");
        let img = image::RgbImage::from_pixel(400, 200, image::Rgb([40, 120, 200]));
        img.save(&img_path)?;

        let thumb = load_preview_thumbnail(&img_path, 100).map_err(std::io::Error::other)?;
        assert_eq!(thumb.resolution(), [100, 50]);
        Ok(())
    }
}

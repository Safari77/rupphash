use std::{borrow::Cow, sync::Arc};

use eframe::egui;
use egui_wgpu::wgpu;

use super::types::DeepPixels;

/// Rgba16Float's ~11-bit precision is finer than a quarter of a 10-bit output code step —
/// nothing the 10-bit pipeline can show is lost.
pub(super) const LUT_FORMAT: wgpu::TextureFormat = wgpu::TextureFormat::Rgba16Float;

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

/// Above this on-screen magnification, switch to nearest-neighbour sampling so
/// individual pixels stay crisp when pixel-peeping. Below it, linear.
pub(super) const NEAREST_ZOOM_THRESHOLD: f32 = 2.0;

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
pub(super) fn gpu_debug_mode() -> u32 {
    static MODE: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    *MODE.get_or_init(|| {
        std::env::var("PHDUPES_GPU_DEBUG").ok().and_then(|v| v.parse().ok()).unwrap_or(0)
    })
}

/// Print `msg` only when it differs from the last one for this slot, so
/// per-frame diagnostics don't flood the terminal.
pub(super) fn log_changed(slot: &std::sync::Mutex<String>, msg: String) {
    if let Ok(mut last) = slot.lock()
        && *last != msg
    {
        eprintln!("{}", msg);
        *last = msg;
    }
}

/// Pipeline and shared bindings, created once and stashed in
/// `egui_wgpu::Renderer::callback_resources`.
pub(super) struct GpuImagePipeline {
    pipeline: wgpu::RenderPipeline,
    /// Layout of group 1 (the per-image texture view).
    texture_layout: wgpu::BindGroupLayout,
    /// 3D LUT
    pub(super) lut_layout: wgpu::BindGroupLayout,
    uniform_buffer: wgpu::Buffer,
    /// Group 0 with a linear sampler.
    bind_linear: wgpu::BindGroup,
    /// Group 0 with a nearest sampler.
    bind_nearest: wgpu::BindGroup,
    pub(super) dummy_lut_bind_group: Arc<wgpu::BindGroup>,
}

/// A decoded image living in VRAM as `Rgb10a2Unorm`.
pub struct GpuImage {
    /// Kept alive for as long as the bind group references it.
    _texture: wgpu::Texture,
    pub bind_group: Arc<wgpu::BindGroup>,
    pub size: egui::Vec2,
}

/// Build the 10-bit blit pipeline. Call once, from the `eframe` creation
/// closure, and only when `target_format` is actually 10-bit.
///
/// Returns true when the device also supports `Rgba16Unorm`, which is what
/// backs images with real transparency (10-bit packing only has 2 alpha bits).
pub(in crate::gui) fn init_gpu_image_pipeline(rs: &egui_wgpu::RenderState) -> bool {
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
pub(in crate::gui) fn upload_gpu_image(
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

pub(super) struct ImageCallback {
    pub(super) bind_group: Arc<wgpu::BindGroup>,
    pub(super) lut_bind_group: Arc<wgpu::BindGroup>,
    pub(super) ref_bind_group: Option<Arc<wgpu::BindGroup>>,
    pub(super) target_rect: egui::Rect,
    pub(super) uv_mat: [f32; 4],
    pub(super) uv_off: [f32; 2],
    pub(super) nearest: bool,
    pub(super) lut_enabled: bool,
    pub(super) lut_size: u32,
    pub(super) lut_intensity: f32,
    pub(super) inspect_mode: f32,
    pub(super) exposure_ev: f32,
    pub(super) peaking_threshold: f32,
    pub(super) peaking_color: [f32; 3],
    pub(super) domain_min: [f32; 3],
    pub(super) domain_scale: [f32; 3],
    pub(super) diff_mode: f32,
    pub(super) ref_uv_mat: [f32; 4],
    pub(super) ref_uv_off: [f32; 2],
    pub(super) ref_fit_scale: [f32; 2],
    pub(super) diff_gain: f32,
    pub(super) diff_strength: f32,
    pub(super) diff_threshold: f32,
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

/// Upload an 8-bit ColorImage to VRAM as Rgba8Unorm for 3D LUT processing.
pub(in crate::gui) fn upload_gpu_image_8bit(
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

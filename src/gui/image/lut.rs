use std::{fs, path::Path, sync::Arc};

use egui_wgpu::wgpu;
use half::f16;

use super::gpu::{GpuImagePipeline, LUT_FORMAT};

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

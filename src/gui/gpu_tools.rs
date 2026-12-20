use eframe::egui;
use oklab::{LinearRgb, linear_srgb_to_oklab};

use super::image::{DeepPixels, ImagePlacement};

/// Exposure adjustment bounds in photographic stops (EV).
pub(super) const EXPOSURE_EV_MIN: f32 = -4.0;
pub(super) const EXPOSURE_EV_MAX: f32 = 4.0;
pub(super) const EXPOSURE_EV_STEP: f32 = 0.25;

/// Focus peaking Sobel edge threshold range (lower = more sensitive).
pub(super) const PEAKING_THRESHOLD_MIN: f32 = 0.03;
pub(super) const PEAKING_THRESHOLD_MAX: f32 = 0.60;

/// GPU inspection overlay mode cycled with a single key (`L`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum GpuInspectionMode {
    #[default]
    Off,
    /// Sobel edge-magnitude overlay highlighting sharp in-focus edges.
    FocusPeaking,
    /// Highlight/shadow clipping zebras evaluated after live linear-light exposure preview.
    ZebrasExposure,
}

impl GpuInspectionMode {
    /// Cycle: Off -> FocusPeaking -> ZebrasExposure -> Off.
    #[must_use]
    pub(super) fn next(self) -> Self {
        match self {
            Self::Off => Self::FocusPeaking,
            Self::FocusPeaking => Self::ZebrasExposure,
            Self::ZebrasExposure => Self::Off,
        }
    }

    /// Shader uniform discriminator matching `IMAGE_SHADER_WGSL`.
    #[must_use]
    pub(super) fn shader_code(self) -> f32 {
        match self {
            Self::Off => 0.0,
            Self::FocusPeaking => 1.0,
            Self::ZebrasExposure => 2.0,
        }
    }
}

/// Selectable highlight color for Sobel focus peaking.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum PeakingColor {
    #[default]
    Red,
    Green,
    Cyan,
}

impl PeakingColor {
    #[must_use]
    pub(super) fn rgb_f32(self) -> [f32; 3] {
        match self {
            Self::Red => [1.0, 0.12, 0.22],
            Self::Green => [0.10, 1.0, 0.30],
            Self::Cyan => [0.05, 0.92, 1.0],
        }
    }

    #[must_use]
    pub(super) fn color32(self) -> egui::Color32 {
        match self {
            Self::Red => egui::Color32::from_rgb(255, 40, 60),
            Self::Green => egui::Color32::from_rgb(30, 255, 80),
            Self::Cyan => egui::Color32::from_rgb(20, 235, 255),
        }
    }

    #[must_use]
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Red => "Red",
            Self::Green => "Green",
            Self::Cyan => "Cyan",
        }
    }
}

/// Pixel Inspector / Eyedropper sampling mode cycled with `5`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum EyedropperMode {
    #[default]
    Off,
    /// Exact single texel at the cursor.
    SinglePixel,
    /// Average across a 5-pixel-diameter disk (radius 2.5px, up to 21 pixels).
    Circle5Px,
}

impl EyedropperMode {
    /// Cycle: Off -> SinglePixel -> Circle5Px -> Off.
    #[must_use]
    pub(super) fn next(self) -> Self {
        match self {
            Self::Off => Self::SinglePixel,
            Self::SinglePixel => Self::Circle5Px,
            Self::Circle5Px => Self::Off,
        }
    }

    #[must_use]
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Off => "Off",
            Self::SinglePixel => "1px",
            Self::Circle5Px => "5px circle",
        }
    }
}

/// Session state for GPU inspection overlays, 3D LUT intensity, and Pixel Inspector.
#[derive(Debug, Clone)]
pub(super) struct GpuToolsState {
    pub(super) inspection: GpuInspectionMode,
    pub(super) exposure_ev: f32,
    pub(super) peaking_threshold: f32,
    pub(super) peaking_color: PeakingColor,
    /// 3D LUT blend strength in `[0.0, 1.0]`.
    pub(super) lut_intensity: f32,
    /// Temporary bypass while holding the "Orig" compare button in the HUD.
    pub(super) lut_bypass_hold: bool,
    pub(super) eyedropper: EyedropperMode,
}

impl Default for GpuToolsState {
    fn default() -> Self {
        Self {
            inspection: GpuInspectionMode::Off,
            exposure_ev: 0.0,
            peaking_threshold: 0.18,
            peaking_color: PeakingColor::Red,
            lut_intensity: 1.0,
            lut_bypass_hold: false,
            eyedropper: EyedropperMode::Off,
        }
    }
}

impl GpuToolsState {
    /// Whether the custom `wgpu` fragment shader is required for the current image.
    #[must_use]
    pub(super) fn needs_gpu_shader(&self, lut_enabled: bool) -> bool {
        lut_enabled || self.inspection != GpuInspectionMode::Off
    }

    /// Effective LUT blend factor sent to the shader (`0.0` while holding Orig).
    #[must_use]
    pub(super) fn effective_lut_intensity(&self) -> f32 {
        if self.lut_bypass_hold { 0.0 } else { self.lut_intensity.clamp(0.0, 1.0) }
    }

    /// Adjust live exposure by `delta_ev`, snapping tiny near-zero drift to exact `0.0`.
    pub(super) fn adjust_exposure(&mut self, delta_ev: f32) {
        let next = (self.exposure_ev + delta_ev).clamp(EXPOSURE_EV_MIN, EXPOSURE_EV_MAX);
        self.exposure_ev = if next.abs() < 1e-4 { 0.0 } else { (next * 100.0).round() / 100.0 };
    }

    pub(super) fn reset_exposure(&mut self) {
        self.exposure_ev = 0.0;
    }
}

/// CPU-resident copy of decoded image pixels used by the Pixel Inspector and
/// for lazy 8-bit VRAM upload when GPU inspection tools are toggled on.
pub(super) enum DecodedPixelBuffer {
    Srgb8(egui::ColorImage),
    Deep { width: u32, height: u32, pixels: DeepPixels },
}

impl DecodedPixelBuffer {
    #[must_use]
    pub(super) fn dimensions(&self) -> (u32, u32) {
        match self {
            Self::Srgb8(img) => (img.width() as u32, img.height() as u32),
            Self::Deep { width, height, .. } => (*width, *height),
        }
    }

    #[must_use]
    fn bit_depth(&self) -> u8 {
        match self {
            Self::Srgb8(_) => 8,
            Self::Deep { pixels: DeepPixels::Rgb10a2(_), .. } => 10,
            Self::Deep { pixels: DeepPixels::Rgba16(_), .. } => 16,
        }
    }

    /// Read a single unmultiplied sRGB-encoded pixel normalized to `[0.0, 1.0]`.
    #[must_use]
    fn read_rgba_norm(&self, x: u32, y: u32) -> Option<[f32; 4]> {
        let (w, h) = self.dimensions();
        if x >= w || y >= h {
            return None;
        }
        let idx = (y as usize).checked_mul(w as usize)?.checked_add(x as usize)?;
        match self {
            Self::Srgb8(img) => {
                let px = *img.pixels().get(idx)?;
                let [r, g, b, a] = px.to_srgba_unmultiplied();
                Some([r as f32 / 255.0, g as f32 / 255.0, b as f32 / 255.0, a as f32 / 255.0])
            },
            Self::Deep { pixels: DeepPixels::Rgb10a2(v), .. } => {
                let word = *v.get(idx)?;
                let r = (word & 0x3FF) as f32 / 1023.0;
                let g = ((word >> 10) & 0x3FF) as f32 / 1023.0;
                let b = ((word >> 20) & 0x3FF) as f32 / 1023.0;
                let a = ((word >> 30) & 0x3) as f32 / 3.0;
                Some([r, g, b, a])
            },
            Self::Deep { pixels: DeepPixels::Rgba16(v), .. } => {
                let base = idx.checked_mul(4)?;
                let slice = v.get(base..base.checked_add(4)?)?;
                let [r, g, b, a] = <[u16; 4]>::try_from(slice).ok()?;
                Some([
                    r as f32 / 65535.0,
                    g as f32 / 65535.0,
                    b as f32 / 65535.0,
                    a as f32 / 65535.0,
                ])
            },
        }
    }

    /// Convert the buffer into an 8-bit sRGB `egui::ColorImage` suitable for clipboard copy.
    #[must_use]
    pub(super) fn to_color_image(&self) -> egui::ColorImage {
        match self {
            Self::Srgb8(img) => img.clone(),
            Self::Deep { width, height, pixels: DeepPixels::Rgb10a2(v) } => {
                let mut out = Vec::with_capacity(v.len());
                for &word in v {
                    let r = ((word & 0x3FF) >> 2) as u8;
                    let g = (((word >> 10) & 0x3FF) >> 2) as u8;
                    let b = (((word >> 20) & 0x3FF) >> 2) as u8;
                    let a = match (word >> 30) & 0x3 {
                        0 => 0,
                        1 => 85,
                        2 => 170,
                        _ => 255,
                    };
                    out.push(egui::Color32::from_rgba_unmultiplied(r, g, b, a));
                }
                egui::ColorImage::new([*width as usize, *height as usize], out)
            },
            Self::Deep { width, height, pixels: DeepPixels::Rgba16(v) } => {
                let mut out = Vec::with_capacity(v.len() / 4);
                for &[r, g, b, a] in v.as_chunks::<4>().0 {
                    out.push(egui::Color32::from_rgba_unmultiplied(
                        (r >> 8) as u8,
                        (g >> 8) as u8,
                        (b >> 8) as u8,
                        (a >> 8) as u8,
                    ));
                }
                egui::ColorImage::new([*width as usize, *height as usize], out)
            },
        }
    }
}

/// Measured pixel readout produced by `sample_pixels`.
#[derive(Debug, Clone)]
pub(super) struct PixelSample {
    pub(super) x: u32,
    pub(super) y: u32,
    pub(super) sample_count: u32,
    pub(super) rgb8: [u8; 3],
    pub(super) alpha8: u8,
    /// Present for 10-bit (`(10, 0..=1023)`) and 16-bit (`(16, 0..=65535)`) deep buffers.
    pub(super) deep_rgb: Option<(u8, [u16; 3])>,
    pub(super) hex: String,
    pub(super) oklab: [f32; 3],
}

#[inline]
fn srgb_to_linear_f32(c: f32) -> f32 {
    let c = c.clamp(0.0, 1.0);
    if c <= 0.04045 { c / 12.92 } else { ((c + 0.055) / 1.055).powf(2.4) }
}

/// Sample either a single pixel (`SinglePixel`) or the mean of a 5-pixel-diameter
/// circle (`Circle5Px`, radius 2.5px => `dx^2 + dy^2 <= 6`, 21 pixels in interior).
#[must_use]
pub(super) fn sample_pixels(
    buf: &DecodedPixelBuffer,
    cx: u32,
    cy: u32,
    mode: EyedropperMode,
) -> Option<PixelSample> {
    let (w, h) = buf.dimensions();
    if w == 0 || h == 0 || cx >= w || cy >= h {
        return None;
    }

    let mut sum = [0.0f64; 4];
    let mut count = 0u32;

    match mode {
        EyedropperMode::Off => return None,
        EyedropperMode::SinglePixel => {
            let rgba = buf.read_rgba_norm(cx, cy)?;
            for (dst, &val) in sum.iter_mut().zip(&rgba) {
                *dst = f64::from(val);
            }
            count = 1;
        },
        EyedropperMode::Circle5Px => {
            // Diameter 5 pixels => radius 2.5 => integer offsets dx, dy in -2..=2 with dx^2+dy^2 <= 6.
            let cx_i = cx as i64;
            let cy_i = cy as i64;
            let w_i = w as i64;
            let h_i = h as i64;
            for dy in -2i64..=2 {
                for dx in -2i64..=2 {
                    if dx * dx + dy * dy > 6 {
                        continue;
                    }
                    let sx = cx_i + dx;
                    let sy = cy_i + dy;
                    if sx < 0 || sy < 0 || sx >= w_i || sy >= h_i {
                        continue;
                    }
                    if let Some(rgba) = buf.read_rgba_norm(sx as u32, sy as u32) {
                        for (dst, &val) in sum.iter_mut().zip(&rgba) {
                            *dst += f64::from(val);
                        }
                        count = count.saturating_add(1);
                    }
                }
            }
        },
    }

    if count == 0 {
        return None;
    }

    let inv = 1.0 / f64::from(count);
    let r = (sum[0] * inv).clamp(0.0, 1.0) as f32;
    let g = (sum[1] * inv).clamp(0.0, 1.0) as f32;
    let b = (sum[2] * inv).clamp(0.0, 1.0) as f32;
    let a = (sum[3] * inv).clamp(0.0, 1.0) as f32;

    let r8 = (r * 255.0).round().clamp(0.0, 255.0) as u8;
    let g8 = (g * 255.0).round().clamp(0.0, 255.0) as u8;
    let b8 = (b * 255.0).round().clamp(0.0, 255.0) as u8;
    let a8 = (a * 255.0).round().clamp(0.0, 255.0) as u8;

    let deep_rgb = match buf.bit_depth() {
        10 => Some((
            10,
            [
                (r * 1023.0).round().clamp(0.0, 1023.0) as u16,
                (g * 1023.0).round().clamp(0.0, 1023.0) as u16,
                (b * 1023.0).round().clamp(0.0, 1023.0) as u16,
            ],
        )),
        16 => Some((
            16,
            [
                (r * 65535.0).round().clamp(0.0, 65535.0) as u16,
                (g * 65535.0).round().clamp(0.0, 65535.0) as u16,
                (b * 65535.0).round().clamp(0.0, 65535.0) as u16,
            ],
        )),
        _ => None,
    };

    let ok = linear_srgb_to_oklab(LinearRgb {
        r: srgb_to_linear_f32(r),
        g: srgb_to_linear_f32(g),
        b: srgb_to_linear_f32(b),
    });

    Some(PixelSample {
        x: cx,
        y: cy,
        sample_count: count,
        rgb8: [r8, g8, b8],
        alpha8: a8,
        deep_rgb,
        hex: format!("#{r8:02X}{g8:02X}{b8:02X}"),
        oklab: [ok.l, ok.a, ok.b],
    })
}

/// Actions emitted by the translucent top-right GPU Tools HUD.
#[derive(Default)]
pub(super) struct GpuHudActions {
    pub(super) cycle_lut: bool,
    pub(super) prev_lut: bool,
    pub(super) toggle_ab: bool,
    pub(super) clear_pin_a: bool,
    pub(super) diff_mode_selected: Option<super::compare::DiffMode>,
    pub(super) forensics_mode_selected: Option<super::forensics::ForensicsMode>,
    pub(super) shadow_preset_selected: Option<rupphash::wavelet_shadow::ShadowEnhancePreset>,
    pub(super) shadow_export_clicked: bool,
    pub(super) hud_rect: Option<egui::Rect>,
}

/// Render the compact translucent corner HUD on the top-right of the image canvas
/// whenever a 3D LUT is enabled, a GPU inspection mode is active, the eyedropper is on,
/// image comparison / diff highlighting is active, forensics mode is active, or
/// wavelet shadow enhancement is open.
#[allow(clippy::too_many_arguments)]
pub(super) fn render_gpu_tools_hud(
    ui: &mut egui::Ui,
    available_rect: egui::Rect,
    tools: &mut GpuToolsState,
    compare: &mut super::compare::CompareState,
    forensics: &mut super::forensics::ForensicsState,
    shadow: &mut super::shadow_enhance::ShadowEnhanceState,
    pair_summary: Option<&super::pair_diff::PairAnalysisSummary>,
    pair_pending: bool,
    current_path: Option<&std::path::Path>,
    lut_active: bool,
    lut_name: Option<&str>,
    lut_count: usize,
) -> GpuHudActions {
    let mut actions = GpuHudActions::default();

    let compare_visible = compare.mode.is_active() || compare.pinned_a.is_some();
    let forensics_visible = forensics.is_active();
    let shadow_visible = shadow.is_panel_visible();
    let show_hud = lut_active
        || tools.inspection != GpuInspectionMode::Off
        || tools.eyedropper != EyedropperMode::Off
        || compare_visible
        || forensics_visible
        || shadow_visible;
    if !show_hud {
        tools.lut_bypass_hold = false;
        forensics.hold_original = false;
        shadow.hold_original = false;
        return actions;
    }

    let padding = 10.0;
    let target_width = if shadow_visible { 275.0f32 } else { 250.0f32 };
    let hud_width = target_width.min((available_rect.width() - padding * 2.0).max(160.0));
    let anchor_pos =
        egui::pos2(available_rect.max.x - hud_width - padding, available_rect.min.y + padding);

    let area_resp = egui::Area::new(egui::Id::unique("phdupes_gpu_tools_hud"))
        .fixed_pos(anchor_pos)
        .order(egui::Order::Foreground)
        .show(ui.ctx(), |ui| {
            egui::Frame::new()
                .fill(egui::Color32::from_rgba_unmultiplied(16, 20, 26, 215))
                .stroke(egui::Stroke::new(
                    1.0,
                    egui::Color32::from_rgba_unmultiplied(110, 140, 170, 140),
                ))
                .corner_radius(6.0)
                .inner_margin(egui::Margin::symmetric(8, 6))
                .show(ui, |ui| {
                    ui.set_width(hud_width - 16.0);
                    ui.spacing_mut().item_spacing.y = 5.0;

                    let mut need_sep = false;

                    // --- 1. 3D LUT Section ---
                    if lut_active {
                        need_sep = true;
                        ui.horizontal(|ui| {
                            ui.label(
                                egui::RichText::new("3D LUT")
                                    .size(11.0)
                                    .strong()
                                    .color(egui::Color32::from_rgb(120, 215, 255)),
                            );
                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    let orig_resp = ui
                                        .small_button("Orig")
                                        .on_hover_text("Hold to preview original without LUT");
                                    tools.lut_bypass_hold = orig_resp.is_pointer_button_down_on();
                                    if lut_count > 1 {
                                        if ui
                                            .small_button(">")
                                            .on_hover_text("Next 3D LUT (4)")
                                            .clicked()
                                        {
                                            actions.cycle_lut = true;
                                        }
                                        if ui
                                            .small_button("<")
                                            .on_hover_text("Previous 3D LUT")
                                            .clicked()
                                        {
                                            actions.prev_lut = true;
                                        }
                                    }
                                },
                            );
                        });

                        if let Some(name) = lut_name {
                            ui.add(
                                egui::Label::new(
                                    egui::RichText::new(name)
                                        .size(10.0)
                                        .family(egui::FontFamily::Monospace)
                                        .color(egui::Color32::LIGHT_GRAY),
                                )
                                .wrap_mode(egui::TextWrapMode::Truncate),
                            );
                        }

                        ui.horizontal(|ui| {
                            ui.label(
                                egui::RichText::new("Strength")
                                    .size(10.5)
                                    .color(egui::Color32::LIGHT_GRAY),
                            );
                            let mut pct = (tools.lut_intensity * 100.0).round();
                            let slider = egui::Slider::new(&mut pct, 0.0..=100.0)
                                .suffix("%")
                                .fixed_decimals(0)
                                .clamping(egui::SliderClamping::Always);
                            if ui.add(slider).changed() {
                                tools.lut_intensity = (pct / 100.0).clamp(0.0, 1.0);
                            }
                        });
                    } else {
                        tools.lut_bypass_hold = false;
                    }

                    // --- 2. Focus Peaking Section ---
                    if tools.inspection == GpuInspectionMode::FocusPeaking {
                        if need_sep {
                            ui.separator();
                        }
                        need_sep = true;

                        ui.horizontal(|ui| {
                            ui.label(
                                egui::RichText::new("Focus Peaking [L]")
                                    .size(11.0)
                                    .strong()
                                    .color(tools.peaking_color.color32()),
                            );
                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    for color in
                                        [PeakingColor::Cyan, PeakingColor::Green, PeakingColor::Red]
                                    {
                                        let selected = tools.peaking_color == color;
                                        let btn = egui::Button::new(
                                            egui::RichText::new("●")
                                                .size(12.0)
                                                .color(color.color32()),
                                        )
                                        .small()
                                        .stroke(
                                            if selected {
                                                egui::Stroke::new(1.5, egui::Color32::WHITE)
                                            } else {
                                                egui::Stroke::NONE
                                            },
                                        );
                                        if ui
                                            .add(btn)
                                            .on_hover_text(format!(
                                                "Peaking color: {}",
                                                color.name()
                                            ))
                                            .clicked()
                                        {
                                            tools.peaking_color = color;
                                        }
                                    }
                                },
                            );
                        });

                        // Present intuitive "Sensitivity" (higher = more edges highlighted)
                        // mapped inversely to `peaking_threshold`.
                        ui.horizontal(|ui| {
                            ui.label(
                                egui::RichText::new("Sensitivity")
                                    .size(10.5)
                                    .color(egui::Color32::LIGHT_GRAY),
                            );
                            let mut sens = ((PEAKING_THRESHOLD_MAX - tools.peaking_threshold)
                                / (PEAKING_THRESHOLD_MAX - PEAKING_THRESHOLD_MIN)
                                * 100.0)
                                .clamp(0.0, 100.0);
                            let slider = egui::Slider::new(&mut sens, 0.0..=100.0)
                                .suffix("%")
                                .fixed_decimals(0)
                                .clamping(egui::SliderClamping::Always);
                            if ui.add(slider).changed() {
                                tools.peaking_threshold = (PEAKING_THRESHOLD_MAX
                                    - (sens / 100.0)
                                        * (PEAKING_THRESHOLD_MAX - PEAKING_THRESHOLD_MIN))
                                    .clamp(PEAKING_THRESHOLD_MIN, PEAKING_THRESHOLD_MAX);
                            }
                        });
                    }

                    // --- 3. Clipping Zebras + Live Exposure Section ---
                    if tools.inspection == GpuInspectionMode::ZebrasExposure {
                        if need_sep {
                            ui.separator();
                        }
                        need_sep = true;

                        ui.horizontal(|ui| {
                            ui.label(
                                egui::RichText::new("Zebras + EV [L]")
                                    .size(11.0)
                                    .strong()
                                    .color(egui::Color32::from_rgb(255, 190, 90)),
                            );
                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    if ui
                                        .small_button("Reset (0)")
                                        .on_hover_text("Reset Exposure to 0.00 EV (key 0)")
                                        .clicked()
                                    {
                                        tools.reset_exposure();
                                    }
                                },
                            );
                        });

                        ui.horizontal(|ui| {
                            ui.label(
                                egui::RichText::new("EV")
                                    .size(10.5)
                                    .color(egui::Color32::LIGHT_GRAY),
                            );
                            ui.add(
                                egui::Slider::new(
                                    &mut tools.exposure_ev,
                                    EXPOSURE_EV_MIN..=EXPOSURE_EV_MAX,
                                )
                                .step_by(0.05)
                                .fixed_decimals(2)
                                .suffix(" EV")
                                .clamping(egui::SliderClamping::Always),
                            );
                        });

                        ui.horizontal(|ui| {
                            ui.label(
                                egui::RichText::new("■")
                                    .size(10.0)
                                    .color(egui::Color32::from_rgb(255, 50, 50)),
                            );
                            ui.label(
                                egui::RichText::new("Clip")
                                    .size(10.0)
                                    .color(egui::Color32::LIGHT_GRAY),
                            );
                            ui.add_space(6.0);
                            ui.label(
                                egui::RichText::new("■")
                                    .size(10.0)
                                    .color(egui::Color32::from_rgb(50, 125, 255)),
                            );
                            ui.label(
                                egui::RichText::new("Crush   [ / ] ±0.25")
                                    .size(10.0)
                                    .color(egui::Color32::LIGHT_GRAY),
                            );
                        });
                    }

                    // --- 4. Pixel Inspector / Eyedropper Section ---
                    if tools.eyedropper != EyedropperMode::Off {
                        if need_sep {
                            ui.separator();
                        }
                        need_sep = true;
                        ui.horizontal(|ui| {
                            ui.label(
                                egui::RichText::new("Eyedropper [5]")
                                    .size(11.0)
                                    .strong()
                                    .color(egui::Color32::from_rgb(160, 240, 160)),
                            );
                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    if ui
                                        .selectable_label(
                                            tools.eyedropper == EyedropperMode::Circle5Px,
                                            "5px ○",
                                        )
                                        .clicked()
                                    {
                                        tools.eyedropper = EyedropperMode::Circle5Px;
                                    }
                                    if ui
                                        .selectable_label(
                                            tools.eyedropper == EyedropperMode::SinglePixel,
                                            "1px",
                                        )
                                        .clicked()
                                    {
                                        tools.eyedropper = EyedropperMode::SinglePixel;
                                    }
                                },
                            );
                        });
                        ui.label(
                            egui::RichText::new("Hover image to inspect · Click to copy")
                                .size(9.5)
                                .color(egui::Color32::GRAY),
                        );
                    }

                    // --- 5. Image Compare / Diff Section ---
                    if compare_visible {
                        if need_sep {
                            ui.separator();
                        }
                        need_sep = true;

                        ui.horizontal(|ui| {
                            ui.label(
                                egui::RichText::new("Compare [Ctrl+2]")
                                    .size(11.0)
                                    .strong()
                                    .color(egui::Color32::from_rgb(90, 220, 255)),
                            );
                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    if compare.pinned_a.is_some()
                                        && ui
                                            .small_button("Unpin")
                                            .on_hover_text("Clear pinned Reference [A] (Esc)")
                                            .clicked()
                                    {
                                        actions.clear_pin_a = true;
                                    }
                                    if ui
                                        .small_button("A↔B [2]")
                                        .on_hover_text(
                                            "Toggle between A and B (2) · Hold RMB to peek",
                                        )
                                        .clicked()
                                    {
                                        actions.toggle_ab = true;
                                    }
                                },
                            );
                        });

                        if let Some(ref pinned) = compare.pinned_a {
                            let name = pinned.file_name().unwrap_or_default().to_string_lossy();
                            ui.add(
                                egui::Label::new(
                                    egui::RichText::new(format!("[A] {name}"))
                                        .size(10.0)
                                        .family(egui::FontFamily::Monospace)
                                        .color(egui::Color32::from_rgb(160, 230, 255)),
                                )
                                .wrap_mode(egui::TextWrapMode::Truncate),
                            );
                        }

                        ui.horizontal_wrapped(|ui| {
                            ui.spacing_mut().item_spacing.x = 3.0;
                            for mode in super::compare::DiffMode::ALL {
                                let selected = compare.mode == mode;
                                if ui
                                    .selectable_label(
                                        selected,
                                        egui::RichText::new(mode.label()).size(10.0),
                                    )
                                    .clicked()
                                    && !selected
                                {
                                    actions.diff_mode_selected = Some(mode);
                                }
                            }
                        });

                        if compare.mode.uses_gain() {
                            ui.horizontal(|ui| {
                                ui.label(
                                    egui::RichText::new("Gain")
                                        .size(10.5)
                                        .color(egui::Color32::LIGHT_GRAY),
                                );
                                ui.add(
                                    egui::Slider::new(
                                        &mut compare.gain,
                                        super::compare::DIFF_GAIN_MIN
                                            ..=super::compare::DIFF_GAIN_MAX,
                                    )
                                    .step_by(0.5)
                                    .fixed_decimals(1)
                                    .suffix("x")
                                    .clamping(egui::SliderClamping::Always),
                                );
                            });
                        }

                        if compare.mode == super::compare::DiffMode::Blink {
                            ui.horizontal(|ui| {
                                ui.label(
                                    egui::RichText::new("Speed")
                                        .size(10.5)
                                        .color(egui::Color32::LIGHT_GRAY),
                                );
                                ui.add(
                                    egui::Slider::new(
                                        &mut compare.blink_hz,
                                        super::compare::BLINK_HZ_MIN..=super::compare::BLINK_HZ_MAX,
                                    )
                                    .step_by(0.25)
                                    .fixed_decimals(2)
                                    .suffix(" Hz")
                                    .clamping(egui::SliderClamping::Always),
                                );
                            });
                        }

                        if let Some(pair) = pair_summary {
                            let kind_color = match pair.kind {
                                super::pair_diff::PairDiffKind::UniformRecompression => {
                                    egui::Color32::from_rgb(140, 235, 160)
                                },
                                super::pair_diff::PairDiffKind::LocalizedEdit => {
                                    egui::Color32::from_rgb(255, 195, 95)
                                },
                                super::pair_diff::PairDiffKind::GlobalChange => {
                                    egui::Color32::from_rgb(255, 120, 100)
                                },
                                super::pair_diff::PairDiffKind::Misaligned => {
                                    egui::Color32::GRAY
                                },
                            };
                            ui.label(
                                egui::RichText::new(format!(
                                    "Diff: {} (med:{:.2} min:{:.2})",
                                    pair.kind.label(),
                                    pair.median_tile,
                                    pair.min_tile
                                ))
                                .size(9.5)
                                .family(egui::FontFamily::Monospace)
                                .color(kind_color),
                            )
                            .on_hover_text(format!(
                                "8x8 aligned tile Continuous Tanimoto (median {:.2}, p10 {:.2}, min {:.2})",
                                pair.median_tile, pair.p10_tile, pair.min_tile
                            ));
                            let align_label = rupphash::pdqhash::dihedral_label(pair.dihedral_variant);
                            ui.label(
                                egui::RichText::new(format!(
                                    "Align: {align_label} · PDQ:{} · ({:+},{:+})px NCC:{:.0}%",
                                    pair.pdq_distance,
                                    pair.shift_px.0,
                                    pair.shift_px.1,
                                    pair.ncc_confidence * 100.0
                                ))
                                .size(9.0)
                                .family(egui::FontFamily::Monospace)
                                .color(egui::Color32::GRAY),
                            );
                            ui.label(
                                egui::RichText::new(format!(
                                    "Color L:{:.0}% C:{:.0}% Exp:{:.0}% ΔL:{:+.2}",
                                    pair.color.luma_jaccard * 100.0,
                                    pair.color.chroma_jaccard * 100.0,
                                    pair.color.exposure_tanimoto * 100.0,
                                    pair.color.delta_luma
                                ))
                                .size(9.0)
                                .family(egui::FontFamily::Monospace)
                                .color(egui::Color32::LIGHT_GRAY),
                            )
                            .on_hover_text(
                                "OKLab histogram Weighted Jaccard (L=lightness, C=chroma a/b) and 16x16 RGB Continuous Tanimoto (Exp)",
                            );
                            if let Some(meta) = pair.metadata
                                && (meta.shared_tags > 0 || meta.only_in_a > 0 || meta.only_in_b > 0)
                            {
                                ui.label(
                                    egui::RichText::new(format!(
                                        "EXIF J:{:.0}% ({} shared, -{}/-{})",
                                        meta.jaccard * 100.0,
                                        meta.shared_tags,
                                        meta.only_in_a,
                                        meta.only_in_b
                                    ))
                                    .size(9.0)
                                    .family(egui::FontFamily::Monospace)
                                    .color(if meta.jaccard < 0.7 {
                                        egui::Color32::from_rgb(255, 195, 110)
                                    } else {
                                        egui::Color32::GRAY
                                    }),
                                )
                                .on_hover_text(
                                    "Binary Tanimoto overlap over standard EXIF tags (< 0xF000); -A/-B count tags unique to A or B",
                                );
                            }
                        } else if pair_pending {
                            ui.label(
                                egui::RichText::new("Pair analysis...")
                                    .size(9.0)
                                    .color(egui::Color32::GRAY),
                            );
                        }
                    }

                    // --- 6. Digital Image Forensics Section ---
                    if forensics_visible {
                        if need_sep {
                            ui.separator();
                        }
                        need_sep = true;

                        ui.horizontal(|ui| {
                            ui.label(
                                egui::RichText::new("Forensics [6]")
                                    .size(11.0)
                                    .strong()
                                    .color(egui::Color32::from_rgb(255, 175, 85)),
                            );
                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    if ui
                                        .small_button("Off")
                                        .on_hover_text("Turn off Forensics mode (Esc)")
                                        .clicked()
                                    {
                                        actions.forensics_mode_selected =
                                            Some(super::forensics::ForensicsMode::Off);
                                    }
                                    let orig_resp = ui
                                        .small_button("Orig")
                                        .on_hover_text("Hold to preview original image");
                                    forensics.hold_original =
                                        orig_resp.is_pointer_button_down_on();
                                },
                            );
                        });

                        ui.horizontal_wrapped(|ui| {
                            ui.spacing_mut().item_spacing.x = 3.0;
                            for mode in super::forensics::ForensicsMode::ALL_ACTIVE {
                                let selected = forensics.mode == mode;
                                if ui
                                    .selectable_label(
                                        selected,
                                        egui::RichText::new(mode.label()).size(10.0),
                                    )
                                    .clicked()
                                    && !selected
                                {
                                    actions.forensics_mode_selected = Some(mode);
                                }
                            }
                        });

                        if matches!(
                            forensics.mode,
                            super::forensics::ForensicsMode::ClonePatch
                                | super::forensics::ForensicsMode::Consensus
                        ) {
                            ui.checkbox(
                                &mut forensics.clone_illum_invariant,
                                egui::RichText::new("Illum-Invariant (w₁+w₂ NCC)")
                                    .size(10.0)
                                    .color(egui::Color32::LIGHT_GRAY),
                            )
                            .on_hover_text(
                                "Match copied patches across brightness and contrast edits using À Trous mid-scale layers",
                            );
                        }

                        if let Some(path) = current_path {
                            if let Some(summary) = forensics.summary_for(path) {
                                match summary {
                                    super::forensics::ForensicsSummary::Noise {
                                        global_median_sigma,
                                        max_deviation,
                                        max_z_score,
                                        edge_overlap,
                                        masked_blocks,
                                        total_blocks,
                                        elapsed_ms,
                                    } => {
                                        ui.label(
                                            egui::RichText::new(format!(
                                                "Median σ: {global_median_sigma:.2} · Max Δ: {max_deviation:.2} · {elapsed_ms}ms"
                                            ))
                                            .size(10.0)
                                            .family(egui::FontFamily::Monospace)
                                            .color(egui::Color32::LIGHT_GRAY),
                                        );
                                        let high_edge = edge_overlap >= 0.55;
                                        ui.label(
                                            egui::RichText::new(format!(
                                                "Max z: {max_z_score:.1}σ · Edge overlap: {:.0}%",
                                                edge_overlap * 100.0
                                            ))
                                            .size(9.5)
                                            .family(egui::FontFamily::Monospace)
                                            .color(if high_edge {
                                                egui::Color32::from_rgb(255, 195, 110)
                                            } else if max_z_score >= 3.5 {
                                                egui::Color32::from_rgb(255, 160, 110)
                                            } else {
                                                egui::Color32::from_rgb(150, 235, 160)
                                            }),
                                        )
                                        .on_hover_text(
                                            "Continuous Tanimoto overlap between Sobel edge energy and noise anomaly map. High overlap often reflects sharp edges or text.",
                                        );
                                        if masked_blocks > 0 && total_blocks > 0 {
                                            let pct = (masked_blocks as f32 / total_blocks as f32)
                                                * 100.0;
                                            ui.label(
                                                egui::RichText::new(format!(
                                                    "Clipped masked: {masked_blocks}/{total_blocks} ({pct:.1}%)"
                                                ))
                                                .size(9.5)
                                                .color(egui::Color32::GRAY),
                                            );
                                        }
                                        ui.label(
                                            egui::RichText::new(
                                                "Bright = local noise anomaly (smooth or spliced)",
                                            )
                                            .size(9.5)
                                            .color(egui::Color32::GRAY),
                                        );
                                    },
                                    super::forensics::ForensicsSummary::MultiScale {
                                        global_median_s0,
                                        global_median_s1,
                                        scale_ratio,
                                        max_anomaly_sigma,
                                        edge_overlap,
                                        masked_blocks,
                                        total_blocks,
                                        elapsed_ms,
                                    } => {
                                        ui.label(
                                            egui::RichText::new(format!(
                                                "σ₀:{global_median_s0:.2} σ₁:{global_median_s1:.2} R:{scale_ratio:.2} · {elapsed_ms}ms"
                                            ))
                                            .size(10.0)
                                            .family(egui::FontFamily::Monospace)
                                            .color(egui::Color32::LIGHT_GRAY),
                                        );
                                        let high_edge = edge_overlap >= 0.55;
                                        ui.label(
                                            egui::RichText::new(format!(
                                                "Max: {max_anomaly_sigma:.1}σ · Edge overlap: {:.0}%",
                                                edge_overlap * 100.0
                                            ))
                                            .size(9.5)
                                            .family(egui::FontFamily::Monospace)
                                            .color(if high_edge {
                                                egui::Color32::from_rgb(255, 195, 110)
                                            } else if max_anomaly_sigma >= 3.5 {
                                                egui::Color32::from_rgb(255, 160, 110)
                                            } else {
                                                egui::Color32::from_rgb(150, 235, 160)
                                            }),
                                        )
                                        .on_hover_text(
                                            "Continuous Tanimoto overlap between Sobel edge energy and absolute multi-scale anomaly scores. High overlap often reflects sharp edges or text.",
                                        );
                                        if masked_blocks > 0 && total_blocks > 0 {
                                            let pct = (masked_blocks as f32 / total_blocks as f32)
                                                * 100.0;
                                            ui.label(
                                                egui::RichText::new(format!(
                                                    "Clipped masked: {masked_blocks}/{total_blocks} ({pct:.1}%)"
                                                ))
                                                .size(9.5)
                                                .color(egui::Color32::GRAY),
                                            );
                                        }
                                        ui.horizontal_wrapped(|ui| {
                                            ui.spacing_mut().item_spacing.x = 4.0;
                                            ui.label(
                                                egui::RichText::new("■")
                                                    .size(9.5)
                                                    .color(egui::Color32::from_rgb(35, 195, 255)),
                                            );
                                            ui.label(
                                                egui::RichText::new("Smooth/Upscaled")
                                                    .size(9.5)
                                                    .color(egui::Color32::GRAY),
                                            );
                                            ui.label(
                                                egui::RichText::new("■")
                                                    .size(9.5)
                                                    .color(egui::Color32::from_rgb(255, 95, 45)),
                                            );
                                            ui.label(
                                                egui::RichText::new("Sharp/Noisy")
                                                    .size(9.5)
                                                    .color(egui::Color32::GRAY),
                                            );
                                        });
                                    },
                                    super::forensics::ForensicsSummary::Spectrum {
                                        peak_ratio,
                                        grid_score,
                                        max_deviation,
                                        masked_blocks,
                                        total_blocks,
                                        elapsed_ms,
                                    } => {
                                        ui.label(
                                            egui::RichText::new(format!(
                                                "Peak: {peak_ratio:.1}x · 8x8 Grid: {grid_score:.2}x · {elapsed_ms}ms"
                                            ))
                                            .size(10.0)
                                            .family(egui::FontFamily::Monospace)
                                            .color(if peak_ratio >= 12.0 || grid_score >= 2.0 {
                                                egui::Color32::from_rgb(255, 195, 110)
                                            } else {
                                                egui::Color32::LIGHT_GRAY
                                            }),
                                        );
                                        ui.label(
                                            egui::RichText::new(format!(
                                                "Local Δ max: {max_deviation:.1}σ"
                                            ))
                                            .size(9.5)
                                            .family(egui::FontFamily::Monospace)
                                            .color(egui::Color32::GRAY),
                                        );
                                        if masked_blocks > 0 && total_blocks > 0 {
                                            let pct = (masked_blocks as f32 / total_blocks as f32)
                                                * 100.0;
                                            ui.label(
                                                egui::RichText::new(format!(
                                                    "Clipped masked: {masked_blocks}/{total_blocks} ({pct:.1}%)"
                                                ))
                                                .size(9.5)
                                                .color(egui::Color32::GRAY),
                                            );
                                        }
                                        ui.label(
                                            egui::RichText::new(
                                                "Bright = local JPEG/resampling periodicity shift",
                                            )
                                            .size(9.5)
                                            .color(egui::Color32::GRAY),
                                        );
                                    },
                                    super::forensics::ForensicsSummary::Clone {
                                        cluster_count,
                                        matched_blocks,
                                        affected_ratio,
                                        illum_invariant,
                                        elapsed_ms,
                                    } => {
                                        let mode_tag = if illum_invariant { " [Illum]" } else { "" };
                                        let (text, color) = if cluster_count > 0 {
                                            (
                                                format!(
                                                    "Clones{mode_tag}: {cluster_count} grp · {matched_blocks} blks ({:.1}%) · {elapsed_ms}ms",
                                                    affected_ratio * 100.0
                                                ),
                                                egui::Color32::from_rgb(255, 195, 110),
                                            )
                                        } else {
                                            (
                                                format!(
                                                    "No cloned patches{mode_tag} · {elapsed_ms}ms"
                                                ),
                                                egui::Color32::from_rgb(150, 235, 160),
                                            )
                                        };
                                        ui.label(
                                            egui::RichText::new(text)
                                                .size(10.0)
                                                .family(egui::FontFamily::Monospace)
                                                .color(color),
                                        );
                                        ui.label(
                                            egui::RichText::new(
                                                "Matching colors = copied pair · flat/sky ignored",
                                            )
                                            .size(9.5)
                                            .color(egui::Color32::GRAY),
                                        );
                                    },
                                    super::forensics::ForensicsSummary::Consensus {
                                        corroborated_ratio,
                                        max_support,
                                        mean_tanimoto,
                                        mean_dice,
                                        noise_ms_tanimoto,
                                        noise_spec_tanimoto,
                                        ms_spec_tanimoto,
                                        clone_clusters,
                                        clone_affected_ratio,
                                        clone_best_tanimoto,
                                        noise_max_z,
                                        noise_edge_overlap,
                                        multiscale_max_sigma,
                                        multiscale_edge_overlap,
                                        spectrum_peak_ratio,
                                        spectrum_grid_score,
                                        illum_invariant,
                                        masked_blocks,
                                        total_blocks,
                                        elapsed_ms,
                                    } => {
                                        let mode_tag = if illum_invariant { " [Illum]" } else { "" };
                                        let corrob_color = if max_support >= 3 {
                                            egui::Color32::from_rgb(255, 110, 165)
                                        } else if max_support >= 2 {
                                            egui::Color32::from_rgb(255, 195, 110)
                                        } else {
                                            egui::Color32::from_rgb(150, 235, 160)
                                        };
                                        ui.label(
                                            egui::RichText::new(format!(
                                                "2+ Agree{mode_tag}: {:.1}% (max {max_support}/4) · {elapsed_ms}ms",
                                                corroborated_ratio * 100.0
                                            ))
                                            .size(10.0)
                                            .family(egui::FontFamily::Monospace)
                                            .color(corrob_color),
                                        );
                                        ui.label(
                                            egui::RichText::new(format!(
                                                "Mean T:{mean_tanimoto:.2} D:{mean_dice:.2} | N·M:{noise_ms_tanimoto:.2} N·S:{noise_spec_tanimoto:.2} M·S:{ms_spec_tanimoto:.2}"
                                            ))
                                            .size(9.5)
                                            .family(egui::FontFamily::Monospace)
                                            .color(egui::Color32::LIGHT_GRAY),
                                        )
                                        .on_hover_text(
                                            "Pairwise Continuous Tanimoto (T) and Dice (D) across Noise (N), Multi-Scale (M), and Spectrum (S) maps",
                                        );
                                        let max_edge =
                                            noise_edge_overlap.max(multiscale_edge_overlap);
                                        ui.label(
                                            egui::RichText::new(format!(
                                                "N:{noise_max_z:.1}σ M:{multiscale_max_sigma:.1}σ S:{spectrum_peak_ratio:.1}x/{spectrum_grid_score:.2}x · Edge:{:.0}%",
                                                max_edge * 100.0
                                            ))
                                            .size(9.5)
                                            .family(egui::FontFamily::Monospace)
                                            .color(if max_edge >= 0.55 {
                                                egui::Color32::from_rgb(255, 195, 110)
                                            } else {
                                                egui::Color32::GRAY
                                            }),
                                        );
                                        if clone_clusters > 0 {
                                            let best_t = clone_best_tanimoto
                                                .map_or_else(|| "n/a".to_string(), |v| format!("{v:.2}"));
                                            ui.label(
                                                egui::RichText::new(format!(
                                                    "Clone: {clone_clusters} grp ({:.1}%) · best T:{best_t}",
                                                    clone_affected_ratio * 100.0
                                                ))
                                                .size(9.5)
                                                .family(egui::FontFamily::Monospace)
                                                .color(egui::Color32::from_rgb(255, 195, 110)),
                                            );
                                        }
                                        if masked_blocks > 0 && total_blocks > 0 {
                                            let pct = (masked_blocks as f32 / total_blocks as f32)
                                                * 100.0;
                                            ui.label(
                                                egui::RichText::new(format!(
                                                    "Clipped masked: {masked_blocks}/{total_blocks} ({pct:.1}%)"
                                                ))
                                                .size(9.5)
                                                .color(egui::Color32::GRAY),
                                            );
                                        }
                                        ui.horizontal_wrapped(|ui| {
                                            ui.spacing_mut().item_spacing.x = 4.0;
                                            ui.label(
                                                egui::RichText::new("■")
                                                    .size(9.5)
                                                    .color(egui::Color32::from_rgb(210, 210, 165)),
                                            );
                                            ui.label(
                                                egui::RichText::new("1 hint")
                                                    .size(9.0)
                                                    .color(egui::Color32::GRAY),
                                            );
                                            ui.label(
                                                egui::RichText::new("■")
                                                    .size(9.5)
                                                    .color(egui::Color32::from_rgb(40, 195, 255)),
                                            );
                                            ui.label(
                                                egui::RichText::new("2 smooth")
                                                    .size(9.0)
                                                    .color(egui::Color32::GRAY),
                                            );
                                            ui.label(
                                                egui::RichText::new("■")
                                                    .size(9.5)
                                                    .color(egui::Color32::from_rgb(255, 165, 40)),
                                            );
                                            ui.label(
                                                egui::RichText::new("2 sharp/clone")
                                                    .size(9.0)
                                                    .color(egui::Color32::GRAY),
                                            );
                                            ui.label(
                                                egui::RichText::new("■")
                                                    .size(9.5)
                                                    .color(egui::Color32::from_rgb(255, 55, 135)),
                                            );
                                            ui.label(
                                                egui::RichText::new("3+")
                                                    .size(9.0)
                                                    .color(egui::Color32::GRAY),
                                            );
                                        });
                                    },
                                }
                            } else if forensics.is_pending(path) {
                                ui.horizontal(|ui| {
                                    ui.spinner();
                                    ui.label(
                                        egui::RichText::new("Analyzing...")
                                            .size(10.0)
                                            .color(egui::Color32::LIGHT_GRAY),
                                    );
                                });
                            }
                        }
                    } else {
                        forensics.hold_original = false;
                    }

                    // --- 7. Wavelet Shadow / HDR Enhancement Section ---
                    if shadow_visible {
                        if need_sep {
                            ui.separator();
                        }
                        render_wavelet_shadow_hud_section(
                            ui,
                            shadow,
                            current_path,
                            &mut actions,
                        );
                    } else {
                        shadow.hold_original = false;
                    }
                });
        });

    actions.hud_rect = Some(area_resp.response.rect);
    actions
}

fn render_wavelet_shadow_hud_section(
    ui: &mut egui::Ui,
    shadow: &mut super::shadow_enhance::ShadowEnhanceState,
    current_path: Option<&std::path::Path>,
    actions: &mut GpuHudActions,
) {
    use rupphash::wavelet_shadow::{
        MAX_WAVELET_LEVELS, MIN_WAVELET_LEVELS, SHADOW_DENOISE_MAX, SHADOW_DENOISE_MIN,
        SHADOW_DETAIL_MAX, SHADOW_DETAIL_MIN, SHADOW_LIFT_MAX, SHADOW_LIFT_MIN, SHADOW_RANGE_MAX,
        SHADOW_RANGE_MIN, ShadowEnhancePreset,
    };

    ui.horizontal(|ui| {
        ui.label(
            egui::RichText::new("Wavelet Shadow / HDR [8]")
                .size(11.0)
                .strong()
                .color(egui::Color32::from_rgb(130, 215, 255)),
        );
        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
            if ui
                .small_button("Off")
                .on_hover_text("Turn off Wavelet Shadow enhancement (Esc)")
                .clicked()
            {
                actions.shadow_preset_selected = Some(ShadowEnhancePreset::Off);
            }
            if ui
                .small_button("Reset")
                .on_hover_text("Reset sliders to current preset defaults")
                .clicked()
            {
                shadow.reset_params();
            }
            let orig_resp = ui.small_button("Orig").on_hover_text("Hold to preview original image");
            shadow.hold_original = orig_resp.is_pointer_button_down_on();
        });
    });

    ui.checkbox(
        &mut shadow.params.enabled,
        egui::RichText::new("Enable Wavelet Shadow Enhancement")
            .size(10.0)
            .color(egui::Color32::LIGHT_GRAY),
    );

    ui.horizontal_wrapped(|ui| {
        ui.spacing_mut().item_spacing.x = 3.0;
        for preset in ShadowEnhancePreset::ALL_ACTIVE {
            let selected = shadow.preset == preset && shadow.params.enabled;
            if ui
                .selectable_label(selected, egui::RichText::new(preset.label()).size(10.0))
                .clicked()
            {
                actions.shadow_preset_selected = Some(preset);
            }
        }
        let custom_modified = shadow.preset.is_active()
            && shadow.params.enabled
            && !shadow.params.approx_eq(&shadow.preset.params());
        if custom_modified {
            ui.label(
                egui::RichText::new("(Custom)")
                    .size(9.5)
                    .color(egui::Color32::from_rgb(180, 220, 255)),
            );
        }
    });

    ui.add_enabled_ui(shadow.params.enabled, |ui| {
        egui::Grid::new("phdupes_wavelet_shadow_sliders").num_columns(2).spacing([6.0, 3.0]).show(
            ui,
            |ui| {
                ui.label(
                    egui::RichText::new("Shadow Lift").size(10.0).color(egui::Color32::LIGHT_GRAY),
                );
                ui.add(
                    egui::Slider::new(
                        &mut shadow.params.shadow_lift,
                        SHADOW_LIFT_MIN..=SHADOW_LIFT_MAX,
                    )
                    .fixed_decimals(2)
                    .clamping(egui::SliderClamping::Always),
                );
                ui.end_row();

                ui.label(
                    egui::RichText::new("Shadow Contrast")
                        .size(10.0)
                        .color(egui::Color32::LIGHT_GRAY),
                );
                ui.add(
                    egui::Slider::new(
                        &mut shadow.params.shadow_detail,
                        SHADOW_DETAIL_MIN..=SHADOW_DETAIL_MAX,
                    )
                    .fixed_decimals(2)
                    .clamping(egui::SliderClamping::Always),
                );
                ui.end_row();

                ui.label(
                    egui::RichText::new("Shadow Range").size(10.0).color(egui::Color32::LIGHT_GRAY),
                );
                ui.add(
                    egui::Slider::new(
                        &mut shadow.params.shadow_range,
                        SHADOW_RANGE_MIN..=SHADOW_RANGE_MAX,
                    )
                    .fixed_decimals(2)
                    .clamping(egui::SliderClamping::Always),
                );
                ui.end_row();

                ui.label(
                    egui::RichText::new("Shadow Denoise")
                        .size(10.0)
                        .color(egui::Color32::LIGHT_GRAY),
                );
                ui.add(
                    egui::Slider::new(
                        &mut shadow.params.shadow_denoise,
                        SHADOW_DENOISE_MIN..=SHADOW_DENOISE_MAX,
                    )
                    .fixed_decimals(2)
                    .clamping(egui::SliderClamping::Always),
                );
                ui.end_row();

                ui.label(
                    egui::RichText::new("Wavelet Levels")
                        .size(10.0)
                        .color(egui::Color32::LIGHT_GRAY),
                );
                ui.add(
                    egui::Slider::new(
                        &mut shadow.params.levels,
                        MIN_WAVELET_LEVELS..=MAX_WAVELET_LEVELS,
                    )
                    .integer()
                    .clamping(egui::SliderClamping::Always),
                );
                ui.end_row();
            },
        );
    });

    ui.horizontal(|ui| {
        ui.toggle_value(
            &mut shadow.compare_original,
            egui::RichText::new("Compare Original").size(10.0),
        )
        .on_hover_text("Toggle between enhanced view and unmodified original");

        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
            let can_save =
                current_path.is_some() && shadow.params.enabled && !shadow.export_in_progress;
            let save_label = if shadow.export_in_progress { "Saving..." } else { "Save PNG" };
            if ui
                .add_enabled(
                    can_save,
                    egui::Button::new(egui::RichText::new(save_label).size(10.0)).small(),
                )
                .on_hover_text("Export full-resolution enhanced PNG atomically next to source file")
                .clicked()
            {
                actions.shadow_export_clicked = true;
            }
        });
    });

    if let Some(path) = current_path {
        if shadow.is_computing_layers(path) {
            ui.horizontal(|ui| {
                ui.spinner();
                ui.label(
                    egui::RichText::new("Computing wavelet layers...")
                        .size(10.0)
                        .color(egui::Color32::from_rgb(160, 225, 255)),
                );
            });
        } else if shadow.is_pending() {
            ui.horizontal(|ui| {
                ui.spinner();
                ui.label(
                    egui::RichText::new("Recomposing...")
                        .size(10.0)
                        .color(egui::Color32::LIGHT_GRAY),
                );
            });
        } else if let Some(summary) = shadow.summary_for(path) {
            let status = match summary.decompose_ms {
                Some(dwt_ms) => format!(
                    "{} lv · DWT {dwt_ms}ms · Recomp {}ms",
                    summary.effective_levels, summary.recompose_ms
                ),
                None => format!(
                    "{} lv · Cached · Recomp {}ms",
                    summary.effective_levels, summary.recompose_ms
                ),
            };
            ui.label(
                egui::RichText::new(status)
                    .size(9.5)
                    .family(egui::FontFamily::Monospace)
                    .color(egui::Color32::GRAY),
            );
        }
    }
}

/// Render the Pixel Inspector cursor reticle and floating readout card over the image.
///
/// Returns `Some((hex_to_copy, status_msg))` when the user clicks on the image to copy.
pub(super) fn render_eyedropper_overlay(
    ui: &mut egui::Ui,
    available_rect: egui::Rect,
    placement: ImagePlacement,
    buf: &DecodedPixelBuffer,
    mode: EyedropperMode,
    hud_rect: Option<egui::Rect>,
) -> Option<(String, String)> {
    if mode == EyedropperMode::Off {
        return None;
    }

    let pointer_pos = ui.ctx().input(|i| i.pointer.hover_pos())?;
    if !available_rect.contains(pointer_pos) || !placement.rect.contains(pointer_pos) {
        return None;
    }
    if hud_rect.is_some_and(|r| r.contains(pointer_pos)) {
        return None;
    }

    let uv = placement.uv_at(pointer_pos);
    if !(0.0..=1.0).contains(&uv.x) || !(0.0..=1.0).contains(&uv.y) {
        return None;
    }

    let (w, h) = buf.dimensions();
    if w == 0 || h == 0 {
        return None;
    }

    let tx = ((uv.x * w as f32).floor() as i64).clamp(0, (w as i64).saturating_sub(1)) as u32;
    let ty = ((uv.y * h as f32).floor() as i64).clamp(0, (h as i64).saturating_sub(1)) as u32;
    let sample = sample_pixels(buf, tx, ty, mode)?;

    // Draw reticle directly over the cursor position
    let painter = ui.ctx().layer_painter(egui::LayerId::new(
        egui::Order::Foreground,
        egui::Id::unique("phdupes_eyedropper_reticle"),
    ));

    match mode {
        EyedropperMode::SinglePixel => {
            let arm = 7.0;
            let gap = 2.0;
            for (stroke_w, col) in [(3.0, egui::Color32::BLACK), (1.2, egui::Color32::WHITE)] {
                let s = egui::Stroke::new(stroke_w, col);
                painter.line_segment(
                    [
                        egui::pos2(pointer_pos.x - arm, pointer_pos.y),
                        egui::pos2(pointer_pos.x - gap, pointer_pos.y),
                    ],
                    s,
                );
                painter.line_segment(
                    [
                        egui::pos2(pointer_pos.x + gap, pointer_pos.y),
                        egui::pos2(pointer_pos.x + arm, pointer_pos.y),
                    ],
                    s,
                );
                painter.line_segment(
                    [
                        egui::pos2(pointer_pos.x, pointer_pos.y - arm),
                        egui::pos2(pointer_pos.x, pointer_pos.y - gap),
                    ],
                    s,
                );
                painter.line_segment(
                    [
                        egui::pos2(pointer_pos.x, pointer_pos.y + gap),
                        egui::pos2(pointer_pos.x, pointer_pos.y + arm),
                    ],
                    s,
                );
            }
        },
        EyedropperMode::Circle5Px => {
            // Scale radius to match 2.5 texels on screen, clamped for readability
            let px_per_texel_x = placement.rect.width() / (w as f32).max(1.0);
            let px_per_texel_y = placement.rect.height() / (h as f32).max(1.0);
            let screen_radius = (2.5 * px_per_texel_x.min(px_per_texel_y)).clamp(5.0, 48.0);
            painter.circle_stroke(
                pointer_pos,
                screen_radius + 0.8,
                egui::Stroke::new(2.2, egui::Color32::BLACK),
            );
            painter.circle_stroke(
                pointer_pos,
                screen_radius,
                egui::Stroke::new(1.2, egui::Color32::WHITE),
            );
        },
        EyedropperMode::Off => {},
    }

    // Floating readout card next to cursor (auto-flipped near right/bottom edges)
    let card_w = 205.0;
    let card_h = if sample.deep_rgb.is_some() { 94.0 } else { 78.0 };
    let offset = 16.0;
    let card_x = if pointer_pos.x + offset + card_w > available_rect.max.x {
        (pointer_pos.x - offset - card_w).max(available_rect.min.x + 4.0)
    } else {
        pointer_pos.x + offset
    };
    let card_y = if pointer_pos.y + offset + card_h > available_rect.max.y {
        (pointer_pos.y - offset - card_h).max(available_rect.min.y + 4.0)
    } else {
        pointer_pos.y + offset
    };

    let swatch_col = egui::Color32::from_rgb(sample.rgb8[0], sample.rgb8[1], sample.rgb8[2]);
    let mode_tag = if mode == EyedropperMode::Circle5Px {
        format!("5px ○ ({}px)", sample.sample_count)
    } else {
        "1px".to_string()
    };

    egui::Area::new(egui::Id::unique("phdupes_eyedropper_card"))
        .fixed_pos(egui::pos2(card_x, card_y))
        .order(egui::Order::Tooltip)
        .interactable(false)
        .show(ui.ctx(), |ui| {
            egui::Frame::new()
                .fill(egui::Color32::from_rgba_unmultiplied(16, 20, 26, 232))
                .stroke(egui::Stroke::new(1.0, egui::Color32::from_gray(110)))
                .corner_radius(5.0)
                .inner_margin(egui::Margin::symmetric(8, 6))
                .show(ui, |ui| {
                    ui.horizontal(|ui| {
                        let (swatch_rect, _) =
                            ui.allocate_exact_size(egui::vec2(22.0, 22.0), egui::Sense::hover());
                        ui.painter().rect_filled(swatch_rect, 3.0, swatch_col);
                        ui.painter().rect_stroke(
                            swatch_rect,
                            3.0,
                            egui::Stroke::new(1.0, egui::Color32::WHITE),
                            egui::StrokeKind::Inside,
                        );
                        ui.vertical(|ui| {
                            ui.spacing_mut().item_spacing.y = 1.0;
                            ui.label(
                                egui::RichText::new(format!(
                                    "{}  ({},{})",
                                    sample.hex, sample.x, sample.y
                                ))
                                .size(11.0)
                                .strong()
                                .family(egui::FontFamily::Monospace)
                                .color(egui::Color32::WHITE),
                            );
                            ui.label(
                                egui::RichText::new(mode_tag)
                                    .size(9.5)
                                    .family(egui::FontFamily::Monospace)
                                    .color(egui::Color32::from_rgb(160, 240, 160)),
                            );
                        });
                    });

                    let alpha_str = if sample.alpha8 < 255 {
                        format!(" A:{}", sample.alpha8)
                    } else {
                        String::new()
                    };
                    ui.label(
                        egui::RichText::new(format!(
                            "sRGB8: {:3} {:3} {:3}{alpha_str}",
                            sample.rgb8[0], sample.rgb8[1], sample.rgb8[2]
                        ))
                        .size(10.5)
                        .family(egui::FontFamily::Monospace)
                        .color(egui::Color32::LIGHT_GRAY),
                    );
                    if let Some((bits, [dr, dg, db])) = sample.deep_rgb {
                        ui.label(
                            egui::RichText::new(format!("{bits}-bit: {dr} {dg} {db}"))
                                .size(10.5)
                                .family(egui::FontFamily::Monospace)
                                .color(egui::Color32::from_rgb(240, 200, 110)),
                        );
                    }
                    ui.label(
                        egui::RichText::new(format!(
                            "Oklab: {:.3} {:+.3} {:+.3}",
                            sample.oklab[0], sample.oklab[1], sample.oklab[2]
                        ))
                        .size(10.0)
                        .family(egui::FontFamily::Monospace)
                        .color(egui::Color32::GRAY),
                    );
                });
        });

    // Click without drag copies hex color to clipboard
    let clicked_without_drag = ui.ctx().input(|i| {
        i.pointer.primary_released()
            && i.pointer.press_origin().is_some_and(|orig| orig.distance(pointer_pos) < 4.0)
    });
    if clicked_without_drag {
        let status = format!(
            "Copied {} (rgb {}, {}, {} @ {},{})",
            sample.hex, sample.rgb8[0], sample.rgb8[1], sample.rgb8[2], sample.x, sample.y
        );
        return Some((sample.hex, status));
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_inspection_and_eyedropper_three_state_cycles() {
        let m = GpuInspectionMode::Off;
        assert_eq!(m.next(), GpuInspectionMode::FocusPeaking);
        assert_eq!(m.next().next(), GpuInspectionMode::ZebrasExposure);
        assert_eq!(m.next().next().next(), GpuInspectionMode::Off);

        let e = EyedropperMode::Off;
        assert_eq!(e.next(), EyedropperMode::SinglePixel);
        assert_eq!(e.next().next(), EyedropperMode::Circle5Px);
        assert_eq!(e.next().next().next(), EyedropperMode::Off);
    }

    #[test]
    fn test_exposure_adjust_clamps_and_resets() {
        let mut tools = GpuToolsState::default();
        tools.adjust_exposure(10.0);
        assert!((tools.exposure_ev - EXPOSURE_EV_MAX).abs() < 1e-5);
        tools.adjust_exposure(-20.0);
        assert!((tools.exposure_ev - EXPOSURE_EV_MIN).abs() < 1e-5);
        tools.reset_exposure();
        assert!((tools.exposure_ev - 0.0).abs() < 1e-5);
    }

    #[test]
    fn test_sample_pixels_1px_and_5px_circle_disk_count_and_average() {
        // 7x7 image filled with (100, 150, 200), except center (3, 3) is (255, 0, 0).
        let mut pixels = vec![egui::Color32::from_rgb(100, 150, 200); 7 * 7];
        if let Some(center) = pixels.get_mut(3 * 7 + 3) {
            *center = egui::Color32::from_rgb(255, 0, 0);
        }
        let buf = DecodedPixelBuffer::Srgb8(egui::ColorImage::new([7, 7], pixels));

        let single = sample_pixels(&buf, 3, 3, EyedropperMode::SinglePixel);
        assert!(single.is_some());
        if let Some(s) = single {
            assert_eq!(s.sample_count, 1);
            assert_eq!(s.rgb8, [255, 0, 0]);
            assert_eq!(s.hex, "#FF0000");
            assert!(s.deep_rgb.is_none());
        }

        // Interior 5px-diameter circle has exact 21 pixels (3 + 5 + 5 + 5 + 3).
        let circle = sample_pixels(&buf, 3, 3, EyedropperMode::Circle5Px);
        assert!(circle.is_some());
        if let Some(c) = circle {
            assert_eq!(c.sample_count, 21);
            // Mean R = (20*100 + 255) / 21 = 107.38 -> 107
            // Mean G = (20*150 + 0) / 21   = 142.86 -> 143
            // Mean B = (20*200 + 0) / 21   = 190.48 -> 190
            assert_eq!(c.rgb8, [107, 143, 190]);
        }

        // Corner (0, 0) clips to 8 in-bounds offsets:
        // dy=0: dx=0,1,2 (3); dy=1: dx=0,1,2 (3); dy=2: dx=0,1 (2).
        let corner = sample_pixels(&buf, 0, 0, EyedropperMode::Circle5Px);
        assert!(corner.is_some());
        if let Some(c) = corner {
            assert_eq!(c.sample_count, 8);
            assert_eq!(c.rgb8, [100, 150, 200]);
        }
    }

    #[test]
    fn test_sample_pixels_deep_10bit_and_16bit() {
        // Pack R=1023, G=512, B=256, A=3 into Rgb10a2
        let packed: u32 = 1023u32 | (512u32 << 10) | (256u32 << 20) | (3u32 << 30);
        let buf10 = DecodedPixelBuffer::Deep {
            width: 1,
            height: 1,
            pixels: DeepPixels::Rgb10a2(vec![packed]),
        };
        let s10 = sample_pixels(&buf10, 0, 0, EyedropperMode::SinglePixel);
        assert!(s10.is_some());
        if let Some(s) = s10 {
            assert_eq!(s.deep_rgb, Some((10, [1023, 512, 256])));
            assert_eq!(s.rgb8[0], 255);
        }

        let buf16 = DecodedPixelBuffer::Deep {
            width: 1,
            height: 1,
            pixels: DeepPixels::Rgba16(vec![65535, 32768, 0, 65535]),
        };
        let s16 = sample_pixels(&buf16, 0, 0, EyedropperMode::SinglePixel);
        assert!(s16.is_some());
        if let Some(s) = s16 {
            assert_eq!(s.deep_rgb, Some((16, [65535, 32768, 0])));
            assert_eq!(s.rgb8, [255, 128, 0]);
        }
    }
}

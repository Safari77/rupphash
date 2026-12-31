mod alt_modes;
mod app;
mod batch_rename;
mod compare;
mod dialogs;
mod fonts;
mod forensics;
pub mod gps_map;
mod gpu_tools;
pub mod image;
mod pair_diff;
mod palette;
mod pdf_browser;
mod shadow_enhance;
mod sharpness;
mod similar;
pub mod slideshow;
mod stacking;
mod thumb_grid;
mod timeline;

pub use app::GuiApp;

/// Optional CLI overrides for vector/document rasterization in GUI view mode.
#[derive(Debug, Default, Clone, Copy)]
pub struct RenderOverrides {
    pub pdf_dpi: Option<f32>,
    pub svg_scale: Option<f32>,
}

const APP_TITLE: &str = "phdupes";

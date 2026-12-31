mod animation;
mod gpu;
mod histogram;
mod loader;
mod lut;
mod metadata;
mod palette;
mod render;
mod thumbnails;
mod types;

#[cfg(test)] mod tests;

pub use gpu::GpuImage;
pub(super) use gpu::{init_gpu_image_pipeline, upload_gpu_image, upload_gpu_image_8bit};
pub(super) use histogram::{render_histogram, spawn_histogram_pool};
pub(super) use loader::{
    ImageLoadRequest, ImageLoadResponse, ImageLoaderConfig, spawn_image_loader_pool,
};
pub use lut::{CubeLut3d, LutGpuResource, upload_lut_to_gpu};
pub(super) use metadata::{LoadedFileMeta, update_file_metadata};
pub(super) use render::{CompareRenderParams, ImageSource, render_exif, render_image_texture};
pub(super) use thumbnails::load_preview_thumbnail;
#[cfg(test)]
pub use types::ImageLoadFailure;
pub use types::{
    AnimationState, DeepColorCaps, DeepPixels, HistPalette, ImageLoadFailureKind, ImageLoadResult,
    MAX_TEXTURE_SIDE,
};
pub(super) use types::{GroupViewState, ImagePlacement, ViewMode};

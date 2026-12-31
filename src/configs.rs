use std::{
    collections::HashMap,
    fmt, fs,
    io::Write,
    mem,
    path::{Path, PathBuf},
    str::FromStr,
};

use geo::Point;
use icu_normalizer::ComposingNormalizer;
use schemars::{JsonSchema, Schema, SchemaGenerator, generate::SchemaSettings, json_schema};
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;
use zeroize::{Zeroize, Zeroizing};

pub const CONFIG_FILE_NAME: &str = "phdupes.toml";
pub const DEFAULT_DB_SIZE_MB: u32 = 2048;
pub const DEFAULT_PDF_RENDER_DPI: f32 = 144.0;
pub const MIN_PDF_RENDER_DPI: f32 = 18.0;
pub const MAX_PDF_RENDER_DPI: f32 = 1200.0;
pub const DEFAULT_PDF_PAGE_CACHE_MB: u32 = 1024;
pub const DEFAULT_SVG_RENDER_SCALE: f32 = 1.0;
pub const MIN_SVG_RENDER_SCALE: f32 = 0.25;
pub const MAX_SVG_RENDER_SCALE: f32 = 16.0;
pub const DEFAULT_SVG_MIN_RENDER_SIDE: u32 = 512;
pub const MAX_SVG_MIN_RENDER_SIDE: u32 = 8192;
pub const DEFAULT_SVG_MAX_RENDER_SIDE: u32 = 8192;
pub const MIN_SVG_MAX_RENDER_SIDE: u32 = 64;
pub const MAX_SVG_MAX_RENDER_SIDE: u32 = 16384;

/// Supported camera RAW file extensions (lowercase, without leading dot).
pub const RAW_EXTS: &[&str] = &[
    "nef", "dng", "cr2", "cr3", "arw", "orf", "rw2", "raf", "kdc", "dcr", "pef", "x3f", "srf",
    "3fr",
];

/// Valid CLI/config file sort order names (shared by view mode and duplicate within-group sorting).
pub const VALID_FILE_SORTS: &[&str] = &[
    "name",
    "name-desc",
    "name-natural",
    "name-natural-desc",
    "date",
    "date-desc",
    "size",
    "size-desc",
    "resolution",
    "resolution-desc",
    "random",
    "exif-date",
    "exif-date-desc",
    "location",
];

/// Inline schema marker for the 32-byte hex `master_key`.
struct MasterKeySchema;

impl JsonSchema for MasterKeySchema {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("MasterKey")
    }

    fn json_schema(_gen: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "string",
            "pattern": "^(0[xX])?[0-9a-fA-F]{64}$",
            "description": "32-byte XChaCha20Poly1305 database encryption key encoded as 64 hexadecimal characters (optional 0x prefix)."
        })
    }
}

/// Inline schema marker for `[grouping].file_sort` values.
struct FileSortSchema;

impl JsonSchema for FileSortSchema {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("FileSortOrder")
    }

    fn json_schema(_gen: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "string",
            "enum": VALID_FILE_SORTS,
            "description": "Default within-group file sort order (overridden by --sort)."
        })
    }
}

/// Inline schema marker for `[grouping].extensions` array items (Taplo array-key hover).
struct ExtensionItemSchema;

impl JsonSchema for ExtensionItemSchema {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("ExtensionItem")
    }

    fn json_schema(_gen: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "string",
            "minLength": 1,
            "description": "Lowercase file extension (without leading dot) ranked in priority order as a within-group tie-breaker."
        })
    }
}

/// Inline schema marker for `[gui].move_dirs` array items (Taplo array-key hover).
struct MoveDirItemSchema;

impl JsonSchema for MoveDirItemSchema {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("MoveDirItem")
    }

    fn json_schema(_gen: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "string",
            "description": "Destination directory path for an Alt+[1-5] Move-mode slot (empty string leaves the slot unassigned)."
        })
    }
}

/// Inline schema marker for `[gui].exif_tags` array items (Taplo array-key hover).
struct ExifTagItemSchema;

impl JsonSchema for ExifTagItemSchema {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("ExifTagItem")
    }

    fn json_schema(_gen: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "string",
            "minLength": 1,
            "description": "EXIF or derived tag name displayed in the GUI metadata sidebar (run `phdupes --show-exif-tags` for supported names)."
        })
    }
}

/// Inline schema marker for `[rename].prefixes` array items (Taplo array-key hover).
struct RenamePrefixItemSchema;

impl JsonSchema for RenamePrefixItemSchema {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("RenamePrefixItem")
    }

    fn json_schema(_gen: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "string",
            "minLength": 1,
            "description": "Reusable category prefix preset for Batch Rename. Supports {date}, {year}, {ym}, {dir}, and {camera} tokens; cannot contain path separators."
        })
    }
}

/// Inline schema marker for `[map_providers]` URL template values.
struct MapProviderUrlSchema;

impl JsonSchema for MapProviderUrlSchema {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("MapProviderUrl")
    }

    fn json_schema(_gen: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "string",
            "minLength": 1,
            "description": "Raster tile URL template containing `{z}`, `{x}`, and `{y}` placeholders (e.g. `https://tile.openstreetmap.org/{z}/{x}/{y}.png`)."
        })
    }
}

/// Inline schema marker for WGS-84 longitude in `[lon, lat]` coordinate pairs.
struct LongitudeSchema;

impl JsonSchema for LongitudeSchema {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("Longitude")
    }

    fn json_schema(_gen: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "number",
            "format": "double",
            "minimum": -180.0,
            "maximum": 180.0,
            "description": "Two-element WGS-84 coordinate pair in `[longitude, latitude]` order (longitude `-180.0..=180.0`, latitude `-90.0..=90.0`)."
        })
    }
}

/// Inline schema marker for WGS-84 latitude in `[lon, lat]` coordinate pairs.
struct LatitudeSchema;

impl JsonSchema for LatitudeSchema {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("Latitude")
    }

    fn json_schema(_gen: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "number",
            "format": "double",
            "minimum": -90.0,
            "maximum": 90.0,
            "description": "Two-element WGS-84 coordinate pair in `[longitude, latitude]` order (longitude `-180.0..=180.0`, latitude `-90.0..=90.0`)."
        })
    }
}

#[derive(Debug)]
pub enum ConfigError {
    NoConfigDir,
    Io(std::io::Error),
    TomlParse { path: PathBuf, source: toml::de::Error },
    TomlSerialize(toml::ser::Error),
    Persist(tempfile::PersistError),
    Rng(getrandom::Error),
    InvalidMasterKey { path: PathBuf, reason: String },
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoConfigDir => write!(f, "no config directory found"),
            Self::Io(err) => write!(f, "config I/O error: {err}"),
            Self::TomlParse { path, source } => {
                write!(f, "failed to parse config at {}: {source}", path.display())
            },
            Self::TomlSerialize(err) => write!(f, "failed to serialize config: {err}"),
            Self::Persist(err) => write!(f, "failed to persist config file: {err}"),
            Self::Rng(err) => write!(f, "failed to generate random master key: {err}"),
            Self::InvalidMasterKey { path, reason } => write!(
                f,
                "invalid master_key in {}: {reason}; expected 64 hex characters (32 bytes, optional 0x prefix) — please fix the config file without regenerating the key",
                path.display()
            ),
        }
    }
}

impl std::error::Error for ConfigError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            Self::TomlParse { source, .. } => Some(source),
            Self::TomlSerialize(err) => Some(err),
            Self::Persist(err) => Some(err),
            Self::Rng(err) => Some(err),
            Self::NoConfigDir | Self::InvalidMasterKey { .. } => None,
        }
    }
}

impl From<std::io::Error> for ConfigError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<toml::ser::Error> for ConfigError {
    fn from(err: toml::ser::Error) -> Self {
        Self::TomlSerialize(err)
    }
}

impl From<tempfile::PersistError> for ConfigError {
    fn from(err: tempfile::PersistError) -> Self {
        Self::Persist(err)
    }
}

impl From<getrandom::Error> for ConfigError {
    fn from(err: getrandom::Error) -> Self {
        Self::Rng(err)
    }
}

/// Palette sort order for dominant color display (`"hue"` or `"luminance"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum PaletteSort {
    /// Sort dominant palette swatches by hue.
    Hue,
    /// Sort dominant palette swatches by perceptual luminance (default).
    #[default]
    Luminance,
}

impl JsonSchema for PaletteSort {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("PaletteSort")
    }

    fn json_schema(_gen: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "string",
            "enum": ["hue", "luminance"],
            "description": "Sort order for the dominant color palette (`\"hue\"` or `\"luminance\"`, default: `\"luminance\"`)."
        })
    }
}

/// Bundled palette extraction configuration.
#[derive(Debug, Clone, Copy)]
pub struct PaletteConfig {
    pub dominant_colors: usize,
    pub saturation_bias: f32,
    pub palette_sort: PaletteSort,
}

impl PaletteConfig {
    #[must_use]
    pub fn from_gui_config(gui: &GuiConfig) -> Self {
        Self {
            dominant_colors: gui.dominant_colors.unwrap_or(5),
            saturation_bias: gui.saturation_bias.unwrap_or(1.0),
            palette_sort: gui.palette_sort.unwrap_or_default(),
        }
    }
}

/// Bundled HDR→SDR tone-mapping configuration.
#[derive(Debug, Clone, Copy)]
pub struct HdrConfig {
    pub sdr_peak_nits: f32,
}

impl HdrConfig {
    #[must_use]
    pub fn from_gui_config(gui: &GuiConfig) -> Self {
        Self { sdr_peak_nits: gui.sdr_peak_nits.unwrap_or(203.0) }
    }
}

/// PDF rasterization settings (`[pdf]`).
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct PdfConfig {
    /// Render resolution in DPI for general (vector/text) PDF pages (`18.0..=1200.0`, default: `144.0`, i.e. 2.0x scale).
    #[schemars(range(min = 18.0, max = 1200.0))]
    pub render_dpi: f32,
    /// When true (default), PDF pages containing a single full-page raster image render at the embedded image's native pixel resolution instead of `render_dpi`.
    pub native_image_resolution: bool,
    /// Maximum CPU RAM budget in MiB for caching rendered PDF pages in the GUI page browser (default: `1024`, auto-capped to 25% of system RAM; `0` keeps only the active page with no background prefetch).
    pub page_cache_mb: u32,
}

impl Default for PdfConfig {
    fn default() -> Self {
        Self {
            render_dpi: DEFAULT_PDF_RENDER_DPI,
            native_image_resolution: true,
            page_cache_mb: DEFAULT_PDF_PAGE_CACHE_MB,
        }
    }
}

impl PdfConfig {
    /// Effective render DPI clamped to `MIN_PDF_RENDER_DPI..=MAX_PDF_RENDER_DPI`, falling back to
    /// `DEFAULT_PDF_RENDER_DPI` if non-finite.
    #[must_use]
    pub fn effective_dpi(self) -> f32 {
        if self.render_dpi.is_finite() {
            self.render_dpi.clamp(MIN_PDF_RENDER_DPI, MAX_PDF_RENDER_DPI)
        } else {
            DEFAULT_PDF_RENDER_DPI
        }
    }

    /// Effective PDF point-to-pixel scale factor (`effective_dpi() / 72.0`).
    #[must_use]
    pub fn effective_scale(self) -> f64 {
        f64::from(self.effective_dpi()) / 72.0
    }
}

/// SVG rasterization settings (`[svg]`).
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct SvgConfig {
    /// Uniform rasterization scale multiplier applied to the SVG's intrinsic CSS pixel size (`0.25..=16.0`, default: `1.0`).
    #[schemars(range(min = 0.25, max = 16.0))]
    pub render_scale: f32,
    /// Minimum longer-side pixel dimension when rasterizing small SVGs such as icons (`0..=8192`, default: `512`; `0` disables upscaling).
    #[schemars(range(min = 0, max = 8192))]
    pub min_render_side: u32,
    /// Maximum longer-side pixel dimension for rasterized SVGs (`64..=16384`, default: `8192`). Larger SVGs scale down proportionally to fit.
    #[schemars(range(min = 64, max = 16384))]
    pub max_render_side: u32,
}

impl Default for SvgConfig {
    fn default() -> Self {
        Self {
            render_scale: DEFAULT_SVG_RENDER_SCALE,
            min_render_side: DEFAULT_SVG_MIN_RENDER_SIDE,
            max_render_side: DEFAULT_SVG_MAX_RENDER_SIDE,
        }
    }
}

impl SvgConfig {
    /// Effective render scale clamped to `MIN_SVG_RENDER_SCALE..=MAX_SVG_RENDER_SCALE`, falling
    /// back to `DEFAULT_SVG_RENDER_SCALE` if non-finite.
    #[must_use]
    pub fn effective_scale(self) -> f64 {
        let clamped = if self.render_scale.is_finite() {
            self.render_scale.clamp(MIN_SVG_RENDER_SCALE, MAX_SVG_RENDER_SCALE)
        } else {
            DEFAULT_SVG_RENDER_SCALE
        };
        f64::from(clamped)
    }

    /// Effective maximum longer-side pixel dimension clamped to
    /// `MIN_SVG_MAX_RENDER_SIDE..=MAX_SVG_MAX_RENDER_SIDE`.
    #[must_use]
    pub fn effective_max_side(self) -> u32 {
        self.max_render_side.clamp(MIN_SVG_MAX_RENDER_SIDE, MAX_SVG_MAX_RENDER_SIDE)
    }

    /// Effective minimum longer-side pixel dimension clamped to
    /// `0..=MAX_SVG_MIN_RENDER_SIDE` and capped at [`Self::effective_max_side`].
    #[must_use]
    pub fn effective_min_side(self) -> u32 {
        self.min_render_side.min(MAX_SVG_MIN_RENDER_SIDE).min(self.effective_max_side())
    }
}

/// Sort order for duplicate groups in duplicate finder mode.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum GroupSortOrder {
    /// Hamming distance ascending, then largest file size descending.
    #[default]
    #[serde(alias = "default")]
    Distance,
    /// Highest image resolution in the group first (pixel count descending).
    ResolutionDesc,
    /// Lowest image resolution in the group first (pixel count ascending).
    Resolution,
    /// Newest file modification date in the group first.
    DateDesc,
    /// Oldest file modification date in the group first.
    Date,
    /// Largest file size in the group first.
    SizeDesc,
    /// Smallest file size in the group first.
    Size,
    /// Most files in the group first.
    CountDesc,
    /// Fewest files in the group first.
    Count,
    /// Natural filename order of the first file in the group (A-Z).
    NameNatural,
    /// Natural filename order of the first file in the group (Z-A).
    NameNaturalDesc,
}

impl GroupSortOrder {
    /// All supported group sort orders in UI display order.
    pub const ALL: &'static [Self] = &[
        Self::Distance,
        Self::ResolutionDesc,
        Self::Resolution,
        Self::DateDesc,
        Self::Date,
        Self::SizeDesc,
        Self::Size,
        Self::CountDesc,
        Self::Count,
        Self::NameNatural,
        Self::NameNaturalDesc,
    ];

    /// Comma-separated list of valid CLI/TOML names for help and validation errors.
    pub const VALID_NAMES: &'static str = "distance (default), resolution-desc, resolution, date-desc, date, size-desc, size, count-desc, count, name-natural, name-natural-desc";

    /// Canonical kebab-case identifier used in CLI flags and `phdupes.toml`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Distance => "distance",
            Self::ResolutionDesc => "resolution-desc",
            Self::Resolution => "resolution",
            Self::DateDesc => "date-desc",
            Self::Date => "date",
            Self::SizeDesc => "size-desc",
            Self::Size => "size",
            Self::CountDesc => "count-desc",
            Self::Count => "count",
            Self::NameNatural => "name-natural",
            Self::NameNaturalDesc => "name-natural-desc",
        }
    }

    /// Human-readable label shown in GUI/TUI menus and status messages.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Distance => "Hamming Distance (Default)",
            Self::ResolutionDesc => "Resolution (Highest First)",
            Self::Resolution => "Resolution (Lowest First)",
            Self::DateDesc => "Mod Date (Newest First)",
            Self::Date => "Mod Date (Oldest First)",
            Self::SizeDesc => "Size (Largest First)",
            Self::Size => "Size (Smallest First)",
            Self::CountDesc => "Group Size (Most Files)",
            Self::Count => "Group Size (Fewest Files)",
            Self::NameNatural => "Name Natural (A-Z)",
            Self::NameNaturalDesc => "Name Natural (Z-A)",
        }
    }

    /// Cycle to the next sort order in [`Self::ALL`].
    #[must_use]
    pub fn next(self) -> Self {
        let idx = Self::ALL.iter().position(|&o| o == self).unwrap_or(0);
        let next_idx = idx.saturating_add(1).checked_rem(Self::ALL.len()).unwrap_or(0);
        Self::ALL.get(next_idx).copied().unwrap_or_default()
    }
}

impl JsonSchema for GroupSortOrder {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("GroupSortOrder")
    }

    fn json_schema(_gen: &mut SchemaGenerator) -> Schema {
        let values: Vec<&str> = Self::ALL.iter().map(|v| v.as_str()).collect();
        json_schema!({
            "type": "string",
            "enum": values,
            "description": "Ordering applied across duplicate groups (`distance`, `resolution-desc`, `resolution`, `date-desc`, `date`, `size-desc`, `size`, `count-desc`, `count`, `name-natural`, `name-natural-desc`; default: `distance`, CLI: `--group-sort`)."
        })
    }
}

impl fmt::Display for GroupSortOrder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for GroupSortOrder {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "distance" | "default" => Ok(Self::Distance),
            "resolution-desc" => Ok(Self::ResolutionDesc),
            "resolution" => Ok(Self::Resolution),
            "date-desc" => Ok(Self::DateDesc),
            "date" => Ok(Self::Date),
            "size-desc" => Ok(Self::SizeDesc),
            "size" => Ok(Self::Size),
            "count-desc" => Ok(Self::CountDesc),
            "count" => Ok(Self::Count),
            "name-natural" => Ok(Self::NameNatural),
            "name-natural-desc" => Ok(Self::NameNaturalDesc),
            _ => Err(format!("invalid group sort '{s}'. Use one of: {}", Self::VALID_NAMES)),
        }
    }
}

/// Duplicate grouping and sorting configuration (`[grouping]`).
#[derive(Debug, Serialize, Deserialize, Clone, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct GroupingConfig {
    /// When false, merge duplicate groups containing files that share the same directory and filename stem (e.g. RAW + JPEG pairs). Default: true.
    pub ignore_same_stem: bool,
    /// Priority-ordered list of file extensions used as a tie-breaker when sorting files within a duplicate group.
    #[schemars(with = "Vec<ExtensionItemSchema>")]
    pub extensions: Vec<String>,
    /// Ordering applied across duplicate groups (default: `"distance"`, overridden by `--group-sort`).
    pub group_sort: GroupSortOrder,
    /// When true (default), groups containing bit- or pixel-identical images are listed first (overridden by `--identical-first`).
    pub identical_first: bool,
    /// Optional default within-group file sort order (overridden by `--sort`).
    #[schemars(with = "Option<FileSortSchema>")]
    pub file_sort: Option<String>,
}

impl Default for GroupingConfig {
    fn default() -> Self {
        // Start with standard non-raw extensions
        let mut extensions = vec!["jpg".to_string(), "jpeg".to_string()];
        // Dynamically add all raw extensions from the const list
        extensions.extend(RAW_EXTS.iter().map(|s| (*s).to_string()));
        Self {
            ignore_same_stem: true,
            extensions,
            group_sort: GroupSortOrder::Distance,
            identical_first: true,
            file_sort: None,
        }
    }
}

/// Desktop GUI appearance, rendering, and workflow settings (`[gui]`).
// `#[serde(default)]` at the struct level ensures that when a `[gui]` section
// exists in `phdupes.toml` with only a subset of keys specified, any omitted
// fields are populated from `GuiConfig::default()` rather than `Option::None`.
#[derive(Debug, Serialize, Deserialize, Clone, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct GuiConfig {
    /// Path to a monospace font file (`.ttf`, `.otf`, or `.ttc`) for metadata and overlays.
    pub font_monospace: Option<String>,
    /// Number of dominant colors extracted for the Oklab k-means palette overlay (`1..=25`, default: `5`).
    #[schemars(range(min = 1, max = 25))]
    pub dominant_colors: Option<usize>,
    /// Chroma weight multiplier for dominant color palette extraction (`>= 0.0`, default: `1.0`).
    #[schemars(range(min = 0.0))]
    pub saturation_bias: Option<f32>,
    /// Sort order for the dominant color palette (`"hue"` or `"luminance"`, default: `"luminance"`).
    pub palette_sort: Option<PaletteSort>,
    /// Path to a proportional UI font file (`.ttf`, `.otf`, or `.ttc`).
    pub font_ui: Option<String>,
    /// UI font/DPI scale multiplier (default: `1.0`).
    #[schemars(range(min = 0.1))]
    pub font_scale: Option<f32>,
    /// Comma-separated CJK orthography preference for TTC face selection (e.g. `"j,sc"`, default: `"j,sc,tc,hc,k,cl"`).
    pub font_orthography: Option<String>,
    /// Number of adjacent images to preload in the background (default: `10`).
    pub preload_count: Option<usize>,
    /// Initial GUI window width in physical pixels (default: `1280`).
    #[schemars(range(min = 1))]
    pub width: Option<u32>,
    /// Initial GUI window height in physical pixels (default: `720`).
    #[schemars(range(min = 1))]
    pub height: Option<u32>,
    /// Left sidebar panel width in logical points (minimum `160.0`, default: `450.0`).
    #[schemars(range(min = 160.0))]
    pub panel_width: Option<f32>,
    /// Display GPS coordinates as decimal degrees instead of DMS (default: `true`).
    pub decimal_coords: Option<bool>,
    /// Target display peak luminance (nits) for HDR→SDR tone mapping.
    /// 100.0 = strict SDR reference; 203.0 = BT.2408 HDR reference white (default).
    #[schemars(range(min = 1.0))]
    pub sdr_peak_nits: Option<f32>,
    /// Stack camera RAW + companion (JPEG/HEIC/JXL) pairs in `--view` / `--view-flatten` (default: `false`, CLI: `--stack-raw`).
    pub stack_raw: Option<bool>,
    /// Optional external viewer/editor command invoked from the context menu.
    /// Replaces `{path}` with the file path, or appends the path when omitted.
    pub external_editor: Option<String>,
    /// Predefined destination directories for `Alt+1..5` Move mode (up to 5 slots).
    #[schemars(with = "Option<Vec<MoveDirItemSchema>>", length(max = 5))]
    pub move_dirs: Option<Vec<String>>,
    /// Ordered list of EXIF and derived tag names shown in the GUI metadata sidebar (see `phdupes --show-exif-tags`).
    #[serde(default = "default_exif_tags")]
    #[schemars(with = "Vec<ExifTagItemSchema>")]
    pub exif_tags: Vec<String>,
}

impl GuiConfig {
    /// Returns the 5 configured Move-mode destination slots, padded with empty strings.
    #[must_use]
    pub fn normalized_move_dirs(&self) -> [String; 5] {
        let mut out: [String; 5] = std::array::from_fn(|_| String::new());
        if let Some(dirs) = &self.move_dirs {
            for (dst, src) in out.iter_mut().zip(dirs.iter()) {
                dst.clone_from(src);
            }
        }
        out
    }
}

fn default_exif_tags() -> Vec<String> {
    vec![
        "Make".to_string(),
        "Model".to_string(),
        "LensModel".to_string(),
        "DateTimeOriginal".to_string(),
        "ExposureTime".to_string(),
        "FNumber".to_string(),
        "ISO".to_string(),
        "FocalLength".to_string(),
        "ExposureBias".to_string(),
        "DerivedCountry".to_string(),
    ]
}

impl Default for GuiConfig {
    fn default() -> Self {
        Self {
            font_monospace: None,
            dominant_colors: Some(5),
            saturation_bias: Some(1.0),
            palette_sort: None,
            font_ui: None,
            font_scale: Some(1.0),
            font_orthography: None,
            preload_count: Some(10),
            width: Some(1280),
            height: Some(720),
            panel_width: Some(450.0),
            decimal_coords: Some(true),
            sdr_peak_nits: Some(203.0),
            stack_raw: Some(false),
            external_editor: None,
            move_dirs: None,
            exif_tags: default_exif_tags(),
        }
    }
}

/// Batch rename preferences (`[rename]`).
#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq, Eq, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct RenameConfig {
    /// Reusable category prefix presets offered in the Batch Rename dialog (unlimited).
    /// Supports `{date}`, `{year}`, `{ym}`, `{dir}`, and `{camera}` tokens.
    #[serde(default)]
    #[schemars(with = "Vec<RenamePrefixItemSchema>")]
    pub prefixes: Vec<String>,
}

/// NFC-normalize, trim, and validate a Batch Rename category prefix preset.
///
/// # Errors
/// Returns an error message if the normalized prefix is empty or contains path separators (`/` or `\`) or NUL.
pub fn normalize_rename_prefix(raw: &str) -> Result<String, String> {
    let normalizer = ComposingNormalizer::new_nfc();
    let nfc = normalizer.normalize(raw);
    let trimmed = nfc.trim();
    if trimmed.is_empty() {
        return Err("Prefix cannot be empty.".to_string());
    }
    if trimmed.contains('/') || trimmed.contains('\\') || trimmed.contains('\0') {
        return Err("Prefix cannot contain path separators or NUL characters.".to_string());
    }
    Ok(trimmed.to_string())
}

impl RenameConfig {
    /// Returns NFC-normalized, trimmed, valid, deduplicated prefixes in original order.
    #[must_use]
    pub fn normalized_prefixes(&self) -> Vec<String> {
        let mut out = Vec::with_capacity(self.prefixes.len());
        for raw in &self.prefixes {
            if let Ok(norm) = normalize_rename_prefix(raw)
                && !out.contains(&norm)
            {
                out.push(norm);
            }
        }
        out
    }
}

/// Reusable smart search preset persisted under `[saved_searches]` in `phdupes.toml`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct SavedSearch {
    /// Filename substring or regex filter query.
    pub filename: String,
    /// EXIF and derived attribute search query (e.g. `"SunAltitude:-3-3"`).
    pub exif: String,
    /// Combine multiple search terms with logical OR instead of AND (default: `false`).
    pub or_mode: bool,
    /// Minimum star rating filter (`0` = any rating, `1..=5` = 1★+ through 5★+).
    #[schemars(range(min = 0, max = 5))]
    pub min_rating: u8,
    /// Filter the active view list in-place instead of jumping between matches (default: `false`).
    pub filter_in_place: bool,
}

/// Geographic location entry under `[locations]`, accepting either `{ lat = ..., lon = ... }` or `[lon, lat]`.
#[derive(Serialize, Deserialize, Debug, Clone, JsonSchema)]
#[serde(untagged, deny_unknown_fields)]
pub enum LocationOption {
    /// Named latitude and longitude coordinates in WGS-84 decimal degrees.
    Named {
        /// Latitude in decimal degrees (`-90.0..=90.0`).
        #[schemars(range(min = -90.0, max = 90.0))]
        lat: f64,
        /// Longitude in decimal degrees (`-180.0..=180.0`).
        #[schemars(range(min = -180.0, max = 180.0))]
        lon: f64,
    },
    /// Two-element coordinate pair in `[longitude, latitude]` order (WGS-84 decimal degrees).
    Array(#[schemars(with = "LongitudeSchema")] f64, #[schemars(with = "LatitudeSchema")] f64),
}

impl From<LocationOption> for Point<f64> {
    fn from(loc: LocationOption) -> Self {
        match loc {
            LocationOption::Named { lat, lon } => Point::new(lon, lat),
            LocationOption::Array(lon, lat) => Point::new(lon, lat),
        }
    }
}

/// Top-level `phdupes` configuration file (`phdupes.toml`).
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// 32-byte XChaCha20Poly1305 encryption key for the `redb` cache as 64 hex characters (optional `0x` prefix). Auto-generated on first run.
    #[schemars(with = "MasterKeySchema")]
    master_key: String,
    /// Maximum in-memory `redb` cache size in MiB (default: `2048`).
    #[serde(default = "default_db_size_mb")]
    #[schemars(range(min = 1))]
    db_size_mb: u32,
    /// Duplicate grouping and sorting preferences.
    #[serde(default)]
    grouping: GroupingConfig,
    /// Desktop GUI appearance, rendering, and workflow preferences.
    #[serde(default)]
    gui: GuiConfig,
    /// Batch rename preferences and reusable category prefix presets (`[rename]`).
    #[serde(default)]
    rename: RenameConfig,
    /// PDF rasterization settings (`[pdf]`).
    #[serde(default)]
    pdf: PdfConfig,
    /// SVG rasterization settings (`[svg]`).
    #[serde(default)]
    svg: SvgConfig,
    /// Named reference GPS coordinates used for distance/bearing search queries (`[locations]`).
    #[serde(default)]
    locations: HashMap<String, LocationOption>,
    /// Raster tile provider URL templates (`{z}`, `{x}`, `{y}`) for the GUI GPS map (`[map_providers]`).
    #[serde(default)]
    #[schemars(with = "HashMap<String, MapProviderUrlSchema>")]
    map_providers: HashMap<String, String>,
    /// Name of the active map provider key from `[map_providers]` (default: `"OpenStreetMap"`).
    #[serde(default)]
    selected_provider: Option<String>,
    /// Reusable smart search presets shown in the GUI `Ctrl+F` search dialog (`[saved_searches]`).
    #[serde(default)]
    saved_searches: HashMap<String, SavedSearch>,
}

/// Generate the Draft-07 JSON Schema for `phdupes` configuration files.
///
/// # Errors
///
/// Returns an error if serializing the generated JSON Schema fails.
pub fn generate_config_schema_json() -> Result<String, serde_json::Error> {
    let generator = SchemaSettings::draft07().into_generator();
    let schema = generator.into_root_schema_for::<Config>();
    let mut json = serde_json::to_string_pretty(&schema)?;
    json.push('\n');
    Ok(json)
}

/// Parse and validate a `phdupes` TOML configuration string without touching the filesystem.
///
/// # Errors
///
/// Returns [`ConfigError::TomlParse`] on syntax or schema errors and
/// [`ConfigError::InvalidMasterKey`] if `master_key` is not a valid 32-byte hex key.
pub fn parse_and_validate_config_str(path: &Path, input: &str) -> Result<Config, ConfigError> {
    let cfg: Config = toml::from_str(input)
        .map_err(|source| ConfigError::TomlParse { path: path.to_path_buf(), source })?;
    let _ = decode_master_key(&cfg.master_key)
        .map_err(|reason| ConfigError::InvalidMasterKey { path: path.to_path_buf(), reason })?;
    Ok(cfg)
}

impl Drop for Config {
    fn drop(&mut self) {
        self.master_key.zeroize();
    }
}

fn default_db_size_mb() -> u32 {
    DEFAULT_DB_SIZE_MB
}

pub struct LoadedConfig {
    pub master_key_bytes: Zeroizing<[u8; 32]>,
    pub db_size_mb: u32,
    pub grouping: GroupingConfig,
    pub gui: GuiConfig,
    pub rename: RenameConfig,
    pub pdf: PdfConfig,
    pub svg: SvgConfig,
    pub locations: HashMap<String, Point<f64>>,
    pub map_providers: HashMap<String, String>,
    pub selected_provider: String,
    pub saved_searches: HashMap<String, SavedSearch>,
}

fn default_map_providers() -> HashMap<String, String> {
    let mut providers = HashMap::new();
    providers.insert(
        "OpenStreetMap".to_string(),
        "https://tile.openstreetmap.org/{z}/{x}/{y}.png".to_string(),
    );
    providers.insert(
        "Local Martin".to_string(),
        "http://localhost:3000/rpc/tiles/{z}/{x}/{y}".to_string(),
    );
    providers
}

fn choose_default_provider(providers: &HashMap<String, String>) -> String {
    if providers.contains_key("OpenStreetMap") {
        return "OpenStreetMap".to_string();
    }
    providers.keys().min().cloned().unwrap_or_else(|| "OpenStreetMap".to_string())
}

/// Atomically write the config file using `tempfile::NamedTempFile` in the
/// same directory as `config_path`.
fn write_config(config_path: &Path, config: &Config) -> Result<(), ConfigError> {
    let toml_str = Zeroizing::new(toml::to_string_pretty(config)?);
    let parent_dir = match config_path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };

    let mut tmp_file = NamedTempFile::new_in(parent_dir)?;
    tmp_file.write_all(toml_str.as_bytes())?;
    tmp_file.as_file().sync_all()?;
    tmp_file.persist(config_path)?;
    Ok(())
}

/// Decode and validate `master_key` from a hex string.
pub fn decode_master_key(hex_str: &str) -> Result<[u8; 32], String> {
    let trimmed = hex_str.trim().trim_start_matches("0x").trim_start_matches("0X");
    let bytes =
        Zeroizing::new(hex::decode(trimmed).map_err(|e| format!("hex decode failed: {e}"))?);
    if bytes.len() != 32 {
        return Err(format!("expected 32 bytes, got {}", bytes.len()));
    }
    let mut arr = [0u8; 32];
    arr.copy_from_slice(&bytes);
    Ok(arr)
}

/// Load existing `phdupes.toml` or initialize a new one with a random master key.
pub fn load_or_init_config() -> Result<LoadedConfig, ConfigError> {
    let config_dir = dirs::config_dir().ok_or(ConfigError::NoConfigDir)?;
    fs::create_dir_all(&config_dir)?;
    let config_path = config_dir.join(CONFIG_FILE_NAME);

    let mut cfg = if config_path.exists() {
        let content = Zeroizing::new(fs::read_to_string(&config_path)?);
        eprintln!("[DEBUG-DB] Loading config from {:?}", config_path);

        let mut cfg: Config = toml::from_str(&content)
            .map_err(|source| ConfigError::TomlParse { path: config_path.clone(), source })?;

        // Clamp dominant_colors to 1..=25 range
        let original_colors = cfg.gui.dominant_colors;
        let clamped_val = cfg.gui.dominant_colors.unwrap_or(5).clamp(1, 25);
        cfg.gui.dominant_colors = Some(clamped_val);
        let colors_clamped = original_colors != cfg.gui.dominant_colors;

        eprintln!(
            "[DEBUG-DB] Loaded gui config: width={:?}, height={:?}, panel_width={:?}, dominant_colors={:?}, saturation_bias={:?}, palette_sort={:?}, sdr_peak_nits={:?}",
            cfg.gui.width,
            cfg.gui.height,
            cfg.gui.panel_width,
            cfg.gui.dominant_colors,
            cfg.gui.saturation_bias,
            cfg.gui.palette_sort,
            cfg.gui.sdr_peak_nits
        );
        eprintln!("[DEBUG-DB] redb cache size: {} MiB", cfg.db_size_mb);
        eprintln!("[DEBUG-DB] Locations loaded: {}", cfg.locations.len());

        // Check for missing sections to write back defaults
        let mut raw_table: toml::Table = toml::from_str(&content)
            .map_err(|source| ConfigError::TomlParse { path: config_path.clone(), source })?;
        if let Some(toml::Value::String(mut mk)) = raw_table.remove("master_key") {
            mk.zeroize();
        }

        let missing_grouping = !raw_table.contains_key("grouping");
        let missing_gui = !raw_table.contains_key("gui");
        let missing_db_size = !raw_table.contains_key("db_size_mb");
        let missing_locations = !raw_table.contains_key("locations");
        let missing_map_providers = !raw_table.contains_key("map_providers");
        let missing_selected_provider = !raw_table.contains_key("selected_provider");

        if cfg.map_providers.is_empty() {
            cfg.map_providers = default_map_providers();
        }
        if cfg.selected_provider.is_none() {
            cfg.selected_provider = Some(choose_default_provider(&cfg.map_providers));
        }

        if missing_grouping
            || missing_gui
            || missing_db_size
            || missing_locations
            || missing_map_providers
            || missing_selected_provider
            || colors_clamped
        {
            eprintln!(
                "[DEBUG-DB] Writing back defaults/fixes (grouping={}, gui={}, db_size={}, locations={}, map_providers={}, selected_provider={}, colors_clamped={})",
                missing_grouping,
                missing_gui,
                missing_db_size,
                missing_locations,
                missing_map_providers,
                missing_selected_provider,
                colors_clamped
            );
            if let Err(err) = write_config(&config_path, &cfg) {
                eprintln!(
                    "[WARN-DB] Could not write back config defaults to {:?}: {}",
                    config_path, err
                );
            }
        }
        cfg
    } else {
        eprintln!("[DEBUG-DB] Config file does not exist, creating new one at {:?}", config_path);
        let mut random_bytes = Zeroizing::new([0u8; 32]);
        getrandom::fill(&mut *random_bytes)?;
        let master_key_hex = hex::encode(*random_bytes);
        let cfg = Config {
            master_key: master_key_hex,
            db_size_mb: DEFAULT_DB_SIZE_MB,
            grouping: GroupingConfig::default(),
            gui: GuiConfig::default(),
            rename: RenameConfig::default(),
            pdf: PdfConfig::default(),
            svg: SvgConfig::default(),
            locations: HashMap::new(),
            map_providers: default_map_providers(),
            selected_provider: Some("OpenStreetMap".to_string()),
            saved_searches: HashMap::new(),
        };

        write_config(&config_path, &cfg)?;
        println!("Generated new master key in {:?}", config_path);
        cfg
    };

    let master_key_bytes = Zeroizing::new(
        decode_master_key(&cfg.master_key)
            .map_err(|reason| ConfigError::InvalidMasterKey { path: config_path, reason })?,
    );
    cfg.master_key.zeroize();

    let raw_locations = mem::take(&mut cfg.locations);
    let locations: HashMap<String, Point<f64>> =
        raw_locations.into_iter().map(|(name, option)| (name, option.into())).collect();
    let map_providers = mem::take(&mut cfg.map_providers);
    let selected_provider =
        cfg.selected_provider.take().unwrap_or_else(|| choose_default_provider(&map_providers));
    let saved_searches = mem::take(&mut cfg.saved_searches);

    Ok(LoadedConfig {
        master_key_bytes,
        db_size_mb: cfg.db_size_mb,
        grouping: mem::take(&mut cfg.grouping),
        gui: mem::take(&mut cfg.gui),
        rename: mem::take(&mut cfg.rename),
        pdf: cfg.pdf,
        svg: cfg.svg,
        locations,
        map_providers,
        selected_provider,
        saved_searches,
    })
}

pub fn save_map_selection(provider_name: &str) -> Result<(), ConfigError> {
    let config_dir = dirs::config_dir().ok_or(ConfigError::NoConfigDir)?;
    let config_path = config_dir.join(CONFIG_FILE_NAME);

    if config_path.exists() {
        let content = Zeroizing::new(fs::read_to_string(&config_path)?);
        let mut cfg: Config = toml::from_str(&content)
            .map_err(|source| ConfigError::TomlParse { path: config_path.clone(), source })?;
        cfg.selected_provider = Some(provider_name.to_string());
        write_config(&config_path, &cfg)?;
    }
    Ok(())
}

pub fn save_gui_config(gui_config: &GuiConfig) -> Result<(), ConfigError> {
    let config_dir = dirs::config_dir().ok_or(ConfigError::NoConfigDir)?;
    let config_path = config_dir.join(CONFIG_FILE_NAME);

    if config_path.exists() {
        let content = Zeroizing::new(fs::read_to_string(&config_path)?);
        let mut cfg: Config = toml::from_str(&content)
            .map_err(|source| ConfigError::TomlParse { path: config_path.clone(), source })?;
        let mut clamped_gui = gui_config.clone();
        clamped_gui.dominant_colors = Some(clamped_gui.dominant_colors.unwrap_or(5).clamp(1, 25));
        cfg.gui = clamped_gui;
        write_config(&config_path, &cfg)?;
    } else {
        eprintln!("[DEBUG-DB] Config file does not exist at {:?}", config_path);
    }
    Ok(())
}

fn save_grouping_config_at(
    config_path: &Path,
    grouping_config: &GroupingConfig,
) -> Result<(), ConfigError> {
    if config_path.exists() {
        let content = Zeroizing::new(fs::read_to_string(config_path)?);
        let mut cfg: Config = toml::from_str(&content)
            .map_err(|source| ConfigError::TomlParse { path: config_path.to_path_buf(), source })?;
        cfg.grouping = grouping_config.clone();
        write_config(config_path, &cfg)?;
    } else {
        eprintln!("[DEBUG-DB] Config file does not exist at {:?}", config_path);
    }
    Ok(())
}

pub fn save_grouping_config(grouping_config: &GroupingConfig) -> Result<(), ConfigError> {
    let config_dir = dirs::config_dir().ok_or(ConfigError::NoConfigDir)?;
    let config_path = config_dir.join(CONFIG_FILE_NAME);
    save_grouping_config_at(&config_path, grouping_config)
}

fn save_saved_searches_at(
    config_path: &Path,
    saved_searches: &HashMap<String, SavedSearch>,
) -> Result<(), ConfigError> {
    if config_path.exists() {
        let content = Zeroizing::new(fs::read_to_string(config_path)?);
        let mut cfg: Config = toml::from_str(&content)
            .map_err(|source| ConfigError::TomlParse { path: config_path.to_path_buf(), source })?;
        cfg.saved_searches.clone_from(saved_searches);
        write_config(config_path, &cfg)?;
    } else {
        eprintln!("[DEBUG-DB] Config file does not exist at {:?}", config_path);
    }
    Ok(())
}

pub fn save_saved_searches(
    saved_searches: &HashMap<String, SavedSearch>,
) -> Result<(), ConfigError> {
    let config_dir = dirs::config_dir().ok_or(ConfigError::NoConfigDir)?;
    let config_path = config_dir.join(CONFIG_FILE_NAME);
    save_saved_searches_at(&config_path, saved_searches)
}

fn save_rename_config_at(
    config_path: &Path,
    rename_config: &RenameConfig,
) -> Result<(), ConfigError> {
    if config_path.exists() {
        let content = Zeroizing::new(fs::read_to_string(config_path)?);
        let mut cfg: Config = toml::from_str(&content)
            .map_err(|source| ConfigError::TomlParse { path: config_path.to_path_buf(), source })?;
        cfg.rename = RenameConfig { prefixes: rename_config.normalized_prefixes() };
        write_config(config_path, &cfg)?;
    } else {
        eprintln!("[DEBUG-DB] Config file does not exist at {:?}", config_path);
    }
    Ok(())
}

pub fn save_rename_config(rename_config: &RenameConfig) -> Result<(), ConfigError> {
    let config_dir = dirs::config_dir().ok_or(ConfigError::NoConfigDir)?;
    let config_path = config_dir.join(CONFIG_FILE_NAME);
    save_rename_config_at(&config_path, rename_config)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_master_key_accepts_valid_and_0x_prefix() {
        let raw = [0xABu8; 32];
        let hex_str = hex::encode(raw);
        assert_eq!(decode_master_key(&hex_str).unwrap(), raw);
        assert_eq!(decode_master_key(&format!("  0x{hex_str}  ")).unwrap(), raw);
        assert_eq!(decode_master_key(&format!("0X{hex_str}")).unwrap(), raw);
    }

    #[test]
    fn decode_master_key_rejects_invalid_lengths_and_hex() {
        assert!(decode_master_key("deadbeef").is_err());
        assert!(decode_master_key("zzzz").is_err());
        assert!(decode_master_key("").is_err());
    }

    #[test]
    fn write_config_handles_relative_filename_without_parent() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("phdupes.toml");
        let cfg = Config {
            master_key: "00".repeat(32),
            db_size_mb: DEFAULT_DB_SIZE_MB,
            grouping: GroupingConfig::default(),
            gui: GuiConfig::default(),
            rename: RenameConfig::default(),
            pdf: PdfConfig::default(),
            svg: SvgConfig::default(),
            locations: HashMap::new(),
            map_providers: default_map_providers(),
            selected_provider: Some("OpenStreetMap".to_string()),
            saved_searches: HashMap::new(),
        };
        write_config(&path, &cfg).unwrap();
        assert!(path.exists());
    }

    #[test]
    fn group_sort_order_roundtrip_and_aliases() -> Result<(), Box<dyn std::error::Error>> {
        for &order in GroupSortOrder::ALL {
            let parsed: GroupSortOrder = order.as_str().parse()?;
            assert_eq!(parsed, order);
            assert_eq!(order.to_string(), order.as_str());
        }
        assert_eq!("default".parse::<GroupSortOrder>()?, GroupSortOrder::Distance);
        assert_eq!("RESOLUTION-DESC".parse::<GroupSortOrder>()?, GroupSortOrder::ResolutionDesc);
        assert!("bogus".parse::<GroupSortOrder>().is_err());

        // Cycling visits every variant and wraps back to Distance.
        let mut cur = GroupSortOrder::Distance;
        for _ in 0..GroupSortOrder::ALL.len() {
            cur = cur.next();
        }
        assert_eq!(cur, GroupSortOrder::Distance);
        Ok(())
    }

    #[test]
    fn grouping_config_toml_defaults_and_save_roundtrip() -> Result<(), Box<dyn std::error::Error>>
    {
        let legacy = r#"
ignore_same_stem = false
extensions = ["png", "jpg"]
"#;
        let parsed: GroupingConfig = toml::from_str(legacy)?;
        assert!(!parsed.ignore_same_stem);
        assert_eq!(parsed.group_sort, GroupSortOrder::Distance);
        assert!(parsed.identical_first);
        assert!(parsed.file_sort.is_none());

        // Saving updated grouping config preserves master_key and persists sort settings.
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("phdupes.toml");
        let initial = Config {
            master_key: "ab".repeat(32),
            db_size_mb: DEFAULT_DB_SIZE_MB,
            grouping: GroupingConfig::default(),
            gui: GuiConfig::default(),
            rename: RenameConfig::default(),
            pdf: PdfConfig::default(),
            svg: SvgConfig::default(),
            locations: HashMap::new(),
            map_providers: default_map_providers(),
            selected_provider: Some("OpenStreetMap".to_string()),
            saved_searches: HashMap::new(),
        };
        write_config(&path, &initial)?;

        let updated = GroupingConfig {
            group_sort: GroupSortOrder::ResolutionDesc,
            identical_first: false,
            file_sort: Some("resolution-desc".to_string()),
            ..GroupingConfig::default()
        };
        save_grouping_config_at(&path, &updated)?;

        let reloaded_raw = fs::read_to_string(&path)?;
        let reloaded: Config = toml::from_str(&reloaded_raw)?;
        assert_eq!(reloaded.master_key, "ab".repeat(32));
        assert_eq!(reloaded.grouping.group_sort, GroupSortOrder::ResolutionDesc);
        assert!(!reloaded.grouping.identical_first);
        assert_eq!(reloaded.grouping.file_sort.as_deref(), Some("resolution-desc"));
        Ok(())
    }

    #[test]
    fn saved_searches_toml_roundtrip() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("phdupes.toml");
        let cfg = Config {
            master_key: "cd".repeat(32),
            db_size_mb: DEFAULT_DB_SIZE_MB,
            grouping: GroupingConfig::default(),
            gui: GuiConfig::default(),
            rename: RenameConfig::default(),
            pdf: PdfConfig::default(),
            svg: SvgConfig::default(),
            locations: HashMap::new(),
            map_providers: default_map_providers(),
            selected_provider: Some("OpenStreetMap".to_string()),
            saved_searches: HashMap::new(),
        };
        write_config(&path, &cfg)?;

        let mut searches = HashMap::new();
        searches.insert(
            "Best Golden Hour".to_string(),
            SavedSearch {
                filename: "DSC_".to_string(),
                exif: "SunAltitude:-3-3".to_string(),
                or_mode: false,
                min_rating: 4,
                filter_in_place: true,
            },
        );
        save_saved_searches_at(&path, &searches)?;

        let reloaded: Config = toml::from_str(&fs::read_to_string(&path)?)?;
        assert_eq!(reloaded.master_key, "cd".repeat(32));
        assert_eq!(
            reloaded.saved_searches.get("Best Golden Hour"),
            searches.get("Best Golden Hour")
        );
        Ok(())
    }

    #[test]
    fn sample_phdupes_toml_parses_and_validates() -> Result<(), Box<dyn std::error::Error>> {
        let sample = include_str!("../phdupes.toml");
        let cfg = parse_and_validate_config_str(Path::new("phdupes.toml"), sample)?;
        assert_eq!(cfg.db_size_mb, DEFAULT_DB_SIZE_MB);
        assert_eq!(cfg.grouping.group_sort, GroupSortOrder::Distance);
        if let Some(ref file_sort) = cfg.grouping.file_sort {
            assert!(
                VALID_FILE_SORTS.contains(&file_sort.as_str()),
                "invalid file_sort in phdupes.toml: {file_sort}"
            );
        }
        assert!(cfg.locations.contains_key("home"));
        assert!(cfg.locations.contains_key("studio"));
        assert!(cfg.map_providers.contains_key("OpenStreetMap"));
        assert!(cfg.saved_searches.contains_key("Golden Hour 4+"));
        assert!(!cfg.rename.prefixes.is_empty());
        assert_eq!(cfg.pdf, PdfConfig::default());
        assert_eq!(cfg.svg, SvgConfig::default());
        Ok(())
    }

    #[test]
    fn svg_config_defaults_clamping_and_validation() -> Result<(), Box<dyn std::error::Error>> {
        let minimal = format!("master_key = \"{}\"\n", "11".repeat(32));
        let parsed = parse_and_validate_config_str(Path::new("phdupes.toml"), &minimal)?;
        assert_eq!(parsed.svg, SvgConfig::default());
        assert!((parsed.svg.effective_scale() - 1.0).abs() < 1e-6);
        assert_eq!(parsed.svg.effective_min_side(), DEFAULT_SVG_MIN_RENDER_SIDE);
        assert_eq!(parsed.svg.effective_max_side(), DEFAULT_SVG_MAX_RENDER_SIDE);

        let custom = format!(
            "master_key = \"{}\"\n[svg]\nrender_scale = 2.5\nmin_render_side = 0\nmax_render_side = 4096\n",
            "22".repeat(32)
        );
        let parsed = parse_and_validate_config_str(Path::new("phdupes.toml"), &custom)?;
        assert_eq!(parsed.svg.render_scale, 2.5);
        assert_eq!(parsed.svg.min_render_side, 0);
        assert_eq!(parsed.svg.max_render_side, 4096);
        assert!((parsed.svg.effective_scale() - 2.5).abs() < 1e-6);
        assert_eq!(parsed.svg.effective_min_side(), 0);
        assert_eq!(parsed.svg.effective_max_side(), 4096);

        // Out-of-range and non-finite values clamp safely, and min cannot exceed max.
        assert!(
            (SvgConfig { render_scale: 0.01, ..SvgConfig::default() }.effective_scale()
                - f64::from(MIN_SVG_RENDER_SCALE))
            .abs()
                < 1e-6
        );
        assert!(
            (SvgConfig { render_scale: 100.0, ..SvgConfig::default() }.effective_scale()
                - f64::from(MAX_SVG_RENDER_SCALE))
            .abs()
                < 1e-6
        );
        assert!(
            (SvgConfig { render_scale: f32::NAN, ..SvgConfig::default() }.effective_scale()
                - f64::from(DEFAULT_SVG_RENDER_SCALE))
            .abs()
                < 1e-6
        );
        let inverted = SvgConfig { render_scale: 1.0, min_render_side: 2048, max_render_side: 256 };
        assert_eq!(inverted.effective_max_side(), 256);
        assert_eq!(inverted.effective_min_side(), 256);
        assert_eq!(
            SvgConfig { max_render_side: 1, ..SvgConfig::default() }.effective_max_side(),
            MIN_SVG_MAX_RENDER_SIDE
        );
        assert_eq!(
            SvgConfig { max_render_side: 99_999, ..SvgConfig::default() }.effective_max_side(),
            MAX_SVG_MAX_RENDER_SIDE
        );

        let bad = format!("master_key = \"{}\"\n[svg]\nbogus = 123\n", "33".repeat(32));
        assert!(parse_and_validate_config_str(Path::new("phdupes.toml"), &bad).is_err());
        Ok(())
    }

    #[test]
    fn pdf_config_defaults_clamping_and_validation() -> Result<(), Box<dyn std::error::Error>> {
        let minimal = format!("master_key = \"{}\"\n", "11".repeat(32));
        let parsed = parse_and_validate_config_str(Path::new("phdupes.toml"), &minimal)?;
        assert_eq!(parsed.pdf, PdfConfig::default());
        assert!((parsed.pdf.effective_scale() - 2.0).abs() < 1e-6);

        let custom = format!(
            "master_key = \"{}\"\n[pdf]\nrender_dpi = 216.0\nnative_image_resolution = false\npage_cache_mb = 512\n",
            "22".repeat(32)
        );
        let parsed = parse_and_validate_config_str(Path::new("phdupes.toml"), &custom)?;
        assert_eq!(parsed.pdf.render_dpi, 216.0);
        assert!(!parsed.pdf.native_image_resolution);
        assert_eq!(parsed.pdf.page_cache_mb, 512);
        assert!((parsed.pdf.effective_scale() - 3.0).abs() < 1e-6);

        // Out-of-range and non-finite values clamp safely.
        assert_eq!(
            PdfConfig { render_dpi: 1.0, ..PdfConfig::default() }.effective_dpi(),
            MIN_PDF_RENDER_DPI
        );
        assert_eq!(
            PdfConfig { render_dpi: 5000.0, ..PdfConfig::default() }.effective_dpi(),
            MAX_PDF_RENDER_DPI
        );
        assert_eq!(
            PdfConfig { render_dpi: f32::NAN, ..PdfConfig::default() }.effective_dpi(),
            DEFAULT_PDF_RENDER_DPI
        );

        let bad = format!("master_key = \"{}\"\n[pdf]\nbogus = 123\n", "33".repeat(32));
        assert!(parse_and_validate_config_str(Path::new("phdupes.toml"), &bad).is_err());
        Ok(())
    }

    #[test]
    fn rename_prefixes_normalize_nfc_dedupe_and_roundtrip() -> Result<(), Box<dyn std::error::Error>>
    {
        // NFD "cafe\u{0301}" normalizes to NFC "caf\u{00e9}" and deduplicates against it.
        assert_eq!(normalize_rename_prefix("  cafe\u{0301}  ").unwrap(), "caf\u{00e9}");
        assert!(normalize_rename_prefix("   ").is_err());
        assert!(normalize_rename_prefix("bad/prefix").is_err());
        assert!(normalize_rename_prefix("bad\\prefix").is_err());
        assert!(normalize_rename_prefix("bad\0prefix").is_err());

        let rename = RenameConfig {
            prefixes: vec![
                "  cafe\u{0301} ".to_string(),
                "{date}_portrait".to_string(),
                "caf\u{00e9}".to_string(),
                "   ".to_string(),
                "bad/path".to_string(),
                "landscape".to_string(),
                "macro".to_string(),
                "street".to_string(),
                "wildlife".to_string(),
                "family".to_string(),
            ],
        };
        let normalized = rename.normalized_prefixes();
        assert_eq!(
            normalized,
            vec![
                "caf\u{00e9}",
                "{date}_portrait",
                "landscape",
                "macro",
                "street",
                "wildlife",
                "family",
            ]
        );

        let dir = tempfile::tempdir()?;
        let path = dir.path().join("phdupes.toml");
        let cfg = Config {
            master_key: "ef".repeat(32),
            db_size_mb: DEFAULT_DB_SIZE_MB,
            grouping: GroupingConfig::default(),
            gui: GuiConfig::default(),
            rename: RenameConfig::default(),
            pdf: PdfConfig::default(),
            svg: SvgConfig::default(),
            locations: HashMap::new(),
            map_providers: default_map_providers(),
            selected_provider: Some("OpenStreetMap".to_string()),
            saved_searches: HashMap::new(),
        };
        write_config(&path, &cfg)?;
        save_rename_config_at(&path, &rename)?;

        let reloaded: Config = toml::from_str(&fs::read_to_string(&path)?)?;
        assert_eq!(reloaded.master_key, "ef".repeat(32));
        assert_eq!(reloaded.rename.prefixes, normalized);
        Ok(())
    }

    #[test]
    fn config_rejects_unknown_fields() {
        let invalid = r#"
master_key = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
bogus_key = true
"#;
        assert!(parse_and_validate_config_str(Path::new("phdupes.toml"), invalid).is_err());
    }

    #[test]
    fn schema_json_matches_generated_output() -> Result<(), Box<dyn std::error::Error>> {
        let committed = include_str!("../schema/config.schema.json");
        let generated = generate_config_schema_json()?;
        assert_eq!(
            committed, generated,
            "schema/config.schema.json is out of date; run `cargo run --bin gen_schema` to regenerate it"
        );
        Ok(())
    }
}

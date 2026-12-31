# phdupes

Fast Rust duplicate image detector, EXIF/geospatial metadata indexer, and GPU-accelerated image viewer (`rupphash`).

- Scales to large libraries: ~2.5 GiB RAM for 1,000,000 images; 500,000 images group in ~15–20 s on a modern CPU once cached.
- Hard-linked files store PDQ features only once in memory.
- Supports GUI (`egui`/`wgpu`) and TUI (`ratatui`) interfaces. See `KEYS.txt` (generated from `src/keybindings.rs`) for GUI and TUI shortcuts, or press `Ctrl+K` / `F1` / `?` in the app.

## Modes & Usage

- **Duplicate detection** (default, `--use-gui`, `--use-tui`):
  - Perceptual similarity via PDQ hash (`--similarity <N>`), pixel-identical comparison across formats (`--pixel-hash`, 16-bit normalized pixels, e.g., PNG vs. JPEG), and bit-identical comparison via BLAKE3.
  - Persistent ignore list (`Q` / `Shift+Q`, `--show-ignored`, `--import-ignored`, `--unignore`).
  - **ROI sharpness / focus scoring (`F4`)**: duplicate-group Laplacian variance scoring with a selectable ROI, local NCC template-match auto-tracking (`±15%` shift on downsampled luma), manual per-frame drag override on sibling images, relative `0–100` score + `★` sharpest badge in the sidebar and thumbnail grid, ROI high-frequency noise & À Trous oversharpening halo warnings (`!` amber badge + HUD breakdown compared against the group's lower median), and `Shift+drag` to pan zoomed views (`1:1`, `2x`, etc.) while `F4` is active.
  - **A/B pair comparison (`Compare [A/B]`)**: background pair-diff analysis that aligns duplicates across all 8 PDQ dihedral orientations plus coarse NCC translation (`±20%` shift), classifies `8×8` tile Continuous Tanimoto differences (`UniformRecompression`, `LocalizedEdit`, `GlobalChange`, or `Misaligned`), compares OKLab luminance/chroma/exposure descriptors, and reports standard EXIF/TIFF tag Jaccard overlap in the HUD.
- **Image viewer (`--view`, `--view-flatten`)**:
  - `--view`: browse a directory without similarity checking, with folder navigation (`C`, `.`) and live filesystem watching.
  - `--view-flatten`: recursively scan subdirectories into a single flat view.
  - Sorting (`--sort`: `name`, `name-natural`, `date`, `size`, `exif-date`, `location`, `random`), `--shuffle`, `--slideshow <SECONDS>` with GPU transitions (`--slideshow-effect`), `--3dlut <FILE...>` (`.cube`), `--raw-thumbnails`, `--stack-raw`, `--move-marked <DIR>`, and `--use-trash`.
- **Interactive GUI workflow features**:
  - **Command palette & shortcut help**: `Ctrl+K` opens the fuzzy Command Palette (mode-aware filtering and direct execution) and `F1` / `?` opens the searchable keyboard shortcut overlay; `src/keybindings.rs` is the single source of truth shared by GUI, TUI (`?` / `F1`), and `KEYS.txt`.
  - **Virtualized right-panel Thumbnail Grid (`9`)**: fills the central panel with lazy LRU-cached thumbnails, adjustable tile size, duplicate-group scope toggle, mark/tag/move/rating/sharpness badges, double-click or `Enter` to open full view, middle-click to toggle Mark, and **Shift+hover full-resolution fit-to-panel preview** (shows the cached thumbnail immediately while the viewer loader decodes full resolution).
  - **`Alt+[1-5]` mode bar (top of left panel)**: click or press `` Alt+` `` to cycle between **Rename** (session category tags + `R`/`Shift+R` batch rename & `Ctrl+A` bulk tag), **Move** (5 editable preset destination buckets from `[gui] move_dirs` with preview/confirm via `M` or `Ctrl+Shift+M`), and **Rate** (persistent 1–5 star ratings stored encrypted in `redb` keyed by BLAKE3 `content_hash`, displayed after the timestamp on each file's metadata line).
  - **Daily-driver context menu & unified Undo**: right-click menu includes **Copy image** (8/10/16-bit buffers), **Reveal in file manager**, and **Open with external app** (`[gui] external_editor`, replacing `{path}` or appending the path); `Ctrl+Z` undoes whichever undoable batch rename or move (single, stack, or Move buckets) happened most recently.
  - **Smart Search filter-in-place & saved presets**: `Ctrl+F` supports filtering the file list in-place (`Esc` restores the full list), minimum star rating filtering (`1★+`–`5★+`), derived `PdqQuality` queries (persisted automatically during on-demand PDQ hashing), and reusable `[saved_searches]` presets persisted in `phdupes.toml`.
  - **Image forensics (`6`)**: noise anomaly detection with MAD-scaled z-score floors (`2.5σ`) and Sobel edge-overlap diagnostics (`Max z` and `Edge overlap` in the HUD to distinguish real interior splices from sharp edges), wavelet multi-scale, residual spectrum, illumination-invariant clone-patch detection, and a multi-detector **Consensus** mode combining all four detectors via a shared single-pass À Trous wavelet transform with pairwise Tanimoto/Dice agreement and color-coded corroboration overlays.

```bash
# Find visually similar images in the GUI
phdupes --use-gui /path/to/photos

# Browse a single directory or a whole tree recursively
phdupes --view /path/to/photos
phdupes --view-flatten --sort exif-date-desc /path/to/photos

# Slideshow with GPU transitions and 3D LUTs
phdupes --view-flatten --shuffle --slideshow 5 --3dlut film.cube /path/to/photos
```

## Technology Highlights

- **Perceptual & exact hashing**: Native Rust PDQ hash with 8-way dihedral symmetry (rotations/flips) and Multi-Index Hashing (`MIHIndex`) for fast Hamming-distance clustering, alongside 16-bit pixel hashing and whole-file BLAKE3.
- **Broad image, HDR & RAW support**: Standard formats, animated GIF/WebP, HEIC/HEIF/AVIF (`libheif-rs`), JPEG XL (`jxl-oxide`), JPEG 2000 & PDF (`hayro`), SVG/SVGZ (`resvg`), OpenEXR/HDR/QOI, and camera RAW (`rsraw`/LibRaw: NEF, DNG, CR2, CR3, ARW, ORF, RW2, RAF, etc.).
- **Color-managed GPU pipeline (`egui` + `wgpu`)**: 10-bit/16-bit deep-color textures (`Rgb10a2` / `Rgba16`), `cICP`/ICC detection with ITU-R BT.2390 HDR-to-SDR tone mapping (PQ/HLG, BT.2020/Display-P3 to BT.709), GPU-applied 3D `.cube` LUTs, `wgpu` slideshow transitions, Oklab histogram & k-means palette overlay, and configurable background preloading.
- **Encrypted metadata cache & user state**: Split native Rust `redb` storage (mode `0o600` on Unix) encrypted with per-table BLAKE3-derived XChaCha20Poly1305 subkeys, table+key AAD, and startup `master_key` verification (`phdupes.toml`): `<cache_dir>/phdupes_redb_v2` stores recomputable hashes, coefficients, and merged `ImageFeatures` (preserving EXIF/derived tags alongside `PdqQuality`, prunable via `--prune`), while `<config_dir>/phdupes_state.redb` stores permanent user state alongside `phdupes.toml` for backup tools (ignored entries, keyed-BLAKE3 `ignored_pdqmap_db`, and 1–5 star ratings keyed by BLAKE3 `content_hash`, never touched by `--prune`).
- **Forensics & pair-diff similarity metrics**: Shared `rupphash::similarity` metrics (Continuous Tanimoto, Weighted Jaccard, Dice, Binary Tanimoto) and OKLab `ColorDescriptor` power multi-detector forensics Consensus fusion, edge-overlap diagnostics, dihedral/NCC-aligned A/B pair diffing, and EXIF metadata Jaccard comparison.
- **EXIF & geospatial search**: Indexed full-text, range, and regex queries over EXIF tags and derived fields — country/subdivision (`country-boundaries`), timezone (`tzf-rs`), distance/bearing from saved locations, and solar altitude/azimuth (`solar-positioning`) — paired with an interactive GPS map (`walkers`) and path optimization (Z-order / nearest-neighbor + 2-opt).
- **Live filesystem integration**: Directory watching (`notify`) in `--view` mode, `FileId`-based selection and cache preservation across external renames, automatic retry when unreadable files become readable, and capability-confined (`cap-std`) TOCTOU-safe moves.

## Configuration (`phdupes.toml`)

See [phdupes.toml](phdupes.toml) for a complete, commented configuration template covering every option, default, valid range, and CLI override.

Editor validation, hover documentation, and completions are backed by the generated Draft-07 JSON Schema in [schema/config.schema.json](schema/config.schema.json) and pre-configured for both **Taplo** ([.taplo.toml](.taplo.toml) — Neovim/VS Code) and **Tombi** ([tombi.toml](tombi.toml) — Zed). After changing config types in `src/configs.rs`, regenerate the schema and verify:

```bash
cargo run --bin gen_schema
taplo check phdupes.toml tombi.toml
```

Quick snippet:

```toml
[gui]
# Optional external viewer/editor for the right-click context menu.
# Replaces {path} with the file path, or appends it when omitted.
external_editor = "darktable {path}"

# Predefined destination directories for Alt+[1-5] Move mode (up to 5 slots).
move_dirs = ["/photos/selects", "/photos/edit", "/photos/archive", "", ""]

[rename]
# Reusable category prefix presets offered in the Batch Rename dialog (unlimited).
prefixes = ["{date}_portrait", "landscape", "macro"]

[saved_searches."Golden Hour 4+"]
filename = ""
exif = "SunAltitude:-3-3"
or_mode = false
min_rating = 4
filter_in_place = true
```

## Regenerating `KEYS.txt`

`KEYS.txt` is generated from `src/keybindings.rs` and checked by `keybindings::tests::keys_txt_matches_registry`. After changing keybindings, update it atomically:

```bash
tmp=$(mktemp -p .) && cargo run --bin phdupes -- --show-keys > "$tmp" && mv -f "$tmp" KEYS.txt
```

## GPS Map

Configure raster tile providers in `phdupes.toml`:

```toml
[map_providers]
tileserver = "http://127.0.0.1:17766/styles/basic-preview/{z}/{x}/{y}@2x.png"
maptiler = "https://api.maptiler.com/maps/topo-v4/{z}/{x}/{y}@2x.png?key=GETYOUROWN"
```

### Offline tiles with MBTiles (`tileserver-gl`)

If you have `/mydata/tiles/finland.mbtiles` generated with Planetiler (`java -Dhttps.proxyHost=127.0.0.1 -Dhttps.proxyPort=3128 -Xmx4g -jar planetiler.jar --download --area=finland --output=finland.mbtiles`):

```bash
podman run --rm -it --log-driver k8s-file -p 17766:17766 -v "/mydata/tiles:/data:z" \
  maptiler/tileserver-gl -b 0.0.0.0 -p 17766 --file /data/finland.mbtiles
```

Open `http://127.0.0.1:17766/` to view supported styles.

### Offline tiles with PMTiles

Install `go-pmtiles` (`https://github.com/protomaps/go-pmtiles`) and extract a world overview (~7 GiB at `maxzoom=11`; each extra zoom level roughly doubles size):

```bash
go-pmtiles extract "https://build.protomaps.com/$(date --utc "+%Y%m%d" -d yesterday).pmtiles" \
  world_z11.pmtiles --maxzoom=11
```

Another daily-updated source is `https://data.source.coop/protomaps/openstreetmap/v4.pmtiles`.

Fetch basemap fonts/sprites for `tileserver-gl` raster rendering:

```bash
cd /data
rm -rf fonts sprites tmp && mkdir tmp && cd tmp && \
  rget https://github.com/protomaps/basemaps-assets/archive/refs/heads/main.tar.gz && \
  tar xf basemaps-assets-main.tar.gz && \
  mv basemaps-assets-main/{fonts,sprites} .. && \
  cd .. && rm -rf tmp
```

Serve with the provided example `style_z11.json` and `config_z11.json`:

```bash
podman run --rm -it --log-driver k8s-file -p 17766:17766 -v "/mydata/tiles:/data:z" \
  maptiler/tileserver-gl -b 0.0.0.0 --verbose -p 17766 --config /data/config_z11.json
```

```toml
[map_providers]
tileserver = "http://127.0.0.1:17766/styles/map/{z}/{x}/{y}@2x.png"
```

## Fonts

Download the latest Sarasa Gothic TTC:

```bash
curl -s 'https://api.github.com/repos/be5invis/Sarasa-Gothic/releases/latest' | \
  jq -r '.assets[] | .browser_download_url' | \
  pcre2grep '/Sarasa-TTC-Unhinted-.*7z$' | \
  xargs -n 1 curl -L -O --fail --silent --show-error --
7z e Sarasa-TTC-Unhinted-*.7z
fc-query --format='%{index}: %{family} %{style}\n' Sarasa-Regular.ttc | pcre2grep 'Sarasa (Term|UI) SC'
```

Configure in `phdupes.toml`:

```toml
[gui]
font_monospace = "/usr/share/fonts/misc/Sarasa/Sarasa-Regular.ttc"
font_ui = "/usr/share/fonts/misc/Sarasa/Sarasa-Regular.ttc"
```

Or embed `assets/fonts/Sarasa-Regular.ttc` directly into the binary:

```bash
cargo build --release --features embed-fonts
```

## Building

### Optimizations

Add to `.cargo/config.toml`:

```toml
[build]
rustflags = ["-C", "target-cpu=native"]
```

### Windows

- **GNU toolchain (MinGW)**:
  1. Install [MSYS2](https://www.msys2.org/) and open the **MSYS2 UCRT64** terminal (`Shift+Insert` pastes).
  2. Run `pacman -S mingw-w64-x86_64-toolchain` (~900 MiB) and verify `dlltool.exe` exists under `/c/msys64/mingw64/bin/`.
  3. Add `C:\msys64\mingw64\bin` to `PATH`.
  4. Build:
     ```bash
     rustup target add x86_64-pc-windows-gnu
     cargo build --target x86_64-pc-windows-gnu
     ```
- **MSVC toolchain**: uses Visual Studio's `link.exe` (needs the [Microsoft Visual C++ Redistributable](https://learn.microsoft.com/en-us/cpp/windows/latest-supported-vc-redist)).
- **Linking**:
  - Use `--features staticbuild` to statically link `heif`/`aom`/`dav1d` (see `.github/workflows/build-windows.yml` for a full static build).
  - For dynamic builds, copy generated DLLs next to the executable:
    ```powershell
    Get-ChildItem -Path .\target\release\build -Filter *.dll -Recurse | Copy-Item -Destination .\target\release -Force
    ```

### Git LFS (placeholder)

Not currently enabled; if LFS assets are added in the future:

```bash
GIT_LFS_SKIP_SMUDGE=1 git clone https://github.com/Safari77/rupphash.git
git lfs pull --include="assets/fonts"
```

## Screenshots

### View mode
![Screenshot view](phdupes-view.webp)

*Connect GPS locations*
![Screenshot connect the dots](phdupes-connect-lines-1024.webp)

### Duplicate finding mode
![Screenshot dupe1](phdupes-dupe1.webp)
![Screenshot dupe2](phdupes-dupe2.webp)

### GPU Inspection overlay / Zebras and LUT
![Zebras - key L](zebras-and-lut.webp)

### Wavelet Shadow Contrast
![Wavelet Shadow Contrast - key 8](Wavelet_Shadow_Contrast.webp)

### Pixel Inspector / Eyedropper
![Eyedropper - key 5](color-picker.webp)

### Forensics
![Clone detection](forensics.clone.webp)

### Duplicate-group ROI sharpness scoring with NCC tracking
![Sharpness](sharpness.png)

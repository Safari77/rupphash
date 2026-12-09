# phdupes

Fast Rust duplicate image detector, EXIF/geospatial metadata indexer, and GPU-accelerated image viewer (`rupphash`).

- Scales to large libraries: ~2.5 GiB RAM for 1,000,000 images; 500,000 images group in ~15–20 s on a modern CPU once cached.
- Hard-linked files store PDQ features only once in memory.
- Supports GUI (`egui`/`wgpu`) and TUI (`ratatui`) interfaces. See `KEYS.txt` for GUI shortcuts.

## Modes & Usage

- **Duplicate detection** (default, `--use-gui`, `--use-tui`):
  - Perceptual similarity via PDQ hash (`--similarity <N>`), pixel-identical comparison across formats (`--pixel-hash`, 16-bit normalized pixels, e.g., PNG vs. JPEG), and bit-identical comparison via BLAKE3.
  - Persistent ignore list (`Q` / `Shift+Q`, `--show-ignored`, `--import-ignored`, `--unignore`).
- **Image viewer (`--view`, `--view-flatten`)**:
  - `--view`: browse a directory without similarity checking, with folder navigation (`C`, `.`) and live filesystem watching.
  - `--view-flatten`: recursively scan subdirectories into a single flat view.
  - Sorting (`--sort`: `name`, `name-natural`, `date`, `size`, `exif-date`, `location`, `random`), `--shuffle`, `--slideshow <SECONDS>` with GPU transitions (`--slideshow-effect`), `--3dlut <FILE...>` (`.cube`), `--raw-thumbnails`, `--move-marked <DIR>`, and `--use-trash`.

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
- **Broad image, HDR & RAW support**: Standard formats, animated GIF/WebP, HEIC/HEIF/AVIF (`libheif-rs`), JPEG XL (`jxl-oxide`), JPEG 2000 & PDF (`hayro`), OpenEXR/HDR/QOI, and camera RAW (`rsraw`/LibRaw: NEF, DNG, CR2, CR3, ARW, ORF, RW2, RAF, etc.).
- **Color-managed GPU pipeline (`egui` + `wgpu`)**: 10-bit/16-bit deep-color textures (`Rgb10a2` / `Rgba16`), `cICP`/ICC detection with ITU-R BT.2390 HDR-to-SDR tone mapping (PQ/HLG, BT.2020/Display-P3 to BT.709), GPU-applied 3D `.cube` LUTs, `wgpu` slideshow transitions, Oklab histogram & k-means palette overlay, and configurable background preloading.
- **Encrypted metadata cache**: Embedded native Rust `redb` database encrypted with XChaCha20Poly1305 (`phdupes.conf`), backed by memory-bounded multithreaded scanning and enrichment.
- **EXIF & geospatial search**: Indexed full-text, range, and regex queries over EXIF tags and derived fields — country/subdivision (`country-boundaries`), timezone (`tzf-rs`), distance/bearing from saved locations, and solar altitude/azimuth (`solar-positioning`) — paired with an interactive GPS map (`walkers`) and path optimization (Z-order / nearest-neighbor + 2-opt).
- **Live filesystem integration**: Directory watching (`notify`) in `--view` mode, `FileId`-based selection and cache preservation across external renames, automatic retry when unreadable files become readable, and `dirfd`-based TOCTOU-safe moves.

## GPS Map

Configure raster tile providers in `phdupes.conf`:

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

Configure in `phdupes.conf`:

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

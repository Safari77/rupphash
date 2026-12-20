# AGENTS.md

## Repository Overview

`rupphash` (primary binary: `phdupes`) is a Rust 2024 duplicate image detector, metadata indexer, and image browser/viewer.

Key capabilities:
- **Duplicate & similarity detection**: Perceptual hashing via PDQ (`pdqhash`) with dihedral symmetry support and Multi-Index Hashing (`MIHIndex` in `hamminghash`), DCT pHash (`phash`), 16-bit raw pixel hashing (`--pixel-hash`), and whole-file BLAKE3 hashing.
- **Encrypted metadata cache**: Persistent `redb` database encrypted with XChaCha20Poly1305 (`src/db.rs`, configured via `phdupes.conf` in `src/configs.rs`).
- **Image, RAW & HDR support**: Standard formats, HEIC/AVIF (`libheif-rs`), JPEG XL (`jxl-oxide`), and camera RAW (`rsraw`), plus HDR-to-SDR/deep-color processing and 3D `.cube` LUTs (`src/hdr.rs`, `src/gui/image/`).
- **EXIF & derived geospatial search**: Full-text/range/regex search index (`src/search_index.rs`) over EXIF tags and derived attributes such as country/subdivision (`country-boundaries`), timezone (`tzf-rs`), and solar altitude/azimuth (`solar-positioning`, `src/position.rs`), with in-place filtering, star rating filters, and `[saved_searches]` presets.
- **Interfaces**: GPU-accelerated desktop GUI (`eframe`/`egui`/`egui-wgpu` + `walkers` GPS map + `wgpu` slideshow transitions + virtualized thumbnail grid + `Ctrl+K` palette) and terminal UI (`ratatui`/`crossterm`), sharing `src/keybindings.rs` as the single source of truth for shortcuts and `KEYS.txt`.

---

## CLI Modes & Key Options (`src/phdupes.rs`)

### Duplicate Detection & Hashing
- **Default CLI mode**: Recursively scans input paths, groups visually similar/duplicate images using PDQ (`--similarity <0..256>`, default `40`) and whole-file BLAKE3, filters ignored entries, and prints groups to stdout.
- `--use-gui`: Launches the `egui`/`wgpu` desktop GUI for interactive duplicate review (runs scanning with progress display).
- `--use-tui`: Launches the `ratatui` terminal UI instead of CLI output (or instead of GUI in view mode). Mutually exclusive with `--use-gui`, `--slideshow`, `--slideshow-effect`, and `--3dlut`.
- `--delete`: Interactive CLI prompt to delete duplicate files group-by-group.
- `--pixel-hash`: Also computes 16-bit normalized raw pixel hashes to detect pixel-identical images across different formats (e.g., PNG vs. JPEG).
- `--rehash`: Bypasses cached `redb` entries and forces recalculation of hashes and metadata for all scanned files.
- `--rehash-only`: Scans and populates/updates the hash cache, then exits without listing duplicates or launching a UI (combine with `--rehash` to force recomputation of already-cached files).

### Image Viewer Modes
View modes skip similarity checking and launch the GUI by default unless `--use-tui` is specified:
- `--view`: Browse images in the target path(s) without similarity checking, with folder navigation and live filesystem watching (`notify`).
- `--view-flatten`: Recursively scan subdirectories and flatten all discovered images into a single list.
- `--shuffle`: Randomize image order (implies `--view` and `--sort random`).
- `--slideshow <SECONDS>` / `--slideshow-effect <EFFECT,...>`: Automatic GUI slideshow with optional comma-separated `wgpu` transition effects (implies `--view --use-gui`).
- `--sort <ORDER>`: Ordering for view mode and duplicate groups (`name`, `name-desc`, `name-natural`, `name-natural-desc`, `date`, `date-desc`, `size`, `size-desc`, `random`, `exif-date`, `exif-date-desc`, `location`).

### File Operations & Viewer Options
- `--use-trash`: Move deleted files to the OS trash/recycle bin (`trash`) instead of permanently deleting them (GUI, TUI, and `--delete`).
- `--move-marked <DIR>`: Set the destination directory for moving marked files in GUI/TUI (validated to exist as a directory).
- `--raw-thumbnails`: Use embedded preview thumbnails from camera RAW files in GUI mode instead of full RAW demosaicing.
- `--stack-raw`: Stack camera RAW + companion (JPEG/HEIC/JXL) pairs into one entry in view mode (GUI).
- `--3dlut <FILE...>`: Load one or more `.cube` 3D LUT files for GPU color grading in GUI mode.
- `--relative-times`: Show file modification times as relative durations (e.g., `2h ago`) instead of absolute timestamps.

### Ignore List & Maintenance (Standalone Modes)
These flags do not require input paths and exit immediately after completing:
- `--show-ignored`: Print all ignored entries (keyed BLAKE3 hash, group UUID, PDQ hash, quality, timestamp).
- `--import-ignored <FILE>`: Import ignored entries from `--show-ignored` output (pass `-` to read from stdin).
- `--unignore <VALUE...>`: Remove entries from the ignore list by existing filename (matched via keyed BLAKE3), group UUID, or 64-char hex PDQ hash.
- `--prune <SECONDS>`: Remove stale file cache entries older than `SECONDS` and orphaned hash entries from the database.
- `--show-exif-tags` / `--show-build-info` / `--show-keys`: Print supported EXIF tag names for `phdupes.conf`, embedded Git/dependency/native-library version metadata, or the generated `KEYS.txt` shortcut reference from `src/keybindings.rs`.

---

## Build & Verification

- **NEVER pass `--release` to `cargo` commands** (including `cargo check`, `cargo clippy`, `cargo test`, and `cargo build`) unless explicitly instructed by the user.
- `[profile.release]` uses `lto = "fat"`, which takes ~5 minutes per build and wastes time/disk space on a separate target cache.
- Always use debug builds for verification:
  - Type-check: `cargo check --all-targets`
  - Lint: `cargo clippy --all-targets -- -D warnings`
  - Test: `cargo test`
  - TOML schema check: `taplo check phdupes.toml tombi.toml`
  - Check deny: `cargo deny check`

---

## Repository Structure

### Crate Targets (`Cargo.toml`)
- **Library (`rupphash`, `src/lib.rs`)**: Core reusable modules:
  - `configs.rs` — `phdupes.conf` / `phdupes.toml` TOML loading/saving (`grouping`, `gui`, `saved_searches`, `locations`, `map_providers`), master key handling, Draft-07 `JsonSchema` (`schemars`) generation, and schema/sample drift tests
  - `pdqhash.rs` — PDQ perceptual hash & dihedral hash generation
  - `hamminghash.rs` — `HammingHash` trait, `MIHIndex` multi-index hashing, `SparseBitSet`, and grouping
  - `image_features.rs` — Compact serialized `ImageFeatures` record
  - `exif_types.rs`, `exif_extract.rs` — EXIF tag definitions, extraction, and derived location/time helpers
  - `position.rs` — Geospatial distance/bearing and solar position calculations
  - `forensics.rs`, `image_dwt.rs`, `wavelet_shadow.rs` — Noise/clone/spectrum forensics, À Trous wavelet decomposition, and shadow contrast enhancement
- **Main binary (`phdupes`, `src/phdupes.rs`)**: CLI (`clap`), orchestration, and application modules:
  - `db.rs` — Encrypted `redb` cache, background DB writer, ignored-group persistence, and encrypted 1–5 star ratings (`phdupes_ratings`)
  - `scanner.rs` — Parallel directory traversal, image decoding, hashing, enrichment, and grouping
  - `search_index.rs` — In-memory inverted/numeric/range search index
  - `state.rs` — Shared navigation, marking, rename, transform state, and `InputIntent`
  - `fileops.rs` — `dirfd`-safe moves, `rename_noreplace`, hardlink key helpers, command-line splitting, reveal/external-open launchers
  - `hdr.rs` — CICP detection and HDR/SDR color conversions
  - `keybindings.rs` — Shared GUI/TUI `KEYBINDINGS` registry, fuzzy matcher, `KEYS.txt` renderer, and drift/collision tests
  - `raw_exif.rs` — RAW image EXIF/GPS/orientation extraction
  - `ui.rs` — `ratatui` TUI (`--use-tui`), dispatching shortcuts from `keybindings.rs` with `?`/`F1` help popup
  - `gui/` — `egui` GUI modules:
    - `mod.rs` — Module exports and window title
    - `alt_modes.rs` — Persistent left-panel `Alt+[1-5]` mode bar (`Rename` / `Move` / `Rate`), Move buckets dialog, and star rating formatter
    - `batch_rename.rs` — Category-tagged session batch rename, bulk tag dialog, zero-pad autofix, and rename undo
    - `compare.rs` — A/B pinning, GPU diff modes, blink comparator, and peek helpers
    - `dialogs.rs` — Input dispatch via `keybindings.rs`, modals, Advanced Search (filter-in-place, min rating, saved searches), and palette action execution
    - `fonts.rs` — UI/monospace font loading and embedded Sarasa font support
    - `forensics.rs` — Background forensics worker and overlay rendering
    - `gps_map.rs` — `walkers` GPS map panel, tile providers, path optimization, and sun indicators
    - `gpu_tools.rs` — Focus peaking, zebras/exposure, pixel inspector, `DecodedPixelBuffer::to_color_image`, and top-right HUD
    - `palette.rs` — `Ctrl+K` fuzzy Command Palette and `F1`/`?` keyboard shortcuts overlay
    - `shadow_enhance.rs` — Interactive Wavelet Shadow / HDR enhancement worker and HUD
    - `sharpness.rs` — Duplicate-group Laplacian variance sharpness scorer (`F4`) with NCC-tracked ROI and manual per-frame drag override
    - `similar.rs` — View-mode in-place Find Similar filter and banner
    - `slideshow.rs` — `wgpu` slideshow transition shaders and texture manager
    - `stacking.rs` — View-mode RAW + companion stacking
    - `thumb_grid.rs` — Virtualized right-panel Thumbnail Grid (`9`) and non-blocking `Shift+hover` full-res fit-to-panel preview
    - `timeline.rs` — View-mode timeline/date scrubber bar and smart section jumping
    - `app/` — `GuiApp` split by concern (`mod.rs`, `batch_rename.rs`, `compare.rs`, `fs_watch.rs`, `gps.rs`, `lifecycle.rs`, `panels.rs`, `preload.rs`, `scan.rs`, `similar_filter.rs`, `stacking.rs`, `tests.rs`, `timeline.rs`)
    - `image/` — Decoding, GPU upload, and rendering pipeline (`mod.rs`, `animation.rs`, `gpu.rs`, `histogram.rs`, `loader.rs`, `lut.rs`, `metadata.rs`, `palette.rs`, `render.rs`, `tests.rs`, `thumbnails.rs`, `types.rs`)
- **Additional binaries**:
  - `gen_schema` (`src/bin/gen_schema.rs`) — Generates Draft-07 `schema/config.schema.json` from `rupphash::configs::Config`
  - `phash_test` (`src/phash_test.rs`, `src/phash.rs`) — DCT pHash testing utility
  - `position_test` (`src/position_test.rs`) — Solar/geospatial testing utility

### Other Key Paths
- `build.rs` — Embeds `APP_GIT_HASH` and `DEPS_INFO_PATH` (parsed from `Cargo.lock` plus optional `EXT_*` C-lib env vars).
- `vendor/egui-wgpu/` — Local patched `egui-wgpu` crate wired via `[patch.crates-io]` in `Cargo.toml`.
- `benches/benchmarks.rs` — Criterion benchmarks.
- `tests/` — Test image fixtures and metadata text files.
- `assets/` — Blue noise texture and optional fonts (`Sarasa-Regular.ttc` for `--features embed-fonts`).
- `deny.toml`, `supply-chain/` — `cargo-deny` and `cargo-vet` policy/audit configuration.
- `KEYS.txt` — Generated keyboard shortcuts reference (`keybindings::tests::keys_txt_matches_registry` fails if out of sync).
- `phdupes.toml`, `schema/config.schema.json`, `.taplo.toml`, `tombi.toml` — Documented sample config template, generated Draft-07 JSON Schema (`configs::tests::schema_json_matches_generated_output` and `configs::tests::sample_phdupes_toml_parses_and_validates` fail if out of sync), and Taplo/Tombi editor LSP schema mappings.

### Updating `KEYS.txt`
After any change to `src/keybindings.rs`, regenerate `KEYS.txt` atomically using a temporary file in the current directory:

```bash
tmp=$(mktemp -p .) && cargo run --bin phdupes -- --show-keys > "$tmp" && mv -f "$tmp" KEYS.txt
```

### Updating `schema/config.schema.json`
After any change to configuration types in `src/configs.rs`, regenerate `schema/config.schema.json` and update `phdupes.toml` as needed:

```bash
cargo run --bin gen_schema
taplo check phdupes.toml tombi.toml
```

---

## Toolchain, Build & Verification

- **Toolchain**: `rust-toolchain.toml` pins `nightly` with `rustfmt` and `rust-analyzer` components. Edition is `2024`.
- **System dependencies**: Building `phdupes` links C libraries including `libdav1d`, `libheif`, `libaom`, `libde265`, `libx265`, `libopenjp2`, and `libjpeg` (see `.github/workflows/pr.yml` for the Ubuntu package list).
- **Formatting**: `rustfmt.toml` uses nightly-only options (`group_imports = "StdExternalCrate"`, `imports_granularity = "Crate"`, `max_width = 100`, `trailing_comma = "Vertical"`).

Common commands (aligned with `release.sh`):
```bash
# Check / build
cargo check --locked
cargo build --release --bin phdupes
# Optional features:
#   --features embed-fonts   (embeds assets/fonts/Sarasa-Regular.ttc)
#   --features staticbuild   (static link for dav1d/heif/aom)

# Format & lint
cargo fmt --check
taplo check phdupes.toml tombi.toml
cargo clippy --all-targets --all-features

# Tests & benchmarks
cargo test
cargo test --release
cargo bench

# Dependency & supply-chain checks
cargo deny check
cargo vet --locked
cargo +nightly udeps --all-targets
```

---

## Coding Conventions

- Keep `rustfmt.toml` formatting clean (`cargo fmt`).
- `src/phdupes.rs` uses `jemallocator::Jemalloc` as the global allocator on non-Windows targets.
- Note that `[profile.dev]` in `Cargo.toml` sets `opt-level = 1` and `debug = true` for usable image/hashing performance during development.
- Long-running benchmark-style unit tests (such as `test_1_million_images_performance` in `src/hamminghash.rs`) are marked `#[ignore]`.

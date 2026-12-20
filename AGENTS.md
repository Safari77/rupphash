# AGENTS.md

`rupphash` (primary binary: `phdupes`) is a Rust 2024 duplicate image detector, EXIF/geospatial metadata indexer, and GPU/TUI image viewer.

## Build & Verification

- **NEVER pass `--release` to `cargo` commands** (`check`, `clippy`, `test`, `build`) unless explicitly instructed by the user. `[profile.release]` enables `lto = "fat"`, which takes ~5 minutes per build and duplicates the target cache.
- **Toolchain**: `rust-toolchain.toml` pins `nightly` (`rustfmt`, `rust-analyzer`); edition `2024`.
- **System dependencies**: links native C libraries (`libdav1d`, `libheif`, `libaom`, `libde265`, `libx265`, `libopenjp2`, `libjpeg`; see `.github/workflows/pr.yml` for the Ubuntu package list).
- **Default verification (debug builds)**:
  ```bash
  cargo fmt --check
  taplo check phdupes.toml tombi.toml
  cargo check --all-targets
  cargo clippy --all-targets -- -D warnings
  cargo test
  cargo deny --color never check --hide-inclusion-graph
  ```
- Optional build features: `--features embed-fonts` (embeds `assets/fonts/Sarasa-Regular.ttc`) and `--features staticbuild` (static link for `dav1d`/`heif`/`aom`).
- Full release, doc, `cargo vet`, and `cargo +nightly udeps` checks live in `release.sh`.

## Repository Layout

- **Library (`rupphash`, `src/lib.rs`)**: reusable core modules — `configs` (`phdupes.conf` / `phdupes.toml` loading/saving, Draft-07 `JsonSchema`, drift tests), `pdqhash`, `hamminghash`, `image_features`, `exif_types`, `exif_extract`, `position`, `similarity`, `color_descriptor`, `forensics`, `image_dwt`, `wavelet_shadow`.
- **Main binary (`phdupes`, `src/phdupes.rs`)**: `clap` CLI, encrypted `redb` cache (`db.rs`), scanner/grouping (`scanner.rs`), search index (`search_index.rs`), keybindings registry (`keybindings.rs`), HDR/RAW/fileops helpers, `ratatui` TUI (`ui.rs`), and `egui`/`wgpu` GUI (`src/gui/`, with `GuiApp` split under `src/gui/app/` and decoding/rendering under `src/gui/image/`).
- **Helper binaries**: `gen_schema` (`src/bin/gen_schema.rs`), `phash_test` (`src/phash_test.rs`), `position_test` (`src/position_test.rs`).
- **Non-obvious paths**:
  - `build.rs` — embeds `APP_GIT_HASH` and `DEPS_INFO_PATH` (from `Cargo.lock` and optional `EXT_*` env vars).
  - `vendor/egui-wgpu/` — local patched `egui-wgpu` wired via `[patch.crates-io]`.
  - `KEYS.txt` — generated from `src/keybindings.rs` (`keybindings::tests::keys_txt_matches_registry` fails on drift).
  - `phdupes.toml`, `schema/config.schema.json`, `.taplo.toml`, `tombi.toml` — sample config, generated Draft-07 schema, and Taplo/Tombi LSP mappings (`configs::tests::schema_json_matches_generated_output` and `configs::tests::sample_phdupes_toml_parses_and_validates` fail on drift).
  - `deny.toml`, `supply-chain/` — `cargo-deny` and `cargo-vet` configuration.

## Regenerating Checked-In Artifacts

- **`KEYS.txt`** (after editing `src/keybindings.rs`):
  ```bash
  tmp=$(mktemp -p .) && cargo run --bin phdupes -- --show-keys > "$tmp" && mv -f "$tmp" KEYS.txt
  ```
- **`schema/config.schema.json`** (after editing config types in `src/configs.rs`; update `phdupes.toml` to match):
  ```bash
  cargo run --bin gen_schema
  taplo check phdupes.toml tombi.toml
  ```

## Conventions & Gotchas

- `Cargo.toml` `[lints.clippy]` denies `unwrap_used`, `expect_used`, `panic`, `indexing_slicing`, `unreachable`, `todo`, and `unimplemented` in non-test code (`clippy.toml` relaxes unwrap/expect/indexing/panic in tests).
- `[profile.dev]` sets `opt-level = 1` and `debug = true` for usable hashing/image performance during development.
- `src/phdupes.rs` sets `jemallocator::Jemalloc` as the global allocator on non-Windows targets.
- `rustfmt.toml` uses nightly-only options (`group_imports = "StdExternalCrate"`, `imports_granularity = "Crate"`, `max_width = 100`, `trailing_comma = "Vertical"`).

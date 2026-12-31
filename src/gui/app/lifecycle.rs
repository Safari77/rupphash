use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};

use crossbeam_channel::unbounded;
use eframe::egui;
use egui_wgpu::wgpu;

use super::GuiApp;
use crate::{
    FileMetadata, GroupInfo, GroupStatus,
    configs::GroupSortOrder,
    db::AppContext,
    gui::{gps_map::GpsMapState, slideshow::SlideshowEffectChoice},
    scanner::{self, ScanConfig},
    state::AppState,
};

impl GuiApp {
    #[must_use]
    pub fn with_slideshow_effect(mut self, effects: Vec<SlideshowEffectChoice>) -> Self {
        self.state.slideshow_effect = effects.clone();
        if let Some(ref mut manager) = self.slideshow_manager {
            manager.set_effect_choices(effects);
        }
        self
    }

    #[must_use]
    pub fn with_slideshow_interval(mut self, interval: Option<f32>) -> Self {
        self.state.slideshow_interval = interval;
        self
    }

    #[must_use]
    pub fn with_luts(mut self, luts3d: Vec<crate::gui::image::CubeLut3d>) -> Self {
        let has_lut = !luts3d.is_empty();
        self.state.has_lut = has_lut;
        self.state.lut_enabled = has_lut;
        self.state.lut_names = luts3d.iter().map(|l| l.name.clone()).collect();
        self.state.lut_index = 0;
        self.luts3d = luts3d;
        self
    }

    /// Enable RAW + companion stacking for this session when `--stack-raw` is passed.
    #[must_use]
    pub fn with_stack_raw(mut self, force_enable: bool) -> Self {
        if force_enable && self.state.view_mode {
            self.stack_state.enabled = true;
        }
        self
    }

    pub(super) fn from_parts(
        ctx: AppContext,
        state: AppState,
        scan_config: ScanConfig,
        use_raw_thumbnails: bool,
    ) -> Self {
        let active_window = Arc::new(RwLock::new(HashSet::new()));

        // Initialize memory limits early, before any parallel image work
        scanner::init_smart_limits();

        let palette_config = crate::db::PaletteConfig::from_gui_config(&ctx.gui_config);
        let hdr_config = crate::db::HdrConfig::from_gui_config(&ctx.gui_config);
        let pdf_config = ctx.pdf_config;
        let svg_config = ctx.svg_config;
        let histogram_enabled = Arc::new(AtomicBool::new(false));

        // Populated in run() once the swapchain format and device features are known.
        let deep_caps = Arc::new(crate::gui::image::DeepColorCaps::default());
        let (tx, rx) = crate::gui::image::spawn_image_loader_pool(
            crate::gui::image::ImageLoaderConfig {
                use_thumbnails: use_raw_thumbnails,
                content_key: ctx.content_key,
                palette: palette_config,
                hdr: hdr_config,
                pdf: pdf_config,
                svg: svg_config,
            },
            Arc::clone(&histogram_enabled),
            Arc::clone(&deep_caps),
        );
        let (histogram_request_tx, histogram_result_rx) =
            crate::gui::image::spawn_histogram_pool(palette_config, pdf_config, svg_config);

        // panel_width is saved in logical points (after font_scale applied)
        let panel_width = ctx.gui_config.panel_width.unwrap_or(450.0);
        // Initialize with configured size so we have a fallback if window size isn't captured
        let initial_window_size =
            Some((ctx.gui_config.width.unwrap_or(1280), ctx.gui_config.height.unwrap_or(720)));

        // Extract values before moving ctx to Arc
        let tile_cache_path = ctx.tile_cache_path.clone();
        let selected_provider = ctx.selected_provider.clone();
        let provider_url = ctx.map_providers.get(&selected_provider).cloned().unwrap_or_default();

        let persisted_stack_raw = ctx.gui_config.stack_raw.unwrap_or(false);
        let initial_stack_enabled = state.view_mode && persisted_stack_raw;
        let saved_searches = ctx.saved_searches.clone();
        let initial_move_dirs = ctx.gui_config.normalized_move_dirs();
        let initial_rename_prefixes = ctx.rename_config.normalized_prefixes();
        let ratings_cache = ctx.get_all_ratings().unwrap_or_else(|e| {
            eprintln!("[WARN-DB] Failed to load ratings: {e}");
            HashMap::new()
        });
        Self {
            state,
            group_views: HashMap::new(),
            initial_scale_applied: false,
            initial_panel_width_applied: false,
            ctx: Arc::new(ctx),
            scan_config,
            scan_rx: None,
            scan_progress_rx: None,
            scan_progress: (0, 0),
            rename_input: String::new(),
            show_move_input: false,
            move_input: String::new(),
            move_completion_candidates: Vec::new(),
            move_completion_index: 0,
            last_preload_pos: None,
            slideshow_last_advance: None,
            slideshow_manager: None,
            view_mode_sort: None,
            raw_cache: HashMap::new(),
            raw_loading: HashSet::new(),
            scan_batch_rx: None,
            image_preload_tx: tx,
            image_preload_rx: rx,
            render_state: None,
            gpu_cache: HashMap::new(),
            pixel_cache: HashMap::new(),
            gpu_tools: crate::gui::gpu_tools::GpuToolsState::default(),
            deep_caps,
            active_window,
            last_window_size: initial_window_size,
            panel_width,
            saved_panel_width: panel_width,
            last_row_height: 0.0,
            current_dir: None,
            show_dir_picker: false,
            dir_list: Vec::new(),
            dir_list_mtime: Vec::new(),
            dir_picker_selection: 0,
            dir_picker_scroll_to_selection: false,
            subdirs: Vec::new(),
            dir_selection_idx: None,
            dir_scroll_to_selection: false,
            completion_candidates: Vec::new(),
            completion_index: 0,
            histogram_mode: 0,
            histogram_channel: 0,
            histogram_enabled,
            show_exif: false,
            cached_histogram: HashMap::new(),
            blur_textures: HashMap::new(),
            last_image_placement: None,
            histogram_request_tx,
            histogram_result_rx,
            histogram_pending: HashSet::new(),
            cached_exif: None,
            search_input: String::new(),
            search_focus_requested: false,
            rename_focus_requested: false,
            move_focus_requested: false,
            exif_search_cache: HashMap::new(),
            group_y_offsets: Vec::new(),
            total_content_height: 0.0,
            cache_dirty: true,
            watcher: None,
            fs_event_rx: None,
            egui_ctx: None,
            subdirs_cache: Vec::new(),
            parent_cache: None,
            fs_mod_files: HashSet::new(),
            fs_mod_dirs: HashSet::new(),
            fs_rem_files: HashSet::new(),
            fs_rem_dirs: HashSet::new(),
            last_fs_refresh: Instant::now(),
            gps_map: GpsMapState::new(tile_cache_path, selected_provider, provider_url),
            enrichment_rx: None,
            file_index: HashMap::new(),
            failed_images: HashMap::new(),
            animation_cache: HashMap::new(),
            last_failed_images_len: 0,
            search_filename_input: String::new(),
            search_exif_input: String::new(),
            search_or_mode: false,
            search_min_rating: 0,
            search_filter_in_place: true,
            search_save_name: String::new(),
            saved_searches,
            search_filter: None,
            search_index: crate::search_index::SearchIndex::new(),
            search_index_dirty: true,
            transient_retry_counts: HashMap::new(),
            db_tx: None,
            db_handle: None,
            dir_scan_rx: None,
            dir_total_count: None,
            pending_selection_restore: None,
            fullscreen_applied: None,
            fullscreen_sent_at: None,
            luts3d: Vec::new(),
            lut_gpu_resources: Vec::new(),
            similar_filter: None,
            stack_state: crate::gui::stacking::StackState {
                enabled: initial_stack_enabled,
                ..crate::gui::stacking::StackState::default()
            },
            stack_raw_persisted: persisted_stack_raw,
            timeline: crate::gui::timeline::TimelineState::default(),
            compare: crate::gui::compare::CompareState::default(),
            pair_diff: crate::gui::pair_diff::PairDiffState::new(),
            forensics: crate::gui::forensics::ForensicsState::new(),
            shadow_enhance: crate::gui::shadow_enhance::ShadowEnhanceState::new(),
            batch_rename: {
                let mut br = crate::gui::batch_rename::BatchRenameState::with_saved_prefixes(
                    initial_rename_prefixes,
                );
                br.pdf_config = pdf_config;
                br.svg_config = svg_config;
                br
            },
            alt_tag_mode: crate::gui::alt_modes::AltTagMode::default(),
            move_buckets: crate::gui::alt_modes::MoveBucketsState::new(initial_move_dirs),
            ratings_cache,
            thumb_grid: {
                let mut tg = crate::gui::thumb_grid::ThumbGridState::default();
                tg.pdf_config = pdf_config;
                tg.svg_config = svg_config;
                tg
            },
            sharpness: {
                let mut sh = crate::gui::sharpness::SharpnessState::default();
                sh.pdf_config = pdf_config;
                sh.svg_config = svg_config;
                sh
            },
            pdf_browser: crate::gui::pdf_browser::PdfBrowserState::new(pdf_config),
            last_move_undo: None,
            last_undo_kind: super::LastUndoKind::None,
            command_palette: crate::gui::palette::CommandPaletteState::default(),
            shortcuts_overlay: crate::gui::palette::ShortcutsOverlayState::default(),
            last_hud_rect: None,
        }
    }

    /// Create a new GuiApp for duplicate detection mode
    #[must_use]
    pub fn new(
        ctx: AppContext,
        scan_config: ScanConfig,
        show_relative_times: bool,
        use_trash: bool,
        ext_priorities: HashMap<String, usize>,
        use_raw_thumbnails: bool,
    ) -> Self {
        let mut state = AppState::new(
            Vec::new(),
            Vec::new(),
            show_relative_times,
            use_trash,
            scan_config.group_by.clone(),
            ext_priorities,
        )
        .with_group_sort(scan_config.group_sort, scan_config.identical_first);
        state.is_loading = true;

        eprintln!(
            "[DEBUG-CONFIG] new() - config values: width={:?}, height={:?}, panel_width={:?}",
            ctx.gui_config.width, ctx.gui_config.height, ctx.gui_config.panel_width
        );

        Self::from_parts(ctx, state, scan_config, use_raw_thumbnails)
    }

    /// Create a new GuiApp for view mode (image browser without duplicate detection)
    pub fn new_view_mode(
        paths: Vec<String>,
        sort_order: String,
        show_relative_times: bool,
        use_trash: bool,
        use_raw_thumbnails: bool,
        view_flatten: bool,
        render_overrides: crate::gui::RenderOverrides,
    ) -> anyhow::Result<Self> {
        let mut state = AppState::new(
            Vec::new(),
            Vec::new(),
            show_relative_times,
            use_trash,
            sort_order.clone(),
            HashMap::new(),
        );
        state.view_mode = true;
        state.view_mode_flatten = view_flatten;

        // Canonicalize all input paths to ensure absolute paths throughout
        let canonical_paths: Vec<String> = paths
            .iter()
            .filter_map(|p| {
                let path = std::path::Path::new(p);
                path.canonicalize().ok().map(|c| c.to_string_lossy().to_string())
            })
            .collect();

        // Determine initial directory from paths (use canonicalized paths)
        // In flatten mode, current_dir is None since we are viewing a recursive list
        let current_dir = if view_flatten {
            None
        } else {
            canonical_paths.first().map(std::path::PathBuf::from).and_then(|p| {
                if p.is_dir() { Some(p) } else { p.parent().map(std::path::Path::to_path_buf) }
            })
        };

        let paths_for_flatten = canonical_paths.clone();
        let scan_config = ScanConfig {
            paths: canonical_paths,
            rehash: false,
            similarity: 0,
            group_by: sort_order.clone(),
            group_sort: GroupSortOrder::default(),
            identical_first: true,
            extensions: Vec::new(),
            ignore_same_stem: false,
            calc_pixel_hash: false,
        };

        let mut ctx = crate::db::AppContext::new()?;
        if let Some(dpi) = render_overrides.pdf_dpi {
            ctx.pdf_config.render_dpi = dpi;
        }
        if let Some(scale) = render_overrides.svg_scale {
            ctx.svg_config.render_scale = scale;
        }
        let mut app = Self::from_parts(ctx, state, scan_config, use_raw_thumbnails);

        // Start database writer for view mode
        let (db_tx_send, db_rx) = unbounded::<crate::db::DbUpdate>();
        app.db_handle = Some(app.ctx.start_db_writer(db_rx)?);
        app.db_tx = Some(db_tx_send);

        // Background directory scanning with batch database lookups
        // In flatten mode, use recursive scanning instead of single-directory scan
        let (subdirs, dir_total_count, dir_scan_rx, scan_progress_rx) = if view_flatten {
            let (progress_tx, progress_rx) = unbounded::<(usize, usize)>();
            let (batch_tx, batch_rx) = unbounded::<Vec<FileMetadata>>();
            let count = scanner::spawn_background_flatten_scan(
                &paths_for_flatten,
                sort_order.clone(),
                &app.ctx,
                batch_tx,
                Some(progress_tx),
            );
            (Vec::new(), Some(count), Some(batch_rx), Some(progress_rx))
        } else if let Some(ref dir) = current_dir {
            let (batch_tx, batch_rx) = unbounded::<Vec<FileMetadata>>();
            let (subdirs, count) = scanner::spawn_background_dir_scan(
                dir.clone(),
                sort_order.clone(),
                &app.ctx,
                batch_tx,
            );
            (subdirs, Some(count), Some(batch_rx), None)
        } else {
            (Vec::new(), None, None, None)
        };

        app.subdirs_cache = subdirs
            .iter()
            .map(|dir| Self::create_dir_cache_entry(dir, show_relative_times))
            .collect();
        app.parent_cache = if view_flatten {
            None
        } else {
            current_dir
                .as_deref()
                .and_then(std::path::Path::parent)
                .map(|p| Self::create_dir_cache_entry(p, show_relative_times))
        };

        // Set up empty initial state - files will stream in from background
        app.state.groups = vec![Vec::new()];
        app.state.group_infos = vec![GroupInfo { max_dist: 0, status: GroupStatus::None }];
        app.state.is_loading = dir_total_count.is_some_and(|c| c > 0);
        app.gps_map.sort_by_exif_timestamp =
            sort_order == "exif-date" || sort_order == "exif-date-desc";
        app.view_mode_sort = Some(sort_order);
        app.current_dir = current_dir;
        app.subdirs = subdirs;
        app.dir_scan_rx = dir_scan_rx;
        app.dir_total_count = dir_total_count;
        app.scan_progress_rx = scan_progress_rx;

        Ok(app)
    }

    #[must_use]
    pub fn with_move_target(mut self, target: Option<std::path::PathBuf>) -> Self {
        self.state.move_target = target;
        self
    }

    pub fn run(self) -> Result<(), eframe::Error> {
        // Config stores physical pixels (screen_rect * ppp after font_scale applied)
        // with_inner_size is called BEFORE font_scale, when ppp=1.0
        // So physical pixels = logical points at that moment
        let width = self.ctx.gui_config.width.unwrap_or(1280) as f32;
        let height = self.ctx.gui_config.height.unwrap_or(720) as f32;

        // eprintln!("[DEBUG-RUN] Setting window size to {}x{} (physical pixels = logical points at ppp=1)", width, height);

        let is_windows = cfg!(target_os = "windows");

        // Ask for 16-bit normalized textures when the adapter offers them. They
        // back the Rgba16Unorm path used for images with real transparency,
        // which Rgb10a2Unorm's 2-bit alpha cannot represent. Absent support is
        // handled at decode time by falling back to the dithered 8-bit path.
        let mut wgpu_options = egui_wgpu::WgpuConfiguration::default();
        if let egui_wgpu::WgpuSetup::CreateNew(ref mut setup) = wgpu_options.wgpu_setup {
            let base = setup.device_descriptor.clone();
            setup.device_descriptor = Arc::new(move |adapter: &wgpu::Adapter| {
                let mut desc = base(adapter);
                if adapter.features().contains(wgpu::Features::TEXTURE_FORMAT_16BIT_NORM) {
                    desc.required_features |= wgpu::Features::TEXTURE_FORMAT_16BIT_NORM;
                }
                desc
            });
        }

        let options = eframe::NativeOptions {
            renderer: eframe::Renderer::Wgpu,
            wgpu_options,
            viewport: egui::ViewportBuilder::default()
                .with_inner_size([width, height])
                .with_decorations(is_windows)
                .with_resizable(true),
            ..Default::default()
        };

        eframe::run_native(
            "phdupes",
            options,
            Box::new(move |cc| {
                // `self` is moved into this FnOnce; rebind so the wgpu setup below
                // can mutate it before it becomes the boxed App.
                let mut app = self;

                egui_extras::install_image_loaders(&cc.egui_ctx);

                let mut fonts = egui::FontDefinitions::default();

                // Orthography preference, e.g. font_orthography = "j,sc" in the config.
                let orth_owned: Vec<String> = app
                    .ctx
                    .gui_config
                    .font_orthography
                    .as_deref()
                    .map(|s| s.split(',').map(|t| t.trim().to_ascii_lowercase()).collect())
                    .unwrap_or_default();
                let orthography: Vec<&str> = if orth_owned.is_empty() {
                    crate::gui::fonts::DEFAULT_ORTHOGRAPHY.to_vec()
                } else {
                    orth_owned.iter().map(String::as_str).collect()
                };

                #[cfg(feature = "embed-fonts")]
                {
                    const SARASA_TTC: &[u8] =
                        include_bytes!("../../../assets/fonts/Sarasa-Regular.ttc");
                    eprintln!("[INFO] Compiling with embedded Sarasa fonts.");
                    crate::gui::fonts::install_font_file(
                        &mut fonts,
                        "sarasa-embedded",
                        SARASA_TTC,
                        &orthography,
                    );
                }

                // User-specified fonts win over the embedded one (installed later => inserted in front).
                for (role, cfg_path) in [
                    (
                        crate::gui::fonts::FontRole::Proportional,
                        app.ctx.gui_config.font_ui.as_deref(),
                    ),
                    (
                        crate::gui::fonts::FontRole::Monospace,
                        app.ctx.gui_config.font_monospace.as_deref(),
                    ),
                ] {
                    if let Some(path) = cfg_path
                        && let Some(data) =
                            crate::gui::fonts::load_font_data(std::path::Path::new(path))
                    {
                        crate::gui::fonts::install_role(&mut fonts, path, data, role, &orthography);
                    }
                }

                cc.egui_ctx.set_fonts(fonts);

                // --- 10-bit image path ---
                // Only worth taking when the swapchain can actually carry 10 bits.
                // On an 8-bit surface the GPU would truncate our 10-bit texture with
                // no dither, which is worse than the dithered CPU path in hdr.rs.
                if let Some(rs) = cc.wgpu_render_state.as_ref() {
                    // Initialize walkers vector tile renderer with egui-wgpu
                    walkers::install_renderer(Some(rs));

                    eprintln!("[GPU] target_format={:?}", rs.target_format);
                    let rgba16 = crate::gui::image::init_gpu_image_pipeline(rs);
                    app.render_state = Some(rs.clone()); // MUST be set unconditionally

                    if rs.target_format == wgpu::TextureFormat::Rgb10a2Unorm {
                        app.deep_caps.enabled.store(true, Ordering::Relaxed);
                        app.deep_caps.rgba16.store(rgba16, Ordering::Relaxed);
                        eprintln!("[GPU] deep-colour image path enabled (Rgba16Unorm: {})", rgba16);
                        if !rgba16 {
                            eprintln!(
                                "[GPU] no TEXTURE_FORMAT_16BIT_NORM; transparent 16-bit images \
                                 will use the dithered 8-bit path"
                            );
                        }
                    } else {
                        eprintln!("[GPU] Standard surface ({:?})", rs.target_format);
                    }

                    let effect_choice = app.state.slideshow_effect.clone();
                    app.slideshow_manager = Some(crate::gui::slideshow::SlideshowManager::new(
                        &rs.device,
                        rs.target_format,
                        effect_choice,
                    ));

                    // Upload all valid 3D LUTs into GPU memory
                    app.lut_gpu_resources = app
                        .luts3d
                        .iter()
                        .filter_map(|lut| {
                            let res = crate::gui::image::upload_lut_to_gpu(rs, lut);
                            if res.is_some() {
                                eprintln!(
                                    "[GPU] Uploaded 3D LUT [{}] (size: {}x{}x{}) to VRAM",
                                    lut.name, lut.size, lut.size, lut.size
                                );
                            } else {
                                eprintln!("[GPU] Failed to upload 3D LUT [{}] to VRAM", lut.name);
                            }
                            res
                        })
                        .collect();

                    // Rebuild lut_names from successfully uploaded resources to stay 1:1 in sync
                    app.state.lut_names =
                        app.lut_gpu_resources.iter().map(|r| r.name.clone()).collect();
                    app.state.has_lut = !app.state.lut_names.is_empty();
                    app.state.lut_enabled = app.state.has_lut;
                    app.state.lut_index = 0;

                    // Free CPU memory after GPU upload
                    app.luts3d.clear();
                }

                Ok(Box::new(app))
            }),
        )
    }
}

impl Drop for GuiApp {
    fn drop(&mut self) {
        // Flush pending view-mode database writes by disconnecting the channel and joining the writer.
        self.db_tx.take();
        if let Some(handle) = self.db_handle.take()
            && let Err(e) = handle.join()
        {
            eprintln!("[ERROR-EXIT] DB writer thread panicked during shutdown: {:?}", e);
        }

        // Save window size and panel width to config
        let mut gui_config = self.ctx.gui_config.clone();

        if let Some((w, h)) = self.last_window_size {
            gui_config.width = Some(w);
            gui_config.height = Some(h);
        }

        // panel_width is in current logical points (after font_scale)
        // Save it directly - we'll scale when loading
        gui_config.panel_width = Some(self.panel_width);
        gui_config.stack_raw = Some(self.stack_raw_persisted);

        eprintln!(
            "[DEBUG-EXIT] Calling save_gui_config with width={:?}, height={:?}, panel_width={:?}",
            gui_config.width, gui_config.height, gui_config.panel_width
        );

        if let Err(e) = self.ctx.save_gui_config(&gui_config) {
            eprintln!("Error saving config: {}", e);
        } else {
            eprintln!("[DEBUG-EXIT] save_gui_config succeeded");
        }
    }
}

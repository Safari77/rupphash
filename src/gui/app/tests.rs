use std::{sync::mpsc::channel, thread};

use crossbeam_channel::unbounded;

use super::{
    fs_watch::should_wake_for_fs_event,
    preload::{MAX_TRANSIENT_RETRIES, UNREADABLE_PROBE_INTERVAL},
    *,
};
use crate::{
    GroupStatus,
    configs::GroupSortOrder,
    gui::image::{ImageLoadFailure, ImageLoadFailureKind, ImageLoadResult},
    scanner,
};

fn make_test_app(
    temp_dir: &std::path::Path,
    view_flatten: bool,
    files: Vec<PathBuf>,
) -> Result<(GuiApp, Receiver<crate::gui::image::ImageLoadRequest>), Box<dyn std::error::Error>> {
    let ctx = AppContext::open_for_test(&temp_dir.join("test.redb"), [7u8; 32])?;
    let group: Vec<FileMetadata> = files
        .into_iter()
        .enumerate()
        .map(|(i, path)| FileMetadata {
            path,
            size: 128,
            modified: Timestamp::UNIX_EPOCH,
            pdqhash: None,
            pdq_quality: None,
            resolution: None,
            content_hash: [0u8; 32],
            pixel_hash: None,
            orientation: 1,
            gps_pos: None,
            unique_file_id: i as u128 + 1,
            exif_timestamp: None,
        })
        .collect();

    let mut state = AppState::new(
        vec![group],
        vec![GroupInfo { max_dist: 0, status: GroupStatus::None }],
        false,
        false,
        "name".to_string(),
        HashMap::new(),
    );
    state.view_mode = true;
    state.view_mode_flatten = view_flatten;

    let scan_config = ScanConfig {
        paths: vec![temp_dir.to_string_lossy().to_string()],
        rehash: false,
        similarity: 0,
        group_by: "name".to_string(),
        group_sort: GroupSortOrder::default(),
        identical_first: true,
        extensions: Vec::new(),
        ignore_same_stem: false,
        calc_pixel_hash: false,
    };

    let mut app = GuiApp::from_parts(ctx, state, scan_config, false);
    // Replace preload channel with a test channel so we can observe enqueued requests directly.
    let (test_tx, test_rx) = unbounded();
    app.image_preload_tx = test_tx;
    Ok((app, test_rx))
}

#[test]
fn enqueue_image_load_does_not_strand_path_in_raw_loading() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let img = dir.path().join("secret.jpg");
    let (mut app, rx) = make_test_app(dir.path(), false, vec![img.clone()])?;

    let now = Instant::now();
    app.failed_images.insert(
        img.clone(),
        LoadFailureState::Unreadable {
            message: "Failed to read file: permission denied".to_string(),
            next_probe: now + UNREADABLE_PROBE_INTERVAL,
            g_idx: 0,
            f_idx: 0,
        },
    );

    assert!(!app.enqueue_image_load(&img, 0, 0));
    assert!(
        !app.raw_loading.contains(&img),
        "rejected enqueue must not strand path in raw_loading"
    );
    assert!(rx.try_recv().is_err());

    // Once failure state is cleared, enqueue succeeds and records in raw_loading.
    app.failed_images.remove(&img);
    assert!(app.enqueue_image_load(&img, 0, 0));
    assert!(app.raw_loading.contains(&img));
    let (queued_path, g_idx, f_idx) = rx.try_recv()?;
    assert_eq!(queued_path, img);
    assert_eq!((g_idx, f_idx), (0, 0));

    // Duplicate enqueue while in-flight is suppressed.
    assert!(!app.enqueue_image_load(&img, 0, 0));
    assert!(rx.try_recv().is_err());
    Ok(())
}

#[test]
fn unreadable_file_retries_automatically_in_view_and_flatten_modes()
-> Result<(), Box<dyn std::error::Error>> {
    for view_flatten in [false, true] {
        let dir = tempfile::tempdir()?;
        let img = dir.path().join("locked.jpg");
        let (mut app, rx) = make_test_app(dir.path(), view_flatten, vec![img.clone()])?;
        let t0 = Instant::now();

        app.failed_images.insert(
            img.clone(),
            LoadFailureState::Unreadable {
                message: "Failed to read file: Permission denied".to_string(),
                next_probe: t0 + UNREADABLE_PROBE_INTERVAL,
                g_idx: 0,
                f_idx: 0,
            },
        );
        app.histogram_pending.insert(img.clone());
        app.cached_exif = Some((img.clone(), Vec::new()));

        // Before deadline: does not probe and schedules wakeup.
        let mut probe_calls = 0usize;
        let (triggered, wakeup) =
            app.poll_pending_retries_at(t0 + Duration::from_millis(200), |_| {
                probe_calls += 1;
                Ok(())
            });
        assert!(!triggered);
        assert_eq!(probe_calls, 0);
        assert!(wakeup.is_some_and(|d| d <= UNREADABLE_PROBE_INTERVAL));
        assert!(rx.try_recv().is_err());

        // At deadline, still unreadable: stays Unreadable, advances next_probe, does not enqueue.
        let t1 = t0 + UNREADABLE_PROBE_INTERVAL;
        let (triggered, wakeup) = app.poll_pending_retries_at(t1, |_| {
            probe_calls += 1;
            Err(std::io::Error::new(std::io::ErrorKind::PermissionDenied, "denied"))
        });
        assert!(!triggered);
        assert_eq!(probe_calls, 1);
        assert_eq!(wakeup, Some(UNREADABLE_PROBE_INTERVAL));
        assert!(matches!(app.failed_images.get(&img), Some(LoadFailureState::Unreadable { .. })));
        assert!(rx.try_recv().is_err());

        // Next deadline, now readable: clears failure/stale caches and enqueues image load.
        let t2 = t1 + UNREADABLE_PROBE_INTERVAL;
        let (triggered, wakeup) = app.poll_pending_retries_at(t2, |_| {
            probe_calls += 1;
            Ok(())
        });
        assert!(triggered);
        assert_eq!(probe_calls, 2);
        assert!(wakeup.is_none());
        assert!(!app.failed_images.contains_key(&img));
        assert!(!app.histogram_pending.contains(&img));
        assert!(app.cached_exif.is_none());
        assert!(app.raw_loading.contains(&img));
        let (queued_path, g_idx, f_idx) = rx.try_recv()?;
        assert_eq!(queued_path, img);
        assert_eq!((g_idx, f_idx), (0, 0));
    }
    Ok(())
}

#[test]
fn unreadable_file_off_active_window_is_not_probed_until_active()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let current_img = dir.path().join("a.jpg");
    let far_img = dir.path().join("z.jpg");
    let (mut app, rx) =
        make_test_app(dir.path(), true, vec![current_img.clone(), far_img.clone()])?;
    let t0 = Instant::now();

    if let Ok(mut w) = app.active_window.write() {
        w.insert(current_img);
    }
    app.failed_images.insert(
        far_img.clone(),
        LoadFailureState::Unreadable {
            message: "Permission denied".to_string(),
            next_probe: t0,
            g_idx: 0,
            f_idx: 1,
        },
    );

    let mut probed = Vec::new();
    let (triggered, wakeup) = app.poll_pending_retries_at(t0 + Duration::from_secs(5), |p| {
        probed.push(p.to_path_buf());
        Ok(())
    });
    assert!(!triggered);
    assert!(wakeup.is_none());
    assert!(probed.is_empty());

    // Once far_img becomes active, it is probed and enqueued immediately.
    if let Ok(mut w) = app.active_window.write() {
        w.insert(far_img.clone());
    }
    let (triggered, _) = app.poll_pending_retries_at(t0 + Duration::from_secs(5), |p| {
        probed.push(p.to_path_buf());
        Ok(())
    });
    assert!(triggered);
    assert_eq!(probed, vec![far_img.clone()]);
    assert_eq!(rx.try_recv()?.0, far_img);
    Ok(())
}

#[test]
fn unreadable_file_promotes_to_permanent_if_missing() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let img = dir.path().join("vanished.jpg");
    let (mut app, rx) = make_test_app(dir.path(), true, vec![img.clone()])?;
    let t0 = Instant::now();

    app.failed_images.insert(
        img.clone(),
        LoadFailureState::Unreadable {
            message: "Permission denied".to_string(),
            next_probe: t0,
            g_idx: 0,
            f_idx: 0,
        },
    );

    let (triggered, wakeup) = app.poll_pending_retries_at(t0, |_| {
        Err(std::io::Error::new(std::io::ErrorKind::NotFound, "not found"))
    });
    assert!(!triggered);
    assert!(wakeup.is_none());
    assert!(matches!(app.failed_images.get(&img), Some(LoadFailureState::Permanent { .. })));
    assert!(rx.try_recv().is_err());
    Ok(())
}

#[test]
fn transient_failure_retries_until_cap_then_becomes_permanent()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let img = dir.path().join("truncated.jpg");
    let (mut app, _preload_rx) = make_test_app(dir.path(), false, vec![img.clone()])?;
    let (res_tx, res_rx) = unbounded();
    app.image_preload_rx = res_rx;
    let egui_ctx = egui::Context::default();

    for attempt in 1..=MAX_TRANSIENT_RETRIES {
        res_tx.send((
            (img.clone(), 0, 0),
            ImageLoadResult::Failed(ImageLoadFailure {
                kind: ImageLoadFailureKind::Transient,
                message: "Premature EOF".to_string(),
            }),
        ))?;
        app.poll_image_preload_results(&egui_ctx);
        assert!(
            matches!(app.failed_images.get(&img), Some(LoadFailureState::Transient { .. })),
            "attempt {attempt} should schedule transient retry"
        );
    }

    // One more failure exceeds MAX_TRANSIENT_RETRIES and promotes to Permanent.
    res_tx.send((
        (img.clone(), 0, 0),
        ImageLoadResult::Failed(ImageLoadFailure {
            kind: ImageLoadFailureKind::Transient,
            message: "Premature EOF".to_string(),
        }),
    ))?;
    app.poll_image_preload_results(&egui_ctx);
    assert!(matches!(app.failed_images.get(&img), Some(LoadFailureState::Permanent { .. })));
    Ok(())
}

#[test]
fn fs_metadata_event_clears_unreadable_and_resets_preload() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let locked = dir.path().join("locked.jpg");
    let (mut app, _rx) = make_test_app(dir.path(), false, vec![locked.clone()])?;
    let (fs_tx, fs_rx) = channel();
    app.fs_event_rx = Some(fs_rx);
    app.last_preload_pos = Some((0, 0));
    app.failed_images.insert(
        locked.clone(),
        LoadFailureState::Unreadable {
            message: "Permission denied".to_string(),
            next_probe: Instant::now() + UNREADABLE_PROBE_INTERVAL,
            g_idx: 0,
            f_idx: 0,
        },
    );

    let mut event = notify::Event::new(notify::EventKind::Modify(
        notify::event::ModifyKind::Metadata(notify::event::MetadataKind::Permissions),
    ));
    event.paths.push(locked.clone());
    fs_tx.send(Ok(event))?;

    let egui_ctx = egui::Context::default();
    app.check_fs_events(&egui_ctx);

    assert!(!app.failed_images.contains_key(&locked));
    assert!(app.last_preload_pos.is_none());
    Ok(())
}

#[test]
fn should_wake_for_fs_event_filters_access_time_and_wakes_on_metadata_permissions() {
    let perms = notify::Event::new(notify::EventKind::Modify(notify::event::ModifyKind::Metadata(
        notify::event::MetadataKind::Permissions,
    )));
    assert!(should_wake_for_fs_event(&Ok(perms)));

    let atime = notify::Event::new(notify::EventKind::Modify(notify::event::ModifyKind::Metadata(
        notify::event::MetadataKind::AccessTime,
    )));
    assert!(!should_wake_for_fs_event(&Ok(atime)));

    let close_write = notify::Event::new(notify::EventKind::Access(
        notify::event::AccessKind::Close(notify::event::AccessMode::Write),
    ));
    assert!(should_wake_for_fs_event(&Ok(close_write)));

    let open = notify::Event::new(notify::EventKind::Access(notify::event::AccessKind::Open(
        notify::event::AccessMode::Read,
    )));
    assert!(!should_wake_for_fs_event(&Ok(open)));
}

#[cfg(unix)]
#[test]
fn view_and_flatten_scans_include_unreadable_file_and_retry_loads_after_chmod()
-> Result<(), Box<dyn std::error::Error>> {
    use std::os::unix::fs::PermissionsExt;

    struct RestoreModeGuard {
        path: PathBuf,
    }
    impl Drop for RestoreModeGuard {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.path, std::fs::Permissions::from_mode(0o644));
        }
    }

    let dir = tempfile::tempdir()?;
    let sub = dir.path().join("sub");
    std::fs::create_dir(&sub)?;
    let img_path = sub.join("secret.png");
    let img = image::RgbImage::from_pixel(2, 2, image::Rgb([100, 150, 200]));
    img.save(&img_path)?;
    let canonical_img = img_path.canonicalize()?;

    let _guard = RestoreModeGuard { path: canonical_img.clone() };
    std::fs::set_permissions(&canonical_img, std::fs::Permissions::from_mode(0o000))?;

    // Root ignores mode 000 on Unix; skip when running as root.
    if std::fs::File::open(&canonical_img).is_ok() {
        return Ok(());
    }

    let ctx = AppContext::open_for_test(&dir.path().join("scan.redb"), [9u8; 32])?;

    // 1. --view scan (spawn_background_dir_scan) includes unreadable file
    let (view_tx, view_rx) = unbounded();
    let (_subdirs, view_count) =
        scanner::spawn_background_dir_scan(sub.clone(), "name".to_string(), &ctx, view_tx);
    assert_eq!(view_count, 1);
    let view_files: Vec<FileMetadata> = view_rx.into_iter().flatten().collect();
    assert_eq!(view_files.len(), 1);
    assert_eq!(view_files.first().map(|f| f.path.as_path()), Some(canonical_img.as_path()));

    // 2. --view-flatten scan (spawn_background_flatten_scan) includes unreadable file
    let (flat_tx, flat_rx) = unbounded();
    let flat_count = scanner::spawn_background_flatten_scan(
        &[dir.path().to_string_lossy().to_string()],
        "name".to_string(),
        &ctx,
        flat_tx,
        None,
    );
    assert_eq!(flat_count, 1);
    let flat_files: Vec<FileMetadata> = flat_rx.into_iter().flatten().collect();
    assert_eq!(flat_files.len(), 1);
    assert_eq!(flat_files.first().map(|f| f.path.as_path()), Some(canonical_img.as_path()));

    // 3. End-to-end retry with real File::open probe + real image loader pool
    let (mut app, _dummy_rx) = make_test_app(dir.path(), true, vec![canonical_img.clone()])?;
    let gui_cfg = crate::configs::GuiConfig::default();
    let (loader_tx, loader_rx) = crate::gui::image::spawn_image_loader_pool(
        crate::gui::image::ImageLoaderConfig {
            use_thumbnails: false,
            content_key: [0u8; 32],
            palette: crate::db::PaletteConfig::from_gui_config(&gui_cfg),
            hdr: crate::db::HdrConfig::from_gui_config(&gui_cfg),
            pdf: crate::db::PdfConfig::default(),
            svg: crate::db::SvgConfig::default(),
        },
        Arc::new(AtomicBool::new(false)),
        Arc::new(crate::gui::image::DeepColorCaps::default()),
    );
    app.image_preload_tx = loader_tx;
    app.image_preload_rx = loader_rx;
    let egui_ctx = egui::Context::default();

    // Initial load fails with PermissionDenied -> Unreadable state
    assert!(app.enqueue_image_load(&canonical_img, 0, 0));
    let deadline = Instant::now() + Duration::from_secs(5);
    while app.failed_images.is_empty() && Instant::now() < deadline {
        app.poll_image_preload_results(&egui_ctx);
        thread::sleep(Duration::from_millis(10));
    }
    assert!(matches!(
        app.failed_images.get(&canonical_img),
        Some(LoadFailureState::Unreadable { .. })
    ));

    // Probe while still 000 keeps it Unreadable
    let probe_time = Instant::now() + UNREADABLE_PROBE_INTERVAL + Duration::from_millis(10);
    let (triggered, wakeup) =
        app.poll_pending_retries_at(probe_time, |p| std::fs::File::open(p).map(|_| ()));
    assert!(!triggered);
    assert_eq!(wakeup, Some(UNREADABLE_PROBE_INTERVAL));

    // Make readable -> probe detects it, enqueues load, worker returns Loaded
    std::fs::set_permissions(&canonical_img, std::fs::Permissions::from_mode(0o644))?;
    let next_probe_time = probe_time + UNREADABLE_PROBE_INTERVAL + Duration::from_millis(10);
    let (triggered, _) =
        app.poll_pending_retries_at(next_probe_time, |p| std::fs::File::open(p).map(|_| ()));
    assert!(triggered);
    assert!(!app.failed_images.contains_key(&canonical_img));

    let deadline = Instant::now() + Duration::from_secs(5);
    while !app.is_cached(&canonical_img) && Instant::now() < deadline {
        app.poll_image_preload_results(&egui_ctx);
        thread::sleep(Duration::from_millis(10));
    }
    assert!(app.is_cached(&canonical_img), "image should load automatically once readable");
    Ok(())
}

#[test]
fn selection_snapshot_follows_external_rename_by_file_id() {
    let make_file = |name: &str, id: u128| FileMetadata {
        path: PathBuf::from(format!("/tmp/{name}")),
        size: 100,
        modified: Timestamp::UNIX_EPOCH,
        pdqhash: None,
        pdq_quality: None,
        resolution: None,
        content_hash: [0u8; 32],
        pixel_hash: None,
        orientation: 1,
        gps_pos: None,
        unique_file_id: id,
        exif_timestamp: None,
    };

    // c.jpg (selected, idx 0) renamed to z.jpg while h.webp remains -> follows z.jpg (idx 1)
    let before = vec![make_file("c.jpg", 100), make_file("h.webp", 200)];
    let snap = SelectionSnapshot::capture(&before, 0);
    let after_rename = vec![make_file("h.webp", 200), make_file("z.jpg", 100)];
    assert_eq!(snap.as_ref().and_then(|s| s.resolve_index(&after_rename)), Some(1));

    // Swap/chain rename: c.jpg -> z.jpg AND h.webp -> c.jpg -> still follows z.jpg (FileId 100)
    let after_swap = vec![make_file("c.jpg", 200), make_file("z.jpg", 100)];
    assert_eq!(snap.as_ref().and_then(|s| s.resolve_index(&after_swap)), Some(1));

    // Atomic save-and-replace: c.jpg gets a brand-new FileId 300 while old FileId 100 is gone
    let after_replace = vec![make_file("c.jpg", 300), make_file("h.webp", 200)];
    assert_eq!(snap.as_ref().and_then(|s| s.resolve_index(&after_replace)), Some(0));

    // Hardlink case: c.jpg + link.jpg both share FileId 100; renaming c.jpg -> z.jpg follows z.jpg
    let before_hl =
        vec![make_file("c.jpg", 100), make_file("h.webp", 200), make_file("link.jpg", 100)];
    let snap_hl = SelectionSnapshot::capture(&before_hl, 0);
    let after_hl_rename =
        vec![make_file("h.webp", 200), make_file("link.jpg", 100), make_file("z.jpg", 100)];
    assert_eq!(snap_hl.as_ref().and_then(|s| s.resolve_index(&after_hl_rename)), Some(2));

    // Deleted file -> returns None so caller clamps index
    let after_delete = vec![make_file("h.webp", 200)];
    assert_eq!(snap.as_ref().and_then(|s| s.resolve_index(&after_delete)), None);
}

#[test]
fn refresh_dir_cache_follows_external_rename_and_migrates_state()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let c_path = dir.path().join("c.jpg");
    let h_path = dir.path().join("h.webp");
    let z_path = dir.path().join("z.jpg");
    std::fs::write(&c_path, b"img-c")?;
    std::fs::write(&h_path, b"img-h")?;
    let c_canon = c_path.canonicalize()?;
    let h_canon = h_path.canonicalize()?;

    let (mut app, _rx) = make_test_app(dir.path(), false, Vec::new())?;
    app.current_dir = Some(dir.path().canonicalize()?);
    app.view_mode_sort = Some("name".to_string());
    app.refresh_dir_cache(true);

    // Initially c.jpg is at index 0 and h.webp is at index 1.
    app.state.current_file_idx = 0;
    assert_eq!(app.state.get_current_image_path().map(PathBuf::as_path), Some(c_canon.as_path()));

    // Populate path-keyed caches/state for c.jpg before external rename.
    let egui_ctx = egui::Context::default();
    let tex = egui_ctx.load_texture(
        "test_c",
        egui::ColorImage::new([1, 1], vec![egui::Color32::RED]),
        Default::default(),
    );
    app.raw_cache.insert(c_canon.clone(), tex);
    app.state.marked_for_deletion.insert(c_canon.clone());
    app.cached_exif = Some((c_canon.clone(), vec![("Make".to_string(), "Cam".to_string())]));
    app.gps_map.add_marker(c_canon.clone(), 60.0, 24.0, None);

    // Simulate RenameMode::From arriving before debounce — must keep raw_cache intact.
    let (fs_tx, fs_rx) = channel();
    app.fs_event_rx = Some(fs_rx);
    let mut from_evt = notify::Event::new(notify::EventKind::Modify(
        notify::event::ModifyKind::Name(notify::event::RenameMode::From),
    ));
    from_evt.paths.push(c_canon.clone());
    fs_tx.send(Ok(from_evt))?;
    app.last_fs_refresh = Instant::now(); // keep within debounce window
    app.check_fs_events(&egui_ctx);
    assert!(
        app.raw_cache.contains_key(&c_canon),
        "RenameMode::From must not evict cached texture before refresh_dir_cache migrates it"
    );

    // Perform the real external rename: c.jpg -> z.jpg.
    std::fs::rename(&c_canon, &z_path)?;
    let z_canon = z_path.canonicalize()?;

    // Refresh directory cache and verify selection stays on z.jpg (index 1, after h.webp).
    app.refresh_dir_cache(true);
    assert_eq!(app.state.current_file_idx, 1);
    assert_eq!(app.state.get_current_image_path().map(PathBuf::as_path), Some(z_canon.as_path()));
    assert_eq!(
        app.state.groups.first().and_then(|g| g.first()).map(|f| f.path.as_path()),
        Some(h_canon.as_path())
    );

    // Verify caches and path-keyed metadata migrated from c.jpg to z.jpg.
    assert!(!app.raw_cache.contains_key(&c_canon));
    assert!(app.raw_cache.contains_key(&z_canon));
    assert!(!app.state.marked_for_deletion.contains(&c_canon));
    assert!(app.state.marked_for_deletion.contains(&z_canon));
    assert_eq!(app.cached_exif.as_ref().map(|(p, _)| p.as_path()), Some(z_canon.as_path()));
    assert!(app.gps_map.get_marker_by_path(&c_canon).is_none());
    assert!(app.gps_map.get_marker_by_path(&z_canon).is_some());
    Ok(())
}

#[test]
fn flatten_refresh_follows_external_rename_by_file_id() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let sub = dir.path().join("sub");
    std::fs::create_dir(&sub)?;
    let c_path = sub.join("c.jpg");
    let h_path = sub.join("h.webp");
    let z_path = sub.join("z.jpg");
    std::fs::write(&c_path, b"img-c")?;
    std::fs::write(&h_path, b"img-h")?;
    let c_canon = c_path.canonicalize()?;
    let h_canon = h_path.canonicalize()?;

    let c_id = crate::fileops::get_file_key(&c_canon).ok_or("missing file id for c.jpg")?;
    let h_id = crate::fileops::get_file_key(&h_canon).ok_or("missing file id for h.webp")?;

    let (mut app, _rx) = make_test_app(dir.path(), true, vec![c_canon.clone(), h_canon.clone()])?;
    if let Some(group) = app.state.groups.first_mut() {
        if let Some(f0) = group.first_mut() {
            f0.unique_file_id = c_id;
        }
        if let Some(f1) = group.get_mut(1) {
            f1.unique_file_id = h_id;
        }
    }
    app.view_mode_sort = Some("name".to_string());
    app.state.current_file_idx = 0;

    // Rename externally: c.jpg -> z.jpg, then trigger flatten refresh (Ctrl+L).
    std::fs::rename(&c_canon, &z_path)?;
    let z_canon = z_path.canonicalize()?;
    app.handle_refresh_intent();

    // Poll until background flatten scan completes.
    let egui_ctx = egui::Context::default();
    let deadline = Instant::now() + Duration::from_secs(5);
    while app.dir_scan_rx.is_some() && Instant::now() < deadline {
        app.poll_dir_scan_results(&egui_ctx);
        thread::sleep(Duration::from_millis(10));
    }

    assert_eq!(app.state.current_file_idx, 1);
    assert_eq!(app.state.get_current_image_path().map(PathBuf::as_path), Some(z_canon.as_path()));
    Ok(())
}

#[test]
fn batch_rename_updates_groups_marks_and_tags() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let p_old = dir.path().join("img_old.jpg");
    let p_new = dir.path().join("img_new.jpg");
    let p_cat2 = dir.path().join("other.png");
    std::fs::write(&p_old, b"old-bytes")?;
    std::fs::write(&p_new, b"new-bytes")?;
    std::fs::write(&p_cat2, b"cat2-bytes")?;

    let (mut app, _rx) =
        make_test_app(dir.path(), false, vec![p_new.clone(), p_old.clone(), p_cat2.clone()])?;
    if let Some(group) = app.state.groups.first_mut() {
        if let Some(f0) = group.first_mut() {
            f0.modified = Timestamp::from_second(2000)?;
            f0.exif_timestamp = Some(2000);
        }
        if let Some(f1) = group.get_mut(1) {
            f1.modified = Timestamp::from_second(1000)?;
            f1.exif_timestamp = Some(1000);
        }
        if let Some(f2) = group.get_mut(2) {
            f2.modified = Timestamp::from_second(3000)?;
        }
    }

    // Tag p_new and p_old as category [1], and p_cat2 as category [2].
    // Also Space-mark p_old to verify marked_for_deletion migrates cleanly without being cleared.
    app.state.marked_for_deletion.insert(p_old.clone());
    app.toggle_rename_tag_path(&p_new, 1);
    app.toggle_rename_tag_path(&p_old, 1);
    app.toggle_rename_tag_path(&p_cat2, 2);

    if let Some(p) =
        app.batch_rename.prefix_for_bucket_mut(crate::gui::batch_rename::RenameBucket::Tag(1))
    {
        *p = "holiday".to_string();
    }
    if let Some(p) =
        app.batch_rename.prefix_for_bucket_mut(crate::gui::batch_rename::RenameBucket::Tag(2))
    {
        *p = "cover".to_string();
    }

    let plan = crate::gui::batch_rename::plan_batch_rename(
        &mut app.batch_rename,
        &app.state.groups,
        &app.state.marked_for_deletion,
        &app.stack_state,
    );
    assert!(plan.can_execute());
    app.perform_batch_rename(&plan);

    // Dialog stays open in result view after executing, with undo enabled.
    assert!(app.batch_rename.dialog_open);
    assert!(app.batch_rename.show_result_view);
    assert!(app.batch_rename.can_undo());

    let expected_1 = dir.path().join("holiday_1.jpg");
    let expected_2 = dir.path().join("holiday_2.jpg");
    let expected_3 = dir.path().join("cover_1.png");
    assert_eq!(std::fs::read(&expected_1)?, b"old-bytes");
    assert_eq!(std::fs::read(&expected_2)?, b"new-bytes");
    assert_eq!(std::fs::read(&expected_3)?, b"cat2-bytes");

    // Groups updated in place, tags cleared (default clear_tags_after_rename = true),
    // and Space-mark migrated to the new path.
    assert!(!app.batch_rename.has_any_tags());
    assert!(app.state.marked_for_deletion.contains(&expected_1));
    assert!(!app.state.marked_for_deletion.contains(&p_old));
    let group_paths: Vec<PathBuf> = app
        .state
        .groups
        .first()
        .map(|g| g.iter().map(|f| f.path.clone()).collect())
        .unwrap_or_default();
    assert_eq!(group_paths, vec![expected_2.clone(), expected_1.clone(), expected_3]);

    // Apply Auto-Fix Zero-Pad (2 digits) on top of the rename, then Undo all in one step!
    app.batch_rename.autofix_pad_mode = crate::gui::batch_rename::ZeroPadMode::Fixed(2);
    app.batch_rename.autofix_include_siblings = false;
    let pad_plan = crate::gui::batch_rename::plan_autofix_zeropad(&mut app.batch_rename);
    assert!(pad_plan.can_execute());
    app.perform_autofix_zeropad(&pad_plan);
    assert!(dir.path().join("holiday_01.jpg").exists());
    assert!(dir.path().join("holiday_02.jpg").exists());
    assert!(dir.path().join("cover_01.png").exists());

    // Undo reverses BOTH the zero-pad fix AND the original rename back to original filenames!
    app.perform_undo_batch_rename();
    assert_eq!(std::fs::read(&p_old)?, b"old-bytes");
    assert_eq!(std::fs::read(&p_new)?, b"new-bytes");
    assert_eq!(std::fs::read(&p_cat2)?, b"cat2-bytes");
    assert!(app.state.marked_for_deletion.contains(&p_old));
    Ok(())
}

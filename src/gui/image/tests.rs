use std::{
    path::PathBuf,
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};

use super::*;

#[test]
fn image_load_failure_classifies_read_errors() {
    let perm = ImageLoadFailure::from_read_error(&std::io::Error::new(
        std::io::ErrorKind::PermissionDenied,
        "permission denied",
    ));
    assert_eq!(perm.kind, ImageLoadFailureKind::PermissionDenied);
    assert!(perm.message.contains("Failed to read file:"));

    for kind in [
        std::io::ErrorKind::UnexpectedEof,
        std::io::ErrorKind::Interrupted,
        std::io::ErrorKind::WouldBlock,
    ] {
        let transient = ImageLoadFailure::from_read_error(&std::io::Error::new(kind, "io"));
        assert_eq!(transient.kind, ImageLoadFailureKind::Transient);
    }

    let missing = ImageLoadFailure::from_read_error(&std::io::Error::new(
        std::io::ErrorKind::NotFound,
        "no such file",
    ));
    assert_eq!(missing.kind, ImageLoadFailureKind::Permanent);
}

#[test]
fn image_load_failure_classifies_decode_errors() {
    for msg in [
        "Premature EOF while reading JPEG",
        "unexpected end of file",
        "image has 0 bytes",
        "empty input buffer",
        "truncated stream",
    ] {
        let failure = ImageLoadFailure::from_decode_error(msg.to_string());
        assert_eq!(failure.kind, ImageLoadFailureKind::Transient, "for message: {msg}");
    }

    let permanent = ImageLoadFailure::from_decode_error("Invalid JPEG header".to_string());
    assert_eq!(permanent.kind, ImageLoadFailureKind::Permanent);
}

#[cfg(unix)]
#[test]
fn loader_pool_reports_permission_denied_then_loads_after_chmod()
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
    let img_path = dir.path().join("sample.png");
    let img = image::RgbImage::from_pixel(2, 2, image::Rgb([10, 20, 30]));
    img.save(&img_path)?;

    let _guard = RestoreModeGuard { path: img_path.clone() };
    std::fs::set_permissions(&img_path, std::fs::Permissions::from_mode(0o000))?;

    // Root ignores mode 000 on Unix; skip the permission assertion in that environment.
    if std::fs::File::open(&img_path).is_ok() {
        return Ok(());
    }

    let gui_cfg = crate::configs::GuiConfig::default();
    let (tx, rx) = spawn_image_loader_pool(
        ImageLoaderConfig {
            use_thumbnails: false,
            content_key: [0u8; 32],
            palette: crate::db::PaletteConfig::from_gui_config(&gui_cfg),
            hdr: crate::db::HdrConfig::from_gui_config(&gui_cfg),
            pdf: crate::db::PdfConfig::default(),
            svg: crate::db::SvgConfig::default(),
        },
        Arc::new(AtomicBool::new(false)),
        Arc::new(DeepColorCaps::default()),
    );

    tx.send((img_path.clone(), 0, 0))?;
    let ((resp_path, _, _), result) = rx.recv_timeout(Duration::from_secs(5))?;
    assert_eq!(resp_path, img_path);
    match result {
        ImageLoadResult::Failed(failure) => {
            assert_eq!(failure.kind, ImageLoadFailureKind::PermissionDenied);
        },
        _ => return Err("expected PermissionDenied failure for mode 000 file".into()),
    }

    std::fs::set_permissions(&img_path, std::fs::Permissions::from_mode(0o644))?;
    tx.send((img_path.clone(), 0, 0))?;
    let ((resp_path, _, _), result) = rx.recv_timeout(Duration::from_secs(5))?;
    assert_eq!(resp_path, img_path);
    match result {
        ImageLoadResult::Loaded(_, dims, _, _, _, _) => {
            assert_eq!(dims, (2, 2));
        },
        ImageLoadResult::LoadedDeep { resolution, .. } => {
            assert_eq!(resolution, (2, 2));
        },
        ImageLoadResult::AnimatedLoaded { .. } => {
            return Err("unexpected AnimatedLoaded for static PNG".into());
        },
        ImageLoadResult::Failed(failure) => {
            return Err(format!("expected load success after chmod, got: {:?}", failure).into());
        },
    }

    Ok(())
}

#[test]
fn load_preview_thumbnail_downscales_and_preserves_aspect() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let img_path = dir.path().join("wide.png");
    let img = image::RgbImage::from_pixel(400, 200, image::Rgb([40, 120, 200]));
    img.save(&img_path)?;

    let thumb = load_preview_thumbnail(
        &img_path,
        100,
        crate::db::PdfConfig::default(),
        crate::db::SvgConfig::default(),
    )
    .map_err(std::io::Error::other)?;
    assert_eq!(thumb.resolution(), [100, 50]);
    Ok(())
}

#[test]
fn load_preview_thumbnail_decodes_svg() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let svg_path = dir.path().join("badge.svg");
    std::fs::write(
        &svg_path,
        br#"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 200 100">
            <rect width="200" height="100" fill="rgb(20,140,220)" />
        </svg>"#,
    )?;

    let thumb = load_preview_thumbnail(
        &svg_path,
        100,
        crate::db::PdfConfig::default(),
        crate::db::SvgConfig::default(),
    )
    .map_err(std::io::Error::other)?;
    assert_eq!(thumb.resolution(), [100, 50]);
    Ok(())
}

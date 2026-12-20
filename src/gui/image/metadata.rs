use std::path::Path;

use crate::{
    exif_types::{
        ExifValue, TAG_DERIVED_TIMESTAMP, TAG_GPS_LATITUDE, TAG_GPS_LONGITUDE, TAG_ORIENTATION,
    },
    gui::app::GuiApp,
    image_features::ImageFeatures,
};

#[derive(Debug, Clone, Copy)]
pub(in crate::gui) struct LoadedFileMeta {
    pub(in crate::gui) resolution: (u32, u32),
    pub(in crate::gui) orientation: u8,
    pub(in crate::gui) content_hash: [u8; 32],
    pub(in crate::gui) exif_timestamp: Option<i64>,
}

type UpdatedFileInfo = (u128, Option<geo::Point<f64>>, Option<i64>, bool);

pub(in crate::gui) fn update_file_metadata(
    app: &mut GuiApp,
    path: &Path,
    g_idx_hint: usize,
    f_idx_hint: usize,
    meta: LoadedFileMeta,
) {
    let LoadedFileMeta { resolution: (w, h), orientation, content_hash, exif_timestamp } = meta;

    // Helper to find and update the file in the group list
    // Returns Some((unique_file_id, gps_pos, exif_timestamp, changed)) if file was found
    let update_file = |file: &mut crate::FileMetadata| -> Option<UpdatedFileInfo> {
        if file.path == path {
            let mut changed = false;
            if file.resolution.is_none() {
                file.resolution = Some((w, h));
                changed = true;
            }
            // Always update orientation from loader - it knows the correct value
            // (e.g., for RAW full decode it's 1, for RAW thumbnails it's EXIF value)
            if file.orientation != orientation {
                file.orientation = orientation;
                changed = true;
            }
            // Update exif_timestamp if we have a new value and file doesn't have one
            if exif_timestamp.is_some() && file.exif_timestamp.is_none() {
                file.exif_timestamp = exif_timestamp;
                changed = true;
            }
            // Return the exif_timestamp to store in database (prefer new value if available)
            let ts_for_db = exif_timestamp.or(file.exif_timestamp);
            return Some((file.unique_file_id, file.gps_pos, ts_for_db, changed));
        }
        None
    };

    // Check current file first (fast path)
    let mut found_info: Option<UpdatedFileInfo> = None;

    // 1. FAST PATH: Check the hint provided by the background worker (O(1))
    if let Some(group) = app.state.groups.get_mut(g_idx_hint)
        && let Some(file) = group.get_mut(f_idx_hint)
    {
        found_info = update_file(file);
    }

    // 2. BACKUP FAST PATH: Check current active file just in case (O(1))
    if found_info.is_none()
        && let Some(group) = app.state.groups.get_mut(app.state.current_group_idx)
        && let Some(file) = group.get_mut(app.state.current_file_idx)
    {
        found_info = update_file(file);
    }

    // 3. SLOW PATH FALLBACK: Iterate all (O(N)) - Only hits if the list was sorted/mutated mid-load
    if found_info.is_none() {
        for group in &mut app.state.groups {
            for file in group {
                if let Some(info) = update_file(file) {
                    found_info = Some(info);
                    break;
                }
            }
            if found_info.is_some() {
                break;
            }
        }
    }

    // Persist to database if we found the file and something changed
    if let Some((unique_file_id, gps_pos, exif_timestamp, changed)) = found_info {
        if changed && let Some(ref db_tx) = app.db_tx {
            // Preserve existing EXIF and derived tags (such as PDQ quality) when updating metadata.
            let mut features = app
                .ctx
                .get_features(&content_hash)
                .ok()
                .flatten()
                .unwrap_or_else(|| ImageFeatures::new(w, h));
            features.width = w;
            features.height = h;

            // Add orientation if not default
            if orientation != 1 {
                features.insert_tag(TAG_ORIENTATION, ExifValue::Short(orientation as u16));
            }

            // Add GPS position if available
            if let Some(pos) = gps_pos {
                features.insert_tag(TAG_GPS_LATITUDE, ExifValue::Float(pos.y()));
                features.insert_tag(TAG_GPS_LONGITUDE, ExifValue::Float(pos.x()));
            }

            // Add timestamp if available
            if let Some(ts) = exif_timestamp {
                features.insert_tag(TAG_DERIVED_TIMESTAMP, ExifValue::Long64(ts));
            }

            // Use create_feature_update with ImageFeatures
            if let Some(update) = crate::db::create_feature_update(
                &app.ctx.meta_key,
                path,
                unique_file_id,
                content_hash,
                features,
            ) {
                let _ = db_tx.send(update);
                eprintln!(
                    "[DEBUG-UPDATE]   Sent DB update for {:?}: resolution={}x{}, orientation={}, exif_ts={:?}",
                    path.file_name().unwrap_or_default(),
                    w,
                    h,
                    orientation,
                    exif_timestamp,
                );
            }
        }
    } else {
        eprintln!(
            "[DEBUG-UPDATE]   FILE {:?} NOT FOUND in any group",
            path.file_name().unwrap_or_default()
        );
    }
}

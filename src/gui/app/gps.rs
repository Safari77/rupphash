use eframe::egui;
use geo::Point;

use super::GuiApp;
use crate::{FileMetadata, position};

impl GuiApp {
    /// Applies spatial sorting based on the GPS map's optimized path
    pub(in crate::gui) fn apply_location_sort(&mut self) {
        if self.state.groups.is_empty() {
            return;
        }

        // 1. Ensure map uses spatial optimization and rebuild the path
        self.gps_map.sort_by_exif_timestamp = false;
        self.gps_map.optimize_path();

        // 2. Save current selection to restore it after sorting
        let current_path = self.state.get_current_image_path().cloned();

        // 3. Sort groups using the map's optimized path_to_marker indices
        // Files without GPS data are pushed to the end (usize::MAX)
        for group in &mut self.state.groups {
            group.sort_by_key(|f| {
                self.gps_map.path_to_marker.get(&f.path).copied().unwrap_or(usize::MAX)
            });
        }

        if self.state.view_mode
            && let Some(group) = self.state.groups.first()
        {
            self.file_index =
                group.iter().enumerate().map(|(idx, f)| (f.unique_file_id, idx)).collect();
        }

        // 4. Restore selection index
        if let Some(path) = current_path
            && let Some(group) = self.state.groups.get(self.state.current_group_idx)
            && let Some(new_idx) = group.iter().position(|f| f.path == path)
        {
            self.state.current_file_idx = new_idx;
        }

        self.last_preload_pos = None;
        self.cache_dirty = true;
        self.state.selection_changed = true;
    }

    #[must_use]
    pub fn get_point(&self, name: &str) -> Option<Point<f64>> {
        self.ctx.locations.get(name).copied()
    }

    /// Helper to batch-process files and add them to the GPS map if they have coordinates.
    pub(super) fn ingest_gps_markers(&mut self, files: &[FileMetadata]) {
        for file in files {
            if let Some(pos) = file.gps_pos {
                self.gps_map.add_marker(file.path.clone(), pos.y(), pos.x(), file.exif_timestamp);
            }
        }
    }

    /// Get GPS coordinates for a file, using cache for O(1) access.
    /// Returns cached result if available, otherwise reads EXIF.
    /// Uses file_index for O(1) in-memory update when reading from EXIF.
    pub(in crate::gui) fn get_gps_coords(
        &mut self,
        path: &std::path::Path,
        content_hash: &[u8; 32],
        unique_file_id: Option<u128>,
    ) -> Option<(f64, f64)> {
        // Fast path: query the database using the content hash (only works if content_hash is non-zero)
        if *content_hash != [0u8; 32]
            && let Ok(Some(features)) = self.ctx.get_features(content_hash)
            && let Some(coords) = features.gps_pos()
        {
            // coords is geo::Point<f64>, y() = lat, x() = lon
            let lat = coords.y();
            let lon = coords.x();
            self.gps_map.add_marker(path.to_path_buf(), lat, lon, None);
            return Some((lat, lon));
        }

        // Slow fallback: Read EXIF directly from disk
        if let Some(exif) = crate::exif_extract::read_exif_data(path, None)
            && let Some((lat, lon)) = crate::exif_extract::extract_gps_lat_lon(&exif)
        {
            let exif_ts = crate::exif_extract::get_exif_timestamp(&exif);
            self.gps_map.add_marker(path.to_path_buf(), lat, lon, exif_ts);

            // O(1) update via file_index if unique_file_id provided
            if let Some(uid) = unique_file_id
                && let Some(&file_idx) = self.file_index.get(&uid)
                && let Some(group) = self.state.groups.first_mut()
                && let Some(file) = group.get_mut(file_idx)
            {
                file.gps_pos = Some(geo::Point::new(lon, lat));
            }

            return Some((lat, lon));
        }

        None
    }

    /// Get distance and bearing string from current image to selected location
    /// Returns None if no GPS data or no location selected
    /// Format: "image to home: 1919.99 km @ 88° E" or "home to image: 1919.99 km @ 279° W"
    pub(super) fn get_distance_to_location(&mut self) -> Option<String> {
        // Get current file's content_hash and unique_file_id
        let current_path = self.state.get_current_image_path()?.clone();
        let current_file = self
            .state
            .groups
            .get(self.state.current_group_idx)?
            .get(self.state.current_file_idx)?;
        let content_hash = current_file.content_hash;
        let unique_file_id = current_file.unique_file_id;

        // Get GPS coords for current file
        let (img_lat, img_lon) =
            self.get_gps_coords(&current_path, &content_hash, Some(unique_file_id))?;

        // Get selected location from config
        let (loc_name, loc_point) = self.gps_map.selected_location.as_ref()?;
        let loc_lat = loc_point.y();
        let loc_lon = loc_point.x();

        // Calculate distance and bearing based on direction toggle
        let (distance, bearing) = if self.gps_map.direction_to_image {
            // Location to image
            position::distance_and_bearing((loc_lat, loc_lon), (img_lat, img_lon))
        } else {
            // Image to location
            position::distance_and_bearing((img_lat, img_lon), (loc_lat, loc_lon))
        };

        // Format the result
        let dist_str = crate::gui::gps_map::format_distance(distance);
        let bearing_str = crate::gui::gps_map::format_bearing(bearing);
        let direction_str = if self.gps_map.direction_to_image {
            format!("{} to image", loc_name)
        } else {
            format!("image to {}", loc_name)
        };

        Some(format!("{}: {} @ {}", direction_str, dist_str, bearing_str))
    }

    /// Toggle the direction of distance/bearing display
    pub(super) fn toggle_distance_direction(&mut self) {
        self.gps_map.direction_to_image = !self.gps_map.direction_to_image;
    }

    pub(super) fn render_gps_map_panel(&mut self, ui: &mut egui::Ui, ctx: &egui::Context) {
        if !self.gps_map.visible {
            return;
        }
        let mut map_clicked_path: Option<std::path::PathBuf> = None;
        egui::Panel::right("gps_map_panel")
            .resizable(true)
            .default_size(400.0)
            .min_size(200.0)
            .show(ui, |ui| {
                ui.heading("GPS Map");
                ui.separator();

                // Provider selector dropdown
                ui.horizontal(|ui| {
                    ui.label("Provider:");
                    let current_provider = self.gps_map.provider_name.clone();
                    egui::ComboBox::from_id_salt("provider_selector")
                        .selected_text(&current_provider)
                        .show_ui(ui, |ui| {
                            for (name, url) in &self.ctx.map_providers {
                                let is_selected = current_provider == *name;
                                if ui.selectable_label(is_selected, name).clicked() {
                                    self.gps_map.set_provider(name.clone(), url.clone(), ctx);
                                    // Save selection to config
                                    let _ = self.ctx.save_map_selection(name);
                                }
                            }
                        });
                });

                // Location selector dropdown
                ui.horizontal(|ui| {
                    ui.label("Location:");
                    let current_loc = self
                        .gps_map
                        .selected_location
                        .as_ref()
                        .map(|(name, _)| name.clone())
                        .unwrap_or_else(|| "None".to_string());
                    egui::ComboBox::from_id_salt("location_selector")
                        .selected_text(&current_loc)
                        .show_ui(ui, |ui| {
                            if ui.selectable_label(current_loc == "None", "None").clicked() {
                                self.gps_map.selected_location = None;
                            }
                            for (name, point) in &self.ctx.locations {
                                let is_selected = self
                                    .gps_map
                                    .selected_location
                                    .as_ref()
                                    .is_some_and(|(n, _)| n == name);
                                if ui.selectable_label(is_selected, name).clicked() {
                                    self.gps_map.selected_location = Some((name.clone(), *point));
                                }
                            }
                        });
                });

                ui.separator();

                // Display movement info from previous image
                if let Some(ref move_text) = self.gps_map.move_text {
                    ui.horizontal(|ui| {
                        ui.spacing_mut().item_spacing.x = 4.0;
                        ui.label(egui::RichText::new("➡").color(egui::Color32::LIGHT_BLUE));
                        ui.label(
                            egui::RichText::new(move_text)
                                .strong()
                                .color(egui::Color32::LIGHT_BLUE),
                        );
                    });
                    ui.separator();
                }

                // Map area
                let map_rect = ui.available_rect_before_wrap();

                // Get current file's path for highlighting (works in both view mode and duplicate mode)
                let current_path = self
                    .state
                    .groups
                    .get(self.state.current_group_idx)
                    .and_then(|g| g.get(self.state.current_file_idx))
                    .map(|f| f.path.clone());

                // Collect search match paths when search mode is active
                let search_match_paths: Option<rustc_hash::FxHashSet<&std::path::Path>> =
                    if self.state.search_results.is_empty() {
                        None
                    } else {
                        Some(
                            self.state
                                .search_results
                                .iter()
                                .filter_map(|(g_idx, f_idx, _)| {
                                    self.state
                                        .groups
                                        .get(*g_idx)
                                        .and_then(|g| g.get(*f_idx))
                                        .map(|f| f.path.as_path())
                                })
                                .collect(),
                        )
                    };

                // Render the map
                map_clicked_path = crate::gui::gps_map::render_gps_map(
                    &mut self.gps_map,
                    ui,
                    map_rect,
                    current_path.as_deref(),
                    search_match_paths.as_ref(),
                );

                // Statistics
                ui.with_layout(egui::Layout::bottom_up(egui::Align::LEFT), |ui| {
                    ui.label(format!("Markers: {}", self.gps_map.markers.len()));
                });
            });

        // Handle map click navigation
        if let Some(clicked_path) = map_clicked_path {
            for (g_idx, group) in self.state.groups.iter().enumerate() {
                if let Some(f_idx) = group.iter().position(|file| file.path == clicked_path) {
                    self.state.current_group_idx = g_idx;
                    self.state.current_file_idx = f_idx;
                    self.dir_selection_idx = None;
                    self.state.selection_changed = true;
                    break;
                }
            }
        }
    }
}

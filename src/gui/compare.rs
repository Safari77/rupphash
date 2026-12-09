use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use eframe::egui;

/// Minimum and maximum amplification gain for GPU pixel-difference modes.
pub(super) const DIFF_GAIN_MIN: f32 = 1.0;
pub(super) const DIFF_GAIN_MAX: f32 = 16.0;
pub(super) const DIFF_GAIN_DEFAULT: f32 = 4.0;

/// Minimum and maximum blink frequency (full A/B cycles per second) for Blink Comparator.
pub(super) const BLINK_HZ_MIN: f32 = 0.5;
pub(super) const BLINK_HZ_MAX: f32 = 8.0;
pub(super) const BLINK_HZ_DEFAULT: f32 = 2.0;

/// Subtle perceptual noise floor (~3/255) so identical images and 1-bit dithering stay quiet.
pub(super) const DIFF_NOISE_THRESHOLD: f32 = 0.012;

/// Duration of the Switch Diff Pulse highlight before settling cleanly onto the target image.
pub(super) const PULSE_DURATION: Duration = Duration::from_millis(900);
/// Initial hold phase at full pulse intensity before easing out.
const PULSE_HOLD_SECS: f32 = 0.18;

/// GPU image-comparison highlight mode cycled with `Ctrl+2`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum DiffMode {
    #[default]
    Off,
    /// Brief auto-fading diff highlight triggered whenever switching images.
    SwitchPulse,
    /// Continuous amplified diff heatmap blended over a dimmed current image.
    HeatmapOverlay,
    /// Continuous amplified diff heatmap isolated on pure black.
    HeatmapIsolated,
    /// Automatic alternating blink between current and reference images.
    Blink,
}

impl DiffMode {
    pub(super) const ALL: [Self; 5] =
        [Self::Off, Self::SwitchPulse, Self::HeatmapOverlay, Self::HeatmapIsolated, Self::Blink];

    pub(super) const fn next(self) -> Self {
        match self {
            Self::Off => Self::SwitchPulse,
            Self::SwitchPulse => Self::HeatmapOverlay,
            Self::HeatmapOverlay => Self::HeatmapIsolated,
            Self::HeatmapIsolated => Self::Blink,
            Self::Blink => Self::Off,
        }
    }

    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::Off => "Off",
            Self::SwitchPulse => "Pulse",
            Self::HeatmapOverlay => "Heatmap",
            Self::HeatmapIsolated => "Isolated",
            Self::Blink => "Blink",
        }
    }

    pub(super) const fn full_name(self) -> &'static str {
        match self {
            Self::Off => "Off",
            Self::SwitchPulse => "Switch Diff Pulse",
            Self::HeatmapOverlay => "Diff Heatmap Overlay",
            Self::HeatmapIsolated => "Diff Heatmap Isolated",
            Self::Blink => "Blink Comparator",
        }
    }

    pub(super) const fn is_active(self) -> bool {
        !matches!(self, Self::Off)
    }

    pub(super) const fn uses_gain(self) -> bool {
        matches!(self, Self::SwitchPulse | Self::HeatmapOverlay | Self::HeatmapIsolated)
    }
}

/// Shader mode codes passed via `ImageUniform::diff_mode`.
pub(super) const SHADER_DIFF_OFF: f32 = 0.0;
pub(super) const SHADER_DIFF_PULSE: f32 = 1.0;
pub(super) const SHADER_DIFF_HEATMAP_OVERLAY: f32 = 2.0;
pub(super) const SHADER_DIFF_HEATMAP_ISOLATED: f32 = 3.0;
pub(super) const SHADER_DIFF_SHOW_REF: f32 = 4.0;

/// Result of toggling Reference `[A]` pin on the current image.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PinAction {
    Pinned,
    Unpinned,
}

/// Session state for A/B image comparison and GPU difference highlighting.
#[derive(Debug)]
pub(super) struct CompareState {
    pub(super) mode: DiffMode,
    /// Explicitly pinned Reference `[A]` image (`1` key or sidebar context menu).
    pub(super) pinned_a: Option<PathBuf>,
    /// Last non-A image paired with `pinned_a` so `2` toggles cleanly back and forth.
    pub(super) partner_b: Option<PathBuf>,
    /// Most recently viewed distinct image before the current one (auto Previous → Current).
    pub(super) last_viewed: Option<PathBuf>,
    /// Currently tracked selection path, used to detect any image switch uniformly.
    current_tracked: Option<PathBuf>,
    /// Amplification factor applied to `|A - B|` in Pulse and Heatmap modes.
    pub(super) gain: f32,
    /// Full A/B blink cycles per second in Blink Comparator mode.
    pub(super) blink_hz: f32,
    /// Start instant of the active Switch Diff Pulse fade-out.
    pulse_started_at: Option<Instant>,
    /// True after switching images in `SwitchPulse` mode until both textures are ready on GPU.
    pulse_pending_ready: bool,
    /// Phase origin for Blink Comparator alternation.
    blink_started_at: Instant,
    /// True while the user holds right-mouse on the image canvas to peek at the reference.
    pub(super) peek_a_held: bool,
}

impl Default for CompareState {
    fn default() -> Self {
        Self {
            mode: DiffMode::Off,
            pinned_a: None,
            partner_b: None,
            last_viewed: None,
            current_tracked: None,
            gain: DIFF_GAIN_DEFAULT,
            blink_hz: BLINK_HZ_DEFAULT,
            pulse_started_at: None,
            pulse_pending_ready: false,
            blink_started_at: Instant::now(),
            peek_a_held: false,
        }
    }
}

impl CompareState {
    /// Track the currently displayed image path and detect switches.
    ///
    /// Returns `true` when the active image changed to a different path.
    pub(super) fn observe_current(&mut self, current: Option<&Path>, now: Instant) -> bool {
        if self.current_tracked.as_deref() == current {
            return false;
        }

        if let Some(prev) = self.current_tracked.take()
            && current != Some(prev.as_path())
        {
            self.last_viewed = Some(prev);
        }

        if let Some(cur) = current {
            if let Some(ref pinned) = self.pinned_a
                && cur != pinned.as_path()
            {
                self.partner_b = Some(cur.to_path_buf());
            }
            self.current_tracked = Some(cur.to_path_buf());
        } else {
            self.current_tracked = None;
        }

        if self.mode == DiffMode::SwitchPulse && self.reference_for(current).is_some() {
            self.pulse_started_at = None;
            self.pulse_pending_ready = true;
        } else {
            self.pulse_started_at = None;
            self.pulse_pending_ready = false;
        }

        if self.mode == DiffMode::Blink {
            self.blink_started_at = now;
        }

        true
    }

    /// Resolve the comparison reference image for `current`.
    ///
    /// - When `[A]` is pinned and `current != A`, returns `A`.
    /// - When `[A]` is pinned and `current == A`, returns the paired partner `B` (or last viewed)
    ///   so toggling `2` back and forth compares the pair in both directions.
    /// - When nothing is pinned, returns the previously viewed image.
    pub(super) fn reference_for<'a>(&'a self, current: Option<&Path>) -> Option<&'a Path> {
        if let Some(ref pinned) = self.pinned_a {
            if current == Some(pinned.as_path()) {
                return self
                    .partner_b
                    .as_deref()
                    .or(self.last_viewed.as_deref())
                    .filter(|p| Some(*p) != current);
            }
            return Some(pinned.as_path());
        }

        self.last_viewed.as_deref().filter(|p| Some(*p) != current)
    }

    /// Resolve the jump target when the user presses `2` (Toggle A ↔ B).
    pub(super) fn toggle_target_for<'a>(&'a self, current: Option<&Path>) -> Option<&'a Path> {
        self.reference_for(current)
    }

    /// True if `path` is the pinned Reference `[A]`.
    pub(super) fn is_pinned_a(&self, path: &Path) -> bool {
        self.pinned_a.as_deref() == Some(path)
    }

    /// Pin `current` as Reference `[A]`, or unpin if `current` is already `[A]`.
    pub(super) fn toggle_pin_a(&mut self, current: &Path) -> PinAction {
        if self.pinned_a.as_deref() == Some(current) {
            self.pinned_a = None;
            self.partner_b = None;
            PinAction::Unpinned
        } else {
            // Preserve the old pinned image as partner_b when moving the pin so `2`
            // can still jump straight back to it.
            let old_pin = self.pinned_a.replace(current.to_path_buf());
            if let Some(old) = old_pin
                && old != current
            {
                self.partner_b = Some(old);
            } else if self.partner_b.as_deref() == Some(current) {
                self.partner_b = self.last_viewed.clone().filter(|p| p != current);
            }
            PinAction::Pinned
        }
    }

    /// Explicitly pin `path` as Reference `[A]` (used by context menu).
    pub(super) fn set_pin_a(&mut self, path: &Path) {
        if self.pinned_a.as_deref() == Some(path) {
            return;
        }
        let old_pin = self.pinned_a.replace(path.to_path_buf());
        if let Some(old) = old_pin
            && old != path
        {
            self.partner_b = Some(old);
        } else if self.partner_b.as_deref() == Some(path) {
            self.partner_b = self.last_viewed.clone().filter(|p| p != path);
        }
    }

    /// Clear Reference `[A]` pin and its paired partner.
    pub(super) fn clear_pin_a(&mut self) {
        self.pinned_a = None;
        self.partner_b = None;
    }

    /// Change the active diff mode and reset mode-specific timers cleanly.
    pub(super) fn set_mode(&mut self, mode: DiffMode, current: Option<&Path>, now: Instant) {
        self.mode = mode;
        match mode {
            DiffMode::SwitchPulse => {
                let has_ref = self.reference_for(current).is_some();
                self.pulse_started_at = None;
                self.pulse_pending_ready = has_ref;
            },
            DiffMode::Blink => {
                self.pulse_started_at = None;
                self.pulse_pending_ready = false;
                self.blink_started_at = now;
            },
            DiffMode::Off | DiffMode::HeatmapOverlay | DiffMode::HeatmapIsolated => {
                self.pulse_started_at = None;
                self.pulse_pending_ready = false;
            },
        }
    }

    /// Cycle to the next diff mode (`Ctrl+2`).
    pub(super) fn cycle_mode(&mut self, current: Option<&Path>, now: Instant) -> DiffMode {
        let next = self.mode.next();
        self.set_mode(next, current, now);
        next
    }

    /// Start the Switch Diff Pulse timer once both textures are ready on the GPU.
    ///
    /// Deferring the start until both images are uploaded ensures slow-decoding files (e.g. RAW)
    /// still display the full pulse highlight instead of timing out behind the loading spinner.
    pub(super) fn arm_pulse_if_pending(&mut self, now: Instant) {
        if self.mode == DiffMode::SwitchPulse && self.pulse_pending_ready {
            self.pulse_pending_ready = false;
            self.pulse_started_at = Some(now);
        }
    }

    /// True while a Switch Diff Pulse is waiting for textures or actively fading out.
    pub(super) fn is_pulse_active_or_pending(&self, now: Instant) -> bool {
        self.mode == DiffMode::SwitchPulse
            && (self.pulse_pending_ready || self.pulse_strength(now) > 0.0)
    }

    /// Current pulse opacity `[0.0, 1.0]` for `DiffMode::SwitchPulse`.
    ///
    /// Holds at full strength briefly so the eye locks onto changed pixels,
    /// then eases out quadratically to zero.
    pub(super) fn pulse_strength(&self, now: Instant) -> f32 {
        if self.mode != DiffMode::SwitchPulse {
            return 0.0;
        }
        if self.pulse_pending_ready {
            return 1.0;
        }
        let Some(started) = self.pulse_started_at else {
            return 0.0;
        };
        let elapsed = now.saturating_duration_since(started).as_secs_f32();
        let total = PULSE_DURATION.as_secs_f32();
        if elapsed >= total {
            return 0.0;
        }
        if elapsed <= PULSE_HOLD_SECS {
            return 1.0;
        }
        let fade_span = (total - PULSE_HOLD_SECS).max(f32::EPSILON);
        let t = ((elapsed - PULSE_HOLD_SECS) / fade_span).clamp(0.0, 1.0);
        let inv = 1.0 - t;
        inv * inv
    }

    /// Returns true during the reference-image phase of `DiffMode::Blink`.
    pub(super) fn blink_showing_ref(&self, now: Instant) -> bool {
        if self.mode != DiffMode::Blink {
            return false;
        }
        let hz = self.blink_hz.clamp(BLINK_HZ_MIN, BLINK_HZ_MAX);
        let half_period = 0.5 / hz;
        let elapsed = now.saturating_duration_since(self.blink_started_at).as_secs_f64();
        let step = (elapsed / f64::from(half_period)).floor() as u64;
        // Step 0 starts on current (B), step 1 shows reference (A), alternating cleanly.
        step % 2 == 1
    }

    /// Time remaining until the next Blink Comparator flip, for low-CPU repaint scheduling.
    pub(super) fn time_until_next_blink(&self, now: Instant) -> Duration {
        let hz = f64::from(self.blink_hz.clamp(BLINK_HZ_MIN, BLINK_HZ_MAX));
        let half_period = 0.5 / hz;
        let elapsed = now.saturating_duration_since(self.blink_started_at).as_secs_f64();
        let rem = half_period - (elapsed % half_period);
        Duration::from_secs_f64(rem.clamp(0.008, half_period))
    }

    /// True if `Esc` should clear compare state instead of quitting the app.
    pub(super) fn has_active_state(&self) -> bool {
        self.mode.is_active() || self.pinned_a.is_some()
    }

    /// Stepwise `Esc` cleanup: disables active diff mode first, then unpins `[A]`.
    pub(super) fn clear_on_escape(&mut self) -> Option<&'static str> {
        if self.mode.is_active() {
            self.mode = DiffMode::Off;
            self.pulse_started_at = None;
            self.pulse_pending_ready = false;
            Some("Diff mode disabled.")
        } else if self.pinned_a.is_some() {
            self.clear_pin_a();
            Some("Compare reference [A] unpinned.")
        } else {
            None
        }
    }

    /// Paths that should be protected from image/GPU cache eviction while comparing.
    pub(super) fn protected_cache_paths(&self) -> impl Iterator<Item = &Path> {
        self.pinned_a
            .as_deref()
            .into_iter()
            .chain(self.partner_b.as_deref())
            .chain(self.last_viewed.as_deref())
    }

    /// Keep all tracked paths consistent after a file rename.
    pub(super) fn sync_renamed_path(&mut self, old_path: &Path, new_path: &Path) {
        for slot in [
            &mut self.pinned_a,
            &mut self.partner_b,
            &mut self.last_viewed,
            &mut self.current_tracked,
        ] {
            if slot.as_deref() == Some(old_path) {
                *slot = Some(new_path.to_path_buf());
            }
        }
    }

    /// Clear any tracked paths that were deleted or moved out of the list.
    pub(super) fn sync_removed_paths(&mut self, removed: &HashSet<PathBuf>) {
        if removed.is_empty() {
            return;
        }
        for slot in [
            &mut self.pinned_a,
            &mut self.partner_b,
            &mut self.last_viewed,
            &mut self.current_tracked,
        ] {
            if slot.as_ref().is_some_and(|p| removed.contains(p)) {
                *slot = None;
            }
        }
    }

    /// Reset tracked paths when switching directories in view mode.
    pub(super) fn clear_paths(&mut self) {
        self.pinned_a = None;
        self.partner_b = None;
        self.last_viewed = None;
        self.current_tracked = None;
        self.pulse_started_at = None;
        self.pulse_pending_ready = false;
        self.peek_a_held = false;
    }
}

/// Compute aspect-preserving centered fit scale factors mapping current quad coordinates
/// `q ∈ [0, 1]²` into reference quad coordinates `q_ref = (q - 0.5) * fit_scale + 0.5`.
///
/// When both visual sizes share the same aspect ratio, returns `[1.0, 1.0]`.
/// When aspect ratios differ, the reference image is inscribed cleanly inside the current
/// frame without stretching, leaving out-of-range coordinates outside `[0, 1]` on the narrower axis.
pub(super) fn aspect_fit_scale(current_visual: egui::Vec2, ref_visual: egui::Vec2) -> [f32; 2] {
    if current_visual.x <= f32::EPSILON
        || current_visual.y <= f32::EPSILON
        || ref_visual.x <= f32::EPSILON
        || ref_visual.y <= f32::EPSILON
    {
        return [1.0, 1.0];
    }

    let cur_aspect = current_visual.x / current_visual.y;
    let ref_aspect = ref_visual.x / ref_visual.y;

    if !cur_aspect.is_finite() || !ref_aspect.is_finite() || cur_aspect <= 0.0 || ref_aspect <= 0.0
    {
        return [1.0, 1.0];
    }

    if (cur_aspect - ref_aspect).abs() <= 1e-4 {
        [1.0, 1.0]
    } else if ref_aspect > cur_aspect {
        // Reference is wider than current: fills width, letterboxed vertically.
        [1.0, ref_aspect / cur_aspect]
    } else {
        // Reference is taller/narrower than current: fills height, pillarboxed horizontally.
        [cur_aspect / ref_aspect, 1.0]
    }
}

/// Compact badge painted in the top-left of the image canvas during Peek A or Blink Comparator
/// so it is always unambiguous which image is currently visible.
pub(super) fn render_compare_canvas_badge(
    ui: &egui::Ui,
    available_rect: egui::Rect,
    tag: &str,
    path: &Path,
    accent: egui::Color32,
) {
    let filename = path.file_name().unwrap_or_default().to_string_lossy();
    let label_text = format!("{tag}  {filename}");
    let pos = egui::pos2(available_rect.min.x + 10.0, available_rect.min.y + 10.0);

    egui::Area::new(egui::Id::unique("phdupes_compare_canvas_badge"))
        .fixed_pos(pos)
        .order(egui::Order::Foreground)
        .interactable(false)
        .show(ui.ctx(), |ui| {
            egui::Frame::new()
                .fill(egui::Color32::from_rgba_unmultiplied(16, 20, 26, 215))
                .stroke(egui::Stroke::new(1.0, accent))
                .corner_radius(5.0)
                .inner_margin(egui::Margin::symmetric(8, 4))
                .show(ui, |ui| {
                    ui.label(
                        egui::RichText::new(label_text)
                            .size(11.5)
                            .strong()
                            .family(egui::FontFamily::Monospace)
                            .color(accent),
                    );
                });
        });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diff_mode_cycles_exhaustively_and_returns_to_off() {
        let mut mode = DiffMode::Off;
        let expected = [
            DiffMode::SwitchPulse,
            DiffMode::HeatmapOverlay,
            DiffMode::HeatmapIsolated,
            DiffMode::Blink,
            DiffMode::Off,
        ];
        for exp in expected {
            mode = mode.next();
            assert_eq!(mode, exp);
        }
    }

    #[test]
    fn automatic_previous_to_current_pairing_tracks_switches() {
        let now = Instant::now();
        let a = Path::new("/photos/a.jpg");
        let b = Path::new("/photos/b.jpg");
        let c = Path::new("/photos/c.jpg");

        let mut cmp = CompareState::default();
        assert!(cmp.observe_current(Some(a), now));
        assert_eq!(cmp.reference_for(Some(a)), None);

        // Switching to B pairs previous (A) -> current (B)
        assert!(cmp.observe_current(Some(b), now + Duration::from_millis(50)));
        assert_eq!(cmp.reference_for(Some(b)), Some(a));
        assert_eq!(cmp.toggle_target_for(Some(b)), Some(a));

        // Observing B again is a no-op
        assert!(!cmp.observe_current(Some(b), now + Duration::from_millis(100)));

        // Switching to C pairs previous (B) -> current (C)
        assert!(cmp.observe_current(Some(c), now + Duration::from_millis(150)));
        assert_eq!(cmp.reference_for(Some(c)), Some(b));
    }

    #[test]
    fn pinned_a_overrides_previous_and_toggles_cleanly_in_both_directions() {
        let now = Instant::now();
        let a = Path::new("/photos/a.jpg");
        let b = Path::new("/photos/b.jpg");
        let c = Path::new("/photos/c.jpg");

        let mut cmp = CompareState::default();
        cmp.observe_current(Some(a), now);
        assert_eq!(cmp.toggle_pin_a(a), PinAction::Pinned);

        // Navigate away to B, then C: reference stays pinned A
        cmp.observe_current(Some(b), now + Duration::from_millis(10));
        assert_eq!(cmp.reference_for(Some(b)), Some(a));

        cmp.observe_current(Some(c), now + Duration::from_millis(20));
        assert_eq!(cmp.reference_for(Some(c)), Some(a));
        assert_eq!(cmp.toggle_target_for(Some(c)), Some(a));

        // Toggle `2` jumps to A: now reference/toggle target flips to partner C
        cmp.observe_current(Some(a), now + Duration::from_millis(30));
        assert_eq!(cmp.reference_for(Some(a)), Some(c));
        assert_eq!(cmp.toggle_target_for(Some(a)), Some(c));

        // Unpinning while on A clears pin cleanly
        assert_eq!(cmp.toggle_pin_a(a), PinAction::Unpinned);
        assert!(!cmp.is_pinned_a(a));
    }

    #[test]
    fn switch_pulse_waits_for_gpu_ready_then_holds_and_fades_to_zero() {
        let t0 = Instant::now();
        let a = Path::new("/photos/a.jpg");
        let b = Path::new("/photos/b.jpg");

        let mut cmp = CompareState::default();
        cmp.observe_current(Some(a), t0);
        cmp.set_mode(DiffMode::SwitchPulse, Some(a), t0);
        assert_eq!(cmp.pulse_strength(t0), 0.0);

        // Switch to B; pulse stays pending until textures are armed on GPU
        let t_switch = t0 + Duration::from_millis(50);
        cmp.observe_current(Some(b), t_switch);
        assert!(cmp.is_pulse_active_or_pending(t_switch + Duration::from_secs(2)));
        assert!((cmp.pulse_strength(t_switch + Duration::from_secs(2)) - 1.0).abs() < 1e-6);

        // Arm once textures finish decoding (even 2s later)
        let t_ready = t_switch + Duration::from_secs(2);
        cmp.arm_pulse_if_pending(t_ready);

        // During hold phase: full strength
        assert!((cmp.pulse_strength(t_ready + Duration::from_millis(100)) - 1.0).abs() < 1e-6);
        // Mid fade: strictly between 0 and 1
        let mid = cmp.pulse_strength(t_ready + Duration::from_millis(540));
        assert!(mid > 0.0 && mid < 1.0, "expected mid fade in (0, 1), got {mid}");
        // After PULSE_DURATION: settled cleanly to 0
        assert_eq!(cmp.pulse_strength(t_ready + PULSE_DURATION + Duration::from_millis(1)), 0.0);
        assert!(
            !cmp.is_pulse_active_or_pending(t_ready + PULSE_DURATION + Duration::from_millis(1))
        );
    }

    #[test]
    fn repinning_a_preserves_old_pin_as_partner_b() {
        let now = Instant::now();
        let a = Path::new("/photos/a.jpg");
        let b = Path::new("/photos/b.jpg");

        let mut cmp = CompareState::default();
        cmp.observe_current(Some(a), now);
        assert_eq!(cmp.toggle_pin_a(a), PinAction::Pinned);

        cmp.observe_current(Some(b), now + Duration::from_millis(10));
        assert_eq!(cmp.toggle_pin_a(b), PinAction::Pinned);
        assert!(cmp.is_pinned_a(b));
        // Pressing `2` immediately after moving pin from A to B jumps back to A
        assert_eq!(cmp.toggle_target_for(Some(b)), Some(a));
    }

    #[test]
    fn blink_comparator_alternates_at_configured_frequency() {
        let t0 = Instant::now();
        let mut cmp = CompareState { blink_hz: 2.0, ..Default::default() };
        cmp.set_mode(DiffMode::Blink, None, t0);

        // At 2 Hz, half-period is 250ms: [0..250) -> current(false), [250..500) -> ref(true)
        assert!(!cmp.blink_showing_ref(t0 + Duration::from_millis(50)));
        assert!(cmp.blink_showing_ref(t0 + Duration::from_millis(300)));
        assert!(!cmp.blink_showing_ref(t0 + Duration::from_millis(550)));
        assert!(cmp.blink_showing_ref(t0 + Duration::from_millis(800)));
    }

    #[test]
    fn escape_clears_diff_mode_first_then_unpins_a() {
        let t0 = Instant::now();
        let a = Path::new("/photos/a.jpg");
        let mut cmp = CompareState::default();
        cmp.toggle_pin_a(a);
        cmp.set_mode(DiffMode::HeatmapOverlay, Some(a), t0);

        assert!(cmp.has_active_state());
        assert!(cmp.clear_on_escape().is_some());
        assert_eq!(cmp.mode, DiffMode::Off);
        assert!(cmp.is_pinned_a(a));

        assert!(cmp.has_active_state());
        assert!(cmp.clear_on_escape().is_some());
        assert!(!cmp.is_pinned_a(a));

        assert!(!cmp.has_active_state());
        assert!(cmp.clear_on_escape().is_none());
    }

    #[test]
    fn aspect_fit_scale_preserves_aspect_without_stretching() {
        // Same aspect ratio (different resolution 4000x3000 vs 2000x1500) -> 1:1 UV match
        assert_eq!(
            aspect_fit_scale(egui::vec2(4000.0, 3000.0), egui::vec2(2000.0, 1500.0)),
            [1.0, 1.0]
        );

        // Wider reference (2:1) inside square current (1:1) -> vertical letterbox scale 2.0
        let wide_in_sq = aspect_fit_scale(egui::vec2(1000.0, 1000.0), egui::vec2(2000.0, 1000.0));
        assert!((wide_in_sq[0] - 1.0).abs() < 1e-5);
        assert!((wide_in_sq[1] - 2.0).abs() < 1e-5);

        // Square reference (1:1) inside wide current (2:1) -> horizontal pillarbox scale 2.0
        let sq_in_wide = aspect_fit_scale(egui::vec2(2000.0, 1000.0), egui::vec2(1000.0, 1000.0));
        assert!((sq_in_wide[0] - 2.0).abs() < 1e-5);
        assert!((sq_in_wide[1] - 1.0).abs() < 1e-5);
    }

    #[test]
    fn sync_rename_and_removal_keep_compare_slots_valid() {
        let t0 = Instant::now();
        let a = PathBuf::from("/photos/a.jpg");
        let b = PathBuf::from("/photos/b.jpg");
        let a_renamed = PathBuf::from("/photos/a_new.jpg");

        let mut cmp = CompareState::default();
        cmp.observe_current(Some(&a), t0);
        cmp.toggle_pin_a(&a);
        cmp.observe_current(Some(&b), t0 + Duration::from_millis(10));

        cmp.sync_renamed_path(&a, &a_renamed);
        assert!(cmp.is_pinned_a(&a_renamed));
        assert_eq!(cmp.reference_for(Some(&b)), Some(a_renamed.as_path()));

        let mut removed = HashSet::new();
        removed.insert(a_renamed);
        cmp.sync_removed_paths(&removed);
        assert!(cmp.pinned_a.is_none());
    }
}

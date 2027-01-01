use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex as StdMutex};
use std::time::{Duration, Instant};

use anyhow::Result;
use futures_lite::StreamExt;
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use tracing::{debug, error, info, warn};
use zbus::message::Type;
use zbus::{Connection, MatchRule, MessageStream};

use crate::audio::{
    BitExactStatus, DEFAULT_FALLBACK_CHANNELS, LevelMeter, PcmBuffer, PcmRingBuffer, PcmSource,
    PcmSpec, SilenceTracker, negotiate_multi_pcm_spec, negotiate_pcm_spec, trim_silence_source,
};
use crate::config::{
    AutoFollowConfig, Config, MultiStreamLayout, OutputFormat, expand_path,
    normalize_auto_follow_list, normalize_manual_targets,
};
use crate::enrichment::{EnrichmentClient, PROVIDER_LRCLIB, TrackLookupQuery, write_lrc_sidecar};
#[cfg(test)]
use crate::index::render_track_path;
use crate::index::{
    EnrichmentRecord, RecordedIndex, file_exists_non_empty, now_unix, remove_recording,
    render_track_path_with_ext, unique_track_path_with_ext,
};
use rust_i18n::t;

use crate::ipc::{
    ClientId, IPC_CAPABILITIES, IncomingIpc, IpcCommand, IpcEmitter, IpcEvent, IpcMprisPlayerInfo,
    IpcNodeState, IpcPlaybackStatus, IpcPlayerState, IpcRecordedEntry, IpcTrackState,
    IpcVirtualSinkState, spawn_ipc_server,
};
use crate::mpris::{
    PlaybackStatus, PlayerSnapshot, TrackMetadata, find_active_player_bus, is_mpris_bus_name,
    is_player_playback_started_signal, list_mpris_players, matches_mpris_filter, mpris_short_name,
    pause_player, query_player_snapshot, query_players_snapshots, resolve_bus_pid,
    resolve_name_owner, set_mpris_volume,
};
use crate::pipewire::{
    ChannelSource, NodeState, PipeWireClockInfo, PipeWireGraphMonitor, PipeWireNode, PipeWirePort,
    PipeWireSink, PipeWireSnapshot, PwGraphEvent, PwGraphSnapshot, PwLoopbackProcess,
    PwMultiRecorderProcess, PwRecorderProcess, PwStreamEvent, build_channel_sources,
    clear_stream_route, enforce_node_unity_volume, evaluate_bit_exact_status, find_matching_node,
    find_matching_node_for_player, loopback_channel_positions, resolve_source_ports,
    route_stream_to_sink, set_clock_force_rate, wait_for_virtual_sink,
};
use crate::split_cmd;
use crate::tagger::{
    CoverArtCache, MultiStreamEncodingPlan, check_multi_stream_plan_requirements,
    encode_and_tag_audio_with_plan, fetch_cover_art, has_ffmpeg_in_path, resolve_multi_stream_plan,
    source_display_name,
};

/// A take with at most this much audio has just started: position resets and stops here are not user actions.
const JUST_STARTED_MS: u64 = 1500;

/// A position jump is a user seek unless it lands back at the start right after the
/// track began or ended (players emit a benign Seeked(0) there). While paused the expected
/// position drifts, so no jump counts; resume compares against the last known position instead.
fn is_seek(
    jump_us: i64,
    threshold_us: i64,
    pos_us: i64,
    at_track_edge: bool,
    paused: bool,
) -> bool {
    !paused && jump_us.abs() > threshold_us && !(pos_us <= 1_500_000 && at_track_edge)
}

/// Minimum continuous silence (ms) before reporting `stream_silent: true` in IPC track state.
pub const STREAM_SILENT_WARNING_MS: u64 = 2_000;

// Manual takes spool PCM to disk (see `manual_pcm_buffer`); this RAM cap (~512 MiB) only applies
// when the spool file cannot be created and the take falls back to an in-memory buffer.
const MAX_MANUAL_PCM_BYTES: usize = 512 * 1024 * 1024;

/// `(spool dir, auto spill threshold in MiB)` for the next take; set from config at startup and by
/// IPC `set_spool`. Global so every buffer constructor sees it without threading `Config` through.
static SPOOL_SETTINGS: LazyLock<std::sync::RwLock<(PathBuf, u64)>> =
    LazyLock::new(|| std::sync::RwLock::new(spool_settings_from(&Config::default())));

fn spool_settings_from(config: &Config) -> (PathBuf, u64) {
    (
        config.resolved_spool_dir(),
        config.audio.spool_threshold_mib,
    )
}

pub fn apply_spool_settings(config: &Config) {
    *SPOOL_SETTINGS.write().unwrap_or_else(|e| e.into_inner()) = spool_settings_from(config);
}

fn spool_settings() -> (PathBuf, u64) {
    SPOOL_SETTINGS
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

fn spool_dir() -> PathBuf {
    spool_settings().0
}

/// Clamps the spill threshold below `max_ram_bytes` so auto takes always spill before the RAM cap trips.
fn auto_spill_threshold_bytes(mib: u64, spec: &PcmSpec, max_ram_bytes: usize) -> usize {
    let requested = usize::try_from(mib.saturating_mul(1024 * 1024)).unwrap_or(usize::MAX);
    requested.min(max_ram_bytes.saturating_sub(spec.bytes_per_frame()))
}

/// Auto takes stay in RAM up to `audio.spool_threshold_mib`, then move to a disk spool (0 = never).
fn auto_pcm_buffer(spec: PcmSpec) -> PcmBuffer {
    match spool_settings() {
        (_, 0) => PcmBuffer::new(spec),
        (dir, mib) => {
            let bytes = auto_spill_threshold_bytes(mib, &spec, MAX_MANUAL_PCM_BYTES);
            PcmBuffer::with_spill(spec, bytes, dir)
        }
    }
}

/// IPC `set_spool` paths must be absolute; the directory is created if missing and must be writable
/// (an unusable dir would silently push manual takes back to the capped RAM buffer).
fn validate_spool_dir(dir: &str) -> Result<(), String> {
    if !Path::new(dir).is_absolute() {
        return Err("path must be absolute".to_string());
    }
    let probe = PcmSpec {
        sample_rate: 48_000,
        channels: 1,
        format: crate::audio::SampleFormat::S16,
        channel_positions: Vec::new(),
    };
    PcmBuffer::new_spooled(probe, Path::new(dir))
        .map(drop)
        .map_err(|err| err.to_string())
}

/// Applies and persists only accepted `set_spool` fields so omitted fields keep CLI overrides off
/// disk and rejected commands do not rewrite the config file. Returns `true` if anything changed.
fn apply_set_spool(
    config: &mut Config,
    config_path: &Path,
    emitter: Option<&IpcEmitter>,
    spool_dir: Option<Option<String>>,
    threshold_mib: Option<u64>,
) -> bool {
    let accepted_dir = match spool_dir.map(|d| d.map(|d| d.trim().to_string())) {
        Some(Some(dir)) => match validate_spool_dir(&dir) {
            Ok(()) => {
                config.audio.spool_dir = Some(dir.clone());
                Some(Some(dir))
            }
            Err(err) => {
                warn!(dir, error = %err, "Rejected spool_dir via IPC");
                if let Some(em) = emitter {
                    em.emit_error(t!("error.invalid_spool_dir", dir = dir, err = err));
                }
                None
            }
        },
        Some(None) => {
            config.audio.spool_dir = None;
            Some(None)
        }
        None => None,
    };
    if let Some(mib) = threshold_mib {
        config.audio.spool_threshold_mib = mib;
    }
    if accepted_dir.is_none() && threshold_mib.is_none() {
        return false;
    }
    persist_setting(config_path, "spool", emitter, |c| {
        if let Some(ref dir) = accepted_dir {
            c.audio.spool_dir = dir.clone();
        }
        if let Some(mib) = threshold_mib {
            c.audio.spool_threshold_mib = mib;
        }
    });
    info!(
        spool_dir = %config.resolved_spool_dir().display(),
        spool_threshold_mib = config.audio.spool_threshold_mib,
        "Updated spool settings via IPC; applies to the next take"
    );
    true
}

/// Removes crash leftovers (`.tmp-spool-*` older than `max_age`) from the top level of the spool
/// dir only: it is user-configurable, so the recursive `.tmp-*` output sweep is too broad here.
fn sweep_stale_spool_files(dir: &Path, max_age: Duration) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let stale = entry
            .file_name()
            .to_string_lossy()
            .starts_with(".tmp-spool-")
            && entry.metadata().is_ok_and(|md| {
                md.is_file()
                    && md
                        .modified()
                        .ok()
                        .and_then(|m| m.elapsed().ok())
                        .is_some_and(|age| age > max_age)
            });
        if stale && let Err(err) = std::fs::remove_file(entry.path()) {
            debug!(path = %entry.path().display(), error = %err, "Spool sweep failed removing file");
        }
    }
}

/// Manual takes have no length limit, so their PCM goes to a disk spool instead of RAM.
fn manual_pcm_buffer(spec: PcmSpec) -> PcmBuffer {
    let dir = spool_dir();
    match PcmBuffer::new_spooled(spec.clone(), &dir) {
        Ok(buf) => buf,
        Err(err) => {
            warn!(dir = %dir.display(), error = %err, "Cannot create PCM spool; buffering manual take in RAM");
            PcmBuffer::new(spec)
        }
    }
}

/// Auto takes with no track length buffer at most this long (~230 MB at 48 kHz f32 stereo).
const NO_LENGTH_BUFFER_LIMIT_MS: u64 = 10 * 60 * 1000;

/// Upper bounds for the pre-roll ring: `audio.pre_roll_ms` and its size in bytes.
pub const MAX_PRE_ROLL_MS: u64 = 5_000;
const MAX_PRE_ROLL_BYTES: u64 = 16 * 1024 * 1024;

/// A longer stall in the capture stream means the pre-roll no longer ends at "now".
const PRE_ROLL_MAX_GAP: Duration = Duration::from_millis(500);

/// Positions are refreshed every 1 s tick while playing; older ones can't predict a track end.
const PRE_ROLL_POSITION_MAX_AGE: Duration = Duration::from_secs(2);

/// Set once the daemon begins shutting down; pending saves skip network enrichment to finish in time.
static SHUTTING_DOWN: AtomicBool = AtomicBool::new(false);

static IN_FLIGHT_PATHS: LazyLock<StdMutex<HashSet<PathBuf>>> =
    LazyLock::new(|| StdMutex::new(HashSet::new()));

struct PathReservation(PathBuf);

impl PathReservation {
    fn reserve(path: PathBuf) -> Self {
        IN_FLIGHT_PATHS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(path.clone());
        Self(path)
    }

    #[cfg(test)]
    fn reserve_unique(config: &Config, meta: &TrackMetadata) -> (PathBuf, Self) {
        Self::reserve_unique_with_ext(config, meta, config.audio.format.extension())
    }

    fn reserve_unique_with_ext(
        config: &Config,
        meta: &TrackMetadata,
        ext: &str,
    ) -> (PathBuf, Self) {
        let mut guard = IN_FLIGHT_PATHS.lock().unwrap_or_else(|e| e.into_inner());
        let path = unique_track_path_with_ext(config, meta, ext, &guard);
        guard.insert(path.clone());
        (path.clone(), Self(path))
    }
}

impl Drop for PathReservation {
    fn drop(&mut self) {
        IN_FLIGHT_PATHS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.0);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InvalidationReason {
    Advertisement,
    Duplicate(PathBuf),
    IncompleteStart {
        offset_ms: u64,
        max_allowed_ms: u64,
    },
    SeekDetected {
        jump_ms: i64,
    },
    PausedMidTrack,
    VolumeAttenuated,
    PlaybackRateChanged {
        rate_milli: u32,
    },
    TooShort {
        captured_ms: u64,
        expected_ms: u64,
    },
    MissingMetadata,
    NotBitExact {
        detail: String,
    },
    StreamSilent {
        silent_ms: u64,
        no_audio_stream: bool,
    },
    SpoolWriteFailed,
}

impl std::fmt::Display for InvalidationReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // logs stay English, the panel gets localized() via IPC
        f.write_str(&self.localized("en"))
    }
}

impl InvalidationReason {
    pub fn localized(&self, locale: &str) -> String {
        let secs = |ms: i64| format_seconds(ms, locale);
        match self {
            Self::Advertisement => t!("reason.advertisement", locale = locale),
            Self::Duplicate(path) => t!("reason.duplicate", locale = locale, path = path.display()),
            Self::IncompleteStart {
                offset_ms,
                max_allowed_ms,
            } => t!(
                "reason.incomplete_start",
                locale = locale,
                offset = secs(*offset_ms as i64),
                max = secs(*max_allowed_ms as i64)
            ),
            Self::SeekDetected { jump_ms } if *jump_ms < 0 => t!(
                "reason.seek_back",
                locale = locale,
                amount = secs(jump_ms.abs())
            ),
            Self::SeekDetected { jump_ms } => t!(
                "reason.seek_forward",
                locale = locale,
                amount = secs(*jump_ms)
            ),
            Self::PausedMidTrack => t!("reason.paused", locale = locale),
            Self::VolumeAttenuated => t!("reason.volume", locale = locale),
            Self::PlaybackRateChanged { rate_milli } => t!(
                "reason.playback_rate",
                locale = locale,
                rate = decimal(*rate_milli as f64 / 1000.0, 2, locale)
            ),
            Self::TooShort {
                captured_ms,
                expected_ms,
            } => t!(
                "reason.too_short",
                locale = locale,
                captured = secs(*captured_ms as i64),
                expected = secs(*expected_ms as i64)
            ),
            Self::MissingMetadata => t!("reason.missing_metadata", locale = locale),
            Self::NotBitExact { detail } => {
                t!("reason.not_bit_exact", locale = locale, detail = detail)
            }
            Self::StreamSilent {
                no_audio_stream: true,
                ..
            } => t!("reason.stream_silent_no_audio", locale = locale),
            Self::StreamSilent {
                silent_ms,
                no_audio_stream: false,
            } => t!(
                "reason.stream_silent_pcm",
                locale = locale,
                duration = secs(*silent_ms as i64)
            ),
            Self::SpoolWriteFailed => t!("reason.spool_write_failed", locale = locale),
        }
        .into_owned()
    }
}

/// 1.25 -> "1.25" ("1,25" in German).
fn decimal(value: f64, places: usize, locale: &str) -> String {
    let s = format!("{value:.places$}");
    if locale.starts_with("de") {
        s.replace('.', ",")
    } else {
        s
    }
}

/// 3452 -> "3.5 s" ("3,5 s" in German), 186424 -> "3:06".
fn format_seconds(ms: i64, locale: &str) -> String {
    if ms < 60_000 {
        format!("{} s", decimal(ms as f64 / 1000.0, 1, locale))
    } else {
        let s = (ms + 500) / 1000;
        format!("{}:{:02}", s / 60, s % 60)
    }
}

#[derive(Debug)]
pub struct RecordingSession {
    pub meta: TrackMetadata,
    pub pcm: PcmBuffer,
    pub bit_exact: BitExactStatus,
    pub started_at: Instant,
    pub last_pcm_at: Option<Instant>,
    pub started_at_offset_ms: u64,
    pub invalidated: Option<InvalidationReason>,
    pub skip_buffering: bool,
    pub last_known_position_us: i64,
    pub last_position_at: Instant,
    pub manual: bool,
    pub has_mpris_metadata: bool,
    pub silence: SilenceTracker,
    pub custom_title: bool,
    pub sources: Vec<ChannelSource>,
    pub layout: Option<MultiStreamLayout>,
    pub unity_volume_enforced: Option<(u32, u32, Instant)>,
}

impl RecordingSession {
    pub fn new(
        meta: TrackMetadata,
        spec: PcmSpec,
        bit_exact: BitExactStatus,
        started_at_offset_ms: u64,
        position_us: i64,
        skip_reason: Option<InvalidationReason>,
        silence_threshold_db: f32,
    ) -> Self {
        let now = Instant::now();
        let skip_buffering = skip_reason.is_some();
        Self {
            meta,
            pcm: auto_pcm_buffer(spec),
            bit_exact,
            started_at: now,
            last_pcm_at: None,
            started_at_offset_ms,
            invalidated: skip_reason,
            skip_buffering,
            last_known_position_us: position_us,
            last_position_at: now,
            manual: false,
            has_mpris_metadata: true,
            silence: SilenceTracker::new(silence_threshold_db),
            custom_title: false,
            sources: Vec::new(),
            layout: None,
            unity_volume_enforced: None,
        }
    }

    #[cfg(test)]
    pub fn new_manual(
        meta: TrackMetadata,
        has_mpris_metadata: bool,
        spec: PcmSpec,
        bit_exact: BitExactStatus,
        silence_threshold_db: f32,
    ) -> Self {
        Self::new_manual_multi(
            meta,
            has_mpris_metadata,
            false,
            spec,
            bit_exact,
            silence_threshold_db,
            Vec::new(),
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_manual_multi(
        meta: TrackMetadata,
        has_mpris_metadata: bool,
        custom_title: bool,
        spec: PcmSpec,
        bit_exact: BitExactStatus,
        silence_threshold_db: f32,
        sources: Vec<ChannelSource>,
        layout: Option<MultiStreamLayout>,
    ) -> Self {
        let now = Instant::now();
        Self {
            meta,
            pcm: manual_pcm_buffer(spec),
            bit_exact,
            started_at: now,
            last_pcm_at: None,
            started_at_offset_ms: 0,
            invalidated: None,
            skip_buffering: false,
            last_known_position_us: 0,
            last_position_at: now,
            manual: true,
            has_mpris_metadata,
            silence: SilenceTracker::new(silence_threshold_db),
            custom_title,
            sources,
            layout,
            unity_volume_enforced: None,
        }
    }

    pub fn push_bytes(&mut self, bytes: &[u8]) {
        let before = self.pcm.len_bytes();
        if self.manual {
            self.pcm.push_bytes_capped(bytes, MAX_MANUAL_PCM_BYTES);
        } else if !self.skip_buffering && self.invalidated.is_none() {
            self.pcm.push_bytes(bytes);
            if self.pcm.write_failed() {
                self.invalidate(InvalidationReason::SpoolWriteFailed);
                return;
            }
        } else {
            return;
        }
        let pushed = self.pcm.len_bytes().saturating_sub(before);
        if pushed > 0 {
            self.last_pcm_at = Some(Instant::now());
            self.silence.analyze_chunk(&bytes[..pushed], &self.pcm.spec);
        }
    }

    pub fn live_silence_state(
        &self,
        silence_detection_enabled: bool,
        recording_enabled: bool,
        is_paused: bool,
        node_running: bool,
        has_active_capture: bool,
        now: Instant,
    ) -> (bool, u64) {
        if !silence_detection_enabled {
            return (false, 0);
        }
        if let Some(InvalidationReason::StreamSilent { silent_ms, .. }) = self.invalidated {
            return (true, silent_ms);
        }
        if !self.manual
            && (self.invalidated.is_some()
                || self.skip_buffering
                || !recording_enabled
                || is_paused)
        {
            return (false, 0);
        }

        let stream_active = node_running && has_active_capture;
        let silent_ms = if self.captured_ms() == 0 {
            let elapsed_ms = now.saturating_duration_since(self.started_at).as_millis() as u64;
            if !stream_active || elapsed_ms >= STREAM_SILENT_WARNING_MS {
                elapsed_ms
            } else {
                0
            }
        } else {
            let stall_ms = now
                .saturating_duration_since(self.last_pcm_at.unwrap_or(self.started_at))
                .as_millis() as u64;
            if !stream_active || stall_ms >= STREAM_SILENT_WARNING_MS {
                self.silence.continuous_silence_ms.saturating_add(stall_ms)
            } else {
                self.silence.continuous_silence_ms
            }
        };
        (silent_ms >= STREAM_SILENT_WARNING_MS, silent_ms)
    }

    pub fn is_at_manual_limit(&self) -> bool {
        self.manual && self.pcm.is_full(MAX_MANUAL_PCM_BYTES)
    }

    pub fn invalidate(&mut self, reason: InvalidationReason) {
        if self.manual {
            return;
        }
        if self.invalidated.is_none() {
            self.invalidated = Some(reason);
        }
        self.skip_buffering = true;
        self.pcm.clear_and_shrink();
    }

    /// Some players emit a Seeked near 0 for the finished track right before announcing the next one.
    /// Compares captured audio, which does not grow while paused, so a seek back after a long pause still counts.
    pub fn is_track_end(&self, grace_ms: u64) -> bool {
        grace_ms > 0
            && self.meta.length_us > 0
            && self.captured_ms().saturating_add(grace_ms) >= self.meta.duration_ms()
    }

    pub fn truncate_to_track_length(&mut self) {
        let frames = self
            .meta
            .duration_ms()
            .saturating_mul(self.pcm.spec.sample_rate as u64)
            / 1000;
        self.pcm.truncate_frames(frames);
    }

    pub fn captured_ms(&self) -> u64 {
        self.pcm.duration_ms()
    }

    pub fn just_started(&self) -> bool {
        self.captured_ms() <= JUST_STARTED_MS
    }

    /// Caps auto takes: repeat-one keeps the same session, so past the track length plus slack
    /// the take is either complete (keep it, drop further audio) or never will be (invalidate).
    pub fn exceeds_buffer_limit(&mut self, config: &Config) -> bool {
        self.exceeds_buffer_limit_with_ram_cap(config, MAX_MANUAL_PCM_BYTES)
    }

    fn exceeds_buffer_limit_with_ram_cap(&mut self, config: &Config, max_ram_bytes: usize) -> bool {
        let c = &config.completeness;
        // without a plausible length yet (0 or Chromium's i64::MAX livestream sentinel),
        // wait long enough for late mpris:length while keeping livestreams bounded
        let limit_ms = if self.meta.length_us == 0 || self.meta.length_us >= i64::MAX as u64 {
            NO_LENGTH_BUFFER_LIMIT_MS
        } else {
            self.meta
                .duration_ms()
                .saturating_add(c.duration_tolerance_ms)
                .saturating_add(c.track_end_grace_ms)
                .saturating_add(30_000)
        };
        if self.manual || (self.captured_ms() <= limit_ms && !self.pcm.is_full(max_ram_bytes)) {
            return false;
        }
        if let Err(reason) = validate_completeness(self, config) {
            self.invalidate(reason);
        } else {
            // Stream is still delivering audio; keep silence timeout from wiping the complete take.
            self.last_pcm_at = Some(Instant::now());
        }
        true
    }

    /// Drops what was captured so far; a stopped player that plays again starts the track from 0.
    pub fn restart_take(&mut self) {
        let now = Instant::now();
        self.pcm.clear();
        self.silence.reset();
        self.started_at = now;
        self.last_pcm_at = None;
        self.last_known_position_us = 0;
        self.last_position_at = now;
    }

    pub fn reset_spec(&mut self, spec: PcmSpec, bit_exact: BitExactStatus) {
        self.pcm = if self.manual {
            manual_pcm_buffer(spec)
        } else {
            auto_pcm_buffer(spec)
        };
        self.bit_exact = bit_exact;
        self.silence.reset();
        self.started_at = Instant::now();
        self.last_pcm_at = None;
    }
}

pub fn validate_completeness(
    session: &RecordingSession,
    config: &Config,
) -> std::result::Result<(), InvalidationReason> {
    if let Some(ref reason) = session.invalidated {
        return Err(reason.clone());
    }

    if !session.manual && session.pcm.write_failed() {
        return Err(InvalidationReason::SpoolWriteFailed);
    }

    if session.meta.is_advertisement() {
        return Err(InvalidationReason::Advertisement);
    }

    if session.meta.title.trim().is_empty() || session.meta.length_us == 0 {
        return Err(InvalidationReason::MissingMetadata);
    }

    if session.started_at_offset_ms > config.completeness.max_start_offset_ms {
        return Err(InvalidationReason::IncompleteStart {
            offset_ms: session.started_at_offset_ms,
            max_allowed_ms: config.completeness.max_start_offset_ms,
        });
    }

    if config.stream.bit_exact.strict && !session.bit_exact.is_verified() {
        return Err(InvalidationReason::NotBitExact {
            detail: session.bit_exact.summary(),
        });
    }

    let captured_ms = session.captured_ms();
    let expected_ms = session.meta.duration_ms();

    let min_ratio_ms = ((expected_ms as f64) * config.completeness.min_completion_ratio) as u64;
    let min_tol_ms = expected_ms.saturating_sub(config.completeness.duration_tolerance_ms);
    // a start up to max_start_offset_ms late is allowed, so don't also count it as a missing end
    let required_ms = min_ratio_ms
        .max(min_tol_ms)
        .saturating_sub(session.started_at_offset_ms);

    if captured_ms < required_ms {
        return Err(InvalidationReason::TooShort {
            captured_ms,
            expected_ms,
        });
    }

    let sd = &config.completeness.silence_detection;
    let min_audible_ratio = sd.effective_min_audible_ratio();
    if !session.manual
        && sd.enabled
        && (!session.silence.ever_audible || session.silence.audible_ratio() < min_audible_ratio)
    {
        let silent_ms = if !session.silence.ever_audible {
            captured_ms
        } else {
            captured_ms.saturating_sub(session.silence.audible_ms)
        };
        return Err(InvalidationReason::StreamSilent {
            silent_ms,
            no_audio_stream: false,
        });
    }

    Ok(())
}

/// Layer 1 silence check: invalidate automatic takes when no local PipeWire stream delivers
/// audio within `no_stream_timeout_ms` at track start (including corked/stalled streams or
/// missing `pw-record`), or when the stream disappears/stalls after bytes arrived (using
/// `max_leading_silence_ms` before audio begins, or `max_mid_track_silence_ms` mid-track).
fn check_no_audio_stream_timeout(
    session: &mut RecordingSession,
    config: &Config,
    recording_enabled: bool,
    is_paused: bool,
    current_pw_node: Option<&PipeWireNode>,
    has_active_capture: bool,
    now: Instant,
) -> bool {
    let sd = &config.completeness.silence_detection;
    if !sd.enabled
        || session.manual
        || !recording_enabled
        || session.skip_buffering
        || session.invalidated.is_some()
        || is_paused
    {
        return false;
    }

    let node_running = current_pw_node.is_some_and(|n| n.state == NodeState::Running);
    let stream_active = node_running && has_active_capture;

    if session.captured_ms() == 0 {
        if sd.no_stream_timeout_ms == 0 {
            return false;
        }
        let elapsed_ms = now
            .saturating_duration_since(session.started_at)
            .as_millis() as u64;
        if elapsed_ms >= sd.no_stream_timeout_ms {
            warn!(
                title = %session.meta.title,
                elapsed_ms,
                node_state = ?current_pw_node.map(|n| n.state),
                has_active_capture,
                "Invalidating take: no local PipeWire audio stream delivering PCM"
            );
            session.invalidate(InvalidationReason::StreamSilent {
                silent_ms: elapsed_ms,
                no_audio_stream: true,
            });
            return true;
        }
    } else {
        let limit_ms = if !session.silence.ever_audible {
            sd.max_leading_silence_ms
        } else {
            sd.max_mid_track_silence_ms
        };
        if limit_ms == 0 {
            return false;
        }
        let stall_ms = now
            .saturating_duration_since(session.last_pcm_at.unwrap_or(session.started_at))
            .as_millis() as u64;
        if stream_active && stall_ms < STREAM_SILENT_WARNING_MS.min(limit_ms) {
            return false;
        }
        let total_silent_ms = session
            .silence
            .continuous_silence_ms
            .saturating_add(stall_ms);
        if total_silent_ms >= limit_ms {
            warn!(
                title = %session.meta.title,
                stall_ms,
                silent_ms = total_silent_ms,
                ever_audible = session.silence.ever_audible,
                node_state = ?current_pw_node.map(|n| n.state),
                has_active_capture,
                "Invalidating take: local PipeWire audio stream disappeared/stalled"
            );
            session.invalidate(InvalidationReason::StreamSilent {
                silent_ms: total_silent_ms,
                no_audio_stream: true,
            });
            return true;
        }
    }

    false
}

/// Layer 2 silence check: invalidate automatic takes on prolonged leading or mid-track PCM silence.
fn check_live_pcm_silence(
    session: &mut RecordingSession,
    config: &Config,
    recording_enabled: bool,
    is_paused: bool,
) -> bool {
    let sd = &config.completeness.silence_detection;
    if !sd.enabled
        || session.manual
        || !recording_enabled
        || session.skip_buffering
        || session.invalidated.is_some()
        || is_paused
    {
        return false;
    }

    let limit_ms = if !session.silence.ever_audible {
        sd.max_leading_silence_ms
    } else {
        sd.max_mid_track_silence_ms
    };
    let silent_ms = session.silence.continuous_silence_ms;

    if limit_ms > 0 && silent_ms >= limit_ms {
        warn!(
            title = %session.meta.title,
            silent_ms,
            ever_audible = session.silence.ever_audible,
            "Invalidating take: PCM audio stream is silent"
        );
        session.invalidate(InvalidationReason::StreamSilent {
            silent_ms,
            no_audio_stream: false,
        });
        return true;
    }

    false
}

fn audit_bit_exact(
    config: &Config,
    node: Option<&PipeWireNode>,
    spec: &PcmSpec,
    clock: &PipeWireClockInfo,
) -> (Option<BitExactStatus>, Option<String>) {
    if !config.stream.bit_exact.audit && !config.stream.bit_exact.strict {
        return (None, None);
    }
    let Some(node) = node else {
        return (None, None);
    };
    let (status, detail) = evaluate_bit_exact_status(node, spec, clock);
    (Some(status), detail)
}

fn bit_exact_invalidation_detail(status: &BitExactStatus, detail: Option<&str>) -> String {
    detail
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| status.summary())
}

fn should_defer_strict_unverified(node: &PipeWireNode, status: &BitExactStatus) -> bool {
    matches!(status, BitExactStatus::Unverified) && node.state != NodeState::Running
}

fn update_session_bit_exact_on_poll(
    session: &mut RecordingSession,
    node: &PipeWireNode,
    effective_status: &BitExactStatus,
    detail_opt: Option<&str>,
    config: &Config,
    recording_enabled: bool,
) -> bool {
    if !(should_defer_strict_unverified(node, effective_status) && session.bit_exact.is_verified())
    {
        session.bit_exact = effective_status.clone();
    }

    if !session.manual
        && recording_enabled
        && config.stream.bit_exact.strict
        && !session.skip_buffering
        && !effective_status.is_verified()
        && !should_defer_strict_unverified(node, effective_status)
    {
        let detail = bit_exact_invalidation_detail(effective_status, detail_opt);
        warn!(
            title = %session.meta.title,
            status = %effective_status,
            detail = %detail,
            "Invalidating take: strict bit-exact verification failed"
        );
        session.invalidate(InvalidationReason::NotBitExact { detail });
        return true;
    }
    false
}

/// Grace window while a `pw-metadata` `clock.force-rate` change propagates through `pw-dump --monitor`.
const FORCED_CLOCK_PROPAGATION_GRACE: Duration = Duration::from_secs(2);

/// Grace window while a `wpctl set-volume 1.0` reset propagates through `pw-dump --monitor`.
const UNITY_VOLUME_PROPAGATION_GRACE: Duration = Duration::from_secs(2);

/// Shield against pre-propagation monitor frames right after `enforce_node_unity_volume` runs.
/// Clears once PipeWire reports unity volume (so later attenuation invalidates immediately)
/// or once the grace window expires.
fn check_unity_volume_propagation_grace(
    enforced: &mut Option<(u32, u32, Instant)>,
    node: &PipeWireNode,
    now: Instant,
) -> bool {
    if node.is_unity_volume() {
        *enforced = None;
        return false;
    }
    match *enforced {
        Some((node_id, serial, enforced_at))
            if node_id == node.id
                && serial == node.serial
                && now.saturating_duration_since(enforced_at) < UNITY_VOLUME_PROPAGATION_GRACE =>
        {
            true
        }
        _ => {
            *enforced = None;
            false
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ForcedClockRate {
    applied: u32,
    previous: u32,
    applied_at: Instant,
    confirmed: bool,
}

impl ForcedClockRate {
    fn new(applied: u32, previous: u32) -> Self {
        Self {
            applied,
            previous,
            applied_at: Instant::now(),
            confirmed: false,
        }
    }
}

/// Resolve the effective PipeWire clock from a graph snapshot while shielding against
/// pre-propagation monitor frames arriving right after `maybe_match_clock_rate` runs.
/// Once a `clock_changed == true` monitor frame arrives or the grace window expires,
/// the real graph clock is trusted unconditionally.
fn resolve_effective_clock(
    snapshot_clock: &PipeWireClockInfo,
    clock_changed: bool,
    forced_clock_rate: &mut Option<ForcedClockRate>,
    now: Instant,
) -> PipeWireClockInfo {
    let mut clock = snapshot_clock.clone();
    if let Some(forced) = forced_clock_rate.as_mut() {
        if clock_changed {
            forced.confirmed = true;
        } else if clock.force_rate != Some(forced.applied)
            && !forced.confirmed
            && now.saturating_duration_since(forced.applied_at) < FORCED_CLOCK_PROPAGATION_GRACE
        {
            clock.force_rate = Some(forced.applied);
        }
    }
    clock
}

fn sync_cached_graph_clock(
    cached_pw_graph: &mut Option<PwGraphSnapshot>,
    current_clock: &PipeWireClockInfo,
) {
    if let Some(snap) = cached_pw_graph.as_mut() {
        snap.clock.force_rate = current_clock.force_rate;
    }
}

/// Survives a crash so the next start can undo a clock.force-rate a dead run left behind.
/// One file per pid: the daemon and a manual `record` CLI may force the rate at the same time.
fn forced_clock_state_dir() -> Option<PathBuf> {
    dirs::state_dir().map(|d| d.join("pipewire-recorder"))
}

fn forced_clock_state_file(dir: &Path, pid: u32) -> PathBuf {
    dir.join(format!("forced_clock_rate.{pid}.json"))
}

fn save_forced_clock_state(path: &Path, previous: u32) -> std::io::Result<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    std::fs::write(
        path,
        serde_json::json!({ "previous": previous }).to_string(),
    )
}

fn load_forced_clock_state(path: &Path) -> Option<u32> {
    let v: serde_json::Value = serde_json::from_slice(&std::fs::read(path).ok()?).ok()?;
    v.get("previous")?
        .as_u64()
        .and_then(|n| u32::try_from(n).ok())
}

fn clear_forced_clock_state() {
    if let Some(dir) = forced_clock_state_dir() {
        let _ = std::fs::remove_file(forced_clock_state_file(&dir, std::process::id()));
    }
}

/// Inspect all `forced_clock_rate.<pid>.json` files in `dir`.
/// Returns `(oldest_dead_rate, dead_files)` only when no live process currently holds
/// an override, so recovery never overwrites an active recorder's clock rate.
fn plan_forced_clock_recovery(
    dir: &Path,
    is_alive: impl Fn(u32) -> bool,
) -> Option<(Option<u32>, Vec<PathBuf>)> {
    let entries = std::fs::read_dir(dir).ok()?;
    let mut dead: Vec<(std::time::SystemTime, PathBuf)> = Vec::new();
    for path in entries.flatten().map(|e| e.path()) {
        let Some(pid) = path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_prefix("forced_clock_rate.")?.strip_suffix(".json"))
            .and_then(|pid| pid.parse::<u32>().ok())
        else {
            continue;
        };
        if is_alive(pid) {
            return None;
        }
        let mtime = std::fs::metadata(&path)
            .and_then(|m| m.modified())
            .unwrap_or(std::time::UNIX_EPOCH);
        dead.push((mtime, path));
    }
    if dead.is_empty() {
        return None;
    }
    dead.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let rate = dead.iter().find_map(|(_, p)| load_forced_clock_state(p));
    let paths = dead.into_iter().map(|(_, p)| p).collect();
    Some((rate, paths))
}

async fn restore_clock_rate_left_by_crash() {
    let Some(dir) = forced_clock_state_dir() else {
        return;
    };
    let own_pid = std::process::id();
    let own_comm = crate::pipewire::proc_comm(own_pid);
    let alive = |pid: u32| {
        pid != own_pid && own_comm.is_some() && crate::pipewire::proc_comm(pid) == own_comm
    };
    let Some((rate, dead_paths)) = plan_forced_clock_recovery(&dir, alive) else {
        return;
    };
    if let Some(previous) = rate {
        if let Err(err) = set_clock_force_rate(previous).await {
            warn!(error = %err, "Failed restoring PipeWire clock.force-rate left by previous run");
            return;
        }
        info!(
            restored_rate = previous,
            "Restored PipeWire clock.force-rate left by previous run"
        );
    }
    for path in dead_paths {
        let _ = std::fs::remove_file(path);
    }
}

async fn maybe_match_clock_rate(
    config: &Config,
    node: &PipeWireNode,
    clock: &mut PipeWireClockInfo,
    forced_clock_rate: &mut Option<ForcedClockRate>,
    cached_pw_graph: Option<&mut PwGraphSnapshot>,
) -> bool {
    if !config.stream.bit_exact.match_clock_rate {
        return false;
    }
    let Some(target_rate) = node.native_rate.filter(|&r| r > 0) else {
        return false;
    };
    if clock.allows_rate(target_rate) || forced_clock_rate.is_some_and(|f| f.applied == target_rate)
    {
        return false;
    }
    let previous = forced_clock_rate
        .map(|f| f.previous)
        .unwrap_or_else(|| clock.force_rate.unwrap_or(0));
    match set_clock_force_rate(target_rate).await {
        Ok(()) => {
            info!(
                rate = target_rate,
                previous_rate = previous,
                "Temporarily set PipeWire clock.force-rate to match source stream rate"
            );
            if let Some(dir) = forced_clock_state_dir()
                && let Err(err) = save_forced_clock_state(
                    &forced_clock_state_file(&dir, std::process::id()),
                    previous,
                )
            {
                warn!(error = %err, "Failed persisting previous clock.force-rate");
            }
            *forced_clock_rate = Some(ForcedClockRate::new(target_rate, previous));
            clock.force_rate = Some(target_rate);
            if let Some(snap) = cached_pw_graph {
                snap.clock.force_rate = Some(target_rate);
            }
            true
        }
        Err(err) => {
            warn!(
                rate = target_rate,
                error = %err,
                "Failed setting PipeWire clock.force-rate"
            );
            false
        }
    }
}

async fn restore_clock_rate_with<F, Fut>(
    clock: &mut PipeWireClockInfo,
    forced_clock_rate: &mut Option<ForcedClockRate>,
    apply_rate: F,
) where
    F: FnOnce(u32) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let Some(state) = *forced_clock_rate else {
        return;
    };
    match apply_rate(state.previous).await {
        Ok(()) => {
            *forced_clock_rate = None;
            clock.force_rate = (state.previous > 0).then_some(state.previous);
            info!(
                applied_rate = state.applied,
                restored_rate = state.previous,
                "Restored PipeWire clock.force-rate"
            );
        }
        Err(err) => {
            warn!(
                applied_rate = state.applied,
                restored_rate = state.previous,
                error = %err,
                "Failed restoring PipeWire clock.force-rate; will retry"
            );
        }
    }
}

async fn maybe_restore_clock_rate(
    clock: &mut PipeWireClockInfo,
    forced_clock_rate: &mut Option<ForcedClockRate>,
    cached_pw_graph: Option<&mut PwGraphSnapshot>,
) -> bool {
    let was_forced = forced_clock_rate.is_some();
    restore_clock_rate_with(clock, forced_clock_rate, set_clock_force_rate).await;
    if was_forced && forced_clock_rate.is_none() {
        clear_forced_clock_state();
        if let Some(snap) = cached_pw_graph {
            snap.clock.force_rate = clock.force_rate;
        }
        return true;
    }
    false
}

fn desired_loopback_params(
    config: &Config,
    node: Option<&PipeWireNode>,
    existing: Option<(u16, Option<&[String]>)>,
) -> (Option<u32>, u16, Vec<String>) {
    // Only pin an explicit rate when configured; in "auto" mode return None so pw-loopback
    // follows PipeWire's graph clock with resample.disable=true and never respawns mid-track.
    let sample_rate = config.stream.sample_rate.value();
    let channels = config
        .stream
        .channels
        .value()
        .or_else(|| node.and_then(|n| n.native_channels).filter(|&c| c > 0))
        .or_else(|| existing.map(|(ch, _)| ch))
        .unwrap_or(DEFAULT_FALLBACK_CHANNELS)
        .max(1);
    let positions = node
        .filter(|n| n.channel_positions.len() == channels as usize)
        .map(|n| n.channel_positions.clone())
        .or_else(|| {
            existing
                .filter(|(ch, _)| *ch == channels)
                .and_then(|(_, pos)| pos.map(|p| p.to_vec()))
        })
        .unwrap_or_default();
    (sample_rate, channels, positions)
}

#[allow(clippy::too_many_arguments)]
fn should_respawn_loopback(
    is_alive: bool,
    current_rate: Option<u32>,
    current_channels: u16,
    current_positions: Option<&[String]>,
    desired_rate: Option<u32>,
    desired_channels: u16,
    desired_positions: Option<&[String]>,
    active_recording: bool,
) -> bool {
    if !is_alive {
        return true;
    }
    if active_recording {
        return false;
    }
    current_rate != desired_rate
        || current_channels != desired_channels
        || current_positions != desired_positions
}

/// Update `stream.bit_exact.strict`, re-run the bit-exact audit against current PipeWire state
/// (preventing false invalidations when `bit_exact.audit` was disabled), and invalidate an active
/// automatic take only when strict verification actually fails. Returns `true` if invalidated.
#[allow(clippy::too_many_arguments)]
fn apply_bit_exact_strict_update(
    config: &mut Config,
    enabled: bool,
    recording_enabled: bool,
    current_pw_node: Option<&PipeWireNode>,
    current_clock: &PipeWireClockInfo,
    bit_exact_status: &mut Option<BitExactStatus>,
    bit_exact_detail: &mut Option<String>,
    active_session: Option<&mut RecordingSession>,
) -> bool {
    config.stream.bit_exact.strict = enabled;
    if active_session
        .as_ref()
        .is_some_and(|s| s.manual && s.sources.len() > 1)
    {
        return false;
    }
    let spec = match active_session.as_ref() {
        Some(session) => session.pcm.spec.clone(),
        None => negotiate_pcm_spec(config, current_pw_node, Some(current_clock)),
    };
    let (st_opt, detail_opt) = audit_bit_exact(config, current_pw_node, &spec, current_clock);
    *bit_exact_status = st_opt.clone();
    *bit_exact_detail = detail_opt.clone();

    if let (Some(session), Some(node), Some(st)) =
        (active_session, current_pw_node, st_opt.as_ref())
    {
        return update_session_bit_exact_on_poll(
            session,
            node,
            st,
            detail_opt.as_deref(),
            config,
            recording_enabled,
        );
    }
    false
}

fn same_single_capture_spec(a: &PcmSpec, b: &PcmSpec) -> bool {
    a.same_capture_format(b)
        && loopback_channel_positions(a.channels, &a.channel_positions)
            == loopback_channel_positions(b.channels, &b.channel_positions)
}

enum ActivePwCapture {
    Single(PwRecorderProcess),
    Multi(PwMultiRecorderProcess),
}

impl ActivePwCapture {
    fn id(&self) -> u64 {
        match self {
            Self::Single(pw) => pw.capture_id(),
            Self::Multi(pw) => pw.capture_id(),
        }
    }

    fn spec(&self) -> &PcmSpec {
        match self {
            Self::Single(pw) => &pw.spec,
            Self::Multi(pw) => &pw.spec,
        }
    }

    fn sources(&self) -> &[ChannelSource] {
        match self {
            Self::Single(_) => &[],
            Self::Multi(pw) => &pw.sources,
        }
    }

    fn single_capture(&self) -> Option<(u64, &PcmSpec)> {
        match self {
            Self::Single(pw) => Some((pw.capture_id(), &pw.spec)),
            Self::Multi(_) => None,
        }
    }

    fn single_target_serial(&self) -> Option<u32> {
        match self {
            Self::Single(pw) => Some(pw.target_serial),
            Self::Multi(_) => None,
        }
    }

    fn matches_single(&self, serial: u32, spec: &PcmSpec) -> bool {
        matches!(self, Self::Single(pw) if pw.target_serial == serial && same_single_capture_spec(&pw.spec, spec))
    }

    async fn stop(self) {
        match self {
            Self::Single(pw) => pw.stop().await,
            Self::Multi(pw) => pw.stop().await,
        }
    }
}

/// Tracks per-client IPC `audio_levels` opt-in state across capture switches and stalled streams.
struct LiveLevelMeter {
    clients: HashMap<ClientId, Duration>,
    interval: Option<Duration>,
    meter: LevelMeter,
    window_start: Instant,
    capture_id: Option<u64>,
    sources: Vec<String>,
}

impl LiveLevelMeter {
    /// Floor above `pw-record`'s ~100 ms chunk cadence so normal jitter never trips idle.
    const MIN_STALE: Duration = Duration::from_millis(500);

    fn new(now: Instant) -> Self {
        Self {
            clients: HashMap::new(),
            interval: None,
            meter: LevelMeter::default(),
            window_start: now,
            capture_id: None,
            sources: Vec::new(),
        }
    }

    fn clamp_interval(interval_ms: Option<u64>) -> Duration {
        Duration::from_millis(interval_ms.unwrap_or(80).clamp(50, 1000))
    }

    fn recompute_interval(&mut self, now: Instant) {
        let next = self.clients.values().copied().min();
        if next != self.interval {
            let was_enabled = self.interval.is_some();
            self.interval = next;
            if next.is_none() || !was_enabled {
                self.reset(now);
            } else {
                self.window_start = now;
            }
        }
    }

    fn configure(
        &mut self,
        client_id: ClientId,
        enabled: bool,
        interval_ms: Option<u64>,
        now: Instant,
    ) {
        if enabled {
            self.clients
                .insert(client_id, Self::clamp_interval(interval_ms));
        } else {
            self.clients.remove(&client_id);
        }
        self.recompute_interval(now);
    }

    fn remove_client(&mut self, client_id: ClientId, now: Instant) {
        if self.clients.remove(&client_id).is_some() {
            self.recompute_interval(now);
        }
    }

    fn reset(&mut self, now: Instant) {
        self.meter = LevelMeter::default();
        self.window_start = now;
        self.capture_id = None;
        self.sources.clear();
    }

    fn floor_if_active(&mut self, now: Instant) -> Option<IpcEvent> {
        let channels = self.meter.channel_count();
        if channels == 0 {
            return None;
        }
        let ev = IpcEvent::idle_audio_levels(channels, &self.sources);
        self.reset(now);
        Some(ev)
    }

    /// Capture stopped or replaced by another capture: floor the old meters once.
    fn on_capture(&mut self, active_capture_id: Option<u64>, now: Instant) -> Option<IpcEvent> {
        if self.capture_id.is_some() && active_capture_id != self.capture_id {
            self.floor_if_active(now)
        } else {
            None
        }
    }

    fn on_chunk(
        &mut self,
        capture_id: u64,
        bytes: &[u8],
        spec: &PcmSpec,
        sources: &[ChannelSource],
        silence_threshold_db: f32,
        now: Instant,
    ) -> Option<IpcEvent> {
        let interval = self.interval?;
        if self.meter.channel_count() == 0 {
            self.capture_id = Some(capture_id);
            self.sources = sources.iter().map(|s| s.display_name.clone()).collect();
        }
        self.meter.analyze_chunk(bytes, spec);
        if now.duration_since(self.window_start) >= interval {
            let ev = IpcEvent::audio_levels(&self.meter, sources, silence_threshold_db, now);
            self.meter.next_window(now);
            self.window_start = now;
            Some(ev)
        } else {
            None
        }
    }

    /// Capture alive but no PCM arriving (and none queued in the channel): floor once.
    fn on_tick(&mut self, rx_empty: bool, now: Instant) -> Option<IpcEvent> {
        let interval = self.interval?;
        let stale_after = (interval * 2).max(Self::MIN_STALE);
        if rx_empty && now.duration_since(self.window_start) >= stale_after {
            self.floor_if_active(now)
        } else {
            None
        }
    }
}

/// Most recent audio of the running single-node capture, kept so a track whose `Playing`
/// arrives late can get back the intro that was already captured.
struct PreRoll {
    ring: PcmRingBuffer,
    /// Monotonic capture id: a respawn (even same node and format) must not splice old and new audio.
    capture_id: u64,
    /// When `pw-record`'s reader task received the newest buffered chunk.
    last_capture_at: Instant,
    /// Audio captured before this instant belongs to an earlier track (the predicted end of the
    /// last auto session seen while feeding), so it is never prepended to a new one, even when
    /// the player reports a stale position at the track change.
    track_end: Instant,
    /// Session (`started_at`) and position `track_end` was predicted from.
    track_pos: Option<(Instant, i64)>,
}

fn frames_duration(frames: u64, spec: &PcmSpec) -> Duration {
    Duration::from_micros(frames.saturating_mul(1_000_000) / spec.sample_rate.max(1) as u64)
}

/// `capture` is the running single-node capture as (capture id, spec); `None` for multi-stream.
/// `session` is the active session the chunk arrives during, if any; `paused` is whether playback
/// is currently paused/stopped.
fn feed_pre_roll(
    pre_roll: &mut Option<PreRoll>,
    pre_roll_ms: u64,
    capture: Option<(u64, &PcmSpec)>,
    session: Option<&RecordingSession>,
    paused: bool,
    bytes: &[u8],
    captured_at: Instant,
) {
    let Some((capture_id, spec)) = capture else {
        *pre_roll = None;
        return;
    };
    if pre_roll_ms == 0 {
        return;
    }
    let chunk_frames = (bytes.len() / spec.bytes_per_frame().max(1)) as u64;
    let chunk_start = captured_at
        .checked_sub(frames_duration(chunk_frames, spec))
        .unwrap_or(captured_at);
    let p = match pre_roll {
        // other process or a stall: buffered audio is not the lead-in of what plays now
        Some(p) if same_single_capture_spec(p.ring.spec(), spec) => {
            if p.capture_id != capture_id
                || captured_at.saturating_duration_since(p.last_capture_at) > PRE_ROLL_MAX_GAP
            {
                p.ring.clear();
                p.track_end = chunk_start;
                p.track_pos = None;
            }
            p
        }
        _ => {
            let bytes_per_sec = (spec.sample_rate as u64)
                .saturating_mul(spec.bytes_per_frame() as u64)
                .max(1);
            let max_ms = pre_roll_ms
                .min(MAX_PRE_ROLL_MS)
                .min(MAX_PRE_ROLL_BYTES.saturating_mul(1000) / bytes_per_sec);
            pre_roll.insert(PreRoll {
                ring: PcmRingBuffer::new(spec.clone(), max_ms),
                capture_id,
                last_capture_at: captured_at,
                track_end: chunk_start,
                track_pos: None,
            })
        }
    };
    p.ring.push(bytes);
    p.capture_id = capture_id;
    p.last_capture_at = captured_at;
    if let Some(s) = session {
        let pos = s.last_known_position_us;
        let pos_u64 = pos.max(0) as u64;
        let same_session_recent_end = p.track_pos.is_some_and(|(key, _)| {
            key == s.started_at
                && captured_at.saturating_duration_since(p.track_end)
                    <= Duration::from_millis(MAX_PRE_ROLL_MS)
        });
        let fresh_known_length = !paused
            && !s.manual
            && s.meta.length_us > 0
            && s.meta.length_us < i64::MAX as u64
            && captured_at.saturating_duration_since(s.last_position_at)
                <= PRE_ROLL_POSITION_MAX_AGE;
        if fresh_known_length && pos_u64 < s.meta.length_us {
            // Same session wrapped back near 0 (track change or repeat): keep the earlier end
            // until it ages past MAX_PRE_ROLL_MS so the new track's intro stays recoverable.
            let wrapped_to_start = same_session_recent_end
                && p.track_pos.is_some_and(|(_, last)| pos < last)
                && pos <= JUST_STARTED_MS as i64 * 1000;
            if !wrapped_to_start {
                let remaining_us = s.meta.length_us - pos_u64;
                p.track_end = s.last_position_at + Duration::from_micros(remaining_us);
                p.track_pos = Some((s.started_at, pos));
            }
        } else if fresh_known_length && same_session_recent_end {
            // Position reached or passed track length while the next track's metadata is still
            // late: keep the predicted end until it ages past MAX_PRE_ROLL_MS.
        } else {
            // End unknown (paused, stale position, no length, manual, or bogus short length):
            // nothing buffered so far is known to be from a later track.
            p.track_end = captured_at;
            p.track_pos = None;
        }
    }
}

/// The pre-roll if it belongs to the running `capture`, still ends near `at` and matches `spec`,
/// plus the ms of audio captured after its newest frame up to `at` (still queued, reaches the
/// session next) and the most it may give back: only audio captured after the previous track's end.
fn usable_pre_roll<'a>(
    pre_roll: Option<&'a PreRoll>,
    capture: Option<(u64, &PcmSpec)>,
    spec: &PcmSpec,
    at: Instant,
) -> Option<(&'a PreRoll, u64, u64)> {
    let (p, (capture_id, capture_spec)) = (pre_roll?, capture?);
    if p.capture_id != capture_id
        || at.saturating_duration_since(p.last_capture_at) > PRE_ROLL_MAX_GAP
        || !same_single_capture_spec(p.ring.spec(), capture_spec)
        || !same_single_capture_spec(p.ring.spec(), spec)
    {
        return None;
    }
    let in_flight_ms = at.saturating_duration_since(p.last_capture_at).as_millis() as u64;
    let max_ms = p
        .last_capture_at
        .saturating_duration_since(p.track_end)
        .as_millis() as u64;
    Some((p, in_flight_ms, max_ms))
}

/// How much of a late start `apply_pre_roll` would take off `started_at_offset_ms` at `at`
/// (0 when the ring is off, empty or belongs to another capture/format).
fn pre_roll_coverage_ms(
    pre_roll: Option<&PreRoll>,
    capture: Option<(u64, &PcmSpec)>,
    spec: &PcmSpec,
    pre_roll_ms: u64,
    at: Instant,
) -> u64 {
    let Some((p, in_flight_ms, max_ms)) = usable_pre_roll(pre_roll, capture, spec, at) else {
        return 0;
    };
    let (older, newer) = p.ring.tail(pre_roll_ms.min(max_ms));
    let frames = (older.len() + newer.len()) / spec.bytes_per_frame().max(1);
    match frames_duration(frames as u64, p.ring.spec()).as_millis() as u64 {
        0 => 0,
        buffered_ms => buffered_ms + in_flight_ms,
    }
}

/// Prepends the part of the track that played before its late `Playing` announcement at `at`.
fn apply_pre_roll(
    session: &mut RecordingSession,
    pre_roll: Option<&PreRoll>,
    capture: Option<(u64, &PcmSpec)>,
    pre_roll_ms: u64,
    at: Instant,
) {
    if pre_roll_ms == 0 || session.skip_buffering || session.invalidated.is_some() {
        return;
    }
    let Some((p, in_flight_ms, max_ms)) = usable_pre_roll(pre_roll, capture, &session.pcm.spec, at)
    else {
        return;
    };
    let want_ms = session
        .started_at_offset_ms
        .saturating_sub(in_flight_ms)
        .min(pre_roll_ms)
        .min(max_ms);
    let (older, newer) = p.ring.tail(want_ms);
    session.push_bytes(older);
    session.push_bytes(newer);
    let recovered_ms = session.captured_ms();
    if recovered_ms > 0 {
        session.started_at_offset_ms = session
            .started_at_offset_ms
            .saturating_sub(recovered_ms + in_flight_ms);
        info!(
            title = %session.meta.title,
            recovered_ms,
            "Prepended pre-roll audio to late-announced track"
        );
    } else if want_ms == 0
        && max_ms > 0
        && in_flight_ms > 0
        && !p.ring.tail(pre_roll_ms.min(max_ms)).0.is_empty()
    {
        session.started_at_offset_ms = session.started_at_offset_ms.saturating_sub(in_flight_ms);
    }
}

#[allow(clippy::too_many_arguments)]
async fn spawn_pw_record_for_node(
    config: &Config,
    node: &PipeWireNode,
    spec: PcmSpec,
    bit_exact: &BitExactStatus,
    active_pw: &mut Option<(ActivePwCapture, tokio::sync::mpsc::Receiver<PwStreamEvent>)>,
    emitter: Option<&IpcEmitter>,
    context_label: &str,
) -> bool {
    if let Some((old_pw, _)) = active_pw.take() {
        old_pw.stop().await;
    }
    if node.is_app_stream() && config.stream.enforce_unity_volume && !node.is_unity_volume() {
        let _ = enforce_node_unity_volume(node).await;
    }
    match PwRecorderProcess::spawn(node, spec.clone()).await {
        Ok((pw, rx)) => {
            info!(
                node_id = node.id,
                serial = node.serial,
                media_class = %node.media_class,
                source = %node.display_name(),
                rate = spec.sample_rate,
                channels = spec.channels,
                format = %spec.format,
                bit_exact = %bit_exact,
                "{context_label}"
            );
            *active_pw = Some((ActivePwCapture::Single(pw), rx));
            true
        }
        Err(err) => {
            error!("Failed to spawn pw-record ({context_label}): {}", err);
            if let Some(em) = emitter {
                em.emit_error(t!("error.start_pw_record", err = format!("{err:#}")));
            }
            false
        }
    }
}

fn same_track(a: &TrackMetadata, b: &TrackMetadata) -> bool {
    a.track_identity_key() == b.track_identity_key()
        && (a.title == b.title || a.title.trim().is_empty())
        && (a.length_us == b.length_us || a.length_us == 0)
}

fn check_session_playback_rate(session: &mut RecordingSession, snap: &PlayerSnapshot) -> bool {
    if session.manual {
        return false;
    }
    if snap.status == PlaybackStatus::Playing && !session.skip_buffering && !snap.is_unity_rate() {
        let rate = snap.rate.unwrap_or(1.0);
        let rate_milli = (rate.max(0.0) * 1000.0).round() as u32;
        warn!(
            title = %session.meta.title,
            rate,
            "Invalidating take: MPRIS playback rate != 1.0"
        );
        session.invalidate(InvalidationReason::PlaybackRateChanged { rate_milli });
        return true;
    }
    false
}

pub async fn run_daemon(config: Config, config_path: PathBuf, start_enabled: bool) -> Result<()> {
    run_daemon_with_transport(config, config_path, start_enabled, false).await
}

pub async fn run_daemon_ipc(
    config: Config,
    config_path: PathBuf,
    start_enabled: bool,
) -> Result<()> {
    run_daemon_with_transport(config, config_path, start_enabled, true).await
}

async fn run_daemon_with_transport(
    config: Config,
    config_path: PathBuf,
    start_enabled: bool,
    enable_stdio_ipc: bool,
) -> Result<()> {
    let socket_path = config
        .ipc
        .enable_socket
        .then(|| config.ipc.effective_socket_path());

    let (emitter, cmd_rx, _ipc_handle) = if enable_stdio_ipc || socket_path.is_some() {
        let (em, rx, handle) = spawn_ipc_server(enable_stdio_ipc, socket_path).await?;
        (Some(em), Some(rx), Some(handle))
    } else {
        (None, None, None)
    };

    run_daemon_inner(config, config_path, emitter, cmd_rx, start_enabled).await
}

fn report_persist_result<T>(res: Result<T>, setting: &str, emitter: Option<&IpcEmitter>) {
    if let Err(err) = res {
        warn!(error = %err, setting, "Failed persisting setting to config");
        if let Some(em) = emitter {
            em.emit_error(t!("error.save_config", err = format!("{err:#}")));
        }
    }
}

fn persist_setting(
    config_path: &Path,
    setting: &str,
    emitter: Option<&IpcEmitter>,
    update: impl FnOnce(&mut Config),
) {
    report_persist_result(
        Config::update_on_disk(config_path, update),
        setting,
        emitter,
    );
}

fn reload_index_if_present(index: &mut RecordedIndex, path: &Path) {
    if path.exists() {
        match RecordedIndex::load_strict(path) {
            Ok(disk_index) => *index = disk_index,
            Err(err) => warn!(
                path = %path.display(),
                error = %err,
                "Failed reloading recorded index before saving; using in-memory copy"
            ),
        }
    }
}

async fn emit_recent_tracks(emitter: &IpcEmitter, index: &Arc<Mutex<RecordedIndex>>, limit: usize) {
    let guard = index.lock().await;
    let total = guard.entries.len();
    let mut sorted: Vec<_> = guard.entries.iter().collect();
    sorted.sort_by_key(|a| std::cmp::Reverse(a.recorded_at_unix));
    let entries = sorted
        .into_iter()
        .take(limit)
        .map(IpcRecordedEntry::from)
        .collect();
    emitter.emit_direct(IpcEvent::RecentTracks { entries, total });
}

fn refresh_multi_stream_node_state(
    sources: &[ChannelSource],
    nodes: &[PipeWireNode],
) -> (Option<PipeWireNode>, bool) {
    let mut matched: Vec<PipeWireNode> = Vec::with_capacity(sources.len());
    for src in sources {
        if let Some(node) = nodes
            .iter()
            .find(|n| n.id == src.node_id && n.serial == src.serial)
            .cloned()
            .or_else(|| find_matching_node(nodes, &src.target))
        {
            matched.push(node);
        }
    }
    let any_running = matched.iter().any(|n| n.state == NodeState::Running);
    let representative = matched
        .iter()
        .find(|n| n.state == NodeState::Running)
        .or_else(|| matched.first())
        .cloned();
    (representative, any_running)
}

/// Snapshot summary of an MPRIS2 player used by the auto-follow selection policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AutoFollowCandidate {
    pub bus_name: String,
    pub status: PlaybackStatus,
}

/// Current daemon state consulted by the auto-follow selection policy.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AutoFollowState<'a> {
    pub current_bus: Option<&'a str>,
    pub manual_recording: bool,
    pub preferred_bus: Option<&'a str>,
}

/// Returns `true` when `bus_name` is permitted by `cfg.allowlist` and not excluded by `cfg.denylist`.
pub fn is_player_allowed_by_auto_follow(bus_name: &str, cfg: &AutoFollowConfig) -> bool {
    if !is_mpris_bus_name(bus_name) {
        return false;
    }
    if cfg
        .denylist
        .iter()
        .any(|entry| matches_mpris_filter(bus_name, entry))
    {
        return false;
    }
    let mut has_allow_entry = false;
    for entry in &cfg.allowlist {
        if entry.trim().is_empty() {
            continue;
        }
        has_allow_entry = true;
        if matches_mpris_filter(bus_name, entry) {
            return true;
        }
    }
    !has_allow_entry
}

/// Pure auto-follow player selection policy:
/// - Manual recordings pause auto-follow switching and keep `current_bus`.
/// - Candidates are filtered by `denylist` (always excluded) and `allowlist` (empty = any).
/// - Non-disruptive: if the currently followed player is still present, allowed, and `Playing`,
///   stay on it (protecting active recordings from being interrupted by another player).
/// - Switch to an allowed `Playing` player (preferring `preferred_bus` when multiple play) when
///   no player is followed or the currently followed player is paused/stopped/gone/disallowed.
/// - If no allowed player is `Playing`, keep the current player if it is still present and
///   allowed; otherwise return `None`.
pub fn select_auto_follow_player(
    candidates: &[AutoFollowCandidate],
    cfg: &AutoFollowConfig,
    state: AutoFollowState<'_>,
) -> Option<String> {
    if state.manual_recording {
        return state.current_bus.map(str::to_string);
    }

    let allowed: Vec<&AutoFollowCandidate> = candidates
        .iter()
        .filter(|c| is_player_allowed_by_auto_follow(&c.bus_name, cfg))
        .collect();

    let current = state
        .current_bus
        .and_then(|bus| allowed.iter().copied().find(|c| c.bus_name == bus));

    if let Some(cur) = current
        && cur.status == PlaybackStatus::Playing
    {
        return Some(cur.bus_name.clone());
    }

    if let Some(pref) = state.preferred_bus
        && let Some(c) = allowed
            .iter()
            .find(|c| c.bus_name == pref && c.status == PlaybackStatus::Playing)
    {
        return Some(c.bus_name.clone());
    }

    if let Some(playing) = allowed.iter().find(|c| c.status == PlaybackStatus::Playing) {
        return Some(playing.bus_name.clone());
    }

    current.map(|c| c.bus_name.clone())
}

/// Discover all allowed MPRIS2 players on the session bus and query their current snapshots.
pub async fn discover_auto_follow_candidates(
    conn: &Connection,
    cfg: &AutoFollowConfig,
) -> Result<(Vec<AutoFollowCandidate>, HashMap<String, PlayerSnapshot>)> {
    let buses: Vec<String> = list_mpris_players(conn)
        .await?
        .into_iter()
        .filter(|bus| is_player_allowed_by_auto_follow(bus, cfg))
        .collect();
    let snapshots = query_players_snapshots(conn, &buses).await;
    let mut candidates = Vec::with_capacity(snapshots.len());
    let mut by_bus = HashMap::with_capacity(snapshots.len());
    for snap in snapshots {
        candidates.push(AutoFollowCandidate {
            bus_name: snap.bus_name.clone(),
            status: snap.status.clone(),
        });
        by_bus.insert(snap.bus_name.clone(), snap);
    }
    Ok((candidates, by_bus))
}

fn resolve_auto_pw_node(
    config: &Config,
    pw_nodes: &[PipeWireNode],
    active_bus: Option<&str>,
    active_bus_pid: Option<u32>,
) -> Option<PipeWireNode> {
    if config.stream.auto_follow.enabled {
        let bus = active_bus?;
        let short_name = mpris_short_name(bus).unwrap_or(bus);
        find_matching_node_for_player(pw_nodes, short_name, active_bus_pid).cloned()
    } else {
        find_matching_node(pw_nodes, &config.stream.pipewire_target)
    }
}

fn drain_pw_monitor_into_cache(
    pw_monitor: &mut Option<PipeWireGraphMonitor>,
    cached_pw_graph: &mut Option<PwGraphSnapshot>,
    config: &Config,
    active_loopback: Option<&PwLoopbackProcess>,
    active_virtual_sink: &mut Option<PipeWireSink>,
    routed_stream: &mut Option<(u32, u32)>,
) {
    let Some(event) = pw_monitor.as_mut().and_then(|mon| mon.try_recv_latest()) else {
        return;
    };
    match event {
        PwGraphEvent::Updated(update) => {
            if config.stream.virtual_sink.enabled
                && (update.changes.sinks || update.changes.initial)
            {
                sync_virtual_sink_from_graph(
                    config,
                    &update.snapshot,
                    active_loopback,
                    active_virtual_sink,
                    routed_stream,
                );
            }
            *cached_pw_graph = Some(update.snapshot);
        }
        PwGraphEvent::Disconnected => {
            *cached_pw_graph = None;
            *active_virtual_sink = None;
            *routed_stream = None;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn switch_active_player(
    pw_monitor: &mut Option<PipeWireGraphMonitor>,
    conn: &Connection,
    config: &Config,
    recording_enabled: bool,
    index: &Arc<Mutex<RecordedIndex>>,
    index_path: &Path,
    art_cache: &Arc<Mutex<CoverArtCache>>,
    enrichment_client: &Arc<EnrichmentClient>,
    save_tasks: &mut JoinSet<()>,
    emitter: Option<&IpcEmitter>,
    cached_pw_graph: &mut Option<PwGraphSnapshot>,
    active_bus: &mut Option<String>,
    active_owner: &mut Option<String>,
    active_bus_pid: &mut Option<u32>,
    last_player: &mut Option<PlayerSnapshot>,
    active_session: &mut Option<RecordingSession>,
    active_pw: &mut Option<(ActivePwCapture, tokio::sync::mpsc::Receiver<PwStreamEvent>)>,
    pre_roll: &mut Option<PreRoll>,
    current_pw_node: &mut Option<PipeWireNode>,
    multi_any_source_running: &mut Option<bool>,
    current_clock: &mut PipeWireClockInfo,
    bit_exact_status: &mut Option<BitExactStatus>,
    bit_exact_detail: &mut Option<String>,
    forced_clock_rate: &mut Option<ForcedClockRate>,
    active_loopback: &mut Option<PwLoopbackProcess>,
    active_virtual_sink: &mut Option<PipeWireSink>,
    routed_stream: &mut Option<(u32, u32)>,
    paused_since: &mut Option<Instant>,
    new_bus: Option<String>,
    prefetched_snap: Option<PlayerSnapshot>,
) {
    if *active_bus == new_bus {
        return;
    }

    let old_bus = active_bus.take();
    let old_was_playing = last_player
        .as_ref()
        .is_some_and(|p| p.status == PlaybackStatus::Playing);

    if let Some((pw, _)) = active_pw.take() {
        pw.stop().await;
    }
    *pre_roll = None;
    *multi_any_source_running = None;

    if !active_session.as_ref().is_some_and(|s| s.manual)
        && let Some(session) = active_session.take()
    {
        maybe_finalize_session(
            session,
            config,
            index,
            index_path,
            art_cache,
            enrichment_client,
            save_tasks,
            emitter.cloned(),
        )
        .await;
    }

    if old_was_playing {
        pause_if_routed(conn, old_bus.as_deref(), routed_stream.is_some()).await;
    }
    if let Some((node_id, _)) = routed_stream.take()
        && let Err(err) = clear_stream_route(node_id).await
    {
        debug!(
            node_id,
            error = %err,
            "Failed clearing target.object route on player switch"
        );
    }
    maybe_restore_clock_rate(current_clock, forced_clock_rate, cached_pw_graph.as_mut()).await;

    *active_bus = new_bus;
    *active_owner = match active_bus.as_deref() {
        Some(bus) => resolve_name_owner(conn, bus).await.ok(),
        None => None,
    };
    *active_bus_pid = match active_bus.as_deref() {
        Some(bus) => resolve_bus_pid(conn, bus).await.ok(),
        None => None,
    };
    *last_player = None;
    *current_pw_node = None;
    *bit_exact_status = None;
    *bit_exact_detail = None;
    *paused_since = None;

    match active_bus.as_deref() {
        Some(bus) => info!(
            from = ?old_bus,
            to = %bus,
            pid = ?active_bus_pid,
            auto_follow = config.stream.auto_follow.enabled,
            "Switched active MPRIS player"
        ),
        None => info!(
            from = ?old_bus,
            auto_follow = config.stream.auto_follow.enabled,
            "Cleared active MPRIS player"
        ),
    }

    if (config.stream.auto_follow.enabled && active_bus.is_some())
        || (!config.stream.auto_follow.enabled && !config.stream.pipewire_target.trim().is_empty())
    {
        drain_pw_monitor_into_cache(
            pw_monitor,
            cached_pw_graph,
            config,
            active_loopback.as_ref(),
            active_virtual_sink,
            routed_stream,
        );
        if let Some(pw_snap) = resolve_cached_or_fetch_pw_graph(cached_pw_graph).await {
            *current_clock =
                resolve_effective_clock(&pw_snap.clock, false, forced_clock_rate, Instant::now());
            if let Some(node) = resolve_auto_pw_node(
                config,
                &pw_snap.nodes,
                active_bus.as_deref(),
                *active_bus_pid,
            ) {
                if config.stream.virtual_sink.enabled {
                    ensure_virtual_sink_running(
                        conn,
                        active_bus.as_deref(),
                        config,
                        Some(&node),
                        cached_pw_graph.as_ref(),
                        false,
                        active_loopback,
                        active_virtual_sink,
                        routed_stream,
                    )
                    .await;
                    if config.stream.virtual_sink.auto_route && node.is_app_stream() {
                        maybe_route_target_stream(
                            config,
                            &node,
                            active_virtual_sink,
                            routed_stream,
                        )
                        .await;
                    }
                }
                let spec = negotiate_pcm_spec(config, Some(&node), Some(current_clock));
                let (st, detail) = audit_bit_exact(config, Some(&node), &spec, current_clock);
                *bit_exact_status = st;
                *bit_exact_detail = detail;
                *current_pw_node = Some(node);
            }
        }
    }

    if let Some(bus) = active_bus.as_deref() {
        let snap = match prefetched_snap {
            Some(s) if s.bus_name == bus => Some(s),
            _ => query_player_snapshot(conn, bus).await.ok(),
        };
        if let Some(snap) = snap {
            *last_player = Some(snap.clone());
            handle_snapshot(
                conn,
                config,
                recording_enabled,
                index,
                index_path,
                art_cache,
                enrichment_client,
                save_tasks,
                emitter,
                *active_bus_pid,
                cached_pw_graph,
                current_pw_node,
                current_clock,
                bit_exact_status,
                bit_exact_detail,
                forced_clock_rate,
                active_pw,
                pre_roll.as_ref(),
                snap,
                active_session,
                paused_since,
            )
            .await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn evaluate_auto_follow(
    pw_monitor: &mut Option<PipeWireGraphMonitor>,
    conn: &Connection,
    config: &Config,
    recording_enabled: bool,
    index: &Arc<Mutex<RecordedIndex>>,
    index_path: &Path,
    art_cache: &Arc<Mutex<CoverArtCache>>,
    enrichment_client: &Arc<EnrichmentClient>,
    save_tasks: &mut JoinSet<()>,
    emitter: Option<&IpcEmitter>,
    cached_pw_graph: &mut Option<PwGraphSnapshot>,
    active_bus: &mut Option<String>,
    active_owner: &mut Option<String>,
    active_bus_pid: &mut Option<u32>,
    last_player: &mut Option<PlayerSnapshot>,
    active_session: &mut Option<RecordingSession>,
    active_pw: &mut Option<(ActivePwCapture, tokio::sync::mpsc::Receiver<PwStreamEvent>)>,
    pre_roll: &mut Option<PreRoll>,
    current_pw_node: &mut Option<PipeWireNode>,
    multi_any_source_running: &mut Option<bool>,
    current_clock: &mut PipeWireClockInfo,
    bit_exact_status: &mut Option<BitExactStatus>,
    bit_exact_detail: &mut Option<String>,
    forced_clock_rate: &mut Option<ForcedClockRate>,
    active_loopback: &mut Option<PwLoopbackProcess>,
    active_virtual_sink: &mut Option<PipeWireSink>,
    routed_stream: &mut Option<(u32, u32)>,
    paused_since: &mut Option<Instant>,
    preferred_bus: Option<&str>,
    preferred_sender: Option<&str>,
) {
    if !config.stream.auto_follow.enabled {
        return;
    }
    let manual_recording = active_session.as_ref().is_some_and(|s| s.manual);
    if manual_recording {
        return;
    }

    let Ok((candidates, mut snapshots)) =
        discover_auto_follow_candidates(conn, &config.stream.auto_follow).await
    else {
        return;
    };

    // Resolve unique sender -> well-known bus name only when multiple candidates are playing.
    let mut resolved_preferred: Option<String> = preferred_bus.map(str::to_string);
    if resolved_preferred.is_none()
        && let Some(sender) = preferred_sender
    {
        let playing_buses: Vec<&str> = candidates
            .iter()
            .filter(|c| c.status == PlaybackStatus::Playing)
            .map(|c| c.bus_name.as_str())
            .collect();
        if playing_buses.len() > 1 {
            for bus in playing_buses {
                if resolve_name_owner(conn, bus)
                    .await
                    .is_ok_and(|owner| owner == sender)
                {
                    resolved_preferred = Some(bus.to_string());
                    break;
                }
            }
        }
    }

    let desired = select_auto_follow_player(
        &candidates,
        &config.stream.auto_follow,
        AutoFollowState {
            current_bus: active_bus.as_deref(),
            manual_recording,
            preferred_bus: resolved_preferred.as_deref(),
        },
    );

    if desired != *active_bus {
        let prefetched = desired.as_ref().and_then(|bus| snapshots.remove(bus));
        switch_active_player(
            pw_monitor,
            conn,
            config,
            recording_enabled,
            index,
            index_path,
            art_cache,
            enrichment_client,
            save_tasks,
            emitter,
            cached_pw_graph,
            active_bus,
            active_owner,
            active_bus_pid,
            last_player,
            active_session,
            active_pw,
            pre_roll,
            current_pw_node,
            multi_any_source_running,
            current_clock,
            bit_exact_status,
            bit_exact_detail,
            forced_clock_rate,
            active_loopback,
            active_virtual_sink,
            routed_stream,
            paused_since,
            desired,
            prefetched,
        )
        .await;
    }
}

/// Reconcile the active player & PipeWire target after toggling `auto_follow`, updating its
/// allowlist, or exiting a manual recording (during which mode changes were deferred).
#[allow(clippy::too_many_arguments)]
async fn reconcile_active_player_after_mode_or_manual(
    pw_monitor: &mut Option<PipeWireGraphMonitor>,
    conn: &Connection,
    config: &Config,
    recording_enabled: bool,
    index: &Arc<Mutex<RecordedIndex>>,
    index_path: &Path,
    art_cache: &Arc<Mutex<CoverArtCache>>,
    enrichment_client: &Arc<EnrichmentClient>,
    save_tasks: &mut JoinSet<()>,
    emitter: Option<&IpcEmitter>,
    cached_pw_graph: &mut Option<PwGraphSnapshot>,
    active_bus: &mut Option<String>,
    active_owner: &mut Option<String>,
    active_bus_pid: &mut Option<u32>,
    last_player: &mut Option<PlayerSnapshot>,
    active_session: &mut Option<RecordingSession>,
    active_pw: &mut Option<(ActivePwCapture, tokio::sync::mpsc::Receiver<PwStreamEvent>)>,
    pre_roll: &mut Option<PreRoll>,
    current_pw_node: &mut Option<PipeWireNode>,
    multi_any_source_running: &mut Option<bool>,
    current_clock: &mut PipeWireClockInfo,
    bit_exact_status: &mut Option<BitExactStatus>,
    bit_exact_detail: &mut Option<String>,
    forced_clock_rate: &mut Option<ForcedClockRate>,
    active_loopback: &mut Option<PwLoopbackProcess>,
    active_virtual_sink: &mut Option<PipeWireSink>,
    routed_stream: &mut Option<(u32, u32)>,
    paused_since: &mut Option<Instant>,
) {
    if active_session.as_ref().is_some_and(|s| s.manual) {
        return;
    }

    if config.stream.auto_follow.enabled {
        let prev_bus = active_bus.clone();
        evaluate_auto_follow(
            pw_monitor,
            conn,
            config,
            recording_enabled,
            index,
            index_path,
            art_cache,
            enrichment_client,
            save_tasks,
            emitter,
            cached_pw_graph,
            active_bus,
            active_owner,
            active_bus_pid,
            last_player,
            active_session,
            active_pw,
            pre_roll,
            current_pw_node,
            multi_any_source_running,
            current_clock,
            bit_exact_status,
            bit_exact_detail,
            forced_clock_rate,
            active_loopback,
            active_virtual_sink,
            routed_stream,
            paused_since,
            None,
            None,
        )
        .await;
        if *active_bus != prev_bus {
            // `switch_active_player` already reconciled the new player and PipeWire node.
            return;
        }
        if let Some(bus) = active_bus.as_deref()
            && active_bus_pid.is_none()
        {
            *active_bus_pid = resolve_bus_pid(conn, bus).await.ok();
        }
    } else {
        // Auto-follow disabled: reconcile cleanly against configured static mpris_player / pipewire_target.
        let static_bus = if config.stream.mpris_player.trim().is_empty() {
            None
        } else {
            find_active_player_bus(conn, &config.stream.mpris_player)
                .await
                .ok()
                .flatten()
        };
        if static_bus != *active_bus {
            switch_active_player(
                pw_monitor,
                conn,
                config,
                recording_enabled,
                index,
                index_path,
                art_cache,
                enrichment_client,
                save_tasks,
                emitter,
                cached_pw_graph,
                active_bus,
                active_owner,
                active_bus_pid,
                last_player,
                active_session,
                active_pw,
                pre_roll,
                current_pw_node,
                multi_any_source_running,
                current_clock,
                bit_exact_status,
                bit_exact_detail,
                forced_clock_rate,
                active_loopback,
                active_virtual_sink,
                routed_stream,
                paused_since,
                static_bus,
                None,
            )
            .await;
            return;
        }
    }

    // Active MPRIS bus stayed the same: re-resolve the PipeWire node under the current mode and
    // tear down any mismatched capture/take so we never mix two streams into one recording.
    drain_pw_monitor_into_cache(
        pw_monitor,
        cached_pw_graph,
        config,
        active_loopback.as_ref(),
        active_virtual_sink,
        routed_stream,
    );
    if let Some(pw_snap) = resolve_cached_or_fetch_pw_graph(cached_pw_graph).await {
        *current_clock =
            resolve_effective_clock(&pw_snap.clock, false, forced_clock_rate, Instant::now());
        let new_node = resolve_auto_pw_node(
            config,
            &pw_snap.nodes,
            active_bus.as_deref(),
            *active_bus_pid,
        );
        let new_route_key = new_node.as_ref().map(|n| (n.id, n.serial));
        if routed_stream.is_some() && *routed_stream != new_route_key {
            if last_player
                .as_ref()
                .is_some_and(|p| p.status == PlaybackStatus::Playing)
            {
                pause_if_routed(conn, active_bus.as_deref(), true).await;
            }
            if let Some((node_id, _)) = routed_stream.take() {
                let _ = clear_stream_route(node_id).await;
            }
        }
        let pw_matches_new = new_node.as_ref().is_some_and(|node| {
            active_pw
                .as_ref()
                .is_some_and(|(pw, _)| pw.single_target_serial() == Some(node.serial))
        });
        let capture_mismatched = active_pw.is_some() && !pw_matches_new;
        if capture_mismatched {
            if let Some((pw, _)) = active_pw.take() {
                pw.stop().await;
            }
            *pre_roll = None;
            maybe_restore_clock_rate(current_clock, forced_clock_rate, cached_pw_graph.as_mut())
                .await;
        }
        if (capture_mismatched || new_node.is_none())
            && !active_session.as_ref().is_some_and(|s| s.manual)
            && let Some(session) = active_session.take()
        {
            maybe_finalize_session(
                session,
                config,
                index,
                index_path,
                art_cache,
                enrichment_client,
                save_tasks,
                emitter.cloned(),
            )
            .await;
            *paused_since = None;
        }
        if let Some(ref node) = new_node {
            if config.stream.virtual_sink.enabled
                && config.stream.virtual_sink.auto_route
                && node.is_app_stream()
            {
                maybe_route_target_stream(config, node, active_virtual_sink, routed_stream).await;
            }
            let spec = negotiate_pcm_spec(config, Some(node), Some(current_clock));
            let (st, detail) = audit_bit_exact(config, Some(node), &spec, current_clock);
            *bit_exact_status = st;
            *bit_exact_detail = detail;
        } else {
            *bit_exact_status = None;
            *bit_exact_detail = None;
        }
        *current_pw_node = new_node;
    }
}

fn check_polled_snapshot_health(
    config: &Config,
    recording_enabled: bool,
    is_manual: bool,
    paused_since: Option<Instant>,
    snap: &PlayerSnapshot,
    active_session: Option<&mut RecordingSession>,
) {
    if is_manual || !recording_enabled {
        return;
    }
    let Some(session) = active_session else {
        return;
    };

    if config.stream.enforce_unity_volume
        && let Some(vol) = snap.volume
        && (vol - 1.0).abs() > 0.015
        && !session.skip_buffering
    {
        warn!(
            title = %session.meta.title,
            volume = vol,
            "Invalidating take: MPRIS player volume attenuated below 100%"
        );
        session.invalidate(InvalidationReason::VolumeAttenuated);
    }

    check_session_playback_rate(session, snap);

    if snap.status == PlaybackStatus::Playing {
        let elapsed_us = session.last_position_at.elapsed().as_micros() as i64;
        let expected_us = session.last_known_position_us + elapsed_us;
        if is_seek(
            snap.position_us - expected_us,
            2_500_000,
            snap.position_us,
            session.just_started() || session.is_track_end(config.completeness.track_end_grace_ms),
            paused_since.is_some(),
        ) {
            warn!(
                title = %session.meta.title,
                "Invalidating take: playback position discontinuity detected"
            );
            session.invalidate(InvalidationReason::SeekDetected {
                jump_ms: (snap.position_us - expected_us) / 1000,
            });
        } else if paused_since.is_none() {
            session.last_known_position_us = snap.position_us;
            session.last_position_at = Instant::now();
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn emit_snapshot_if_changed(
    emitter: Option<&IpcEmitter>,
    last_emitted: &mut Option<IpcEvent>,
    config: &Config,
    recording_enabled: bool,
    capturing: bool,
    active_bus: Option<&str>,
    last_player: Option<&PlayerSnapshot>,
    current_pw_node: Option<&PipeWireNode>,
    multi_any_source_running: Option<bool>,
    bit_exact_status: Option<&BitExactStatus>,
    bit_exact_detail: Option<&str>,
    active_virtual_sink: Option<&PipeWireSink>,
    routed_stream: Option<(u32, u32)>,
    active_session: Option<&RecordingSession>,
    paused_since: Option<Instant>,
    index: &Arc<Mutex<RecordedIndex>>,
) {
    let Some(emitter) = emitter else { return };
    let index_count = index.lock().await.entries.len();
    let node_running = multi_any_source_running
        .unwrap_or_else(|| current_pw_node.is_some_and(|n| n.state == NodeState::Running));
    let silence_detection_enabled = config.completeness.silence_detection.enabled;
    let active_mpris_player = config
        .stream
        .auto_follow
        .enabled
        .then(|| active_bus.and_then(mpris_short_name).map(str::to_string))
        .flatten();
    let event = IpcEvent::Snapshot {
        capabilities: IPC_CAPABILITIES.iter().map(|s| (*s).to_string()).collect(),
        recording_enabled,
        manual_recording: active_session.as_ref().is_some_and(|s| s.manual),
        manual_targets: config.manual.default_targets.clone(),
        manual_layout: config.manual.layout,
        capturing,
        output_dir: config.resolved_output_dir().to_string_lossy().to_string(),
        output_format: config.audio.format,
        bitrate_kbps: config.audio.bitrate_kbps,
        mpris_player: config.stream.mpris_player.clone(),
        pipewire_target: config.stream.pipewire_target.clone(),
        auto_follow_enabled: config.stream.auto_follow.enabled,
        auto_follow_allowlist: config.stream.auto_follow.allowlist.clone(),
        active_mpris_player,
        enforce_unity_volume: config.stream.enforce_unity_volume,
        bit_exact_strict: config.stream.bit_exact.strict,
        bit_exact_status: bit_exact_status.cloned(),
        bit_exact_detail: bit_exact_detail.map(str::to_string),
        silence_detection_enabled,
        track_end_grace_ms: config.completeness.track_end_grace_ms,
        pre_roll_ms: config.audio.pre_roll_ms,
        spool_dir: config.audio.spool_dir.clone(),
        spool_threshold_mib: config.audio.spool_threshold_mib,
        language: rust_i18n::locale().to_string(),
        enrichment_enabled: config.enrichment.enabled,
        musicbrainz: config.enrichment.musicbrainz,
        lrclib: config.enrichment.lrclib,
        deezer_itunes: config.enrichment.deezer_itunes,
        player: last_player.map(IpcPlayerState::from),
        pw_node: current_pw_node.map(IpcNodeState::from),
        virtual_sink: IpcVirtualSinkState {
            enabled: config.stream.virtual_sink.enabled,
            active: active_virtual_sink.is_some(),
            sink_name: config.stream.virtual_sink.sink_name.clone(),
            playback_name: config.stream.virtual_sink.playback_name.clone(),
            playback_node_name: config.stream.virtual_sink.playback_node_name(),
            routed: routed_stream.is_some(),
        },
        track: active_session.map(|s| {
            IpcTrackState::from_session(
                s,
                recording_enabled,
                paused_since.is_some(),
                node_running,
                capturing,
                silence_detection_enabled,
            )
        }),
        index_count,
    };

    if last_emitted.as_ref() != Some(&event) {
        emitter.emit(event.clone());
        *last_emitted = Some(event);
    }
}

async fn run_daemon_inner(
    mut config: Config,
    config_path: PathBuf,
    emitter: Option<IpcEmitter>,
    mut cmd_rx: Option<tokio::sync::mpsc::UnboundedReceiver<IncomingIpc>>,
    mut recording_enabled: bool,
) -> Result<()> {
    config.audio.pre_roll_ms = config.audio.pre_roll_ms.min(MAX_PRE_ROLL_MS);
    let conn = Connection::session().await?;
    let index_path = config.resolved_index_path();
    let initial_index = RecordedIndex::load(&index_path)?;
    let index = Arc::new(Mutex::new(initial_index));
    let art_cache = Arc::new(Mutex::new(CoverArtCache::default()));
    let enrichment_client = Arc::new(EnrichmentClient::new());

    apply_spool_settings(&config);
    let sweep_dir = config.resolved_output_dir();
    let spool_sweep_dir = spool_dir();
    tokio::spawn(async move {
        crate::tagger::sweep_stale_temp_files(&sweep_dir, Duration::from_secs(3600)).await;
        sweep_stale_spool_files(&spool_sweep_dir, Duration::from_secs(3600));
    });

    info!(
        config = %config_path.display(),
        output_dir = %config.resolved_output_dir().display(),
        mpris_player = %config.stream.mpris_player,
        pipewire_target = %config.stream.pipewire_target,
        auto_follow_enabled = config.stream.auto_follow.enabled,
        trim_silence = config.audio.trim_silence,
        silence_detection_enabled = config.completeness.silence_detection.enabled,
        enforce_unity_volume = config.stream.enforce_unity_volume,
        virtual_sink_enabled = config.stream.virtual_sink.enabled,
        enrichment_enabled = config.enrichment.enabled,
        recording_enabled,
        "Started pipewire-recorder daemon"
    );

    let mpris_rule = MatchRule::builder()
        .msg_type(Type::Signal)
        .path("/org/mpris/MediaPlayer2")?
        .build();
    let mut mpris_stream = MessageStream::for_match_rule(mpris_rule, &conn, None).await?;

    let dbus_rule = MatchRule::builder()
        .msg_type(Type::Signal)
        .interface("org.freedesktop.DBus")?
        .member("NameOwnerChanged")?
        .build();
    let mut dbus_stream = MessageStream::for_match_rule(dbus_rule, &conn, None).await?;

    let mut initial_auto_snap: Option<PlayerSnapshot> = None;
    let mut active_bus: Option<String> = if config.stream.auto_follow.enabled {
        match discover_auto_follow_candidates(&conn, &config.stream.auto_follow).await {
            Ok((candidates, mut snaps)) => {
                let picked = select_auto_follow_player(
                    &candidates,
                    &config.stream.auto_follow,
                    AutoFollowState::default(),
                );
                if let Some(ref bus) = picked {
                    initial_auto_snap = snaps.remove(bus);
                }
                picked
            }
            Err(err) => {
                warn!(error = %err, "Initial auto-follow MPRIS discovery failed");
                None
            }
        }
    } else {
        find_active_player_bus(&conn, &config.stream.mpris_player).await?
    };
    let mut active_owner: Option<String> = match active_bus.as_deref() {
        Some(bus) => resolve_name_owner(&conn, bus).await.ok(),
        None => None,
    };
    let mut active_bus_pid: Option<u32> = match active_bus.as_deref() {
        Some(bus) => resolve_bus_pid(&conn, bus).await.ok(),
        None => None,
    };
    let mut last_player: Option<PlayerSnapshot> = None;
    let mut active_session: Option<RecordingSession> = None;
    let mut active_pw: Option<(ActivePwCapture, tokio::sync::mpsc::Receiver<PwStreamEvent>)> = None;
    let mut pre_roll: Option<PreRoll> = None;
    let mut current_pw_node: Option<PipeWireNode> = None;
    let mut multi_any_source_running: Option<bool> = None;
    let mut current_clock = PipeWireClockInfo::default();
    let mut bit_exact_status: Option<BitExactStatus> = None;
    let mut bit_exact_detail: Option<String> = None;
    let mut forced_clock_rate: Option<ForcedClockRate> = None;
    let mut active_loopback: Option<PwLoopbackProcess> = None;
    let mut active_virtual_sink: Option<PipeWireSink> = None;
    let mut routed_stream: Option<(u32, u32)> = None;
    let mut paused_since: Option<Instant> = None;
    let mut last_auto_follow_poll: Option<Instant> = None;
    let mut last_emitted: Option<IpcEvent> = None;
    let mut save_tasks: JoinSet<()> = JoinSet::new();

    restore_clock_rate_left_by_crash().await;
    let mut pw_monitor: Option<PipeWireGraphMonitor> = Some(PipeWireGraphMonitor::spawn());
    let mut cached_pw_graph: Option<PwGraphSnapshot> = None;

    // Wait briefly for the monitor's initial full graph dump without hanging if PipeWire is unavailable.
    if let Some(mon) = pw_monitor.as_mut()
        && let Ok(Some(PwGraphEvent::Updated(update))) =
            tokio::time::timeout(Duration::from_secs(2), mon.recv_latest()).await
    {
        current_clock = update.snapshot.clock.clone();
        if (config.stream.auto_follow.enabled && active_bus.is_some())
            || (!config.stream.auto_follow.enabled
                && !config.stream.pipewire_target.trim().is_empty())
        {
            current_pw_node = resolve_auto_pw_node(
                &config,
                &update.snapshot.nodes,
                active_bus.as_deref(),
                active_bus_pid,
            );
            if let Some(ref node) = current_pw_node {
                let spec = negotiate_pcm_spec(&config, Some(node), Some(&current_clock));
                let (st, detail) = audit_bit_exact(&config, Some(node), &spec, &current_clock);
                bit_exact_status = st;
                bit_exact_detail = detail;
            }
        }
        cached_pw_graph = Some(update.snapshot);
    }

    if config.stream.virtual_sink.enabled {
        ensure_virtual_sink_running(
            &conn,
            active_bus.as_deref(),
            &config,
            current_pw_node.as_ref(),
            cached_pw_graph.as_ref(),
            false,
            &mut active_loopback,
            &mut active_virtual_sink,
            &mut routed_stream,
        )
        .await;

        if config.stream.virtual_sink.auto_route
            && let Some(ref node) = current_pw_node
            && node.is_app_stream()
        {
            maybe_route_target_stream(&config, node, &active_virtual_sink, &mut routed_stream)
                .await;
        }
    }

    if let Some(ref bus) = active_bus {
        info!(bus_name = %bus, pid = ?active_bus_pid, "Found target MPRIS player");
        let snap = match initial_auto_snap.take() {
            Some(s) if s.bus_name == *bus => Some(s),
            _ => query_player_snapshot(&conn, bus).await.ok(),
        };
        if let Some(snap) = snap {
            last_player = Some(snap.clone());
            handle_snapshot(
                &conn,
                &config,
                recording_enabled,
                &index,
                &index_path,
                &art_cache,
                &enrichment_client,
                &mut save_tasks,
                emitter.as_ref(),
                active_bus_pid,
                &mut cached_pw_graph,
                &mut current_pw_node,
                &mut current_clock,
                &mut bit_exact_status,
                &mut bit_exact_detail,
                &mut forced_clock_rate,
                &mut active_pw,
                pre_roll.as_ref(),
                snap,
                &mut active_session,
                &mut paused_since,
            )
            .await;
        }
    } else if config.stream.auto_follow.enabled {
        info!("Auto-follow enabled; waiting for an allowed MPRIS player to start playing");
    } else {
        info!(
            target = %config.stream.mpris_player,
            "Waiting for MPRIS player to appear on D-Bus"
        );
    }

    if let Some(ref em) = emitter {
        emit_recent_tracks(em, &index, 15).await;
    }
    emit_snapshot_if_changed(
        emitter.as_ref(),
        &mut last_emitted,
        &config,
        recording_enabled,
        active_pw.is_some(),
        active_bus.as_deref(),
        last_player.as_ref(),
        current_pw_node.as_ref(),
        multi_any_source_running,
        bit_exact_status.as_ref(),
        bit_exact_detail.as_deref(),
        active_virtual_sink.as_ref(),
        routed_stream,
        active_session.as_ref(),
        paused_since,
        &index,
    )
    .await;

    let shutdown = wait_for_shutdown_signal();
    tokio::pin!(shutdown);

    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut level_meter = LiveLevelMeter::new(Instant::now());

    loop {
        if let Some(ev) =
            level_meter.on_capture(active_pw.as_ref().map(|(pw, _)| pw.id()), Instant::now())
            && let Some(ref em) = emitter
        {
            em.emit(ev);
        }

        tokio::select! {
            _ = &mut shutdown => {
                info!("Received shutdown signal; stopping recorder");
                break;
            }

            Some(incoming_ipc) = async {
                match cmd_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                let (client_id, ipc_cmd, reply_tx) = match incoming_ipc {
                    IncomingIpc::ClientDisconnected { client_id } => {
                        level_meter.remove_client(client_id, Instant::now());
                        continue;
                    }
                    IncomingIpc::Command {
                        client_id,
                        cmd,
                        reply_tx,
                    } => (client_id, cmd, reply_tx),
                };
                let cmd_emitter = emitter
                    .as_ref()
                    .map(|em| em.scoped_for_client(reply_tx));
                match ipc_cmd {
                    IpcCommand::Shutdown => {
                        info!("Received IPC shutdown command; stopping recorder");
                        break;
                    }
                    IpcCommand::SetEnabled { enabled } => {
                        if recording_enabled != enabled {
                            recording_enabled = enabled;
                            info!(recording_enabled, "Updated recording enabled state via IPC");
                            if active_session.as_ref().is_some_and(|s| s.manual) {
                                // Manual recording runs independently of automatic recording_enabled
                            } else if !recording_enabled {
                                if let Some((pw, _)) = active_pw.take() {
                                    pw.stop().await;
                                }
                                maybe_restore_clock_rate(
                                    &mut current_clock,
                                    &mut forced_clock_rate,
                                    cached_pw_graph.as_mut(),
                                )
                                .await;
                                if let Some(ref mut session) = active_session {
                                    session.skip_buffering = true;
                                    session.pcm.clear_and_shrink();
                                }
                            } else {
                                // Re-evaluate current player state cleanly (mid-track will skip until next track)
                                active_session = None;
                                drain_pw_monitor_and_reconcile(
                                    &mut pw_monitor,
                                    &conn,
                                    active_bus.as_deref(),
                                    active_bus_pid,
                                    &config,
                                    recording_enabled,
                                    &index,
                                    emitter.as_ref(),
                                    &mut last_emitted,
                                    last_player.as_ref(),
                                    paused_since,
                                    &mut cached_pw_graph,
                                    &mut active_session,
                                    &mut active_pw,
                                    &mut current_pw_node,
                                    &mut multi_any_source_running,
                                    &mut current_clock,
                                    &mut bit_exact_status,
                                    &mut bit_exact_detail,
                                    &mut forced_clock_rate,
                                    &mut active_loopback,
                                    &mut active_virtual_sink,
                                    &mut routed_stream,
                                )
                                .await;
                                if let Some(ref bus) = active_bus
                                    && let Ok(snap) = query_player_snapshot(&conn, bus).await
                                {
                                    last_player = Some(snap.clone());
                                    handle_snapshot(
                                        &conn,
                                        &config,
                                        recording_enabled,
                                        &index,
                                        &index_path,
                                        &art_cache,
                                        &enrichment_client,
                                        &mut save_tasks,
                                        emitter.as_ref(),
                                        active_bus_pid,
                                        &mut cached_pw_graph,
                                        &mut current_pw_node,
                                        &mut current_clock,
                                        &mut bit_exact_status,
                                        &mut bit_exact_detail,
                                        &mut forced_clock_rate,
                                        &mut active_pw,
                                        pre_roll.as_ref(),
                                        snap,
                                        &mut active_session,
                                        &mut paused_since,
                                    )
                                    .await;
                                }
                            }
                        }
                    }
                    IpcCommand::SetVirtualSink { enabled } => {
                        config.stream.virtual_sink.enabled = enabled;
                        persist_setting(&config_path, "virtual_sink", cmd_emitter.as_ref(), |c| {
                            c.stream.virtual_sink.enabled = enabled;
                        });
                        info!(enabled, "Updated virtual sink setting via IPC");
                        if enabled {
                            drain_pw_monitor_and_reconcile(
                                &mut pw_monitor,
                                &conn,
                                active_bus.as_deref(),
                                active_bus_pid,
                                &config,
                                recording_enabled,
                                &index,
                                emitter.as_ref(),
                                &mut last_emitted,
                                last_player.as_ref(),
                                paused_since,
                                &mut cached_pw_graph,
                                &mut active_session,
                                &mut active_pw,
                                &mut current_pw_node,
                                &mut multi_any_source_running,
                                &mut current_clock,
                                &mut bit_exact_status,
                                &mut bit_exact_detail,
                                &mut forced_clock_rate,
                                &mut active_loopback,
                                &mut active_virtual_sink,
                                &mut routed_stream,
                            )
                            .await;
                            let active_recording = active_session.as_ref().is_some_and(|s| {
                                s.manual
                                    || (recording_enabled
                                        && !s.skip_buffering
                                        && paused_since.is_none())
                            });
                            ensure_virtual_sink_running(
                                &conn,
                                active_bus.as_deref(),
                                &config,
                                current_pw_node.as_ref(),
                                cached_pw_graph.as_ref(),
                                active_recording,
                                &mut active_loopback,
                                &mut active_virtual_sink,
                                &mut routed_stream,
                            )
                            .await;
                            if config.stream.virtual_sink.auto_route
                                && let Some(pw_snap) =
                                    resolve_cached_or_fetch_pw_graph(&mut cached_pw_graph).await
                            {
                                current_clock = resolve_effective_clock(
                                    &pw_snap.clock,
                                    false,
                                    &mut forced_clock_rate,
                                    Instant::now(),
                                );
                                if let Some(node) = resolve_auto_pw_node(
                                    &config,
                                    &pw_snap.nodes,
                                    active_bus.as_deref(),
                                    active_bus_pid,
                                ) {
                                    if node.is_app_stream() {
                                        maybe_route_target_stream(
                                            &config,
                                            &node,
                                            &active_virtual_sink,
                                            &mut routed_stream,
                                        )
                                        .await;
                                    }
                                    if is_configured_target(&config, active_session.as_ref()) {
                                        current_pw_node = Some(node);
                                    }
                                }
                            }
                        } else {
                            pause_if_routed(&conn, active_bus.as_deref(), routed_stream.is_some()).await;
                            if let Some((node_id, _)) = routed_stream.take()
                                && let Err(err) = clear_stream_route(node_id).await
                            {
                                debug!(node_id, error = %err, "Failed clearing target.object route");
                            }
                            if let Some(lb) = active_loopback.take() {
                                lb.stop().await;
                            }
                            active_virtual_sink = None;
                        }
                    }
                    IpcCommand::SetEnforceUnityVolume { enabled } => {
                        config.stream.enforce_unity_volume = enabled;
                        persist_setting(
                            &config_path,
                            "enforce_unity_volume",
                            cmd_emitter.as_ref(),
                            |c| c.stream.enforce_unity_volume = enabled,
                        );
                        info!(enabled, "Updated enforce_unity_volume setting via IPC");
                        if enabled {
                            let reconciled = drain_pw_monitor_and_reconcile(
                                &mut pw_monitor,
                                &conn,
                                active_bus.as_deref(),
                                active_bus_pid,
                                &config,
                                recording_enabled,
                                &index,
                                emitter.as_ref(),
                                &mut last_emitted,
                                last_player.as_ref(),
                                paused_since,
                                &mut cached_pw_graph,
                                &mut active_session,
                                &mut active_pw,
                                &mut current_pw_node,
                                &mut multi_any_source_running,
                                &mut current_clock,
                                &mut bit_exact_status,
                                &mut bit_exact_detail,
                                &mut forced_clock_rate,
                                &mut active_loopback,
                                &mut active_virtual_sink,
                                &mut routed_stream,
                            )
                            .await;
                            let should_capture = active_session.as_ref().is_some_and(|s| {
                                s.manual
                                    || (recording_enabled
                                        && !s.skip_buffering
                                        && paused_since.is_none())
                            });
                            if !reconciled
                                && should_capture
                                && let Some(ref pw_snap) = cached_pw_graph
                            {
                                let clock_mutated = reconcile_pw_graph(
                                    &config,
                                    active_bus.as_deref(),
                                    active_bus_pid,
                                    recording_enabled,
                                    paused_since.is_some(),
                                    &index,
                                    emitter.as_ref(),
                                    pw_snap,
                                    false,
                                    should_capture,
                                    &mut active_session,
                                    &mut active_pw,
                                    &mut current_pw_node,
                                    &mut multi_any_source_running,
                                    &mut current_clock,
                                    &mut bit_exact_status,
                                    &mut bit_exact_detail,
                                    &mut forced_clock_rate,
                                    &active_virtual_sink,
                                    &mut routed_stream,
                                )
                                .await;
                                if clock_mutated {
                                    sync_cached_graph_clock(&mut cached_pw_graph, &current_clock);
                                }
                            }
                        }
                    }
                    IpcCommand::SetBitExactStrict { enabled } => {
                        persist_setting(
                            &config_path,
                            "bit_exact.strict",
                            cmd_emitter.as_ref(),
                            |c| c.stream.bit_exact.strict = enabled,
                        );
                        info!(enabled, "Updated stream.bit_exact.strict setting via IPC");
                        let invalidated = apply_bit_exact_strict_update(
                            &mut config,
                            enabled,
                            recording_enabled,
                            current_pw_node.as_ref(),
                            &current_clock,
                            &mut bit_exact_status,
                            &mut bit_exact_detail,
                            active_session.as_mut(),
                        );
                        if invalidated {
                            maybe_restore_clock_rate(
                                &mut current_clock,
                                &mut forced_clock_rate,
                                cached_pw_graph.as_mut(),
                            )
                            .await;
                        }
                    }
                    IpcCommand::SetSilenceDetection { enabled } => {
                        config.completeness.silence_detection.enabled = enabled;
                        persist_setting(
                            &config_path,
                            "silence_detection.enabled",
                            cmd_emitter.as_ref(),
                            |c| c.completeness.silence_detection.enabled = enabled,
                        );
                        info!(
                            enabled,
                            "Updated completeness.silence_detection.enabled via IPC"
                        );
                        if enabled
                            && let Some(ref mut session) = active_session
                            && (check_no_audio_stream_timeout(
                                session,
                                &config,
                                recording_enabled,
                                paused_since.is_some(),
                                current_pw_node.as_ref(),
                                active_pw.is_some(),
                                Instant::now(),
                            ) || check_live_pcm_silence(
                                session,
                                &config,
                                recording_enabled,
                                paused_since.is_some(),
                            ))
                        {
                            if let Some((pw, _)) = active_pw.take() {
                                pw.stop().await;
                            }
                            maybe_restore_clock_rate(
                                &mut current_clock,
                                &mut forced_clock_rate,
                                cached_pw_graph.as_mut(),
                            )
                            .await;
                        }
                    }
                    IpcCommand::SetEnrichment { enabled } => {
                        config.enrichment.enabled = enabled;
                        report_persist_result(
                            Config::persist_enrichment_enabled(&config_path, Some(enabled)),
                            "enrichment",
                            cmd_emitter.as_ref(),
                        );
                        info!(enabled, "Updated enrichment setting via IPC");
                    }
                    IpcCommand::SetEnrichmentProviders {
                        musicbrainz,
                        lrclib,
                        deezer_itunes,
                    } => {
                        config
                            .enrichment
                            .apply_provider_overrides(musicbrainz, lrclib, deezer_itunes);
                        report_persist_result(
                            Config::persist_enrichment_providers(
                                &config_path,
                                musicbrainz,
                                lrclib,
                                deezer_itunes,
                            ),
                            "enrichment_providers",
                            cmd_emitter.as_ref(),
                        );
                        info!(
                            musicbrainz = config.enrichment.musicbrainz,
                            lrclib = config.enrichment.lrclib,
                            deezer_itunes = config.enrichment.deezer_itunes,
                            "Updated enrichment providers via IPC"
                        );
                    }
                    IpcCommand::SetOutputFormat {
                        format,
                        bitrate_kbps,
                    } => {
                        if let Err(err) = crate::tagger::check_format_requirements(format) {
                            warn!(error = %err, "Missing encoder dependency for selected format");
                            if let Some(ref em) = cmd_emitter {
                                em.emit_error(t!(
                                    "error.format_unavailable",
                                    format = format.extension(),
                                    err = format!("{err:#}")
                                ));
                            }
                        } else {
                            config.audio.format = format;
                            let target_bitrate = bitrate_kbps.unwrap_or(config.audio.bitrate_kbps);
                            config.audio.bitrate_kbps = format.clamp_bitrate(target_bitrate);
                            report_persist_result(
                                Config::persist_audio_format(
                                    &config_path,
                                    Some(format),
                                    bitrate_kbps,
                                ),
                                "output_format",
                                cmd_emitter.as_ref(),
                            );
                            info!(
                                format = %config.audio.format,
                                bitrate_kbps = config.audio.bitrate_kbps,
                                "Updated output format via IPC"
                            );
                        }
                    }
                    IpcCommand::SetTarget {
                        mpris_player,
                        pipewire_target,
                    } => {
                        if mpris_player == config.stream.mpris_player
                            && pipewire_target == config.stream.pipewire_target
                        {
                            debug!(
                                %mpris_player,
                                %pipewire_target,
                                "Ignoring no-op SetTarget command (target unchanged)"
                            );
                        } else if config.stream.auto_follow.enabled {
                            info!(
                                %mpris_player,
                                %pipewire_target,
                                "Updated static fallback target via IPC while auto-follow is enabled"
                            );
                            config.stream.mpris_player = mpris_player;
                            config.stream.pipewire_target = pipewire_target;
                            persist_setting(&config_path, "target", cmd_emitter.as_ref(), |c| {
                                c.stream.mpris_player = config.stream.mpris_player.clone();
                                c.stream.pipewire_target = config.stream.pipewire_target.clone();
                            });
                        } else {
                            info!(%mpris_player, %pipewire_target, "Switching recording target via IPC");
                            if let Some((pw, _)) = active_pw.take() {
                                pw.stop().await;
                            }
                            pre_roll = None;
                            multi_any_source_running = None;
                            if let Some(session) = active_session.take() {
                                finalize_active_session(
                                    session,
                                    &config,
                                    &index,
                                    &index_path,
                                    &art_cache,
                                    &enrichment_client,
                                    &mut save_tasks,
                                    emitter.clone(),
                                )
                                .await;
                            }
                            pause_if_routed(&conn, active_bus.as_deref(), routed_stream.is_some())
                                .await;
                            if let Some((node_id, _)) = routed_stream.take() {
                                let _ = clear_stream_route(node_id).await;
                            }
                            maybe_restore_clock_rate(
                                &mut current_clock,
                                &mut forced_clock_rate,
                                cached_pw_graph.as_mut(),
                            )
                            .await;
                            config.stream.mpris_player = mpris_player;
                            config.stream.pipewire_target = pipewire_target;
                            persist_setting(&config_path, "target", cmd_emitter.as_ref(), |c| {
                                c.stream.mpris_player = config.stream.mpris_player.clone();
                                c.stream.pipewire_target = config.stream.pipewire_target.clone();
                            });
                            active_bus = find_active_player_bus(&conn, &config.stream.mpris_player)
                                .await
                                .ok()
                                .flatten();
                            active_owner = match active_bus.as_deref() {
                                Some(bus) => resolve_name_owner(&conn, bus).await.ok(),
                                None => None,
                            };
                            active_bus_pid = match active_bus.as_deref() {
                                Some(bus) => resolve_bus_pid(&conn, bus).await.ok(),
                                None => None,
                            };
                            last_player = None;
                            current_pw_node = None;
                            bit_exact_status = None;
                            bit_exact_detail = None;
                            paused_since = None;

                            drain_pw_monitor_and_reconcile(
                                &mut pw_monitor,
                                &conn,
                                active_bus.as_deref(),
                                active_bus_pid,
                                &config,
                                recording_enabled,
                                &index,
                                emitter.as_ref(),
                                &mut last_emitted,
                                last_player.as_ref(),
                                paused_since,
                                &mut cached_pw_graph,
                                &mut active_session,
                                &mut active_pw,
                                &mut current_pw_node,
                                &mut multi_any_source_running,
                                &mut current_clock,
                                &mut bit_exact_status,
                                &mut bit_exact_detail,
                                &mut forced_clock_rate,
                                &mut active_loopback,
                                &mut active_virtual_sink,
                                &mut routed_stream,
                            )
                            .await;
                            if let Some(pw_snap) =
                                resolve_cached_or_fetch_pw_graph(&mut cached_pw_graph).await
                            {
                                current_clock = resolve_effective_clock(
                                    &pw_snap.clock,
                                    false,
                                    &mut forced_clock_rate,
                                    Instant::now(),
                                );
                                if let Some(node) = find_matching_node(
                                    &pw_snap.nodes,
                                    &config.stream.pipewire_target,
                                ) {
                                    if config.stream.virtual_sink.enabled
                                        && config.stream.virtual_sink.auto_route
                                        && node.is_app_stream()
                                    {
                                        maybe_route_target_stream(
                                            &config,
                                            &node,
                                            &active_virtual_sink,
                                            &mut routed_stream,
                                        )
                                        .await;
                                    }
                                    let spec = negotiate_pcm_spec(
                                        &config,
                                        Some(&node),
                                        Some(&current_clock),
                                    );
                                    let (st, detail) =
                                        audit_bit_exact(&config, Some(&node), &spec, &current_clock);
                                    bit_exact_status = st;
                                    bit_exact_detail = detail;
                                    current_pw_node = Some(node);
                                }
                            }

                            if let Some(ref bus) = active_bus
                                && let Ok(snap) = query_player_snapshot(&conn, bus).await
                            {
                                last_player = Some(snap.clone());
                                handle_snapshot(
                                    &conn,
                                    &config,
                                    recording_enabled,
                                    &index,
                                    &index_path,
                                    &art_cache,
                                    &enrichment_client,
                                    &mut save_tasks,
                                    emitter.as_ref(),
                                    active_bus_pid,
                                    &mut cached_pw_graph,
                                    &mut current_pw_node,
                                    &mut current_clock,
                                    &mut bit_exact_status,
                                    &mut bit_exact_detail,
                                    &mut forced_clock_rate,
                                    &mut active_pw,
                                    pre_roll.as_ref(),
                                    snap,
                                    &mut active_session,
                                    &mut paused_since,
                                )
                                .await;
                            }
                        }
                    }
                    IpcCommand::SetAutoFollow { enabled, allowlist } => {
                        config.stream.auto_follow.enabled = enabled;
                        if let Some(ref list) = allowlist {
                            config.stream.auto_follow.allowlist = normalize_auto_follow_list(list);
                        }
                        report_persist_result(
                            Config::persist_auto_follow(
                                &config_path,
                                enabled,
                                allowlist.as_deref(),
                            ),
                            "auto_follow",
                            cmd_emitter.as_ref(),
                        );
                        info!(
                            enabled = config.stream.auto_follow.enabled,
                            allowlist = ?config.stream.auto_follow.allowlist,
                            "Updated auto-follow settings via IPC"
                        );

                        reconcile_active_player_after_mode_or_manual(
                            &mut pw_monitor,
                            &conn,
                            &config,
                            recording_enabled,
                            &index,
                            &index_path,
                            &art_cache,
                            &enrichment_client,
                            &mut save_tasks,
                            emitter.as_ref(),
                            &mut cached_pw_graph,
                            &mut active_bus,
                            &mut active_owner,
                            &mut active_bus_pid,
                            &mut last_player,
                            &mut active_session,
                            &mut active_pw,
                            &mut pre_roll,
                            &mut current_pw_node,
                            &mut multi_any_source_running,
                            &mut current_clock,
                            &mut bit_exact_status,
                            &mut bit_exact_detail,
                            &mut forced_clock_rate,
                            &mut active_loopback,
                            &mut active_virtual_sink,
                            &mut routed_stream,
                            &mut paused_since,
                        )
                        .await;
                    }
                    IpcCommand::SetTrackEndGrace { track_end_grace_ms } => {
                        config.completeness.track_end_grace_ms = track_end_grace_ms;
                        persist_setting(
                            &config_path,
                            "track_end_grace_ms",
                            cmd_emitter.as_ref(),
                            |c| c.completeness.track_end_grace_ms = track_end_grace_ms,
                        );
                        info!(track_end_grace_ms, "Updated track_end_grace_ms via IPC");
                    }
                    IpcCommand::SetPreRoll { pre_roll_ms } => {
                        let pre_roll_ms = pre_roll_ms.min(MAX_PRE_ROLL_MS);
                        config.audio.pre_roll_ms = pre_roll_ms;
                        // freed now; the next capture chunk reallocates it at the new size (unless 0)
                        pre_roll = None;
                        persist_setting(&config_path, "pre_roll_ms", cmd_emitter.as_ref(), |c| {
                            c.audio.pre_roll_ms = pre_roll_ms
                        });
                        info!(pre_roll_ms, "Updated pre_roll_ms via IPC");
                    }
                    IpcCommand::SetOutputDir { output_dir } => {
                        let trimmed = output_dir.trim();
                        if trimmed.is_empty() {
                            warn!("Rejected empty output_dir via IPC");
                            if let Some(ref em) = cmd_emitter {
                                em.emit_error(t!("error.invalid_output_dir"));
                            }
                        } else {
                            config.output_dir = trimmed.to_string();
                            persist_setting(&config_path, "output_dir", cmd_emitter.as_ref(), |c| {
                                c.output_dir = config.output_dir.clone();
                            });
                            info!(
                                output_dir = %config.resolved_output_dir().display(),
                                "Updated output_dir via IPC"
                            );
                        }
                    }
                    IpcCommand::SetSpool {
                        spool_dir,
                        threshold_mib,
                    } => {
                        if apply_set_spool(
                            &mut config,
                            &config_path,
                            cmd_emitter.as_ref(),
                            spool_dir,
                            threshold_mib,
                        ) {
                            apply_spool_settings(&config);
                        }
                    }
                    IpcCommand::SetLanguage { language } => {
                        config.language = crate::config::normalize_language(language.as_deref())
                            .map(str::to_owned);
                        let resolved = crate::config::pick_language(config.language.as_deref());
                        rust_i18n::set_locale(&resolved);
                        persist_setting(&config_path, "language", cmd_emitter.as_ref(), |c| {
                            c.language = config.language.clone();
                        });
                        info!(
                            configured = ?config.language,
                            effective = %resolved,
                            "Updated language via IPC"
                        );
                    }
                    IpcCommand::GetRecent { limit } => {
                        if let Some(ref em) = cmd_emitter {
                            emit_recent_tracks(em, &index, limit.clamp(1, 200)).await;
                        }
                    }
                    IpcCommand::ListStreams => {
                        if let Some(ref em) = cmd_emitter {
                            let mut mpris_players = Vec::new();
                            if let Ok(buses) = list_mpris_players(&conn).await {
                                for bus in buses {
                                    let short_name = bus
                                        .strip_prefix("org.mpris.MediaPlayer2.")
                                        .unwrap_or(&bus)
                                        .to_string();
                                    let (status, track) = match query_player_snapshot(&conn, &bus).await {
                                        Ok(snap) => {
                                            let track = snap.metadata.as_ref().map(|m| {
                                                format!("{} - {}", m.primary_artist(), m.title)
                                            });
                                            (IpcPlaybackStatus::from(&snap.status), track)
                                        }
                                        Err(_) => (IpcPlaybackStatus::Unknown, None),
                                    };
                                    mpris_players.push(IpcMprisPlayerInfo {
                                        bus,
                                        short_name,
                                        status,
                                        track,
                                    });
                                }
                            }
                            drain_pw_monitor_and_reconcile(
                                &mut pw_monitor,
                                &conn,
                                active_bus.as_deref(),
                                active_bus_pid,
                                &config,
                                recording_enabled,
                                &index,
                                emitter.as_ref(),
                                &mut last_emitted,
                                last_player.as_ref(),
                                paused_since,
                                &mut cached_pw_graph,
                                &mut active_session,
                                &mut active_pw,
                                &mut current_pw_node,
                                &mut multi_any_source_running,
                                &mut current_clock,
                                &mut bit_exact_status,
                                &mut bit_exact_detail,
                                &mut forced_clock_rate,
                                &mut active_loopback,
                                &mut active_virtual_sink,
                                &mut routed_stream,
                            )
                            .await;
                            let pipewire_nodes = resolve_cached_or_fetch_pw_graph(&mut cached_pw_graph)
                                .await
                                .map(|snap| snap.nodes.iter().map(IpcNodeState::from).collect())
                                .unwrap_or_default();
                            em.emit_direct(IpcEvent::Streams {
                                mpris_players,
                                pipewire_nodes,
                            });
                        }
                    }
                    IpcCommand::VerifyIndex => {
                        let (removed, remaining) = {
                            let mut guard = index.lock().await;
                            reload_index_if_present(&mut guard, &index_path);
                            let removed = guard.prune_missing();
                            if let Err(err) = guard.save(&index_path)
                                && let Some(ref em) = cmd_emitter
                            {
                                em.emit_error(t!("error.save_index", err = format!("{err:#}")));
                            }
                            (removed, guard.entries.len())
                        };
                        if let Some(ref em) = emitter {
                            em.emit(IpcEvent::IndexVerified { removed, remaining });
                            emit_recent_tracks(em, &index, 15).await;
                        }
                    }
                    IpcCommand::SplitRecording { file_path, mixdown } => {
                        // ffprobe/ffmpeg are blocking and can run for minutes: keep them off the
                        // event loop, tracked in save_tasks so shutdown waits for the temp-file cleanup.
                        let root = config.resolved_output_dir();
                        let em = cmd_emitter.clone();
                        reap_finished_save_tasks(&mut save_tasks);
                        save_tasks.spawn(async move {
                            // One split at a time: concurrent runs on the same file would pick the same
                            // free output name. Queued requests wait here, not on a blocking-pool thread.
                            static SPLIT_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
                            let _guard = SPLIT_LOCK.lock().await;
                            let path = file_path.clone();
                            let res = tokio::task::spawn_blocking(move || {
                                split_cmd::split_for_ipc(&file_path, &root, mixdown)
                            })
                            .await
                            .unwrap_or_else(|err| Err(anyhow::anyhow!("split task failed: {err}")));
                            let Some(em) = em else { return };
                            match res {
                                Ok((source, outputs)) => {
                                    info!(source = %source.display(), outputs = outputs.len(), "Split recording via IPC");
                                    em.emit(IpcEvent::RecordingSplit {
                                        source_path: source.to_string_lossy().into_owned(),
                                        outputs: outputs
                                            .iter()
                                            .map(|p| p.to_string_lossy().into_owned())
                                            .collect(),
                                    });
                                }
                                Err(err) => {
                                    warn!(path = %path, error = %format!("{err:#}"), "IPC split_recording failed");
                                    em.emit_error(t!(
                                        "error.split_recording",
                                        path = path,
                                        err = format!("{err:#}")
                                    ));
                                }
                            }
                        });
                    }
                    IpcCommand::StartManualRecording {
                        targets,
                        layout,
                        title,
                    } => {
                        drain_pw_monitor_and_reconcile(
                            &mut pw_monitor,
                            &conn,
                            active_bus.as_deref(),
                            active_bus_pid,
                            &config,
                            recording_enabled,
                            &index,
                            emitter.as_ref(),
                            &mut last_emitted,
                            last_player.as_ref(),
                            paused_since,
                            &mut cached_pw_graph,
                            &mut active_session,
                            &mut active_pw,
                            &mut current_pw_node,
                            &mut multi_any_source_running,
                            &mut current_clock,
                            &mut bit_exact_status,
                            &mut bit_exact_detail,
                            &mut forced_clock_rate,
                            &mut active_loopback,
                            &mut active_virtual_sink,
                            &mut routed_stream,
                        )
                        .await;
                        start_manual_recording(
                            &conn,
                            &config,
                            &index,
                            &index_path,
                            &art_cache,
                            &enrichment_client,
                            &mut save_tasks,
                            cmd_emitter.as_ref(),
                            active_bus.as_deref(),
                            &mut last_player,
                            &mut active_session,
                            &mut active_pw,
                            &mut cached_pw_graph,
                            &mut current_pw_node,
                            &mut multi_any_source_running,
                            &mut current_clock,
                            &mut bit_exact_status,
                            &mut bit_exact_detail,
                            &mut forced_clock_rate,
                            targets,
                            layout,
                            title,
                        )
                        .await;
                    }
                    IpcCommand::StopManualRecording => {
                        stop_manual_recording(
                            &config,
                            &index,
                            &index_path,
                            &art_cache,
                            &enrichment_client,
                            &mut save_tasks,
                            cmd_emitter.as_ref(),
                            &mut cached_pw_graph,
                            &mut active_session,
                            &mut active_pw,
                            &mut current_pw_node,
                            &mut multi_any_source_running,
                            &mut current_clock,
                            &mut bit_exact_status,
                            &mut bit_exact_detail,
                            &mut forced_clock_rate,
                        )
                        .await;
                        reconcile_active_player_after_mode_or_manual(
                            &mut pw_monitor,
                            &conn,
                            &config,
                            recording_enabled,
                            &index,
                            &index_path,
                            &art_cache,
                            &enrichment_client,
                            &mut save_tasks,
                            emitter.as_ref(),
                            &mut cached_pw_graph,
                            &mut active_bus,
                            &mut active_owner,
                            &mut active_bus_pid,
                            &mut last_player,
                            &mut active_session,
                            &mut active_pw,
                            &mut pre_roll,
                            &mut current_pw_node,
                            &mut multi_any_source_running,
                            &mut current_clock,
                            &mut bit_exact_status,
                            &mut bit_exact_detail,
                            &mut forced_clock_rate,
                            &mut active_loopback,
                            &mut active_virtual_sink,
                            &mut routed_stream,
                            &mut paused_since,
                        )
                        .await;
                    }
                    IpcCommand::CancelManualRecording => {
                        cancel_manual_recording(
                            &config,
                            &mut cached_pw_graph,
                            &mut active_session,
                            &mut active_pw,
                            &mut current_pw_node,
                            &mut multi_any_source_running,
                            &mut current_clock,
                            &mut bit_exact_status,
                            &mut bit_exact_detail,
                            &mut forced_clock_rate,
                        )
                        .await;
                        reconcile_active_player_after_mode_or_manual(
                            &mut pw_monitor,
                            &conn,
                            &config,
                            recording_enabled,
                            &index,
                            &index_path,
                            &art_cache,
                            &enrichment_client,
                            &mut save_tasks,
                            emitter.as_ref(),
                            &mut cached_pw_graph,
                            &mut active_bus,
                            &mut active_owner,
                            &mut active_bus_pid,
                            &mut last_player,
                            &mut active_session,
                            &mut active_pw,
                            &mut pre_roll,
                            &mut current_pw_node,
                            &mut multi_any_source_running,
                            &mut current_clock,
                            &mut bit_exact_status,
                            &mut bit_exact_detail,
                            &mut forced_clock_rate,
                            &mut active_loopback,
                            &mut active_virtual_sink,
                            &mut routed_stream,
                            &mut paused_since,
                        )
                        .await;
                    }
                    IpcCommand::ToggleManualRecording {
                        targets,
                        layout,
                        title,
                    } => {
                        if active_session.as_ref().is_some_and(|s| s.manual) {
                            stop_manual_recording(
                                &config,
                                &index,
                                &index_path,
                                &art_cache,
                                &enrichment_client,
                                &mut save_tasks,
                                cmd_emitter.as_ref(),
                                &mut cached_pw_graph,
                                &mut active_session,
                                &mut active_pw,
                                &mut current_pw_node,
                                &mut multi_any_source_running,
                                &mut current_clock,
                                &mut bit_exact_status,
                                &mut bit_exact_detail,
                                &mut forced_clock_rate,
                            )
                            .await;
                            reconcile_active_player_after_mode_or_manual(
                                &mut pw_monitor,
                                &conn,
                                &config,
                                recording_enabled,
                                &index,
                                &index_path,
                                &art_cache,
                                &enrichment_client,
                                &mut save_tasks,
                                emitter.as_ref(),
                                &mut cached_pw_graph,
                                &mut active_bus,
                                &mut active_owner,
                                &mut active_bus_pid,
                                &mut last_player,
                                &mut active_session,
                                &mut active_pw,
                                &mut pre_roll,
                                &mut current_pw_node,
                                &mut multi_any_source_running,
                                &mut current_clock,
                                &mut bit_exact_status,
                                &mut bit_exact_detail,
                                &mut forced_clock_rate,
                                &mut active_loopback,
                                &mut active_virtual_sink,
                                &mut routed_stream,
                                &mut paused_since,
                            )
                            .await;
                        } else {
                            drain_pw_monitor_and_reconcile(
                                &mut pw_monitor,
                                &conn,
                                active_bus.as_deref(),
                                active_bus_pid,
                                &config,
                                recording_enabled,
                                &index,
                                emitter.as_ref(),
                                &mut last_emitted,
                                last_player.as_ref(),
                                paused_since,
                                &mut cached_pw_graph,
                                &mut active_session,
                                &mut active_pw,
                                &mut current_pw_node,
                                &mut multi_any_source_running,
                                &mut current_clock,
                                &mut bit_exact_status,
                                &mut bit_exact_detail,
                                &mut forced_clock_rate,
                                &mut active_loopback,
                                &mut active_virtual_sink,
                                &mut routed_stream,
                            )
                            .await;
                            start_manual_recording(
                                &conn,
                                &config,
                                &index,
                                &index_path,
                                &art_cache,
                                &enrichment_client,
                                &mut save_tasks,
                                cmd_emitter.as_ref(),
                                active_bus.as_deref(),
                                &mut last_player,
                                &mut active_session,
                                &mut active_pw,
                                &mut cached_pw_graph,
                                &mut current_pw_node,
                                &mut multi_any_source_running,
                                &mut current_clock,
                                &mut bit_exact_status,
                                &mut bit_exact_detail,
                                &mut forced_clock_rate,
                                targets,
                                layout,
                                title,
                            )
                            .await;
                        }
                    }
                    IpcCommand::SetManualTargets { targets, layout } => {
                        let cleaned = normalize_manual_targets(&targets);
                        config.manual.default_targets = cleaned;
                        if let Some(l) = layout {
                            config.manual.layout = l;
                        }
                        report_persist_result(
                            Config::persist_manual_targets(
                                &config_path,
                                &config.manual.default_targets,
                                layout,
                            ),
                            "manual_targets",
                            cmd_emitter.as_ref(),
                        );
                        info!(
                            targets = ?config.manual.default_targets,
                            layout = %config.manual.layout,
                            "Updated manual recording targets/layout via IPC"
                        );
                    }
                    IpcCommand::SetLevelMeter {
                        enabled,
                        interval_ms,
                    } => {
                        level_meter.configure(client_id, enabled, interval_ms, Instant::now());
                    }
                    IpcCommand::GetSnapshot => {
                        last_emitted = None;
                    }
                }

                emit_snapshot_if_changed(
                    emitter.as_ref(),
                    &mut last_emitted,
                    &config,
                    recording_enabled,
                    active_pw.is_some(),
                    active_bus.as_deref(),
                    last_player.as_ref(),
                    current_pw_node.as_ref(),
                    multi_any_source_running,
                    bit_exact_status.as_ref(),
                    bit_exact_detail.as_deref(),
                    active_virtual_sink.as_ref(),
                    routed_stream,
                    active_session.as_ref(),
                    paused_since,
                    &index,
                )
                .await;
            }

            pw_event_opt = async {
                match active_pw.as_mut() {
                    Some((_, rx)) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                let pw_event = pw_event_opt.unwrap_or_else(|| {
                    PwStreamEvent::Ended(Some("pw-record stream channel closed".to_string()))
                });
                match pw_event {
                    PwStreamEvent::Bytes(bytes, captured_at) => {
                        if let (Some(em), Some((pw, _))) = (emitter.as_ref(), active_pw.as_ref())
                            && let Some(ev) = level_meter.on_chunk(
                                pw.id(),
                                &bytes,
                                pw.spec(),
                                pw.sources(),
                                config.completeness.silence_detection.effective_threshold_db(),
                                Instant::now(),
                            )
                        {
                            em.emit(ev);
                        }
                        if let Some((pw, _)) = active_pw.as_ref() {
                            feed_pre_roll(
                                &mut pre_roll,
                                config.audio.pre_roll_ms,
                                pw.single_capture(),
                                active_session.as_ref(),
                                paused_since.is_some(),
                                &bytes,
                                captured_at,
                            );
                        }
                        let mut hit_manual_limit = false;
                        let mut invalidated_by_silence = false;
                        if let Some(ref mut session) = active_session
                            && (session.manual || (recording_enabled && paused_since.is_none()))
                        {
                            if !session.exceeds_buffer_limit(&config) {
                                session.push_bytes(&bytes);
                            }
                            if session.manual {
                                hit_manual_limit = session.is_at_manual_limit();
                            } else {
                                invalidated_by_silence = check_live_pcm_silence(
                                    session,
                                    &config,
                                    recording_enabled,
                                    paused_since.is_some(),
                                );
                            }
                        }
                        if invalidated_by_silence {
                            if let Some((pw, _)) = active_pw.take() {
                                pw.stop().await;
                            }
                            maybe_restore_clock_rate(
                                &mut current_clock,
                                &mut forced_clock_rate,
                                cached_pw_graph.as_mut(),
                            )
                            .await;
                            emit_snapshot_if_changed(
                                emitter.as_ref(),
                                &mut last_emitted,
                                &config,
                                recording_enabled,
                                active_pw.is_some(),
                                active_bus.as_deref(),
                                last_player.as_ref(),
                                current_pw_node.as_ref(),
                                multi_any_source_running,
                                bit_exact_status.as_ref(),
                                bit_exact_detail.as_deref(),
                                active_virtual_sink.as_ref(),
                                routed_stream,
                                active_session.as_ref(),
                                paused_since,
                                &index,
                            )
                            .await;
                        } else if hit_manual_limit {
                            warn!(
                                max_bytes = MAX_MANUAL_PCM_BYTES,
                                "Manual recording buffer full (RAM limit or spool write failed); saving and stopping"
                            );
                            if let Some(em) = emitter.as_ref() {
                                em.emit_error(t!("error.manual_buffer_full"));
                            }
                            stop_manual_recording(
                                &config,
                                &index,
                                &index_path,
                                &art_cache,
                                &enrichment_client,
                                &mut save_tasks,
                                emitter.as_ref(),
                                &mut cached_pw_graph,
                                &mut active_session,
                                &mut active_pw,
                                &mut current_pw_node,
                                &mut multi_any_source_running,
                                &mut current_clock,
                                &mut bit_exact_status,
                                &mut bit_exact_detail,
                                &mut forced_clock_rate,
                            )
                            .await;
                            reconcile_active_player_after_mode_or_manual(
                                &mut pw_monitor,
                                &conn,
                                &config,
                                recording_enabled,
                                &index,
                                &index_path,
                                &art_cache,
                                &enrichment_client,
                                &mut save_tasks,
                                emitter.as_ref(),
                                &mut cached_pw_graph,
                                &mut active_bus,
                                &mut active_owner,
                                &mut active_bus_pid,
                                &mut last_player,
                                &mut active_session,
                                &mut active_pw,
                                &mut pre_roll,
                                &mut current_pw_node,
                                &mut multi_any_source_running,
                                &mut current_clock,
                                &mut bit_exact_status,
                                &mut bit_exact_detail,
                                &mut forced_clock_rate,
                                &mut active_loopback,
                                &mut active_virtual_sink,
                                &mut routed_stream,
                                &mut paused_since,
                            )
                            .await;
                            emit_snapshot_if_changed(
                                emitter.as_ref(),
                                &mut last_emitted,
                                &config,
                                recording_enabled,
                                active_pw.is_some(),
                                active_bus.as_deref(),
                                last_player.as_ref(),
                                current_pw_node.as_ref(),
                                multi_any_source_running,
                                bit_exact_status.as_ref(),
                                bit_exact_detail.as_deref(),
                                active_virtual_sink.as_ref(),
                                routed_stream,
                                active_session.as_ref(),
                                paused_since,
                                &index,
                            )
                            .await;
                        }
                    }
                    PwStreamEvent::Ended(err_msg) => {
                        let was_multi = matches!(
                            active_pw.as_ref(),
                            Some((ActivePwCapture::Multi(_), _))
                        );
                        warn!(
                            error = ?err_msg,
                            multi_stream = was_multi,
                            "pw-record stream ended unexpectedly; resetting capture"
                        );
                        let mut stopped_manual = false;
                        if was_multi && active_session.as_ref().is_some_and(|s| s.manual) {
                            stop_manual_recording(
                                &config,
                                &index,
                                &index_path,
                                &art_cache,
                                &enrichment_client,
                                &mut save_tasks,
                                emitter.as_ref(),
                                &mut cached_pw_graph,
                                &mut active_session,
                                &mut active_pw,
                                &mut current_pw_node,
                                &mut multi_any_source_running,
                                &mut current_clock,
                                &mut bit_exact_status,
                                &mut bit_exact_detail,
                                &mut forced_clock_rate,
                            )
                            .await;
                            stopped_manual = true;
                        } else if let Some((pw, _)) = active_pw.take() {
                            pw.stop().await;
                        }
                        current_pw_node = None;
                        multi_any_source_running = None;
                        bit_exact_status = None;
                        bit_exact_detail = None;
                        if stopped_manual {
                            reconcile_active_player_after_mode_or_manual(
                                &mut pw_monitor,
                                &conn,
                                &config,
                                recording_enabled,
                                &index,
                                &index_path,
                                &art_cache,
                                &enrichment_client,
                                &mut save_tasks,
                                emitter.as_ref(),
                                &mut cached_pw_graph,
                                &mut active_bus,
                                &mut active_owner,
                                &mut active_bus_pid,
                                &mut last_player,
                                &mut active_session,
                                &mut active_pw,
                                &mut pre_roll,
                                &mut current_pw_node,
                                &mut multi_any_source_running,
                                &mut current_clock,
                                &mut bit_exact_status,
                                &mut bit_exact_detail,
                                &mut forced_clock_rate,
                                &mut active_loopback,
                                &mut active_virtual_sink,
                                &mut routed_stream,
                                &mut paused_since,
                            )
                            .await;
                        }
                        emit_snapshot_if_changed(
                            emitter.as_ref(),
                            &mut last_emitted,
                            &config,
                            recording_enabled,
                            active_pw.is_some(),
                            active_bus.as_deref(),
                            last_player.as_ref(),
                            current_pw_node.as_ref(),
                            multi_any_source_running,
                            bit_exact_status.as_ref(),
                            bit_exact_detail.as_deref(),
                            active_virtual_sink.as_ref(),
                            routed_stream,
                            active_session.as_ref(),
                            paused_since,
                            &index,
                        )
                        .await;
                    }
                }
            }

            Some(msg_res) = mpris_stream.next() => {
                let Ok(msg) = msg_res else { continue };
                let sender_str = msg.header().sender().map(|s| s.as_str().to_string());
                let member = msg.header().member().map(|m| m.as_str().to_string());

                let is_active_sender = active_bus.is_some()
                    && match (&active_owner, &sender_str) {
                        (Some(owner), Some(sender)) => sender == owner,
                        (None, _) => true,
                        (Some(_), None) => true,
                    };

                if is_active_sender {
                    let bus = active_bus.clone().unwrap();
                    match member.as_deref() {
                        Some("Seeked") => {
                            let body = msg.body();
                            if let Ok(pos_us) = body.deserialize::<i64>()
                                && let Some(ref mut session) = active_session
                                && !session.manual
                                && recording_enabled
                            {
                                let elapsed_us = session.last_position_at.elapsed().as_micros() as i64;
                                let expected_us = session.last_known_position_us + elapsed_us;
                                let jump_us = pos_us - expected_us;
                                let captured_ms = session.captured_ms();

                                if is_seek(
                                    jump_us,
                                    1_500_000,
                                    pos_us,
                                    captured_ms <= JUST_STARTED_MS
                                        || session.is_track_end(config.completeness.track_end_grace_ms),
                                    paused_since.is_some(),
                                )
                                {
                                    warn!(
                                        title = %session.meta.title,
                                        jump_ms = jump_us / 1000,
                                        "Invalidating active track due to user seek"
                                    );
                                    session.invalidate(InvalidationReason::SeekDetected {
                                        jump_ms: jump_us / 1000,
                                    });
                                } else if paused_since.is_none() {
                                    // keep the pre-pause baseline so resume can still detect a seek made while paused
                                    session.last_known_position_us = pos_us;
                                    session.last_position_at = Instant::now();
                                }
                            }
                        }
                        Some("PropertiesChanged") => {
                            drain_pw_monitor_and_reconcile(
                                &mut pw_monitor,
                                &conn,
                                active_bus.as_deref(),
                                active_bus_pid,
                                &config,
                                recording_enabled,
                                &index,
                                emitter.as_ref(),
                                &mut last_emitted,
                                last_player.as_ref(),
                                paused_since,
                                &mut cached_pw_graph,
                                &mut active_session,
                                &mut active_pw,
                                &mut current_pw_node,
                                &mut multi_any_source_running,
                                &mut current_clock,
                                &mut bit_exact_status,
                                &mut bit_exact_detail,
                                &mut forced_clock_rate,
                                &mut active_loopback,
                                &mut active_virtual_sink,
                                &mut routed_stream,
                            )
                            .await;
                            if let Ok(snap) = query_player_snapshot(&conn, &bus).await {
                                let now_playing = snap.status == PlaybackStatus::Playing;
                                last_player = Some(snap.clone());
                                handle_snapshot(
                                    &conn,
                                    &config,
                                    recording_enabled,
                                    &index,
                                    &index_path,
                                    &art_cache,
                                    &enrichment_client,
                                    &mut save_tasks,
                                    emitter.as_ref(),
                                    active_bus_pid,
                                    &mut cached_pw_graph,
                                    &mut current_pw_node,
                                    &mut current_clock,
                                    &mut bit_exact_status,
                                    &mut bit_exact_detail,
                                    &mut forced_clock_rate,
                                    &mut active_pw,
                                    pre_roll.as_ref(),
                                    snap,
                                    &mut active_session,
                                    &mut paused_since,
                                )
                                .await;
                                // Active player paused/stopped in auto-follow mode: check if another allowed player is Playing.
                                if config.stream.auto_follow.enabled && !now_playing {
                                    evaluate_auto_follow(
                                        &mut pw_monitor,
                                        &conn,
                                        &config,
                                        recording_enabled,
                                        &index,
                                        &index_path,
                                        &art_cache,
                                        &enrichment_client,
                                        &mut save_tasks,
                                        emitter.as_ref(),
                                        &mut cached_pw_graph,
                                        &mut active_bus,
                                        &mut active_owner,
                                        &mut active_bus_pid,
                                        &mut last_player,
                                        &mut active_session,
                                        &mut active_pw,
                                        &mut pre_roll,
                                        &mut current_pw_node,
                                        &mut multi_any_source_running,
                                        &mut current_clock,
                                        &mut bit_exact_status,
                                        &mut bit_exact_detail,
                                        &mut forced_clock_rate,
                                        &mut active_loopback,
                                        &mut active_virtual_sink,
                                        &mut routed_stream,
                                        &mut paused_since,
                                        None,
                                        None,
                                    )
                                    .await;
                                }
                            }
                        }
                        _ => {}
                    }
                } else if config.stream.auto_follow.enabled
                    && member.as_deref() == Some("PropertiesChanged")
                    && is_player_playback_started_signal(&msg)
                    && !active_session.as_ref().is_some_and(|s| s.manual)
                    && (active_bus.is_none()
                        || last_player
                            .as_ref()
                            .is_none_or(|p| p.status != PlaybackStatus::Playing))
                {
                    evaluate_auto_follow(
                        &mut pw_monitor,
                        &conn,
                        &config,
                        recording_enabled,
                        &index,
                        &index_path,
                        &art_cache,
                        &enrichment_client,
                        &mut save_tasks,
                        emitter.as_ref(),
                        &mut cached_pw_graph,
                        &mut active_bus,
                        &mut active_owner,
                        &mut active_bus_pid,
                        &mut last_player,
                        &mut active_session,
                        &mut active_pw,
                        &mut pre_roll,
                        &mut current_pw_node,
                        &mut multi_any_source_running,
                        &mut current_clock,
                        &mut bit_exact_status,
                        &mut bit_exact_detail,
                        &mut forced_clock_rate,
                        &mut active_loopback,
                        &mut active_virtual_sink,
                        &mut routed_stream,
                        &mut paused_since,
                        None,
                        sender_str.as_deref(),
                    )
                    .await;
                } else {
                    continue;
                }

                emit_snapshot_if_changed(
                    emitter.as_ref(),
                    &mut last_emitted,
                    &config,
                    recording_enabled,
                    active_pw.is_some(),
                    active_bus.as_deref(),
                    last_player.as_ref(),
                    current_pw_node.as_ref(),
                    multi_any_source_running,
                    bit_exact_status.as_ref(),
                    bit_exact_detail.as_deref(),
                    active_virtual_sink.as_ref(),
                    routed_stream,
                    active_session.as_ref(),
                    paused_since,
                    &index,
                )
                .await;
            }

            Some(msg_res) = dbus_stream.next() => {
                if let Ok(msg) = msg_res {
                    let body = msg.body();
                    if let Ok((name, _old_owner, new_owner)) =
                        body.deserialize::<(String, String, String)>()
                    {
                        let name: String = name;
                        if !new_owner.is_empty() && active_bus.as_deref() == Some(name.as_str()) {
                            info!(
                                bus_name = %name,
                                new_owner = %new_owner,
                                auto_follow = config.stream.auto_follow.enabled,
                                "Active MPRIS player changed owner"
                            );
                            active_owner = Some(new_owner);
                            active_bus_pid = resolve_bus_pid(&conn, &name).await.ok();
                            drain_pw_monitor_and_reconcile(
                                &mut pw_monitor,
                                &conn,
                                active_bus.as_deref(),
                                active_bus_pid,
                                &config,
                                recording_enabled,
                                &index,
                                emitter.as_ref(),
                                &mut last_emitted,
                                last_player.as_ref(),
                                paused_since,
                                &mut cached_pw_graph,
                                &mut active_session,
                                &mut active_pw,
                                &mut current_pw_node,
                                &mut multi_any_source_running,
                                &mut current_clock,
                                &mut bit_exact_status,
                                &mut bit_exact_detail,
                                &mut forced_clock_rate,
                                &mut active_loopback,
                                &mut active_virtual_sink,
                                &mut routed_stream,
                            )
                            .await;
                            if let Ok(snap) = query_player_snapshot(&conn, &name).await {
                                last_player = Some(snap.clone());
                                handle_snapshot(
                                    &conn,
                                    &config,
                                    recording_enabled,
                                    &index,
                                    &index_path,
                                    &art_cache,
                                    &enrichment_client,
                                    &mut save_tasks,
                                    emitter.as_ref(),
                                    active_bus_pid,
                                    &mut cached_pw_graph,
                                    &mut current_pw_node,
                                    &mut current_clock,
                                    &mut bit_exact_status,
                                    &mut bit_exact_detail,
                                    &mut forced_clock_rate,
                                    &mut active_pw,
                                    pre_roll.as_ref(),
                                    snap,
                                    &mut active_session,
                                    &mut paused_since,
                                )
                                .await;
                            }
                            emit_snapshot_if_changed(
                                emitter.as_ref(),
                                &mut last_emitted,
                                &config,
                                recording_enabled,
                                active_pw.is_some(),
                                active_bus.as_deref(),
                                last_player.as_ref(),
                                current_pw_node.as_ref(),
                                multi_any_source_running,
                                bit_exact_status.as_ref(),
                                bit_exact_detail.as_deref(),
                                active_virtual_sink.as_ref(),
                                routed_stream,
                                active_session.as_ref(),
                                paused_since,
                                &index,
                            )
                            .await;
                        } else if config.stream.auto_follow.enabled {
                            if is_mpris_bus_name(&name) {
                                let is_manual = active_session.as_ref().is_some_and(|s| s.manual);
                                if new_owner.is_empty() && active_bus.as_deref() == Some(name.as_str()) {
                                    info!(bus_name = %name, "Auto-followed MPRIS player closed");
                                    if is_manual {
                                        active_bus = None;
                                        active_owner = None;
                                        active_bus_pid = None;
                                        last_player = None;
                                        if let Some((node_id, _)) = routed_stream.take() {
                                            let _ = clear_stream_route(node_id).await;
                                        }
                                    } else {
                                        switch_active_player(
                                            &mut pw_monitor,
                                            &conn,
                                            &config,
                                            recording_enabled,
                                            &index,
                                            &index_path,
                                            &art_cache,
                                            &enrichment_client,
                                            &mut save_tasks,
                                            emitter.as_ref(),
                                            &mut cached_pw_graph,
                                            &mut active_bus,
                                            &mut active_owner,
                                            &mut active_bus_pid,
                                            &mut last_player,
                                            &mut active_session,
                                            &mut active_pw,
                                            &mut pre_roll,
                                            &mut current_pw_node,
                                            &mut multi_any_source_running,
                                            &mut current_clock,
                                            &mut bit_exact_status,
                                            &mut bit_exact_detail,
                                            &mut forced_clock_rate,
                                            &mut active_loopback,
                                            &mut active_virtual_sink,
                                            &mut routed_stream,
                                            &mut paused_since,
                                            None,
                                            None,
                                        )
                                        .await;
                                        evaluate_auto_follow(
                                            &mut pw_monitor,
                                            &conn,
                                            &config,
                                            recording_enabled,
                                            &index,
                                            &index_path,
                                            &art_cache,
                                            &enrichment_client,
                                            &mut save_tasks,
                                            emitter.as_ref(),
                                            &mut cached_pw_graph,
                                            &mut active_bus,
                                            &mut active_owner,
                                            &mut active_bus_pid,
                                            &mut last_player,
                                            &mut active_session,
                                            &mut active_pw,
                                            &mut pre_roll,
                                            &mut current_pw_node,
                                            &mut multi_any_source_running,
                                            &mut current_clock,
                                            &mut bit_exact_status,
                                            &mut bit_exact_detail,
                                            &mut forced_clock_rate,
                                            &mut active_loopback,
                                            &mut active_virtual_sink,
                                            &mut routed_stream,
                                            &mut paused_since,
                                            None,
                                            None,
                                        )
                                        .await;
                                    }
                                } else if !new_owner.is_empty()
                                    && !is_manual
                                    && is_player_allowed_by_auto_follow(&name, &config.stream.auto_follow)
                                    && (active_bus.is_none()
                                        || last_player
                                            .as_ref()
                                            .is_none_or(|p| p.status != PlaybackStatus::Playing))
                                {
                                    evaluate_auto_follow(
                                        &mut pw_monitor,
                                        &conn,
                                        &config,
                                        recording_enabled,
                                        &index,
                                        &index_path,
                                        &art_cache,
                                        &enrichment_client,
                                        &mut save_tasks,
                                        emitter.as_ref(),
                                        &mut cached_pw_graph,
                                        &mut active_bus,
                                        &mut active_owner,
                                        &mut active_bus_pid,
                                        &mut last_player,
                                        &mut active_session,
                                        &mut active_pw,
                                        &mut pre_roll,
                                        &mut current_pw_node,
                                        &mut multi_any_source_running,
                                        &mut current_clock,
                                        &mut bit_exact_status,
                                        &mut bit_exact_detail,
                                        &mut forced_clock_rate,
                                        &mut active_loopback,
                                        &mut active_virtual_sink,
                                        &mut routed_stream,
                                        &mut paused_since,
                                        Some(name.as_str()),
                                        None,
                                    )
                                    .await;
                                }
                                emit_snapshot_if_changed(
                                    emitter.as_ref(),
                                    &mut last_emitted,
                                    &config,
                                    recording_enabled,
                                    active_pw.is_some(),
                                    active_bus.as_deref(),
                                    last_player.as_ref(),
                                    current_pw_node.as_ref(),
                                    multi_any_source_running,
                                    bit_exact_status.as_ref(),
                                    bit_exact_detail.as_deref(),
                                    active_virtual_sink.as_ref(),
                                    routed_stream,
                                    active_session.as_ref(),
                                    paused_since,
                                    &index,
                                )
                                .await;
                            }
                        } else if crate::mpris::matches_mpris_bus_name(&name, &config.stream.mpris_player) {
                            if !new_owner.is_empty() && active_bus.is_none() {
                                info!(bus_name = %name, "Target MPRIS player appeared");
                                active_bus = Some(name.clone());
                                active_owner = Some(new_owner);
                                active_bus_pid = resolve_bus_pid(&conn, &name).await.ok();
                                drain_pw_monitor_and_reconcile(
                                    &mut pw_monitor,
                                    &conn,
                                    active_bus.as_deref(),
                                    active_bus_pid,
                                    &config,
                                    recording_enabled,
                                    &index,
                                    emitter.as_ref(),
                                    &mut last_emitted,
                                    last_player.as_ref(),
                                    paused_since,
                                    &mut cached_pw_graph,
                                    &mut active_session,
                                    &mut active_pw,
                                    &mut current_pw_node,
                                    &mut multi_any_source_running,
                                    &mut current_clock,
                                    &mut bit_exact_status,
                                    &mut bit_exact_detail,
                                    &mut forced_clock_rate,
                                    &mut active_loopback,
                                    &mut active_virtual_sink,
                                    &mut routed_stream,
                                )
                                .await;
                                if let Ok(snap) = query_player_snapshot(&conn, &name).await {
                                    last_player = Some(snap.clone());
                                    handle_snapshot(
                                        &conn,
                                        &config,
                                        recording_enabled,
                                        &index,
                                        &index_path,
                                        &art_cache,
                                        &enrichment_client,
                                        &mut save_tasks,
                                        emitter.as_ref(),
                                        active_bus_pid,
                                        &mut cached_pw_graph,
                                        &mut current_pw_node,
                                        &mut current_clock,
                                        &mut bit_exact_status,
                                        &mut bit_exact_detail,
                                        &mut forced_clock_rate,
                                        &mut active_pw,
                                        pre_roll.as_ref(),
                                        snap,
                                        &mut active_session,
                                        &mut paused_since,
                                    ).await;
                                }
                            } else if new_owner.is_empty() && active_bus.as_deref() == Some(name.as_str()) {
                                info!(bus_name = %name, "Target MPRIS player closed");
                                active_bus = None;
                                active_owner = None;
                                active_bus_pid = None;
                                last_player = None;
                                if !active_session.as_ref().is_some_and(|s| s.manual) {
                                    if let Some(session) = active_session.take() {
                                        maybe_finalize_session(
                                            session,
                                            &config,
                                            &index,
                                            &index_path,
                                            &art_cache,
                                            &enrichment_client,
                                            &mut save_tasks,
                                            emitter.clone(),
                                        ).await;
                                    }
                                    if let Some((pw, _)) = active_pw.take() {
                                        pw.stop().await;
                                    }
                                    maybe_restore_clock_rate(
                                        &mut current_clock,
                                        &mut forced_clock_rate,
                                        cached_pw_graph.as_mut(),
                                    )
                                    .await;
                                    current_pw_node = None;
                                    bit_exact_status = None;
                                    bit_exact_detail = None;
                                }
                                routed_stream = None;
                            }
                            emit_snapshot_if_changed(
                                emitter.as_ref(),
                                &mut last_emitted,
                                &config,
                                recording_enabled,
                                active_pw.is_some(),
                                active_bus.as_deref(),
                                last_player.as_ref(),
                                current_pw_node.as_ref(),
                                multi_any_source_running,
                                bit_exact_status.as_ref(),
                                bit_exact_detail.as_deref(),
                                active_virtual_sink.as_ref(),
                                routed_stream,
                                active_session.as_ref(),
                                paused_since,
                                &index,
                            )
                            .await;
                        }
                    }
                }
            }

            pw_event_opt = async {
                match pw_monitor.as_mut() {
                    Some(mon) => mon.recv_latest().await,
                    None => std::future::pending().await,
                }
            } => {
                match pw_event_opt {
                    Some(event) => {
                        handle_pw_graph_event(
                            &conn,
                            active_bus.as_deref(),
                            active_bus_pid,
                            &config,
                            recording_enabled,
                            &index,
                            emitter.as_ref(),
                            &mut last_emitted,
                            last_player.as_ref(),
                            paused_since,
                            &mut cached_pw_graph,
                            &mut active_session,
                            &mut active_pw,
                            &mut current_pw_node,
                            &mut multi_any_source_running,
                            &mut current_clock,
                            &mut bit_exact_status,
                            &mut bit_exact_detail,
                            &mut forced_clock_rate,
                            &mut active_loopback,
                            &mut active_virtual_sink,
                            &mut routed_stream,
                            event,
                        )
                        .await;
                    }
                    None => {
                        warn!(
                            "PipeWire graph monitor channel closed; clearing cached graph state and respawning monitor"
                        );
                        handle_pw_graph_event(
                            &conn,
                            active_bus.as_deref(),
                            active_bus_pid,
                            &config,
                            recording_enabled,
                            &index,
                            emitter.as_ref(),
                            &mut last_emitted,
                            last_player.as_ref(),
                            paused_since,
                            &mut cached_pw_graph,
                            &mut active_session,
                            &mut active_pw,
                            &mut current_pw_node,
                            &mut multi_any_source_running,
                            &mut current_clock,
                            &mut bit_exact_status,
                            &mut bit_exact_detail,
                            &mut forced_clock_rate,
                            &mut active_loopback,
                            &mut active_virtual_sink,
                            &mut routed_stream,
                            PwGraphEvent::Disconnected,
                        )
                        .await;
                        pw_monitor = Some(PipeWireGraphMonitor::spawn());
                    }
                }
            }

            _ = tick.tick() => {
                let rx_empty = active_pw.as_ref().is_none_or(|(_, rx)| rx.is_empty());
                if let Some(ev) = level_meter.on_tick(rx_empty, Instant::now())
                    && let Some(ref em) = emitter
                {
                    em.emit(ev);
                }
                if config.stream.auto_follow.enabled {
                    let is_manual = active_session.as_ref().is_some_and(|s| s.manual);
                    if let Some(bus) = active_bus.clone() {
                        if active_owner.is_none() {
                            active_owner = resolve_name_owner(&conn, &bus).await.ok();
                        }
                        if active_bus_pid.is_none() {
                            active_bus_pid = resolve_bus_pid(&conn, &bus).await.ok();
                        }
                        let polled = tokio::time::timeout(
                            Duration::from_millis(500),
                            query_player_snapshot(&conn, &bus),
                        )
                        .await;
                        match polled {
                            Ok(Ok(snap)) => {
                                let status_changed = last_player
                                    .as_ref()
                                    .is_none_or(|prev| prev.status != snap.status);
                                last_player = Some(snap.clone());
                                if status_changed {
                                    handle_snapshot(
                                        &conn,
                                        &config,
                                        recording_enabled,
                                        &index,
                                        &index_path,
                                        &art_cache,
                                        &enrichment_client,
                                        &mut save_tasks,
                                        emitter.as_ref(),
                                        active_bus_pid,
                                        &mut cached_pw_graph,
                                        &mut current_pw_node,
                                        &mut current_clock,
                                        &mut bit_exact_status,
                                        &mut bit_exact_detail,
                                        &mut forced_clock_rate,
                                        &mut active_pw,
                                        pre_roll.as_ref(),
                                        snap,
                                        &mut active_session,
                                        &mut paused_since,
                                    )
                                    .await;
                                } else {
                                    check_polled_snapshot_health(
                                        &config,
                                        recording_enabled,
                                        is_manual,
                                        paused_since,
                                        &snap,
                                        active_session.as_mut(),
                                    );
                                }
                            }
                            Ok(Err(_)) | Err(_) if !is_manual => {
                                // Only tear down if the bus name actually disappeared; transient query errors/timeouts must not abort an active take.
                                if resolve_name_owner(&conn, &bus).await.is_err() {
                                    switch_active_player(
                                        &mut pw_monitor,
                                        &conn,
                                        &config,
                                        recording_enabled,
                                        &index,
                                        &index_path,
                                        &art_cache,
                                        &enrichment_client,
                                        &mut save_tasks,
                                        emitter.as_ref(),
                                        &mut cached_pw_graph,
                                        &mut active_bus,
                                        &mut active_owner,
                                        &mut active_bus_pid,
                                        &mut last_player,
                                        &mut active_session,
                                        &mut active_pw,
                                        &mut pre_roll,
                                        &mut current_pw_node,
                                        &mut multi_any_source_running,
                                        &mut current_clock,
                                        &mut bit_exact_status,
                                        &mut bit_exact_detail,
                                        &mut forced_clock_rate,
                                        &mut active_loopback,
                                        &mut active_virtual_sink,
                                        &mut routed_stream,
                                        &mut paused_since,
                                        None,
                                        None,
                                    )
                                    .await;
                                }
                            }
                            Ok(Err(_)) | Err(_) => {}
                        }
                    }

                    if !is_manual
                        && (active_bus.is_none()
                            || last_player
                                .as_ref()
                                .is_none_or(|p| p.status != PlaybackStatus::Playing))
                        && last_auto_follow_poll
                            .is_none_or(|t| t.elapsed() >= Duration::from_secs(5))
                    {
                        last_auto_follow_poll = Some(Instant::now());
                        evaluate_auto_follow(
                            &mut pw_monitor,
                            &conn,
                            &config,
                            recording_enabled,
                            &index,
                            &index_path,
                            &art_cache,
                            &enrichment_client,
                            &mut save_tasks,
                            emitter.as_ref(),
                            &mut cached_pw_graph,
                            &mut active_bus,
                            &mut active_owner,
                            &mut active_bus_pid,
                            &mut last_player,
                            &mut active_session,
                            &mut active_pw,
                            &mut pre_roll,
                            &mut current_pw_node,
                            &mut multi_any_source_running,
                            &mut current_clock,
                            &mut bit_exact_status,
                            &mut bit_exact_detail,
                            &mut forced_clock_rate,
                            &mut active_loopback,
                            &mut active_virtual_sink,
                            &mut routed_stream,
                            &mut paused_since,
                            None,
                            None,
                        )
                        .await;
                    }
                } else if active_bus.is_none() {
                    if let Ok(Some(bus)) = find_active_player_bus(&conn, &config.stream.mpris_player).await {
                        info!(bus_name = %bus, "Discovered target MPRIS player");
                        active_owner = resolve_name_owner(&conn, &bus).await.ok();
                        active_bus_pid = resolve_bus_pid(&conn, &bus).await.ok();
                        active_bus = Some(bus.clone());
                        drain_pw_monitor_and_reconcile(
                            &mut pw_monitor,
                            &conn,
                            active_bus.as_deref(),
                            active_bus_pid,
                            &config,
                            recording_enabled,
                            &index,
                            emitter.as_ref(),
                            &mut last_emitted,
                            last_player.as_ref(),
                            paused_since,
                            &mut cached_pw_graph,
                            &mut active_session,
                            &mut active_pw,
                            &mut current_pw_node,
                            &mut multi_any_source_running,
                            &mut current_clock,
                            &mut bit_exact_status,
                            &mut bit_exact_detail,
                            &mut forced_clock_rate,
                            &mut active_loopback,
                            &mut active_virtual_sink,
                            &mut routed_stream,
                        )
                        .await;
                        if let Ok(snap) = query_player_snapshot(&conn, &bus).await {
                            last_player = Some(snap.clone());
                            handle_snapshot(
                                &conn,
                                &config,
                                recording_enabled,
                                &index,
                                &index_path,
                                &art_cache,
                                &enrichment_client,
                                &mut save_tasks,
                                emitter.as_ref(),
                                active_bus_pid,
                                &mut cached_pw_graph,
                                &mut current_pw_node,
                                &mut current_clock,
                                &mut bit_exact_status,
                                &mut bit_exact_detail,
                                &mut forced_clock_rate,
                                &mut active_pw,
                                pre_roll.as_ref(),
                                snap,
                                &mut active_session,
                                &mut paused_since,
                            ).await;
                        }
                    }
                } else if let Some(ref bus) = active_bus {
                    if active_owner.is_none() {
                        active_owner = resolve_name_owner(&conn, bus).await.ok();
                    }
                    // Periodic poll catches silent seeks or player volume changes that don't emit signals
                    if let Ok(snap) = query_player_snapshot(&conn, bus).await {
                        last_player = Some(snap.clone());
                        let is_manual = active_session.as_ref().is_some_and(|s| s.manual);
                        check_polled_snapshot_health(
                            &config,
                            recording_enabled,
                            is_manual,
                            paused_since,
                            &snap,
                            active_session.as_mut(),
                        );
                    }
                }

                let should_capture = active_session.as_ref().is_some_and(|s| {
                    s.manual || (recording_enabled && !s.skip_buffering && paused_since.is_none())
                });

                // Keep virtual capture sink + playback loopback alive when enabled (never respawn mid-recording)
                if config.stream.virtual_sink.enabled {
                    ensure_virtual_sink_running(
                        &conn,
                        active_bus.as_deref(),
                        &config,
                        current_pw_node.as_ref(),
                        cached_pw_graph.as_ref(),
                        should_capture,
                        &mut active_loopback,
                        &mut active_virtual_sink,
                        &mut routed_stream,
                    )
                    .await;
                }

                // In-memory retry reconciliation against cached graph (no pw-dump polling on tick):
                // retries transient pw-record spawn, virtual-sink route, or multi-stream pw-link failures.
                if let Some(ref pw_snap) = cached_pw_graph {
                    let needs_capture_retry = should_capture && active_pw.is_none();
                    let needs_route_retry = config.stream.virtual_sink.enabled
                        && config.stream.virtual_sink.auto_route
                        && is_configured_target(&config, active_session.as_ref())
                        && active_virtual_sink.is_some()
                        && routed_stream.is_none()
                        && current_pw_node
                            .as_ref()
                            .is_some_and(|n| n.is_app_stream());
                    let needs_multi_relink_retry =
                        matches!(active_pw.as_ref(), Some((ActivePwCapture::Multi(_), _)));
                    if needs_capture_retry || needs_route_retry || needs_multi_relink_retry {
                        let clock_mutated = reconcile_pw_graph(
                            &config,
                            active_bus.as_deref(),
                            active_bus_pid,
                            recording_enabled,
                            paused_since.is_some(),
                            &index,
                            emitter.as_ref(),
                            pw_snap,
                            false,
                            should_capture,
                            &mut active_session,
                            &mut active_pw,
                            &mut current_pw_node,
                            &mut multi_any_source_running,
                            &mut current_clock,
                            &mut bit_exact_status,
                            &mut bit_exact_detail,
                            &mut forced_clock_rate,
                            &active_virtual_sink,
                            &mut routed_stream,
                        )
                        .await;
                        if clock_mutated {
                            sync_cached_graph_clock(&mut cached_pw_graph, &current_clock);
                        }
                    }
                }

                // Layer 1 silence detection: no running local PipeWire node producing audio
                if let Some(ref mut session) = active_session
                    && check_no_audio_stream_timeout(
                        session,
                        &config,
                        recording_enabled,
                        paused_since.is_some(),
                        current_pw_node.as_ref(),
                        active_pw.is_some(),
                        Instant::now(),
                    )
                {
                    if let Some((pw, _)) = active_pw.take() {
                        pw.stop().await;
                    }
                    maybe_restore_clock_rate(
                        &mut current_clock,
                        &mut forced_clock_rate,
                        cached_pw_graph.as_mut(),
                    )
                    .await;
                }

                let still_capturing = active_session.as_ref().is_some_and(|s| {
                    s.manual || (recording_enabled && !s.skip_buffering && paused_since.is_none())
                });
                if !still_capturing {
                    let waiting_for_pause_resume = paused_since.is_some()
                        && active_session.as_ref().is_some_and(|s| {
                            !s.manual && !s.skip_buffering && s.invalidated.is_none()
                        });
                    if !waiting_for_pause_resume {
                        maybe_restore_clock_rate(
                            &mut current_clock,
                            &mut forced_clock_rate,
                            cached_pw_graph.as_mut(),
                        )
                        .await;
                    }
                    if let Some(since) = paused_since
                        && since.elapsed() >= Duration::from_secs(config.audio.idle_timeout_secs)
                    {
                        if let Some((pw, _)) = active_pw.take() {
                            info!("Stopping pw-record after idle timeout");
                            pw.stop().await;
                        }
                        maybe_restore_clock_rate(
                            &mut current_clock,
                            &mut forced_clock_rate,
                            cached_pw_graph.as_mut(),
                        )
                        .await;
                    }
                }

                emit_snapshot_if_changed(
                    emitter.as_ref(),
                    &mut last_emitted,
                    &config,
                    recording_enabled,
                    active_pw.is_some(),
                    active_bus.as_deref(),
                    last_player.as_ref(),
                    current_pw_node.as_ref(),
                    multi_any_source_running,
                    bit_exact_status.as_ref(),
                    bit_exact_detail.as_deref(),
                    active_virtual_sink.as_ref(),
                    routed_stream,
                    active_session.as_ref(),
                    paused_since,
                    &index,
                )
                .await;
            }
        }
    }

    SHUTTING_DOWN.store(true, Ordering::Relaxed);
    if let Some(mon) = pw_monitor.take() {
        mon.stop().await;
    }
    pause_if_routed(&conn, active_bus.as_deref(), routed_stream.is_some()).await;
    if let Some((pw, _)) = active_pw.take() {
        pw.stop().await;
    }
    if let Some(session) = active_session.take() {
        finalize_active_session(
            session,
            &config,
            &index,
            &index_path,
            &art_cache,
            &enrichment_client,
            &mut save_tasks,
            emitter.clone(),
        )
        .await;
    }
    if let Some((node_id, _)) = routed_stream.take()
        && let Err(err) = clear_stream_route(node_id).await
    {
        debug!(node_id, error = %err, "Failed clearing target.object route on shutdown");
    }
    if let Some(lb) = active_loopback.take() {
        lb.stop().await;
    }
    maybe_restore_clock_rate(&mut current_clock, &mut forced_clock_rate, None).await;
    drain_save_tasks(&mut save_tasks, Duration::from_secs(30)).await;

    Ok(())
}

async fn resolve_cached_or_fetch_pw_graph(
    cached_pw_graph: &mut Option<PwGraphSnapshot>,
) -> Option<&PwGraphSnapshot> {
    if cached_pw_graph.is_none() {
        match PwGraphSnapshot::fetch_once().await {
            Ok(snap) => *cached_pw_graph = Some(snap),
            Err(err) => {
                warn!(error = %err, "One-shot pw-dump fallback failed");
                return None;
            }
        }
    }
    cached_pw_graph.as_ref()
}

fn sync_virtual_sink_from_graph(
    config: &Config,
    pw_snap: &PwGraphSnapshot,
    active_loopback: Option<&PwLoopbackProcess>,
    active_virtual_sink: &mut Option<PipeWireSink>,
    routed_stream: &mut Option<(u32, u32)>,
) {
    let Some(lb) = active_loopback else {
        return;
    };
    let found =
        pw_snap.find_sink_by_name_for_owner(&config.stream.virtual_sink.sink_name, lb.pid());
    if found.is_none() && active_virtual_sink.is_some() {
        warn!(
            sink_name = %config.stream.virtual_sink.sink_name,
            "Virtual capture sink disappeared from PipeWire graph"
        );
        *routed_stream = None;
    }
    *active_virtual_sink = found;
}

fn effective_single_target<'a>(
    config: &'a Config,
    active_session: Option<&'a RecordingSession>,
) -> &'a str {
    match active_session {
        Some(s) if s.manual => s
            .sources
            .first()
            .map(|src| src.target.as_str())
            .unwrap_or(config.stream.pipewire_target.as_str()),
        _ => config.stream.pipewire_target.as_str(),
    }
}

fn is_configured_target(config: &Config, active_session: Option<&RecordingSession>) -> bool {
    if active_session.is_some_and(|s| s.manual && s.sources.len() > 1) {
        return false;
    }
    if active_session.is_some_and(|s| s.manual) {
        return !config.stream.auto_follow.enabled
            && effective_single_target(config, active_session).trim()
                == config.stream.pipewire_target.trim();
    }
    true
}

#[allow(clippy::too_many_arguments)]
async fn handle_pw_graph_event(
    conn: &Connection,
    active_bus: Option<&str>,
    active_bus_pid: Option<u32>,
    config: &Config,
    recording_enabled: bool,
    index: &Arc<Mutex<RecordedIndex>>,
    emitter: Option<&IpcEmitter>,
    last_emitted: &mut Option<IpcEvent>,
    last_player: Option<&PlayerSnapshot>,
    paused_since: Option<Instant>,
    cached_pw_graph: &mut Option<PwGraphSnapshot>,
    active_session: &mut Option<RecordingSession>,
    active_pw: &mut Option<(ActivePwCapture, tokio::sync::mpsc::Receiver<PwStreamEvent>)>,
    current_pw_node: &mut Option<PipeWireNode>,
    multi_any_source_running: &mut Option<bool>,
    current_clock: &mut PipeWireClockInfo,
    bit_exact_status: &mut Option<BitExactStatus>,
    bit_exact_detail: &mut Option<String>,
    forced_clock_rate: &mut Option<ForcedClockRate>,
    active_loopback: &mut Option<PwLoopbackProcess>,
    active_virtual_sink: &mut Option<PipeWireSink>,
    routed_stream: &mut Option<(u32, u32)>,
    event: PwGraphEvent,
) {
    match event {
        PwGraphEvent::Updated(update) => {
            let changes = update.changes;
            let pw_snap = update.snapshot;

            if config.stream.virtual_sink.enabled && (changes.sinks || changes.initial) {
                sync_virtual_sink_from_graph(
                    config,
                    &pw_snap,
                    active_loopback.as_ref(),
                    active_virtual_sink,
                    routed_stream,
                );
            }

            let should_capture = active_session.as_ref().is_some_and(|s| {
                s.manual || (recording_enabled && !s.skip_buffering && paused_since.is_none())
            });

            let clock_mutated = reconcile_pw_graph(
                config,
                active_bus,
                active_bus_pid,
                recording_enabled,
                paused_since.is_some(),
                index,
                emitter,
                &pw_snap,
                changes.clock,
                should_capture,
                active_session,
                active_pw,
                current_pw_node,
                multi_any_source_running,
                current_clock,
                bit_exact_status,
                bit_exact_detail,
                forced_clock_rate,
                active_virtual_sink,
                routed_stream,
            )
            .await;

            *cached_pw_graph = Some(pw_snap);
            if clock_mutated {
                sync_cached_graph_clock(cached_pw_graph, current_clock);
            }

            // Keep virtual sink in sync when target channels/positions change or the sink vanished
            if config.stream.virtual_sink.enabled {
                let still_capturing = active_session.as_ref().is_some_and(|s| {
                    s.manual || (recording_enabled && !s.skip_buffering && paused_since.is_none())
                });
                ensure_virtual_sink_running(
                    conn,
                    active_bus,
                    config,
                    current_pw_node.as_ref(),
                    cached_pw_graph.as_ref(),
                    still_capturing,
                    active_loopback,
                    active_virtual_sink,
                    routed_stream,
                )
                .await;

                let is_active_multi =
                    matches!(active_pw.as_ref(), Some((ActivePwCapture::Multi(_), _)))
                        || active_session
                            .as_ref()
                            .is_some_and(|s| s.manual && s.sources.len() > 1);
                if !is_active_multi
                    && is_configured_target(config, active_session.as_ref())
                    && config.stream.virtual_sink.auto_route
                    && routed_stream.is_none()
                    && active_virtual_sink.is_some()
                    && let Some(ref node) = *current_pw_node
                    && node.is_app_stream()
                {
                    maybe_route_target_stream(config, node, active_virtual_sink, routed_stream)
                        .await;
                }
            }
        }
        PwGraphEvent::Disconnected => {
            warn!(
                "PipeWire graph monitor disconnected; clearing cached graph state while reconnecting"
            );
            *cached_pw_graph = None;
            *current_pw_node = None;
            *multi_any_source_running = None;
            *active_virtual_sink = None;
            *routed_stream = None;
            *bit_exact_status = None;
            *bit_exact_detail = None;
            *current_clock = PipeWireClockInfo::default();
            maybe_restore_clock_rate(current_clock, forced_clock_rate, None).await;
        }
    }

    emit_snapshot_if_changed(
        emitter,
        last_emitted,
        config,
        recording_enabled,
        active_pw.is_some(),
        active_bus,
        last_player,
        current_pw_node.as_ref(),
        *multi_any_source_running,
        bit_exact_status.as_ref(),
        bit_exact_detail.as_deref(),
        active_virtual_sink.as_ref(),
        *routed_stream,
        active_session.as_ref(),
        paused_since,
        index,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn drain_pw_monitor_and_reconcile(
    pw_monitor: &mut Option<PipeWireGraphMonitor>,
    conn: &Connection,
    active_bus: Option<&str>,
    active_bus_pid: Option<u32>,
    config: &Config,
    recording_enabled: bool,
    index: &Arc<Mutex<RecordedIndex>>,
    emitter: Option<&IpcEmitter>,
    last_emitted: &mut Option<IpcEvent>,
    last_player: Option<&PlayerSnapshot>,
    paused_since: Option<Instant>,
    cached_pw_graph: &mut Option<PwGraphSnapshot>,
    active_session: &mut Option<RecordingSession>,
    active_pw: &mut Option<(ActivePwCapture, tokio::sync::mpsc::Receiver<PwStreamEvent>)>,
    current_pw_node: &mut Option<PipeWireNode>,
    multi_any_source_running: &mut Option<bool>,
    current_clock: &mut PipeWireClockInfo,
    bit_exact_status: &mut Option<BitExactStatus>,
    bit_exact_detail: &mut Option<String>,
    forced_clock_rate: &mut Option<ForcedClockRate>,
    active_loopback: &mut Option<PwLoopbackProcess>,
    active_virtual_sink: &mut Option<PipeWireSink>,
    routed_stream: &mut Option<(u32, u32)>,
) -> bool {
    let Some(event) = pw_monitor.as_mut().and_then(|mon| mon.try_recv_latest()) else {
        return false;
    };
    handle_pw_graph_event(
        conn,
        active_bus,
        active_bus_pid,
        config,
        recording_enabled,
        index,
        emitter,
        last_emitted,
        last_player,
        paused_since,
        cached_pw_graph,
        active_session,
        active_pw,
        current_pw_node,
        multi_any_source_running,
        current_clock,
        bit_exact_status,
        bit_exact_detail,
        forced_clock_rate,
        active_loopback,
        active_virtual_sink,
        routed_stream,
        event,
    )
    .await;
    true
}

#[allow(clippy::too_many_arguments)]
async fn reconcile_pw_graph(
    config: &Config,
    active_bus: Option<&str>,
    active_bus_pid: Option<u32>,
    recording_enabled: bool,
    paused: bool,
    index: &Arc<Mutex<RecordedIndex>>,
    emitter: Option<&IpcEmitter>,
    pw_snap: &PwGraphSnapshot,
    clock_changed: bool,
    mut should_capture: bool,
    active_session: &mut Option<RecordingSession>,
    active_pw: &mut Option<(ActivePwCapture, tokio::sync::mpsc::Receiver<PwStreamEvent>)>,
    current_pw_node: &mut Option<PipeWireNode>,
    multi_any_source_running: &mut Option<bool>,
    current_clock: &mut PipeWireClockInfo,
    bit_exact_status: &mut Option<BitExactStatus>,
    bit_exact_detail: &mut Option<String>,
    forced_clock_rate: &mut Option<ForcedClockRate>,
    active_virtual_sink: &Option<PipeWireSink>,
    routed_stream: &mut Option<(u32, u32)>,
) -> bool {
    let mut clock_mutated = false;
    *current_clock = resolve_effective_clock(
        &pw_snap.clock,
        clock_changed,
        forced_clock_rate,
        Instant::now(),
    );

    let is_active_multi = matches!(active_pw.as_ref(), Some((ActivePwCapture::Multi(_), _)))
        || active_session
            .as_ref()
            .is_some_and(|s| s.manual && s.sources.len() > 1);
    if !is_active_multi {
        *multi_any_source_running = None;
    }

    if is_active_multi {
        // Multi-stream manual capture: keep the multi-channel pw-record alive
        // and hot-relink any target app streams that restarted under a new node ID.
        if let Some((ActivePwCapture::Multi(multi_pw), _)) = active_pw.as_mut() {
            let relinked = multi_pw.relink_sources(pw_snap).await;
            if relinked > 0
                && let Some(session) = active_session.as_mut()
            {
                session.sources = multi_pw.sources.clone();
            }
            let (refreshed_node, any_running) =
                refresh_multi_stream_node_state(&multi_pw.sources, &pw_snap.nodes);
            *current_pw_node = refreshed_node;
            *multi_any_source_running = Some(any_running);
        } else if let Some(session) = active_session.as_ref() {
            let (refreshed_node, any_running) =
                refresh_multi_stream_node_state(&session.sources, &pw_snap.nodes);
            *current_pw_node = refreshed_node;
            *multi_any_source_running = Some(any_running);
        }
        return clock_mutated;
    }

    let is_manual_single = active_session.as_ref().is_some_and(|s| s.manual);
    let poll_target = if is_manual_single {
        effective_single_target(config, active_session.as_ref()).to_string()
    } else if config.stream.auto_follow.enabled {
        active_bus
            .and_then(mpris_short_name)
            .unwrap_or_default()
            .to_string()
    } else {
        config.stream.pipewire_target.clone()
    };
    let configured_target = is_configured_target(config, active_session.as_ref());

    let matched_node = if is_manual_single {
        find_matching_node(&pw_snap.nodes, &poll_target)
    } else {
        resolve_auto_pw_node(config, &pw_snap.nodes, active_bus, active_bus_pid)
    };

    match matched_node {
        Some(node) => {
            if configured_target
                && node.is_app_stream()
                && config.stream.virtual_sink.enabled
                && config.stream.virtual_sink.auto_route
            {
                maybe_route_target_stream(config, &node, active_virtual_sink, routed_stream).await;
            }

            let negotiated_spec = negotiate_pcm_spec(config, Some(&node), Some(current_clock));

            // The initial duplicate check may have used the previous track's format before
            // PipeWire switched streams; revive the session if the real format is an upgrade.
            if !should_capture
                && recording_enabled
                && !paused
                && let Some(session) = active_session.as_mut()
                && matches!(session.invalidated, Some(InvalidationReason::Duplicate(_)))
                && !same_single_capture_spec(&session.pcm.spec, &negotiated_spec)
            {
                let elapsed_ms = session.started_at.elapsed().as_millis() as u64;
                let new_offset_ms = session.started_at_offset_ms.saturating_add(elapsed_ms);
                if new_offset_ms <= config.completeness.max_start_offset_ms
                    && index
                        .lock()
                        .await
                        .find_duplicate(config, &session.meta, Some(&negotiated_spec))
                        .is_none()
                {
                    info!(
                        title = %session.meta.title,
                        old_rate = session.pcm.spec.sample_rate,
                        new_rate = negotiated_spec.sample_rate,
                        old_fmt = %session.pcm.spec.format,
                        new_fmt = %negotiated_spec.format,
                        "Detected higher-quality native stream format; reviving duplicate session for upgrade"
                    );
                    session.invalidated = None;
                    session.skip_buffering = false;
                    session.started_at_offset_ms = new_offset_ms;
                    should_capture = true;
                }
            }

            if should_capture {
                let is_manual = active_session.as_ref().is_some_and(|s| s.manual);
                let mut volume_invalidated = false;
                if !is_manual && node.is_app_stream() && config.stream.enforce_unity_volume {
                    let shielded = active_session.as_mut().is_some_and(|session| {
                        check_unity_volume_propagation_grace(
                            &mut session.unity_volume_enforced,
                            &node,
                            Instant::now(),
                        )
                    });
                    if !node.is_unity_volume() && !shielded {
                        if active_pw.is_some() {
                            if let Some(session) = active_session.as_mut() {
                                warn!(
                                    title = %session.meta.title,
                                    node_volume = %node.display_volume(),
                                    "Invalidating take: PipeWire stream volume attenuated/muted"
                                );
                                session.invalidate(InvalidationReason::VolumeAttenuated);
                                volume_invalidated = true;
                            }
                        } else {
                            match enforce_node_unity_volume(&node).await {
                                Ok(()) => {
                                    if let Some(session) = active_session.as_mut() {
                                        session.unity_volume_enforced =
                                            Some((node.id, node.serial, Instant::now()));
                                    }
                                }
                                Err(err) => {
                                    warn!("Failed setting unity volume on PipeWire node: {}", err);
                                }
                            }
                        }
                    }
                }

                if volume_invalidated {
                    if let Some((pw, _)) = active_pw.take() {
                        pw.stop().await;
                    }
                    clock_mutated |=
                        maybe_restore_clock_rate(current_clock, forced_clock_rate, None).await;
                    let (st_opt, detail_opt) =
                        audit_bit_exact(config, Some(&node), &negotiated_spec, current_clock);
                    *bit_exact_status = st_opt;
                    *bit_exact_detail = detail_opt;
                    *current_pw_node = Some(node);
                } else {
                    clock_mutated |= maybe_match_clock_rate(
                        config,
                        &node,
                        current_clock,
                        forced_clock_rate,
                        None,
                    )
                    .await;

                    // Lock the format once a take is well underway so raw PCM bytes stay homogeneous,
                    // while seamlessly adopting native rate/format transitions between or at track start.
                    let capture_spec = match active_session.as_ref() {
                        Some(session) if session.manual && !session.pcm.is_empty() => {
                            session.pcm.spec.clone()
                        }
                        Some(session)
                            if !session.manual
                                && !session.pcm.is_empty()
                                && !session.just_started() =>
                        {
                            session.pcm.spec.clone()
                        }
                        _ => negotiated_spec.clone(),
                    };

                    let (st_opt, detail_opt) =
                        audit_bit_exact(config, Some(&node), &capture_spec, current_clock);
                    *bit_exact_status = st_opt.clone();
                    *bit_exact_detail = detail_opt.clone();

                    let effective_status = st_opt.unwrap_or(BitExactStatus::Unverified);
                    let mut strict_invalidated = false;
                    if let Some(session) = active_session.as_mut() {
                        if !same_single_capture_spec(&session.pcm.spec, &capture_spec) {
                            info!(
                                title = %session.meta.title,
                                old_rate = session.pcm.spec.sample_rate,
                                new_rate = capture_spec.sample_rate,
                                old_fmt = %session.pcm.spec.format,
                                new_fmt = %capture_spec.format,
                                "Detected native stream format change; updating session PcmSpec"
                            );
                            session.reset_spec(capture_spec.clone(), effective_status.clone());
                            if session.manual {
                                session.sources = vec![build_single_channel_source(
                                    &poll_target,
                                    &node,
                                    &pw_snap.ports,
                                    &capture_spec,
                                )];
                            }
                        } else if !capture_spec.channel_positions.is_empty() {
                            session.pcm.spec.channel_positions =
                                capture_spec.channel_positions.clone();
                        }

                        strict_invalidated = update_session_bit_exact_on_poll(
                            session,
                            &node,
                            &effective_status,
                            detail_opt.as_deref(),
                            config,
                            recording_enabled,
                        );
                    }

                    if !strict_invalidated {
                        let needs_respawn = active_pw
                            .as_ref()
                            .is_none_or(|(pw, _)| !pw.matches_single(node.serial, &capture_spec));

                        if needs_respawn {
                            let spawned = spawn_pw_record_for_node(
                                config,
                                &node,
                                capture_spec,
                                &effective_status,
                                active_pw,
                                emitter,
                                "Attached pw-record to PipeWire stream",
                            )
                            .await;
                            if spawned {
                                *current_pw_node = Some(node);
                            } else {
                                clock_mutated |= maybe_restore_clock_rate(
                                    current_clock,
                                    forced_clock_rate,
                                    None,
                                )
                                .await;
                            }
                        } else {
                            *current_pw_node = Some(node);
                        }
                    } else {
                        clock_mutated |=
                            maybe_restore_clock_rate(current_clock, forced_clock_rate, None).await;
                        *current_pw_node = Some(node);
                    }
                }
            } else {
                let (st_opt, detail_opt) =
                    audit_bit_exact(config, Some(&node), &negotiated_spec, current_clock);
                *bit_exact_status = st_opt;
                *bit_exact_detail = detail_opt;
                *current_pw_node = Some(node);
            }
        }
        None => {
            if let Some((pw, _)) = active_pw.take() {
                debug!(
                    target = %poll_target,
                    "Stopping pw-record because target PipeWire node disappeared"
                );
                pw.stop().await;
            }
            if configured_target {
                *routed_stream = None;
            }
            if current_pw_node.is_some() {
                debug!(
                    target = %poll_target,
                    "PipeWire output stream not currently present"
                );
                *current_pw_node = None;
            }
            *bit_exact_status = None;
            *bit_exact_detail = None;
            clock_mutated |= maybe_restore_clock_rate(current_clock, forced_clock_rate, None).await;
        }
    }
    clock_mutated
}

async fn wait_for_shutdown_signal() {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        // SIGHUP too: pw-loopback has its own process group, so a closed terminal would orphan it
        if let (Ok(mut term), Ok(mut hup)) = (
            signal(SignalKind::terminate()),
            signal(SignalKind::hangup()),
        ) {
            tokio::select! {
                _ = ctrl_c => {}
                _ = term.recv() => {}
                _ = hup.recv() => {}
            }
            return;
        }
    }
    let _ = ctrl_c.await;
}

/// Playback leaves the capture sink right after this. The stream is held at 100% for recording,
/// so pause first instead of letting it jump to the default output at full volume.
async fn pause_if_routed(conn: &Connection, bus: Option<&str>, routed: bool) {
    let (true, Some(bus)) = (routed, bus) else {
        return;
    };
    // a hung player must not stall shutdown
    match tokio::time::timeout(Duration::from_millis(500), pause_player(conn, bus)).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            debug!(error = %err, "Player did not pause before leaving the capture sink")
        }
        Err(_) => debug!("Player did not answer the pause within 500 ms"),
    }
}

#[allow(clippy::too_many_arguments)]
async fn ensure_virtual_sink_running(
    conn: &Connection,
    active_bus: Option<&str>,
    config: &Config,
    current_pw_node: Option<&PipeWireNode>,
    cached_pw_graph: Option<&PwGraphSnapshot>,
    active_recording: bool,
    active_loopback: &mut Option<PwLoopbackProcess>,
    active_virtual_sink: &mut Option<PipeWireSink>,
    routed_stream: &mut Option<(u32, u32)>,
) {
    if !config.stream.virtual_sink.enabled {
        return;
    }

    let (sample_rate, channels, channel_positions) = desired_loopback_params(
        config,
        current_pw_node,
        active_loopback
            .as_ref()
            .map(|lb| (lb.channels, lb.channel_positions.as_deref())),
    );
    let desired_positions = loopback_channel_positions(channels.max(1), &channel_positions);
    let needs_spawn = match active_loopback.as_mut() {
        Some(lb) => should_respawn_loopback(
            lb.is_alive(),
            lb.sample_rate,
            lb.channels,
            lb.channel_positions.as_deref(),
            sample_rate,
            channels,
            desired_positions.as_deref(),
            active_recording,
        ),
        None => true,
    };

    if !needs_spawn {
        if active_virtual_sink.is_none()
            && let Some(lb) = active_loopback.as_ref()
            && let Some(sink) = cached_pw_graph.and_then(|snap| {
                snap.find_sink_by_name_for_owner(&config.stream.virtual_sink.sink_name, lb.pid())
            })
        {
            *active_virtual_sink = Some(sink);
        }
        return;
    }

    if let Some(old_lb) = active_loopback.take() {
        warn!(
            sink_name = %old_lb.sink_name,
            old_rate = ?old_lb.sample_rate,
            new_rate = ?sample_rate,
            old_channels = old_lb.channels,
            new_channels = channels,
            "Respawning pw-loopback virtual sink"
        );
        // pause before the player plays on at 100% while the virtual sink restarts
        pause_if_routed(conn, active_bus, routed_stream.is_some()).await;
        old_lb.stop().await;
    }
    *active_virtual_sink = None;
    *routed_stream = None;

    match PwLoopbackProcess::spawn(
        &config.stream.virtual_sink,
        sample_rate,
        channels,
        &channel_positions,
    )
    .await
    {
        Ok(lb) => {
            let sink = wait_for_virtual_sink(
                &config.stream.virtual_sink.sink_name,
                lb.pid(),
                Duration::from_secs(2),
            )
            .await;
            match sink {
                Some(ref s) => {
                    info!(
                        sink_id = s.id,
                        sink_serial = s.serial,
                        sink_name = %s.node_name,
                        sample_rate = ?sample_rate,
                        channels,
                        playback_mixer = %config.stream.virtual_sink.playback_name,
                        "Started virtual capture sink + controllable playback loopback"
                    );
                }
                None => {
                    warn!(
                        sink_name = %config.stream.virtual_sink.sink_name,
                        "Spawned pw-loopback, but virtual sink not yet visible in pw-dump"
                    );
                }
            }
            *active_virtual_sink = sink;
            *active_loopback = Some(lb);
        }
        Err(err) => {
            error!("Failed to spawn pw-loopback virtual sink: {}", err);
        }
    }
}

fn virtual_sink_route_target(
    node: &PipeWireNode,
    active_virtual_sink: Option<&PipeWireSink>,
    routed_stream: Option<(u32, u32)>,
) -> Option<String> {
    if !node.is_app_stream() {
        return None;
    }
    if routed_stream == Some((node.id, node.serial)) {
        return None;
    }
    active_virtual_sink.map(|sink| sink.serial.to_string())
}

async fn maybe_route_target_stream(
    config: &Config,
    node: &PipeWireNode,
    active_virtual_sink: &Option<PipeWireSink>,
    routed_stream: &mut Option<(u32, u32)>,
) {
    let Some(target) =
        virtual_sink_route_target(node, active_virtual_sink.as_ref(), *routed_stream)
    else {
        return;
    };

    match route_stream_to_sink(node.id, &target).await {
        Ok(()) => {
            info!(
                node_id = node.id,
                serial = node.serial,
                app = %node.app_name,
                sink = %config.stream.virtual_sink.sink_name,
                playback_mixer = %config.stream.virtual_sink.playback_name,
                "Routed target stream to virtual capture sink (adjust listening volume via playback loopback)"
            );
            *routed_stream = Some((node.id, node.serial));
        }
        Err(err) => {
            warn!(
                node_id = node.id,
                sink = %config.stream.virtual_sink.sink_name,
                error = %err,
                "Failed routing target stream to virtual capture sink"
            );
        }
    }
}

fn has_usable_mpris_metadata(meta: &TrackMetadata) -> bool {
    !meta.title.trim().is_empty() && !meta.is_advertisement()
}

fn usable_playing_metadata(snap: Option<&PlayerSnapshot>) -> Option<TrackMetadata> {
    snap.filter(|s| s.status == PlaybackStatus::Playing)
        .and_then(|s| s.metadata.as_ref())
        .filter(|m| has_usable_mpris_metadata(m))
        .cloned()
}

fn adopt_mpris_metadata_for_manual(
    session: &mut RecordingSession,
    meta: TrackMetadata,
    is_input_source: bool,
) {
    if !session.manual
        || is_input_source
        || session.custom_title
        || session.sources.len() > 1
        || !has_usable_mpris_metadata(&meta)
    {
        return;
    }
    if !session.has_mpris_metadata {
        info!(
            title = %meta.title,
            artist = %meta.primary_artist(),
            "Adopted arriving MPRIS metadata for active manual recording"
        );
        session.meta = meta;
        session.has_mpris_metadata = true;
    } else if same_track(&session.meta, &meta) {
        session.meta.merge_missing(&meta);
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_snapshot(
    conn: &Connection,
    config: &Config,
    recording_enabled: bool,
    index: &Arc<Mutex<RecordedIndex>>,
    index_path: &Path,
    art_cache: &Arc<Mutex<CoverArtCache>>,
    enrichment_client: &Arc<EnrichmentClient>,
    save_tasks: &mut JoinSet<()>,
    emitter: Option<&IpcEmitter>,
    active_bus_pid: Option<u32>,
    cached_pw_graph: &mut Option<PwGraphSnapshot>,
    current_pw_node: &mut Option<PipeWireNode>,
    current_clock: &mut PipeWireClockInfo,
    bit_exact_status: &mut Option<BitExactStatus>,
    bit_exact_detail: &mut Option<String>,
    forced_clock_rate: &mut Option<ForcedClockRate>,
    active_pw: &mut Option<(ActivePwCapture, tokio::sync::mpsc::Receiver<PwStreamEvent>)>,
    pre_roll: Option<&PreRoll>,
    mut snap: PlayerSnapshot,
    active_session: &mut Option<RecordingSession>,
    paused_since: &mut Option<Instant>,
) {
    let snap_at = Instant::now();
    if let Some(session) = active_session.as_mut()
        && session.manual
    {
        if snap.status == PlaybackStatus::Playing
            && let Some(meta) = snap.metadata.take()
        {
            let is_input_source = current_pw_node
                .as_ref()
                .is_some_and(|n| n.is_input_source());
            adopt_mpris_metadata_for_manual(session, meta, is_input_source);
        }
        return;
    }

    match snap.status {
        PlaybackStatus::Playing => {
            let was_paused = paused_since.take().is_some();
            let Some(meta) = snap.metadata.take() else {
                return;
            };

            if let Some(current) = active_session.as_mut() {
                if same_track(&current.meta, &meta) {
                    // Enrich metadata if fields (e.g. artUrl, album, genre, date) arrived asynchronously
                    current.meta.merge_missing(&meta);
                    if recording_enabled {
                        check_session_playback_rate(current, &snap);
                    }
                    if was_paused && recording_enabled && !current.skip_buffering {
                        if (snap.position_us - current.last_known_position_us).abs() > 2_500_000 {
                            current.invalidate(InvalidationReason::SeekDetected {
                                jump_ms: (snap.position_us - current.last_known_position_us) / 1000,
                            });
                        } else {
                            let now = Instant::now();
                            current.last_known_position_us = snap.position_us;
                            current.last_position_at = now;
                            if current.captured_ms() == 0 {
                                current.started_at = now;
                            } else {
                                current.last_pcm_at = Some(now);
                            }
                            if active_pw.is_none() {
                                if (config.stream.auto_follow.enabled
                                    || !config.stream.pipewire_target.trim().is_empty())
                                    && let Some(pw_snap) =
                                        resolve_cached_or_fetch_pw_graph(cached_pw_graph).await
                                {
                                    *current_clock = resolve_effective_clock(
                                        &pw_snap.clock,
                                        false,
                                        forced_clock_rate,
                                        Instant::now(),
                                    );
                                    *current_pw_node = resolve_auto_pw_node(
                                        config,
                                        &pw_snap.nodes,
                                        Some(snap.bus_name.as_str()),
                                        active_bus_pid,
                                    );
                                }
                                if let Some(ref node) = *current_pw_node {
                                    maybe_match_clock_rate(
                                        config,
                                        node,
                                        current_clock,
                                        forced_clock_rate,
                                        cached_pw_graph.as_mut(),
                                    )
                                    .await;
                                    let spawned = spawn_pw_record_for_node(
                                        config,
                                        node,
                                        current.pcm.spec.clone(),
                                        &current.bit_exact,
                                        active_pw,
                                        emitter,
                                        "Re-attached pw-record after pause resume",
                                    )
                                    .await;
                                    if !spawned {
                                        maybe_restore_clock_rate(
                                            current_clock,
                                            forced_clock_rate,
                                            cached_pw_graph.as_mut(),
                                        )
                                        .await;
                                    }
                                }
                            }
                        }
                    }
                    return;
                }

                // Track changed! Finalize previous session before starting the new one.
                if let Some(prev) = active_session.take() {
                    maybe_finalize_session(
                        prev,
                        config,
                        index,
                        index_path,
                        art_cache,
                        enrichment_client,
                        save_tasks,
                        emitter.cloned(),
                    )
                    .await;
                }
            }

            // Refresh PipeWire node & clock metadata on track start from the live graph cache
            if (config.stream.auto_follow.enabled
                || !config.stream.pipewire_target.trim().is_empty())
                && let Some(pw_snap) = resolve_cached_or_fetch_pw_graph(cached_pw_graph).await
            {
                *current_clock = resolve_effective_clock(
                    &pw_snap.clock,
                    false,
                    forced_clock_rate,
                    Instant::now(),
                );
                *current_pw_node = resolve_auto_pw_node(
                    config,
                    &pw_snap.nodes,
                    Some(snap.bus_name.as_str()),
                    active_bus_pid,
                );
            }

            let mut unity_volume_enforced = None;
            if recording_enabled && config.stream.enforce_unity_volume {
                if let Some(vol) = snap.volume
                    && (vol - 1.0).abs() > 0.015
                {
                    if let Err(err) = set_mpris_volume(conn, &snap.bus_name, 1.0).await {
                        warn!("Failed resetting MPRIS player volume to 1.0: {}", err);
                    } else {
                        info!("Reset MPRIS player volume to 100% for bit-exact recording");
                    }
                }
                if let Some(ref node) = *current_pw_node
                    && node.is_app_stream()
                    && !node.is_unity_volume()
                {
                    if let Err(err) = enforce_node_unity_volume(node).await {
                        warn!("Failed resetting PipeWire node volume to 100%: {}", err);
                    } else {
                        info!(node_id = node.id, "Reset PipeWire node volume to 100%");
                        unity_volume_enforced = Some((node.id, node.serial, Instant::now()));
                    }
                }
            }

            let spec = negotiate_pcm_spec(config, current_pw_node.as_ref(), Some(current_clock));
            let offset_ms = (snap.position_us.max(0) as u64) / 1000;
            // part of a late start the pre-roll can still prepend (only from a capture of this node and spec)
            let late_start_coverage_ms = active_pw
                .as_ref()
                .filter(|(pw, _)| {
                    current_pw_node
                        .as_ref()
                        .is_some_and(|n| pw.matches_single(n.serial, &spec))
                })
                .and_then(|(pw, _)| pw.single_capture())
                .map_or(0, |capture| {
                    pre_roll_coverage_ms(
                        pre_roll,
                        Some(capture),
                        &spec,
                        config.audio.pre_roll_ms,
                        snap_at,
                    )
                });
            let early_skip_reason = if !recording_enabled {
                None
            } else if meta.is_advertisement() {
                Some(InvalidationReason::Advertisement)
            } else if !snap.is_unity_rate() {
                let rate_milli = (snap.rate.unwrap_or(1.0).max(0.0) * 1000.0).round() as u32;
                Some(InvalidationReason::PlaybackRateChanged { rate_milli })
            } else if let Some(existing) =
                index
                    .lock()
                    .await
                    .find_duplicate(config, &meta, Some(&spec))
            {
                Some(InvalidationReason::Duplicate(existing))
            } else if offset_ms.saturating_sub(late_start_coverage_ms)
                > config.completeness.max_start_offset_ms
            {
                Some(InvalidationReason::IncompleteStart {
                    offset_ms,
                    max_allowed_ms: config.completeness.max_start_offset_ms,
                })
            } else {
                None
            };

            if recording_enabled
                && early_skip_reason.is_none()
                && let Some(ref node) = *current_pw_node
            {
                maybe_match_clock_rate(
                    config,
                    node,
                    current_clock,
                    forced_clock_rate,
                    cached_pw_graph.as_mut(),
                )
                .await;
            }

            let (st_opt, detail_opt) =
                audit_bit_exact(config, current_pw_node.as_ref(), &spec, current_clock);
            *bit_exact_status = st_opt.clone();
            *bit_exact_detail = detail_opt.clone();
            let session_bit_exact = st_opt.unwrap_or(BitExactStatus::Unverified);

            let skip_reason = early_skip_reason.or_else(|| {
                if recording_enabled
                    && let Some(ref node) = *current_pw_node
                    && config.stream.bit_exact.strict
                    && !session_bit_exact.is_verified()
                    && !should_defer_strict_unverified(node, &session_bit_exact)
                {
                    let detail =
                        bit_exact_invalidation_detail(&session_bit_exact, detail_opt.as_deref());
                    Some(InvalidationReason::NotBitExact { detail })
                } else {
                    None
                }
            });

            if !recording_enabled || skip_reason.is_some() {
                maybe_restore_clock_rate(
                    current_clock,
                    forced_clock_rate,
                    cached_pw_graph.as_mut(),
                )
                .await;
            }

            // If pw-record is running with an incompatible spec (e.g. rate/bit-depth changed between tracks),
            // stop it immediately so stale-format frames cannot leak into the new session; respawn right away
            // when actively recording so we avoid up to 1s intro dropout waiting for the next tick.
            let spec_changed = active_pw
                .as_ref()
                .is_some_and(|(pw, _)| !same_single_capture_spec(pw.spec(), &spec));
            if spec_changed && let Some((old_pw, _)) = active_pw.take() {
                info!(
                    old_rate = old_pw.spec().sample_rate,
                    new_rate = spec.sample_rate,
                    old_fmt = %old_pw.spec().format,
                    new_fmt = %spec.format,
                    "Stopping pw-record to respawn with new native track format"
                );
                old_pw.stop().await;
            }
            if recording_enabled
                && skip_reason.is_none()
                && let Some(ref node) = *current_pw_node
                && active_pw
                    .as_ref()
                    .is_none_or(|(pw, _)| !pw.matches_single(node.serial, &spec))
            {
                let spawned = spawn_pw_record_for_node(
                    config,
                    node,
                    spec.clone(),
                    &session_bit_exact,
                    active_pw,
                    emitter,
                    "Attached pw-record for new track",
                )
                .await;
                if !spawned {
                    maybe_restore_clock_rate(
                        current_clock,
                        forced_clock_rate,
                        cached_pw_graph.as_mut(),
                    )
                    .await;
                }
            }

            if recording_enabled {
                if let Some(ref reason) = skip_reason {
                    info!(
                        title = %meta.title,
                        artist = %meta.primary_artist(),
                        reason = %reason,
                        "Skipping track"
                    );
                } else {
                    info!(
                        title = %meta.title,
                        artist = %meta.primary_artist(),
                        album = %meta.album,
                        duration_s = meta.duration_ms() / 1000,
                        rate = spec.sample_rate,
                        channels = spec.channels,
                        format = %spec.format,
                        bit_exact = %session_bit_exact,
                        "Recording started"
                    );
                }
            }

            let mut session = RecordingSession::new(
                meta,
                spec,
                session_bit_exact,
                offset_ms,
                snap.position_us,
                skip_reason,
                config
                    .completeness
                    .silence_detection
                    .effective_threshold_db(),
            );
            session.unity_volume_enforced = unity_volume_enforced;
            if !recording_enabled {
                session.skip_buffering = true;
            }
            apply_pre_roll(
                &mut session,
                pre_roll,
                active_pw.as_ref().and_then(|(pw, _)| pw.single_capture()),
                config.audio.pre_roll_ms,
                snap_at,
            );
            // the capture was respawned or changed format after the early check: less was recoverable
            if recording_enabled
                && session.invalidated.is_none()
                && session.started_at_offset_ms > config.completeness.max_start_offset_ms
            {
                let reason = InvalidationReason::IncompleteStart {
                    offset_ms: session.started_at_offset_ms,
                    max_allowed_ms: config.completeness.max_start_offset_ms,
                };
                info!(title = %session.meta.title, reason = %reason, "Skipping track");
                session.invalidate(reason);
                maybe_restore_clock_rate(
                    current_clock,
                    forced_clock_rate,
                    cached_pw_graph.as_mut(),
                )
                .await;
            }
            *active_session = Some(session);
        }

        PlaybackStatus::Paused | PlaybackStatus::Stopped => {
            if paused_since.is_none() {
                *paused_since = Some(Instant::now());
            }

            if recording_enabled
                && let Some(session) = active_session.as_mut()
                && !session.skip_buffering
            {
                match classify_paused_or_stopped_session(session, config, &snap.status) {
                    PausedOrStoppedAction::Finalize => {
                        // Track reached its full length (e.g. end of album/queue)
                        if let Some(finished) = active_session.take() {
                            maybe_finalize_session(
                                finished,
                                config,
                                index,
                                index_path,
                                art_cache,
                                enrichment_client,
                                save_tasks,
                                emitter.cloned(),
                            )
                            .await;
                        }
                    }
                    PausedOrStoppedAction::RestartTake => {
                        // some players report Stopped for a moment while skipping to the next track;
                        // start the take over instead of discarding it, so a replay from 0 is not saved twice
                        session.restart_take();
                    }
                    PausedOrStoppedAction::Invalidate(reason) => {
                        info!(
                            title = %session.meta.title,
                            reason = %reason,
                            "Discarding incomplete or invalid recording"
                        );
                        session.invalidate(reason);
                    }
                    PausedOrStoppedAction::KeepPaused => {}
                }
            }
        }

        PlaybackStatus::Unknown(_) => {}
    }
}

#[derive(Debug, PartialEq, Eq)]
enum PausedOrStoppedAction {
    Finalize,
    RestartTake,
    Invalidate(InvalidationReason),
    KeepPaused,
}

fn classify_paused_or_stopped_session(
    session: &RecordingSession,
    config: &Config,
    status: &PlaybackStatus,
) -> PausedOrStoppedAction {
    match validate_completeness(session, config) {
        Ok(()) => PausedOrStoppedAction::Finalize,
        Err(
            reason @ (InvalidationReason::StreamSilent { .. }
            | InvalidationReason::Advertisement
            | InvalidationReason::SpoolWriteFailed),
        ) => PausedOrStoppedAction::Invalidate(reason),
        Err(reason @ InvalidationReason::MissingMetadata) => {
            if *status == PlaybackStatus::Stopped && session.just_started() {
                PausedOrStoppedAction::RestartTake
            } else if *status == PlaybackStatus::Paused
                && config.completeness.allow_pause
                && !session.is_track_end(config.completeness.duration_tolerance_ms)
            {
                PausedOrStoppedAction::KeepPaused
            } else {
                PausedOrStoppedAction::Invalidate(reason)
            }
        }
        Err(reason @ InvalidationReason::NotBitExact { .. }) => {
            if *status == PlaybackStatus::Stopped
                && session.just_started()
                && session.bit_exact == BitExactStatus::Unverified
            {
                PausedOrStoppedAction::RestartTake
            } else if *status == PlaybackStatus::Stopped
                || !config.completeness.allow_pause
                || session.bit_exact != BitExactStatus::Unverified
                || session.is_track_end(config.completeness.duration_tolerance_ms)
            {
                PausedOrStoppedAction::Invalidate(reason)
            } else {
                PausedOrStoppedAction::KeepPaused
            }
        }
        Err(_) if *status == PlaybackStatus::Stopped && session.just_started() => {
            PausedOrStoppedAction::RestartTake
        }
        Err(_) if *status == PlaybackStatus::Stopped || !config.completeness.allow_pause => {
            let reason = if *status == PlaybackStatus::Stopped {
                InvalidationReason::TooShort {
                    captured_ms: session.captured_ms(),
                    expected_ms: session.meta.duration_ms(),
                }
            } else {
                InvalidationReason::PausedMidTrack
            };
            PausedOrStoppedAction::Invalidate(reason)
        }
        Err(_) => PausedOrStoppedAction::KeepPaused,
    }
}

fn reap_finished_save_tasks(save_tasks: &mut JoinSet<()>) {
    while let Some(res) = save_tasks.try_join_next() {
        if let Err(err) = res {
            error!(error = %err, "Background track save task failed");
        }
    }
}

async fn drain_save_tasks(save_tasks: &mut JoinSet<()>, timeout: Duration) {
    reap_finished_save_tasks(save_tasks);
    if save_tasks.is_empty() {
        return;
    }
    info!(
        pending = save_tasks.len(),
        "Waiting for in-flight track saves to finish before shutdown"
    );
    let drain = async {
        while let Some(res) = save_tasks.join_next().await {
            if let Err(err) = res {
                warn!(error = %err, "Background track save task failed");
            }
        }
    };
    if tokio::time::timeout(timeout, drain).await.is_err() {
        warn!(
            remaining = save_tasks.len(),
            "Timed out waiting for in-flight track saves on shutdown"
        );
    }
}

#[allow(clippy::too_many_arguments)]
async fn maybe_finalize_session(
    mut session: RecordingSession,
    config: &Config,
    index: &Arc<Mutex<RecordedIndex>>,
    index_path: &Path,
    art_cache: &Arc<Mutex<CoverArtCache>>,
    enrichment_client: &Arc<EnrichmentClient>,
    save_tasks: &mut JoinSet<()>,
    emitter: Option<IpcEmitter>,
) {
    if session.skip_buffering && session.invalidated.is_none() {
        return;
    }

    if let Err(reason) = validate_completeness(&session, config) {
        if !matches!(
            reason,
            InvalidationReason::Duplicate(_) | InvalidationReason::Advertisement
        ) {
            info!(
                title = %session.meta.title,
                artist = %session.meta.primary_artist(),
                reason = %reason,
                "Track not saved"
            );
        }
        return;
    }

    // Re-check duplicates right before encoding
    let verified_spec = session.bit_exact.is_verified().then_some(&session.pcm.spec);
    if let Some(existing) = index
        .lock()
        .await
        .find_duplicate(config, &session.meta, verified_spec)
    {
        info!(
            title = %session.meta.title,
            existing = %existing.display(),
            "Skipping duplicate before save"
        );
        return;
    }

    // a jump back right before the end keeps the take going; cut only a clear second play, so leading silence does not cost the ending
    if session.captured_ms()
        > session.meta.duration_ms() + config.completeness.duration_tolerance_ms
    {
        session.truncate_to_track_length();
    }

    let (plan, notice) = resolve_multi_stream_plan(
        config.audio.format,
        MultiStreamLayout::SeparateChannels,
        session.pcm.spec.channels,
        &session.sources,
        has_ffmpeg_in_path(),
    );
    if let Some(msg) = notice {
        info!("{msg}");
    }
    let output_path = render_track_path_with_ext(config, &session.meta, plan.extension());
    if plan.extension() != config.audio.format.extension() && file_exists_non_empty(&output_path) {
        info!(
            title = %session.meta.title,
            existing = %output_path.display(),
            "Skipping duplicate fallback recording already on disk"
        );
        return;
    }
    let reservation = PathReservation::reserve(output_path.clone());
    let captured_ms = session.captured_ms();
    spawn_save_session(
        session,
        output_path,
        captured_ms,
        plan,
        reservation,
        config,
        index,
        index_path,
        art_cache,
        enrichment_client,
        save_tasks,
        emitter,
    );
}

#[allow(clippy::too_many_arguments)]
async fn finalize_active_session(
    session: RecordingSession,
    config: &Config,
    index: &Arc<Mutex<RecordedIndex>>,
    index_path: &Path,
    art_cache: &Arc<Mutex<CoverArtCache>>,
    enrichment_client: &Arc<EnrichmentClient>,
    save_tasks: &mut JoinSet<()>,
    emitter: Option<IpcEmitter>,
) {
    if session.manual {
        if !session.pcm.is_empty() {
            finalize_manual_session(
                session,
                config,
                index,
                index_path,
                art_cache,
                enrichment_client,
                save_tasks,
                emitter,
            );
        }
    } else {
        maybe_finalize_session(
            session,
            config,
            index,
            index_path,
            art_cache,
            enrichment_client,
            save_tasks,
            emitter,
        )
        .await;
    }
}

/// Source names (channel order) of a take that keeps its streams apart; empty for one source
/// or a mixdown, so recent entries offer `split` only where it applies.
fn multi_stream_source_names(
    sources: &[ChannelSource],
    plan: MultiStreamEncodingPlan,
) -> Vec<String> {
    let mut kept: Vec<_> = sources
        .iter()
        .filter(|s| !s.channel_indices.is_empty())
        .collect();
    if kept.len() < 2
        || matches!(
            plan,
            MultiStreamEncodingPlan::MixDown(_)
                | MultiStreamEncodingPlan::SeparateChannels(OutputFormat::M4a)
        )
    {
        return Vec::new();
    }
    kept.sort_by_key(|s| s.channel_indices[0]);
    kept.into_iter().map(source_display_name).collect()
}

fn select_pcm_bytes_for_encoding<'a>(pcm: &'a PcmBuffer, config: &Config) -> PcmSource<'a> {
    if !config.audio.trim_silence {
        return pcm.source();
    }
    let trimmed = match trim_silence_source(
        pcm.source(),
        &pcm.spec,
        config.audio.silence_threshold_db,
        config.audio.max_trim_ms,
    ) {
        Ok(trimmed) => trimmed,
        Err(err) => {
            warn!(error = %err, "Failed reading PCM spool for silence trimming; using untrimmed PCM");
            return pcm.source();
        }
    };
    if trimmed.is_empty() && !pcm.is_empty() {
        warn!(
            raw_bytes = pcm.len_bytes(),
            "Silence trimming removed all frames; falling back to untrimmed PCM"
        );
        pcm.source()
    } else {
        trimmed
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_save_session(
    session: RecordingSession,
    output_path: PathBuf,
    captured_ms: u64,
    plan: MultiStreamEncodingPlan,
    reservation: PathReservation,
    config: &Config,
    index: &Arc<Mutex<RecordedIndex>>,
    index_path: &Path,
    art_cache: &Arc<Mutex<CoverArtCache>>,
    enrichment_client: &Arc<EnrichmentClient>,
    save_tasks: &mut JoinSet<()>,
    emitter: Option<IpcEmitter>,
) {
    let cfg = config.clone();
    let idx = Arc::clone(index);
    let idx_path = index_path.to_path_buf();
    let cache = Arc::clone(art_cache);
    let enricher = Arc::clone(enrichment_client);
    // Background encoding outlives short-lived commands (e.g. `ctl stop-manual`),
    // so save errors must broadcast to all connected clients just like `TrackSaved`.
    let emitter = emitter.map(|em| em.scoped_for_client(None));

    reap_finished_save_tasks(save_tasks);
    save_tasks.spawn(async move {
        let _reservation = reservation;
        let mut enrichment_result = if cfg.enrichment.enabled
            && session.has_mpris_metadata
            && !SHUTTING_DOWN.load(Ordering::Relaxed)
        {
            let query = TrackLookupQuery::from(&session.meta);
            Some(enricher.enrich_query(&query, &cfg.enrichment).await)
        } else {
            None
        };
        let enriched = enrichment_result.as_ref().map(|r| &r.metadata);

        let mut cover_bytes = if let Some(ref art_url) = session.meta.art_url {
            match fetch_cover_art(art_url, &cache).await {
                Ok(bytes) => bytes,
                Err(err) => {
                    warn!(url = %art_url, error = %err, "Failed fetching cover art");
                    None
                }
            }
        } else {
            None
        };

        if let Some(en) = enriched
            && (cover_bytes.is_none() || cfg.enrichment.prefer_high_res_cover)
        {
            for enriched_cover_url in &en.cover_urls {
                if let Ok(Some(enriched_bytes)) = fetch_cover_art(enriched_cover_url, &cache).await
                {
                    let should_use = cover_bytes
                        .as_ref()
                        .is_none_or(|orig| enriched_bytes.len() > orig.len());
                    if should_use {
                        cover_bytes = Some(enriched_bytes);
                    }
                    break;
                }
            }
        }

        let pcm_slice = select_pcm_bytes_for_encoding(&session.pcm, &cfg);

        match encode_and_tag_audio_with_plan(
            pcm_slice,
            &session.pcm.spec,
            &session.meta,
            &cfg,
            &output_path,
            cover_bytes.as_deref(),
            enriched,
            &session.sources,
            plan,
        )
        .await
        {
            Ok(()) => {
                let mut lrc_sidecar_failed = false;
                if cfg.enrichment.write_lrc_sidecar
                    && let Some(en) = enriched
                    && let Some(ref synced) = en.synced_lyrics
                    && let Err(err) = write_lrc_sidecar(&output_path, synced).await
                {
                    lrc_sidecar_failed = true;
                    warn!(
                        path = %output_path.display(),
                        error = %err,
                        "Failed writing .lrc sidecar file"
                    );
                }
                if lrc_sidecar_failed && let Some(ref mut res) = enrichment_result {
                    res.answered.retain(|p| p != PROVIDER_LRCLIB);
                }
                let enrichment_record = enrichment_result
                    .as_ref()
                    .filter(|r| !r.answered.is_empty())
                    .map(|r| EnrichmentRecord::new(now_unix(), r.answered.clone()));
                let (saved_entry, index_count) = {
                    let mut guard = idx.lock().await;
                    reload_index_if_present(&mut guard, &idx_path);
                    let superseded = if session.manual || !session.bit_exact.is_verified() {
                        Vec::new()
                    } else {
                        guard.superseded_copies(&cfg, &session.meta, &session.pcm.spec)
                    };
                    if session.manual {
                        guard.record_manual_entry(
                            &session.meta,
                            output_path.clone(),
                            captured_ms,
                            enrichment_record,
                            multi_stream_source_names(&session.sources, plan),
                        );
                    } else {
                        guard.record_entry(
                            &session.meta,
                            output_path.clone(),
                            captured_ms,
                            enrichment_record,
                        );
                    }
                    if let Err(err) = guard.save(&idx_path) {
                        error!("Failed saving recorded index: {}", err);
                    }
                    for old in superseded.iter().filter(|p| **p != output_path) {
                        match remove_recording(&cfg.resolved_output_dir(), old) {
                            Ok(()) => {
                                info!(path = %old.display(), "Removed lower-quality copy")
                            }
                            Err(err) => warn!(
                                path = %old.display(),
                                error = %err,
                                "Failed removing lower-quality copy"
                            ),
                        }
                    }
                    let entry = guard.entries.last().map(IpcRecordedEntry::from);
                    (entry, guard.entries.len())
                };
                info!(
                    title = %session.meta.title,
                    artist = %session.meta.primary_artist(),
                    path = %output_path.display(),
                    duration_s = captured_ms / 1000,
                    "{}",
                    if session.manual {
                        "Saved manual recording"
                    } else {
                        "Saved complete track"
                    }
                );
                if let Some(ref em) = emitter {
                    if let Some(entry) = saved_entry {
                        em.emit(IpcEvent::TrackSaved { entry, index_count });
                    }
                    emit_recent_tracks(em, &idx, 15).await;
                }
            }
            Err(err) => {
                error!(
                    title = %session.meta.title,
                    error = %err,
                    "{}",
                    if session.manual {
                        "Failed encoding/tagging manual recording"
                    } else {
                        "Failed encoding/tagging audio"
                    }
                );
                if session.manual {
                    write_manual_wav_fallback(
                        pcm_slice,
                        &session.pcm.spec,
                        &session.meta,
                        &session.sources,
                        &cfg,
                        &output_path,
                    )
                    .await;
                }
                if let Some(ref em) = emitter {
                    em.emit_error(t!(
                        "error.save_track",
                        title = session.meta.title,
                        err = format!("{err:#}")
                    ));
                }
            }
        }
    });
}

/// A manual take cannot be replayed, so keep the raw audio when the configured encoder fails.
async fn write_manual_wav_fallback(
    pcm: PcmSource<'_>,
    spec: &PcmSpec,
    meta: &TrackMetadata,
    sources: &[ChannelSource],
    cfg: &Config,
    output_path: &Path,
) -> Option<PathBuf> {
    let mut wav_path = output_path.with_extension("wav");
    if wav_path == output_path || wav_path.exists() {
        wav_path = output_path.with_extension("fallback.wav");
    }
    match encode_and_tag_audio_with_plan(
        pcm,
        spec,
        meta,
        cfg,
        &wav_path,
        None,
        None,
        sources,
        MultiStreamEncodingPlan::SeparateChannels(OutputFormat::Wav),
    )
    .await
    {
        Ok(()) => {
            warn!(path = %wav_path.display(), "Saved manual recording as WAV fallback");
            Some(wav_path)
        }
        Err(err) => {
            error!(path = %wav_path.display(), error = %err, "Failed writing WAV fallback");
            None
        }
    }
}

fn resolve_effective_manual_targets_with_node(
    requested: &[String],
    config: &Config,
    current_pw_node: Option<&PipeWireNode>,
) -> Vec<String> {
    let from_req = normalize_manual_targets(requested);
    if !from_req.is_empty() {
        return from_req;
    }
    let from_cfg = normalize_manual_targets(&config.manual.default_targets);
    if !from_cfg.is_empty() {
        return from_cfg;
    }
    let fallback = config.stream.pipewire_target.trim();
    if !fallback.is_empty() {
        return vec![fallback.to_string()];
    }
    if config.stream.auto_follow.enabled
        && let Some(node) = current_pw_node
    {
        return vec![node.serial.to_string()];
    }
    Vec::new()
}

fn resolve_effective_manual_targets(requested: &[String], config: &Config) -> Vec<String> {
    resolve_effective_manual_targets_with_node(requested, config, None)
}

fn build_single_channel_source(
    target: &str,
    node: &PipeWireNode,
    ports: &[PipeWirePort],
    spec: &PcmSpec,
) -> ChannelSource {
    let resolved_ports = resolve_source_ports(node, ports);
    if resolved_ports.len() == spec.channels as usize {
        return build_channel_sources(&[(target.to_string(), node.clone(), resolved_ports)])
            .into_iter()
            .next()
            .unwrap();
    }
    let channel_indices: Vec<u16> = (0..spec.channels.max(1)).collect();
    let channel_names: Vec<String> = (0..spec.channels.max(1))
        .map(|i| {
            spec.channel_positions
                .get(i as usize)
                .cloned()
                .unwrap_or_else(|| format!("AUX{i}"))
        })
        .collect();
    let display_name = {
        let name = node.display_name().trim();
        if name.is_empty() {
            target.to_string()
        } else {
            name.to_string()
        }
    };
    ChannelSource {
        target: target.to_string(),
        node_id: node.id,
        serial: node.serial,
        display_name,
        media_class: node.media_class.clone(),
        channel_indices,
        channel_names,
    }
}

#[derive(Debug)]
enum MultiTargetResolveError {
    TargetNotActive(String),
    NoPortsForTarget(String),
}

fn resolve_multi_targets_in_snapshot(
    targets: &[String],
    pw_snap: &PipeWireSnapshot,
) -> std::result::Result<Vec<(String, PipeWireNode, Vec<PipeWirePort>)>, MultiTargetResolveError> {
    let mut resolved = Vec::with_capacity(targets.len());
    let mut seen_node_ids = HashSet::new();

    for target in targets {
        let Some(node) = find_matching_node(&pw_snap.nodes, target) else {
            return Err(MultiTargetResolveError::TargetNotActive(target.clone()));
        };
        if !seen_node_ids.insert(node.id) {
            debug!(
                target = %target,
                node_id = node.id,
                "Skipping duplicate multi-stream target resolving to the same PipeWire node"
            );
            continue;
        }
        let ports = resolve_source_ports(&node, &pw_snap.ports);
        if ports.is_empty() {
            return Err(MultiTargetResolveError::NoPortsForTarget(target.clone()));
        }
        resolved.push((target.clone(), node, ports));
    }

    Ok(resolved)
}

fn normalize_custom_title(requested: Option<&str>) -> Option<String> {
    requested
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

async fn enforce_manual_unity_volume(config: &Config, node: &PipeWireNode) {
    if node.is_app_stream() && config.stream.enforce_unity_volume && !node.is_unity_volume() {
        let _ = enforce_node_unity_volume(node).await;
    }
}

/// Encoding plan for a single-target manual take, checked before anything is stopped or spawned.
fn single_target_plan(
    config: &Config,
    target: &str,
    node: &PipeWireNode,
    ports: &[PipeWirePort],
    clock: &PipeWireClockInfo,
    layout: MultiStreamLayout,
) -> (MultiStreamEncodingPlan, Option<String>) {
    let spec = negotiate_pcm_spec(config, Some(node), Some(clock));
    let sources = vec![build_single_channel_source(target, node, ports, &spec)];
    resolve_multi_stream_plan(
        config.audio.format,
        layout,
        spec.channels,
        &sources,
        has_ffmpeg_in_path(),
    )
}

#[allow(clippy::too_many_arguments)]
async fn start_manual_recording(
    conn: &Connection,
    config: &Config,
    index: &Arc<Mutex<RecordedIndex>>,
    index_path: &Path,
    art_cache: &Arc<Mutex<CoverArtCache>>,
    enrichment_client: &Arc<EnrichmentClient>,
    save_tasks: &mut JoinSet<()>,
    emitter: Option<&IpcEmitter>,
    active_bus: Option<&str>,
    last_player: &mut Option<PlayerSnapshot>,
    active_session: &mut Option<RecordingSession>,
    active_pw: &mut Option<(ActivePwCapture, tokio::sync::mpsc::Receiver<PwStreamEvent>)>,
    cached_pw_graph: &mut Option<PwGraphSnapshot>,
    current_pw_node: &mut Option<PipeWireNode>,
    multi_any_source_running: &mut Option<bool>,
    current_clock: &mut PipeWireClockInfo,
    bit_exact_status: &mut Option<BitExactStatus>,
    bit_exact_detail: &mut Option<String>,
    forced_clock_rate: &mut Option<ForcedClockRate>,
    requested_targets: Vec<String>,
    requested_layout: Option<MultiStreamLayout>,
    requested_title: Option<String>,
) {
    if active_session.as_ref().is_some_and(|s| s.manual) {
        return;
    }

    let targets = resolve_effective_manual_targets_with_node(
        &requested_targets,
        config,
        current_pw_node.as_ref(),
    );
    if targets.is_empty() {
        warn!("Cannot start manual recording: no PipeWire target selected");
        if let Some(em) = emitter {
            em.emit_error(t!("error.no_pipewire_target"));
        }
        return;
    }

    let effective_layout = requested_layout.unwrap_or(config.manual.layout);
    let custom_title = normalize_custom_title(requested_title.as_deref());

    let pw_snap = match cached_pw_graph.clone() {
        Some(snap) => snap,
        None => match PwGraphSnapshot::fetch_once().await {
            Ok(snap) => {
                *cached_pw_graph = Some(snap.clone());
                snap
            }
            Err(err) => {
                let first = &targets[0];
                warn!(target = %first, error = %err, "pw-dump lookup failed starting manual recording");
                if let Some(em) = emitter {
                    em.emit_error(t!("error.target_not_active", target = first));
                }
                return;
            }
        },
    };
    *current_clock =
        resolve_effective_clock(&pw_snap.clock, false, forced_clock_rate, Instant::now());

    if targets.len() > 1 {
        let resolved = match resolve_multi_targets_in_snapshot(&targets, &pw_snap) {
            Ok(list) => list,
            Err(MultiTargetResolveError::TargetNotActive(t_name)) => {
                warn!(target = %t_name, "Cannot start multi-stream manual recording: target node not active");
                if let Some(em) = emitter {
                    em.emit_error(t!("error.target_not_active", target = t_name));
                }
                return;
            }
            Err(MultiTargetResolveError::NoPortsForTarget(t_name)) => {
                warn!(target = %t_name, "Cannot start multi-stream manual recording: no capturable ports");
                if let Some(em) = emitter {
                    em.emit_error(t!("error.no_ports_for_target", target = t_name));
                }
                return;
            }
        };

        if resolved.len() > 1 {
            let total_channels: u16 = resolved
                .iter()
                .map(|(_, _, ports)| ports.len() as u16)
                .sum();
            let sources = build_channel_sources(&resolved);
            let (plan, _) = resolve_multi_stream_plan(
                config.audio.format,
                effective_layout,
                total_channels,
                &sources,
                has_ffmpeg_in_path(),
            );
            if let Err(err) = check_multi_stream_plan_requirements(plan) {
                warn!(error = %err, "Missing encoder dependency for multi-stream recording");
                if let Some(em) = emitter {
                    em.emit_error(t!(
                        "error.format_unavailable",
                        format = plan.extension(),
                        err = format!("{err:#}")
                    ));
                }
                return;
            }

            if let Some(auto_session) = active_session.take() {
                maybe_finalize_session(
                    auto_session,
                    config,
                    index,
                    index_path,
                    art_cache,
                    enrichment_client,
                    save_tasks,
                    emitter.cloned(),
                )
                .await;
            }

            if let Some((old_pw, _)) = active_pw.take() {
                old_pw.stop().await;
            }

            maybe_restore_clock_rate(current_clock, forced_clock_rate, cached_pw_graph.as_mut())
                .await;

            let node_refs: Vec<&PipeWireNode> = resolved.iter().map(|(_, n, _)| n).collect();
            let spec = negotiate_multi_pcm_spec(
                config,
                &node_refs,
                total_channels,
                effective_layout,
                Some(current_clock),
            );

            for (_, node, _) in &resolved {
                enforce_manual_unity_volume(config, node).await;
            }

            match PwMultiRecorderProcess::spawn(&resolved, spec.clone()).await {
                Ok((multi_pw, rx)) => {
                    let sources = multi_pw.sources.clone();
                    let source_summary = sources
                        .iter()
                        .map(|s| s.display_name.as_str())
                        .collect::<Vec<_>>()
                        .join(" + ");
                    let mut meta = TrackMetadata::manual_fallback(&source_summary, now_unix());
                    let has_custom_title = custom_title.is_some();
                    if let Some(t) = custom_title {
                        meta.title = t;
                    }
                    info!(
                        title = %meta.title,
                        sources = %source_summary,
                        layout = %effective_layout,
                        rate = spec.sample_rate,
                        channels = spec.channels,
                        format = %spec.format,
                        "Multi-stream manual recording started"
                    );
                    let (representative_node, any_running) =
                        refresh_multi_stream_node_state(&sources, &pw_snap.nodes);
                    *active_pw = Some((ActivePwCapture::Multi(multi_pw), rx));
                    *current_pw_node =
                        representative_node.or_else(|| resolved.first().map(|(_, n, _)| n.clone()));
                    *multi_any_source_running = Some(any_running);
                    *bit_exact_status = None;
                    *bit_exact_detail = None;
                    *active_session = Some(RecordingSession::new_manual_multi(
                        meta,
                        false,
                        has_custom_title,
                        spec,
                        BitExactStatus::Unverified,
                        config
                            .completeness
                            .silence_detection
                            .effective_threshold_db(),
                        sources,
                        Some(effective_layout),
                    ));
                }
                Err(err) => {
                    error!("Failed to start multi-stream pw-record: {}", err);
                    if let Some(em) = emitter {
                        em.emit_error(t!("error.start_pw_record", err = format!("{err:#}")));
                    }
                }
            }
            return;
        }
    }

    // Single-target manual recording path
    let target = &targets[0];
    let Some(node) = find_matching_node(&pw_snap.nodes, target) else {
        warn!(target = %target, "Cannot start manual recording: target node not active");
        if let Some(em) = emitter {
            em.emit_error(t!("error.target_not_active", target = target));
        }
        return;
    };

    let (preflight_plan, _) = single_target_plan(
        config,
        target,
        &node,
        &pw_snap.ports,
        current_clock,
        effective_layout,
    );
    if let Err(err) = check_multi_stream_plan_requirements(preflight_plan) {
        warn!(error = %err, "Missing encoder dependency for manual recording");
        if let Some(em) = emitter {
            em.emit_error(t!(
                "error.format_unavailable",
                format = preflight_plan.extension(),
                err = format!("{err:#}")
            ));
        }
        return;
    }

    if let Some(auto_session) = active_session.take() {
        maybe_finalize_session(
            auto_session,
            config,
            index,
            index_path,
            art_cache,
            enrichment_client,
            save_tasks,
            emitter.cloned(),
        )
        .await;
    }

    maybe_match_clock_rate(
        config,
        &node,
        current_clock,
        forced_clock_rate,
        cached_pw_graph.as_mut(),
    )
    .await;
    let spec = negotiate_pcm_spec(config, Some(&node), Some(current_clock));
    let sources = vec![build_single_channel_source(
        target,
        &node,
        &pw_snap.ports,
        &spec,
    )];

    let (st_opt, detail_opt) = audit_bit_exact(config, Some(&node), &spec, current_clock);
    *bit_exact_status = st_opt.clone();
    *bit_exact_detail = detail_opt.clone();
    let session_bit_exact = st_opt.unwrap_or(BitExactStatus::Unverified);
    if !session_bit_exact.is_verified()
        && (config.stream.bit_exact.audit || config.stream.bit_exact.strict)
    {
        warn!(
            status = %session_bit_exact,
            detail = ?detail_opt,
            "Manual recording audio path is not verified bit-exact (continuing without abort)"
        );
    }

    let needs_spawn = active_pw
        .as_ref()
        .is_none_or(|(pw, _)| !pw.matches_single(node.serial, &spec));
    if needs_spawn
        && !spawn_pw_record_for_node(
            config,
            &node,
            spec.clone(),
            &session_bit_exact,
            active_pw,
            emitter,
            "Attached pw-record for manual recording",
        )
        .await
    {
        maybe_restore_clock_rate(current_clock, forced_clock_rate, cached_pw_graph.as_mut()).await;
        return;
    }

    *current_pw_node = Some(node.clone());
    *multi_any_source_running = None;

    let (meta, has_mpris_metadata, has_custom_title) = if let Some(t) = custom_title {
        let mut fallback = TrackMetadata::manual_fallback(node.display_name(), now_unix());
        fallback.title = t;
        (fallback, false, true)
    } else {
        let mpris_meta = if node.is_input_source() {
            None
        } else {
            let existing = usable_playing_metadata(last_player.as_ref());
            if existing.is_some() {
                existing
            } else if let Some(bus) = active_bus
                && let Ok(snap) = query_player_snapshot(conn, bus).await
            {
                let found = usable_playing_metadata(Some(&snap));
                *last_player = Some(snap);
                found
            } else {
                None
            }
        };

        match mpris_meta {
            Some(meta) => (meta, true, false),
            None => (
                TrackMetadata::manual_fallback(node.display_name(), now_unix()),
                false,
                false,
            ),
        }
    };

    info!(
        title = %meta.title,
        artist = %meta.primary_artist(),
        has_mpris_metadata,
        source = %node.display_name(),
        layout = %effective_layout,
        rate = spec.sample_rate,
        channels = spec.channels,
        format = %spec.format,
        bit_exact = %session_bit_exact,
        "Manual recording started"
    );

    *active_session = Some(RecordingSession::new_manual_multi(
        meta,
        has_mpris_metadata,
        has_custom_title,
        spec,
        session_bit_exact,
        config
            .completeness
            .silence_detection
            .effective_threshold_db(),
        sources,
        Some(effective_layout),
    ));
}

fn clear_stale_manual_pw_node(
    config: &Config,
    session: Option<&RecordingSession>,
    was_multi_pw: bool,
    current_pw_node: &mut Option<PipeWireNode>,
    multi_any_source_running: &mut Option<bool>,
    bit_exact_status: &mut Option<BitExactStatus>,
    bit_exact_detail: &mut Option<String>,
) {
    *multi_any_source_running = None;
    let clear_node = was_multi_pw
        || config.stream.auto_follow.enabled
        || session.is_some_and(|s| {
            s.sources.len() > 1
                || s.sources
                    .first()
                    .is_some_and(|src| src.target.trim() != config.stream.pipewire_target.trim())
        });
    if clear_node {
        *current_pw_node = None;
        *bit_exact_status = None;
        *bit_exact_detail = None;
    }
}

#[allow(clippy::too_many_arguments)]
async fn stop_manual_recording(
    config: &Config,
    index: &Arc<Mutex<RecordedIndex>>,
    index_path: &Path,
    art_cache: &Arc<Mutex<CoverArtCache>>,
    enrichment_client: &Arc<EnrichmentClient>,
    save_tasks: &mut JoinSet<()>,
    emitter: Option<&IpcEmitter>,
    cached_pw_graph: &mut Option<PwGraphSnapshot>,
    active_session: &mut Option<RecordingSession>,
    active_pw: &mut Option<(ActivePwCapture, tokio::sync::mpsc::Receiver<PwStreamEvent>)>,
    current_pw_node: &mut Option<PipeWireNode>,
    multi_any_source_running: &mut Option<bool>,
    current_clock: &mut PipeWireClockInfo,
    bit_exact_status: &mut Option<BitExactStatus>,
    bit_exact_detail: &mut Option<String>,
    forced_clock_rate: &mut Option<ForcedClockRate>,
) {
    if !active_session.as_ref().is_some_and(|s| s.manual) {
        return;
    }

    let was_multi_pw = matches!(active_pw.as_ref(), Some((ActivePwCapture::Multi(_), _)));
    clear_stale_manual_pw_node(
        config,
        active_session.as_ref(),
        was_multi_pw,
        current_pw_node,
        multi_any_source_running,
        bit_exact_status,
        bit_exact_detail,
    );

    if let Some(session) = active_session.take() {
        finalize_manual_session(
            session,
            config,
            index,
            index_path,
            art_cache,
            enrichment_client,
            save_tasks,
            emitter.cloned(),
        );
    }

    if let Some((pw, _)) = active_pw.take() {
        pw.stop().await;
    }
    maybe_restore_clock_rate(current_clock, forced_clock_rate, cached_pw_graph.as_mut()).await;
}

#[allow(clippy::too_many_arguments)]
async fn cancel_manual_recording(
    config: &Config,
    cached_pw_graph: &mut Option<PwGraphSnapshot>,
    active_session: &mut Option<RecordingSession>,
    active_pw: &mut Option<(ActivePwCapture, tokio::sync::mpsc::Receiver<PwStreamEvent>)>,
    current_pw_node: &mut Option<PipeWireNode>,
    multi_any_source_running: &mut Option<bool>,
    current_clock: &mut PipeWireClockInfo,
    bit_exact_status: &mut Option<BitExactStatus>,
    bit_exact_detail: &mut Option<String>,
    forced_clock_rate: &mut Option<ForcedClockRate>,
) {
    if !active_session.as_ref().is_some_and(|s| s.manual) {
        return;
    }

    let was_multi_pw = matches!(active_pw.as_ref(), Some((ActivePwCapture::Multi(_), _)));
    clear_stale_manual_pw_node(
        config,
        active_session.as_ref(),
        was_multi_pw,
        current_pw_node,
        multi_any_source_running,
        bit_exact_status,
        bit_exact_detail,
    );

    if let Some(session) = active_session.take() {
        info!(
            title = %session.meta.title,
            captured_ms = session.captured_ms(),
            "Discarded manual recording"
        );
    }

    if let Some((pw, _)) = active_pw.take() {
        pw.stop().await;
    }
    maybe_restore_clock_rate(current_clock, forced_clock_rate, cached_pw_graph.as_mut()).await;
}

#[allow(clippy::too_many_arguments)]
fn finalize_manual_session(
    mut session: RecordingSession,
    config: &Config,
    index: &Arc<Mutex<RecordedIndex>>,
    index_path: &Path,
    art_cache: &Arc<Mutex<CoverArtCache>>,
    enrichment_client: &Arc<EnrichmentClient>,
    save_tasks: &mut JoinSet<()>,
    emitter: Option<IpcEmitter>,
) {
    let captured_ms = session.captured_ms();
    if session.pcm.is_empty() || captured_ms == 0 {
        warn!(title = %session.meta.title, "Manual recording captured no audio");
        if let Some(ref em) = emitter {
            em.emit_error(t!("error.empty_manual_recording"));
        }
        return;
    }

    let layout = session
        .layout
        .unwrap_or(MultiStreamLayout::SeparateChannels);
    let (plan, notice) = resolve_multi_stream_plan(
        config.audio.format,
        layout,
        session.pcm.spec.channels,
        &session.sources,
        has_ffmpeg_in_path(),
    );
    if let Some(msg) = notice {
        info!("{msg}");
    }

    session.meta.length_us = captured_ms.saturating_mul(1000);
    let (output_path, reservation) =
        PathReservation::reserve_unique_with_ext(config, &session.meta, plan.extension());
    spawn_save_session(
        session,
        output_path,
        captured_ms,
        plan,
        reservation,
        config,
        index,
        index_path,
        art_cache,
        enrichment_client,
        save_tasks,
        emitter,
    );
}

fn is_known_audio_extension(ext: &str) -> bool {
    OutputFormat::is_known_extension(ext) || ext.eq_ignore_ascii_case("mka")
}

fn adjust_cli_output_extension(path: PathBuf, required_ext: &str) -> PathBuf {
    if let Some(ext) = path.extension().and_then(|e| e.to_str()) {
        if ext.eq_ignore_ascii_case(required_ext) {
            return path;
        }
        if is_known_audio_extension(ext) {
            return path.with_extension(required_ext);
        }
    }
    let mut os = path.into_os_string();
    os.push(".");
    os.push(required_ext);
    PathBuf::from(os)
}

/// Standalone single- or multi-stream manual recording command (`pipewire-recorder record`).
pub async fn run_manual_record_cli(
    config: Config,
    requested_targets: Vec<String>,
    requested_layout: Option<MultiStreamLayout>,
    requested_title: Option<String>,
    requested_output: Option<PathBuf>,
    duration_secs: Option<u64>,
) -> Result<()> {
    apply_spool_settings(&config);
    let targets = resolve_effective_manual_targets(&requested_targets, &config);
    if targets.is_empty() {
        anyhow::bail!(
            "no PipeWire target specified: pass --target <TARGET> (repeatable) or configure manual.default_targets / stream.pipewire_target; run `pipewire-recorder list-streams` to list active targets"
        );
    }

    let layout = requested_layout.unwrap_or(config.manual.layout);
    let custom_title = normalize_custom_title(requested_title.as_deref());

    restore_clock_rate_left_by_crash().await;
    let pw_snap = PwGraphSnapshot::fetch_once().await?;
    let mut clock = pw_snap.clock.clone();
    let mut forced_clock_rate: Option<ForcedClockRate> = None;

    enum ResolvedCliTarget {
        Multi(Vec<(String, PipeWireNode, Vec<PipeWirePort>)>),
        Single(String, Box<PipeWireNode>),
    }

    let resolved_target = if targets.len() > 1 {
        let resolved = match resolve_multi_targets_in_snapshot(&targets, &pw_snap) {
            Ok(list) => list,
            Err(MultiTargetResolveError::TargetNotActive(t_name)) => {
                anyhow::bail!("PipeWire target \"{t_name}\" is not active");
            }
            Err(MultiTargetResolveError::NoPortsForTarget(t_name)) => {
                anyhow::bail!("no capturable PipeWire ports found for \"{t_name}\"");
            }
        };
        if resolved.len() > 1 {
            ResolvedCliTarget::Multi(resolved)
        } else {
            let (target, node, _) = resolved.into_iter().next().unwrap();
            ResolvedCliTarget::Single(target, Box::new(node))
        }
    } else {
        let target = targets[0].clone();
        let Some(node) = find_matching_node(&pw_snap.nodes, &target) else {
            anyhow::bail!("PipeWire target \"{target}\" is not active");
        };
        ResolvedCliTarget::Single(target, Box::new(node))
    };

    let (mut capture, mut rx, spec, mut sources, plan, notice) = match resolved_target {
        ResolvedCliTarget::Multi(resolved) => {
            let total_channels: u16 = resolved.iter().map(|(_, _, p)| p.len() as u16).sum();
            let node_refs: Vec<&PipeWireNode> = resolved.iter().map(|(_, n, _)| n).collect();
            let spec =
                negotiate_multi_pcm_spec(&config, &node_refs, total_channels, layout, Some(&clock));
            let sources = build_channel_sources(&resolved);
            let (plan, notice) = resolve_multi_stream_plan(
                config.audio.format,
                layout,
                spec.channels,
                &sources,
                has_ffmpeg_in_path(),
            );
            check_multi_stream_plan_requirements(plan)?;

            for (_, node, _) in &resolved {
                enforce_manual_unity_volume(&config, node).await;
            }

            let (multi_pw, rx) = PwMultiRecorderProcess::spawn(&resolved, spec.clone()).await?;
            let sources = multi_pw.sources.clone();
            (
                ActivePwCapture::Multi(multi_pw),
                rx,
                spec,
                sources,
                plan,
                notice,
            )
        }
        ResolvedCliTarget::Single(target, node) => {
            let (plan, notice) =
                single_target_plan(&config, &target, &node, &pw_snap.ports, &clock, layout);
            check_multi_stream_plan_requirements(plan)?;

            maybe_match_clock_rate(&config, &node, &mut clock, &mut forced_clock_rate, None).await;
            let spec = negotiate_pcm_spec(&config, Some(&node), Some(&clock));
            let sources = vec![build_single_channel_source(
                &target,
                &node,
                &pw_snap.ports,
                &spec,
            )];
            enforce_manual_unity_volume(&config, &node).await;
            let (pw, rx) = match PwRecorderProcess::spawn(&node, spec.clone()).await {
                Ok(v) => v,
                Err(err) => {
                    maybe_restore_clock_rate(&mut clock, &mut forced_clock_rate, None).await;
                    return Err(err);
                }
            };
            (ActivePwCapture::Single(pw), rx, spec, sources, plan, notice)
        }
    };
    if let Some(msg) = notice {
        info!("{msg}");
    }

    let source_summary = sources
        .iter()
        .map(|s| s.display_name.as_str())
        .collect::<Vec<_>>()
        .join(" + ");
    let mut meta = TrackMetadata::manual_fallback(&source_summary, now_unix());
    if let Some(t) = custom_title {
        meta.title = t;
    }

    let output_path = match requested_output {
        Some(raw) => {
            let expanded = expand_path(raw.to_string_lossy().as_ref());
            let adjusted = adjust_cli_output_extension(expanded.clone(), plan.extension());
            if adjusted != expanded {
                info!(
                    requested = %expanded.display(),
                    effective = %adjusted.display(),
                    "Adjusted output file extension to match effective encoding format"
                );
            }
            adjusted
        }
        None => unique_track_path_with_ext(&config, &meta, plan.extension(), &HashSet::new()),
    };

    println!(
        "Recording {} ({} Hz / {}ch / {}, layout: {}) -> {}",
        source_summary,
        spec.sample_rate,
        spec.channels,
        spec.format,
        layout,
        output_path.display()
    );
    for src in &sources {
        let ch_display: Vec<String> = src
            .channel_indices
            .iter()
            .zip(src.channel_names.iter())
            .map(|(idx, name)| format!("Ch {} ({name})", idx + 1))
            .collect();
        println!(
            "  - {} [{}]: {}",
            src.display_name,
            src.media_class,
            ch_display.join(", ")
        );
    }
    if let Some(secs) = duration_secs {
        println!("Will stop automatically after {secs} s (or press Ctrl+C)...");
    } else {
        println!("Press Ctrl+C to stop and save...");
    }

    let mut pcm = manual_pcm_buffer(spec.clone());

    let stop_signal = wait_for_shutdown_signal();
    tokio::pin!(stop_signal);

    let duration_sleep = async {
        match duration_secs {
            Some(secs) => tokio::time::sleep(Duration::from_secs(secs)).await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::pin!(duration_sleep);

    let is_multi = matches!(capture, ActivePwCapture::Multi(_));
    let mut pw_monitor = is_multi.then(PipeWireGraphMonitor::spawn);
    let mut cached_pw_graph: Option<PwGraphSnapshot> = None;
    let mut relink_tick = tokio::time::interval(Duration::from_secs(1));
    relink_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    relink_tick.reset();

    loop {
        tokio::select! {
            _ = &mut stop_signal => {
                info!("Stopping manual recording on signal");
                break;
            }
            _ = &mut duration_sleep => {
                info!(duration_secs = ?duration_secs, "Reached requested manual recording duration");
                break;
            }
            ev = rx.recv() => {
                match ev {
                    Some(PwStreamEvent::Bytes(bytes, _)) => {
                        pcm.push_bytes_capped(&bytes, MAX_MANUAL_PCM_BYTES);
                        if pcm.is_full(MAX_MANUAL_PCM_BYTES) {
                            warn!(
                                max_bytes = MAX_MANUAL_PCM_BYTES,
                                "Manual recording buffer full (RAM limit or spool write failed); stopping and saving"
                            );
                            break;
                        }
                    }
                    Some(PwStreamEvent::Ended(err_msg)) => {
                        warn!(error = ?err_msg, "pw-record stream ended");
                        break;
                    }
                    None => {
                        warn!("pw-record stream channel closed");
                        break;
                    }
                }
            }
            pw_event_opt = async {
                match pw_monitor.as_mut() {
                    Some(mon) => mon.recv_latest().await,
                    None => std::future::pending().await,
                }
            } => {
                match pw_event_opt {
                    Some(PwGraphEvent::Updated(update)) => {
                        let should_relink = update.changes.nodes
                            || update.changes.ports
                            || update.changes.links
                            || update.changes.initial;
                        cached_pw_graph = Some(update.snapshot);
                        if let (ActivePwCapture::Multi(multi_pw), Some(snap)) =
                            (&mut capture, cached_pw_graph.as_ref())
                            && should_relink
                        {
                            let relinked = multi_pw.relink_sources(snap).await;
                            if relinked > 0 {
                                sources = multi_pw.sources.clone();
                            }
                        }
                    }
                    Some(PwGraphEvent::Disconnected) => {
                        warn!(
                            "PipeWire graph monitor disconnected during multi-stream capture; clearing cached graph while reconnecting"
                        );
                        cached_pw_graph = None;
                    }
                    None => {
                        warn!("PipeWire graph monitor channel closed during multi-stream capture; respawning");
                        cached_pw_graph = None;
                        pw_monitor = Some(PipeWireGraphMonitor::spawn());
                    }
                }
            }
            _ = async {
                if is_multi {
                    relink_tick.tick().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                if let (ActivePwCapture::Multi(multi_pw), Some(snap)) =
                    (&mut capture, cached_pw_graph.as_ref())
                {
                    let relinked = multi_pw.relink_sources(snap).await;
                    if relinked > 0 {
                        sources = multi_pw.sources.clone();
                    }
                }
            }
        }
    }

    if let Some(mon) = pw_monitor.take() {
        mon.stop().await;
    }
    capture.stop().await;
    maybe_restore_clock_rate(&mut clock, &mut forced_clock_rate, None).await;

    let captured_ms = pcm.duration_ms();
    if pcm.is_empty() || captured_ms == 0 {
        anyhow::bail!("manual recording captured no audio");
    }

    meta.length_us = captured_ms.saturating_mul(1000);
    let pcm_slice = select_pcm_bytes_for_encoding(&pcm, &config);

    if let Err(err) = encode_and_tag_audio_with_plan(
        pcm_slice,
        &pcm.spec,
        &meta,
        &config,
        &output_path,
        None,
        None,
        &sources,
        plan,
    )
    .await
    {
        if let Some(wav_path) =
            write_manual_wav_fallback(pcm_slice, &pcm.spec, &meta, &sources, &config, &output_path)
                .await
        {
            return Err(err.context(format!(
                "encoding failed; raw audio saved to {}",
                wav_path.display()
            )));
        }
        return Err(err);
    }

    println!(
        "Saved {:.1} s ({} ch) -> {}",
        captured_ms as f64 / 1000.0,
        pcm.spec.channels,
        output_path.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recent_entry_sources_only_for_kept_apart_multi_stream_takes() {
        let src = |name: &str, channels: Vec<u16>| ChannelSource {
            target: format!("{name}-target"),
            node_id: 1,
            serial: 1,
            display_name: name.into(),
            media_class: "Audio/Sink".into(),
            channel_indices: channels,
            channel_names: Vec::new(),
        };
        // Listed out of channel order on purpose: names come back in channel order.
        let two = [
            src("USB Microphone", vec![2]),
            src("System Output", vec![0, 1]),
        ];
        let flac = MultiStreamEncodingPlan::SeparateChannels(OutputFormat::Flac);
        assert_eq!(
            multi_stream_source_names(&two, flac),
            vec!["System Output", "USB Microphone"]
        );
        assert_eq!(
            multi_stream_source_names(&two, MultiStreamEncodingPlan::MultiTrackMka).len(),
            2
        );
        assert!(
            multi_stream_source_names(&two, MultiStreamEncodingPlan::MixDown(OutputFormat::Flac))
                .is_empty()
        );
        assert!(
            multi_stream_source_names(
                &two,
                MultiStreamEncodingPlan::SeparateChannels(OutputFormat::M4a)
            )
            .is_empty()
        );
        assert!(multi_stream_source_names(&two[..1], flac).is_empty());
    }

    fn test_meta(length_ms: u64) -> TrackMetadata {
        TrackMetadata {
            track_id: "/org/mpris/MediaPlayer2/Track/xyz".to_string(),
            title: "Complete Song".to_string(),
            artists: vec!["Artist".to_string()],
            album: "Album".to_string(),
            album_artists: vec!["Artist".to_string()],
            track_number: Some(1),
            disc_number: Some(1),
            content_created: None,
            art_url: None,
            length_us: length_ms * 1000,
            ..Default::default()
        }
    }

    /// A previous auto session whose track (by a fresh position 50 ms before its end) ended `ago` before `now`.
    fn session_ended(now: Instant, ago: Duration) -> RecordingSession {
        let mut s = RecordingSession::new(
            test_meta(60_000),
            PcmSpec::new(1000, 1, crate::audio::SampleFormat::S16),
            BitExactStatus::Verified,
            0,
            0,
            None,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
        );
        s.last_known_position_us = 60_000_000 - 50_000;
        s.last_position_at = now - ago - Duration::from_millis(50);
        s
    }

    #[test]
    fn pre_roll_recovers_late_announced_intro_up_to_limit() {
        // 1 kHz mono S16: 1 frame == 1 ms == 2 bytes
        let spec = PcmSpec::new(1000, 1, crate::audio::SampleFormat::S16);
        let new_session = |offset_ms: u64| {
            RecordingSession::new(
                test_meta(60_000),
                spec.clone(),
                BitExactStatus::Verified,
                offset_ms,
                (offset_ms as i64) * 1000,
                None,
                crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
            )
        };
        let now = Instant::now();
        let mut pre_roll = None;
        let prev = session_ended(now, Duration::from_millis(1600));
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((7, &spec)),
            Some(&prev),
            false,
            &vec![1u8; 2000 * 2],
            now,
        );

        // announced 400 ms in, 50 ms after the last chunk: 350 ms recovered from ring, 50 ms in flight
        let snap_at = now + Duration::from_millis(50);
        let mut s = new_session(400);
        apply_pre_roll(&mut s, pre_roll.as_ref(), Some((7, &spec)), 1500, snap_at);
        assert_eq!(s.captured_ms(), 350);
        assert_eq!(s.started_at_offset_ms, 0);

        // entire offset still in flight (80 ms offset, 90 ms in flight): nothing prepended from
        // ring, but started_at_offset_ms still drops to 0 so a tight max_start_offset_ms passes
        let snap_in_flight = now + Duration::from_millis(90);
        let mut s = new_session(80);
        apply_pre_roll(
            &mut s,
            pre_roll.as_ref(),
            Some((7, &spec)),
            1500,
            snap_in_flight,
        );
        assert_eq!(s.captured_ms(), 0);
        assert_eq!(s.started_at_offset_ms, 0);

        // skipped/invalidated sessions never have their offset reduced or audio prepended
        let mut skipped = new_session(80);
        skipped.skip_buffering = true;
        apply_pre_roll(
            &mut skipped,
            pre_roll.as_ref(),
            Some((7, &spec)),
            1500,
            snap_in_flight,
        );
        assert_eq!(skipped.captured_ms(), 0);
        assert_eq!(skipped.started_at_offset_ms, 80);

        // never more than pre_roll_ms
        let mut s = new_session(2000);
        apply_pre_roll(&mut s, pre_roll.as_ref(), Some((7, &spec)), 1500, now);
        assert_eq!(s.captured_ms(), 1500);

        // other pw-record process, multi-stream capture or offset 0: nothing prepended
        for (offset, capture) in [(400, Some((8, &spec))), (400, None), (0, Some((7, &spec)))] {
            let mut s = new_session(offset);
            apply_pre_roll(&mut s, pre_roll.as_ref(), capture, 1500, now);
            assert_eq!(s.captured_ms(), 0);
        }

        // a new pw-record process clears the ring before new audio lands in it
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((8, &spec)),
            None,
            false,
            &[1u8; 20],
            now,
        );
        let mut s = new_session(400);
        apply_pre_roll(&mut s, pre_roll.as_ref(), Some((8, &spec)), 1500, now);
        assert_eq!(s.captured_ms(), 10);

        // multi-stream capture drops the ring
        feed_pre_roll(&mut pre_roll, 1500, None, None, false, &[1u8; 20], now);
        assert!(pre_roll.is_none());
    }

    #[test]
    fn stale_position_at_track_change_prepends_nothing_from_before_the_change() {
        // 1 kHz mono S16. 2 s buffered, but the previous track only ended 200 ms ago; the new
        // track reports a stale 2000 ms position (still the old track's clock).
        let spec = PcmSpec::new(1000, 1, crate::audio::SampleFormat::S16);
        let new_session = || {
            RecordingSession::new(
                test_meta(60_000),
                spec.clone(),
                BitExactStatus::Verified,
                2000,
                2_000_000,
                None,
                crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
            )
        };
        let now = Instant::now();
        let mut pre_roll = None;
        let mut prev = session_ended(now, Duration::from_millis(200));
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((7, &spec)),
            Some(&prev),
            false,
            &vec![1u8; 2000 * 2],
            now,
        );
        // a later chunk where the old session's position already wrapped to the new track's
        // keeps the earlier end, so the real intro is still recoverable
        prev.last_known_position_us = 100_000;
        prev.last_position_at = now;
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((7, &spec)),
            Some(&prev),
            false,
            &[1u8; 2],
            now,
        );

        let coverage = pre_roll_coverage_ms(pre_roll.as_ref(), Some((7, &spec)), &spec, 1500, now);
        assert_eq!(coverage, 200);
        let mut s = new_session();
        apply_pre_roll(&mut s, pre_roll.as_ref(), Some((7, &spec)), 1500, now);
        assert_eq!(s.captured_ms(), 200);

        // previous track not over yet (user skipped mid-track): nothing is prepended
        let mut pre_roll = None;
        let mut playing = session_ended(now, Duration::ZERO);
        playing.last_known_position_us = 30_000_000;
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((7, &spec)),
            Some(&playing),
            false,
            &vec![1u8; 2000 * 2],
            now,
        );
        assert_eq!(
            pre_roll_coverage_ms(pre_roll.as_ref(), Some((7, &spec)), &spec, 1500, now),
            0
        );
        let mut s = new_session();
        apply_pre_roll(&mut s, pre_roll.as_ref(), Some((7, &spec)), 1500, now);
        assert_eq!(s.captured_ms(), 0);
        assert_eq!(s.started_at_offset_ms, 2000);

        // stale position (recording off, after a seek) or a manual session: no end known
        let mut stale = session_ended(now, Duration::from_millis(200));
        stale.last_position_at = now - Duration::from_secs(5);
        let mut manual = session_ended(now, Duration::from_millis(200));
        manual.manual = true;
        for prev in [stale, manual] {
            let mut pre_roll = None;
            feed_pre_roll(
                &mut pre_roll,
                1500,
                Some((7, &spec)),
                Some(&prev),
                false,
                &vec![1u8; 4000],
                now,
            );
            assert_eq!(
                pre_roll_coverage_ms(pre_roll.as_ref(), Some((7, &spec)), &spec, 1500, now),
                0
            );
        }
    }

    #[test]
    fn pre_roll_rewind_pause_and_delayed_chunk_use_accurate_track_end() {
        let spec = PcmSpec::new(1000, 1, crate::audio::SampleFormat::S16);
        let now = Instant::now();

        // 1. Small rewind near track end (59 s -> 57.5 s): must push track_end out instead of
        //    keeping the earlier end and leaking Track 1 audio into Track 2
        let mut pre_roll = None;
        let mut prev = session_ended(now, Duration::ZERO);
        prev.last_known_position_us = 59_000_000;
        prev.last_position_at = now;
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((7, &spec)),
            Some(&prev),
            false,
            &vec![1u8; 1000 * 2],
            now,
        );
        let t_rewound = now + Duration::from_millis(1200);
        prev.last_known_position_us = 57_500_000;
        prev.last_position_at = t_rewound;
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((7, &spec)),
            Some(&prev),
            false,
            &vec![2u8; 1000 * 2],
            t_rewound,
        );
        assert_eq!(
            pre_roll_coverage_ms(pre_roll.as_ref(), Some((7, &spec)), &spec, 1500, t_rewound),
            0
        );

        // 2. Paused active session near track end must not pretend playback kept advancing,
        //    while paused with session == None (stopped after a finished track) still recovers
        let mut pre_roll = None;
        let mut paused_track = session_ended(now, Duration::ZERO);
        paused_track.last_known_position_us = 59_200_000;
        paused_track.last_position_at = now;
        let t_paused = now + Duration::from_millis(1400);
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((7, &spec)),
            Some(&paused_track),
            true,
            &vec![1u8; 1500 * 2],
            t_paused,
        );
        assert_eq!(
            pre_roll_coverage_ms(pre_roll.as_ref(), Some((7, &spec)), &spec, 1500, t_paused),
            0
        );
        let mut pre_roll = None;
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((7, &spec)),
            None,
            true,
            &vec![1u8; 400 * 2],
            t_paused,
        );
        assert_eq!(
            pre_roll_coverage_ms(pre_roll.as_ref(), Some((7, &spec)), &spec, 1500, t_paused),
            400
        );

        // 3. Queued chunk processed after a main-loop stall judges position age against
        //    captured_at (not wall-clock Instant::now)
        let mut pre_roll = None;
        let old_capture = now - Duration::from_secs(4);
        let old_prev = session_ended(old_capture, Duration::from_millis(500));
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((7, &spec)),
            Some(&old_prev),
            false,
            &vec![1u8; 1000 * 2],
            old_capture,
        );
        assert_eq!(
            pre_roll_coverage_ms(
                pre_roll.as_ref(),
                Some((7, &spec)),
                &spec,
                1500,
                old_capture
            ),
            500
        );
    }

    #[test]
    fn pre_roll_keeps_predicted_end_when_position_reaches_or_passes_length() {
        // 1 kHz mono S16. Track 1 ends at t0; player polls position == length and > length
        // before announcing Track 2 at t0 + 1200 ms.
        let spec = PcmSpec::new(1000, 1, crate::audio::SampleFormat::S16);
        let now = Instant::now();
        let mut pre_roll = None;
        let mut prev = session_ended(now, Duration::ZERO);
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((7, &spec)),
            Some(&prev),
            false,
            &[1u8; 100 * 2],
            now,
        );

        // 500 ms later: player clamps position at track length, audio for Track 2 keeps arriving
        let t1 = now + Duration::from_millis(500);
        prev.last_known_position_us = 60_000_000;
        prev.last_position_at = t1;
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((7, &spec)),
            Some(&prev),
            false,
            &vec![2u8; 500 * 2],
            t1,
        );

        // 1000 ms after end: player reports position past track length
        let t2 = now + Duration::from_millis(1000);
        prev.last_known_position_us = 60_500_000;
        prev.last_position_at = t2;
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((7, &spec)),
            Some(&prev),
            false,
            &vec![3u8; 500 * 2],
            t2,
        );

        let mut s = RecordingSession::new(
            test_meta(60_000),
            spec.clone(),
            BitExactStatus::Verified,
            1200,
            1_200_000,
            None,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
        );
        let snap_at = t2 + Duration::from_millis(200);
        assert_eq!(
            pre_roll_coverage_ms(pre_roll.as_ref(), Some((7, &spec)), &spec, 1500, snap_at),
            1200
        );
        apply_pre_roll(&mut s, pre_roll.as_ref(), Some((7, &spec)), 1500, snap_at);
        assert_eq!(s.captured_ms(), 1000);
        assert_eq!(s.started_at_offset_ms, 0);

        // bogus short length: once the predicted end is older than MAX_PRE_ROLL_MS, stop trusting it
        let t_late = now + Duration::from_millis(MAX_PRE_ROLL_MS + 100);
        prev.last_position_at = t_late;
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((7, &spec)),
            Some(&prev),
            false,
            &[4u8; 100 * 2],
            t_late,
        );
        assert_eq!(
            pre_roll_coverage_ms(pre_roll.as_ref(), Some((7, &spec)), &spec, 1500, t_late),
            0
        );
    }

    #[test]
    fn pre_roll_short_gaps_and_slow_track_start_do_not_drift_or_eat_intro() {
        let spec = PcmSpec::new(1000, 1, crate::audio::SampleFormat::S16);
        let t0 = Instant::now();
        let mut pre_roll = None;

        // Six 100 ms chunks separated by 350 ms total (250 ms silent gap each, < PRE_ROLL_MAX_GAP)
        let mut t = t0;
        for _ in 0..6 {
            t += Duration::from_millis(350);
            feed_pre_roll(
                &mut pre_roll,
                1500,
                Some((7, &spec)),
                None,
                false,
                &[1u8; 100 * 2],
                t,
            );
        }
        // Only 600 ms of audio is buffered and the newest chunk arrived at `t`, so at `t + 50 ms`
        // in_flight_ms is 50 ms (not drifted by 6 * 250 ms = 1500 ms).
        let snap_at = t + Duration::from_millis(50);
        assert_eq!(
            pre_roll_coverage_ms(pre_roll.as_ref(), Some((7, &spec)), &spec, 1500, snap_at),
            650
        );
        // Even if handle_snapshot awaits subprocesses for 200 ms after snap_at, passing snap_at
        // recovers the full 100 ms before snap_at rather than subtracting the 200 ms wait.
        let mut s = RecordingSession::new(
            test_meta(60_000),
            spec.clone(),
            BitExactStatus::Verified,
            150,
            150_000,
            None,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
        );
        apply_pre_roll(&mut s, pre_roll.as_ref(), Some((7, &spec)), 1500, snap_at);
        assert_eq!(s.captured_ms(), 100);
        assert_eq!(s.started_at_offset_ms, 0);
    }

    #[test]
    fn pre_roll_fresh_buffer_and_post_stall_clear_recover_first_chunk() {
        let spec = PcmSpec::new(1000, 1, crate::audio::SampleFormat::S16);
        let now = Instant::now();

        // Fresh buffer with no active session keeps the entire first chunk recoverable
        let mut pre_roll = None;
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((7, &spec)),
            None,
            false,
            &[1u8; 100 * 2],
            now,
        );
        let mut s = RecordingSession::new(
            test_meta(60_000),
            spec.clone(),
            BitExactStatus::Verified,
            100,
            100_000,
            None,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
        );
        apply_pre_roll(&mut s, pre_roll.as_ref(), Some((7, &spec)), 1500, now);
        assert_eq!(s.captured_ms(), 100);

        // Previous track finalized 2.5 s before its nominal length (leaving track_end in the
        // future), then capture stalls > 500 ms with session == None: stall resets track_end
        let mut early = session_ended(now, Duration::ZERO);
        early.last_known_position_us = 57_500_000;
        early.last_position_at = now;
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((7, &spec)),
            Some(&early),
            false,
            &[1u8; 100 * 2],
            now,
        );
        let after_stall = now + Duration::from_millis(800);
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((7, &spec)),
            None,
            false,
            &[2u8; 100 * 2],
            after_stall,
        );
        let mut s = RecordingSession::new(
            test_meta(60_000),
            spec.clone(),
            BitExactStatus::Verified,
            100,
            100_000,
            None,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
        );
        apply_pre_roll(
            &mut s,
            pre_roll.as_ref(),
            Some((7, &spec)),
            1500,
            after_stall,
        );
        assert_eq!(s.captured_ms(), 100);
    }

    #[test]
    fn pre_roll_resets_on_capture_format_change() {
        let s16 = PcmSpec::new(1000, 1, crate::audio::SampleFormat::S16);
        let s32 = PcmSpec::new(1000, 1, crate::audio::SampleFormat::S32);
        let now = Instant::now();
        let mut pre_roll = None;
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((7, &s16)),
            None,
            false,
            &[1u8; 1000 * 2],
            now,
        );
        // same process, new format: old frames must not be read as the new format
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((7, &s32)),
            None,
            false,
            &[2u8; 10 * 4],
            now,
        );
        let p = pre_roll.as_ref().expect("ring kept");
        assert!(same_single_capture_spec(p.ring.spec(), &s32));
        let (a, b) = p.ring.tail(1500);
        assert_eq!([a, b].concat(), vec![2u8; 10 * 4]);
        // and a session in the old format gets nothing from it
        assert_eq!(
            pre_roll_coverage_ms(pre_roll.as_ref(), Some((7, &s32)), &s16, 1500, now),
            0
        );
    }

    #[test]
    fn late_start_check_counts_recoverable_pre_roll() {
        // 1 kHz mono S16, max_start_offset_ms 2500 (default), announced 3 s in
        let spec = PcmSpec::new(1000, 1, crate::audio::SampleFormat::S16);
        let config = Config::default();
        let max_ms = config.completeness.max_start_offset_ms;
        let now = Instant::now();
        let mut pre_roll = None;
        let prev = session_ended(now, Duration::from_millis(1600));
        feed_pre_roll(
            &mut pre_roll,
            1500,
            Some((7, &spec)),
            Some(&prev),
            false,
            &vec![1u8; 2000 * 2],
            now,
        );

        let coverage = pre_roll_coverage_ms(pre_roll.as_ref(), Some((7, &spec)), &spec, 1500, now);
        assert_eq!(coverage, 1500);
        assert!(3000u64.saturating_sub(coverage) <= max_ms);
        // apply_pre_roll then brings the session within the limit, so validate_completeness agrees
        let mut s = RecordingSession::new(
            test_meta(60_000),
            spec.clone(),
            BitExactStatus::Verified,
            3000,
            3_000_000,
            None,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
        );
        apply_pre_roll(&mut s, pre_roll.as_ref(), Some((7, &spec)), 1500, now);
        assert!(
            s.started_at_offset_ms <= max_ms,
            "{}",
            s.started_at_offset_ms
        );

        // pre-roll off, other capture, or not enough buffered: no credit, still skipped
        assert_eq!(
            pre_roll_coverage_ms(pre_roll.as_ref(), Some((7, &spec)), &spec, 0, now),
            0
        );
        assert_eq!(
            pre_roll_coverage_ms(pre_roll.as_ref(), Some((8, &spec)), &spec, 1500, now),
            0
        );
        assert_eq!(
            pre_roll_coverage_ms(pre_roll.as_ref(), None, &spec, 1500, now),
            0
        );
        assert_eq!(
            pre_roll_coverage_ms(None, Some((7, &spec)), &spec, 1500, now),
            0
        );
        let coverage = pre_roll_coverage_ms(pre_roll.as_ref(), Some((7, &spec)), &spec, 1500, now);
        assert!(5000u64.saturating_sub(coverage) > max_ms);
    }

    fn make_session_with_duration(
        meta: TrackMetadata,
        captured_ms: u64,
        start_offset_ms: u64,
    ) -> RecordingSession {
        let spec = PcmSpec::new(44_100, 2, crate::audio::SampleFormat::S16);
        let mut session = RecordingSession::new(
            meta,
            spec.clone(),
            BitExactStatus::Verified,
            start_offset_ms,
            (start_offset_ms as i64) * 1000,
            None,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
        );
        let frames = ((spec.sample_rate as u64) * captured_ms) / 1000;
        let samples = vec![1000i16; (frames as usize) * (spec.channels as usize)];
        let buf = PcmBuffer::from_i16_samples(spec.sample_rate, spec.channels, &samples);
        session.push_bytes(buf.as_bytes());
        session
    }

    #[test]
    fn jump_at_track_end_is_not_a_seek() {
        let end = make_session_with_duration(test_meta(180_000), 179_000, 0);
        assert!(end.is_track_end(3_000));
        assert!(end.is_track_end(u64::MAX));
        assert!(!end.is_track_end(0));
        // paused at 0:30 for minutes, then seeked back: still a seek
        let paused = make_session_with_duration(test_meta(180_000), 30_000, 0);
        assert!(!paused.is_track_end(3_000));
    }

    #[test]
    fn jump_near_end_is_a_seek_unless_back_to_start() {
        // forward/back seek inside the end grace window joins song parts
        assert!(is_seek(-30_000_000, 1_500_000, 150_000_000, true, false));
        assert!(!is_seek(-178_000_000, 1_500_000, 0, true, false));
        assert!(is_seek(-178_000_000, 1_500_000, 0, false, false));
        assert!(!is_seek(1_000_000, 1_500_000, 90_000_000, false, false));
        // allow_pause: expected position drifts while paused, not a seek
        assert!(!is_seek(60_000_000, 1_500_000, 30_000_000, false, true));
    }

    #[test]
    fn auto_buffer_is_capped() {
        let cfg = Config::default();
        // repeat-one: complete take is kept, further audio dropped without tripping silence timeout
        let mut looped = make_session_with_duration(test_meta(10_000), 47_000, 0);
        looped.last_pcm_at = Some(Instant::now() - Duration::from_secs(20));
        assert!(looped.exceeds_buffer_limit(&cfg));
        assert!(looped.invalidated.is_none());
        assert!(!check_no_audio_stream_timeout(
            &mut looped,
            &cfg,
            true,
            false,
            None,
            true,
            Instant::now(),
        ));
        assert!(looped.invalidated.is_none());
        // no length yet: keep buffering so a late mpris:length can still save the take
        let mut no_length = make_session_with_duration(test_meta(0), 37_000, 0);
        assert!(!no_length.exceeds_buffer_limit(&cfg));
        assert!(no_length.invalidated.is_none());
        let mut within = make_session_with_duration(test_meta(10_000), 45_000, 0);
        assert!(!within.exceeds_buffer_limit(&cfg));
        // Chromium livestream sentinel (i64::MAX): treated as unknown length and bounded at 10 min
        let low_rate = PcmSpec::new(100, 1, crate::audio::SampleFormat::S16);
        let mut sentinel = RecordingSession::new(
            TrackMetadata {
                length_us: i64::MAX as u64,
                ..test_meta(0)
            },
            low_rate.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
        );
        let over_limit_frames = (NO_LENGTH_BUFFER_LIMIT_MS as usize / 10) + 1;
        sentinel.push_bytes(&vec![1u8; over_limit_frames * low_rate.bytes_per_frame()]);
        assert!(sentinel.exceeds_buffer_limit(&cfg));
        assert!(sentinel.invalidated.is_some());
    }

    #[test]
    fn forced_clock_state_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sub").join("forced_clock_rate.json");
        assert_eq!(load_forced_clock_state(&path), None);
        save_forced_clock_state(&path, 48_000).unwrap();
        assert_eq!(load_forced_clock_state(&path), Some(48_000));
        save_forced_clock_state(&path, 0).unwrap();
        assert_eq!(load_forced_clock_state(&path), Some(0));

        let dir = dir.path().join("sub");
        let older = forced_clock_state_file(&dir, 111);
        let newer = forced_clock_state_file(&dir, 222);
        save_forced_clock_state(&older, 0).unwrap();
        save_forced_clock_state(&newer, 44_100).unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&older)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - Duration::from_secs(60))
            .unwrap();
        // A live process holding a clock override prevents clobbering the clock.
        assert!(plan_forced_clock_recovery(&dir, |pid| pid == 222).is_none());
        // When all writers are dead, the oldest file's previous rate wins and all dead files are listed.
        let (rate, paths) = plan_forced_clock_recovery(&dir, |_| false).unwrap();
        assert_eq!(rate, Some(0));
        assert_eq!(paths, vec![older, newer]);
    }

    #[tokio::test]
    async fn manual_wav_fallback_rescues_raw_audio() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("take.flac");
        let spec = PcmSpec::new(44_100, 2, crate::audio::SampleFormat::S16);
        let pcm = vec![0u8; spec.bytes_per_frame() * 100];
        let meta = test_meta(100);
        let cfg = Config::default();

        let first =
            write_manual_wav_fallback(PcmSource::Bytes(&pcm), &spec, &meta, &[], &cfg, &out)
                .await
                .unwrap();
        assert_eq!(first, dir.path().join("take.wav"));
        assert!(std::fs::metadata(&first).unwrap().len() > 44);

        let second =
            write_manual_wav_fallback(PcmSource::Bytes(&pcm), &spec, &meta, &[], &cfg, &out)
                .await
                .unwrap();
        assert_eq!(second, dir.path().join("take.fallback.wav"));
        assert!(std::fs::metadata(&second).unwrap().len() > 44);
    }

    #[test]
    fn take_never_exceeds_track_length() {
        let mut session = make_session_with_duration(test_meta(180_000), 240_000, 0);
        session.truncate_to_track_length();
        assert_eq!(session.captured_ms(), 180_000);
    }

    #[test]
    fn stop_while_skipping_keeps_the_new_track() {
        // stopped at 1.2 s, then played again from 0: the intro must not be kept twice
        let mut replay = make_session_with_duration(test_meta(180_000), 1_200, 0);
        assert!(replay.just_started());
        replay.restart_take();
        assert_eq!(replay.captured_ms(), 0);
        assert_eq!(replay.last_known_position_us, 0);
        let mid_track = make_session_with_duration(test_meta(180_000), 60_000, 0);
        assert!(!mid_track.just_started());
    }

    #[test]
    fn reasons_read_as_sentences() {
        assert_eq!(
            InvalidationReason::SeekDetected { jump_ms: -186_424 }.localized("en"),
            "playback jumped back 3:06, only uninterrupted plays are saved"
        );
        assert_eq!(
            InvalidationReason::IncompleteStart {
                offset_ms: 41_000,
                max_allowed_ms: 2_500
            }
            .localized("en"),
            "joined at 41.0 s into the track, recording must start within the first 2.5 s"
        );
        assert_eq!(
            InvalidationReason::SeekDetected { jump_ms: -3_452 }.localized("de"),
            "Wiedergabe ist 3,5 s zurückgesprungen, gespeichert werden nur ununterbrochene Durchläufe"
        );
        assert_eq!(
            InvalidationReason::NotBitExact {
                detail: "resampled (44100 Hz -> 48000 Hz)".to_string(),
            }
            .localized("en"),
            "recording is not bit-exact: resampled (44100 Hz -> 48000 Hz)"
        );
        assert_eq!(
            InvalidationReason::NotBitExact {
                detail: "resampled (44100 Hz -> 48000 Hz)".to_string(),
            }
            .localized("de"),
            "Aufnahme ist nicht bit-exakt: resampled (44100 Hz -> 48000 Hz)"
        );
        assert_eq!(
            InvalidationReason::StreamSilent {
                silent_ms: 5_000,
                no_audio_stream: true,
            }
            .localized("en"),
            "no local audio stream (playing on another device or muted)"
        );
        assert_eq!(
            InvalidationReason::StreamSilent {
                silent_ms: 5_000,
                no_audio_stream: true,
            }
            .localized("de"),
            "kein lokaler Audiostream (Wiedergabe auf anderem Gerät oder stummgeschaltet)"
        );
        assert_eq!(
            InvalidationReason::StreamSilent {
                silent_ms: 10_000,
                no_audio_stream: false,
            }
            .localized("en"),
            "audio stream is silent for 10.0 s, skipping silent take"
        );
        assert_eq!(
            InvalidationReason::StreamSilent {
                silent_ms: 15_000,
                no_audio_stream: false,
            }
            .localized("de"),
            "Audiostream ist seit 15,0 s stumm, leere Aufnahme wird verworfen"
        );
    }

    #[test]
    fn accepts_complete_song_from_start() {
        let cfg = Config::default();
        let session = make_session_with_duration(test_meta(180_000), 178_500, 200);
        assert!(validate_completeness(&session, &cfg).is_ok());
    }

    #[test]
    fn rejects_mid_track_start() {
        let cfg = Config::default();
        let session = make_session_with_duration(test_meta(180_000), 150_000, 12_000);
        assert!(matches!(
            validate_completeness(&session, &cfg),
            Err(InvalidationReason::IncompleteStart { .. })
        ));
    }

    #[test]
    fn rejects_early_skip() {
        let cfg = Config::default();
        let session = make_session_with_duration(test_meta(180_000), 90_000, 0);
        assert!(matches!(
            validate_completeness(&session, &cfg),
            Err(InvalidationReason::TooShort { .. })
        ));
    }

    #[test]
    fn long_track_needs_the_stricter_of_ratio_and_tolerance() {
        let cfg = Config::default();
        // 97% would allow 232.8 s, but the 3 s tolerance requires 237 s
        let session = make_session_with_duration(test_meta(240_000), 233_000, 0);
        assert!(matches!(
            validate_completeness(&session, &cfg),
            Err(InvalidationReason::TooShort { .. })
        ));
        // an allowed late start is not counted again as a missing end
        let late_start = make_session_with_duration(test_meta(240_000), 236_900, 2_400);
        assert!(validate_completeness(&late_start, &cfg).is_ok());
    }

    #[test]
    fn rejects_seek_and_pause_and_volume_attenuation() {
        let cfg = Config::default();

        let mut seeked = make_session_with_duration(test_meta(180_000), 180_000, 0);
        seeked.invalidate(InvalidationReason::SeekDetected { jump_ms: 10_000 });
        assert!(matches!(
            validate_completeness(&seeked, &cfg),
            Err(InvalidationReason::SeekDetected { .. })
        ));

        let mut paused = make_session_with_duration(test_meta(180_000), 180_000, 0);
        paused.invalidate(InvalidationReason::PausedMidTrack);
        assert_eq!(
            validate_completeness(&paused, &cfg),
            Err(InvalidationReason::PausedMidTrack)
        );

        let mut attenuated = make_session_with_duration(test_meta(180_000), 180_000, 0);
        attenuated.invalidate(InvalidationReason::VolumeAttenuated);
        assert_eq!(
            validate_completeness(&attenuated, &cfg),
            Err(InvalidationReason::VolumeAttenuated)
        );

        let mut fast = make_session_with_duration(test_meta(180_000), 180_000, 0);
        fast.invalidate(InvalidationReason::PlaybackRateChanged { rate_milli: 1500 });
        assert_eq!(
            validate_completeness(&fast, &cfg),
            Err(InvalidationReason::PlaybackRateChanged { rate_milli: 1500 })
        );
    }

    #[test]
    fn rejects_ads() {
        let cfg = Config::default();
        let mut ad = test_meta(30_000);
        ad.track_id = "/org/mpris/MediaPlayer2/ad/12345".to_string();
        assert!(ad.is_advertisement());
        let session = make_session_with_duration(ad, 30_000, 0);
        assert_eq!(
            validate_completeness(&session, &cfg),
            Err(InvalidationReason::Advertisement)
        );
    }

    #[test]
    fn trims_leading_and_trailing_digital_silence_only_when_requested() {
        let mut samples = vec![0i16; 200]; // 100 silent stereo frames
        samples.extend_from_slice(&[5000, -5000, 3000, -3000]); // 2 audible frames
        samples.extend(vec![0i16; 200]); // 100 silent stereo frames

        let pcm = PcmBuffer::from_i16_samples(44_100, 2, &samples);
        let trimmed = pcm.trim_silence_frames(-60.0, 1500);
        let expected = PcmBuffer::from_i16_samples(44_100, 2, &[5000, -5000, 3000, -3000]);
        assert_eq!(trimmed, expected.as_bytes());
    }

    #[test]
    fn same_track_allows_late_title_and_length_but_splits_distinct_tracks() {
        let mut initial = TrackMetadata {
            track_id: "/org/player/track/1".to_string(),
            title: String::new(),
            length_us: 0,
            ..Default::default()
        };
        let arrived = TrackMetadata {
            track_id: "/org/player/track/1".to_string(),
            title: "Resolved Title".to_string(),
            length_us: 180_000_000,
            ..Default::default()
        };

        assert!(same_track(&initial, &arrived));
        initial.merge_missing(&arrived);
        assert_eq!(initial.title, "Resolved Title");
        assert_eq!(initial.length_us, 180_000_000);

        let next_song_same_id = TrackMetadata {
            track_id: "/org/player/track/1".to_string(),
            title: "Another Song".to_string(),
            length_us: 200_000_000,
            ..Default::default()
        };
        assert!(!same_track(&initial, &next_song_same_id));
    }

    #[test]
    fn paused_zero_rate_does_not_invalidate_session_but_playing_non_unity_does() {
        let mut session = make_session_with_duration(test_meta(180_000), 60_000, 0);
        let paused_snap = PlayerSnapshot {
            bus_name: "org.mpris.MediaPlayer2.player".to_string(),
            status: PlaybackStatus::Paused,
            metadata: None,
            position_us: 60_000_000,
            volume: Some(1.0),
            rate: Some(0.0),
        };
        assert!(!check_session_playback_rate(&mut session, &paused_snap));
        assert!(session.invalidated.is_none());

        let fast_snap = PlayerSnapshot {
            status: PlaybackStatus::Playing,
            rate: Some(1.5),
            ..paused_snap
        };
        assert!(check_session_playback_rate(&mut session, &fast_snap));
        assert_eq!(
            session.invalidated,
            Some(InvalidationReason::PlaybackRateChanged { rate_milli: 1500 })
        );
    }

    #[tokio::test]
    async fn drain_save_tasks_awaits_in_flight_work_and_respects_timeout() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let completed = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&completed);
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            flag.store(true, Ordering::SeqCst);
        });
        drain_save_tasks(&mut tasks, Duration::from_secs(2)).await;
        assert!(completed.load(Ordering::SeqCst));
        assert!(tasks.is_empty());

        let mut stuck = JoinSet::new();
        stuck.spawn(async {
            std::future::pending::<()>().await;
        });
        drain_save_tasks(&mut stuck, Duration::from_millis(25)).await;
        assert!(!stuck.is_empty());
    }

    #[test]
    fn manual_session_is_immune_to_automatic_invalidations() {
        let meta = TrackMetadata::manual_fallback("System Output", 1_700_000_000);
        let spec = PcmSpec::new(44_100, 2, crate::audio::SampleFormat::S16);
        let mut session = RecordingSession::new_manual(
            meta,
            false,
            spec.clone(),
            BitExactStatus::Unverified,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
        );
        let chunk1 = PcmBuffer::from_i16_samples(44_100, 2, &[1000, -1000, 500, -500]);
        session.push_bytes(chunk1.as_bytes());
        assert!(session.manual);
        assert!(!session.has_mpris_metadata);
        assert_eq!(session.pcm.len_bytes(), 8);

        // Automatic invalidation calls (including NotBitExact) must be ignored for manual sessions
        session.invalidate(InvalidationReason::PausedMidTrack);
        session.invalidate(InvalidationReason::SeekDetected { jump_ms: 15_000 });
        session.invalidate(InvalidationReason::VolumeAttenuated);
        session.invalidate(InvalidationReason::NotBitExact {
            detail: "resampled".to_string(),
        });
        session.invalidate(InvalidationReason::TooShort {
            captured_ms: 500,
            expected_ms: 180_000,
        });
        assert!(session.invalidated.is_none());
        assert!(!session.skip_buffering);
        assert_eq!(session.pcm.len_bytes(), 8);

        // Playback rate check must also ignore manual sessions
        let fast_snap = PlayerSnapshot {
            bus_name: "org.mpris.MediaPlayer2.player".to_string(),
            status: PlaybackStatus::Playing,
            metadata: None,
            position_us: 0,
            volume: Some(0.5),
            rate: Some(2.0),
        };
        assert!(!check_session_playback_rate(&mut session, &fast_snap));
        assert!(session.invalidated.is_none());

        // Still accepts new bytes afterwards
        let chunk2 = PcmBuffer::from_i16_samples(44_100, 2, &[200, -200]);
        session.push_bytes(chunk2.as_bytes());
        assert_eq!(session.pcm.len_bytes(), 12);
    }

    #[test]
    fn manual_session_adopts_mpris_metadata_except_for_input_sources() {
        let fallback = TrackMetadata::manual_fallback("Blue Yeti", 1_700_000_000);
        let mpris_meta = test_meta(180_000);
        let spec = PcmSpec::new(44_100, 2, crate::audio::SampleFormat::S16);

        // Input source (microphone) must never adopt MPRIS metadata
        let mut mic_session = RecordingSession::new_manual(
            fallback.clone(),
            false,
            spec.clone(),
            BitExactStatus::Verified,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
        );
        adopt_mpris_metadata_for_manual(&mut mic_session, mpris_meta.clone(), true);
        assert!(!mic_session.has_mpris_metadata);
        assert_eq!(mic_session.meta.album, "Manual Recordings");

        // Non-input source (stream or sink) adopts arriving MPRIS metadata once
        let mut sink_session = RecordingSession::new_manual(
            fallback,
            false,
            spec,
            BitExactStatus::Verified,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
        );
        adopt_mpris_metadata_for_manual(&mut sink_session, mpris_meta.clone(), false);
        assert!(sink_session.has_mpris_metadata);
        assert_eq!(sink_session.meta.title, "Complete Song");

        // Subsequent metadata for a different track does not overwrite adopted metadata
        let mut next_track = test_meta(200_000);
        next_track.track_id = "/org/mpris/MediaPlayer2/Track/other".to_string();
        next_track.title = "Next Song".to_string();
        adopt_mpris_metadata_for_manual(&mut sink_session, next_track, false);
        assert_eq!(sink_session.meta.title, "Complete Song");

        // Missing fields on the same track are merged
        let mut enriched_same = mpris_meta;
        enriched_same.art_url = Some("https://example.org/cover.jpg".to_string());
        adopt_mpris_metadata_for_manual(&mut sink_session, enriched_same, false);
        assert_eq!(
            sink_session.meta.art_url.as_deref(),
            Some("https://example.org/cover.jpg")
        );
    }

    #[test]
    fn usable_playing_metadata_ignores_paused_and_stopped_players() {
        let playing = PlayerSnapshot {
            bus_name: "org.mpris.MediaPlayer2.player".to_string(),
            status: PlaybackStatus::Playing,
            metadata: Some(test_meta(180_000)),
            position_us: 0,
            volume: Some(1.0),
            rate: Some(1.0),
        };
        assert_eq!(
            usable_playing_metadata(Some(&playing))
                .as_ref()
                .map(|m| m.title.as_str()),
            Some("Complete Song")
        );

        let paused = PlayerSnapshot {
            status: PlaybackStatus::Paused,
            ..playing.clone()
        };
        assert!(usable_playing_metadata(Some(&paused)).is_none());

        let stopped = PlayerSnapshot {
            status: PlaybackStatus::Stopped,
            ..playing
        };
        assert!(usable_playing_metadata(Some(&stopped)).is_none());
        assert!(usable_playing_metadata(None).is_none());
    }

    #[tokio::test]
    async fn empty_manual_session_does_not_spawn_save_task() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            output_dir: dir.path().to_string_lossy().to_string(),
            ..Default::default()
        };
        let index = Arc::new(Mutex::new(RecordedIndex::default()));
        let index_path = dir.path().join("index.json");
        let art_cache = Arc::new(Mutex::new(CoverArtCache::default()));
        let enricher = Arc::new(EnrichmentClient::new());
        let mut save_tasks = JoinSet::new();

        let meta = TrackMetadata::manual_fallback("Blue Yeti", 1_700_000_000);
        let spec = PcmSpec::new(44_100, 2, crate::audio::SampleFormat::S16);
        let session = RecordingSession::new_manual(
            meta.clone(),
            false,
            spec,
            BitExactStatus::Verified,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
        );

        finalize_manual_session(
            session,
            &cfg,
            &index,
            &index_path,
            &art_cache,
            &enricher,
            &mut save_tasks,
            None,
        );

        assert!(save_tasks.is_empty());

        // Auto-save reservation forces a concurrent manual take onto a suffixed path until dropped
        let base_path = render_track_path(&cfg, &meta);
        let auto_res = PathReservation::reserve(base_path.clone());
        let (manual_path, manual_res) = PathReservation::reserve_unique(&cfg, &meta);
        assert_ne!(manual_path, base_path);
        drop(auto_res);
        drop(manual_res);
        let (reused_path, _reused_res) = PathReservation::reserve_unique(&cfg, &meta);
        assert_eq!(reused_path, base_path);
    }

    #[test]
    fn loopback_auto_rate_never_pins_rate_or_respawns_mid_recording() {
        let mut cfg = Config::default();
        let node_6ch = PipeWireNode {
            id: 1,
            serial: 10,
            node_name: "Player".to_string(),
            app_name: "Player".to_string(),
            binary_name: "player".to_string(),
            media_name: "Music".to_string(),
            media_class: "Stream/Output/Audio".to_string(),
            pid: None,
            state: crate::pipewire::NodeState::Running,
            native_rate: Some(96_000),
            native_channels: Some(6),
            native_format: Some("S24LE".to_string()),
            channel_positions: vec![],
            channel_volumes: vec![1.0; 6],
            mute: false,
        };

        // In "auto" sample_rate mode, rate is None (follows graph clock) and channels follow node
        assert_eq!(
            desired_loopback_params(&cfg, Some(&node_6ch), None),
            (None, 6, vec![])
        );
        // When node disappears while loopback is alive, keep existing channel count and positions
        let existing_3_1 = vec!["FL".to_string(), "FR".into(), "FC".into(), "LFE".into()];
        assert_eq!(
            desired_loopback_params(&cfg, None, Some((4, Some(&existing_3_1)))),
            (None, 4, existing_3_1.clone())
        );
        // Explicit sample_rate is passed through
        cfg.stream.sample_rate = crate::config::AutoOr::Value(96_000);
        assert_eq!(
            desired_loopback_params(&cfg, Some(&node_6ch), None),
            (Some(96_000), 6, vec![])
        );

        let quad = vec!["FL".into(), "FR".into(), "RL".into(), "RR".into()];
        let layout_3_1 = vec!["FL".into(), "FR".into(), "FC".into(), "LFE".into()];

        // Alive loopback must NEVER respawn mid-recording even if desired params or layout change
        assert!(!should_respawn_loopback(
            true, None, 2, None, None, 6, None, true
        ));
        assert!(!should_respawn_loopback(
            true,
            Some(44_100),
            2,
            None,
            Some(96_000),
            2,
            None,
            true
        ));
        assert!(!should_respawn_loopback(
            true,
            None,
            4,
            Some(&quad),
            None,
            4,
            Some(&layout_3_1),
            true
        ));
        // When idle, channel/rate/layout mismatch triggers respawn cleanly; dead loopback always respawns
        assert!(should_respawn_loopback(
            true, None, 2, None, None, 6, None, false
        ));
        assert!(should_respawn_loopback(
            true,
            None,
            4,
            Some(&quad),
            None,
            4,
            Some(&layout_3_1),
            false
        ));
        assert!(!should_respawn_loopback(
            true,
            None,
            4,
            Some(&quad),
            None,
            4,
            Some(&quad),
            false
        ));
        assert!(should_respawn_loopback(
            false, None, 2, None, None, 2, None, true
        ));
    }

    #[test]
    fn enabling_strict_mode_when_audit_was_disabled_reaudits_before_invalidating() {
        let node = PipeWireNode {
            id: 1,
            serial: 10,
            node_name: "Player".to_string(),
            app_name: "Player".to_string(),
            binary_name: "player".to_string(),
            media_name: "Music".to_string(),
            media_class: "Stream/Output/Audio".to_string(),
            pid: None,
            state: crate::pipewire::NodeState::Running,
            native_rate: Some(44_100),
            native_channels: Some(2),
            native_format: Some("S16LE".to_string()),
            channel_positions: vec!["FL".to_string(), "FR".to_string()],
            channel_volumes: vec![1.0, 1.0],
            mute: false,
        };
        let clock_ok = PipeWireClockInfo {
            rate: Some(44_100),
            allowed_rates: vec![44_100, 48_000],
            force_rate: None,
        };
        let spec = PcmSpec::new(44_100, 2, crate::audio::SampleFormat::S16);

        // Case 1: audit was disabled so session started with BitExactStatus::Unverified,
        // but the audio path is actually bit-exact -> enabling strict MUST NOT invalidate it.
        let mut cfg = Config::default();
        cfg.stream.bit_exact.audit = false;
        cfg.stream.bit_exact.strict = false;
        let mut session = RecordingSession::new(
            test_meta(180_000),
            spec.clone(),
            BitExactStatus::Unverified,
            0,
            0,
            None,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
        );
        let mut status = None;
        let mut detail = None;
        let invalidated = apply_bit_exact_strict_update(
            &mut cfg,
            true,
            true,
            Some(&node),
            &clock_ok,
            &mut status,
            &mut detail,
            Some(&mut session),
        );
        assert!(!invalidated);
        assert!(session.invalidated.is_none());
        assert_eq!(session.bit_exact, BitExactStatus::Verified);
        assert_eq!(status, Some(BitExactStatus::Verified));
        assert!(detail.is_none());

        // Case 2: audit was disabled AND graph clock is forced to 48000 Hz -> enabling strict
        // re-audits, discovers ClockResampled, and invalidates with the real remediation detail.
        let clock_resampled = PipeWireClockInfo {
            rate: Some(48_000),
            allowed_rates: vec![48_000],
            force_rate: Some(48_000),
        };
        let mut cfg2 = Config::default();
        cfg2.stream.bit_exact.audit = false;
        cfg2.stream.bit_exact.strict = false;
        let mut session2 = RecordingSession::new(
            test_meta(180_000),
            spec,
            BitExactStatus::Unverified,
            0,
            0,
            None,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
        );
        let mut status2 = None;
        let mut detail2 = None;
        let invalidated2 = apply_bit_exact_strict_update(
            &mut cfg2,
            true,
            true,
            Some(&node),
            &clock_resampled,
            &mut status2,
            &mut detail2,
            Some(&mut session2),
        );
        assert!(invalidated2);
        assert_eq!(
            session2.bit_exact,
            BitExactStatus::ClockResampled {
                source_rate: 44_100,
                graph_rate: 48_000,
            }
        );
        assert!(matches!(
            session2.invalidated,
            Some(InvalidationReason::NotBitExact { ref detail }) if detail.contains("clock.force-rate")
        ));
    }

    #[test]
    fn validate_completeness_enforces_strict_bit_exact_as_final_gate() {
        let mut cfg = Config::default();
        let mut session = make_session_with_duration(test_meta(180_000), 179_000, 0);
        session.bit_exact = BitExactStatus::Unverified;

        // Non-strict allows unverified takes
        assert!(validate_completeness(&session, &cfg).is_ok());

        // Strict rejects unverified or resampled takes even if session.invalidated was never set
        cfg.stream.bit_exact.strict = true;
        assert_eq!(
            validate_completeness(&session, &cfg),
            Err(InvalidationReason::NotBitExact {
                detail: "unverified".to_string(),
            })
        );

        session.bit_exact = BitExactStatus::ClockResampled {
            source_rate: 44_100,
            graph_rate: 48_000,
        };
        assert!(matches!(
            validate_completeness(&session, &cfg),
            Err(InvalidationReason::NotBitExact { ref detail }) if detail.contains("44100 Hz -> 48000 Hz")
        ));

        session.bit_exact = BitExactStatus::Verified;
        assert!(validate_completeness(&session, &cfg).is_ok());
    }

    #[test]
    fn strict_unverified_defers_for_non_running_nodes_and_preserves_verified_takes() {
        let mut node = PipeWireNode {
            id: 1,
            serial: 10,
            node_name: "Player".to_string(),
            app_name: "Player".to_string(),
            binary_name: "player".to_string(),
            media_name: "Music".to_string(),
            media_class: "Stream/Output/Audio".to_string(),
            pid: None,
            state: NodeState::Suspended,
            native_rate: Some(48_000),
            native_channels: Some(6),
            native_format: None,
            channel_positions: vec![],
            channel_volumes: vec![1.0; 6],
            mute: false,
        };

        // Suspended/Idle nodes defer Unverified regardless of whether PCM has arrived
        assert!(should_defer_strict_unverified(
            &node,
            &BitExactStatus::Unverified
        ));
        node.state = NodeState::Idle;
        assert!(should_defer_strict_unverified(
            &node,
            &BitExactStatus::Unverified
        ));
        // Concrete mismatch is never deferred even while non-running
        assert!(!should_defer_strict_unverified(
            &node,
            &BitExactStatus::ClockResampled {
                source_rate: 44_100,
                graph_rate: 48_000,
            }
        ));
        // Running node enforces Unverified immediately
        node.state = NodeState::Running;
        assert!(!should_defer_strict_unverified(
            &node,
            &BitExactStatus::Unverified
        ));

        // Track-tail suspend on a Verified take must preserve Verified so strict completeness passes
        let mut cfg = Config::default();
        cfg.stream.bit_exact.strict = true;
        let mut verified_session = make_session_with_duration(test_meta(10_000), 10_000, 0);
        verified_session.bit_exact = BitExactStatus::Verified;
        node.state = NodeState::Suspended;
        assert!(!update_session_bit_exact_on_poll(
            &mut verified_session,
            &node,
            &BitExactStatus::Unverified,
            None,
            &cfg,
            true,
        ));
        assert_eq!(verified_session.bit_exact, BitExactStatus::Verified);
        assert!(verified_session.invalidated.is_none());
        assert!(validate_completeness(&verified_session, &cfg).is_ok());

        // Mid-track suspend on an Unverified take defers NotBitExact so Layer 1 StreamSilent wins
        let spec = PcmSpec::new(48_000, 2, crate::audio::SampleFormat::S16);
        let mut mid_session = RecordingSession::new(
            test_meta(180_000),
            spec,
            BitExactStatus::Unverified,
            0,
            0,
            None,
            cfg.completeness.silence_detection.effective_threshold_db(),
        );
        mid_session.push_bytes(&s16_bytes(48_000, 1_000, 8_000));
        assert!(!update_session_bit_exact_on_poll(
            &mut mid_session,
            &node,
            &BitExactStatus::Unverified,
            None,
            &cfg,
            true,
        ));
        assert!(mid_session.invalidated.is_none());

        // Live strict toggle while node is non-running defers Unverified and preserves Verified
        let suspended_unverified_node = PipeWireNode {
            native_rate: None,
            native_channels: Some(2),
            native_format: None,
            ..node.clone()
        };
        let clock = PipeWireClockInfo {
            rate: Some(48_000),
            allowed_rates: vec![48_000],
            force_rate: None,
        };
        let mut status = None;
        let mut detail = None;
        let mut cfg_toggle = Config::default();
        cfg_toggle.stream.bit_exact.strict = false;
        assert!(!apply_bit_exact_strict_update(
            &mut cfg_toggle,
            true,
            true,
            Some(&suspended_unverified_node),
            &clock,
            &mut status,
            &mut detail,
            Some(&mut mid_session),
        ));
        assert_eq!(status, Some(BitExactStatus::Unverified));
        assert!(mid_session.invalidated.is_none());

        let mut cfg_toggle_verified = Config::default();
        cfg_toggle_verified.stream.bit_exact.strict = false;
        assert!(!apply_bit_exact_strict_update(
            &mut cfg_toggle_verified,
            true,
            true,
            Some(&suspended_unverified_node),
            &clock,
            &mut status,
            &mut detail,
            Some(&mut verified_session),
        ));
        assert_eq!(status, Some(BitExactStatus::Unverified));
        assert_eq!(verified_session.bit_exact, BitExactStatus::Verified);
        assert!(verified_session.invalidated.is_none());

        // Standard positions arriving late must not trigger PCM reset or pw-record respawn,
        // while an actual channel layout change (e.g. 5.1 SL/SR vs 5.1R RL/RR, or 4ch Quad vs 3.1)
        // must trigger respawn.
        let spec_no_pos = PcmSpec {
            sample_rate: 48_000,
            channels: 6,
            format: crate::audio::SampleFormat::S24,
            channel_positions: vec![],
        };
        let spec_with_pos = PcmSpec {
            sample_rate: 48_000,
            channels: 6,
            format: crate::audio::SampleFormat::S24,
            channel_positions: vec![
                "FL".to_string(),
                "FR".to_string(),
                "FC".to_string(),
                "LFE".to_string(),
                "SL".to_string(),
                "SR".to_string(),
            ],
        };
        let spec_6ch_rear = PcmSpec {
            channel_positions: vec![
                "FL".to_string(),
                "FR".to_string(),
                "FC".to_string(),
                "LFE".to_string(),
                "RL".to_string(),
                "RR".to_string(),
            ],
            ..spec_with_pos.clone()
        };
        assert_ne!(spec_no_pos, spec_with_pos);
        assert!(spec_no_pos.same_capture_format(&spec_with_pos));
        assert!(same_single_capture_spec(&spec_no_pos, &spec_with_pos));
        assert!(!same_single_capture_spec(&spec_no_pos, &spec_6ch_rear));
        assert!(!same_single_capture_spec(&spec_with_pos, &spec_6ch_rear));
        let spec_4ch_quad = PcmSpec {
            sample_rate: 48_000,
            channels: 4,
            format: crate::audio::SampleFormat::S24,
            channel_positions: vec!["FL".into(), "FR".into(), "RL".into(), "RR".into()],
        };
        let spec_4ch_empty = PcmSpec {
            channel_positions: vec![],
            ..spec_4ch_quad.clone()
        };
        let spec_4ch_3_1 = PcmSpec {
            channel_positions: vec!["FL".into(), "FR".into(), "FC".into(), "LFE".into()],
            ..spec_4ch_quad.clone()
        };
        assert!(same_single_capture_spec(&spec_4ch_empty, &spec_4ch_quad));
        assert!(!same_single_capture_spec(&spec_4ch_quad, &spec_4ch_3_1));
        assert!(!same_single_capture_spec(&spec_4ch_empty, &spec_4ch_3_1));
        let spec_diff_rate = PcmSpec {
            sample_rate: 96_000,
            ..spec_with_pos
        };
        assert!(!spec_no_pos.same_capture_format(&spec_diff_rate));
        assert!(!same_single_capture_spec(&spec_no_pos, &spec_diff_rate));
    }

    #[tokio::test]
    async fn restore_clock_rate_retries_after_failure_and_restores_previous_value() {
        let mut clock = PipeWireClockInfo {
            rate: Some(48_000),
            allowed_rates: vec![48_000],
            force_rate: Some(96_000),
        };
        let initial_forced = ForcedClockRate::new(96_000, 48_000);
        let mut forced = Some(initial_forced);

        // Transient error must keep forced_clock_rate and clock.force_rate intact so later ticks/shutdown retry
        restore_clock_rate_with(&mut clock, &mut forced, |_rate| async {
            anyhow::bail!("pipewire busy");
        })
        .await;
        assert_eq!(forced, Some(initial_forced));
        assert_eq!(clock.force_rate, Some(96_000));

        // Retry succeeds and restores the prior 48000 Hz value (not hardcoded 0) on both PipeWire and cached clock
        let mut restored_to = None;
        restore_clock_rate_with(&mut clock, &mut forced, |rate| {
            restored_to = Some(rate);
            async { Ok(()) }
        })
        .await;
        assert_eq!(restored_to, Some(48_000));
        assert_eq!(forced, None);
        assert_eq!(clock.force_rate, Some(48_000));

        // Restoring to previous == 0 clears cached clock.force_rate to None so future allows_rate checks stay accurate
        clock.force_rate = Some(44_100);
        let mut forced_zero = Some(ForcedClockRate::new(44_100, 0));
        restore_clock_rate_with(&mut clock, &mut forced_zero, |_rate| async { Ok(()) }).await;
        assert_eq!(forced_zero, None);
        assert_eq!(clock.force_rate, None);
        assert!(!clock.allows_rate(44_100));
    }

    #[test]
    fn resolve_effective_clock_shields_pre_propagation_frames_and_trusts_clock_updates() {
        let applied_at = Instant::now();
        let mut forced = Some(ForcedClockRate {
            applied: 96_000,
            previous: 0,
            applied_at,
            confirmed: false,
        });
        let stale_snap_clock = PipeWireClockInfo {
            rate: Some(48_000),
            allowed_rates: vec![48_000],
            force_rate: None,
        };

        // Non-clock frame arriving within grace window preserves applied force_rate
        let shielded = resolve_effective_clock(
            &stale_snap_clock,
            false,
            &mut forced,
            applied_at + Duration::from_millis(200),
        );
        assert_eq!(shielded.force_rate, Some(96_000));
        assert!(!forced.unwrap().confirmed);

        // Once grace window expires without a clock update, trust the real graph clock
        let expired = resolve_effective_clock(
            &stale_snap_clock,
            false,
            &mut forced,
            applied_at + FORCED_CLOCK_PROPAGATION_GRACE + Duration::from_millis(1),
        );
        assert_eq!(expired.force_rate, None);

        // When a real clock update arrives matching applied, it marks confirmed=true
        let confirmed_snap_clock = PipeWireClockInfo {
            rate: Some(48_000),
            allowed_rates: vec![48_000],
            force_rate: Some(96_000),
        };
        let confirmed = resolve_effective_clock(
            &confirmed_snap_clock,
            true,
            &mut forced,
            applied_at + Duration::from_millis(100),
        );
        assert_eq!(confirmed.force_rate, Some(96_000));
        assert!(forced.unwrap().confirmed);

        // Subsequent external clock change (even within original grace window) is trusted immediately
        let tampered_snap_clock = PipeWireClockInfo {
            rate: Some(48_000),
            allowed_rates: vec![48_000],
            force_rate: Some(44_100),
        };
        let tampered = resolve_effective_clock(
            &tampered_snap_clock,
            true,
            &mut forced,
            applied_at + Duration::from_millis(300),
        );
        assert_eq!(tampered.force_rate, Some(44_100));

        // Follow-up non-clock frame after confirmation does not resurrect the old forced rate
        let follow_up = resolve_effective_clock(
            &tampered_snap_clock,
            false,
            &mut forced,
            applied_at + Duration::from_millis(400),
        );
        assert_eq!(follow_up.force_rate, Some(44_100));
    }

    #[test]
    fn is_configured_target_excludes_unrelated_manual_and_multi_stream_sessions() {
        let mut cfg = Config::default();
        cfg.stream.pipewire_target = "spotify".to_string();

        // Idle (no session) -> configured target
        assert!(is_configured_target(&cfg, None));

        // Auto session -> configured target
        let spec = PcmSpec::new(48_000, 2, crate::audio::SampleFormat::S16);
        let auto_session = RecordingSession::new(
            test_meta(120_000),
            spec.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            -60.0,
        );
        assert!(is_configured_target(&cfg, Some(&auto_session)));

        let mk_src = |target: &str, ch: Vec<u16>| ChannelSource {
            target: target.to_string(),
            node_id: 1,
            serial: 1,
            display_name: target.to_string(),
            media_class: "Stream/Output/Audio".to_string(),
            channel_indices: ch,
            channel_names: vec!["FL".to_string(), "FR".to_string()],
        };

        // Single-stream manual recording of the configured target -> true
        let manual_same = RecordingSession::new_manual_multi(
            test_meta(0),
            false,
            false,
            spec.clone(),
            BitExactStatus::Unverified,
            -60.0,
            vec![mk_src("spotify", vec![0, 1])],
            None,
        );
        assert!(is_configured_target(&cfg, Some(&manual_same)));

        // Single-stream manual recording of an unrelated target -> false (must not hijack!)
        let manual_other = RecordingSession::new_manual_multi(
            test_meta(0),
            false,
            false,
            spec.clone(),
            BitExactStatus::Unverified,
            -60.0,
            vec![mk_src("firefox", vec![0, 1])],
            None,
        );
        assert!(!is_configured_target(&cfg, Some(&manual_other)));

        // Multi-stream manual recording even when first source matches configured target -> false
        let manual_multi = RecordingSession::new_manual_multi(
            test_meta(0),
            false,
            false,
            spec,
            BitExactStatus::Unverified,
            -60.0,
            vec![mk_src("spotify", vec![0, 1]), mk_src("mic", vec![2])],
            None,
        );
        assert!(!is_configured_target(&cfg, Some(&manual_multi)));
    }

    #[test]
    fn unity_volume_propagation_grace_shields_until_confirmed_or_expired() {
        let enforced_at = Instant::now();
        let mut node = test_pw_node(NodeState::Running);
        node.channel_volumes = vec![0.5, 0.5];
        let mut enforced = Some((node.id, node.serial, enforced_at));

        // Pre-propagation frame within grace window is shielded
        assert!(check_unity_volume_propagation_grace(
            &mut enforced,
            &node,
            enforced_at + Duration::from_millis(200),
        ));
        assert!(enforced.is_some());

        // Once unity volume is observed, grace clears immediately
        let mut unity_node = node.clone();
        unity_node.channel_volumes = vec![1.0, 1.0];
        assert!(!check_unity_volume_propagation_grace(
            &mut enforced,
            &unity_node,
            enforced_at + Duration::from_millis(300),
        ));
        assert!(enforced.is_none());

        // Subsequent attenuation (even within original grace window) is NOT shielded
        assert!(!check_unity_volume_propagation_grace(
            &mut enforced,
            &node,
            enforced_at + Duration::from_millis(400),
        ));

        // Expired grace window stops shielding even if unity volume was never observed
        let mut enforced_expired = Some((node.id, node.serial, enforced_at));
        assert!(!check_unity_volume_propagation_grace(
            &mut enforced_expired,
            &node,
            enforced_at + UNITY_VOLUME_PROPAGATION_GRACE + Duration::from_millis(1),
        ));
        assert!(enforced_expired.is_none());
    }

    fn test_pw_node(state: NodeState) -> PipeWireNode {
        PipeWireNode {
            id: 42,
            serial: 420,
            node_name: "Player".to_string(),
            app_name: "Player".to_string(),
            binary_name: "player".to_string(),
            media_name: "Music".to_string(),
            media_class: "Stream/Output/Audio".to_string(),
            pid: None,
            state,
            native_rate: Some(48_000),
            native_channels: Some(2),
            native_format: Some("S16LE".to_string()),
            channel_positions: vec!["FL".to_string(), "FR".to_string()],
            channel_volumes: vec![1.0, 1.0],
            mute: false,
        }
    }

    fn s16_bytes(sample_rate: u32, duration_ms: u64, sample_val: i16) -> Vec<u8> {
        let frames = (sample_rate as u64 * duration_ms / 1000) as usize;
        let samples = vec![sample_val; frames * 2];
        PcmBuffer::from_i16_samples(sample_rate, 2, &samples)
            .as_bytes()
            .to_vec()
    }

    #[test]
    fn layer1_invalidates_auto_take_when_node_missing_or_suspended_past_timeout() {
        let cfg = Config::default(); // no_stream_timeout_ms = 5000
        let spec = PcmSpec::new(48_000, 2, crate::audio::SampleFormat::S16);

        // 1. Missing node before timeout does NOT invalidate; at/past timeout DOES invalidate
        let mut session_missing = RecordingSession::new(
            test_meta(180_000),
            spec.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg.completeness.silence_detection.threshold_db,
        );
        let t_before = session_missing.started_at + Duration::from_millis(4_999);
        assert!(!check_no_audio_stream_timeout(
            &mut session_missing,
            &cfg,
            true,
            false,
            None,
            false,
            t_before,
        ));
        assert!(session_missing.invalidated.is_none());

        let t_after = session_missing.started_at + Duration::from_millis(5_100);
        assert!(check_no_audio_stream_timeout(
            &mut session_missing,
            &cfg,
            true,
            false,
            None,
            false,
            t_after,
        ));
        assert_eq!(
            session_missing.invalidated,
            Some(InvalidationReason::StreamSilent {
                silent_ms: 5_100,
                no_audio_stream: true,
            })
        );
        assert!(session_missing.skip_buffering);
        assert_eq!(
            session_missing.live_silence_state(true, true, false, false, false, t_after),
            (true, 5_100)
        );
        // Suppressed when silence_detection.enabled == false
        assert_eq!(
            session_missing.live_silence_state(false, true, false, false, false, t_after),
            (false, 0)
        );

        // 2. Suspended or Idle node past timeout ALSO invalidates
        let suspended_node = test_pw_node(NodeState::Suspended);
        let mut session_suspended = RecordingSession::new(
            test_meta(180_000),
            spec.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg.completeness.silence_detection.threshold_db,
        );
        let t_susp = session_suspended.started_at + Duration::from_millis(5_000);
        assert!(check_no_audio_stream_timeout(
            &mut session_suspended,
            &cfg,
            true,
            false,
            Some(&suspended_node),
            true,
            t_susp,
        ));
        assert_eq!(
            session_suspended.invalidated,
            Some(InvalidationReason::StreamSilent {
                silent_ms: 5_000,
                no_audio_stream: true,
            })
        );

        // 3. Running node with actively arriving PCM does NOT trigger Layer 1,
        //    whereas a corked Running node delivering 0 PCM past timeout DOES trigger Layer 1.
        let running_node = test_pw_node(NodeState::Running);
        let mut session_active = RecordingSession::new(
            test_meta(180_000),
            spec.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg.completeness.silence_detection.threshold_db,
        );
        session_active.push_bytes(&s16_bytes(48_000, 1_000, 8_000));
        let t_active = session_active.last_pcm_at.unwrap() + Duration::from_millis(200);
        assert!(!check_no_audio_stream_timeout(
            &mut session_active,
            &cfg,
            true,
            false,
            Some(&running_node),
            true,
            t_active,
        ));
        assert!(session_active.invalidated.is_none());

        let mut session_corked = RecordingSession::new(
            test_meta(180_000),
            spec.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg.completeness.silence_detection.threshold_db,
        );
        let t_corked = session_corked.started_at + Duration::from_millis(8_000);
        assert_eq!(
            session_corked.live_silence_state(true, true, false, true, true, t_corked),
            (true, 8_000)
        );
        assert!(check_no_audio_stream_timeout(
            &mut session_corked,
            &cfg,
            true,
            false,
            Some(&running_node),
            true,
            t_corked,
        ));
        assert_eq!(
            session_corked.invalidated,
            Some(InvalidationReason::StreamSilent {
                silent_ms: 8_000,
                no_audio_stream: true,
            })
        );

        // 4. Disabled silence_detection, !recording_enabled, or paused state does NOT trigger Layer 1
        let mut session_guard = RecordingSession::new(
            test_meta(180_000),
            spec,
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg.completeness.silence_detection.threshold_db,
        );
        let t_run = session_guard.started_at + Duration::from_millis(8_000);
        let mut disabled_cfg = cfg.clone();
        disabled_cfg.completeness.silence_detection.enabled = false;
        assert!(!check_no_audio_stream_timeout(
            &mut session_guard,
            &disabled_cfg,
            true,
            false,
            None,
            false,
            t_run,
        ));
        assert!(!check_no_audio_stream_timeout(
            &mut session_guard,
            &cfg,
            true,
            true,
            None,
            false,
            t_run,
        ));
        assert!(!check_no_audio_stream_timeout(
            &mut session_guard,
            &cfg,
            false,
            false,
            None,
            false,
            t_run,
        ));
        assert!(session_guard.invalidated.is_none());
    }

    #[test]
    fn layer2_invalidates_auto_take_on_leading_and_mid_track_silence_and_drops_pcm() {
        let mut cfg = Config::default();
        cfg.completeness.silence_detection.max_leading_silence_ms = 2_000;
        cfg.completeness.silence_detection.max_mid_track_silence_ms = 3_000;
        let spec = PcmSpec::new(48_000, 2, crate::audio::SampleFormat::S16);

        // 1. Leading silence >= max_leading_silence_ms -> invalidate & clear PCM
        let mut leading = RecordingSession::new(
            test_meta(180_000),
            spec.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg.completeness.silence_detection.threshold_db,
        );
        leading.push_bytes(&s16_bytes(48_000, 1_500, 0));
        assert!(!check_live_pcm_silence(&mut leading, &cfg, true, false));
        assert!(!leading.pcm.is_empty());

        leading.push_bytes(&s16_bytes(48_000, 600, 0));
        // Paused takes must not be invalidated by live PCM silence checks
        assert!(!check_live_pcm_silence(&mut leading, &cfg, true, true));
        assert!(leading.invalidated.is_none());

        assert!(check_live_pcm_silence(&mut leading, &cfg, true, false));
        assert_eq!(
            leading.invalidated,
            Some(InvalidationReason::StreamSilent {
                silent_ms: 2_100,
                no_audio_stream: false,
            })
        );
        assert!(leading.pcm.is_empty());
        assert!(leading.skip_buffering);

        // 2. Audible audio -> brief silence -> audible audio stays valid;
        //    then prolonged mid-track silence >= max_mid_track_silence_ms invalidates & drops PCM
        let mut mid = RecordingSession::new(
            test_meta(180_000),
            spec,
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg.completeness.silence_detection.threshold_db,
        );
        mid.push_bytes(&s16_bytes(48_000, 1_000, 8_000));
        assert!(!check_live_pcm_silence(&mut mid, &cfg, true, false));

        mid.push_bytes(&s16_bytes(48_000, 2_500, 0));
        assert!(!check_live_pcm_silence(&mut mid, &cfg, true, false));

        // Signal returns -> continuous silence resets
        mid.push_bytes(&s16_bytes(48_000, 500, 8_000));
        assert_eq!(mid.silence.continuous_silence_ms, 0);
        assert!(!check_live_pcm_silence(&mut mid, &cfg, true, false));

        // Now 3_100 ms continuous mid-track silence -> invalidates
        mid.push_bytes(&s16_bytes(48_000, 3_100, 0));
        assert!(check_live_pcm_silence(&mut mid, &cfg, true, false));
        assert_eq!(
            mid.invalidated,
            Some(InvalidationReason::StreamSilent {
                silent_ms: 3_100,
                no_audio_stream: false,
            })
        );
        assert!(mid.pcm.is_empty());
    }

    #[test]
    fn layer3_validate_completeness_rejects_silent_and_low_audible_ratio_takes() {
        let cfg = Config::default();
        let spec = PcmSpec::new(48_000, 2, crate::audio::SampleFormat::S16);

        // 1. 100% silent full-length track rejected even if live checks did not run
        let mut all_silent = RecordingSession::new(
            test_meta(10_000),
            spec.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg.completeness.silence_detection.threshold_db,
        );
        all_silent.push_bytes(&s16_bytes(48_000, 10_000, 0));
        assert_eq!(
            validate_completeness(&all_silent, &cfg),
            Err(InvalidationReason::StreamSilent {
                silent_ms: 10_000,
                no_audio_stream: false,
            })
        );

        // 2. Track with only 2% audible (< min_audible_ratio 0.05) rejected
        let mut mostly_silent = RecordingSession::new(
            test_meta(10_000),
            spec.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg.completeness.silence_detection.threshold_db,
        );
        mostly_silent.push_bytes(&s16_bytes(48_000, 200, 8_000));
        mostly_silent.push_bytes(&s16_bytes(48_000, 9_800, 0));
        assert!(mostly_silent.silence.ever_audible);
        assert!(mostly_silent.silence.audible_ratio() < 0.05);
        assert!(matches!(
            validate_completeness(&mostly_silent, &cfg),
            Err(InvalidationReason::StreamSilent {
                no_audio_stream: false,
                ..
            })
        ));

        // 3. Track with 10% audible (>= min_audible_ratio 0.05) accepted
        let mut quiet_track = RecordingSession::new(
            test_meta(10_000),
            spec,
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg.completeness.silence_detection.threshold_db,
        );
        quiet_track.push_bytes(&s16_bytes(48_000, 1_000, 8_000));
        quiet_track.push_bytes(&s16_bytes(48_000, 9_000, 0));
        assert!(validate_completeness(&quiet_track, &cfg).is_ok());

        // 4. When silence_detection.enabled == false, silent take is NOT rejected by Layer 3
        let mut disabled_cfg = cfg;
        disabled_cfg.completeness.silence_detection.enabled = false;
        assert!(validate_completeness(&all_silent, &disabled_cfg).is_ok());
    }

    #[tokio::test]
    async fn manual_take_remains_active_and_saveable_during_prolonged_silence() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config {
            output_dir: dir.path().to_string_lossy().to_string(),
            ..Default::default()
        };
        cfg.completeness.silence_detection.no_stream_timeout_ms = 1_000;
        cfg.completeness.silence_detection.max_leading_silence_ms = 2_000;
        cfg.completeness.silence_detection.max_mid_track_silence_ms = 2_000;

        let meta = TrackMetadata::manual_fallback("Muted Mic", 1_700_000_000);
        let spec = PcmSpec::new(48_000, 2, crate::audio::SampleFormat::S16);
        let mut session = RecordingSession::new_manual(
            meta,
            false,
            spec,
            BitExactStatus::Verified,
            cfg.completeness.silence_detection.threshold_db,
        );

        // Missing node past timeout: NOT invalidated, reports stream_silent == true once >= 2000 ms
        let t_2500 = session.started_at + Duration::from_millis(2_500);
        assert!(!check_no_audio_stream_timeout(
            &mut session,
            &cfg,
            true,
            false,
            None,
            false,
            t_2500,
        ));
        assert!(session.invalidated.is_none());
        assert_eq!(
            session.live_silence_state(true, false, true, false, false, t_2500),
            (true, 2_500)
        );

        // Prolonged PCM silence (4 seconds): NOT invalidated, PCM preserved, stream_silent == true
        session.push_bytes(&s16_bytes(48_000, 4_000, 0));
        assert!(!check_live_pcm_silence(&mut session, &cfg, true, false));
        session.invalidate(InvalidationReason::StreamSilent {
            silent_ms: 4_000,
            no_audio_stream: false,
        });
        assert!(session.invalidated.is_none());
        assert!(!session.skip_buffering);
        assert_eq!(session.captured_ms(), 4_000);
        assert_eq!(
            session.live_silence_state(true, false, true, true, true, Instant::now()),
            (true, 4_000)
        );

        // IPC state reports Recording with stream_silent == true
        let ipc_state = IpcTrackState::from_session(&session, false, true, true, true, true);
        assert_eq!(ipc_state.status, crate::ipc::IpcTrackStatus::Recording);
        assert!(ipc_state.stream_silent);
        assert_eq!(ipc_state.silent_ms, 4_000);

        // Manual session remains saveable (spawns save task without rejecting silence)
        let index = Arc::new(Mutex::new(RecordedIndex::default()));
        let index_path = dir.path().join("index.json");
        let art_cache = Arc::new(Mutex::new(CoverArtCache::default()));
        let enricher = Arc::new(EnrichmentClient::new());
        let mut save_tasks = JoinSet::new();

        finalize_manual_session(
            session,
            &cfg,
            &index,
            &index_path,
            &art_cache,
            &enricher,
            &mut save_tasks,
            None,
        );
        assert!(!save_tasks.is_empty());
        save_tasks.abort_all();
    }

    #[test]
    fn mid_track_node_disappearance_invalidates_auto_and_warns_manual() {
        let mut cfg = Config::default();
        cfg.completeness.silence_detection.max_mid_track_silence_ms = 5_000;
        let spec = PcmSpec::new(48_000, 2, crate::audio::SampleFormat::S16);

        // 1. Auto take captures audible audio, then 1s of silent PCM, then node disappears/suspends
        let mut auto_session = RecordingSession::new(
            test_meta(180_000),
            spec.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg.completeness.silence_detection.effective_threshold_db(),
        );
        auto_session.push_bytes(&s16_bytes(48_000, 2_000, 8_000));
        auto_session.push_bytes(&s16_bytes(48_000, 1_000, 0));
        let last_pcm = auto_session.last_pcm_at.expect("last_pcm_at set");

        // Running node with recent PCM (< 2s): no stall added
        let t_recent = last_pcm + Duration::from_millis(200);
        assert_eq!(
            auto_session.live_silence_state(true, true, false, true, true, t_recent),
            (false, 1_000)
        );

        // Running node with corked stream (no PCM for 2s) or missing node: stall added
        let t_stall_2s = last_pcm + Duration::from_millis(2_000);
        assert_eq!(
            auto_session.live_silence_state(true, true, false, true, true, t_stall_2s),
            (true, 3_000)
        );

        // Node missing for 2s -> combined continuous silence is 1s + 2s = 3s (< 5s, warns but does not abort)
        assert_eq!(
            auto_session.live_silence_state(true, true, false, false, false, t_stall_2s),
            (true, 3_000)
        );
        assert!(!check_no_audio_stream_timeout(
            &mut auto_session,
            &cfg,
            true,
            false,
            None,
            false,
            t_stall_2s,
        ));
        assert!(auto_session.invalidated.is_none());

        // Node missing for 4s -> combined continuous silence is 1s + 4s = 5s -> invalidates & drops PCM
        let t_stall_4s = last_pcm + Duration::from_millis(4_000);
        assert!(check_no_audio_stream_timeout(
            &mut auto_session,
            &cfg,
            true,
            false,
            None,
            false,
            t_stall_4s,
        ));
        assert_eq!(
            auto_session.invalidated,
            Some(InvalidationReason::StreamSilent {
                silent_ms: 5_000,
                no_audio_stream: true,
            })
        );
        assert!(auto_session.pcm.is_empty());

        // 2. Manual take with audible audio captured -> node disappears for 6s:
        //    never invalidated, PCM preserved, live_silence_state reports stream_silent == true
        let mut manual_session = RecordingSession::new_manual(
            TrackMetadata::manual_fallback("USB Mic", 1_700_000_000),
            false,
            spec,
            BitExactStatus::Verified,
            cfg.completeness.silence_detection.effective_threshold_db(),
        );
        manual_session.push_bytes(&s16_bytes(48_000, 2_000, 8_000));
        let manual_last = manual_session.last_pcm_at.expect("last_pcm_at set");
        let t_manual_stall = manual_last + Duration::from_millis(6_000);
        assert!(!check_no_audio_stream_timeout(
            &mut manual_session,
            &cfg,
            true,
            false,
            None,
            false,
            t_manual_stall,
        ));
        assert!(manual_session.invalidated.is_none());
        assert_eq!(manual_session.captured_ms(), 2_000);
        assert_eq!(
            manual_session.live_silence_state(true, false, true, false, false, t_manual_stall),
            (true, 6_000)
        );
    }

    #[test]
    fn zero_timeout_settings_disable_respective_silence_checks() {
        let spec = PcmSpec::new(48_000, 2, crate::audio::SampleFormat::S16);

        // 1. no_stream_timeout_ms = 0 disables missing-node timeout at track start
        let mut cfg_no_stream_off = Config::default();
        cfg_no_stream_off
            .completeness
            .silence_detection
            .no_stream_timeout_ms = 0;
        let mut s1 = RecordingSession::new(
            test_meta(180_000),
            spec.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg_no_stream_off
                .completeness
                .silence_detection
                .effective_threshold_db(),
        );
        let t_late = s1.started_at + Duration::from_secs(60);
        assert!(!check_no_audio_stream_timeout(
            &mut s1,
            &cfg_no_stream_off,
            true,
            false,
            None,
            false,
            t_late,
        ));
        assert!(s1.invalidated.is_none());

        // 2. max_leading_silence_ms = 0 disables leading PCM silence abort
        let mut cfg_leading_off = Config::default();
        cfg_leading_off
            .completeness
            .silence_detection
            .max_leading_silence_ms = 0;
        let mut s2 = RecordingSession::new(
            test_meta(180_000),
            spec.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg_leading_off
                .completeness
                .silence_detection
                .effective_threshold_db(),
        );
        s2.push_bytes(&s16_bytes(48_000, 12_000, 0));
        assert!(!check_live_pcm_silence(
            &mut s2,
            &cfg_leading_off,
            true,
            false
        ));
        assert!(s2.invalidated.is_none());

        // 3. max_mid_track_silence_ms = 0 disables mid-track PCM silence and mid-track node stall
        //    once audible, while a never-audible stream that stalls still obeys max_leading_silence_ms
        let mut cfg_mid_off = Config::default();
        cfg_mid_off
            .completeness
            .silence_detection
            .max_leading_silence_ms = 5_000;
        cfg_mid_off
            .completeness
            .silence_detection
            .max_mid_track_silence_ms = 0;
        let mut s3 = RecordingSession::new(
            test_meta(180_000),
            spec.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg_mid_off
                .completeness
                .silence_detection
                .effective_threshold_db(),
        );
        s3.push_bytes(&s16_bytes(48_000, 1_000, 8_000));
        s3.push_bytes(&s16_bytes(48_000, 20_000, 0));
        assert!(!check_live_pcm_silence(&mut s3, &cfg_mid_off, true, false));
        let t_stall = s3.last_pcm_at.unwrap() + Duration::from_secs(60);
        assert!(!check_no_audio_stream_timeout(
            &mut s3,
            &cfg_mid_off,
            true,
            false,
            None,
            false,
            t_stall,
        ));
        assert!(s3.invalidated.is_none());

        let mut s4 = RecordingSession::new(
            test_meta(180_000),
            spec,
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg_mid_off
                .completeness
                .silence_detection
                .effective_threshold_db(),
        );
        s4.push_bytes(&s16_bytes(48_000, 1_000, 0));
        let t_leading_stall = s4.last_pcm_at.unwrap() + Duration::from_millis(4_000);
        assert!(check_no_audio_stream_timeout(
            &mut s4,
            &cfg_mid_off,
            true,
            false,
            None,
            false,
            t_leading_stall,
        ));
        assert_eq!(
            s4.invalidated,
            Some(InvalidationReason::StreamSilent {
                silent_ms: 5_000,
                no_audio_stream: true,
            })
        );
    }

    #[tokio::test]
    async fn maybe_finalize_session_drops_silent_take_without_writing_file_or_index() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            output_dir: dir.path().to_string_lossy().to_string(),
            ..Default::default()
        };
        let index = Arc::new(Mutex::new(RecordedIndex::default()));
        let index_path = dir.path().join("recorded_index.json");
        let art_cache = Arc::new(Mutex::new(CoverArtCache::default()));
        let enricher = Arc::new(EnrichmentClient::new());
        let mut save_tasks = JoinSet::new();

        let meta = test_meta(10_000);
        let expected_path = render_track_path(&cfg, &meta);
        let spec = PcmSpec::new(48_000, 2, crate::audio::SampleFormat::S16);
        let mut silent_session = RecordingSession::new(
            meta,
            spec,
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg.completeness.silence_detection.effective_threshold_db(),
        );
        silent_session.push_bytes(&s16_bytes(48_000, 10_000, 0));

        maybe_finalize_session(
            silent_session,
            &cfg,
            &index,
            &index_path,
            &art_cache,
            &enricher,
            &mut save_tasks,
            None,
        )
        .await;

        assert!(save_tasks.is_empty());
        assert!(!expected_path.exists());
        assert!(index.lock().await.entries.is_empty());
        assert!(!index_path.exists());
    }

    #[test]
    fn validate_completeness_sanitizes_misconfigured_min_audible_ratio() {
        let spec = PcmSpec::new(48_000, 2, crate::audio::SampleFormat::S16);

        // 100% audible take must still pass even if user misconfigured min_audible_ratio > 1.0
        let mut cfg_over = Config::default();
        cfg_over.completeness.silence_detection.min_audible_ratio = 2.5;
        let mut full_audible = RecordingSession::new(
            test_meta(10_000),
            spec.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg_over
                .completeness
                .silence_detection
                .effective_threshold_db(),
        );
        full_audible.push_bytes(&s16_bytes(48_000, 10_000, 8_000));
        assert!(validate_completeness(&full_audible, &cfg_over).is_ok());

        // NaN min_audible_ratio falls back to 0.05 (rejects 2% audible, accepts 10% audible)
        let mut cfg_nan = Config::default();
        cfg_nan.completeness.silence_detection.min_audible_ratio = f32::NAN;
        let mut low_audible = RecordingSession::new(
            test_meta(10_000),
            spec.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg_nan
                .completeness
                .silence_detection
                .effective_threshold_db(),
        );
        low_audible.push_bytes(&s16_bytes(48_000, 200, 8_000));
        low_audible.push_bytes(&s16_bytes(48_000, 9_800, 0));
        assert!(matches!(
            validate_completeness(&low_audible, &cfg_nan),
            Err(InvalidationReason::StreamSilent {
                no_audio_stream: false,
                ..
            })
        ));

        let mut ok_audible = RecordingSession::new(
            test_meta(10_000),
            spec.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg_nan
                .completeness
                .silence_detection
                .effective_threshold_db(),
        );
        ok_audible.push_bytes(&s16_bytes(48_000, 1_000, 8_000));
        ok_audible.push_bytes(&s16_bytes(48_000, 9_000, 0));
        assert!(validate_completeness(&ok_audible, &cfg_nan).is_ok());

        // Negative min_audible_ratio clamps to 0.0: 100% silent is still rejected by !ever_audible
        let mut cfg_neg = Config::default();
        cfg_neg.completeness.silence_detection.min_audible_ratio = -0.5;
        let mut all_silent = RecordingSession::new(
            test_meta(10_000),
            spec,
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg_neg
                .completeness
                .silence_detection
                .effective_threshold_db(),
        );
        all_silent.push_bytes(&s16_bytes(48_000, 10_000, 0));
        assert!(matches!(
            validate_completeness(&all_silent, &cfg_neg),
            Err(InvalidationReason::StreamSilent {
                no_audio_stream: false,
                ..
            })
        ));
    }

    #[test]
    fn resolves_manual_targets_with_command_then_config_then_stream_fallback() {
        let mut cfg = Config::default();
        cfg.stream.pipewire_target = "firefox".to_string();

        // Falls back to stream.pipewire_target when both request and default_targets are empty
        assert_eq!(resolve_effective_manual_targets(&[], &cfg), vec!["firefox"]);

        // Prefers config.manual.default_targets over stream.pipewire_target
        cfg.manual.default_targets = vec!["sink".to_string(), "mic".to_string()];
        assert_eq!(
            resolve_effective_manual_targets(&[], &cfg),
            vec!["sink", "mic"]
        );

        // Prefers explicit command targets over config defaults and deduplicates
        assert_eq!(
            resolve_effective_manual_targets(
                &[
                    " discord ".to_string(),
                    "mic".to_string(),
                    "discord".to_string()
                ],
                &cfg
            ),
            vec!["discord", "mic"]
        );
    }

    #[test]
    fn manual_custom_title_and_multi_stream_sessions_do_not_get_overwritten_by_mpris() {
        let spec = PcmSpec::new(48_000, 3, crate::audio::SampleFormat::S24);
        let mut custom = TrackMetadata::manual_fallback("Speakers", 1_700_000_000);
        custom.title = "My Explicit Title".to_string();
        let mut custom_session = RecordingSession::new_manual_multi(
            custom,
            false,
            true,
            spec.clone(),
            BitExactStatus::Unverified,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
            Vec::new(),
            Some(MultiStreamLayout::SeparateChannels),
        );
        adopt_mpris_metadata_for_manual(&mut custom_session, test_meta(180_000), false);
        assert_eq!(custom_session.meta.title, "My Explicit Title");
        assert!(!custom_session.has_mpris_metadata);

        let sources = vec![
            ChannelSource {
                target: "sink".into(),
                node_id: 1,
                serial: 10,
                display_name: "Speakers".into(),
                media_class: "Audio/Sink".into(),
                channel_indices: vec![0, 1],
                channel_names: vec!["FL".into(), "FR".into()],
            },
            ChannelSource {
                target: "mic".into(),
                node_id: 2,
                serial: 20,
                display_name: "USB Mic".into(),
                media_class: "Audio/Source".into(),
                channel_indices: vec![2],
                channel_names: vec!["MONO".into()],
            },
        ];
        let mut multi_session = RecordingSession::new_manual_multi(
            TrackMetadata::manual_fallback("Speakers + USB Mic", 1_700_000_000),
            false,
            false,
            spec,
            BitExactStatus::Unverified,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
            sources,
            Some(MultiStreamLayout::SeparateChannels),
        );
        let orig_title = multi_session.meta.title.clone();
        adopt_mpris_metadata_for_manual(&mut multi_session, test_meta(180_000), false);
        assert_eq!(multi_session.meta.title, orig_title);
        assert!(!multi_session.has_mpris_metadata);
    }

    #[test]
    fn adjust_cli_output_extension_updates_mismatched_extension_for_fallback() {
        assert_eq!(
            adjust_cli_output_extension(PathBuf::from("/tmp/session.mka"), "mka"),
            PathBuf::from("/tmp/session.mka")
        );
        assert_eq!(
            adjust_cli_output_extension(PathBuf::from("/tmp/session.flac"), "mka"),
            PathBuf::from("/tmp/session.mka")
        );
        assert_eq!(
            adjust_cli_output_extension(PathBuf::from("/tmp/session.mka"), "wav"),
            PathBuf::from("/tmp/session.wav")
        );
        assert_eq!(
            adjust_cli_output_extension(PathBuf::from("/tmp/session"), "wav"),
            PathBuf::from("/tmp/session.wav")
        );
        // Non-audio dotted suffixes (e.g. dates or version tags) must be preserved, not stripped
        assert_eq!(
            adjust_cli_output_extension(PathBuf::from("/tmp/session.2026-12-04"), "flac"),
            PathBuf::from("/tmp/session.2026-12-04.flac")
        );
        assert_eq!(
            adjust_cli_output_extension(PathBuf::from("/tmp/session.v1"), "mka"),
            PathBuf::from("/tmp/session.v1.mka")
        );
    }

    #[test]
    fn resolve_multi_targets_deduplicates_aliases_and_reports_missing_nodes_or_ports() {
        let make_node = |id: u32, serial: u32, name: &str, media_class: &str| PipeWireNode {
            id,
            serial,
            node_name: name.to_string(),
            app_name: name.to_string(),
            binary_name: name.to_ascii_lowercase(),
            media_name: name.to_string(),
            media_class: media_class.to_string(),
            pid: None,
            state: NodeState::Running,
            native_rate: Some(48_000),
            native_channels: Some(2),
            native_format: Some("S24LE".to_string()),
            channel_positions: vec!["FL".into(), "FR".into()],
            channel_volumes: vec![1.0, 1.0],
            mute: false,
        };

        let sink = make_node(10, 100, "alsa_output.pci", "Audio/Sink");
        let mic = make_node(20, 200, "alsa_input.usb-mic", "Audio/Source");
        let portless = make_node(30, 300, "portless_app", "Stream/Output/Audio");

        let snap = PipeWireSnapshot {
            nodes: vec![sink, mic, portless],
            ports: vec![
                PipeWirePort {
                    id: 1,
                    node_id: 10,
                    direction: "out".to_string(),
                    is_monitor: true,
                    channel: "FL".to_string(),
                    port_name: "monitor_FL".to_string(),
                },
                PipeWirePort {
                    id: 2,
                    node_id: 10,
                    direction: "out".to_string(),
                    is_monitor: true,
                    channel: "FR".to_string(),
                    port_name: "monitor_FR".to_string(),
                },
                PipeWirePort {
                    id: 3,
                    node_id: 20,
                    direction: "out".to_string(),
                    is_monitor: false,
                    channel: "MONO".to_string(),
                    port_name: "capture_MONO".to_string(),
                },
            ],
            links: Vec::new(),
            clock: PipeWireClockInfo::default(),
            ..Default::default()
        };

        // Two target aliases pointing to the same node deduplicate to a single entry
        let deduped = resolve_multi_targets_in_snapshot(
            &[
                "alsa_output.pci".to_string(),
                "100".to_string(),
                "alsa_input.usb-mic".to_string(),
            ],
            &snap,
        )
        .expect("should resolve sink and mic while deduplicating alias");
        assert_eq!(deduped.len(), 2);
        assert_eq!(deduped[0].1.id, 10);
        assert_eq!(deduped[0].2.len(), 2);
        assert_eq!(deduped[1].1.id, 20);
        assert_eq!(deduped[1].2.len(), 1);

        // Missing node returns TargetNotActive
        let missing = resolve_multi_targets_in_snapshot(
            &["alsa_output.pci".to_string(), "nonexistent".to_string()],
            &snap,
        );
        assert!(matches!(
            missing,
            Err(MultiTargetResolveError::TargetNotActive(ref t)) if t == "nonexistent"
        ));

        // Node without capturable ports returns NoPortsForTarget
        let no_ports = resolve_multi_targets_in_snapshot(
            &["alsa_output.pci".to_string(), "portless_app".to_string()],
            &snap,
        );
        assert!(matches!(
            no_ports,
            Err(MultiTargetResolveError::NoPortsForTarget(ref t)) if t == "portless_app"
        ));
    }

    #[test]
    fn strict_bit_exact_toggle_does_not_overwrite_status_during_multi_stream_manual_session() {
        let mut cfg = Config::default();
        let node = PipeWireNode {
            id: 10,
            serial: 100,
            node_name: "alsa_output.pci".to_string(),
            app_name: "Speakers".to_string(),
            binary_name: String::new(),
            media_name: String::new(),
            media_class: "Audio/Sink".to_string(),
            pid: None,
            state: NodeState::Running,
            native_rate: Some(48_000),
            native_channels: Some(2),
            native_format: Some("S24LE".to_string()),
            channel_positions: vec!["FL".into(), "FR".into()],
            channel_volumes: vec![1.0, 1.0],
            mute: false,
        };
        let sources = vec![
            ChannelSource {
                target: "alsa_output.pci".into(),
                node_id: 10,
                serial: 100,
                display_name: "Speakers".into(),
                media_class: "Audio/Sink".into(),
                channel_indices: vec![0, 1],
                channel_names: vec!["FL".into(), "FR".into()],
            },
            ChannelSource {
                target: "alsa_input.usb".into(),
                node_id: 20,
                serial: 200,
                display_name: "USB Mic".into(),
                media_class: "Audio/Source".into(),
                channel_indices: vec![2],
                channel_names: vec!["MONO".into()],
            },
        ];
        let spec = PcmSpec::new(48_000, 3, crate::audio::SampleFormat::S24);
        let mut session = RecordingSession::new_manual_multi(
            TrackMetadata::manual_fallback("Speakers + USB Mic", 1_700_000_000),
            false,
            false,
            spec,
            BitExactStatus::Unverified,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
            sources,
            Some(MultiStreamLayout::SeparateChannels),
        );
        let clock = PipeWireClockInfo {
            rate: Some(48_000),
            allowed_rates: vec![48_000],
            force_rate: None,
        };
        let mut bit_exact_status = None;
        let mut bit_exact_detail = None;

        let invalidated = apply_bit_exact_strict_update(
            &mut cfg,
            true,
            true,
            Some(&node),
            &clock,
            &mut bit_exact_status,
            &mut bit_exact_detail,
            Some(&mut session),
        );
        assert!(!invalidated);
        assert!(cfg.stream.bit_exact.strict);
        assert_eq!(bit_exact_status, None);
        assert_eq!(bit_exact_detail, None);
        assert_eq!(session.bit_exact, BitExactStatus::Unverified);
    }

    #[test]
    fn multi_stream_node_refresh_tracks_live_running_sources_and_clears_on_stop() {
        let make_node = |id: u32, serial: u32, name: &str, state: NodeState| PipeWireNode {
            id,
            serial,
            node_name: name.to_string(),
            app_name: name.to_string(),
            binary_name: name.to_ascii_lowercase(),
            media_name: name.to_string(),
            media_class: "Audio/Sink".to_string(),
            pid: None,
            state,
            native_rate: Some(48_000),
            native_channels: Some(2),
            native_format: Some("S24LE".to_string()),
            channel_positions: vec!["FL".into(), "FR".into()],
            channel_volumes: vec![1.0, 1.0],
            mute: false,
        };
        let sources = vec![
            ChannelSource {
                target: "alsa_output.pci".into(),
                node_id: 10,
                serial: 100,
                display_name: "Speakers".into(),
                media_class: "Audio/Sink".into(),
                channel_indices: vec![0, 1],
                channel_names: vec!["FL".into(), "FR".into()],
            },
            ChannelSource {
                target: "alsa_input.usb".into(),
                node_id: 20,
                serial: 200,
                display_name: "USB Mic".into(),
                media_class: "Audio/Source".into(),
                channel_indices: vec![2],
                channel_names: vec!["MONO".into()],
            },
        ];

        // Source 1 suspended, source 2 running -> any_running = true, representative = source 2
        let (rep, any_running) = refresh_multi_stream_node_state(
            &sources,
            &[
                make_node(10, 100, "alsa_output.pci", NodeState::Suspended),
                make_node(20, 200, "alsa_input.usb", NodeState::Running),
            ],
        );
        assert!(any_running);
        assert_eq!(rep.as_ref().map(|n| n.id), Some(20));

        // Both sources suspended -> any_running = false (so live_silence_state warns accurately)
        let (rep_susp, any_running_susp) = refresh_multi_stream_node_state(
            &sources,
            &[
                make_node(10, 100, "alsa_output.pci", NodeState::Suspended),
                make_node(20, 200, "alsa_input.usb", NodeState::Idle),
            ],
        );
        assert!(!any_running_susp);
        assert_eq!(
            rep_susp.as_ref().map(|n| n.state),
            Some(NodeState::Suspended)
        );

        // All sources gone -> (None, false)
        let (rep_gone, any_running_gone) = refresh_multi_stream_node_state(&sources, &[]);
        assert!(!any_running_gone);
        assert!(rep_gone.is_none());

        // Stopping a multi-stream session clears stale current_pw_node and multi_any_source_running
        let mut cfg = Config::default();
        cfg.stream.pipewire_target = "vlc".to_string();
        let spec = PcmSpec::new(48_000, 3, crate::audio::SampleFormat::S24);
        let multi_session = RecordingSession::new_manual_multi(
            TrackMetadata::manual_fallback("Speakers + USB Mic", 1_700_000_000),
            false,
            false,
            spec,
            BitExactStatus::Unverified,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
            sources,
            Some(MultiStreamLayout::SeparateChannels),
        );
        let mut current_pw_node = rep;
        let mut multi_running = Some(true);
        let mut bit_exact_status = Some(BitExactStatus::Verified);
        let mut bit_exact_detail = Some("stale detail".to_string());
        clear_stale_manual_pw_node(
            &cfg,
            Some(&multi_session),
            true,
            &mut current_pw_node,
            &mut multi_running,
            &mut bit_exact_status,
            &mut bit_exact_detail,
        );
        assert!(current_pw_node.is_none());
        assert_eq!(multi_running, None);
        assert_eq!(bit_exact_status, None);
        assert_eq!(bit_exact_detail, None);
    }

    #[test]
    fn virtual_sink_route_target_requires_active_virtual_sink() {
        let app_node = test_pw_node(NodeState::Running);
        // Never route when active_virtual_sink is None
        assert_eq!(virtual_sink_route_target(&app_node, None, None), None);

        let sink = PipeWireSink {
            id: 120,
            serial: 300,
            node_name: "pipewire_recorder_capture".to_string(),
            description: "Capture".to_string(),
            recorder_role: Some("capture_sink".to_string()),
            channel_volumes: vec![1.0, 1.0],
            mute: false,
        };
        assert_eq!(
            virtual_sink_route_target(&app_node, Some(&sink), None),
            Some("300".to_string())
        );
        // Already routed -> no-op
        assert_eq!(
            virtual_sink_route_target(&app_node, Some(&sink), Some((app_node.id, app_node.serial))),
            None
        );
    }

    #[test]
    fn paused_or_stopped_preserves_specific_invalidation_reasons() {
        let mut cfg = Config::default();
        cfg.completeness.allow_pause = false;
        cfg.stream.bit_exact.strict = true;

        // 1. NotBitExact preserved on both Paused and Stopped (not overwritten by PausedMidTrack/TooShort)
        let mut not_exact = make_session_with_duration(test_meta(180_000), 10_000, 0);
        not_exact.bit_exact = BitExactStatus::ClockResampled {
            source_rate: 44_100,
            graph_rate: 48_000,
        };
        assert!(matches!(
            classify_paused_or_stopped_session(&not_exact, &cfg, &PlaybackStatus::Paused),
            PausedOrStoppedAction::Invalidate(InvalidationReason::NotBitExact { .. })
        ));
        assert!(matches!(
            classify_paused_or_stopped_session(&not_exact, &cfg, &PlaybackStatus::Stopped),
            PausedOrStoppedAction::Invalidate(InvalidationReason::NotBitExact { .. })
        ));

        // 1b. Transient skip-Stopped while just_started(): Unverified restarts take cleanly,
        //     while a concrete ClockResampled mismatch still invalidates immediately.
        let mut just_started_unverified = make_session_with_duration(test_meta(180_000), 500, 0);
        just_started_unverified.bit_exact = BitExactStatus::Unverified;
        assert_eq!(
            classify_paused_or_stopped_session(
                &just_started_unverified,
                &cfg,
                &PlaybackStatus::Stopped
            ),
            PausedOrStoppedAction::RestartTake
        );
        let mut just_started_resampled = make_session_with_duration(test_meta(180_000), 500, 0);
        just_started_resampled.bit_exact = BitExactStatus::ClockResampled {
            source_rate: 44_100,
            graph_rate: 48_000,
        };
        assert!(matches!(
            classify_paused_or_stopped_session(
                &just_started_resampled,
                &cfg,
                &PlaybackStatus::Stopped
            ),
            PausedOrStoppedAction::Invalidate(InvalidationReason::NotBitExact { .. })
        ));

        // 2. MissingMetadata preserved on stop/disallowed pause, while transient skip-Stopped
        //    and allowed early pause keep waiting for late metadata
        let mut missing_meta = make_session_with_duration(test_meta(180_000), 10_000, 0);
        missing_meta.meta.title.clear();
        assert_eq!(
            classify_paused_or_stopped_session(&missing_meta, &cfg, &PlaybackStatus::Paused),
            PausedOrStoppedAction::Invalidate(InvalidationReason::MissingMetadata)
        );
        assert_eq!(
            classify_paused_or_stopped_session(&missing_meta, &cfg, &PlaybackStatus::Stopped),
            PausedOrStoppedAction::Invalidate(InvalidationReason::MissingMetadata)
        );
        let mut late_meta = make_session_with_duration(test_meta(0), 500, 0);
        late_meta.meta.length_us = 0;
        assert_eq!(
            classify_paused_or_stopped_session(&late_meta, &cfg, &PlaybackStatus::Stopped),
            PausedOrStoppedAction::RestartTake
        );
        let mut allow_pause_cfg = cfg.clone();
        allow_pause_cfg.completeness.allow_pause = true;
        assert_eq!(
            classify_paused_or_stopped_session(
                &late_meta,
                &allow_pause_cfg,
                &PlaybackStatus::Paused
            ),
            PausedOrStoppedAction::KeepPaused
        );

        // 3. Advertisement preserved
        let mut ad = make_session_with_duration(test_meta(30_000), 5_000, 0);
        ad.meta.track_id = "/com/spotify/ad/123".to_string();
        assert_eq!(
            classify_paused_or_stopped_session(&ad, &cfg, &PlaybackStatus::Paused),
            PausedOrStoppedAction::Invalidate(InvalidationReason::Advertisement)
        );

        // 4. StreamSilent preserved at full track length
        let spec = PcmSpec::new(48_000, 2, crate::audio::SampleFormat::S16);
        let mut silent = RecordingSession::new(
            test_meta(10_000),
            spec,
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg.completeness.silence_detection.effective_threshold_db(),
        );
        silent.push_bytes(&s16_bytes(48_000, 10_000, 0));
        assert!(matches!(
            classify_paused_or_stopped_session(&silent, &cfg, &PlaybackStatus::Paused),
            PausedOrStoppedAction::Invalidate(InvalidationReason::StreamSilent { .. })
        ));
    }

    #[test]
    fn layer1_triggers_for_missing_capture_and_mid_track_corked_running_stream() {
        let mut cfg = Config::default();
        cfg.completeness.silence_detection.max_mid_track_silence_ms = 4_000;
        let running = test_pw_node(NodeState::Running);
        let spec = PcmSpec::new(48_000, 2, crate::audio::SampleFormat::S16);

        // 1. Running node with active_pw == None (has_active_capture == false) invalidates on stall
        let mut no_capture = RecordingSession::new(
            test_meta(180_000),
            spec.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg.completeness.silence_detection.effective_threshold_db(),
        );
        no_capture.push_bytes(&s16_bytes(48_000, 1_000, 8_000));
        let t_4s = no_capture.last_pcm_at.unwrap() + Duration::from_millis(4_000);
        assert_eq!(
            no_capture.live_silence_state(true, true, false, true, false, t_4s),
            (true, 4_000)
        );
        assert!(check_no_audio_stream_timeout(
            &mut no_capture,
            &cfg,
            true,
            false,
            Some(&running),
            false,
            t_4s,
        ));
        assert!(matches!(
            no_capture.invalidated,
            Some(InvalidationReason::StreamSilent {
                no_audio_stream: true,
                ..
            })
        ));

        // 2. Running node with active_pw == Some, audible PCM then corked past max_mid_track_silence_ms
        let mut corked_mid = RecordingSession::new(
            test_meta(180_000),
            spec,
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg.completeness.silence_detection.effective_threshold_db(),
        );
        corked_mid.push_bytes(&s16_bytes(48_000, 1_000, 8_000));
        let last = corked_mid.last_pcm_at.unwrap();
        // Actively arriving PCM (200ms since last chunk) -> no trigger, no warning
        assert!(!check_no_audio_stream_timeout(
            &mut corked_mid,
            &cfg,
            true,
            false,
            Some(&running),
            true,
            last + Duration::from_millis(200),
        ));
        assert_eq!(
            corked_mid.live_silence_state(
                true,
                true,
                false,
                true,
                true,
                last + Duration::from_millis(200)
            ),
            (false, 0)
        );
        // Corked for 4_000ms -> triggers Layer 1
        assert!(check_no_audio_stream_timeout(
            &mut corked_mid,
            &cfg,
            true,
            false,
            Some(&running),
            true,
            last + Duration::from_millis(4_000),
        ));
        assert_eq!(
            corked_mid.invalidated,
            Some(InvalidationReason::StreamSilent {
                silent_ms: 4_000,
                no_audio_stream: true,
            })
        );
    }

    #[tokio::test]
    async fn better_take_replaces_worse_copy_but_never_a_manual_one() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config {
            output_dir: dir.path().to_string_lossy().to_string(),
            ..Default::default()
        };
        cfg.enrichment.enabled = false;
        let index = Arc::new(Mutex::new(RecordedIndex::default()));
        let index_path = dir.path().join("recorded_index.json");
        let art_cache = Arc::new(Mutex::new(CoverArtCache::default()));
        let enricher = Arc::new(EnrichmentClient::new());
        let old_meta = test_meta(1_000);
        let mut new_meta = test_meta(1_000);
        // same track from another player: other id, other track number, so another path
        new_meta.track_id = "/org/mpris/MediaPlayer2/Track/other".to_string();
        new_meta.track_number = Some(2);
        let old_path = render_track_path(&cfg, &old_meta);
        let new_path = render_track_path(&cfg, &new_meta);

        let take = async |meta: &TrackMetadata, rate: u32, status: BitExactStatus| {
            let mut save_tasks = JoinSet::new();
            let mut session = RecordingSession::new(
                meta.clone(),
                PcmSpec::new(rate, 2, crate::audio::SampleFormat::S16),
                status,
                0,
                0,
                None,
                cfg.completeness.silence_detection.effective_threshold_db(),
            );
            session.push_bytes(&s16_bytes(rate, 1_000, 8_000));
            maybe_finalize_session(
                session,
                &cfg,
                &index,
                &index_path,
                &art_cache,
                &enricher,
                &mut save_tasks,
                None,
            )
            .await;
            drain_save_tasks(&mut save_tasks, Duration::from_secs(10)).await;
        };

        take(&old_meta, 48_000, BitExactStatus::Verified).await;
        assert!(old_path.exists());

        // equal quality, worse quality and unverified takes change nothing
        take(&new_meta, 48_000, BitExactStatus::Verified).await;
        take(&new_meta, 44_100, BitExactStatus::Verified).await;
        take(&new_meta, 96_000, BitExactStatus::Unverified).await;
        assert!(old_path.exists() && !new_path.exists());

        index.lock().await.entries[0].manual = true;
        take(&new_meta, 96_000, BitExactStatus::Verified).await;
        assert!(old_path.exists() && !new_path.exists());

        index.lock().await.entries[0].manual = false;
        take(&new_meta, 96_000, BitExactStatus::Verified).await;
        assert!(!old_path.exists() && new_path.exists());
        let guard = index.lock().await;
        assert_eq!(guard.entries.len(), 1);
        assert_eq!(guard.entries[0].file_path, new_path);
    }

    #[tokio::test]
    async fn reconcile_pw_graph_revives_duplicate_only_for_eligible_upgrade() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config {
            output_dir: dir.path().to_string_lossy().to_string(),
            ..Default::default()
        };
        cfg.stream.pipewire_target = "spotify".to_string();
        cfg.stream.enforce_unity_volume = false;
        cfg.stream.bit_exact.match_clock_rate = false;

        let meta = test_meta(180_000);
        let old_path = render_track_path(&cfg, &meta);
        std::fs::create_dir_all(old_path.parent().unwrap()).unwrap();
        // Minimal valid 48 kHz / 2ch / 16-bit FLAC STREAMINFO header
        let mut flac_hdr = Vec::with_capacity(42);
        flac_hdr.extend_from_slice(b"fLaC");
        flac_hdr.extend_from_slice(&[0x80, 0x00, 0x00, 0x22]);
        let mut streaminfo = [0u8; 34];
        let packed: u64 = (48_000u64 << 44) | ((2u64 - 1) << 41) | ((16u64 - 1) << 36);
        streaminfo[10..18].copy_from_slice(&packed.to_be_bytes());
        flac_hdr.extend_from_slice(&streaminfo);
        std::fs::write(&old_path, &flac_hdr).unwrap();

        let index = Arc::new(Mutex::new(RecordedIndex::default()));
        index
            .lock()
            .await
            .record_entry(&meta, old_path.clone(), 180_000, None);

        let node = PipeWireNode {
            id: 42,
            serial: 100,
            node_name: "spotify".to_string(),
            app_name: "Spotify".to_string(),
            binary_name: "spotify".to_string(),
            media_name: "Audio".to_string(),
            media_class: "Stream/Output/Audio".to_string(),
            pid: Some(1234),
            state: NodeState::Running,
            native_rate: Some(96_000),
            native_channels: Some(2),
            native_format: Some("S24LE".to_string()),
            channel_positions: vec!["FL".to_string(), "FR".to_string()],
            channel_volumes: vec![1.0, 1.0],
            mute: false,
        };
        let pw_snap = PwGraphSnapshot {
            nodes: vec![node],
            sinks: Vec::new(),
            sink_owner_pids: std::collections::HashMap::new(),
            loopbacks: Vec::new(),
            ports: Vec::new(),
            links: Vec::new(),
            clock: PipeWireClockInfo {
                rate: Some(96_000),
                allowed_rates: vec![48_000, 96_000],
                force_rate: None,
            },
        };

        let run_case = |start_offset_ms: u64, paused: bool| {
            let cfg = cfg.clone();
            let meta = meta.clone();
            let old_path = old_path.clone();
            let index = Arc::clone(&index);
            let pw_snap = pw_snap.clone();
            async move {
                let mut active_session = Some(RecordingSession::new(
                    meta,
                    PcmSpec::new(48_000, 2, crate::audio::SampleFormat::S16),
                    BitExactStatus::Verified,
                    start_offset_ms,
                    (start_offset_ms * 1000) as i64,
                    Some(InvalidationReason::Duplicate(old_path)),
                    cfg.completeness.silence_detection.effective_threshold_db(),
                ));
                let mut active_pw = None;
                let mut current_pw_node = None;
                let mut multi_any_source_running = None;
                let mut current_clock = PipeWireClockInfo::default();
                let mut bit_exact_status = None;
                let mut bit_exact_detail = None;
                let mut forced_clock_rate = None;
                let mut routed_stream = None;

                reconcile_pw_graph(
                    &cfg,
                    None,
                    None,
                    true,
                    paused,
                    &index,
                    None,
                    &pw_snap,
                    false,
                    false,
                    &mut active_session,
                    &mut active_pw,
                    &mut current_pw_node,
                    &mut multi_any_source_running,
                    &mut current_clock,
                    &mut bit_exact_status,
                    &mut bit_exact_detail,
                    &mut forced_clock_rate,
                    &None,
                    &mut routed_stream,
                )
                .await;
                active_session.unwrap()
            }
        };

        // Paused playback must not revive the skipped duplicate
        let paused_sess = run_case(0, true).await;
        assert!(matches!(
            paused_sess.invalidated,
            Some(InvalidationReason::Duplicate(_))
        ));
        assert!(paused_sess.skip_buffering);

        // Late start past max_start_offset_ms must not revive
        let late_sess = run_case(cfg.completeness.max_start_offset_ms + 500, false).await;
        assert!(matches!(
            late_sess.invalidated,
            Some(InvalidationReason::Duplicate(_))
        ));
        assert!(late_sess.skip_buffering);

        // Manual existing copy must not revive even when native format is higher quality
        index.lock().await.entries[0].manual = true;
        let manual_sess = run_case(0, false).await;
        assert!(matches!(
            manual_sess.invalidated,
            Some(InvalidationReason::Duplicate(_))
        ));
        assert!(manual_sess.skip_buffering);

        // Auto lower-quality copy revives and updates spec when PipeWire switches to 96k/24-bit
        index.lock().await.entries[0].manual = false;
        let revived = run_case(0, false).await;
        assert_eq!(revived.invalidated, None);
        assert!(!revived.skip_buffering);
        assert_eq!(revived.pcm.spec.sample_rate, 96_000);
        assert_eq!(revived.pcm.spec.format, crate::audio::SampleFormat::S24);
    }

    #[tokio::test]
    async fn maybe_finalize_session_falls_back_to_wav_extension_for_over_8ch_flac() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config {
            output_dir: dir.path().to_string_lossy().to_string(),
            ..Default::default()
        };
        cfg.audio.format = OutputFormat::Flac;
        cfg.enrichment.enabled = false;
        let index = Arc::new(Mutex::new(RecordedIndex::default()));
        let index_path = dir.path().join("recorded_index.json");
        let art_cache = Arc::new(Mutex::new(CoverArtCache::default()));
        let enricher = Arc::new(EnrichmentClient::new());
        let mut save_tasks = JoinSet::new();

        let meta = test_meta(1_000);
        let spec_10ch = PcmSpec {
            sample_rate: 48_000,
            channels: 10,
            format: crate::audio::SampleFormat::S16,
            channel_positions: (0..10).map(|i| format!("AUX{i}")).collect(),
        };
        let mut session = RecordingSession::new(
            meta.clone(),
            spec_10ch.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg.completeness.silence_detection.effective_threshold_db(),
        );
        // 1 second of audible 10ch audio
        let samples = vec![4_000i16; 48_000 * 10];
        let buf = PcmBuffer::from_i16_samples(48_000, 10, &samples);
        session.push_bytes(buf.as_bytes());

        maybe_finalize_session(
            session,
            &cfg,
            &index,
            &index_path,
            &art_cache,
            &enricher,
            &mut save_tasks,
            None,
        )
        .await;
        drain_save_tasks(&mut save_tasks, Duration::from_secs(10)).await;

        let expected_wav = render_track_path_with_ext(&cfg, &meta, "wav");
        assert!(
            expected_wav.exists(),
            "10ch FLAC auto-recording should fall back to WAV at {}",
            expected_wav.display()
        );
        assert!(std::fs::metadata(&expected_wav).unwrap().len() > 0);

        // If the fallback .wav exists on disk but is unindexed, a subsequent auto-recording
        // must skip instead of silently overwriting it.
        let sentinel = b"existing-unindexed-fallback-wav";
        std::fs::write(&expected_wav, sentinel).unwrap();
        let empty_index = Arc::new(Mutex::new(RecordedIndex::default()));
        let mut second_session = RecordingSession::new(
            meta,
            spec_10ch,
            BitExactStatus::Verified,
            0,
            0,
            None,
            cfg.completeness.silence_detection.effective_threshold_db(),
        );
        second_session.push_bytes(buf.as_bytes());
        maybe_finalize_session(
            second_session,
            &cfg,
            &empty_index,
            &index_path,
            &art_cache,
            &enricher,
            &mut save_tasks,
            None,
        )
        .await;
        assert!(save_tasks.is_empty());
        assert_eq!(std::fs::read(&expected_wav).unwrap(), sentinel);
    }

    #[test]
    fn spool_dir_validation_and_sweep_stay_narrow() {
        let dir = tempfile::tempdir().unwrap();
        assert!(validate_spool_dir("relative/spool").is_err());
        let nested = dir.path().join("a/b");
        assert!(validate_spool_dir(nested.to_str().unwrap()).is_ok());
        assert_eq!(std::fs::read_dir(&nested).unwrap().count(), 0);
        let file = dir.path().join("file");
        std::fs::write(&file, b"").unwrap();
        assert!(validate_spool_dir(file.to_str().unwrap()).is_err());

        let spool = dir.path().join(".tmp-spool-1-2.pcm");
        let other = dir.path().join(".tmp-other");
        let deep = nested.join(".tmp-spool-3-4.pcm");
        for p in [&spool, &other, &deep] {
            std::fs::write(p, b"x").unwrap();
        }
        sweep_stale_spool_files(dir.path(), Duration::ZERO);
        assert!(!spool.exists());
        assert!(other.exists() && deep.exists());
    }

    #[test]
    fn spooled_auto_session_is_not_capped_by_ram_limit() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let spec = PcmSpec::new(48_000, 2, crate::audio::SampleFormat::S16);
        let chunk = vec![1u8; 4096];

        let mut spooled = RecordingSession::new(
            test_meta(60_000),
            spec.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
        );
        spooled.pcm = PcmBuffer::new_spooled(spec.clone(), dir.path()).unwrap();
        spooled.push_bytes(&chunk);
        assert!(!spooled.exceeds_buffer_limit_with_ram_cap(&cfg, 1024));
        assert!(spooled.invalidated.is_none());

        let mut ram = RecordingSession::new(
            test_meta(60_000),
            spec.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
        );
        ram.pcm = PcmBuffer::new(spec);
        ram.push_bytes(&chunk);
        assert!(ram.exceeds_buffer_limit_with_ram_cap(&cfg, 1024));
        assert!(ram.invalidated.is_some());
    }

    #[test]
    fn high_spill_threshold_still_spills_before_ram_cap() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        for (spec, mib) in [
            (
                PcmSpec::new(48_000, 2, crate::audio::SampleFormat::S16),
                512,
            ),
            (
                PcmSpec::new(48_000, 2, crate::audio::SampleFormat::S24),
                1024,
            ),
        ] {
            let max_ram = 1024;
            let threshold = auto_spill_threshold_bytes(mib, &spec, max_ram);
            let mut session = RecordingSession::new(
                test_meta(60_000),
                spec.clone(),
                BitExactStatus::Verified,
                0,
                0,
                None,
                crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
            );
            session.pcm = PcmBuffer::with_spill(spec.clone(), threshold, dir.path().to_path_buf());
            let frame = vec![1u8; spec.bytes_per_frame()];
            for _ in 0..(max_ram / frame.len() + 10) {
                assert!(!session.exceeds_buffer_limit_with_ram_cap(&cfg, max_ram));
                session.push_bytes(&frame);
            }
            assert!(session.pcm.is_spooled());
            assert!(session.invalidated.is_none());
            assert!(session.pcm.len_bytes() > max_ram);
        }
    }

    #[test]
    fn spool_write_failure_invalidates_auto_take_even_near_track_end() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let spec = PcmSpec::new(1000, 2, crate::audio::SampleFormat::S16);
        let mut session = RecordingSession::new(
            test_meta(60_000),
            spec.clone(),
            BitExactStatus::Verified,
            0,
            0,
            None,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
        );
        session.pcm = PcmBuffer::new_spooled(spec, dir.path()).unwrap();
        // 59 s of 60 s track: within the 3 s duration tolerance, so it would pass without the write check.
        let audible = s16_bytes(1000, 59_000, 8000);
        session.push_bytes(&audible);
        assert!(validate_completeness(&session, &cfg).is_ok());

        session.pcm.mark_write_failed();
        assert_eq!(
            validate_completeness(&session, &cfg),
            Err(InvalidationReason::SpoolWriteFailed)
        );
        assert_eq!(
            classify_paused_or_stopped_session(&session, &cfg, &PlaybackStatus::Stopped),
            PausedOrStoppedAction::Invalidate(InvalidationReason::SpoolWriteFailed)
        );

        session.push_bytes(&audible[..4]);
        assert_eq!(
            session.invalidated,
            Some(InvalidationReason::SpoolWriteFailed)
        );
        assert!(session.pcm.is_empty());
    }

    #[test]
    fn set_spool_persists_only_accepted_fields_and_skips_writes_on_rejection() {
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("config.yaml");
        let saved_dir = dir.path().join("saved-spool");
        let cli_dir = dir.path().join("cli-override");
        let new_dir = dir.path().join("new-spool");

        let mut disk_cfg = Config::default();
        disk_cfg.audio.spool_dir = Some(saved_dir.to_string_lossy().into_owned());
        disk_cfg.audio.spool_threshold_mib = 64;
        disk_cfg.save(&cfg_path).unwrap();

        // Simulate a one-shot CLI override of spool_dir in live memory.
        let mut live_cfg = disk_cfg.clone();
        live_cfg.audio.spool_dir = Some(cli_dir.to_string_lossy().into_owned());

        // Rejected spool_dir with no threshold must not touch disk or live config.
        let before = std::fs::read(&cfg_path).unwrap();
        assert!(!apply_set_spool(
            &mut live_cfg,
            &cfg_path,
            None,
            Some(Some("relative/path".to_string())),
            None,
        ));
        assert_eq!(std::fs::read(&cfg_path).unwrap(), before);
        let on_disk = Config::load_from_path(&cfg_path).unwrap();
        assert_eq!(on_disk.audio.spool_dir, disk_cfg.audio.spool_dir);
        assert_eq!(on_disk.audio.spool_threshold_mib, 64);

        // Updating only threshold_mib must not leak the live CLI spool_dir override onto disk.
        assert!(apply_set_spool(
            &mut live_cfg,
            &cfg_path,
            None,
            None,
            Some(128)
        ));
        let on_disk = Config::load_from_path(&cfg_path).unwrap();
        assert_eq!(on_disk.audio.spool_dir, disk_cfg.audio.spool_dir);
        assert_eq!(on_disk.audio.spool_threshold_mib, 128);
        assert_eq!(live_cfg.audio.spool_threshold_mib, 128);

        // Accepted spool_dir updates both live config and disk without clobbering threshold_mib.
        assert!(apply_set_spool(
            &mut live_cfg,
            &cfg_path,
            None,
            Some(Some(new_dir.to_string_lossy().into_owned())),
            None,
        ));
        let on_disk = Config::load_from_path(&cfg_path).unwrap();
        assert_eq!(
            on_disk.audio.spool_dir.as_deref(),
            Some(new_dir.to_string_lossy().as_ref())
        );
        assert_eq!(on_disk.audio.spool_threshold_mib, 128);

        // Explicit null resets spool_dir to None on disk.
        assert!(apply_set_spool(
            &mut live_cfg,
            &cfg_path,
            None,
            Some(None),
            None,
        ));
        let on_disk = Config::load_from_path(&cfg_path).unwrap();
        assert_eq!(on_disk.audio.spool_dir, None);
        assert_eq!(live_cfg.audio.spool_dir, None);
    }

    #[test]
    fn select_pcm_bytes_for_encoding_falls_back_when_trim_empties_buffer() {
        let mut cfg = Config::default();
        cfg.audio.trim_silence = true;
        cfg.audio.max_trim_ms = 5_000;
        let pcm = PcmBuffer::from_i16_samples(48_000, 2, &vec![0i16; 48_000 * 2]);
        assert!(
            pcm.trim_silence_frames(cfg.audio.silence_threshold_db, cfg.audio.max_trim_ms)
                .is_empty()
        );
        let selected = select_pcm_bytes_for_encoding(&pcm, &cfg);
        assert_eq!(selected.len(), pcm.len_bytes() as u64);
        assert!(!selected.is_empty());
    }

    #[test]
    fn live_level_meter_handles_clamp_capture_swap_and_stale_ticks() {
        let t0 = Instant::now();
        let ms = Duration::from_millis;
        let spec = PcmSpec::new(48_000, 2, crate::audio::SampleFormat::S16);
        let clip_pcm = PcmBuffer::from_i16_samples(48_000, 2, &[i16::MAX, 0]);
        let quiet_pcm = PcmBuffer::from_i16_samples(48_000, 2, &[1_638, 0]); // ~-26 dBFS
        let sources = [ChannelSource {
            target: "mic".to_string(),
            node_id: 1,
            serial: 1,
            display_name: "USB Mic".to_string(),
            media_class: "Audio/Source".to_string(),
            channel_indices: vec![0, 1],
            channel_names: vec!["FL".to_string(), "FR".to_string()],
        }];

        let mut live = LiveLevelMeter::new(t0);
        // Disabled by default.
        assert!(
            live.on_chunk(1, clip_pcm.as_bytes(), &spec, &[], -80.0, t0 + ms(100))
                .is_none()
        );

        // interval_ms below 50 clamps to 50 ms; stale tick ignores < 500 ms and non-empty rx.
        live.configure(1, true, Some(10), t0);
        assert!(
            live.on_chunk(1, clip_pcm.as_bytes(), &spec, &sources, -80.0, t0 + ms(40))
                .is_none()
        );
        let ev = live
            .on_chunk(1, clip_pcm.as_bytes(), &spec, &sources, -80.0, t0 + ms(50))
            .expect("should emit at clamped 50 ms interval");
        assert!(matches!(ev, IpcEvent::AudioLevels { level, .. } if level.clipping));

        // 120 ms after window start (> 2 * 50 ms) must not floor due to 500 ms stale floor.
        assert!(live.on_tick(true, t0 + ms(170)).is_none());
        // Queued PCM in rx must not floor even past 500 ms.
        assert!(live.on_tick(false, t0 + ms(1_000)).is_none());
        // Empty rx past 500 ms floors once, keeping source names.
        assert_eq!(
            live.on_tick(true, t0 + ms(600)),
            Some(IpcEvent::idle_audio_levels(2, &["USB Mic".to_string()]))
        );
        assert!(live.on_tick(true, t0 + ms(1_600)).is_none());

        // Same-channel capture replacement floors the old stream and drops its clip/hold latches.
        let t1 = t0 + ms(2_000);
        assert!(
            live.on_chunk(1, clip_pcm.as_bytes(), &spec, &[], -80.0, t1)
                .is_some()
        );
        // Un-emitted loud chunk still buffered on capture 1 before switch.
        assert!(
            live.on_chunk(1, clip_pcm.as_bytes(), &spec, &[], -80.0, t1 + ms(10))
                .is_none()
        );
        assert_eq!(
            live.on_capture(Some(2), t1 + ms(20)),
            Some(IpcEvent::idle_audio_levels(2, &[]))
        );
        let ev = live
            .on_chunk(2, quiet_pcm.as_bytes(), &spec, &[], -80.0, t1 + ms(80))
            .expect("capture 2 should emit cleanly");
        match ev {
            IpcEvent::AudioLevels { level, .. } => {
                assert!(!level.clipping, "clipping leaked across captures");
                assert!(
                    level.peak_dbfs < -20.0 && level.peak_hold_dbfs < -20.0,
                    "old samples or peak hold leaked: {level:?}"
                );
            }
            other => panic!("expected AudioLevels, got {other:?}"),
        }

        // Capture stop floors once and does not repeat.
        assert_eq!(
            live.on_capture(None, t1 + ms(100)),
            Some(IpcEvent::idle_audio_levels(2, &[]))
        );
        assert!(live.on_capture(None, t1 + ms(200)).is_none());
    }

    #[test]
    fn auto_follow_allowlist_and_denylist_filtering() {
        let mut cfg = AutoFollowConfig::default();
        // Default denylist excludes playerctld and kdeconnect; empty allowlist allows others
        assert!(!is_player_allowed_by_auto_follow(
            "org.mpris.MediaPlayer2.playerctld",
            &cfg
        ));
        assert!(!is_player_allowed_by_auto_follow(
            "org.mpris.MediaPlayer2.kdeconnect.mpris_abc",
            &cfg
        ));
        assert!(is_player_allowed_by_auto_follow(
            "org.mpris.MediaPlayer2.firefox.instance_1_23",
            &cfg
        ));
        assert!(is_player_allowed_by_auto_follow(
            "org.mpris.MediaPlayer2.vlc",
            &cfg
        ));
        assert!(!is_player_allowed_by_auto_follow(
            "org.freedesktop.DBus",
            &cfg
        ));

        // Non-empty allowlist matches base name, full short name, bus prefix, and reverse-DNS tail
        cfg.allowlist = vec![
            "firefox".to_string(),
            "chromium.instance_42".to_string(),
            "org.mpris.MediaPlayer2.vlc".to_string(),
            "amberol".to_string(),
        ];
        assert!(is_player_allowed_by_auto_follow(
            "org.mpris.MediaPlayer2.firefox.instance_1_23",
            &cfg
        ));
        assert!(is_player_allowed_by_auto_follow(
            "org.mpris.MediaPlayer2.chromium.instance_42",
            &cfg
        ));
        assert!(!is_player_allowed_by_auto_follow(
            "org.mpris.MediaPlayer2.chromium.instance_99",
            &cfg
        ));
        assert!(is_player_allowed_by_auto_follow(
            "org.mpris.MediaPlayer2.vlc.instance_1",
            &cfg
        ));
        assert!(is_player_allowed_by_auto_follow(
            "org.mpris.MediaPlayer2.io.bassi.Amberol",
            &cfg
        ));
        assert!(!is_player_allowed_by_auto_follow(
            "org.mpris.MediaPlayer2.mpv",
            &cfg
        ));

        // Custom denylist overrides allowlist
        cfg.denylist.push("firefox".to_string());
        assert!(!is_player_allowed_by_auto_follow(
            "org.mpris.MediaPlayer2.firefox.instance_1_23",
            &cfg
        ));
    }

    #[test]
    fn auto_follow_policy_non_disruptive_handoff_manual_priority_and_allowlist_drop() {
        let mk = |bus: &str, status: PlaybackStatus| AutoFollowCandidate {
            bus_name: bus.to_string(),
            status,
        };
        let firefox = "org.mpris.MediaPlayer2.firefox.instance_1_23";
        let vlc = "org.mpris.MediaPlayer2.vlc";
        let kdeconnect = "org.mpris.MediaPlayer2.kdeconnect.mpris_1";
        let cfg = AutoFollowConfig {
            enabled: true,
            ..Default::default()
        };

        // 1. Picks allowed Playing player while ignoring denylisted Playing player
        let picked = select_auto_follow_player(
            &[
                mk(kdeconnect, PlaybackStatus::Playing),
                mk(firefox, PlaybackStatus::Paused),
                mk(vlc, PlaybackStatus::Playing),
            ],
            &cfg,
            AutoFollowState::default(),
        );
        assert_eq!(picked.as_deref(), Some(vlc));

        // 2. Non-disruptive protection: active Playing player is NOT interrupted when another starts Playing
        let kept = select_auto_follow_player(
            &[
                mk(firefox, PlaybackStatus::Playing),
                mk(vlc, PlaybackStatus::Playing),
            ],
            &cfg,
            AutoFollowState {
                current_bus: Some(firefox),
                manual_recording: false,
                preferred_bus: Some(vlc),
            },
        );
        assert_eq!(kept.as_deref(), Some(firefox));

        // 3. Automatic handoff when Player A pauses, stops, or exits while Player B is Playing
        for inactive_status in [PlaybackStatus::Paused, PlaybackStatus::Stopped] {
            let handed_off = select_auto_follow_player(
                &[
                    mk(firefox, inactive_status),
                    mk(vlc, PlaybackStatus::Playing),
                ],
                &cfg,
                AutoFollowState {
                    current_bus: Some(firefox),
                    manual_recording: false,
                    preferred_bus: None,
                },
            );
            assert_eq!(handed_off.as_deref(), Some(vlc));
        }

        // Player A exits completely while Player B is Playing -> hands off to Player B
        let after_exit = select_auto_follow_player(
            &[mk(vlc, PlaybackStatus::Playing)],
            &cfg,
            AutoFollowState {
                current_bus: Some(firefox),
                manual_recording: false,
                preferred_bus: None,
            },
        );
        assert_eq!(after_exit.as_deref(), Some(vlc));

        // 4. When nothing is Playing: keep current if still present & allowed, else None
        let kept_paused = select_auto_follow_player(
            &[
                mk(firefox, PlaybackStatus::Paused),
                mk(vlc, PlaybackStatus::Stopped),
            ],
            &cfg,
            AutoFollowState {
                current_bus: Some(firefox),
                manual_recording: false,
                preferred_bus: None,
            },
        );
        assert_eq!(kept_paused.as_deref(), Some(firefox));

        let gone_idle = select_auto_follow_player(
            &[mk(vlc, PlaybackStatus::Paused)],
            &cfg,
            AutoFollowState {
                current_bus: Some(firefox),
                manual_recording: false,
                preferred_bus: None,
            },
        );
        assert_eq!(gone_idle, None);

        // 5. Manual recording blocks auto-follow switching even when current is paused/gone and B is Playing
        let manual_frozen = select_auto_follow_player(
            &[mk(vlc, PlaybackStatus::Playing)],
            &cfg,
            AutoFollowState {
                current_bus: Some(firefox),
                manual_recording: true,
                preferred_bus: Some(vlc),
            },
        );
        assert_eq!(manual_frozen.as_deref(), Some(firefox));

        // 6. Allowlist update drops a disallowed active player (hands off to allowed Playing or None)
        let restricted = AutoFollowConfig {
            enabled: true,
            allowlist: vec!["vlc".to_string()],
            denylist: cfg.denylist.clone(),
        };
        let dropped_to_allowed = select_auto_follow_player(
            &[
                mk(firefox, PlaybackStatus::Playing),
                mk(vlc, PlaybackStatus::Playing),
            ],
            &restricted,
            AutoFollowState {
                current_bus: Some(firefox),
                manual_recording: false,
                preferred_bus: None,
            },
        );
        assert_eq!(dropped_to_allowed.as_deref(), Some(vlc));

        let dropped_to_none = select_auto_follow_player(
            &[
                mk(firefox, PlaybackStatus::Playing),
                mk(vlc, PlaybackStatus::Paused),
            ],
            &restricted,
            AutoFollowState {
                current_bus: Some(firefox),
                manual_recording: false,
                preferred_bus: None,
            },
        );
        assert_eq!(dropped_to_none, None);

        // 7. When multiple allowed players are Playing and current is idle, preferred_bus wins
        let preferred = select_auto_follow_player(
            &[
                mk(firefox, PlaybackStatus::Playing),
                mk(vlc, PlaybackStatus::Playing),
            ],
            &cfg,
            AutoFollowState {
                current_bus: None,
                manual_recording: false,
                preferred_bus: Some(vlc),
            },
        );
        assert_eq!(preferred.as_deref(), Some(vlc));
    }

    #[test]
    fn manual_targets_fall_back_to_auto_followed_node_serial_when_pure_auto_follow() {
        let mut cfg = Config::default();
        let node = test_pw_node(NodeState::Running);

        // With auto_follow disabled and no configured targets, falls back to empty
        assert!(resolve_effective_manual_targets_with_node(&[], &cfg, Some(&node)).is_empty());

        // With auto_follow enabled and no explicit/default/static targets, falls back to active node serial
        cfg.stream.auto_follow.enabled = true;
        assert_eq!(
            resolve_effective_manual_targets_with_node(&[], &cfg, Some(&node)),
            vec![node.serial.to_string()]
        );
        assert!(resolve_effective_manual_targets_with_node(&[], &cfg, None).is_empty());

        // Configured static or manual default targets still take precedence over auto-followed node
        cfg.stream.pipewire_target = "vlc".to_string();
        assert_eq!(
            resolve_effective_manual_targets_with_node(&[], &cfg, Some(&node)),
            vec!["vlc"]
        );
    }

    #[test]
    fn live_level_meter_tracks_multiple_clients_min_interval_and_disconnect_cleanup() {
        let t0 = Instant::now();
        let ms = Duration::from_millis;
        let spec = PcmSpec::new(48_000, 2, crate::audio::SampleFormat::S16);
        let pcm = PcmBuffer::from_i16_samples(48_000, 2, &[16_384, 16_384]);

        let mut live = LiveLevelMeter::new(t0);
        // Client 1 opts in at 200 ms; Client 2 opts in at 60 ms -> effective cadence is 60 ms.
        live.configure(1, true, Some(200), t0);
        assert_eq!(live.interval, Some(ms(200)));
        live.configure(2, true, Some(60), t0);
        assert_eq!(live.interval, Some(ms(60)));
        assert!(
            live.on_chunk(1, pcm.as_bytes(), &spec, &[], -80.0, t0 + ms(60))
                .is_some()
        );

        // Client 2 disconnects -> falls back to Client 1's 200 ms cadence.
        live.remove_client(2, t0 + ms(60));
        assert_eq!(live.interval, Some(ms(200)));
        assert!(
            live.on_chunk(1, pcm.as_bytes(), &spec, &[], -80.0, t0 + ms(150))
                .is_none()
        );
        assert!(
            live.on_chunk(1, pcm.as_bytes(), &spec, &[], -80.0, t0 + ms(260))
                .is_some()
        );

        // Client 1 disconnects -> level meter disables automatically.
        live.remove_client(1, t0 + ms(260));
        assert_eq!(live.interval, None);
        assert!(
            live.on_chunk(1, pcm.as_bytes(), &spec, &[], -80.0, t0 + ms(1_000))
                .is_none()
        );
    }
}

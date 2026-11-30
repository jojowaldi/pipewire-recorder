use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex as StdMutex};
use std::time::{Duration, Instant};

use anyhow::Result;
use futures_lite::StreamExt;
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use tracing::{debug, error, info, warn};
use zbus::message::Type;
use zbus::{Connection, MatchRule, MessageStream};

use crate::config::Config;
use crate::enrichment::{EnrichmentClient, PROVIDER_LRCLIB, TrackLookupQuery, write_lrc_sidecar};
use crate::index::{
    EnrichmentRecord, RecordedIndex, now_unix, render_track_path, unique_track_path,
};
use rust_i18n::t;

use crate::ipc::{
    IpcCommand, IpcEmitter, IpcEvent, IpcMprisPlayerInfo, IpcNodeState, IpcPlaybackStatus,
    IpcPlayerState, IpcRecordedEntry, IpcTrackState, IpcVirtualSinkState, spawn_ipc_io,
};
use crate::mpris::{
    PlaybackStatus, PlayerSnapshot, TrackMetadata, find_active_player_bus, list_mpris_players,
    pause_player, query_player_snapshot, resolve_name_owner, set_mpris_volume,
};
use crate::pipewire::{
    PipeWireNode, PipeWireSink, PwLoopbackProcess, PwRecorderProcess, PwStreamEvent,
    clear_stream_route, enforce_node_unity_volume, find_sink_by_name, find_target_node,
    list_audio_output_streams, route_stream_to_sink, wait_for_virtual_sink,
};
use crate::tagger::{CoverArtCache, encode_and_tag_audio, fetch_cover_art};

/// A take with at most this much audio has just started: position resets and stops here are not user actions.
const JUST_STARTED_MS: u64 = 1500;

// shortcut: manual takes buffer PCM in RAM (~512 MiB cap, ~46 min at 48 kHz stereo); stream to a temp file if multi-hour manual sessions are needed
const MAX_MANUAL_PCM_SAMPLES: usize = 256 * 1024 * 1024;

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

    fn reserve_unique(config: &Config, meta: &TrackMetadata) -> (PathBuf, Self) {
        let mut guard = IN_FLIGHT_PATHS.lock().unwrap_or_else(|e| e.into_inner());
        let path = unique_track_path(config, meta, &guard);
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
    IncompleteStart { offset_ms: u64, max_allowed_ms: u64 },
    SeekDetected { jump_ms: i64 },
    PausedMidTrack,
    VolumeAttenuated,
    PlaybackRateChanged { rate_milli: u32 },
    TooShort { captured_ms: u64, expected_ms: u64 },
    MissingMetadata,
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

#[derive(Debug, Clone)]
pub struct RecordingSession {
    pub meta: TrackMetadata,
    pub pcm_samples: Vec<i16>,
    pub sample_rate: u32,
    pub channels: u16,
    pub started_at_offset_ms: u64,
    pub invalidated: Option<InvalidationReason>,
    pub skip_buffering: bool,
    pub last_known_position_us: i64,
    pub last_position_at: Instant,
    pub manual: bool,
    pub has_mpris_metadata: bool,
}

impl RecordingSession {
    pub fn new(
        meta: TrackMetadata,
        sample_rate: u32,
        channels: u16,
        started_at_offset_ms: u64,
        position_us: i64,
        skip_reason: Option<InvalidationReason>,
    ) -> Self {
        let skip_buffering = skip_reason.is_some();
        Self {
            meta,
            pcm_samples: Vec::new(),
            sample_rate,
            channels,
            started_at_offset_ms,
            invalidated: skip_reason,
            skip_buffering,
            last_known_position_us: position_us,
            last_position_at: Instant::now(),
            manual: false,
            has_mpris_metadata: true,
        }
    }

    pub fn new_manual(
        meta: TrackMetadata,
        has_mpris_metadata: bool,
        sample_rate: u32,
        channels: u16,
    ) -> Self {
        Self {
            meta,
            pcm_samples: Vec::new(),
            sample_rate,
            channels,
            started_at_offset_ms: 0,
            invalidated: None,
            skip_buffering: false,
            last_known_position_us: 0,
            last_position_at: Instant::now(),
            manual: true,
            has_mpris_metadata,
        }
    }

    pub fn push_samples(&mut self, samples: &[i16]) {
        if self.manual {
            let remaining = MAX_MANUAL_PCM_SAMPLES.saturating_sub(self.pcm_samples.len());
            if remaining > 0 {
                let take = samples.len().min(remaining);
                self.pcm_samples.extend_from_slice(&samples[..take]);
            }
        } else if !self.skip_buffering && self.invalidated.is_none() {
            self.pcm_samples.extend_from_slice(samples);
        }
    }

    pub fn is_at_manual_limit(&self) -> bool {
        self.manual && self.pcm_samples.len() >= MAX_MANUAL_PCM_SAMPLES
    }

    pub fn invalidate(&mut self, reason: InvalidationReason) {
        if self.manual {
            return;
        }
        if self.invalidated.is_none() {
            self.invalidated = Some(reason);
        }
        self.skip_buffering = true;
        self.pcm_samples.clear();
        self.pcm_samples.shrink_to_fit();
    }

    /// Some players emit a Seeked near 0 for the finished track right before announcing the next one.
    /// Compares captured audio, which does not grow while paused, so a seek back after a long pause still counts.
    pub fn is_track_end(&self, grace_ms: u64) -> bool {
        grace_ms > 0
            && self.meta.length_us > 0
            && self.captured_ms().saturating_add(grace_ms) >= self.meta.duration_ms()
    }

    pub fn truncate_to_track_length(&mut self) {
        let frames = self.meta.duration_ms() * self.sample_rate as u64 / 1000;
        self.pcm_samples
            .truncate((frames * self.channels.max(1) as u64) as usize);
    }

    pub fn captured_ms(&self) -> u64 {
        let ch = self.channels.max(1) as u64;
        let rate = self.sample_rate.max(1) as u64;
        let frames = (self.pcm_samples.len() as u64) / ch;
        frames.saturating_mul(1000) / rate
    }

    pub fn just_started(&self) -> bool {
        self.captured_ms() <= JUST_STARTED_MS
    }

    /// Drops what was captured so far; a stopped player that plays again starts the track from 0.
    pub fn restart_take(&mut self) {
        self.pcm_samples.clear();
        self.last_known_position_us = 0;
        self.last_position_at = Instant::now();
    }
}

pub fn validate_completeness(
    session: &RecordingSession,
    config: &Config,
) -> std::result::Result<(), InvalidationReason> {
    if let Some(ref reason) = session.invalidated {
        return Err(reason.clone());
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

    let captured_ms = session.captured_ms();
    let expected_ms = session.meta.duration_ms();

    let min_ratio_ms = ((expected_ms as f64) * config.completeness.min_completion_ratio) as u64;
    let min_tol_ms = expected_ms.saturating_sub(config.completeness.duration_tolerance_ms);
    let required_ms = min_ratio_ms.min(min_tol_ms);

    if captured_ms < required_ms {
        return Err(InvalidationReason::TooShort {
            captured_ms,
            expected_ms,
        });
    }

    Ok(())
}

pub fn trim_silence_frames(
    samples: &[i16],
    channels: u16,
    sample_rate: u32,
    threshold_db: f32,
    max_trim_ms: u64,
) -> &[i16] {
    let ch = channels.max(1) as usize;
    if samples.len() < ch {
        return samples;
    }

    let threshold_amp = (10.0_f32.powf(threshold_db / 20.0) * 32768.0)
        .round()
        .clamp(0.0, 32767.0) as u16;
    let max_frames = ((sample_rate as u64).saturating_mul(max_trim_ms) / 1000) as usize;

    let total_frames = samples.len() / ch;
    let usable_len = total_frames * ch;
    let aligned = &samples[..usable_len];

    let mut start_frame = 0usize;
    while start_frame < total_frames && start_frame < max_frames {
        let frame = &aligned[start_frame * ch..(start_frame + 1) * ch];
        if frame.iter().any(|s| s.unsigned_abs() > threshold_amp) {
            break;
        }
        start_frame += 1;
    }

    let mut end_frame = total_frames;
    let mut trimmed_end = 0usize;
    while end_frame > start_frame && trimmed_end < max_frames {
        let frame = &aligned[(end_frame - 1) * ch..end_frame * ch];
        if frame.iter().any(|s| s.unsigned_abs() > threshold_amp) {
            break;
        }
        end_frame -= 1;
        trimmed_end += 1;
    }

    &aligned[start_frame * ch..end_frame * ch]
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

pub async fn run_daemon(config: Config, config_path: PathBuf) -> Result<()> {
    run_daemon_inner(config, config_path, None, None, true).await
}

pub async fn run_daemon_ipc(
    config: Config,
    config_path: PathBuf,
    start_enabled: bool,
) -> Result<()> {
    let (emitter, cmd_rx) = spawn_ipc_io();
    run_daemon_inner(
        config,
        config_path,
        Some(emitter),
        Some(cmd_rx),
        start_enabled,
    )
    .await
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
        match RecordedIndex::load(path) {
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
    emitter.emit(IpcEvent::RecentTracks { entries, total });
}

#[allow(clippy::too_many_arguments)]
async fn emit_snapshot_if_changed(
    emitter: Option<&IpcEmitter>,
    last_emitted: &mut Option<IpcEvent>,
    config: &Config,
    recording_enabled: bool,
    capturing: bool,
    last_player: Option<&PlayerSnapshot>,
    current_pw_node: Option<&PipeWireNode>,
    active_virtual_sink: Option<&PipeWireSink>,
    routed_stream: Option<(u32, u32)>,
    active_session: Option<&RecordingSession>,
    paused_since: Option<Instant>,
    index: &Arc<Mutex<RecordedIndex>>,
) {
    let Some(emitter) = emitter else { return };
    let index_count = index.lock().await.entries.len();
    let event = IpcEvent::Snapshot {
        recording_enabled,
        manual_recording: active_session.as_ref().is_some_and(|s| s.manual),
        capturing,
        output_dir: config.resolved_output_dir().to_string_lossy().to_string(),
        output_format: config.audio.format,
        bitrate_kbps: config.audio.bitrate_kbps,
        mpris_player: config.stream.mpris_player.clone(),
        pipewire_target: config.stream.pipewire_target.clone(),
        enforce_unity_volume: config.stream.enforce_unity_volume,
        track_end_grace_ms: config.completeness.track_end_grace_ms,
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
        track: active_session
            .map(|s| IpcTrackState::from_session(s, recording_enabled, paused_since.is_some())),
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
    mut cmd_rx: Option<tokio::sync::mpsc::UnboundedReceiver<IpcCommand>>,
    mut recording_enabled: bool,
) -> Result<()> {
    let conn = Connection::session().await?;
    let index_path = config.resolved_index_path();
    let initial_index = RecordedIndex::load(&index_path)?;
    let index = Arc::new(Mutex::new(initial_index));
    let art_cache = Arc::new(Mutex::new(CoverArtCache::default()));
    let enrichment_client = Arc::new(EnrichmentClient::new());

    info!(
        config = %config_path.display(),
        output_dir = %config.resolved_output_dir().display(),
        mpris_player = %config.stream.mpris_player,
        pipewire_target = %config.stream.pipewire_target,
        trim_silence = config.audio.trim_silence,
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

    let mut active_bus: Option<String> =
        find_active_player_bus(&conn, &config.stream.mpris_player).await?;
    let mut active_owner: Option<String> = match active_bus.as_deref() {
        Some(bus) => resolve_name_owner(&conn, bus).await.ok(),
        None => None,
    };
    let mut last_player: Option<PlayerSnapshot> = None;
    let mut active_session: Option<RecordingSession> = None;
    let mut active_pw: Option<(
        PwRecorderProcess,
        tokio::sync::mpsc::Receiver<PwStreamEvent>,
    )> = None;
    let mut current_pw_node: Option<PipeWireNode> = None;
    let mut active_loopback: Option<PwLoopbackProcess> = None;
    let mut active_virtual_sink: Option<PipeWireSink> = None;
    let mut routed_stream: Option<(u32, u32)> = None;
    let mut paused_since: Option<Instant> = None;
    let mut last_emitted: Option<IpcEvent> = None;
    let mut save_tasks: JoinSet<()> = JoinSet::new();

    if config.stream.virtual_sink.enabled {
        ensure_virtual_sink_running(
            &conn,
            active_bus.as_deref(),
            &config,
            &mut active_loopback,
            &mut active_virtual_sink,
            &mut routed_stream,
        )
        .await;

        if config.stream.virtual_sink.auto_route
            && let Ok(Some(node)) = find_target_node(&config.stream.pipewire_target).await
        {
            if node.is_app_stream() {
                maybe_route_target_stream(&config, &node, &active_virtual_sink, &mut routed_stream)
                    .await;
            }
            current_pw_node = Some(node);
        }
    }

    if let Some(ref bus) = active_bus {
        info!(bus_name = %bus, "Found target MPRIS player");
        if let Ok(snap) = query_player_snapshot(&conn, bus).await {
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
                current_pw_node.as_ref(),
                snap,
                &mut active_session,
                &mut paused_since,
            )
            .await;
        }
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
        last_player.as_ref(),
        current_pw_node.as_ref(),
        active_virtual_sink.as_ref(),
        routed_stream,
        active_session.as_ref(),
        paused_since,
        &index,
    )
    .await;

    let shutdown = async {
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
    };
    tokio::pin!(shutdown);

    let mut tick = tokio::time::interval(Duration::from_secs(1));

    loop {
        tokio::select! {
            _ = &mut shutdown => {
                info!("Received shutdown signal; stopping recorder");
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
                drain_save_tasks(&mut save_tasks, Duration::from_secs(30)).await;
                break;
            }

            Some(ipc_cmd) = async {
                match cmd_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                match ipc_cmd {
                    IpcCommand::Shutdown => {
                        info!("Received IPC shutdown command; stopping recorder");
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
                            debug!(node_id, error = %err, "Failed clearing target.object route on IPC shutdown");
                        }
                        if let Some(lb) = active_loopback.take() {
                            lb.stop().await;
                        }
                        drain_save_tasks(&mut save_tasks, Duration::from_secs(30)).await;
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
                                if let Some(ref mut session) = active_session {
                                    session.skip_buffering = true;
                                    session.pcm_samples.clear();
                                    session.pcm_samples.shrink_to_fit();
                                }
                            } else {
                                // Re-evaluate current player state cleanly (mid-track will skip until next track)
                                active_session = None;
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
                                        current_pw_node.as_ref(),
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
                        persist_setting(&config_path, "virtual_sink", emitter.as_ref(), |c| {
                            c.stream.virtual_sink.enabled = enabled;
                        });
                        info!(enabled, "Updated virtual sink setting via IPC");
                        if enabled {
                            ensure_virtual_sink_running(
                                &conn,
                                active_bus.as_deref(),
                                &config,
                                &mut active_loopback,
                                &mut active_virtual_sink,
                                &mut routed_stream,
                            )
                            .await;
                            if config.stream.virtual_sink.auto_route
                                && let Ok(Some(node)) = find_target_node(&config.stream.pipewire_target).await
                            {
                                if node.is_app_stream() {
                                    maybe_route_target_stream(
                                        &config,
                                        &node,
                                        &active_virtual_sink,
                                        &mut routed_stream,
                                    )
                                    .await;
                                }
                                current_pw_node = Some(node);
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
                            emitter.as_ref(),
                            |c| c.stream.enforce_unity_volume = enabled,
                        );
                        info!(enabled, "Updated enforce_unity_volume setting via IPC");
                    }
                    IpcCommand::SetEnrichment { enabled } => {
                        config.enrichment.enabled = enabled;
                        report_persist_result(
                            Config::persist_enrichment_enabled(&config_path, Some(enabled)),
                            "enrichment",
                            emitter.as_ref(),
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
                            emitter.as_ref(),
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
                            if let Some(ref em) = emitter {
                                em.emit_error(t!(
                                    "error.format_unavailable",
                                    format = format.as_str(),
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
                                emitter.as_ref(),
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
                        info!(%mpris_player, %pipewire_target, "Switching recording target via IPC");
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
                        pause_if_routed(&conn, active_bus.as_deref(), routed_stream.is_some()).await;
                        if let Some((node_id, _)) = routed_stream.take() {
                            let _ = clear_stream_route(node_id).await;
                        }
                        config.stream.mpris_player = mpris_player;
                        config.stream.pipewire_target = pipewire_target;
                        persist_setting(&config_path, "target", emitter.as_ref(), |c| {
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
                        last_player = None;
                        current_pw_node = None;
                        paused_since = None;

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
                                current_pw_node.as_ref(),
                                snap,
                                &mut active_session,
                                &mut paused_since,
                            )
                            .await;
                        }
                        if config.stream.virtual_sink.enabled
                            && config.stream.virtual_sink.auto_route
                            && let Ok(Some(node)) = find_target_node(&config.stream.pipewire_target).await
                        {
                            if node.is_app_stream() {
                                maybe_route_target_stream(
                                    &config,
                                    &node,
                                    &active_virtual_sink,
                                    &mut routed_stream,
                                )
                                .await;
                            }
                            current_pw_node = Some(node);
                        }
                    }
                    IpcCommand::SetTrackEndGrace { track_end_grace_ms } => {
                        config.completeness.track_end_grace_ms = track_end_grace_ms;
                        persist_setting(
                            &config_path,
                            "track_end_grace_ms",
                            emitter.as_ref(),
                            |c| c.completeness.track_end_grace_ms = track_end_grace_ms,
                        );
                        info!(track_end_grace_ms, "Updated track_end_grace_ms via IPC");
                    }
                    IpcCommand::SetOutputDir { output_dir } => {
                        let trimmed = output_dir.trim();
                        if trimmed.is_empty() {
                            warn!("Rejected empty output_dir via IPC");
                            if let Some(ref em) = emitter {
                                em.emit_error(t!("error.invalid_output_dir"));
                            }
                        } else {
                            config.output_dir = trimmed.to_string();
                            persist_setting(&config_path, "output_dir", emitter.as_ref(), |c| {
                                c.output_dir = config.output_dir.clone();
                            });
                            info!(
                                output_dir = %config.resolved_output_dir().display(),
                                "Updated output_dir via IPC"
                            );
                        }
                    }
                    IpcCommand::SetLanguage { language } => {
                        config.language = crate::config::normalize_language(language.as_deref())
                            .map(str::to_owned);
                        let resolved = crate::config::pick_language(config.language.as_deref());
                        rust_i18n::set_locale(&resolved);
                        persist_setting(&config_path, "language", emitter.as_ref(), |c| {
                            c.language = config.language.clone();
                        });
                        info!(
                            configured = ?config.language,
                            effective = %resolved,
                            "Updated language via IPC"
                        );
                    }
                    IpcCommand::GetRecent { limit } => {
                        if let Some(ref em) = emitter {
                            emit_recent_tracks(em, &index, limit.clamp(1, 200)).await;
                        }
                    }
                    IpcCommand::ListStreams => {
                        if let Some(ref em) = emitter {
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
                            let pipewire_nodes = list_audio_output_streams()
                                .await
                                .unwrap_or_default()
                                .iter()
                                .map(IpcNodeState::from)
                                .collect();
                            em.emit(IpcEvent::Streams {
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
                                && let Some(ref em) = emitter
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
                    IpcCommand::StartManualRecording => {
                        start_manual_recording(
                            &conn,
                            &config,
                            &index,
                            &index_path,
                            &art_cache,
                            &enrichment_client,
                            &mut save_tasks,
                            emitter.as_ref(),
                            active_bus.as_deref(),
                            &mut last_player,
                            &mut active_session,
                            &mut active_pw,
                            &mut current_pw_node,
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
                            emitter.as_ref(),
                            &mut active_session,
                            &mut active_pw,
                        )
                        .await;
                    }
                    IpcCommand::CancelManualRecording => {
                        cancel_manual_recording(&mut active_session, &mut active_pw).await;
                    }
                    IpcCommand::ToggleManualRecording => {
                        if active_session.as_ref().is_some_and(|s| s.manual) {
                            stop_manual_recording(
                                &config,
                                &index,
                                &index_path,
                                &art_cache,
                                &enrichment_client,
                                &mut save_tasks,
                                emitter.as_ref(),
                                &mut active_session,
                                &mut active_pw,
                            )
                            .await;
                        } else {
                            start_manual_recording(
                                &conn,
                                &config,
                                &index,
                                &index_path,
                                &art_cache,
                                &enrichment_client,
                                &mut save_tasks,
                                emitter.as_ref(),
                                active_bus.as_deref(),
                                &mut last_player,
                                &mut active_session,
                                &mut active_pw,
                                &mut current_pw_node,
                            )
                            .await;
                        }
                    }
                }

                emit_snapshot_if_changed(
                    emitter.as_ref(),
                    &mut last_emitted,
                    &config,
                    recording_enabled,
                    active_pw.is_some(),
                    last_player.as_ref(),
                    current_pw_node.as_ref(),
                    active_virtual_sink.as_ref(),
                    routed_stream,
                    active_session.as_ref(),
                    paused_since,
                    &index,
                )
                .await;
            }

            Some(pw_event) = async {
                match active_pw.as_mut() {
                    Some((_, rx)) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                match pw_event {
                    PwStreamEvent::Samples(samples) => {
                        let hit_manual_limit = if let Some(ref mut session) = active_session
                            && (session.manual || recording_enabled)
                        {
                            session.push_samples(&samples);
                            session.is_at_manual_limit()
                        } else {
                            false
                        };
                        if hit_manual_limit {
                            warn!(
                                max_samples = MAX_MANUAL_PCM_SAMPLES,
                                "Manual recording reached in-memory buffer limit; saving and stopping"
                            );
                            stop_manual_recording(
                                &config,
                                &index,
                                &index_path,
                                &art_cache,
                                &enrichment_client,
                                &mut save_tasks,
                                emitter.as_ref(),
                                &mut active_session,
                                &mut active_pw,
                            )
                            .await;
                            emit_snapshot_if_changed(
                                emitter.as_ref(),
                                &mut last_emitted,
                                &config,
                                recording_enabled,
                                active_pw.is_some(),
                                last_player.as_ref(),
                                current_pw_node.as_ref(),
                                active_session.as_ref(),
                                paused_since.is_some(),
                                active_virtual_sink.as_ref(),
                                routed_stream.is_some(),
                                &index,
                            )
                            .await;
                        }
                    }
                    PwStreamEvent::Ended(err_msg) => {
                        warn!(
                            error = ?err_msg,
                            "pw-record stream ended unexpectedly; resetting capture"
                        );
                        if let Some((pw, _)) = active_pw.take() {
                            pw.stop().await;
                        }
                        current_pw_node = None;
                    }
                }
            }

            Some(msg_res) = mpris_stream.next() => {
                let Ok(msg) = msg_res else { continue };
                let Some(ref bus) = active_bus else { continue };

                // Ignore MPRIS signals from unrelated players (e.g. browser tabs)
                if let Some(ref owner) = active_owner
                    && let Some(sender) = msg.header().sender()
                    && sender.as_str() != owner.as_str()
                {
                    continue;
                }

                let member = msg.header().member().map(|m| m.as_str().to_string());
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

                                // Ignore benign Seeked(0) emitted right at track start
                                if jump_us.abs() > 1_500_000
                                    && !(pos_us <= 1_500_000 && captured_ms <= JUST_STARTED_MS)
                                    && !session.is_track_end(config.completeness.track_end_grace_ms)
                                {
                                    warn!(
                                        title = %session.meta.title,
                                        jump_ms = jump_us / 1000,
                                        "Invalidating active track due to user seek"
                                    );
                                    session.invalidate(InvalidationReason::SeekDetected {
                                        jump_ms: jump_us / 1000,
                                    });
                                } else {
                                    session.last_known_position_us = pos_us;
                                    session.last_position_at = Instant::now();
                                }
                        }
                    }
                    Some("PropertiesChanged") => {
                        if let Ok(snap) = query_player_snapshot(&conn, bus).await {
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
                                current_pw_node.as_ref(),
                                snap,
                                &mut active_session,
                                &mut paused_since,
                            ).await;
                        }
                    }
                    _ => {}
                }

                emit_snapshot_if_changed(
                    emitter.as_ref(),
                    &mut last_emitted,
                    &config,
                    recording_enabled,
                    active_pw.is_some(),
                    last_player.as_ref(),
                    current_pw_node.as_ref(),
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
                        if crate::mpris::matches_mpris_bus_name(&name, &config.stream.mpris_player) {
                            if !new_owner.is_empty() && active_bus.is_none() {
                                info!(bus_name = %name, "Target MPRIS player appeared");
                                active_bus = Some(name.clone());
                                active_owner = Some(new_owner);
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
                                        current_pw_node.as_ref(),
                                        snap,
                                        &mut active_session,
                                        &mut paused_since,
                                    ).await;
                                }
                            } else if new_owner.is_empty() && active_bus.as_deref() == Some(name.as_str()) {
                                info!(bus_name = %name, "Target MPRIS player closed");
                                active_bus = None;
                                active_owner = None;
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
                                    current_pw_node = None;
                                }
                                routed_stream = None;
                            }
                            emit_snapshot_if_changed(
                                emitter.as_ref(),
                                &mut last_emitted,
                                &config,
                                recording_enabled,
                                active_pw.is_some(),
                                last_player.as_ref(),
                                current_pw_node.as_ref(),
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

            _ = tick.tick() => {
                if active_bus.is_none() {
                    if let Ok(Some(bus)) = find_active_player_bus(&conn, &config.stream.mpris_player).await {
                        info!(bus_name = %bus, "Discovered target MPRIS player");
                        active_owner = resolve_name_owner(&conn, &bus).await.ok();
                        active_bus = Some(bus.clone());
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
                                current_pw_node.as_ref(),
                                snap,
                                &mut active_session,
                                &mut paused_since,
                            ).await;
                        }
                    }
                } else if let Some(ref bus) = active_bus {
                    // Periodic poll catches silent seeks or player volume changes that don't emit signals
                    if let Ok(snap) = query_player_snapshot(&conn, bus).await {
                        last_player = Some(snap.clone());
                        let is_manual = active_session.as_ref().is_some_and(|s| s.manual);
                        if !is_manual
                            && recording_enabled
                            && config.stream.enforce_unity_volume
                            && let Some(vol) = snap.volume
                            && (vol - 1.0).abs() > 0.015
                            && let Some(ref mut session) = active_session
                            && !session.skip_buffering
                        {
                            warn!(
                                title = %session.meta.title,
                                volume = vol,
                                "Invalidating take: MPRIS player volume attenuated below 100%"
                            );
                            session.invalidate(InvalidationReason::VolumeAttenuated);
                        }

                        if !is_manual
                            && recording_enabled
                            && let Some(ref mut session) = active_session
                        {
                            check_session_playback_rate(session, &snap);
                        }

                        if !is_manual
                            && recording_enabled
                            && let Some(ref mut session) = active_session
                            && snap.status == PlaybackStatus::Playing
                        {
                            let elapsed_us = session.last_position_at.elapsed().as_micros() as i64;
                            let expected_us = session.last_known_position_us + elapsed_us;
                            if (snap.position_us - expected_us).abs() > 2_500_000
                                && !(snap.position_us <= 1_500_000 && session.just_started())
                                && !session.is_track_end(config.completeness.track_end_grace_ms)
                            {
                                warn!(
                                    title = %session.meta.title,
                                    "Invalidating take: playback position discontinuity detected"
                                );
                                session.invalidate(InvalidationReason::SeekDetected {
                                    jump_ms: (snap.position_us - expected_us) / 1000,
                                });
                            } else {
                                session.last_known_position_us = snap.position_us;
                                session.last_position_at = Instant::now();
                            }
                        }
                    }
                }

                // Keep virtual capture sink + playback loopback alive when enabled
                if config.stream.virtual_sink.enabled {
                    ensure_virtual_sink_running(
                        &conn,
                        active_bus.as_deref(),
                        &config,
                        &mut active_loopback,
                        &mut active_virtual_sink,
                        &mut routed_stream,
                    )
                    .await;
                }

                // Manage PipeWire capture lifecycle, virtual-sink routing, and node volume monitoring
                let should_capture = active_session.as_ref().is_some_and(|s| {
                    s.manual || (recording_enabled && !s.skip_buffering && paused_since.is_none())
                });
                let should_poll_node = should_capture
                    || (config.stream.virtual_sink.enabled && config.stream.virtual_sink.auto_route)
                    || (emitter.is_some()
                        && (active_bus.is_some()
                            || !config.stream.pipewire_target.trim().is_empty()));

                if should_poll_node {
                    match find_target_node(&config.stream.pipewire_target).await {
                        Ok(Some(node)) => {
                            if node.is_app_stream()
                                && config.stream.virtual_sink.enabled
                                && config.stream.virtual_sink.auto_route
                            {
                                maybe_route_target_stream(
                                    &config,
                                    &node,
                                    &active_virtual_sink,
                                    &mut routed_stream,
                                )
                                .await;
                            }

                            if should_capture {
                                let is_manual = active_session.as_ref().is_some_and(|s| s.manual);
                                if !is_manual
                                    && node.is_app_stream()
                                    && config.stream.enforce_unity_volume
                                    && !node.is_unity_volume()
                                {
                                    if active_pw.is_some() {
                                        if let Some(ref mut session) = active_session {
                                            warn!(
                                                title = %session.meta.title,
                                                node_volume = %node.display_volume(),
                                                "Invalidating take: PipeWire stream volume attenuated/muted"
                                            );
                                            session.invalidate(InvalidationReason::VolumeAttenuated);
                                        }
                                    } else if let Err(err) = enforce_node_unity_volume(&node).await {
                                        warn!("Failed setting unity volume on PipeWire node: {}", err);
                                    }
                                }

                                let needs_respawn = active_pw
                                    .as_ref()
                                    .is_none_or(|(pw, _)| pw.target_serial != node.serial);

                                if needs_respawn {
                                    if let Some((old_pw, _)) = active_pw.take() {
                                        old_pw.stop().await;
                                    }
                                    if node.is_app_stream()
                                        && config.stream.enforce_unity_volume
                                        && !node.is_unity_volume()
                                    {
                                        let _ = enforce_node_unity_volume(&node).await;
                                    }
                                    match PwRecorderProcess::spawn(
                                        &node,
                                        config.stream.sample_rate,
                                        config.stream.channels,
                                    ).await {
                                        Ok((pw, rx)) => {
                                            info!(
                                                node_id = node.id,
                                                serial = node.serial,
                                                app = %node.app_name,
                                                "Attached pw-record to PipeWire stream"
                                            );
                                            active_pw = Some((pw, rx));
                                            current_pw_node = Some(node);
                                        }
                                        Err(err) => {
                                            error!("Failed to spawn pw-record: {}", err);
                                            if let Some(ref em) = emitter {
                                                em.emit_error(t!("error.start_pw_record", err = format!("{err:#}")));
                                            }
                                        }
                                    }
                                } else {
                                    current_pw_node = Some(node);
                                }
                            } else {
                                current_pw_node = Some(node);
                            }
                        }
                        Ok(None) => {
                            routed_stream = None;
                            if current_pw_node.is_some() {
                                debug!(
                                    target = %config.stream.pipewire_target,
                                    "PipeWire output stream not currently present"
                                );
                                current_pw_node = None;
                            }
                        }
                        Err(err) => {
                            warn!("pw-dump lookup error: {}", err);
                        }
                    }
                }

                if !should_capture
                    && let Some(since) = paused_since
                    && since.elapsed() >= Duration::from_secs(config.audio.idle_timeout_secs)
                    && let Some((pw, _)) = active_pw.take()
                {
                    info!("Stopping pw-record after idle timeout");
                    pw.stop().await;
                }

                emit_snapshot_if_changed(
                    emitter.as_ref(),
                    &mut last_emitted,
                    &config,
                    recording_enabled,
                    active_pw.is_some(),
                    last_player.as_ref(),
                    current_pw_node.as_ref(),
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

    Ok(())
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

async fn ensure_virtual_sink_running(
    conn: &Connection,
    active_bus: Option<&str>,
    config: &Config,
    active_loopback: &mut Option<PwLoopbackProcess>,
    active_virtual_sink: &mut Option<PipeWireSink>,
    routed_stream: &mut Option<(u32, u32)>,
) {
    if !config.stream.virtual_sink.enabled {
        return;
    }

    let needs_spawn = match active_loopback.as_mut() {
        Some(lb) => !lb.is_alive(),
        None => true,
    };

    if !needs_spawn {
        if active_virtual_sink.is_none()
            && let Ok(Some(sink)) = find_sink_by_name(&config.stream.virtual_sink.sink_name).await
        {
            *active_virtual_sink = Some(sink);
        }
        return;
    }

    if let Some(old_lb) = active_loopback.take() {
        warn!(
            sink_name = %old_lb.sink_name,
            "pw-loopback virtual sink exited unexpectedly; respawning"
        );
        // the sink is already gone; pause before the player plays on at 100% until the reroute
        pause_if_routed(conn, active_bus, routed_stream.is_some()).await;
        old_lb.stop().await;
    }
    *active_virtual_sink = None;
    *routed_stream = None;

    match PwLoopbackProcess::spawn(
        &config.stream.virtual_sink,
        config.stream.sample_rate,
        config.stream.channels,
    )
    .await
    {
        Ok(lb) => {
            let sink = wait_for_virtual_sink(
                &config.stream.virtual_sink.sink_name,
                Duration::from_secs(2),
            )
            .await;
            match sink {
                Some(ref s) => {
                    info!(
                        sink_id = s.id,
                        sink_serial = s.serial,
                        sink_name = %s.node_name,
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

async fn maybe_route_target_stream(
    config: &Config,
    node: &PipeWireNode,
    active_virtual_sink: &Option<PipeWireSink>,
    routed_stream: &mut Option<(u32, u32)>,
) {
    if !node.is_app_stream() {
        return;
    }
    if *routed_stream == Some((node.id, node.serial)) {
        return;
    }

    let target = active_virtual_sink
        .as_ref()
        .map(|s| s.serial.to_string())
        .unwrap_or_else(|| config.stream.virtual_sink.sink_name.clone());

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
    if !session.manual || is_input_source || !has_usable_mpris_metadata(&meta) {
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
    current_pw_node: Option<&PipeWireNode>,
    mut snap: PlayerSnapshot,
    active_session: &mut Option<RecordingSession>,
    paused_since: &mut Option<Instant>,
) {
    if let Some(session) = active_session.as_mut()
        && session.manual
    {
        if snap.status == PlaybackStatus::Playing
            && let Some(meta) = snap.metadata.take()
        {
            let is_input_source = current_pw_node.is_some_and(|n| n.is_input_source());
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
                            current.last_known_position_us = snap.position_us;
                            current.last_position_at = Instant::now();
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
                if let Ok(Some(node)) = find_target_node(&config.stream.pipewire_target).await
                    && node.is_app_stream()
                    && !node.is_unity_volume()
                {
                    if let Err(err) = enforce_node_unity_volume(&node).await {
                        warn!("Failed resetting PipeWire node volume to 100%: {}", err);
                    } else {
                        info!(node_id = node.id, "Reset PipeWire node volume to 100%");
                    }
                }
            }

            let offset_ms = (snap.position_us.max(0) as u64) / 1000;
            let skip_reason = if !recording_enabled {
                None
            } else if meta.is_advertisement() {
                Some(InvalidationReason::Advertisement)
            } else if !snap.is_unity_rate() {
                let rate_milli = (snap.rate.unwrap_or(1.0).max(0.0) * 1000.0).round() as u32;
                Some(InvalidationReason::PlaybackRateChanged { rate_milli })
            } else if let Some(existing) = index.lock().await.find_duplicate(config, &meta) {
                Some(InvalidationReason::Duplicate(existing))
            } else if offset_ms > config.completeness.max_start_offset_ms {
                Some(InvalidationReason::IncompleteStart {
                    offset_ms,
                    max_allowed_ms: config.completeness.max_start_offset_ms,
                })
            } else {
                None
            };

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
                        "Recording started"
                    );
                }
            }

            let mut session = RecordingSession::new(
                meta,
                config.stream.sample_rate,
                config.stream.channels,
                offset_ms,
                snap.position_us,
                skip_reason,
            );
            if !recording_enabled {
                session.skip_buffering = true;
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
                if validate_completeness(session, config).is_ok() {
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
                } else if snap.status == PlaybackStatus::Stopped && session.just_started() {
                    // some players report Stopped for a moment while skipping to the next track;
                    // start the take over instead of discarding it, so a replay from 0 is not saved twice
                    session.restart_take();
                } else if snap.status == PlaybackStatus::Stopped || !config.completeness.allow_pause
                {
                    let reason = if snap.status == PlaybackStatus::Stopped {
                        InvalidationReason::TooShort {
                            captured_ms: session.captured_ms(),
                            expected_ms: session.meta.duration_ms(),
                        }
                    } else {
                        InvalidationReason::PausedMidTrack
                    };
                    info!(
                        title = %session.meta.title,
                        reason = %reason,
                        "Discarding incomplete recording"
                    );
                    session.invalidate(reason);
                }
            }
        }

        PlaybackStatus::Unknown(_) => {}
    }
}

async fn drain_save_tasks(save_tasks: &mut JoinSet<()>, timeout: Duration) {
    while save_tasks.try_join_next().is_some() {}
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
    if let Some(existing) = index.lock().await.find_duplicate(config, &session.meta) {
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

    let output_path = render_track_path(config, &session.meta);
    let reservation = PathReservation::reserve(output_path.clone());
    let captured_ms = session.captured_ms();
    spawn_save_session(
        session,
        output_path,
        captured_ms,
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
        if !session.pcm_samples.is_empty() {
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

#[allow(clippy::too_many_arguments)]
fn spawn_save_session(
    session: RecordingSession,
    output_path: PathBuf,
    captured_ms: u64,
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

    while save_tasks.try_join_next().is_some() {}
    save_tasks.spawn(async move {
        let _reservation = reservation;
        let mut enrichment_result = if cfg.enrichment.enabled && session.has_mpris_metadata {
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
                if !enriched_cover_url.starts_with("http://")
                    && !enriched_cover_url.starts_with("https://")
                {
                    continue;
                }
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

        let samples_slice: &[i16] = if cfg.audio.trim_silence {
            trim_silence_frames(
                &session.pcm_samples,
                session.channels,
                session.sample_rate,
                cfg.audio.silence_threshold_db,
                cfg.audio.max_trim_ms,
            )
        } else {
            &session.pcm_samples
        };

        match encode_and_tag_audio(
            samples_slice,
            &session.meta,
            &cfg,
            &output_path,
            cover_bytes.as_deref(),
            enriched,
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
                    if session.manual {
                        guard.record_manual_entry(
                            &session.meta,
                            output_path.clone(),
                            captured_ms,
                            enrichment_record,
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
    active_pw: &mut Option<(
        PwRecorderProcess,
        tokio::sync::mpsc::Receiver<PwStreamEvent>,
    )>,
    current_pw_node: &mut Option<PipeWireNode>,
) {
    if active_session.as_ref().is_some_and(|s| s.manual) {
        return;
    }

    let target = config.stream.pipewire_target.trim();
    if target.is_empty() {
        warn!("Cannot start manual recording: no PipeWire target selected");
        if let Some(em) = emitter {
            em.emit_error(t!("error.no_pipewire_target"));
        }
        return;
    }

    let node = match find_target_node(target).await {
        Ok(Some(node)) => node,
        Ok(None) => {
            warn!(target = %target, "Cannot start manual recording: target node not active");
            if let Some(em) = emitter {
                em.emit_error(t!("error.target_not_active", target = target));
            }
            return;
        }
        Err(err) => {
            warn!(target = %target, error = %err, "pw-dump lookup failed starting manual recording");
            if let Some(em) = emitter {
                em.emit_error(t!("error.target_not_active", target = target));
            }
            return;
        }
    };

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

    let needs_spawn = active_pw
        .as_ref()
        .is_none_or(|(pw, _)| pw.target_serial != node.serial);
    if needs_spawn {
        if let Some((old_pw, _)) = active_pw.take() {
            old_pw.stop().await;
        }
        if node.is_app_stream() && config.stream.enforce_unity_volume && !node.is_unity_volume() {
            let _ = enforce_node_unity_volume(&node).await;
        }
        match PwRecorderProcess::spawn(&node, config.stream.sample_rate, config.stream.channels)
            .await
        {
            Ok((pw, rx)) => {
                info!(
                    node_id = node.id,
                    serial = node.serial,
                    media_class = %node.media_class,
                    source = %node.display_name(),
                    "Attached pw-record for manual recording"
                );
                *active_pw = Some((pw, rx));
            }
            Err(err) => {
                error!("Failed to spawn pw-record for manual recording: {}", err);
                if let Some(em) = emitter {
                    em.emit_error(t!("error.start_pw_record", err = format!("{err:#}")));
                }
                return;
            }
        }
    }

    *current_pw_node = Some(node.clone());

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

    let (meta, has_mpris_metadata) = match mpris_meta {
        Some(meta) => (meta, true),
        None => (
            TrackMetadata::manual_fallback(node.display_name(), now_unix()),
            false,
        ),
    };

    info!(
        title = %meta.title,
        artist = %meta.primary_artist(),
        has_mpris_metadata,
        source = %node.display_name(),
        "Manual recording started"
    );

    *active_session = Some(RecordingSession::new_manual(
        meta,
        has_mpris_metadata,
        config.stream.sample_rate,
        config.stream.channels,
    ));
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
    active_session: &mut Option<RecordingSession>,
    active_pw: &mut Option<(
        PwRecorderProcess,
        tokio::sync::mpsc::Receiver<PwStreamEvent>,
    )>,
) {
    if !active_session.as_ref().is_some_and(|s| s.manual) {
        return;
    }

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
}

async fn cancel_manual_recording(
    active_session: &mut Option<RecordingSession>,
    active_pw: &mut Option<(
        PwRecorderProcess,
        tokio::sync::mpsc::Receiver<PwStreamEvent>,
    )>,
) {
    if !active_session.as_ref().is_some_and(|s| s.manual) {
        return;
    }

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
    if session.pcm_samples.is_empty() || captured_ms == 0 {
        warn!(title = %session.meta.title, "Manual recording captured no audio");
        if let Some(ref em) = emitter {
            em.emit_error(t!("error.empty_manual_recording"));
        }
        return;
    }

    session.meta.length_us = captured_ms.saturating_mul(1000);
    let (output_path, reservation) = PathReservation::reserve_unique(config, &session.meta);
    spawn_save_session(
        session,
        output_path,
        captured_ms,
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

#[cfg(test)]
mod tests {
    use super::*;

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

    fn make_session_with_duration(
        meta: TrackMetadata,
        captured_ms: u64,
        start_offset_ms: u64,
    ) -> RecordingSession {
        let sample_rate = 44100u32;
        let channels = 2u16;
        let mut session = RecordingSession::new(
            meta,
            sample_rate,
            channels,
            start_offset_ms,
            (start_offset_ms as i64) * 1000,
            None,
        );
        let frames = ((sample_rate as u64) * captured_ms) / 1000;
        session.pcm_samples = vec![1000; (frames as usize) * (channels as usize)];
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

        let trimmed = trim_silence_frames(&samples, 2, 44100, -60.0, 1500);
        assert_eq!(trimmed, &[5000, -5000, 3000, -3000]);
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
        let mut session = RecordingSession::new_manual(meta, false, 44_100, 2);
        session.push_samples(&[1000, -1000, 500, -500]);
        assert!(session.manual);
        assert!(!session.has_mpris_metadata);
        assert_eq!(session.pcm_samples.len(), 4);

        // Automatic invalidation calls must be ignored for manual sessions
        session.invalidate(InvalidationReason::PausedMidTrack);
        session.invalidate(InvalidationReason::SeekDetected { jump_ms: 15_000 });
        session.invalidate(InvalidationReason::VolumeAttenuated);
        session.invalidate(InvalidationReason::TooShort {
            captured_ms: 500,
            expected_ms: 180_000,
        });
        assert!(session.invalidated.is_none());
        assert!(!session.skip_buffering);
        assert_eq!(session.pcm_samples.len(), 4);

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

        // Still accepts new samples afterwards
        session.push_samples(&[200, -200]);
        assert_eq!(session.pcm_samples.len(), 6);
    }

    #[test]
    fn manual_session_adopts_mpris_metadata_except_for_input_sources() {
        let fallback = TrackMetadata::manual_fallback("Blue Yeti", 1_700_000_000);
        let mpris_meta = test_meta(180_000);

        // Input source (microphone) must never adopt MPRIS metadata
        let mut mic_session = RecordingSession::new_manual(fallback.clone(), false, 44_100, 2);
        adopt_mpris_metadata_for_manual(&mut mic_session, mpris_meta.clone(), true);
        assert!(!mic_session.has_mpris_metadata);
        assert_eq!(mic_session.meta.album, "Manual Recordings");

        // Non-input source (stream or sink) adopts arriving MPRIS metadata once
        let mut sink_session = RecordingSession::new_manual(fallback, false, 44_100, 2);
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
        let session = RecordingSession::new_manual(meta.clone(), false, 44_100, 2);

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
}

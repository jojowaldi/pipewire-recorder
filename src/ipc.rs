use std::io::ErrorKind;
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use serde::{Deserialize, Deserializer, Serialize};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Interest};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{broadcast, mpsc, watch};
use tracing::{debug, info, warn};

use crate::audio::{BitExactStatus, LEVEL_FLOOR_DBFS, Level, LevelMeter};
use crate::config::{MultiStreamLayout, OutputFormat};
use crate::index::RecordedEntry;
use crate::mpris::{PlaybackStatus, PlayerSnapshot};
use crate::pipewire::{ChannelSource, PipeWireNode};
use crate::recorder::{InvalidationReason, RecordingSession};

pub const IPC_CAPABILITIES: &[&str] = &[
    "bit_exact",
    "silence_detection",
    "multi_stream",
    "split_recording",
    "level_meter",
    "disk_spool",
    "auto_follow",
    "unix_socket",
];

fn default_recent_limit() -> usize {
    20
}

fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: Deserializer<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// Tells an omitted field (`None`) from an explicit `null` (`Some(None)`).
fn deserialize_present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    T: Deserialize<'de>,
    D: Deserializer<'de>,
{
    T::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "cmd", rename_all = "snake_case")]
pub enum IpcCommand {
    SetEnabled {
        enabled: bool,
    },
    SetVirtualSink {
        enabled: bool,
    },
    SetEnforceUnityVolume {
        enabled: bool,
    },
    SetBitExactStrict {
        enabled: bool,
    },
    SetSilenceDetection {
        enabled: bool,
    },
    SetEnrichment {
        enabled: bool,
    },
    /// Fields left out keep their current value.
    SetEnrichmentProviders {
        #[serde(default)]
        musicbrainz: Option<bool>,
        #[serde(default)]
        lrclib: Option<bool>,
        #[serde(default)]
        deezer_itunes: Option<bool>,
    },
    SetOutputFormat {
        format: OutputFormat,
        #[serde(default)]
        bitrate_kbps: Option<u32>,
    },
    SetTarget {
        mpris_player: String,
        pipewire_target: String,
    },
    /// Omitting `allowlist` keeps the currently configured allowlist unchanged.
    SetAutoFollow {
        enabled: bool,
        #[serde(default)]
        allowlist: Option<Vec<String>>,
    },
    SetTrackEndGrace {
        track_end_grace_ms: u64,
    },
    SetPreRoll {
        pre_roll_ms: u64,
    },
    SetOutputDir {
        output_dir: String,
    },
    /// Fields left out keep their current value; `spool_dir: null` resets to the default dir.
    SetSpool {
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "deserialize_present"
        )]
        spool_dir: Option<Option<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        threshold_mib: Option<u64>,
    },
    SetLanguage {
        #[serde(default)]
        language: Option<String>,
    },
    GetRecent {
        #[serde(default = "default_recent_limit")]
        limit: usize,
    },
    ListStreams,
    VerifyIndex,
    StartManualRecording {
        #[serde(default, deserialize_with = "deserialize_null_default")]
        targets: Vec<String>,
        #[serde(default)]
        layout: Option<MultiStreamLayout>,
        #[serde(default)]
        title: Option<String>,
    },
    StopManualRecording,
    CancelManualRecording,
    ToggleManualRecording {
        #[serde(default, deserialize_with = "deserialize_null_default")]
        targets: Vec<String>,
        #[serde(default)]
        layout: Option<MultiStreamLayout>,
        #[serde(default)]
        title: Option<String>,
    },
    SetManualTargets {
        #[serde(default, deserialize_with = "deserialize_null_default")]
        targets: Vec<String>,
        #[serde(default)]
        layout: Option<MultiStreamLayout>,
    },
    /// Split a recording inside the output directory into per-source stems (or a stereo
    /// mixdown); answered with `recording_split` or `error`.
    SplitRecording {
        file_path: String,
        #[serde(default)]
        mixdown: bool,
    },
    /// Runtime-only opt-in for `audio_levels` events; not persisted.
    SetLevelMeter {
        enabled: bool,
        #[serde(default)]
        interval_ms: Option<u64>,
    },
    /// Request an immediate fresh `snapshot` event on demand.
    GetSnapshot,
    Shutdown,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum IpcPlaybackStatus {
    Playing,
    Paused,
    Stopped,
    Unknown,
}

impl From<&PlaybackStatus> for IpcPlaybackStatus {
    fn from(status: &PlaybackStatus) -> Self {
        match status {
            PlaybackStatus::Playing => Self::Playing,
            PlaybackStatus::Paused => Self::Paused,
            PlaybackStatus::Stopped => Self::Stopped,
            PlaybackStatus::Unknown(_) => Self::Unknown,
        }
    }
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct IpcPlayerState {
    pub bus: String,
    pub status: IpcPlaybackStatus,
    pub volume: Option<f64>,
}

impl From<&PlayerSnapshot> for IpcPlayerState {
    fn from(snap: &PlayerSnapshot) -> Self {
        Self {
            bus: snap.bus_name.clone(),
            status: IpcPlaybackStatus::from(&snap.status),
            volume: snap.volume,
        }
    }
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct IpcNodeState {
    pub id: u32,
    pub serial: u32,
    pub app_name: String,
    pub binary_name: String,
    pub node_name: String,
    pub media_name: String,
    pub media_class: String,
    pub volume: Option<f64>,
    pub mute: bool,
    pub is_unity: bool,
    pub state: String,
    pub sample_rate: Option<u32>,
    pub channels: Option<u16>,
    pub native_format: Option<String>,
}

impl From<&PipeWireNode> for IpcNodeState {
    fn from(node: &PipeWireNode) -> Self {
        let volume = if node.channel_volumes.is_empty() {
            None
        } else {
            Some(node.channel_volumes.iter().sum::<f64>() / node.channel_volumes.len() as f64)
        };
        Self {
            id: node.id,
            serial: node.serial,
            app_name: node.app_name.clone(),
            binary_name: node.binary_name.clone(),
            node_name: node.node_name.clone(),
            media_name: node.media_name.clone(),
            media_class: node.media_class.clone(),
            volume,
            mute: node.mute,
            is_unity: node.is_unity_volume(),
            state: node.state.as_str().to_string(),
            sample_rate: node.native_rate,
            channels: node.native_channels,
            native_format: node.native_format.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct IpcVirtualSinkState {
    pub enabled: bool,
    pub active: bool,
    pub sink_name: String,
    pub playback_name: String,
    pub playback_node_name: String,
    pub routed: bool,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum IpcTrackStatus {
    Recording,
    Paused,
    Skipped,
    Invalidated,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct IpcChannelSource {
    pub target: String,
    pub name: String,
    pub media_class: String,
    pub channels: Vec<u16>,
}

impl From<&ChannelSource> for IpcChannelSource {
    fn from(src: &ChannelSource) -> Self {
        Self {
            target: src.target.clone(),
            name: src.display_name.clone(),
            media_class: src.media_class.clone(),
            channels: src.channel_indices.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct IpcTrackState {
    pub track_id: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub duration_ms: u64,
    pub captured_ms: u64,
    pub status: IpcTrackStatus,
    pub reason: Option<String>,
    pub manual: bool,
    pub sample_rate: u32,
    pub channels: u16,
    pub bit_depth: u16,
    pub bit_exact: BitExactStatus,
    pub stream_silent: bool,
    pub silent_ms: u64,
    pub sources: Vec<IpcChannelSource>,
    pub layout: Option<MultiStreamLayout>,
    /// Raw PCM bytes captured so far: disk spool for manual takes, RAM for auto takes (disk once they
    /// pass `audio.spool_threshold_mib`) or a failed spool.
    /// Always `Some` today; `Option` keeps the wire contract open for idle states (see #28).
    pub spool_bytes: Option<u64>,
}

impl IpcTrackState {
    pub fn from_session(
        session: &RecordingSession,
        recording_enabled: bool,
        is_paused: bool,
        node_running: bool,
        capturing: bool,
        silence_detection_enabled: bool,
    ) -> Self {
        let (status, reason) = if session.manual {
            (IpcTrackStatus::Recording, None)
        } else if let Some(ref inv) = session.invalidated {
            let st = match inv {
                InvalidationReason::Advertisement
                | InvalidationReason::Duplicate(_)
                | InvalidationReason::IncompleteStart { .. } => IpcTrackStatus::Skipped,
                _ => IpcTrackStatus::Invalidated,
            };
            (st, Some(inv.localized(&rust_i18n::locale())))
        } else if !recording_enabled {
            (
                IpcTrackStatus::Paused,
                Some(rust_i18n::t!("reason.paused_by_user").into_owned()),
            )
        } else if is_paused {
            (IpcTrackStatus::Paused, None)
        } else {
            (IpcTrackStatus::Recording, None)
        };

        let (stream_silent, silent_ms) = session.live_silence_state(
            silence_detection_enabled,
            recording_enabled,
            is_paused,
            node_running,
            capturing,
            std::time::Instant::now(),
        );

        Self {
            track_id: session.meta.track_identity_key(),
            title: session.meta.title.clone(),
            artist: session.meta.primary_artist().to_string(),
            album: session.meta.album.clone(),
            duration_ms: session.meta.duration_ms(),
            captured_ms: session.captured_ms(),
            status,
            reason,
            manual: session.manual,
            sample_rate: session.pcm.spec.sample_rate,
            channels: session.pcm.spec.channels,
            bit_depth: session.pcm.spec.bit_depth(),
            bit_exact: session.bit_exact.clone(),
            stream_silent,
            silent_ms,
            sources: session.sources.iter().map(IpcChannelSource::from).collect(),
            layout: session.layout,
            spool_bytes: Some(session.pcm.len_bytes() as u64),
        }
    }
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct IpcRecordedEntry {
    pub track_id: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub file_path: String,
    pub recorded_at_unix: u64,
    pub duration_ms: u64,
    /// Source names in channel order for a multi-stream take; omitted otherwise.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub sources: Vec<String>,
}

impl From<&RecordedEntry> for IpcRecordedEntry {
    fn from(entry: &RecordedEntry) -> Self {
        Self {
            track_id: entry.track_id.clone(),
            title: entry.title.clone(),
            artist: entry.artist.clone(),
            album: entry.album.clone(),
            file_path: entry.file_path.to_string_lossy().to_string(),
            recorded_at_unix: entry.recorded_at_unix,
            duration_ms: entry.duration_ms,
            sources: entry.sources.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct IpcMprisPlayerInfo {
    pub bus: String,
    pub short_name: String,
    pub status: IpcPlaybackStatus,
    pub track: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum IpcEvent {
    Snapshot {
        capabilities: Vec<String>,
        recording_enabled: bool,
        manual_recording: bool,
        manual_targets: Vec<String>,
        manual_layout: MultiStreamLayout,
        capturing: bool,
        output_dir: String,
        output_format: OutputFormat,
        bitrate_kbps: u32,
        mpris_player: String,
        pipewire_target: String,
        auto_follow_enabled: bool,
        auto_follow_allowlist: Vec<String>,
        active_mpris_player: Option<String>,
        enforce_unity_volume: bool,
        bit_exact_strict: bool,
        bit_exact_status: Option<BitExactStatus>,
        bit_exact_detail: Option<String>,
        silence_detection_enabled: bool,
        track_end_grace_ms: u64,
        pre_roll_ms: u64,
        /// `audio.spool_dir` as configured; `null` = default dir.
        spool_dir: Option<String>,
        spool_threshold_mib: u64,
        language: String,
        enrichment_enabled: bool,
        musicbrainz: bool,
        lrclib: bool,
        deezer_itunes: bool,
        player: Option<IpcPlayerState>,
        pw_node: Option<IpcNodeState>,
        virtual_sink: IpcVirtualSinkState,
        track: Option<IpcTrackState>,
        index_count: usize,
    },
    TrackSaved {
        entry: IpcRecordedEntry,
        index_count: usize,
    },
    RecentTracks {
        entries: Vec<IpcRecordedEntry>,
        total: usize,
    },
    Streams {
        mpris_players: Vec<IpcMprisPlayerInfo>,
        pipewire_nodes: Vec<IpcNodeState>,
    },
    IndexVerified {
        removed: usize,
        remaining: usize,
    },
    RecordingSplit {
        source_path: String,
        outputs: Vec<String>,
    },
    Error {
        message: String,
    },
    AudioLevels {
        #[serde(flatten)]
        level: Level,
        channels: Vec<IpcChannelLevel>,
        sources: Vec<IpcSourceLevel>,
    },
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct IpcChannelLevel {
    pub index: usize,
    #[serde(flatten)]
    pub level: Level,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct IpcSourceLevel {
    pub name: String,
    #[serde(flatten)]
    pub level: Level,
    pub silent: bool,
}

impl IpcEvent {
    pub fn audio_levels(
        meter: &LevelMeter,
        sources: &[ChannelSource],
        silence_threshold_db: f32,
        now: std::time::Instant,
    ) -> Self {
        let n = meter.channel_count();
        Self::AudioLevels {
            level: meter.level(0..n, now),
            channels: (0..n)
                .map(|index| IpcChannelLevel {
                    index,
                    level: meter.level([index], now),
                })
                .collect(),
            sources: sources
                .iter()
                .map(|src| {
                    let level = meter.level(src.channel_indices.iter().map(|&i| i as usize), now);
                    IpcSourceLevel {
                        name: src.display_name.clone(),
                        // Floor clamp: a -inf threshold must still report digital silence as silent.
                        silent: level.peak_dbfs <= silence_threshold_db.max(LEVEL_FLOOR_DBFS),
                        level,
                    }
                })
                .collect(),
        }
    }

    /// Final frame after capture stops so meters drop to the floor.
    pub fn idle_audio_levels(channels: usize, source_names: &[String]) -> Self {
        Self::AudioLevels {
            level: Level::IDLE,
            channels: (0..channels)
                .map(|index| IpcChannelLevel {
                    index,
                    level: Level::IDLE,
                })
                .collect(),
            sources: source_names
                .iter()
                .map(|name| IpcSourceLevel {
                    name: name.clone(),
                    level: Level::IDLE,
                    silent: true,
                })
                .collect(),
        }
    }
}

const IPC_BROADCAST_CAPACITY: usize = 512;

pub type ClientId = u64;
pub const STDIO_CLIENT_ID: ClientId = 0;

/// Message delivered from an IPC transport (stdio or Unix socket client) to the daemon loop.
#[derive(Debug)]
pub enum IncomingIpc {
    Command {
        client_id: ClientId,
        cmd: IpcCommand,
        /// Per-client direct channel for command-scoped error replies; `None` broadcasts.
        reply_tx: Option<mpsc::UnboundedSender<Arc<String>>>,
    },
    ClientDisconnected {
        client_id: ClientId,
    },
}

#[derive(Clone)]
pub struct IpcEmitter {
    broadcast_tx: broadcast::Sender<Arc<String>>,
    latest_snapshot: Arc<Mutex<Option<Arc<String>>>>,
    direct_tx: Option<mpsc::UnboundedSender<Arc<String>>>,
}

impl IpcEmitter {
    pub fn new() -> Self {
        Self::with_capacity(IPC_BROADCAST_CAPACITY)
    }

    pub fn with_capacity(capacity: usize) -> Self {
        let (broadcast_tx, _) = broadcast::channel(capacity.max(1));
        Self {
            broadcast_tx,
            latest_snapshot: Arc::new(Mutex::new(None)),
            direct_tx: None,
        }
    }

    /// Returns an emitter scoped to a single originating client so direct replies (`emit_direct`
    /// and `emit_error`) go only to that client instead of broadcasting to unrelated clients.
    pub fn scoped_for_client(&self, reply_tx: Option<mpsc::UnboundedSender<Arc<String>>>) -> Self {
        Self {
            broadcast_tx: self.broadcast_tx.clone(),
            latest_snapshot: Arc::clone(&self.latest_snapshot),
            direct_tx: reply_tx,
        }
    }

    #[cfg(test)]
    pub fn has_subscribers(&self) -> bool {
        self.broadcast_tx.receiver_count() > 0
    }

    pub fn emit(&self, event: IpcEvent) {
        let is_snapshot = matches!(event, IpcEvent::Snapshot { .. });
        let mut line = match serde_json::to_string(&event) {
            Ok(line) => line,
            Err(err) => {
                warn!(error = %err, "Failed serializing IPC event");
                return;
            }
        };
        line.push('\n');
        let line = Arc::new(line);

        let mut guard = self
            .latest_snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if is_snapshot {
            *guard = Some(Arc::clone(&line));
        }
        let _ = self.broadcast_tx.send(line);
    }

    /// Emits an event directly to the scoped client when `direct_tx` is set, falling back to
    /// broadcast if `direct_tx` is unset or the client has already disconnected.
    pub fn emit_direct(&self, event: IpcEvent) {
        if let Some(ref tx) = self.direct_tx {
            match serde_json::to_string(&event) {
                Ok(mut line) => {
                    line.push('\n');
                    if tx.send(Arc::new(line)).is_ok() {
                        return;
                    }
                }
                Err(err) => {
                    warn!(error = %err, "Failed serializing direct IPC event");
                    return;
                }
            }
        }
        self.emit(event);
    }

    pub fn emit_error(&self, message: impl Into<String>) {
        self.emit_direct(IpcEvent::Error {
            message: message.into(),
        });
    }

    /// Atomically retrieves the latest cached `Snapshot` (if any) and subscribes to subsequent
    /// events without missing or duplicating the transition snapshot.
    pub fn subscribe_with_snapshot(
        &self,
    ) -> (Option<Arc<String>>, broadcast::Receiver<Arc<String>>) {
        let guard = self
            .latest_snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let rx = self.broadcast_tx.subscribe();
        (guard.clone(), rx)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Arc<String>> {
        self.broadcast_tx.subscribe()
    }
}

impl Default for IpcEmitter {
    fn default() -> Self {
        Self::new()
    }
}

const MAX_COMMAND_LINE_BYTES: u64 = 1024 * 1024;

/// Reads NDJSON commands until EOF, a read error, a Shutdown command, or a closed receiver.
async fn read_commands<R: AsyncBufRead + Unpin>(
    mut reader: R,
    on_cmd: impl Fn(IpcCommand) -> bool,
    on_error: impl Fn(String),
) {
    let mut buf = Vec::new();
    loop {
        buf.clear();
        match (&mut reader)
            .take(MAX_COMMAND_LINE_BYTES + 1)
            .read_until(b'\n', &mut buf)
            .await
        {
            Ok(0) => return,
            Ok(_) => {}
            Err(err) => {
                debug!(error = %err, "IPC command read failed; stopping reader");
                return;
            }
        }
        if buf.len() as u64 > MAX_COMMAND_LINE_BYTES && buf.last() != Some(&b'\n') {
            // Drop the rest of the oversized line without buffering it.
            loop {
                let chunk = match reader.fill_buf().await {
                    Ok(chunk) => chunk,
                    Err(err) => {
                        debug!(error = %err, "IPC command read failed; stopping reader");
                        return;
                    }
                };
                if chunk.is_empty() {
                    break;
                }
                let (n, done) = match chunk.iter().position(|&b| b == b'\n') {
                    Some(pos) => (pos + 1, true),
                    None => (chunk.len(), false),
                };
                reader.consume(n);
                if done {
                    break;
                }
            }
            warn!("Discarded oversized IPC command line");
            on_error(format!(
                "invalid command: line exceeds {MAX_COMMAND_LINE_BYTES} bytes"
            ));
            continue;
        }
        let line = match String::from_utf8(std::mem::take(&mut buf)) {
            Ok(line) => line,
            Err(err) => {
                warn!(error = %err, "Invalid UTF-8 in IPC command");
                on_error(format!("invalid command: {err}"));
                continue;
            }
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        match serde_json::from_str::<IpcCommand>(trimmed) {
            Ok(cmd) => {
                let is_shutdown = matches!(cmd, IpcCommand::Shutdown);
                if !on_cmd(cmd) || is_shutdown {
                    return;
                }
            }
            Err(err) => {
                warn!(raw = %trimmed, error = %err, "Invalid IPC command JSON");
                on_error(format!("invalid command: {err}"));
            }
        }
    }
}

/// RAII handle for the active IPC server transports (Unix domain socket + stdio).
/// Dropping this handle stops the accept loop, signals connected clients to disconnect, and
/// unlinks the Unix socket only if it still matches the inode this daemon bound.
pub struct IpcServerHandle {
    socket_path: Option<PathBuf>,
    #[cfg(unix)]
    socket_identity: Option<(u64, u64)>,
    shutdown_tx: watch::Sender<bool>,
    accept_task: Option<tokio::task::JoinHandle<()>>,
}

impl IpcServerHandle {
    #[cfg(test)]
    pub fn socket_path(&self) -> Option<&Path> {
        self.socket_path.as_deref()
    }
}

impl Drop for IpcServerHandle {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.accept_task.take() {
            task.abort();
        }
        if let Some(ref path) = self.socket_path {
            #[cfg(unix)]
            unlink_owned_socket(path, self.socket_identity);
            #[cfg(not(unix))]
            let _ = std::fs::remove_file(path);
        }
    }
}

#[cfg(unix)]
fn unlink_owned_socket(path: &Path, expected_identity: Option<(u64, u64)>) {
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return;
    };
    if !meta.file_type().is_socket() {
        return;
    }
    if let Some((dev, ino)) = expected_identity
        && (meta.dev() != dev || meta.ino() != ino)
    {
        return;
    }
    if let Err(err) = std::fs::remove_file(path)
        && err.kind() != ErrorKind::NotFound
    {
        warn!(path = %path.display(), error = %err, "Failed removing IPC Unix socket on shutdown");
    }
}

#[cfg(unix)]
fn ensure_secure_parent_dir(path: &Path, my_uid: u32) -> Result<()> {
    let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) else {
        return Ok(());
    };
    let tmp_fallback_dir = PathBuf::from(format!("/tmp/pipewire-recorder-{my_uid}"));
    let is_tmp_fallback_dir = parent == tmp_fallback_dir;

    match std::fs::symlink_metadata(parent) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                anyhow::bail!(
                    "IPC socket parent directory {} must not be a symlink",
                    parent.display()
                );
            }
            if !meta.file_type().is_dir() {
                anyhow::bail!(
                    "IPC socket parent path {} exists and is not a directory",
                    parent.display()
                );
            }
            if is_tmp_fallback_dir {
                if meta.uid() != my_uid {
                    anyhow::bail!(
                        "IPC socket directory {} is owned by uid {}, expected {}",
                        parent.display(),
                        meta.uid(),
                        my_uid
                    );
                }
                let mode = meta.mode() & 0o777;
                if mode != 0o700 {
                    anyhow::bail!(
                        "IPC socket directory {} must have mode 0700 (found {:04o})",
                        parent.display(),
                        mode
                    );
                }
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(parent)
                .with_context(|| {
                    format!(
                        "failed to create parent directory for IPC socket {}",
                        path.display()
                    )
                })?;
            std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700)).with_context(
                || {
                    format!(
                        "failed to set 0700 permissions on IPC socket parent directory {}",
                        parent.display()
                    )
                },
            )?;
            let meta = std::fs::symlink_metadata(parent).with_context(|| {
                format!(
                    "failed to stat created IPC socket parent directory {}",
                    parent.display()
                )
            })?;
            if meta.file_type().is_symlink()
                || !meta.file_type().is_dir()
                || meta.uid() != my_uid
                || (meta.mode() & 0o777) != 0o700
            {
                anyhow::bail!(
                    "IPC socket parent directory {} failed ownership/permission verification",
                    parent.display()
                );
            }
        }
        Err(err) => {
            return Err(err).with_context(|| {
                format!(
                    "failed to inspect parent directory for IPC socket {}",
                    path.display()
                )
            });
        }
    }

    Ok(())
}

#[cfg(unix)]
async fn bind_unix_socket(path: &Path) -> Result<(UnixListener, (u64, u64))> {
    let my_uid = crate::config::current_uid();
    ensure_secure_parent_dir(path, my_uid)?;

    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if !meta.file_type().is_socket() {
                anyhow::bail!(
                    "IPC socket path {} already exists and is not a Unix domain socket",
                    path.display()
                );
            }
            if meta.uid() != my_uid {
                anyhow::bail!(
                    "IPC socket {} is owned by uid {}, refusing to probe or replace (expected uid {})",
                    path.display(),
                    meta.uid(),
                    my_uid
                );
            }
            match UnixStream::connect(path).await {
                Ok(_) => {
                    anyhow::bail!(
                        "another pipewire-recorder daemon is already listening on {}",
                        path.display()
                    );
                }
                Err(err)
                    if matches!(
                        err.kind(),
                        ErrorKind::ConnectionRefused | ErrorKind::NotFound
                    ) =>
                {
                    debug!(path = %path.display(), "Removing stale IPC Unix socket");
                    if let Err(rm_err) = std::fs::remove_file(path)
                        && rm_err.kind() != ErrorKind::NotFound
                    {
                        return Err(rm_err).with_context(|| {
                            format!("failed to remove stale IPC socket {}", path.display())
                        });
                    }
                }
                Err(err) => {
                    return Err(err).with_context(|| {
                        format!("failed to probe existing IPC socket at {}", path.display())
                    });
                }
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => {
            return Err(err)
                .with_context(|| format!("failed to inspect IPC socket path {}", path.display()));
        }
    }

    let listener = UnixListener::bind(path)
        .with_context(|| format!("failed to bind IPC Unix socket at {}", path.display()))?;

    if let Err(err) = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)) {
        let _ = std::fs::remove_file(path);
        return Err(err).with_context(|| {
            format!(
                "failed to set 0600 permissions on IPC Unix socket {}",
                path.display()
            )
        });
    }

    let meta = std::fs::symlink_metadata(path)
        .with_context(|| format!("failed to stat bound IPC Unix socket {}", path.display()))?;
    Ok((listener, (meta.dev(), meta.ino())))
}

struct DisconnectGuard {
    client_id: ClientId,
    cmd_tx: mpsc::UnboundedSender<IncomingIpc>,
}

impl Drop for DisconnectGuard {
    fn drop(&mut self) {
        let _ = self.cmd_tx.send(IncomingIpc::ClientDisconnected {
            client_id: self.client_id,
        });
    }
}

async fn handle_socket_client(
    client_id: ClientId,
    stream: UnixStream,
    emitter: IpcEmitter,
    cmd_tx: mpsc::UnboundedSender<IncomingIpc>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let _disconnect_guard = DisconnectGuard {
        client_id,
        cmd_tx: cmd_tx.clone(),
    };

    let (initial_snapshot, mut ev_rx) = emitter.subscribe_with_snapshot();
    let (read_half, mut write_half) = stream.into_split();
    let (client_reply_tx, mut client_reply_rx) = mpsc::unbounded_channel::<Arc<String>>();

    if let Some(snap) = initial_snapshot
        && (write_half.write_all(snap.as_bytes()).await.is_err()
            || write_half.flush().await.is_err())
    {
        return;
    }

    let reader_reply_tx = client_reply_tx.clone();
    let mut reader_fut = std::pin::pin!(async {
        read_commands(
            BufReader::new(read_half),
            |cmd| {
                cmd_tx
                    .send(IncomingIpc::Command {
                        client_id,
                        cmd,
                        reply_tx: Some(reader_reply_tx.clone()),
                    })
                    .is_ok()
            },
            |msg| {
                if let Ok(mut line) = serde_json::to_string(&IpcEvent::Error { message: msg }) {
                    line.push('\n');
                    let _ = client_reply_tx.send(Arc::new(line));
                }
            },
        )
        .await;
    });
    let mut reader_done = false;
    let mut half_close_poll = tokio::time::interval(std::time::Duration::from_millis(100));
    half_close_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    // Closing a Unix socket client never shuts down the daemon. On write-half close (`SHUT_WR`),
    // keep the writer running so half-closed clients still receive queued responses until their
    // read half closes or a write fails.
    loop {
        tokio::select! {
            biased;
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
            _ = &mut reader_fut, if !reader_done => {
                reader_done = true;
                // On a full peer close, `EPOLLHUP` (`WRITE_CLOSED`) is already set; exit
                // immediately without waiting. On a half-close (`SHUT_WR`), `is_write_closed()`
                // is false so we keep the writer alive to flush responses.
                match write_half.as_ref().ready(Interest::WRITABLE | Interest::ERROR).await {
                    Ok(r) if r.is_write_closed() || r.is_error() => break,
                    Err(_) => break,
                    Ok(_) => half_close_poll.reset(),
                }
            }
            Some(reply_line) = client_reply_rx.recv() => {
                if write_half.write_all(reply_line.as_bytes()).await.is_err()
                    || write_half.flush().await.is_err()
                {
                    break;
                }
            }
            res = ev_rx.recv() => {
                match res {
                    Ok(line) => {
                        if write_half.write_all(line.as_bytes()).await.is_err()
                            || write_half.flush().await.is_err()
                        {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        debug!(skipped, "IPC Unix socket client lagged; skipped events");
                        continue;
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            _ = half_close_poll.tick(), if reader_done => {
                match write_half.as_ref().ready(Interest::WRITABLE | Interest::ERROR).await {
                    Ok(r) if r.is_write_closed() || r.is_error() => break,
                    Err(_) => break,
                    Ok(_) => {}
                }
            }
        }
    }
}

pub async fn spawn_ipc_server(
    enable_stdio: bool,
    socket_path: Option<PathBuf>,
) -> Result<(
    IpcEmitter,
    mpsc::UnboundedReceiver<IncomingIpc>,
    IpcServerHandle,
)> {
    spawn_ipc_server_with_capacity(enable_stdio, socket_path, IPC_BROADCAST_CAPACITY).await
}

async fn spawn_ipc_server_with_capacity(
    enable_stdio: bool,
    socket_path: Option<PathBuf>,
    broadcast_capacity: usize,
) -> Result<(
    IpcEmitter,
    mpsc::UnboundedReceiver<IncomingIpc>,
    IpcServerHandle,
)> {
    let emitter = IpcEmitter::with_capacity(broadcast_capacity);
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel::<IncomingIpc>();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let mut bound_socket_path = None;
    #[cfg(unix)]
    let mut socket_identity = None;
    let mut accept_task = None;

    if let Some(path) = socket_path {
        #[cfg(unix)]
        let (listener, identity) = bind_unix_socket(&path).await?;
        #[cfg(unix)]
        {
            socket_identity = Some(identity);
        }
        bound_socket_path = Some(path.clone());
        info!(socket = %path.display(), "Listening for IPC connections on Unix socket");

        let accept_emitter = emitter.clone();
        let accept_cmd_tx = cmd_tx.clone();
        let mut accept_shutdown_rx = shutdown_rx.clone();
        accept_task = Some(tokio::spawn(async move {
            let mut next_client_id: ClientId = 1;
            let expected_uid = crate::config::current_uid();
            loop {
                tokio::select! {
                    biased;
                    changed = accept_shutdown_rx.changed() => {
                        if changed.is_err() || *accept_shutdown_rx.borrow() {
                            break;
                        }
                    }
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, _addr)) => {
                                #[cfg(unix)]
                                match stream.peer_cred() {
                                    Ok(cred) if cred.uid() == expected_uid => {}
                                    Ok(cred) => {
                                        warn!(
                                            peer_uid = cred.uid(),
                                            expected_uid,
                                            "Rejected IPC Unix socket client with mismatched UID"
                                        );
                                        continue;
                                    }
                                    Err(err) => {
                                        warn!(
                                            error = %err,
                                            "Failed reading peer credentials on IPC Unix socket; rejecting client"
                                        );
                                        continue;
                                    }
                                }
                                let client_id = next_client_id;
                                next_client_id = next_client_id.wrapping_add(1).max(1);
                                let client_emitter = accept_emitter.clone();
                                let client_cmd_tx = accept_cmd_tx.clone();
                                let client_shutdown_rx = accept_shutdown_rx.clone();
                                tokio::spawn(handle_socket_client(
                                    client_id,
                                    stream,
                                    client_emitter,
                                    client_cmd_tx,
                                    client_shutdown_rx,
                                ));
                            }
                            Err(err) => {
                                warn!(error = %err, "Failed accepting IPC Unix socket client");
                                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                            }
                        }
                    }
                }
            }
        }));
    }

    if enable_stdio {
        let mut stdout_rx = emitter.subscribe();
        let mut stdout_shutdown_rx = shutdown_rx.clone();
        let (stdio_reply_tx, mut stdio_reply_rx) = mpsc::unbounded_channel::<Arc<String>>();
        tokio::spawn(async move {
            let mut stdout = tokio::io::stdout();
            loop {
                tokio::select! {
                    biased;
                    changed = stdout_shutdown_rx.changed() => {
                        if changed.is_err() || *stdout_shutdown_rx.borrow() {
                            break;
                        }
                    }
                    Some(reply_line) = stdio_reply_rx.recv() => {
                        if let Err(err) = stdout.write_all(reply_line.as_bytes()).await {
                            debug!(error = %err, "IPC stdout direct write failed; stopping emitter");
                            break;
                        }
                        if let Err(err) = stdout.flush().await {
                            debug!(error = %err, "IPC stdout direct flush failed; stopping emitter");
                            break;
                        }
                    }
                    res = stdout_rx.recv() => {
                        match res {
                            Ok(line) => {
                                if let Err(err) = stdout.write_all(line.as_bytes()).await {
                                    debug!(error = %err, "IPC stdout write failed; stopping emitter");
                                    break;
                                }
                                if let Err(err) = stdout.flush().await {
                                    debug!(error = %err, "IPC stdout flush failed; stopping emitter");
                                    break;
                                }
                            }
                            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                                debug!(skipped, "IPC stdout subscriber lagged; skipped events");
                                continue;
                            }
                            Err(broadcast::error::RecvError::Closed) => break,
                        }
                    }
                }
            }
        });

        let stdin_cmd_tx = cmd_tx.clone();
        let stdin_reply_tx = stdio_reply_tx.clone();
        tokio::spawn(async move {
            read_commands(
                BufReader::new(tokio::io::stdin()),
                |cmd| {
                    stdin_cmd_tx
                        .send(IncomingIpc::Command {
                            client_id: STDIO_CLIENT_ID,
                            cmd,
                            reply_tx: Some(stdin_reply_tx.clone()),
                        })
                        .is_ok()
                },
                |msg| {
                    if let Ok(mut line) = serde_json::to_string(&IpcEvent::Error { message: msg }) {
                        line.push('\n');
                        let _ = stdio_reply_tx.send(Arc::new(line));
                    }
                },
            )
            .await;
            // Stdin closed (parent exited) -> ensure graceful cleanup
            let _ = stdin_cmd_tx.send(IncomingIpc::Command {
                client_id: STDIO_CLIENT_ID,
                cmd: IpcCommand::Shutdown,
                reply_tx: None,
            });
        });
    }

    let handle = IpcServerHandle {
        socket_path: bound_socket_path,
        #[cfg(unix)]
        socket_identity,
        shutdown_tx,
        accept_task,
    };

    Ok((emitter, cmd_rx, handle))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reader_survives_invalid_utf8_and_oversized_lines() {
        let mut input = b"\xff\xfe\n".to_vec();
        input.extend(vec![b'x'; MAX_COMMAND_LINE_BYTES as usize + 10]);
        input.extend_from_slice(b"\n{\"cmd\":\"get_recent\"}\n");
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let emitter = IpcEmitter::new();
        let mut ev_rx = emitter.subscribe();
        read_commands(
            &input[..],
            |cmd| cmd_tx.send(cmd).is_ok(),
            |msg| emitter.emit_error(msg),
        )
        .await;

        assert_eq!(
            cmd_rx.try_recv().unwrap(),
            IpcCommand::GetRecent { limit: 20 }
        );
        assert!(cmd_rx.try_recv().is_err());
        for _ in 0..2 {
            let line = ev_rx.try_recv().unwrap();
            let val: serde_json::Value = serde_json::from_str(&line).unwrap();
            assert_eq!(val["type"], "error");
        }
        assert!(ev_rx.try_recv().is_err());
    }

    #[test]
    fn parses_ipc_commands() {
        let cmd: IpcCommand = serde_json::from_str(r#"{"cmd":"set_enabled","enabled":false}"#)
            .expect("parse set_enabled");
        assert_eq!(cmd, IpcCommand::SetEnabled { enabled: false });

        let cmd: IpcCommand = serde_json::from_str(r#"{"cmd":"get_recent"}"#).expect("default");
        assert_eq!(cmd, IpcCommand::GetRecent { limit: 20 });

        let cmd: IpcCommand = serde_json::from_str(
            r#"{"cmd":"set_target","mpris_player":"firefox","pipewire_target":"firefox"}"#,
        )
        .expect("parse set_target");
        assert_eq!(
            cmd,
            IpcCommand::SetTarget {
                mpris_player: "firefox".to_string(),
                pipewire_target: "firefox".to_string(),
            }
        );

        let cmd: IpcCommand = serde_json::from_str(r#"{"cmd":"verify_index"}"#).expect("verify");
        assert_eq!(cmd, IpcCommand::VerifyIndex);

        let cmd: IpcCommand =
            serde_json::from_str(r#"{"cmd":"set_enrichment","enabled":true}"#).expect("enrichment");
        assert_eq!(cmd, IpcCommand::SetEnrichment { enabled: true });

        let cmd: IpcCommand =
            serde_json::from_str(r#"{"cmd":"set_enrichment_providers","deezer_itunes":true}"#)
                .expect("enrichment providers");
        assert_eq!(
            cmd,
            IpcCommand::SetEnrichmentProviders {
                musicbrainz: None,
                lrclib: None,
                deezer_itunes: Some(true),
            }
        );

        let cmd: IpcCommand = serde_json::from_str(
            r#"{"cmd":"set_output_format","format":"opus","bitrate_kbps":192}"#,
        )
        .expect("parse set_output_format");
        assert_eq!(
            cmd,
            IpcCommand::SetOutputFormat {
                format: OutputFormat::Opus,
                bitrate_kbps: Some(192),
            }
        );

        let cmd: IpcCommand =
            serde_json::from_str(r#"{"cmd":"set_track_end_grace","track_end_grace_ms":0}"#)
                .expect("parse set_track_end_grace");
        assert_eq!(
            cmd,
            IpcCommand::SetTrackEndGrace {
                track_end_grace_ms: 0,
            }
        );

        let cmd: IpcCommand = serde_json::from_str(r#"{"cmd":"set_pre_roll","pre_roll_ms":1500}"#)
            .expect("parse set_pre_roll");
        assert_eq!(cmd, IpcCommand::SetPreRoll { pre_roll_ms: 1500 });

        assert_eq!(
            serde_json::from_str::<IpcCommand>(
                r#"{"cmd":"set_spool","spool_dir":"/var/spool","threshold_mib":0}"#
            )
            .expect("parse set_spool"),
            IpcCommand::SetSpool {
                spool_dir: Some(Some("/var/spool".to_string())),
                threshold_mib: Some(0),
            }
        );
        assert_eq!(
            serde_json::from_str::<IpcCommand>(r#"{"cmd":"set_spool","spool_dir":null}"#)
                .expect("parse set_spool null"),
            IpcCommand::SetSpool {
                spool_dir: Some(None),
                threshold_mib: None,
            }
        );
        assert_eq!(
            serde_json::from_str::<IpcCommand>(r#"{"cmd":"set_spool"}"#)
                .expect("parse set_spool empty"),
            IpcCommand::SetSpool {
                spool_dir: None,
                threshold_mib: None,
            }
        );
        let cmd: IpcCommand =
            serde_json::from_str(r#"{"cmd":"set_output_dir","output_dir":"~/Music/New"}"#)
                .expect("parse set_output_dir");
        assert_eq!(
            cmd,
            IpcCommand::SetOutputDir {
                output_dir: "~/Music/New".to_string(),
            }
        );

        let cmd: IpcCommand = serde_json::from_str(r#"{"cmd":"set_language","language":"de"}"#)
            .expect("parse set_language");
        assert_eq!(
            cmd,
            IpcCommand::SetLanguage {
                language: Some("de".to_string()),
            }
        );

        let cmd: IpcCommand = serde_json::from_str(r#"{"cmd":"set_language","language":null}"#)
            .expect("parse set_language null");
        assert_eq!(cmd, IpcCommand::SetLanguage { language: None });

        // Legacy backwards-compatible manual recording commands (no extra fields)
        let cmd: IpcCommand = serde_json::from_str(r#"{"cmd":"start_manual_recording"}"#)
            .expect("parse legacy start_manual_recording");
        assert_eq!(
            cmd,
            IpcCommand::StartManualRecording {
                targets: Vec::new(),
                layout: None,
                title: None,
            }
        );

        let cmd: IpcCommand = serde_json::from_str(
            r#"{"cmd":"start_manual_recording","targets":["alsa_output.pci","alsa_input.usb"],"layout":"multi_track","title":"Session Notes"}"#,
        )
        .expect("parse extended start_manual_recording");
        assert_eq!(
            cmd,
            IpcCommand::StartManualRecording {
                targets: vec!["alsa_output.pci".to_string(), "alsa_input.usb".to_string(),],
                layout: Some(MultiStreamLayout::MultiTrack),
                title: Some("Session Notes".to_string()),
            }
        );

        let cmd: IpcCommand = serde_json::from_str(r#"{"cmd":"stop_manual_recording"}"#)
            .expect("parse stop_manual_recording");
        assert_eq!(cmd, IpcCommand::StopManualRecording);

        let cmd: IpcCommand = serde_json::from_str(r#"{"cmd":"cancel_manual_recording"}"#)
            .expect("parse cancel_manual_recording");
        assert_eq!(cmd, IpcCommand::CancelManualRecording);

        let cmd: IpcCommand = serde_json::from_str(r#"{"cmd":"toggle_manual_recording"}"#)
            .expect("parse legacy toggle_manual_recording");
        assert_eq!(
            cmd,
            IpcCommand::ToggleManualRecording {
                targets: Vec::new(),
                layout: None,
                title: None,
            }
        );

        let cmd: IpcCommand = serde_json::from_str(
            r#"{"cmd":"toggle_manual_recording","targets":["mic"],"layout":"mix_down","title":"Quick Note"}"#,
        )
        .expect("parse extended toggle_manual_recording");
        assert_eq!(
            cmd,
            IpcCommand::ToggleManualRecording {
                targets: vec!["mic".to_string()],
                layout: Some(MultiStreamLayout::MixDown),
                title: Some("Quick Note".to_string()),
            }
        );

        let cmd: IpcCommand = serde_json::from_str(
            r#"{"cmd":"set_manual_targets","targets":["sink","mic"],"layout":"separate_channels"}"#,
        )
        .expect("parse set_manual_targets with layout");
        assert_eq!(
            cmd,
            IpcCommand::SetManualTargets {
                targets: vec!["sink".to_string(), "mic".to_string()],
                layout: Some(MultiStreamLayout::SeparateChannels),
            }
        );

        let cmd: IpcCommand =
            serde_json::from_str(r#"{"cmd":"set_manual_targets","targets":["sink"]}"#)
                .expect("parse set_manual_targets without layout");
        assert_eq!(
            cmd,
            IpcCommand::SetManualTargets {
                targets: vec!["sink".to_string()],
                layout: None,
            }
        );

        // Explicit JSON null for targets degrades cleanly to empty Vec
        let cmd: IpcCommand = serde_json::from_str(
            r#"{"cmd":"start_manual_recording","targets":null,"layout":null,"title":null}"#,
        )
        .expect("parse start_manual_recording with null targets");
        assert_eq!(
            cmd,
            IpcCommand::StartManualRecording {
                targets: Vec::new(),
                layout: None,
                title: None,
            }
        );
        let cmd: IpcCommand =
            serde_json::from_str(r#"{"cmd":"toggle_manual_recording","targets":null}"#)
                .expect("parse toggle_manual_recording with null targets");
        assert_eq!(
            cmd,
            IpcCommand::ToggleManualRecording {
                targets: Vec::new(),
                layout: None,
                title: None,
            }
        );
        let cmd: IpcCommand =
            serde_json::from_str(r#"{"cmd":"set_manual_targets","targets":null}"#)
                .expect("parse set_manual_targets with null targets");
        assert_eq!(
            cmd,
            IpcCommand::SetManualTargets {
                targets: Vec::new(),
                layout: None,
            }
        );

        let cmd: IpcCommand =
            serde_json::from_str(r#"{"cmd":"set_bit_exact_strict","enabled":true}"#)
                .expect("parse set_bit_exact_strict true");
        assert_eq!(cmd, IpcCommand::SetBitExactStrict { enabled: true });

        let cmd: IpcCommand =
            serde_json::from_str(r#"{"cmd":"set_bit_exact_strict","enabled":false}"#)
                .expect("parse set_bit_exact_strict false");
        assert_eq!(cmd, IpcCommand::SetBitExactStrict { enabled: false });

        let cmd: IpcCommand =
            serde_json::from_str(r#"{"cmd":"set_silence_detection","enabled":true}"#)
                .expect("parse set_silence_detection true");
        assert_eq!(cmd, IpcCommand::SetSilenceDetection { enabled: true });

        let cmd: IpcCommand =
            serde_json::from_str(r#"{"cmd":"set_silence_detection","enabled":false}"#)
                .expect("parse set_silence_detection false");
        assert_eq!(cmd, IpcCommand::SetSilenceDetection { enabled: false });

        let cmd: IpcCommand = serde_json::from_str(r#"{"cmd":"set_auto_follow","enabled":true}"#)
            .expect("parse set_auto_follow without allowlist");
        assert_eq!(
            cmd,
            IpcCommand::SetAutoFollow {
                enabled: true,
                allowlist: None,
            }
        );

        let cmd: IpcCommand = serde_json::from_str(
            r#"{"cmd":"set_auto_follow","enabled":true,"allowlist":["firefox","vlc"]}"#,
        )
        .expect("parse set_auto_follow with allowlist");
        assert_eq!(
            cmd,
            IpcCommand::SetAutoFollow {
                enabled: true,
                allowlist: Some(vec!["firefox".to_string(), "vlc".to_string()]),
            }
        );

        let cmd: IpcCommand =
            serde_json::from_str(r#"{"cmd":"set_auto_follow","enabled":false,"allowlist":[]}"#)
                .expect("parse set_auto_follow clearing allowlist");
        assert_eq!(
            cmd,
            IpcCommand::SetAutoFollow {
                enabled: false,
                allowlist: Some(Vec::new()),
            }
        );

        let cmd: IpcCommand =
            serde_json::from_str(r#"{"cmd":"get_snapshot"}"#).expect("parse get_snapshot");
        assert_eq!(cmd, IpcCommand::GetSnapshot);
        assert_eq!(
            serde_json::to_string(&IpcCommand::GetSnapshot).unwrap(),
            r#"{"cmd":"get_snapshot"}"#
        );
    }

    #[test]
    fn manual_track_state_reports_recording_even_when_auto_paused() {
        let meta = crate::mpris::TrackMetadata::manual_fallback("Blue Yeti", 1_700_000_000);
        let spec = crate::audio::PcmSpec::new(96_000, 2, crate::audio::SampleFormat::S24);
        let session = RecordingSession::new_manual(
            meta,
            false,
            spec,
            BitExactStatus::Verified,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
        );
        let state = IpcTrackState::from_session(&session, false, true, true, true, true);
        assert!(state.manual);
        assert_eq!(state.status, IpcTrackStatus::Recording);
        assert_eq!(state.reason, None);
        assert_eq!(state.sample_rate, 96_000);
        assert_eq!(state.channels, 2);
        assert_eq!(state.bit_depth, 24);
        assert_eq!(state.bit_exact, BitExactStatus::Verified);
        assert!(!state.stream_silent);
        assert_eq!(state.silent_ms, 0);
        assert!(state.sources.is_empty());
        assert_eq!(state.layout, None);

        // Multi-stream manual session exposes sources & layout
        let sources = vec![
            ChannelSource {
                target: "alsa_output.pci".to_string(),
                node_id: 42,
                serial: 100,
                display_name: "System Output".to_string(),
                media_class: "Audio/Sink".to_string(),
                channel_indices: vec![0, 1],
                channel_names: vec!["FL".into(), "FR".into()],
            },
            ChannelSource {
                target: "alsa_input.usb".to_string(),
                node_id: 130,
                serial: 200,
                display_name: "USB Mic".to_string(),
                media_class: "Audio/Source".to_string(),
                channel_indices: vec![2],
                channel_names: vec!["MONO".into()],
            },
        ];
        let multi_spec = crate::audio::PcmSpec::new(48_000, 3, crate::audio::SampleFormat::S24);
        let multi_meta = crate::mpris::TrackMetadata::manual_fallback("Session", 1_700_000_001);
        let multi_session = RecordingSession::new_manual_multi(
            multi_meta,
            false,
            true,
            multi_spec,
            BitExactStatus::Unverified,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
            sources,
            Some(MultiStreamLayout::SeparateChannels),
        );
        let multi_state =
            IpcTrackState::from_session(&multi_session, false, false, true, true, true);
        assert_eq!(multi_state.channels, 3);
        assert_eq!(
            multi_state.layout,
            Some(MultiStreamLayout::SeparateChannels)
        );
        assert_eq!(multi_state.sources.len(), 2);
        assert_eq!(multi_state.sources[0].name, "System Output");
        assert_eq!(multi_state.sources[0].channels, vec![0, 1]);
        assert_eq!(multi_state.sources[1].name, "USB Mic");
        assert_eq!(multi_state.sources[1].channels, vec![2]);
    }

    #[test]
    fn serializes_snapshot_and_saved_events_as_tagged_json() {
        let ev = IpcEvent::IndexVerified {
            removed: 2,
            remaining: 15,
        };
        let json = serde_json::to_string(&ev).unwrap();
        assert!(json.contains(r#""type":"index_verified""#));
        assert!(json.contains(r#""removed":2"#));
        assert!(json.contains(r#""remaining":15"#));

        let meta = crate::mpris::TrackMetadata::manual_fallback("Muted Mic", 1_700_000_000);
        let spec = crate::audio::PcmSpec::new(48_000, 2, crate::audio::SampleFormat::S16);
        let mut silent_manual = RecordingSession::new_manual(
            meta,
            false,
            spec.clone(),
            BitExactStatus::Verified,
            crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
        );
        // Push 2.5 seconds of digital silence
        silent_manual.push_bytes(&vec![0u8; 48_000 * 5 / 2 * spec.bytes_per_frame()]);
        let suppressed_state =
            IpcTrackState::from_session(&silent_manual, false, true, true, true, false);
        assert!(!suppressed_state.stream_silent);
        assert_eq!(suppressed_state.silent_ms, 0);

        let track_state =
            IpcTrackState::from_session(&silent_manual, false, true, true, true, true);
        assert!(track_state.stream_silent);
        assert_eq!(track_state.silent_ms, 2500);

        let snap = IpcEvent::Snapshot {
            capabilities: IPC_CAPABILITIES.iter().map(|s| (*s).to_string()).collect(),
            recording_enabled: true,
            manual_recording: true,
            manual_targets: vec!["alsa_output.pci".to_string(), "alsa_input.usb".to_string()],
            manual_layout: MultiStreamLayout::MultiTrack,
            capturing: true,
            output_dir: "/tmp".to_string(),
            output_format: OutputFormat::Flac,
            bitrate_kbps: 320,
            mpris_player: "vlc".to_string(),
            pipewire_target: "vlc".to_string(),
            auto_follow_enabled: true,
            auto_follow_allowlist: vec!["firefox".to_string(), "vlc".to_string()],
            active_mpris_player: Some("firefox.instance_1_23".to_string()),
            enforce_unity_volume: true,
            bit_exact_strict: true,
            bit_exact_status: Some(BitExactStatus::ClockResampled {
                source_rate: 44_100,
                graph_rate: 48_000,
            }),
            bit_exact_detail: Some("add 44100 to allowed-rates".to_string()),
            silence_detection_enabled: true,
            track_end_grace_ms: 3000,
            pre_roll_ms: 1500,
            spool_dir: None,
            spool_threshold_mib: 64,
            language: "en".to_string(),
            enrichment_enabled: false,
            musicbrainz: true,
            lrclib: true,
            deezer_itunes: false,
            player: None,
            pw_node: None,
            virtual_sink: IpcVirtualSinkState {
                enabled: false,
                active: false,
                sink_name: "cap".to_string(),
                playback_name: "play".to_string(),
                playback_node_name: "cap.playback".to_string(),
                routed: false,
            },
            track: Some(track_state),
            index_count: 0,
        };
        let val = serde_json::to_value(&snap).unwrap();
        assert_eq!(val["type"], "snapshot");
        assert_eq!(
            val["capabilities"],
            serde_json::json!([
                "bit_exact",
                "silence_detection",
                "multi_stream",
                "split_recording",
                "level_meter",
                "disk_spool",
                "auto_follow",
                "unix_socket"
            ])
        );
        assert_eq!(val["auto_follow_enabled"], true);
        assert_eq!(
            val["auto_follow_allowlist"],
            serde_json::json!(["firefox", "vlc"])
        );
        assert_eq!(val["active_mpris_player"], "firefox.instance_1_23");
        assert_eq!(
            val["manual_targets"],
            serde_json::json!(["alsa_output.pci", "alsa_input.usb"])
        );
        assert_eq!(val["manual_layout"], "multi_track");
        assert_eq!(val["bit_exact_strict"], true);
        assert_eq!(val["silence_detection_enabled"], true);
        assert!(val["spool_dir"].is_null());
        assert_eq!(val["spool_threshold_mib"], 64);
        assert_eq!(
            val["bit_exact_status"],
            serde_json::json!({"clock_resampled": {"source_rate": 44100, "graph_rate": 48000}})
        );
        assert_eq!(val["bit_exact_detail"], "add 44100 to allowed-rates");
        assert_eq!(val["track"]["stream_silent"], true);
        assert_eq!(val["track"]["silent_ms"], 2500);
        let silent_frames = 48_000 * 5 / 2;
        assert_eq!(
            val["track"]["spool_bytes"],
            silent_frames * spec.bytes_per_frame()
        );

        let node = PipeWireNode {
            id: 77,
            serial: 188,
            node_name: "Amberol".to_string(),
            app_name: "Amberol".to_string(),
            binary_name: "amberol".to_string(),
            media_name: "Amberol".to_string(),
            media_class: "Stream/Output/Audio".to_string(),
            pid: None,
            state: crate::pipewire::NodeState::Running,
            native_rate: Some(96_000),
            native_channels: Some(2),
            native_format: Some("S24LE".to_string()),
            channel_positions: vec!["FL".to_string(), "FR".to_string()],
            channel_volumes: vec![1.0, 1.0],
            mute: false,
        };
        let ipc_node = serde_json::to_value(IpcNodeState::from(&node)).unwrap();
        assert_eq!(ipc_node["state"], "running");
        assert_eq!(ipc_node["sample_rate"], 96_000);
        assert_eq!(ipc_node["channels"], 2);
        assert_eq!(ipc_node["native_format"], "S24LE");
    }

    #[test]
    fn split_recording_command_and_event_shapes() {
        let cmd: IpcCommand = serde_json::from_str(
            r#"{"cmd":"split_recording","file_path":"/r/a.flac","mixdown":true}"#,
        )
        .unwrap();
        assert_eq!(
            cmd,
            IpcCommand::SplitRecording {
                file_path: "/r/a.flac".into(),
                mixdown: true
            }
        );
        let cmd: IpcCommand =
            serde_json::from_str(r#"{"cmd":"split_recording","file_path":"/r/a.flac"}"#).unwrap();
        assert!(matches!(
            cmd,
            IpcCommand::SplitRecording { mixdown: false, .. }
        ));
        assert!(serde_json::from_str::<IpcCommand>(r#"{"cmd":"split_recording"}"#).is_err());

        let ev = serde_json::to_value(IpcEvent::RecordingSplit {
            source_path: "/r/a.flac".into(),
            outputs: vec!["/r/a - Mic.flac".into()],
        })
        .unwrap();
        assert_eq!(
            ev,
            serde_json::json!({
                "type": "recording_split",
                "source_path": "/r/a.flac",
                "outputs": ["/r/a - Mic.flac"]
            })
        );
        assert!(IPC_CAPABILITIES.contains(&"split_recording"));

        // Recent entries carry `sources` only for multi-stream takes.
        let mut entry = RecordedEntry {
            track_id: "t".into(),
            canonical_key: "k".into(),
            title: "Session".into(),
            artist: String::new(),
            album: String::new(),
            file_path: "/r/a.flac".into(),
            recorded_at_unix: 1,
            duration_ms: 2,
            enrichment: None,
            sources: Vec::new(),
            manual: false,
        };
        let single = serde_json::to_value(IpcRecordedEntry::from(&entry)).unwrap();
        assert!(single.get("sources").is_none());
        entry.sources = vec!["System Output".into(), "USB Microphone".into()];
        let multi = serde_json::to_value(IpcRecordedEntry::from(&entry)).unwrap();
        assert_eq!(
            multi["sources"],
            serde_json::json!(["System Output", "USB Microphone"])
        );
    }

    #[test]
    fn parses_set_level_meter_and_serializes_audio_levels() {
        let cmd: IpcCommand =
            serde_json::from_str(r#"{"cmd":"set_level_meter","enabled":true}"#).unwrap();
        assert_eq!(
            cmd,
            IpcCommand::SetLevelMeter {
                enabled: true,
                interval_ms: None
            }
        );
        let cmd: IpcCommand =
            serde_json::from_str(r#"{"cmd":"set_level_meter","enabled":false,"interval_ms":100}"#)
                .unwrap();
        assert_eq!(
            cmd,
            IpcCommand::SetLevelMeter {
                enabled: false,
                interval_ms: Some(100)
            }
        );

        // 3 channels: stereo output (audible) + mono mic (silent).
        let spec = crate::audio::PcmSpec::new(48_000, 3, crate::audio::SampleFormat::S16);
        let pcm = crate::audio::PcmBuffer::from_i16_samples(48_000, 3, &[16_384, -16_384, 0]);
        let mut meter = LevelMeter::default();
        meter.analyze_chunk(pcm.as_bytes(), &spec);
        let source = |name: &str, channel_indices: Vec<u16>| ChannelSource {
            target: name.to_string(),
            node_id: 1,
            serial: 1,
            display_name: name.to_string(),
            media_class: "Audio/Sink".to_string(),
            channel_indices,
            channel_names: Vec::new(),
        };
        let sources = [source("Output", vec![0, 1]), source("Mic", vec![2])];
        let ev = IpcEvent::audio_levels(&meter, &sources, -60.0, std::time::Instant::now());
        let json = serde_json::to_value(&ev).unwrap();
        assert_eq!(json["type"], "audio_levels");
        assert_eq!(json["clipping"], false);
        assert_eq!(json["channels"].as_array().unwrap().len(), 3);
        assert_eq!(json["channels"][2]["index"], 2);
        assert_eq!(json["channels"][2]["peak_dbfs"], -120.0);
        assert_eq!(json["channels"][2]["peak_hold_dbfs"], -120.0);
        assert_eq!(json["peak_hold_dbfs"], json["peak_dbfs"]);
        assert_eq!(
            json["sources"][0]["peak_hold_dbfs"],
            json["sources"][0]["peak_dbfs"]
        );
        assert_eq!(json["sources"][0]["name"], "Output");
        assert_eq!(json["sources"][0]["silent"], false);
        assert!(json["sources"][0]["peak_dbfs"].as_f64().unwrap() > -7.0);
        assert_eq!(json["sources"][1]["silent"], true);

        // Next window is silent: peaks fall to the floor, peak hold keeps the -6 dBFS output peak.
        let now = std::time::Instant::now();
        meter.next_window(now);
        let silence = crate::audio::PcmBuffer::from_i16_samples(48_000, 3, &[0, 0, 0]);
        meter.analyze_chunk(silence.as_bytes(), &spec);
        let json =
            serde_json::to_value(IpcEvent::audio_levels(&meter, &sources, -60.0, now)).unwrap();
        assert_eq!(json["peak_dbfs"], -120.0);
        assert!(json["peak_hold_dbfs"].as_f64().unwrap() > -7.0);
        assert!(json["channels"][0]["peak_hold_dbfs"].as_f64().unwrap() > -7.0);
        assert_eq!(json["sources"][0]["peak_dbfs"], -120.0);
        assert!(json["sources"][0]["peak_hold_dbfs"].as_f64().unwrap() > -7.0);
        assert_eq!(json["sources"][1]["peak_hold_dbfs"], -120.0);

        let idle =
            serde_json::to_value(IpcEvent::idle_audio_levels(2, &["Mic".to_string()])).unwrap();
        assert_eq!(idle["peak_dbfs"], -120.0);
        assert_eq!(idle["peak_hold_dbfs"], -120.0);
        assert_eq!(idle["channels"][1]["rms_dbfs"], -120.0);
        assert_eq!(idle["channels"][1]["peak_hold_dbfs"], -120.0);
        assert_eq!(
            idle["sources"],
            serde_json::json!([{"name":"Mic","peak_dbfs":-120.0,"peak_hold_dbfs":-120.0,
                "rms_dbfs":-120.0,"clipping":false,"silent":true}])
        );
    }

    fn sample_snapshot(recording_enabled: bool, index_count: usize) -> IpcEvent {
        IpcEvent::Snapshot {
            capabilities: IPC_CAPABILITIES.iter().map(|s| (*s).to_string()).collect(),
            recording_enabled,
            manual_recording: false,
            manual_targets: Vec::new(),
            manual_layout: MultiStreamLayout::SeparateChannels,
            capturing: false,
            output_dir: "/tmp/out".to_string(),
            output_format: OutputFormat::Flac,
            bitrate_kbps: 320,
            mpris_player: "vlc".to_string(),
            pipewire_target: "vlc".to_string(),
            auto_follow_enabled: false,
            auto_follow_allowlist: Vec::new(),
            active_mpris_player: None,
            enforce_unity_volume: true,
            bit_exact_strict: false,
            bit_exact_status: None,
            bit_exact_detail: None,
            silence_detection_enabled: true,
            track_end_grace_ms: 3000,
            pre_roll_ms: 0,
            spool_dir: None,
            spool_threshold_mib: 64,
            language: "en".to_string(),
            enrichment_enabled: false,
            musicbrainz: true,
            lrclib: true,
            deezer_itunes: false,
            player: None,
            pw_node: None,
            virtual_sink: IpcVirtualSinkState {
                enabled: false,
                active: false,
                sink_name: "cap".to_string(),
                playback_name: "play".to_string(),
                playback_node_name: "cap.playback".to_string(),
                routed: false,
            },
            track: None,
            index_count,
        }
    }

    async fn read_json_line(
        reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
    ) -> serde_json::Value {
        let mut line = String::new();
        let n = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            reader.read_line(&mut line),
        )
        .await
        .expect("timed out reading IPC line")
        .expect("read IPC line");
        assert!(n > 0, "unexpected EOF on IPC socket");
        serde_json::from_str(line.trim()).expect("valid JSON line")
    }

    #[tokio::test]
    async fn unix_socket_multi_client_fanout_cached_snapshot_and_disconnect() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("nested").join("pipewire-recorder.sock");

        let (emitter, mut cmd_rx, handle) = spawn_ipc_server(false, Some(sock_path.clone()))
            .await
            .expect("spawn unix socket IPC server");
        assert_eq!(handle.socket_path(), Some(sock_path.as_path()));

        // Verify 0700 parent directory and 0600 socket permissions on Unix
        #[cfg(unix)]
        {
            let parent_mode = std::fs::symlink_metadata(sock_path.parent().unwrap())
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(parent_mode, 0o700);

            let mode = std::fs::symlink_metadata(&sock_path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
        assert!(!emitter.has_subscribers());

        // Connect Client A and Client B before first snapshot
        let (a_read, a_write) = UnixStream::connect(&sock_path).await.unwrap().into_split();
        let (b_read, mut b_write) = UnixStream::connect(&sock_path).await.unwrap().into_split();
        let mut a_reader = BufReader::new(a_read);
        let mut b_reader = BufReader::new(b_read);

        // Wait until both clients are subscribed
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while emitter.broadcast_tx.receiver_count() < 2 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("both clients subscribed");
        assert!(emitter.has_subscribers());

        emitter.emit(sample_snapshot(true, 1));
        let snap_a = read_json_line(&mut a_reader).await;
        let snap_b = read_json_line(&mut b_reader).await;
        assert_eq!(snap_a["type"], "snapshot");
        assert_eq!(snap_a["recording_enabled"], true);
        assert_eq!(snap_a, snap_b);

        // Broadcast TrackSaved to both clients
        emitter.emit(IpcEvent::TrackSaved {
            entry: IpcRecordedEntry {
                track_id: "id-1".into(),
                title: "Song".into(),
                artist: "Artist".into(),
                album: "Album".into(),
                file_path: "/tmp/out/song.flac".into(),
                recorded_at_unix: 1_700_000_000,
                duration_ms: 180_000,
                sources: Vec::new(),
            },
            index_count: 2,
        });
        let saved_a = read_json_line(&mut a_reader).await;
        let saved_b = read_json_line(&mut b_reader).await;
        assert_eq!(saved_a["type"], "track_saved");
        assert_eq!(saved_a["index_count"], 2);
        assert_eq!(saved_a, saved_b);

        // Client B sends commands -> daemon receives them with ClientId and per-client reply_tx
        b_write
            .write_all(b"{\"cmd\":\"set_enabled\",\"enabled\":false}\n{\"cmd\":\"get_snapshot\"}\n")
            .await
            .unwrap();
        b_write.flush().await.unwrap();
        let msg1 = tokio::time::timeout(std::time::Duration::from_secs(2), cmd_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let msg2 = tokio::time::timeout(std::time::Duration::from_secs(2), cmd_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let (client_b_id, reply_tx_b) = match msg1 {
            IncomingIpc::Command {
                client_id,
                cmd,
                reply_tx,
            } => {
                assert_eq!(cmd, IpcCommand::SetEnabled { enabled: false });
                assert!(reply_tx.is_some());
                (client_id, reply_tx)
            }
            other => panic!("expected Command, got {other:?}"),
        };
        assert!(matches!(
            msg2,
            IncomingIpc::Command {
                client_id,
                cmd: IpcCommand::GetSnapshot,
                ..
            } if client_id == client_b_id
        ));

        // Scoped error and direct query replies go ONLY to Client B, never to Client A
        let scoped_b = emitter.scoped_for_client(reply_tx_b);
        scoped_b.emit_error("only for client B");
        let err_b = read_json_line(&mut b_reader).await;
        assert_eq!(err_b["type"], "error");
        assert_eq!(err_b["message"], "only for client B");

        scoped_b.emit_direct(IpcEvent::RecentTracks {
            entries: Vec::new(),
            total: 9,
        });
        let recent_b = read_json_line(&mut b_reader).await;
        assert_eq!(recent_b["type"], "recent_tracks");
        assert_eq!(recent_b["total"], 9);

        // Emit a broadcast event and verify Client A receives it directly (not Client B's direct replies)
        emitter.emit(IpcEvent::IndexVerified {
            removed: 0,
            remaining: 9,
        });
        let verified_a = read_json_line(&mut a_reader).await;
        let verified_b = read_json_line(&mut b_reader).await;
        assert_eq!(verified_a["type"], "index_verified");
        assert_eq!(verified_a, verified_b);

        // Disconnect Client A -> daemon gets ClientDisconnected (NOT Shutdown) and Client B stays alive
        drop(a_reader);
        drop(a_write);
        let disc = tokio::time::timeout(std::time::Duration::from_secs(2), cmd_rx.recv())
            .await
            .expect("client A full close should notify ClientDisconnected promptly")
            .unwrap();
        assert!(matches!(
            disc,
            IncomingIpc::ClientDisconnected { client_id } if client_id != client_b_id
        ));
        assert!(
            cmd_rx.try_recv().is_err(),
            "client disconnect must not trigger daemon shutdown"
        );

        // Update cached snapshot and verify Client B sees it
        emitter.emit(sample_snapshot(false, 2));
        let snap_b2 = read_json_line(&mut b_reader).await;
        assert_eq!(snap_b2["type"], "snapshot");
        assert_eq!(snap_b2["recording_enabled"], false);
        assert_eq!(snap_b2["index_count"], 2);

        // Newly connected Client C immediately receives cached latest Snapshot
        let (c_read, c_write) = UnixStream::connect(&sock_path).await.unwrap().into_split();
        let mut c_reader = BufReader::new(c_read);
        let snap_c = read_json_line(&mut c_reader).await;
        assert_eq!(snap_c["type"], "snapshot");
        assert_eq!(snap_c["recording_enabled"], false);
        assert_eq!(snap_c["index_count"], 2);

        // Closing all remaining clients drops subscriber count to 0
        drop(b_reader);
        drop(b_write);
        drop(c_reader);
        drop(c_write);
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while emitter.has_subscribers() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("all disconnected clients should be cleaned up");

        // Dropping handle unlinks the socket cleanly
        drop(handle);
        assert!(!sock_path.exists());
    }

    #[tokio::test]
    async fn unix_socket_half_close_shut_wr_still_receives_response() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("half-close.sock");
        let (emitter, mut cmd_rx, _handle) = spawn_ipc_server(false, Some(sock_path.clone()))
            .await
            .unwrap();

        let (read_half, mut write_half) =
            UnixStream::connect(&sock_path).await.unwrap().into_split();
        let mut reader = BufReader::new(read_half);

        // Send a command and immediately half-close our write side (SHUT_WR)
        write_half
            .write_all(b"{\"cmd\":\"get_snapshot\"}\n")
            .await
            .unwrap();
        write_half.flush().await.unwrap();
        write_half.shutdown().await.unwrap();

        // Daemon receives GetSnapshot and emits a fresh Snapshot AFTER client sent SHUT_WR
        let incoming = tokio::time::timeout(std::time::Duration::from_secs(2), cmd_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            incoming,
            IncomingIpc::Command {
                cmd: IpcCommand::GetSnapshot,
                ..
            }
        ));
        emitter.emit(sample_snapshot(true, 42));

        // Client's read half must still receive the snapshot!
        let snap = read_json_line(&mut reader).await;
        assert_eq!(snap["type"], "snapshot");
        assert_eq!(snap["index_count"], 42);

        // Dropping the remaining read half triggers clean disconnect cleanup!
        drop(reader);
        drop(write_half);
        let disc = tokio::time::timeout(std::time::Duration::from_secs(2), cmd_rx.recv())
            .await
            .expect("closing half-closed client's read half should notify ClientDisconnected")
            .unwrap();
        assert!(matches!(disc, IncomingIpc::ClientDisconnected { .. }));
    }

    #[tokio::test]
    async fn unix_socket_stale_active_collision_and_non_socket_protection() {
        let dir = tempfile::tempdir().unwrap();

        // 1. Stale socket: bind a listener, drop it without unlinking -> server unlinks & binds cleanly
        let stale_path = dir.path().join("stale.sock");
        {
            let _listener = std::os::unix::net::UnixListener::bind(&stale_path).unwrap();
        }
        assert!(stale_path.exists());
        let (_em1, _rx1, handle1) = spawn_ipc_server(false, Some(stale_path.clone()))
            .await
            .expect("stale socket should be replaced");
        assert!(stale_path.exists());

        // 2. Active daemon collision: second bind fails clearly WITHOUT unlinking the active socket
        let err = spawn_ipc_server(false, Some(stale_path.clone()))
            .await
            .err()
            .expect("active socket should reject second daemon");
        assert!(
            err.to_string().contains("already listening"),
            "unexpected error: {err:#}"
        );
        assert!(stale_path.exists(), "active socket must not be unlinked");
        // Verify first daemon is still accepting connections
        assert!(UnixStream::connect(&stale_path).await.is_ok());
        drop(handle1);
        assert!(!stale_path.exists());

        // 3. Non-socket file: refuses to bind and leaves the regular file untouched
        let regular_path = dir.path().join("not-a-socket");
        std::fs::write(&regular_path, "important data").unwrap();
        let err = spawn_ipc_server(false, Some(regular_path.clone()))
            .await
            .err()
            .expect("regular file must not be overwritten");
        assert!(
            err.to_string().contains("not a Unix domain socket"),
            "unexpected error: {err:#}"
        );
        assert_eq!(
            std::fs::read_to_string(&regular_path).unwrap(),
            "important data"
        );

        // 4. Symlink parent directory: rejected
        #[cfg(unix)]
        {
            let real_dir = dir.path().join("real-dir");
            std::fs::create_dir(&real_dir).unwrap();
            let link_dir = dir.path().join("link-dir");
            std::os::unix::fs::symlink(&real_dir, &link_dir).unwrap();
            let err = spawn_ipc_server(false, Some(link_dir.join("daemon.sock")))
                .await
                .err()
                .expect("symlink parent directory must be rejected");
            assert!(
                err.to_string().contains("must not be a symlink"),
                "unexpected error: {err:#}"
            );
        }
    }

    #[tokio::test]
    async fn unix_socket_lagged_subscriber_skips_and_continues() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("lag.sock");
        let (emitter, _cmd_rx, _handle) =
            spawn_ipc_server_with_capacity(false, Some(sock_path.clone()), 4)
                .await
                .unwrap();

        // Cache a sentinel snapshot so we can deterministically prove the client is subscribed
        emitter.emit(sample_snapshot(true, 1));
        let (read_half, _write_half) = UnixStream::connect(&sock_path).await.unwrap().into_split();
        let mut reader = BufReader::new(read_half);
        let sentinel = read_json_line(&mut reader).await;
        assert_eq!(sentinel["type"], "snapshot");
        assert_eq!(sentinel["index_count"], 1);

        // Synchronously burst 20 events (> capacity 4) before yielding, guaranteeing ring overflow
        for i in 0..20 {
            emitter.emit(IpcEvent::IndexVerified {
                removed: i,
                remaining: 100 + i,
            });
        }
        // Emit a final marker snapshot after the burst
        emitter.emit(sample_snapshot(true, 999));

        // Client should skip lagged messages cleanly and still reach the final snapshot
        let mut saw_final_snapshot = false;
        let mut received_index_events = 0usize;
        for _ in 0..25 {
            let val = read_json_line(&mut reader).await;
            if val["type"] == "index_verified" {
                received_index_events += 1;
            } else if val["type"] == "snapshot" && val["index_count"] == 999 {
                saw_final_snapshot = true;
                break;
            }
        }
        assert!(
            received_index_events < 20,
            "expected broadcast lag to drop some burst events, got {received_index_events}"
        );
        assert!(
            saw_final_snapshot,
            "lagged client should recover and receive subsequent events"
        );
    }

    #[test]
    fn scoped_emit_error_falls_back_to_broadcast_when_direct_client_disconnected() {
        let emitter = IpcEmitter::new();
        let mut broadcast_rx = emitter.subscribe();
        let (direct_tx, direct_rx) = mpsc::unbounded_channel();
        let scoped = emitter.scoped_for_client(Some(direct_tx));

        // While direct client is alive, error goes only to it (not broadcast).
        scoped.emit_error("only direct");
        assert!(broadcast_rx.try_recv().is_err());
        drop(direct_rx);

        // Once the direct client disconnects, late errors fall back to broadcast.
        scoped.emit_error("late background failure");
        let line = broadcast_rx
            .try_recv()
            .expect("error should broadcast when direct client is gone");
        let val: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(val["type"], "error");
        assert_eq!(val["message"], "late background failure");

        // Direct query events also target only the scoped client and fall back when cleared.
        let (direct_tx2, mut direct_rx2) = mpsc::unbounded_channel();
        let scoped2 = emitter.scoped_for_client(Some(direct_tx2));
        scoped2.emit_direct(IpcEvent::Streams {
            mpris_players: Vec::new(),
            pipewire_nodes: Vec::new(),
        });
        assert!(broadcast_rx.try_recv().is_err());
        let direct_line = direct_rx2
            .try_recv()
            .expect("direct query reply should arrive on scoped channel");
        let val: serde_json::Value = serde_json::from_str(&direct_line).unwrap();
        assert_eq!(val["type"], "streams");

        // Clearing direct_tx via scoped_for_client(None) broadcasts immediately.
        let (live_tx, mut live_rx) = mpsc::unbounded_channel();
        let cleared = emitter
            .scoped_for_client(Some(live_tx))
            .scoped_for_client(None);
        cleared.emit_error("broadcast save failure");
        assert!(live_rx.try_recv().is_err());
        let line = broadcast_rx
            .try_recv()
            .expect("cleared emitter should broadcast");
        let val: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(val["type"], "error");
        assert_eq!(val["message"], "broadcast save failure");
    }
}

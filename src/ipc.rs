use serde::{Deserialize, Deserializer, Serialize};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;
use tracing::{debug, warn};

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

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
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
        #[serde(default, deserialize_with = "deserialize_present")]
        spool_dir: Option<Option<String>>,
        #[serde(default)]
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

#[derive(Clone)]
pub struct IpcEmitter {
    tx: mpsc::UnboundedSender<IpcEvent>,
}

impl IpcEmitter {
    pub fn emit(&self, event: IpcEvent) {
        let _ = self.tx.send(event);
    }

    pub fn emit_error(&self, message: impl Into<String>) {
        self.emit(IpcEvent::Error {
            message: message.into(),
        });
    }
}

const MAX_COMMAND_LINE_BYTES: u64 = 1024 * 1024;

/// Reads NDJSON commands until EOF, a read error, a Shutdown command, or a closed receiver.
async fn read_commands<R: AsyncBufRead + Unpin>(
    mut reader: R,
    cmd_tx: &mpsc::UnboundedSender<IpcCommand>,
    emitter: &IpcEmitter,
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
                debug!(error = %err, "IPC stdin read failed; stopping reader");
                return;
            }
        }
        if buf.len() as u64 > MAX_COMMAND_LINE_BYTES && buf.last() != Some(&b'\n') {
            // Drop the rest of the oversized line without buffering it.
            loop {
                let chunk = match reader.fill_buf().await {
                    Ok(chunk) => chunk,
                    Err(err) => {
                        debug!(error = %err, "IPC stdin read failed; stopping reader");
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
            emitter.emit_error(format!(
                "invalid command: line exceeds {MAX_COMMAND_LINE_BYTES} bytes"
            ));
            continue;
        }
        let line = match String::from_utf8(std::mem::take(&mut buf)) {
            Ok(line) => line,
            Err(err) => {
                warn!(error = %err, "Invalid UTF-8 in IPC command");
                emitter.emit_error(format!("invalid command: {err}"));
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
                if cmd_tx.send(cmd).is_err() || is_shutdown {
                    return;
                }
            }
            Err(err) => {
                warn!(raw = %trimmed, error = %err, "Invalid IPC command JSON");
                emitter.emit_error(format!("invalid command: {err}"));
            }
        }
    }
}

pub fn spawn_ipc_io() -> (IpcEmitter, mpsc::UnboundedReceiver<IpcCommand>) {
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel::<IpcEvent>();
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel::<IpcCommand>();

    tokio::spawn(async move {
        let mut stdout = tokio::io::stdout();
        while let Some(event) = ev_rx.recv().await {
            match serde_json::to_string(&event) {
                Ok(mut line) => {
                    line.push('\n');
                    if let Err(err) = stdout.write_all(line.as_bytes()).await {
                        debug!(error = %err, "IPC stdout write failed; stopping emitter");
                        break;
                    }
                    if let Err(err) = stdout.flush().await {
                        debug!(error = %err, "IPC stdout flush failed; stopping emitter");
                        break;
                    }
                }
                Err(err) => {
                    warn!(error = %err, "Failed serializing IPC event");
                }
            }
        }
    });

    let err_emitter = IpcEmitter { tx: ev_tx.clone() };
    tokio::spawn(async move {
        read_commands(BufReader::new(tokio::io::stdin()), &cmd_tx, &err_emitter).await;
        // Stdin closed (parent exited) -> ensure graceful cleanup
        let _ = cmd_tx.send(IpcCommand::Shutdown);
    });

    (IpcEmitter { tx: ev_tx }, cmd_rx)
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
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
        read_commands(&input[..], &cmd_tx, &IpcEmitter { tx: ev_tx }).await;

        assert_eq!(
            cmd_rx.try_recv().unwrap(),
            IpcCommand::GetRecent { limit: 20 }
        );
        assert!(cmd_rx.try_recv().is_err());
        for _ in 0..2 {
            assert!(matches!(ev_rx.try_recv().unwrap(), IpcEvent::Error { .. }));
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
                "auto_follow"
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
}

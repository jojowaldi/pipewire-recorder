use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::config::OutputFormat;
use crate::index::RecordedEntry;
use crate::mpris::{PlaybackStatus, PlayerSnapshot};
use crate::pipewire::PipeWireNode;
use crate::recorder::{InvalidationReason, RecordingSession};

fn default_recent_limit() -> usize {
    20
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
    SetTrackEndGrace {
        track_end_grace_ms: u64,
    },
    SetOutputDir {
        output_dir: String,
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
    StartManualRecording,
    StopManualRecording,
    CancelManualRecording,
    ToggleManualRecording,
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
}

impl IpcTrackState {
    pub fn from_session(
        session: &RecordingSession,
        recording_enabled: bool,
        is_paused: bool,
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
        recording_enabled: bool,
        manual_recording: bool,
        capturing: bool,
        output_dir: String,
        output_format: OutputFormat,
        bitrate_kbps: u32,
        mpris_player: String,
        pipewire_target: String,
        enforce_unity_volume: bool,
        track_end_grace_ms: u64,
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
    Error {
        message: String,
    },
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
        let mut lines = BufReader::new(tokio::io::stdin()).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            match serde_json::from_str::<IpcCommand>(trimmed) {
                Ok(cmd) => {
                    let is_shutdown = matches!(cmd, IpcCommand::Shutdown);
                    if cmd_tx.send(cmd).is_err() || is_shutdown {
                        break;
                    }
                }
                Err(err) => {
                    warn!(raw = %trimmed, error = %err, "Invalid IPC command JSON");
                    err_emitter.emit_error(format!("invalid command: {err}"));
                }
            }
        }
        // Stdin closed (parent exited) -> ensure graceful cleanup
        let _ = cmd_tx.send(IpcCommand::Shutdown);
    });

    (IpcEmitter { tx: ev_tx }, cmd_rx)
}

#[cfg(test)]
mod tests {
    use super::*;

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

        let cmd: IpcCommand = serde_json::from_str(r#"{"cmd":"start_manual_recording"}"#)
            .expect("parse start_manual_recording");
        assert_eq!(cmd, IpcCommand::StartManualRecording);

        let cmd: IpcCommand = serde_json::from_str(r#"{"cmd":"stop_manual_recording"}"#)
            .expect("parse stop_manual_recording");
        assert_eq!(cmd, IpcCommand::StopManualRecording);

        let cmd: IpcCommand = serde_json::from_str(r#"{"cmd":"cancel_manual_recording"}"#)
            .expect("parse cancel_manual_recording");
        assert_eq!(cmd, IpcCommand::CancelManualRecording);

        let cmd: IpcCommand = serde_json::from_str(r#"{"cmd":"toggle_manual_recording"}"#)
            .expect("parse toggle_manual_recording");
        assert_eq!(cmd, IpcCommand::ToggleManualRecording);
    }

    #[test]
    fn manual_track_state_reports_recording_even_when_auto_paused() {
        let meta = crate::mpris::TrackMetadata::manual_fallback("Blue Yeti", 1_700_000_000);
        let session = RecordingSession::new_manual(meta, false, 44_100, 2);
        let state = IpcTrackState::from_session(&session, false, true);
        assert!(state.manual);
        assert_eq!(state.status, IpcTrackStatus::Recording);
        assert_eq!(state.reason, None);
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
    }
}

use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use anyhow::{Context, Result};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

pub const DEFAULT_YAML_WITH_COMMENTS: &str = r#"# ~/.config/pipewire-recorder/config.yaml
#
# Default configuration for pipewire-recorder.
# All fields are optional; unset values fall back to built-in defaults.
# Alternatively, you can place a `config.json` in the same directory.

# Output location and file naming
output_dir: "~/Music/Recordings"
path_template: "{artist}/{album}/{track_number} - {title}.flac"
index_path: "~/.local/share/pipewire-recorder/recorded_index.json"
# Language for user-facing messages (en, de); null = auto-detect from LC_ALL/LC_MESSAGES/LANG
language: null

# Target media player & PipeWire output stream
stream:
  # MPRIS2 player name on the session D-Bus (e.g. "firefox", "vlc", "amberol", "mpd")
  # Also matches instance suffixes such as org.mpris.MediaPlayer2.firefox.instance_1_23
  # Required for `run` unless `stream.auto_follow.enabled` is true.
  # Run `pipewire-recorder list-streams` to see the players and streams currently available.
  mpris_player: ""

  # PipeWire stream matcher checked against application.name, application.process.binary,
  # node.name, media.name, or numeric object.serial / node.id (see `pipewire-recorder list-streams`)
  # Required for `run` unless `stream.auto_follow.enabled` is true; usually the same name as mpris_player
  pipewire_target: ""

  # Optional: automatically follow whichever allowed MPRIS2 player starts playing and resolve
  # its PipeWire stream via D-Bus PID / process-tree / name matching
  auto_follow:
    enabled: false
    # Empty = allow any non-denylisted player; otherwise match short name, base name, or bus prefix
    allowlist: []
    # Players to never follow (always excluded even when allowlist is empty)
    denylist:
      - "playerctld"
      - "kdeconnect"

  # Capture PCM format ("auto" follows the source stream's native rate/channels/bit depth)
  sample_rate: "auto"
  channels: "auto"
  # Bit depth: "auto" | "16" | "24" | "32" | "f32"
  bit_depth: "auto"

  # Bit-exactness auditing & lossless verification
  bit_exact:
    # Detect & report PipeWire clock resampling or bit-depth/channel conversion
    audit: true
    # Discard automatic takes when bit-exact audit status != verified
    strict: false
    # Opt-in: temporarily set PipeWire clock.force-rate via pw-metadata (restored on idle/shutdown)
    match_clock_rate: false
    # Pass --verify to the flac encoder to verify every encoded frame against input PCM
    verify_flac: true

  # IMPORTANT (1:1 signal / volume behavior & EasyEffects):
  # - System/master sink volume and EasyEffects act downstream of the app stream and do NOT
  #   affect the recording.
  # - Per-app stream volume (`channelVolumes` / in-app volume slider / MPRIS Volume) scales
  #   samples directly on the stream. With `enforce_unity_volume: true`, the daemon resets
  #   volume to 1.0 (100%) on track start and discards takes if attenuated or muted mid-track.
  # - Disable any volume normalization / loudness setting inside the player, so it does not
  #   scale the audio before PipeWire receives it.
  enforce_unity_volume: true

  # Optional: Virtual capture sink + independently controllable playback loopback
  # Set `enabled: true` to lower or mute the target player in your desktop mixer
  # independently of other apps while still recording bit-exact audio at 100%.
  # Keep the player itself at 100% and control listening volume via `playback_name`
  # (e.g. "PipeWire Recorder Playback").
  virtual_sink:
    enabled: false
    sink_name: "pipewire_recorder_capture"
    sink_description: "PipeWire Recorder Capture (100%)"
    playback_name: "PipeWire Recorder Playback"
    # Optional target sink for listening playback (node.name or object.serial); null = system default / EasyEffects
    playback_target: null
    # Automatically route the target stream to the virtual sink via pw-metadata
    auto_route: true

# Completeness validation rules for saving tracks
completeness:
  max_start_offset_ms: 2500
  # A jump back to the start reported this close to the end of a track counts as the track ending,
  # not as a seek (some players report one before the next track). 0 disables it.
  track_end_grace_ms: 3000
  duration_tolerance_ms: 3000
  min_completion_ratio: 0.97
  allow_pause: false
  # Detect silent audio streams (remote playback device / muted stream)
  silence_detection:
    enabled: true
    threshold_db: -80.0
    # MPRIS Playing with 0 ms audio & missing/suspended PipeWire node (remote playback; 0 = disabled)
    no_stream_timeout_ms: 5000
    # Continuous silence from track start before aborting (0 = disabled)
    max_leading_silence_ms: 10000
    # Continuous silence mid-track before aborting (0 = disabled)
    max_mid_track_silence_ms: 15000
    # Finalize-time guard: minimum fraction of audible frames required to save
    min_audible_ratio: 0.05

# Audio encoding & capture process lifecycle
audio:
  # Output format: flac (default, lossless), mp3, opus, ogg, m4a, wav
  format: "flac"
  # FLAC compression level (0-8, used when format is flac)
  flac_compression_level: 5
  # Target bitrate in kbps for lossy formats (mp3, opus, ogg, m4a)
  bitrate_kbps: 320
  # Write REPLAYGAIN_TRACK_GAIN / REPLAYGAIN_TRACK_PEAK tags via metaflac (PCM audio remains 1:1 bit-exact).
  add_replay_gain: true
  # Defaults to false so captured PCM frames are stored 1:1 unmodified (bit-exact).
  trim_silence: false
  silence_threshold_db: -60.0
  max_trim_ms: 1500
  idle_timeout_secs: 15
  # Recent capture audio (ms, max 5000) kept while pw-record runs; prepended to a track whose
  # player reports Playing late (position > 0). 0 = disabled.
  pre_roll_ms: 0
  # Directory for temporary raw PCM spool files (null = $XDG_CACHE_HOME/pipewire-recorder/spool)
  spool_dir: null
  # Auto takes move from RAM to a spool file once they exceed this many MiB (0 = only manual takes spool)
  spool_threshold_mib: 64

# Optional external metadata enrichment (disabled by default; toggle with `pipewire-recorder enrichment on|off|toggle`)
enrichment:
  enabled: false
  musicbrainz: true
  lrclib: true
  deezer_itunes: false
  prefer_high_res_cover: true
  write_lrc_sidecar: false
  timeout_secs: 10
  # Re-query previously checked tracks after N days (0 = never expire automatically)
  recheck_after_days: 30

# Manual & multi-stream recording defaults
manual:
  # Optional default targets for multi-stream manual recording (empty = uses stream.pipewire_target)
  default_targets: []
  # separate_channels (default), multi_track (.mka), or mix_down
  layout: "separate_channels"

# Unix domain socket IPC server (used by `pipewire-recorder ctl` and desktop shell plugins)
ipc:
  # Listen on a Unix domain socket in addition to stdio (for both `run` and `run --ipc`)
  enable_socket: true
  # Custom socket path (null = $XDG_RUNTIME_DIR/pipewire-recorder.sock, fallback /tmp/pipewire-recorder-<uid>/pipewire-recorder.sock)
  socket_path: null
"#;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigFormat {
    Yaml,
    Json,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum OutputFormat {
    #[default]
    Flac,
    Mp3,
    Opus,
    Ogg,
    M4a,
    Wav,
}

impl OutputFormat {
    pub fn extension(self) -> &'static str {
        match self {
            Self::Flac => "flac",
            Self::Mp3 => "mp3",
            Self::Opus => "opus",
            Self::Ogg => "ogg",
            Self::M4a => "m4a",
            Self::Wav => "wav",
        }
    }

    pub fn is_known_extension(ext: &str) -> bool {
        matches!(
            ext.to_ascii_lowercase().as_str(),
            "flac" | "mp3" | "opus" | "ogg" | "m4a" | "wav"
        )
    }

    /// Most channels the encoder for this format accepts in one stream.
    pub fn max_channels(self) -> u16 {
        match self {
            Self::Wav => u16::MAX,
            Self::Opus => 255,
            Self::Flac | Self::M4a => 8,
            Self::Mp3 | Self::Ogg => 2,
        }
    }

    pub fn clamp_bitrate(self, kbps: u32) -> u32 {
        match self {
            Self::Mp3 => kbps.clamp(32, 320),
            Self::Opus => kbps.clamp(32, 510),
            Self::Ogg => kbps.clamp(48, 500),
            Self::M4a => kbps.clamp(32, 512),
            Self::Flac | Self::Wav => kbps.clamp(32, 1024),
        }
    }
}

impl std::fmt::Display for OutputFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.extension())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum MultiStreamLayout {
    /// All sources interleaved as separate discrete channels in one FLAC/WAV file (default)
    #[default]
    #[value(alias = "separate_channels")]
    SeparateChannels,
    /// Single Matroska Audio (.mka) container with one named lossless FLAC track per source (via ffmpeg)
    #[value(alias = "multi_track")]
    MultiTrack,
    /// Optional stereo mixdown of all sources into a single 2-channel file
    #[value(alias = "mix_down")]
    MixDown,
}

impl MultiStreamLayout {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SeparateChannels => "separate_channels",
            Self::MultiTrack => "multi_track",
            Self::MixDown => "mix_down",
        }
    }
}

impl fmt::Display for MultiStreamLayout {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct ManualConfig {
    pub default_targets: Vec<String>,
    pub layout: MultiStreamLayout,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct IpcConfig {
    pub enable_socket: bool,
    pub socket_path: Option<String>,
}

impl Default for IpcConfig {
    fn default() -> Self {
        Self {
            enable_socket: true,
            socket_path: None,
        }
    }
}

impl IpcConfig {
    pub fn effective_socket_path(&self) -> PathBuf {
        let runtime_dir = std::env::var_os("XDG_RUNTIME_DIR")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        self.effective_socket_path_with(runtime_dir.as_deref(), current_uid())
    }

    pub fn effective_socket_path_with(&self, xdg_runtime_dir: Option<&Path>, uid: u32) -> PathBuf {
        if let Some(raw) = self.socket_path.as_deref().map(str::trim)
            && !raw.is_empty()
        {
            return expand_path(raw);
        }
        if let Some(dir) = xdg_runtime_dir {
            return dir.join("pipewire-recorder.sock");
        }
        PathBuf::from(format!(
            "/tmp/pipewire-recorder-{uid}/pipewire-recorder.sock"
        ))
    }
}

pub fn current_uid() -> u32 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if let Ok(meta) = std::fs::metadata("/proc/self") {
            return meta.uid();
        }
    }
    std::env::var("UID")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct Config {
    pub output_dir: String,
    pub path_template: String,
    pub index_path: String,
    pub language: Option<String>,
    pub stream: StreamConfig,
    pub completeness: CompletenessConfig,
    pub audio: AudioConfig,
    pub enrichment: EnrichmentConfig,
    pub manual: ManualConfig,
    pub ipc: IpcConfig,
}

/// Either `"auto"` (follow the source stream's native value) or an explicit positive integer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AutoOr<T> {
    #[default]
    Auto,
    Value(T),
}

impl<T: Copy> AutoOr<T> {
    pub fn value(self) -> Option<T> {
        match self {
            Self::Auto => None,
            Self::Value(v) => Some(v),
        }
    }
}

impl<T: fmt::Display> fmt::Display for AutoOr<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Auto => f.write_str("auto"),
            Self::Value(v) => v.fmt(f),
        }
    }
}

impl<T: Serialize> Serialize for AutoOr<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Auto => serializer.serialize_str("auto"),
            Self::Value(v) => v.serialize(serializer),
        }
    }
}

impl<'de, T> Deserialize<'de> for AutoOr<T>
where
    T: Copy + TryFrom<u64> + FromStr + PartialEq<T>,
    u64: From<T>,
{
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct AutoOrVisitor<T>(std::marker::PhantomData<T>);

        impl<'de, T> de::Visitor<'de> for AutoOrVisitor<T>
        where
            T: Copy + TryFrom<u64> + FromStr + PartialEq<T>,
            u64: From<T>,
        {
            type Value = AutoOr<T>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(r#""auto" or a positive integer"#)
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> std::result::Result<Self::Value, E> {
                if v == 0 {
                    return Err(E::custom("value must be greater than 0"));
                }
                T::try_from(v)
                    .map(AutoOr::Value)
                    .map_err(|_| E::custom(format!("integer {v} out of range")))
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> std::result::Result<Self::Value, E> {
                if v <= 0 {
                    return Err(E::custom("value must be greater than 0"));
                }
                self.visit_u64(v as u64)
            }

            fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
                let trimmed = v.trim();
                if trimmed.eq_ignore_ascii_case("auto") {
                    return Ok(AutoOr::Auto);
                }
                let parsed: u64 = trimmed
                    .parse()
                    .map_err(|_| E::custom(format!(r#"expected "auto" or integer, got "{v}""#)))?;
                self.visit_u64(parsed)
            }
        }

        deserializer.deserialize_any(AutoOrVisitor(std::marker::PhantomData))
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum BitDepthConfig {
    #[default]
    Auto,
    Bits16,
    Bits24,
    Bits32,
    F32,
}

impl BitDepthConfig {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Bits16 => "16",
            Self::Bits24 => "24",
            Self::Bits32 => "32",
            Self::F32 => "f32",
        }
    }
}

impl fmt::Display for BitDepthConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for BitDepthConfig {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for BitDepthConfig {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct BitDepthVisitor;

        impl<'de> de::Visitor<'de> for BitDepthVisitor {
            type Value = BitDepthConfig;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(r#""auto", "16", "24", "32", or "f32""#)
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> std::result::Result<Self::Value, E> {
                match v {
                    16 => Ok(BitDepthConfig::Bits16),
                    24 => Ok(BitDepthConfig::Bits24),
                    32 => Ok(BitDepthConfig::Bits32),
                    _ => Err(E::custom(format!(
                        "unsupported bit_depth {v}; expected 16, 24, or 32"
                    ))),
                }
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> std::result::Result<Self::Value, E> {
                if v < 0 {
                    return Err(E::custom("bit_depth cannot be negative"));
                }
                self.visit_u64(v as u64)
            }

            fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
                match v.trim().to_ascii_lowercase().as_str() {
                    "auto" => Ok(BitDepthConfig::Auto),
                    "16" | "s16" => Ok(BitDepthConfig::Bits16),
                    "24" | "s24" => Ok(BitDepthConfig::Bits24),
                    "32" | "s32" => Ok(BitDepthConfig::Bits32),
                    "f32" => Ok(BitDepthConfig::F32),
                    _ => Err(E::custom(format!(
                        r#"unsupported bit_depth "{v}"; expected "auto", "16", "24", "32", or "f32""#
                    ))),
                }
            }
        }

        deserializer.deserialize_any(BitDepthVisitor)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct BitExactConfig {
    pub audit: bool,
    pub strict: bool,
    pub match_clock_rate: bool,
    pub verify_flac: bool,
}

impl Default for BitExactConfig {
    fn default() -> Self {
        Self {
            audit: true,
            strict: false,
            match_clock_rate: false,
            verify_flac: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct AutoFollowConfig {
    pub enabled: bool,
    pub allowlist: Vec<String>,
    pub denylist: Vec<String>,
}

impl Default for AutoFollowConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            allowlist: Vec::new(),
            denylist: vec!["playerctld".to_string(), "kdeconnect".to_string()],
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct StreamConfig {
    pub mpris_player: String,
    pub pipewire_target: String,
    pub auto_follow: AutoFollowConfig,
    pub sample_rate: AutoOr<u32>,
    pub channels: AutoOr<u16>,
    pub bit_depth: BitDepthConfig,
    pub bit_exact: BitExactConfig,
    pub enforce_unity_volume: bool,
    pub virtual_sink: VirtualSinkConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct VirtualSinkConfig {
    pub enabled: bool,
    pub sink_name: String,
    pub sink_description: String,
    pub playback_name: String,
    pub playback_target: Option<String>,
    pub auto_route: bool,
}

impl VirtualSinkConfig {
    pub fn playback_node_name(&self) -> String {
        format!("{}.playback", self.sink_name)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct SilenceDetectionConfig {
    pub enabled: bool,
    pub threshold_db: f32,
    pub no_stream_timeout_ms: u64,
    pub max_leading_silence_ms: u64,
    pub max_mid_track_silence_ms: u64,
    pub min_audible_ratio: f32,
}

impl SilenceDetectionConfig {
    pub fn effective_min_audible_ratio(&self) -> f32 {
        if !self.min_audible_ratio.is_finite() {
            Self::default().min_audible_ratio
        } else {
            self.min_audible_ratio.clamp(0.0, 1.0)
        }
    }

    pub fn effective_threshold_db(&self) -> f32 {
        crate::audio::sanitize_silence_threshold_db(self.threshold_db)
    }
}

impl Default for SilenceDetectionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            threshold_db: crate::audio::DEFAULT_SILENCE_THRESHOLD_DB,
            no_stream_timeout_ms: 5000,
            max_leading_silence_ms: 10000,
            max_mid_track_silence_ms: 15000,
            min_audible_ratio: 0.05,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct CompletenessConfig {
    pub max_start_offset_ms: u64,
    pub track_end_grace_ms: u64,
    pub duration_tolerance_ms: u64,
    pub min_completion_ratio: f64,
    pub allow_pause: bool,
    pub silence_detection: SilenceDetectionConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct AudioConfig {
    pub format: OutputFormat,
    pub flac_compression_level: u8,
    pub bitrate_kbps: u32,
    pub add_replay_gain: bool,
    pub trim_silence: bool,
    pub silence_threshold_db: f32,
    pub max_trim_ms: u64,
    pub idle_timeout_secs: u64,
    pub pre_roll_ms: u64,
    pub spool_dir: Option<String>,
    pub spool_threshold_mib: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct EnrichmentConfig {
    pub enabled: bool,
    pub musicbrainz: bool,
    pub lrclib: bool,
    pub deezer_itunes: bool,
    pub prefer_high_res_cover: bool,
    pub write_lrc_sidecar: bool,
    pub timeout_secs: u64,
    pub recheck_after_days: u64,
}

impl EnrichmentConfig {
    /// Set each provider toggle that is `Some`; `None` keeps the current value.
    pub fn apply_provider_overrides(
        &mut self,
        musicbrainz: Option<bool>,
        lrclib: Option<bool>,
        deezer_itunes: Option<bool>,
    ) {
        self.musicbrainz = musicbrainz.unwrap_or(self.musicbrainz);
        self.lrclib = lrclib.unwrap_or(self.lrclib);
        self.deezer_itunes = deezer_itunes.unwrap_or(self.deezer_itunes);
    }
}

impl Default for EnrichmentConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            musicbrainz: true,
            lrclib: true,
            deezer_itunes: false,
            prefer_high_res_cover: true,
            write_lrc_sidecar: false,
            timeout_secs: 10,
            recheck_after_days: 30,
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            output_dir: "~/Music/Recordings".to_string(),
            path_template: "{artist}/{album}/{track_number} - {title}.flac".to_string(),
            index_path: "~/.local/share/pipewire-recorder/recorded_index.json".to_string(),
            language: None,
            stream: StreamConfig::default(),
            completeness: CompletenessConfig::default(),
            audio: AudioConfig::default(),
            enrichment: EnrichmentConfig::default(),
            manual: ManualConfig::default(),
            ipc: IpcConfig::default(),
        }
    }
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            mpris_player: String::new(),
            pipewire_target: String::new(),
            auto_follow: AutoFollowConfig::default(),
            sample_rate: AutoOr::Auto,
            channels: AutoOr::Auto,
            bit_depth: BitDepthConfig::Auto,
            bit_exact: BitExactConfig::default(),
            enforce_unity_volume: true,
            virtual_sink: VirtualSinkConfig::default(),
        }
    }
}

impl Default for VirtualSinkConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            sink_name: "pipewire_recorder_capture".to_string(),
            sink_description: "PipeWire Recorder Capture (100%)".to_string(),
            playback_name: "PipeWire Recorder Playback".to_string(),
            playback_target: None,
            auto_route: true,
        }
    }
}

impl Default for CompletenessConfig {
    fn default() -> Self {
        Self {
            max_start_offset_ms: 2500,
            track_end_grace_ms: 3000,
            duration_tolerance_ms: 3000,
            min_completion_ratio: 0.97,
            allow_pause: false,
            silence_detection: SilenceDetectionConfig::default(),
        }
    }
}

impl Default for AudioConfig {
    fn default() -> Self {
        Self {
            format: OutputFormat::Flac,
            flac_compression_level: 5,
            bitrate_kbps: 320,
            add_replay_gain: true,
            trim_silence: false,
            silence_threshold_db: -60.0,
            max_trim_ms: 1500,
            idle_timeout_secs: 15,
            pre_roll_ms: 0,
            spool_dir: None,
            spool_threshold_mib: 64,
        }
    }
}

impl Config {
    pub fn default_config_dir() -> PathBuf {
        dirs::config_dir()
            .unwrap_or_else(|| expand_path("~/.config"))
            .join("pipewire-recorder")
    }

    pub fn load_or_init(custom_path: Option<&Path>) -> Result<(Self, PathBuf)> {
        let dir = Self::default_config_dir();
        Self::load_or_init_in_dir(&dir, custom_path)
    }

    /// Loads an explicit config path or an existing default config without creating one on disk.
    pub fn load_existing_if_present(custom_path: Option<&Path>) -> Result<Option<(Self, PathBuf)>> {
        let dir = Self::default_config_dir();
        Self::load_existing_if_present_in_dir(&dir, custom_path)
    }

    pub fn load_existing_if_present_in_dir(
        config_dir: &Path,
        custom_path: Option<&Path>,
    ) -> Result<Option<(Self, PathBuf)>> {
        if let Some(path) = custom_path {
            let expanded = expand_path(path.to_string_lossy().as_ref());
            let cfg = Self::load_from_path(&expanded)?;
            return Ok(Some((cfg, expanded)));
        }

        let candidates = [
            config_dir.join("config.yaml"),
            config_dir.join("config.yml"),
            config_dir.join("config.json"),
        ];

        for candidate in &candidates {
            if candidate.exists() {
                let cfg = Self::load_from_path(candidate)?;
                return Ok(Some((cfg, candidate.clone())));
            }
        }

        Ok(None)
    }

    pub fn load_or_init_in_dir(
        config_dir: &Path,
        custom_path: Option<&Path>,
    ) -> Result<(Self, PathBuf)> {
        if let Some(found) = Self::load_existing_if_present_in_dir(config_dir, custom_path)? {
            return Ok(found);
        }

        let default_path = config_dir.join("config.yaml");
        Self::write_default_config(&default_path, ConfigFormat::Yaml, false)?;
        Ok((Self::default(), default_path))
    }

    pub fn load_from_path(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read config file {}", path.display()))?;

        let ext = path
            .extension()
            .and_then(|s| s.to_str())
            .map(|s| s.to_ascii_lowercase());

        let cfg = match ext.as_deref() {
            Some("json") => serde_json::from_str::<Self>(&raw)
                .with_context(|| format!("failed to parse JSON config {}", path.display()))?,
            Some("yaml") | Some("yml") => serde_yaml_ng::from_str::<Self>(&raw)
                .with_context(|| format!("failed to parse YAML config {}", path.display()))?,
            _ => serde_yaml_ng::from_str::<Self>(&raw)
                .or_else(|_| serde_json::from_str::<Self>(&raw))
                .with_context(|| format!("failed to parse config {}", path.display()))?,
        };

        Ok(cfg)
    }

    pub fn write_default_config(path: &Path, format: ConfigFormat, force: bool) -> Result<()> {
        if path.exists() && !force {
            anyhow::bail!("config file already exists at {}", path.display());
        }

        let content = match format {
            ConfigFormat::Yaml => DEFAULT_YAML_WITH_COMMENTS.to_string(),
            ConfigFormat::Json => {
                let mut json = serde_json::to_string_pretty(&Self::default())?;
                json.push('\n');
                json
            }
        };

        crate::index::atomic_write(path, content.as_bytes())
            .with_context(|| format!("failed to write config file {}", path.display()))
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        let link_ext = path
            .extension()
            .and_then(|s| s.to_str())
            .map(|s| s.to_ascii_lowercase());
        // Symlinked config (stow/chezmoi): write through to the target so the link survives.
        // A Nix store or read-only target (Home Manager) is managed elsewhere: refuse.
        let resolved;
        let path = if std::fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_symlink()) {
            resolved = std::fs::canonicalize(path)
                .with_context(|| format!("failed to resolve config symlink {}", path.display()))?;
            let read_only = resolved.starts_with("/nix/store")
                || std::fs::metadata(&resolved).is_ok_and(|m| m.permissions().readonly());
            if read_only {
                anyhow::bail!(
                    "config file {} links to read-only {} (managed externally, e.g. by Home Manager); edit its source instead",
                    path.display(),
                    resolved.display()
                );
            }
            resolved.as_path()
        } else {
            path
        };
        let ext = link_ext.or_else(|| {
            path.extension()
                .and_then(|s| s.to_str())
                .map(|s| s.to_ascii_lowercase())
        });

        let mut content = match ext.as_deref() {
            Some("json") => serde_json::to_string_pretty(self)?,
            _ => serde_yaml_ng::to_string(self)?,
        };
        if !content.ends_with('\n') {
            content.push('\n');
        }

        crate::index::atomic_write(path, content.as_bytes())
            .with_context(|| format!("failed to write config file {}", path.display()))
    }

    pub fn update_on_disk<T>(path: &Path, f: impl FnOnce(&mut Self) -> T) -> Result<T> {
        let mut disk_cfg = if path.exists() {
            Self::load_from_path(path)?
        } else {
            Self::default()
        };
        let out = f(&mut disk_cfg);
        disk_cfg.save(path)?;
        Ok(out)
    }

    /// Persist only audio format/bitrate to disk without overwriting other fields from in-memory overrides.
    pub fn persist_audio_format(
        path: &Path,
        new_format: Option<OutputFormat>,
        new_bitrate: Option<u32>,
    ) -> Result<AudioConfig> {
        Self::update_on_disk(path, |disk_cfg| {
            if let Some(fmt) = new_format {
                disk_cfg.audio.format = fmt;
            }
            let target_bitrate = new_bitrate.unwrap_or(disk_cfg.audio.bitrate_kbps);
            disk_cfg.audio.bitrate_kbps = disk_cfg.audio.format.clamp_bitrate(target_bitrate);
            disk_cfg.audio.clone()
        })
    }

    /// Persist only `enrichment.enabled` to disk (`None` toggles the on-disk value)
    /// without overwriting other fields from CLI or runtime overrides.
    pub fn persist_enrichment_enabled(path: &Path, enabled: Option<bool>) -> Result<bool> {
        Self::update_on_disk(path, |disk_cfg| {
            let next = enabled.unwrap_or(!disk_cfg.enrichment.enabled);
            disk_cfg.enrichment.enabled = next;
            next
        })
    }

    /// Persist only the given enrichment provider toggles to disk; `None` keeps the on-disk value.
    pub fn persist_enrichment_providers(
        path: &Path,
        musicbrainz: Option<bool>,
        lrclib: Option<bool>,
        deezer_itunes: Option<bool>,
    ) -> Result<()> {
        Self::update_on_disk(path, |disk_cfg| {
            disk_cfg
                .enrichment
                .apply_provider_overrides(musicbrainz, lrclib, deezer_itunes);
        })
    }

    pub fn persist_manual_targets(
        path: &Path,
        targets: &[String],
        layout: Option<MultiStreamLayout>,
    ) -> Result<ManualConfig> {
        let cleaned = normalize_manual_targets(targets);
        Self::update_on_disk(path, |disk_cfg| {
            disk_cfg.manual.default_targets = cleaned;
            if let Some(l) = layout {
                disk_cfg.manual.layout = l;
            }
            disk_cfg.manual.clone()
        })
    }

    /// Persist `stream.auto_follow.enabled` and (when `Some`) `stream.auto_follow.allowlist`
    /// without overwriting unrelated fields on disk.
    pub fn persist_auto_follow(
        path: &Path,
        enabled: bool,
        allowlist: Option<&[String]>,
    ) -> Result<AutoFollowConfig> {
        let cleaned_allowlist = allowlist.map(normalize_auto_follow_list);
        Self::update_on_disk(path, |disk_cfg| {
            disk_cfg.stream.auto_follow.enabled = enabled;
            if let Some(list) = cleaned_allowlist {
                disk_cfg.stream.auto_follow.allowlist = list;
            }
            disk_cfg.stream.auto_follow.clone()
        })
    }

    /// Validate that non-IPC `run` has either auto-follow enabled or an explicit MPRIS + PipeWire target.
    pub fn validate_run_target(&self, cfg_path: &Path) -> Result<()> {
        if !self.stream.auto_follow.enabled
            && (self.stream.mpris_player.trim().is_empty()
                || self.stream.pipewire_target.trim().is_empty())
        {
            anyhow::bail!(
                "no target player configured: set stream.mpris_player and stream.pipewire_target in {} (or enable stream.auto_follow.enabled, or pass --player / --pipewire-target); run `pipewire-recorder list-streams` to see available players",
                cfg_path.display()
            );
        }
        Ok(())
    }

    pub fn resolved_output_dir(&self) -> PathBuf {
        expand_path(&self.output_dir)
    }

    /// `audio.spool_dir`, else `$XDG_CACHE_HOME/pipewire-recorder/spool` (temp dir without a cache dir).
    pub fn resolved_spool_dir(&self) -> PathBuf {
        match self.audio.spool_dir.as_deref().map(str::trim) {
            Some(dir) if !dir.is_empty() => expand_path(dir),
            _ => dirs::cache_dir()
                .unwrap_or_else(std::env::temp_dir)
                .join("pipewire-recorder")
                .join("spool"),
        }
    }

    pub fn resolved_index_path(&self) -> PathBuf {
        expand_path(&self.index_path)
    }
}

pub fn normalize_auto_follow_list(entries: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for raw in entries {
        let trimmed = raw.trim();
        if !trimmed.is_empty()
            && !out
                .iter()
                .any(|existing: &String| existing.eq_ignore_ascii_case(trimmed))
        {
            out.push(trimmed.to_string());
        }
    }
    out
}

pub fn normalize_manual_targets(targets: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for raw in targets {
        let trimmed = raw.trim();
        if !trimmed.is_empty() && !out.iter().any(|existing: &String| existing == trimmed) {
            out.push(trimmed.to_string());
        }
    }
    out
}

pub fn normalize_language(raw: Option<&str>) -> Option<&str> {
    raw.map(str::trim).filter(|value| !value.is_empty())
}

/// Configured/CLI language, else the first set of LC_ALL, LC_MESSAGES, LANG, like the C library picks it.
/// "de_DE.UTF-8" -> "de"; no translation (e.g. "C") -> English.
pub fn pick_language(override_lang: Option<&str>) -> String {
    if let Some(lang) = normalize_language(override_lang) {
        return language_code(lang);
    }
    let env_lang = ["LC_ALL", "LC_MESSAGES", "LANG"]
        .into_iter()
        .filter_map(|key| std::env::var(key).ok())
        .find(|value| !value.is_empty());
    language_code(env_lang.as_deref().unwrap_or(""))
}

pub fn language_code(value: &str) -> String {
    let lang = value
        .split(['_', '.', '-'])
        .next()
        .unwrap_or("")
        .to_lowercase();
    if rust_i18n::available_locales!().iter().any(|l| *l == lang) {
        lang
    } else {
        "en".to_owned()
    }
}

pub fn expand_path(raw: &str) -> PathBuf {
    expand_path_with_home(raw, dirs::home_dir().as_deref())
}

pub fn expand_path_with_home(raw: &str, home: Option<&Path>) -> PathBuf {
    if raw == "~" {
        return home
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(raw));
    }
    if let Some(rest) = raw.strip_prefix("~/")
        && let Some(home_dir) = home
    {
        return home_dir.join(rest);
    }
    PathBuf::from(raw)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_preserves_bit_exact_settings() {
        let cfg = Config::default();
        assert_eq!(cfg.audio.format, OutputFormat::Flac);
        assert_eq!(cfg.audio.bitrate_kbps, 320);
        assert!(!cfg.audio.trim_silence);
        assert!(cfg.audio.add_replay_gain);
        assert_eq!(cfg.stream.sample_rate, AutoOr::Auto);
        assert_eq!(cfg.stream.channels, AutoOr::Auto);
        assert_eq!(cfg.stream.bit_depth, BitDepthConfig::Auto);
        assert!(cfg.stream.bit_exact.audit);
        assert!(!cfg.stream.bit_exact.strict);
        assert!(!cfg.stream.bit_exact.match_clock_rate);
        assert!(cfg.stream.bit_exact.verify_flac);
        assert!(cfg.stream.enforce_unity_volume);
        assert!(!cfg.enrichment.enabled);
        assert!(cfg.enrichment.musicbrainz);
        assert!(cfg.enrichment.lrclib);
        assert!(!cfg.enrichment.deezer_itunes);
        assert_eq!(cfg.enrichment.recheck_after_days, 30);
        assert!(!cfg.stream.virtual_sink.enabled);
        assert!(cfg.stream.virtual_sink.auto_route);
        assert_eq!(
            cfg.stream.virtual_sink.sink_name,
            "pipewire_recorder_capture"
        );
        assert_eq!(
            cfg.stream.virtual_sink.playback_node_name(),
            "pipewire_recorder_capture.playback"
        );
        assert!(cfg.stream.mpris_player.is_empty());
        assert!(cfg.stream.pipewire_target.is_empty());
        assert_eq!(cfg.output_dir, "~/Music/Recordings");
        assert!(cfg.language.is_none());
    }

    #[test]
    fn partial_virtual_sink_yaml_populates_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        std::fs::write(
            &path,
            "stream:\n  virtual_sink:\n    enabled: true\n    playback_name: \"Player Lautstärke\"\n",
        )
        .unwrap();

        let (cfg, _) = Config::load_or_init_in_dir(dir.path(), None).unwrap();
        assert!(cfg.stream.virtual_sink.enabled);
        assert_eq!(cfg.stream.virtual_sink.playback_name, "Player Lautstärke");
        assert_eq!(
            cfg.stream.virtual_sink.sink_name,
            "pipewire_recorder_capture"
        );
        assert!(cfg.stream.virtual_sink.auto_route);
        assert!(cfg.stream.virtual_sink.playback_target.is_none());
    }

    #[test]
    fn partial_yaml_populates_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        std::fs::write(
            &path,
            "output_dir: \"/tmp/recordings\"\nstream:\n  mpris_player: \"firefox\"\n",
        )
        .unwrap();

        let (cfg, loaded_path) = Config::load_or_init_in_dir(dir.path(), None).unwrap();
        assert_eq!(loaded_path, path);
        assert_eq!(cfg.output_dir, "/tmp/recordings");
        assert_eq!(cfg.stream.mpris_player, "firefox");
        assert!(cfg.stream.pipewire_target.is_empty());
        assert!(!cfg.audio.trim_silence);
        assert_eq!(cfg.stream.sample_rate, AutoOr::Auto);
        assert_eq!(cfg.stream.channels, AutoOr::Auto);
        assert_eq!(cfg.stream.bit_depth, BitDepthConfig::Auto);
        assert!(cfg.stream.bit_exact.audit);
        assert!(!cfg.stream.bit_exact.strict);
        assert!(!cfg.stream.bit_exact.match_clock_rate);
        assert!(cfg.stream.bit_exact.verify_flac);
        assert!(cfg.stream.enforce_unity_volume);
        assert!(!cfg.enrichment.enabled);
        assert!(cfg.enrichment.musicbrainz);
        assert!(cfg.enrichment.lrclib);
        assert!(!cfg.enrichment.deezer_itunes);
        assert_eq!(cfg.enrichment.recheck_after_days, 30);
    }

    #[test]
    fn json_config_is_discovered_and_parsed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.json");
        std::fs::write(
            &path,
            r#"{"output_dir": "/data/flac", "stream": {"pipewire_target": "vlc"}, "audio": {"trim_silence": true}}"#,
        )
        .unwrap();

        let (cfg, loaded_path) = Config::load_or_init_in_dir(dir.path(), None).unwrap();
        assert_eq!(loaded_path, path);
        assert_eq!(cfg.output_dir, "/data/flac");
        assert_eq!(cfg.stream.pipewire_target, "vlc");
        assert!(cfg.stream.mpris_player.is_empty());
        assert!(cfg.audio.trim_silence);
    }

    #[test]
    fn missing_config_auto_creates_default_yaml() {
        let dir = tempfile::tempdir().unwrap();
        let (cfg, created_path) = Config::load_or_init_in_dir(dir.path(), None).unwrap();
        assert_eq!(created_path, dir.path().join("config.yaml"));
        assert!(created_path.exists());
        assert_eq!(cfg, Config::default());

        let reparsed = Config::load_from_path(&created_path).unwrap();
        assert_eq!(reparsed, Config::default());
    }

    #[test]
    fn tilde_expansion_uses_home_dir() {
        let home = Path::new("/home/tester");
        assert_eq!(
            expand_path_with_home("~/Music/Recordings", Some(home)),
            PathBuf::from("/home/tester/Music/Recordings")
        );
        assert_eq!(
            expand_path_with_home("~", Some(home)),
            PathBuf::from("/home/tester")
        );
        assert_eq!(
            expand_path_with_home("/var/music", Some(home)),
            PathBuf::from("/var/music")
        );
    }

    #[test]
    fn saves_and_reloads_enrichment_toggle_in_yaml_and_json() {
        let dir = tempfile::tempdir().unwrap();

        let yaml_path = dir.path().join("config.yaml");
        let mut cfg = Config::default();
        assert!(!cfg.enrichment.enabled);
        cfg.enrichment.enabled = true;
        cfg.enrichment.deezer_itunes = true;
        cfg.save(&yaml_path).unwrap();
        let reloaded_yaml = Config::load_from_path(&yaml_path).unwrap();
        assert!(reloaded_yaml.enrichment.enabled);
        assert!(reloaded_yaml.enrichment.deezer_itunes);

        let json_path = dir.path().join("config.json");
        cfg.enrichment.enabled = false;
        cfg.save(&json_path).unwrap();
        let reloaded_json = Config::load_from_path(&json_path).unwrap();
        assert!(!reloaded_json.enrichment.enabled);
    }

    #[test]
    fn save_writes_through_symlink_and_refuses_read_only_target() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("dotfiles-config.yaml");
        std::fs::write(&target, "enabled: true\n").unwrap();
        let link = dir.path().join("config.yaml");
        std::os::unix::fs::symlink(&target, &link).unwrap();

        Config::default().save(&link).unwrap();
        assert!(
            std::fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_ne!(std::fs::read_to_string(&target).unwrap(), "enabled: true\n");

        let before = std::fs::read_to_string(&target).unwrap();
        let mut perms = std::fs::metadata(&target).unwrap().permissions();
        perms.set_readonly(true);
        std::fs::set_permissions(&target, perms).unwrap();
        let err = Config::default().save(&link).unwrap_err();
        assert!(err.to_string().contains("read-only"), "{err}");
        assert_eq!(std::fs::read_to_string(&target).unwrap(), before);

        // JSON symlink pointing to an extensionless dotfiles target must still save as JSON
        let json_target = dir.path().join("dotfiles-config");
        std::fs::write(&json_target, "{}\n").unwrap();
        let json_link = dir.path().join("config.json");
        std::os::unix::fs::symlink(&json_target, &json_link).unwrap();
        Config::default().save(&json_link).unwrap();
        let reloaded = Config::load_from_path(&json_link).unwrap();
        assert_eq!(reloaded, Config::default());
    }

    #[test]
    fn saves_and_reloads_yaml_and_json_config_with_output_format() {
        let dir = tempfile::tempdir().unwrap();

        let yaml_path = dir.path().join("config.yaml");
        let mut cfg = Config::default();
        cfg.audio.format = OutputFormat::Opus;
        cfg.audio.bitrate_kbps = 192;
        cfg.save(&yaml_path).unwrap();
        let reloaded_yaml = Config::load_from_path(&yaml_path).unwrap();
        assert_eq!(reloaded_yaml.audio.format, OutputFormat::Opus);
        assert_eq!(reloaded_yaml.audio.bitrate_kbps, 192);

        let json_path = dir.path().join("config.json");
        cfg.audio.format = OutputFormat::Mp3;
        cfg.audio.bitrate_kbps = 256;
        cfg.save(&json_path).unwrap();
        let reloaded_json = Config::load_from_path(&json_path).unwrap();
        assert_eq!(reloaded_json.audio.format, OutputFormat::Mp3);
        assert_eq!(reloaded_json.audio.bitrate_kbps, 256);
    }

    #[test]
    fn persist_audio_format_preserves_other_disk_settings_and_clamps_bitrate() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        let on_disk = Config {
            output_dir: "/kept/output".to_string(),
            ..Default::default()
        };
        on_disk.save(&path).unwrap();

        let saved = Config::persist_audio_format(&path, Some(OutputFormat::Ogg), Some(32)).unwrap();
        assert_eq!(saved.format, OutputFormat::Ogg);
        assert_eq!(saved.bitrate_kbps, 48);

        let reloaded = Config::load_from_path(&path).unwrap();
        assert_eq!(reloaded.output_dir, "/kept/output");
        assert_eq!(reloaded.audio.format, OutputFormat::Ogg);
        assert_eq!(reloaded.audio.bitrate_kbps, 48);

        assert_eq!(OutputFormat::Opus.clamp_bitrate(1024), 510);
        assert_eq!(OutputFormat::Ogg.clamp_bitrate(600), 500);
        assert_eq!(OutputFormat::Mp3.clamp_bitrate(512), 320);

        // Switching formats without passing a new bitrate clamps the existing value to the target codec
        let opus_high =
            Config::persist_audio_format(&path, Some(OutputFormat::Opus), Some(510)).unwrap();
        assert_eq!(opus_high.bitrate_kbps, 510);

        let flac_kept =
            Config::persist_audio_format(&path, Some(OutputFormat::Flac), None).unwrap();
        assert_eq!(flac_kept.bitrate_kbps, 510);

        let mp3_clamped =
            Config::persist_audio_format(&path, Some(OutputFormat::Mp3), None).unwrap();
        assert_eq!(mp3_clamped.format, OutputFormat::Mp3);
        assert_eq!(mp3_clamped.bitrate_kbps, 320);

        Config::persist_audio_format(&path, Some(OutputFormat::Mp3), Some(32)).unwrap();
        let ogg_clamped =
            Config::persist_audio_format(&path, Some(OutputFormat::Ogg), None).unwrap();
        assert_eq!(ogg_clamped.format, OutputFormat::Ogg);
        assert_eq!(ogg_clamped.bitrate_kbps, 48);
    }

    #[test]
    fn persist_enrichment_enabled_preserves_other_disk_settings() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        let on_disk = Config {
            output_dir: "/kept/music".to_string(),
            ..Default::default()
        };
        on_disk.save(&path).unwrap();

        assert!(Config::persist_enrichment_enabled(&path, None).unwrap());
        let after_toggle = Config::load_from_path(&path).unwrap();
        assert!(after_toggle.enrichment.enabled);
        assert_eq!(after_toggle.output_dir, "/kept/music");

        assert!(!Config::persist_enrichment_enabled(&path, Some(false)).unwrap());
        let after_off = Config::load_from_path(&path).unwrap();
        assert!(!after_off.enrichment.enabled);
        assert_eq!(after_off.output_dir, "/kept/music");
    }

    #[test]
    fn persist_enrichment_providers_changes_only_given_toggles() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        let on_disk = Config {
            output_dir: "/kept/music".to_string(),
            ..Default::default()
        };
        on_disk.save(&path).unwrap();

        Config::persist_enrichment_providers(&path, None, Some(false), Some(true)).unwrap();
        let after = Config::load_from_path(&path).unwrap();
        assert!(after.enrichment.musicbrainz);
        assert!(!after.enrichment.lrclib);
        assert!(after.enrichment.deezer_itunes);
        assert_eq!(after.output_dir, "/kept/music");
    }

    #[test]
    fn update_on_disk_preserves_untouched_settings_and_roundtrips_language() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        let on_disk = Config {
            output_dir: "/kept/music".to_string(),
            ..Default::default()
        };
        on_disk.save(&path).unwrap();

        Config::update_on_disk(&path, |c| {
            c.stream.virtual_sink.enabled = true;
            c.stream.enforce_unity_volume = false;
            c.stream.mpris_player = "vlc".to_string();
            c.stream.pipewire_target = "vlc-stream".to_string();
            c.completeness.track_end_grace_ms = 0;
            c.language = normalize_language(Some(" de ")).map(str::to_owned);
        })
        .unwrap();

        let reloaded = Config::load_from_path(&path).unwrap();
        assert_eq!(reloaded.output_dir, "/kept/music");
        assert!(reloaded.stream.virtual_sink.enabled);
        assert!(!reloaded.stream.enforce_unity_volume);
        assert_eq!(reloaded.stream.mpris_player, "vlc");
        assert_eq!(reloaded.stream.pipewire_target, "vlc-stream");
        assert_eq!(reloaded.completeness.track_end_grace_ms, 0);
        assert_eq!(reloaded.language.as_deref(), Some("de"));

        Config::update_on_disk(&path, |c| {
            c.language = normalize_language(Some("   ")).map(str::to_owned);
        })
        .unwrap();
        assert!(Config::load_from_path(&path).unwrap().language.is_none());
    }

    #[test]
    fn language_code_falls_back_to_english() {
        assert_eq!(normalize_language(Some(" de ")), Some("de"));
        assert_eq!(normalize_language(Some("   ")), None);
        assert_eq!(normalize_language(None), None);
        assert_eq!(language_code("de_DE.UTF-8"), "de");
        assert_eq!(language_code("C"), "en");
        assert_eq!(language_code(""), "en");
    }

    #[test]
    fn backwards_compatible_legacy_integer_and_auto_stream_configs() {
        let dir = tempfile::tempdir().unwrap();

        // Legacy YAML with explicit integers and no bit_depth/bit_exact
        let legacy_yaml = dir.path().join("legacy.yaml");
        std::fs::write(
            &legacy_yaml,
            "stream:\n  mpris_player: vlc\n  pipewire_target: vlc\n  sample_rate: 44100\n  channels: 2\n",
        )
        .unwrap();
        let cfg = Config::load_from_path(&legacy_yaml).unwrap();
        assert_eq!(cfg.stream.sample_rate, AutoOr::Value(44_100));
        assert_eq!(cfg.stream.channels, AutoOr::Value(2));
        assert_eq!(cfg.stream.bit_depth, BitDepthConfig::Auto);
        assert!(cfg.stream.bit_exact.audit);
        assert!(!cfg.stream.bit_exact.strict);
        assert!(!cfg.stream.bit_exact.match_clock_rate);
        assert!(cfg.stream.bit_exact.verify_flac);

        // New YAML with "auto", explicit bit_depth, and bit_exact options
        let auto_yaml = dir.path().join("auto.yaml");
        std::fs::write(
            &auto_yaml,
            "stream:\n  sample_rate: \"auto\"\n  channels: auto\n  bit_depth: \"24\"\n  bit_exact:\n    audit: true\n    strict: true\n    match_clock_rate: true\n    verify_flac: false\n",
        )
        .unwrap();
        let auto_cfg = Config::load_from_path(&auto_yaml).unwrap();
        assert_eq!(auto_cfg.stream.sample_rate, AutoOr::Auto);
        assert_eq!(auto_cfg.stream.channels, AutoOr::Auto);
        assert_eq!(auto_cfg.stream.bit_depth, BitDepthConfig::Bits24);
        assert!(auto_cfg.stream.bit_exact.strict);
        assert!(auto_cfg.stream.bit_exact.match_clock_rate);
        assert!(!auto_cfg.stream.bit_exact.verify_flac);

        // JSON roundtrip for both explicit integers and "auto" + f32 bit_depth
        let json_path = dir.path().join("config.json");
        let mut roundtrip = Config::default();
        roundtrip.stream.sample_rate = AutoOr::Value(96_000);
        roundtrip.stream.channels = AutoOr::Auto;
        roundtrip.stream.bit_depth = BitDepthConfig::F32;
        roundtrip.stream.bit_exact.strict = true;
        roundtrip.save(&json_path).unwrap();
        let reloaded = Config::load_from_path(&json_path).unwrap();
        assert_eq!(reloaded, roundtrip);

        // Unquoted integer bit_depth in YAML also parses cleanly
        let int_bps = dir.path().join("int_bps.yaml");
        std::fs::write(&int_bps, "stream:\n  bit_depth: 32\n").unwrap();
        assert_eq!(
            Config::load_from_path(&int_bps).unwrap().stream.bit_depth,
            BitDepthConfig::Bits32
        );

        // Example configs stay in sync with Config::default()
        let example_yaml = Path::new(env!("CARGO_MANIFEST_DIR")).join("config.example.yaml");
        let example_json = Path::new(env!("CARGO_MANIFEST_DIR")).join("config.example.json");
        assert_eq!(
            Config::load_from_path(&example_yaml).unwrap(),
            Config::default()
        );
        assert_eq!(
            Config::load_from_path(&example_json).unwrap(),
            Config::default()
        );
    }

    #[test]
    fn silence_detection_defaults_and_backwards_compatible_parsing() {
        let cfg = Config::default();
        let sd = &cfg.completeness.silence_detection;
        assert!(sd.enabled);
        assert_eq!(sd.threshold_db, -80.0);
        assert_eq!(sd.no_stream_timeout_ms, 5000);
        assert_eq!(sd.max_leading_silence_ms, 10000);
        assert_eq!(sd.max_mid_track_silence_ms, 15000);
        assert_eq!(sd.min_audible_ratio, 0.05);

        let dir = tempfile::tempdir().unwrap();

        // Legacy YAML without silence_detection under completeness still parses with defaults
        let legacy_yaml = dir.path().join("legacy.yaml");
        std::fs::write(
            &legacy_yaml,
            "completeness:\n  max_start_offset_ms: 1000\n  allow_pause: true\n",
        )
        .unwrap();
        let loaded_legacy = Config::load_from_path(&legacy_yaml).unwrap();
        assert_eq!(loaded_legacy.completeness.max_start_offset_ms, 1000);
        assert!(loaded_legacy.completeness.allow_pause);
        assert_eq!(
            loaded_legacy.completeness.silence_detection,
            SilenceDetectionConfig::default()
        );

        // Partial silence_detection block populates omitted fields with defaults
        let partial_yaml = dir.path().join("partial.yaml");
        std::fs::write(
            &partial_yaml,
            "completeness:\n  silence_detection:\n    enabled: false\n    no_stream_timeout_ms: 0\n",
        )
        .unwrap();
        let loaded_partial = Config::load_from_path(&partial_yaml).unwrap();
        assert!(!loaded_partial.completeness.silence_detection.enabled);
        assert_eq!(
            loaded_partial
                .completeness
                .silence_detection
                .no_stream_timeout_ms,
            0
        );
        assert_eq!(
            loaded_partial.completeness.silence_detection.threshold_db,
            -80.0
        );
        assert_eq!(
            loaded_partial
                .completeness
                .silence_detection
                .max_leading_silence_ms,
            10000
        );
        assert_eq!(
            loaded_partial
                .completeness
                .silence_detection
                .max_mid_track_silence_ms,
            15000
        );
        assert_eq!(
            loaded_partial
                .completeness
                .silence_detection
                .min_audible_ratio,
            0.05
        );

        // JSON roundtrip preserves custom silence_detection settings
        let json_path = dir.path().join("custom.json");
        let mut custom = Config::default();
        custom.completeness.silence_detection = SilenceDetectionConfig {
            enabled: false,
            threshold_db: -72.0,
            no_stream_timeout_ms: 3000,
            max_leading_silence_ms: 8000,
            max_mid_track_silence_ms: 12000,
            min_audible_ratio: 0.1,
        };
        custom.save(&json_path).unwrap();
        assert_eq!(Config::load_from_path(&json_path).unwrap(), custom);
    }

    #[test]
    fn silence_detection_config_sanitizes_out_of_range_and_non_finite_values() {
        let mut sd = SilenceDetectionConfig {
            min_audible_ratio: 0.25,
            ..Default::default()
        };

        // min_audible_ratio clamping & non-finite fallback
        assert_eq!(sd.effective_min_audible_ratio(), 0.25);
        sd.min_audible_ratio = 1.5;
        assert_eq!(sd.effective_min_audible_ratio(), 1.0);
        sd.min_audible_ratio = -0.2;
        assert_eq!(sd.effective_min_audible_ratio(), 0.0);
        sd.min_audible_ratio = f32::NAN;
        assert_eq!(sd.effective_min_audible_ratio(), 0.05);
        sd.min_audible_ratio = f32::INFINITY;
        assert_eq!(sd.effective_min_audible_ratio(), 0.05);
        sd.min_audible_ratio = f32::NEG_INFINITY;
        assert_eq!(sd.effective_min_audible_ratio(), 0.05);

        // threshold_db validation: negative finite & -inf kept; 0, positive, +inf, NaN fall back to -80.0
        sd.threshold_db = -65.0;
        assert_eq!(sd.effective_threshold_db(), -65.0);
        sd.threshold_db = f32::NEG_INFINITY;
        assert!(sd.effective_threshold_db().is_infinite());
        assert!(sd.effective_threshold_db().is_sign_negative());
        for invalid in [0.0, 3.0, f32::INFINITY, f32::NAN] {
            sd.threshold_db = invalid;
            assert_eq!(
                sd.effective_threshold_db(),
                -80.0,
                "threshold_db={invalid:?} should fall back to -80.0"
            );
        }
    }

    #[test]
    fn manual_config_defaults_parsing_and_persistence() {
        let cfg = Config::default();
        assert!(cfg.manual.default_targets.is_empty());
        assert_eq!(cfg.manual.layout, MultiStreamLayout::SeparateChannels);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        std::fs::write(
            &path,
            "manual:\n  default_targets:\n    - alsa_output.pci\n    - alsa_input.usb\n  layout: multi_track\n",
        )
        .unwrap();
        let loaded = Config::load_from_path(&path).unwrap();
        assert_eq!(
            loaded.manual.default_targets,
            vec!["alsa_output.pci", "alsa_input.usb"]
        );
        assert_eq!(loaded.manual.layout, MultiStreamLayout::MultiTrack);

        // Persist updates targets without clobbering layout when layout is None
        let saved = Config::persist_manual_targets(
            &path,
            &[
                " sink ".to_string(),
                "".to_string(),
                "mic".to_string(),
                "sink".to_string(),
            ],
            None,
        )
        .unwrap();
        assert_eq!(saved.default_targets, vec!["sink", "mic"]);
        assert_eq!(saved.layout, MultiStreamLayout::MultiTrack);

        // Persist with explicit layout updates both
        let saved2 = Config::persist_manual_targets(
            &path,
            &["mic".to_string()],
            Some(MultiStreamLayout::MixDown),
        )
        .unwrap();
        assert_eq!(saved2.default_targets, vec!["mic"]);
        assert_eq!(saved2.layout, MultiStreamLayout::MixDown);
    }

    #[test]
    fn auto_follow_config_defaults_validation_and_persistence() {
        let mut cfg = Config::default();
        assert!(!cfg.stream.auto_follow.enabled);
        assert!(cfg.stream.auto_follow.allowlist.is_empty());
        assert_eq!(
            cfg.stream.auto_follow.denylist,
            vec!["playerctld", "kdeconnect"]
        );

        let dummy_path = Path::new("/tmp/config.yaml");
        // Empty targets fail when auto_follow is disabled
        assert!(cfg.validate_run_target(dummy_path).is_err());

        // Empty targets succeed when auto_follow is enabled
        cfg.stream.auto_follow.enabled = true;
        assert!(cfg.validate_run_target(dummy_path).is_ok());

        // Partial YAML populates default denylist & allowlist
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        std::fs::write(
            &path,
            "output_dir: \"/kept/music\"\nstream:\n  auto_follow:\n    enabled: true\n",
        )
        .unwrap();
        let loaded = Config::load_from_path(&path).unwrap();
        assert!(loaded.stream.auto_follow.enabled);
        assert!(loaded.stream.auto_follow.allowlist.is_empty());
        assert_eq!(
            loaded.stream.auto_follow.denylist,
            vec!["playerctld", "kdeconnect"]
        );

        // Persist with allowlist normalizes, deduplicates, and preserves other disk fields
        let saved = Config::persist_auto_follow(
            &path,
            true,
            Some(&[
                " firefox ".to_string(),
                "".to_string(),
                "vlc".to_string(),
                "Firefox".to_string(),
            ]),
        )
        .unwrap();
        assert!(saved.enabled);
        assert_eq!(saved.allowlist, vec!["firefox", "vlc"]);
        assert_eq!(saved.denylist, vec!["playerctld", "kdeconnect"]);

        // Persist with allowlist=None toggles enabled while keeping allowlist intact
        let saved2 = Config::persist_auto_follow(&path, false, None).unwrap();
        assert!(!saved2.enabled);
        assert_eq!(saved2.allowlist, vec!["firefox", "vlc"]);

        let reloaded = Config::load_from_path(&path).unwrap();
        assert_eq!(reloaded.output_dir, "/kept/music");
        assert!(!reloaded.stream.auto_follow.enabled);
        assert_eq!(
            reloaded.stream.auto_follow.allowlist,
            vec!["firefox", "vlc"]
        );
        assert_eq!(
            reloaded.stream.auto_follow.denylist,
            vec!["playerctld", "kdeconnect"]
        );
    }

    #[test]
    fn ipc_config_defaults_serialization_and_effective_socket_path() {
        let cfg = Config::default();
        assert!(cfg.ipc.enable_socket);
        assert!(cfg.ipc.socket_path.is_none());

        // Default path uses XDG_RUNTIME_DIR when set, falling back to /tmp/pipewire-recorder-<uid>/pipewire-recorder.sock
        assert_eq!(
            cfg.ipc
                .effective_socket_path_with(Some(Path::new("/run/user/1000")), 1000),
            PathBuf::from("/run/user/1000/pipewire-recorder.sock")
        );
        assert_eq!(
            cfg.ipc.effective_socket_path_with(None, 1234),
            PathBuf::from("/tmp/pipewire-recorder-1234/pipewire-recorder.sock")
        );

        // Blank custom path falls back to runtime dir
        let blank = IpcConfig {
            enable_socket: true,
            socket_path: Some("   ".to_string()),
        };
        assert_eq!(
            blank.effective_socket_path_with(Some(Path::new("/run/user/1000")), 1000),
            PathBuf::from("/run/user/1000/pipewire-recorder.sock")
        );

        // Explicit custom path is trimmed and tilde-expanded
        let custom = IpcConfig {
            enable_socket: false,
            socket_path: Some(" /var/run/custom.sock ".to_string()),
        };
        assert_eq!(
            custom.effective_socket_path_with(Some(Path::new("/run/user/1000")), 1000),
            PathBuf::from("/var/run/custom.sock")
        );

        // Partial YAML and JSON roundtrips
        let dir = tempfile::tempdir().unwrap();
        let yaml_path = dir.path().join("config.yaml");
        std::fs::write(&yaml_path, "ipc:\n  enable_socket: false\n").unwrap();
        let loaded_yaml = Config::load_from_path(&yaml_path).unwrap();
        assert!(!loaded_yaml.ipc.enable_socket);
        assert!(loaded_yaml.ipc.socket_path.is_none());

        let json_path = dir.path().join("config.json");
        let mut custom_cfg = Config::default();
        custom_cfg.ipc.enable_socket = false;
        custom_cfg.ipc.socket_path = Some("/tmp/my.sock".to_string());
        custom_cfg.save(&json_path).unwrap();
        assert_eq!(Config::load_from_path(&json_path).unwrap(), custom_cfg);

        // load_existing_if_present_in_dir does not create a config file when absent
        let empty_dir = tempfile::tempdir().unwrap();
        assert!(
            Config::load_existing_if_present_in_dir(empty_dir.path(), None)
                .unwrap()
                .is_none()
        );
        assert!(!empty_dir.path().join("config.yaml").exists());
    }
}

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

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
  # REQUIRED: MPRIS2 player name on the session D-Bus (e.g. "firefox", "vlc", "amberol", "mpd")
  # Also matches instance suffixes such as org.mpris.MediaPlayer2.firefox.instance_1_23
  # Run `pipewire-recorder list-streams` to see the players and streams currently available.
  mpris_player: ""

  # PipeWire stream matcher checked against application.name, application.process.binary,
  # node.name, media.name, or numeric object.serial / node.id (see `pipewire-recorder list-streams`)
  # REQUIRED, usually the same name as mpris_player
  pipewire_target: ""

  # Capture PCM format (1:1 PipeWire PCM without resampling effects)
  sample_rate: 44100
  channels: 2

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
  # not as a seek (Sidra does this). 0 disables it.
  track_end_grace_ms: 3000
  duration_tolerance_ms: 3000
  min_completion_ratio: 0.97
  allow_pause: false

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

# Optional external metadata enrichment (disabled by default; toggle with `pipewire-recorder enrichment on|off|toggle`)
enrichment:
  enabled: false
  musicbrainz: true
  lrclib: true
  deezer_itunes: false
  prefer_high_res_cover: true
  write_lrc_sidecar: false
  timeout_secs: 10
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

    pub fn as_str(self) -> &'static str {
        self.extension()
    }

    pub fn is_known_extension(ext: &str) -> bool {
        matches!(
            ext.to_ascii_lowercase().as_str(),
            "flac" | "mp3" | "opus" | "ogg" | "m4a" | "wav"
        )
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
        f.write_str(self.as_str())
    }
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
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct StreamConfig {
    pub mpris_player: String,
    pub pipewire_target: String,
    pub sample_rate: u32,
    pub channels: u16,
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
pub struct CompletenessConfig {
    pub max_start_offset_ms: u64,
    pub track_end_grace_ms: u64,
    pub duration_tolerance_ms: u64,
    pub min_completion_ratio: f64,
    pub allow_pause: bool,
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
        }
    }
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            mpris_player: String::new(),
            pipewire_target: String::new(),
            sample_rate: 44100,
            channels: 2,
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

    pub fn load_or_init_in_dir(
        config_dir: &Path,
        custom_path: Option<&Path>,
    ) -> Result<(Self, PathBuf)> {
        if let Some(path) = custom_path {
            let expanded = expand_path_str(path.to_string_lossy().as_ref());
            let cfg = Self::load_from_path(&expanded)?;
            return Ok((cfg, expanded));
        }

        let candidates = [
            config_dir.join("config.yaml"),
            config_dir.join("config.yml"),
            config_dir.join("config.json"),
        ];

        for candidate in &candidates {
            if candidate.exists() {
                let cfg = Self::load_from_path(candidate)?;
                return Ok((cfg, candidate.clone()));
            }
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
            Some("yaml") | Some("yml") => serde_yaml::from_str::<Self>(&raw)
                .with_context(|| format!("failed to parse YAML config {}", path.display()))?,
            _ => serde_yaml::from_str::<Self>(&raw)
                .or_else(|_| serde_json::from_str::<Self>(&raw))
                .with_context(|| format!("failed to parse config {}", path.display()))?,
        };

        Ok(cfg)
    }

    pub fn write_default_config(path: &Path, format: ConfigFormat, force: bool) -> Result<()> {
        if path.exists() && !force {
            anyhow::bail!("config file already exists at {}", path.display());
        }
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).with_context(|| {
                format!("failed to create config directory {}", parent.display())
            })?;
        }

        let content = match format {
            ConfigFormat::Yaml => DEFAULT_YAML_WITH_COMMENTS.to_string(),
            ConfigFormat::Json => {
                let mut json = serde_json::to_string_pretty(&Self::default())?;
                json.push('\n');
                json
            }
        };

        std::fs::write(path, content)
            .with_context(|| format!("failed to write config file {}", path.display()))?;
        Ok(())
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).with_context(|| {
                format!("failed to create config directory {}", parent.display())
            })?;
        }

        let ext = path
            .extension()
            .and_then(|s| s.to_str())
            .map(|s| s.to_ascii_lowercase());

        let mut content = match ext.as_deref() {
            Some("json") => serde_json::to_string_pretty(self)?,
            _ => serde_yaml::to_string(self)?,
        };
        if !content.ends_with('\n') {
            content.push('\n');
        }

        let tmp_path = path.with_extension(format!("{}.tmp", ext.as_deref().unwrap_or("yaml")));
        std::fs::write(&tmp_path, content)
            .with_context(|| format!("failed to write temp config {}", tmp_path.display()))?;
        std::fs::rename(&tmp_path, path)
            .with_context(|| format!("failed to commit config file {}", path.display()))?;
        Ok(())
    }

    fn update_on_disk<T>(path: &Path, f: impl FnOnce(&mut Self) -> T) -> Result<T> {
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

    /// Persist only `stream.virtual_sink.enabled` to disk without overwriting other fields.
    pub fn persist_virtual_sink_enabled(path: &Path, enabled: bool) -> Result<()> {
        Self::update_on_disk(path, |disk_cfg| {
            disk_cfg.stream.virtual_sink.enabled = enabled;
        })
    }

    /// Persist only `stream.enforce_unity_volume` to disk without overwriting other fields.
    pub fn persist_enforce_unity_volume(path: &Path, enabled: bool) -> Result<()> {
        Self::update_on_disk(path, |disk_cfg| {
            disk_cfg.stream.enforce_unity_volume = enabled;
        })
    }

    /// Persist only `stream.mpris_player` and `stream.pipewire_target` to disk without overwriting other fields.
    pub fn persist_target(path: &Path, mpris_player: &str, pipewire_target: &str) -> Result<()> {
        Self::update_on_disk(path, |disk_cfg| {
            disk_cfg.stream.mpris_player = mpris_player.to_string();
            disk_cfg.stream.pipewire_target = pipewire_target.to_string();
        })
    }

    /// Persist only `completeness.track_end_grace_ms` to disk without overwriting other fields.
    pub fn persist_track_end_grace_ms(path: &Path, track_end_grace_ms: u64) -> Result<()> {
        Self::update_on_disk(path, |disk_cfg| {
            disk_cfg.completeness.track_end_grace_ms = track_end_grace_ms;
        })
    }

    /// Persist only `output_dir` to disk without overwriting other fields.
    pub fn persist_output_dir(path: &Path, output_dir: &str) -> Result<()> {
        Self::update_on_disk(path, |disk_cfg| {
            disk_cfg.output_dir = output_dir.to_string();
        })
    }

    /// Persist only `language` to disk (`None` or empty clears it so the system locale is used).
    pub fn persist_language(path: &Path, language: Option<&str>) -> Result<()> {
        let normalized = normalize_language(language);
        Self::update_on_disk(path, |disk_cfg| {
            disk_cfg.language = normalized;
        })
    }

    pub fn resolved_output_dir(&self) -> PathBuf {
        expand_path(&self.output_dir)
    }

    pub fn resolved_index_path(&self) -> PathBuf {
        expand_path(&self.index_path)
    }
}

pub fn normalize_language(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

/// Configured/CLI language, else the first set of LC_ALL, LC_MESSAGES, LANG, like the C library picks it.
/// "de_DE.UTF-8" -> "de"; no translation (e.g. "C") -> English.
pub fn pick_language(override_lang: Option<&str>) -> String {
    let chosen = normalize_language(override_lang).or_else(|| {
        ["LC_ALL", "LC_MESSAGES", "LANG"]
            .into_iter()
            .filter_map(|key| std::env::var(key).ok())
            .find(|value| !value.is_empty())
    });
    language_code(chosen.as_deref().unwrap_or(""))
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

fn expand_path_str(raw: &str) -> PathBuf {
    expand_path(raw)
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
        assert!(cfg.stream.enforce_unity_volume);
        assert!(!cfg.enrichment.enabled);
        assert!(cfg.enrichment.musicbrainz);
        assert!(cfg.enrichment.lrclib);
        assert!(!cfg.enrichment.deezer_itunes);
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
        assert!(cfg.stream.enforce_unity_volume);
        assert!(!cfg.enrichment.enabled);
        assert!(cfg.enrichment.musicbrainz);
        assert!(cfg.enrichment.lrclib);
        assert!(!cfg.enrichment.deezer_itunes);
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
    fn persist_stream_settings_preserves_other_disk_settings() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        let on_disk = Config {
            output_dir: "/kept/music".to_string(),
            ..Default::default()
        };
        on_disk.save(&path).unwrap();

        Config::persist_virtual_sink_enabled(&path, true).unwrap();
        Config::persist_enforce_unity_volume(&path, false).unwrap();
        Config::persist_target(&path, "vlc", "vlc-stream").unwrap();

        let reloaded = Config::load_from_path(&path).unwrap();
        assert_eq!(reloaded.output_dir, "/kept/music");
        assert!(reloaded.stream.virtual_sink.enabled);
        assert!(!reloaded.stream.enforce_unity_volume);
        assert_eq!(reloaded.stream.mpris_player, "vlc");
        assert_eq!(reloaded.stream.pipewire_target, "vlc-stream");
    }

    #[test]
    fn persist_track_end_grace_and_output_dir_preserves_other_disk_settings() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        let mut on_disk = Config::default();
        on_disk.stream.mpris_player = "firefox".to_string();
        on_disk.save(&path).unwrap();

        Config::persist_track_end_grace_ms(&path, 0).unwrap();
        Config::persist_output_dir(&path, "~/Recordings/New").unwrap();

        let reloaded = Config::load_from_path(&path).unwrap();
        assert_eq!(reloaded.completeness.track_end_grace_ms, 0);
        assert_eq!(reloaded.output_dir, "~/Recordings/New");
        assert_eq!(reloaded.stream.mpris_player, "firefox");
    }

    #[test]
    fn persist_language_sets_and_clears_while_preserving_other_settings() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yaml");
        let on_disk = Config {
            output_dir: "/kept/music".to_string(),
            ..Default::default()
        };
        on_disk.save(&path).unwrap();

        Config::persist_language(&path, Some(" de ")).unwrap();
        let after_set = Config::load_from_path(&path).unwrap();
        assert_eq!(after_set.language.as_deref(), Some("de"));
        assert_eq!(after_set.output_dir, "/kept/music");

        Config::persist_language(&path, Some("   ")).unwrap();
        let after_empty = Config::load_from_path(&path).unwrap();
        assert!(after_empty.language.is_none());
        assert_eq!(after_empty.output_dir, "/kept/music");

        Config::persist_language(&path, Some("en")).unwrap();
        Config::persist_language(&path, None).unwrap();
        let after_clear = Config::load_from_path(&path).unwrap();
        assert!(after_clear.language.is_none());
    }

    #[test]
    fn language_code_falls_back_to_english() {
        assert_eq!(language_code("de_DE.UTF-8"), "de");
        assert_eq!(language_code("C"), "en");
        assert_eq!(language_code(""), "en");
    }
}

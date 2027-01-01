use std::collections::HashSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::audio::PcmSpec;
use crate::config::{Config, OutputFormat};
use crate::mpris::TrackMetadata;
use crate::tagger::read_flac_stream_params;

const MAX_COMPONENT_BYTES: usize = 200;

static SAVE_TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

pub fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct EnrichmentRecord {
    pub checked_at_unix: u64,
    #[serde(default)]
    pub answered: Vec<String>,
}

impl EnrichmentRecord {
    pub fn new(checked_at_unix: u64, answered: Vec<String>) -> Self {
        let mut rec = Self {
            checked_at_unix,
            answered: Vec::new(),
        };
        rec.merge_answered(checked_at_unix, answered);
        rec
    }

    pub fn has_answered(&self, provider: &str) -> bool {
        self.answered.iter().any(|p| p == provider)
    }

    pub fn is_expired(&self, now_unix: u64, recheck_after_days: u64) -> bool {
        if recheck_after_days == 0 {
            return false;
        }
        let max_age_secs = recheck_after_days.saturating_mul(86_400);
        now_unix.saturating_sub(self.checked_at_unix) >= max_age_secs
    }

    pub fn covers_all(&self, required: &[&str]) -> bool {
        required.iter().all(|p| self.has_answered(p))
    }

    pub fn merge_answered(
        &mut self,
        checked_at_unix: u64,
        providers: impl IntoIterator<Item = String>,
    ) {
        for provider in providers {
            if !self.has_answered(&provider) {
                self.answered.push(provider);
            }
        }
        self.checked_at_unix = checked_at_unix;
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RecordedEntry {
    pub track_id: String,
    pub canonical_key: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub file_path: PathBuf,
    pub recorded_at_unix: u64,
    pub duration_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enrichment: Option<EnrichmentRecord>,
    /// Source names in channel order for a multi-stream take (`split` applies); empty otherwise.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sources: Vec<String>,
    /// Manual takes are never replaced by a better automatic recording.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub manual: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RecordedIndex {
    pub entries: Vec<RecordedEntry>,
}

impl RecordedIndex {
    /// Startup load: an empty file (e.g. truncated by an old crash) starts a fresh index.
    pub fn load(path: &Path) -> Result<Self> {
        Self::load_inner(path, true)
    }

    /// Reload before save: an empty file is an error, so callers keep their in-memory copy.
    pub fn load_strict(path: &Path) -> Result<Self> {
        Self::load_inner(path, false)
    }

    fn load_inner(path: &Path, empty_ok: bool) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read index {}", path.display()))?;
        if raw.trim().is_empty() {
            if !empty_ok {
                anyhow::bail!("index {} is empty", path.display());
            }
            tracing::warn!(path = %path.display(), "Index file is empty; starting fresh");
            return Ok(Self::default());
        }
        serde_json::from_str::<Self>(&raw)
            .with_context(|| format!("failed to parse index JSON {}", path.display()))
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        let content = serde_json::to_string_pretty(self)?;
        atomic_write(path, content.as_bytes())
    }

    /// First existing copy a new take must not replace. With `spec` (the verified format of the
    /// new take), copies of lower quality do not count.
    pub fn find_duplicate(
        &self,
        config: &Config,
        meta: &TrackMetadata,
        spec: Option<&PcmSpec>,
    ) -> Option<PathBuf> {
        self.existing_copies(config, meta)
            .into_iter()
            .find(|(path, manual)| *manual || !spec.is_some_and(|s| is_upgrade(config, s, path)))
            .map(|(path, _)| path)
    }

    /// Copies of lower quality than `spec`, to be removed once the better take is saved.
    pub fn superseded_copies(
        &self,
        config: &Config,
        meta: &TrackMetadata,
        spec: &PcmSpec,
    ) -> Vec<PathBuf> {
        self.existing_copies(config, meta)
            .into_iter()
            .filter(|(path, manual)| !manual && is_upgrade(config, spec, path))
            .map(|(path, _)| path)
            .collect()
    }

    /// `(path, is_manual)` of every copy of the track on disk.
    fn existing_copies(&self, config: &Config, meta: &TrackMetadata) -> Vec<(PathBuf, bool)> {
        let track_id = meta.track_identity_key();
        let canonical = meta.canonical_key();
        let target_path = render_track_path(config, meta);

        let mut copies: Vec<_> = self
            .entries
            .iter()
            .filter(|e| {
                (!track_id.starts_with("canonical:") && e.track_id == track_id)
                    || e.canonical_key == canonical
                    || e.file_path == target_path
            })
            .map(|e| (e.file_path.clone(), e.manual || !e.sources.is_empty()))
            .collect();
        if copies.iter().all(|(path, _)| *path != target_path) {
            copies.push((target_path, false));
        }
        copies.retain(|(path, _)| file_exists_non_empty(path));
        copies
    }

    pub fn record_entry(
        &mut self,
        meta: &TrackMetadata,
        file_path: PathBuf,
        duration_ms: u64,
        enrichment: Option<EnrichmentRecord>,
    ) {
        self.record_entry_inner(meta, file_path, duration_ms, enrichment, true, Vec::new());
    }

    pub fn record_manual_entry(
        &mut self,
        meta: &TrackMetadata,
        file_path: PathBuf,
        duration_ms: u64,
        enrichment: Option<EnrichmentRecord>,
        sources: Vec<String>,
    ) {
        // Manual takes never evict earlier takes of the same track at different paths
        self.record_entry_inner(meta, file_path, duration_ms, enrichment, false, sources);
    }

    fn record_entry_inner(
        &mut self,
        meta: &TrackMetadata,
        file_path: PathBuf,
        duration_ms: u64,
        enrichment: Option<EnrichmentRecord>,
        evict_same_track: bool,
        sources: Vec<String>,
    ) {
        let track_id = meta.track_identity_key();
        let canonical = meta.canonical_key();

        if evict_same_track {
            self.entries.retain(|e| {
                e.file_path != file_path
                    && e.canonical_key != canonical
                    && (track_id.starts_with("canonical:") || e.track_id != track_id)
            });
        } else {
            self.entries.retain(|e| e.file_path != file_path);
        }

        let now = now_unix();

        self.entries.push(RecordedEntry {
            track_id,
            canonical_key: canonical,
            title: meta.title.clone(),
            artist: meta.primary_artist().to_string(),
            album: meta.album.clone(),
            file_path,
            recorded_at_unix: now,
            duration_ms,
            enrichment,
            sources,
            manual: !evict_same_track,
        });
    }

    #[cfg(test)]
    pub fn find_by_path(&self, path: &Path) -> Option<&RecordedEntry> {
        self.entries.iter().find(|e| e.file_path == path)
    }

    pub fn set_enrichment_for_path(
        &mut self,
        path: &Path,
        enrichment: Option<EnrichmentRecord>,
    ) -> bool {
        let Some(entry) = self.entries.iter_mut().find(|e| e.file_path == path) else {
            return false;
        };
        if entry.enrichment == enrichment {
            return false;
        }
        entry.enrichment = enrichment;
        true
    }

    pub fn prune_missing(&mut self) -> usize {
        let before = self.entries.len();
        let mut seen_paths = HashSet::new();
        self.entries.retain(|e| {
            file_exists_non_empty(&e.file_path) && seen_paths.insert(e.file_path.clone())
        });
        before.saturating_sub(self.entries.len())
    }
}

/// Write `bytes` to `path` via a fsynced unique temp file and rename, so a crash never leaves
/// a truncated or empty file behind.
pub fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create dir {}", parent.display()))?;
    }
    let seq = SAVE_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut tmp_os = path.as_os_str().to_os_string();
    tmp_os.push(format!(".{}.{seq}.tmp", std::process::id()));
    let tmp_path = PathBuf::from(tmp_os);
    let res = (|| {
        let mut file = std::fs::File::create(&tmp_path)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        std::fs::rename(&tmp_path, path)
    })();
    if let Err(err) = res {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(err).with_context(|| format!("failed to write {}", path.display()));
    }
    Ok(())
}

/// Whether a take in `spec` beats the FLAC at `existing`: no worse in rate and bit depth, better
/// in at least one. Other formats never count as an upgrade.
pub fn is_upgrade(config: &Config, spec: &PcmSpec, existing: &Path) -> bool {
    if config.audio.format != OutputFormat::Flac {
        return false;
    }
    let (Some(bps), Some((old_rate, old_channels, old_bps))) =
        (spec.format.flac_bps(), read_flac_stream_params(existing))
    else {
        return false;
    };
    spec.channels == old_channels
        && spec.sample_rate >= old_rate
        && bps >= old_bps
        && (spec.sample_rate > old_rate || bps > old_bps)
}

/// Delete a replaced recording, its `.lrc` sidecar and the folders this leaves empty.
pub fn remove_recording(output_dir: &Path, path: &Path) -> std::io::Result<()> {
    std::fs::remove_file(path)?;
    let _ = std::fs::remove_file(path.with_extension("lrc"));
    for dir in path.ancestors().skip(1) {
        // remove_dir fails on non-empty folders, which ends the walk
        if dir == output_dir || !dir.starts_with(output_dir) || std::fs::remove_dir(dir).is_err() {
            break;
        }
    }
    Ok(())
}

pub fn file_exists_non_empty(path: &Path) -> bool {
    std::fs::metadata(path)
        .map(|m| m.is_file() && m.len() > 0)
        .unwrap_or(false)
}

/// Cap a path segment to `MAX_COMPONENT_BYTES` on a UTF-8 boundary, leaving room for a
/// collision suffix and file extension within Linux's 255-byte per-segment limit.
fn cap_component_bytes(s: &str) -> &str {
    if s.len() <= MAX_COMPONENT_BYTES {
        return s;
    }
    let mut cut = MAX_COMPONENT_BYTES;
    while !s.is_char_boundary(cut) {
        cut -= 1;
    }
    s[..cut].trim_end_matches(|c: char| c.is_whitespace() || c == '.')
}

pub fn sanitize_component(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut last_space = false;

    for ch in raw.chars() {
        let mapped = match ch {
            '/' | '\\' | '\0' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            c if c.is_control() => continue,
            c => c,
        };
        if mapped.is_whitespace() {
            if !last_space {
                out.push(' ');
                last_space = true;
            }
        } else {
            out.push(mapped);
            last_space = false;
        }
    }

    let trimmed = cap_component_bytes(out.trim().trim_matches('.'));
    if trimmed.is_empty() {
        "Unknown".to_string()
    } else {
        trimmed.to_string()
    }
}

pub fn render_track_path(config: &Config, meta: &TrackMetadata) -> PathBuf {
    render_track_path_with_ext(config, meta, config.audio.format.extension())
}

pub fn render_track_path_with_ext(config: &Config, meta: &TrackMetadata, ext: &str) -> PathBuf {
    let artist = sanitize_component(meta.primary_artist());
    let album_artist = sanitize_component(meta.primary_album_artist());
    let album = sanitize_component(if meta.album.trim().is_empty() {
        "Unknown Album"
    } else {
        &meta.album
    });
    let title = sanitize_component(&meta.title);
    let year = sanitize_component(meta.year().unwrap_or("Unknown"));
    let disc_number = meta
        .disc_number
        .filter(|&d| d > 0)
        .map(|d| d.to_string())
        .unwrap_or_else(|| "1".to_string());

    let trimmed_template = config.path_template.trim();
    let base_template = if let Some(prefix) = trimmed_template.strip_suffix(".{ext}") {
        prefix
    } else if let Some((prefix, suffix)) = trimmed_template.rsplit_once('.')
        && !suffix.contains(['/', '\\'])
        && crate::config::OutputFormat::is_known_extension(suffix)
    {
        prefix
    } else {
        trimmed_template
    };

    let mut template = base_template.to_string();
    let track_number = match meta.track_number.filter(|&t| t > 0) {
        Some(num) => format!("{num:02}"),
        None => {
            template = template
                .replace("{track_number} - ", "")
                .replace("{track_number}-", "")
                .replace("{track_number} ", "");
            "00".to_string()
        }
    };

    // Single pass so metadata containing e.g. "{album}" is never expanded again.
    let mut rendered = String::with_capacity(template.len());
    let mut rest = template.as_str();
    while let Some(start) = rest.find('{') {
        rendered.push_str(&rest[..start]);
        let token = &rest[start..];
        let value = token.find('}').and_then(|end| {
            let v = match &token[1..end] {
                "ext" => ext,
                "track_number" => &track_number,
                "artist" => &artist,
                "album_artist" => &album_artist,
                "album" => &album,
                "disc_number" => &disc_number,
                "title" => &title,
                "year" => &year,
                _ => return None,
            };
            Some((v, end))
        });
        match value {
            Some((v, end)) => {
                rendered.push_str(v);
                rest = &token[end + 1..];
            }
            None => {
                rendered.push('{');
                rest = &token[1..];
            }
        }
    }
    rendered.push_str(rest);

    let mut path = config.resolved_output_dir();
    for segment in rendered.split(['/', '\\']) {
        let clean_seg = cap_component_bytes(segment.trim());
        if clean_seg.is_empty() || clean_seg == "." || clean_seg == ".." {
            continue;
        }
        path.push(clean_seg);
    }

    let mut os = path.into_os_string();
    os.push(".");
    os.push(ext);
    PathBuf::from(os)
}

#[cfg(test)]
pub fn unique_track_path(
    config: &Config,
    meta: &TrackMetadata,
    reserved: &HashSet<PathBuf>,
) -> PathBuf {
    unique_track_path_with_ext(config, meta, config.audio.format.extension(), reserved)
}

pub fn unique_track_path_with_ext(
    config: &Config,
    meta: &TrackMetadata,
    ext: &str,
    reserved: &HashSet<PathBuf>,
) -> PathBuf {
    next_free_path(render_track_path_with_ext(config, meta, ext), reserved)
}

/// `base` if free, else the first free `stem (n).ext` sibling (n >= 2).
pub fn next_free_path(base: PathBuf, reserved: &HashSet<PathBuf>) -> PathBuf {
    if !base.exists() && !reserved.contains(&base) {
        return base;
    }

    let parent = base.parent().map(Path::to_path_buf).unwrap_or_default();
    let stem = base
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "recording".to_string());
    let ext = base
        .extension()
        .map(|e| e.to_string_lossy().into_owned())
        .unwrap_or_default();

    for n in 2u32.. {
        let filename = if ext.is_empty() {
            format!("{stem} ({n})")
        } else {
            format!("{stem} ({n}).{ext}")
        };
        let candidate = parent.join(filename);
        if !candidate.exists() && !reserved.contains(&candidate) {
            return candidate;
        }
    }

    base
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_meta() -> TrackMetadata {
        TrackMetadata {
            track_id: "/org/mpris/MediaPlayer2/Track/abc123".to_string(),
            title: "Time: Pink/Floyd?".to_string(),
            artists: vec!["Pink Floyd".to_string()],
            album: "The Dark Side of the Moon".to_string(),
            album_artists: vec!["Pink Floyd".to_string()],
            track_number: Some(4),
            disc_number: Some(1),
            content_created: Some("1973-03-01".to_string()),
            art_url: None,
            length_us: 413_000_000,
            ..Default::default()
        }
    }

    #[test]
    fn renders_sanitized_path_with_track_number() {
        let cfg = Config {
            output_dir: "/music/out".to_string(),
            ..Default::default()
        };
        let meta = sample_meta();

        let rendered = render_track_path(&cfg, &meta);
        assert_eq!(
            rendered,
            PathBuf::from(
                "/music/out/Pink Floyd/The Dark Side of the Moon/04 - Time_ Pink_Floyd_.flac"
            )
        );
    }

    #[test]
    fn omits_missing_track_number_prefix_cleanly() {
        let cfg = Config {
            output_dir: "/music/out".to_string(),
            ..Default::default()
        };
        let mut meta = sample_meta();
        meta.track_number = None;

        let rendered = render_track_path(&cfg, &meta);
        assert_eq!(
            rendered,
            PathBuf::from("/music/out/Pink Floyd/The Dark Side of the Moon/Time_ Pink_Floyd_.flac")
        );
    }

    #[test]
    fn duplicate_check_allows_rerecord_if_file_was_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            output_dir: dir.path().to_string_lossy().to_string(),
            ..Default::default()
        };

        let meta = sample_meta();
        let target = render_track_path(&cfg, &meta);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(&target, b"flac-data").unwrap();

        let mut index = RecordedIndex::default();
        index.record_entry(&meta, target.clone(), 413_000, None);
        assert_eq!(
            index.find_duplicate(&cfg, &meta, None),
            Some(target.clone())
        );

        // Delete the file from disk -> should no longer count as duplicate
        std::fs::remove_file(&target).unwrap();
        assert_eq!(index.find_duplicate(&cfg, &meta, None), None);
    }

    #[test]
    fn renders_extension_dynamically_for_configured_output_format() {
        let meta = sample_meta();

        let mut cfg = Config {
            output_dir: "/music/out".to_string(),
            ..Default::default()
        };
        cfg.audio.format = crate::config::OutputFormat::Mp3;
        assert_eq!(
            render_track_path(&cfg, &meta),
            PathBuf::from(
                "/music/out/Pink Floyd/The Dark Side of the Moon/04 - Time_ Pink_Floyd_.mp3"
            )
        );

        cfg.path_template = "{artist}/{title}.{ext}".to_string();
        cfg.audio.format = crate::config::OutputFormat::Opus;
        assert_eq!(
            render_track_path(&cfg, &meta),
            PathBuf::from("/music/out/Pink Floyd/Time_ Pink_Floyd_.opus")
        );

        cfg.path_template = "{artist}/{title}".to_string();
        cfg.audio.format = crate::config::OutputFormat::Wav;
        assert_eq!(
            render_track_path(&cfg, &meta),
            PathBuf::from("/music/out/Pink Floyd/Time_ Pink_Floyd_.wav")
        );

        // Non-flac hardcoded extension switches cleanly too
        cfg.path_template = "{artist}/{title}.mp3".to_string();
        cfg.audio.format = crate::config::OutputFormat::Opus;
        assert_eq!(
            render_track_path(&cfg, &meta),
            PathBuf::from("/music/out/Pink Floyd/Time_ Pink_Floyd_.opus")
        );

        // Dotted title with extensionless template appends extension instead of truncating or skipping
        let mut dotted = sample_meta();
        dotted.title = "Mr. Brightside".to_string();
        cfg.path_template = "{artist}/{title}".to_string();
        cfg.audio.format = crate::config::OutputFormat::Wav;
        assert_eq!(
            render_track_path(&cfg, &dotted),
            PathBuf::from("/music/out/Pink Floyd/Mr. Brightside.wav")
        );

        // Title ending in a known audio extension or containing literal `{ext}` stays intact
        let mut audio_named = sample_meta();
        audio_named.title = "demo.wav".to_string();
        cfg.path_template = "{artist}/{title}".to_string();
        cfg.audio.format = crate::config::OutputFormat::Flac;
        assert_eq!(
            render_track_path(&cfg, &audio_named),
            PathBuf::from("/music/out/Pink Floyd/demo.wav.flac")
        );

        let mut literal_ext = sample_meta();
        literal_ext.title = "Song {ext}".to_string();
        cfg.path_template = "{artist}/{title}.{ext}".to_string();
        cfg.audio.format = crate::config::OutputFormat::Mp3;
        assert_eq!(
            render_track_path(&cfg, &literal_ext),
            PathBuf::from("/music/out/Pink Floyd/Song {ext}.mp3")
        );
    }

    #[test]
    fn enrichment_record_deserializes_legacy_index_and_roundtrips() {
        let legacy_json = r#"{
          "entries": [
            {
              "track_id": "/track/legacy",
              "canonical_key": "pink floyd::time::dsotm",
              "title": "Time",
              "artist": "Pink Floyd",
              "album": "DSOTM",
              "file_path": "/music/time.flac",
              "recorded_at_unix": 1700000000,
              "duration_ms": 413000
            }
          ]
        }"#;
        let mut index: RecordedIndex = serde_json::from_str(legacy_json).unwrap();
        assert_eq!(index.entries.len(), 1);
        assert!(index.entries[0].enrichment.is_none());
        assert!(index.entries[0].sources.is_empty());

        // Serializing without enrichment omits the field
        let serialized_none = serde_json::to_string(&index).unwrap();
        assert!(!serialized_none.contains("\"enrichment\""));
        assert!(!serialized_none.contains("\"sources\""));

        let rec = EnrichmentRecord::new(
            1_764_370_000,
            vec![
                "musicbrainz".to_string(),
                "lrclib".to_string(),
                "musicbrainz".to_string(),
            ],
        );
        assert_eq!(rec.answered, vec!["musicbrainz", "lrclib"]);
        assert!(rec.has_answered("musicbrainz"));
        assert!(!rec.has_answered("deezer_itunes"));
        assert!(rec.covers_all(&["musicbrainz", "lrclib"]));
        assert!(!rec.covers_all(&["musicbrainz", "deezer_itunes"]));

        let thirty_days = 30 * 86_400;
        assert!(!rec.is_expired(1_764_370_000 + thirty_days - 1, 30));
        assert!(rec.is_expired(1_764_370_000 + thirty_days, 30));
        assert!(!rec.is_expired(1_764_370_000 + 365 * 86_400, 0));

        let path = Path::new("/music/time.flac");
        assert!(!index.set_enrichment_for_path(Path::new("/music/other.flac"), Some(rec.clone())));
        assert!(index.set_enrichment_for_path(path, Some(rec.clone())));
        assert!(!index.set_enrichment_for_path(path, Some(rec.clone())));

        let dir = tempfile::tempdir().unwrap();
        let idx_path = dir.path().join("recorded_index.json");
        index.save(&idx_path).unwrap();
        let reloaded = RecordedIndex::load(&idx_path).unwrap();
        assert_eq!(
            reloaded
                .find_by_path(path)
                .and_then(|e| e.enrichment.as_ref()),
            Some(&rec)
        );
        // Atomic save leaves no leftover .tmp files behind
        let leftover_tmps: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftover_tmps.is_empty());
    }

    #[test]
    fn unique_track_path_appends_collision_suffixes() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            output_dir: dir.path().to_string_lossy().to_string(),
            ..Default::default()
        };
        let meta = sample_meta();
        let mut reserved = HashSet::new();

        let first = unique_track_path(&cfg, &meta, &reserved);
        assert_eq!(first, render_track_path(&cfg, &meta));
        // Reserve before the file exists on disk to simulate an in-flight save task
        reserved.insert(first.clone());

        let second = unique_track_path(&cfg, &meta, &reserved);
        assert_eq!(
            second.file_name().unwrap().to_string_lossy(),
            "04 - Time_ Pink_Floyd_ (2).flac"
        );
        std::fs::create_dir_all(first.parent().unwrap()).unwrap();
        std::fs::write(&first, b"take-1").unwrap();
        std::fs::write(&second, b"take-2").unwrap();
        reserved.clear();

        let third = unique_track_path(&cfg, &meta, &reserved);
        assert_eq!(
            third.file_name().unwrap().to_string_lossy(),
            "04 - Time_ Pink_Floyd_ (3).flac"
        );

        let mut index = RecordedIndex::default();
        index.record_manual_entry(&meta, first.clone(), 10_000, None, Vec::new());
        index.record_manual_entry(&meta, second.clone(), 12_000, None, Vec::new());
        assert_eq!(index.entries.len(), 2);
        assert!(index.find_by_path(&first).is_some());
        assert!(index.find_by_path(&second).is_some());
    }

    #[test]
    fn atomic_save_roundtrips_and_empty_index_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sub/index.json");
        let index = RecordedIndex::default();
        index.save(&path).unwrap();
        assert!(RecordedIndex::load(&path).unwrap().entries.is_empty());
        assert_eq!(
            std::fs::read_dir(path.parent().unwrap()).unwrap().count(),
            1
        );

        std::fs::write(&path, "  \n").unwrap();
        assert!(RecordedIndex::load_strict(&path).is_err());
        assert!(RecordedIndex::load(&path).unwrap().entries.is_empty());
    }

    #[test]
    fn sanitize_component_caps_long_names_on_char_boundary() {
        let out = sanitize_component(&"音".repeat(90));
        assert_eq!(out, "音".repeat(66));

        let dotted = format!("{}. .x", "a".repeat(197));
        assert_eq!(sanitize_component(&dotted), "a".repeat(197));

        let cfg = Config {
            output_dir: "/music/out".to_string(),
            path_template: "{artist} - {title}.flac".to_string(),
            ..Default::default()
        };
        let mut meta = sample_meta();
        meta.artists = vec!["a".repeat(150)];
        meta.title = "b".repeat(150);
        let rendered = render_track_path(&cfg, &meta);
        let file_name = rendered.file_name().unwrap().to_str().unwrap();
        assert!(file_name.ends_with(".flac"), "{file_name}");
        assert!(
            file_name.len() <= MAX_COMPONENT_BYTES + ".flac".len(),
            "filename too long: {} bytes",
            file_name.len()
        );
    }

    #[test]
    fn template_placeholders_in_metadata_are_not_expanded() {
        let cfg = Config {
            output_dir: "/music/out".to_string(),
            ..Default::default()
        };
        let mut meta = sample_meta();
        meta.artists = vec!["{album}".to_string()];
        meta.title = "{track_number} {title}".to_string();

        let rendered = render_track_path(&cfg, &meta);
        assert_eq!(
            rendered,
            PathBuf::from(
                "/music/out/{album}/The Dark Side of the Moon/04 - {track_number} {title}.flac"
            )
        );
    }

    fn write_stub_flac(path: &Path, sample_rate: u32, channels: u16, bps: u16) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut bytes = Vec::with_capacity(42);
        bytes.extend_from_slice(b"fLaC");
        bytes.extend_from_slice(&[0x80, 0x00, 0x00, 0x22]);
        let mut streaminfo = [0u8; 34];
        let packed: u64 = ((sample_rate as u64) << 44)
            | ((((channels - 1) as u64) & 0x7) << 41)
            | ((((bps - 1) as u64) & 0x1F) << 36);
        streaminfo[10..18].copy_from_slice(&packed.to_be_bytes());
        bytes.extend_from_slice(&streaminfo);
        std::fs::write(path, bytes).unwrap();
    }

    #[test]
    fn is_upgrade_checks_rate_bit_depth_channels_and_format() {
        use crate::audio::SampleFormat;

        let dir = tempfile::tempdir().unwrap();
        let flac_path = dir.path().join("track.flac");
        write_stub_flac(&flac_path, 48_000, 2, 24);

        let mut cfg = Config::default();
        cfg.audio.format = OutputFormat::Flac;

        // Higher rate or bit depth (with neither lower) counts as an upgrade
        assert!(is_upgrade(
            &cfg,
            &PcmSpec::new(96_000, 2, SampleFormat::S24),
            &flac_path
        ));
        assert!(is_upgrade(
            &cfg,
            &PcmSpec::new(48_000, 2, SampleFormat::S32),
            &flac_path
        ));

        // Equal quality, mixed trade-offs, channel mismatch, or non-FLAC config do not upgrade
        assert!(!is_upgrade(
            &cfg,
            &PcmSpec::new(48_000, 2, SampleFormat::S24),
            &flac_path
        ));
        assert!(!is_upgrade(
            &cfg,
            &PcmSpec::new(96_000, 2, SampleFormat::S16),
            &flac_path
        ));
        assert!(!is_upgrade(
            &cfg,
            &PcmSpec::new(44_100, 2, SampleFormat::S32),
            &flac_path
        ));
        assert!(!is_upgrade(
            &cfg,
            &PcmSpec::new(96_000, 6, SampleFormat::S24),
            &flac_path
        ));

        cfg.audio.format = OutputFormat::Mp3;
        assert!(!is_upgrade(
            &cfg,
            &PcmSpec::new(96_000, 2, SampleFormat::S24),
            &flac_path
        ));
    }

    #[test]
    fn remove_recording_deletes_sidecar_and_empty_dirs_only() {
        let dir = tempfile::tempdir().unwrap();
        let out_dir = dir.path();
        let audio = out_dir.join("Artist/Album/01 - Track.flac");
        let lrc = audio.with_extension("lrc");
        let sibling_dir = out_dir.join("Artist/OtherAlbum");
        let sibling_file = sibling_dir.join("02 - Keep.flac");

        std::fs::create_dir_all(audio.parent().unwrap()).unwrap();
        std::fs::create_dir_all(&sibling_dir).unwrap();
        std::fs::write(&audio, b"flac").unwrap();
        std::fs::write(&lrc, b"[00:00.00] hi").unwrap();
        std::fs::write(&sibling_file, b"keep").unwrap();

        remove_recording(out_dir, &audio).unwrap();
        assert!(!audio.exists());
        assert!(!lrc.exists());
        assert!(!out_dir.join("Artist/Album").exists());
        assert!(sibling_file.exists());

        // Removing the last file cleans up Artist/ too, but never out_dir itself
        remove_recording(out_dir, &sibling_file).unwrap();
        assert!(!out_dir.join("Artist").exists());
        assert!(out_dir.exists());
    }
}

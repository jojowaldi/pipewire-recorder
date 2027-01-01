use std::borrow::Cow;
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use tokio::io::{AsyncWrite, AsyncWriteExt, BufWriter};
use tokio::process::Command;
use tokio::sync::Mutex;
use tracing::{debug, warn};

use crate::audio::{
    PCM_CHUNK_BYTES, PcmSource, PcmSpec, SampleFormat, convert_f32le_to_s24le, mixdown_to_stereo,
    stereo_mix_spec,
};
use crate::config::{Config, MultiStreamLayout, OutputFormat};
use crate::enrichment::EnrichedMetadata;
use crate::mpris::TrackMetadata;
use crate::pipewire::ChannelSource;

const MAX_COVER_ART_BYTES: u64 = 20 * 1024 * 1024;

pub struct CoverArtCache {
    max_entries: usize,
    order: VecDeque<String>,
    entries: HashMap<String, Vec<u8>>,
}

impl Default for CoverArtCache {
    fn default() -> Self {
        Self::new(32)
    }
}

impl CoverArtCache {
    pub fn new(max_entries: usize) -> Self {
        Self {
            max_entries: max_entries.max(1),
            order: VecDeque::new(),
            entries: HashMap::new(),
        }
    }

    pub fn get(&self, url: &str) -> Option<&Vec<u8>> {
        self.entries.get(url)
    }

    pub fn insert(&mut self, url: String, data: Vec<u8>) {
        if self.entries.contains_key(&url) {
            return;
        }
        if self.entries.len() >= self.max_entries
            && let Some(oldest) = self.order.pop_front()
        {
            self.entries.remove(&oldest);
        }
        self.order.push_back(url.clone());
        self.entries.insert(url, data);
    }
}

pub fn detect_image_extension(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        Some("jpg")
    } else if bytes.starts_with(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]) {
        Some("png")
    } else if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        Some("webp")
    } else {
        None
    }
}

fn decode_base64(input: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(input.len() * 3 / 4);
    let mut buf: u32 = 0;
    let mut bits: u8 = 0;

    for b in input.bytes() {
        if b.is_ascii_whitespace() {
            continue;
        }
        if b == b'=' {
            break;
        }
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            _ => return None,
        };
        buf = (buf << 6) | (val as u32);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((buf >> bits) & 0xFF) as u8);
        }
    }
    Some(out)
}

fn decode_data_uri(url: &str) -> Option<Vec<u8>> {
    let rest = url.strip_prefix("data:")?;
    let (header, payload) = rest.split_once(',')?;
    let header_lc = header.to_ascii_lowercase();
    if !header_lc.starts_with("image/") || !header_lc.contains(";base64") {
        return None;
    }
    decode_base64(payload)
}

async fn convert_webp_to_png(webp_bytes: &[u8]) -> Option<Vec<u8>> {
    let mut child = match Command::new("ffmpeg")
        .args([
            "-v",
            "error",
            "-i",
            "pipe:0",
            "-frames:v",
            "1",
            "-f",
            "image2pipe",
            "-vcodec",
            "png",
            "pipe:1",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
    {
        Ok(c) => c,
        Err(err) => {
            warn!(
                error = %err,
                "Cannot convert WebP cover art to PNG (ffmpeg not available); skipping artwork"
            );
            return None;
        }
    };

    let stdin = child.stdin.take();
    let convert = async {
        let write_stdin = async {
            if let Some(mut stdin) = stdin {
                let _ = stdin.write_all(webp_bytes).await;
                let _ = stdin.shutdown().await;
            }
        };
        let (_, output) = tokio::join!(write_stdin, child.wait_with_output());
        output
    };

    match tokio::time::timeout(Duration::from_secs(15), convert).await {
        Ok(Ok(out))
            if out.status.success() && detect_image_extension(&out.stdout) == Some("png") =>
        {
            Some(out.stdout)
        }
        Ok(Ok(out)) => {
            let stderr = String::from_utf8_lossy(&out.stderr);
            warn!(
                stderr = %stderr.trim(),
                "ffmpeg failed converting WebP cover art to PNG; skipping artwork"
            );
            None
        }
        Ok(Err(err)) => {
            warn!(error = %err, "Failed waiting on ffmpeg WebP conversion");
            None
        }
        Err(_) => {
            warn!("Timed out converting WebP cover art to PNG with ffmpeg; skipping artwork");
            None
        }
    }
}

fn decode_file_url(url: &str) -> Option<PathBuf> {
    let raw = url.strip_prefix("file://")?;
    // RFC 8089: "file://localhost/path" is the same as "file:///path".
    let raw = raw
        .strip_prefix("localhost")
        .filter(|r| r.starts_with('/'))
        .unwrap_or(raw);
    let mut bytes = Vec::with_capacity(raw.len());
    let raw_bytes = raw.as_bytes();
    let mut i = 0;
    while i < raw_bytes.len() {
        if raw_bytes[i] == b'%'
            && i + 2 < raw_bytes.len()
            && let Ok(hex_str) = std::str::from_utf8(&raw_bytes[i + 1..i + 3])
            && let Ok(val) = u8::from_str_radix(hex_str, 16)
        {
            bytes.push(val);
            i += 3;
            continue;
        }
        bytes.push(raw_bytes[i]);
        i += 1;
    }
    let decoded = String::from_utf8(bytes).ok()?;
    Some(PathBuf::from(decoded))
}

pub async fn fetch_cover_art(
    art_url: &str,
    cache: &Mutex<CoverArtCache>,
) -> Result<Option<Vec<u8>>> {
    let trimmed = art_url.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let is_data_uri = trimmed.starts_with("data:");
    if !is_data_uri && let Some(cached) = cache.lock().await.get(trimmed).cloned() {
        return Ok(Some(cached));
    }

    let raw_bytes = if is_data_uri {
        let Some(decoded) = decode_data_uri(trimmed) else {
            return Ok(None);
        };
        decoded
    } else if trimmed.starts_with("file://") {
        let Some(path) = decode_file_url(trimmed) else {
            return Ok(None);
        };
        let md = tokio::fs::metadata(&path)
            .await
            .with_context(|| format!("failed to stat local cover art {}", path.display()))?;
        if !md.is_file() || md.len() > MAX_COVER_ART_BYTES {
            anyhow::bail!(
                "local cover art {} is not a regular file of at most 20 MiB",
                path.display()
            );
        }
        tokio::fs::read(&path)
            .await
            .with_context(|| format!("failed to read local cover art {}", path.display()))?
    } else if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        let output = Command::new("curl")
            .args([
                "--silent",
                "--show-error",
                "--fail",
                "--location",
                "--max-time",
                "15",
                "--max-filesize",
                "20M",
                trimmed,
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .await
            .context("failed to execute curl for album art")?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("curl failed fetching {}: {}", trimmed, stderr.trim());
        }
        output.stdout
    } else {
        return Ok(None);
    };

    let bytes = match detect_image_extension(&raw_bytes) {
        Some("jpg") | Some("png") => raw_bytes,
        Some("webp") => match convert_webp_to_png(&raw_bytes).await {
            Some(png) => png,
            None => return Ok(None),
        },
        _ => return Ok(None),
    };

    if !is_data_uri {
        cache
            .lock()
            .await
            .insert(trimmed.to_string(), bytes.clone());
    }
    Ok(Some(bytes))
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

fn binary_in_path(name: &str) -> bool {
    let Some(paths) = std::env::var_os("PATH") else {
        return false;
    };
    std::env::split_paths(&paths).any(|dir| is_executable_file(&dir.join(name)))
}

pub fn has_ffmpeg_in_path() -> bool {
    binary_in_path("ffmpeg")
}

pub fn check_tool_in_path(name: &str) -> Result<()> {
    if !binary_in_path(name) {
        anyhow::bail!("required tool '{name}' is not installed or not on PATH");
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MultiStreamEncodingPlan {
    SeparateChannels(OutputFormat),
    MultiTrackMka,
    MixDown(OutputFormat),
}

impl MultiStreamEncodingPlan {
    pub fn extension(self) -> &'static str {
        match self {
            Self::SeparateChannels(fmt) | Self::MixDown(fmt) => fmt.extension(),
            Self::MultiTrackMka => "mka",
        }
    }
}

/// Resolve the effective multi-stream encoding plan and optional fallback notice.
/// Handles FLAC >8-channel and lossy channel limits cleanly.
pub fn resolve_multi_stream_plan(
    format: OutputFormat,
    layout: MultiStreamLayout,
    total_channels: u16,
    sources: &[ChannelSource],
    ffmpeg_available: bool,
) -> (MultiStreamEncodingPlan, Option<String>) {
    let can_mka = ffmpeg_available
        && total_channels <= 63
        && !sources.is_empty()
        && sources.iter().all(|s| !s.channel_indices.is_empty());
    let all_sources_fit_flac = sources.iter().all(|s| s.channel_indices.len() <= 8);

    match layout {
        MultiStreamLayout::MixDown => (MultiStreamEncodingPlan::MixDown(format), None),
        MultiStreamLayout::MultiTrack => {
            if can_mka {
                (MultiStreamEncodingPlan::MultiTrackMka, None)
            } else {
                (
                    MultiStreamEncodingPlan::SeparateChannels(OutputFormat::Wav),
                    Some(format!(
                        "Multi-track .mka unavailable ({total_channels}ch, ffmpeg_available={ffmpeg_available}); falling back to multi-channel WAV (WAVEFORMATEXTENSIBLE)"
                    )),
                )
            }
        }
        MultiStreamLayout::SeparateChannels => {
            let max_channels = format.max_channels();
            if total_channels <= max_channels {
                (MultiStreamEncodingPlan::SeparateChannels(format), None)
            } else if can_mka && all_sources_fit_flac {
                (
                    MultiStreamEncodingPlan::MultiTrackMka,
                    Some(format!(
                        "{} supports at most {max_channels} channels ({total_channels} captured); falling back to multi-track .mka (lossless FLAC per track)",
                        format.extension().to_ascii_uppercase()
                    )),
                )
            } else {
                (
                    MultiStreamEncodingPlan::SeparateChannels(OutputFormat::Wav),
                    Some(format!(
                        "{} supports at most {max_channels} channels ({total_channels} captured); falling back to multi-channel WAV (WAVEFORMATEXTENSIBLE)",
                        format.extension().to_ascii_uppercase()
                    )),
                )
            }
        }
    }
}

pub fn check_multi_stream_plan_requirements(plan: MultiStreamEncodingPlan) -> Result<()> {
    match plan {
        MultiStreamEncodingPlan::SeparateChannels(fmt) | MultiStreamEncodingPlan::MixDown(fmt) => {
            check_format_requirements(fmt)
        }
        MultiStreamEncodingPlan::MultiTrackMka => check_tool_in_path("ffmpeg"),
    }
}

fn format_channel_range(indices: &[u16]) -> String {
    if indices.is_empty() {
        return String::new();
    }
    if indices.len() == 1 {
        return indices[0].to_string();
    }
    let is_contiguous = indices.windows(2).all(|w| w[1] == w[0].saturating_add(1));
    if is_contiguous {
        format!("{}-{}", indices[0], indices[indices.len() - 1])
    } else {
        indices
            .iter()
            .map(u16::to_string)
            .collect::<Vec<_>>()
            .join(",")
    }
}

pub fn source_display_name(src: &ChannelSource) -> String {
    let name = sanitize_tag_value(&src.display_name);
    if name.is_empty() {
        sanitize_tag_value(&src.target)
    } else {
        name
    }
}

pub fn format_stream_layout_tag(sources: &[ChannelSource]) -> Option<String> {
    let mut parts = Vec::new();
    for src in sources {
        if src.channel_indices.is_empty() {
            continue;
        }
        let range = format_channel_range(&src.channel_indices);
        let display = source_display_name(src);
        let names = if src.channel_names.len() == src.channel_indices.len() {
            src.channel_names
                .iter()
                .map(|s| sanitize_tag_value(s))
                .collect::<Vec<_>>()
                .join(",")
        } else {
            src.channel_indices
                .iter()
                .map(|c| format!("AUX{c}"))
                .collect::<Vec<_>>()
                .join(",")
        };
        parts.push(format!("{range}:{display} ({names})"));
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(";"))
    }
}

pub fn build_channel_source_tags(sources: &[ChannelSource]) -> Vec<(String, String)> {
    let mut tags = Vec::new();
    if let Some(layout) = format_stream_layout_tag(sources) {
        tags.push(("STREAM_LAYOUT".to_string(), layout));
    }
    for src in sources {
        let display = source_display_name(src);
        for (i, &ch_idx) in src.channel_indices.iter().enumerate() {
            let ch_name = src
                .channel_names
                .get(i)
                .map(|s| sanitize_tag_value(s))
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| format!("AUX{ch_idx}"));
            tags.push((
                format!("CHANNEL_{ch_idx}_SOURCE"),
                format!("{display} ({ch_name})"),
            ));
        }
    }
    tags
}

pub fn check_format_requirements(format: OutputFormat) -> Result<()> {
    match format {
        OutputFormat::Flac => {
            let mut missing = Vec::new();
            if !binary_in_path("flac") {
                missing.push("flac");
            }
            if !binary_in_path("metaflac") {
                missing.push("metaflac");
            }
            if !missing.is_empty() {
                anyhow::bail!(
                    "output format 'flac' requires {} to be installed and on PATH",
                    missing.join(" and ")
                );
            }
            Ok(())
        }
        OutputFormat::Mp3 | OutputFormat::Opus | OutputFormat::Ogg | OutputFormat::M4a => {
            if !binary_in_path("ffmpeg") {
                anyhow::bail!(
                    "output format '{}' requires 'ffmpeg' to be installed and on PATH",
                    format.extension()
                );
            }
            Ok(())
        }
        OutputFormat::Wav => Ok(()),
    }
}

fn sanitize_tag_value(val: &str) -> String {
    val.replace(['\r', '\n', '\0'], " ").trim().to_string()
}

fn sanitize_multiline_tag_value(val: &str) -> String {
    val.replace("\r\n", "\n")
        .replace('\r', "\n")
        .replace('\0', "")
        .trim()
        .to_string()
}

fn sanitize_opt(val: Option<&str>) -> Option<String> {
    val.map(sanitize_tag_value).filter(|s| !s.is_empty())
}

fn sanitize_list(vals: &[String]) -> Vec<String> {
    vals.iter()
        .map(|s| sanitize_tag_value(s))
        .filter(|s| !s.is_empty())
        .collect()
}

struct ResolvedTags {
    title: Option<String>,
    artists: Vec<String>,
    album: Option<String>,
    album_artists: Vec<String>,
    track_number: Option<u32>,
    track_total: Option<u32>,
    disc_number: Option<u32>,
    disc_total: Option<u32>,
    date: Option<String>,
    original_date: Option<String>,
    genres: Vec<String>,
    composers: Vec<String>,
    lyricists: Vec<String>,
    lyrics: Option<String>,
    unsynced_lyrics: Option<String>,
    bpm: Option<u32>,
    comments: Vec<String>,
    source_url: Option<String>,
    isrc: Option<String>,
    label: Option<String>,
    musicbrainz_track_id: Option<String>,
    musicbrainz_album_id: Option<String>,
    musicbrainz_artist_id: Option<String>,
    track_id: Option<String>,
}

impl ResolvedTags {
    /// (ffmpeg key, Vorbis comment key, values) per tag, shared by the ffmpeg and FLAC paths.
    fn into_tag_list(self) -> Vec<(&'static str, &'static str, Vec<String>)> {
        fn one(v: Option<String>) -> Vec<String> {
            v.into_iter().collect()
        }
        fn num(v: Option<u32>) -> Vec<String> {
            v.map(|n| n.to_string()).into_iter().collect()
        }
        vec![
            ("title", "TITLE", one(self.title)),
            ("artist", "ARTIST", self.artists),
            ("album", "ALBUM", one(self.album)),
            ("album_artist", "ALBUMARTIST", self.album_artists),
            ("track", "TRACKNUMBER", num(self.track_number)),
            ("disc", "DISCNUMBER", num(self.disc_number)),
            ("date", "DATE", one(self.date)),
            ("genre", "GENRE", self.genres),
            ("composer", "COMPOSER", self.composers),
            ("lyricist", "LYRICIST", self.lyricists),
            ("lyrics", "LYRICS", one(self.lyrics)),
            (
                "UNSYNCEDLYRICS",
                "UNSYNCEDLYRICS",
                one(self.unsynced_lyrics),
            ),
            ("bpm", "BPM", num(self.bpm)),
            ("comment", "COMMENT", self.comments),
            ("SOURCE_URL", "SOURCE_URL", one(self.source_url)),
            ("ORIGINALDATE", "ORIGINALDATE", one(self.original_date)),
            ("TRACKTOTAL", "TRACKTOTAL", num(self.track_total)),
            ("DISCTOTAL", "DISCTOTAL", num(self.disc_total)),
            ("ISRC", "ISRC", one(self.isrc)),
            ("LABEL", "LABEL", one(self.label)),
            (
                "MUSICBRAINZ_TRACKID",
                "MUSICBRAINZ_TRACKID",
                one(self.musicbrainz_track_id),
            ),
            (
                "MUSICBRAINZ_ALBUMID",
                "MUSICBRAINZ_ALBUMID",
                one(self.musicbrainz_album_id),
            ),
            (
                "MUSICBRAINZ_ARTISTID",
                "MUSICBRAINZ_ARTISTID",
                one(self.musicbrainz_artist_id),
            ),
            ("TRACK_ID", "TRACK_ID", one(self.track_id)),
        ]
    }

    fn from_metadata(meta: &TrackMetadata, enriched: Option<&EnrichedMetadata>) -> Self {
        let artists = sanitize_list(&meta.artists);
        let mut album_artists = sanitize_list(&meta.album_artists);
        if album_artists.is_empty()
            && !meta.artists.is_empty()
            && let Some(primary) = sanitize_opt(Some(meta.primary_artist()))
        {
            album_artists.push(primary);
        }

        let mut genres = sanitize_list(&meta.genres);
        if genres.is_empty()
            && let Some(en) = enriched
        {
            genres = sanitize_list(&en.genres);
        }

        let (lyrics, unsynced_lyrics) = if let Some(clean) = meta
            .lyrics
            .as_deref()
            .map(sanitize_multiline_tag_value)
            .filter(|s| !s.is_empty())
        {
            (Some(clean), None)
        } else if let Some(en) = enriched {
            let synced = en
                .synced_lyrics
                .as_deref()
                .map(sanitize_multiline_tag_value)
                .filter(|s| !s.is_empty());
            let plain = en
                .plain_lyrics
                .as_deref()
                .map(sanitize_multiline_tag_value)
                .filter(|s| !s.is_empty());
            match (synced, plain) {
                (Some(s), Some(p)) => (Some(s), Some(p)),
                (Some(s), None) => (Some(s), None),
                (None, Some(p)) => (Some(p), None),
                (None, None) => (None, None),
            }
        } else {
            (None, None)
        };

        let track_id = sanitize_opt(Some(&meta.track_id));

        Self {
            title: sanitize_opt(Some(&meta.title)),
            artists,
            album: sanitize_opt(Some(&meta.album)),
            album_artists,
            track_number: meta
                .track_number
                .filter(|&n| n > 0)
                .or_else(|| enriched.and_then(|e| e.track_number).filter(|&n| n > 0)),
            track_total: enriched.and_then(|e| e.track_total).filter(|&n| n > 0),
            disc_number: meta
                .disc_number
                .filter(|&n| n > 0)
                .or_else(|| enriched.and_then(|e| e.disc_number).filter(|&n| n > 0)),
            disc_total: enriched.and_then(|e| e.disc_total).filter(|&n| n > 0),
            date: sanitize_opt(meta.content_created.as_deref())
                .or_else(|| sanitize_opt(enriched.and_then(|e| e.date.as_deref()))),
            original_date: sanitize_opt(enriched.and_then(|e| e.original_date.as_deref())),
            genres,
            composers: sanitize_list(&meta.composers),
            lyricists: sanitize_list(&meta.lyricists),
            lyrics,
            unsynced_lyrics,
            bpm: meta
                .bpm
                .filter(|&n| n > 0)
                .or_else(|| enriched.and_then(|e| e.bpm).filter(|&n| n > 0)),
            comments: sanitize_list(&meta.comments),
            source_url: sanitize_opt(meta.url.as_deref()),
            isrc: sanitize_opt(enriched.and_then(|e| e.isrc.as_deref())),
            label: sanitize_opt(enriched.and_then(|e| e.label.as_deref())),
            musicbrainz_track_id: sanitize_opt(
                enriched.and_then(|e| e.musicbrainz_track_id.as_deref()),
            ),
            musicbrainz_album_id: sanitize_opt(
                enriched.and_then(|e| e.musicbrainz_album_id.as_deref()),
            ),
            musicbrainz_artist_id: sanitize_opt(
                enriched.and_then(|e| e.musicbrainz_artist_id.as_deref()),
            ),
            track_id,
        }
    }
}

fn encode_base64(data: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = *chunk.get(1).unwrap_or(&0) as u32;
        let b2 = *chunk.get(2).unwrap_or(&0) as u32;
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3F) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((triple >> 6) & 0x3F) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(triple & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn build_vorbis_picture_block_b64(cover_bytes: &[u8], ext: &str) -> String {
    let mime = match ext {
        "png" => "image/png",
        _ => "image/jpeg",
    };
    let mut block = Vec::with_capacity(32 + mime.len() + cover_bytes.len());
    // Picture type 3 = Front Cover
    block.extend_from_slice(&3u32.to_be_bytes());
    block.extend_from_slice(&(mime.len() as u32).to_be_bytes());
    block.extend_from_slice(mime.as_bytes());
    // Empty description
    block.extend_from_slice(&0u32.to_be_bytes());
    // Width, height, depth, indexed colors (0 = unknown/unspecified)
    block.extend_from_slice(&0u32.to_be_bytes());
    block.extend_from_slice(&0u32.to_be_bytes());
    block.extend_from_slice(&0u32.to_be_bytes());
    block.extend_from_slice(&0u32.to_be_bytes());
    block.extend_from_slice(&(cover_bytes.len() as u32).to_be_bytes());
    block.extend_from_slice(cover_bytes);
    encode_base64(&block)
}

#[cfg(test)]
pub async fn encode_and_tag_audio(
    pcm_bytes: &[u8],
    spec: &PcmSpec,
    meta: &TrackMetadata,
    config: &Config,
    output_path: &Path,
    cover_bytes: Option<&[u8]>,
    enriched: Option<&EnrichedMetadata>,
) -> Result<()> {
    encode_and_tag_audio_with_layout(
        pcm_bytes,
        spec,
        meta,
        config,
        output_path,
        cover_bytes,
        enriched,
        &[],
        MultiStreamLayout::SeparateChannels,
    )
    .await?;
    Ok(())
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub async fn encode_and_tag_audio_with_layout(
    pcm_bytes: &[u8],
    spec: &PcmSpec,
    meta: &TrackMetadata,
    config: &Config,
    output_path: &Path,
    cover_bytes: Option<&[u8]>,
    enriched: Option<&EnrichedMetadata>,
    sources: &[ChannelSource],
    layout: MultiStreamLayout,
) -> Result<MultiStreamEncodingPlan> {
    let (plan, notice) = resolve_multi_stream_plan(
        config.audio.format,
        layout,
        spec.channels,
        sources,
        has_ffmpeg_in_path(),
    );
    if let Some(msg) = notice {
        tracing::info!("{msg}");
    }
    encode_and_tag_audio_with_plan(
        PcmSource::Bytes(pcm_bytes),
        spec,
        meta,
        config,
        output_path,
        cover_bytes,
        enriched,
        sources,
        plan,
    )
    .await?;
    Ok(plan)
}

fn unique_tmp_suffix() -> String {
    format!(
        "{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    )
}

fn resolve_output_parent(output_path: &Path) -> &Path {
    match output_path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn encode_and_tag_audio_with_plan(
    pcm: PcmSource<'_>,
    spec: &PcmSpec,
    meta: &TrackMetadata,
    config: &Config,
    output_path: &Path,
    cover_bytes: Option<&[u8]>,
    enriched: Option<&EnrichedMetadata>,
    sources: &[ChannelSource],
    plan: MultiStreamEncodingPlan,
) -> Result<()> {
    check_multi_stream_plan_requirements(plan)?;

    let parent = resolve_output_parent(output_path);
    tokio::fs::create_dir_all(parent)
        .await
        .with_context(|| format!("failed to create directory {}", parent.display()))?;

    let unique = unique_tmp_suffix();
    let ext = plan.extension();
    let tmp_output = parent.join(format!(".tmp-{unique}.{ext}"));

    let extra_tags: Vec<(String, String)> = match plan {
        MultiStreamEncodingPlan::SeparateChannels(_)
            if sources.len() > 1 || (!sources.is_empty() && spec.channels > 2) =>
        {
            build_channel_source_tags(sources)
        }
        MultiStreamEncodingPlan::MixDown(_) if sources.len() > 1 => {
            if let Some(layout_tag) = format_stream_layout_tag(sources) {
                vec![("STREAM_LAYOUT".to_string(), layout_tag)]
            } else {
                Vec::new()
            }
        }
        _ => Vec::new(),
    };

    let stream = PcmStream {
        src: pcm,
        spec,
        mixdown: None,
        f32_to_s24: false,
    };
    let res = match plan {
        MultiStreamEncodingPlan::SeparateChannels(fmt) => {
            encode_single_stream_to_temp(
                stream,
                meta,
                config,
                fmt,
                &tmp_output,
                parent,
                &unique,
                cover_bytes,
                enriched,
                &extra_tags,
            )
            .await
        }
        MultiStreamEncodingPlan::MixDown(fmt) => {
            let mixed = PcmStream {
                mixdown: Some(sources),
                ..stream
            };
            encode_single_stream_to_temp(
                mixed,
                meta,
                config,
                fmt,
                &tmp_output,
                parent,
                &unique,
                cover_bytes,
                enriched,
                &extra_tags,
            )
            .await
        }
        MultiStreamEncodingPlan::MultiTrackMka => {
            write_temp_multitrack_mka(stream, meta, config, &tmp_output, enriched, sources).await
        }
    };

    if let Err(err) = res {
        let _ = tokio::fs::remove_file(&tmp_output).await;
        return Err(err);
    }

    if let Err(err) = tokio::fs::rename(&tmp_output, output_path).await {
        let _ = tokio::fs::remove_file(&tmp_output).await;
        return Err(err).with_context(|| {
            format!(
                "failed to move {} to {}",
                tmp_output.display(),
                output_path.display()
            )
        });
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn encode_single_stream_to_temp(
    stream: PcmStream<'_>,
    meta: &TrackMetadata,
    config: &Config,
    format: OutputFormat,
    tmp_output: &Path,
    parent: &Path,
    unique: &str,
    cover_bytes: Option<&[u8]>,
    enriched: Option<&EnrichedMetadata>,
    extra_tags: &[(String, String)],
) -> Result<()> {
    match format {
        OutputFormat::Flac => {
            write_temp_flac_and_tags(
                stream,
                meta,
                config,
                tmp_output,
                unique,
                cover_bytes,
                enriched,
                extra_tags,
            )
            .await
        }
        OutputFormat::Wav => {
            write_temp_wav_and_tags(stream, meta, tmp_output, enriched, extra_tags).await
        }
        OutputFormat::Mp3 | OutputFormat::Opus | OutputFormat::Ogg | OutputFormat::M4a => {
            write_temp_ffmpeg_and_tags(
                stream,
                meta,
                config,
                format,
                tmp_output,
                parent,
                unique,
                cover_bytes,
                enriched,
                extra_tags,
            )
            .await
        }
    }
}

/// Spawn `program`, stream `pcm` to its stdin and fail with its stderr on non-zero exit.
async fn run_encoder(
    program: &str,
    args: &[String],
    pcm: PcmStream<'_>,
    what: &str,
    failed_msg: &str,
) -> Result<()> {
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .with_context(|| format!("failed to spawn {what}"))?;

    let mut stdin = child
        .stdin
        .take()
        .with_context(|| format!("{program} missing stdin pipe"))?;
    let write_stdin = async {
        pcm.write_to(&mut stdin)
            .await
            .with_context(|| format!("failed writing PCM samples to {program} stdin"))?;
        stdin.shutdown().await?;
        drop(stdin);
        Ok::<(), anyhow::Error>(())
    };
    let (write_res, out) = tokio::join!(write_stdin, child.wait_with_output());
    let out = out.with_context(|| format!("failed waiting for {what}"))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        anyhow::bail!("{failed_msg} failed ({}): {}", out.status, stderr.trim());
    }
    write_res
}

/// Encoder input: PCM read in frame-aligned chunks of at most `PCM_CHUNK_BYTES` and converted
/// chunk by chunk, so neither a spool nor a conversion ever needs a full-size copy in RAM.
#[derive(Clone, Copy)]
struct PcmStream<'a> {
    src: PcmSource<'a>,
    spec: &'a PcmSpec,
    /// Mix all channels down to stereo (see `mixdown_to_stereo`).
    mixdown: Option<&'a [ChannelSource]>,
    /// FLAC cannot take IEEE float; convert F32 to packed 24-bit signed LE, keeping full mantissa precision.
    f32_to_s24: bool,
}

impl PcmStream<'_> {
    /// Spec of the bytes `write_to` produces.
    fn out_spec(&self) -> PcmSpec {
        let spec = match self.mixdown {
            Some(_) => stereo_mix_spec(self.spec),
            None => self.spec.clone(),
        };
        if self.f32_to_s24 {
            PcmSpec {
                format: SampleFormat::S24,
                ..spec
            }
        } else {
            spec
        }
    }

    /// Converts F32 to S24 if the (mixed) output would otherwise be float.
    fn with_f32_as_s24(self) -> Self {
        Self {
            f32_to_s24: self.out_spec().format == SampleFormat::F32,
            ..self
        }
    }

    /// Number of bytes `write_to` produces.
    fn out_len(&self) -> u64 {
        let mut len = self.src.len();
        if self.mixdown.is_some() {
            len = len / self.spec.bytes_per_frame().max(1) as u64
                * stereo_mix_spec(self.spec).bytes_per_frame() as u64;
        }
        if self.f32_to_s24 {
            len = len / 4 * 3;
        }
        len
    }

    // shortcut: spool reads are blocking `pread`s of 64 KiB on the async runtime (page cache, like the
    // old mmap faults); move them to `spawn_blocking` if slow disks ever stall other tasks.
    async fn write_to<W: AsyncWrite + Unpin>(&self, writer: &mut W) -> std::io::Result<()> {
        let frame_bytes = self.spec.bytes_per_frame().max(1);
        // Whole frames per chunk, so per-frame conversions give the same bytes as one big pass.
        let step = ((PCM_CHUNK_BYTES / frame_bytes).max(1) * frame_bytes) as u64;
        let len = self.src.len();
        let mut buf = Vec::new();
        let mut offset = 0u64;
        while offset < len {
            let n = (len - offset).min(step) as usize;
            let mut chunk = Cow::Borrowed(self.src.chunk(offset, n, &mut buf)?);
            if let Some(sources) = self.mixdown {
                chunk = Cow::Owned(mixdown_to_stereo(&chunk, self.spec, sources).0);
            }
            if self.f32_to_s24 {
                chunk = Cow::Owned(convert_f32le_to_s24le(&chunk));
            }
            writer.write_all(&chunk).await?;
            offset += n as u64;
        }
        Ok(())
    }
}

const KSDATAFORMAT_SUBTYPE_PCM: [u8; 16] = [
    0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x00, 0x80, 0x00, 0x00, 0xAA, 0x00, 0x38, 0x9B, 0x71,
];

const KSDATAFORMAT_SUBTYPE_IEEE_FLOAT: [u8; 16] = [
    0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x00, 0x80, 0x00, 0x00, 0xAA, 0x00, 0x38, 0x9B, 0x71,
];

fn wav_channel_mask(spec: &PcmSpec) -> u32 {
    if !spec.channel_positions.is_empty() {
        // Explicit AUX channel positions denote discrete unmapped channels (dwChannelMask = 0)
        if spec
            .channel_positions
            .iter()
            .any(|p| p.trim().to_ascii_uppercase().starts_with("AUX"))
        {
            return 0;
        }
        let mut mask = 0u32;
        let mut all_known = true;
        for pos in &spec.channel_positions {
            let bit = match pos.trim().to_ascii_uppercase().as_str() {
                "FL" => 0x0000_0001,
                "FR" => 0x0000_0002,
                "FC" | "MONO" => 0x0000_0004,
                "LFE" => 0x0000_0008,
                "RL" | "BL" => 0x0000_0010,
                "RR" | "BR" => 0x0000_0020,
                "FLC" => 0x0000_0040,
                "FRC" => 0x0000_0080,
                "RC" | "BC" => 0x0000_0100,
                "SL" => 0x0000_0200,
                "SR" => 0x0000_0400,
                "TC" => 0x0000_0800,
                "TFL" => 0x0000_1000,
                "TFC" => 0x0000_2000,
                "TFR" => 0x0000_4000,
                "TRL" | "TBL" => 0x0000_8000,
                "TRC" | "TBC" => 0x0001_0000,
                "TRR" | "TBR" => 0x0002_0000,
                _ => {
                    all_known = false;
                    0
                }
            };
            mask |= bit;
        }
        if all_known && mask != 0 {
            return mask;
        }
    }

    match spec.channels {
        1 => 0x0000_0004, // FC / MONO
        2 => 0x0000_0003, // FL | FR
        4 => 0x0000_0033, // FL | FR | BL | BR
        6 => 0x0000_003F, // 5.1
        8 => 0x0000_063F, // 7.1
        _ => 0,
    }
}

fn build_wav_header(spec: &PcmSpec, data_bytes_len: u64, list_chunk_len: u64) -> Vec<u8> {
    let channels = spec.channels.max(1);
    let sample_rate = spec.sample_rate.max(1);
    let bits_per_sample = spec.format.bit_depth();
    let bytes_per_sample = spec.format.bytes_per_sample() as u16;
    let block_align = channels.saturating_mul(bytes_per_sample);
    let byte_rate = sample_rate.saturating_mul(block_align as u32);

    // Emit WAVEFORMATEXTENSIBLE (0xFFFE) when channels > 2 or integer PCM bps > 16.
    // 1-2 channel F32 uses WAVE_FORMAT_IEEE_FLOAT (0x0003) with cbSize=0 (18-byte fmt body);
    // 1-2 channel S16 uses standard PCM (0x0001) with 16-byte fmt body.
    let use_extensible = channels > 2 || (bits_per_sample > 16 && !spec.format.is_float());
    let format_tag: u16 = if use_extensible {
        0xFFFE
    } else if spec.format.is_float() {
        3 // WAVE_FORMAT_IEEE_FLOAT
    } else {
        1 // WAVE_FORMAT_PCM
    };
    let fmt_body_len: u32 = if use_extensible {
        40
    } else if format_tag == 3 {
        18 // Microsoft spec: non-PCM fmt chunks include cbSize = 0
    } else {
        16
    };
    let fmt_total_len: u64 = 8 + (fmt_body_len as u64);
    // Microsoft spec: non-PCM formats (tag 3 and 0xFFFE) include a `fact` chunk with total sample frames
    let include_fact = format_tag != 1;
    let fact_total_len: u64 = if include_fact { 12 } else { 0 };
    let data_padded_len = data_bytes_len + (data_bytes_len % 2);
    let sample_count = data_bytes_len / (block_align.max(1) as u64);

    let standard_riff_size = 4u64
        .saturating_add(fmt_total_len)
        .saturating_add(fact_total_len)
        .saturating_add(8)
        .saturating_add(data_padded_len)
        .saturating_add(list_chunk_len);

    let use_rf64 = data_bytes_len > u32::MAX as u64 || standard_riff_size > u32::MAX as u64;

    let mut header = Vec::with_capacity(if use_rf64 { 140 } else { 92 });
    if use_rf64 {
        let ds64_chunk_total: u64 = 8 + 28;
        let rf64_riff_size = 4u64
            .saturating_add(ds64_chunk_total)
            .saturating_add(fmt_total_len)
            .saturating_add(fact_total_len)
            .saturating_add(8)
            .saturating_add(data_padded_len)
            .saturating_add(list_chunk_len);

        header.extend_from_slice(b"RF64");
        header.extend_from_slice(&0xFFFF_FFFFu32.to_le_bytes());
        header.extend_from_slice(b"WAVE");

        // ds64 chunk (EBU Tech 3306)
        header.extend_from_slice(b"ds64");
        header.extend_from_slice(&28u32.to_le_bytes());
        header.extend_from_slice(&rf64_riff_size.to_le_bytes());
        header.extend_from_slice(&data_bytes_len.to_le_bytes());
        header.extend_from_slice(&sample_count.to_le_bytes());
        header.extend_from_slice(&0u32.to_le_bytes()); // tableLength = 0
    } else {
        header.extend_from_slice(b"RIFF");
        header.extend_from_slice(&(standard_riff_size as u32).to_le_bytes());
        header.extend_from_slice(b"WAVE");
    }

    // fmt chunk
    header.extend_from_slice(b"fmt ");
    header.extend_from_slice(&fmt_body_len.to_le_bytes());
    header.extend_from_slice(&format_tag.to_le_bytes());
    header.extend_from_slice(&channels.to_le_bytes());
    header.extend_from_slice(&sample_rate.to_le_bytes());
    header.extend_from_slice(&byte_rate.to_le_bytes());
    header.extend_from_slice(&block_align.to_le_bytes());
    header.extend_from_slice(&bits_per_sample.to_le_bytes());

    if use_extensible {
        header.extend_from_slice(&22u16.to_le_bytes()); // cbSize
        header.extend_from_slice(&bits_per_sample.to_le_bytes()); // wValidBitsPerSample
        header.extend_from_slice(&wav_channel_mask(spec).to_le_bytes()); // dwChannelMask
        let subformat = if spec.format.is_float() {
            &KSDATAFORMAT_SUBTYPE_IEEE_FLOAT
        } else {
            &KSDATAFORMAT_SUBTYPE_PCM
        };
        header.extend_from_slice(subformat);
    } else if format_tag == 3 {
        header.extend_from_slice(&0u16.to_le_bytes()); // cbSize = 0
    }

    if include_fact {
        header.extend_from_slice(b"fact");
        header.extend_from_slice(&4u32.to_le_bytes());
        let fact_samples = if use_rf64 {
            0xFFFF_FFFFu32
        } else {
            u32::try_from(sample_count).unwrap_or(0xFFFF_FFFF)
        };
        header.extend_from_slice(&fact_samples.to_le_bytes());
    }

    // data chunk header
    header.extend_from_slice(b"data");
    if use_rf64 {
        header.extend_from_slice(&0xFFFF_FFFFu32.to_le_bytes());
    } else {
        header.extend_from_slice(&(data_bytes_len as u32).to_le_bytes());
    }

    header
}

fn push_riff_info_chunk(info: &mut Vec<u8>, tag: &[u8; 4], value: &str) {
    let clean = sanitize_tag_value(value);
    if clean.is_empty() {
        return;
    }
    let mut bytes = clean.into_bytes();
    bytes.push(0); // null-terminated
    info.extend_from_slice(tag);
    info.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    info.extend_from_slice(&bytes);
    if bytes.len() % 2 == 1 {
        info.push(0); // RIFF word alignment
    }
}

async fn write_temp_wav_and_tags(
    pcm: PcmStream<'_>,
    meta: &TrackMetadata,
    tmp_wav: &Path,
    enriched: Option<&EnrichedMetadata>,
    extra_tags: &[(String, String)],
) -> Result<()> {
    let spec = &pcm.out_spec();
    let data_bytes_len = pcm.out_len();

    let resolved = ResolvedTags::from_metadata(meta, enriched);
    let mut info_items = Vec::new();
    if let Some(ref title) = resolved.title {
        push_riff_info_chunk(&mut info_items, b"INAM", title);
    }
    if !resolved.artists.is_empty() {
        push_riff_info_chunk(&mut info_items, b"IART", &resolved.artists.join("; "));
    }
    if let Some(ref album) = resolved.album {
        push_riff_info_chunk(&mut info_items, b"IPRD", album);
    }
    if let Some(track) = resolved.track_number {
        push_riff_info_chunk(&mut info_items, b"ITRK", &track.to_string());
    }
    if let Some(ref created) = resolved.date {
        push_riff_info_chunk(&mut info_items, b"ICRD", created);
    }
    if !resolved.genres.is_empty() {
        push_riff_info_chunk(&mut info_items, b"IGNR", &resolved.genres.join("; "));
    }
    let mut comment_parts = resolved.comments.clone();
    for (key, val) in extra_tags {
        let clean_val = sanitize_tag_value(val);
        if !clean_val.is_empty() {
            comment_parts.push(format!("{key}={clean_val}"));
        }
    }
    if !comment_parts.is_empty() {
        push_riff_info_chunk(&mut info_items, b"ICMT", &comment_parts.join(" | "));
    }

    let list_chunk_len = if info_items.is_empty() {
        0u64
    } else {
        8 + 4 + (info_items.len() as u64)
    };

    let header = build_wav_header(spec, data_bytes_len, list_chunk_len);

    let file = tokio::fs::File::create(tmp_wav)
        .await
        .with_context(|| format!("failed creating WAV file {}", tmp_wav.display()))?;
    let mut writer = BufWriter::new(file);
    writer
        .write_all(&header)
        .await
        .with_context(|| format!("failed writing WAV header {}", tmp_wav.display()))?;
    pcm.write_to(&mut writer)
        .await
        .with_context(|| format!("failed writing WAV PCM samples {}", tmp_wav.display()))?;

    // RIFF word alignment pad byte if data payload is odd-length
    if data_bytes_len % 2 == 1 {
        writer
            .write_all(&[0u8])
            .await
            .with_context(|| format!("failed writing WAV pad byte {}", tmp_wav.display()))?;
    }

    // Optional LIST/INFO metadata chunk
    if !info_items.is_empty() {
        writer
            .write_all(b"LIST")
            .await
            .with_context(|| format!("failed writing WAV INFO chunk {}", tmp_wav.display()))?;
        writer
            .write_all(&((4 + info_items.len()) as u32).to_le_bytes())
            .await
            .with_context(|| format!("failed writing WAV INFO size {}", tmp_wav.display()))?;
        writer
            .write_all(b"INFO")
            .await
            .with_context(|| format!("failed writing WAV INFO header {}", tmp_wav.display()))?;
        writer
            .write_all(&info_items)
            .await
            .with_context(|| format!("failed writing WAV INFO body {}", tmp_wav.display()))?;
    }

    writer
        .flush()
        .await
        .with_context(|| format!("failed flushing WAV file {}", tmp_wav.display()))?;
    Ok(())
}

fn collect_ffmpeg_tags(
    meta: &TrackMetadata,
    enriched: Option<&EnrichedMetadata>,
) -> Vec<(&'static str, String)> {
    ResolvedTags::from_metadata(meta, enriched)
        .into_tag_list()
        .into_iter()
        .filter(|(_, _, vals)| !vals.is_empty())
        .map(|(key, _, vals)| (key, vals.join("; ")))
        .collect()
}

fn escape_ffmetadata_value(val: &str) -> String {
    let mut escaped = String::with_capacity(val.len());
    for ch in val.chars() {
        if matches!(ch, '\\' | '=' | ';' | '#' | '\n') {
            escaped.push('\\');
        }
        escaped.push(ch);
    }
    escaped
}

fn build_ffmetadata_content(
    meta: &TrackMetadata,
    enriched: Option<&EnrichedMetadata>,
    cover_bytes_and_ext: Option<(&[u8], &str)>,
    extra_tags: &[(String, String)],
) -> String {
    let mut out = String::from(";FFMETADATA1\n");
    for (key, val) in collect_ffmpeg_tags(meta, enriched) {
        out.push_str(key);
        out.push('=');
        out.push_str(&escape_ffmetadata_value(&val));
        out.push('\n');
    }
    for (key, val) in extra_tags {
        let clean = sanitize_tag_value(val);
        if !clean.is_empty() {
            out.push_str(key);
            out.push('=');
            out.push_str(&escape_ffmetadata_value(&clean));
            out.push('\n');
        }
    }
    if let Some((bytes, ext)) = cover_bytes_and_ext {
        let pic_b64 = build_vorbis_picture_block_b64(bytes, ext);
        out.push_str("METADATA_BLOCK_PICTURE=");
        out.push_str(&escape_ffmetadata_value(&pic_b64));
        out.push('\n');
    }
    out
}

/// ffmpeg codec arguments for the lossy formats; FLAC/WAV yield none (callers pick the codec).
pub fn lossy_codec_args(
    format: OutputFormat,
    channels: u16,
    sample_rate: u32,
    kbps: u32,
) -> Vec<String> {
    let mut args = Vec::new();
    match format {
        OutputFormat::Mp3 => {
            args.extend([
                "-c:a".to_string(),
                "libmp3lame".to_string(),
                "-b:a".to_string(),
                format!("{}k", format.clamp_bitrate(kbps)),
                "-id3v2_version".to_string(),
                "3".to_string(),
            ]);
        }
        OutputFormat::Opus => {
            let effective_kbps = if channels <= 1 {
                format.clamp_bitrate(kbps).min(256)
            } else {
                format.clamp_bitrate(kbps)
            };
            args.extend([
                "-c:a".to_string(),
                "libopus".to_string(),
                "-b:a".to_string(),
                format!("{effective_kbps}k"),
            ]);
            if channels > 2 {
                // Opus mapping family 255 supports arbitrary discrete unmapped channels (3..255ch)
                args.extend(["-mapping_family".to_string(), "255".to_string()]);
            }
        }
        OutputFormat::Ogg => {
            let effective_kbps = if channels <= 1 {
                format.clamp_bitrate(kbps).min(240)
            } else {
                format.clamp_bitrate(kbps)
            };
            args.extend([
                "-c:a".to_string(),
                "libvorbis".to_string(),
                "-b:a".to_string(),
                format!("{effective_kbps}k"),
            ]);
            if sample_rate > 48_000 {
                args.extend(["-ar".to_string(), "48000".to_string()]);
            } else if sample_rate < 44_100 {
                args.extend(["-ar".to_string(), "44100".to_string()]);
            }
        }
        OutputFormat::M4a => {
            args.extend([
                "-c:a".to_string(),
                "aac".to_string(),
                "-b:a".to_string(),
                format!("{}k", format.clamp_bitrate(kbps)),
                "-movflags".to_string(),
                "+faststart".to_string(),
            ]);
        }
        OutputFormat::Flac | OutputFormat::Wav => {}
    }
    args
}

#[allow(clippy::too_many_arguments)]
fn build_ffmpeg_args(
    spec: &PcmSpec,
    meta: &TrackMetadata,
    enriched: Option<&EnrichedMetadata>,
    config: &Config,
    format: OutputFormat,
    tmp_output: &Path,
    cover_path: Option<&Path>,
    meta_path: Option<&Path>,
    extra_tags: &[(String, String)],
) -> Vec<String> {
    let rate = spec.sample_rate.max(1).to_string();
    let channels = spec.channels.max(1).to_string();

    let mut args = vec![
        "-y".to_string(),
        "-v".to_string(),
        "error".to_string(),
        "-f".to_string(),
        spec.format.ffmpeg_format().to_string(),
        "-ar".to_string(),
        rate,
        "-ac".to_string(),
        channels,
        "-i".to_string(),
        "pipe:0".to_string(),
    ];

    let attach_pic_stream =
        cover_path.is_some() && matches!(format, OutputFormat::Mp3 | OutputFormat::M4a);
    if attach_pic_stream && let Some(cp) = cover_path {
        args.extend([
            "-i".to_string(),
            cp.to_string_lossy().to_string(),
            "-map".to_string(),
            "0:a".to_string(),
            "-map".to_string(),
            "1:v".to_string(),
            "-c:v".to_string(),
            "copy".to_string(),
            "-disposition:v:0".to_string(),
            "attached_pic".to_string(),
        ]);
        if format == OutputFormat::Mp3 {
            args.extend([
                "-metadata:s:v".to_string(),
                "title=Album cover".to_string(),
                "-metadata:s:v".to_string(),
                "comment=Cover (front)".to_string(),
            ]);
        }
    } else if matches!(format, OutputFormat::Opus | OutputFormat::Ogg)
        && let Some(mp) = meta_path
    {
        args.extend([
            "-f".to_string(),
            "ffmetadata".to_string(),
            "-i".to_string(),
            mp.to_string_lossy().to_string(),
            "-map".to_string(),
            "0:a".to_string(),
            "-map_metadata:s:a:0".to_string(),
            "1".to_string(),
        ]);
    }

    args.extend(lossy_codec_args(
        format,
        spec.channels,
        spec.sample_rate,
        config.audio.bitrate_kbps,
    ));

    // Opus/Ogg receive all tags (including large METADATA_BLOCK_PICTURE) via ffmetadata file to avoid Linux argv limits.
    if !matches!(format, OutputFormat::Opus | OutputFormat::Ogg) {
        for (key, val) in collect_ffmpeg_tags(meta, enriched) {
            args.push("-metadata".to_string());
            args.push(format!("{key}={val}"));
        }
        for (key, val) in extra_tags {
            let clean = sanitize_tag_value(val);
            if !clean.is_empty() {
                args.push("-metadata".to_string());
                args.push(format!("{key}={clean}"));
            }
        }
    }

    args.push(tmp_output.to_string_lossy().to_string());
    args
}

#[allow(clippy::too_many_arguments)]
async fn write_temp_ffmpeg_and_tags(
    pcm: PcmStream<'_>,
    meta: &TrackMetadata,
    config: &Config,
    format: OutputFormat,
    tmp_output: &Path,
    parent: &Path,
    unique: &str,
    cover_bytes: Option<&[u8]>,
    enriched: Option<&EnrichedMetadata>,
    extra_tags: &[(String, String)],
) -> Result<()> {
    let mut cover_tmp_path: Option<PathBuf> = None;
    let mut meta_tmp_path: Option<PathBuf> = None;
    let cover_bytes_and_ext = cover_bytes.and_then(|b| match detect_image_extension(b) {
        Some(ext @ ("jpg" | "png")) => Some((b, ext)),
        _ => None,
    });

    if matches!(format, OutputFormat::Mp3 | OutputFormat::M4a)
        && let Some((bytes, ext)) = cover_bytes_and_ext
    {
        let cover_path = parent.join(format!(".tmp-cover-{unique}.{ext}"));
        tokio::fs::write(&cover_path, bytes)
            .await
            .with_context(|| format!("failed writing temp cover {}", cover_path.display()))?;
        cover_tmp_path = Some(cover_path);
    } else if matches!(format, OutputFormat::Opus | OutputFormat::Ogg) {
        let meta_path = parent.join(format!(".tmp-meta-{unique}.txt"));
        let content = build_ffmetadata_content(meta, enriched, cover_bytes_and_ext, extra_tags);
        tokio::fs::write(&meta_path, content)
            .await
            .with_context(|| format!("failed writing temp metadata {}", meta_path.display()))?;
        meta_tmp_path = Some(meta_path);
    }

    let args = build_ffmpeg_args(
        &pcm.out_spec(),
        meta,
        enriched,
        config,
        format,
        tmp_output,
        cover_tmp_path.as_deref(),
        meta_tmp_path.as_deref(),
        extra_tags,
    );

    let res = run_encoder(
        "ffmpeg",
        &args,
        pcm,
        "ffmpeg encoder",
        &format!("ffmpeg encoding ({})", format.extension()),
    )
    .await;
    if let Some(ref cp) = cover_tmp_path {
        let _ = tokio::fs::remove_file(cp).await;
    }
    if let Some(ref mp) = meta_tmp_path {
        let _ = tokio::fs::remove_file(mp).await;
    }
    res?;

    Ok(())
}

/// Build ffmpeg arguments to demux a single multi-channel raw PCM stream into separate
/// named lossless FLAC audio tracks inside one Matroska Audio (`.mka`) container.
pub fn build_multitrack_mka_args(
    spec: &PcmSpec,
    meta: &TrackMetadata,
    enriched: Option<&EnrichedMetadata>,
    config: &Config,
    tmp_output: &Path,
    sources: &[ChannelSource],
) -> Result<Vec<String>> {
    let total_channels = spec.channels.max(1);
    if total_channels > 63 {
        anyhow::bail!("multi-track .mka supports at most 63 total channels (got {total_channels})");
    }

    let active_sources: Vec<&ChannelSource> = sources
        .iter()
        .filter(|s| !s.channel_indices.is_empty())
        .collect();
    if active_sources.is_empty() {
        anyhow::bail!("multi-track .mka requires at least one channel source");
    }

    let rate = spec.sample_rate.max(1).to_string();
    let compression = config.audio.flac_compression_level.min(8).to_string();

    let mut args = vec![
        "-y".to_string(),
        "-v".to_string(),
        "error".to_string(),
        "-f".to_string(),
        spec.format.ffmpeg_format().to_string(),
        "-ar".to_string(),
        rate,
        "-ac".to_string(),
        total_channels.to_string(),
        "-i".to_string(),
        "pipe:0".to_string(),
    ];

    let single_passthrough = active_sources.len() == 1
        && active_sources[0].channel_indices.len() == total_channels as usize
        && active_sources[0]
            .channel_indices
            .iter()
            .enumerate()
            .all(|(i, &ch)| ch as usize == i);

    let mut map_labels: Vec<String> = Vec::with_capacity(active_sources.len());

    if single_passthrough {
        map_labels.push("0:a".to_string());
    } else {
        let mut filter_parts = Vec::with_capacity(active_sources.len() + 1);
        if active_sources.len() > 1 {
            let split_outputs: String = (0..active_sources.len())
                .map(|i| format!("[in{i}]"))
                .collect();
            filter_parts.push(format!(
                "[0:a]asplit={}{split_outputs}",
                active_sources.len()
            ));
        }

        for (src_idx, src) in active_sources.iter().enumerate() {
            for &ch in &src.channel_indices {
                if (ch as usize) >= total_channels as usize {
                    anyhow::bail!(
                        "channel index {ch} for '{}' exceeds capture channel count {total_channels}",
                        src.display_name
                    );
                }
            }

            let in_label = if active_sources.len() > 1 {
                format!("[in{src_idx}]")
            } else {
                "[0:a]".to_string()
            };
            let k = src.channel_indices.len();
            let layout = if k <= 8 {
                format!("{k}c")
            } else {
                format!("{k}C")
            };
            let mappings: String = src
                .channel_indices
                .iter()
                .enumerate()
                .map(|(out_ch, in_ch)| format!("c{out_ch}=c{in_ch}"))
                .collect::<Vec<_>>()
                .join("|");
            let out_label = format!("[s{src_idx}]");
            filter_parts.push(format!("{in_label}pan={layout}|{mappings}{out_label}"));
            map_labels.push(out_label);
        }

        args.push("-filter_complex".to_string());
        args.push(filter_parts.join(";"));
    }

    for label in &map_labels {
        args.push("-map".to_string());
        args.push(label.clone());
    }

    let needs_strict_experimental = spec.format == SampleFormat::S32
        && active_sources.iter().any(|s| s.channel_indices.len() <= 8);
    if needs_strict_experimental {
        args.extend(["-strict".to_string(), "experimental".to_string()]);
    }

    let pcm_fallback_codec = match spec.format {
        SampleFormat::S16 => "pcm_s16le",
        SampleFormat::S24 => "pcm_s24le",
        SampleFormat::S32 => "pcm_s32le",
        SampleFormat::F32 => "pcm_f32le",
    };

    for (track_idx, src) in active_sources.iter().enumerate() {
        if src.channel_indices.len() <= 8 {
            args.push(format!("-c:a:{track_idx}"));
            args.push("flac".to_string());
            args.push(format!("-compression_level:a:{track_idx}"));
            args.push(compression.clone());
        } else {
            args.push(format!("-c:a:{track_idx}"));
            args.push(pcm_fallback_codec.to_string());
        }

        let track_title = source_display_name(src);
        if !track_title.is_empty() {
            args.push(format!("-metadata:s:a:{track_idx}"));
            args.push(format!("title={track_title}"));
        }
    }

    for (key, val) in collect_ffmpeg_tags(meta, enriched) {
        args.push("-metadata".to_string());
        args.push(format!("{key}={val}"));
    }
    if let Some(layout_tag) = format_stream_layout_tag(sources) {
        args.push("-metadata".to_string());
        args.push(format!("STREAM_LAYOUT={layout_tag}"));
    }

    args.extend([
        "-f".to_string(),
        "matroska".to_string(),
        tmp_output.to_string_lossy().to_string(),
    ]);
    Ok(args)
}

async fn write_temp_multitrack_mka(
    pcm: PcmStream<'_>,
    meta: &TrackMetadata,
    config: &Config,
    tmp_output: &Path,
    enriched: Option<&EnrichedMetadata>,
    sources: &[ChannelSource],
) -> Result<()> {
    // Convert F32 PCM to packed 24-bit integer so every FLAC track inside .mka stays lossless
    let pcm = pcm.with_f32_as_s24();

    let args =
        build_multitrack_mka_args(&pcm.out_spec(), meta, enriched, config, tmp_output, sources)?;

    run_encoder(
        "ffmpeg",
        &args,
        pcm,
        "ffmpeg multi-track encoder",
        "ffmpeg multi-track .mka encoding",
    )
    .await?;

    Ok(())
}

fn build_flac_args(spec: &PcmSpec, config: &Config, tmp_flac: &Path) -> Result<(Vec<String>, u16)> {
    let bps = spec
        .format
        .flac_bps()
        .context("FLAC encoding does not support IEEE float PCM (use S16, S24, or S32)")?;
    let compression = config.audio.flac_compression_level.min(8);
    let channels = spec.channels.max(1);
    let sample_rate = spec.sample_rate.max(1);

    let mut args = vec![
        "--silent".to_string(),
        "--force".to_string(),
        format!("-{compression}"),
    ];
    if config.stream.bit_exact.verify_flac {
        args.push("--verify".to_string());
    }
    args.extend([
        "--endian=little".to_string(),
        "--sign=signed".to_string(),
        "--channels".to_string(),
        channels.to_string(),
        format!("--bps={bps}"),
        "--sample-rate".to_string(),
        sample_rate.to_string(),
    ]);
    if channels > 2 {
        args.push("--channel-map=none".to_string());
    }
    args.push("-o".to_string());
    args.push(tmp_flac.to_string_lossy().to_string());
    args.push("-".to_string());
    Ok((args, bps))
}

#[allow(clippy::too_many_arguments)]
async fn write_temp_flac_and_tags(
    pcm: PcmStream<'_>,
    meta: &TrackMetadata,
    config: &Config,
    tmp_flac: &Path,
    unique: &str,
    cover_bytes: Option<&[u8]>,
    enriched: Option<&EnrichedMetadata>,
    extra_tags: &[(String, String)],
) -> Result<()> {
    // If output format was switched to FLAC mid-recording while buffering IEEE float PCM,
    // convert F32 -> packed 24-bit signed LE (preserving full 24-bit float mantissa precision).
    let spec = &pcm.out_spec();
    if spec.format == SampleFormat::F32 {
        warn!(
            rate = spec.sample_rate,
            channels = spec.channels,
            "Converting in-flight F32 PCM buffer to 24-bit signed LE for FLAC encoding"
        );
    }
    let pcm = pcm.with_f32_as_s24();

    let (flac_args, bps) = build_flac_args(&pcm.out_spec(), config, tmp_flac)?;

    run_encoder("flac", &flac_args, pcm, "flac encoder", "flac encoding").await?;

    let mut tag_args: Vec<String> = vec!["--remove-all-tags".to_string()];
    for (_, key, vals) in ResolvedTags::from_metadata(meta, enriched).into_tag_list() {
        for v in vals {
            tag_args.push(format!("--set-tag={key}={v}"));
        }
    }
    for (key, val) in extra_tags {
        let clean = sanitize_tag_value(val);
        if !clean.is_empty() {
            tag_args.push(format!("--set-tag={key}={clean}"));
        }
    }

    let mut cover_tmp_path: Option<PathBuf> = None;
    if let Some(bytes) = cover_bytes
        && let Some(ext @ ("jpg" | "png")) = detect_image_extension(bytes)
    {
        let cover_path =
            std::env::temp_dir().join(format!("pipewire-recorder-cover-{unique}.{ext}"));
        tokio::fs::write(&cover_path, bytes)
            .await
            .with_context(|| format!("failed writing temp cover {}", cover_path.display()))?;
        tag_args.push(format!("--import-picture-from={}", cover_path.display()));
        cover_tmp_path = Some(cover_path);
    }

    let meta_out = Command::new("metaflac")
        .arg("--no-utf8-convert")
        .args(&tag_args)
        .arg("--")
        .arg(tmp_flac)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .await;

    if let Some(ref cover_path) = cover_tmp_path {
        let _ = tokio::fs::remove_file(cover_path).await;
    }

    let meta_out = meta_out.context("failed to execute metaflac")?;
    if !meta_out.status.success() {
        let stderr = String::from_utf8_lossy(&meta_out.stderr);
        anyhow::bail!("metaflac failed ({}): {}", meta_out.status, stderr.trim());
    }

    if config.audio.add_replay_gain {
        if spec.channels > 2 || bps > 24 {
            debug!(
                channels = spec.channels,
                bps,
                "Skipping metaflac --add-replay-gain for unsupported layout (channels > 2 or > 24-bit)"
            );
        } else {
            let rg_out = Command::new("metaflac")
                .arg("--add-replay-gain")
                .arg("--")
                .arg(tmp_flac)
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .output()
                .await
                .context("failed to execute metaflac --add-replay-gain")?;
            if !rg_out.status.success() {
                let stderr = String::from_utf8_lossy(&rg_out.stderr);
                warn!(
                    status = %rg_out.status,
                    stderr = %stderr.trim(),
                    "metaflac --add-replay-gain failed; continuing without ReplayGain tags"
                );
            }
        }
    }

    Ok(())
}

/// Delete encoder leftovers (`.tmp-*`, `.tmp-cover-*`, `.tmp-meta-*`) older than `max_age`
/// anywhere under `dir`, e.g. after a crash mid-encode. Never follows symlinks.
pub async fn sweep_stale_temp_files(dir: &Path, max_age: Duration) {
    let mut stack = vec![dir.to_path_buf()];
    while let Some(current) = stack.pop() {
        let mut entries = match tokio::fs::read_dir(&current).await {
            Ok(entries) => entries,
            Err(err) => {
                debug!(path = %current.display(), error = %err, "Temp sweep skipping directory");
                continue;
            }
        };
        loop {
            let entry = match entries.next_entry().await {
                Ok(Some(entry)) => entry,
                Ok(None) => break,
                Err(err) => {
                    debug!(path = %current.display(), error = %err, "Temp sweep stopped reading directory");
                    break;
                }
            };
            let path = entry.path();
            // DirEntry::metadata does not traverse symlinks.
            let Ok(md) = entry.metadata().await else {
                continue;
            };
            if md.is_dir() {
                stack.push(path);
                continue;
            }
            let stale = md.is_file()
                && entry.file_name().to_string_lossy().starts_with(".tmp-")
                && md
                    .modified()
                    .ok()
                    .and_then(|m| m.elapsed().ok())
                    .is_some_and(|age| age > max_age);
            if stale && let Err(err) = tokio::fs::remove_file(&path).await {
                debug!(path = %path.display(), error = %err, "Temp sweep failed removing file");
            }
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct ExistingFlacInfo {
    pub tags: HashMap<String, Vec<String>>,
    pub duration_ms: u64,
    pub picture_bytes: Option<usize>,
}

impl ExistingFlacInfo {
    pub fn first_tag(&self, key: &str) -> Option<&str> {
        self.tags
            .get(&key.to_ascii_uppercase())
            .and_then(|v| v.first())
            .map(String::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    pub fn has_tag(&self, key: &str) -> bool {
        self.first_tag(key).is_some()
    }
}

pub fn parse_metaflac_list_output(output: &str) -> ExistingFlacInfo {
    let mut info = ExistingFlacInfo::default();
    let mut sample_rate: u64 = 0;
    let mut total_samples: u64 = 0;
    let mut in_vorbis = false;
    let mut current_tag: Option<(String, String)> = None;

    let flush_tag = |current: &mut Option<(String, String)>,
                     tags: &mut HashMap<String, Vec<String>>| {
        if let Some((k, v)) = current.take() {
            tags.entry(k).or_default().push(v);
        }
    };

    for line in output.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("METADATA block #") {
            flush_tag(&mut current_tag, &mut info.tags);
            in_vorbis = false;
            continue;
        }
        if trimmed.starts_with("type: 4 (VORBIS_COMMENT)") {
            in_vorbis = true;
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("sample_rate:")
            && let Some(num) = rest.split_whitespace().next()
            && let Ok(parsed) = num.parse::<u64>()
        {
            sample_rate = parsed;
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("total samples:")
            && let Some(num) = rest.split_whitespace().next()
            && let Ok(parsed) = num.parse::<u64>()
        {
            total_samples = parsed;
            continue;
        }
        if in_vorbis {
            if let Some(after) = trimmed.strip_prefix("comment[")
                && let Some((_, kv)) = after.split_once("]: ")
                && let Some((k, v)) = kv.split_once('=')
            {
                flush_tag(&mut current_tag, &mut info.tags);
                current_tag = Some((k.trim().to_ascii_uppercase(), v.to_string()));
                continue;
            }
            if let Some((_, ref mut val)) = current_tag
                && !trimmed.starts_with("vendor string:")
                && !trimmed.starts_with("comments:")
                && !trimmed.starts_with("is last:")
                && !trimmed.starts_with("length:")
            {
                val.push('\n');
                val.push_str(line);
            }
        }
    }
    flush_tag(&mut current_tag, &mut info.tags);

    if sample_rate > 0 && total_samples > 0 {
        info.duration_ms = total_samples.saturating_mul(1000) / sample_rate;
    }

    info
}

/// Open a FLAC file, skip any prepended ID3v2 tag, and verify the `fLaC` marker.
/// Returns `Ok(Some(file))` positioned at the first metadata block, or `Ok(None)` if not a FLAC stream.
fn open_flac_at_blocks(path: &Path) -> Result<Option<std::fs::File>> {
    use std::io::{Read, Seek, SeekFrom};

    let mut file = std::fs::File::open(path)
        .with_context(|| format!("failed opening FLAC file {}", path.display()))?;
    let mut magic = [0u8; 4];
    file.read_exact(&mut magic)
        .with_context(|| format!("failed reading FLAC header {}", path.display()))?;

    // Skip an optional prepended ID3v2 tag before the `fLaC` stream marker
    if &magic[..3] == b"ID3" {
        let mut rest = [0u8; 6];
        file.read_exact(&mut rest)
            .with_context(|| format!("failed reading ID3v2 header in {}", path.display()))?;
        let flags = rest[1];
        let id3_len = (((rest[2] & 0x7F) as u64) << 21)
            | (((rest[3] & 0x7F) as u64) << 14)
            | (((rest[4] & 0x7F) as u64) << 7)
            | ((rest[5] & 0x7F) as u64);
        let footer_len = if flags & 0x10 != 0 { 10 } else { 0 };
        file.seek(SeekFrom::Current((id3_len + footer_len) as i64))?;
        file.read_exact(&mut magic).with_context(|| {
            format!("failed reading FLAC marker after ID3v2 {}", path.display())
        })?;
    }

    if &magic != b"fLaC" {
        return Ok(None);
    }
    Ok(Some(file))
}

/// Scans FLAC metadata block headers directly to return `(block_index, picture_data_bytes)`
/// for every `PICTURE` block without dumping multi-megabyte image payloads through `metaflac --list`.
fn scan_flac_picture_blocks(path: &Path) -> Result<Vec<(usize, usize)>> {
    use std::io::{Read, Seek, SeekFrom};

    let Some(mut file) = open_flac_at_blocks(path)? else {
        return Ok(Vec::new());
    };

    let mut pictures = Vec::new();
    let mut block_idx = 0usize;
    loop {
        let mut hdr = [0u8; 4];
        if file.read_exact(&mut hdr).is_err() {
            break;
        }
        let is_last = (hdr[0] & 0x80) != 0;
        let block_type = hdr[0] & 0x7F;
        let block_len = ((hdr[1] as u64) << 16) | ((hdr[2] as u64) << 8) | (hdr[3] as u64);
        let block_start = file.stream_position()?;

        if block_type == 6 && block_len >= 32 {
            // PICTURE block layout: type(4) + mime_len(4) + mime + desc_len(4) + desc + dims(16) + data_len(4)
            let read_u32 = |f: &mut std::fs::File| -> std::io::Result<u32> {
                let mut b = [0u8; 4];
                f.read_exact(&mut b)?;
                Ok(u32::from_be_bytes(b))
            };
            let parsed = (|| -> std::io::Result<Option<usize>> {
                let _pic_type = read_u32(&mut file)?;
                let mime_len = read_u32(&mut file)? as u64;
                if 8 + mime_len + 4 > block_len {
                    return Ok(None);
                }
                file.seek(SeekFrom::Current(mime_len as i64))?;
                let desc_len = read_u32(&mut file)? as u64;
                if 12 + mime_len + desc_len + 20 > block_len {
                    return Ok(None);
                }
                file.seek(SeekFrom::Current((desc_len + 16) as i64))?;
                let data_len = read_u32(&mut file)? as usize;
                Ok(Some(data_len))
            })();
            if let Ok(Some(data_len)) = parsed {
                pictures.push((block_idx, data_len));
            }
        }

        if is_last {
            break;
        }
        file.seek(SeekFrom::Start(block_start + block_len))?;
        block_idx += 1;
    }

    Ok(pictures)
}

pub async fn read_flac_info(path: &Path) -> Result<ExistingFlacInfo> {
    let output = Command::new("metaflac")
        .args([
            "--no-utf8-convert",
            "--list",
            "--block-type=STREAMINFO,VORBIS_COMMENT",
            "--",
        ])
        .arg(path)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await
        .context("failed to execute metaflac --list")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        anyhow::bail!(
            "metaflac --list failed for {} ({}): {}",
            path.display(),
            output.status,
            stderr.trim()
        );
    }

    let text = String::from_utf8_lossy(&output.stdout);
    let mut info = parse_metaflac_list_output(&text);
    let pictures = scan_flac_picture_blocks(path)?;
    info.picture_bytes = pictures.into_iter().map(|(_, len)| len).max();
    Ok(info)
}

/// Read `(sample_rate, channels, bits_per_sample)` directly from a FLAC file's STREAMINFO block (RFC 9639).
pub fn read_flac_stream_params(path: &Path) -> Option<(u32, u16, u16)> {
    use std::io::Read;

    let mut file = open_flac_at_blocks(path).ok().flatten()?;

    let mut hdr = [0u8; 4];
    file.read_exact(&mut hdr).ok()?;
    let block_type = hdr[0] & 0x7F;
    let block_len = ((hdr[1] as usize) << 16) | ((hdr[2] as usize) << 8) | (hdr[3] as usize);
    if block_type != 0 || block_len < 18 {
        return None;
    }

    let mut streaminfo = [0u8; 18];
    file.read_exact(&mut streaminfo).ok()?;
    let packed = u64::from_be_bytes(streaminfo[10..18].try_into().ok()?);
    let sample_rate = (packed >> 44) as u32;
    let channels = (((packed >> 41) & 0x7) as u16) + 1;
    let bps = (((packed >> 36) & 0x1F) as u16) + 1;
    Some((sample_rate, channels, bps))
}

pub async fn retag_flac_in_place(
    path: &Path,
    tags_to_set: &[(String, String)],
    cover_bytes: Option<&[u8]>,
    replace_cover: bool,
    add_replay_gain: bool,
) -> Result<()> {
    let cleaned_tags: Vec<(String, String)> = tags_to_set
        .iter()
        .filter_map(|(key, value)| {
            let upper = key.trim().to_ascii_uppercase();
            if upper.is_empty() {
                return None;
            }
            let clean = if matches!(upper.as_str(), "LYRICS" | "UNSYNCEDLYRICS") {
                sanitize_multiline_tag_value(value)
            } else {
                sanitize_tag_value(value)
            };
            (!clean.is_empty()).then_some((upper, clean))
        })
        .collect();

    let mut args: Vec<String> = Vec::new();
    let mut removed_keys: HashSet<String> = HashSet::new();

    for (upper, _) in &cleaned_tags {
        if removed_keys.insert(upper.clone()) {
            args.push(format!("--remove-tag={upper}"));
        }
    }

    for (upper, clean) in &cleaned_tags {
        args.push(format!("--set-tag={upper}={clean}"));
    }

    let mut cover_tmp_path: Option<PathBuf> = None;
    if let Some(bytes) = cover_bytes
        && let Some(ext @ ("jpg" | "png")) = detect_image_extension(bytes)
    {
        let unique = unique_tmp_suffix();
        let cover_path =
            std::env::temp_dir().join(format!("pipewire-recorder-retag-cover-{unique}.{ext}"));
        tokio::fs::write(&cover_path, bytes)
            .await
            .with_context(|| format!("failed writing temp cover {}", cover_path.display()))?;
        args.push(format!("--import-picture-from={}", cover_path.display()));
        cover_tmp_path = Some(cover_path);
    }

    if !args.is_empty() {
        let meta_out = Command::new("metaflac")
            .arg("--no-utf8-convert")
            .args(&args)
            .arg("--")
            .arg(path)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .output()
            .await;

        if let Some(ref cp) = cover_tmp_path {
            let _ = tokio::fs::remove_file(cp).await;
        }

        let meta_out = meta_out.context("failed to execute metaflac for in-place re-tagging")?;
        if !meta_out.status.success() {
            let stderr = String::from_utf8_lossy(&meta_out.stderr);
            anyhow::bail!(
                "metaflac re-tag failed for {} ({}): {}",
                path.display(),
                meta_out.status,
                stderr.trim()
            );
        }
    }

    // Remove superseded PICTURE blocks only AFTER importing the new cover succeeded,
    // using a separate major operation so metaflac does not reject mixed operations
    // and existing artwork is never lost if importing the new cover fails.
    if replace_cover && cover_tmp_path.is_some() {
        let picture_blocks = scan_flac_picture_blocks(path)?;
        if picture_blocks.len() > 1 {
            let old_numbers: Vec<String> = picture_blocks[..picture_blocks.len() - 1]
                .iter()
                .map(|(idx, _)| idx.to_string())
                .collect();
            let rm_out = Command::new("metaflac")
                .arg("--remove")
                .arg(format!("--block-number={}", old_numbers.join(",")))
                .arg("--")
                .arg(path)
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .output()
                .await
                .context("failed to execute metaflac --remove for replaced cover")?;
            if !rm_out.status.success() {
                let stderr = String::from_utf8_lossy(&rm_out.stderr);
                anyhow::bail!(
                    "metaflac failed removing previous cover for {} ({}): {}",
                    path.display(),
                    rm_out.status,
                    stderr.trim()
                );
            }
        }
    }

    if add_replay_gain {
        let unsupported_rg =
            read_flac_stream_params(path).is_some_and(|(_, ch, bps)| ch > 2 || bps > 24);
        if unsupported_rg {
            debug!(
                path = %path.display(),
                "Skipping metaflac --add-replay-gain in place for unsupported layout (channels > 2 or > 24-bit)"
            );
        } else {
            let rg_out = Command::new("metaflac")
                .arg("--add-replay-gain")
                .arg("--")
                .arg(path)
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .output()
                .await
                .context("failed to execute metaflac --add-replay-gain")?;
            if !rg_out.status.success() {
                let stderr = String::from_utf8_lossy(&rg_out.stderr);
                anyhow::bail!(
                    "metaflac --add-replay-gain failed for {} ({}): {}",
                    path.display(),
                    rg_out.status,
                    stderr.trim()
                );
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::audio::{PcmBuffer, SampleFormat};

    // Minimal valid 1x1 red PNG and its base64 encoding
    const TINY_PNG: &[u8] = &[
        0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44,
        0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x02, 0x00, 0x00, 0x00, 0x90,
        0x77, 0x53, 0xDE, 0x00, 0x00, 0x00, 0x0C, 0x49, 0x44, 0x41, 0x54, 0x08, 0xD7, 0x63, 0xF8,
        0xCF, 0xC0, 0x00, 0x00, 0x03, 0x01, 0x01, 0x00, 0x18, 0xDD, 0x8D, 0xB0, 0x00, 0x00, 0x00,
        0x00, 0x49, 0x45, 0x4E, 0x44, 0xAE, 0x42, 0x60, 0x82,
    ];
    const TINY_PNG_B64: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVQI12P4z8AAAAMBAQAY3Y2wAAAAAElFTkSuQmCC";

    #[tokio::test]
    async fn flac_roundtrip_embeds_vorbis_tags_and_cover_art() {
        let dir = tempfile::tempdir().unwrap();
        let output = dir.path().join("Artist/Album/01 - Song.flac");
        let cover_file = dir.path().join("cover with space.png");
        std::fs::write(&cover_file, TINY_PNG).unwrap();

        let cache = Mutex::new(CoverArtCache::default());
        let cover_url = format!(
            "file://{}",
            cover_file.to_string_lossy().replace(' ', "%20")
        );
        let fetched = fetch_cover_art(&cover_url, &cache).await.unwrap().unwrap();
        assert_eq!(fetched, TINY_PNG);
        assert!(cache.lock().await.get(&cover_url).is_some());

        // 0.2s stereo 440Hz sine wave at 44100 Hz
        let frames = 8820usize;
        let mut samples = Vec::with_capacity(frames * 2);
        for i in 0..frames {
            let t = i as f32 / 44100.0;
            let val = ((2.0 * std::f32::consts::PI * 440.0 * t).sin() * 8000.0) as i16;
            samples.push(val);
            samples.push(val);
        }

        let cfg = Config::default();
        let meta = TrackMetadata {
            track_id: "/org/mpris/MediaPlayer2/Track/test123".to_string(),
            title: "Test Track".to_string(),
            artists: vec!["Test Artist".to_string()],
            album: "Test Album".to_string(),
            album_artists: vec![],
            track_number: Some(1),
            disc_number: Some(1),
            content_created: Some("2025-01-01".to_string()),
            art_url: Some(cover_url),
            length_us: 200_000,
            genres: vec!["Electronic".to_string()],
            composers: vec!["Test Composer".to_string()],
            lyricists: vec!["Test Lyricist".to_string()],
            lyrics: Some("Line 1\nLine 2".to_string()),
            bpm: Some(128),
            comments: vec!["Test Comment".to_string()],
            url: Some("https://example.org/track/test123".to_string()),
        };

        let enriched = EnrichedMetadata {
            date: Some("1999-01-01".to_string()), // should NOT overwrite MPRIS date 2025-01-01
            original_date: Some("2024-12-01".to_string()),
            genres: vec!["Pop".to_string()], // should NOT overwrite MPRIS genre Electronic
            track_total: Some(10),
            disc_total: Some(1),
            isrc: Some("USRC17607839".to_string()),
            label: Some("Test Label".to_string()),
            bpm: Some(124), // should NOT overwrite MPRIS BPM 128
            musicbrainz_track_id: Some("mb-track-1".to_string()),
            musicbrainz_album_id: Some("mb-album-1".to_string()),
            musicbrainz_artist_id: Some("mb-artist-1".to_string()),
            synced_lyrics: Some("[00:00.00] Hello\n[00:01.00] World".to_string()),
            plain_lyrics: Some("Hello\nWorld".to_string()),
            ..Default::default()
        };

        let pcm = PcmBuffer::from_i16_samples(44_100, 2, &samples);

        encode_and_tag_audio(
            pcm.as_bytes(),
            &pcm.spec,
            &meta,
            &cfg,
            &output,
            Some(&fetched),
            Some(&enriched),
        )
        .await
        .unwrap();

        assert!(output.exists());

        let inspect = std::process::Command::new("metaflac")
            .arg("--list")
            .arg(&output)
            .output()
            .unwrap();
        assert!(inspect.status.success());
        let list_text = String::from_utf8_lossy(&inspect.stdout);
        assert!(list_text.contains("TITLE=Test Track"));
        assert!(list_text.contains("ARTIST=Test Artist"));
        assert!(list_text.contains("ALBUM=Test Album"));
        assert!(list_text.contains("ALBUMARTIST=Test Artist"));
        assert!(list_text.contains("TRACKNUMBER=1"));
        assert!(list_text.contains("DATE=2025-01-01"));
        assert!(list_text.contains("ORIGINALDATE=2024-12-01"));
        assert!(list_text.contains("GENRE=Electronic"));
        assert!(!list_text.contains("GENRE=Pop"));
        assert!(list_text.contains("COMPOSER=Test Composer"));
        assert!(list_text.contains("LYRICIST=Test Lyricist"));
        assert!(list_text.contains("LYRICS=Line 1\nLine 2"));
        assert!(list_text.contains("BPM=128"));
        assert!(!list_text.contains("BPM=124"));
        assert!(list_text.contains("COMMENT=Test Comment"));
        assert!(list_text.contains("SOURCE_URL=https://example.org/track/test123"));
        assert!(list_text.contains("TRACKTOTAL=10"));
        assert!(list_text.contains("ISRC=USRC17607839"));
        assert!(list_text.contains("LABEL=Test Label"));
        assert!(list_text.contains("MUSICBRAINZ_TRACKID=mb-track-1"));
        assert!(list_text.contains("TRACK_ID=/org/mpris/MediaPlayer2/Track/test123"));
        assert!(list_text.contains("REPLAYGAIN_TRACK_GAIN="));
        assert!(list_text.contains("REPLAYGAIN_TRACK_PEAK="));
        assert!(list_text.contains("type: 6 (PICTURE)"));

        // Verify enriched fallback populates missing MPRIS fields including synced + plain lyrics
        let fallback_output = dir.path().join("Artist/Album/02 - Fallback.flac");
        let sparse_meta = TrackMetadata {
            track_id: "/org/mpris/MediaPlayer2/Track/sparse".to_string(),
            title: "Sparse Track".to_string(),
            artists: vec!["Test Artist".to_string()],
            album: "Test Album".to_string(),
            length_us: 200_000,
            ..Default::default()
        };
        encode_and_tag_audio(
            pcm.as_bytes(),
            &pcm.spec,
            &sparse_meta,
            &cfg,
            &fallback_output,
            None,
            Some(&enriched),
        )
        .await
        .unwrap();
        let fallback_inspect = std::process::Command::new("metaflac")
            .arg("--list")
            .arg(&fallback_output)
            .output()
            .unwrap();
        assert!(fallback_inspect.status.success());
        let fallback_text = String::from_utf8_lossy(&fallback_inspect.stdout);
        assert!(fallback_text.contains("DATE=1999-01-01"));
        assert!(fallback_text.contains("GENRE=Pop"));
        assert!(fallback_text.contains("BPM=124"));
        assert!(fallback_text.contains("LYRICS=[00:00.00] Hello\n[00:01.00] World"));
        assert!(fallback_text.contains("UNSYNCEDLYRICS=Hello\nWorld"));
    }

    #[tokio::test]
    async fn wav_roundtrip_writes_valid_riff_wave_and_info_tags() {
        let dir = tempfile::tempdir().unwrap();
        let output = dir.path().join("Artist/Album/01 - Song.wav");
        let samples = vec![1000i16, -1000i16, 2000i16, -2000i16];
        let pcm = PcmBuffer::from_i16_samples(44_100, 2, &samples);

        let mut cfg = Config::default();
        cfg.audio.format = OutputFormat::Wav;
        let meta = TrackMetadata {
            track_id: "/track/wav1".to_string(),
            title: "Wave Song".to_string(),
            artists: vec!["Wave Artist".to_string()],
            album: "Wave Album".to_string(),
            album_artists: vec![],
            track_number: Some(2),
            disc_number: Some(1),
            content_created: Some("2025-05-01".to_string()),
            art_url: None,
            length_us: 100_000,
            ..Default::default()
        };

        encode_and_tag_audio(pcm.as_bytes(), &pcm.spec, &meta, &cfg, &output, None, None)
            .await
            .unwrap();
        let bytes = std::fs::read(&output).unwrap();
        assert_eq!(&bytes[0..4], b"RIFF");
        let riff_size = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        assert_eq!(riff_size + 8, bytes.len());
        assert_eq!(&bytes[8..12], b"WAVE");
        assert!(bytes.windows(9).any(|w| w == b"Wave Song"));
        assert!(bytes.windows(11).any(|w| w == b"Wave Artist"));

        // Verify WAV uses enriched fallbacks even when MPRIS genres contain only whitespace
        let enriched_out = dir.path().join("Artist/Album/02 - Enriched.wav");
        let sparse_meta = TrackMetadata {
            track_id: "/track/wav2".to_string(),
            title: "Enriched Wave".to_string(),
            artists: vec!["Wave Artist".to_string()],
            album: "Wave Album".to_string(),
            genres: vec!["   ".to_string()],
            length_us: 100_000,
            ..Default::default()
        };
        let enriched = EnrichedMetadata {
            date: Some("2001-03-12".to_string()),
            genres: vec!["French House".to_string()],
            track_number: Some(7),
            ..Default::default()
        };
        encode_and_tag_audio(
            pcm.as_bytes(),
            &pcm.spec,
            &sparse_meta,
            &cfg,
            &enriched_out,
            None,
            Some(&enriched),
        )
        .await
        .unwrap();
        let enriched_bytes = std::fs::read(&enriched_out).unwrap();
        assert!(enriched_bytes.windows(12).any(|w| w == b"French House"));
        assert!(enriched_bytes.windows(10).any(|w| w == b"2001-03-12"));
    }

    #[test]
    fn ffmpeg_tags_respect_mpris_priority_and_apply_enriched_fallbacks() {
        let enriched = EnrichedMetadata {
            date: Some("2001-03-12".to_string()),
            original_date: Some("2001-02-26".to_string()),
            genres: vec!["Electronic".to_string()],
            track_number: Some(3),
            track_total: Some(14),
            disc_number: Some(1),
            disc_total: Some(2),
            isrc: Some("GBDUW0000059".to_string()),
            label: Some("Virgin".to_string()),
            bpm: Some(125),
            musicbrainz_track_id: Some("mb-track-1".to_string()),
            synced_lyrics: Some("[00:01.00] Hello".to_string()),
            plain_lyrics: Some("Hello".to_string()),
            ..Default::default()
        };
        let sparse = TrackMetadata {
            track_id: "/org/mpris/MediaPlayer2/Track/abc".to_string(),
            title: "Digital Love".to_string(),
            artists: vec!["Daft Punk".to_string()],
            album: "Discovery".to_string(),
            ..Default::default()
        };
        let tags = collect_ffmpeg_tags(&sparse, Some(&enriched));
        assert!(tags.contains(&("date", "2001-03-12".to_string())));
        assert!(tags.contains(&("genre", "Electronic".to_string())));
        assert!(tags.contains(&("track", "3".to_string())));
        assert!(tags.contains(&("TRACKTOTAL", "14".to_string())));
        assert!(tags.contains(&("DISCTOTAL", "2".to_string())));
        assert!(tags.contains(&("ISRC", "GBDUW0000059".to_string())));
        assert!(tags.contains(&("bpm", "125".to_string())));
        assert!(tags.contains(&("lyrics", "[00:01.00] Hello".to_string())));
        assert!(tags.contains(&("UNSYNCEDLYRICS", "Hello".to_string())));

        let mut with_mpris = sparse;
        with_mpris.content_created = Some("2025-01-01".to_string());
        with_mpris.genres = vec!["House".to_string()];
        let tags_mpris = collect_ffmpeg_tags(&with_mpris, Some(&enriched));
        assert!(tags_mpris.contains(&("date", "2025-01-01".to_string())));
        assert!(!tags_mpris.contains(&("date", "2001-03-12".to_string())));
        assert!(tags_mpris.contains(&("genre", "House".to_string())));
        assert!(!tags_mpris.contains(&("genre", "Electronic".to_string())));
    }

    #[cfg(unix)]
    #[test]
    fn executable_check_requires_execute_bit() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("fake-ffmpeg");
        std::fs::write(&file, b"#!/bin/sh\n").unwrap();

        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(!is_executable_file(&file));

        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(is_executable_file(&file));
    }

    #[test]
    fn builds_expected_ffmpeg_args_for_lossy_formats() {
        let meta = TrackMetadata {
            track_id: "/track/1".to_string(),
            title: "Song".to_string(),
            artists: vec!["Artist".to_string()],
            album: "Album".to_string(),
            album_artists: vec!["Album Artist".to_string()],
            track_number: Some(3),
            disc_number: Some(1),
            content_created: Some("2024".to_string()),
            art_url: None,
            length_us: 100_000,
            ..Default::default()
        };
        let mut cfg = Config::default();
        cfg.audio.format = OutputFormat::Mp3;
        cfg.audio.bitrate_kbps = 256;

        let spec_s16 = PcmSpec::new(44_100, 2, SampleFormat::S16);
        let mp3_args = build_ffmpeg_args(
            &spec_s16,
            &meta,
            None,
            &cfg,
            OutputFormat::Mp3,
            Path::new("/tmp/out.mp3"),
            Some(Path::new("/tmp/cover.png")),
            None,
            &[],
        );
        assert!(mp3_args.windows(2).any(|w| w == ["-f", "s16le"]));
        assert!(mp3_args.contains(&"libmp3lame".to_string()));
        assert!(mp3_args.contains(&"256k".to_string()));
        assert!(mp3_args.contains(&"attached_pic".to_string()));
        assert!(mp3_args.contains(&"title=Song".to_string()));

        cfg.audio.format = OutputFormat::Opus;
        cfg.audio.bitrate_kbps = 1024;
        let spec_s24 = PcmSpec::new(96_000, 2, SampleFormat::S24);
        let opus_args = build_ffmpeg_args(
            &spec_s24,
            &meta,
            None,
            &cfg,
            OutputFormat::Opus,
            Path::new("/tmp/out.opus"),
            None,
            Some(Path::new("/tmp/meta.txt")),
            &[],
        );
        assert!(opus_args.windows(2).any(|w| w == ["-f", "s24le"]));
        assert!(opus_args.windows(2).any(|w| w == ["-ar", "96000"]));
        assert!(opus_args.contains(&"libopus".to_string()));
        assert!(opus_args.contains(&"510k".to_string()));
        assert!(opus_args.contains(&"ffmetadata".to_string()));
        assert!(opus_args.contains(&"-map_metadata:s:a:0".to_string()));

        let ffmeta = build_ffmetadata_content(&meta, None, Some((TINY_PNG, "png")), &[]);
        assert!(ffmeta.contains("title=Song\n"));
        assert!(ffmeta.contains("METADATA_BLOCK_PICTURE="));

        cfg.audio.format = OutputFormat::Ogg;
        cfg.audio.bitrate_kbps = 32;
        let spec_f32 = PcmSpec::new(48_000, 6, SampleFormat::F32);
        let ogg_args = build_ffmpeg_args(
            &spec_f32,
            &meta,
            None,
            &cfg,
            OutputFormat::Ogg,
            Path::new("/tmp/out.ogg"),
            None,
            Some(Path::new("/tmp/meta.txt")),
            &[],
        );
        assert!(ogg_args.windows(2).any(|w| w == ["-f", "f32le"]));
        assert!(ogg_args.windows(2).any(|w| w == ["-ac", "6"]));
        assert!(ogg_args.contains(&"libvorbis".to_string()));
        assert!(ogg_args.contains(&"48k".to_string()));
    }

    #[tokio::test]
    async fn ffmpeg_roundtrip_encodes_all_lossy_formats_and_large_covers() {
        if !binary_in_path("ffmpeg") {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let frames = 8820usize;
        let mut samples = Vec::with_capacity(frames * 2);
        for i in 0..frames {
            let t = i as f32 / 44100.0;
            let val = ((2.0 * std::f32::consts::PI * 440.0 * t).sin() * 8000.0) as i16;
            samples.push(val);
            samples.push(val);
        }
        let meta = TrackMetadata {
            track_id: "/track/ffmpeg1".to_string(),
            title: "Encoded Song = Part; 1".to_string(),
            artists: vec!["Encoded Artist".to_string()],
            album: "Encoded Album".to_string(),
            album_artists: vec![],
            track_number: Some(1),
            disc_number: Some(1),
            content_created: Some("2025".to_string()),
            art_url: None,
            length_us: 200_000,
            genres: vec!["Synthwave".to_string()],
            lyrics: Some("Line 1\nLine 2".to_string()),
            bpm: Some(120),
            ..Default::default()
        };

        // >100 KiB cover exceeds Linux MAX_ARG_STRLEN when base64-encoded on argv
        let mut large_png = TINY_PNG.to_vec();
        large_png.resize(140_000, 0);

        let pcm = PcmBuffer::from_i16_samples(44_100, 2, &samples);

        for fmt in [
            OutputFormat::Mp3,
            OutputFormat::Opus,
            OutputFormat::Ogg,
            OutputFormat::M4a,
        ] {
            let mut cfg = Config::default();
            cfg.audio.format = fmt;
            cfg.audio.bitrate_kbps = 192;
            let out = dir.path().join(format!("test.{}", fmt.extension()));
            let cover = if matches!(fmt, OutputFormat::Opus | OutputFormat::Ogg) {
                large_png.as_slice()
            } else {
                TINY_PNG
            };
            encode_and_tag_audio(
                pcm.as_bytes(),
                &pcm.spec,
                &meta,
                &cfg,
                &out,
                Some(cover),
                None,
            )
            .await
            .unwrap();
            let file_meta = std::fs::metadata(&out).unwrap();
            assert!(
                file_meta.len() > 200,
                "encoded {} too small",
                fmt.extension()
            );

            if binary_in_path("ffprobe") {
                let probe = std::process::Command::new("ffprobe")
                    .args(["-v", "error", "-show_format", "-show_streams"])
                    .arg(&out)
                    .output()
                    .unwrap();
                assert!(
                    probe.status.success(),
                    "ffprobe failed for {}",
                    fmt.extension()
                );
                let text = String::from_utf8_lossy(&probe.stdout);
                let text_lc = text.to_ascii_lowercase();
                assert!(
                    text.contains("Encoded Song = Part; 1"),
                    "missing title in {}: {}",
                    fmt.extension(),
                    text
                );
                assert!(
                    text_lc.contains("tag:album_artist=encoded artist"),
                    "missing album_artist fallback in {}: {}",
                    fmt.extension(),
                    text
                );
                assert!(
                    text_lc.contains("tag:genre=synthwave"),
                    "missing genre in {}: {}",
                    fmt.extension(),
                    text
                );
                assert!(
                    text.contains("DISPOSITION:attached_pic=1"),
                    "missing attached_pic in {}: {}",
                    fmt.extension(),
                    text
                );
            }
        }
    }

    #[tokio::test]
    async fn fetches_base64_data_uri_without_caching_and_handles_webp() {
        const TINY_WEBP: &[u8] = &[
            0x52, 0x49, 0x46, 0x46, 0x3C, 0x00, 0x00, 0x00, 0x57, 0x45, 0x42, 0x50, 0x56, 0x50,
            0x38, 0x20, 0x30, 0x00, 0x00, 0x00, 0xD0, 0x01, 0x00, 0x9D, 0x01, 0x2A, 0x01, 0x00,
            0x01, 0x00, 0x02, 0x00, 0x34, 0x25, 0xA0, 0x02, 0x74, 0xBA, 0x01, 0xF8, 0x00, 0x03,
            0xB0, 0x00, 0xFE, 0xF0, 0xC4, 0x0B, 0xFF, 0x20, 0xB9, 0x61, 0x75, 0xC8, 0xD7, 0xFF,
            0x20, 0x3F, 0xE4, 0x07, 0xFC, 0x80, 0xFF, 0xF8, 0xF2, 0x00, 0x00, 0x00,
        ];

        let data_url = format!("data:image/png;base64,{TINY_PNG_B64}");
        let cache = Mutex::new(CoverArtCache::default());
        let fetched = fetch_cover_art(&data_url, &cache).await.unwrap().unwrap();
        assert_eq!(fetched, TINY_PNG);
        assert!(cache.lock().await.get(&data_url).is_none());

        assert_eq!(detect_image_extension(TINY_WEBP), Some("webp"));
        assert!(
            convert_webp_to_png(b"RIFF\x24\x00\x00\x00WEBPVP8 ")
                .await
                .is_none()
        );
        if std::process::Command::new("ffmpeg")
            .arg("-version")
            .output()
            .is_ok()
        {
            let converted = convert_webp_to_png(TINY_WEBP).await.unwrap();
            assert_eq!(detect_image_extension(&converted), Some("png"));
        }
    }

    #[tokio::test]
    async fn spooled_and_ram_pcm_encode_byte_identically_across_chunk_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let spool_dir = dir.path().join("spool");
        let cfg = Config::default();
        let meta = TrackMetadata {
            track_id: "/track/spool".to_string(),
            title: "Spool Test".to_string(),
            artists: vec!["Artist".to_string()],
            length_us: 1_000_000,
            ..Default::default()
        };
        // Frame sizes 24 and 9 bytes do not divide the 64 KiB chunk, so chunk edges fall mid-buffer.
        let f32_spec = PcmSpec::new(48_000, 6, SampleFormat::F32);
        let raw_f32: Vec<u8> = (0..20_000u32 * 6)
            .flat_map(|i| ((((i * 7919) % 20_001) as f32 / 10_000.0) - 1.0).to_le_bytes())
            .collect();
        let s24_spec = PcmSpec::new(48_000, 3, SampleFormat::S24);
        let raw_s24: Vec<u8> = (0..30_000u32 * 9).map(|i| (i * 31 % 251) as u8).collect();

        let encode = async |src: PcmSource<'_>, spec: &PcmSpec, plan, name: &str| {
            let out = dir.path().join(name);
            encode_and_tag_audio_with_plan(src, spec, &meta, &cfg, &out, None, None, &[], plan)
                .await
                .unwrap();
            std::fs::read(&out).unwrap()
        };
        let flac = MultiStreamEncodingPlan::SeparateChannels(OutputFormat::Flac);
        let wav = MultiStreamEncodingPlan::SeparateChannels(OutputFormat::Wav);
        let mix_flac = MultiStreamEncodingPlan::MixDown(OutputFormat::Flac);
        let mix_wav = MultiStreamEncodingPlan::MixDown(OutputFormat::Wav);

        for (spec, raw, plan, name) in [
            (&f32_spec, &raw_f32, flac, "f32.flac"),
            (&s24_spec, &raw_s24, wav, "s24.wav"),
            (&f32_spec, &raw_f32, mix_flac, "mix.flac"),
            (&f32_spec, &raw_f32, mix_wav, "mix.wav"),
        ] {
            let mut spool = PcmBuffer::new_spooled(spec.clone(), &spool_dir).unwrap();
            spool.push_bytes(raw);
            assert!(spool.is_spooled());
            let from_ram = encode(PcmSource::Bytes(raw), spec, plan, &format!("ram-{name}")).await;
            let from_spool = encode(spool.source(), spec, plan, &format!("spool-{name}")).await;
            assert!(
                from_ram == from_spool,
                "{name}: spool output differs from RAM"
            );
        }

        // Chunked conversion matches the old whole-buffer conversion.
        let (mixed, stereo_spec) = mixdown_to_stereo(&raw_f32, &f32_spec, &[]);
        let whole = encode(PcmSource::Bytes(&mixed), &stereo_spec, wav, "whole-mix.wav").await;
        let chunked = encode(
            PcmSource::Bytes(&raw_f32),
            &f32_spec,
            mix_wav,
            "chunked-mix.wav",
        )
        .await;
        assert!(
            whole == chunked,
            "chunked mixdown differs from whole-buffer mixdown"
        );

        let decoded = std::process::Command::new("flac")
            .args([
                "--silent",
                "-d",
                "--force-raw-format",
                "--endian=little",
                "--sign=signed",
                "-c",
            ])
            .arg(dir.path().join("spool-f32.flac"))
            .output()
            .unwrap();
        assert!(decoded.status.success());
        assert!(decoded.stdout == convert_f32le_to_s24le(&raw_f32));
    }

    #[tokio::test]
    async fn flac_verify_and_decode_bit_for_bit_identity_16bit_and_24bit() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        assert!(cfg.stream.bit_exact.verify_flac);

        let meta = TrackMetadata {
            track_id: "/track/bitexact".to_string(),
            title: "Bit Exact Test".to_string(),
            artists: vec!["Lossless Artist".to_string()],
            album: "Reference".to_string(),
            length_us: 100_000,
            ..Default::default()
        };

        // 16-bit / 44.1 kHz stereo
        let spec16 = PcmSpec::new(44_100, 2, SampleFormat::S16);
        let mut raw16 = Vec::with_capacity(4410 * 4);
        for i in 0..4410i32 {
            let l = ((i * 73) % 30000 - 15000) as i16;
            let r = (-(i * 97) % 30000 + 15000) as i16;
            raw16.extend_from_slice(&l.to_le_bytes());
            raw16.extend_from_slice(&r.to_le_bytes());
        }
        let out16 = dir.path().join("test_16bit.flac");
        encode_and_tag_audio(&raw16, &spec16, &meta, &cfg, &out16, None, None)
            .await
            .unwrap();

        let dec16 = std::process::Command::new("flac")
            .args([
                "--silent",
                "-d",
                "--force-raw-format",
                "--endian=little",
                "--sign=signed",
                "-c",
            ])
            .arg(&out16)
            .output()
            .unwrap();
        assert!(dec16.status.success());
        assert_eq!(
            dec16.stdout, raw16,
            "16-bit FLAC decoded PCM must match input byte-for-byte"
        );

        // 24-bit / 96 kHz stereo
        let spec24 = PcmSpec::new(96_000, 2, SampleFormat::S24);
        let mut raw24 = Vec::with_capacity(9600 * 6);
        for i in 0..9600i32 {
            let l = ((i * 19_123) % 8_000_000) - 4_000_000;
            let r = -(((i * 27_451) % 8_000_000) - 4_000_000);
            let lb = l.to_le_bytes();
            let rb = r.to_le_bytes();
            raw24.extend_from_slice(&lb[..3]);
            raw24.extend_from_slice(&rb[..3]);
        }
        let out24 = dir.path().join("test_24bit.flac");
        encode_and_tag_audio(&raw24, &spec24, &meta, &cfg, &out24, None, None)
            .await
            .unwrap();

        let inspect24 = std::process::Command::new("metaflac")
            .args(["--show-sample-rate", "--show-bps", "--show-channels"])
            .arg(&out24)
            .output()
            .unwrap();
        assert!(inspect24.status.success());
        let info24 = String::from_utf8_lossy(&inspect24.stdout);
        let lines24: Vec<&str> = info24.lines().collect();
        assert_eq!(lines24, vec!["96000", "24", "2"]);

        let dec24 = std::process::Command::new("flac")
            .args([
                "--silent",
                "-d",
                "--force-raw-format",
                "--endian=little",
                "--sign=signed",
                "-c",
            ])
            .arg(&out24)
            .output()
            .unwrap();
        assert!(dec24.status.success());
        assert_eq!(
            dec24.stdout, raw24,
            "24-bit FLAC decoded PCM must match input byte-for-byte"
        );

        // 32-bit / 48 kHz stereo FLAC skips ReplayGain gracefully and decodes bit-for-bit
        let spec32 = PcmSpec::new(48_000, 2, SampleFormat::S32);
        let mut raw32 = Vec::with_capacity(4800 * 8);
        for i in 0..4800i32 {
            let l = i.wrapping_mul(123_456_789);
            let r = (-i).wrapping_mul(98_765_431);
            raw32.extend_from_slice(&l.to_le_bytes());
            raw32.extend_from_slice(&r.to_le_bytes());
        }
        let out32 = dir.path().join("test_32bit.flac");
        encode_and_tag_audio(&raw32, &spec32, &meta, &cfg, &out32, None, None)
            .await
            .unwrap();
        let dec32 = std::process::Command::new("flac")
            .args([
                "--silent",
                "-d",
                "--force-raw-format",
                "--endian=little",
                "--sign=signed",
                "-c",
            ])
            .arg(&out32)
            .output()
            .unwrap();
        assert!(dec32.status.success());
        assert_eq!(
            dec32.stdout, raw32,
            "32-bit FLAC decoded PCM must match input byte-for-bit"
        );

        // 6-channel 24-bit FLAC uses --channel-map=none and gracefully skips ReplayGain
        let spec51 = PcmSpec::new(48_000, 6, SampleFormat::S24);
        let (args51, bps51) = build_flac_args(&spec51, &cfg, Path::new("/tmp/x.flac")).unwrap();
        assert_eq!(bps51, 24);
        assert!(args51.contains(&"--verify".to_string()));
        assert!(args51.contains(&"--channel-map=none".to_string()));
        let raw51 = vec![0x12u8; 480 * 6 * 3];
        let out51 = dir.path().join("test_51.flac");
        encode_and_tag_audio(&raw51, &spec51, &meta, &cfg, &out51, None, None)
            .await
            .unwrap();
        assert!(out51.exists());

        // Regression: retag_flac_in_place with add_replay_gain=true must gracefully skip unsupported
        // layouts (32-bit and >2ch) instead of failing.
        assert_eq!(
            read_flac_stream_params(&out32).map(|(_, ch, bps)| (ch, bps)),
            Some((2, 32))
        );
        assert_eq!(
            read_flac_stream_params(&out51).map(|(_, ch, bps)| (ch, bps)),
            Some((6, 24))
        );
        retag_flac_in_place(
            &out32,
            &[("COMMENT".to_string(), "32-bit retag".to_string())],
            None,
            false,
            true,
        )
        .await
        .unwrap();
        retag_flac_in_place(
            &out51,
            &[("COMMENT".to_string(), "6ch retag".to_string())],
            None,
            false,
            true,
        )
        .await
        .unwrap();

        // Regression: in-flight F32 PCM buffer encoded to FLAC (e.g. mid-recording SetOutputFormat)
        // converts cleanly to 24-bit signed LE instead of failing.
        let spec_f32 = PcmSpec::new(48_000, 2, SampleFormat::F32);
        let mut raw_f32 = Vec::with_capacity(480 * 8);
        for i in 0..480i32 {
            let l = ((i as f32) / 480.0) * 2.0 - 1.0;
            let r = -l;
            raw_f32.extend_from_slice(&l.to_le_bytes());
            raw_f32.extend_from_slice(&r.to_le_bytes());
        }
        let expected_s24 = convert_f32le_to_s24le(&raw_f32);
        let out_f32_flac = dir.path().join("test_f32_to_flac.flac");
        encode_and_tag_audio(&raw_f32, &spec_f32, &meta, &cfg, &out_f32_flac, None, None)
            .await
            .unwrap();
        assert_eq!(
            read_flac_stream_params(&out_f32_flac).map(|(_, ch, bps)| (ch, bps)),
            Some((2, 24))
        );
        let dec_f32 = std::process::Command::new("flac")
            .args([
                "--silent",
                "-d",
                "--force-raw-format",
                "--endian=little",
                "--sign=signed",
                "-c",
            ])
            .arg(&out_f32_flac)
            .output()
            .unwrap();
        assert!(dec_f32.status.success());
        assert_eq!(dec_f32.stdout, expected_s24);
    }

    #[test]
    fn wav_headers_cover_s16_s24_s32_f32_extensible_and_rf64() {
        // 16-bit stereo PCM -> standard 44-byte RIFF header, format tag 1, no fact chunk
        let s16 = PcmSpec::new(44_100, 2, SampleFormat::S16);
        let h16 = build_wav_header(&s16, 4000, 0);
        assert_eq!(h16.len(), 44);
        assert_eq!(&h16[0..4], b"RIFF");
        assert_eq!(&h16[8..12], b"WAVE");
        assert_eq!(&h16[12..16], b"fmt ");
        assert_eq!(u32::from_le_bytes(h16[16..20].try_into().unwrap()), 16);
        assert_eq!(u16::from_le_bytes(h16[20..22].try_into().unwrap()), 1); // PCM
        assert_eq!(u16::from_le_bytes(h16[22..24].try_into().unwrap()), 2);
        assert_eq!(u32::from_le_bytes(h16[24..28].try_into().unwrap()), 44_100);
        assert_eq!(u16::from_le_bytes(h16[34..36].try_into().unwrap()), 16);
        assert_eq!(&h16[36..40], b"data");
        assert_eq!(u32::from_le_bytes(h16[40..44].try_into().unwrap()), 4000);

        // 32-bit IEEE Float stereo -> format tag 3, 18-byte fmt body (cbSize=0) + 12-byte fact chunk
        let f32_spec = PcmSpec::new(48_000, 2, SampleFormat::F32);
        let hf32 = build_wav_header(&f32_spec, 8000, 0);
        assert_eq!(hf32.len(), 58); // 12 (RIFF) + 26 (fmt 18) + 12 (fact) + 8 (data)
        assert_eq!(&hf32[0..4], b"RIFF");
        assert_eq!(u32::from_le_bytes(hf32[16..20].try_into().unwrap()), 18);
        assert_eq!(u16::from_le_bytes(hf32[20..22].try_into().unwrap()), 3); // IEEE_FLOAT
        assert_eq!(u16::from_le_bytes(hf32[34..36].try_into().unwrap()), 32);
        assert_eq!(u16::from_le_bytes(hf32[36..38].try_into().unwrap()), 0); // cbSize = 0
        assert_eq!(&hf32[38..42], b"fact");
        assert_eq!(u32::from_le_bytes(hf32[42..46].try_into().unwrap()), 4);
        assert_eq!(u32::from_le_bytes(hf32[46..50].try_into().unwrap()), 1000); // 8000 / 8
        assert_eq!(&hf32[50..54], b"data");

        // 24-bit stereo PCM -> WAVEFORMATEXTENSIBLE (0xFFFE), fmt len 40, PCM subformat + fact chunk
        let s24 = PcmSpec::new(96_000, 2, SampleFormat::S24);
        let h24 = build_wav_header(&s24, 6000, 0);
        assert_eq!(h24.len(), 80); // 12 (RIFF) + 48 (fmt 40) + 12 (fact) + 8 (data)
        assert_eq!(&h24[0..4], b"RIFF");
        assert_eq!(u32::from_le_bytes(h24[16..20].try_into().unwrap()), 40);
        assert_eq!(u16::from_le_bytes(h24[20..22].try_into().unwrap()), 0xFFFE);
        assert_eq!(u16::from_le_bytes(h24[34..36].try_into().unwrap()), 24); // wBitsPerSample
        assert_eq!(u16::from_le_bytes(h24[36..38].try_into().unwrap()), 22); // cbSize
        assert_eq!(u16::from_le_bytes(h24[38..40].try_into().unwrap()), 24); // wValidBitsPerSample
        assert_eq!(u32::from_le_bytes(h24[40..44].try_into().unwrap()), 0x3); // FL | FR
        assert_eq!(&h24[44..60], &KSDATAFORMAT_SUBTYPE_PCM);
        assert_eq!(&h24[60..64], b"fact");
        assert_eq!(u32::from_le_bytes(h24[64..68].try_into().unwrap()), 4);
        assert_eq!(u32::from_le_bytes(h24[68..72].try_into().unwrap()), 1000); // 6000 / 6
        assert_eq!(&h24[72..76], b"data");

        // 32-bit 6-channel IEEE Float -> WAVEFORMATEXTENSIBLE with IEEE_FLOAT subformat & 5.1 mask
        let f32_51 = PcmSpec::new(48_000, 6, SampleFormat::F32);
        let h51 = build_wav_header(&f32_51, 24_000, 0);
        assert_eq!(u16::from_le_bytes(h51[20..22].try_into().unwrap()), 0xFFFE);
        assert_eq!(u32::from_le_bytes(h51[40..44].try_into().unwrap()), 0x3F);
        assert_eq!(&h51[44..60], &KSDATAFORMAT_SUBTYPE_IEEE_FLOAT);
        assert_eq!(&h51[60..64], b"fact");

        // > 4 GiB payload -> automatic RF64 upgrade with ds64 chunk and fact dwSampleLength = 0xFFFFFFFF
        let huge_bytes: u64 = 5_000_000_000;
        let s32 = PcmSpec::new(192_000, 2, SampleFormat::S32);
        let hrf64 = build_wav_header(&s32, huge_bytes, 0);
        assert_eq!(&hrf64[0..4], b"RF64");
        assert_eq!(
            u32::from_le_bytes(hrf64[4..8].try_into().unwrap()),
            0xFFFF_FFFF
        );
        assert_eq!(&hrf64[8..12], b"WAVE");
        assert_eq!(&hrf64[12..16], b"ds64");
        assert_eq!(u32::from_le_bytes(hrf64[16..20].try_into().unwrap()), 28);
        let ds64_data_size = u64::from_le_bytes(hrf64[28..36].try_into().unwrap());
        let ds64_sample_count = u64::from_le_bytes(hrf64[36..44].try_into().unwrap());
        assert_eq!(ds64_data_size, huge_bytes);
        assert_eq!(ds64_sample_count, huge_bytes / 8);
        assert_eq!(&hrf64[hrf64.len() - 20..hrf64.len() - 16], b"fact");
        assert_eq!(
            u32::from_le_bytes(hrf64[hrf64.len() - 12..hrf64.len() - 8].try_into().unwrap()),
            0xFFFF_FFFF
        );
        assert_eq!(&hrf64[hrf64.len() - 8..hrf64.len() - 4], b"data");
        assert_eq!(
            u32::from_le_bytes(hrf64[hrf64.len() - 4..].try_into().unwrap()),
            0xFFFF_FFFF
        );
    }

    #[tokio::test]
    async fn wav_odd_length_payload_writes_word_alignment_pad_before_list_info() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::default();
        cfg.audio.format = OutputFormat::Wav;
        let meta = TrackMetadata {
            track_id: "/track/wav-odd".to_string(),
            title: "Odd Mono".to_string(),
            artists: vec!["Mono Artist".to_string()],
            album: "Mono Album".to_string(),
            length_us: 1000,
            ..Default::default()
        };

        // Mono S24 with 3 frames = 9 bytes (odd length)
        let spec = PcmSpec::new(48_000, 1, SampleFormat::S24);
        let raw = vec![0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x00, 0x01];
        let out = dir.path().join("odd_mono_s24.wav");
        encode_and_tag_audio(&raw, &spec, &meta, &cfg, &out, None, None)
            .await
            .unwrap();

        let bytes = std::fs::read(&out).unwrap();
        let riff_size = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        assert_eq!(riff_size + 8, bytes.len());
        // Header for mono S24 WAVEFORMATEXTENSIBLE + fact is 80 bytes; data starts at 80..89, pad byte at 89, LIST at 90..94
        assert_eq!(&bytes[72..76], b"data");
        assert_eq!(u32::from_le_bytes(bytes[76..80].try_into().unwrap()), 9);
        assert_eq!(&bytes[80..89], raw.as_slice());
        assert_eq!(bytes[89], 0, "RIFF word-alignment pad byte must be 0");
        assert_eq!(&bytes[90..94], b"LIST");

        if binary_in_path("ffprobe") {
            let probe = std::process::Command::new("ffprobe")
                .args([
                    "-v",
                    "error",
                    "-select_streams",
                    "a:0",
                    "-show_entries",
                    "stream=codec_name,sample_rate,channels",
                    "-of",
                    "default=noprint_wrappers=1:nokey=1",
                ])
                .arg(&out)
                .output()
                .unwrap();
            assert!(probe.status.success(), "ffprobe failed on odd-length WAV");
            let stdout = String::from_utf8_lossy(&probe.stdout);
            assert_eq!(
                stdout.lines().collect::<Vec<_>>(),
                vec!["pcm_s24le", "48000", "1"]
            );
        }
    }

    #[tokio::test]
    async fn wav_end_to_end_s24_s32_f32_and_multichannel_parse_cleanly_in_ffprobe() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::default();
        cfg.audio.format = OutputFormat::Wav;
        let meta = TrackMetadata {
            track_id: "/track/wav-hires".to_string(),
            title: "HiRes WAV".to_string(),
            artists: vec!["Artist".to_string()],
            album: "Album".to_string(),
            length_us: 100_000,
            ..Default::default()
        };

        let cases = [
            (
                "s24.wav",
                PcmSpec::new(96_000, 2, SampleFormat::S24),
                "pcm_s24le",
            ),
            (
                "s32.wav",
                PcmSpec::new(48_000, 2, SampleFormat::S32),
                "pcm_s32le",
            ),
            (
                "f32.wav",
                PcmSpec::new(48_000, 2, SampleFormat::F32),
                "pcm_f32le",
            ),
            (
                "s24_51.wav",
                PcmSpec::new(48_000, 6, SampleFormat::S24),
                "pcm_s24le",
            ),
        ];

        for (name, spec, expected_codec) in cases {
            let out = dir.path().join(name);
            let raw = vec![0u8; 480 * spec.bytes_per_frame()];
            encode_and_tag_audio(&raw, &spec, &meta, &cfg, &out, None, None)
                .await
                .unwrap();

            if binary_in_path("ffprobe") {
                let probe = std::process::Command::new("ffprobe")
                    .args([
                        "-v",
                        "error",
                        "-select_streams",
                        "a:0",
                        "-show_entries",
                        "stream=codec_name,sample_rate,channels",
                        "-of",
                        "default=noprint_wrappers=1:nokey=1",
                    ])
                    .arg(&out)
                    .output()
                    .unwrap();
                assert!(probe.status.success(), "ffprobe failed on {name}");
                let stdout = String::from_utf8_lossy(&probe.stdout);
                let lines: Vec<&str> = stdout.lines().collect();
                assert_eq!(
                    lines,
                    vec![
                        expected_codec,
                        &spec.sample_rate.to_string(),
                        &spec.channels.to_string()
                    ],
                    "ffprobe mismatch for {name}"
                );
            }
        }
    }

    fn sample_multi_sources_3ch() -> Vec<ChannelSource> {
        vec![
            ChannelSource {
                target: "alsa_output.pci".to_string(),
                node_id: 42,
                serial: 100,
                display_name: "System Output".to_string(),
                media_class: "Audio/Sink".to_string(),
                channel_indices: vec![0, 1],
                channel_names: vec!["FL".to_string(), "FR".to_string()],
            },
            ChannelSource {
                target: "alsa_input.usb-mic".to_string(),
                node_id: 130,
                serial: 200,
                display_name: "USB Microphone".to_string(),
                media_class: "Audio/Source".to_string(),
                channel_indices: vec![2],
                channel_names: vec!["MONO".to_string()],
            },
        ]
    }

    fn sample_multi_sources_4ch() -> Vec<ChannelSource> {
        vec![
            ChannelSource {
                target: "alsa_output.pci".to_string(),
                node_id: 42,
                serial: 100,
                display_name: "System Output".to_string(),
                media_class: "Audio/Sink".to_string(),
                channel_indices: vec![0, 1],
                channel_names: vec!["FL".to_string(), "FR".to_string()],
            },
            ChannelSource {
                target: "alsa_input.usb-mic".to_string(),
                node_id: 130,
                serial: 200,
                display_name: "USB Stereo Mic".to_string(),
                media_class: "Audio/Source".to_string(),
                channel_indices: vec![2, 3],
                channel_names: vec!["FL".to_string(), "FR".to_string()],
            },
        ]
    }

    #[tokio::test]
    async fn multi_stream_3ch_and_4ch_flac_encode_with_channel_mapping_tags() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let meta = TrackMetadata::manual_fallback("Session Notes", 1_700_000_000);

        // 3-channel (stereo sink + mono mic) 24-bit FLAC
        let sources_3ch = sample_multi_sources_3ch();
        let spec_3ch = PcmSpec {
            sample_rate: 48_000,
            channels: 3,
            format: SampleFormat::S24,
            channel_positions: vec!["AUX0".into(), "AUX1".into(), "AUX2".into()],
        };
        let mut raw_3ch = Vec::with_capacity(480 * 3 * 3);
        for i in 0..480i32 {
            for ch in 0..3i32 {
                let sample = ((i * (ch + 1) * 1000) % 4_000_000) - 2_000_000;
                raw_3ch.extend_from_slice(&sample.to_le_bytes()[..3]);
            }
        }
        let out_3ch = dir.path().join("session_3ch.flac");
        let plan = encode_and_tag_audio_with_layout(
            &raw_3ch,
            &spec_3ch,
            &meta,
            &cfg,
            &out_3ch,
            None,
            None,
            &sources_3ch,
            MultiStreamLayout::SeparateChannels,
        )
        .await
        .unwrap();
        assert_eq!(
            plan,
            MultiStreamEncodingPlan::SeparateChannels(OutputFormat::Flac)
        );

        let list_3ch = std::process::Command::new("metaflac")
            .arg("--list")
            .arg(&out_3ch)
            .output()
            .unwrap();
        assert!(list_3ch.status.success());
        let text_3ch = String::from_utf8_lossy(&list_3ch.stdout);
        assert!(text_3ch.contains("channels: 3"), "text={text_3ch}");
        assert!(
            text_3ch.contains("STREAM_LAYOUT=0-1:System Output (FL,FR);2:USB Microphone (MONO)"),
            "missing STREAM_LAYOUT in:\n{text_3ch}"
        );
        assert!(text_3ch.contains("CHANNEL_0_SOURCE=System Output (FL)"));
        assert!(text_3ch.contains("CHANNEL_1_SOURCE=System Output (FR)"));
        assert!(text_3ch.contains("CHANNEL_2_SOURCE=USB Microphone (MONO)"));

        // 4-channel (stereo sink + stereo mic) 16-bit FLAC
        let sources_4ch = sample_multi_sources_4ch();
        let spec_4ch = PcmSpec {
            sample_rate: 48_000,
            channels: 4,
            format: SampleFormat::S16,
            channel_positions: vec!["AUX0".into(), "AUX1".into(), "AUX2".into(), "AUX3".into()],
        };
        let mut raw_4ch = Vec::with_capacity(480 * 4 * 2);
        for i in 0..480i16 {
            for ch in 0..4i16 {
                raw_4ch.extend_from_slice(&(i.wrapping_mul(ch + 1) * 10).to_le_bytes());
            }
        }
        let out_4ch = dir.path().join("session_4ch.flac");
        encode_and_tag_audio_with_layout(
            &raw_4ch,
            &spec_4ch,
            &meta,
            &cfg,
            &out_4ch,
            None,
            None,
            &sources_4ch,
            MultiStreamLayout::SeparateChannels,
        )
        .await
        .unwrap();

        let list_4ch = std::process::Command::new("metaflac")
            .arg("--list")
            .arg(&out_4ch)
            .output()
            .unwrap();
        assert!(list_4ch.status.success());
        let text_4ch = String::from_utf8_lossy(&list_4ch.stdout);
        assert!(text_4ch.contains("channels: 4"), "text={text_4ch}");
        assert!(
            text_4ch.contains("STREAM_LAYOUT=0-1:System Output (FL,FR);2-3:USB Stereo Mic (FL,FR)"),
            "missing STREAM_LAYOUT in:\n{text_4ch}"
        );
        assert!(text_4ch.contains("CHANNEL_3_SOURCE=USB Stereo Mic (FR)"));
    }

    #[tokio::test]
    async fn multi_stream_4ch_wav_writes_waveformat_extensible_with_zero_mask_and_info_tags() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::default();
        cfg.audio.format = OutputFormat::Wav;
        let meta = TrackMetadata::manual_fallback("Quad Session", 1_700_000_000);
        let sources = sample_multi_sources_4ch();
        let spec = PcmSpec {
            sample_rate: 48_000,
            channels: 4,
            format: SampleFormat::S24,
            channel_positions: vec!["AUX0".into(), "AUX1".into(), "AUX2".into(), "AUX3".into()],
        };
        let raw = vec![0x2Au8; 480 * spec.bytes_per_frame()];
        let out = dir.path().join("quad_aux.wav");

        encode_and_tag_audio_with_layout(
            &raw,
            &spec,
            &meta,
            &cfg,
            &out,
            None,
            None,
            &sources,
            MultiStreamLayout::SeparateChannels,
        )
        .await
        .unwrap();

        let bytes = std::fs::read(&out).unwrap();
        assert_eq!(&bytes[0..4], b"RIFF");
        assert_eq!(&bytes[8..12], b"WAVE");
        assert_eq!(u32::from_le_bytes(bytes[16..20].try_into().unwrap()), 40);
        assert_eq!(
            u16::from_le_bytes(bytes[20..22].try_into().unwrap()),
            0xFFFE,
            "4ch WAV must use WAVEFORMATEXTENSIBLE"
        );
        assert_eq!(u16::from_le_bytes(bytes[22..24].try_into().unwrap()), 4);
        assert_eq!(
            u32::from_le_bytes(bytes[40..44].try_into().unwrap()),
            0,
            "AUX multi-stream channels must set dwChannelMask = 0 (discrete)"
        );
        assert_eq!(&bytes[44..60], &KSDATAFORMAT_SUBTYPE_PCM);
        let expected_layout = b"STREAM_LAYOUT=0-1:System Output (FL,FR);2-3:USB Stereo Mic (FL,FR)";
        assert!(
            bytes
                .windows(expected_layout.len())
                .any(|w| w == expected_layout),
            "WAV LIST/INFO must embed STREAM_LAYOUT"
        );
    }

    #[tokio::test]
    async fn multi_track_mka_produces_named_lossless_flac_streams_in_ffprobe() {
        if !binary_in_path("ffmpeg") || !binary_in_path("ffprobe") {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let meta = TrackMetadata::manual_fallback("Podcast", 1_700_000_000);

        // 3ch input: stereo System Output + mono USB Microphone
        let sources = sample_multi_sources_3ch();
        let spec = PcmSpec {
            sample_rate: 48_000,
            channels: 3,
            format: SampleFormat::S24,
            channel_positions: vec!["AUX0".into(), "AUX1".into(), "AUX2".into()],
        };
        let raw = vec![0u8; 4800 * spec.bytes_per_frame()];
        let out = dir.path().join("podcast.mka");

        let plan = encode_and_tag_audio_with_layout(
            &raw,
            &spec,
            &meta,
            &cfg,
            &out,
            None,
            None,
            &sources,
            MultiStreamLayout::MultiTrack,
        )
        .await
        .unwrap();
        assert_eq!(plan, MultiStreamEncodingPlan::MultiTrackMka);
        assert!(out.exists());

        let probe = std::process::Command::new("ffprobe")
            .args([
                "-v",
                "error",
                "-select_streams",
                "a",
                "-show_entries",
                "stream=index,codec_name,channels,sample_rate:stream_tags=title",
                "-of",
                "compact=p=0",
            ])
            .arg(&out)
            .output()
            .unwrap();
        assert!(probe.status.success());
        let stdout = String::from_utf8_lossy(&probe.stdout);
        let lines: Vec<&str> = stdout.lines().collect();
        assert_eq!(
            lines.len(),
            2,
            "expected 2 audio streams in .mka:\n{stdout}"
        );
        assert!(
            lines[0].contains("codec_name=flac"),
            "stream 0: {}",
            lines[0]
        );
        assert!(lines[0].contains("channels=2"), "stream 0: {}", lines[0]);
        assert!(
            lines[0].contains("sample_rate=48000"),
            "stream 0: {}",
            lines[0]
        );
        assert!(
            lines[0].contains("tag:title=System Output"),
            "stream 0: {}",
            lines[0]
        );
        assert!(
            lines[1].contains("codec_name=flac"),
            "stream 1: {}",
            lines[1]
        );
        assert!(lines[1].contains("channels=1"), "stream 1: {}", lines[1]);
        assert!(
            lines[1].contains("tag:title=USB Microphone"),
            "stream 1: {}",
            lines[1]
        );
    }

    #[tokio::test]
    async fn over_8_channel_flac_automatically_falls_back_to_mka_or_wav() {
        let sources_9ch = vec![
            ChannelSource {
                target: "sink".to_string(),
                node_id: 1,
                serial: 10,
                display_name: "System Output".to_string(),
                media_class: "Audio/Sink".to_string(),
                channel_indices: vec![0, 1],
                channel_names: vec!["FL".into(), "FR".into()],
            },
            ChannelSource {
                target: "interface".to_string(),
                node_id: 2,
                serial: 20,
                display_name: "Audio Interface".to_string(),
                media_class: "Audio/Source".to_string(),
                channel_indices: vec![2, 3, 4, 5, 6, 7, 8],
                channel_names: (0..7).map(|i| format!("AUX{i}")).collect(),
            },
        ];

        // With ffmpeg available -> falls back to MultiTrackMka
        let (plan_with_ffmpeg, notice_mka) = resolve_multi_stream_plan(
            OutputFormat::Flac,
            MultiStreamLayout::SeparateChannels,
            9,
            &sources_9ch,
            true,
        );
        assert_eq!(plan_with_ffmpeg, MultiStreamEncodingPlan::MultiTrackMka);
        assert_eq!(plan_with_ffmpeg.extension(), "mka");
        assert!(notice_mka.unwrap().contains("8 channels"));

        // Without ffmpeg available -> falls back to WAV (WAVEFORMATEXTENSIBLE)
        let (plan_no_ffmpeg, notice_wav) = resolve_multi_stream_plan(
            OutputFormat::Flac,
            MultiStreamLayout::SeparateChannels,
            9,
            &sources_9ch,
            false,
        );
        assert_eq!(
            plan_no_ffmpeg,
            MultiStreamEncodingPlan::SeparateChannels(OutputFormat::Wav)
        );
        assert_eq!(plan_no_ffmpeg.extension(), "wav");
        assert!(notice_wav.unwrap().contains("WAV"));

        // End-to-end 9ch encoding when ffmpeg is installed
        if binary_in_path("ffmpeg") && binary_in_path("ffprobe") {
            let dir = tempfile::tempdir().unwrap();
            let cfg = Config::default(); // format = Flac
            let meta = TrackMetadata::manual_fallback("9ch Session", 1_700_000_000);
            let spec_9ch = PcmSpec {
                sample_rate: 48_000,
                channels: 9,
                format: SampleFormat::S16,
                channel_positions: (0..9).map(|i| format!("AUX{i}")).collect(),
            };
            let raw_9ch = vec![0u8; 4800 * spec_9ch.bytes_per_frame()];
            let out = dir.path().join("fallback_9ch.mka");
            let actual_plan = encode_and_tag_audio_with_layout(
                &raw_9ch,
                &spec_9ch,
                &meta,
                &cfg,
                &out,
                None,
                None,
                &sources_9ch,
                MultiStreamLayout::SeparateChannels,
            )
            .await
            .unwrap();
            assert_eq!(actual_plan, MultiStreamEncodingPlan::MultiTrackMka);

            let probe = std::process::Command::new("ffprobe")
                .args([
                    "-v",
                    "error",
                    "-select_streams",
                    "a",
                    "-show_entries",
                    "stream=codec_name,channels:stream_tags=title",
                    "-of",
                    "compact=p=0",
                ])
                .arg(&out)
                .output()
                .unwrap();
            assert!(probe.status.success());
            let stdout = String::from_utf8_lossy(&probe.stdout);
            let lines: Vec<&str> = stdout.lines().collect();
            assert_eq!(
                lines.len(),
                2,
                "expected 2 tracks in 9ch fallback .mka:\n{stdout}"
            );
            assert!(lines[0].contains("channels=2"));
            assert!(lines[1].contains("channels=7"));
        }
    }

    #[tokio::test]
    async fn mix_down_layout_encodes_valid_stereo_flac_without_clipping() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let meta = TrackMetadata::manual_fallback("Mixdown Session", 1_700_000_000);
        let sources = sample_multi_sources_3ch();
        let spec = PcmSpec {
            sample_rate: 48_000,
            channels: 3,
            format: SampleFormat::S16,
            channel_positions: vec!["AUX0".into(), "AUX1".into(), "AUX2".into()],
        };
        let mut raw = Vec::with_capacity(4800 * 6);
        for _ in 0..4800 {
            raw.extend_from_slice(&30_000i16.to_le_bytes()); // sink FL
            raw.extend_from_slice(&(-10_000i16).to_le_bytes()); // sink FR
            raw.extend_from_slice(&30_000i16.to_le_bytes()); // mic MONO
        }
        let out = dir.path().join("mixdown.flac");
        let plan = encode_and_tag_audio_with_layout(
            &raw,
            &spec,
            &meta,
            &cfg,
            &out,
            None,
            None,
            &sources,
            MultiStreamLayout::MixDown,
        )
        .await
        .unwrap();
        assert_eq!(plan, MultiStreamEncodingPlan::MixDown(OutputFormat::Flac));
        assert_eq!(
            read_flac_stream_params(&out).map(|(_, ch, bps)| (ch, bps)),
            Some((2, 16))
        );
    }

    #[tokio::test]
    async fn multi_track_mka_5ch_separates_distinct_signals_and_handles_asymmetric_channel_counts()
    {
        if !binary_in_path("ffmpeg") || !binary_in_path("ffprobe") {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let meta = TrackMetadata::manual_fallback("5ch MultiTrack", 1_700_000_000);

        // 5ch: 2ch System Output + 1ch USB Mic + 2ch Discord
        let sources_5ch = vec![
            ChannelSource {
                target: "sink".to_string(),
                node_id: 1,
                serial: 10,
                display_name: "System Output".to_string(),
                media_class: "Audio/Sink".to_string(),
                channel_indices: vec![0, 1],
                channel_names: vec!["FL".into(), "FR".into()],
            },
            ChannelSource {
                target: "mic".to_string(),
                node_id: 2,
                serial: 20,
                display_name: "USB Mic".to_string(),
                media_class: "Audio/Source".to_string(),
                channel_indices: vec![2],
                channel_names: vec!["MONO".into()],
            },
            ChannelSource {
                target: "discord".to_string(),
                node_id: 3,
                serial: 30,
                display_name: "Discord".to_string(),
                media_class: "Stream/Output/Audio".to_string(),
                channel_indices: vec![3, 4],
                channel_names: vec!["FL".into(), "FR".into()],
            },
        ];

        let spec_5ch = PcmSpec {
            sample_rate: 48_000,
            channels: 5,
            format: SampleFormat::S16,
            channel_positions: (0..5).map(|i| format!("AUX{i}")).collect(),
        };
        let frames = 4800usize;
        let ch_vals: [i16; 5] = [1000, -2000, 3000, -4000, 5000];
        let mut raw_5ch = Vec::with_capacity(frames * 5 * 2);
        for _ in 0..frames {
            for &val in &ch_vals {
                raw_5ch.extend_from_slice(&val.to_le_bytes());
            }
        }

        let out_5ch = dir.path().join("session_5ch.mka");
        let plan = encode_and_tag_audio_with_layout(
            &raw_5ch,
            &spec_5ch,
            &meta,
            &cfg,
            &out_5ch,
            None,
            None,
            &sources_5ch,
            MultiStreamLayout::MultiTrack,
        )
        .await
        .unwrap();
        assert_eq!(plan, MultiStreamEncodingPlan::MultiTrackMka);

        let probe = std::process::Command::new("ffprobe")
            .args([
                "-v",
                "error",
                "-select_streams",
                "a",
                "-show_entries",
                "stream=index,codec_name,channels,sample_rate:stream_tags=title",
                "-of",
                "compact=p=0",
            ])
            .arg(&out_5ch)
            .output()
            .unwrap();
        assert!(probe.status.success());
        let stdout = String::from_utf8_lossy(&probe.stdout);
        let lines: Vec<&str> = stdout.lines().collect();
        assert_eq!(lines.len(), 3, "expected 3 streams in 5ch .mka:\n{stdout}");
        assert!(
            lines[0].contains("codec_name=flac")
                && lines[0].contains("channels=2")
                && lines[0].contains("tag:title=System Output")
        );
        assert!(
            lines[1].contains("codec_name=flac")
                && lines[1].contains("channels=1")
                && lines[1].contains("tag:title=USB Mic")
        );
        assert!(
            lines[2].contains("codec_name=flac")
                && lines[2].contains("channels=2")
                && lines[2].contains("tag:title=Discord")
        );

        // Decode each track back to raw s16le and verify bit-exact per-channel separation
        let expected_tracks: [(usize, Vec<i16>); 3] = [
            (0, vec![1000, -2000]),
            (1, vec![3000]),
            (2, vec![-4000, 5000]),
        ];
        for (track_idx, expected_frame) in expected_tracks {
            let dec = std::process::Command::new("ffmpeg")
                .args([
                    "-v",
                    "error",
                    "-i",
                    &out_5ch.to_string_lossy(),
                    "-map",
                    &format!("0:a:{track_idx}"),
                    "-f",
                    "s16le",
                    "pipe:1",
                ])
                .output()
                .unwrap();
            assert!(
                dec.status.success(),
                "ffmpeg decode failed for track {track_idx}: {}",
                String::from_utf8_lossy(&dec.stderr)
            );
            let samples: Vec<i16> = dec
                .stdout
                .as_chunks::<2>()
                .0
                .iter()
                .map(|&b| i16::from_le_bytes(b))
                .collect();
            assert_eq!(samples.len(), frames * expected_frame.len());
            for frame in samples.chunks_exact(expected_frame.len()) {
                assert_eq!(
                    frame,
                    expected_frame.as_slice(),
                    "track {track_idx} crosstalk"
                );
            }
        }

        // Also verify 7ch, 10ch, and 14ch asymmetric totals encode cleanly
        for (total_ch, split) in [(7u16, vec![2u16, 3, 2]), (10, vec![2, 8]), (14, vec![6, 8])] {
            let mut next = 0u16;
            let sources: Vec<ChannelSource> = split
                .iter()
                .enumerate()
                .map(|(i, &cnt)| {
                    let indices: Vec<u16> = (next..next + cnt).collect();
                    next += cnt;
                    ChannelSource {
                        target: format!("src_{i}"),
                        node_id: i as u32 + 1,
                        serial: (i as u32 + 1) * 10,
                        display_name: format!("Source {i}"),
                        media_class: "Audio/Source".to_string(),
                        channel_names: indices.iter().map(|c| format!("AUX{c}")).collect(),
                        channel_indices: indices,
                    }
                })
                .collect();
            let spec = PcmSpec {
                sample_rate: 48_000,
                channels: total_ch,
                format: SampleFormat::S16,
                channel_positions: (0..total_ch).map(|i| format!("AUX{i}")).collect(),
            };
            let raw = vec![0u8; 480 * spec.bytes_per_frame()];
            let out = dir.path().join(format!("asym_{total_ch}ch.mka"));
            encode_and_tag_audio_with_layout(
                &raw,
                &spec,
                &meta,
                &cfg,
                &out,
                None,
                None,
                &sources,
                MultiStreamLayout::MultiTrack,
            )
            .await
            .unwrap_or_else(|e| panic!("multi-track {total_ch}ch failed: {e:#}"));
            assert!(out.exists());
        }
    }

    #[tokio::test]
    async fn bare_relative_output_path_resolves_parent_to_dot_without_error() {
        assert_eq!(
            resolve_output_parent(Path::new("session.flac")),
            Path::new(".")
        );
        assert_eq!(
            resolve_output_parent(Path::new("./session.flac")),
            Path::new(".")
        );
        assert_eq!(
            resolve_output_parent(Path::new("sub/session.flac")),
            Path::new("sub")
        );
        assert_eq!(
            resolve_output_parent(Path::new("/tmp/session.flac")),
            Path::new("/tmp")
        );
        // Ensuring create_dir_all on the resolved parent for a bare filename succeeds
        tokio::fs::create_dir_all(resolve_output_parent(Path::new("session.flac")))
            .await
            .expect("create_dir_all on resolved bare parent must succeed");
    }

    #[test]
    fn ogg_separate_channels_caps_at_stereo_and_falls_back_cleanly() {
        let sources_3ch = sample_multi_sources_3ch();
        let (stereo_plan, stereo_notice) = resolve_multi_stream_plan(
            OutputFormat::Ogg,
            MultiStreamLayout::SeparateChannels,
            2,
            &sources_3ch[..1],
            true,
        );
        assert_eq!(
            stereo_plan,
            MultiStreamEncodingPlan::SeparateChannels(OutputFormat::Ogg)
        );
        assert!(stereo_notice.is_none());

        let (mka_plan, mka_notice) = resolve_multi_stream_plan(
            OutputFormat::Ogg,
            MultiStreamLayout::SeparateChannels,
            3,
            &sources_3ch,
            true,
        );
        assert_eq!(mka_plan, MultiStreamEncodingPlan::MultiTrackMka);
        assert!(mka_notice.unwrap().contains("2 channels"));

        let (wav_plan, wav_notice) = resolve_multi_stream_plan(
            OutputFormat::Ogg,
            MultiStreamLayout::SeparateChannels,
            3,
            &sources_3ch,
            false,
        );
        assert_eq!(
            wav_plan,
            MultiStreamEncodingPlan::SeparateChannels(OutputFormat::Wav)
        );
        assert!(wav_notice.unwrap().contains("WAV"));
    }

    #[tokio::test]
    async fn multi_track_mka_handles_over_8ch_pcm_fallback_and_32bit_flac() {
        let cfg = Config::default();
        let meta = TrackMetadata::manual_fallback("High-Channel & 32-bit", 1_700_000_000);

        // 12ch (2ch stereo + 10ch interface): track 0 uses FLAC, track 1 uses pan=10C + pcm_s24le
        let sources_12ch = vec![
            ChannelSource {
                target: "sink".to_string(),
                node_id: 1,
                serial: 10,
                display_name: "System Output".to_string(),
                media_class: "Audio/Sink".to_string(),
                channel_indices: vec![0, 1],
                channel_names: vec!["FL".into(), "FR".into()],
            },
            ChannelSource {
                target: "interface".to_string(),
                node_id: 2,
                serial: 20,
                display_name: "10ch Interface".to_string(),
                media_class: "Audio/Source".to_string(),
                channel_indices: (2..12).collect(),
                channel_names: (0..10).map(|i| format!("AUX{i}")).collect(),
            },
        ];
        let spec_12ch = PcmSpec {
            sample_rate: 48_000,
            channels: 12,
            format: SampleFormat::S24,
            channel_positions: (0..12).map(|i| format!("AUX{i}")).collect(),
        };
        let args_12ch = build_multitrack_mka_args(
            &spec_12ch,
            &meta,
            None,
            &cfg,
            Path::new("/tmp/test_12ch.mka"),
            &sources_12ch,
        )
        .unwrap();
        assert!(args_12ch.iter().any(|a| a.contains("pan=10C|c0=c2")));
        assert!(args_12ch.windows(2).any(|w| w == ["-c:a:0", "flac"]));
        assert!(args_12ch.windows(2).any(|w| w == ["-c:a:1", "pcm_s24le"]));

        // 3ch S32: passes -strict experimental for 32-bit FLAC tracks
        let sources_3ch = sample_multi_sources_3ch();
        let spec_s32 = PcmSpec {
            sample_rate: 48_000,
            channels: 3,
            format: SampleFormat::S32,
            channel_positions: vec!["AUX0".into(), "AUX1".into(), "AUX2".into()],
        };
        let args_s32 = build_multitrack_mka_args(
            &spec_s32,
            &meta,
            None,
            &cfg,
            Path::new("/tmp/test_s32.mka"),
            &sources_3ch,
        )
        .unwrap();
        assert!(
            args_s32
                .windows(2)
                .any(|w| w == ["-strict", "experimental"])
        );

        if binary_in_path("ffmpeg") && binary_in_path("ffprobe") {
            let dir = tempfile::tempdir().unwrap();

            let raw_12ch = vec![0u8; 480 * spec_12ch.bytes_per_frame()];
            let out_12ch = dir.path().join("session_12ch.mka");
            encode_and_tag_audio_with_layout(
                &raw_12ch,
                &spec_12ch,
                &meta,
                &cfg,
                &out_12ch,
                None,
                None,
                &sources_12ch,
                MultiStreamLayout::MultiTrack,
            )
            .await
            .unwrap();
            let probe = std::process::Command::new("ffprobe")
                .args([
                    "-v",
                    "error",
                    "-select_streams",
                    "a",
                    "-show_entries",
                    "stream=codec_name,channels",
                    "-of",
                    "compact=p=0",
                ])
                .arg(&out_12ch)
                .output()
                .unwrap();
            assert!(probe.status.success());
            let stdout = String::from_utf8_lossy(&probe.stdout);
            let lines: Vec<&str> = stdout.lines().collect();
            assert_eq!(lines.len(), 2, "stdout={stdout}");
            assert!(lines[0].contains("codec_name=flac") && lines[0].contains("channels=2"));
            assert!(lines[1].contains("codec_name=pcm_s24le") && lines[1].contains("channels=10"));

            let raw_s32 = vec![0u8; 480 * spec_s32.bytes_per_frame()];
            let out_s32 = dir.path().join("session_s32.mka");
            encode_and_tag_audio_with_layout(
                &raw_s32,
                &spec_s32,
                &meta,
                &cfg,
                &out_s32,
                None,
                None,
                &sources_3ch,
                MultiStreamLayout::MultiTrack,
            )
            .await
            .unwrap();
            assert!(out_s32.exists());
        }
    }

    #[tokio::test]
    async fn ogg_and_opus_clamp_mono_bitrate_and_ogg_out_of_range_sample_rates() {
        let mut cfg = Config::default();
        cfg.audio.bitrate_kbps = 320;
        let meta = TrackMetadata::manual_fallback("Codec Edge Cases", 1_700_000_000);

        // Verify build_ffmpeg_args flags directly
        let spec_ogg_96k = PcmSpec::new(96_000, 2, SampleFormat::S16);
        let ogg_96k_args = build_ffmpeg_args(
            &spec_ogg_96k,
            &meta,
            None,
            &cfg,
            OutputFormat::Ogg,
            Path::new("/tmp/out.ogg"),
            None,
            None,
            &[],
        );
        // Output -ar 48000 appears after -i pipe:0
        let i_idx = ogg_96k_args.iter().position(|a| a == "-i").unwrap();
        assert!(
            ogg_96k_args[i_idx..]
                .windows(2)
                .any(|w| w == ["-ar", "48000"])
        );
        assert!(ogg_96k_args.windows(2).any(|w| w == ["-b:a", "320k"]));

        let spec_ogg_low = PcmSpec::new(22_050, 2, SampleFormat::S16);
        let ogg_low_args = build_ffmpeg_args(
            &spec_ogg_low,
            &meta,
            None,
            &cfg,
            OutputFormat::Ogg,
            Path::new("/tmp/out_low.ogg"),
            None,
            None,
            &[],
        );
        let i_idx = ogg_low_args.iter().position(|a| a == "-i").unwrap();
        assert!(
            ogg_low_args[i_idx..]
                .windows(2)
                .any(|w| w == ["-ar", "44100"])
        );

        let spec_mono = PcmSpec::new(48_000, 1, SampleFormat::S16);
        let ogg_mono_args = build_ffmpeg_args(
            &spec_mono,
            &meta,
            None,
            &cfg,
            OutputFormat::Ogg,
            Path::new("/tmp/out_mono.ogg"),
            None,
            None,
            &[],
        );
        assert!(ogg_mono_args.windows(2).any(|w| w == ["-b:a", "240k"]));

        let opus_mono_args = build_ffmpeg_args(
            &spec_mono,
            &meta,
            None,
            &cfg,
            OutputFormat::Opus,
            Path::new("/tmp/out_mono.opus"),
            None,
            None,
            &[],
        );
        assert!(opus_mono_args.windows(2).any(|w| w == ["-b:a", "256k"]));

        // End-to-end ffmpeg encoding verification
        if binary_in_path("ffmpeg") {
            let dir = tempfile::tempdir().unwrap();

            // 1. Ogg 96 kHz stereo with default 320k bitrate
            cfg.audio.format = OutputFormat::Ogg;
            let raw_96k = vec![0u8; 9_600 * spec_ogg_96k.bytes_per_frame()];
            let out_ogg_96k = dir.path().join("hires_96k.ogg");
            encode_and_tag_audio_with_plan(
                PcmSource::Bytes(&raw_96k),
                &spec_ogg_96k,
                &meta,
                &cfg,
                &out_ogg_96k,
                None,
                None,
                &[],
                MultiStreamEncodingPlan::SeparateChannels(OutputFormat::Ogg),
            )
            .await
            .expect("Ogg 96 kHz stereo should encode cleanly via output -ar 48000");
            assert!(std::fs::metadata(&out_ogg_96k).unwrap().len() > 0);

            // 2. Ogg 48 kHz mono with default 320k bitrate (clamped <= 240k)
            let raw_mono = vec![0u8; 4_800 * spec_mono.bytes_per_frame()];
            let out_ogg_mono = dir.path().join("mono_48k.ogg");
            encode_and_tag_audio_with_plan(
                PcmSource::Bytes(&raw_mono),
                &spec_mono,
                &meta,
                &cfg,
                &out_ogg_mono,
                None,
                None,
                &[],
                MultiStreamEncodingPlan::SeparateChannels(OutputFormat::Ogg),
            )
            .await
            .expect("Ogg 48 kHz mono with 320k default should encode cleanly via 240k clamp");
            assert!(std::fs::metadata(&out_ogg_mono).unwrap().len() > 0);

            // 3. Ogg 22.05 kHz stereo with default 320k bitrate (resampled to 44.1 kHz)
            let raw_low = vec![0u8; 2_205 * spec_ogg_low.bytes_per_frame()];
            let out_ogg_low = dir.path().join("low_22k.ogg");
            encode_and_tag_audio_with_plan(
                PcmSource::Bytes(&raw_low),
                &spec_ogg_low,
                &meta,
                &cfg,
                &out_ogg_low,
                None,
                None,
                &[],
                MultiStreamEncodingPlan::SeparateChannels(OutputFormat::Ogg),
            )
            .await
            .expect("Ogg 22.05 kHz stereo should encode cleanly via output -ar 44100");
            assert!(std::fs::metadata(&out_ogg_low).unwrap().len() > 0);

            // 4. Opus 48 kHz mono with default 320k bitrate (clamped <= 256k)
            cfg.audio.format = OutputFormat::Opus;
            let out_opus_mono = dir.path().join("mono_48k.opus");
            encode_and_tag_audio_with_plan(
                PcmSource::Bytes(&raw_mono),
                &spec_mono,
                &meta,
                &cfg,
                &out_opus_mono,
                None,
                None,
                &[],
                MultiStreamEncodingPlan::SeparateChannels(OutputFormat::Opus),
            )
            .await
            .expect("Opus 48 kHz mono with 320k default should encode cleanly via 256k clamp");
            assert!(std::fs::metadata(&out_opus_mono).unwrap().len() > 0);
        }
    }

    #[test]
    fn file_url_accepts_localhost_authority() {
        assert_eq!(
            decode_file_url("file://localhost/tmp/a%20b.png"),
            Some(PathBuf::from("/tmp/a b.png"))
        );
        assert_eq!(
            decode_file_url("file:///tmp/c.png"),
            Some(PathBuf::from("/tmp/c.png"))
        );
    }

    #[tokio::test]
    async fn local_cover_art_rejects_non_regular_files() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Mutex::new(CoverArtCache::default());
        let url = format!("file://{}", dir.path().display());
        assert!(fetch_cover_art(&url, &cache).await.is_err());
    }

    #[tokio::test]
    async fn sweep_removes_only_stale_tmp_files_without_following_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let old = SystemTime::now() - Duration::from_secs(7200);
        let make = |path: &Path, stale: bool| {
            let f = std::fs::File::create(path).unwrap();
            if stale {
                f.set_modified(old).unwrap();
            }
        };
        let sub = dir.path().join("Artist/Album");
        std::fs::create_dir_all(&sub).unwrap();
        let stale_tmp = sub.join(".tmp-123-456.flac");
        let stale_cover = dir.path().join(".tmp-cover-123-456.png");
        let fresh_tmp = sub.join(".tmp-789.flac");
        let old_song = sub.join("01 - Song.flac");
        let outside_tmp = outside.path().join(".tmp-999.flac");
        make(&stale_tmp, true);
        make(&stale_cover, true);
        make(&fresh_tmp, false);
        make(&old_song, true);
        make(&outside_tmp, true);
        std::os::unix::fs::symlink(outside.path(), dir.path().join("link")).unwrap();

        sweep_stale_temp_files(dir.path(), Duration::from_secs(3600)).await;

        assert!(!stale_tmp.exists());
        assert!(!stale_cover.exists());
        assert!(fresh_tmp.exists());
        assert!(old_song.exists());
        assert!(outside_tmp.exists());
    }
}

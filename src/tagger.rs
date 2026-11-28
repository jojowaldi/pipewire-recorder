use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use tokio::io::{AsyncWrite, AsyncWriteExt, BufWriter};
use tokio::process::Command;
use tokio::sync::Mutex;
use tracing::warn;

use crate::config::{Config, OutputFormat};
use crate::enrichment::EnrichedMetadata;
use crate::mpris::TrackMetadata;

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

pub fn check_tool_in_path(name: &str) -> Result<()> {
    if !binary_in_path(name) {
        anyhow::bail!("required tool '{name}' is not installed or not on PATH");
    }
    Ok(())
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
                    format.as_str()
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
    spotify_track_id: Option<String>,
}

impl ResolvedTags {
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
        let spotify_track_id = track_id
            .as_ref()
            .filter(|id| id.contains("spotify"))
            .cloned();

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
            spotify_track_id,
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

pub async fn encode_and_tag_audio(
    pcm_samples: &[i16],
    meta: &TrackMetadata,
    config: &Config,
    output_path: &Path,
    cover_bytes: Option<&[u8]>,
    enriched: Option<&EnrichedMetadata>,
) -> Result<()> {
    check_format_requirements(config.audio.format)?;

    let parent = output_path
        .parent()
        .context("output path has no parent directory")?;
    tokio::fs::create_dir_all(parent)
        .await
        .with_context(|| format!("failed to create directory {}", parent.display()))?;

    let unique = format!(
        "{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    );
    let ext = config.audio.format.extension();
    let tmp_output = parent.join(format!(".tmp-{unique}.{ext}"));

    let res = match config.audio.format {
        OutputFormat::Flac => {
            write_temp_flac_and_tags(
                pcm_samples,
                meta,
                config,
                &tmp_output,
                &unique,
                cover_bytes,
                enriched,
            )
            .await
        }
        OutputFormat::Wav => {
            write_temp_wav_and_tags(pcm_samples, meta, config, &tmp_output, enriched).await
        }
        OutputFormat::Mp3 | OutputFormat::Opus | OutputFormat::Ogg | OutputFormat::M4a => {
            write_temp_ffmpeg_and_tags(
                pcm_samples,
                meta,
                config,
                &tmp_output,
                parent,
                &unique,
                cover_bytes,
                enriched,
            )
            .await
        }
    };

    if let Err(err) = res {
        let _ = tokio::fs::remove_file(&tmp_output).await;
        return Err(err);
    }

    tokio::fs::rename(&tmp_output, output_path)
        .await
        .with_context(|| {
            format!(
                "failed to move {} to {}",
                tmp_output.display(),
                output_path.display()
            )
        })?;

    Ok(())
}

async fn write_pcm_le_chunks<W: AsyncWrite + Unpin>(
    writer: &mut W,
    pcm_samples: &[i16],
) -> std::io::Result<()> {
    const CHUNK_SAMPLES: usize = 16 * 1024; // 32 KiB
    let mut buf = Vec::with_capacity(CHUNK_SAMPLES * 2);
    for chunk in pcm_samples.chunks(CHUNK_SAMPLES) {
        buf.clear();
        for &sample in chunk {
            buf.extend_from_slice(&sample.to_le_bytes());
        }
        writer.write_all(&buf).await?;
    }
    Ok(())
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
    pcm_samples: &[i16],
    meta: &TrackMetadata,
    config: &Config,
    tmp_wav: &Path,
    enriched: Option<&EnrichedMetadata>,
) -> Result<()> {
    let channels = config.stream.channels.max(1);
    let sample_rate = config.stream.sample_rate.max(1);
    let bits_per_sample: u16 = 16;
    let byte_rate = sample_rate * (channels as u32) * (bits_per_sample as u32 / 8);
    let block_align = channels * (bits_per_sample / 8);
    let data_bytes_len =
        u32::try_from(pcm_samples.len() * 2).context("WAV PCM payload exceeds 4 GiB RIFF limit")?;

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

    let list_chunk_len = if info_items.is_empty() {
        0u32
    } else {
        8 + 4 + (info_items.len() as u32)
    };
    let riff_size = 4u32
        .checked_add(24)
        .and_then(|n| n.checked_add(8))
        .and_then(|n| n.checked_add(data_bytes_len))
        .and_then(|n| n.checked_add(list_chunk_len))
        .context("WAV file exceeds 4 GiB RIFF limit")?;

    let mut header = Vec::with_capacity(44);
    header.extend_from_slice(b"RIFF");
    header.extend_from_slice(&riff_size.to_le_bytes());
    header.extend_from_slice(b"WAVE");

    // fmt chunk
    header.extend_from_slice(b"fmt ");
    header.extend_from_slice(&16u32.to_le_bytes());
    header.extend_from_slice(&1u16.to_le_bytes()); // PCM
    header.extend_from_slice(&channels.to_le_bytes());
    header.extend_from_slice(&sample_rate.to_le_bytes());
    header.extend_from_slice(&byte_rate.to_le_bytes());
    header.extend_from_slice(&block_align.to_le_bytes());
    header.extend_from_slice(&bits_per_sample.to_le_bytes());

    // data chunk header
    header.extend_from_slice(b"data");
    header.extend_from_slice(&data_bytes_len.to_le_bytes());

    let file = tokio::fs::File::create(tmp_wav)
        .await
        .with_context(|| format!("failed creating WAV file {}", tmp_wav.display()))?;
    let mut writer = BufWriter::new(file);
    writer
        .write_all(&header)
        .await
        .with_context(|| format!("failed writing WAV header {}", tmp_wav.display()))?;
    write_pcm_le_chunks(&mut writer, pcm_samples)
        .await
        .with_context(|| format!("failed writing WAV PCM samples {}", tmp_wav.display()))?;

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
    fn push_opt(tags: &mut Vec<(&'static str, String)>, key: &'static str, val: Option<String>) {
        if let Some(v) = val {
            tags.push((key, v));
        }
    }
    fn push_joined(tags: &mut Vec<(&'static str, String)>, key: &'static str, vals: &[String]) {
        if !vals.is_empty() {
            tags.push((key, vals.join("; ")));
        }
    }

    let t = ResolvedTags::from_metadata(meta, enriched);
    let mut tags = Vec::new();
    push_opt(&mut tags, "title", t.title);
    push_joined(&mut tags, "artist", &t.artists);
    push_opt(&mut tags, "album", t.album);
    push_joined(&mut tags, "album_artist", &t.album_artists);
    push_opt(&mut tags, "track", t.track_number.map(|n| n.to_string()));
    push_opt(&mut tags, "disc", t.disc_number.map(|n| n.to_string()));
    push_opt(&mut tags, "date", t.date);
    push_joined(&mut tags, "genre", &t.genres);
    push_joined(&mut tags, "composer", &t.composers);
    push_joined(&mut tags, "lyricist", &t.lyricists);
    push_opt(&mut tags, "bpm", t.bpm.map(|n| n.to_string()));
    push_joined(&mut tags, "comment", &t.comments);
    push_opt(&mut tags, "SOURCE_URL", t.source_url);
    push_opt(&mut tags, "ORIGINALDATE", t.original_date);
    push_opt(
        &mut tags,
        "TRACKTOTAL",
        t.track_total.map(|n| n.to_string()),
    );
    push_opt(&mut tags, "DISCTOTAL", t.disc_total.map(|n| n.to_string()));
    push_opt(&mut tags, "ISRC", t.isrc);
    push_opt(&mut tags, "LABEL", t.label);
    push_opt(&mut tags, "MUSICBRAINZ_TRACKID", t.musicbrainz_track_id);
    push_opt(&mut tags, "MUSICBRAINZ_ALBUMID", t.musicbrainz_album_id);
    push_opt(&mut tags, "MUSICBRAINZ_ARTISTID", t.musicbrainz_artist_id);
    push_opt(&mut tags, "lyrics", t.lyrics);
    push_opt(&mut tags, "UNSYNCEDLYRICS", t.unsynced_lyrics);
    push_opt(&mut tags, "TRACK_ID", t.track_id);
    push_opt(&mut tags, "SPOTIFY_TRACK_ID", t.spotify_track_id);
    tags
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
) -> String {
    let mut out = String::from(";FFMETADATA1\n");
    for (key, val) in collect_ffmpeg_tags(meta, enriched) {
        out.push_str(key);
        out.push('=');
        out.push_str(&escape_ffmetadata_value(&val));
        out.push('\n');
    }
    if let Some((bytes, ext)) = cover_bytes_and_ext {
        let pic_b64 = build_vorbis_picture_block_b64(bytes, ext);
        out.push_str("METADATA_BLOCK_PICTURE=");
        out.push_str(&escape_ffmetadata_value(&pic_b64));
        out.push('\n');
    }
    out
}

fn build_ffmpeg_args(
    meta: &TrackMetadata,
    enriched: Option<&EnrichedMetadata>,
    config: &Config,
    tmp_output: &Path,
    cover_path: Option<&Path>,
    meta_path: Option<&Path>,
) -> Vec<String> {
    let format = config.audio.format;
    let rate = config.stream.sample_rate.to_string();
    let channels = config.stream.channels.to_string();
    let bitrate = format!("{}k", format.clamp_bitrate(config.audio.bitrate_kbps));

    let mut args = vec![
        "-y".to_string(),
        "-v".to_string(),
        "error".to_string(),
        "-f".to_string(),
        "s16le".to_string(),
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

    match format {
        OutputFormat::Mp3 => {
            args.extend([
                "-c:a".to_string(),
                "libmp3lame".to_string(),
                "-b:a".to_string(),
                bitrate,
                "-id3v2_version".to_string(),
                "3".to_string(),
            ]);
        }
        OutputFormat::Opus => {
            args.extend([
                "-c:a".to_string(),
                "libopus".to_string(),
                "-b:a".to_string(),
                bitrate,
            ]);
        }
        OutputFormat::Ogg => {
            args.extend([
                "-c:a".to_string(),
                "libvorbis".to_string(),
                "-b:a".to_string(),
                bitrate,
            ]);
        }
        OutputFormat::M4a => {
            args.extend([
                "-c:a".to_string(),
                "aac".to_string(),
                "-b:a".to_string(),
                bitrate,
                "-movflags".to_string(),
                "+faststart".to_string(),
            ]);
        }
        OutputFormat::Flac | OutputFormat::Wav => {}
    }

    // Opus/Ogg receive all tags (including large METADATA_BLOCK_PICTURE) via ffmetadata file to avoid Linux argv limits.
    if !matches!(format, OutputFormat::Opus | OutputFormat::Ogg) {
        for (key, val) in collect_ffmpeg_tags(meta, enriched) {
            args.push("-metadata".to_string());
            args.push(format!("{key}={val}"));
        }
    }

    args.push(tmp_output.to_string_lossy().to_string());
    args
}

#[allow(clippy::too_many_arguments)]
async fn write_temp_ffmpeg_and_tags(
    pcm_samples: &[i16],
    meta: &TrackMetadata,
    config: &Config,
    tmp_output: &Path,
    parent: &Path,
    unique: &str,
    cover_bytes: Option<&[u8]>,
    enriched: Option<&EnrichedMetadata>,
) -> Result<()> {
    let mut cover_tmp_path: Option<PathBuf> = None;
    let mut meta_tmp_path: Option<PathBuf> = None;
    let cover_bytes_and_ext = cover_bytes.and_then(|b| match detect_image_extension(b) {
        Some(ext @ ("jpg" | "png")) => Some((b, ext)),
        _ => None,
    });

    if matches!(config.audio.format, OutputFormat::Mp3 | OutputFormat::M4a)
        && let Some((bytes, ext)) = cover_bytes_and_ext
    {
        let cover_path = parent.join(format!(".tmp-cover-{unique}.{ext}"));
        tokio::fs::write(&cover_path, bytes)
            .await
            .with_context(|| format!("failed writing temp cover {}", cover_path.display()))?;
        cover_tmp_path = Some(cover_path);
    } else if matches!(config.audio.format, OutputFormat::Opus | OutputFormat::Ogg) {
        let meta_path = parent.join(format!(".tmp-meta-{unique}.txt"));
        let content = build_ffmetadata_content(meta, enriched, cover_bytes_and_ext);
        tokio::fs::write(&meta_path, content)
            .await
            .with_context(|| format!("failed writing temp metadata {}", meta_path.display()))?;
        meta_tmp_path = Some(meta_path);
    }

    let args = build_ffmpeg_args(
        meta,
        enriched,
        config,
        tmp_output,
        cover_tmp_path.as_deref(),
        meta_tmp_path.as_deref(),
    );

    let spawn_res = Command::new("ffmpeg")
        .args(&args)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .context("failed to spawn ffmpeg encoder");

    let mut child = match spawn_res {
        Ok(c) => c,
        Err(err) => {
            if let Some(ref cp) = cover_tmp_path {
                let _ = tokio::fs::remove_file(cp).await;
            }
            if let Some(ref mp) = meta_tmp_path {
                let _ = tokio::fs::remove_file(mp).await;
            }
            return Err(err);
        }
    };

    let mut stdin = child.stdin.take().context("ffmpeg missing stdin pipe")?;
    let write_stdin = async {
        write_pcm_le_chunks(&mut stdin, pcm_samples)
            .await
            .context("failed writing PCM samples to ffmpeg stdin")?;
        stdin.shutdown().await?;
        drop(stdin);
        Ok::<(), anyhow::Error>(())
    };
    let (write_res, ffmpeg_out) = tokio::join!(write_stdin, child.wait_with_output());
    if let Some(ref cp) = cover_tmp_path {
        let _ = tokio::fs::remove_file(cp).await;
    }
    if let Some(ref mp) = meta_tmp_path {
        let _ = tokio::fs::remove_file(mp).await;
    }

    let ffmpeg_out = ffmpeg_out.context("failed waiting for ffmpeg encoder")?;
    if !ffmpeg_out.status.success() {
        let stderr = String::from_utf8_lossy(&ffmpeg_out.stderr);
        anyhow::bail!(
            "ffmpeg encoding ({}) failed ({}): {}",
            config.audio.format.as_str(),
            ffmpeg_out.status,
            stderr.trim()
        );
    }
    write_res?;

    Ok(())
}

async fn write_temp_flac_and_tags(
    pcm_samples: &[i16],
    meta: &TrackMetadata,
    config: &Config,
    tmp_flac: &Path,
    unique: &str,
    cover_bytes: Option<&[u8]>,
    enriched: Option<&EnrichedMetadata>,
) -> Result<()> {
    let compression = config.audio.flac_compression_level.min(8);
    let compression_flag = format!("-{compression}");
    let channels_arg = config.stream.channels.to_string();
    let rate_arg = config.stream.sample_rate.to_string();

    let mut child = Command::new("flac")
        .args([
            "--silent",
            "--force",
            &compression_flag,
            "--endian=little",
            "--sign=signed",
            "--channels",
            &channels_arg,
            "--bps=16",
            "--sample-rate",
            &rate_arg,
            "-o",
        ])
        .arg(tmp_flac)
        .arg("-")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .context("failed to spawn flac encoder")?;

    let mut stdin = child.stdin.take().context("flac missing stdin pipe")?;
    write_pcm_le_chunks(&mut stdin, pcm_samples)
        .await
        .context("failed writing PCM samples to flac stdin")?;
    stdin.shutdown().await?;
    drop(stdin);

    let flac_out = child.wait_with_output().await?;
    if !flac_out.status.success() {
        let stderr = String::from_utf8_lossy(&flac_out.stderr);
        anyhow::bail!(
            "flac encoding failed ({}): {}",
            flac_out.status,
            stderr.trim()
        );
    }

    fn push_opt(tag_args: &mut Vec<String>, key: &str, val: Option<String>) {
        if let Some(v) = val {
            tag_args.push(format!("--set-tag={key}={v}"));
        }
    }
    fn push_many(tag_args: &mut Vec<String>, key: &str, vals: &[String]) {
        for v in vals {
            tag_args.push(format!("--set-tag={key}={v}"));
        }
    }

    let t = ResolvedTags::from_metadata(meta, enriched);
    let mut tag_args: Vec<String> = vec!["--remove-all-tags".to_string()];
    push_opt(&mut tag_args, "TITLE", t.title);
    push_many(&mut tag_args, "ARTIST", &t.artists);
    push_opt(&mut tag_args, "ALBUM", t.album);
    push_many(&mut tag_args, "ALBUMARTIST", &t.album_artists);
    push_opt(
        &mut tag_args,
        "TRACKNUMBER",
        t.track_number.map(|n| n.to_string()),
    );
    push_opt(
        &mut tag_args,
        "DISCNUMBER",
        t.disc_number.map(|n| n.to_string()),
    );
    push_opt(&mut tag_args, "DATE", t.date);
    push_many(&mut tag_args, "GENRE", &t.genres);
    push_many(&mut tag_args, "COMPOSER", &t.composers);
    push_many(&mut tag_args, "LYRICIST", &t.lyricists);
    push_opt(&mut tag_args, "LYRICS", t.lyrics);
    push_opt(&mut tag_args, "UNSYNCEDLYRICS", t.unsynced_lyrics);
    push_opt(&mut tag_args, "BPM", t.bpm.map(|n| n.to_string()));
    push_many(&mut tag_args, "COMMENT", &t.comments);
    push_opt(&mut tag_args, "SOURCE_URL", t.source_url);
    push_opt(&mut tag_args, "ORIGINALDATE", t.original_date);
    push_opt(
        &mut tag_args,
        "TRACKTOTAL",
        t.track_total.map(|n| n.to_string()),
    );
    push_opt(
        &mut tag_args,
        "DISCTOTAL",
        t.disc_total.map(|n| n.to_string()),
    );
    push_opt(&mut tag_args, "ISRC", t.isrc);
    push_opt(&mut tag_args, "LABEL", t.label);
    push_opt(&mut tag_args, "MUSICBRAINZ_TRACKID", t.musicbrainz_track_id);
    push_opt(&mut tag_args, "MUSICBRAINZ_ALBUMID", t.musicbrainz_album_id);
    push_opt(
        &mut tag_args,
        "MUSICBRAINZ_ARTISTID",
        t.musicbrainz_artist_id,
    );
    push_opt(&mut tag_args, "TRACK_ID", t.track_id);
    push_opt(&mut tag_args, "SPOTIFY_TRACK_ID", t.spotify_track_id);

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

    Ok(())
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
    let mut in_picture = false;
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
            in_picture = false;
            continue;
        }
        if trimmed.starts_with("type: 4 (VORBIS_COMMENT)") {
            in_vorbis = true;
            in_picture = false;
            continue;
        }
        if trimmed.starts_with("type: 6 (PICTURE)") {
            flush_tag(&mut current_tag, &mut info.tags);
            in_vorbis = false;
            in_picture = true;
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
        if in_picture
            && let Some(rest) = trimmed.strip_prefix("data length:")
            && let Ok(len) = rest.trim().parse::<usize>()
        {
            info.picture_bytes = Some(info.picture_bytes.unwrap_or(0).max(len));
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

/// Scans FLAC metadata block headers directly to return `(block_index, picture_data_bytes)`
/// for every `PICTURE` block without dumping multi-megabyte image payloads through `metaflac --list`.
fn scan_flac_picture_blocks(path: &Path) -> Result<Vec<(usize, usize)>> {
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
        return Ok(Vec::new());
    }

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
        let unique = format!(
            "{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        );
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

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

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
            track_id: "/com/spotify/track/test123".to_string(),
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

        encode_and_tag_audio(
            &samples,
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
        assert!(list_text.contains("SPOTIFY_TRACK_ID=/com/spotify/track/test123"));
        assert!(list_text.contains("REPLAYGAIN_TRACK_GAIN="));
        assert!(list_text.contains("REPLAYGAIN_TRACK_PEAK="));
        assert!(list_text.contains("type: 6 (PICTURE)"));

        // Verify enriched fallback populates missing MPRIS fields including synced + plain lyrics
        let fallback_output = dir.path().join("Artist/Album/02 - Fallback.flac");
        let sparse_meta = TrackMetadata {
            track_id: "/com/spotify/track/sparse".to_string(),
            title: "Sparse Track".to_string(),
            artists: vec!["Test Artist".to_string()],
            album: "Test Album".to_string(),
            length_us: 200_000,
            ..Default::default()
        };
        encode_and_tag_audio(
            &samples,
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

        encode_and_tag_audio(&samples, &meta, &cfg, &output, None, None)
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
            &samples,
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
            track_id: "/com/spotify/track/abc".to_string(),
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

        let mp3_args = build_ffmpeg_args(
            &meta,
            None,
            &cfg,
            Path::new("/tmp/out.mp3"),
            Some(Path::new("/tmp/cover.png")),
            None,
        );
        assert!(mp3_args.contains(&"libmp3lame".to_string()));
        assert!(mp3_args.contains(&"256k".to_string()));
        assert!(mp3_args.contains(&"attached_pic".to_string()));
        assert!(mp3_args.contains(&"title=Song".to_string()));

        cfg.audio.format = OutputFormat::Opus;
        cfg.audio.bitrate_kbps = 1024;
        let opus_args = build_ffmpeg_args(
            &meta,
            None,
            &cfg,
            Path::new("/tmp/out.opus"),
            None,
            Some(Path::new("/tmp/meta.txt")),
        );
        assert!(opus_args.contains(&"libopus".to_string()));
        assert!(opus_args.contains(&"510k".to_string()));
        assert!(opus_args.contains(&"ffmetadata".to_string()));
        assert!(opus_args.contains(&"-map_metadata:s:a:0".to_string()));

        let ffmeta = build_ffmetadata_content(&meta, None, Some((TINY_PNG, "png")));
        assert!(ffmeta.contains("title=Song\n"));
        assert!(ffmeta.contains("METADATA_BLOCK_PICTURE="));

        cfg.audio.format = OutputFormat::Ogg;
        cfg.audio.bitrate_kbps = 32;
        let ogg_args = build_ffmpeg_args(
            &meta,
            None,
            &cfg,
            Path::new("/tmp/out.ogg"),
            None,
            Some(Path::new("/tmp/meta.txt")),
        );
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
            encode_and_tag_audio(&samples, &meta, &cfg, &out, Some(cover), None)
                .await
                .unwrap();
            let file_meta = std::fs::metadata(&out).unwrap();
            assert!(file_meta.len() > 200, "encoded {} too small", fmt.as_str());

            if binary_in_path("ffprobe") {
                let probe = std::process::Command::new("ffprobe")
                    .args(["-v", "error", "-show_format", "-show_streams"])
                    .arg(&out)
                    .output()
                    .unwrap();
                assert!(
                    probe.status.success(),
                    "ffprobe failed for {}",
                    fmt.as_str()
                );
                let text = String::from_utf8_lossy(&probe.stdout);
                let text_lc = text.to_ascii_lowercase();
                assert!(
                    text.contains("Encoded Song = Part; 1"),
                    "missing title in {}: {}",
                    fmt.as_str(),
                    text
                );
                assert!(
                    text_lc.contains("tag:album_artist=encoded artist"),
                    "missing album_artist fallback in {}: {}",
                    fmt.as_str(),
                    text
                );
                assert!(
                    text_lc.contains("tag:genre=synthwave"),
                    "missing genre in {}: {}",
                    fmt.as_str(),
                    text
                );
                assert!(
                    text.contains("DISPOSITION:attached_pic=1"),
                    "missing attached_pic in {}: {}",
                    fmt.as_str(),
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
}

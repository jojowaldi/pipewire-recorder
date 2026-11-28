use std::collections::{HashMap, VecDeque};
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

fn push_tag(tag_args: &mut Vec<String>, key: &str, val: &str) -> bool {
    let clean = sanitize_tag_value(val);
    if clean.is_empty() {
        return false;
    }
    tag_args.push(format!("--set-tag={key}={clean}"));
    true
}

fn push_tags(tag_args: &mut Vec<String>, key: &str, vals: &[String]) -> bool {
    let mut wrote = false;
    for val in vals {
        wrote |= push_tag(tag_args, key, val);
    }
    wrote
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
                parent,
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

    let mut info_items = Vec::new();
    push_riff_info_chunk(&mut info_items, b"INAM", &meta.title);
    if !meta.artists.is_empty() {
        push_riff_info_chunk(&mut info_items, b"IART", &meta.artists.join("; "));
    }
    push_riff_info_chunk(&mut info_items, b"IPRD", &meta.album);
    let track_num = meta
        .track_number
        .filter(|&n| n > 0)
        .or_else(|| enriched.and_then(|e| e.track_number).filter(|&n| n > 0));
    if let Some(track) = track_num {
        push_riff_info_chunk(&mut info_items, b"ITRK", &track.to_string());
    }
    let date = meta
        .content_created
        .as_deref()
        .filter(|s| !sanitize_tag_value(s).is_empty())
        .or_else(|| enriched.and_then(|e| e.date.as_deref()));
    if let Some(created) = date {
        push_riff_info_chunk(&mut info_items, b"ICRD", created);
    }
    let genres: &[String] = if !meta.genres.is_empty() {
        &meta.genres
    } else if let Some(en) = enriched {
        &en.genres
    } else {
        &[]
    };
    if !genres.is_empty() {
        push_riff_info_chunk(&mut info_items, b"IGNR", &genres.join("; "));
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
    let mut tags = Vec::new();
    let mut push = |key: &'static str, val: &str| {
        let clean = sanitize_tag_value(val);
        if !clean.is_empty() {
            tags.push((key, clean));
        }
    };

    push("title", &meta.title);
    if !meta.artists.is_empty() {
        push("artist", &meta.artists.join("; "));
    }
    push("album", &meta.album);
    if !meta.album_artists.is_empty() {
        push("album_artist", &meta.album_artists.join("; "));
    } else if !meta.artists.is_empty() {
        push("album_artist", meta.primary_artist());
    }
    let track_num = meta
        .track_number
        .filter(|&n| n > 0)
        .or_else(|| enriched.and_then(|e| e.track_number).filter(|&n| n > 0));
    if let Some(track_num) = track_num {
        push("track", &track_num.to_string());
    }
    let disc_num = meta
        .disc_number
        .filter(|&n| n > 0)
        .or_else(|| enriched.and_then(|e| e.disc_number).filter(|&n| n > 0));
    if let Some(disc_num) = disc_num {
        push("disc", &disc_num.to_string());
    }
    let date = meta
        .content_created
        .as_deref()
        .map(sanitize_tag_value)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            enriched
                .and_then(|e| e.date.as_deref())
                .map(sanitize_tag_value)
                .filter(|s| !s.is_empty())
        });
    if let Some(created) = date {
        push("date", &created);
    }
    let genres: &[String] = if meta
        .genres
        .iter()
        .any(|g| !sanitize_tag_value(g).is_empty())
    {
        &meta.genres
    } else if let Some(en) = enriched {
        &en.genres
    } else {
        &[]
    };
    if !genres.is_empty() {
        push("genre", &genres.join("; "));
    }
    if !meta.composers.is_empty() {
        push("composer", &meta.composers.join("; "));
    }
    if !meta.lyricists.is_empty() {
        push("lyricist", &meta.lyricists.join("; "));
    }
    let bpm = meta
        .bpm
        .filter(|&n| n > 0)
        .or_else(|| enriched.and_then(|e| e.bpm).filter(|&n| n > 0));
    if let Some(bpm) = bpm {
        push("bpm", &bpm.to_string());
    }
    if !meta.comments.is_empty() {
        push("comment", &meta.comments.join("; "));
    }
    if let Some(ref url) = meta.url {
        push("SOURCE_URL", url);
    }
    if let Some(en) = enriched {
        if let Some(ref orig_date) = en.original_date {
            push("ORIGINALDATE", orig_date);
        }
        if let Some(total) = en.track_total.filter(|&n| n > 0) {
            push("TRACKTOTAL", &total.to_string());
        }
        if let Some(total) = en.disc_total.filter(|&n| n > 0) {
            push("DISCTOTAL", &total.to_string());
        }
        if let Some(ref isrc) = en.isrc {
            push("ISRC", isrc);
        }
        if let Some(ref label) = en.label {
            push("LABEL", label);
        }
        if let Some(ref id) = en.musicbrainz_track_id {
            push("MUSICBRAINZ_TRACKID", id);
        }
        if let Some(ref id) = en.musicbrainz_album_id {
            push("MUSICBRAINZ_ALBUMID", id);
        }
        if let Some(ref id) = en.musicbrainz_artist_id {
            push("MUSICBRAINZ_ARTISTID", id);
        }
    }

    let mpris_lyrics = meta
        .lyrics
        .as_deref()
        .map(sanitize_multiline_tag_value)
        .filter(|s| !s.is_empty());
    if let Some(clean) = mpris_lyrics {
        tags.push(("lyrics", clean));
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
            (Some(s), Some(p)) => {
                tags.push(("lyrics", s));
                tags.push(("UNSYNCEDLYRICS", p));
            }
            (Some(s), None) => tags.push(("lyrics", s)),
            (None, Some(p)) => tags.push(("lyrics", p)),
            (None, None) => {}
        }
    }

    let track_id = sanitize_tag_value(&meta.track_id);
    if !track_id.is_empty() {
        tags.push(("TRACK_ID", track_id.clone()));
        if track_id.contains("spotify") {
            tags.push(("SPOTIFY_TRACK_ID", track_id));
        }
    }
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

#[allow(clippy::too_many_arguments)]
async fn write_temp_flac_and_tags(
    pcm_samples: &[i16],
    meta: &TrackMetadata,
    config: &Config,
    tmp_flac: &Path,
    parent: &Path,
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

    let mut tag_args: Vec<String> = vec!["--remove-all-tags".to_string()];

    push_tag(&mut tag_args, "TITLE", &meta.title);
    push_tags(&mut tag_args, "ARTIST", &meta.artists);
    push_tag(&mut tag_args, "ALBUM", &meta.album);
    if !push_tags(&mut tag_args, "ALBUMARTIST", &meta.album_artists) && !meta.artists.is_empty() {
        push_tag(&mut tag_args, "ALBUMARTIST", meta.primary_artist());
    }
    let track_num = meta
        .track_number
        .filter(|&n| n > 0)
        .or_else(|| enriched.and_then(|e| e.track_number).filter(|&n| n > 0));
    if let Some(track_num) = track_num {
        tag_args.push(format!("--set-tag=TRACKNUMBER={track_num}"));
    }
    let disc_num = meta
        .disc_number
        .filter(|&n| n > 0)
        .or_else(|| enriched.and_then(|e| e.disc_number).filter(|&n| n > 0));
    if let Some(disc_num) = disc_num {
        tag_args.push(format!("--set-tag=DISCNUMBER={disc_num}"));
    }
    let date = meta
        .content_created
        .as_deref()
        .map(sanitize_tag_value)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            enriched
                .and_then(|e| e.date.as_deref())
                .map(sanitize_tag_value)
                .filter(|s| !s.is_empty())
        });
    if let Some(clean_date) = date {
        tag_args.push(format!("--set-tag=DATE={clean_date}"));
    }
    if !push_tags(&mut tag_args, "GENRE", &meta.genres)
        && let Some(en) = enriched
    {
        push_tags(&mut tag_args, "GENRE", &en.genres);
    }
    push_tags(&mut tag_args, "COMPOSER", &meta.composers);
    push_tags(&mut tag_args, "LYRICIST", &meta.lyricists);

    let mpris_lyrics = meta
        .lyrics
        .as_deref()
        .map(sanitize_multiline_tag_value)
        .filter(|s| !s.is_empty());
    if let Some(clean) = mpris_lyrics {
        tag_args.push(format!("--set-tag=LYRICS={clean}"));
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
            (Some(s), Some(p)) => {
                tag_args.push(format!("--set-tag=LYRICS={s}"));
                tag_args.push(format!("--set-tag=UNSYNCEDLYRICS={p}"));
            }
            (Some(s), None) => tag_args.push(format!("--set-tag=LYRICS={s}")),
            (None, Some(p)) => tag_args.push(format!("--set-tag=LYRICS={p}")),
            (None, None) => {}
        }
    }

    let bpm = meta
        .bpm
        .filter(|&n| n > 0)
        .or_else(|| enriched.and_then(|e| e.bpm).filter(|&n| n > 0));
    if let Some(bpm) = bpm {
        tag_args.push(format!("--set-tag=BPM={bpm}"));
    }
    push_tags(&mut tag_args, "COMMENT", &meta.comments);
    if let Some(ref url) = meta.url {
        push_tag(&mut tag_args, "SOURCE_URL", url);
    }
    if let Some(en) = enriched {
        if let Some(ref orig_date) = en.original_date {
            push_tag(&mut tag_args, "ORIGINALDATE", orig_date);
        }
        if let Some(total) = en.track_total.filter(|&n| n > 0) {
            tag_args.push(format!("--set-tag=TRACKTOTAL={total}"));
        }
        if let Some(total) = en.disc_total.filter(|&n| n > 0) {
            tag_args.push(format!("--set-tag=DISCTOTAL={total}"));
        }
        if let Some(ref isrc) = en.isrc {
            push_tag(&mut tag_args, "ISRC", isrc);
        }
        if let Some(ref label) = en.label {
            push_tag(&mut tag_args, "LABEL", label);
        }
        if let Some(ref id) = en.musicbrainz_track_id {
            push_tag(&mut tag_args, "MUSICBRAINZ_TRACKID", id);
        }
        if let Some(ref id) = en.musicbrainz_album_id {
            push_tag(&mut tag_args, "MUSICBRAINZ_ALBUMID", id);
        }
        if let Some(ref id) = en.musicbrainz_artist_id {
            push_tag(&mut tag_args, "MUSICBRAINZ_ARTISTID", id);
        }
    }
    if push_tag(&mut tag_args, "TRACK_ID", &meta.track_id) && meta.track_id.contains("spotify") {
        push_tag(&mut tag_args, "SPOTIFY_TRACK_ID", &meta.track_id);
    }

    let mut cover_tmp_path: Option<PathBuf> = None;
    if let Some(bytes) = cover_bytes
        && let Some(ext @ ("jpg" | "png")) = detect_image_extension(bytes)
    {
        let cover_path = parent.join(format!(".tmp-cover-{unique}.{ext}"));
        tokio::fs::write(&cover_path, bytes)
            .await
            .with_context(|| format!("failed writing temp cover {}", cover_path.display()))?;
        tag_args.push(format!("--import-picture-from={}", cover_path.display()));
        cover_tmp_path = Some(cover_path);
    }

    let meta_out = Command::new("metaflac")
        .args(&tag_args)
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

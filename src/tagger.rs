use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::Mutex;
use tracing::warn;

use crate::config::Config;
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

pub async fn encode_and_tag_flac(
    pcm_samples: &[i16],
    meta: &TrackMetadata,
    config: &Config,
    output_path: &Path,
    cover_bytes: Option<&[u8]>,
) -> Result<()> {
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
    let tmp_flac = parent.join(format!(".tmp-{unique}.flac"));

    let res = write_temp_flac_and_tags(
        pcm_samples,
        meta,
        config,
        &tmp_flac,
        parent,
        &unique,
        cover_bytes,
    )
    .await;

    if let Err(err) = res {
        let _ = tokio::fs::remove_file(&tmp_flac).await;
        return Err(err);
    }

    tokio::fs::rename(&tmp_flac, output_path)
        .await
        .with_context(|| {
            format!(
                "failed to move {} to {}",
                tmp_flac.display(),
                output_path.display()
            )
        })?;

    Ok(())
}

async fn write_temp_flac_and_tags(
    pcm_samples: &[i16],
    meta: &TrackMetadata,
    config: &Config,
    tmp_flac: &Path,
    parent: &Path,
    unique: &str,
    cover_bytes: Option<&[u8]>,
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
    let mut pcm_bytes = Vec::with_capacity(pcm_samples.len() * 2);
    for &sample in pcm_samples {
        pcm_bytes.extend_from_slice(&sample.to_le_bytes());
    }
    stdin
        .write_all(&pcm_bytes)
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
    if let Some(track_num) = meta.track_number.filter(|&n| n > 0) {
        tag_args.push(format!("--set-tag=TRACKNUMBER={track_num}"));
    }
    if let Some(disc_num) = meta.disc_number.filter(|&n| n > 0) {
        tag_args.push(format!("--set-tag=DISCNUMBER={disc_num}"));
    }
    if let Some(ref created) = meta.content_created {
        push_tag(&mut tag_args, "DATE", created);
    }
    push_tags(&mut tag_args, "GENRE", &meta.genres);
    push_tags(&mut tag_args, "COMPOSER", &meta.composers);
    push_tags(&mut tag_args, "LYRICIST", &meta.lyricists);
    if let Some(ref lyrics) = meta.lyrics {
        let clean = sanitize_multiline_tag_value(lyrics);
        if !clean.is_empty() {
            tag_args.push(format!("--set-tag=LYRICS={clean}"));
        }
    }
    if let Some(bpm) = meta.bpm.filter(|&n| n > 0) {
        tag_args.push(format!("--set-tag=BPM={bpm}"));
    }
    push_tags(&mut tag_args, "COMMENT", &meta.comments);
    if let Some(ref url) = meta.url {
        push_tag(&mut tag_args, "SOURCE_URL", url);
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

        encode_and_tag_flac(&samples, &meta, &cfg, &output, Some(&fetched))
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
        assert!(list_text.contains("GENRE=Electronic"));
        assert!(list_text.contains("COMPOSER=Test Composer"));
        assert!(list_text.contains("LYRICIST=Test Lyricist"));
        assert!(list_text.contains("LYRICS=Line 1\nLine 2"));
        assert!(list_text.contains("BPM=128"));
        assert!(list_text.contains("COMMENT=Test Comment"));
        assert!(list_text.contains("SOURCE_URL=https://example.org/track/test123"));
        assert!(list_text.contains("SPOTIFY_TRACK_ID=/com/spotify/track/test123"));
        assert!(list_text.contains("REPLAYGAIN_TRACK_GAIN="));
        assert!(list_text.contains("REPLAYGAIN_TRACK_PEAK="));
        assert!(list_text.contains("type: 6 (PICTURE)"));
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

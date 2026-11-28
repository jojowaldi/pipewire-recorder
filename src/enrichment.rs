use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde_json::Value;
use tokio::process::Command;
use tokio::sync::Mutex;
use tracing::{debug, warn};

use crate::config::EnrichmentConfig;
use crate::mpris::TrackMetadata;

const USER_AGENT: &str = concat!(
    "pipewire-recorder/",
    env!("CARGO_PKG_VERSION"),
    " (https://github.com/jojowaldi/pipewire-recorder)"
);
const MUSICBRAINZ_MIN_INTERVAL: Duration = Duration::from_millis(1100);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackLookupQuery {
    pub title: String,
    pub artist: String,
    pub album: String,
    pub duration_ms: u64,
}

impl From<&TrackMetadata> for TrackLookupQuery {
    fn from(meta: &TrackMetadata) -> Self {
        Self {
            title: meta.title.trim().to_string(),
            artist: meta.primary_artist().trim().to_string(),
            album: meta.album.trim().to_string(),
            duration_ms: meta.duration_ms(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EnrichedMetadata {
    pub date: Option<String>,
    pub original_date: Option<String>,
    pub genres: Vec<String>,
    pub track_number: Option<u32>,
    pub track_total: Option<u32>,
    pub disc_number: Option<u32>,
    pub disc_total: Option<u32>,
    pub isrc: Option<String>,
    pub label: Option<String>,
    pub bpm: Option<u32>,
    pub musicbrainz_track_id: Option<String>,
    pub musicbrainz_album_id: Option<String>,
    pub musicbrainz_artist_id: Option<String>,
    pub synced_lyrics: Option<String>,
    pub plain_lyrics: Option<String>,
    pub cover_url: Option<String>,
}

impl EnrichedMetadata {
    pub fn merge_missing(&mut self, other: EnrichedMetadata) {
        if self.date.is_none() {
            self.date = other.date;
        }
        if self.original_date.is_none() {
            self.original_date = other.original_date;
        }
        if self.genres.is_empty() {
            self.genres = other.genres;
        }
        if self.track_number.is_none() {
            self.track_number = other.track_number;
        }
        if self.track_total.is_none() {
            self.track_total = other.track_total;
        }
        if self.disc_number.is_none() {
            self.disc_number = other.disc_number;
        }
        if self.disc_total.is_none() {
            self.disc_total = other.disc_total;
        }
        if self.isrc.is_none() {
            self.isrc = other.isrc;
        }
        if self.label.is_none() {
            self.label = other.label;
        }
        if self.bpm.is_none() {
            self.bpm = other.bpm;
        }
        if self.musicbrainz_track_id.is_none() {
            self.musicbrainz_track_id = other.musicbrainz_track_id;
        }
        if self.musicbrainz_album_id.is_none() {
            self.musicbrainz_album_id = other.musicbrainz_album_id;
        }
        if self.musicbrainz_artist_id.is_none() {
            self.musicbrainz_artist_id = other.musicbrainz_artist_id;
        }
        if self.synced_lyrics.is_none() {
            self.synced_lyrics = other.synced_lyrics;
        }
        if self.plain_lyrics.is_none() {
            self.plain_lyrics = other.plain_lyrics;
        }
        if self.cover_url.is_none() {
            self.cover_url = other.cover_url;
        }
    }
}

#[derive(Default)]
pub struct EnrichmentClient {
    mb_last_request: Mutex<Option<Instant>>,
}

impl EnrichmentClient {
    pub fn new() -> Self {
        Self::default()
    }

    async fn wait_musicbrainz_rate_limit(&self) {
        let mut last = self.mb_last_request.lock().await;
        if let Some(prev) = *last {
            let elapsed = prev.elapsed();
            if elapsed < MUSICBRAINZ_MIN_INTERVAL {
                tokio::time::sleep(MUSICBRAINZ_MIN_INTERVAL - elapsed).await;
            }
        }
        *last = Some(Instant::now());
    }

    async fn http_get_json(&self, url: &str, timeout_secs: u64) -> Result<Value> {
        let timeout = timeout_secs.clamp(2, 60).to_string();
        let output = Command::new("curl")
            .args([
                "--silent",
                "--show-error",
                "--fail",
                "--location",
                "--max-time",
                &timeout,
                "--header",
                "Accept: application/json",
                "--user-agent",
                USER_AGENT,
                url,
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .await
            .context("failed to execute curl for metadata enrichment")?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("HTTP request failed ({}): {}", url, stderr.trim());
        }

        serde_json::from_slice::<Value>(&output.stdout)
            .with_context(|| format!("failed to parse JSON response from {url}"))
    }

    pub async fn enrich_query(
        &self,
        query: &TrackLookupQuery,
        cfg: &EnrichmentConfig,
    ) -> EnrichedMetadata {
        let mut merged = EnrichedMetadata::default();
        if query.title.trim().is_empty() {
            return merged;
        }

        if cfg.musicbrainz {
            match self.query_musicbrainz(query, cfg.timeout_secs).await {
                Ok(mb) => merged.merge_missing(mb),
                Err(err) => warn!(
                    title = %query.title,
                    error = %err,
                    "MusicBrainz enrichment failed; continuing"
                ),
            }
        }

        if cfg.lrclib {
            match self.query_lrclib(query, cfg.timeout_secs).await {
                Ok((synced, plain)) => {
                    if merged.synced_lyrics.is_none() {
                        merged.synced_lyrics = synced;
                    }
                    if merged.plain_lyrics.is_none() {
                        merged.plain_lyrics = plain;
                    }
                }
                Err(err) => debug!(
                    title = %query.title,
                    error = %err,
                    "LRCLIB lyrics lookup returned no result"
                ),
            }
        }

        if cfg.deezer_itunes {
            let needs_fallback = merged.date.is_none()
                || merged.genres.is_empty()
                || merged.isrc.is_none()
                || merged.bpm.is_none()
                || merged.cover_url.is_none();

            if needs_fallback {
                match self.query_deezer(query, cfg.timeout_secs).await {
                    Ok(dz) => merged.merge_missing(dz),
                    Err(err) => debug!(
                        title = %query.title,
                        error = %err,
                        "Deezer enrichment fallback failed"
                    ),
                }
            }

            let still_needs = merged.date.is_none()
                || merged.genres.is_empty()
                || merged.track_total.is_none()
                || merged.cover_url.is_none();

            if still_needs {
                match self.query_itunes(query, cfg.timeout_secs).await {
                    Ok(it) => merged.merge_missing(it),
                    Err(err) => debug!(
                        title = %query.title,
                        error = %err,
                        "iTunes enrichment fallback failed"
                    ),
                }
            }
        }

        merged
    }

    async fn query_musicbrainz(
        &self,
        query: &TrackLookupQuery,
        timeout_secs: u64,
    ) -> Result<EnrichedMetadata> {
        self.wait_musicbrainz_rate_limit().await;

        let mut lucene = format!("recording:\"{}\"", escape_lucene(&query.title));
        if !query.artist.is_empty() && query.artist != "Unknown Artist" {
            lucene.push_str(&format!(" AND artist:\"{}\"", escape_lucene(&query.artist)));
        }
        if !query.album.is_empty() {
            lucene.push_str(&format!(" AND release:\"{}\"", escape_lucene(&query.album)));
        }

        let url = format!(
            "https://musicbrainz.org/ws/2/recording/?query={}&fmt=json&limit=5",
            percent_encode(&lucene)
        );
        let json = self.http_get_json(&url, timeout_secs).await?;
        Ok(parse_musicbrainz_response(&json, query))
    }

    async fn query_lrclib(
        &self,
        query: &TrackLookupQuery,
        timeout_secs: u64,
    ) -> Result<(Option<String>, Option<String>)> {
        let mut params = vec![format!("track_name={}", percent_encode(&query.title))];
        if !query.artist.is_empty() && query.artist != "Unknown Artist" {
            params.push(format!("artist_name={}", percent_encode(&query.artist)));
        }
        if !query.album.is_empty() {
            params.push(format!("album_name={}", percent_encode(&query.album)));
        }
        if query.duration_ms > 0 {
            params.push(format!("duration={}", query.duration_ms / 1000));
        }

        let exact_url = format!("https://lrclib.net/api/get?{}", params.join("&"));
        if let Ok(json) = self.http_get_json(&exact_url, timeout_secs).await {
            let res = parse_lrclib_object(&json);
            if res.0.is_some() || res.1.is_some() {
                return Ok(res);
            }
        }

        let mut search_params = vec![format!("track_name={}", percent_encode(&query.title))];
        if !query.artist.is_empty() && query.artist != "Unknown Artist" {
            search_params.push(format!("artist_name={}", percent_encode(&query.artist)));
        }
        let search_url = format!("https://lrclib.net/api/search?{}", search_params.join("&"));
        let json = self.http_get_json(&search_url, timeout_secs).await?;
        Ok(parse_lrclib_search_response(&json, query.duration_ms))
    }

    async fn query_deezer(
        &self,
        query: &TrackLookupQuery,
        timeout_secs: u64,
    ) -> Result<EnrichedMetadata> {
        let mut parts = vec![format!("track:\"{}\"", query.title.replace('"', ""))];
        if !query.artist.is_empty() && query.artist != "Unknown Artist" {
            parts.push(format!("artist:\"{}\"", query.artist.replace('"', "")));
        }
        let q = parts.join(" ");
        let url = format!(
            "https://api.deezer.com/search?q={}&limit=5",
            percent_encode(&q)
        );
        let search_json = self.http_get_json(&url, timeout_secs).await?;
        let (mut meta, track_id) = parse_deezer_search_response(&search_json, query);

        if let Some(id) = track_id {
            let track_url = format!("https://api.deezer.com/track/{id}");
            if let Ok(track_json) = self.http_get_json(&track_url, timeout_secs).await {
                meta.merge_missing(parse_deezer_track_response(&track_json));
            }
        }

        Ok(meta)
    }

    async fn query_itunes(
        &self,
        query: &TrackLookupQuery,
        timeout_secs: u64,
    ) -> Result<EnrichedMetadata> {
        let term = if !query.artist.is_empty() && query.artist != "Unknown Artist" {
            format!("{} {}", query.artist, query.title)
        } else {
            query.title.clone()
        };
        let url = format!(
            "https://itunes.apple.com/search?term={}&media=music&entity=song&limit=5",
            percent_encode(&term)
        );
        let json = self.http_get_json(&url, timeout_secs).await?;
        Ok(parse_itunes_response(&json, query))
    }
}

pub async fn write_lrc_sidecar(audio_path: &Path, synced_lyrics: &str) -> Result<PathBuf> {
    let lrc_path = audio_path.with_extension("lrc");
    let mut content = synced_lyrics.trim().to_string();
    content.push('\n');
    tokio::fs::write(&lrc_path, content)
        .await
        .with_context(|| format!("failed writing LRC sidecar {}", lrc_path.display()))?;
    Ok(lrc_path)
}

fn escape_lucene(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        if matches!(
            ch,
            '+' | '-'
                | '&'
                | '|'
                | '!'
                | '('
                | ')'
                | '{'
                | '}'
                | '['
                | ']'
                | '^'
                | '"'
                | '~'
                | '*'
                | '?'
                | ':'
                | '\\'
                | '/'
        ) {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

pub fn percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn non_empty_str(val: Option<&Value>) -> Option<String> {
    val.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

fn normalize_text(s: &str) -> String {
    s.trim().to_ascii_lowercase()
}

pub fn parse_musicbrainz_response(json: &Value, query: &TrackLookupQuery) -> EnrichedMetadata {
    let Some(recordings) = json.get("recordings").and_then(Value::as_array) else {
        return EnrichedMetadata::default();
    };
    if recordings.is_empty() {
        return EnrichedMetadata::default();
    }

    let album_lc = normalize_text(&query.album);
    let best = recordings.iter().max_by_key(|rec| {
        let mut score: i64 = rec.get("score").and_then(Value::as_i64).unwrap_or(0);
        if query.duration_ms > 0
            && let Some(len) = rec.get("length").and_then(Value::as_u64)
        {
            let diff = len.abs_diff(query.duration_ms);
            if diff <= 3_000 {
                score += 40;
            } else if diff <= 10_000 {
                score += 15;
            } else {
                score -= 25;
            }
        }
        if !album_lc.is_empty()
            && rec
                .get("releases")
                .and_then(Value::as_array)
                .is_some_and(|rels| {
                    rels.iter().any(|r| {
                        r.get("title")
                            .and_then(Value::as_str)
                            .is_some_and(|t| normalize_text(t) == album_lc)
                    })
                })
        {
            score += 35;
        }
        score
    });

    let Some(rec) = best else {
        return EnrichedMetadata::default();
    };

    let musicbrainz_track_id = non_empty_str(rec.get("id"));
    let original_date = non_empty_str(rec.get("first-release-date"));
    let isrc = rec
        .get("isrcs")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    let musicbrainz_artist_id = rec
        .get("artist-credit")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(|ac| ac.get("artist"))
        .and_then(|a| non_empty_str(a.get("id")));

    let genres: Vec<String> = rec
        .get("tags")
        .and_then(Value::as_array)
        .map(|arr| {
            let mut tags: Vec<(i64, String)> = arr
                .iter()
                .filter_map(|t| {
                    let name = non_empty_str(t.get("name"))?;
                    let count = t.get("count").and_then(Value::as_i64).unwrap_or(0);
                    Some((count, name))
                })
                .collect();
            tags.sort_by_key(|a| std::cmp::Reverse(a.0));
            tags.into_iter().take(3).map(|(_, name)| name).collect()
        })
        .unwrap_or_default();

    let matched_release = rec
        .get("releases")
        .and_then(Value::as_array)
        .and_then(|rels| {
            if !album_lc.is_empty()
                && let Some(exact) = rels.iter().find(|r| {
                    r.get("title")
                        .and_then(Value::as_str)
                        .is_some_and(|t| normalize_text(t) == album_lc)
                })
            {
                return Some(exact);
            }
            rels.first()
        });

    let mut date = None;
    let mut musicbrainz_album_id = None;
    let mut track_total = None;
    let mut disc_total = None;
    let mut track_number = None;
    let mut disc_number = None;
    let mut label = None;
    let mut cover_url = None;

    if let Some(rel) = matched_release {
        date = non_empty_str(rel.get("date"));
        musicbrainz_album_id = non_empty_str(rel.get("id"));
        if let Some(ref rel_id) = musicbrainz_album_id {
            cover_url = Some(format!(
                "https://coverartarchive.org/release/{rel_id}/front-1200"
            ));
        }
        label = rel
            .get("label-info")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .and_then(|li| li.get("label"))
            .and_then(|l| non_empty_str(l.get("name")));

        if let Some(media) = rel.get("media").and_then(Value::as_array) {
            if !media.is_empty() {
                disc_total = u32::try_from(media.len()).ok();
            }
            if let Some(first_medium) = media.first() {
                disc_number = first_medium
                    .get("position")
                    .and_then(Value::as_u64)
                    .and_then(|n| u32::try_from(n).ok());
                track_total = first_medium
                    .get("track-count")
                    .and_then(Value::as_u64)
                    .and_then(|n| u32::try_from(n).ok());
                track_number = first_medium
                    .get("track")
                    .and_then(Value::as_array)
                    .and_then(|tracks| tracks.first())
                    .and_then(|t| t.get("number"))
                    .and_then(Value::as_str)
                    .and_then(|s| s.parse::<u32>().ok());
            }
        }
    }

    if date.is_none() {
        date = original_date.clone();
    }

    EnrichedMetadata {
        date,
        original_date,
        genres,
        track_number,
        track_total,
        disc_number,
        disc_total,
        isrc,
        label,
        bpm: None,
        musicbrainz_track_id,
        musicbrainz_album_id,
        musicbrainz_artist_id,
        synced_lyrics: None,
        plain_lyrics: None,
        cover_url,
    }
}

fn parse_lrclib_object(obj: &Value) -> (Option<String>, Option<String>) {
    if obj.get("instrumental").and_then(Value::as_bool) == Some(true) {
        return (None, None);
    }
    let synced = non_empty_str(obj.get("syncedLyrics"));
    let plain = non_empty_str(obj.get("plainLyrics"));
    (synced, plain)
}

pub fn parse_lrclib_search_response(
    json: &Value,
    duration_ms: u64,
) -> (Option<String>, Option<String>) {
    let Some(items) = json.as_array() else {
        return (None, None);
    };
    let duration_secs = (duration_ms as f64) / 1000.0;
    let best = items
        .iter()
        .filter(|item| {
            let (s, p) = parse_lrclib_object(item);
            s.is_some() || p.is_some()
        })
        .min_by_key(|item| {
            let dur_diff = item
                .get("duration")
                .and_then(Value::as_f64)
                .map(|d| ((d - duration_secs).abs() * 1000.0) as u64)
                .unwrap_or(u64::MAX / 2);
            let synced_penalty = if non_empty_str(item.get("syncedLyrics")).is_some() {
                0
            } else {
                5_000
            };
            dur_diff.saturating_add(synced_penalty)
        });

    best.map(parse_lrclib_object).unwrap_or((None, None))
}

pub fn parse_deezer_search_response(
    json: &Value,
    query: &TrackLookupQuery,
) -> (EnrichedMetadata, Option<u64>) {
    let Some(items) = json.get("data").and_then(Value::as_array) else {
        return (EnrichedMetadata::default(), None);
    };
    let album_lc = normalize_text(&query.album);
    let best = items.iter().max_by_key(|item| {
        let mut score: i64 = 0;
        if query.duration_ms > 0
            && let Some(secs) = item.get("duration").and_then(Value::as_u64)
        {
            let diff = (secs * 1000).abs_diff(query.duration_ms);
            if diff <= 3_000 {
                score += 40;
            } else if diff <= 10_000 {
                score += 15;
            }
        }
        if !album_lc.is_empty()
            && item
                .get("album")
                .and_then(|a| a.get("title"))
                .and_then(Value::as_str)
                .is_some_and(|t| normalize_text(t) == album_lc)
        {
            score += 30;
        }
        score
    });

    let Some(item) = best else {
        return (EnrichedMetadata::default(), None);
    };
    let track_id = item.get("id").and_then(Value::as_u64);
    let cover_url = item.get("album").and_then(|a| {
        non_empty_str(a.get("cover_xl"))
            .or_else(|| non_empty_str(a.get("cover_big")))
            .or_else(|| non_empty_str(a.get("cover_medium")))
    });

    (
        EnrichedMetadata {
            cover_url,
            ..Default::default()
        },
        track_id,
    )
}

pub fn parse_deezer_track_response(json: &Value) -> EnrichedMetadata {
    let date = non_empty_str(json.get("release_date"));
    let isrc = non_empty_str(json.get("isrc"));
    let bpm = json
        .get("bpm")
        .and_then(Value::as_f64)
        .filter(|&b| b > 0.0)
        .map(|b| b.round() as u32);
    let track_number = json
        .get("track_position")
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok());
    let disc_number = json
        .get("disk_number")
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok());
    let cover_url = json.get("album").and_then(|a| {
        non_empty_str(a.get("cover_xl")).or_else(|| non_empty_str(a.get("cover_big")))
    });

    EnrichedMetadata {
        date,
        isrc,
        bpm,
        track_number,
        disc_number,
        cover_url,
        ..Default::default()
    }
}

pub fn parse_itunes_response(json: &Value, query: &TrackLookupQuery) -> EnrichedMetadata {
    let Some(results) = json.get("results").and_then(Value::as_array) else {
        return EnrichedMetadata::default();
    };
    let album_lc = normalize_text(&query.album);
    let best = results.iter().max_by_key(|item| {
        let mut score: i64 = 0;
        if query.duration_ms > 0
            && let Some(ms) = item.get("trackTimeMillis").and_then(Value::as_u64)
        {
            let diff = ms.abs_diff(query.duration_ms);
            if diff <= 3_000 {
                score += 40;
            } else if diff <= 10_000 {
                score += 15;
            }
        }
        if !album_lc.is_empty()
            && item
                .get("collectionName")
                .and_then(Value::as_str)
                .is_some_and(|t| normalize_text(t) == album_lc)
        {
            score += 30;
        }
        score
    });

    let Some(item) = best else {
        return EnrichedMetadata::default();
    };

    let date = non_empty_str(item.get("releaseDate"))
        .map(|d| d.split('T').next().unwrap_or(&d).to_string());
    let genres = non_empty_str(item.get("primaryGenreName"))
        .into_iter()
        .collect();
    let track_number = item
        .get("trackNumber")
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok());
    let track_total = item
        .get("trackCount")
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok());
    let disc_number = item
        .get("discNumber")
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok());
    let disc_total = item
        .get("discCount")
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok());
    let cover_url =
        non_empty_str(item.get("artworkUrl100")).map(|u| u.replace("100x100bb", "1000x1000bb"));

    EnrichedMetadata {
        date,
        genres,
        track_number,
        track_total,
        disc_number,
        disc_total,
        cover_url,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_query() -> TrackLookupQuery {
        TrackLookupQuery {
            title: "Digital Love".to_string(),
            artist: "Daft Punk".to_string(),
            album: "Discovery".to_string(),
            duration_ms: 298_000,
        }
    }

    #[test]
    fn parses_musicbrainz_recording_response() {
        let json: Value = serde_json::from_str(
            r#"{
              "recordings": [
                {
                  "id": "mb-rec-123",
                  "score": 100,
                  "title": "Digital Love",
                  "length": 298100,
                  "first-release-date": "2001-02-26",
                  "isrcs": ["GBDUW0000059"],
                  "artist-credit": [{ "artist": { "id": "mb-art-99", "name": "Daft Punk" } }],
                  "tags": [
                    { "count": 5, "name": "electronic" },
                    { "count": 9, "name": "french house" }
                  ],
                  "releases": [
                    {
                      "id": "mb-rel-456",
                      "title": "Discovery",
                      "date": "2001-03-12",
                      "label-info": [{ "label": { "name": "Virgin" } }],
                      "media": [
                        { "position": 1, "track-count": 14, "track": [{ "number": "3" }] }
                      ]
                    }
                  ]
                }
              ]
            }"#,
        )
        .unwrap();

        let meta = parse_musicbrainz_response(&json, &sample_query());
        assert_eq!(meta.date.as_deref(), Some("2001-03-12"));
        assert_eq!(meta.original_date.as_deref(), Some("2001-02-26"));
        assert_eq!(meta.genres, vec!["french house", "electronic"]);
        assert_eq!(meta.isrc.as_deref(), Some("GBDUW0000059"));
        assert_eq!(meta.label.as_deref(), Some("Virgin"));
        assert_eq!(meta.track_number, Some(3));
        assert_eq!(meta.track_total, Some(14));
        assert_eq!(meta.disc_number, Some(1));
        assert_eq!(meta.disc_total, Some(1));
        assert_eq!(meta.musicbrainz_track_id.as_deref(), Some("mb-rec-123"));
        assert_eq!(meta.musicbrainz_album_id.as_deref(), Some("mb-rel-456"));
        assert_eq!(meta.musicbrainz_artist_id.as_deref(), Some("mb-art-99"));
        assert_eq!(
            meta.cover_url.as_deref(),
            Some("https://coverartarchive.org/release/mb-rel-456/front-1200")
        );
    }

    #[test]
    fn parses_lrclib_search_and_prefers_synced_duration_match() {
        let json: Value = serde_json::from_str(
            r#"[
              {
                "duration": 298.0,
                "instrumental": false,
                "plainLyrics": "Last night I had a dream",
                "syncedLyrics": "[00:12.00] Last night I had a dream"
              },
              {
                "duration": 210.0,
                "instrumental": false,
                "plainLyrics": "Wrong edit",
                "syncedLyrics": null
              }
            ]"#,
        )
        .unwrap();

        let (synced, plain) = parse_lrclib_search_response(&json, 298_000);
        assert_eq!(
            synced.as_deref(),
            Some("[00:12.00] Last night I had a dream")
        );
        assert_eq!(plain.as_deref(), Some("Last night I had a dream"));
    }

    #[test]
    fn parses_deezer_and_itunes_responses_and_merges_missing_only() {
        let dz_search: Value = serde_json::from_str(
            r#"{
              "data": [{
                "id": 999,
                "duration": 298,
                "album": { "title": "Discovery", "cover_xl": "https://cdn.example/1000.jpg" }
              }]
            }"#,
        )
        .unwrap();
        let (mut dz, id) = parse_deezer_search_response(&dz_search, &sample_query());
        assert_eq!(id, Some(999));

        let dz_track: Value = serde_json::from_str(
            r#"{
              "release_date": "2001-03-07",
              "isrc": "GBDUW0000059",
              "bpm": 124.6,
              "track_position": 3,
              "disk_number": 1
            }"#,
        )
        .unwrap();
        dz.merge_missing(parse_deezer_track_response(&dz_track));
        assert_eq!(dz.bpm, Some(125));
        assert_eq!(dz.isrc.as_deref(), Some("GBDUW0000059"));
        assert_eq!(
            dz.cover_url.as_deref(),
            Some("https://cdn.example/1000.jpg")
        );

        let itunes: Value = serde_json::from_str(
            r#"{
              "results": [{
                "collectionName": "Discovery",
                "trackTimeMillis": 298000,
                "releaseDate": "2001-03-12T08:00:00Z",
                "primaryGenreName": "Dance",
                "trackNumber": 3,
                "trackCount": 14,
                "discNumber": 1,
                "discCount": 1,
                "artworkUrl100": "https://is1.example/100x100bb.jpg"
              }]
            }"#,
        )
        .unwrap();
        let it = parse_itunes_response(&itunes, &sample_query());
        assert_eq!(it.date.as_deref(), Some("2001-03-12"));
        assert_eq!(it.genres, vec!["Dance"]);
        assert_eq!(it.track_total, Some(14));
        assert_eq!(
            it.cover_url.as_deref(),
            Some("https://is1.example/1000x1000bb.jpg")
        );

        // Merge iTunes into Deezer: Deezer date stays, missing genre/track_total filled
        dz.merge_missing(it);
        assert_eq!(dz.date.as_deref(), Some("2001-03-07"));
        assert_eq!(dz.genres, vec!["Dance"]);
        assert_eq!(dz.track_total, Some(14));
    }

    #[tokio::test]
    async fn writes_lrc_sidecar_next_to_audio_file() {
        let dir = tempfile::tempdir().unwrap();
        let audio = dir.path().join("03 - Digital Love.flac");
        let lrc = write_lrc_sidecar(&audio, "[00:01.00] Hello").await.unwrap();
        assert_eq!(lrc, dir.path().join("03 - Digital Love.lrc"));
        assert_eq!(std::fs::read_to_string(&lrc).unwrap(), "[00:01.00] Hello\n");
    }
}

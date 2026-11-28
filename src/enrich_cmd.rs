use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use tokio::sync::Mutex;
use tracing::warn;

use crate::config::Config;
use crate::enrichment::{EnrichedMetadata, EnrichmentClient, TrackLookupQuery, write_lrc_sidecar};
use crate::index::RecordedIndex;
use crate::tagger::{
    CoverArtCache, ExistingFlacInfo, fetch_cover_art, read_flac_info, retag_flac_in_place,
};

#[derive(Debug, Clone)]
pub struct EnrichOptions {
    pub path: Option<PathBuf>,
    pub dry_run: bool,
    pub force: bool,
    pub replay_gain: bool,
    pub lyrics: bool,
    pub cover: bool,
    pub metadata: bool,
    pub limit: Option<usize>,
}

impl EnrichOptions {
    pub fn effective_tasks(&self) -> (bool, bool, bool, bool) {
        let any_explicit = self.metadata || self.lyrics || self.cover || self.replay_gain;
        if any_explicit {
            (self.metadata, self.lyrics, self.cover, self.replay_gain)
        } else {
            // Default: run metadata + lyrics + cover enrichment
            (true, true, true, false)
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct EnrichSummary {
    pub processed: usize,
    pub updated: usize,
    pub skipped: usize,
    pub failed: usize,
    pub missing_indexed: usize,
}

pub fn discover_flac_files(path: &Path) -> Result<Vec<PathBuf>> {
    if path.is_file() {
        if is_flac_file(path) {
            return Ok(vec![path.to_path_buf()]);
        }
        anyhow::bail!("{} is not a .flac file", path.display());
    }
    if !path.is_dir() {
        anyhow::bail!("path does not exist: {}", path.display());
    }

    let mut files = Vec::new();
    let mut stack = vec![path.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = std::fs::read_dir(&dir)
            .with_context(|| format!("failed reading directory {}", dir.display()))?;
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                stack.push(p);
            } else if is_flac_file(&p) {
                files.push(p);
            }
        }
    }
    files.sort();
    Ok(files)
}

fn is_flac_file(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("flac"))
}

pub fn plan_tag_updates(
    existing: &ExistingFlacInfo,
    enriched: &EnrichedMetadata,
    want_metadata: bool,
    want_lyrics: bool,
    force: bool,
) -> Vec<(String, String)> {
    let mut updates = Vec::new();
    let should_set = |key: &str| force || !existing.has_tag(key);

    if want_metadata {
        if let Some(ref date) = enriched.date
            && should_set("DATE")
        {
            updates.push(("DATE".to_string(), date.clone()));
        }
        if let Some(ref orig_date) = enriched.original_date
            && should_set("ORIGINALDATE")
        {
            updates.push(("ORIGINALDATE".to_string(), orig_date.clone()));
        }
        if !enriched.genres.is_empty() && should_set("GENRE") {
            for genre in &enriched.genres {
                updates.push(("GENRE".to_string(), genre.clone()));
            }
        }
        if let Some(num) = enriched.track_number.filter(|&n| n > 0)
            && should_set("TRACKNUMBER")
        {
            updates.push(("TRACKNUMBER".to_string(), num.to_string()));
        }
        if let Some(total) = enriched.track_total.filter(|&n| n > 0)
            && should_set("TRACKTOTAL")
        {
            updates.push(("TRACKTOTAL".to_string(), total.to_string()));
        }
        if let Some(disc) = enriched.disc_number.filter(|&n| n > 0)
            && should_set("DISCNUMBER")
        {
            updates.push(("DISCNUMBER".to_string(), disc.to_string()));
        }
        if let Some(total) = enriched.disc_total.filter(|&n| n > 0)
            && should_set("DISCTOTAL")
        {
            updates.push(("DISCTOTAL".to_string(), total.to_string()));
        }
        if let Some(ref isrc) = enriched.isrc
            && should_set("ISRC")
        {
            updates.push(("ISRC".to_string(), isrc.clone()));
        }
        if let Some(ref label) = enriched.label
            && should_set("LABEL")
        {
            updates.push(("LABEL".to_string(), label.clone()));
        }
        if let Some(bpm) = enriched.bpm.filter(|&n| n > 0)
            && should_set("BPM")
        {
            updates.push(("BPM".to_string(), bpm.to_string()));
        }
        if let Some(ref id) = enriched.musicbrainz_track_id
            && should_set("MUSICBRAINZ_TRACKID")
        {
            updates.push(("MUSICBRAINZ_TRACKID".to_string(), id.clone()));
        }
        if let Some(ref id) = enriched.musicbrainz_album_id
            && should_set("MUSICBRAINZ_ALBUMID")
        {
            updates.push(("MUSICBRAINZ_ALBUMID".to_string(), id.clone()));
        }
        if let Some(ref id) = enriched.musicbrainz_artist_id
            && should_set("MUSICBRAINZ_ARTISTID")
        {
            updates.push(("MUSICBRAINZ_ARTISTID".to_string(), id.clone()));
        }
    }

    if want_lyrics {
        match (&enriched.synced_lyrics, &enriched.plain_lyrics) {
            (Some(synced), Some(plain)) => {
                if should_set("LYRICS") {
                    updates.push(("LYRICS".to_string(), synced.clone()));
                }
                if should_set("UNSYNCEDLYRICS") {
                    updates.push(("UNSYNCEDLYRICS".to_string(), plain.clone()));
                }
            }
            (Some(synced), None) => {
                if should_set("LYRICS") {
                    updates.push(("LYRICS".to_string(), synced.clone()));
                }
            }
            (None, Some(plain)) => {
                if should_set("LYRICS") {
                    updates.push(("LYRICS".to_string(), plain.clone()));
                }
            }
            (None, None) => {}
        }
    }

    updates
}

pub async fn run_enrich_command(cfg: &Config, opts: &EnrichOptions) -> Result<EnrichSummary> {
    let (want_metadata, want_lyrics, want_cover, want_replay_gain) = opts.effective_tasks();
    let needs_network = want_metadata || want_lyrics || want_cover;

    let mut summary = EnrichSummary::default();
    let targets: Vec<PathBuf> = if let Some(ref custom_path) = opts.path {
        discover_flac_files(custom_path)?
    } else {
        let index_path = cfg.resolved_index_path();
        let index = RecordedIndex::load(&index_path)?;
        let mut found = Vec::new();
        for entry in &index.entries {
            if entry.file_path.is_file() && is_flac_file(&entry.file_path) {
                found.push(entry.file_path.clone());
            } else if !entry.file_path.exists() {
                summary.missing_indexed += 1;
            }
        }
        found
    };

    if targets.is_empty() {
        println!("No matching FLAC files found to enrich.");
        if summary.missing_indexed > 0 {
            println!(
                "Note: {} indexed entries point to missing files (run `pipewire-recorder verify-index` to prune).",
                summary.missing_indexed
            );
        }
        return Ok(summary);
    }

    let total = match opts.limit {
        Some(n) => targets.len().min(n),
        None => targets.len(),
    };

    let client = EnrichmentClient::new();
    let art_cache = Mutex::new(CoverArtCache::default());

    let mut effective_enrichment_cfg = cfg.enrichment.clone();
    if needs_network {
        effective_enrichment_cfg.enabled = true;
        if !want_metadata && !want_cover {
            effective_enrichment_cfg.musicbrainz = false;
            effective_enrichment_cfg.deezer_itunes = false;
        }
        if !want_lyrics {
            effective_enrichment_cfg.lrclib = false;
        }
    }

    for (idx, file_path) in targets.into_iter().take(total).enumerate() {
        summary.processed += 1;
        let step = format!("[{}/{}]", idx + 1, total);

        let existing = match read_flac_info(&file_path).await {
            Ok(info) => info,
            Err(err) => {
                warn!(path = %file_path.display(), error = %err, "Failed reading FLAC metadata");
                eprintln!("{step} FAIL  {} ({err})", file_path.display());
                summary.failed += 1;
                continue;
            }
        };

        let title = existing.first_tag("TITLE").unwrap_or("").to_string();
        let artist = existing.first_tag("ARTIST").unwrap_or("").to_string();
        let album = existing.first_tag("ALBUM").unwrap_or("").to_string();

        let enriched = if needs_network && !title.is_empty() {
            let query = TrackLookupQuery {
                title: title.clone(),
                artist: artist.clone(),
                album: album.clone(),
                duration_ms: existing.duration_ms,
            };
            client.enrich_query(&query, &effective_enrichment_cfg).await
        } else {
            EnrichedMetadata::default()
        };

        let tag_updates =
            plan_tag_updates(&existing, &enriched, want_metadata, want_lyrics, opts.force);

        let mut new_cover_bytes: Option<Vec<u8>> = None;
        let mut replace_cover = false;
        if want_cover
            && (opts.force
                || existing.picture_bytes.is_none()
                || cfg.enrichment.prefer_high_res_cover)
        {
            for cover_url in &enriched.cover_urls {
                if !cover_url.starts_with("http://") && !cover_url.starts_with("https://") {
                    continue;
                }
                match fetch_cover_art(cover_url, &art_cache).await {
                    Ok(Some(bytes)) => {
                        let is_upgrade = opts.force
                            || existing
                                .picture_bytes
                                .is_none_or(|old_len| bytes.len() > old_len);
                        if is_upgrade {
                            replace_cover = existing.picture_bytes.is_some();
                            new_cover_bytes = Some(bytes);
                        }
                        break;
                    }
                    Ok(None) => {}
                    Err(err) => {
                        warn!(url = %cover_url, error = %err, "Failed downloading enriched cover art");
                    }
                }
            }
        }

        let needs_replay_gain = want_replay_gain
            && (opts.force
                || !existing.has_tag("REPLAYGAIN_TRACK_GAIN")
                || !existing.has_tag("REPLAYGAIN_TRACK_PEAK"));

        let lrc_path = file_path.with_extension("lrc");
        let needs_lrc_sidecar = want_lyrics
            && cfg.enrichment.write_lrc_sidecar
            && enriched.synced_lyrics.is_some()
            && (opts.force || !lrc_path.exists());

        if tag_updates.is_empty()
            && new_cover_bytes.is_none()
            && !needs_replay_gain
            && !needs_lrc_sidecar
        {
            println!("{step} SKIP  {} (nothing to update)", file_path.display());
            summary.skipped += 1;
            continue;
        }

        let mut actions = Vec::new();
        if !tag_updates.is_empty() {
            let keys: Vec<&str> = tag_updates.iter().map(|(k, _)| k.as_str()).collect();
            actions.push(format!("tags=[{}]", keys.join(",")));
        }
        if let Some(ref bytes) = new_cover_bytes {
            actions.push(format!("cover={}B", bytes.len()));
        }
        if needs_replay_gain {
            actions.push("replaygain".to_string());
        }
        if needs_lrc_sidecar {
            actions.push("lrc-sidecar".to_string());
        }

        if opts.dry_run {
            println!(
                "{step} DRY   {} -> {}",
                file_path.display(),
                actions.join(" ")
            );
            summary.updated += 1;
            continue;
        }

        if let Err(err) = retag_flac_in_place(
            &file_path,
            &tag_updates,
            new_cover_bytes.as_deref(),
            replace_cover,
            needs_replay_gain,
        )
        .await
        {
            eprintln!("{step} FAIL  {} ({err})", file_path.display());
            summary.failed += 1;
            continue;
        }

        if needs_lrc_sidecar
            && let Some(ref synced) = enriched.synced_lyrics
            && let Err(err) = write_lrc_sidecar(&file_path, synced).await
        {
            warn!(path = %file_path.display(), error = %err, "Failed writing .lrc sidecar");
        }

        println!(
            "{step} OK    {} -> {}",
            file_path.display(),
            actions.join(" ")
        );
        summary.updated += 1;
    }

    println!(
        "\nEnrich summary: processed={}, updated={}, skipped={}, failed={}",
        summary.processed, summary.updated, summary.skipped, summary.failed
    );
    if summary.missing_indexed > 0 {
        println!(
            "Note: {} indexed entries point to missing files (run `pipewire-recorder verify-index` to prune).",
            summary.missing_indexed
        );
    }

    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mpris::TrackMetadata;
    use crate::tagger::encode_and_tag_audio;

    async fn create_sample_flac(path: &Path) {
        let frames = 8820usize;
        let mut samples = Vec::with_capacity(frames * 2);
        for i in 0..frames {
            let t = i as f32 / 44100.0;
            let val = ((2.0 * std::f32::consts::PI * 440.0 * t).sin() * 8000.0) as i16;
            samples.push(val);
            samples.push(val);
        }
        let mut cfg = Config::default();
        cfg.audio.add_replay_gain = false;
        let meta = TrackMetadata {
            track_id: "/track/retro1".to_string(),
            title: "Retro Track".to_string(),
            artists: vec!["Retro Artist".to_string()],
            album: "Retro Album".to_string(),
            album_artists: vec!["Retro Artist".to_string()],
            track_number: Some(1),
            disc_number: Some(1),
            content_created: Some("2020-01-01".to_string()),
            art_url: None,
            length_us: 200_000,
            ..Default::default()
        };
        encode_and_tag_audio(&samples, &meta, &cfg, path, None, None)
            .await
            .unwrap();
    }

    #[test]
    fn plan_tag_updates_respects_only_missing_vs_force() {
        let mut existing = ExistingFlacInfo::default();
        existing
            .tags
            .insert("DATE".to_string(), vec!["2020-01-01".to_string()]);

        let enriched = EnrichedMetadata {
            date: Some("2021-05-05".to_string()),
            genres: vec!["Synthwave".to_string()],
            isrc: Some("US1234567890".to_string()),
            synced_lyrics: Some("[00:01.00] Line".to_string()),
            ..Default::default()
        };

        let missing_only = plan_tag_updates(&existing, &enriched, true, true, false);
        assert!(!missing_only.iter().any(|(k, _)| k == "DATE"));
        assert!(
            missing_only
                .iter()
                .any(|(k, v)| k == "GENRE" && v == "Synthwave")
        );
        assert!(missing_only.iter().any(|(k, _)| k == "ISRC"));
        assert!(missing_only.iter().any(|(k, _)| k == "LYRICS"));

        let forced = plan_tag_updates(&existing, &enriched, true, true, true);
        assert!(forced.iter().any(|(k, v)| k == "DATE" && v == "2021-05-05"));
    }

    #[tokio::test]
    async fn offline_replay_gain_and_dry_run_work_losslessly_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let flac_path = dir.path().join("Artist/01 - Retro Track.flac");
        create_sample_flac(&flac_path).await;

        let before = read_flac_info(&flac_path).await.unwrap();
        assert_eq!(before.first_tag("TITLE"), Some("Retro Track"));
        assert!(before.duration_ms >= 190 && before.duration_ms <= 210);
        assert!(!before.has_tag("REPLAYGAIN_TRACK_GAIN"));

        let cfg = Config::default();

        // Dry run must not touch the file
        let dry_opts = EnrichOptions {
            path: Some(dir.path().to_path_buf()),
            dry_run: true,
            force: false,
            replay_gain: true,
            lyrics: false,
            cover: false,
            metadata: false,
            limit: None,
        };
        let dry_summary = run_enrich_command(&cfg, &dry_opts).await.unwrap();
        assert_eq!(dry_summary.updated, 1);
        let after_dry = read_flac_info(&flac_path).await.unwrap();
        assert!(!after_dry.has_tag("REPLAYGAIN_TRACK_GAIN"));

        // Actual run adds ReplayGain without touching existing tags
        let real_opts = EnrichOptions {
            dry_run: false,
            ..dry_opts
        };
        let summary = run_enrich_command(&cfg, &real_opts).await.unwrap();
        assert_eq!(summary.updated, 1);
        assert_eq!(summary.failed, 0);

        let after = read_flac_info(&flac_path).await.unwrap();
        assert_eq!(after.first_tag("TITLE"), Some("Retro Track"));
        assert_eq!(after.first_tag("DATE"), Some("2020-01-01"));
        assert!(after.has_tag("REPLAYGAIN_TRACK_GAIN"));
        assert!(after.has_tag("REPLAYGAIN_TRACK_PEAK"));

        // Re-running with --only-missing skips the track
        let second = run_enrich_command(&cfg, &real_opts).await.unwrap();
        assert_eq!(second.skipped, 1);
        assert_eq!(second.updated, 0);
    }

    #[tokio::test]
    async fn retag_in_place_preserves_untouched_tags() {
        let dir = tempfile::tempdir().unwrap();
        let flac_path = dir.path().join("track.flac");
        create_sample_flac(&flac_path).await;

        retag_flac_in_place(
            &flac_path,
            &[
                ("GENRE".to_string(), "Electronic".to_string()),
                ("LYRICS".to_string(), "Line 1\nLine 2".to_string()),
            ],
            None,
            false,
            false,
        )
        .await
        .unwrap();

        let info = read_flac_info(&flac_path).await.unwrap();
        assert_eq!(info.first_tag("TITLE"), Some("Retro Track"));
        assert_eq!(info.first_tag("ARTIST"), Some("Retro Artist"));
        assert_eq!(info.first_tag("GENRE"), Some("Electronic"));
        assert_eq!(info.first_tag("LYRICS"), Some("Line 1\nLine 2"));
    }
}

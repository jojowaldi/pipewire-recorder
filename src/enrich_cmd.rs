use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use tokio::sync::Mutex;
use tracing::warn;

use crate::config::{Config, EnrichmentConfig};
use crate::enrichment::{EnrichedMetadata, EnrichmentClient, TrackLookupQuery, write_lrc_sidecar};
use crate::index::RecordedIndex;
use crate::tagger::{
    CoverArtCache, ExistingFlacInfo, check_tool_in_path, fetch_cover_art, read_flac_info,
    retag_flac_in_place,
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
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            let p = entry.path();
            if ft.is_dir() {
                stack.push(p);
            } else if ft.is_file() && is_flac_file(&p) {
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

fn per_file_enrichment_config(
    base_cfg: &EnrichmentConfig,
    existing: &ExistingFlacInfo,
    lrc_path: &Path,
    want_metadata: bool,
    want_lyrics: bool,
    want_cover: bool,
    force: bool,
) -> Option<EnrichmentConfig> {
    let file_needs_lyrics = want_lyrics
        && (force
            || !existing.has_tag("LYRICS")
            || !existing.has_tag("UNSYNCEDLYRICS")
            || (base_cfg.write_lrc_sidecar && !lrc_path.exists()));

    let file_needs_cover =
        want_cover && (force || existing.picture_bytes.is_none() || base_cfg.prefer_high_res_cover);

    let file_needs_metadata = want_metadata
        && (force
            || [
                "DATE",
                "ORIGINALDATE",
                "GENRE",
                "TRACKNUMBER",
                "TRACKTOTAL",
                "DISCNUMBER",
                "ISRC",
                "LABEL",
                "MUSICBRAINZ_TRACKID",
                "MUSICBRAINZ_ALBUMID",
                "MUSICBRAINZ_ARTISTID",
            ]
            .iter()
            .any(|k| !existing.has_tag(k))
            || (base_cfg.deezer_itunes
                && (!existing.has_tag("DISCTOTAL") || !existing.has_tag("BPM"))));

    let need_catalog = file_needs_metadata || file_needs_cover;
    let mut cfg = base_cfg.clone();
    cfg.musicbrainz = base_cfg.musicbrainz && need_catalog;
    cfg.deezer_itunes = base_cfg.deezer_itunes && need_catalog;
    cfg.lrclib = base_cfg.lrclib && file_needs_lyrics;

    if cfg.musicbrainz || cfg.deezer_itunes || cfg.lrclib {
        Some(cfg)
    } else {
        None
    }
}

pub async fn run_enrich_command(cfg: &Config, opts: &EnrichOptions) -> Result<EnrichSummary> {
    let (want_metadata, want_lyrics, want_cover, want_replay_gain) = opts.effective_tasks();
    let needs_network = want_metadata || want_lyrics || want_cover;

    check_tool_in_path("metaflac")?;
    if needs_network {
        check_tool_in_path("curl")?;
    }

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
        let lrc_path = file_path.with_extension("lrc");

        let enriched = if needs_network
            && !title.is_empty()
            && let Some(file_cfg) = per_file_enrichment_config(
                &effective_enrichment_cfg,
                &existing,
                &lrc_path,
                want_metadata,
                want_lyrics,
                want_cover,
                opts.force,
            ) {
            let query = TrackLookupQuery {
                title: title.clone(),
                artist: artist.clone(),
                album: album.clone(),
                duration_ms: existing.duration_ms,
            };
            client.enrich_query(&query, &file_cfg).await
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
            eprintln!(
                "{step} FAIL  {} (failed writing .lrc sidecar: {err})",
                file_path.display()
            );
            summary.failed += 1;
            continue;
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

        // Re-running without --force skips the track
        let second = run_enrich_command(&cfg, &real_opts).await.unwrap();
        assert_eq!(second.skipped, 1);
        assert_eq!(second.updated, 0);
    }

    // Minimal valid 1x1 red PNG (69 bytes) and 2x1 PNG (72 bytes)
    const TINY_PNG_1: &[u8] = &[
        0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44,
        0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x02, 0x00, 0x00, 0x00, 0x90,
        0x77, 0x53, 0xDE, 0x00, 0x00, 0x00, 0x0C, 0x49, 0x44, 0x41, 0x54, 0x08, 0xD7, 0x63, 0xF8,
        0xCF, 0xC0, 0x00, 0x00, 0x03, 0x01, 0x01, 0x00, 0x18, 0xDD, 0x8D, 0xB0, 0x00, 0x00, 0x00,
        0x00, 0x49, 0x45, 0x4E, 0x44, 0xAE, 0x42, 0x60, 0x82,
    ];
    const TINY_PNG_2: &[u8] = &[
        0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44,
        0x52, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x01, 0x08, 0x02, 0x00, 0x00, 0x00, 0x7D,
        0x1D, 0x26, 0x88, 0x00, 0x00, 0x00, 0x0F, 0x49, 0x44, 0x41, 0x54, 0x08, 0xD7, 0x63, 0xF8,
        0xCF, 0xC0, 0xC0, 0xF0, 0x9F, 0x01, 0x00, 0x05, 0xFE, 0x02, 0xFE, 0x88, 0x29, 0xCE, 0x4B,
        0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4E, 0x44, 0xAE, 0x42, 0x60, 0x82,
    ];

    #[tokio::test]
    async fn retag_in_place_preserves_untouched_tags_and_replaces_cover_safely() {
        let dir = tempfile::tempdir().unwrap();
        // Include a `|` in directory name to verify metaflac picture import isn't broken by path chars
        let flac_path = dir.path().join("Artist | Guest/-track.flac");
        create_sample_flac(&flac_path).await;

        // First add tags + initial cover
        retag_flac_in_place(
            &flac_path,
            &[
                ("GENRE".to_string(), "Electronic".to_string()),
                ("LYRICS".to_string(), "Line 1\nLine 2".to_string()),
                ("ARTIST".to_string(), "Björk".to_string()),
            ],
            Some(TINY_PNG_1),
            false,
            false,
        )
        .await
        .unwrap();

        let info = read_flac_info(&flac_path).await.unwrap();
        assert_eq!(info.first_tag("TITLE"), Some("Retro Track"));
        assert_eq!(info.first_tag("ARTIST"), Some("Björk"));
        assert_eq!(info.first_tag("GENRE"), Some("Electronic"));
        assert_eq!(info.first_tag("LYRICS"), Some("Line 1\nLine 2"));
        assert_eq!(info.picture_bytes, Some(TINY_PNG_1.len()));

        // Replace existing cover together with tag updates (previously failed with mixed metaflac ops)
        retag_flac_in_place(
            &flac_path,
            &[
                ("LABEL".to_string(), "Warp".to_string()),
                // Blank / control-only value must NOT remove existing DATE tag
                ("DATE".to_string(), " \0\n ".to_string()),
            ],
            Some(TINY_PNG_2),
            true,
            false,
        )
        .await
        .unwrap();

        let after_replace = read_flac_info(&flac_path).await.unwrap();
        assert_eq!(after_replace.first_tag("TITLE"), Some("Retro Track"));
        assert_eq!(after_replace.first_tag("DATE"), Some("2020-01-01"));
        assert_eq!(after_replace.first_tag("LABEL"), Some("Warp"));
        assert_eq!(after_replace.picture_bytes, Some(TINY_PNG_2.len()));

        // Verify only 1 PICTURE block remains (old one removed, not duplicated)
        let pic_list = std::process::Command::new("metaflac")
            .args(["--list", "--block-type=PICTURE", "--"])
            .arg(&flac_path)
            .output()
            .unwrap();
        let pic_text = String::from_utf8_lossy(&pic_list.stdout);
        assert_eq!(pic_text.matches("type: 6 (PICTURE)").count(), 1);

        // Corrupt replacement cover must fail WITHOUT deleting the existing valid cover
        let corrupt_jpg = [0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x00];
        assert!(
            retag_flac_in_place(&flac_path, &[], Some(&corrupt_jpg), true, false)
                .await
                .is_err()
        );
        let after_corrupt = read_flac_info(&flac_path).await.unwrap();
        assert_eq!(after_corrupt.picture_bytes, Some(TINY_PNG_2.len()));
    }

    #[cfg(unix)]
    #[test]
    fn discover_flac_files_ignores_symlink_cycles() {
        let dir = tempfile::tempdir().unwrap();
        let sub = dir.path().join("Artist");
        std::fs::create_dir_all(&sub).unwrap();
        let track = sub.join("01.flac");
        std::fs::write(&track, b"stub").unwrap();
        std::os::unix::fs::symlink(dir.path(), sub.join("loop")).unwrap();

        let found = discover_flac_files(dir.path()).unwrap();
        assert_eq!(found, vec![track]);
    }

    #[test]
    fn per_file_enrichment_config_skips_complete_files() {
        let dir = tempfile::tempdir().unwrap();
        let lrc_path = dir.path().join("song.lrc");
        let mut base = EnrichmentConfig {
            enabled: true,
            musicbrainz: true,
            lrclib: true,
            deezer_itunes: false,
            prefer_high_res_cover: false,
            write_lrc_sidecar: false,
            timeout_secs: 10,
        };

        let mut complete = ExistingFlacInfo {
            picture_bytes: Some(50_000),
            ..Default::default()
        };
        complete
            .tags
            .insert("LYRICS".to_string(), vec!["[00:01.00] Hi".to_string()]);
        complete
            .tags
            .insert("UNSYNCEDLYRICS".to_string(), vec!["Hi".to_string()]);

        // Already has lyrics -> lyrics-only run skips network completely
        assert!(
            per_file_enrichment_config(&base, &complete, &lrc_path, false, true, false, false)
                .is_none()
        );
        // Already has cover & prefer_high_res_cover=false -> cover-only run skips network completely
        assert!(
            per_file_enrichment_config(&base, &complete, &lrc_path, false, false, true, false)
                .is_none()
        );
        // Force or prefer_high_res_cover enables catalog lookup
        assert!(
            per_file_enrichment_config(&base, &complete, &lrc_path, false, false, true, true)
                .is_some()
        );
        base.prefer_high_res_cover = true;
        assert!(
            per_file_enrichment_config(&base, &complete, &lrc_path, false, false, true, false)
                .is_some()
        );
    }
}

use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result};
use tokio::sync::Mutex;
use tracing::warn;

use crate::config::{Config, EnrichmentConfig};
use crate::enrichment::{
    EnrichedMetadata, EnrichmentClient, PROVIDER_DEEZER_ITUNES, PROVIDER_LRCLIB,
    PROVIDER_MUSICBRAINZ, TrackLookupQuery, write_lrc_sidecar,
};
use crate::index::{EnrichmentRecord, RecordedIndex, now_unix};
use crate::tagger::{
    CoverArtCache, ExistingFlacInfo, check_tool_in_path, fetch_cover_art, read_flac_info,
    retag_flac_in_place,
};

#[derive(Debug, Clone)]
pub struct EnrichOptions {
    pub path: Option<PathBuf>,
    pub dry_run: bool,
    pub recheck: bool,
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
    pub cached: usize,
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

fn required_providers(
    base_cfg: &EnrichmentConfig,
    want_metadata: bool,
    want_lyrics: bool,
    want_cover: bool,
) -> Vec<&'static str> {
    let mut providers = Vec::new();
    let want_catalog = want_metadata || want_cover;
    if want_catalog && base_cfg.musicbrainz {
        providers.push(PROVIDER_MUSICBRAINZ);
    }
    if want_lyrics && base_cfg.lrclib {
        providers.push(PROVIDER_LRCLIB);
    }
    if want_catalog && base_cfg.deezer_itunes {
        providers.push(PROVIDER_DEEZER_ITUNES);
    }
    providers
}

fn is_cacheable_provider(provider: &str, want_metadata: bool, want_cover: bool) -> bool {
    match provider {
        PROVIDER_MUSICBRAINZ | PROVIDER_DEEZER_ITUNES => want_metadata && want_cover,
        _ => true,
    }
}

fn effective_enrichment_config(
    base_cfg: &EnrichmentConfig,
    entry_rec: Option<&EnrichmentRecord>,
    fresh_check: bool,
) -> EnrichmentConfig {
    let mut effective = base_cfg.clone();
    if !fresh_check && let Some(rec) = entry_rec {
        if rec.has_answered(PROVIDER_MUSICBRAINZ) {
            effective.musicbrainz = false;
        }
        if rec.has_answered(PROVIDER_LRCLIB) {
            effective.lrclib = false;
        }
        if rec.has_answered(PROVIDER_DEEZER_ITUNES) {
            effective.deezer_itunes = false;
        }
    }
    effective
}

fn normalize_absolute_path(path: &Path) -> Result<PathBuf> {
    let abs = std::path::absolute(path)
        .with_context(|| format!("failed to resolve path {}", path.display()))?;
    let mut normalized = PathBuf::new();
    for comp in abs.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    Ok(normalized)
}

fn is_cached_track(
    record: Option<&EnrichmentRecord>,
    required: &[&str],
    want_replay_gain: bool,
    opts: &EnrichOptions,
    recheck_after_days: u64,
    now: u64,
) -> bool {
    if opts.force || opts.recheck || want_replay_gain || required.is_empty() {
        return false;
    }
    let Some(rec) = record else {
        return false;
    };
    !rec.is_expired(now, recheck_after_days) && rec.covers_all(required)
}

fn compute_updated_enrichment_record(
    previous: Option<&EnrichmentRecord>,
    is_expired: bool,
    recheck_or_force: bool,
    attempted_providers: &[&str],
    answered_providers: &[String],
    now: u64,
) -> Option<EnrichmentRecord> {
    if attempted_providers.is_empty() || answered_providers.is_empty() {
        return previous.cloned();
    }

    if is_expired {
        return Some(EnrichmentRecord::new(now, answered_providers.to_vec()));
    }

    if recheck_or_force {
        let mut answered: Vec<String> = previous
            .map(|r| {
                r.answered
                    .iter()
                    .filter(|p| !attempted_providers.iter().any(|a| a == &p.as_str()))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        for provider in answered_providers {
            if !answered.contains(provider) {
                answered.push(provider.clone());
            }
        }
        return Some(EnrichmentRecord {
            checked_at_unix: now,
            answered,
        });
    }

    let mut rec = previous.cloned().unwrap_or(EnrichmentRecord {
        checked_at_unix: now,
        answered: Vec::new(),
    });
    rec.merge_answered(now, answered_providers.iter().cloned());
    Some(rec)
}

const ENRICHMENT_FLUSH_EVERY: usize = 50;

/// Enrichment records not yet written to the on-disk index; flushed in batches and on drop
/// so an early return or panic still persists what was accumulated.
struct PendingEnrichment<'a> {
    index_path: &'a Path,
    records: Vec<(PathBuf, Option<EnrichmentRecord>)>,
}

impl PendingEnrichment<'_> {
    fn flush(&mut self) {
        if self.records.is_empty() {
            return;
        }
        let records = std::mem::take(&mut self.records);
        match RecordedIndex::load_strict(self.index_path) {
            Ok(mut disk_index) => {
                let mut changed = false;
                for (path, rec) in records {
                    changed |= disk_index.set_enrichment_for_path(&path, rec);
                }
                if changed && let Err(err) = disk_index.save(self.index_path) {
                    warn!(
                        path = %self.index_path.display(),
                        error = %err,
                        "Failed saving enrichment records to index"
                    );
                }
            }
            Err(err) => {
                warn!(
                    path = %self.index_path.display(),
                    error = %err,
                    "Failed reloading index before saving enrichment records"
                );
            }
        }
    }
}

impl Drop for PendingEnrichment<'_> {
    fn drop(&mut self) {
        self.flush();
    }
}

fn persist_enrichment_record(
    pending: &mut PendingEnrichment<'_>,
    in_memory_index: &mut RecordedIndex,
    file_path: &Path,
    updated: Option<EnrichmentRecord>,
) {
    if !in_memory_index.set_enrichment_for_path(file_path, updated.clone()) {
        return;
    }
    pending.records.push((file_path.to_path_buf(), updated));
    if pending.records.len() >= ENRICHMENT_FLUSH_EVERY {
        pending.flush();
    }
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
    let index_path = cfg.resolved_index_path();
    let (targets, mut index): (Vec<PathBuf>, RecordedIndex) =
        if let Some(ref custom_path) = opts.path {
            let resolved_path = normalize_absolute_path(custom_path)?;
            let discovered = discover_flac_files(&resolved_path)?;
            let loaded_index = if index_path.exists() {
                match RecordedIndex::load(&index_path) {
                    Ok(idx) => idx,
                    Err(err) => {
                        warn!(
                            path = %index_path.display(),
                            error = %err,
                            "Failed loading index for --path cache lookup; checking all files"
                        );
                        RecordedIndex::default()
                    }
                }
            } else {
                RecordedIndex::default()
            };
            (discovered, loaded_index)
        } else {
            let index = RecordedIndex::load(&index_path)?;
            let mut found = Vec::new();
            for entry in &index.entries {
                if entry.file_path.is_file() && is_flac_file(&entry.file_path) {
                    found.push(entry.file_path.clone());
                } else if !entry.file_path.exists() {
                    summary.missing_indexed += 1;
                }
            }
            (found, index)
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

    let required = required_providers(&cfg.enrichment, want_metadata, want_lyrics, want_cover);
    let now = now_unix();
    let mut enrichment_by_path: HashMap<PathBuf, EnrichmentRecord> = index
        .entries
        .iter()
        .filter_map(|e| {
            e.enrichment
                .as_ref()
                .map(|r| (e.file_path.clone(), r.clone()))
        })
        .collect();
    let mut to_process = Vec::with_capacity(targets.len());
    for file_path in targets {
        let entry_rec = enrichment_by_path.get(&file_path);
        if is_cached_track(
            entry_rec,
            &required,
            want_replay_gain,
            opts,
            cfg.enrichment.recheck_after_days,
            now,
        ) {
            summary.cached += 1;
        } else {
            to_process.push(file_path);
        }
    }

    let total = match opts.limit {
        Some(n) => to_process.len().min(n),
        None => to_process.len(),
    };

    let client = EnrichmentClient::new();
    let art_cache = Mutex::new(CoverArtCache::default());
    let mut pending = PendingEnrichment {
        index_path: &index_path,
        records: Vec::new(),
    };

    for (idx, file_path) in to_process.into_iter().take(total).enumerate() {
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

        let entry_rec = enrichment_by_path.get(&file_path).cloned();
        let is_expired = entry_rec
            .as_ref()
            .is_some_and(|r| r.is_expired(now, cfg.enrichment.recheck_after_days));
        let recheck_or_force = opts.recheck || opts.force;
        let fresh_check = recheck_or_force || is_expired;
        let effective_base_cfg =
            effective_enrichment_config(&cfg.enrichment, entry_rec.as_ref(), fresh_check);

        let attempted_providers =
            required_providers(&effective_base_cfg, want_metadata, want_lyrics, want_cover);

        let title = existing.first_tag("TITLE").unwrap_or("").to_string();
        let artist = existing.first_tag("ARTIST").unwrap_or("").to_string();
        let album = existing.first_tag("ALBUM").unwrap_or("").to_string();
        let lrc_path = file_path.with_extension("lrc");

        let (enriched, answered_providers) = if needs_network && !title.is_empty() {
            if let Some(file_cfg) = per_file_enrichment_config(
                &effective_base_cfg,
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
                let res = client.enrich_query(&query, &file_cfg).await;
                let mut answered = res.answered;
                for &provider in &attempted_providers {
                    let queried = match provider {
                        PROVIDER_MUSICBRAINZ => file_cfg.musicbrainz,
                        PROVIDER_LRCLIB => file_cfg.lrclib,
                        PROVIDER_DEEZER_ITUNES => file_cfg.deezer_itunes,
                        _ => false,
                    };
                    if !queried && !answered.iter().any(|p| p == provider) {
                        answered.push(provider.to_string());
                    }
                }
                (res.metadata, answered)
            } else {
                // File already satisfies all requested tags/lyrics/cover for the attempted providers.
                let answered = attempted_providers
                    .iter()
                    .map(|p| (*p).to_string())
                    .collect();
                (EnrichedMetadata::default(), answered)
            }
        } else {
            (EnrichedMetadata::default(), Vec::new())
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

        let record_attempted: Vec<&str> = attempted_providers
            .iter()
            .copied()
            .filter(|p| is_cacheable_provider(p, want_metadata, want_cover))
            .collect();
        let record_answered: Vec<String> = answered_providers
            .into_iter()
            .filter(|p| is_cacheable_provider(p, want_metadata, want_cover))
            .collect();
        let persist_record = |index: &mut RecordedIndex,
                              enrichment_by_path: &mut HashMap<PathBuf, EnrichmentRecord>,
                              pending: &mut PendingEnrichment<'_>| {
            let updated_rec = compute_updated_enrichment_record(
                entry_rec.as_ref(),
                is_expired,
                recheck_or_force,
                &record_attempted,
                &record_answered,
                now_unix(),
            );
            if let Some(ref rec) = updated_rec {
                enrichment_by_path.insert(file_path.clone(), rec.clone());
            } else {
                enrichment_by_path.remove(&file_path);
            }
            persist_enrichment_record(pending, index, &file_path, updated_rec);
        };

        if tag_updates.is_empty()
            && new_cover_bytes.is_none()
            && !needs_replay_gain
            && !needs_lrc_sidecar
        {
            if !opts.dry_run {
                persist_record(&mut index, &mut enrichment_by_path, &mut pending);
            }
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

        persist_record(&mut index, &mut enrichment_by_path, &mut pending);

        println!(
            "{step} OK    {} -> {}",
            file_path.display(),
            actions.join(" ")
        );
        summary.updated += 1;
    }

    pending.flush();

    println!(
        "\nEnrich summary: processed={}, updated={}, skipped={}, cached={}, failed={}",
        summary.processed, summary.updated, summary.skipped, summary.cached, summary.failed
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
    use crate::audio::PcmBuffer;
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
        let pcm = PcmBuffer::from_i16_samples(44_100, 2, &samples);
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
        encode_and_tag_audio(pcm.as_bytes(), &pcm.spec, &meta, &cfg, path, None, None)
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
            recheck: false,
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
            recheck_after_days: 30,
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

        // Already checked with musicbrainz, then user enables deezer_itunes:
        // effective config skips musicbrainz but still allows deezer_itunes high-res cover upgrade.
        base.deezer_itunes = true;
        let mb_only = EnrichmentRecord::new(1_764_370_000, vec![PROVIDER_MUSICBRAINZ.to_string()]);
        let effective = effective_enrichment_config(&base, Some(&mb_only), false);
        assert!(!effective.musicbrainz);
        assert!(effective.deezer_itunes);
        let file_cfg =
            per_file_enrichment_config(&effective, &complete, &lrc_path, false, false, true, false)
                .expect("newly enabled deezer_itunes must still check high-res cover");
        assert!(!file_cfg.musicbrainz);
        assert!(file_cfg.deezer_itunes);

        // When all enabled catalog providers already answered, effective config skips catalog lookup.
        base.deezer_itunes = false;
        let effective_done = effective_enrichment_config(&base, Some(&mb_only), false);
        assert!(
            per_file_enrichment_config(
                &effective_done,
                &complete,
                &lrc_path,
                false,
                false,
                true,
                false
            )
            .is_none()
        );
    }

    #[test]
    fn partial_catalog_flags_do_not_cache_catalog_providers_and_relative_paths_normalize() {
        // Only full catalog runs (metadata + cover) cache catalog providers; lrclib always caches.
        assert!(!is_cacheable_provider(PROVIDER_MUSICBRAINZ, false, true));
        assert!(!is_cacheable_provider(PROVIDER_MUSICBRAINZ, true, false));
        assert!(!is_cacheable_provider(PROVIDER_DEEZER_ITUNES, false, true));
        assert!(!is_cacheable_provider(PROVIDER_DEEZER_ITUNES, true, false));
        assert!(is_cacheable_provider(PROVIDER_MUSICBRAINZ, true, true));
        assert!(is_cacheable_provider(PROVIDER_DEEZER_ITUNES, true, true));
        assert!(is_cacheable_provider(PROVIDER_LRCLIB, false, false));

        // Relative paths with `.` and `..` normalize cleanly to lexical absolute paths.
        let cwd = std::env::current_dir().unwrap();
        let parent = cwd.parent().unwrap();
        assert_eq!(normalize_absolute_path(Path::new(".")).unwrap(), cwd);
        assert_eq!(
            normalize_absolute_path(Path::new("./src/../Cargo.toml")).unwrap(),
            cwd.join("Cargo.toml")
        );
        assert_eq!(
            normalize_absolute_path(Path::new("..")).unwrap(),
            parent.to_path_buf()
        );
    }

    #[test]
    fn enrichment_cache_decision_and_record_updates_cover_all_cases() {
        let opts_default = EnrichOptions {
            path: None,
            dry_run: false,
            recheck: false,
            force: false,
            replay_gain: false,
            lyrics: false,
            cover: false,
            metadata: false,
            limit: None,
        };
        let now = 1_764_370_000;
        let rec = EnrichmentRecord::new(
            now - 10 * 86_400,
            vec![
                PROVIDER_MUSICBRAINZ.to_string(),
                PROVIDER_LRCLIB.to_string(),
            ],
        );

        // Fresh record covering all enabled sources -> cached
        assert!(is_cached_track(
            Some(&rec),
            &[PROVIDER_MUSICBRAINZ, PROVIDER_LRCLIB],
            false,
            &opts_default,
            30,
            now
        ));
        // Newly enabled deezer_itunes -> not cached
        assert!(!is_cached_track(
            Some(&rec),
            &[
                PROVIDER_MUSICBRAINZ,
                PROVIDER_LRCLIB,
                PROVIDER_DEEZER_ITUNES
            ],
            false,
            &opts_default,
            30,
            now
        ));
        // Expired record -> not cached
        assert!(!is_cached_track(
            Some(&rec),
            &[PROVIDER_MUSICBRAINZ, PROVIDER_LRCLIB],
            false,
            &opts_default,
            7,
            now
        ));
        // recheck_after_days = 0 -> never expires
        assert!(is_cached_track(
            Some(&rec),
            &[PROVIDER_MUSICBRAINZ, PROVIDER_LRCLIB],
            false,
            &opts_default,
            0,
            now + 500 * 86_400
        ));
        // --recheck, --force, and --replay-gain bypass cache
        let opts_recheck = EnrichOptions {
            recheck: true,
            ..opts_default.clone()
        };
        assert!(!is_cached_track(
            Some(&rec),
            &[PROVIDER_MUSICBRAINZ, PROVIDER_LRCLIB],
            false,
            &opts_recheck,
            30,
            now
        ));
        let opts_force = EnrichOptions {
            force: true,
            ..opts_default.clone()
        };
        assert!(!is_cached_track(
            Some(&rec),
            &[PROVIDER_MUSICBRAINZ, PROVIDER_LRCLIB],
            false,
            &opts_force,
            30,
            now
        ));
        assert!(!is_cached_track(
            Some(&rec),
            &[PROVIDER_MUSICBRAINZ, PROVIDER_LRCLIB],
            true,
            &opts_default,
            30,
            now
        ));
        // Unrecorded entry -> not cached
        assert!(!is_cached_track(
            None,
            &[PROVIDER_MUSICBRAINZ],
            false,
            &opts_default,
            30,
            now
        ));

        // Partial success on new track records only the answering provider
        let partial = compute_updated_enrichment_record(
            None,
            false,
            false,
            &[PROVIDER_MUSICBRAINZ, PROVIDER_LRCLIB],
            &[PROVIDER_MUSICBRAINZ.to_string()],
            now,
        )
        .unwrap();
        assert_eq!(partial.answered, vec![PROVIDER_MUSICBRAINZ]);
        assert_eq!(partial.checked_at_unix, now);

        // Total failure on new track records None
        assert!(
            compute_updated_enrichment_record(
                None,
                false,
                false,
                &[PROVIDER_MUSICBRAINZ, PROVIDER_LRCLIB],
                &[],
                now
            )
            .is_none()
        );

        // Enabling a new provider merges it into existing answered list
        let merged = compute_updated_enrichment_record(
            Some(&rec),
            false,
            false,
            &[PROVIDER_DEEZER_ITUNES],
            &[PROVIDER_DEEZER_ITUNES.to_string()],
            now,
        )
        .unwrap();
        assert_eq!(
            merged.answered,
            vec![
                PROVIDER_MUSICBRAINZ,
                PROVIDER_LRCLIB,
                PROVIDER_DEEZER_ITUNES
            ]
        );
        assert_eq!(merged.checked_at_unix, now);

        // --recheck where lrclib fails removes lrclib so next normal run retries it
        let rechecked_partial = compute_updated_enrichment_record(
            Some(&rec),
            false,
            true,
            &[PROVIDER_MUSICBRAINZ, PROVIDER_LRCLIB],
            &[PROVIDER_MUSICBRAINZ.to_string()],
            now,
        )
        .unwrap();
        assert_eq!(rechecked_partial.answered, vec![PROVIDER_MUSICBRAINZ]);

        // --recheck while completely offline preserves previous cache instead of wiping it
        let offline_recheck = compute_updated_enrichment_record(
            Some(&rec),
            false,
            true,
            &[PROVIDER_MUSICBRAINZ, PROVIDER_LRCLIB],
            &[],
            now,
        );
        assert_eq!(offline_recheck, Some(rec.clone()));

        // Expired check where only musicbrainz answers starts fresh with musicbrainz
        let expired_partial = compute_updated_enrichment_record(
            Some(&rec),
            true,
            false,
            &[PROVIDER_MUSICBRAINZ, PROVIDER_LRCLIB],
            &[PROVIDER_MUSICBRAINZ.to_string()],
            now,
        )
        .unwrap();
        assert_eq!(expired_partial.answered, vec![PROVIDER_MUSICBRAINZ]);
        assert_eq!(expired_partial.checked_at_unix, now);
    }

    async fn create_complete_flac(path: &Path) {
        create_sample_flac(path).await;
        retag_flac_in_place(
            path,
            &[
                ("ORIGINALDATE".to_string(), "2020-01-01".to_string()),
                ("GENRE".to_string(), "Synthwave".to_string()),
                ("TRACKTOTAL".to_string(), "10".to_string()),
                ("DISCTOTAL".to_string(), "1".to_string()),
                ("ISRC".to_string(), "US1234567890".to_string()),
                ("LABEL".to_string(), "Test Label".to_string()),
                ("BPM".to_string(), "120".to_string()),
                ("MUSICBRAINZ_TRACKID".to_string(), "mb-track".to_string()),
                ("MUSICBRAINZ_ALBUMID".to_string(), "mb-album".to_string()),
                ("MUSICBRAINZ_ARTISTID".to_string(), "mb-artist".to_string()),
                ("LYRICS".to_string(), "[00:01.00] Line".to_string()),
                ("UNSYNCEDLYRICS".to_string(), "Line".to_string()),
            ],
            Some(TINY_PNG_1),
            false,
            false,
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn indexed_enrich_caches_tracks_respects_expiry_recheck_dry_run_and_path() {
        let dir = tempfile::tempdir().unwrap();
        let idx_path = dir.path().join("recorded_index.json");
        let cached_track = dir.path().join("Artist/01 - Cached.flac");
        let expired_track = dir.path().join("Artist/02 - Expired.flac");
        let unindexed_track = dir.path().join("Extra/03 - Unindexed.flac");

        create_complete_flac(&cached_track).await;
        create_complete_flac(&expired_track).await;
        create_complete_flac(&unindexed_track).await;

        let now = now_unix();
        let meta = |id: &str, title: &str| TrackMetadata {
            track_id: id.to_string(),
            title: title.to_string(),
            artists: vec!["Retro Artist".to_string()],
            album: "Retro Album".to_string(),
            ..Default::default()
        };

        let mut index = RecordedIndex::default();
        index.record_entry(
            &meta("/track/1", "Cached"),
            cached_track.clone(),
            200_000,
            Some(EnrichmentRecord::new(
                now,
                vec![
                    PROVIDER_MUSICBRAINZ.to_string(),
                    PROVIDER_LRCLIB.to_string(),
                ],
            )),
        );
        index.record_entry(
            &meta("/track/2", "Expired"),
            expired_track.clone(),
            200_000,
            Some(EnrichmentRecord::new(
                now.saturating_sub(40 * 86_400),
                vec![
                    PROVIDER_MUSICBRAINZ.to_string(),
                    PROVIDER_LRCLIB.to_string(),
                ],
            )),
        );
        index.save(&idx_path).unwrap();

        let mut cfg = Config {
            index_path: idx_path.to_string_lossy().to_string(),
            ..Default::default()
        };
        cfg.enrichment.prefer_high_res_cover = false;
        cfg.enrichment.recheck_after_days = 30;

        let default_opts = EnrichOptions {
            path: None,
            dry_run: false,
            recheck: false,
            force: false,
            replay_gain: false,
            lyrics: false,
            cover: false,
            metadata: false,
            limit: None,
        };

        // Dry run does not refresh the expired entry in the index
        let dry_opts = EnrichOptions {
            dry_run: true,
            ..default_opts.clone()
        };
        let dry_summary = run_enrich_command(&cfg, &dry_opts).await.unwrap();
        assert_eq!(dry_summary.cached, 1);
        assert_eq!(dry_summary.processed, 1);
        assert_eq!(dry_summary.skipped, 1);
        let after_dry = RecordedIndex::load(&idx_path).unwrap();
        assert!(
            after_dry
                .find_by_path(&expired_track)
                .unwrap()
                .enrichment
                .as_ref()
                .unwrap()
                .is_expired(now, 30)
        );

        // Real run skips cached_track and refreshes expired_track in recorded_index.json
        let first = run_enrich_command(&cfg, &default_opts).await.unwrap();
        assert_eq!(first.cached, 1);
        assert_eq!(first.processed, 1);
        assert_eq!(first.skipped, 1);

        let after_first = RecordedIndex::load(&idx_path).unwrap();
        let refreshed = after_first
            .find_by_path(&expired_track)
            .unwrap()
            .enrichment
            .as_ref()
            .unwrap();
        assert!(!refreshed.is_expired(now_unix(), 30));
        assert!(refreshed.covers_all(&[PROVIDER_MUSICBRAINZ, PROVIDER_LRCLIB]));

        // Second run hits cache for both tracks (0 processed)
        let second = run_enrich_command(&cfg, &default_opts).await.unwrap();
        assert_eq!(second.cached, 2);
        assert_eq!(second.processed, 0);

        // --recheck bypasses cache for both tracks
        let recheck_opts = EnrichOptions {
            recheck: true,
            ..default_opts.clone()
        };
        let rechecked = run_enrich_command(&cfg, &recheck_opts).await.unwrap();
        assert_eq!(rechecked.cached, 0);
        assert_eq!(rechecked.processed, 2);

        // --replay-gain still runs on cached tracks and preserves enrichment records
        let rg_opts = EnrichOptions {
            replay_gain: true,
            ..default_opts.clone()
        };
        let rg = run_enrich_command(&cfg, &rg_opts).await.unwrap();
        assert_eq!(rg.cached, 0);
        assert_eq!(rg.updated, 2);
        let after_rg = RecordedIndex::load(&idx_path).unwrap();
        assert!(
            after_rg
                .find_by_path(&cached_track)
                .unwrap()
                .enrichment
                .as_ref()
                .unwrap()
                .covers_all(&[PROVIDER_MUSICBRAINZ, PROVIDER_LRCLIB])
        );

        // --path on an unindexed file always checks it and does not add it to the index
        let path_opts = EnrichOptions {
            path: Some(unindexed_track.clone()),
            ..default_opts.clone()
        };
        let path_summary = run_enrich_command(&cfg, &path_opts).await.unwrap();
        assert_eq!(path_summary.cached, 0);
        assert_eq!(path_summary.processed, 1);
        let after_path = RecordedIndex::load(&idx_path).unwrap();
        assert!(after_path.find_by_path(&unindexed_track).is_none());

        // Relative --path pointing to an indexed cached file still hits the cache
        let cwd = std::env::current_dir().unwrap();
        let mut rel_cached = PathBuf::new();
        for comp in cwd.components() {
            if matches!(comp, Component::Normal(_)) {
                rel_cached.push("..");
            }
        }
        for comp in cached_track.components() {
            if matches!(comp, Component::Normal(_)) {
                rel_cached.push(comp.as_os_str());
            }
        }
        let rel_opts = EnrichOptions {
            path: Some(rel_cached),
            ..default_opts.clone()
        };
        let rel_summary = run_enrich_command(&cfg, &rel_opts).await.unwrap();
        assert_eq!(rel_summary.cached, 1);
        assert_eq!(rel_summary.processed, 0);

        // --cover alone on an uncached track must NOT cache musicbrainz, so --metadata still runs
        let mut idx_partial = RecordedIndex::load(&idx_path).unwrap();
        idx_partial.record_entry(
            &meta("/track/3", "Partial"),
            unindexed_track.clone(),
            200_000,
            None,
        );
        idx_partial.save(&idx_path).unwrap();

        let cover_only = EnrichOptions {
            cover: true,
            ..default_opts.clone()
        };
        let cover_summary = run_enrich_command(&cfg, &cover_only).await.unwrap();
        assert_eq!(cover_summary.cached, 2);
        assert_eq!(cover_summary.processed, 1);
        let after_cover = RecordedIndex::load(&idx_path).unwrap();
        assert!(
            after_cover
                .find_by_path(&unindexed_track)
                .unwrap()
                .enrichment
                .is_none()
        );

        let metadata_only = EnrichOptions {
            metadata: true,
            ..default_opts
        };
        let meta_summary = run_enrich_command(&cfg, &metadata_only).await.unwrap();
        assert_eq!(meta_summary.cached, 2);
        assert_eq!(meta_summary.processed, 1);
    }
}

use std::collections::HashMap;

use anyhow::{Context, Result};
use zbus::Connection;
use zbus::names::{BusName, InterfaceName};
use zbus::proxy::CacheProperties;
use zbus::zvariant::{OwnedValue, Value};

const MPRIS_PREFIX: &str = "org.mpris.MediaPlayer2.";
const MPRIS_PATH: &str = "/org/mpris/MediaPlayer2";
const MPRIS_PLAYER_IFACE: &str = "org.mpris.MediaPlayer2.Player";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlaybackStatus {
    Playing,
    Paused,
    Stopped,
    Unknown(String),
}

impl PlaybackStatus {
    pub fn from_mpris_str(s: &str) -> Self {
        match s.trim() {
            "Playing" => Self::Playing,
            "Paused" => Self::Paused,
            "Stopped" => Self::Stopped,
            other => Self::Unknown(other.to_string()),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TrackMetadata {
    pub track_id: String,
    pub title: String,
    pub artists: Vec<String>,
    pub album: String,
    pub album_artists: Vec<String>,
    pub track_number: Option<u32>,
    pub disc_number: Option<u32>,
    pub content_created: Option<String>,
    pub art_url: Option<String>,
    pub length_us: u64,
    pub genres: Vec<String>,
    pub composers: Vec<String>,
    pub lyricists: Vec<String>,
    pub lyrics: Option<String>,
    pub bpm: Option<u32>,
    pub comments: Vec<String>,
    pub url: Option<String>,
}

pub fn format_unix_timestamp(unix_secs: u64) -> (String, String) {
    let days = (unix_secs / 86_400) as i64;
    let rem = unix_secs % 86_400;
    let hour = rem / 3600;
    let min = (rem % 3600) / 60;
    let sec = rem % 60;

    // Howard Hinnant's civil-from-days algorithm (UTC)
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };

    let date = format!("{year:04}-{m:02}-{d:02}");
    let full = format!("{date} {hour:02}-{min:02}-{sec:02}");
    (date, full)
}

impl TrackMetadata {
    pub fn manual_fallback(source_name: &str, unix_secs: u64) -> Self {
        let clean_source = match source_name.trim() {
            "" => "Recording".to_string(),
            s => s.to_string(),
        };
        let (date_str, timestamp) = format_unix_timestamp(unix_secs);
        Self {
            track_id: format!("manual:{unix_secs}"),
            title: format!("{clean_source} {timestamp}"),
            artists: vec![clean_source],
            album: "Manual Recordings".to_string(),
            content_created: Some(date_str),
            ..Default::default()
        }
    }

    pub fn is_advertisement(&self) -> bool {
        let id_lc = self.track_id.to_ascii_lowercase();
        id_lc.contains("/ad/") || id_lc.contains(":ad:")
    }

    pub fn duration_ms(&self) -> u64 {
        self.length_us / 1000
    }

    pub fn primary_artist(&self) -> &str {
        self.artists
            .first()
            .map(String::as_str)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("Unknown Artist")
    }

    pub fn primary_album_artist(&self) -> &str {
        self.album_artists
            .first()
            .map(String::as_str)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| self.primary_artist())
    }

    pub fn year(&self) -> Option<&str> {
        let created = self.content_created.as_deref()?.trim();
        let prefix = created.get(0..4)?;
        if prefix.bytes().all(|b| b.is_ascii_digit()) {
            Some(prefix)
        } else {
            None
        }
    }

    pub fn canonical_key(&self) -> String {
        format!(
            "{}|{}|{}",
            self.primary_artist().trim().to_ascii_lowercase(),
            self.album.trim().to_ascii_lowercase(),
            self.title.trim().to_ascii_lowercase()
        )
    }

    pub fn track_identity_key(&self) -> String {
        let id = self.track_id.trim();
        if id.is_empty() || id.ends_with("/NoTrack") {
            format!("canonical:{}|{}", self.canonical_key(), self.length_us)
        } else {
            id.to_string()
        }
    }

    pub fn merge_missing(&mut self, incoming: &TrackMetadata) {
        if self.title.trim().is_empty() && !incoming.title.trim().is_empty() {
            self.title = incoming.title.clone();
        }
        if self.artists.is_empty() && !incoming.artists.is_empty() {
            self.artists = incoming.artists.clone();
        }
        if self.album.trim().is_empty() && !incoming.album.trim().is_empty() {
            self.album = incoming.album.clone();
        }
        if self.album_artists.is_empty() && !incoming.album_artists.is_empty() {
            self.album_artists = incoming.album_artists.clone();
        }
        if self.track_number.is_none() && incoming.track_number.is_some() {
            self.track_number = incoming.track_number;
        }
        if self.disc_number.is_none() && incoming.disc_number.is_some() {
            self.disc_number = incoming.disc_number;
        }
        if self.content_created.is_none() && incoming.content_created.is_some() {
            self.content_created = incoming.content_created.clone();
        }
        if self.art_url.is_none() && incoming.art_url.is_some() {
            self.art_url = incoming.art_url.clone();
        }
        if self.length_us == 0 && incoming.length_us > 0 {
            self.length_us = incoming.length_us;
        }
        if self.genres.is_empty() && !incoming.genres.is_empty() {
            self.genres = incoming.genres.clone();
        }
        if self.composers.is_empty() && !incoming.composers.is_empty() {
            self.composers = incoming.composers.clone();
        }
        if self.lyricists.is_empty() && !incoming.lyricists.is_empty() {
            self.lyricists = incoming.lyricists.clone();
        }
        if self.lyrics.is_none() && incoming.lyrics.is_some() {
            self.lyrics = incoming.lyrics.clone();
        }
        if self.bpm.is_none() && incoming.bpm.is_some() {
            self.bpm = incoming.bpm;
        }
        if self.comments.is_empty() && !incoming.comments.is_empty() {
            self.comments = incoming.comments.clone();
        }
        if self.url.is_none() && incoming.url.is_some() {
            self.url = incoming.url.clone();
        }
    }
}

#[derive(Debug, Clone)]
pub struct PlayerSnapshot {
    pub bus_name: String,
    pub status: PlaybackStatus,
    pub metadata: Option<TrackMetadata>,
    pub position_us: i64,
    pub volume: Option<f64>,
    pub rate: Option<f64>,
}

impl PlayerSnapshot {
    pub fn is_unity_rate(&self) -> bool {
        self.rate.is_none_or(|r| (r - 1.0).abs() <= 0.015)
    }
}

pub fn is_mpris_bus_name(bus_name: &str) -> bool {
    bus_name.starts_with(MPRIS_PREFIX) && bus_name.len() > MPRIS_PREFIX.len()
}

/// Extract the short player name from a full MPRIS2 bus name
/// (e.g. `org.mpris.MediaPlayer2.firefox.instance_1_23` -> `Some("firefox.instance_1_23")`).
pub fn mpris_short_name(bus_name: &str) -> Option<&str> {
    bus_name
        .strip_prefix(MPRIS_PREFIX)
        .filter(|s| !s.is_empty())
}

/// Extract the base player name from an MPRIS2 bus name or short name, stripping any
/// `org.mpris.MediaPlayer2.` prefix and `.instance...` suffix
/// (e.g. `org.mpris.MediaPlayer2.firefox.instance_1_23` -> `"firefox"`).
pub fn mpris_base_name(name_or_bus: &str) -> &str {
    let trimmed = name_or_bus.trim();
    let short = if trimmed
        .get(..MPRIS_PREFIX.len())
        .is_some_and(|p| p.eq_ignore_ascii_case(MPRIS_PREFIX))
    {
        &trimmed[MPRIS_PREFIX.len()..]
    } else {
        trimmed
    };
    let lower = short.to_ascii_lowercase();
    if let Some(idx) = lower.find(".instance")
        && idx > 0
    {
        return &short[..idx];
    }
    short
}

pub fn matches_mpris_bus_name(bus_name: &str, target_player: &str) -> bool {
    if !is_mpris_bus_name(bus_name) {
        return false;
    }
    let target = target_player.trim().to_ascii_lowercase();
    if target.is_empty() {
        return false;
    }

    let bus_lc = bus_name.to_ascii_lowercase();
    if target.starts_with("org.mpris.mediaplayer2.") {
        return bus_lc == target || bus_lc.starts_with(&format!("{target}."));
    }

    let suffix = &bus_lc[MPRIS_PREFIX.len()..];
    suffix == target || suffix.starts_with(&format!("{target}."))
}

/// Match an MPRIS2 bus name against an allowlist/denylist entry.
/// Matches full bus names, bus prefixes (`org.mpris.MediaPlayer2.firefox`), full short names
/// (`firefox.instance_1_23`), base names (`firefox`), and the trailing reverse-DNS segment
/// (e.g. `amberol` matches `org.mpris.MediaPlayer2.io.bassi.Amberol`), all case-insensitively.
pub fn matches_mpris_filter(bus_name: &str, filter: &str) -> bool {
    if matches_mpris_bus_name(bus_name, filter) {
        return true;
    }
    if !is_mpris_bus_name(bus_name) {
        return false;
    }
    let needle = filter.trim().to_ascii_lowercase();
    if needle.is_empty() || needle.contains('.') {
        return false;
    }
    let base = mpris_base_name(bus_name);
    if base.eq_ignore_ascii_case(&needle) {
        return true;
    }
    base.rsplit_once('.')
        .is_some_and(|(_, tail)| !tail.is_empty() && tail.eq_ignore_ascii_case(&needle))
}

fn unwrap_value<'a>(mut val: &'a Value<'a>) -> &'a Value<'a> {
    while let Value::Value(inner) = val {
        val = inner.as_ref();
    }
    val
}

fn value_as_string(val: &Value<'_>) -> Option<String> {
    match unwrap_value(val) {
        Value::Str(s) => Some(s.as_str().to_string()),
        Value::ObjectPath(p) => Some(p.as_str().to_string()),
        _ => None,
    }
}

fn value_as_string_list(val: &Value<'_>) -> Vec<String> {
    match unwrap_value(val) {
        Value::Array(arr) => arr
            .iter()
            .filter_map(value_as_string)
            .filter(|s| !s.trim().is_empty())
            .collect(),
        other => value_as_string(other)
            .filter(|s| !s.trim().is_empty())
            .into_iter()
            .collect(),
    }
}

fn value_as_u64(val: &Value<'_>) -> Option<u64> {
    match unwrap_value(val) {
        Value::U64(n) => Some(*n),
        Value::I64(n) if *n >= 0 => Some(*n as u64),
        Value::U32(n) => Some(*n as u64),
        Value::I32(n) if *n >= 0 => Some(*n as u64),
        _ => None,
    }
}

fn value_as_i64(val: &Value<'_>) -> Option<i64> {
    match unwrap_value(val) {
        Value::I64(n) => Some(*n),
        Value::U64(n) => i64::try_from(*n).ok(),
        Value::I32(n) => Some(*n as i64),
        Value::U32(n) => Some(*n as i64),
        _ => None,
    }
}

fn value_as_u32(val: &Value<'_>) -> Option<u32> {
    if let Some(n) = value_as_u64(val).and_then(|n| u32::try_from(n).ok()) {
        return Some(n);
    }
    match unwrap_value(val) {
        Value::F64(f) if f.is_finite() && *f >= 0.0 => Some(f.round() as u32),
        _ => None,
    }
}

fn value_as_f64(val: &Value<'_>) -> Option<f64> {
    match unwrap_value(val) {
        Value::F64(f) if f.is_finite() => Some(*f),
        Value::I64(n) => Some(*n as f64),
        Value::U64(n) => Some(*n as f64),
        _ => None,
    }
}

/// Some players (e.g. SONE) join all artists into one `"A, B"` string. Split it only when the
/// album artist is one of the parts, so names like "Dream, Ivory" stay whole.
fn split_joined_artists(artists: Vec<String>, album_artists: &[String]) -> Vec<String> {
    let ([joined], [main]) = (artists.as_slice(), album_artists) else {
        return artists;
    };
    let (joined, main) = (joined.trim(), main.trim());
    let parts = |s: &str| -> Vec<String> {
        s.split(", ")
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty())
            .collect()
    };
    if let Some((head, tail)) = joined.split_at_checked(main.len())
        && !main.is_empty()
        && head.eq_ignore_ascii_case(main)
    {
        return match tail.trim_start().strip_prefix(", ") {
            Some(rest) => std::iter::once(head.to_string())
                .chain(parts(rest))
                .collect(),
            None => artists,
        };
    }
    let split = parts(joined);
    if split.iter().any(|p| p.eq_ignore_ascii_case(main)) {
        split
    } else {
        artists
    }
}

pub fn parse_metadata_map(map: &HashMap<String, OwnedValue>) -> Option<TrackMetadata> {
    let track_id = map
        .get("mpris:trackid")
        .and_then(|v| value_as_string(v))
        .unwrap_or_default();
    let title = map
        .get("xesam:title")
        .and_then(|v| value_as_string(v))
        .unwrap_or_default();
    let artists = map
        .get("xesam:artist")
        .map(|v| value_as_string_list(v))
        .unwrap_or_default();
    let album = map
        .get("xesam:album")
        .and_then(|v| value_as_string(v))
        .unwrap_or_default();
    let album_artists = map
        .get("xesam:albumArtist")
        .map(|v| value_as_string_list(v))
        .unwrap_or_default();
    let artists = split_joined_artists(artists, &album_artists);
    let track_number = map.get("xesam:trackNumber").and_then(|v| value_as_u32(v));
    let disc_number = map.get("xesam:discNumber").and_then(|v| value_as_u32(v));
    let content_created = map
        .get("xesam:contentCreated")
        .and_then(|v| value_as_string(v))
        .filter(|s| !s.trim().is_empty());
    let art_url = map
        .get("mpris:artUrl")
        .and_then(|v| value_as_string(v))
        .filter(|s| !s.trim().is_empty());
    let length_us = map
        .get("mpris:length")
        .and_then(|v| value_as_u64(v))
        .filter(|&len| len < i64::MAX as u64)
        .unwrap_or(0);
    let genres = map
        .get("xesam:genre")
        .map(|v| value_as_string_list(v))
        .unwrap_or_default();
    let composers = map
        .get("xesam:composer")
        .map(|v| value_as_string_list(v))
        .unwrap_or_default();
    let lyricists = map
        .get("xesam:lyricist")
        .map(|v| value_as_string_list(v))
        .unwrap_or_default();
    let lyrics = map
        .get("xesam:asText")
        .and_then(|v| value_as_string(v))
        .filter(|s| !s.trim().is_empty());
    let bpm = map
        .get("xesam:audioBPM")
        .and_then(|v| value_as_u32(v))
        .filter(|&n| n > 0);
    let comments = map
        .get("xesam:comment")
        .map(|v| value_as_string_list(v))
        .unwrap_or_default();
    let url = map
        .get("xesam:url")
        .and_then(|v| value_as_string(v))
        .filter(|s| !s.trim().is_empty());

    if title.trim().is_empty() && track_id.trim().is_empty() {
        return None;
    }

    Some(TrackMetadata {
        track_id,
        title,
        artists,
        album,
        album_artists,
        track_number,
        disc_number,
        content_created,
        art_url,
        length_us,
        genres,
        composers,
        lyricists,
        lyrics,
        bpm,
        comments,
        url,
    })
}

pub async fn list_mpris_players(conn: &Connection) -> Result<Vec<String>> {
    let dbus = zbus::fdo::DBusProxy::new(conn).await?;
    let names = dbus.list_names().await?;
    let mut players: Vec<String> = names
        .into_iter()
        .map(|n| n.to_string())
        .filter(|n| n.starts_with(MPRIS_PREFIX))
        .collect();
    players.sort();
    players.dedup();
    Ok(players)
}

pub async fn find_active_player_bus(
    conn: &Connection,
    target_player: &str,
) -> Result<Option<String>> {
    let players = list_mpris_players(conn).await?;
    let exact_target = if target_player.trim().starts_with(MPRIS_PREFIX) {
        target_player.trim().to_ascii_lowercase()
    } else {
        format!("{MPRIS_PREFIX}{}", target_player.trim()).to_ascii_lowercase()
    };

    if let Some(exact) = players
        .iter()
        .find(|name| name.to_ascii_lowercase() == exact_target)
    {
        return Ok(Some(exact.clone()));
    }

    let candidates: Vec<String> = players
        .into_iter()
        .filter(|name| matches_mpris_bus_name(name, target_player))
        .collect();
    if candidates.len() <= 1 {
        return Ok(candidates.into_iter().next());
    }
    Ok(pick_prefix_match(candidates, |name| async move {
        // a hung player must not stall player discovery; errors count as not playing
        matches!(
            tokio::time::timeout(
                std::time::Duration::from_millis(500),
                query_player_snapshot(conn, &name)
            )
            .await,
            Ok(Ok(snap)) if snap.status == PlaybackStatus::Playing
        )
    })
    .await)
}

/// First candidate for which `is_playing` returns true, else the first candidate.
async fn pick_prefix_match<F, Fut>(candidates: Vec<String>, mut is_playing: F) -> Option<String>
where
    F: FnMut(String) -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let first = candidates.first().cloned();
    for name in candidates {
        if is_playing(name.clone()).await {
            return Some(name);
        }
    }
    first
}

pub async fn resolve_name_owner(conn: &Connection, bus_name: &str) -> Result<String> {
    let dbus = zbus::fdo::DBusProxy::new(conn).await?;
    let name = BusName::try_from(bus_name.to_string())
        .with_context(|| format!("invalid D-Bus name: {bus_name}"))?;
    let owner = dbus.get_name_owner(name).await?;
    Ok(owner.to_string())
}

/// Resolve the Unix PID owning a D-Bus name via `org.freedesktop.DBus.GetConnectionUnixProcessID`.
pub async fn resolve_bus_pid(conn: &Connection, bus_name: &str) -> Result<u32> {
    let dbus = zbus::fdo::DBusProxy::new(conn).await?;
    let name = BusName::try_from(bus_name.to_string())
        .with_context(|| format!("invalid D-Bus name: {bus_name}"))?;
    let pid = dbus
        .get_connection_unix_process_id(name)
        .await
        .with_context(|| format!("failed resolving PID for D-Bus name {bus_name}"))?;
    Ok(pid)
}

fn is_playback_started_change(
    iface: &str,
    changed: &HashMap<String, OwnedValue>,
    invalidated: &[String],
) -> bool {
    if iface != MPRIS_PLAYER_IFACE {
        return false;
    }
    if invalidated.iter().any(|k| k == "PlaybackStatus") {
        return true;
    }
    changed
        .get("PlaybackStatus")
        .and_then(|v| value_as_string(v))
        .is_some_and(|s| PlaybackStatus::from_mpris_str(&s) == PlaybackStatus::Playing)
}

/// Returns `true` when a `PropertiesChanged` signal on `/org/mpris/MediaPlayer2`
/// reports `PlaybackStatus = "Playing"` (or invalidates `PlaybackStatus`) on
/// `org.mpris.MediaPlayer2.Player`.
pub fn is_player_playback_started_signal(msg: &zbus::Message) -> bool {
    msg.body()
        .deserialize::<(String, HashMap<String, OwnedValue>, Vec<String>)>()
        .is_ok_and(|(iface, changed, invalidated)| {
            is_playback_started_change(&iface, &changed, &invalidated)
        })
}

/// Query snapshots for the given MPRIS bus names concurrently (each bounded by a short timeout so
/// a hung player never stalls multi-player discovery), preserving input order.
pub async fn query_players_snapshots(
    conn: &Connection,
    bus_names: &[String],
) -> Vec<PlayerSnapshot> {
    if bus_names.is_empty() {
        return Vec::new();
    }
    let mut join_set = tokio::task::JoinSet::new();
    for (idx, bus) in bus_names.iter().cloned().enumerate() {
        let conn = conn.clone();
        join_set.spawn(async move {
            let snap = tokio::time::timeout(
                std::time::Duration::from_millis(500),
                query_player_snapshot(&conn, &bus),
            )
            .await
            .ok()
            .and_then(Result::ok);
            (idx, snap)
        });
    }
    let mut results: Vec<Option<PlayerSnapshot>> = vec![None; bus_names.len()];
    while let Some(joined) = join_set.join_next().await {
        if let Ok((idx, snap)) = joined {
            results[idx] = snap;
        }
    }
    results.into_iter().flatten().collect()
}

pub async fn query_player_snapshot(conn: &Connection, bus_name: &str) -> Result<PlayerSnapshot> {
    let dest = BusName::try_from(bus_name.to_string())
        .with_context(|| format!("invalid bus name {bus_name}"))?;
    let props = zbus::fdo::PropertiesProxy::builder(conn)
        .destination(dest)?
        .path(MPRIS_PATH)?
        .cache_properties(CacheProperties::No)
        .build()
        .await?;

    let iface = InterfaceName::try_from(MPRIS_PLAYER_IFACE)?;
    let all = props.get_all(iface.clone()).await?;

    let status = all
        .get("PlaybackStatus")
        .and_then(|v| value_as_string(v))
        .map(|s| PlaybackStatus::from_mpris_str(&s))
        .unwrap_or(PlaybackStatus::Stopped);

    let metadata = all
        .get("Metadata")
        .and_then(|v| HashMap::<String, OwnedValue>::try_from(v.clone()).ok())
        .and_then(|map| parse_metadata_map(&map));

    let position_us = match props.get(iface.clone(), "Position").await {
        Ok(val) => value_as_i64(&val).unwrap_or(0),
        Err(_) => all
            .get("Position")
            .and_then(|v| value_as_i64(v))
            .unwrap_or(0),
    };

    let volume = all.get("Volume").and_then(|v| value_as_f64(v));
    let rate = all.get("Rate").and_then(|v| value_as_f64(v));

    Ok(PlayerSnapshot {
        bus_name: bus_name.to_string(),
        status,
        metadata,
        position_us,
        volume,
        rate,
    })
}

/// Pause the player; used before the capture sink goes away so playback does not jump to the
/// default output at full volume.
pub async fn pause_player(conn: &Connection, bus_name: &str) -> Result<()> {
    conn.call_method(
        Some(bus_name),
        MPRIS_PATH,
        Some(MPRIS_PLAYER_IFACE),
        "Pause",
        &(),
    )
    .await?;
    Ok(())
}

pub async fn set_mpris_volume(conn: &Connection, bus_name: &str, volume: f64) -> Result<()> {
    let dest = BusName::try_from(bus_name.to_string())?;
    let props = zbus::fdo::PropertiesProxy::builder(conn)
        .destination(dest)?
        .path(MPRIS_PATH)?
        .cache_properties(CacheProperties::No)
        .build()
        .await?;

    let iface = InterfaceName::try_from(MPRIS_PLAYER_IFACE)?;
    let clamped = volume.clamp(0.0, 1.0);
    props.set(iface, "Volume", Value::F64(clamped)).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn prefix_match_prefers_playing_player() {
        let names = |v: &[&str]| v.iter().map(|n| n.to_string()).collect();
        assert_eq!(
            pick_prefix_match(names(&["a.1", "a.2"]), |n| async move { n == "a.2" })
                .await
                .as_deref(),
            Some("a.2")
        );
        // Short-circuits once a playing player is found instead of querying remaining candidates.
        let mut queried = Vec::new();
        let chosen = pick_prefix_match(names(&["a.1", "a.2"]), |n| {
            queried.push(n.clone());
            async move { n == "a.1" }
        })
        .await;
        assert_eq!(chosen.as_deref(), Some("a.1"));
        assert_eq!(queried, vec!["a.1"]);

        assert_eq!(
            pick_prefix_match(names(&["a.1", "a.2"]), |_| async { false })
                .await
                .as_deref(),
            Some("a.1")
        );
        assert_eq!(
            pick_prefix_match(Vec::new(), |_| async { true }).await,
            None
        );
    }

    #[test]
    fn splits_joined_artists_only_around_the_album_artist() {
        let split = |artist: &str, album_artist: &str| {
            split_joined_artists(vec![artist.to_string()], &[album_artist.to_string()])
        };
        assert_eq!(split("Chetta, Scrim", "Chetta"), ["Chetta", "Scrim"]);
        assert_eq!(
            split("Kamiyada+ , Dutchman", "Kamiyada+"),
            ["Kamiyada+", "Dutchman"]
        );
        assert_eq!(split("Dream, Ivory", "Dream, Ivory"), ["Dream, Ivory"]);
        assert_eq!(
            split("Dream, Ivory, X", "Dream, Ivory"),
            ["Dream, Ivory", "X"]
        );
        assert_eq!(
            split("9TAIL$, NineLives", "NineLives"),
            ["9TAIL$", "NineLives"]
        );
        assert_eq!(
            split("Tyler, The Creator", "Kali Uchis"),
            ["Tyler, The Creator"]
        );
        assert_eq!(split("Bones & Co", "Bones"), ["Bones & Co"]);
        assert_eq!(split("pøøk, A", "pø"), ["pøøk, A"]);
    }

    #[test]
    fn matches_exact_and_instance_mpris_bus_names() {
        assert!(matches_mpris_bus_name(
            "org.mpris.MediaPlayer2.amberol",
            "amberol"
        ));
        assert!(matches_mpris_bus_name(
            "org.mpris.MediaPlayer2.firefox.instance_1_99",
            "firefox"
        ));
        assert!(matches_mpris_bus_name(
            "org.mpris.MediaPlayer2.vlc",
            "org.mpris.MediaPlayer2.vlc"
        ));
        assert!(!matches_mpris_bus_name(
            "org.mpris.MediaPlayer2.chromium",
            "firefox"
        ));
        assert!(!matches_mpris_bus_name("org.freedesktop.DBus", "amberol"));
    }

    #[test]
    fn extracts_short_and_base_mpris_names_and_matches_filters() {
        assert!(is_mpris_bus_name("org.mpris.MediaPlayer2.vlc"));
        assert!(!is_mpris_bus_name("org.mpris.MediaPlayer2."));
        assert!(!is_mpris_bus_name("org.freedesktop.DBus"));

        assert_eq!(
            mpris_short_name("org.mpris.MediaPlayer2.firefox.instance_1_23"),
            Some("firefox.instance_1_23")
        );
        assert_eq!(mpris_short_name("org.mpris.MediaPlayer2.vlc"), Some("vlc"));
        assert_eq!(mpris_short_name("org.freedesktop.DBus"), None);

        assert_eq!(
            mpris_base_name("org.mpris.MediaPlayer2.firefox.instance_1_23"),
            "firefox"
        );
        assert_eq!(mpris_base_name("firefox.instance_1_23"), "firefox");
        assert_eq!(mpris_base_name("chromium.instance12345"), "chromium");
        assert_eq!(
            mpris_base_name("org.mpris.MediaPlayer2.io.bassi.Amberol.instance_1"),
            "io.bassi.Amberol"
        );
        assert_eq!(mpris_base_name("vlc"), "vlc");

        assert!(matches_mpris_filter(
            "org.mpris.MediaPlayer2.firefox.instance_1_23",
            "firefox"
        ));
        assert!(matches_mpris_filter(
            "org.mpris.MediaPlayer2.firefox.instance_1_23",
            "Firefox.instance_1_23"
        ));
        assert!(matches_mpris_filter(
            "org.mpris.MediaPlayer2.firefox.instance_1_23",
            "org.mpris.MediaPlayer2.firefox"
        ));
        assert!(matches_mpris_filter(
            "org.mpris.MediaPlayer2.io.bassi.Amberol",
            "amberol"
        ));
        assert!(matches_mpris_filter(
            "org.mpris.MediaPlayer2.kdeconnect.mpris_abc",
            "kdeconnect"
        ));
        assert!(!matches_mpris_filter(
            "org.mpris.MediaPlayer2.firefox.instance_1_23",
            "firefox.instance_1_99"
        ));
        assert!(!matches_mpris_filter(
            "org.mpris.MediaPlayer2.firefox-esr",
            "firefox"
        ));

        // Multi-byte UTF-8 straddling byte index MPRIS_PREFIX.len() (23) must not panic
        let utf8_name = "aaaaaaaaaaaaaaaaaaaaaaä_player";
        assert_eq!(mpris_base_name(utf8_name), utf8_name);
        let utf8_with_instance = "aaaaaaaaaaaaaaaaaaaaaaä.instance_1";
        assert_eq!(
            mpris_base_name(utf8_with_instance),
            "aaaaaaaaaaaaaaaaaaaaaaä"
        );
    }

    #[test]
    fn playback_started_signal_filter_checks_iface_status_and_invalidation() {
        let mut playing = HashMap::new();
        playing.insert(
            "PlaybackStatus".to_string(),
            Value::from("Playing").try_to_owned().unwrap(),
        );
        let mut paused = HashMap::new();
        paused.insert(
            "PlaybackStatus".to_string(),
            Value::from("Paused").try_to_owned().unwrap(),
        );
        let mut metadata_only = HashMap::new();
        metadata_only.insert(
            "Metadata".to_string(),
            Value::from("anything").try_to_owned().unwrap(),
        );

        assert!(is_playback_started_change(
            MPRIS_PLAYER_IFACE,
            &playing,
            &[]
        ));
        assert!(!is_playback_started_change(
            "org.mpris.MediaPlayer2",
            &playing,
            &[]
        ));
        assert!(!is_playback_started_change(
            MPRIS_PLAYER_IFACE,
            &paused,
            &[]
        ));
        assert!(!is_playback_started_change(
            MPRIS_PLAYER_IFACE,
            &metadata_only,
            &[]
        ));
        assert!(is_playback_started_change(
            MPRIS_PLAYER_IFACE,
            &HashMap::new(),
            &["PlaybackStatus".to_string()]
        ));
    }

    #[test]
    fn parses_mpris_metadata_dict_and_detects_ads() {
        let mut map: HashMap<String, OwnedValue> = HashMap::new();
        map.insert(
            "mpris:trackid".to_string(),
            Value::from("/org/mpris/MediaPlayer2/Track/5uQ7de4OWjcuGRfMm8e6wX")
                .try_to_owned()
                .unwrap(),
        );
        map.insert(
            "xesam:title".to_string(),
            Value::from("Digital Love").try_to_owned().unwrap(),
        );
        map.insert(
            "xesam:artist".to_string(),
            Value::from(vec!["Daft Punk"]).try_to_owned().unwrap(),
        );
        map.insert(
            "xesam:album".to_string(),
            Value::from("Discovery").try_to_owned().unwrap(),
        );
        map.insert(
            "xesam:trackNumber".to_string(),
            Value::I32(3).try_to_owned().unwrap(),
        );
        map.insert(
            "mpris:length".to_string(),
            Value::I64(298_000_000).try_to_owned().unwrap(),
        );

        let meta = parse_metadata_map(&map).unwrap();
        assert_eq!(meta.title, "Digital Love");
        assert_eq!(meta.primary_artist(), "Daft Punk");
        assert_eq!(meta.album, "Discovery");
        assert_eq!(meta.track_number, Some(3));
        assert_eq!(meta.duration_ms(), 298_000);
        assert!(!meta.is_advertisement());

        map.insert(
            "mpris:trackid".to_string(),
            Value::from("/org/mpris/MediaPlayer2/ad/999")
                .try_to_owned()
                .unwrap(),
        );
        let ad_meta = parse_metadata_map(&map).unwrap();
        assert!(ad_meta.is_advertisement());

        // Chromium livestream sentinel (i64::MAX) and u64::MAX normalize to unknown (0).
        for sentinel in [Value::I64(i64::MAX), Value::U64(u64::MAX)] {
            map.insert("mpris:length".to_string(), sentinel.try_to_owned().unwrap());
            let live_meta = parse_metadata_map(&map).unwrap();
            assert_eq!(live_meta.length_us, 0);
        }
    }

    #[test]
    fn parses_extended_xesam_fields_and_merges_missing() {
        let mut map: HashMap<String, OwnedValue> = HashMap::new();
        map.insert(
            "mpris:trackid".to_string(),
            Value::from("/org/player/track/42").try_to_owned().unwrap(),
        );
        map.insert(
            "xesam:title".to_string(),
            Value::from("Around the World").try_to_owned().unwrap(),
        );
        map.insert(
            "xesam:genre".to_string(),
            Value::from(vec!["House", "Electronic"])
                .try_to_owned()
                .unwrap(),
        );
        map.insert(
            "xesam:composer".to_string(),
            Value::from(vec!["Thomas Bangalter", "Guy-Manuel de Homem-Christo"])
                .try_to_owned()
                .unwrap(),
        );
        map.insert(
            "xesam:lyricist".to_string(),
            Value::from(vec!["Daft Punk"]).try_to_owned().unwrap(),
        );
        map.insert(
            "xesam:asText".to_string(),
            Value::from("Around the world, around the world")
                .try_to_owned()
                .unwrap(),
        );
        map.insert(
            "xesam:audioBPM".to_string(),
            Value::I32(121).try_to_owned().unwrap(),
        );
        map.insert(
            "xesam:comment".to_string(),
            Value::from(vec!["Classic track"]).try_to_owned().unwrap(),
        );
        map.insert(
            "xesam:url".to_string(),
            Value::from("https://example.org/track/42")
                .try_to_owned()
                .unwrap(),
        );

        let full = parse_metadata_map(&map).unwrap();
        assert_eq!(full.genres, vec!["House", "Electronic"]);
        assert_eq!(full.composers.len(), 2);
        assert_eq!(full.lyricists, vec!["Daft Punk"]);
        assert_eq!(
            full.lyrics.as_deref(),
            Some("Around the world, around the world")
        );
        assert_eq!(full.bpm, Some(121));
        assert_eq!(full.comments, vec!["Classic track"]);
        assert_eq!(full.url.as_deref(), Some("https://example.org/track/42"));

        let mut partial = TrackMetadata {
            track_id: "/org/player/track/42".to_string(),
            title: "Around the World".to_string(),
            ..Default::default()
        };
        partial.merge_missing(&full);
        assert_eq!(partial.genres, full.genres);
        assert_eq!(partial.bpm, Some(121));
        assert_eq!(partial.url, full.url);
    }

    #[test]
    fn validates_unity_playback_rate() {
        let mut snap = PlayerSnapshot {
            bus_name: "org.mpris.MediaPlayer2.player".to_string(),
            status: PlaybackStatus::Playing,
            metadata: None,
            position_us: 0,
            volume: Some(1.0),
            rate: None,
        };
        assert!(snap.is_unity_rate());
        snap.rate = Some(1.0);
        assert!(snap.is_unity_rate());
        snap.rate = Some(1.5);
        assert!(!snap.is_unity_rate());
    }

    #[test]
    fn formats_unix_timestamps_and_builds_manual_fallback_metadata() {
        assert_eq!(
            format_unix_timestamp(0),
            ("1970-01-01".to_string(), "1970-01-01 00-00-00".to_string())
        );
        // 2023-11-14 22:13:20 UTC
        assert_eq!(
            format_unix_timestamp(1_700_000_000),
            ("2023-11-14".to_string(), "2023-11-14 22-13-20".to_string())
        );
        // Leap day: 2024-02-29 12:34:56 UTC
        assert_eq!(
            format_unix_timestamp(1_709_210_096),
            ("2024-02-29".to_string(), "2024-02-29 12-34-56".to_string())
        );

        let meta = TrackMetadata::manual_fallback("  Blue Yeti  ", 1_700_000_000);
        assert_eq!(meta.track_id, "manual:1700000000");
        assert_eq!(meta.title, "Blue Yeti 2023-11-14 22-13-20");
        assert_eq!(meta.artists, vec!["Blue Yeti"]);
        assert_eq!(meta.album, "Manual Recordings");
        assert_eq!(meta.content_created.as_deref(), Some("2023-11-14"));

        let blank = TrackMetadata::manual_fallback("   ", 0);
        assert_eq!(blank.primary_artist(), "Recording");
        assert_eq!(blank.title, "Recording 1970-01-01 00-00-00");
    }
}

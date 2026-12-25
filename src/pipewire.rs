use std::borrow::Borrow;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::audio::{BitExactStatus, PcmSpec, SampleFormat, pack_s32le_to_s24le};
use crate::config::VirtualSinkConfig;

pub const RECORDER_ROLE_PROP: &str = "pipewire_recorder.role";
pub const CAPTURE_SINK_ROLE: &str = "capture-sink";
pub const LOOPBACK_PLAYBACK_ROLE: &str = "loopback-playback";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeState {
    Running,
    Idle,
    Suspended,
    Creating,
    Error,
    #[default]
    Unknown,
}

impl NodeState {
    pub fn from_pw_state(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "running" => Self::Running,
            "idle" => Self::Idle,
            "suspended" => Self::Suspended,
            "creating" => Self::Creating,
            "error" => Self::Error,
            _ => Self::Unknown,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Idle => "idle",
            Self::Suspended => "suspended",
            Self::Creating => "creating",
            Self::Error => "error",
            Self::Unknown => "unknown",
        }
    }
}

impl fmt::Display for NodeState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PipeWireNode {
    pub id: u32,
    pub serial: u32,
    pub node_name: String,
    pub app_name: String,
    pub binary_name: String,
    pub media_name: String,
    pub media_class: String,
    pub pid: Option<u32>,
    pub state: NodeState,
    pub native_rate: Option<u32>,
    pub native_channels: Option<u16>,
    pub native_format: Option<String>,
    pub channel_positions: Vec<String>,
    pub channel_volumes: Vec<f64>,
    pub mute: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PipeWireClockInfo {
    pub rate: Option<u32>,
    pub allowed_rates: Vec<u32>,
    pub force_rate: Option<u32>,
}

impl PipeWireClockInfo {
    pub fn effective_rate(&self) -> Option<u32> {
        self.force_rate
            .filter(|&r| r > 0)
            .or_else(|| self.rate.filter(|&r| r > 0))
    }

    pub fn allows_rate(&self, target_rate: u32) -> bool {
        if let Some(forced) = self.force_rate.filter(|&r| r > 0) {
            return forced == target_rate;
        }
        if !self.allowed_rates.is_empty() {
            return self.allowed_rates.contains(&target_rate);
        }
        self.rate == Some(target_rate)
    }

    pub fn display_summary(&self) -> String {
        let rate = self
            .rate
            .map(|r| format!("{r} Hz"))
            .unwrap_or_else(|| "unknown".to_string());
        let allowed = if self.allowed_rates.is_empty() {
            "none".to_string()
        } else {
            let parts: Vec<String> = self.allowed_rates.iter().map(u32::to_string).collect();
            format!("[{}]", parts.join(", "))
        };
        let force = self
            .force_rate
            .filter(|&r| r > 0)
            .map(|r| format!("{r} Hz"))
            .unwrap_or_else(|| "none".to_string());
        format!("rate={rate}, allowed={allowed}, force={force}")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PipeWirePort {
    pub id: u32,
    pub node_id: u32,
    pub direction: String,
    pub is_monitor: bool,
    pub channel: String,
    pub port_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipeWireLink {
    pub id: u32,
    pub output_node_id: u32,
    pub output_port_id: u32,
    pub input_node_id: u32,
    pub input_port_id: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChannelSource {
    pub target: String,
    pub node_id: u32,
    pub serial: u32,
    pub display_name: String,
    pub media_class: String,
    pub channel_indices: Vec<u16>,
    pub channel_names: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct PwGraphSnapshot {
    pub nodes: Vec<PipeWireNode>,
    pub sinks: Vec<PipeWireSink>,
    pub sink_owner_pids: HashMap<u32, u32>,
    pub loopbacks: Vec<PipeWireNode>,
    pub ports: Vec<PipeWirePort>,
    pub links: Vec<PipeWireLink>,
    pub clock: PipeWireClockInfo,
}

pub type PipeWireSnapshot = PwGraphSnapshot;

impl PwGraphSnapshot {
    pub fn from_json(json: &str) -> Result<Self> {
        let objects: Vec<RawPwObject> =
            serde_json::from_str(json).context("failed to parse pw-dump JSON output")?;
        Ok(Self::from_objects(objects.iter()))
    }

    pub(crate) fn from_objects<'a>(objects: impl IntoIterator<Item = &'a RawPwObject>) -> Self {
        let mut refs: Vec<&RawPwObject> = objects.into_iter().collect();
        refs.sort_by_key(|obj| obj.id);

        let nodes = parse_nodes_from_objects(&refs);
        let sinks_with_pid = parse_sinks_with_pid(&refs);
        let mut sinks = Vec::with_capacity(sinks_with_pid.len());
        let mut sink_owner_pids = HashMap::new();
        for (sink, pid) in sinks_with_pid {
            if let Some(pid) = pid {
                sink_owner_pids.insert(sink.id, pid);
            }
            sinks.push(sink);
        }
        let loopbacks = parse_loopback_playbacks_from_objects(&refs);
        let ports = parse_ports_from_objects(&refs);
        let links = parse_links_from_objects(&refs);
        let clock = parse_clock_from_objects(&refs);

        Self {
            nodes,
            sinks,
            sink_owner_pids,
            loopbacks,
            ports,
            links,
            clock,
        }
    }

    pub async fn fetch_once() -> Result<Self> {
        let stdout = run_pw_dump().await?;
        Self::from_json(&stdout)
    }

    pub fn find_sink_by_name(&self, sink_name: &str) -> Option<PipeWireSink> {
        self.find_sink_by_name_for_owner(sink_name, None)
    }

    pub fn find_sink_by_name_for_owner(
        &self,
        sink_name: &str,
        owner_pid: Option<u32>,
    ) -> Option<PipeWireSink> {
        self.sinks
            .iter()
            .find(|s| {
                s.node_name == sink_name
                    && owner_pid.is_none_or(|p| self.sink_owner_pids.get(&s.id).copied() == Some(p))
            })
            .cloned()
    }

    pub fn find_loopback_by_name(&self, node_name: &str) -> Option<PipeWireNode> {
        self.loopbacks
            .iter()
            .find(|n| n.node_name == node_name)
            .cloned()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PipeWireSink {
    pub id: u32,
    pub serial: u32,
    pub node_name: String,
    pub description: String,
    pub channel_volumes: Vec<f64>,
    pub mute: bool,
    pub recorder_role: Option<String>,
}

impl PipeWireSink {
    pub fn display_volume(&self) -> String {
        format_volume(&self.channel_volumes, self.mute)
    }
}

fn format_volume(channel_volumes: &[f64], mute: bool) -> String {
    if mute {
        return "MUTED".to_string();
    }
    if channel_volumes.is_empty() {
        return "unknown (assuming 100%)".to_string();
    }
    let avg = channel_volumes.iter().sum::<f64>() / channel_volumes.len() as f64;
    format!("{:.0}%", avg * 100.0)
}

impl PipeWireNode {
    pub fn is_app_stream(&self) -> bool {
        self.media_class == "Stream/Output/Audio"
    }

    pub fn is_input_source(&self) -> bool {
        self.media_class.starts_with("Audio/Source")
    }

    pub fn display_name(&self) -> &str {
        [
            self.app_name.as_str(),
            self.media_name.as_str(),
            self.node_name.as_str(),
            self.binary_name.as_str(),
        ]
        .into_iter()
        .find(|s| !s.trim().is_empty())
        .unwrap_or("")
    }

    pub fn is_unity_volume(&self) -> bool {
        !self.mute
            && (self.channel_volumes.is_empty()
                || self
                    .channel_volumes
                    .iter()
                    .all(|&v| (v - 1.0).abs() <= 0.015))
    }

    pub fn display_volume(&self) -> String {
        format_volume(&self.channel_volumes, self.mute)
    }

    pub fn display_format(&self) -> String {
        let mut parts = Vec::new();
        if let Some(rate) = self.native_rate {
            if rate % 1000 == 0 {
                parts.push(format!("{} kHz", rate / 1000));
            } else {
                parts.push(format!("{:.1} kHz", rate as f64 / 1000.0));
            }
        }
        if let Some(ch) = self.native_channels {
            parts.push(format!("{ch}ch"));
        }
        if let Some(ref fmt) = self.native_format {
            parts.push(fmt.clone());
        }
        if parts.is_empty() {
            "unknown".to_string()
        } else {
            parts.join(" / ")
        }
    }
}

/// Evaluate whether capturing `node` with `capture_spec` under PipeWire `clock` is bit-exact.
/// Returns the status and an optional actionable remediation hint when not `Verified`.
pub fn evaluate_bit_exact_status(
    node: &PipeWireNode,
    capture_spec: &PcmSpec,
    clock: &PipeWireClockInfo,
) -> (BitExactStatus, Option<String>) {
    let Some(source_rate) = node.native_rate.filter(|&r| r > 0) else {
        return (
            BitExactStatus::Unverified,
            Some(
                "Source stream sample rate is not reported by PipeWire; bit-exactness cannot be verified."
                    .to_string(),
            ),
        );
    };

    if capture_spec.sample_rate != source_rate {
        return (
            BitExactStatus::ClockResampled {
                source_rate,
                graph_rate: capture_spec.sample_rate,
            },
            Some(format!(
                "Capture sample rate ({} Hz) differs from source rate ({source_rate} Hz). Set stream.sample_rate to \"auto\" or {source_rate}.",
                capture_spec.sample_rate
            )),
        );
    }

    if let Some(forced) = clock.force_rate.filter(|&r| r > 0) {
        if forced != source_rate {
            return (
                BitExactStatus::ClockResampled {
                    source_rate,
                    graph_rate: forced,
                },
                Some(format!(
                    "PipeWire clock.force-rate is locked to {forced} Hz while source is {source_rate} Hz. Clear it with `pw-metadata -n settings 0 clock.force-rate 0` or add {source_rate} to default.clock.allowed-rates."
                )),
            );
        }
    } else if !clock.allowed_rates.is_empty() {
        if !clock.allowed_rates.contains(&source_rate) && clock.rate != Some(source_rate) {
            let graph_rate = clock.rate.unwrap_or(clock.allowed_rates[0]);
            return (
                BitExactStatus::ClockResampled {
                    source_rate,
                    graph_rate,
                },
                Some(format!(
                    "Source rate ({source_rate} Hz) is not in PipeWire default.clock.allowed-rates ({:?}); graph resamples to {graph_rate} Hz. Add {source_rate} to default.clock.allowed-rates in PipeWire config (or enable stream.bit_exact.match_clock_rate).",
                    clock.allowed_rates
                )),
            );
        }
    } else if let Some(graph_rate) = clock.rate.filter(|&r| r > 0) {
        if graph_rate != source_rate {
            return (
                BitExactStatus::ClockResampled {
                    source_rate,
                    graph_rate,
                },
                Some(format!(
                    "PipeWire graph clock is fixed at {graph_rate} Hz while source is {source_rate} Hz. Add {source_rate} to default.clock.allowed-rates in PipeWire config (or enable stream.bit_exact.match_clock_rate)."
                )),
            );
        }
    } else {
        return (
            BitExactStatus::Unverified,
            Some(
                "PipeWire graph clock rate is unavailable; bit-exactness cannot be verified."
                    .to_string(),
            ),
        );
    }

    let Some(source_channels) = node.native_channels.filter(|&c| c > 0) else {
        return (
            BitExactStatus::Unverified,
            Some(
                "Source stream channel count is not reported by PipeWire; bit-exactness cannot be verified."
                    .to_string(),
            ),
        );
    };

    if capture_spec.channels != source_channels {
        return (
            BitExactStatus::ChannelCountChanged {
                source_channels,
                capture_channels: capture_spec.channels,
            },
            Some(format!(
                "Capture channel count ({}) differs from source ({source_channels}). Set stream.channels to \"auto\" or {source_channels}.",
                capture_spec.channels
            )),
        );
    }

    let Some(ref raw_fmt) = node.native_format else {
        return (
            BitExactStatus::Unverified,
            Some(
                "Source stream sample format is not reported by PipeWire; bit-exactness cannot be verified."
                    .to_string(),
            ),
        );
    };

    let Some(source_fmt) = SampleFormat::from_pw_dump_format(raw_fmt) else {
        return (
            BitExactStatus::Unverified,
            Some(format!(
                "Unrecognized PipeWire source format '{raw_fmt}'; bit-exactness cannot be verified."
            )),
        );
    };

    if capture_spec.format.effective_bits() < source_fmt.effective_bits() {
        return (
            BitExactStatus::BitDepthReduced {
                source_format: raw_fmt.clone(),
                capture_format: capture_spec.format,
            },
            Some(format!(
                "Capture format ({}) reduces bit depth from source format ({raw_fmt}). Set stream.bit_depth to \"auto\" or a matching bit depth.",
                capture_spec.format
            )),
        );
    }

    (BitExactStatus::Verified, None)
}

#[derive(Debug, Clone, Default)]
enum RawPwInfoField {
    #[default]
    Absent,
    Null,
    Present(Box<RawPwInfo>),
}

impl RawPwInfoField {
    fn as_ref(&self) -> Option<&RawPwInfo> {
        match self {
            Self::Present(info) => Some(info),
            Self::Absent | Self::Null => None,
        }
    }
}

fn deserialize_raw_pw_info<'de, D>(deserializer: D) -> std::result::Result<RawPwInfoField, D::Error>
where
    D: serde::Deserializer<'de>,
{
    match Option::<RawPwInfo>::deserialize(deserializer)? {
        Some(info) => Ok(RawPwInfoField::Present(Box::new(info))),
        None => Ok(RawPwInfoField::Null),
    }
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct RawPwObject {
    id: u32,
    #[serde(rename = "type")]
    obj_type: Option<String>,
    props: Option<serde_json::Value>,
    metadata: Option<Vec<RawPwMetadataEntry>>,
    #[serde(default, deserialize_with = "deserialize_raw_pw_info")]
    info: RawPwInfoField,
}

#[derive(Debug, Clone, Deserialize)]
struct RawPwMetadataEntry {
    #[serde(default)]
    subject: u32,
    key: Option<String>,
    value: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Deserialize)]
struct RawPwInfo {
    state: Option<String>,
    direction: Option<String>,
    #[serde(rename = "output-node-id")]
    output_node_id: Option<u32>,
    #[serde(rename = "output-port-id")]
    output_port_id: Option<u32>,
    #[serde(rename = "input-node-id")]
    input_node_id: Option<u32>,
    #[serde(rename = "input-port-id")]
    input_port_id: Option<u32>,
    props: Option<serde_json::Value>,
    params: Option<RawPwParams>,
}

#[derive(Debug, Clone, Deserialize)]
struct RawPwParams {
    #[serde(rename = "Props")]
    props: Option<Vec<serde_json::Value>>,
    #[serde(rename = "Format")]
    format: Option<Vec<serde_json::Value>>,
}

fn json_str(map: &serde_json::Value, key: &str) -> String {
    map.get(key)
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string()
}

fn json_nonempty_str(map: &serde_json::Value, key: &str) -> Option<String> {
    map.get(key)
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn value_as_u32(val: &serde_json::Value) -> Option<u32> {
    if let Some(n) = val.as_u64() {
        u32::try_from(n).ok()
    } else if let Some(s) = val.as_str() {
        s.trim().parse::<u32>().ok()
    } else {
        None
    }
}

fn json_u32(map: &serde_json::Value, key: &str) -> Option<u32> {
    value_as_u32(map.get(key)?)
}

fn json_u16(map: &serde_json::Value, key: &str) -> Option<u16> {
    json_u32(map, key).and_then(|n| u16::try_from(n).ok())
}

fn json_bool(map: &serde_json::Value, key: &str) -> bool {
    match map.get(key) {
        Some(serde_json::Value::Bool(b)) => *b,
        Some(serde_json::Value::String(s)) => {
            matches!(s.trim().to_ascii_lowercase().as_str(), "true" | "1" | "yes")
        }
        Some(serde_json::Value::Number(n)) => n.as_u64().is_some_and(|v| v != 0),
        _ => false,
    }
}

fn normalize_port_direction(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "out" | "output" => Some("out"),
        "in" | "input" => Some("in"),
        _ => None,
    }
}

fn parse_node_rate_value(val: &serde_json::Value) -> Option<u32> {
    if let Some(n) = val.as_u64() {
        return u32::try_from(n).ok().filter(|&r| r > 0);
    }
    let s = val.as_str()?.trim();
    if let Some((num_s, denom_s)) = s.split_once('/') {
        let num: u32 = num_s.trim().parse().ok()?;
        let denom: u32 = denom_s.trim().parse().ok()?;
        if num == 0 || denom == 0 {
            return None;
        }
        return Some(denom / num).filter(|&r| r > 0);
    }
    s.parse::<u32>().ok().filter(|&r| r > 0)
}

fn parse_rate_list(val: &serde_json::Value) -> Vec<u32> {
    if let Some(arr) = val.as_array() {
        return arr
            .iter()
            .filter_map(value_as_u32)
            .filter(|&r| r > 0)
            .collect();
    }
    if let Some(s) = val.as_str() {
        if let Ok(parsed) = serde_json::from_str::<Vec<u32>>(s) {
            return parsed.into_iter().filter(|&r| r > 0).collect();
        }
        return s
            .trim()
            .trim_start_matches('[')
            .trim_end_matches(']')
            .split(|c: char| c == ',' || c.is_whitespace())
            .filter_map(|tok| tok.trim().parse::<u32>().ok())
            .filter(|&r| r > 0)
            .collect();
    }
    Vec::new()
}

fn parse_position_list(val: &serde_json::Value) -> Vec<String> {
    if let Some(arr) = val.as_array() {
        return arr
            .iter()
            .filter_map(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
    }
    if let Some(s) = val.as_str() {
        if let Ok(parsed) = serde_json::from_str::<Vec<String>>(s) {
            return parsed
                .into_iter()
                .map(|p| p.trim().to_string())
                .filter(|p| !p.is_empty())
                .collect();
        }
        return s
            .trim()
            .trim_start_matches('[')
            .trim_end_matches(']')
            .split(|c: char| c == ',' || c.is_whitespace())
            .map(|tok| tok.trim().trim_matches('"').trim_matches('\''))
            .filter(|tok| !tok.is_empty())
            .map(str::to_string)
            .collect();
    }
    Vec::new()
}

struct ExtractedAudioFormat {
    rate: Option<u32>,
    channels: Option<u16>,
    format: Option<String>,
    positions: Vec<String>,
}

fn parse_format_entry(entry: &serde_json::Value) -> Option<ExtractedAudioFormat> {
    if let Some(mt) = entry.get("mediaType").and_then(|v| v.as_str())
        && !mt.eq_ignore_ascii_case("audio")
    {
        return None;
    }
    if let Some(ms) = entry.get("mediaSubtype").and_then(|v| v.as_str())
        && !ms.eq_ignore_ascii_case("raw")
    {
        return None;
    }
    Some(ExtractedAudioFormat {
        rate: json_u32(entry, "rate").filter(|&r| r > 0),
        channels: json_u16(entry, "channels").filter(|&c| c > 0),
        format: json_nonempty_str(entry, "format"),
        positions: entry
            .get("position")
            .map(parse_position_list)
            .unwrap_or_default(),
    })
}

fn extract_audio_format(
    params: Option<&RawPwParams>,
    props: &serde_json::Value,
) -> ExtractedAudioFormat {
    let entries: Vec<ExtractedAudioFormat> = params
        .and_then(|p| p.format.as_deref())
        .map(|raw| raw.iter().filter_map(parse_format_entry).collect())
        .unwrap_or_default();

    // Prefer the first non-F32P raw audio entry as a whole (client stream's native rate/format/channels)
    // over PipeWire's internal F32P graph/DSP port format, then fill any still-missing fields.
    let preferred_idx = entries
        .iter()
        .position(|e| {
            e.format
                .as_deref()
                .is_some_and(|f| !f.eq_ignore_ascii_case("F32P"))
        })
        .unwrap_or(0);

    let mut rate: Option<u32> = None;
    let mut channels: Option<u16> = None;
    let mut format: Option<String> = None;
    let mut positions: Vec<String> = Vec::new();

    for entry in entries.get(preferred_idx).into_iter().chain(
        entries
            .iter()
            .enumerate()
            .filter_map(|(i, e)| (i != preferred_idx).then_some(e)),
    ) {
        if rate.is_none() {
            rate = entry.rate;
        }
        if channels.is_none() {
            channels = entry.channels;
        }
        if format.is_none() {
            format = entry.format.clone();
        }
        if positions.is_empty() && !entry.positions.is_empty() {
            positions = entry.positions.clone();
        }
    }

    if rate.is_none() {
        rate = json_u32(props, "audio.rate")
            .filter(|&r| r > 0)
            .or_else(|| props.get("node.rate").and_then(parse_node_rate_value));
    }
    if channels.is_none() {
        channels = json_u16(props, "audio.channels").filter(|&c| c > 0);
    }
    if format.is_none() {
        format = json_nonempty_str(props, "audio.format");
    }
    if positions.is_empty()
        && let Some(pos_val) = props.get("audio.position")
    {
        positions = parse_position_list(pos_val);
    }
    if channels.is_none() && !positions.is_empty() {
        channels = u16::try_from(positions.len()).ok();
    }

    ExtractedAudioFormat {
        rate,
        channels,
        format,
        positions,
    }
}

fn extract_volume_and_mute(params: Option<&RawPwParams>) -> (Vec<f64>, bool) {
    let mut channel_volumes = Vec::new();
    let mut mute = false;

    if let Some(entries) = params.and_then(|p| p.props.as_deref()) {
        for entry in entries {
            if let Some(m) = entry.get("mute").and_then(|v| v.as_bool()) {
                mute = m;
            }
            if let Some(vols) = entry.get("channelVolumes").and_then(|v| v.as_array()) {
                let parsed: Vec<f64> = vols.iter().filter_map(|v| v.as_f64()).collect();
                if !parsed.is_empty() {
                    channel_volumes = parsed;
                }
            }
        }
    }

    (channel_volumes, mute)
}

fn parse_clock_from_objects<T: Borrow<RawPwObject>>(objects: &[T]) -> PipeWireClockInfo {
    let mut clock = PipeWireClockInfo::default();
    let mut seen_settings_allowed = false;
    let mut fallback_rate: Option<u32> = None;
    let mut fallback_allowed: Vec<u32> = Vec::new();

    for item in objects {
        let obj = item.borrow();
        match obj.obj_type.as_deref() {
            Some("PipeWire:Interface:Metadata") => {
                if !is_settings_metadata(obj) {
                    continue;
                }
                if let Some(ref entries) = obj.metadata {
                    for entry in entries {
                        if entry.subject != 0 {
                            continue;
                        }
                        let Some(ref key) = entry.key else { continue };
                        let Some(ref val) = entry.value else { continue };
                        match key.as_str() {
                            "clock.rate" => {
                                clock.rate = value_as_u32(val).filter(|&r| r > 0);
                            }
                            "clock.force-rate" => {
                                clock.force_rate = value_as_u32(val).filter(|&r| r > 0);
                            }
                            "clock.allowed-rates" => {
                                seen_settings_allowed = true;
                                clock.allowed_rates = parse_rate_list(val);
                            }
                            _ => {}
                        }
                    }
                }
            }
            Some("PipeWire:Interface:Core") => {
                if let Some(props) = obj.info.as_ref().and_then(|i| i.props.as_ref()) {
                    if fallback_rate.is_none() {
                        fallback_rate = json_u32(props, "default.clock.rate").filter(|&r| r > 0);
                    }
                    if fallback_allowed.is_empty()
                        && let Some(val) = props.get("default.clock.allowed-rates")
                    {
                        fallback_allowed = parse_rate_list(val);
                    }
                }
            }
            _ => {}
        }
    }

    if clock.rate.is_none() {
        clock.rate = fallback_rate;
    }
    if !seen_settings_allowed && clock.allowed_rates.is_empty() {
        clock.allowed_rates = fallback_allowed;
    }

    clock
}

/// `(id, info, props)` of every node object that carries info props.
fn node_objects<'a, T: Borrow<RawPwObject> + 'a>(
    objects: &'a [T],
) -> impl Iterator<Item = (u32, &'a RawPwInfo, &'a serde_json::Value)> {
    objects.iter().filter_map(|item| {
        let obj = item.borrow();
        if obj
            .obj_type
            .as_deref()
            .is_some_and(|ty| ty != "PipeWire:Interface:Node")
        {
            return None;
        }
        let info = obj.info.as_ref()?;
        let props = info.props.as_ref()?;
        Some((obj.id, info, props))
    })
}

fn build_node(
    id: u32,
    info: &RawPwInfo,
    props: &serde_json::Value,
    clients: &HashMap<u32, u32>,
) -> PipeWireNode {
    let media_class = json_str(props, "media.class");
    let serial = json_u32(props, "object.serial").unwrap_or(id);
    let node_name = json_str(props, "node.name");
    let mut app_name = json_str(props, "application.name");
    if app_name.trim().is_empty() && media_class != "Stream/Output/Audio" {
        let desc = json_str(props, "node.description");
        let nick = json_str(props, "node.nick");
        app_name = if !desc.trim().is_empty() {
            desc
        } else if !nick.trim().is_empty() {
            nick
        } else {
            node_name.clone()
        };
    }
    let binary_name = json_str(props, "application.process.binary");
    let media_name = json_str(props, "media.name");
    let pid = node_owner_pid(props, clients).filter(|&p| p > 0);
    let state = info
        .state
        .as_deref()
        .map(NodeState::from_pw_state)
        .unwrap_or(NodeState::Unknown);
    let extracted = extract_audio_format(info.params.as_ref(), props);
    let (channel_volumes, mute) = extract_volume_and_mute(info.params.as_ref());

    PipeWireNode {
        id,
        serial,
        node_name,
        app_name,
        binary_name,
        media_name,
        media_class,
        pid,
        state,
        native_rate: extracted.rate,
        native_channels: extracted.channels,
        native_format: extracted.format,
        channel_positions: extracted.positions,
        channel_volumes,
        mute,
    }
}

fn parse_nodes_from_objects<T: Borrow<RawPwObject>>(objects: &[T]) -> Vec<PipeWireNode> {
    let clients = client_pids(objects);
    node_objects(objects)
        .filter(|(_, _, props)| {
            let role = json_str(props, RECORDER_ROLE_PROP);
            match json_str(props, "media.class").as_str() {
                // Never treat our own virtual-sink loopback playback stream as a recordable app stream
                "Stream/Output/Audio" => role != LOOPBACK_PLAYBACK_ROLE,
                // Never treat our own virtual capture sink as a recordable output device
                "Audio/Sink" => role != CAPTURE_SINK_ROLE,
                "Audio/Source" | "Audio/Source/Virtual" => true,
                _ => false,
            }
        })
        .map(|(id, info, props)| build_node(id, info, props, &clients))
        .collect()
}

fn parse_ports_from_objects<T: Borrow<RawPwObject>>(objects: &[T]) -> Vec<PipeWirePort> {
    let mut ports = Vec::new();
    for item in objects {
        let obj = item.borrow();
        if obj.obj_type.as_deref() != Some("PipeWire:Interface:Port") {
            continue;
        }
        let Some(info) = obj.info.as_ref() else {
            continue;
        };
        let Some(ref props) = info.props else {
            continue;
        };

        // Ignore non-audio (MIDI/video) and control ports
        if json_bool(props, "port.control") {
            continue;
        }
        if let Some(dsp) = json_nonempty_str(props, "format.dsp") {
            let dsp_lc = dsp.to_ascii_lowercase();
            if dsp_lc.contains("midi") || dsp_lc.contains("video") {
                continue;
            }
        }

        let Some(node_id) = json_u32(props, "node.id") else {
            continue;
        };
        let direction = json_nonempty_str(props, "port.direction")
            .as_deref()
            .and_then(normalize_port_direction)
            .or_else(|| info.direction.as_deref().and_then(normalize_port_direction));
        let Some(direction) = direction else {
            continue;
        };

        let is_monitor = json_bool(props, "port.monitor");
        let channel = json_str(props, "audio.channel").trim().to_string();
        let port_name = json_str(props, "port.name").trim().to_string();

        ports.push(PipeWirePort {
            id: obj.id,
            node_id,
            direction: direction.to_string(),
            is_monitor,
            channel,
            port_name,
        });
    }
    ports
}

fn parse_links_from_objects<T: Borrow<RawPwObject>>(objects: &[T]) -> Vec<PipeWireLink> {
    let mut links = Vec::new();
    for item in objects {
        let obj = item.borrow();
        if obj.obj_type.as_deref() != Some("PipeWire:Interface:Link") {
            continue;
        }
        let Some(info) = obj.info.as_ref() else {
            continue;
        };
        let (Some(out_node), Some(out_port), Some(in_node), Some(in_port)) = (
            info.output_node_id,
            info.output_port_id,
            info.input_node_id,
            info.input_port_id,
        ) else {
            continue;
        };
        links.push(PipeWireLink {
            id: obj.id,
            output_node_id: out_node,
            output_port_id: out_port,
            input_node_id: in_node,
            input_port_id: in_port,
        });
    }
    links
}

fn find_node_id_by_name_in_objects(objects: &[RawPwObject], node_name: &str) -> Option<u32> {
    for obj in objects {
        if obj.obj_type.as_deref() != Some("PipeWire:Interface:Node") {
            continue;
        }
        let Some(props) = obj.info.as_ref().and_then(|i| i.props.as_ref()) else {
            continue;
        };
        if json_str(props, "node.name") == node_name {
            return Some(obj.id);
        }
    }
    None
}

fn is_unknown_channel_label(label: &str) -> bool {
    let trimmed = label.trim();
    trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("UNK")
        || trimmed.eq_ignore_ascii_case("UNKNOWN")
        || trimmed.eq_ignore_ascii_case("NA")
}

pub fn effective_port_channel_label(port: &PipeWirePort) -> String {
    let ch = port.channel.trim();
    if !is_unknown_channel_label(ch) {
        return ch.to_ascii_uppercase();
    }
    if let Some((_, suffix)) = port.port_name.rsplit_once('_') {
        let s = suffix.trim();
        if !is_unknown_channel_label(s) {
            return s.to_ascii_uppercase();
        }
    }
    if !port.port_name.trim().is_empty() {
        return port.port_name.trim().to_string();
    }
    format!("CH{}", port.id)
}

pub fn channel_sort_key(channel: &str, port_name: &str, port_id: u32) -> (u8, u32, String, u32) {
    let upper = channel.trim().to_ascii_uppercase();
    let standard_rank = match upper.as_str() {
        "FL" => Some(0),
        "FR" => Some(1),
        "FC" => Some(2),
        "LFE" => Some(3),
        "RL" | "BL" => Some(4),
        "RR" | "BR" => Some(5),
        "FLC" => Some(6),
        "FRC" => Some(7),
        "RC" | "BC" => Some(8),
        "SL" => Some(9),
        "SR" => Some(10),
        "TC" => Some(11),
        "TFL" => Some(12),
        "TFC" => Some(13),
        "TFR" => Some(14),
        "TRL" | "TBL" => Some(15),
        "TRC" | "TBC" => Some(16),
        "TRR" | "TBR" => Some(17),
        "MONO" => Some(18),
        _ => None,
    };
    if let Some(rank) = standard_rank {
        return (0, rank, port_name.to_ascii_lowercase(), port_id);
    }
    if let Some(rest) = upper.strip_prefix("AUX")
        && let Ok(num) = rest.parse::<u32>()
    {
        return (1, num, port_name.to_ascii_lowercase(), port_id);
    }
    if let Ok(num) = upper.parse::<u32>() {
        return (2, num, port_name.to_ascii_lowercase(), port_id);
    }
    if let Some(rest) = upper.strip_prefix("CH")
        && let Ok(num) = rest.parse::<u32>()
    {
        return (3, num, port_name.to_ascii_lowercase(), port_id);
    }
    (4, port_id, port_name.to_ascii_lowercase(), port_id)
}

/// Resolve capturable source ports for a target node in deterministic channel order.
/// - `Stream/Output/Audio`: ports with `direction == "out"`
/// - `Audio/Source` / `Audio/Source/Virtual`: ports with `direction == "out"`
/// - `Audio/Sink`: ports with `direction == "out"` and `is_monitor == true`
pub fn resolve_source_ports(node: &PipeWireNode, ports: &[PipeWirePort]) -> Vec<PipeWirePort> {
    let mut matched: Vec<PipeWirePort> = ports
        .iter()
        .filter(|p| {
            if p.node_id != node.id || p.direction != "out" {
                return false;
            }
            match node.media_class.as_str() {
                "Audio/Sink" => p.is_monitor,
                "Stream/Output/Audio" | "Audio/Source" | "Audio/Source/Virtual" => true,
                _ => false,
            }
        })
        .cloned()
        .collect();
    matched.sort_by_key(|p| {
        let label = effective_port_channel_label(p);
        channel_sort_key(&label, &p.port_name, p.id)
    });
    matched
}

/// Resolve input ports of a capture node (e.g. `AUX0`, `AUX1`, ...) in deterministic channel order.
pub fn resolve_input_ports(node_id: u32, ports: &[PipeWirePort]) -> Vec<PipeWirePort> {
    let mut matched: Vec<PipeWirePort> = ports
        .iter()
        .filter(|p| p.node_id == node_id && p.direction == "in")
        .cloned()
        .collect();
    matched.sort_by_key(|p| {
        let label = effective_port_channel_label(p);
        channel_sort_key(&label, &p.port_name, p.id)
    });
    matched
}

pub fn build_channel_sources(
    resolved_targets: &[(String, PipeWireNode, Vec<PipeWirePort>)],
) -> Vec<ChannelSource> {
    let mut sources = Vec::with_capacity(resolved_targets.len());
    let mut next_channel: u16 = 0;

    for (target, node, ports) in resolved_targets {
        let mut channel_indices = Vec::with_capacity(ports.len());
        let mut channel_names = Vec::with_capacity(ports.len());
        for port in ports {
            channel_indices.push(next_channel);
            channel_names.push(effective_port_channel_label(port));
            next_channel = next_channel.saturating_add(1);
        }
        let display_name = {
            let name = node.display_name().trim();
            if name.is_empty() {
                target.clone()
            } else {
                name.to_string()
            }
        };
        sources.push(ChannelSource {
            target: target.clone(),
            node_id: node.id,
            serial: node.serial,
            display_name,
            media_class: node.media_class.clone(),
            channel_indices,
            channel_names,
        });
    }

    sources
}

#[cfg(test)]
pub fn parse_pw_dump_output(json_str_raw: &str) -> Result<Vec<PipeWireNode>> {
    PwGraphSnapshot::from_json(json_str_raw).map(|snap| snap.nodes)
}

#[cfg(test)]
pub fn parse_pw_dump_snapshot(json_str_raw: &str) -> Result<PipeWireSnapshot> {
    PwGraphSnapshot::from_json(json_str_raw)
}

/// `client.id -> pid` from `PipeWire:Interface:Client` objects (nodes like `pw-loopback`
/// carry `client.id` rather than `application.process.id` directly).
fn client_pids<T: Borrow<RawPwObject>>(objects: &[T]) -> HashMap<u32, u32> {
    objects
        .iter()
        .map(Borrow::borrow)
        .filter(|obj| obj.obj_type.as_deref() == Some("PipeWire:Interface:Client"))
        .filter_map(|obj| {
            let props = obj.info.as_ref()?.props.as_ref()?;
            let pid = json_u32(props, "application.process.id")
                .filter(|&p| p > 0)
                .or_else(|| json_u32(props, "pipewire.sec.pid").filter(|&p| p > 0))?;
            Some((obj.id, pid))
        })
        .collect()
}

fn node_owner_pid(props: &serde_json::Value, clients: &HashMap<u32, u32>) -> Option<u32> {
    json_u32(props, "application.process.id")
        .filter(|&p| p > 0)
        .or_else(|| {
            json_u32(props, "client.id")
                .and_then(|cid| clients.get(&cid).copied())
                .filter(|&p| p > 0)
        })
}

/// Audio sinks with the PID of the process that owns them.
fn parse_sinks_with_pid<T: Borrow<RawPwObject>>(objects: &[T]) -> Vec<(PipeWireSink, Option<u32>)> {
    let clients = client_pids(objects);
    node_objects(objects)
        .filter(|(_, _, props)| json_str(props, "media.class") == "Audio/Sink")
        .map(|(id, info, props)| {
            let role = json_str(props, RECORDER_ROLE_PROP);
            let (channel_volumes, mute) = extract_volume_and_mute(info.params.as_ref());
            let sink = PipeWireSink {
                id,
                serial: json_u32(props, "object.serial").unwrap_or(id),
                node_name: json_str(props, "node.name"),
                description: json_str(props, "node.description"),
                channel_volumes,
                mute,
                recorder_role: if role.is_empty() { None } else { Some(role) },
            };
            (sink, node_owner_pid(props, &clients))
        })
        .collect()
}

fn parse_loopback_playbacks_from_objects<T: Borrow<RawPwObject>>(
    objects: &[T],
) -> Vec<PipeWireNode> {
    let clients = client_pids(objects);
    node_objects(objects)
        .filter(|(_, _, props)| {
            json_str(props, "media.class") == "Stream/Output/Audio"
                && json_str(props, RECORDER_ROLE_PROP) == LOOPBACK_PLAYBACK_ROLE
        })
        .map(|(id, info, props)| build_node(id, info, props, &clients))
        .collect()
}

#[cfg(test)]
pub fn parse_pw_dump_sinks(json_str_raw: &str) -> Result<Vec<PipeWireSink>> {
    PwGraphSnapshot::from_json(json_str_raw).map(|snap| snap.sinks)
}

#[cfg(test)]
pub fn parse_pw_dump_loopback_playbacks(json_str_raw: &str) -> Result<Vec<PipeWireNode>> {
    PwGraphSnapshot::from_json(json_str_raw).map(|snap| snap.loopbacks)
}

const MAX_PW_DUMP_FRAME_BYTES: usize = 32 * 1024 * 1024;
const MONITOR_INITIAL_BACKOFF: Duration = Duration::from_millis(250);
const MONITOR_MAX_BACKOFF: Duration = Duration::from_secs(10);
const MONITOR_HEALTHY_DURATION: Duration = Duration::from_secs(5);

/// Incremental byte-level framer for `pw-dump --monitor` stdout, which emits a
/// continuous stream of pretty-printed multi-line JSON arrays `[ ... ]`.
/// Operates on raw UTF-8 bytes so arbitrary chunk boundaries (including splits
/// inside multi-byte UTF-8 sequences or `\"` escapes) never corrupt framing.
#[derive(Debug, Default)]
pub(crate) struct JsonArrayFramer {
    buf: Vec<u8>,
    depth: usize,
    in_string: bool,
    escape: bool,
}

impl JsonArrayFramer {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn reset(&mut self) {
        self.buf.clear();
        self.buf.shrink_to_fit();
        self.depth = 0;
        self.in_string = false;
        self.escape = false;
    }

    pub(crate) fn push_bytes(&mut self, chunk: &[u8]) -> Result<Vec<Vec<u8>>> {
        let mut frames = Vec::new();
        for &b in chunk {
            if self.depth == 0 {
                if b.is_ascii_whitespace() {
                    continue;
                }
                if b == b'[' {
                    self.buf.clear();
                    self.buf.push(b);
                    self.depth = 1;
                    self.in_string = false;
                    self.escape = false;
                } else {
                    self.reset();
                    anyhow::bail!(
                        "unexpected byte 0x{b:02x} outside top-level JSON array in pw-dump --monitor output"
                    );
                }
                continue;
            }

            if self.buf.len() >= MAX_PW_DUMP_FRAME_BYTES {
                self.reset();
                anyhow::bail!(
                    "pw-dump --monitor JSON frame exceeded {} bytes limit",
                    MAX_PW_DUMP_FRAME_BYTES
                );
            }

            self.buf.push(b);
            if self.in_string {
                if self.escape {
                    self.escape = false;
                } else if b == b'\\' {
                    self.escape = true;
                } else if b == b'"' {
                    self.in_string = false;
                }
            } else {
                match b {
                    b'"' => self.in_string = true,
                    b'[' => self.depth += 1,
                    b']' => {
                        self.depth -= 1;
                        if self.depth == 0 {
                            frames.push(std::mem::take(&mut self.buf));
                        }
                    }
                    _ => {}
                }
            }
        }
        Ok(frames)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PwGraphChanges {
    pub initial: bool,
    pub nodes: bool,
    pub sinks: bool,
    pub loopbacks: bool,
    pub ports: bool,
    pub links: bool,
    pub clock: bool,
}

impl PwGraphChanges {
    pub fn any(self) -> bool {
        self.initial
            || self.nodes
            || self.sinks
            || self.loopbacks
            || self.ports
            || self.links
            || self.clock
    }

    pub fn merge(self, other: Self) -> Self {
        Self {
            initial: self.initial || other.initial,
            nodes: self.nodes || other.nodes,
            sinks: self.sinks || other.sinks,
            loopbacks: self.loopbacks || other.loopbacks,
            ports: self.ports || other.ports,
            links: self.links || other.links,
            clock: self.clock || other.clock,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PwGraphUpdate {
    pub snapshot: PwGraphSnapshot,
    pub changes: PwGraphChanges,
}

#[derive(Debug, Clone, PartialEq)]
pub enum PwGraphEvent {
    Updated(Box<PwGraphUpdate>),
    Disconnected,
}

fn coalesce_graph_events(prev: PwGraphEvent, next: PwGraphEvent) -> PwGraphEvent {
    match (prev, next) {
        (PwGraphEvent::Updated(u1), PwGraphEvent::Updated(mut u2)) => {
            u2.changes = u1.changes.merge(u2.changes);
            PwGraphEvent::Updated(u2)
        }
        (_, PwGraphEvent::Disconnected) => PwGraphEvent::Disconnected,
        (PwGraphEvent::Disconnected, PwGraphEvent::Updated(mut u2)) => {
            u2.changes.initial = true;
            PwGraphEvent::Updated(u2)
        }
    }
}

fn is_relevant_object_type(obj_type: Option<&str>) -> bool {
    matches!(
        obj_type,
        None | Some("PipeWire:Interface:Node")
            | Some("PipeWire:Interface:Port")
            | Some("PipeWire:Interface:Link")
            | Some("PipeWire:Interface:Client")
            | Some("PipeWire:Interface:Metadata")
            | Some("PipeWire:Interface:Core")
    )
}

fn is_settings_metadata(obj: &RawPwObject) -> bool {
    let name_top = obj
        .props
        .as_ref()
        .and_then(|p| p.get("metadata.name"))
        .and_then(|v| v.as_str());
    let name_info = obj
        .info
        .as_ref()
        .and_then(|i| i.props.as_ref())
        .and_then(|p| p.get("metadata.name"))
        .and_then(|v| v.as_str());
    name_top == Some("settings") || name_info == Some("settings")
}

fn merge_metadata_entries(
    existing: &[RawPwMetadataEntry],
    incoming: Vec<RawPwMetadataEntry>,
) -> Vec<RawPwMetadataEntry> {
    let mut merged = existing.to_vec();
    for entry in incoming {
        if entry.key.is_none() {
            merged.retain(|e| e.subject != entry.subject);
        } else if entry.value.as_ref().is_none_or(serde_json::Value::is_null) {
            merged.retain(|e| !(e.subject == entry.subject && e.key == entry.key));
        } else if let Some(slot) = merged
            .iter_mut()
            .find(|e| e.subject == entry.subject && e.key == entry.key)
        {
            *slot = entry;
        } else {
            merged.push(entry);
        }
    }
    merged
}

#[derive(Debug, Default)]
pub(crate) struct PwFrameOutcome {
    pub(crate) update: Option<PwGraphUpdate>,
    pub(crate) needs_metadata_refresh: bool,
}

/// Live in-memory PipeWire object cache updated incrementally from `pw-dump --monitor` frames.
#[derive(Debug, Default)]
pub(crate) struct PwGraphCache {
    objects: HashMap<u32, RawPwObject>,
    last_snapshot: Option<PwGraphSnapshot>,
}

impl PwGraphCache {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn clear(&mut self) {
        self.objects.clear();
        self.last_snapshot = None;
    }

    fn diff_and_commit(&mut self) -> Option<PwGraphUpdate> {
        let snapshot = PwGraphSnapshot::from_objects(self.objects.values());
        let changes = match &self.last_snapshot {
            None => PwGraphChanges {
                initial: true,
                nodes: !snapshot.nodes.is_empty(),
                sinks: !snapshot.sinks.is_empty(),
                loopbacks: !snapshot.loopbacks.is_empty(),
                ports: !snapshot.ports.is_empty(),
                links: !snapshot.links.is_empty(),
                clock: snapshot.clock != PipeWireClockInfo::default(),
            },
            Some(prev) => {
                let c = PwGraphChanges {
                    initial: false,
                    nodes: prev.nodes != snapshot.nodes,
                    sinks: prev.sinks != snapshot.sinks
                        || prev.sink_owner_pids != snapshot.sink_owner_pids,
                    loopbacks: prev.loopbacks != snapshot.loopbacks,
                    ports: prev.ports != snapshot.ports,
                    links: prev.links != snapshot.links,
                    clock: prev.clock != snapshot.clock,
                };
                if !c.any() {
                    return None;
                }
                c
            }
        };

        self.last_snapshot = Some(snapshot.clone());
        Some(PwGraphUpdate { snapshot, changes })
    }

    /// Replace all cached `PipeWire:Interface:Metadata` objects from an authoritative
    /// full `pw-dump` output (used when `pw-dump --monitor` emits an empty `"metadata": []`
    /// delta after `pw-metadata -d` without a tombstone entry).
    pub(crate) fn replace_metadata_from_json(
        &mut self,
        raw: &str,
    ) -> Result<Option<PwGraphUpdate>> {
        let objects: Vec<RawPwObject> = serde_json::from_str(raw)
            .context("failed to parse one-shot pw-dump metadata refresh")?;
        let fresh_meta: HashMap<u32, RawPwObject> = objects
            .into_iter()
            .filter(|obj| {
                obj.obj_type.as_deref() == Some("PipeWire:Interface:Metadata")
                    && is_settings_metadata(obj)
            })
            .map(|obj| (obj.id, obj))
            .collect();

        self.objects.retain(|id, obj| {
            obj.obj_type.as_deref() != Some("PipeWire:Interface:Metadata")
                || fresh_meta.contains_key(id)
        });
        for (id, obj) in fresh_meta {
            self.objects.insert(id, obj);
        }

        Ok(self.diff_and_commit())
    }

    pub(crate) fn apply_frame_bytes(&mut self, frame: &[u8]) -> Result<PwFrameOutcome> {
        let updates: Vec<RawPwObject> = serde_json::from_slice(frame)
            .context("failed to parse pw-dump --monitor JSON frame")?;

        if updates.is_empty() && self.last_snapshot.is_some() {
            return Ok(PwFrameOutcome::default());
        }

        let mut mutated = false;
        let mut needs_metadata_refresh = false;

        for mut obj in updates {
            let is_removal = matches!(obj.info, RawPwInfoField::Null)
                || (matches!(obj.info, RawPwInfoField::Absent) && obj.metadata.is_none());

            if is_removal {
                if self.objects.remove(&obj.id).is_some() {
                    mutated = true;
                }
                continue;
            }

            let prev_is_metadata = self
                .objects
                .get(&obj.id)
                .is_some_and(|p| p.obj_type.as_deref() == Some("PipeWire:Interface:Metadata"));
            let incoming_is_metadata = obj.obj_type.as_deref()
                == Some("PipeWire:Interface:Metadata")
                || (obj.obj_type.is_none() && obj.metadata.is_some() && prev_is_metadata);

            if incoming_is_metadata && prev_is_metadata {
                if let Some(prev) = self.objects.get(&obj.id) {
                    if obj.obj_type.is_none() {
                        obj.obj_type = prev.obj_type.clone();
                    }
                    if obj.props.is_none() {
                        obj.props = prev.props.clone();
                    }
                    if matches!(obj.info, RawPwInfoField::Absent) {
                        obj.info = prev.info.clone();
                    }
                    let existing_entries = prev.metadata.as_deref().unwrap_or(&[]);
                    match obj.metadata.take() {
                        Some(incoming) if incoming.is_empty() => {
                            // pw-dump --monitor emits `"metadata": []` without a tombstone on
                            // `pw-metadata -d`; preserve current entries and request an
                            // authoritative one-shot refresh so deleted keys don't linger.
                            if !existing_entries.is_empty() {
                                needs_metadata_refresh = true;
                            }
                            obj.metadata = prev.metadata.clone();
                        }
                        Some(incoming) => {
                            obj.metadata = Some(merge_metadata_entries(existing_entries, incoming));
                        }
                        None => {
                            obj.metadata = prev.metadata.clone();
                        }
                    }
                }
            } else if !is_relevant_object_type(obj.obj_type.as_deref())
                // Only the "settings" metadata (clock) is read; "default" holds every stream route.
                || (incoming_is_metadata && !is_settings_metadata(&obj))
            {
                if self.objects.remove(&obj.id).is_some() {
                    mutated = true;
                }
                continue;
            }

            self.objects.insert(obj.id, obj);
            mutated = true;
        }

        if !mutated && self.last_snapshot.is_some() {
            return Ok(PwFrameOutcome {
                update: None,
                needs_metadata_refresh,
            });
        }

        Ok(PwFrameOutcome {
            update: self.diff_and_commit(),
            needs_metadata_refresh,
        })
    }
}

async fn pump_monitor_stream_with_refresh<R, F, Fut>(
    mut reader: R,
    framer: &mut JsonArrayFramer,
    cache: &mut PwGraphCache,
    tx: &mpsc::Sender<PwGraphEvent>,
    had_snapshot: &mut bool,
    mut refresh_dump: F,
) -> Result<()>
where
    R: tokio::io::AsyncRead + Unpin,
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<String>>,
{
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = tokio::select! {
            _ = tx.closed() => return Ok(()),
            res = reader.read(&mut buf) => res.context("failed reading pw-dump --monitor stdout")?,
        };
        if n == 0 {
            anyhow::bail!("pw-dump --monitor closed stdout (EOF)");
        }
        let frames = framer.push_bytes(&buf[..n])?;
        for frame in frames {
            let outcome = cache.apply_frame_bytes(&frame)?;
            if let Some(update) = outcome.update {
                *had_snapshot = true;
                if tx
                    .send(PwGraphEvent::Updated(Box::new(update)))
                    .await
                    .is_err()
                {
                    return Ok(());
                }
            }
            if outcome.needs_metadata_refresh {
                match refresh_dump().await {
                    Ok(raw) => match cache.replace_metadata_from_json(&raw) {
                        Ok(Some(update)) => {
                            *had_snapshot = true;
                            if tx
                                .send(PwGraphEvent::Updated(Box::new(update)))
                                .await
                                .is_err()
                            {
                                return Ok(());
                            }
                        }
                        Ok(None) => {}
                        Err(err) => {
                            warn!(error = %err, "Failed parsing refreshed PipeWire metadata");
                        }
                    },
                    Err(err) => {
                        warn!(error = %err, "One-shot pw-dump metadata refresh failed");
                    }
                }
            }
        }
    }
}

async fn run_graph_monitor_loop(tx: mpsc::Sender<PwGraphEvent>) {
    let mut framer = JsonArrayFramer::new();
    let mut cache = PwGraphCache::new();
    let mut backoff = MONITOR_INITIAL_BACKOFF;

    loop {
        if tx.is_closed() {
            return;
        }

        framer.reset();
        cache.clear();

        let child = match Command::new("pw-dump")
            .args(["--monitor", "--no-colors"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
        {
            Ok(child) => child,
            Err(err) => {
                warn!(
                    error = %err,
                    retry_ms = backoff.as_millis() as u64,
                    "Failed to spawn pw-dump --monitor; retrying"
                );
                tokio::select! {
                    _ = tx.closed() => return,
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(MONITOR_MAX_BACKOFF);
                continue;
            }
        };

        let mut proc = PwChild::new(child);
        if let Some(stderr) = proc.child.stderr.take() {
            proc.stderr_task = Some(tokio::spawn(async move {
                let mut lines = BufReader::new(stderr).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    if !line.trim().is_empty() {
                        debug!(target: "pw-dump", "{}", line);
                    }
                }
            }));
        }

        let Some(stdout) = proc.child.stdout.take() else {
            proc.stop().await;
            warn!("pw-dump --monitor missing stdout pipe; retrying");
            tokio::select! {
                _ = tx.closed() => return,
                _ = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(MONITOR_MAX_BACKOFF);
            continue;
        };

        debug!("Started persistent pw-dump --monitor graph watcher");
        let started_at = Instant::now();
        let mut had_snapshot = false;
        let res = pump_monitor_stream_with_refresh(
            stdout,
            &mut framer,
            &mut cache,
            &tx,
            &mut had_snapshot,
            run_pw_dump,
        )
        .await;
        proc.stop().await;

        if tx.is_closed() {
            debug!("Stopped pw-dump --monitor graph watcher");
            return;
        }

        if started_at.elapsed() >= MONITOR_HEALTHY_DURATION {
            backoff = MONITOR_INITIAL_BACKOFF;
        }

        if let Err(err) = res {
            warn!(
                error = %err,
                retry_ms = backoff.as_millis() as u64,
                "pw-dump --monitor exited unexpectedly; reconnecting"
            );
            if had_snapshot && tx.send(PwGraphEvent::Disconnected).await.is_err() {
                return;
            }
        }

        tokio::select! {
            _ = tx.closed() => return,
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(MONITOR_MAX_BACKOFF);
    }
}

/// Persistent event-driven PipeWire graph monitor backed by `pw-dump --monitor --no-colors`.
pub struct PipeWireGraphMonitor {
    rx: Option<mpsc::Receiver<PwGraphEvent>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl PipeWireGraphMonitor {
    pub fn spawn() -> Self {
        let (tx, rx) = mpsc::channel(64);
        let task = tokio::spawn(run_graph_monitor_loop(tx));
        Self {
            rx: Some(rx),
            task: Some(task),
        }
    }

    #[cfg(test)]
    fn from_receiver(rx: mpsc::Receiver<PwGraphEvent>) -> Self {
        Self {
            rx: Some(rx),
            task: None,
        }
    }

    /// Wait for the next graph event, coalescing any additional already-queued events
    /// so the caller receives the freshest snapshot with merged change flags (or `Disconnected`).
    pub async fn recv_latest(&mut self) -> Option<PwGraphEvent> {
        let rx = self.rx.as_mut()?;
        let mut latest = rx.recv().await?;
        while let Ok(newer) = rx.try_recv() {
            latest = coalesce_graph_events(latest, newer);
        }
        Some(latest)
    }

    /// Non-blocking drain of any already-queued graph events.
    pub fn try_recv_latest(&mut self) -> Option<PwGraphEvent> {
        let rx = self.rx.as_mut()?;
        let mut latest: Option<PwGraphEvent> = None;
        while let Ok(newer) = rx.try_recv() {
            latest = Some(match latest {
                None => newer,
                Some(prev) => coalesce_graph_events(prev, newer),
            });
        }
        latest
    }

    pub async fn stop(mut self) {
        self.rx.take();
        if let Some(mut task) = self.task.take()
            && tokio::time::timeout(Duration::from_secs(1), &mut task)
                .await
                .is_err()
        {
            task.abort();
        }
    }
}

impl Drop for PipeWireGraphMonitor {
    fn drop(&mut self) {
        self.rx.take();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

/// First `Running` node among `matches`, else the first match.
fn prefer_running<'a>(matches: impl Iterator<Item = &'a PipeWireNode>) -> Option<&'a PipeWireNode> {
    let mut first = None;
    for node in matches {
        if node.state == NodeState::Running {
            return Some(node);
        }
        first.get_or_insert(node);
    }
    first
}

pub fn find_matching_node(nodes: &[PipeWireNode], target: &str) -> Option<PipeWireNode> {
    let needle = target.trim();
    if needle.is_empty() {
        return None;
    }

    // serial before id: an unrelated node whose id equals the number must not win
    if let Ok(num) = needle.parse::<u32>()
        && let Some(node) = nodes
            .iter()
            .find(|n| n.serial == num)
            .or_else(|| nodes.iter().find(|n| n.id == num))
    {
        return Some(node.clone());
    }

    let needle_lc = needle.to_ascii_lowercase();

    let is_substring = |n: &&PipeWireNode| {
        n.app_name.to_ascii_lowercase().contains(&needle_lc)
            || n.binary_name.to_ascii_lowercase().contains(&needle_lc)
            || n.node_name.to_ascii_lowercase().contains(&needle_lc)
            || n.media_name.to_ascii_lowercase().contains(&needle_lc)
    };

    // 1. Exact case-insensitive match on binary_name, app_name, or node_name (app streams first)
    // 2. Substring case-insensitive match across identifying fields (app streams first)
    // 3. Reverse-DNS fallback, see below
    // Within each tier a Running node beats an idle one.
    find_exact(nodes, &needle_lc)
        .or_else(|| {
            prefer_running(
                nodes
                    .iter()
                    .filter(|n| n.is_app_stream())
                    .filter(is_substring),
            )
        })
        .or_else(|| {
            prefer_running(
                nodes
                    .iter()
                    .filter(|n| !n.is_app_stream())
                    .filter(is_substring),
            )
        })
        // Flatpak MPRIS IDs (io.github.lullabyX.sone) name a stream `sone`: exact match on segments, last first
        .or_else(|| {
            needle_lc
                .contains('.')
                .then(|| needle_lc.rsplit('.').find_map(|seg| find_exact(nodes, seg)))
                .flatten()
        })
        .cloned()
}

fn find_exact<'a>(nodes: &'a [PipeWireNode], needle_lc: &str) -> Option<&'a PipeWireNode> {
    if needle_lc.is_empty() {
        return None;
    }
    let is_exact = |n: &&PipeWireNode| {
        n.binary_name.eq_ignore_ascii_case(needle_lc)
            || n.app_name.eq_ignore_ascii_case(needle_lc)
            || n.node_name.eq_ignore_ascii_case(needle_lc)
    };
    prefer_running(nodes.iter().filter(|n| n.is_app_stream()).filter(is_exact))
        .or_else(|| prefer_running(nodes.iter().filter(|n| !n.is_app_stream()).filter(is_exact)))
}

const MAX_PID_ANCESTOR_DEPTH: usize = 8;

/// Returns `true` if `candidate_ancestor` appears in `descendant`'s parent chain within
/// `MAX_PID_ANCESTOR_DEPTH` hops (stopping before PID 1 / init).
fn is_pid_ancestor(
    candidate_ancestor: u32,
    descendant: u32,
    parent_pid: &impl Fn(u32) -> Option<u32>,
) -> bool {
    if candidate_ancestor <= 1 || descendant <= 1 || candidate_ancestor == descendant {
        return false;
    }
    let mut current = descendant;
    for _ in 0..MAX_PID_ANCESTOR_DEPTH {
        let Some(ppid) = parent_pid(current) else {
            return false;
        };
        if ppid <= 1 || ppid == current {
            return false;
        }
        if ppid == candidate_ancestor {
            return true;
        }
        current = ppid;
    }
    false
}

/// Match an MPRIS2 player (`mpris_short_name`, optional D-Bus `pid`) to its `Stream/Output/Audio`
/// PipeWire node using an injected parent-PID resolver (for deterministic unit tests).
///
/// Priority:
/// 1. Exact PID match (`node.pid == Some(pid)`) in `Running` state.
/// 2. Ancestor/descendant PID match (e.g. browser audio utility child process, up to 8 hops,
///    stopping before PID 1) in `Running` state.
/// 3. Exact PID match in any state.
/// 4. Ancestor/descendant PID match in any state.
/// 5. Exact case-insensitive binary/app/node name match derived from the MPRIS base name (preferring `Running`).
/// 6. Substring case-insensitive match across app/binary/node/media name (preferring `Running`).
pub fn find_matching_node_for_player_with_parent<'a, F>(
    nodes: &'a [PipeWireNode],
    mpris_short_name: &str,
    pid: Option<u32>,
    parent_pid: F,
) -> Option<&'a PipeWireNode>
where
    F: Fn(u32) -> Option<u32>,
{
    let app_streams = || nodes.iter().filter(|n| n.is_app_stream());

    if let Some(target_pid) = pid.filter(|&p| p > 0) {
        let is_exact_pid = |n: &&PipeWireNode| n.pid == Some(target_pid);
        let is_related_pid = |n: &&PipeWireNode| {
            n.pid.is_some_and(|node_pid| {
                is_pid_ancestor(target_pid, node_pid, &parent_pid)
                    || is_pid_ancestor(node_pid, target_pid, &parent_pid)
            })
        };

        if let Some(node) = app_streams()
            .find(|n| n.state == NodeState::Running && is_exact_pid(n))
            .or_else(|| app_streams().find(|n| n.state == NodeState::Running && is_related_pid(n)))
            .or_else(|| app_streams().find(is_exact_pid))
            .or_else(|| app_streams().find(is_related_pid))
        {
            return Some(node);
        }
    }

    let base = crate::mpris::mpris_base_name(mpris_short_name)
        .trim()
        .to_ascii_lowercase();
    if base.is_empty() {
        return None;
    }

    let mut needles = vec![base.as_str()];
    if let Some((_, tail)) = base.rsplit_once('.')
        && !tail.is_empty()
        && tail != base
    {
        needles.push(tail);
    }

    for needle in &needles {
        let is_exact = |n: &&PipeWireNode| {
            n.binary_name.to_ascii_lowercase() == *needle
                || n.app_name.to_ascii_lowercase() == *needle
                || n.node_name.to_ascii_lowercase() == *needle
        };
        if let Some(matched) = prefer_running(app_streams().filter(is_exact)) {
            return Some(matched);
        }
    }

    for needle in &needles {
        let is_substring = |n: &&PipeWireNode| {
            n.app_name.to_ascii_lowercase().contains(needle)
                || n.binary_name.to_ascii_lowercase().contains(needle)
                || n.node_name.to_ascii_lowercase().contains(needle)
                || n.media_name.to_ascii_lowercase().contains(needle)
        };
        if let Some(matched) = prefer_running(app_streams().filter(is_substring)) {
            return Some(matched);
        }
    }

    None
}

/// Match an MPRIS2 player to its `Stream/Output/Audio` PipeWire node, resolving process-tree
/// parent PIDs via `/proc/<pid>/stat`.
pub fn find_matching_node_for_player<'a>(
    nodes: &'a [PipeWireNode],
    mpris_short_name: &str,
    pid: Option<u32>,
) -> Option<&'a PipeWireNode> {
    find_matching_node_for_player_with_parent(nodes, mpris_short_name, pid, proc_parent_pid)
}

async fn run_pw_dump() -> Result<String> {
    let output = Command::new("pw-dump")
        .arg("--no-colors")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await
        .context("failed to execute pw-dump")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        anyhow::bail!("pw-dump failed ({}): {}", output.status, stderr.trim());
    }

    String::from_utf8(output.stdout).context("pw-dump returned non-UTF-8 output")
}

pub async fn set_clock_force_rate(rate: u32) -> Result<()> {
    let rate_str = rate.to_string();
    let out = Command::new("pw-metadata")
        .args(["-n", "settings", "0", "clock.force-rate", &rate_str])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await
        .context("failed to execute pw-metadata to set clock.force-rate")?;

    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        anyhow::bail!(
            "pw-metadata failed setting clock.force-rate to {}: {}",
            rate,
            stderr.trim()
        );
    }

    debug!(rate, "Updated PipeWire clock.force-rate via pw-metadata");
    Ok(())
}

#[cfg(test)]
fn pick_sink_by_name(
    sinks: Vec<(PipeWireSink, Option<u32>)>,
    sink_name: &str,
    owner_pid: Option<u32>,
) -> Option<PipeWireSink> {
    sinks
        .into_iter()
        .find(|(s, pid)| s.node_name == sink_name && owner_pid.is_none_or(|p| *pid == Some(p)))
        .map(|(sink, _)| sink)
}

async fn find_sink_by_name_for_owner(
    sink_name: &str,
    owner_pid: Option<u32>,
) -> Result<Option<PipeWireSink>> {
    let snapshot = PwGraphSnapshot::fetch_once().await?;
    Ok(snapshot.find_sink_by_name_for_owner(sink_name, owner_pid))
}

pub(crate) fn proc_comm(pid: u32) -> Option<String> {
    std::fs::read_to_string(format!("/proc/{pid}/comm"))
        .ok()
        .map(|s| s.trim_end().to_string())
}

fn parse_proc_stat_ppid(stat: &str) -> Option<u32> {
    // comm may contain spaces/parens; fields after the last ')' are "state ppid ..."
    stat.rsplit_once(')')?
        .1
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

fn proc_parent_pid(pid: u32) -> Option<u32> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    parse_proc_stat_ppid(&stat)
}

/// Owner pids of nodes with our capture-sink role or named `sink_name` (sink and its playback).
fn capture_sink_owner_pids(objects: &[RawPwObject], sink_name: &str) -> Vec<u32> {
    let clients = client_pids(objects);
    let mut pids: Vec<u32> = node_objects(objects)
        .filter(|(_, _, props)| {
            json_str(props, RECORDER_ROLE_PROP) == CAPTURE_SINK_ROLE
                || json_str(props, "node.name") == sink_name
        })
        .filter_map(|(_, _, props)| node_owner_pid(props, &clients))
        .collect();
    pids.sort_unstable();
    pids.dedup();
    pids
}

/// pw-loopback runs in its own process group, so a SIGKILLed daemon leaves its sink behind;
/// kill such orphans before creating a new same-named sink.
async fn kill_stale_loopbacks(sink_name: &str) {
    let owners = |raw: &str| {
        serde_json::from_str::<Vec<RawPwObject>>(raw)
            .map(|objects| capture_sink_owner_pids(&objects, sink_name))
            .unwrap_or_default()
    };
    let Ok(raw) = run_pw_dump().await else { return };
    let own_comm = proc_comm(std::process::id());
    let mut killed = Vec::new();
    for pid in owners(&raw) {
        if proc_comm(pid).as_deref() != Some("pw-loopback") {
            continue;
        }
        // parent is this daemon (our child) or another live instance of it: not stale
        let parent_comm = proc_parent_pid(pid).and_then(proc_comm);
        if parent_comm.is_some() && parent_comm == own_comm {
            continue;
        }
        warn!(
            pid,
            sink_name, "Killing stale pw-loopback left over from a previous run"
        );
        if Command::new("kill")
            .arg(pid.to_string())
            .status()
            .await
            .is_ok_and(|s| s.success())
        {
            killed.push(pid);
        }
    }
    if killed.is_empty() {
        return;
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
        match run_pw_dump().await {
            Ok(raw) if owners(&raw).iter().any(|p| killed.contains(p)) => {}
            _ => return,
        }
    }
    warn!(
        ?killed,
        "Stale pw-loopback sink still present after SIGTERM"
    );
}

pub async fn wait_for_virtual_sink(
    sink_name: &str,
    owner_pid: Option<u32>,
    timeout: Duration,
) -> Option<PipeWireSink> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(Some(sink)) = find_sink_by_name_for_owner(sink_name, owner_pid).await {
            return Some(sink);
        }
        if Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

pub async fn route_stream_to_sink(node_id: u32, sink_target: &str) -> Result<()> {
    let id_str = node_id.to_string();

    // Clear any stale legacy target.node override (e.g. left behind by EasyEffects)
    let _ = Command::new("pw-metadata")
        .args(["-n", "default", "-d", &id_str, "target.node"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .await;

    let out = Command::new("pw-metadata")
        .args(["-n", "default", &id_str, "target.object", sink_target])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await
        .context("failed to execute pw-metadata to route stream")?;

    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        anyhow::bail!(
            "pw-metadata failed routing node {} to {}: {}",
            node_id,
            sink_target,
            stderr.trim()
        );
    }

    debug!(
        node_id,
        sink_target, "Set PipeWire target.object metadata for stream"
    );
    Ok(())
}

pub async fn clear_stream_route(node_id: u32) -> Result<()> {
    let id_str = node_id.to_string();
    let _ = Command::new("pw-metadata")
        .args(["-n", "default", "-d", &id_str, "target.node"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .await;

    let out = Command::new("pw-metadata")
        .args(["-n", "default", "-d", &id_str, "target.object"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await
        .context("failed to execute pw-metadata to clear stream route")?;

    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        anyhow::bail!(
            "pw-metadata failed clearing target.object for node {}: {}",
            node_id,
            stderr.trim()
        );
    }

    debug!(
        node_id,
        "Cleared PipeWire target.object metadata for stream"
    );
    Ok(())
}

fn explicit_channel_positions(channels: u16, positions: &[String]) -> Option<Vec<String>> {
    let expected = channels.max(1) as usize;
    if positions.len() != expected || positions.iter().any(|p| is_unknown_channel_label(p)) {
        return None;
    }
    Some(
        positions
            .iter()
            .map(|p| p.trim().to_ascii_uppercase())
            .collect(),
    )
}

pub fn loopback_channel_positions(
    channels: u16,
    explicit_positions: &[String],
) -> Option<Vec<String>> {
    let channels = channels.max(1);
    if let Some(positions) = explicit_channel_positions(channels, explicit_positions) {
        return Some(positions);
    }
    let std_positions: &[&str] = match channels {
        1 => &["MONO"],
        2 => &["FL", "FR"],
        4 => &["FL", "FR", "RL", "RR"],
        6 => &["FL", "FR", "FC", "LFE", "SL", "SR"],
        8 => &["FL", "FR", "FC", "LFE", "RL", "RR", "SL", "SR"],
        _ => return None,
    };
    Some(std_positions.iter().map(|s| (*s).to_string()).collect())
}

pub fn build_loopback_props(
    cfg: &VirtualSinkConfig,
    sample_rate: Option<u32>,
    channels: u16,
    channel_positions: &[String],
) -> (String, String) {
    let channels = channels.max(1);
    let positions = loopback_channel_positions(channels, channel_positions);

    let mut capture_map = serde_json::Map::new();
    capture_map.insert("media.class".into(), serde_json::json!("Audio/Sink"));
    capture_map.insert("node.name".into(), serde_json::json!(cfg.sink_name));
    capture_map.insert(
        "node.description".into(),
        serde_json::json!(cfg.sink_description),
    );
    capture_map.insert("node.virtual".into(), serde_json::json!(true));
    capture_map.insert("priority.session".into(), serde_json::json!(0));
    capture_map.insert("priority.driver".into(), serde_json::json!(0));
    capture_map.insert("monitor.channel-volumes".into(), serde_json::json!(false));
    capture_map.insert("dither.method".into(), serde_json::json!("none"));
    capture_map.insert("channelmix.upmix".into(), serde_json::json!(false));
    capture_map.insert("channelmix.normalize".into(), serde_json::json!(false));
    if let Some(rate) = sample_rate {
        capture_map.insert("audio.rate".into(), serde_json::json!(rate));
    } else {
        capture_map.insert("resample.disable".into(), serde_json::json!(true));
    }
    capture_map.insert("audio.channels".into(), serde_json::json!(channels));
    capture_map.insert(
        RECORDER_ROLE_PROP.into(),
        serde_json::json!(CAPTURE_SINK_ROLE),
    );
    if let Some(ref pos) = positions {
        capture_map.insert("audio.position".into(), serde_json::json!(pos));
    }

    let mut playback_map = serde_json::Map::new();
    playback_map.insert(
        "media.class".into(),
        serde_json::json!("Stream/Output/Audio"),
    );
    playback_map.insert(
        "node.name".into(),
        serde_json::json!(cfg.playback_node_name()),
    );
    playback_map.insert(
        "node.description".into(),
        serde_json::json!(cfg.playback_name),
    );
    playback_map.insert("media.name".into(), serde_json::json!(cfg.playback_name));
    playback_map.insert(
        "application.name".into(),
        serde_json::json!(cfg.playback_name),
    );
    playback_map.insert("node.passive".into(), serde_json::json!(true));
    playback_map.insert("dither.method".into(), serde_json::json!("none"));
    playback_map.insert("channelmix.upmix".into(), serde_json::json!(false));
    playback_map.insert("channelmix.normalize".into(), serde_json::json!(false));
    if let Some(rate) = sample_rate {
        playback_map.insert("audio.rate".into(), serde_json::json!(rate));
    } else {
        playback_map.insert("resample.disable".into(), serde_json::json!(true));
    }
    playback_map.insert("audio.channels".into(), serde_json::json!(channels));
    playback_map.insert(
        RECORDER_ROLE_PROP.into(),
        serde_json::json!(LOOPBACK_PLAYBACK_ROLE),
    );
    if let Some(ref pos) = positions {
        playback_map.insert("audio.position".into(), serde_json::json!(pos));
    }
    if let Some(ref target) = cfg.playback_target {
        let trimmed = target.trim();
        if !trimmed.is_empty() {
            playback_map.insert("target.object".into(), serde_json::json!(trimmed));
        }
    }

    (
        serde_json::Value::Object(capture_map).to_string(),
        serde_json::Value::Object(playback_map).to_string(),
    )
}

pub fn build_loopback_args(
    cfg: &VirtualSinkConfig,
    sample_rate: Option<u32>,
    channels: u16,
    channel_positions: &[String],
) -> Vec<String> {
    let channels = channels.max(1);
    let (capture_props, playback_props) =
        build_loopback_props(cfg, sample_rate, channels, channel_positions);
    let mut args = vec![
        "--name".to_string(),
        // pw-loopback embeds --name raw into SPA-JSON; quote it so names with spaces stay one token
        serde_json::json!(cfg.playback_name).to_string(),
        "--channels".to_string(),
        channels.to_string(),
    ];
    if let Some(positions) = loopback_channel_positions(channels, channel_positions) {
        args.push("--channel-map".to_string());
        args.push(format!("[ {} ]", positions.join(", ")));
    }
    args.extend([
        "--capture-props".to_string(),
        capture_props,
        "--playback-props".to_string(),
        playback_props,
    ]);
    args
}

pub struct PwLoopbackProcess {
    pub sink_name: String,
    pub sample_rate: Option<u32>,
    pub channels: u16,
    pub channel_positions: Option<Vec<String>>,
    proc: PwChild,
}

impl PwLoopbackProcess {
    pub async fn spawn(
        cfg: &VirtualSinkConfig,
        sample_rate: Option<u32>,
        channels: u16,
        channel_positions: &[String],
    ) -> Result<Self> {
        let channels = channels.max(1);
        let normalized_positions = loopback_channel_positions(channels, channel_positions);
        let args = build_loopback_args(cfg, sample_rate, channels, channel_positions);
        kill_stale_loopbacks(&cfg.sink_name).await;

        let mut proc = PwChild::new(
            Command::new("pw-loopback")
                .args(&args)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                // own process group, so Ctrl+C does not take the sink down before the recorder pauses the player
                .process_group(0)
                .kill_on_drop(true)
                .spawn()
                .context("failed to spawn pw-loopback")?,
        );

        let stderr = match proc.child.stderr.take() {
            Some(stderr) => stderr,
            None => {
                return proc
                    .stop_with(anyhow::anyhow!("pw-loopback missing stderr pipe"))
                    .await;
            }
        };

        proc.stderr_task = Some(tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if !line.trim().is_empty() {
                    debug!(target: "pw-loopback", "{}", line);
                }
            }
        }));

        Ok(Self {
            sink_name: cfg.sink_name.clone(),
            sample_rate,
            channels,
            channel_positions: normalized_positions,
            proc,
        })
    }

    pub fn pid(&self) -> Option<u32> {
        self.proc.child.id()
    }

    pub fn is_alive(&mut self) -> bool {
        matches!(self.proc.child.try_wait(), Ok(None))
    }

    pub async fn stop(mut self) {
        debug!(sink_name = %self.sink_name, "Stopping pw-loopback virtual sink");
        self.proc.stop().await;
    }
}

pub async fn enforce_node_unity_volume(node: &PipeWireNode) -> Result<()> {
    let id_str = node.id.to_string();

    let mute_res = Command::new("wpctl")
        .args(["set-mute", &id_str, "0"])
        .output()
        .await;
    let vol_res = Command::new("wpctl")
        .args(["set-volume", &id_str, "1.0"])
        .output()
        .await;

    if let (Ok(m), Ok(v)) = (mute_res, vol_res)
        && m.status.success()
        && v.status.success()
    {
        debug!(
            node_id = node.id,
            "Set PipeWire stream volume to 100% via wpctl"
        );
        return Ok(());
    }

    let channels_len = node.channel_volumes.len().max(2);
    let vols = vec!["1.0"; channels_len].join(", ");
    let props_arg = format!("{{ mute: false, channelVolumes: [ {vols} ] }}");

    let pw_cli_out = Command::new("pw-cli")
        .args(["set-param", &id_str, "Props", &props_arg])
        .output()
        .await
        .context("failed to invoke wpctl or pw-cli to enforce unity volume")?;

    if !pw_cli_out.status.success() {
        let stderr = String::from_utf8_lossy(&pw_cli_out.stderr);
        anyhow::bail!(
            "failed to enforce unity volume on PipeWire node {}: {}",
            node.id,
            stderr.trim()
        );
    }

    Ok(())
}

#[derive(Debug)]
pub enum PwStreamEvent {
    Bytes(Vec<u8>, Instant),
    Ended(Option<String>),
}

static PW_CHILD_SEQ: AtomicU64 = AtomicU64::new(1);

/// A spawned pw-* helper with its I/O tasks; dropping it aborts the tasks (`kill_on_drop` reaps the child).
struct PwChild {
    id: u64,
    child: Child,
    reader_task: Option<tokio::task::JoinHandle<()>>,
    stderr_task: Option<tokio::task::JoinHandle<()>>,
}

impl PwChild {
    fn new(child: Child) -> Self {
        Self {
            id: PW_CHILD_SEQ.fetch_add(1, Ordering::Relaxed),
            child,
            reader_task: None,
            stderr_task: None,
        }
    }

    fn abort_tasks(&self) {
        for task in [&self.reader_task, &self.stderr_task].into_iter().flatten() {
            task.abort();
        }
    }

    async fn stop(&mut self) {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
        self.abort_tasks();
    }

    /// Spawn-error cleanup: stop the child, then return `err`.
    async fn stop_with<T>(mut self, err: anyhow::Error) -> Result<T> {
        self.stop().await;
        Err(err)
    }
}

impl Drop for PwChild {
    fn drop(&mut self) {
        self.abort_tasks();
    }
}

pub struct PwRecorderProcess {
    pub target_serial: u32,
    pub node_id: u32,
    pub spec: PcmSpec,
    proc: PwChild,
}

fn build_pw_record_props(node: &PipeWireNode, spec: &PcmSpec) -> String {
    let mut props = serde_json::Map::new();
    props.insert("dither.method".into(), serde_json::json!("none"));
    props.insert("channelmix.upmix".into(), serde_json::json!(false));
    props.insert("channelmix.normalize".into(), serde_json::json!(false));
    if node.native_channels.is_none_or(|nc| nc == spec.channels) {
        props.insert("stream.dont-remix".into(), serde_json::json!(true));
    }
    // Never allow WirePlumber to fall back to the default microphone/source when the target
    // node disappears (e.g. player switches to remote playback or restarts its stream).
    props.insert("node.dont-fallback".into(), serde_json::json!(true));
    if node.media_class == "Audio/Sink" {
        props.insert("stream.capture.sink".into(), serde_json::json!(true));
    }
    serde_json::Value::Object(props).to_string()
}

fn valid_single_channel_map(spec: &PcmSpec) -> Option<String> {
    explicit_channel_positions(spec.channels, &spec.channel_positions).map(|p| p.join(","))
}

pub fn build_pw_record_args(node: &PipeWireNode, spec: &PcmSpec) -> Vec<String> {
    let mut args = vec![
        "--raw".to_string(),
        "--target".to_string(),
        node.serial.to_string(),
        "--format".to_string(),
        spec.format.pw_record_wire_format().to_string(),
        "--rate".to_string(),
        spec.sample_rate.max(1).to_string(),
        "--channels".to_string(),
        spec.channels.max(1).to_string(),
    ];
    if let Some(channel_map) = valid_single_channel_map(spec) {
        args.push("--channel-map".to_string());
        args.push(channel_map);
    }
    args.extend([
        "--volume".to_string(),
        "1.0".to_string(),
        "-P".to_string(),
        build_pw_record_props(node, spec),
        "-".to_string(),
    ]);
    args
}

fn align_pcm_chunk(
    pending: &mut Vec<u8>,
    incoming: &[u8],
    bytes_per_frame: usize,
) -> Option<Vec<u8>> {
    let frame = bytes_per_frame.max(1);
    let total = pending.len() + incoming.len();
    let aligned_len = total - (total % frame);
    if aligned_len == 0 {
        pending.extend_from_slice(incoming);
        return None;
    }

    let mut out = Vec::with_capacity(aligned_len);
    out.extend_from_slice(pending);
    let from_incoming = aligned_len - pending.len();
    out.extend_from_slice(&incoming[..from_incoming]);
    pending.clear();
    pending.extend_from_slice(&incoming[from_incoming..]);
    Some(out)
}

static MULTI_CAPTURE_SEQ: AtomicU64 = AtomicU64::new(1);

fn next_multi_capture_node_name() -> String {
    let seq = MULTI_CAPTURE_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("pipewire_recorder_multi_{}_{}", std::process::id(), seq)
}

fn build_multi_pw_record_props(node_name: &str, channels: u16) -> String {
    let count = channels.max(1);
    let positions: Vec<String> = (0..count).map(|i| format!("AUX{i}")).collect();
    let mut props = serde_json::Map::new();
    props.insert("node.name".into(), serde_json::json!(node_name));
    props.insert("node.autoconnect".into(), serde_json::json!(false));
    props.insert("node.dont-fallback".into(), serde_json::json!(true));
    props.insert("stream.dont-remix".into(), serde_json::json!(true));
    props.insert("channelmix.disable".into(), serde_json::json!(true));
    props.insert("dither.method".into(), serde_json::json!("none"));
    props.insert("audio.position".into(), serde_json::json!(positions));
    serde_json::Value::Object(props).to_string()
}

pub fn build_multi_pw_record_args(node_name: &str, spec: &PcmSpec) -> Vec<String> {
    let channels = spec.channels.max(1);
    let channel_map = (0..channels)
        .map(|i| format!("AUX{i}"))
        .collect::<Vec<_>>()
        .join(",");
    vec![
        "--raw".to_string(),
        "--format".to_string(),
        spec.format.pw_record_wire_format().to_string(),
        "--rate".to_string(),
        spec.sample_rate.max(1).to_string(),
        "--channels".to_string(),
        channels.to_string(),
        "--channel-map".to_string(),
        channel_map,
        "--volume".to_string(),
        "1.0".to_string(),
        "-P".to_string(),
        build_multi_pw_record_props(node_name, channels),
        "-".to_string(),
    ]
}

pub async fn pw_link_ports(src_port_id: u32, dst_port_id: u32) -> Result<()> {
    let src = src_port_id.to_string();
    let dst = dst_port_id.to_string();
    let out = Command::new("pw-link")
        .args([&src, &dst])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await
        .context("failed to execute pw-link")?;

    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        let stderr_lc = stderr.to_ascii_lowercase();
        // PipeWire returns EEXIST ("File exists") if the link is already established
        if stderr_lc.contains("exists") {
            debug!(
                src_port_id,
                dst_port_id, "pw-link reported link already exists"
            );
            return Ok(());
        }
        anyhow::bail!(
            "pw-link {} -> {} failed ({}): {}",
            src_port_id,
            dst_port_id,
            out.status,
            stderr.trim()
        );
    }

    debug!(
        src_port_id,
        dst_port_id, "Linked PipeWire ports via pw-link"
    );
    Ok(())
}

async fn wait_for_capture_input_ports(
    capture_node_name: &str,
    expected_channels: usize,
    child: &mut Child,
    timeout: Duration,
) -> Result<(u32, Vec<PipeWirePort>)> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(Some(status)) = child.try_wait() {
            anyhow::bail!(
                "pw-record exited prematurely ({status}) before exposing capture node '{capture_node_name}'"
            );
        }

        if let Ok(raw_dump) = run_pw_dump().await
            && let Ok(objects) = serde_json::from_str::<Vec<RawPwObject>>(&raw_dump)
            && let Some(node_id) = find_node_id_by_name_in_objects(&objects, capture_node_name)
        {
            let ports = parse_ports_from_objects(&objects);
            let input_ports = resolve_input_ports(node_id, &ports);
            if input_ports.len() >= expected_channels {
                return Ok((node_id, input_ports));
            }
        }

        if Instant::now() >= deadline {
            anyhow::bail!(
                "timed out waiting for {expected_channels} input port(s) on PipeWire capture node '{capture_node_name}'"
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn decode_pw_record_wire_chunk(
    pending: &mut Vec<u8>,
    incoming: &[u8],
    spec: &PcmSpec,
) -> Option<Vec<u8>> {
    let wire_frame_bytes = spec.pw_record_wire_bytes_per_frame().max(1);
    let aligned = align_pcm_chunk(pending, incoming, wire_frame_bytes)?;
    if spec.format == SampleFormat::S24 {
        Some(pack_s32le_to_s24le(&aligned))
    } else {
        Some(aligned)
    }
}

/// Attaches pw-record's stdout reader and stderr logger to `proc`.
fn spawn_pw_record_io_tasks(
    proc: &mut PwChild,
    spec: &PcmSpec,
) -> Result<mpsc::Receiver<PwStreamEvent>> {
    let mut stdout = proc
        .child
        .stdout
        .take()
        .context("pw-record missing stdout pipe")?;
    let stderr = proc
        .child
        .stderr
        .take()
        .context("pw-record missing stderr pipe")?;

    let (tx, rx) = mpsc::channel::<PwStreamEvent>(64);

    proc.stderr_task = Some(tokio::spawn(async move {
        let mut lines = BufReader::new(stderr).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if !line.trim().is_empty() {
                debug!(target: "pw-record", "{}", line);
            }
        }
    }));

    // Read in chunks aligned to wire frame boundaries (~100ms chunks).
    // For S24, pw-record emits 4-byte S32LE wire samples that are packed to 3-byte S24LE below.
    let spec_owned = spec.clone();
    let wire_bytes_per_frame = spec_owned.pw_record_wire_bytes_per_frame().max(1);
    let chunk_bytes = ((spec_owned.sample_rate as usize / 10) * wire_bytes_per_frame).max(4096);
    let chunk_bytes = (chunk_bytes / wire_bytes_per_frame).max(1) * wire_bytes_per_frame;

    proc.reader_task = Some(tokio::spawn(async move {
        let mut buf = vec![0u8; chunk_bytes];
        let mut pending: Vec<u8> = Vec::with_capacity(wire_bytes_per_frame);
        loop {
            match stdout.read(&mut buf).await {
                Ok(0) => {
                    let _ = tx.send(PwStreamEvent::Ended(None)).await;
                    break;
                }
                Ok(n) => {
                    let captured_at = Instant::now();
                    if let Some(chunk) =
                        decode_pw_record_wire_chunk(&mut pending, &buf[..n], &spec_owned)
                        && tx
                            .send(PwStreamEvent::Bytes(chunk, captured_at))
                            .await
                            .is_err()
                    {
                        break;
                    }
                }
                Err(err) => {
                    warn!("pw-record stdout read error: {}", err);
                    let _ = tx.send(PwStreamEvent::Ended(Some(err.to_string()))).await;
                    break;
                }
            }
        }
    }));

    Ok(rx)
}

pub struct PwMultiRecorderProcess {
    pub capture_node_name: String,
    pub capture_node_id: u32,
    pub capture_input_port_ids: Vec<u32>,
    pub sources: Vec<ChannelSource>,
    pub spec: PcmSpec,
    proc: PwChild,
}

/// Select the PipeWire node to link for `source` during a hot-relink pass:
/// 1. Fast path: exact `(node_id, serial)` match if still alive (not claimed by another source).
/// 2. Fallback path: matcher search over `nodes` excluding all node IDs claimed by other sources.
pub fn select_relink_node(
    source: &ChannelSource,
    nodes: &[PipeWireNode],
    claimed_by_others: &HashSet<u32>,
) -> Option<PipeWireNode> {
    if let Some(exact) = nodes.iter().find(|n| {
        n.id == source.node_id && n.serial == source.serial && !claimed_by_others.contains(&n.id)
    }) {
        return Some(exact.clone());
    }

    let candidates: Vec<PipeWireNode> = nodes
        .iter()
        .filter(|n| !claimed_by_others.contains(&n.id))
        .cloned()
        .collect();
    find_matching_node(&candidates, &source.target)
}

impl PwMultiRecorderProcess {
    pub async fn spawn(
        resolved_targets: &[(String, PipeWireNode, Vec<PipeWirePort>)],
        spec: PcmSpec,
    ) -> Result<(Self, mpsc::Receiver<PwStreamEvent>)> {
        let total_source_ports: usize = resolved_targets.iter().map(|(_, _, p)| p.len()).sum();
        if total_source_ports == 0 {
            anyhow::bail!("no source ports provided for multi-stream PipeWire capture");
        }
        if total_source_ports != spec.channels as usize {
            anyhow::bail!(
                "multi-stream PcmSpec channel count ({}) does not match resolved source ports ({})",
                spec.channels,
                total_source_ports
            );
        }

        let sources = build_channel_sources(resolved_targets);
        let capture_node_name = next_multi_capture_node_name();
        let args = build_multi_pw_record_args(&capture_node_name, &spec);

        let mut proc = PwChild::new(
            Command::new("pw-record")
                .args(&args)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .context("failed to spawn multi-channel pw-record")?,
        );

        let rx = match spawn_pw_record_io_tasks(&mut proc, &spec) {
            Ok(rx) => rx,
            Err(err) => return proc.stop_with(err).await,
        };

        let (capture_node_id, input_ports) = match wait_for_capture_input_ports(
            &capture_node_name,
            total_source_ports,
            &mut proc.child,
            Duration::from_millis(1500),
        )
        .await
        {
            Ok(found) => found,
            Err(err) => return proc.stop_with(err).await,
        };

        let capture_input_port_ids: Vec<u32> = input_ports
            .into_iter()
            .take(total_source_ports)
            .map(|p| p.id)
            .collect();

        let mut ch_cursor = 0usize;
        for (_, node, src_ports) in resolved_targets {
            for src_port in src_ports {
                let dst_port_id = capture_input_port_ids[ch_cursor];
                if let Err(err) = pw_link_ports(src_port.id, dst_port_id).await {
                    let msg = format!(
                        "failed linking '{}' port {} to capture channel AUX{}",
                        node.display_name(),
                        src_port.id,
                        ch_cursor
                    );
                    return proc.stop_with(err.context(msg)).await;
                }
                ch_cursor += 1;
            }
        }

        Ok((
            Self {
                capture_node_name,
                capture_node_id,
                capture_input_port_ids,
                sources,
                spec,
                proc,
            },
            rx,
        ))
    }

    /// Periodic hot-relink check: if a target app stream restarted under a new node ID
    /// (or lost a link), re-link its source ports onto the same reserved AUX input ports.
    /// Returns the number of newly created links.
    pub async fn relink_sources(&mut self, snapshot: &PipeWireSnapshot) -> usize {
        let mut relinked = 0usize;

        // Pre-identify node IDs whose exact `(node_id, serial)` is still active for each source,
        // so a missing source's fallback matcher can never steal another active source's node.
        let mut active_by_source: Vec<Option<u32>> = self
            .sources
            .iter()
            .map(|s| {
                snapshot
                    .nodes
                    .iter()
                    .find(|n| n.id == s.node_id && n.serial == s.serial)
                    .map(|n| n.id)
            })
            .collect();
        let mut newly_claimed: HashSet<u32> = HashSet::new();

        for idx in 0..self.sources.len() {
            let mut claimed_by_others: HashSet<u32> = newly_claimed.clone();
            for (other_idx, other_id) in active_by_source.iter().enumerate() {
                if other_idx != idx
                    && let Some(id) = *other_id
                {
                    claimed_by_others.insert(id);
                }
            }

            let matched_node =
                select_relink_node(&self.sources[idx], &snapshot.nodes, &claimed_by_others);
            let Some(node) = matched_node else {
                continue;
            };
            newly_claimed.insert(node.id);
            active_by_source[idx] = Some(node.id);

            let source = &mut self.sources[idx];
            let src_ports = resolve_source_ports(&node, &snapshot.ports);
            if src_ports.is_empty() {
                continue;
            }

            let mut node_relinked = false;
            let mut warned_channel_mismatch = false;
            for (src_port, &ch_idx) in src_ports.iter().zip(source.channel_indices.iter()) {
                let Some(&dst_port_id) = self.capture_input_port_ids.get(ch_idx as usize) else {
                    continue;
                };
                let already_linked = snapshot
                    .links
                    .iter()
                    .any(|l| l.output_port_id == src_port.id && l.input_port_id == dst_port_id);
                if already_linked {
                    continue;
                }
                if !warned_channel_mismatch && src_ports.len() != source.channel_indices.len() {
                    warned_channel_mismatch = true;
                    warn!(
                        target = %source.target,
                        node_id = node.id,
                        expected_channels = source.channel_indices.len(),
                        actual_channels = src_ports.len(),
                        "Restarted PipeWire source exposed a different channel count than reserved AUX slots"
                    );
                }
                match pw_link_ports(src_port.id, dst_port_id).await {
                    Ok(()) => {
                        relinked += 1;
                        node_relinked = true;
                    }
                    Err(err) => {
                        warn!(
                            target = %source.target,
                            src_port = src_port.id,
                            dst_port = dst_port_id,
                            error = %err,
                            "Hot-relink failed for multi-stream source port"
                        );
                    }
                }
            }

            if node_relinked && (source.node_id != node.id || source.serial != node.serial) {
                info!(
                    target = %source.target,
                    old_node_id = source.node_id,
                    new_node_id = node.id,
                    channels = ?source.channel_indices,
                    "Hot-relinked restarted PipeWire source onto reserved AUX ports"
                );
                source.node_id = node.id;
                source.serial = node.serial;
            }
        }
        relinked
    }

    pub fn capture_id(&self) -> u64 {
        self.proc.id
    }

    pub async fn stop(mut self) {
        debug!(
            node_name = %self.capture_node_name,
            node_id = self.capture_node_id,
            channels = self.spec.channels,
            "Stopping multi-channel pw-record process"
        );
        self.proc.stop().await;
    }
}

impl PwRecorderProcess {
    pub async fn spawn(
        node: &PipeWireNode,
        spec: PcmSpec,
    ) -> Result<(Self, mpsc::Receiver<PwStreamEvent>)> {
        let args = build_pw_record_args(node, &spec);

        let mut proc = PwChild::new(
            Command::new("pw-record")
                .args(&args)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .context("failed to spawn pw-record")?,
        );

        let rx = match spawn_pw_record_io_tasks(&mut proc, &spec) {
            Ok(rx) => rx,
            Err(err) => return proc.stop_with(err).await,
        };

        Ok((
            Self {
                target_serial: node.serial,
                node_id: node.id,
                spec,
                proc,
            },
            rx,
        ))
    }

    pub fn capture_id(&self) -> u64 {
        self.proc.id
    }

    pub async fn stop(mut self) {
        debug!(
            node_id = self.node_id,
            serial = self.target_serial,
            "Stopping pw-record process"
        );
        self.proc.stop().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE_PW_DUMP: &str = r#"[
      {
        "id": 42,
        "type": "PipeWire:Interface:Node",
        "info": {
          "props": {
            "media.class": "Audio/Sink",
            "node.name": "easyeffects_sink"
          }
        }
      },
      {
        "id": 77,
        "type": "PipeWire:Interface:Node",
        "info": {
          "props": {
            "media.class": "Stream/Output/Audio",
            "object.serial": 188,
            "application.name": "Amberol",
            "application.process.binary": "amberol",
            "node.name": "Amberol",
            "media.name": "Amberol"
          },
          "params": {
            "Props": [
              {
                "mute": false,
                "channelVolumes": [1.0, 1.0]
              }
            ]
          }
        }
      },
      {
        "id": 99,
        "type": "PipeWire:Interface:Node",
        "info": {
          "props": {
            "media.class": "Stream/Output/Audio",
            "object.serial": 205,
            "application.name": "Firefox",
            "application.process.binary": "firefox",
            "node.name": "Firefox",
            "media.name": "AudioStream"
          },
          "params": {
            "Props": [
              {
                "mute": false,
                "channelVolumes": [0.65, 0.65]
              }
            ]
          }
        }
      },
      {
        "id": 120,
        "type": "PipeWire:Interface:Node",
        "info": {
          "props": {
            "media.class": "Audio/Sink",
            "object.serial": 300,
            "node.name": "pipewire_recorder_capture",
            "node.description": "PipeWire Recorder Capture (100%)",
            "pipewire_recorder.role": "capture-sink"
          },
          "params": {
            "Props": [
              {
                "mute": false,
                "channelVolumes": [1.0, 1.0]
              }
            ]
          }
        }
      },
      {
        "id": 121,
        "type": "PipeWire:Interface:Node",
        "info": {
          "props": {
            "media.class": "Stream/Output/Audio",
            "object.serial": 301,
            "application.name": "PipeWire Recorder Playback",
            "application.process.binary": "pw-loopback",
            "node.name": "pipewire_recorder_capture.playback",
            "media.name": "PipeWire Recorder Playback",
            "pipewire_recorder.role": "loopback-playback"
          },
          "params": {
            "Props": [
              {
                "mute": false,
                "channelVolumes": [0.35, 0.35]
              }
            ]
          }
        }
      },
      {
        "id": 130,
        "type": "PipeWire:Interface:Node",
        "info": {
          "props": {
            "media.class": "Audio/Source",
            "object.serial": 400,
            "node.name": "alsa_input.usb-Blue_Yeti",
            "node.description": "Blue Yeti Stereo Microphone"
          }
        }
      },
      {
        "id": 131,
        "type": "PipeWire:Interface:Node",
        "info": {
          "props": {
            "media.class": "Audio/Source/Virtual",
            "object.serial": 401,
            "node.name": "rnnoise_source",
            "node.nick": "Noise Canceling Mic"
          }
        }
      }
    ]"#;

    #[test]
    fn parses_streams_sinks_and_sources_excluding_own_virtual_nodes() {
        let nodes = parse_pw_dump_output(SAMPLE_PW_DUMP).unwrap();
        assert_eq!(nodes.len(), 5);

        let sink = nodes.iter().find(|n| n.id == 42).unwrap();
        assert_eq!(sink.media_class, "Audio/Sink");
        assert_eq!(sink.app_name, "easyeffects_sink");
        assert!(!sink.is_app_stream());
        assert!(!sink.is_input_source());

        let amberol = nodes.iter().find(|n| n.id == 77).unwrap();
        assert_eq!(amberol.serial, 188);
        assert!(amberol.is_unity_volume());
        assert!(amberol.is_app_stream());
        assert_eq!(amberol.display_name(), "Amberol");

        let firefox = nodes.iter().find(|n| n.id == 99).unwrap();
        assert!(!firefox.is_unity_volume());
        assert!(firefox.is_app_stream());

        let mic = nodes.iter().find(|n| n.id == 130).unwrap();
        assert_eq!(mic.media_class, "Audio/Source");
        assert_eq!(mic.app_name, "Blue Yeti Stereo Microphone");
        assert!(mic.is_input_source());
        assert!(!mic.is_app_stream());
        assert_eq!(mic.display_name(), "Blue Yeti Stereo Microphone");

        let virtual_mic = nodes.iter().find(|n| n.id == 131).unwrap();
        assert_eq!(virtual_mic.media_class, "Audio/Source/Virtual");
        assert_eq!(virtual_mic.app_name, "Noise Canceling Mic");
        assert!(virtual_mic.is_input_source());

        // Own capture-sink (120) and loopback-playback (121) must be excluded
        assert!(nodes.iter().all(|n| n.id != 120 && n.id != 121));
    }

    #[test]
    fn matches_by_name_binary_or_serial_and_prioritizes_app_streams() {
        let nodes = parse_pw_dump_output(SAMPLE_PW_DUMP).unwrap();
        assert_eq!(find_matching_node(&nodes, "amberol").unwrap().serial, 188);
        assert_eq!(find_matching_node(&nodes, "FIREFOX").unwrap().serial, 205);
        assert_eq!(find_matching_node(&nodes, "205").unwrap().id, 99);
        assert_eq!(
            find_matching_node(&nodes, "easyeffects_sink").unwrap().id,
            42
        );
        assert_eq!(find_matching_node(&nodes, "Blue Yeti").unwrap().id, 130);
        assert!(find_matching_node(&nodes, "vlc").is_none());
        assert_eq!(
            find_matching_node(&nodes, "io.github.example.Amberol.Sandboxed")
                .unwrap()
                .serial,
            188
        );
        assert!(find_matching_node(&nodes, "io.github.example.vlc").is_none());
        assert_eq!(find_matching_node(&nodes, "amberol.").unwrap().serial, 188);
        assert!(find_matching_node(&nodes, "..").is_none());
        assert!(find_matching_node(&nodes, "io.github..vlc").is_none());

        // Ambiguous name: Stream/Output/Audio wins over Audio/Sink
        let ambiguous = vec![
            PipeWireNode {
                id: 10,
                serial: 100,
                node_name: "Studio".to_string(),
                app_name: "Studio".to_string(),
                binary_name: String::new(),
                media_name: String::new(),
                media_class: "Audio/Sink".to_string(),
                pid: None,
                state: NodeState::Running,
                native_rate: None,
                native_channels: None,
                native_format: None,
                channel_positions: vec![],
                channel_volumes: vec![],
                mute: false,
            },
            PipeWireNode {
                id: 11,
                serial: 101,
                node_name: "Studio".to_string(),
                app_name: "Studio".to_string(),
                binary_name: "studio".to_string(),
                media_name: String::new(),
                media_class: "Stream/Output/Audio".to_string(),
                pid: None,
                state: NodeState::Running,
                native_rate: None,
                native_channels: None,
                native_format: None,
                channel_positions: vec![],
                channel_volumes: vec![],
                mute: false,
            },
        ];
        assert_eq!(find_matching_node(&ambiguous, "studio").unwrap().id, 11);
        assert_eq!(find_matching_node(&ambiguous, "stud").unwrap().id, 11);
        // Exact serial still selects the sink explicitly
        assert_eq!(find_matching_node(&ambiguous, "100").unwrap().id, 10);
    }

    #[test]
    fn numeric_target_prefers_serial_and_name_match_prefers_running() {
        let mk = |id, serial, state| PipeWireNode {
            id,
            serial,
            node_name: "player".to_string(),
            app_name: "Player".to_string(),
            binary_name: "player".to_string(),
            media_name: String::new(),
            media_class: "Stream/Output/Audio".to_string(),
            pid: None,
            state,
            native_rate: None,
            native_channels: None,
            native_format: None,
            channel_positions: vec![],
            channel_volumes: vec![],
            mute: false,
        };
        // node 1 has id 50, node 2 has serial 50: serial wins despite order
        let nodes = vec![mk(50, 500, NodeState::Idle), mk(7, 50, NodeState::Running)];
        assert_eq!(find_matching_node(&nodes, "50").unwrap().id, 7);
        // id fallback when no serial matches
        assert_eq!(find_matching_node(&nodes, "7").unwrap().id, 7);
        // two exact matches, idle first: Running wins; substring tier too
        assert_eq!(find_matching_node(&nodes, "player").unwrap().id, 7);
        assert_eq!(find_matching_node(&nodes, "play").unwrap().id, 7);
        // no Running match: first match
        let idle = vec![mk(1, 10, NodeState::Idle), mk(2, 20, NodeState::Suspended)];
        assert_eq!(find_matching_node(&idle, "player").unwrap().id, 1);
    }

    #[test]
    fn capture_sink_owner_pids_match_role_or_name() {
        let raw = r#"[
            {"id": 10, "type": "PipeWire:Interface:Client", "info": {"props": {
                "application.process.id": 300}}},
            {"id": 11, "type": "PipeWire:Interface:Client", "info": {"props": {
                "pipewire.sec.pid": 200}}},
            {"id": 1, "type": "PipeWire:Interface:Node", "info": {"props": {
                "media.class": "Audio/Sink", "node.name": "old_name",
                "pipewire_recorder.role": "capture-sink", "client.id": 10}}},
            {"id": 2, "type": "PipeWire:Interface:Node", "info": {"props": {
                "media.class": "Audio/Sink", "node.name": "my_sink",
                "client.id": 11}}},
            {"id": 3, "type": "PipeWire:Interface:Node", "info": {"props": {
                "media.class": "Audio/Sink", "node.name": "other",
                "application.process.id": 100}}},
            {"id": 4, "type": "PipeWire:Interface:Node", "info": {"props": {
                "media.class": "Audio/Sink", "node.name": "my_sink",
                "pipewire_recorder.role": "capture-sink", "application.process.id": 200}}}
        ]"#;
        let objects: Vec<RawPwObject> = serde_json::from_str(raw).unwrap();
        assert_eq!(capture_sink_owner_pids(&objects, "my_sink"), vec![200, 300]);
        let sinks = parse_sinks_with_pid(&objects);
        assert_eq!(sinks[0].1, Some(300));
        assert_eq!(sinks[1].1, Some(200));
        // Waiting for our own loopback's PID must not grab a stale/foreign same-named sink.
        assert!(pick_sink_by_name(sinks.clone(), "my_sink", Some(999)).is_none());
        assert_eq!(
            pick_sink_by_name(sinks.clone(), "my_sink", Some(200))
                .unwrap()
                .id,
            2
        );
        assert_eq!(
            pick_sink_by_name(sinks, "my_sink", None).unwrap().node_name,
            "my_sink"
        );
        assert_eq!(
            proc_parent_pid(std::process::id()),
            Some(std::os::unix::process::parent_id())
        );
    }

    #[test]
    fn pw_record_args_include_anti_dsp_props_and_sink_flag_only_for_sinks() {
        let nodes = parse_pw_dump_output(SAMPLE_PW_DUMP).unwrap();
        let sink = nodes.iter().find(|n| n.id == 42).unwrap();
        let stream = nodes.iter().find(|n| n.id == 77).unwrap();
        let mic = nodes.iter().find(|n| n.id == 130).unwrap();

        let extract_props = |args: &[String]| -> serde_json::Value {
            let idx = args.iter().position(|a| a == "-P").expect("-P flag");
            serde_json::from_str(&args[idx + 1]).expect("valid JSON props")
        };

        let spec24 = PcmSpec::new(96_000, 2, SampleFormat::S24);
        let sink_args = build_pw_record_args(sink, &spec24);
        // S24 explicitly requests 4-byte S32LE wire format from pw-record and packs to 3-byte S24LE
        assert!(sink_args.windows(2).any(|w| w == ["--format", "s32"]));
        assert!(sink_args.windows(2).any(|w| w == ["--rate", "96000"]));
        assert_eq!(sink_args.last().map(String::as_str), Some("-"));
        let sink_props = extract_props(&sink_args);
        assert_eq!(sink_props["dither.method"], "none");
        assert_eq!(sink_props["channelmix.upmix"], false);
        assert_eq!(sink_props["channelmix.normalize"], false);
        assert_eq!(sink_props["stream.dont-remix"], true);
        assert_eq!(sink_props["node.dont-fallback"], true);
        assert_eq!(sink_props["stream.capture.sink"], true);

        let spec16 = PcmSpec::new(48_000, 2, SampleFormat::S16);
        let stream_args = build_pw_record_args(stream, &spec16);
        let stream_props = extract_props(&stream_args);
        assert_eq!(stream_props["dither.method"], "none");
        assert_eq!(stream_props["channelmix.upmix"], false);
        assert_eq!(stream_props["channelmix.normalize"], false);
        assert_eq!(stream_props["stream.dont-remix"], true);
        assert_eq!(stream_props["node.dont-fallback"], true);
        assert!(stream_props.get("stream.capture.sink").is_none());

        let mic_args = build_pw_record_args(mic, &spec16);
        let mic_props = extract_props(&mic_args);
        assert_eq!(mic_props["dither.method"], "none");
        assert_eq!(mic_props["node.dont-fallback"], true);
        assert!(mic_props.get("stream.capture.sink").is_none());
    }

    #[test]
    fn decode_pw_record_wire_chunk_packs_s32_wire_frames_to_s24_across_arbitrary_splits() {
        let spec24 = PcmSpec::new(44_100, 2, SampleFormat::S24);
        // 3 stereo frames of S32LE wire data (3 * 2 * 4 = 24 wire bytes -> 3 * 2 * 3 = 18 packed bytes)
        let samples_s24: [i32; 6] = [100_000, -100_000, 8_388_607, -8_388_608, 0, -1];
        let mut wire = Vec::new();
        for &s in &samples_s24 {
            wire.extend_from_slice(&(s << 8).to_le_bytes());
        }

        // Feed in adversarial non-aligned chunks (3, 4, 2, 7, 5, 3 bytes)
        let mut pending = Vec::new();
        let mut packed = Vec::new();
        for split in [
            &wire[0..3],
            &wire[3..7],
            &wire[7..9],
            &wire[9..16],
            &wire[16..21],
            &wire[21..24],
        ] {
            if let Some(chunk) = decode_pw_record_wire_chunk(&mut pending, split, &spec24) {
                assert_eq!(chunk.len() % spec24.bytes_per_frame(), 0);
                packed.extend_from_slice(&chunk);
            }
        }
        assert!(pending.is_empty());
        assert_eq!(packed.len(), 18);

        for (i, &expected) in samples_s24.iter().enumerate() {
            let b = &packed[i * 3..i * 3 + 3];
            let sign = if b[2] & 0x80 != 0 { 0xFF } else { 0x00 };
            assert_eq!(i32::from_le_bytes([b[0], b[1], b[2], sign]), expected);
        }
    }

    #[test]
    fn parses_virtual_sink_and_loopback_playback_separately() {
        let sinks = parse_pw_dump_sinks(SAMPLE_PW_DUMP).unwrap();
        assert_eq!(sinks.len(), 2);
        let capture_sink = sinks
            .iter()
            .find(|s| s.node_name == "pipewire_recorder_capture")
            .unwrap();
        assert_eq!(capture_sink.id, 120);
        assert_eq!(capture_sink.serial, 300);
        assert_eq!(
            capture_sink.recorder_role.as_deref(),
            Some(CAPTURE_SINK_ROLE)
        );

        let playbacks = parse_pw_dump_loopback_playbacks(SAMPLE_PW_DUMP).unwrap();
        assert_eq!(playbacks.len(), 1);
        assert_eq!(playbacks[0].id, 121);
        assert_eq!(playbacks[0].display_volume(), "35%");
    }

    #[test]
    fn builds_valid_loopback_json_props() {
        let cfg = VirtualSinkConfig {
            enabled: true,
            playback_target: Some("easyeffects_sink".to_string()),
            ..Default::default()
        };

        let (cap_raw, play_raw) = build_loopback_props(&cfg, Some(96_000), 2, &[]);
        let cap: serde_json::Value = serde_json::from_str(&cap_raw).unwrap();
        let play: serde_json::Value = serde_json::from_str(&play_raw).unwrap();

        assert_eq!(cap["media.class"], "Audio/Sink");
        assert_eq!(cap["node.name"], "pipewire_recorder_capture");
        assert_eq!(cap["priority.session"], 0);
        assert_eq!(cap["priority.driver"], 0);
        assert_eq!(cap["monitor.channel-volumes"], false);
        assert_eq!(cap["dither.method"], "none");
        assert_eq!(cap["channelmix.upmix"], false);
        assert_eq!(cap["channelmix.normalize"], false);
        assert_eq!(cap["audio.rate"], 96_000);
        assert!(cap.get("resample.disable").is_none());
        assert_eq!(cap["audio.channels"], 2);
        assert_eq!(cap[RECORDER_ROLE_PROP], CAPTURE_SINK_ROLE);
        assert_eq!(cap["audio.position"], serde_json::json!(["FL", "FR"]));

        assert_eq!(play["media.class"], "Stream/Output/Audio");
        assert_eq!(play["node.name"], "pipewire_recorder_capture.playback");
        assert_eq!(play["node.passive"], true);
        assert_eq!(play["dither.method"], "none");
        assert_eq!(play["audio.rate"], 96_000);
        assert_eq!(play["audio.channels"], 2);
        assert_eq!(play[RECORDER_ROLE_PROP], LOOPBACK_PLAYBACK_ROLE);
        assert_eq!(play["audio.position"], serde_json::json!(["FL", "FR"]));
        assert_eq!(play["target.object"], "easyeffects_sink");

        // Auto sample rate (None): do not pin audio.rate; disable resampling so loopback follows graph clock
        let (auto_cap_raw, auto_play_raw) = build_loopback_props(&cfg, None, 2, &[]);
        let auto_cap: serde_json::Value = serde_json::from_str(&auto_cap_raw).unwrap();
        let auto_play: serde_json::Value = serde_json::from_str(&auto_play_raw).unwrap();
        assert!(auto_cap.get("audio.rate").is_none());
        assert_eq!(auto_cap["resample.disable"], true);
        assert_eq!(auto_cap["dither.method"], "none");
        assert!(auto_play.get("audio.rate").is_none());
        assert_eq!(auto_play["resample.disable"], true);
    }

    #[test]
    fn parses_node_state_format_props_and_settings_clock_metadata() {
        let fixture = r#"[
          {
            "id": 0,
            "type": "PipeWire:Interface:Core",
            "info": {
              "props": {
                "default.clock.rate": 48000,
                "default.clock.allowed-rates": "[ 44100, 48000 ]"
              }
            }
          },
          {
            "id": 41,
            "type": "PipeWire:Interface:Metadata",
            "props": {
              "metadata.name": "settings"
            },
            "metadata": [
              { "subject": 0, "key": "clock.rate", "type": "", "value": 48000 },
              { "subject": 0, "key": "clock.allowed-rates", "type": "", "value": "[ 44100, 48000, 96000 ]" },
              { "subject": 0, "key": "clock.force-rate", "type": "", "value": 0 }
            ]
          },
          {
            "id": 200,
            "type": "PipeWire:Interface:Node",
            "info": {
              "state": "running",
              "props": {
                "media.class": "Stream/Output/Audio",
                "object.serial": 500,
                "application.name": "Strawberry",
                "application.process.binary": "strawberry",
                "node.name": "Strawberry",
                "node.rate": "1/96000"
              },
              "params": {
                "Format": [
                  {
                    "mediaType": "audio",
                    "mediaSubtype": "raw",
                    "format": "S24LE",
                    "rate": 96000,
                    "channels": 2,
                    "position": ["FL", "FR"]
                  }
                ],
                "Props": [
                  { "mute": false, "channelVolumes": [1.0, 1.0] }
                ]
              }
            }
          },
          {
            "id": 201,
            "type": "PipeWire:Interface:Node",
            "info": {
              "state": "suspended",
              "props": {
                "media.class": "Stream/Output/Audio",
                "object.serial": 501,
                "application.name": "MPV",
                "node.name": "mpv",
                "node.rate": "1/44100",
                "audio.channels": 6,
                "audio.format": "S16LE"
              }
            }
          }
        ]"#;

        let snap = parse_pw_dump_snapshot(fixture).unwrap();
        assert_eq!(snap.clock.rate, Some(48_000));
        assert_eq!(snap.clock.allowed_rates, vec![44_100, 48_000, 96_000]);
        assert_eq!(snap.clock.force_rate, None);

        let strawberry = snap.nodes.iter().find(|n| n.id == 200).unwrap();
        assert_eq!(strawberry.state, NodeState::Running);
        assert_eq!(strawberry.native_rate, Some(96_000));
        assert_eq!(strawberry.native_channels, Some(2));
        assert_eq!(strawberry.native_format.as_deref(), Some("S24LE"));
        assert_eq!(strawberry.channel_positions, vec!["FL", "FR"]);

        let mpv = snap.nodes.iter().find(|n| n.id == 201).unwrap();
        assert_eq!(mpv.state, NodeState::Suspended);
        assert_eq!(mpv.native_rate, Some(44_100));
        assert_eq!(mpv.native_channels, Some(6));
        assert_eq!(mpv.native_format.as_deref(), Some("S16LE"));

        // Explicit empty clock.allowed-rates in settings must override Core's default.clock.allowed-rates
        let empty_override = r#"[
          {
            "id": 0,
            "type": "PipeWire:Interface:Core",
            "info": {
              "props": {
                "default.clock.rate": 48000,
                "default.clock.allowed-rates": "[ 44100, 48000 ]"
              }
            }
          },
          {
            "id": 41,
            "type": "PipeWire:Interface:Metadata",
            "props": { "metadata.name": "settings" },
            "metadata": [
              { "subject": 0, "key": "clock.rate", "type": "", "value": 48000 },
              { "subject": 0, "key": "clock.allowed-rates", "type": "", "value": "[]" }
            ]
          }
        ]"#;
        let clock_empty = parse_pw_dump_snapshot(empty_override).unwrap().clock;
        assert_eq!(clock_empty.rate, Some(48_000));
        assert!(clock_empty.allowed_rates.is_empty());

        // Regression: when PipeWire reports both an internal F32P graph entry (48 kHz) and
        // the client stream's native entry (S16LE / 44.1 kHz / 6ch), take rate/channels/positions
        // from the native entry as a whole so clock resampling is not masked.
        let dual_format = r#"[
          {
            "id": 210,
            "type": "PipeWire:Interface:Node",
            "info": {
              "state": "running",
              "props": {
                "media.class": "Stream/Output/Audio",
                "object.serial": 510,
                "application.name": "Player",
                "node.name": "Player"
              },
              "params": {
                "Format": [
                  {
                    "mediaType": "audio",
                    "mediaSubtype": "raw",
                    "format": "F32P",
                    "rate": 48000,
                    "channels": 2,
                    "position": ["FL", "FR"]
                  },
                  {
                    "mediaType": "audio",
                    "mediaSubtype": "raw",
                    "format": "S16LE",
                    "rate": 44100,
                    "channels": 6,
                    "position": ["FL", "FR", "FC", "LFE", "RL", "RR"]
                  }
                ]
              }
            }
          }
        ]"#;
        let dual_snap = parse_pw_dump_snapshot(dual_format).unwrap();
        let dual_node = &dual_snap.nodes[0];
        assert_eq!(dual_node.native_format.as_deref(), Some("S16LE"));
        assert_eq!(dual_node.native_rate, Some(44_100));
        assert_eq!(dual_node.native_channels, Some(6));
        assert_eq!(
            dual_node.channel_positions,
            vec!["FL", "FR", "FC", "LFE", "RL", "RR"]
        );
    }

    #[test]
    fn evaluate_bit_exact_status_covers_all_variants() {
        let mut node = PipeWireNode {
            id: 1,
            serial: 10,
            node_name: "Player".to_string(),
            app_name: "Player".to_string(),
            binary_name: "player".to_string(),
            media_name: "Music".to_string(),
            media_class: "Stream/Output/Audio".to_string(),
            pid: None,
            state: NodeState::Running,
            native_rate: Some(96_000),
            native_channels: Some(2),
            native_format: Some("S24LE".to_string()),
            channel_positions: vec!["FL".to_string(), "FR".to_string()],
            channel_volumes: vec![1.0, 1.0],
            mute: false,
        };
        let clock_ok = PipeWireClockInfo {
            rate: Some(48_000),
            allowed_rates: vec![44_100, 48_000, 96_000],
            force_rate: None,
        };
        let spec_ok = PcmSpec::new(96_000, 2, SampleFormat::S24);

        // Verified
        let (st, detail) = evaluate_bit_exact_status(&node, &spec_ok, &clock_ok);
        assert_eq!(st, BitExactStatus::Verified);
        assert!(detail.is_none());

        // Verified when F32P source captured as S24 (FLAC lossless mantissa preservation)
        node.native_format = Some("F32P".to_string());
        let (st, _) = evaluate_bit_exact_status(&node, &spec_ok, &clock_ok);
        assert_eq!(st, BitExactStatus::Verified);
        node.native_format = Some("S24LE".to_string());

        // ClockResampled (forced clock mismatch)
        let clock_forced = PipeWireClockInfo {
            rate: Some(48_000),
            allowed_rates: vec![44_100, 48_000, 96_000],
            force_rate: Some(48_000),
        };
        let (st, detail) = evaluate_bit_exact_status(&node, &spec_ok, &clock_forced);
        assert_eq!(
            st,
            BitExactStatus::ClockResampled {
                source_rate: 96_000,
                graph_rate: 48_000,
            }
        );
        assert!(detail.unwrap().contains("clock.force-rate"));

        // ClockResampled (source rate not in allowed_rates)
        let clock_limited = PipeWireClockInfo {
            rate: Some(48_000),
            allowed_rates: vec![48_000],
            force_rate: None,
        };
        let (st, detail) = evaluate_bit_exact_status(&node, &spec_ok, &clock_limited);
        assert_eq!(
            st,
            BitExactStatus::ClockResampled {
                source_rate: 96_000,
                graph_rate: 48_000,
            }
        );
        assert!(detail.unwrap().contains("default.clock.allowed-rates"));

        // BitDepthReduced (S24LE captured as S16)
        let spec_s16 = PcmSpec::new(96_000, 2, SampleFormat::S16);
        let (st, detail) = evaluate_bit_exact_status(&node, &spec_s16, &clock_ok);
        assert_eq!(
            st,
            BitExactStatus::BitDepthReduced {
                source_format: "S24LE".to_string(),
                capture_format: SampleFormat::S16,
            }
        );
        assert!(detail.is_some());

        // ChannelCountChanged (6ch captured as 2ch)
        node.native_channels = Some(6);
        let (st, detail) = evaluate_bit_exact_status(&node, &spec_ok, &clock_ok);
        assert_eq!(
            st,
            BitExactStatus::ChannelCountChanged {
                source_channels: 6,
                capture_channels: 2,
            }
        );
        assert!(detail.is_some());

        // Unverified (missing native_rate)
        node.native_rate = None;
        let (st, detail) = evaluate_bit_exact_status(&node, &spec_ok, &clock_ok);
        assert_eq!(st, BitExactStatus::Unverified);
        assert!(detail.is_some());
    }

    #[test]
    fn align_pcm_chunk_preserves_frame_boundaries_across_arbitrary_splits() {
        // S24 stereo = 6 bytes per frame
        let bytes_per_frame = 6;
        let original: Vec<u8> = (0u8..24).collect(); // 4 complete frames
        let mut pending = Vec::new();
        let mut reassembled = Vec::new();

        for chunk in [
            &original[0..5],
            &original[5..7],
            &original[7..14],
            &original[14..24],
        ] {
            if let Some(aligned) = align_pcm_chunk(&mut pending, chunk, bytes_per_frame) {
                assert_eq!(aligned.len() % bytes_per_frame, 0);
                reassembled.extend_from_slice(&aligned);
            }
        }
        assert!(pending.is_empty());
        assert_eq!(reassembled, original);
    }

    #[test]
    fn parses_ports_and_links_and_resolves_source_ports_in_deterministic_order() {
        let dump = r#"[
          {
            "id": 42,
            "type": "PipeWire:Interface:Node",
            "info": {
              "state": "running",
              "props": {
                "media.class": "Audio/Sink",
                "object.serial": 100,
                "node.name": "alsa_output.pci",
                "node.description": "System Output"
              }
            }
          },
          {
            "id": 130,
            "type": "PipeWire:Interface:Node",
            "info": {
              "state": "running",
              "props": {
                "media.class": "Audio/Source",
                "object.serial": 200,
                "node.name": "alsa_input.usb-mic",
                "node.description": "USB Microphone"
              }
            }
          },
          {
            "id": 77,
            "type": "PipeWire:Interface:Node",
            "info": {
              "state": "running",
              "props": {
                "media.class": "Stream/Output/Audio",
                "object.serial": 300,
                "application.name": "Discord",
                "node.name": "Discord"
              }
            }
          },
          {
            "id": 500,
            "type": "PipeWire:Interface:Port",
            "info": {
              "direction": "input",
              "props": {
                "node.id": 42,
                "port.direction": "in",
                "audio.channel": "FL",
                "port.name": "playback_FL"
              }
            }
          },
          {
            "id": 502,
            "type": "PipeWire:Interface:Port",
            "info": {
              "direction": "output",
              "props": {
                "node.id": 42,
                "port.direction": "out",
                "port.monitor": true,
                "audio.channel": "FR",
                "port.name": "monitor_FR"
              }
            }
          },
          {
            "id": 501,
            "type": "PipeWire:Interface:Port",
            "info": {
              "direction": "output",
              "props": {
                "node.id": 42,
                "port.direction": "out",
                "port.monitor": true,
                "audio.channel": "FL",
                "port.name": "monitor_FL"
              }
            }
          },
          {
            "id": 503,
            "type": "PipeWire:Interface:Port",
            "info": {
              "direction": "output",
              "props": {
                "node.id": 42,
                "port.direction": "out",
                "port.monitor": false,
                "audio.channel": "AUX0",
                "port.name": "non_monitor_out"
              }
            }
          },
          {
            "id": 504,
            "type": "PipeWire:Interface:Port",
            "info": {
              "direction": "output",
              "props": {
                "node.id": 130,
                "port.direction": "out",
                "audio.channel": "MONO",
                "port.name": "capture_MONO",
                "format.dsp": "32 bit float mono audio"
              }
            }
          },
          {
            "id": 505,
            "type": "PipeWire:Interface:Port",
            "info": {
              "direction": "output",
              "props": {
                "node.id": 130,
                "port.direction": "out",
                "port.name": "midi_out",
                "format.dsp": "8 bit raw midi"
              }
            }
          },
          {
            "id": 507,
            "type": "PipeWire:Interface:Port",
            "info": {
              "direction": "output",
              "props": {
                "node.id": 77,
                "port.direction": "out",
                "audio.channel": "RR",
                "port.name": "output_RR"
              }
            }
          },
          {
            "id": 506,
            "type": "PipeWire:Interface:Port",
            "info": {
              "direction": "output",
              "props": {
                "node.id": 77,
                "port.direction": "out",
                "audio.channel": "FL",
                "port.name": "output_FL"
              }
            }
          },
          {
            "id": 508,
            "type": "PipeWire:Interface:Port",
            "info": {
              "direction": "output",
              "props": {
                "node.id": 77,
                "port.direction": "out",
                "audio.channel": "FR",
                "port.name": "output_FR"
              }
            }
          },
          {
            "id": 509,
            "type": "PipeWire:Interface:Port",
            "info": {
              "direction": "output",
              "props": {
                "node.id": 77,
                "port.direction": "out",
                "audio.channel": "RL",
                "port.name": "output_RL"
              }
            }
          },
          {
            "id": 900,
            "type": "PipeWire:Interface:Link",
            "info": {
              "output-node-id": 42,
              "output-port-id": 501,
              "input-node-id": 800,
              "input-port-id": 801
            }
          }
        ]"#;

        let snap = parse_pw_dump_snapshot(dump).unwrap();
        // MIDI port (505) must be skipped
        assert!(snap.ports.iter().all(|p| p.id != 505));
        assert_eq!(snap.links.len(), 1);
        assert_eq!(snap.links[0].output_port_id, 501);
        assert_eq!(snap.links[0].input_port_id, 801);

        let sink = snap.nodes.iter().find(|n| n.id == 42).unwrap();
        let sink_ports = resolve_source_ports(sink, &snap.ports);
        // Only monitor out ports, sorted FL then FR (not playback_FL or non_monitor_out)
        assert_eq!(
            sink_ports.iter().map(|p| p.id).collect::<Vec<_>>(),
            vec![501, 502]
        );
        assert_eq!(
            sink_ports
                .iter()
                .map(effective_port_channel_label)
                .collect::<Vec<_>>(),
            vec!["FL", "FR"]
        );

        let mic = snap.nodes.iter().find(|n| n.id == 130).unwrap();
        let mic_ports = resolve_source_ports(mic, &snap.ports);
        assert_eq!(mic_ports.len(), 1);
        assert_eq!(mic_ports[0].id, 504);
        assert_eq!(effective_port_channel_label(&mic_ports[0]), "MONO");

        let app = snap.nodes.iter().find(|n| n.id == 77).unwrap();
        let app_ports = resolve_source_ports(app, &snap.ports);
        assert_eq!(
            app_ports
                .iter()
                .map(effective_port_channel_label)
                .collect::<Vec<_>>(),
            vec!["FL", "FR", "RL", "RR"]
        );

        let sources = build_channel_sources(&[
            ("alsa_output.pci".to_string(), sink.clone(), sink_ports),
            ("alsa_input.usb-mic".to_string(), mic.clone(), mic_ports),
        ]);
        assert_eq!(sources.len(), 2);
        assert_eq!(sources[0].display_name, "System Output");
        assert_eq!(sources[0].channel_indices, vec![0, 1]);
        assert_eq!(sources[0].channel_names, vec!["FL", "FR"]);
        assert_eq!(sources[1].display_name, "USB Microphone");
        assert_eq!(sources[1].channel_indices, vec![2]);
        assert_eq!(sources[1].channel_names, vec!["MONO"]);
    }

    #[test]
    fn deterministic_channel_ordering_handles_standard_and_numeric_aux_channels() {
        let ports = vec![
            PipeWirePort {
                id: 10,
                node_id: 1,
                direction: "in".to_string(),
                is_monitor: false,
                channel: "AUX10".to_string(),
                port_name: "input_AUX10".to_string(),
            },
            PipeWirePort {
                id: 11,
                node_id: 1,
                direction: "in".to_string(),
                is_monitor: false,
                channel: "AUX2".to_string(),
                port_name: "input_AUX2".to_string(),
            },
            PipeWirePort {
                id: 12,
                node_id: 1,
                direction: "in".to_string(),
                is_monitor: false,
                channel: "AUX0".to_string(),
                port_name: "input_AUX0".to_string(),
            },
            PipeWirePort {
                id: 13,
                node_id: 1,
                direction: "in".to_string(),
                is_monitor: false,
                channel: "AUX1".to_string(),
                port_name: "input_AUX1".to_string(),
            },
        ];

        let sorted = resolve_input_ports(1, &ports);
        assert_eq!(
            sorted
                .iter()
                .map(|p| p.channel.as_str())
                .collect::<Vec<_>>(),
            vec!["AUX0", "AUX1", "AUX2", "AUX10"]
        );
    }

    #[test]
    fn multi_channel_pw_record_args_include_aux_positions_and_no_autoconnect() {
        let spec = PcmSpec {
            sample_rate: 48_000,
            channels: 5,
            format: SampleFormat::S24,
            channel_positions: (0..5).map(|i| format!("AUX{i}")).collect(),
        };
        let args = build_multi_pw_record_args("pipewire_recorder_multi_1234_1", &spec);
        assert!(args.contains(&"--raw".to_string()));
        assert!(!args.contains(&"--target".to_string()));
        assert!(args.windows(2).any(|w| w == ["--format", "s32"]));
        assert!(args.windows(2).any(|w| w == ["--rate", "48000"]));
        assert!(args.windows(2).any(|w| w == ["--channels", "5"]));
        assert!(
            args.windows(2)
                .any(|w| w == ["--channel-map", "AUX0,AUX1,AUX2,AUX3,AUX4"])
        );
        assert!(args.windows(2).any(|w| w == ["--volume", "1.0"]));
        assert_eq!(args.last().map(String::as_str), Some("-"));

        let p_idx = args.iter().position(|a| a == "-P").unwrap();
        let props: serde_json::Value = serde_json::from_str(&args[p_idx + 1]).unwrap();
        assert_eq!(props["node.name"], "pipewire_recorder_multi_1234_1");
        assert_eq!(props["node.autoconnect"], false);
        assert_eq!(props["node.dont-fallback"], true);
        assert_eq!(props["stream.dont-remix"], true);
        assert_eq!(props["channelmix.disable"], true);
        assert_eq!(props["dither.method"], "none");
        assert_eq!(
            props["audio.position"],
            serde_json::json!(["AUX0", "AUX1", "AUX2", "AUX3", "AUX4"])
        );
    }

    #[test]
    fn select_relink_node_never_steals_claimed_nodes_and_checks_serial() {
        let make_node = |id: u32, serial: u32, name: &str| PipeWireNode {
            id,
            serial,
            node_name: name.to_string(),
            app_name: name.to_string(),
            binary_name: name.to_ascii_lowercase(),
            media_name: name.to_string(),
            media_class: "Stream/Output/Audio".to_string(),
            pid: None,
            state: NodeState::Running,
            native_rate: Some(48_000),
            native_channels: Some(2),
            native_format: Some("F32P".to_string()),
            channel_positions: vec!["FL".into(), "FR".into()],
            channel_volumes: vec![1.0, 1.0],
            mute: false,
        };

        let active_firefox = make_node(10, 100, "Firefox");
        let recycled_other_app = make_node(20, 999, "Spotify"); // same id=20, different serial
        let restarted_discord = make_node(30, 300, "Discord");

        // Case 1: Missing source with a broad matcher ("Firefox") must NOT steal node 10
        // because node 10 is claimed by another active source.
        let missing_src = ChannelSource {
            target: "Firefox".to_string(),
            node_id: 99,
            serial: 990,
            display_name: "Firefox Tab 2".to_string(),
            media_class: "Stream/Output/Audio".to_string(),
            channel_indices: vec![2, 3],
            channel_names: vec!["FL".into(), "FR".into()],
        };
        let claimed: HashSet<u32> = [10u32].into_iter().collect();
        assert!(
            select_relink_node(
                &missing_src,
                std::slice::from_ref(&active_firefox),
                &claimed
            )
            .is_none(),
            "missing source must not steal a node claimed by another active source"
        );

        // Case 2: Recycled node ID (id=20, old serial=200 vs new serial=999 belonging to Spotify)
        // must NOT match the fast path, and instead relinks to the restarted Discord node (id=30).
        let discord_src = ChannelSource {
            target: "Discord".to_string(),
            node_id: 20,
            serial: 200,
            display_name: "Discord".to_string(),
            media_class: "Stream/Output/Audio".to_string(),
            channel_indices: vec![2, 3],
            channel_names: vec!["FL".into(), "FR".into()],
        };
        let nodes = vec![
            active_firefox,
            recycled_other_app,
            restarted_discord.clone(),
        ];
        let picked = select_relink_node(&discord_src, &nodes, &claimed)
            .expect("should fall back to restarted Discord node");
        assert_eq!(picked.id, 30);
        assert_eq!(picked.serial, 300);

        // Case 3: Exact (id, serial) fast path returns the matching active node cleanly.
        let active_discord_src = ChannelSource {
            node_id: 30,
            serial: 300,
            ..discord_src
        };
        let exact = select_relink_node(&active_discord_src, &nodes, &claimed)
            .expect("exact (id, serial) should match");
        assert_eq!(exact.id, 30);
        assert_eq!(exact.serial, 300);
    }

    #[test]
    fn unk_and_na_port_labels_fall_back_to_numeric_suffix_ordering() {
        let sink = PipeWireNode {
            id: 42,
            serial: 100,
            node_name: "alsa_output.surround".to_string(),
            app_name: "Surround".to_string(),
            binary_name: "pipewire".to_string(),
            media_name: "Surround".to_string(),
            media_class: "Audio/Sink".to_string(),
            pid: None,
            state: NodeState::Running,
            native_rate: Some(48_000),
            native_channels: Some(6),
            native_format: Some("S24LE".to_string()),
            channel_positions: vec![],
            channel_volumes: vec![1.0; 6],
            mute: false,
        };
        // Scrambled port IDs and order with audio.channel = "UNK" / "NA"
        let ports = vec![
            PipeWirePort {
                id: 901,
                node_id: 42,
                direction: "out".to_string(),
                is_monitor: true,
                channel: "UNK".to_string(),
                port_name: "monitor_5".to_string(),
            },
            PipeWirePort {
                id: 102,
                node_id: 42,
                direction: "out".to_string(),
                is_monitor: true,
                channel: "UNK".to_string(),
                port_name: "monitor_6".to_string(),
            },
            PipeWirePort {
                id: 703,
                node_id: 42,
                direction: "out".to_string(),
                is_monitor: true,
                channel: "na".to_string(),
                port_name: "monitor_4".to_string(),
            },
            PipeWirePort {
                id: 504,
                node_id: 42,
                direction: "out".to_string(),
                is_monitor: true,
                channel: "UNK".to_string(),
                port_name: "monitor_1".to_string(),
            },
            PipeWirePort {
                id: 305,
                node_id: 42,
                direction: "out".to_string(),
                is_monitor: true,
                channel: "UNKNOWN".to_string(),
                port_name: "monitor_2".to_string(),
            },
            PipeWirePort {
                id: 206,
                node_id: 42,
                direction: "out".to_string(),
                is_monitor: true,
                channel: "UNK".to_string(),
                port_name: "monitor_3".to_string(),
            },
        ];

        let sorted = resolve_source_ports(&sink, &ports);
        let labels: Vec<String> = sorted.iter().map(effective_port_channel_label).collect();
        assert_eq!(labels, vec!["1", "2", "3", "4", "5", "6"]);

        // Also verify CH<num> numeric ordering (CH2 before CH10)
        assert!(
            channel_sort_key("CH2", "capture_CH2", 200)
                < channel_sort_key("CH10", "capture_CH10", 100)
        );
    }

    #[test]
    fn single_stream_pw_record_args_pass_channel_map_and_conditional_dont_remix() {
        let node_3_1 = PipeWireNode {
            id: 55,
            serial: 550,
            node_name: "SurroundPlayer".to_string(),
            app_name: "SurroundPlayer".to_string(),
            binary_name: "player".to_string(),
            media_name: "3.1 Audio".to_string(),
            media_class: "Stream/Output/Audio".to_string(),
            pid: None,
            state: NodeState::Running,
            native_rate: Some(48_000),
            native_channels: Some(4),
            native_format: Some("S24LE".to_string()),
            channel_positions: vec!["FL".into(), "FR".into(), "FC".into(), "LFE".into()],
            channel_volumes: vec![1.0; 4],
            mute: false,
        };
        let spec_3_1 = PcmSpec {
            sample_rate: 48_000,
            channels: 4,
            format: SampleFormat::S24,
            channel_positions: vec!["FL".into(), "FR".into(), "FC".into(), "LFE".into()],
        };
        let args = build_pw_record_args(&node_3_1, &spec_3_1);
        assert!(
            args.windows(2)
                .any(|w| w == ["--channel-map", "FL,FR,FC,LFE"])
        );
        let p_idx = args.iter().position(|a| a == "-P").unwrap();
        let props: serde_json::Value = serde_json::from_str(&args[p_idx + 1]).unwrap();
        assert_eq!(props["stream.dont-remix"], true);

        // Unknown channel labels suppress --channel-map
        let spec_unk = PcmSpec {
            channel_positions: vec!["FL".into(), "FR".into(), "UNK".into(), "LFE".into()],
            ..spec_3_1
        };
        let unk_args = build_pw_record_args(&node_3_1, &spec_unk);
        assert!(!unk_args.contains(&"--channel-map".to_string()));

        // Explicit downmix (stereo node -> mono capture) omits stream.dont-remix so PipeWire mixes L+R
        let stereo_node = PipeWireNode {
            native_channels: Some(2),
            channel_positions: vec!["FL".into(), "FR".into()],
            ..node_3_1
        };
        let mono_spec = PcmSpec::new(48_000, 1, SampleFormat::S16);
        let downmix_args = build_pw_record_args(&stereo_node, &mono_spec);
        let p_idx = downmix_args.iter().position(|a| a == "-P").unwrap();
        let downmix_props: serde_json::Value =
            serde_json::from_str(&downmix_args[p_idx + 1]).unwrap();
        assert!(downmix_props.get("stream.dont-remix").is_none());
    }

    #[test]
    fn loopback_args_and_props_include_surround_and_explicit_channel_maps() {
        let cfg = VirtualSinkConfig::default();

        // Standard 6ch (5.1) matches PipeWire's default SL/SR layout and quotes --name for SPA-JSON
        let args_6ch = build_loopback_args(&cfg, None, 6, &[]);
        assert!(
            args_6ch
                .windows(2)
                .any(|w| w == ["--name", "\"PipeWire Recorder Playback\""])
        );
        assert!(
            args_6ch
                .windows(2)
                .any(|w| w == ["--channel-map", "[ FL, FR, FC, LFE, SL, SR ]"])
        );
        let (cap6_raw, play6_raw) = build_loopback_props(&cfg, None, 6, &[]);
        let cap6: serde_json::Value = serde_json::from_str(&cap6_raw).unwrap();
        let play6: serde_json::Value = serde_json::from_str(&play6_raw).unwrap();
        let expected_6 = serde_json::json!(["FL", "FR", "FC", "LFE", "SL", "SR"]);
        assert_eq!(cap6["audio.position"], expected_6);
        assert_eq!(play6["audio.position"], expected_6);

        // Two-word playback_name stays quoted so pw-loopback does not swallow capture/playback props
        let two_word_cfg = VirtualSinkConfig {
            playback_name: "Recorder Playback".to_string(),
            ..cfg.clone()
        };
        let args_two_word = build_loopback_args(&two_word_cfg, None, 2, &[]);
        assert!(
            args_two_word
                .windows(2)
                .any(|w| w == ["--name", "\"Recorder Playback\""])
        );

        // Standard 8ch (7.1)
        let args_8ch = build_loopback_args(&cfg, None, 8, &[]);
        assert!(
            args_8ch
                .windows(2)
                .any(|w| w == ["--channel-map", "[ FL, FR, FC, LFE, RL, RR, SL, SR ]"])
        );

        // Explicit 4ch 3.1 positions override default quad layout
        let explicit_3_1 = vec!["FL".into(), "FR".into(), "FC".into(), "LFE".into()];
        let args_3_1 = build_loopback_args(&cfg, None, 4, &explicit_3_1);
        assert!(
            args_3_1
                .windows(2)
                .any(|w| w == ["--channel-map", "[ FL, FR, FC, LFE ]"])
        );
        let (cap4_raw, play4_raw) = build_loopback_props(&cfg, None, 4, &explicit_3_1);
        let cap4: serde_json::Value = serde_json::from_str(&cap4_raw).unwrap();
        let play4: serde_json::Value = serde_json::from_str(&play4_raw).unwrap();
        assert_eq!(cap4["audio.position"], serde_json::json!(explicit_3_1));
        assert_eq!(play4["audio.position"], serde_json::json!(explicit_3_1));
    }

    #[test]
    fn extract_audio_format_infers_channels_from_positions_when_missing() {
        let fixture = r#"[
          {
            "id": 310,
            "type": "PipeWire:Interface:Node",
            "info": {
              "state": "running",
              "props": {
                "media.class": "Stream/Output/Audio",
                "object.serial": 710,
                "application.name": "PosOnly",
                "node.name": "PosOnly",
                "audio.rate": 48000,
                "audio.position": "[ FL, FR, FC, LFE ]"
              }
            }
          }
        ]"#;
        let snap = parse_pw_dump_snapshot(fixture).unwrap();
        let node = snap.nodes.iter().find(|n| n.id == 310).unwrap();
        assert_eq!(node.native_channels, Some(4));
        assert_eq!(node.channel_positions, vec!["FL", "FR", "FC", "LFE"]);
    }

    #[test]
    fn parses_application_process_id_numeric_string_and_client_fallback() {
        let fixture = r#"[
          {
            "id": 40,
            "type": "PipeWire:Interface:Client",
            "info": {
              "props": {
                "application.process.id": "7777"
              }
            }
          },
          {
            "id": 401,
            "type": "PipeWire:Interface:Node",
            "info": {
              "state": "running",
              "props": {
                "media.class": "Stream/Output/Audio",
                "object.serial": 1001,
                "application.name": "Firefox",
                "application.process.binary": "firefox",
                "application.process.id": 12345
              }
            }
          },
          {
            "id": 402,
            "type": "PipeWire:Interface:Node",
            "info": {
              "state": "running",
              "props": {
                "media.class": "Stream/Output/Audio",
                "object.serial": 1002,
                "application.name": "Chromium",
                "application.process.binary": "chrome",
                "application.process.id": "54321"
              }
            }
          },
          {
            "id": 403,
            "type": "PipeWire:Interface:Node",
            "info": {
              "state": "idle",
              "props": {
                "media.class": "Stream/Output/Audio",
                "object.serial": 1003,
                "application.name": "ViaClient",
                "client.id": 40
              }
            }
          },
          {
            "id": 41,
            "type": "PipeWire:Interface:Client",
            "info": {
              "props": {
                "application.process.id": 0,
                "pipewire.sec.pid": 8888
              }
            }
          },
          {
            "id": 404,
            "type": "PipeWire:Interface:Node",
            "info": {
              "state": "idle",
              "props": {
                "media.class": "Stream/Output/Audio",
                "object.serial": 1004,
                "application.name": "NoPid",
                "application.process.id": 0
              }
            }
          },
          {
            "id": 405,
            "type": "PipeWire:Interface:Node",
            "info": {
              "state": "running",
              "props": {
                "media.class": "Stream/Output/Audio",
                "object.serial": 1005,
                "application.name": "ZeroPidFallbackToClient",
                "application.process.id": 0,
                "client.id": 41
              }
            }
          }
        ]"#;

        let nodes = parse_pw_dump_output(fixture).unwrap();
        assert_eq!(nodes.iter().find(|n| n.id == 401).unwrap().pid, Some(12345));
        assert_eq!(nodes.iter().find(|n| n.id == 402).unwrap().pid, Some(54321));
        assert_eq!(nodes.iter().find(|n| n.id == 403).unwrap().pid, Some(7777));
        assert_eq!(nodes.iter().find(|n| n.id == 404).unwrap().pid, None);
        assert_eq!(nodes.iter().find(|n| n.id == 405).unwrap().pid, Some(8888));
    }

    #[test]
    fn parse_proc_stat_ppid_handles_spaces_and_nested_parens() {
        assert_eq!(
            parse_proc_stat_ppid("42 (Web Content (1)) S 10 42 42 0 -1 4194304"),
            Some(10)
        );
        assert_eq!(parse_proc_stat_ppid("100 (firefox) R 1 100 100"), Some(1));
        assert_eq!(parse_proc_stat_ppid("malformed without parens"), None);
        assert_eq!(parse_proc_stat_ppid("42 (only_state) S"), None);
    }

    #[test]
    fn find_matching_node_for_player_prioritizes_pid_then_tree_then_name_then_substring() {
        let mk_node = |id: u32,
                       app: &str,
                       bin: &str,
                       node_name: &str,
                       media: &str,
                       pid: Option<u32>,
                       state: NodeState| PipeWireNode {
            id,
            serial: id * 10,
            node_name: node_name.to_string(),
            app_name: app.to_string(),
            binary_name: bin.to_string(),
            media_name: media.to_string(),
            media_class: "Stream/Output/Audio".to_string(),
            pid,
            state,
            native_rate: Some(48_000),
            native_channels: Some(2),
            native_format: Some("F32P".to_string()),
            channel_positions: vec!["FL".into(), "FR".into()],
            channel_volumes: vec![1.0, 1.0],
            mute: false,
        };

        // Process tree:
        // 1 (init) -> 100 (systemd --user)
        //   -> 1000 (firefox main / MPRIS) -> 1010 (audio utility child) -> 1011 (grandchild)
        //   -> 2000 (second firefox main / MPRIS) -> 2010 (audio child)
        //   -> 3000 (vlc main / PipeWire) -> 3010 (vlc mpris helper child)
        let parents: HashMap<u32, u32> = HashMap::from([
            (100, 1),
            (1000, 100),
            (1010, 1000),
            (1011, 1010),
            (2000, 100),
            (2010, 2000),
            (3000, 100),
            (3010, 3000),
        ]);
        let lookup_parent = |pid: u32| parents.get(&pid).copied();

        // 1. Multi-process browser PID priority:
        //    Running exact PID > Running descendant PID > Idle exact PID > Idle descendant PID > unrelated Running name match
        let nodes = vec![
            mk_node(
                1,
                "Firefox",
                "firefox",
                "Firefox",
                "Tab A (other instance)",
                Some(2000),
                NodeState::Running,
            ),
            mk_node(
                2,
                "Firefox",
                "firefox",
                "Firefox",
                "Tab B (main pid idle)",
                Some(1000),
                NodeState::Idle,
            ),
            mk_node(
                3,
                "Firefox",
                "firefox",
                "Firefox",
                "Tab C (audio child running)",
                Some(1010),
                NodeState::Running,
            ),
        ];
        // Running descendant PID (1010 -> node 3) beats Idle exact PID (1000 -> node 2) and unrelated Running (node 1).
        let running_descendant = find_matching_node_for_player_with_parent(
            &nodes,
            "firefox.instance_1_23",
            Some(1000),
            lookup_parent,
        )
        .unwrap();
        assert_eq!(running_descendant.id, 3);

        // When exact PID also has a Running node, exact PID Running (node 4) beats descendant PID Running (node 3).
        let mut nodes_with_exact_running = nodes.clone();
        nodes_with_exact_running.push(mk_node(
            4,
            "Firefox",
            "firefox",
            "Firefox",
            "Tab B active",
            Some(1000),
            NodeState::Running,
        ));
        let exact_running = find_matching_node_for_player_with_parent(
            &nodes_with_exact_running,
            "firefox.instance_1_23",
            Some(1000),
            lookup_parent,
        )
        .unwrap();
        assert_eq!(exact_running.id, 4);

        // When neither exact nor descendant is Running, Idle exact PID (node 2) beats Idle descendant PID and unrelated Running (node 1).
        let nodes_both_idle = vec![
            nodes[0].clone(),
            nodes[1].clone(),
            mk_node(
                5,
                "Firefox",
                "firefox",
                "Firefox",
                "Tab C idle",
                Some(1010),
                NodeState::Idle,
            ),
        ];
        let idle_exact = find_matching_node_for_player_with_parent(
            &nodes_both_idle,
            "firefox.instance_1_23",
            Some(1000),
            lookup_parent,
        )
        .unwrap();
        assert_eq!(idle_exact.id, 2);

        // 2. Descendant PID match: MPRIS PID 1000 matches child audio process 1011 (not sibling 2010).
        let child_nodes = vec![
            mk_node(
                10,
                "Firefox",
                "firefox",
                "Firefox",
                "Other instance",
                Some(2010),
                NodeState::Running,
            ),
            mk_node(
                11,
                "AudioUtility",
                "firefox-audio",
                "audio",
                "AudioStream",
                Some(1011),
                NodeState::Running,
            ),
        ];
        let descendant_match = find_matching_node_for_player_with_parent(
            &child_nodes,
            "firefox.instance_1_23",
            Some(1000),
            lookup_parent,
        )
        .unwrap();
        assert_eq!(descendant_match.id, 11);

        // 3. Ancestor PID match: MPRIS child helper PID 3010 matches parent PipeWire stream PID 3000.
        let ancestor_nodes = vec![
            mk_node(
                20,
                "Other",
                "other",
                "other",
                "Audio",
                Some(2000),
                NodeState::Running,
            ),
            mk_node(
                21,
                "VLC",
                "vlc",
                "VLC",
                "Playback",
                Some(3000),
                NodeState::Running,
            ),
        ];
        let ancestor_match = find_matching_node_for_player_with_parent(
            &ancestor_nodes,
            "vlc",
            Some(3010),
            lookup_parent,
        )
        .unwrap();
        assert_eq!(ancestor_match.id, 21);

        // Sibling under systemd --user (100) must NOT falsely match by PID!
        let sibling_only = vec![mk_node(
            30,
            "Unrelated",
            "unrelated",
            "unrelated",
            "Audio",
            Some(2000),
            NodeState::Running,
        )];
        assert!(
            find_matching_node_for_player_with_parent(
                &sibling_only,
                "firefox.instance_1_23",
                Some(1000),
                lookup_parent,
            )
            .is_none()
        );

        // 4. Exact name match (stripping .instance...) beats substring match, and reverse-DNS works.
        let name_nodes = vec![
            mk_node(
                40,
                "My Firefox Wrapper",
                "wrapper",
                "firefox-helper",
                "Music",
                Some(9999),
                NodeState::Running,
            ),
            mk_node(
                41,
                "Firefox",
                "firefox-bin",
                "Firefox",
                "Music",
                Some(8888),
                NodeState::Idle,
            ),
            mk_node(
                42,
                "Amberol",
                "amberol",
                "Amberol",
                "Music",
                Some(7777),
                NodeState::Running,
            ),
        ];
        let exact_name = find_matching_node_for_player_with_parent(
            &name_nodes,
            "firefox.instance_1_23",
            None,
            lookup_parent,
        )
        .unwrap();
        assert_eq!(exact_name.id, 41);

        let rdns_name = find_matching_node_for_player_with_parent(
            &name_nodes,
            "io.bassi.Amberol.instance_1",
            None,
            lookup_parent,
        )
        .unwrap();
        assert_eq!(rdns_name.id, 42);

        // 5. Substring match fallback when no exact name or PID match exists.
        let sub_nodes = vec![
            mk_node(
                50,
                "Chromium Music Tab",
                "chrome",
                "chromium-browser",
                "Stream",
                Some(9999),
                NodeState::Idle,
            ),
            mk_node(
                51,
                "Chromium Video Tab",
                "chrome",
                "chromium-browser",
                "Stream",
                Some(9998),
                NodeState::Running,
            ),
        ];
        let sub = find_matching_node_for_player_with_parent(
            &sub_nodes,
            "chromium.instance1234",
            None,
            lookup_parent,
        )
        .unwrap();
        assert_eq!(sub.id, 51);

        // Non-app-stream nodes (Audio/Sink) must never match.
        let mut sink_node = mk_node(
            60,
            "Firefox",
            "firefox",
            "firefox",
            "Sink",
            Some(1000),
            NodeState::Running,
        );
        sink_node.media_class = "Audio/Sink".to_string();
        assert!(
            find_matching_node_for_player_with_parent(
                &[sink_node],
                "firefox",
                Some(1000),
                lookup_parent,
            )
            .is_none()
        );
    }

    const FULL_GRAPH_FIXTURE: &str = r#"[
      {
        "id": 0,
        "type": "PipeWire:Interface:Core",
        "info": {
          "props": {
            "default.clock.rate": 48000,
            "default.clock.allowed-rates": "[ 44100, 48000 ]"
          }
        }
      },
      {
        "id": 10,
        "type": "PipeWire:Interface:Client",
        "info": {
          "props": {
            "application.process.id": 4242
          }
        }
      },
      {
        "id": 41,
        "type": "PipeWire:Interface:Metadata",
        "props": {
          "metadata.name": "settings"
        },
        "metadata": [
          { "subject": 0, "key": "clock.rate", "type": "", "value": 48000 },
          { "subject": 0, "key": "clock.allowed-rates", "type": "", "value": "[ 44100, 48000, 96000 ]" },
          { "subject": 0, "key": "clock.force-rate", "type": "", "value": 0 }
        ]
      },
      {
        "id": 55,
        "type": "PipeWire:Interface:Device",
        "info": {
          "props": {
            "device.name": "alsa_card.ignored"
          }
        }
      },
      {
        "id": 77,
        "type": "PipeWire:Interface:Node",
        "info": {
          "state": "idle",
          "props": {
            "media.class": "Stream/Output/Audio",
            "object.serial": 188,
            "application.name": "Amberol",
            "application.process.binary": "amberol",
            "node.name": "Amberol",
            "media.name": "Live [Encore] \"Ü\" \\"
          },
          "params": {
            "Format": [
              {
                "mediaType": "audio",
                "mediaSubtype": "raw",
                "format": "S16LE",
                "rate": 44100,
                "channels": 2,
                "position": ["FL", "FR"]
              }
            ],
            "Props": [
              { "mute": false, "channelVolumes": [1.0, 1.0] }
            ]
          }
        }
      },
      {
        "id": 120,
        "type": "PipeWire:Interface:Node",
        "info": {
          "props": {
            "media.class": "Audio/Sink",
            "object.serial": 300,
            "node.name": "pipewire_recorder_capture",
            "node.description": "PipeWire Recorder Capture (100%)",
            "pipewire_recorder.role": "capture-sink",
            "client.id": 10
          },
          "params": {
            "Props": [
              { "mute": false, "channelVolumes": [1.0, 1.0] }
            ]
          }
        }
      },
      {
        "id": 121,
        "type": "PipeWire:Interface:Node",
        "info": {
          "state": "running",
          "props": {
            "media.class": "Stream/Output/Audio",
            "object.serial": 301,
            "application.name": "PipeWire Recorder Playback",
            "node.name": "pipewire_recorder_capture.playback",
            "pipewire_recorder.role": "loopback-playback"
          },
          "params": {
            "Props": [
              { "mute": false, "channelVolumes": [0.5, 0.5] }
            ]
          }
        }
      },
      {
        "id": 501,
        "type": "PipeWire:Interface:Port",
        "info": {
          "direction": "output",
          "props": {
            "node.id": 77,
            "port.direction": "out",
            "audio.channel": "FL",
            "port.name": "output_FL"
          }
        }
      },
      {
        "id": 502,
        "type": "PipeWire:Interface:Port",
        "info": {
          "direction": "output",
          "props": {
            "node.id": 77,
            "port.direction": "out",
            "audio.channel": "FR",
            "port.name": "output_FR"
          }
        }
      },
      {
        "id": 900,
        "type": "PipeWire:Interface:Link",
        "info": {
          "output-node-id": 77,
          "output-port-id": 501,
          "input-node-id": 120,
          "input-port-id": 601
        }
      }
    ]"#;

    #[test]
    fn graph_snapshot_from_json_parses_all_entities_in_single_pass() {
        let snap = PwGraphSnapshot::from_json(FULL_GRAPH_FIXTURE).unwrap();

        assert_eq!(snap.nodes.len(), 1);
        let amberol = &snap.nodes[0];
        assert_eq!(amberol.id, 77);
        assert_eq!(amberol.serial, 188);
        assert_eq!(amberol.state, NodeState::Idle);
        assert_eq!(amberol.media_name, "Live [Encore] \"Ü\" \\");
        assert_eq!(amberol.native_rate, Some(44_100));
        assert_eq!(amberol.native_format.as_deref(), Some("S16LE"));

        assert_eq!(snap.sinks.len(), 1);
        let sink = snap
            .find_sink_by_name_for_owner("pipewire_recorder_capture", Some(4242))
            .expect("virtual sink owned by client pid 4242");
        assert_eq!(sink.id, 120);
        assert_eq!(sink.serial, 300);
        assert_eq!(sink.recorder_role.as_deref(), Some(CAPTURE_SINK_ROLE));
        assert!(
            snap.find_sink_by_name_for_owner("pipewire_recorder_capture", Some(9999))
                .is_none()
        );
        assert_eq!(
            snap.find_sink_by_name("pipewire_recorder_capture")
                .unwrap()
                .id,
            120
        );

        assert_eq!(snap.loopbacks.len(), 1);
        let lb = snap
            .find_loopback_by_name("pipewire_recorder_capture.playback")
            .expect("loopback playback node");
        assert_eq!(lb.id, 121);
        assert_eq!(lb.display_volume(), "50%");

        assert_eq!(snap.ports.len(), 2);
        assert_eq!(snap.ports[0].id, 501);
        assert_eq!(snap.ports[1].id, 502);

        assert_eq!(snap.links.len(), 1);
        assert_eq!(snap.links[0].id, 900);

        assert_eq!(snap.clock.rate, Some(48_000));
        assert_eq!(snap.clock.allowed_rates, vec![44_100, 48_000, 96_000]);
        assert_eq!(snap.clock.force_rate, None);
    }

    #[test]
    fn json_array_framer_handles_multiline_escapes_brackets_empty_frames_and_arbitrary_splits() {
        let stream = format!(
            "\n  {}\n\n[]\n[ \n ]\n[{{\"id\": 77, \"info\": null}}]\n[{{\"id\": 88, \"type\": \"PipeWire:Interface:Node\", \"info\": {{\"props\": {{\"media.name\": \"a [b] \\\"c\\\\\\\" [d] — 🎵\"}}}}}}]\n",
            FULL_GRAPH_FIXTURE
        );
        let bytes = stream.as_bytes();

        // Test 1-byte chunks, 7-byte chunks, and whole-buffer chunks.
        for chunk_size in [1usize, 7, 37, bytes.len()] {
            let mut framer = JsonArrayFramer::new();
            let mut frames = Vec::new();
            for chunk in bytes.chunks(chunk_size) {
                frames.extend(framer.push_bytes(chunk).expect("valid stream"));
            }
            assert_eq!(frames.len(), 5, "chunk_size={chunk_size}");
            assert!(
                serde_json::from_slice::<Vec<RawPwObject>>(&frames[0])
                    .unwrap()
                    .len()
                    >= 9
            );
            assert!(
                serde_json::from_slice::<Vec<RawPwObject>>(&frames[1])
                    .unwrap()
                    .is_empty()
            );
            assert!(
                serde_json::from_slice::<Vec<RawPwObject>>(&frames[2])
                    .unwrap()
                    .is_empty()
            );
            let del: Vec<RawPwObject> = serde_json::from_slice(&frames[3]).unwrap();
            assert_eq!(del.len(), 1);
            assert_eq!(del[0].id, 77);
            assert!(matches!(del[0].info, RawPwInfoField::Null));

            let tricky: Vec<RawPwObject> = serde_json::from_slice(&frames[4]).unwrap();
            assert_eq!(tricky.len(), 1);
            let name = json_str(
                tricky[0].info.as_ref().unwrap().props.as_ref().unwrap(),
                "media.name",
            );
            assert_eq!(name, "a [b] \"c\\\" [d] — 🎵");
        }

        // Unexpected non-whitespace outside top-level array returns an error and resets buffer.
        let mut bad_framer = JsonArrayFramer::new();
        assert!(bad_framer.push_bytes(b"{\"not\":\"an array\"}").is_err());
        assert_eq!(bad_framer.buf.capacity(), 0);
        assert_eq!(bad_framer.depth, 0);
    }

    #[test]
    fn graph_cache_tracks_incremental_updates_deletions_and_clock_metadata() {
        let mut cache = PwGraphCache::new();

        // Frame 1: initial full dump
        let initial = cache
            .apply_frame_bytes(FULL_GRAPH_FIXTURE.as_bytes())
            .unwrap()
            .update
            .expect("initial snapshot emitted");
        assert!(initial.changes.initial);
        assert!(initial.changes.nodes);
        assert!(initial.changes.sinks);
        assert!(initial.changes.loopbacks);
        assert!(initial.changes.ports);
        assert!(initial.changes.links);
        assert!(initial.changes.clock);
        assert_eq!(
            initial.snapshot,
            PwGraphSnapshot::from_json(FULL_GRAPH_FIXTURE).unwrap()
        );

        // Frame 2: empty [] frame produces no update
        let empty = cache.apply_frame_bytes(b"[]").unwrap();
        assert!(empty.update.is_none());
        assert!(!empty.needs_metadata_refresh);

        // Frame 3: irrelevant Device object update produces no update
        let irrelevant = br#"[
          {
            "id": 55,
            "type": "PipeWire:Interface:Device",
            "info": { "props": { "device.name": "alsa_card.changed" } }
          }
        ]"#;
        assert!(
            cache
                .apply_frame_bytes(irrelevant)
                .unwrap()
                .update
                .is_none()
        );

        // Frame 4: incremental update to node 77 (state -> running, volume -> 0.5, rate -> 96000)
        let node_update = br#"[
          {
            "id": 77,
            "type": "PipeWire:Interface:Node",
            "info": {
              "state": "running",
              "props": {
                "media.class": "Stream/Output/Audio",
                "object.serial": 188,
                "application.name": "Amberol",
                "application.process.binary": "amberol",
                "node.name": "Amberol",
                "media.name": "Track [2] \"Remix\""
              },
              "params": {
                "Format": [
                  {
                    "mediaType": "audio",
                    "mediaSubtype": "raw",
                    "format": "S24LE",
                    "rate": 96000,
                    "channels": 2,
                    "position": ["FL", "FR"]
                  }
                ],
                "Props": [
                  { "mute": false, "channelVolumes": [0.5, 0.5] }
                ]
              }
            }
          }
        ]"#;
        let u4 = cache
            .apply_frame_bytes(node_update)
            .unwrap()
            .update
            .expect("node change emitted");
        assert!(!u4.changes.initial);
        assert!(u4.changes.nodes);
        assert!(!u4.changes.sinks);
        assert!(!u4.changes.loopbacks);
        assert!(!u4.changes.ports);
        assert!(!u4.changes.links);
        assert!(!u4.changes.clock);
        assert_eq!(u4.snapshot.nodes[0].state, NodeState::Running);
        assert_eq!(u4.snapshot.nodes[0].native_rate, Some(96_000));
        assert_eq!(u4.snapshot.nodes[0].native_format.as_deref(), Some("S24LE"));
        assert!(!u4.snapshot.nodes[0].is_unity_volume());
        // Unchanged entities remain intact in cache
        assert_eq!(u4.snapshot.sinks.len(), 1);
        assert_eq!(u4.snapshot.loopbacks.len(), 1);
        assert_eq!(u4.snapshot.ports.len(), 2);
        assert_eq!(u4.snapshot.links.len(), 1);

        // Frame 5: single-key incremental settings metadata update (ONLY clock.force-rate, no props)
        // must preserve clock.rate and clock.allowed-rates from the initial dump!
        let clock_delta = br#"[
          {
            "id": 41,
            "type": "PipeWire:Interface:Metadata",
            "metadata": [
              { "subject": 0, "key": "clock.force-rate", "type": "", "value": 96000 }
            ]
          }
        ]"#;
        let u5 = cache
            .apply_frame_bytes(clock_delta)
            .unwrap()
            .update
            .expect("clock change emitted");
        assert!(u5.changes.clock);
        assert!(!u5.changes.nodes);
        assert!(!u5.changes.sinks);
        assert_eq!(u5.snapshot.clock.rate, Some(48_000));
        assert_eq!(
            u5.snapshot.clock.allowed_rates,
            vec![44_100, 48_000, 96_000]
        );
        assert_eq!(u5.snapshot.clock.force_rate, Some(96_000));

        // Frame 5b: unrelated single-key settings metadata update (clock.quantum) preserves clock & emits None
        let quantum_delta = br#"[
          {
            "id": 41,
            "type": "PipeWire:Interface:Metadata",
            "metadata": [
              { "subject": 0, "key": "clock.quantum", "type": "", "value": 1024 }
            ]
          }
        ]"#;
        let o5b = cache.apply_frame_bytes(quantum_delta).unwrap();
        assert!(o5b.update.is_none());
        assert!(!o5b.needs_metadata_refresh);

        // Frame 5c: explicit value: null tombstone deletes ONLY clock.force-rate, preserving rate & allowed-rates
        let key_tombstone = br#"[
          {
            "id": 41,
            "type": "PipeWire:Interface:Metadata",
            "metadata": [
              { "subject": 0, "key": "clock.force-rate", "value": null }
            ]
          }
        ]"#;
        let u5c = cache
            .apply_frame_bytes(key_tombstone)
            .unwrap()
            .update
            .expect("clock force-rate removal emitted");
        assert!(u5c.changes.clock);
        assert_eq!(u5c.snapshot.clock.rate, Some(48_000));
        assert_eq!(
            u5c.snapshot.clock.allowed_rates,
            vec![44_100, 48_000, 96_000]
        );
        assert_eq!(u5c.snapshot.clock.force_rate, None);

        // Frame 5d: re-set force-rate, then empty `"metadata": []` (pw-metadata -d quirk) triggers refresh without wiping clock
        let _ = cache.apply_frame_bytes(clock_delta).unwrap();
        let empty_meta_delta = br#"[
          {
            "id": 41,
            "type": "PipeWire:Interface:Metadata",
            "props": { "metadata.name": "settings" },
            "metadata": []
          }
        ]"#;
        let o5d = cache.apply_frame_bytes(empty_meta_delta).unwrap();
        assert!(o5d.needs_metadata_refresh);
        assert!(o5d.update.is_none());

        // Authoritative refresh replaces metadata cleanly (clock.force-rate removed, others preserved)
        let refreshed = cache
            .replace_metadata_from_json(
                r#"[
                  {
                    "id": 41,
                    "type": "PipeWire:Interface:Metadata",
                    "props": { "metadata.name": "settings" },
                    "metadata": [
                      { "subject": 0, "key": "clock.rate", "type": "", "value": 48000 },
                      { "subject": 0, "key": "clock.allowed-rates", "type": "", "value": "[ 44100, 48000, 96000 ]" }
                    ]
                  }
                ]"#,
            )
            .unwrap()
            .expect("refreshed clock update emitted");
        assert!(refreshed.changes.clock);
        assert_eq!(refreshed.snapshot.clock.rate, Some(48_000));
        assert_eq!(
            refreshed.snapshot.clock.allowed_rates,
            vec![44_100, 48_000, 96_000]
        );
        assert_eq!(refreshed.snapshot.clock.force_rate, None);

        // Frame 5e: key: null clears all entries for subject 0 -> falls back to Core defaults
        let clear_subject = br#"[
          {
            "id": 41,
            "type": "PipeWire:Interface:Metadata",
            "metadata": [
              { "subject": 0, "key": null, "value": null }
            ]
          }
        ]"#;
        let u5e = cache
            .apply_frame_bytes(clear_subject)
            .unwrap()
            .update
            .expect("clearing subject 0 falls back to Core defaults");
        assert!(u5e.changes.clock);
        assert_eq!(u5e.snapshot.clock.rate, Some(48_000));
        assert_eq!(u5e.snapshot.clock.allowed_rates, vec![44_100, 48_000]);

        // Frame 6: "info": null deletions for node 77, port 502, link 900, sink 120, loopback 121
        let deletions = br#"[
          { "id": 77, "info": null },
          { "id": 502, "info": null },
          { "id": 900, "info": null },
          { "id": 120, "info": null },
          { "id": 121, "info": null }
        ]"#;
        let u6 = cache
            .apply_frame_bytes(deletions)
            .unwrap()
            .update
            .expect("deletions emitted");
        assert!(u6.changes.nodes);
        assert!(u6.changes.sinks);
        assert!(u6.changes.loopbacks);
        assert!(u6.changes.ports);
        assert!(u6.changes.links);
        assert!(!u6.changes.clock);
        assert!(u6.snapshot.nodes.is_empty());
        assert!(u6.snapshot.sinks.is_empty());
        assert!(u6.snapshot.sink_owner_pids.is_empty());
        assert!(u6.snapshot.loopbacks.is_empty());
        assert_eq!(u6.snapshot.ports.len(), 1);
        assert_eq!(u6.snapshot.ports[0].id, 501);
        assert!(u6.snapshot.links.is_empty());

        // Frame 7: missing-info deletion of remaining port 501 and "info": null removal of metadata 41
        let final_deletions = br#"[
          { "id": 501 },
          { "id": 41, "info": null }
        ]"#;
        let u7 = cache
            .apply_frame_bytes(final_deletions)
            .unwrap()
            .update
            .expect("port removal emitted");
        assert!(u7.changes.ports);
        assert!(u7.snapshot.ports.is_empty());

        // Cache clear (as on monitor reconnect) resets state so next frame is initial again
        cache.clear();
        let after_reset = cache
            .apply_frame_bytes(b"[]")
            .unwrap()
            .update
            .expect("initial empty snapshot after reset");
        assert!(after_reset.changes.initial);
        assert!(after_reset.snapshot.nodes.is_empty());
    }

    #[test]
    fn graph_cache_handles_object_id_reuse_across_interface_types() {
        let mut cache = PwGraphCache::new();
        let initial = cache
            .apply_frame_bytes(FULL_GRAPH_FIXTURE.as_bytes())
            .unwrap()
            .update
            .expect("initial snapshot");
        assert_eq!(initial.snapshot.nodes.len(), 1);
        assert_eq!(initial.snapshot.nodes[0].id, 77);

        // Case 1: Node ID 77 is reused as a Port without a prior removal frame
        let reused_as_port = br#"[
          {
            "id": 77,
            "type": "PipeWire:Interface:Port",
            "info": {
              "direction": "output",
              "props": {
                "node.id": 120,
                "port.direction": "out",
                "port.monitor": true,
                "audio.channel": "FL",
                "port.name": "monitor_FL"
              }
            }
          }
        ]"#;
        let u1 = cache
            .apply_frame_bytes(reused_as_port)
            .unwrap()
            .update
            .expect("id reuse as port emitted");
        assert!(u1.changes.nodes);
        assert!(u1.changes.ports);
        assert!(u1.snapshot.nodes.is_empty());
        assert!(
            u1.snapshot
                .ports
                .iter()
                .any(|p| p.id == 77 && p.node_id == 120)
        );

        // Case 2: Port ID 77 is reused as an irrelevant Device -> removed cleanly from cache
        let reused_as_device = br#"[
          {
            "id": 77,
            "type": "PipeWire:Interface:Device",
            "info": { "props": { "device.name": "alsa_card.reused" } }
          }
        ]"#;
        let u2 = cache
            .apply_frame_bytes(reused_as_device)
            .unwrap()
            .update
            .expect("id reuse as irrelevant device removes old port");
        assert!(u2.changes.ports);
        assert!(u2.snapshot.ports.iter().all(|p| p.id != 77));
    }

    #[tokio::test]
    async fn graph_monitor_coalesces_queued_updates_and_preserves_disconnects() {
        let (tx, rx) = mpsc::channel(16);
        let mut monitor = PipeWireGraphMonitor::from_receiver(rx);

        let snap1 = PwGraphSnapshot::from_json(FULL_GRAPH_FIXTURE).unwrap();
        let mut snap2 = snap1.clone();
        snap2.clock.force_rate = Some(96_000);

        // Two queued updates coalesce into the latest snapshot with OR-merged change flags
        tx.send(PwGraphEvent::Updated(Box::new(PwGraphUpdate {
            snapshot: snap1.clone(),
            changes: PwGraphChanges {
                nodes: true,
                ..Default::default()
            },
        })))
        .await
        .unwrap();
        tx.send(PwGraphEvent::Updated(Box::new(PwGraphUpdate {
            snapshot: snap2.clone(),
            changes: PwGraphChanges {
                clock: true,
                ..Default::default()
            },
        })))
        .await
        .unwrap();

        match monitor.recv_latest().await.expect("coalesced update") {
            PwGraphEvent::Updated(u) => {
                assert_eq!(u.snapshot, snap2);
                assert!(u.changes.nodes);
                assert!(u.changes.clock);
                assert!(!u.changes.sinks);
            }
            PwGraphEvent::Disconnected => panic!("expected Updated"),
        }

        // Updated followed by Disconnected coalesces to Disconnected
        tx.send(PwGraphEvent::Updated(Box::new(PwGraphUpdate {
            snapshot: snap1.clone(),
            changes: PwGraphChanges {
                ports: true,
                ..Default::default()
            },
        })))
        .await
        .unwrap();
        tx.send(PwGraphEvent::Disconnected).await.unwrap();
        assert_eq!(monitor.try_recv_latest(), Some(PwGraphEvent::Disconnected));

        // Disconnected followed by Updated coalesces to Updated with initial=true
        tx.send(PwGraphEvent::Disconnected).await.unwrap();
        tx.send(PwGraphEvent::Updated(Box::new(PwGraphUpdate {
            snapshot: snap1.clone(),
            changes: PwGraphChanges {
                nodes: true,
                ..Default::default()
            },
        })))
        .await
        .unwrap();
        match monitor.try_recv_latest().expect("reconnected update") {
            PwGraphEvent::Updated(u) => {
                assert!(u.changes.initial);
                assert!(u.changes.nodes);
                assert_eq!(u.snapshot, snap1);
            }
            PwGraphEvent::Disconnected => panic!("expected Updated after reconnect"),
        }
    }

    #[tokio::test]
    async fn pump_monitor_stream_delivers_chunked_updates_refreshes_empty_metadata_and_cancels_on_drop()
     {
        use tokio::io::AsyncWriteExt;

        let (mut writer, reader) = tokio::io::duplex(256);
        let (tx, mut rx) = mpsc::channel(8);

        let pump_task = tokio::spawn(async move {
            let mut framer = JsonArrayFramer::new();
            let mut cache = PwGraphCache::new();
            let mut had_snapshot = false;
            let res = pump_monitor_stream_with_refresh(
                reader,
                &mut framer,
                &mut cache,
                &tx,
                &mut had_snapshot,
                || async {
                    Ok(r#"[
                      {
                        "id": 41,
                        "type": "PipeWire:Interface:Metadata",
                        "props": { "metadata.name": "settings" },
                        "metadata": [
                          { "subject": 0, "key": "clock.rate", "type": "", "value": 48000 },
                          { "subject": 0, "key": "clock.allowed-rates", "type": "", "value": "[ 44100, 48000, 96000 ]" }
                        ]
                      }
                    ]"#
                    .to_string())
                },
            )
            .await;
            (res, had_snapshot)
        });

        let payload = format!(
            "{}\n[]\n[{{\"id\": 41, \"type\": \"PipeWire:Interface:Metadata\", \"metadata\": [{{\"subject\": 0, \"key\": \"clock.force-rate\", \"value\": 96000}}]}}]\n[{{\"id\": 41, \"type\": \"PipeWire:Interface:Metadata\", \"props\": {{\"metadata.name\": \"settings\"}}, \"metadata\": []}}]\n[{{\"id\": 77, \"info\": null}}]\n",
            FULL_GRAPH_FIXTURE
        );
        // Write in small chunks to exercise streaming framing across async read boundaries
        for chunk in payload.as_bytes().chunks(19) {
            writer.write_all(chunk).await.unwrap();
        }
        writer.flush().await.unwrap();

        let PwGraphEvent::Updated(first) = rx.recv().await.expect("initial update") else {
            panic!("expected initial Updated");
        };
        assert!(first.changes.initial);
        assert_eq!(first.snapshot.nodes.len(), 1);
        assert_eq!(first.snapshot.nodes[0].id, 77);

        let PwGraphEvent::Updated(second) = rx.recv().await.expect("clock force-rate delta") else {
            panic!("expected clock delta Updated");
        };
        assert!(second.changes.clock);
        assert_eq!(second.snapshot.clock.force_rate, Some(96_000));
        assert_eq!(second.snapshot.clock.rate, Some(48_000));

        let PwGraphEvent::Updated(third) = rx.recv().await.expect("metadata refresh update") else {
            panic!("expected refreshed Updated");
        };
        assert!(third.changes.clock);
        assert_eq!(third.snapshot.clock.force_rate, None);
        assert_eq!(third.snapshot.clock.rate, Some(48_000));

        let PwGraphEvent::Updated(fourth) = rx.recv().await.expect("deletion update") else {
            panic!("expected deletion Updated");
        };
        assert!(!fourth.changes.initial);
        assert!(fourth.changes.nodes);
        assert!(fourth.snapshot.nodes.is_empty());

        // Closing writer triggers EOF error with had_snapshot=true so monitor loop emits Disconnected
        drop(writer);
        let (res, had_snapshot) = pump_task.await.unwrap();
        assert!(res.is_err(), "EOF must return Err to trigger reconnect");
        assert!(had_snapshot);

        // Dropping receiver while stream is open terminates pump cleanly with Ok(())
        let (_writer2, reader2) = tokio::io::duplex(64);
        let (tx2, rx2) = mpsc::channel(8);
        let pump_task2 = tokio::spawn(async move {
            let mut framer = JsonArrayFramer::new();
            let mut cache = PwGraphCache::new();
            let mut had_snapshot = false;
            pump_monitor_stream_with_refresh(
                reader2,
                &mut framer,
                &mut cache,
                &tx2,
                &mut had_snapshot,
                || async { Ok("[]".to_string()) },
            )
            .await
        });
        drop(rx2);
        let res2 = tokio::time::timeout(Duration::from_secs(1), pump_task2)
            .await
            .expect("pump should exit immediately when receiver drops")
            .unwrap();
        assert!(res2.is_ok());
    }
}

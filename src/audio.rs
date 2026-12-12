use std::fmt;

use serde::{Deserialize, Serialize};

use crate::config::{BitDepthConfig, Config, MultiStreamLayout, OutputFormat};
use crate::pipewire::{ChannelSource, PipeWireClockInfo, PipeWireNode};

pub const DEFAULT_FALLBACK_SAMPLE_RATE: u32 = 44_100;
pub const DEFAULT_FALLBACK_CHANNELS: u16 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SampleFormat {
    S16,
    S24,
    S32,
    F32,
}

impl SampleFormat {
    pub fn bytes_per_sample(self) -> usize {
        match self {
            Self::S16 => 2,
            Self::S24 => 3,
            Self::S32 | Self::F32 => 4,
        }
    }

    pub fn bit_depth(self) -> u16 {
        match self {
            Self::S16 => 16,
            Self::S24 => 24,
            Self::S32 | Self::F32 => 32,
        }
    }

    /// Effective precision bits for lossless comparison (IEEE 754 float32 has a 24-bit mantissa).
    pub fn effective_bits(self) -> u16 {
        match self {
            Self::S16 => 16,
            Self::S24 | Self::F32 => 24,
            Self::S32 => 32,
        }
    }

    pub fn is_float(self) -> bool {
        matches!(self, Self::F32)
    }

    /// Format argument passed to `pw-record --raw --format`.
    ///
    /// PipeWire's `pw-record --raw --format s24` actually outputs 4-byte `S32LE` (`samplesize=4`)
    /// rather than 3-byte packed `S24LE`. Requesting `s32` explicitly guarantees a deterministic
    /// 4-byte `S32LE` wire stream across all PipeWire versions, which we then pack to 3-byte `S24LE`.
    pub fn pw_record_wire_format(self) -> &'static str {
        match self {
            Self::S16 => "s16",
            Self::S24 | Self::S32 => "s32",
            Self::F32 => "f32",
        }
    }

    /// Bytes per sample emitted on stdout by `pw-record --raw` for [`Self::pw_record_wire_format`].
    pub fn pw_record_wire_bytes_per_sample(self) -> usize {
        match self {
            Self::S16 => 2,
            Self::S24 | Self::S32 | Self::F32 => 4,
        }
    }

    pub fn ffmpeg_format(self) -> &'static str {
        match self {
            Self::S16 => "s16le",
            Self::S24 => "s24le",
            Self::S32 => "s32le",
            Self::F32 => "f32le",
        }
    }

    /// FLAC only supports integer PCM (16, 24, or 32 bits per sample).
    pub fn flac_bps(self) -> Option<u16> {
        match self {
            Self::S16 => Some(16),
            Self::S24 => Some(24),
            Self::S32 => Some(32),
            Self::F32 => None,
        }
    }

    /// Parse PipeWire `pw-dump` format names (e.g. `S16LE`, `S24_32LE`, `S24P`, `S32LE`, `F32P`).
    pub fn from_pw_dump_format(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "S16" | "S16LE" | "S16BE" | "S16P" => Some(Self::S16),
            "S24" | "S24LE" | "S24BE" | "S24P" | "S24_32" | "S24_32LE" | "S24_32BE" | "S24_32P" => {
                Some(Self::S24)
            }
            "S32" | "S32LE" | "S32BE" | "S32P" => Some(Self::S32),
            "F32" | "F32LE" | "F32BE" | "F32P" => Some(Self::F32),
            _ => None,
        }
    }
}

impl fmt::Display for SampleFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::S16 => "s16",
            Self::S24 => "s24",
            Self::S32 => "s32",
            Self::F32 => "f32",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PcmSpec {
    pub sample_rate: u32,
    pub channels: u16,
    pub format: SampleFormat,
    #[serde(default)]
    pub channel_positions: Vec<String>,
}

impl PcmSpec {
    #[cfg(test)]
    pub fn new(sample_rate: u32, channels: u16, format: SampleFormat) -> Self {
        let channels = channels.max(1);
        Self {
            sample_rate: sample_rate.max(1),
            channels,
            format,
            channel_positions: default_channel_positions(channels),
        }
    }

    /// Compare only the raw capture parameters passed to `pw-record` (ignoring `channel_positions`).
    pub fn same_capture_format(&self, other: &Self) -> bool {
        self.sample_rate == other.sample_rate
            && self.channels == other.channels
            && self.format == other.format
    }

    pub fn bytes_per_frame(&self) -> usize {
        (self.channels.max(1) as usize) * self.format.bytes_per_sample()
    }

    pub fn pw_record_wire_bytes_per_frame(&self) -> usize {
        (self.channels.max(1) as usize) * self.format.pw_record_wire_bytes_per_sample()
    }

    pub fn bit_depth(&self) -> u16 {
        self.format.bit_depth()
    }
}

pub fn default_channel_positions(channels: u16) -> Vec<String> {
    match channels {
        1 => vec!["MONO".to_string()],
        2 => vec!["FL".to_string(), "FR".to_string()],
        _ => Vec::new(),
    }
}

/// Negotiate the capture `PcmSpec` from user configuration, observed PipeWire node format, and graph clock.
pub fn negotiate_pcm_spec(
    config: &Config,
    node: Option<&PipeWireNode>,
    clock: Option<&PipeWireClockInfo>,
) -> PcmSpec {
    let sample_rate = config
        .stream
        .sample_rate
        .value()
        .or_else(|| node.and_then(|n| n.native_rate).filter(|&r| r > 0))
        .or_else(|| clock.and_then(PipeWireClockInfo::effective_rate))
        .unwrap_or(DEFAULT_FALLBACK_SAMPLE_RATE)
        .max(1);

    let channels = config
        .stream
        .channels
        .value()
        .or_else(|| node.and_then(|n| n.native_channels).filter(|&c| c > 0))
        .unwrap_or(DEFAULT_FALLBACK_CHANNELS)
        .max(1);

    let raw_format = match config.stream.bit_depth {
        BitDepthConfig::Bits16 => SampleFormat::S16,
        BitDepthConfig::Bits24 => SampleFormat::S24,
        BitDepthConfig::Bits32 => SampleFormat::S32,
        BitDepthConfig::F32 => SampleFormat::F32,
        BitDepthConfig::Auto => {
            let detected = node
                .and_then(|n| n.native_format.as_deref())
                .and_then(SampleFormat::from_pw_dump_format);
            match detected {
                Some(SampleFormat::S16) => SampleFormat::S16,
                Some(SampleFormat::S24) => SampleFormat::S24,
                Some(SampleFormat::S32) => SampleFormat::S32,
                Some(SampleFormat::F32) => match config.audio.format {
                    // FLAC has no IEEE float support; S24 preserves full 24-bit float mantissa precision.
                    OutputFormat::Flac => SampleFormat::S24,
                    OutputFormat::Wav
                    | OutputFormat::Mp3
                    | OutputFormat::Opus
                    | OutputFormat::Ogg
                    | OutputFormat::M4a => SampleFormat::F32,
                },
                None => SampleFormat::S16,
            }
        }
    };

    // FLAC cannot encode IEEE float; map explicit F32 down to 24-bit integer (matching float32 mantissa).
    let format = if config.audio.format == OutputFormat::Flac && raw_format == SampleFormat::F32 {
        SampleFormat::S24
    } else {
        raw_format
    };

    let channel_positions = match node {
        Some(n) if n.channel_positions.len() == channels as usize => n.channel_positions.clone(),
        _ => default_channel_positions(channels),
    };

    PcmSpec {
        sample_rate,
        channels,
        format,
        channel_positions,
    }
}

fn format_precision_rank(fmt: SampleFormat) -> u8 {
    match fmt {
        SampleFormat::S16 => 1,
        SampleFormat::S24 => 2,
        SampleFormat::F32 => 3,
        SampleFormat::S32 => 4,
    }
}

/// Negotiate a common `PcmSpec` for multi-stream capture across multiple PipeWire nodes:
/// highest native sample rate (or graph clock rate), highest native bit depth, and
/// `channels = total_channels` positioned as `AUX0..AUXn`.
pub fn negotiate_multi_pcm_spec(
    config: &Config,
    nodes: &[&PipeWireNode],
    total_channels: u16,
    layout: MultiStreamLayout,
    clock: Option<&PipeWireClockInfo>,
) -> PcmSpec {
    let channels = total_channels.max(1);

    let highest_native_rate = nodes
        .iter()
        .filter_map(|n| n.native_rate)
        .filter(|&r| r > 0)
        .max();

    let sample_rate = config
        .stream
        .sample_rate
        .value()
        .or(highest_native_rate)
        .or_else(|| clock.and_then(PipeWireClockInfo::effective_rate))
        .unwrap_or(DEFAULT_FALLBACK_SAMPLE_RATE)
        .max(1);

    let raw_format = match config.stream.bit_depth {
        BitDepthConfig::Bits16 => SampleFormat::S16,
        BitDepthConfig::Bits24 => SampleFormat::S24,
        BitDepthConfig::Bits32 => SampleFormat::S32,
        BitDepthConfig::F32 => SampleFormat::F32,
        BitDepthConfig::Auto => nodes
            .iter()
            .filter_map(|n| n.native_format.as_deref())
            .filter_map(SampleFormat::from_pw_dump_format)
            .max_by_key(|&fmt| format_precision_rank(fmt))
            .unwrap_or(SampleFormat::S16),
    };

    let targets_flac =
        layout == MultiStreamLayout::MultiTrack || config.audio.format == OutputFormat::Flac;
    let format = if targets_flac && raw_format == SampleFormat::F32 {
        SampleFormat::S24
    } else {
        raw_format
    };

    let channel_positions = (0..channels).map(|i| format!("AUX{i}")).collect();

    PcmSpec {
        sample_rate,
        channels,
        format,
        channel_positions,
    }
}

fn read_sample_norm(frame: &[u8], ch: usize, format: SampleFormat) -> f64 {
    let bps = format.bytes_per_sample();
    let offset = ch * bps;
    if offset + bps > frame.len() {
        return 0.0;
    }
    match format {
        SampleFormat::S16 => {
            let s = i16::from_le_bytes([frame[offset], frame[offset + 1]]);
            (s as f64) / 32_768.0
        }
        SampleFormat::S24 => {
            let raw = (frame[offset] as i32)
                | ((frame[offset + 1] as i32) << 8)
                | ((frame[offset + 2] as i32) << 16);
            let signed = (raw << 8) >> 8;
            (signed as f64) / 8_388_608.0
        }
        SampleFormat::S32 => {
            let s = i32::from_le_bytes([
                frame[offset],
                frame[offset + 1],
                frame[offset + 2],
                frame[offset + 3],
            ]);
            (s as f64) / 2_147_483_648.0
        }
        SampleFormat::F32 => {
            let s = f32::from_le_bytes([
                frame[offset],
                frame[offset + 1],
                frame[offset + 2],
                frame[offset + 3],
            ]);
            if s.is_finite() { s as f64 } else { 0.0 }
        }
    }
}

fn write_sample_norm(out: &mut Vec<u8>, sample: f64, format: SampleFormat) {
    let clamped = if sample.is_finite() {
        sample.clamp(-1.0, 1.0)
    } else {
        0.0
    };
    match format {
        SampleFormat::S16 => {
            let v = (clamped * 32_768.0).round().clamp(-32_768.0, 32_767.0) as i16;
            out.extend_from_slice(&v.to_le_bytes());
        }
        SampleFormat::S24 => {
            let v = (clamped * 8_388_608.0)
                .round()
                .clamp(-8_388_608.0, 8_388_607.0) as i32;
            let le = v.to_le_bytes();
            out.extend_from_slice(&le[..3]);
        }
        SampleFormat::S32 => {
            let v = (clamped * 2_147_483_648.0)
                .round()
                .clamp(-2_147_483_648.0, 2_147_483_647.0) as i32;
            out.extend_from_slice(&v.to_le_bytes());
        }
        SampleFormat::F32 => {
            out.extend_from_slice(&(clamped as f32).to_le_bytes());
        }
    }
}

fn channel_pan_weights(
    ch_name: Option<&str>,
    pos_in_source: usize,
    source_channels: usize,
) -> (f64, f64) {
    if source_channels <= 1 {
        return (1.0, 1.0);
    }
    if source_channels == 2 {
        return if pos_in_source == 0 {
            (1.0, 0.0)
        } else {
            (0.0, 1.0)
        };
    }
    if let Some(name) = ch_name {
        match name.trim().to_ascii_uppercase().as_str() {
            "FL" | "RL" | "BL" | "FLC" | "SL" | "TFL" | "TRL" | "TBL" => return (1.0, 0.0),
            "FR" | "RR" | "BR" | "FRC" | "SR" | "TFR" | "TRR" | "TBR" => return (0.0, 1.0),
            "FC" | "MONO" | "LFE" | "RC" | "BC" | "TC" | "TFC" | "TRC" | "TBC" => {
                return (1.0, 1.0);
            }
            _ => {}
        }
    }
    if pos_in_source.is_multiple_of(2) {
        (1.0, 0.0)
    } else {
        (0.0, 1.0)
    }
}

/// Output spec of `mixdown_to_stereo`.
pub fn stereo_mix_spec(spec: &PcmSpec) -> PcmSpec {
    PcmSpec {
        sample_rate: spec.sample_rate.max(1),
        channels: 2,
        format: spec.format,
        channel_positions: vec!["FL".to_string(), "FR".to_string()],
    }
}

/// Downmix a multi-stream / multi-channel raw LE PCM buffer into stereo (`2` channels)
/// with safe gain scaling so summing full-scale sources never clips.
pub fn mixdown_to_stereo(
    pcm_bytes: &[u8],
    spec: &PcmSpec,
    sources: &[ChannelSource],
) -> (Vec<u8>, PcmSpec) {
    let stereo_spec = stereo_mix_spec(spec);

    let in_frame_bytes = spec.bytes_per_frame().max(1);
    let total_frames = pcm_bytes.len() / in_frame_bytes;
    if total_frames == 0 {
        return (Vec::new(), stereo_spec);
    }

    // Precompute per-channel (left_gain, right_gain) matrix across all sources so the inner
    // frame loop does zero allocations and guarantees sum(|left_gains|) <= 1.0 and sum(|right_gains|) <= 1.0.
    let total_channels = spec.channels.max(1) as usize;
    let mut left_gains = vec![0.0f64; total_channels];
    let mut right_gains = vec![0.0f64; total_channels];

    let active_sources: Vec<(Vec<usize>, Vec<Option<&str>>)> = if sources.is_empty() {
        vec![(
            (0..total_channels).collect(),
            (0..total_channels)
                .map(|i| spec.channel_positions.get(i).map(String::as_str))
                .collect(),
        )]
    } else {
        sources
            .iter()
            .filter(|s| !s.channel_indices.is_empty())
            .map(|s| {
                let idxs = s.channel_indices.iter().map(|&c| c as usize).collect();
                let names = (0..s.channel_indices.len())
                    .map(|i| s.channel_names.get(i).map(String::as_str))
                    .collect();
                (idxs, names)
            })
            .collect()
    };

    let num_sources = active_sources.len().max(1) as f64;
    for (idxs, names) in &active_sources {
        let mut src_l_sum = 0.0f64;
        let mut src_r_sum = 0.0f64;
        let mut weights = Vec::with_capacity(idxs.len());
        for (pos, (&ch_idx, &ch_name)) in idxs.iter().zip(names.iter()).enumerate() {
            let (lw, rw) = channel_pan_weights(ch_name, pos, idxs.len());
            src_l_sum += lw;
            src_r_sum += rw;
            weights.push((ch_idx, lw, rw));
        }
        let l_norm = if src_l_sum > 0.0 {
            1.0 / (src_l_sum * num_sources)
        } else {
            0.0
        };
        let r_norm = if src_r_sum > 0.0 {
            1.0 / (src_r_sum * num_sources)
        } else {
            0.0
        };
        for (ch_idx, lw, rw) in weights {
            if ch_idx < total_channels {
                left_gains[ch_idx] += lw * l_norm;
                right_gains[ch_idx] += rw * r_norm;
            }
        }
    }

    let mut out = Vec::with_capacity(total_frames * stereo_spec.bytes_per_frame());
    for frame in pcm_bytes[..total_frames * in_frame_bytes].chunks_exact(in_frame_bytes) {
        let mut left = 0.0f64;
        let mut right = 0.0f64;
        for ch in 0..total_channels {
            let lg = left_gains[ch];
            let rg = right_gains[ch];
            if lg == 0.0 && rg == 0.0 {
                continue;
            }
            let sample = read_sample_norm(frame, ch, spec.format);
            left += sample * lg;
            right += sample * rg;
        }
        write_sample_norm(&mut out, left, spec.format);
        write_sample_norm(&mut out, right, spec.format);
    }

    (out, stereo_spec)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BitExactStatus {
    Verified,
    ClockResampled {
        source_rate: u32,
        graph_rate: u32,
    },
    BitDepthReduced {
        source_format: String,
        capture_format: SampleFormat,
    },
    ChannelCountChanged {
        source_channels: u16,
        capture_channels: u16,
    },
    Unverified,
}

impl BitExactStatus {
    pub fn is_verified(&self) -> bool {
        matches!(self, Self::Verified)
    }

    pub fn summary(&self) -> String {
        match self {
            Self::Verified => "verified".to_string(),
            Self::ClockResampled {
                source_rate,
                graph_rate,
            } => format!("resampled ({source_rate} Hz -> {graph_rate} Hz)"),
            Self::BitDepthReduced {
                source_format,
                capture_format,
            } => format!("bit depth reduced ({source_format} -> {capture_format})"),
            Self::ChannelCountChanged {
                source_channels,
                capture_channels,
            } => format!("channels changed ({source_channels}ch -> {capture_channels}ch)"),
            Self::Unverified => "unverified".to_string(),
        }
    }
}

impl fmt::Display for BitExactStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.summary())
    }
}

/// Bytes per read when streaming PCM out of a buffer (encoder input, silence trimming).
pub const PCM_CHUNK_BYTES: usize = 64 * 1024;

/// Read-only view of frame-aligned PCM, in RAM or in a spool file. Spool reads use `pread`,
/// so a view never moves the write position of the buffer it came from.
#[derive(Debug, Clone, Copy)]
pub enum PcmSource<'a> {
    Bytes(&'a [u8]),
    File {
        file: &'a std::fs::File,
        start: u64,
        len: u64,
    },
}

impl<'a> PcmSource<'a> {
    pub fn len(&self) -> u64 {
        match self {
            Self::Bytes(data) => data.len() as u64,
            Self::File { len, .. } => *len,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Sub-range `start..end`, relative to this view.
    pub fn slice(self, start: u64, end: u64) -> Self {
        match self {
            Self::Bytes(data) => Self::Bytes(&data[start as usize..end as usize]),
            Self::File {
                file,
                start: base,
                len,
            } => {
                assert!(start <= end && end <= len, "PcmSource::slice out of range");
                Self::File {
                    file,
                    start: base + start,
                    len: end - start,
                }
            }
        }
    }

    /// `len` bytes at `offset`: borrowed for RAM, read into `buf` for a spool.
    pub fn chunk<'b>(
        &self,
        offset: u64,
        len: usize,
        buf: &'b mut Vec<u8>,
    ) -> std::io::Result<&'b [u8]>
    where
        'a: 'b,
    {
        match *self {
            Self::Bytes(data) => Ok(&data[offset as usize..offset as usize + len]),
            Self::File { file, start, .. } => {
                buf.resize(len, 0);
                std::os::unix::fs::FileExt::read_exact_at(file, buf, start + offset)?;
                Ok(buf)
            }
        }
    }
}

/// Frame-aligned raw little-endian PCM buffer.
#[derive(Debug)]
pub struct PcmBuffer {
    pub spec: PcmSpec,
    storage: PcmStorage,
    /// RAM buffer moves to a spool in `dir` once it holds more than this many bytes (one attempt).
    spill: Option<(usize, std::path::PathBuf)>,
}

#[derive(Debug)]
enum PcmStorage {
    Memory(Vec<u8>),
    /// Unlinked temp file: RAM stays flat during long takes and a crash leaves nothing behind.
    Spool {
        file: std::fs::File,
        len: usize,
        write_failed: bool,
    },
}

impl PcmBuffer {
    pub fn new(spec: PcmSpec) -> Self {
        Self {
            spec,
            storage: PcmStorage::Memory(Vec::new()),
            spill: None,
        }
    }

    /// RAM buffer that moves to a disk spool in `dir` once it exceeds `threshold_bytes`.
    pub fn with_spill(spec: PcmSpec, threshold_bytes: usize, dir: std::path::PathBuf) -> Self {
        Self {
            spill: Some((threshold_bytes, dir)),
            ..Self::new(spec)
        }
    }

    /// Disk-backed buffer in `dir`. The file is unlinked right after creation, so it is
    /// freed when the buffer is dropped or the process dies.
    pub fn new_spooled(spec: PcmSpec, dir: &std::path::Path) -> std::io::Result<Self> {
        static SPOOL_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        std::fs::create_dir_all(dir)?;
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let seq = SPOOL_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // `.tmp-` prefix: the startup temp sweep removes it if we crash before the unlink below.
        let path = dir.join(format!(
            ".tmp-spool-{}-{nanos}-{seq}.pcm",
            std::process::id()
        ));
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        std::fs::remove_file(&path)?;
        Ok(Self {
            spec,
            storage: PcmStorage::Spool {
                file,
                len: 0,
                write_failed: false,
            },
            spill: None,
        })
    }

    #[cfg(test)]
    pub fn from_bytes(spec: PcmSpec, mut data: Vec<u8>) -> Self {
        let frame_bytes = spec.bytes_per_frame();
        let aligned = data.len() - (data.len() % frame_bytes);
        data.truncate(aligned);
        Self {
            spec,
            storage: PcmStorage::Memory(data),
            spill: None,
        }
    }

    #[cfg(test)]
    pub fn from_i16_samples(sample_rate: u32, channels: u16, samples: &[i16]) -> Self {
        let spec = PcmSpec::new(sample_rate, channels, SampleFormat::S16);
        let mut data = Vec::with_capacity(samples.len() * 2);
        for &s in samples {
            data.extend_from_slice(&s.to_le_bytes());
        }
        Self::from_bytes(spec, data)
    }

    pub fn push_bytes(&mut self, bytes: &[u8]) {
        let frame_bytes = self.spec.bytes_per_frame();
        let usable = bytes.len() - (bytes.len() % frame_bytes);
        if usable > 0 {
            self.append(&bytes[..usable]);
        }
    }

    /// `max_bytes` caps RAM only; a disk spool takes everything until a write fails.
    pub fn push_bytes_capped(&mut self, bytes: &[u8], max_bytes: usize) {
        if matches!(self.storage, PcmStorage::Spool { .. }) {
            return self.push_bytes(bytes);
        }
        let frame_bytes = self.spec.bytes_per_frame();
        let remaining = max_bytes.saturating_sub(self.len_bytes());
        let cap = remaining - (remaining % frame_bytes);
        let usable = bytes.len().min(cap);
        let aligned = usable - (usable % frame_bytes);
        if aligned > 0 {
            self.append(&bytes[..aligned]);
        }
    }

    fn append(&mut self, bytes: &[u8]) {
        match &mut self.storage {
            PcmStorage::Memory(data) => {
                data.extend_from_slice(bytes);
                if self
                    .spill
                    .as_ref()
                    .is_some_and(|(threshold, _)| data.len() > *threshold)
                    && let Some((_, dir)) = self.spill.take()
                {
                    self.spill_to(&dir);
                }
            }
            PcmStorage::Spool {
                file,
                len,
                write_failed,
            } => {
                if *write_failed {
                    return;
                }
                if let Err(err) = std::io::Write::write_all(file, bytes) {
                    tracing::error!(error = %err, "Failed writing PCM spool; keeping audio captured so far");
                    *write_failed = true;
                    // Drop a partially written chunk so the spool stays frame-aligned.
                    if let Err(err) = file.set_len(*len as u64).and_then(|()| {
                        std::io::Seek::seek(file, std::io::SeekFrom::Start(*len as u64))
                    }) {
                        tracing::warn!(error = %err, "Failed rolling back partial PCM spool write");
                    }
                } else {
                    *len += bytes.len();
                }
            }
        }
    }

    /// Moves RAM contents to a new spool; on any error the audio stays in RAM.
    // shortcut: one blocking write of up to `threshold` bytes on the caller's (async) thread, and no
    // retry after a failure; move to a writer thread if slow disks stall capture.
    fn spill_to(&mut self, dir: &std::path::Path) {
        let PcmStorage::Memory(data) = &self.storage else {
            return;
        };
        match Self::new_spooled(self.spec.clone(), dir) {
            Ok(mut spooled) => {
                spooled.append(data);
                if spooled.is_full(0) {
                    tracing::warn!(dir = %dir.display(), "Failed spilling PCM to disk; keeping take in RAM");
                } else {
                    tracing::debug!(dir = %dir.display(), bytes = data.len(), "Spilled PCM buffer to disk");
                    self.storage = spooled.storage;
                }
            }
            Err(err) => {
                tracing::warn!(dir = %dir.display(), error = %err, "Cannot create PCM spool; keeping take in RAM");
            }
        }
    }

    /// Memory buffer: next frame would pass `max_bytes`. Spool: a write failed (e.g. disk full).
    pub fn is_full(&self, max_bytes: usize) -> bool {
        match &self.storage {
            PcmStorage::Memory(data) => {
                data.len().saturating_add(self.spec.bytes_per_frame()) > max_bytes
            }
            PcmStorage::Spool { write_failed, .. } => *write_failed,
        }
    }

    pub fn write_failed(&self) -> bool {
        matches!(
            self.storage,
            PcmStorage::Spool {
                write_failed: true,
                ..
            }
        )
    }

    #[cfg(test)]
    pub fn mark_write_failed(&mut self) {
        if let PcmStorage::Spool { write_failed, .. } = &mut self.storage {
            *write_failed = true;
        }
    }

    pub fn is_empty(&self) -> bool {
        self.frames() == 0
    }

    pub fn len_bytes(&self) -> usize {
        match &self.storage {
            PcmStorage::Memory(data) => data.len(),
            PcmStorage::Spool { len, .. } => *len,
        }
    }

    #[cfg(test)]
    pub fn is_spooled(&self) -> bool {
        matches!(self.storage, PcmStorage::Spool { .. })
    }

    /// Everything captured so far, for streaming to an encoder in bounded chunks.
    pub fn source(&self) -> PcmSource<'_> {
        match &self.storage {
            PcmStorage::Memory(data) => PcmSource::Bytes(data),
            PcmStorage::Spool { file, len, .. } => PcmSource::File {
                file,
                start: 0,
                len: *len as u64,
            },
        }
    }

    /// RAM buffers only; panics on a spool (use `source`).
    #[cfg(test)]
    pub fn as_bytes(&self) -> &[u8] {
        match &self.storage {
            PcmStorage::Memory(data) => data,
            PcmStorage::Spool { .. } => panic!("PcmBuffer::as_bytes on a spool; use source()"),
        }
    }

    pub fn frames(&self) -> u64 {
        let frame_bytes = self.spec.bytes_per_frame();
        (self.len_bytes() / frame_bytes) as u64
    }

    pub fn duration_ms(&self) -> u64 {
        let rate = self.spec.sample_rate.max(1) as u64;
        self.frames().saturating_mul(1000) / rate
    }

    pub fn truncate_frames(&mut self, max_frames: u64) {
        let frame_bytes = self.spec.bytes_per_frame();
        let max_bytes = usize::try_from(max_frames)
            .unwrap_or(usize::MAX)
            .saturating_mul(frame_bytes);
        self.truncate_bytes(max_bytes);
    }

    fn truncate_bytes(&mut self, max_bytes: usize) {
        match &mut self.storage {
            PcmStorage::Memory(data) => data.truncate(max_bytes),
            PcmStorage::Spool { file, len, .. } => {
                if max_bytes >= *len {
                    return;
                }
                if let Err(err) = file.set_len(max_bytes as u64).and_then(|()| {
                    std::io::Seek::seek(file, std::io::SeekFrom::Start(max_bytes as u64))
                }) {
                    tracing::warn!(error = %err, "Failed truncating PCM spool");
                    return;
                }
                *len = max_bytes;
            }
        }
    }

    pub fn clear(&mut self) {
        self.truncate_bytes(0);
    }

    pub fn clear_and_shrink(&mut self) {
        self.truncate_bytes(0);
        if let PcmStorage::Memory(data) = &mut self.storage {
            data.shrink_to_fit();
        }
    }

    #[cfg(test)]
    pub fn trim_silence_frames(&self, threshold_db: f32, max_trim_ms: u64) -> &[u8] {
        trim_silence_bytes(self.as_bytes(), &self.spec, threshold_db, max_trim_ms)
    }
}

/// Fixed-capacity, frame-aligned ring holding the most recent capture audio.
/// Storage is allocated once in `new`; `push` only copies.
#[derive(Debug)]
pub struct PcmRingBuffer {
    spec: PcmSpec,
    data: Vec<u8>,
    start: usize,
    len: usize,
}

impl PcmRingBuffer {
    pub fn new(spec: PcmSpec, max_ms: u64) -> Self {
        let frames = (spec.sample_rate as u64).saturating_mul(max_ms) / 1000;
        let cap = usize::try_from(frames)
            .unwrap_or(usize::MAX)
            .saturating_mul(spec.bytes_per_frame());
        Self {
            spec,
            data: vec![0; cap],
            start: 0,
            len: 0,
        }
    }

    pub fn spec(&self) -> &PcmSpec {
        &self.spec
    }

    pub fn clear(&mut self) {
        self.start = 0;
        self.len = 0;
    }

    pub fn push(&mut self, bytes: &[u8]) {
        let cap = self.data.len();
        let usable = bytes.len() - (bytes.len() % self.spec.bytes_per_frame());
        if cap == 0 || usable == 0 {
            return;
        }
        // only the newest `cap` bytes can survive; cap is a whole number of frames
        let bytes = &bytes[usable - usable.min(cap)..usable];
        let write = (self.start + self.len) % cap;
        let first = bytes.len().min(cap - write);
        self.data[write..write + first].copy_from_slice(&bytes[..first]);
        self.data[..bytes.len() - first].copy_from_slice(&bytes[first..]);
        let total = self.len + bytes.len();
        if total > cap {
            self.start = (self.start + total - cap) % cap;
            self.len = cap;
        } else {
            self.len = total;
        }
    }

    /// The newest `ms` of audio (whole frames, at most what is buffered), oldest part first.
    pub fn tail(&self, ms: u64) -> (&[u8], &[u8]) {
        let cap = self.data.len();
        let frame_bytes = self.spec.bytes_per_frame();
        let frames = (self.spec.sample_rate as u64).saturating_mul(ms) / 1000;
        let n = usize::try_from(frames)
            .unwrap_or(usize::MAX)
            .saturating_mul(frame_bytes)
            .min(self.len);
        if n == 0 {
            return (&[], &[]);
        }
        let begin = (self.start + self.len - n) % cap;
        if begin + n <= cap {
            (&self.data[begin..begin + n], &[])
        } else {
            (&self.data[begin..], &self.data[..begin + n - cap])
        }
    }
}

fn frame_exceeds_threshold(frame: &[u8], format: SampleFormat, threshold_linear: f64) -> bool {
    match format {
        SampleFormat::S16 => frame.as_chunks::<2>().0.iter().any(|&chunk| {
            let sample = i16::from_le_bytes(chunk);
            (sample.unsigned_abs() as f64) / 32_768.0 > threshold_linear
        }),
        SampleFormat::S24 => frame.as_chunks::<3>().0.iter().any(|&chunk| {
            let raw = (chunk[0] as i32) | ((chunk[1] as i32) << 8) | ((chunk[2] as i32) << 16);
            // Sign-extend 24-bit signed integer to i32
            let signed = (raw << 8) >> 8;
            (signed.unsigned_abs() as f64) / 8_388_608.0 > threshold_linear
        }),
        SampleFormat::S32 => frame.as_chunks::<4>().0.iter().any(|&chunk| {
            let sample = i32::from_le_bytes(chunk);
            (sample.unsigned_abs() as f64) / 2_147_483_648.0 > threshold_linear
        }),
        SampleFormat::F32 => frame.as_chunks::<4>().0.iter().any(|&chunk| {
            let sample = f32::from_le_bytes(chunk);
            sample.is_finite() && (sample as f64).abs() > threshold_linear
        }),
    }
}

/// Convert raw little-endian 32-bit IEEE float PCM (`[-1.0, 1.0]`) to packed 24-bit signed LE PCM.
/// Used as a lossless-mantissa fallback when encoding an in-flight `F32` capture to FLAC.
pub fn convert_f32le_to_s24le(f32_bytes: &[u8]) -> Vec<u8> {
    let (chunks, _) = f32_bytes.as_chunks::<4>();
    let mut out = Vec::with_capacity(chunks.len() * 3);
    for &chunk in chunks {
        let sample = f32::from_le_bytes(chunk);
        let scaled = if sample.is_nan() {
            0i32
        } else {
            let clamped = (sample as f64).clamp(-1.0, 1.0);
            (clamped * 8_388_608.0)
                .round()
                .clamp(-8_388_608.0, 8_388_607.0) as i32
        };
        let le = scaled.to_le_bytes();
        out.extend_from_slice(&le[..3]);
    }
    out
}

/// Pack 4-byte little-endian `S32LE` PCM (with 24-bit audio left-justified in bits `31..8`,
/// as emitted by PipeWire's `pw-record --raw --format s32`/`s24`) into 3-byte packed `S24LE`.
///
/// Exact `S24` integer samples (`x << 8`, low byte `0x00`) round-trip bit-for-bit without loss,
/// while sub-24-bit LSBs from float sources round cleanly without overflow.
pub fn pack_s32le_to_s24le(s32_bytes: &[u8]) -> Vec<u8> {
    let (chunks, _) = s32_bytes.as_chunks::<4>();
    let mut out = Vec::with_capacity(chunks.len() * 3);
    for &chunk in chunks {
        let s32 = i32::from_le_bytes(chunk);
        let s24 = s32.saturating_add(128) >> 8;
        let le = s24.to_le_bytes();
        out.extend_from_slice(&le[..3]);
    }
    out
}

/// Trim leading and trailing digital silence from frame-aligned raw LE PCM bytes.
#[cfg(test)]
pub fn trim_silence_bytes<'a>(
    data: &'a [u8],
    spec: &PcmSpec,
    threshold_db: f32,
    max_trim_ms: u64,
) -> &'a [u8] {
    match trim_silence_source(PcmSource::Bytes(data), spec, threshold_db, max_trim_ms) {
        Ok(PcmSource::Bytes(trimmed)) => trimmed,
        _ => unreachable!("RAM sources never fail to read"),
    }
}

/// Trim leading and trailing digital silence, reading at most `PCM_CHUNK_BYTES` at a time.
pub fn trim_silence_source<'a>(
    src: PcmSource<'a>,
    spec: &PcmSpec,
    threshold_db: f32,
    max_trim_ms: u64,
) -> std::io::Result<PcmSource<'a>> {
    let frame_bytes = spec.bytes_per_frame();
    let fb = frame_bytes as u64;
    let total_frames = src.len() / fb;
    let threshold_linear = db_to_linear(threshold_db);
    let max_frames = (spec.sample_rate.max(1) as u64).saturating_mul(max_trim_ms) / 1000;
    let chunk_frames = (PCM_CHUNK_BYTES / frame_bytes).max(1) as u64;
    let mut buf = Vec::new();

    let lead_limit = total_frames.min(max_frames);
    let mut start_frame = 0u64;
    'lead: while start_frame < lead_limit {
        let n = chunk_frames.min(lead_limit - start_frame);
        let chunk = src.chunk(start_frame * fb, (n * fb) as usize, &mut buf)?;
        for frame in chunk.chunks_exact(frame_bytes) {
            if frame_exceeds_threshold(frame, spec.format, threshold_linear) {
                break 'lead;
            }
            start_frame += 1;
        }
    }

    let tail_limit = start_frame.max(total_frames.saturating_sub(max_frames));
    let mut end_frame = total_frames;
    'tail: while end_frame > tail_limit {
        let n = chunk_frames.min(end_frame - tail_limit);
        let chunk = src.chunk((end_frame - n) * fb, (n * fb) as usize, &mut buf)?;
        for frame in chunk.chunks_exact(frame_bytes).rev() {
            if frame_exceeds_threshold(frame, spec.format, threshold_linear) {
                break 'tail;
            }
            end_frame -= 1;
        }
    }

    Ok(src.slice(start_frame * fb, end_frame * fb))
}

pub const DEFAULT_SILENCE_THRESHOLD_DB: f32 = -80.0;

pub fn sanitize_silence_threshold_db(threshold_db: f32) -> f32 {
    if threshold_db.is_nan() || threshold_db >= 0.0 {
        DEFAULT_SILENCE_THRESHOLD_DB
    } else {
        threshold_db
    }
}

fn db_to_linear(threshold_db: f32) -> f64 {
    let db = sanitize_silence_threshold_db(threshold_db) as f64;
    10.0_f64.powf(db / 20.0).clamp(0.0, 1.0)
}

fn frames_to_ms(frames: u64, sample_rate: u32) -> u64 {
    let rate = sample_rate.max(1) as u64;
    frames.saturating_mul(1000) / rate
}

/// Zero-allocation, frame-accurate real-time PCM silence analyzer across S16, S24, S32, and F32.
#[derive(Debug, Clone)]
pub struct SilenceTracker {
    threshold_linear: f64,
    total_frames: u64,
    audible_frames: u64,
    continuous_silence_frames: u64,
    pub audible_ms: u64,
    pub continuous_silence_ms: u64,
    pub ever_audible: bool,
}

impl Default for SilenceTracker {
    fn default() -> Self {
        Self::new(DEFAULT_SILENCE_THRESHOLD_DB)
    }
}

impl SilenceTracker {
    pub fn new(threshold_db: f32) -> Self {
        Self {
            threshold_linear: db_to_linear(threshold_db),
            total_frames: 0,
            audible_frames: 0,
            continuous_silence_frames: 0,
            audible_ms: 0,
            continuous_silence_ms: 0,
            ever_audible: false,
        }
    }

    pub fn reset(&mut self) {
        self.total_frames = 0;
        self.audible_frames = 0;
        self.continuous_silence_frames = 0;
        self.audible_ms = 0;
        self.continuous_silence_ms = 0;
        self.ever_audible = false;
    }

    /// Fraction of analyzed frames that exceeded the silence threshold (`0.0..=1.0`).
    pub fn audible_ratio(&self) -> f32 {
        if self.total_frames == 0 {
            0.0
        } else {
            (self.audible_frames as f64 / self.total_frames as f64) as f32
        }
    }

    /// Analyze a raw little-endian PCM chunk in-place without allocating.
    pub fn analyze_chunk(&mut self, bytes: &[u8], spec: &PcmSpec) {
        let frame_bytes = spec.bytes_per_frame();
        if frame_bytes == 0 {
            return;
        }
        let chunk_frames = bytes.len() / frame_bytes;
        if chunk_frames == 0 {
            return;
        }

        let aligned = &bytes[..chunk_frames * frame_bytes];
        for frame in aligned.chunks_exact(frame_bytes) {
            self.total_frames += 1;
            if frame_exceeds_threshold(frame, spec.format, self.threshold_linear) {
                self.audible_frames += 1;
                self.ever_audible = true;
                self.continuous_silence_frames = 0;
            } else {
                self.continuous_silence_frames += 1;
            }
        }

        self.audible_ms = frames_to_ms(self.audible_frames, spec.sample_rate);
        self.continuous_silence_ms = frames_to_ms(self.continuous_silence_frames, spec.sample_rate);
    }
}

pub const LEVEL_FLOOR_DBFS: f32 = -120.0;
/// -0.1 dBFS; also covers full-scale integer hits (32767/32768 is above it).
const CLIP_LINEAR: f64 = 0.988_552_7;
/// Hold time for both the clipping latch and `peak_hold_dbfs`.
const CLIP_HOLD: std::time::Duration = std::time::Duration::from_millis(1500);

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Level {
    pub peak_dbfs: f32,
    /// Highest peak within the last `CLIP_HOLD`, then the current peak.
    pub peak_hold_dbfs: f32,
    pub rms_dbfs: f32,
    pub clipping: bool,
}

impl Level {
    pub const IDLE: Self = Self {
        peak_dbfs: LEVEL_FLOOR_DBFS,
        peak_hold_dbfs: LEVEL_FLOOR_DBFS,
        rms_dbfs: LEVEL_FLOOR_DBFS,
        clipping: false,
    };
}

fn linear_to_dbfs(v: f64) -> f32 {
    if v > 0.0 {
        ((20.0 * v.log10()) as f32).clamp(LEVEL_FLOOR_DBFS, 0.0)
    } else {
        LEVEL_FLOOR_DBFS
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct ChannelLevelAccum {
    peak: f64,
    sum_sq: f64,
    clip_until: Option<std::time::Instant>,
    hold_peak: f64,
    hold_until: Option<std::time::Instant>,
}

/// Per-channel peak/RMS accumulator for one metering window; only allocates when the channel count changes.
#[derive(Debug, Clone, Default)]
pub struct LevelMeter {
    channels: Vec<ChannelLevelAccum>,
    frames: u64,
}

impl LevelMeter {
    pub fn channel_count(&self) -> usize {
        self.channels.len()
    }

    pub fn analyze_chunk(&mut self, bytes: &[u8], spec: &PcmSpec) {
        let frame_bytes = spec.bytes_per_frame();
        if frame_bytes == 0 {
            return;
        }
        if self.channels.len() != spec.channels as usize {
            *self = Self {
                channels: vec![ChannelLevelAccum::default(); spec.channels as usize],
                frames: 0,
            };
        }
        for frame in bytes.chunks_exact(frame_bytes) {
            for (ch, acc) in self.channels.iter_mut().enumerate() {
                let s = read_sample_norm(frame, ch, spec.format).abs();
                acc.peak = acc.peak.max(s);
                acc.sum_sq += s * s;
            }
            self.frames += 1;
        }
    }

    /// Combined level of `channels` over the current window; out-of-range indices are ignored.
    pub fn level(
        &self,
        channels: impl IntoIterator<Item = usize>,
        now: std::time::Instant,
    ) -> Level {
        let (mut peak, mut sum_sq, mut n, mut clipping) = (0.0_f64, 0.0_f64, 0_u64, false);
        let mut hold = 0.0_f64;
        for acc in channels.into_iter().filter_map(|ch| self.channels.get(ch)) {
            peak = peak.max(acc.peak);
            if acc.hold_until.is_some_and(|t| t > now) {
                hold = hold.max(acc.hold_peak);
            }
            sum_sq += acc.sum_sq;
            n += 1;
            clipping |= acc.peak >= CLIP_LINEAR || acc.clip_until.is_some_and(|t| t > now);
        }
        let samples = n * self.frames;
        Level {
            peak_dbfs: linear_to_dbfs(peak),
            peak_hold_dbfs: linear_to_dbfs(hold.max(peak)),
            rms_dbfs: if samples == 0 {
                LEVEL_FLOOR_DBFS
            } else {
                linear_to_dbfs((sum_sq / samples as f64).sqrt())
            },
            clipping,
        }
    }

    /// Start a new window, latching clipping seen in the finished one for `CLIP_HOLD` (same for the peak hold).
    pub fn next_window(&mut self, now: std::time::Instant) {
        for acc in &mut self.channels {
            if acc.peak >= CLIP_LINEAR {
                acc.clip_until = Some(now + CLIP_HOLD);
            }
            // Peak hold: a new max restarts the hold; once expired it drops to this window's peak.
            if acc.peak >= acc.hold_peak || !acc.hold_until.is_some_and(|t| t > now) {
                acc.hold_peak = acc.peak;
                acc.hold_until = Some(now + CLIP_HOLD);
            }
            acc.peak = 0.0;
            acc.sum_sq = 0.0;
        }
        self.frames = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::AutoOr;
    use crate::pipewire::NodeState;

    fn encode_s24_le(val: i32) -> [u8; 3] {
        let b = val.to_le_bytes();
        [b[0], b[1], b[2]]
    }

    #[test]
    fn pcm_ring_buffer_keeps_newest_whole_frames_across_wrap() {
        // 1 kHz so 1 frame == 1 ms; S24 stereo = 6 bytes per frame, capacity 4 frames
        let spec = PcmSpec::new(1000, 2, SampleFormat::S24);
        let mut ring = PcmRingBuffer::new(spec, 4);
        let frames = |r: std::ops::Range<u8>| -> Vec<u8> { r.flat_map(|f| [f; 6]).collect() };
        let joined = |(a, b): (&[u8], &[u8])| [a, b].concat();

        assert_eq!(joined(ring.tail(10)), Vec::<u8>::new());
        ring.push(&frames(0..3));
        assert_eq!(joined(ring.tail(2)), frames(1..3));
        // partial trailing frame is dropped, write wraps past the end
        let mut chunk = frames(3..6);
        chunk.push(0xff);
        ring.push(&chunk);
        assert_eq!(joined(ring.tail(10)), frames(2..6));
        assert_eq!(joined(ring.tail(3)), frames(3..6));
        // chunk larger than capacity keeps only its newest frames
        ring.push(&frames(10..20));
        assert_eq!(joined(ring.tail(4)), frames(16..20));
        ring.clear();
        assert_eq!(joined(ring.tail(4)), Vec::<u8>::new());

        let mut f32_ring = PcmRingBuffer::new(PcmSpec::new(1000, 2, SampleFormat::F32), 0);
        f32_ring.push(&[1; 8]);
        assert_eq!(joined(f32_ring.tail(1)), Vec::<u8>::new());
    }

    #[test]
    fn pcm_ring_buffer_keeps_whole_frames_for_every_sample_format() {
        for format in [
            SampleFormat::S16,
            SampleFormat::S24,
            SampleFormat::S32,
            SampleFormat::F32,
        ] {
            // 1 kHz stereo, capacity 3 frames; chunks end mid-frame and wrap
            let spec = PcmSpec::new(1000, 2, format);
            let bpf = spec.bytes_per_frame();
            let mut ring = PcmRingBuffer::new(spec, 3);
            let frames = |r: std::ops::Range<u8>| -> Vec<u8> {
                r.flat_map(|f| std::iter::repeat_n(f, bpf)).collect()
            };
            for chunk in [frames(0..2), frames(2..4), frames(4..5)] {
                let mut partial = chunk.clone();
                partial.extend(std::iter::repeat_n(0xee, bpf - 1));
                ring.push(&partial);
                let (a, b) = ring.tail(10);
                assert_eq!((a.len() + b.len()) % bpf, 0, "{format}");
            }
            let (a, b) = ring.tail(10);
            assert_eq!([a, b].concat(), frames(2..5), "{format}");
        }
    }

    #[test]
    fn sample_format_parses_all_pw_dump_variants_and_maps_encoder_strings() {
        assert_eq!(
            SampleFormat::from_pw_dump_format("S16LE"),
            Some(SampleFormat::S16)
        );
        assert_eq!(
            SampleFormat::from_pw_dump_format("S16P"),
            Some(SampleFormat::S16)
        );
        assert_eq!(
            SampleFormat::from_pw_dump_format("S24LE"),
            Some(SampleFormat::S24)
        );
        assert_eq!(
            SampleFormat::from_pw_dump_format("S24_32LE"),
            Some(SampleFormat::S24)
        );
        assert_eq!(
            SampleFormat::from_pw_dump_format("S24P"),
            Some(SampleFormat::S24)
        );
        assert_eq!(
            SampleFormat::from_pw_dump_format("S32LE"),
            Some(SampleFormat::S32)
        );
        assert_eq!(
            SampleFormat::from_pw_dump_format("S32P"),
            Some(SampleFormat::S32)
        );
        assert_eq!(
            SampleFormat::from_pw_dump_format("F32LE"),
            Some(SampleFormat::F32)
        );
        assert_eq!(
            SampleFormat::from_pw_dump_format("F32P"),
            Some(SampleFormat::F32)
        );
        assert_eq!(SampleFormat::from_pw_dump_format("UNKNOWN"), None);

        assert_eq!(SampleFormat::S16.bytes_per_sample(), 2);
        assert_eq!(SampleFormat::S24.bytes_per_sample(), 3);
        assert_eq!(SampleFormat::S32.bytes_per_sample(), 4);
        assert_eq!(SampleFormat::F32.bytes_per_sample(), 4);

        assert_eq!(SampleFormat::S16.to_string(), "s16");
        assert_eq!(SampleFormat::S24.to_string(), "s24");
        assert_eq!(SampleFormat::S32.to_string(), "s32");
        assert_eq!(SampleFormat::F32.to_string(), "f32");

        assert_eq!(SampleFormat::S16.ffmpeg_format(), "s16le");
        assert_eq!(SampleFormat::S24.ffmpeg_format(), "s24le");
        assert_eq!(SampleFormat::S32.ffmpeg_format(), "s32le");
        assert_eq!(SampleFormat::F32.ffmpeg_format(), "f32le");

        assert_eq!(SampleFormat::S16.flac_bps(), Some(16));
        assert_eq!(SampleFormat::S24.flac_bps(), Some(24));
        assert_eq!(SampleFormat::S32.flac_bps(), Some(32));
        assert_eq!(SampleFormat::F32.flac_bps(), None);
    }

    #[test]
    fn pcm_buffer_enforces_frame_alignment_duration_and_truncation() {
        let spec = PcmSpec::new(48_000, 2, SampleFormat::S24);
        assert_eq!(spec.bytes_per_frame(), 6);

        // 10 frames = 60 bytes; pass 63 bytes (3 trailing partial bytes must be dropped)
        let mut buf = PcmBuffer::from_bytes(spec.clone(), vec![0u8; 63]);
        assert_eq!(buf.len_bytes(), 60);
        assert_eq!(buf.frames(), 10);

        // Push 1 second (48000 frames = 288000 bytes) + 5 trailing partial bytes
        buf.push_bytes(&vec![1u8; 288_005]);
        assert_eq!(buf.frames(), 48_010);
        assert_eq!(buf.duration_ms(), 1000);

        buf.truncate_frames(24_000);
        assert_eq!(buf.frames(), 24_000);
        assert_eq!(buf.duration_ms(), 500);
        assert_eq!(buf.len_bytes(), 24_000 * 6);
    }

    #[test]
    fn spooled_buffer_roundtrips_truncates_and_leaves_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let spec = PcmSpec::new(48_000, 2, SampleFormat::S24);
        let mut spool = PcmBuffer::new_spooled(spec.clone(), dir.path()).unwrap();
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);

        let chunk: Vec<u8> = (0..6 * 1000 + 5).map(|i| i as u8).collect();
        for _ in 0..300 {
            spool.push_bytes_capped(&chunk, 6); // RAM cap must not limit the spool
        }
        assert_eq!(spool.frames(), 300_000);
        assert!(!spool.is_full(6));

        spool.truncate_frames(1500);
        spool.push_bytes(&chunk[..6]);
        let mut expected = Vec::new();
        expected.extend_from_slice(&chunk[..6000]);
        expected.extend_from_slice(&chunk[..3000]);
        expected.extend_from_slice(&chunk[..6]);
        let src = spool.source();
        let mut buf = Vec::new();
        assert_eq!(
            src.chunk(0, src.len() as usize, &mut buf).unwrap(),
            &expected[..]
        );
        assert_eq!(
            src.slice(6, 12).chunk(0, 6, &mut buf).unwrap(),
            &expected[6..12]
        );

        spool.clear();
        assert!(spool.is_empty());
        assert!(spool.source().is_empty());
    }

    #[test]
    fn ram_buffer_spills_to_spool_past_threshold() {
        let dir = tempfile::tempdir().unwrap();
        let spec = PcmSpec::new(48_000, 2, SampleFormat::S16);
        let mut buf = PcmBuffer::with_spill(spec, 1000, dir.path().to_path_buf());
        let data: Vec<u8> = (0..4000u32).map(|i| i as u8).collect();
        buf.push_bytes(&data[..800]);
        assert!(!buf.is_spooled());
        buf.push_bytes(&data[800..]);
        assert!(buf.is_spooled());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        let mut out = Vec::new();
        assert_eq!(buf.source().chunk(0, 4000, &mut out).unwrap(), &data[..]);

        // Unusable dir: one failed attempt, audio stays in RAM.
        let file = dir.path().join("not-a-dir");
        std::fs::write(&file, b"").unwrap();
        let mut ram = PcmBuffer::with_spill(PcmSpec::new(48_000, 2, SampleFormat::S16), 4, file);
        ram.push_bytes(&data[..8]);
        ram.push_bytes(&data[8..16]);
        assert!(!ram.is_spooled());
        assert_eq!(ram.as_bytes(), &data[..16]);
    }

    #[test]
    fn trim_silence_source_on_spool_matches_ram_across_chunks() {
        let dir = tempfile::tempdir().unwrap();
        // 9-byte frames do not divide PCM_CHUNK_BYTES; ~2 s of silence on each side spans many chunks.
        let spec = PcmSpec::new(48_000, 3, SampleFormat::S24);
        let mut data = vec![0u8; 100_000 * 9];
        for b in &mut data[40_000 * 9..60_000 * 9] {
            *b = 0x40;
        }
        let mut spool = PcmBuffer::new_spooled(spec.clone(), dir.path()).unwrap();
        spool.push_bytes(&data);
        for max_trim_ms in [0, 100, 500, 1500, 5000] {
            let ram = trim_silence_bytes(&data, &spec, -60.0, max_trim_ms);
            let trimmed = trim_silence_source(spool.source(), &spec, -60.0, max_trim_ms).unwrap();
            let mut buf = Vec::new();
            assert_eq!(
                trimmed.chunk(0, trimmed.len() as usize, &mut buf).unwrap(),
                ram,
                "max_trim_ms={max_trim_ms}"
            );
        }
        assert_eq!(
            trim_silence_bytes(&data, &spec, -60.0, 5000),
            &data[40_000 * 9..60_000 * 9]
        );
    }

    #[test]
    fn trim_silence_frames_works_for_s16_s24_s32_and_f32() {
        // S16 stereo
        let mut s16_samples = vec![0i16; 200]; // 100 silent frames
        s16_samples.extend_from_slice(&[5000, -5000, 3000, -3000]); // 2 audible frames
        s16_samples.extend(vec![0i16; 200]); // 100 silent frames
        let s16_buf = PcmBuffer::from_i16_samples(44_100, 2, &s16_samples);
        let s16_trimmed = s16_buf.trim_silence_frames(-60.0, 1500);
        assert_eq!(s16_trimmed.len(), 2 * 4);
        assert_eq!(i16::from_le_bytes([s16_trimmed[0], s16_trimmed[1]]), 5000);
        assert_eq!(i16::from_le_bytes([s16_trimmed[2], s16_trimmed[3]]), -5000);

        // S24 stereo (including negative 24-bit values)
        let s24_spec = PcmSpec::new(96_000, 2, SampleFormat::S24);
        let mut s24_bytes = vec![0u8; 50 * 6];
        s24_bytes.extend_from_slice(&encode_s24_le(1_000_000));
        s24_bytes.extend_from_slice(&encode_s24_le(-1_000_000));
        s24_bytes.extend(vec![0u8; 50 * 6]);
        let s24_buf = PcmBuffer::from_bytes(s24_spec, s24_bytes);
        let s24_trimmed = s24_buf.trim_silence_frames(-60.0, 1500);
        assert_eq!(s24_trimmed.len(), 6);
        assert_eq!(&s24_trimmed[0..3], &encode_s24_le(1_000_000));
        assert_eq!(&s24_trimmed[3..6], &encode_s24_le(-1_000_000));

        // S32 stereo
        let s32_spec = PcmSpec::new(48_000, 2, SampleFormat::S32);
        let mut s32_bytes = vec![0u8; 40 * 8];
        s32_bytes.extend_from_slice(&500_000_000i32.to_le_bytes());
        s32_bytes.extend_from_slice(&(-500_000_000i32).to_le_bytes());
        s32_bytes.extend(vec![0u8; 40 * 8]);
        let s32_buf = PcmBuffer::from_bytes(s32_spec, s32_bytes);
        let s32_trimmed = s32_buf.trim_silence_frames(-60.0, 1500);
        assert_eq!(s32_trimmed.len(), 8);

        // F32 stereo
        let f32_spec = PcmSpec::new(48_000, 2, SampleFormat::F32);
        let mut f32_bytes = Vec::new();
        for _ in 0..30 {
            f32_bytes.extend_from_slice(&0.0001f32.to_le_bytes());
            f32_bytes.extend_from_slice(&(-0.0001f32).to_le_bytes());
        }
        f32_bytes.extend_from_slice(&0.25f32.to_le_bytes());
        f32_bytes.extend_from_slice(&(-0.25f32).to_le_bytes());
        for _ in 0..30 {
            f32_bytes.extend_from_slice(&0.0f32.to_le_bytes());
            f32_bytes.extend_from_slice(&0.0f32.to_le_bytes());
        }
        let f32_buf = PcmBuffer::from_bytes(f32_spec, f32_bytes);
        let f32_trimmed = f32_buf.trim_silence_frames(-60.0, 1500);
        assert_eq!(f32_trimmed.len(), 8);
        assert_eq!(
            f32::from_le_bytes(f32_trimmed[0..4].try_into().unwrap()),
            0.25
        );
    }

    #[test]
    fn negotiate_pcm_spec_respects_auto_f32_mapping_and_explicit_overrides() {
        let mut cfg = Config::default();
        let node = PipeWireNode {
            id: 10,
            serial: 100,
            node_name: "Player".to_string(),
            app_name: "Player".to_string(),
            binary_name: "player".to_string(),
            media_name: "Music".to_string(),
            media_class: "Stream/Output/Audio".to_string(),
            pid: None,
            state: NodeState::Running,
            native_rate: Some(96_000),
            native_channels: Some(2),
            native_format: Some("F32P".to_string()),
            channel_positions: vec!["FL".to_string(), "FR".to_string()],
            channel_volumes: vec![1.0, 1.0],
            mute: false,
        };

        // FLAC + auto + F32P -> S24 / 96 kHz / 2ch
        cfg.audio.format = OutputFormat::Flac;
        let flac_spec = negotiate_pcm_spec(&cfg, Some(&node), None);
        assert_eq!(flac_spec.sample_rate, 96_000);
        assert_eq!(flac_spec.channels, 2);
        assert_eq!(flac_spec.format, SampleFormat::S24);

        // WAV + auto + F32P -> F32 / 96 kHz / 2ch
        cfg.audio.format = OutputFormat::Wav;
        let wav_spec = negotiate_pcm_spec(&cfg, Some(&node), None);
        assert_eq!(wav_spec.format, SampleFormat::F32);

        // Explicit config values override auto
        cfg.stream.sample_rate = AutoOr::Value(44_100);
        cfg.stream.channels = AutoOr::Value(1);
        cfg.stream.bit_depth = BitDepthConfig::Bits16;
        let explicit_spec = negotiate_pcm_spec(&cfg, Some(&node), None);
        assert_eq!(explicit_spec.sample_rate, 44_100);
        assert_eq!(explicit_spec.channels, 1);
        assert_eq!(explicit_spec.format, SampleFormat::S16);
    }

    #[test]
    fn convert_f32le_to_s24le_clamps_and_preserves_mantissa() {
        let mut input = Vec::new();
        for sample in [0.0f32, 1.0, -1.0, 0.5, -0.5, 2.5, -2.5, f32::NAN] {
            input.extend_from_slice(&sample.to_le_bytes());
        }
        let converted = convert_f32le_to_s24le(&input);
        assert_eq!(converted.len(), 8 * 3);
        let decode_s24 = |idx: usize| -> i32 {
            let b = &converted[idx * 3..(idx + 1) * 3];
            let raw = (b[0] as i32) | ((b[1] as i32) << 8) | ((b[2] as i32) << 16);
            (raw << 8) >> 8
        };
        assert_eq!(decode_s24(0), 0);
        assert_eq!(decode_s24(1), 8_388_607);
        assert_eq!(decode_s24(2), -8_388_608);
        assert_eq!(decode_s24(3), 4_194_304);
        assert_eq!(decode_s24(4), -4_194_304);
        assert_eq!(decode_s24(5), 8_388_607);
        assert_eq!(decode_s24(6), -8_388_608);
        assert_eq!(decode_s24(7), 0);
    }

    #[test]
    fn pack_s32le_to_s24le_roundtrips_exact_s24_and_rounds_float_lsbs() {
        assert_eq!(SampleFormat::S16.pw_record_wire_format(), "s16");
        assert_eq!(SampleFormat::S24.pw_record_wire_format(), "s32");
        assert_eq!(SampleFormat::S32.pw_record_wire_format(), "s32");
        assert_eq!(SampleFormat::F32.pw_record_wire_format(), "f32");
        assert_eq!(SampleFormat::S16.pw_record_wire_bytes_per_sample(), 2);
        assert_eq!(SampleFormat::S24.pw_record_wire_bytes_per_sample(), 4);
        assert_eq!(SampleFormat::S32.pw_record_wire_bytes_per_sample(), 4);
        assert_eq!(SampleFormat::F32.pw_record_wire_bytes_per_sample(), 4);

        let exact_s24_values: [i32; 7] = [0, 1, -1, 123_456, -654_321, 8_388_607, -8_388_608];
        let mut s32_input = Vec::new();
        for &v in &exact_s24_values {
            s32_input.extend_from_slice(&(v << 8).to_le_bytes());
        }
        // Plus full-scale i32::MAX (0x7FFFFFFF -> must saturate to i24::MAX = 8_388_607 without wrap)
        s32_input.extend_from_slice(&i32::MAX.to_le_bytes());
        // Plus a real float-derived S32 sample with non-zero low byte (0x041bf3b0 -> rounds to 0x041bf4)
        s32_input.extend_from_slice(&0x041b_f3b0_i32.to_le_bytes());

        let packed = pack_s32le_to_s24le(&s32_input);
        assert_eq!(packed.len(), (exact_s24_values.len() + 2) * 3);

        let decode = |idx: usize| -> i32 {
            let b = &packed[idx * 3..idx * 3 + 3];
            let sign = if b[2] & 0x80 != 0 { 0xFF } else { 0x00 };
            i32::from_le_bytes([b[0], b[1], b[2], sign])
        };

        for (i, &expected) in exact_s24_values.iter().enumerate() {
            assert_eq!(
                decode(i),
                expected,
                "exact S24 sample {expected} must round-trip bit-for-bit"
            );
        }
        assert_eq!(decode(7), 8_388_607);
        assert_eq!(decode(8), 0x0004_1bf4);
    }

    fn make_pcm_frames(spec: &PcmSpec, frames: usize, normalized_amp: f64) -> Vec<u8> {
        let channels = spec.channels as usize;
        let mut out = Vec::with_capacity(frames * spec.bytes_per_frame());
        for frame_idx in 0..frames {
            let sign = if frame_idx % 2 == 0 { 1.0 } else { -1.0 };
            let val = sign * normalized_amp;
            for _ in 0..channels {
                match spec.format {
                    SampleFormat::S16 => {
                        let s = (val * 32_768.0).round().clamp(-32_768.0, 32_767.0) as i16;
                        out.extend_from_slice(&s.to_le_bytes());
                    }
                    SampleFormat::S24 => {
                        let s = (val * 8_388_608.0).round().clamp(-8_388_608.0, 8_388_607.0) as i32;
                        out.extend_from_slice(&encode_s24_le(s));
                    }
                    SampleFormat::S32 => {
                        let s = (val * 2_147_483_648.0)
                            .round()
                            .clamp(-2_147_483_648.0, 2_147_483_647.0)
                            as i32;
                        out.extend_from_slice(&s.to_le_bytes());
                    }
                    SampleFormat::F32 => {
                        out.extend_from_slice(&(val as f32).to_le_bytes());
                    }
                }
            }
        }
        out
    }

    #[test]
    fn silence_tracker_handles_zero_below_threshold_and_audible_across_all_formats() {
        for format in [
            SampleFormat::S16,
            SampleFormat::S24,
            SampleFormat::S32,
            SampleFormat::F32,
        ] {
            let spec = PcmSpec::new(48_000, 2, format);

            // 1. Digital zero (500 ms)
            let mut tracker = SilenceTracker::new(-80.0);
            assert!((tracker.threshold_linear - 1e-4).abs() < 1e-7);
            let zeros = vec![0u8; 24_000 * spec.bytes_per_frame()];
            tracker.analyze_chunk(&zeros, &spec);
            assert!(!tracker.ever_audible);
            assert_eq!(tracker.audible_ms, 0);
            assert_eq!(tracker.continuous_silence_ms, 500);
            assert_eq!(tracker.audible_ratio(), 0.0);

            // 2. Below-threshold dither/noise (-90 dBFS -> ~3.16e-5 < 1e-4)
            let quiet = make_pcm_frames(&spec, 24_000, 3.16e-5);
            tracker.analyze_chunk(&quiet, &spec);
            assert!(
                !tracker.ever_audible,
                "format={format:?} should stay silent"
            );
            assert_eq!(tracker.audible_ms, 0);
            assert_eq!(tracker.continuous_silence_ms, 1000);
            assert_eq!(tracker.audible_ratio(), 0.0);

            // 3. Audible signal (500 ms at -6 dBFS -> ~0.5 amplitude)
            let loud = make_pcm_frames(&spec, 24_000, 0.5);
            tracker.analyze_chunk(&loud, &spec);
            assert!(tracker.ever_audible, "format={format:?} must be audible");
            assert_eq!(tracker.audible_ms, 500);
            assert_eq!(tracker.continuous_silence_ms, 0);
            assert!((tracker.audible_ratio() - (1.0 / 3.0)).abs() < 1e-4);
        }
    }

    #[test]
    fn silence_tracker_tracks_mid_track_silence_and_resets_on_signal_return() {
        let spec = PcmSpec::new(48_000, 2, SampleFormat::F32);
        let mut tracker = SilenceTracker::new(-80.0);

        // 200 ms leading silence
        tracker.analyze_chunk(&make_pcm_frames(&spec, 9_600, 0.0), &spec);
        assert!(!tracker.ever_audible);
        assert_eq!(tracker.continuous_silence_ms, 200);

        // Non-finite F32 samples (NaN/Inf) are treated as silent
        let mut bad_f32 = Vec::new();
        for s in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY, f32::NAN] {
            bad_f32.extend_from_slice(&s.to_le_bytes());
        }
        tracker.analyze_chunk(&bad_f32, &spec);
        assert!(!tracker.ever_audible);

        // 500 ms audible
        tracker.analyze_chunk(&make_pcm_frames(&spec, 24_000, 0.25), &spec);
        assert!(tracker.ever_audible);
        assert_eq!(tracker.audible_ms, 500);
        assert_eq!(tracker.continuous_silence_ms, 0);

        // 1500 ms mid-track silence
        tracker.analyze_chunk(&make_pcm_frames(&spec, 72_000, 0.0), &spec);
        assert_eq!(tracker.continuous_silence_ms, 1500);

        // Signal returns for 300 ms -> continuous_silence resets
        tracker.analyze_chunk(&make_pcm_frames(&spec, 14_400, 0.1), &spec);
        assert_eq!(tracker.continuous_silence_ms, 0);
        assert_eq!(tracker.audible_ms, 800);

        // Another shorter 400 ms silence
        tracker.analyze_chunk(&make_pcm_frames(&spec, 19_200, 0.0), &spec);
        assert_eq!(tracker.continuous_silence_ms, 400);
        // Total = 200 + 500 + 1500 + 300 + 400 = 2900 ms (+ 2 bad frames); audible = 800 ms
        assert!((tracker.audible_ratio() - (800.0 / 2900.0)).abs() < 1e-4);

        tracker.reset();
        assert!(!tracker.ever_audible);
        assert_eq!(tracker.audible_ms, 0);
        assert_eq!(tracker.continuous_silence_ms, 0);
        assert_eq!(tracker.audible_ratio(), 0.0);
    }

    #[test]
    fn silence_tracker_fractional_chunks_avoid_integer_truncation_drift() {
        // 44.1 kHz with 256-frame chunks (~5.80499 ms each):
        // Naive per-chunk integer ms truncation would drop 0.805 ms/chunk (~14% error!).
        // 441 chunks * 256 frames = 112_896 frames = 2560 ms exact.
        let spec = PcmSpec::new(44_100, 2, SampleFormat::S16);
        let mut tracker = SilenceTracker::new(-80.0);
        let silent_chunk = vec![0u8; 256 * spec.bytes_per_frame()];
        for _ in 0..441 {
            tracker.analyze_chunk(&silent_chunk, &spec);
        }
        assert_eq!(tracker.continuous_silence_ms, 2560);

        let loud_chunk = make_pcm_frames(&spec, 256, 0.25);
        for _ in 0..441 {
            tracker.analyze_chunk(&loud_chunk, &spec);
        }
        assert_eq!(tracker.audible_ms, 2560);
        assert_eq!(tracker.continuous_silence_ms, 0);
        assert!((tracker.audible_ratio() - 0.5).abs() < 1e-6);
    }

    #[test]
    fn silence_tracker_sanitizes_invalid_and_extreme_threshold_db() {
        let default_linear = db_to_linear(DEFAULT_SILENCE_THRESHOLD_DB);
        assert!((default_linear - 1e-4).abs() < 1e-7);

        // NaN, 0.0, positive values, and +inf fall back to the safe -80.0 dBFS default
        for invalid_db in [f32::NAN, 0.0, 6.0, f32::INFINITY] {
            let tracker = SilenceTracker::new(invalid_db);
            assert!(
                (tracker.threshold_linear - default_linear).abs() < 1e-7,
                "invalid threshold_db={invalid_db:?} should fall back to default"
            );
        }

        // -inf dBFS is valid (0.0 linear): only exact digital zero is silent, smallest non-zero sample is audible
        let mut neg_inf = SilenceTracker::new(f32::NEG_INFINITY);
        assert_eq!(neg_inf.threshold_linear, 0.0);
        let spec = PcmSpec::new(48_000, 2, SampleFormat::S16);
        let zeros = vec![0u8; 480 * spec.bytes_per_frame()];
        neg_inf.analyze_chunk(&zeros, &spec);
        assert!(!neg_inf.ever_audible);

        let tiny = PcmBuffer::from_i16_samples(48_000, 2, &[1, 0, 0, -1]);
        neg_inf.analyze_chunk(tiny.as_bytes(), &spec);
        assert!(neg_inf.ever_audible);
    }

    #[test]
    fn negotiate_multi_pcm_spec_picks_highest_rate_and_bit_depth_and_aux_positions() {
        let mut cfg = Config::default();
        cfg.audio.format = OutputFormat::Flac;

        let sink = PipeWireNode {
            id: 1,
            serial: 10,
            node_name: "sink".to_string(),
            app_name: "System Output".to_string(),
            binary_name: String::new(),
            media_name: String::new(),
            media_class: "Audio/Sink".to_string(),
            pid: None,
            state: NodeState::Running,
            native_rate: Some(48_000),
            native_channels: Some(2),
            native_format: Some("S16LE".to_string()),
            channel_positions: vec!["FL".to_string(), "FR".to_string()],
            channel_volumes: vec![1.0, 1.0],
            mute: false,
        };
        let mic = PipeWireNode {
            id: 2,
            serial: 20,
            node_name: "mic".to_string(),
            app_name: "USB Mic".to_string(),
            binary_name: String::new(),
            media_name: String::new(),
            media_class: "Audio/Source".to_string(),
            pid: None,
            state: NodeState::Running,
            native_rate: Some(96_000),
            native_channels: Some(1),
            native_format: Some("F32P".to_string()),
            channel_positions: vec!["MONO".to_string()],
            channel_volumes: vec![1.0],
            mute: false,
        };

        // FLAC + Auto: 96 kHz (highest), 3ch, F32 -> S24, AUX0..AUX2
        let flac_spec = negotiate_multi_pcm_spec(
            &cfg,
            &[&sink, &mic],
            3,
            MultiStreamLayout::SeparateChannels,
            None,
        );
        assert_eq!(flac_spec.sample_rate, 96_000);
        assert_eq!(flac_spec.channels, 3);
        assert_eq!(flac_spec.format, SampleFormat::S24);
        assert_eq!(flac_spec.channel_positions, vec!["AUX0", "AUX1", "AUX2"]);

        // WAV + Auto: keeps F32
        cfg.audio.format = OutputFormat::Wav;
        let wav_spec = negotiate_multi_pcm_spec(
            &cfg,
            &[&sink, &mic],
            3,
            MultiStreamLayout::SeparateChannels,
            None,
        );
        assert_eq!(wav_spec.format, SampleFormat::F32);

        // WAV + MultiTrack (.mka FLAC): maps F32 -> S24 for FLAC tracks
        let mka_spec =
            negotiate_multi_pcm_spec(&cfg, &[&sink, &mic], 3, MultiStreamLayout::MultiTrack, None);
        assert_eq!(mka_spec.format, SampleFormat::S24);
    }

    #[test]
    fn mixdown_to_stereo_pans_mono_center_and_prevents_clipping_across_formats() {
        let sources = vec![
            ChannelSource {
                target: "sink".to_string(),
                node_id: 1,
                serial: 10,
                display_name: "System Output".to_string(),
                media_class: "Audio/Sink".to_string(),
                channel_indices: vec![0, 1],
                channel_names: vec!["FL".to_string(), "FR".to_string()],
            },
            ChannelSource {
                target: "mic".to_string(),
                node_id: 2,
                serial: 20,
                display_name: "USB Mic".to_string(),
                media_class: "Audio/Source".to_string(),
                channel_indices: vec![2],
                channel_names: vec!["MONO".to_string()],
            },
        ];

        // S16: 2 frames
        // Frame 0: sink FL=30000, sink FR=0, mic MONO=30000 -> L = (30000+30000)/2 = 30000, R = (0+30000)/2 = 15000
        // Frame 1: full-scale all channels (+32767, -32768, +32767) -> no wrap/clipping
        let s16_spec = PcmSpec {
            sample_rate: 48_000,
            channels: 3,
            format: SampleFormat::S16,
            channel_positions: vec!["AUX0".into(), "AUX1".into(), "AUX2".into()],
        };
        let mut s16_in = Vec::new();
        for s in [30_000i16, 0, 30_000, i16::MAX, i16::MIN, i16::MAX] {
            s16_in.extend_from_slice(&s.to_le_bytes());
        }
        let (s16_out, out_spec) = mixdown_to_stereo(&s16_in, &s16_spec, &sources);
        assert_eq!(out_spec.channels, 2);
        assert_eq!(out_spec.channel_positions, vec!["FL", "FR"]);
        assert_eq!(s16_out.len(), 2 * 4);
        let l0 = i16::from_le_bytes([s16_out[0], s16_out[1]]);
        let r0 = i16::from_le_bytes([s16_out[2], s16_out[3]]);
        let l1 = i16::from_le_bytes([s16_out[4], s16_out[5]]);
        let r1 = i16::from_le_bytes([s16_out[6], s16_out[7]]);
        assert!((l0 - 30_000).abs() <= 1, "l0={l0}");
        assert!((r0 - 15_000).abs() <= 1, "r0={r0}");
        assert!(
            l1 >= 32_766,
            "l1 should be near +full scale without overflow: {l1}"
        );
        assert!(r1.abs() <= 2, "r1 cancels -1.0 and +1.0 to ~0: {r1}");

        // F32: full-scale sources stay strictly within [-1.0, 1.0]
        let f32_spec = PcmSpec {
            sample_rate: 48_000,
            channels: 3,
            format: SampleFormat::F32,
            channel_positions: vec!["AUX0".into(), "AUX1".into(), "AUX2".into()],
        };
        let mut f32_in = Vec::new();
        for s in [1.0f32, -1.0, 1.0] {
            f32_in.extend_from_slice(&s.to_le_bytes());
        }
        let (f32_out, _) = mixdown_to_stereo(&f32_in, &f32_spec, &sources);
        let fl = f32::from_le_bytes(f32_out[0..4].try_into().unwrap());
        let fr = f32::from_le_bytes(f32_out[4..8].try_into().unwrap());
        assert!((fl - 1.0).abs() < 1e-6);
        assert!(fr.abs() < 1e-6);

        // S24 & S32 roundtrip without panics or out-of-range
        let s24_spec = PcmSpec {
            sample_rate: 48_000,
            channels: 3,
            format: SampleFormat::S24,
            channel_positions: vec!["AUX0".into(), "AUX1".into(), "AUX2".into()],
        };
        let mut s24_in = Vec::new();
        s24_in.extend_from_slice(&encode_s24_le(4_000_000));
        s24_in.extend_from_slice(&encode_s24_le(0));
        s24_in.extend_from_slice(&encode_s24_le(4_000_000));
        let (s24_out, _) = mixdown_to_stereo(&s24_in, &s24_spec, &sources);
        assert_eq!(s24_out.len(), 6);

        let s32_spec = PcmSpec {
            sample_rate: 48_000,
            channels: 3,
            format: SampleFormat::S32,
            channel_positions: vec!["AUX0".into(), "AUX1".into(), "AUX2".into()],
        };
        let mut s32_in = Vec::new();
        for s in [1_000_000_000i32, 0, 1_000_000_000] {
            s32_in.extend_from_slice(&s.to_le_bytes());
        }
        let (s32_out, _) = mixdown_to_stereo(&s32_in, &s32_spec, &sources);
        assert_eq!(s32_out.len(), 8);
        let s32_l = i32::from_le_bytes(s32_out[0..4].try_into().unwrap());
        let s32_r = i32::from_le_bytes(s32_out[4..8].try_into().unwrap());
        assert!((s32_l - 1_000_000_000).abs() <= 2);
        assert!((s32_r - 500_000_000).abs() <= 2);
    }

    #[test]
    fn trim_silence_bytes_sanitizes_invalid_thresholds() {
        let spec = PcmSpec::new(1000, 1, SampleFormat::S16);
        let mut samples = vec![0i16; 10];
        samples.extend(vec![1000i16; 20]);
        samples.extend(vec![0i16; 10]);
        let pcm = PcmBuffer::from_i16_samples(1000, 1, &samples);

        for invalid_db in [f32::NAN, 0.0, 6.0, f32::INFINITY] {
            let trimmed = trim_silence_bytes(pcm.as_bytes(), &spec, invalid_db, 5000);
            assert_eq!(
                trimmed.len(),
                20 * spec.bytes_per_frame(),
                "threshold {invalid_db:?} should sanitize to default and preserve audible frames"
            );
        }
    }

    #[test]
    fn level_meter_computes_peak_rms_and_clipping_across_formats() {
        let now = std::time::Instant::now();
        let close = |a: f32, b: f32| (a - b).abs() < 0.05;

        // S16 stereo: ch0 square wave at -6 dBFS (peak == rms), ch1 digital silence.
        let half = 16_384i16;
        let samples: Vec<i16> = (0..200)
            .flat_map(|i| [if i % 2 == 0 { half } else { -half }, 0])
            .collect();
        let s16 = PcmBuffer::from_i16_samples(48_000, 2, &samples);
        let mut meter = LevelMeter::default();
        meter.analyze_chunk(s16.as_bytes(), &s16.spec);
        let ch0 = meter.level([0], now);
        assert!(
            close(ch0.peak_dbfs, -6.02) && close(ch0.rms_dbfs, -6.02),
            "{ch0:?}"
        );
        assert!(!ch0.clipping);
        assert_eq!(meter.level([1], now), Level::IDLE);
        // Combined RMS halves the power (-3 dB) when one of two channels is silent.
        assert!(close(meter.level(0..2, now).rms_dbfs, -9.03));

        // Full-scale S16 negative hit clips and the latch outlives the window.
        let clip = PcmBuffer::from_i16_samples(48_000, 2, &[i16::MIN, 0]);
        meter.analyze_chunk(clip.as_bytes(), &clip.spec);
        assert!(meter.level([0], now).clipping);
        meter.next_window(now);
        assert!(meter.level([0], now).clipping);
        assert_eq!(meter.level([0], now).peak_dbfs, LEVEL_FLOOR_DBFS);
        assert!(
            !meter
                .level([0], now + std::time::Duration::from_secs(2))
                .clipping
        );

        // F32 sine at 0 dBFS: peak 0, rms -3.01; channel-count change resets the meter.
        let sine: Vec<u8> = (0..480)
            .flat_map(|i| ((i as f32 / 48.0 * std::f32::consts::TAU).sin()).to_le_bytes())
            .collect();
        let f32_spec = PcmSpec::new(48_000, 1, SampleFormat::F32);
        meter.analyze_chunk(&sine, &f32_spec);
        assert_eq!(meter.channel_count(), 1);
        let l = meter.level([0], now);
        assert!(
            close(l.peak_dbfs, 0.0) && close(l.rms_dbfs, -3.01) && l.clipping,
            "{l:?}"
        );

        // S24 / S32 at -20 dBFS (0.1 full scale), no clipping.
        let s24: Vec<u8> = encode_s24_le(838_861).to_vec();
        let mut m24 = LevelMeter::default();
        m24.analyze_chunk(&s24, &PcmSpec::new(48_000, 1, SampleFormat::S24));
        let l = m24.level([0], now);
        assert!(close(l.peak_dbfs, -20.0) && !l.clipping, "{l:?}");
        let s32 = (-214_748_365i32).to_le_bytes();
        let mut m32 = LevelMeter::default();
        m32.analyze_chunk(&s32, &PcmSpec::new(48_000, 1, SampleFormat::S32));
        assert!(close(m32.level([0], now).rms_dbfs, -20.0));
    }

    #[test]
    fn level_meter_sine_peak_and_rms_for_all_formats() {
        let now = std::time::Instant::now();
        for format in [
            SampleFormat::S16,
            SampleFormat::S24,
            SampleFormat::S32,
            SampleFormat::F32,
        ] {
            for db in [0.0_f32, -6.0, -20.0] {
                let amp = 10f64.powf(db as f64 / 20.0);
                // 10 full cycles, period 48 frames: hits +-amp exactly.
                let bytes: Vec<u8> = (0..480)
                    .flat_map(|i| {
                        let v = amp * (i as f64 / 48.0 * std::f64::consts::TAU).sin();
                        match format {
                            SampleFormat::S16 => {
                                ((v * 32_767.0).round() as i16).to_le_bytes().to_vec()
                            }
                            SampleFormat::S24 => {
                                encode_s24_le((v * 8_388_607.0).round() as i32).to_vec()
                            }
                            SampleFormat::S32 => ((v * 2_147_483_647.0).round() as i32)
                                .to_le_bytes()
                                .to_vec(),
                            SampleFormat::F32 => (v as f32).to_le_bytes().to_vec(),
                        }
                    })
                    .collect();
                let mut meter = LevelMeter::default();
                meter.analyze_chunk(&bytes, &PcmSpec::new(48_000, 1, format));
                let l = meter.level([0], now);
                assert!(
                    (l.peak_dbfs - db).abs() < 0.05 && (l.rms_dbfs - (db - 3.01)).abs() < 0.05,
                    "{format:?} {db}: {l:?}"
                );
            }
        }
    }

    #[test]
    fn level_meter_peak_hold_decays_after_hold_time() {
        let t0 = std::time::Instant::now();
        let ms = std::time::Duration::from_millis;
        let loud = PcmBuffer::from_i16_samples(48_000, 1, &[16_384]); // -6 dBFS
        let quiet = PcmBuffer::from_i16_samples(48_000, 1, &[1_638]); // -26 dBFS
        let mut meter = LevelMeter::default();
        meter.analyze_chunk(loud.as_bytes(), &loud.spec);
        meter.next_window(t0);
        meter.analyze_chunk(quiet.as_bytes(), &quiet.spec);
        // Within the hold: hold stays at the loud peak while the peak shows the quiet one.
        let l = meter.level([0], t0 + ms(1000));
        assert!((l.peak_hold_dbfs + 6.02).abs() < 0.05, "{l:?}");
        assert!((l.peak_dbfs + 26.0).abs() < 0.1, "{l:?}");
        // After the hold: drops to the current peak.
        let l = meter.level([0], t0 + ms(1600));
        assert_eq!(l.peak_hold_dbfs, l.peak_dbfs);
        // Expired hold restarts at the window peak, then a louder window replaces it.
        meter.next_window(t0 + ms(1600));
        let l = meter.level([0], t0 + ms(1700));
        assert!((l.peak_hold_dbfs + 26.0).abs() < 0.1, "{l:?}");
        assert_eq!(l.peak_dbfs, LEVEL_FLOOR_DBFS);
        // Channel-count change drops both latches.
        let clip = PcmBuffer::from_i16_samples(48_000, 1, &[i16::MAX]);
        meter.analyze_chunk(clip.as_bytes(), &clip.spec);
        meter.next_window(t0 + ms(1700));
        let stereo = PcmBuffer::from_i16_samples(48_000, 2, &[0, 0]);
        meter.analyze_chunk(stereo.as_bytes(), &stereo.spec);
        assert_eq!(meter.level(0..2, t0 + ms(1800)), Level::IDLE);
    }
}

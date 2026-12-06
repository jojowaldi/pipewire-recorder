//! `pipewire-recorder split`: per-source stems or a stereo mixdown from multi-channel
//! (`STREAM_LAYOUT`-tagged FLAC/WAV) and multi-track (`.mka`) recordings, via ffprobe + ffmpeg.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result};
use serde_json::Value;
use tracing::warn;

use crate::config::OutputFormat;
use crate::index::{next_free_path, sanitize_component};
use crate::tagger::{check_tool_in_path, lossy_codec_args};

#[derive(Debug)]
pub struct SplitOptions {
    pub input: PathBuf,
    pub output_dir: Option<PathBuf>,
    pub format: Option<OutputFormat>,
    pub bitrate_kbps: u32,
    pub mixdown: bool,
    pub dry_run: bool,
    pub force: bool,
    /// No progress lines on stdout (the daemon's stdout is the IPC NDJSON stream).
    pub quiet: bool,
}

/// One recorded source: its channel indices in the (merged) input channel order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Source {
    pub name: String,
    pub channels: Vec<u16>,
}

/// Sample depth of the input, so lossless outputs keep it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Depth {
    S16,
    S24,
    S32,
    Float,
}

struct Probe {
    /// One audio stream per source (`.mka`) instead of channel groups in one stream.
    multitrack: bool,
    /// Sources came from a valid `STREAM_LAYOUT` tag or `.mka` tracks, not the per-channel fallback.
    tagged: bool,
    sources: Vec<Source>,
    /// ffprobe `codec_name` of each audio stream, in stream order.
    codecs: Vec<String>,
    /// `(depth, sample_rate)` of each audio stream, in stream order.
    stream_formats: Vec<(Depth, u32)>,
    total_channels: u16,
    sample_rate: u32,
    depth: Depth,
    tags: Vec<(String, String)>,
    /// Tags were read from `streams[0].tags` (Ogg/Opus) rather than container `format.tags`.
    tags_from_stream: bool,
}

/// Parse `0-1:System Output (FL,FR);2:USB Microphone (MONO)` into sources. `None` when the
/// tag is malformed or does not cover exactly the file's channels (no channel silently dropped).
pub fn parse_stream_layout(layout: &str, channels: u16) -> Option<Vec<Source>> {
    let mut sources = Vec::new();
    for entry in layout.split(';').map(str::trim).filter(|e| !e.is_empty()) {
        let (range, rest) = entry.split_once(':')?;
        let indices: Vec<u16> = if let Some((a, b)) = range.split_once('-') {
            let (a, b) = (a.trim().parse::<u16>().ok()?, b.trim().parse::<u16>().ok()?);
            if a > b {
                return None;
            }
            (a..=b).collect()
        } else {
            range
                .split(',')
                .map(|c| c.trim().parse::<u16>().ok())
                .collect::<Option<_>>()?
        };
        if indices.is_empty() || indices.iter().any(|&c| c >= channels) {
            return None;
        }
        let rest = rest.trim();
        let name = match rest.rfind(" (") {
            Some(i) if rest.ends_with(')') => &rest[..i],
            _ => rest,
        };
        sources.push(Source {
            name: name.trim().to_string(),
            channels: indices,
        });
    }
    let mut covered: Vec<u16> = sources.iter().flat_map(|s| s.channels.clone()).collect();
    covered.sort_unstable();
    covered.dedup();
    (covered.len() == usize::from(channels)).then_some(sources)
}

/// `STREAM_LAYOUT` from a dedicated tag (FLAC/MKA) or a `KEY=value | ...` comment (WAV ICMT).
fn find_stream_layout(tags: &[(String, String)]) -> Option<&str> {
    tags.iter().find_map(|(k, v)| {
        if k.eq_ignore_ascii_case("STREAM_LAYOUT") {
            return Some(v.as_str());
        }
        v.split(" | ")
            .find_map(|p| p.strip_prefix("STREAM_LAYOUT="))
    })
}

/// Channel-layout and ReplayGain tags, which no longer describe a stem or mixdown.
fn is_stale_tag_part(s: &str) -> bool {
    let key = s.split('=').next().unwrap_or_default().to_ascii_uppercase();
    key == "STREAM_LAYOUT"
        || key.starts_with("REPLAYGAIN_")
        || (key.starts_with("CHANNEL_") && key.ends_with("_SOURCE"))
}

/// `-metadata` overrides that drop the stale tags (see `is_stale_tag_part`).
fn strip_layout_tag_args(tags: &[(String, String)]) -> Vec<String> {
    let mut args = Vec::new();
    for (k, v) in tags {
        let new_val = if is_stale_tag_part(k) {
            String::new()
        } else if v.split(" | ").any(is_stale_tag_part) {
            v.split(" | ")
                .filter(|p| !is_stale_tag_part(p))
                .collect::<Vec<_>>()
                .join(" | ")
        } else {
            continue;
        };
        args.push("-metadata".to_string());
        args.push(format!("{k}={new_val}"));
    }
    args
}

/// Prepend `./` to bare relative paths so ffmpeg/ffprobe never parse a leading `-` as an
/// option or a colon in the first segment (`2026:12/a.flac`) as a URL protocol.
fn safe_ffmpeg_path(path: &Path) -> std::borrow::Cow<'_, Path> {
    if matches!(
        path.components().next(),
        Some(std::path::Component::Normal(_))
    ) {
        std::borrow::Cow::Owned(Path::new(".").join(path))
    } else {
        std::borrow::Cow::Borrowed(path)
    }
}

fn stream_format(stream: &Value) -> (Depth, u32) {
    let int_field = |key: &str| -> u64 {
        match stream.get(key) {
            Some(Value::String(s)) => s.parse().unwrap_or(0),
            Some(v) => v.as_u64().unwrap_or(0),
            None => 0,
        }
    };
    let sample_fmt = stream
        .get("sample_fmt")
        .and_then(Value::as_str)
        .unwrap_or("");
    let depth = if sample_fmt.starts_with("flt") || sample_fmt.starts_with("dbl") {
        Depth::Float
    } else if sample_fmt.starts_with("s32") || sample_fmt.starts_with("s64") {
        let bits = match int_field("bits_per_raw_sample") {
            0 => int_field("bits_per_sample"),
            b => b,
        };
        if (1..=24).contains(&bits) {
            Depth::S24
        } else {
            Depth::S32
        }
    } else {
        Depth::S16
    };
    (depth, int_field("sample_rate") as u32)
}

fn probe(input: &Path) -> Result<Probe> {
    let out = Command::new("ffprobe")
        .args([
            "-v",
            "error",
            "-print_format",
            "json",
            "-show_format",
            "-show_streams",
        ])
        .arg(safe_ffmpeg_path(input).as_ref())
        .output()
        .context("failed to spawn ffprobe")?;
    if !out.status.success() {
        anyhow::bail!(
            "ffprobe failed on {}: {}",
            input.display(),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    let json: Value = serde_json::from_slice(&out.stdout).context("invalid ffprobe JSON")?;
    let tag_list = |v: &Value| -> Vec<(String, String)> {
        v.get("tags")
            .and_then(Value::as_object)
            .map(|m| {
                m.iter()
                    .filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_string())))
                    .collect()
            })
            .unwrap_or_default()
    };
    let streams: Vec<&Value> = json
        .get("streams")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter(|s| s.get("codec_type").and_then(Value::as_str) == Some("audio"))
                .collect()
        })
        .unwrap_or_default();
    let first = *streams
        .first()
        .with_context(|| format!("{} has no audio stream", input.display()))?;
    let channels_of = |s: &Value| s.get("channels").and_then(Value::as_u64).unwrap_or(0) as u16;
    let stream_formats: Vec<(Depth, u32)> = streams.iter().map(|s| stream_format(s)).collect();
    let depth = stream_formats
        .iter()
        .map(|(d, _)| *d)
        .max()
        .unwrap_or(Depth::S16);
    let sample_rate = stream_formats.iter().map(|(_, r)| *r).max().unwrap_or(0);
    let format_tags = json.get("format").map(tag_list).unwrap_or_default();
    let (tags, tags_from_stream) = if streams.len() == 1 && format_tags.is_empty() {
        let stream_tags = tag_list(first);
        let from_stream = !stream_tags.is_empty();
        (stream_tags, from_stream)
    } else {
        (format_tags, false)
    };
    let codecs = streams
        .iter()
        .map(|s| {
            s.get("codec_name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string()
        })
        .collect();

    let multitrack = streams.len() > 1;
    let mut tagged = multitrack;
    let mut sources = Vec::new();
    let mut total_channels = 0u16;
    if multitrack {
        for (i, s) in streams.iter().enumerate() {
            let n = channels_of(s).max(1);
            let title = tag_list(s)
                .into_iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("title"))
                .map(|(_, v)| v)
                .filter(|v| !v.trim().is_empty())
                .unwrap_or_else(|| format!("Track {}", i + 1));
            sources.push(Source {
                name: title,
                channels: (total_channels..total_channels + n).collect(),
            });
            total_channels += n;
        }
    } else {
        total_channels = channels_of(first).max(1);
        let layout = find_stream_layout(&tags);
        let parsed = layout.and_then(|l| parse_stream_layout(l, total_channels));
        if let (Some(l), None) = (layout, &parsed) {
            warn!(
                "ignoring STREAM_LAYOUT {l:?} that does not match the file's {total_channels} channel(s)"
            );
        }
        tagged = parsed.is_some();
        sources = parsed.unwrap_or_else(|| {
            // No (valid) layout tag: one mono file per channel.
            (0..total_channels)
                .map(|c| Source {
                    name: format!("ch{}", c + 1),
                    channels: vec![c],
                })
                .collect()
        });
    }
    Ok(Probe {
        multitrack,
        tagged,
        sources,
        codecs,
        stream_formats,
        total_channels,
        sample_rate,
        depth,
        tags,
        tags_from_stream,
    })
}

fn pan_layout(channels: usize) -> String {
    match channels {
        1 => "mono".to_string(),
        2 => "stereo".to_string(),
        n @ 3..=8 => format!("{n}c"),
        n => format!("{n}C"),
    }
}

/// Stereo `pan` expression summing every source (like `amix normalize=0`): mono sources go to
/// both sides, multi-channel sources send even-position channels left and odd ones right.
pub fn mixdown_pan(sources: &[Source]) -> String {
    let (mut left, mut right) = (Vec::new(), Vec::new());
    for src in sources {
        if let [only] = src.channels[..] {
            left.push(format!("c{only}"));
            right.push(format!("c{only}"));
            continue;
        }
        let side = |parity: usize| -> Vec<u16> {
            src.channels
                .iter()
                .enumerate()
                .filter(|(i, _)| i % 2 == parity)
                .map(|(_, &c)| c)
                .collect()
        };
        for (out, chans) in [(&mut left, side(0)), (&mut right, side(1))] {
            let gain = 1.0 / chans.len() as f64;
            for c in chans {
                out.push(if gain == 1.0 {
                    format!("c{c}")
                } else {
                    format!("{gain}*c{c}")
                });
            }
        }
    }
    format!("pan=stereo|c0={}|c1={}", left.join("+"), right.join("+"))
}

fn codec_args(
    format: OutputFormat,
    depth: Depth,
    channels: u16,
    rate: u32,
    kbps: u32,
) -> Vec<String> {
    let v = |a: &[&str]| a.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    match (format, depth) {
        (OutputFormat::Flac, Depth::S16) => v(&["-c:a", "flac", "-sample_fmt", "s16"]),
        (OutputFormat::Flac, Depth::S32) => v(&[
            "-c:a",
            "flac",
            "-sample_fmt",
            "s32",
            "-strict",
            "experimental",
        ]),
        // FLAC has no float; 24-bit matches what the recorder writes for float captures.
        (OutputFormat::Flac, Depth::S24 | Depth::Float) => v(&[
            "-c:a",
            "flac",
            "-sample_fmt",
            "s32",
            "-bits_per_raw_sample",
            "24",
        ]),
        (OutputFormat::Wav, Depth::S16) => v(&["-c:a", "pcm_s16le"]),
        (OutputFormat::Wav, Depth::S24) => v(&["-c:a", "pcm_s24le"]),
        (OutputFormat::Wav, Depth::S32) => v(&["-c:a", "pcm_s32le"]),
        (OutputFormat::Wav, Depth::Float) => v(&["-c:a", "pcm_f32le"]),
        _ => lossy_codec_args(format, channels, rate, kbps),
    }
}

struct Job {
    label: String,
    output: PathBuf,
    /// ffmpeg arguments between the input and the output file.
    args: Vec<String>,
}

fn plan_jobs(opts: &SplitOptions, p: &Probe, format: OutputFormat) -> Vec<Job> {
    let out_dir = match &opts.output_dir {
        Some(d) => d.clone(),
        None => match opts.input.parent() {
            Some(d) if !d.as_os_str().is_empty() => d.to_path_buf(),
            _ => PathBuf::from("."),
        },
    };
    let stem = opts
        .input
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "recording".to_string());
    let meta_src = if p.tags_from_stream { "0:s:a:0" } else { "0" };
    // `copy`: stream copy instead of encoding (an `.mka` track already in the target lossless codec).
    let common = |channels: u16, depth: Depth, rate: u32, copy: bool| {
        let mut a = vec![
            "-map_metadata".to_string(),
            meta_src.to_string(),
            // Drop per-stream tags (an .mka track title would replace the recording's title).
            "-map_metadata:s:a".to_string(),
            "-1".to_string(),
        ];
        a.extend(strip_layout_tag_args(&p.tags));
        if copy {
            a.extend(["-c:a".to_string(), "copy".to_string()]);
        } else {
            a.extend(codec_args(format, depth, channels, rate, opts.bitrate_kbps));
        }
        a
    };

    let mut planned: Vec<(String, Vec<String>, u16, Depth, u32, bool)> = Vec::new();
    if opts.mixdown {
        let inputs = if p.multitrack {
            let labels: String = (0..p.sources.len()).map(|i| format!("[0:a:{i}]")).collect();
            format!("{labels}amerge=inputs={},", p.sources.len())
        } else {
            "[0:a:0]".to_string()
        };
        // Untagged file: keep its own stereo image instead of summing per-channel "sources".
        let whole = [Source {
            name: String::new(),
            channels: (0..p.total_channels).collect(),
        }];
        let sources = if p.tagged { &p.sources[..] } else { &whole };
        planned.push((
            "Mixdown".to_string(),
            vec![
                "-filter_complex".to_string(),
                format!("{inputs}{}[o]", mixdown_pan(sources)),
                "-map".to_string(),
                "[o]".to_string(),
            ],
            2,
            p.depth,
            p.sample_rate,
            false,
        ));
    } else {
        for (i, src) in p.sources.iter().enumerate() {
            let n = src.channels.len();
            let args = if p.multitrack {
                vec!["-map".to_string(), format!("0:a:{i}")]
            } else {
                let map: Vec<String> = src
                    .channels
                    .iter()
                    .enumerate()
                    .map(|(o, c)| format!("c{o}=c{c}"))
                    .collect();
                vec![
                    "-filter_complex".to_string(),
                    format!("[0:a:0]pan={}|{}[o]", pan_layout(n), map.join("|")),
                    "-map".to_string(),
                    "[o]".to_string(),
                ]
            };
            let label = if src.name.is_empty() {
                format!("ch{}", src.channels[0] + 1)
            } else {
                src.name.clone()
            };
            let (depth, rate) = p
                .stream_formats
                .get(i)
                .copied()
                .unwrap_or((p.depth, p.sample_rate));
            let copy = p.multitrack
                && matches!(format, OutputFormat::Flac | OutputFormat::Wav)
                && p.codecs.get(i).is_some_and(|c| {
                    !c.is_empty()
                        && codec_args(format, depth, n as u16, rate, opts.bitrate_kbps)
                            .get(1)
                            .is_some_and(|enc| enc == c)
                });
            planned.push((label, args, n as u16, depth, rate, copy));
        }
    }

    let mut reserved = HashSet::new();
    let mut jobs = Vec::new();
    for (label, mut args, channels, depth, rate, copy) in planned {
        let base = out_dir.join(format!(
            "{}.{}",
            sanitize_component(&format!("{stem} - {label}")),
            format.extension()
        ));
        let output = if opts.force && !reserved.contains(&base) && !same_file(&base, &opts.input) {
            base
        } else {
            next_free_path(base, &reserved)
        };
        reserved.insert(output.clone());
        args.extend(common(channels, depth, rate, copy));
        jobs.push(Job {
            label,
            output,
            args,
        });
    }
    jobs
}

fn same_file(a: &Path, b: &Path) -> bool {
    matches!((a.canonicalize(), b.canonicalize()), (Ok(x), Ok(y)) if x == y)
}

/// Encode one job into a hidden temp file next to the target, then rename it into place,
/// so a failed or interrupted ffmpeg never leaves a partial output under the final name.
fn run_job(input: &Path, job: &Job, force: bool) -> Result<()> {
    let dir = job.output.parent().unwrap_or(Path::new("."));
    std::fs::create_dir_all(dir)
        .with_context(|| format!("failed to create directory {}", dir.display()))?;
    let ext = job
        .output
        .extension()
        .map(|e| e.to_string_lossy().into_owned())
        .unwrap_or_default();
    let tmp = dir.join(format!(".tmp-split-{}.{ext}", std::process::id()));
    let res = (|| {
        let out = Command::new("ffmpeg")
            .args(["-nostdin", "-y", "-v", "error", "-i"])
            .arg(safe_ffmpeg_path(input).as_ref())
            .args(&job.args)
            .arg(safe_ffmpeg_path(&tmp).as_ref())
            .output()
            .context("failed to spawn ffmpeg")?;
        if !out.status.success() {
            anyhow::bail!(
                "ffmpeg failed for {} ({}): {}",
                job.output.display(),
                out.status,
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        if !force {
            // No-clobber publish: the free name was picked before encoding, so another
            // writer may have taken it since; a hard link fails instead of replacing it.
            match std::fs::hard_link(&tmp, &job.output) {
                Ok(()) => return std::fs::remove_file(&tmp).context("failed to remove temp file"),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => anyhow::bail!(
                    "{} appeared during the split; not overwriting it",
                    job.output.display()
                ),
                // shortcut: filesystems without hard links (e.g. exFAT) fall back to rename, which can replace a file created mid-encode.
                Err(_) => {}
            }
        }
        std::fs::rename(&tmp, &job.output)
            .with_context(|| format!("failed to move output to {}", job.output.display()))
    })();
    if res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    res
}

/// Remove `.tmp-split-*` leftovers older than an hour in `dir` (e.g. an earlier split killed by
/// Ctrl+C), matching the daemon's startup temp sweep. Not recursive, never follows symlinks.
fn sweep_stale_split_temps(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let stale = entry
            .file_name()
            .to_string_lossy()
            .starts_with(".tmp-split-")
            && entry.metadata().is_ok_and(|md| {
                md.is_file()
                    && md
                        .modified()
                        .ok()
                        .and_then(|m| m.elapsed().ok())
                        .is_some_and(|age| age > std::time::Duration::from_secs(3600))
            });
        if stale {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

/// Split (or mix down) `opts.input`; returns the written (or, with `dry_run`, planned) paths.
pub fn run_split_command(opts: &SplitOptions) -> Result<Vec<PathBuf>> {
    check_tool_in_path("ffprobe")?;
    check_tool_in_path("ffmpeg")?;
    if !opts.input.is_file() {
        anyhow::bail!("{} is not a file", opts.input.display());
    }
    let p = probe(&opts.input)?;
    let widest = if opts.mixdown {
        2
    } else {
        p.sources
            .iter()
            .map(|s| s.channels.len())
            .max()
            .unwrap_or(1) as u16
    };
    // Checked before anything is written, so an encoder channel limit never fails mid-run.
    let format = match opts.format {
        Some(f) if widest > f.max_channels() => anyhow::bail!(
            "{} supports at most {} channels but a source has {widest}; use --format wav",
            f.extension(),
            f.max_channels()
        ),
        Some(f) => f,
        None if widest > OutputFormat::Flac.max_channels()
            || opts
                .input
                .extension()
                .is_some_and(|e| e.eq_ignore_ascii_case("wav")) =>
        {
            OutputFormat::Wav
        }
        None => OutputFormat::Flac,
    };
    let jobs = plan_jobs(opts, &p, format);
    if !opts.dry_run
        && let Some(dir) = jobs.first().and_then(|j| j.output.parent())
    {
        sweep_stale_split_temps(dir);
    }

    let say = |line: String| {
        if !opts.quiet {
            println!("{line}");
        }
    };
    say(format!(
        "{}: {} channel(s), {} source(s)",
        opts.input.display(),
        p.total_channels,
        p.sources.len()
    ));
    for src in &p.sources {
        let chans: Vec<String> = src.channels.iter().map(u16::to_string).collect();
        say(format!("  [{}] {}", chans.join(","), src.name));
    }
    let mut written = Vec::new();
    for job in &jobs {
        if opts.dry_run {
            say(format!(
                "would write {} -> {}",
                job.label,
                job.output.display()
            ));
        } else {
            run_job(&opts.input, job, opts.force)?;
            say(format!("wrote {}", job.output.display()));
        }
        written.push(job.output.clone());
    }
    Ok(written)
}

/// IPC trust boundary: only an existing regular file inside the recordings directory
/// (both canonicalized, so `..` and symlinks cannot escape it) may be split.
pub fn resolve_ipc_input(file_path: &str, root: &Path) -> Result<PathBuf> {
    let path = Path::new(file_path);
    if !path.is_absolute() {
        anyhow::bail!("file_path must be an absolute path");
    }
    let input = path
        .canonicalize()
        .with_context(|| format!("{file_path} does not exist"))?;
    let root = root
        .canonicalize()
        .with_context(|| format!("output directory {} does not exist", root.display()))?;
    if !input.starts_with(&root) {
        anyhow::bail!(
            "{file_path} is outside the output directory {}",
            root.display()
        );
    }
    if !input.is_file() {
        anyhow::bail!("{file_path} is not a regular file");
    }
    Ok(input)
}

/// `split_recording` IPC command (blocking; run it off the event loop, one at a time). Never
/// overwrites, writes next to the input. Returns the canonical input and the written paths.
pub fn split_for_ipc(
    file_path: &str,
    root: &Path,
    mixdown: bool,
) -> Result<(PathBuf, Vec<PathBuf>)> {
    let input = resolve_ipc_input(file_path, root)?;
    let outputs = run_split_command(&SplitOptions {
        input: input.clone(),
        output_dir: None,
        format: None,
        bitrate_kbps: 0,
        mixdown,
        dry_run: false,
        force: false,
        quiet: true,
    })?;
    Ok((input, outputs))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn src(name: &str, channels: &[u16]) -> Source {
        Source {
            name: name.to_string(),
            channels: channels.to_vec(),
        }
    }

    #[test]
    fn parses_stream_layout_tags() {
        assert_eq!(
            parse_stream_layout("0-1:System Output (FL,FR);2:USB Microphone (MONO)", 3),
            Some(vec![
                src("System Output", &[0, 1]),
                src("USB Microphone", &[2])
            ])
        );
        assert_eq!(
            parse_stream_layout("0-1:A (FL,FR);2-3:Mic (x) (FL,FR);4,5:C (AUX4,AUX5)", 6),
            Some(vec![
                src("A", &[0, 1]),
                src("Mic (x)", &[2, 3]),
                src("C", &[4, 5])
            ])
        );
        assert_eq!(
            parse_stream_layout("0:Mono (MONO)", 1),
            Some(vec![src("Mono", &[0])])
        );
        // Channel beyond the file, garbage, empty: fall back to per-channel split.
        assert_eq!(parse_stream_layout("0-2:A (FL,FR,FC)", 2), None);
        assert_eq!(parse_stream_layout("x:A", 2), None);
        assert_eq!(parse_stream_layout("", 2), None);
        // Uncovered channel 1 would be silently dropped.
        assert_eq!(parse_stream_layout("0:A (FL)", 2), None);
    }

    #[test]
    fn finds_layout_in_wav_comment_and_strips_it() {
        let tags = vec![
            ("artist".to_string(), "Me".to_string()),
            (
                "comment".to_string(),
                "hello | STREAM_LAYOUT=0-1:A (FL,FR) | CHANNEL_0_SOURCE=A (FL)".to_string(),
            ),
        ];
        assert_eq!(find_stream_layout(&tags), Some("0-1:A (FL,FR)"));
        assert_eq!(
            strip_layout_tag_args(&tags),
            vec!["-metadata", "comment=hello"]
        );
        let flac = vec![
            ("STREAM_LAYOUT".to_string(), "0:A (MONO)".to_string()),
            ("REPLAYGAIN_TRACK_GAIN".to_string(), "-3 dB".to_string()),
        ];
        assert_eq!(find_stream_layout(&flac), Some("0:A (MONO)"));
        assert_eq!(
            strip_layout_tag_args(&flac),
            vec![
                "-metadata",
                "STREAM_LAYOUT=",
                "-metadata",
                "REPLAYGAIN_TRACK_GAIN="
            ]
        );
    }

    #[test]
    fn mixdown_pan_routes_mono_to_both_sides() {
        assert_eq!(
            mixdown_pan(&[src("Out", &[0, 1]), src("Mic", &[2])]),
            "pan=stereo|c0=c0+c2|c1=c1+c2"
        );
        assert_eq!(mixdown_pan(&[src("", &[0, 1])]), "pan=stereo|c0=c0|c1=c1");
        assert_eq!(
            mixdown_pan(&[src("Quad", &[0, 1, 2, 3])]),
            "pan=stereo|c0=0.5*c0+0.5*c2|c1=0.5*c1+0.5*c3"
        );
    }

    #[test]
    fn ipc_input_must_be_a_file_inside_the_output_dir() {
        let base = std::env::temp_dir().join(format!("pwr-split-ipc-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let root = base.join("rec");
        std::fs::create_dir_all(root.join("sub")).unwrap();
        let inside = root.join("sub/a.flac");
        let outside = base.join("b.flac");
        std::fs::write(&inside, b"x").unwrap();
        std::fs::write(&outside, b"x").unwrap();
        let s = |p: &Path| p.to_string_lossy().into_owned();

        let got = resolve_ipc_input(&s(&inside), &root).unwrap();
        assert_eq!(got, inside.canonicalize().unwrap());
        // `..` escaping the root, a file outside it, a directory, a missing file, a relative path.
        assert!(resolve_ipc_input(&s(&root.join("sub/../../b.flac")), &root).is_err());
        assert!(resolve_ipc_input(&s(&outside), &root).is_err());
        assert!(resolve_ipc_input(&s(&root.join("sub")), &root).is_err());
        assert!(resolve_ipc_input(&s(&root.join("missing.flac")), &root).is_err());
        assert!(resolve_ipc_input("rec/sub/a.flac", &root).is_err());
        // A symlink inside the root pointing outside is rejected; a sibling dir sharing the prefix too.
        std::os::unix::fs::symlink(&outside, root.join("link.flac")).unwrap();
        assert!(resolve_ipc_input(&s(&root.join("link.flac")), &root).is_err());
        std::fs::create_dir_all(base.join("rec2")).unwrap();
        std::fs::write(base.join("rec2/c.flac"), b"x").unwrap();
        assert!(resolve_ipc_input(&s(&base.join("rec2/c.flac")), &root).is_err());
        let _ = std::fs::remove_dir_all(&base);
    }

    /// Mean level (dB) of `freq` Hz in output channel `ch`, via a narrow bandpass.
    fn band_db(file: &Path, ch: u8, freq: u32) -> f64 {
        let out = Command::new("ffmpeg")
            .args(["-v", "info", "-nostdin", "-i"])
            .arg(file)
            .args([
                "-af",
                &format!("pan=mono|c0=c{ch},bandpass=f={freq}:t=q:w=20,volumedetect"),
                "-f",
                "null",
                "-",
            ])
            .output()
            .unwrap();
        assert!(out.status.success());
        let log = String::from_utf8_lossy(&out.stderr);
        let db = log
            .split("mean_volume:")
            .nth(1)
            .and_then(|r| r.split_whitespace().next())
            .unwrap_or_else(|| panic!("no mean_volume in {log}"));
        db.parse().unwrap()
    }

    /// Sources are sines: System Output 440 Hz (L) / 880 Hz (R), USB Microphone 1200 Hz (mono).
    /// The stereo mixdown must carry the mic on both sides and each system side only on its own.
    fn assert_mixdown_has_both_sources(mix: &Path) {
        let p = probe(mix).unwrap();
        assert_eq!(p.total_channels, 2);
        let (l440, l880, l1200) = (
            band_db(mix, 0, 440),
            band_db(mix, 0, 880),
            band_db(mix, 0, 1200),
        );
        let (r440, r880, r1200) = (
            band_db(mix, 1, 440),
            band_db(mix, 1, 880),
            band_db(mix, 1, 1200),
        );
        assert!(
            l440 > l880 + 15.0 && l1200 > l880 + 15.0,
            "left: {l440} {l880} {l1200}"
        );
        assert!(
            r880 > r440 + 15.0 && r1200 > r440 + 15.0,
            "right: {r440} {r880} {r1200}"
        );
    }

    /// End-to-end: multi-track `.mka` like a #27 MultiTrack take (FLAC tracks with titles).
    /// FLAC stems are stream copies; another format is re-encoded; the mixdown has both sources.
    #[test]
    fn splits_and_mixes_down_multitrack_mka() {
        if check_tool_in_path("ffmpeg").is_err() || check_tool_in_path("ffprobe").is_err() {
            eprintln!("skipping: ffmpeg/ffprobe not on PATH");
            return;
        }
        let dir = std::env::temp_dir().join(format!("pwr-split-mka-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let input = dir.join("take.mka");
        let status = Command::new("ffmpeg")
            .args(["-v", "error", "-nostdin", "-y"])
            .args(["-f", "lavfi", "-i", "sine=440:d=0.5:sample_rate=48000"])
            .args(["-f", "lavfi", "-i", "sine=880:d=0.5:sample_rate=48000"])
            .args(["-f", "lavfi", "-i", "sine=1200:d=0.5:sample_rate=48000"])
            .args([
                "-filter_complex",
                "[0][1]join=inputs=2:channel_layout=stereo:map=0.0-FL|1.0-FR[sys]",
            ])
            .args(["-map", "[sys]", "-map", "2:a"])
            .args(["-c:a", "flac", "-sample_fmt", "s16"])
            .args(["-metadata", "ARTIST=Me"])
            .args(["-metadata:s:a:0", "title=System Output"])
            .args(["-metadata:s:a:1", "title=USB Microphone"])
            .arg(&input)
            .status()
            .unwrap();
        assert!(status.success());

        let mut opts = SplitOptions {
            input: input.clone(),
            output_dir: None,
            format: None,
            bitrate_kbps: 192,
            mixdown: false,
            dry_run: false,
            force: false,
            quiet: true,
        };
        let p = probe(&input).unwrap();
        let is_copy = |j: &Job| j.args.windows(2).any(|w| w == ["-c:a", "copy"]);
        assert!(plan_jobs(&opts, &p, OutputFormat::Flac).iter().all(is_copy));
        assert!(!plan_jobs(&opts, &p, OutputFormat::Wav).iter().any(is_copy));
        assert!(!plan_jobs(&opts, &p, OutputFormat::Opus).iter().any(is_copy));

        let outs = run_split_command(&opts).unwrap();
        assert_eq!(
            outs,
            vec![
                dir.join("take - System Output.flac"),
                dir.join("take - USB Microphone.flac")
            ]
        );
        for (i, (out, channels)) in outs.iter().zip([2, 1]).enumerate() {
            let got = probe(out).unwrap();
            assert_eq!((got.total_channels, got.depth), (channels, Depth::S16));
            assert!(
                got.tags
                    .iter()
                    .any(|(k, v)| k.eq_ignore_ascii_case("artist") && v == "Me")
            );
            // Track title must not replace the recording's tags.
            assert!(
                !got.tags
                    .iter()
                    .any(|(k, _)| k.eq_ignore_ascii_case("title"))
            );
            let hash = |f: &Path, map: &str| {
                let out = Command::new("ffmpeg")
                    .args(["-v", "error", "-nostdin", "-i"])
                    .arg(f)
                    .args(["-map", map, "-c:a", "pcm_s16le", "-f", "hash", "-"])
                    .output()
                    .unwrap();
                assert!(out.status.success());
                out.stdout
            };
            assert_eq!(hash(out, "0:a:0"), hash(&input, &format!("0:a:{i}")));
        }

        opts.mixdown = true;
        let mix = run_split_command(&opts).unwrap();
        assert_eq!(mix, vec![dir.join("take - Mixdown.flac")]);
        assert_mixdown_has_both_sources(&mix[0]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn split_sweeps_only_stale_split_temps() {
        let dir = std::env::temp_dir().join(format!("pwr-split-sweep-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(7200);
        let stale = dir.join(".tmp-split-1.flac");
        let fresh = dir.join(".tmp-split-2.flac");
        let other = dir.join(".tmp-other.flac");
        for f in [&stale, &fresh, &other] {
            std::fs::write(f, b"x").unwrap();
        }
        for f in [&stale, &other] {
            std::fs::File::options()
                .write(true)
                .open(f)
                .unwrap()
                .set_modified(old)
                .unwrap();
        }
        sweep_stale_split_temps(&dir);
        assert!(!stale.exists());
        assert!(fresh.exists() && other.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// End-to-end against real ffmpeg: 3-channel 24-bit FLAC tagged like a #27 recording.
    #[test]
    fn splits_and_mixes_down_tagged_flac() {
        if check_tool_in_path("ffmpeg").is_err() || check_tool_in_path("ffprobe").is_err() {
            eprintln!("skipping: ffmpeg/ffprobe not on PATH");
            return;
        }
        let dir = std::env::temp_dir().join(format!("pwr-split-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let input = dir.join("session.flac");
        let status = Command::new("ffmpeg")
            .args(["-v", "error", "-nostdin", "-y"])
            .args(["-f", "lavfi", "-i", "sine=440:d=0.5:sample_rate=48000"])
            .args(["-f", "lavfi", "-i", "sine=880:d=0.5:sample_rate=48000"])
            .args(["-f", "lavfi", "-i", "sine=1200:d=0.5:sample_rate=48000"])
            .args([
                "-filter_complex",
                "[0][1][2]join=inputs=3:channel_layout=3.0:map=0.0-FL|1.0-FR|2.0-FC",
            ])
            .args([
                "-c:a",
                "flac",
                "-sample_fmt",
                "s32",
                "-bits_per_raw_sample",
                "24",
            ])
            .args(["-metadata", "ARTIST=Me"])
            .args([
                "-metadata",
                "STREAM_LAYOUT=0-1:System Output (FL,FR);2:USB Microphone (MONO)",
            ])
            .args(["-metadata", "CHANNEL_2_SOURCE=USB Microphone (MONO)"])
            .arg(&input)
            .status()
            .unwrap();
        assert!(status.success());

        let mut opts = SplitOptions {
            input: input.clone(),
            output_dir: None,
            format: None,
            bitrate_kbps: 192,
            mixdown: false,
            dry_run: false,
            force: false,
            quiet: false,
        };
        let outs = run_split_command(&opts).unwrap();
        assert_eq!(
            outs,
            vec![
                dir.join("session - System Output.flac"),
                dir.join("session - USB Microphone.flac")
            ]
        );
        for (out, channels) in outs.iter().zip([2, 1]) {
            let p = probe(out).unwrap();
            assert_eq!(p.total_channels, channels);
            assert_eq!(p.sample_rate, 48000);
            assert_eq!(p.depth, Depth::S24);
            assert!(p.tags.iter().any(|(k, v)| k == "ARTIST" && v == "Me"));
            assert!(find_stream_layout(&p.tags).is_none());
        }

        // Stems are bit-identical to the input's channels (no 24-bit scaling loss).
        let pcm_hash = |input: &Path, pan: Option<&str>| {
            let mut cmd = Command::new("ffmpeg");
            cmd.args(["-v", "error", "-nostdin", "-i"]).arg(input);
            if let Some(pan) = pan {
                cmd.args(["-af", pan]);
            }
            let out = cmd
                .args(["-c:a", "pcm_s32le", "-f", "hash", "-"])
                .output()
                .unwrap();
            assert!(out.status.success());
            out.stdout
        };
        assert_eq!(
            pcm_hash(&outs[1], None),
            pcm_hash(&input, Some("pan=mono|c0=c2"))
        );

        // Second run never overwrites: collision suffix.
        let again = run_split_command(&opts).unwrap();
        assert_eq!(again[0], dir.join("session - System Output (2).flac"));

        opts.mixdown = true;
        opts.format = Some(OutputFormat::Wav);
        let mix = run_split_command(&opts).unwrap();
        assert_eq!(mix, vec![dir.join("session - Mixdown.wav")]);
        let p = probe(&mix[0]).unwrap();
        assert_eq!((p.total_channels, p.depth), (2, Depth::S24));
        assert_mixdown_has_both_sources(&mix[0]);

        // No temp leftovers; input untouched.
        let leftovers = std::fs::read_dir(&dir)
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".tmp")
            })
            .count();
        assert_eq!(leftovers, 0);
        assert_eq!(probe(&input).unwrap().total_channels, 3);

        // IPC path: same split, canonical paths, still never overwrites.
        let (src, ipc_outs) = split_for_ipc(&input.to_string_lossy(), &dir, false).unwrap();
        let cdir = dir.canonicalize().unwrap();
        assert_eq!(src, cdir.join("session.flac"));
        assert_eq!(ipc_outs[0], cdir.join("session - System Output (3).flac"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn pan_layout_and_safe_ffmpeg_path_handle_edge_cases() {
        assert_eq!(pan_layout(1), "mono");
        assert_eq!(pan_layout(2), "stereo");
        assert_eq!(pan_layout(3), "3c");
        assert_eq!(pan_layout(8), "8c");
        assert_eq!(pan_layout(9), "9C");
        assert_eq!(pan_layout(16), "16C");

        assert_eq!(
            safe_ffmpeg_path(Path::new("take:1.flac")).as_ref(),
            Path::new("./take:1.flac")
        );
        assert_eq!(
            safe_ffmpeg_path(Path::new("2026:12/.tmp-split-1.flac")).as_ref(),
            Path::new("./2026:12/.tmp-split-1.flac")
        );
        assert_eq!(
            safe_ffmpeg_path(Path::new("-rec.flac")).as_ref(),
            Path::new("./-rec.flac")
        );
        assert_eq!(
            safe_ffmpeg_path(Path::new("./take:1.flac")).as_ref(),
            Path::new("./take:1.flac")
        );
        assert_eq!(
            safe_ffmpeg_path(Path::new("../take:1.flac")).as_ref(),
            Path::new("../take:1.flac")
        );
        assert_eq!(
            safe_ffmpeg_path(Path::new("/tmp/take:1.flac")).as_ref(),
            Path::new("/tmp/take:1.flac")
        );
    }

    #[test]
    fn splits_9ch_source_to_wav_and_rejects_flac() {
        if check_tool_in_path("ffmpeg").is_err() || check_tool_in_path("ffprobe").is_err() {
            eprintln!("skipping: ffmpeg/ffprobe not on PATH");
            return;
        }
        let dir = std::env::temp_dir().join(format!("pwr-split-9ch-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let input = dir.join("nine.wav");
        let status = Command::new("ffmpeg")
            .args(["-v", "error", "-nostdin", "-y"])
            .args(["-f", "lavfi", "-i", "sine=440:d=0.2:sample_rate=48000"])
            .args([
                "-af",
                "pan=9C|c0=c0|c1=c0|c2=c0|c3=c0|c4=c0|c5=c0|c6=c0|c7=c0|c8=c0",
            ])
            .args(["-c:a", "pcm_s24le"])
            .args([
                "-metadata",
                "comment=STREAM_LAYOUT=0-8:NineBus (AUX0,AUX1,AUX2,AUX3,AUX4,AUX5,AUX6,AUX7,AUX8)",
            ])
            .arg(&input)
            .status()
            .unwrap();
        assert!(status.success());

        let mut opts = SplitOptions {
            input: input.clone(),
            output_dir: None,
            format: Some(OutputFormat::Flac),
            bitrate_kbps: 192,
            mixdown: false,
            dry_run: false,
            force: false,
            quiet: true,
        };
        let err = run_split_command(&opts).unwrap_err();
        assert!(err.to_string().contains("at most 8 channels"), "{err}");

        opts.format = None;
        let outs = run_split_command(&opts).unwrap();
        assert_eq!(outs, vec![dir.join("nine - NineBus.wav")]);
        let got = probe(&outs[0]).unwrap();
        assert_eq!((got.total_channels, got.depth), (9, Depth::S24));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn splits_multichannel_opus_preserving_layout_and_tags() {
        if check_tool_in_path("ffmpeg").is_err() || check_tool_in_path("ffprobe").is_err() {
            eprintln!("skipping: ffmpeg/ffprobe not on PATH");
            return;
        }
        let dir = std::env::temp_dir().join(format!("pwr-split-opus-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let meta = dir.join("meta.txt");
        std::fs::write(
            &meta,
            ";FFMETADATA1\nartist=OpusArtist\ntitle=OpusShow\nSTREAM_LAYOUT=0-1:System (FL,FR);2:Mic (MONO)\nCHANNEL_2_SOURCE=Mic (MONO)\n",
        )
        .unwrap();
        let input = dir.join("multi.opus");
        let status = Command::new("ffmpeg")
            .args(["-v", "error", "-nostdin", "-y"])
            .args(["-f", "lavfi", "-i", "sine=440:d=0.2:sample_rate=48000"])
            .args(["-f", "lavfi", "-i", "sine=880:d=0.2:sample_rate=48000"])
            .args(["-f", "lavfi", "-i", "sine=1200:d=0.2:sample_rate=48000"])
            .args(["-f", "ffmetadata", "-i"])
            .arg(&meta)
            .args([
                "-filter_complex",
                "[0][1][2]join=inputs=3:channel_layout=3.0:map=0.0-FL|1.0-FR|2.0-FC[a]",
            ])
            .args(["-map", "[a]", "-map_metadata:s:a:0", "3"])
            .args(["-c:a", "libopus", "-b:a", "192k", "-mapping_family", "255"])
            .arg(&input)
            .status()
            .unwrap();
        assert!(status.success());

        let outs = run_split_command(&SplitOptions {
            input: input.clone(),
            output_dir: None,
            format: None,
            bitrate_kbps: 192,
            mixdown: false,
            dry_run: false,
            force: false,
            quiet: true,
        })
        .unwrap();
        assert_eq!(
            outs,
            vec![
                dir.join("multi - System.flac"),
                dir.join("multi - Mic.flac")
            ]
        );
        for (out, channels) in outs.iter().zip([2, 1]) {
            let got = probe(out).unwrap();
            assert_eq!(got.total_channels, channels);
            assert!(
                got.tags
                    .iter()
                    .any(|(k, v)| k.eq_ignore_ascii_case("artist") && v == "OpusArtist")
            );
            assert!(
                got.tags
                    .iter()
                    .any(|(k, v)| k.eq_ignore_ascii_case("title") && v == "OpusShow")
            );
            assert!(find_stream_layout(&got.tags).is_none());
            assert!(
                !got.tags
                    .iter()
                    .any(|(k, _)| k.eq_ignore_ascii_case("CHANNEL_2_SOURCE"))
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn splits_untagged_file_and_respects_force_without_clobbering_input() {
        if check_tool_in_path("ffmpeg").is_err() || check_tool_in_path("ffprobe").is_err() {
            eprintln!("skipping: ffmpeg/ffprobe not on PATH");
            return;
        }
        let dir = std::env::temp_dir().join(format!("pwr-split-untagged-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let input = dir.join("stereo.flac");
        let status = Command::new("ffmpeg")
            .args(["-v", "error", "-nostdin", "-y"])
            .args(["-f", "lavfi", "-i", "sine=440:d=0.4:sample_rate=48000"])
            .args(["-f", "lavfi", "-i", "sine=880:d=0.4:sample_rate=48000"])
            .args([
                "-filter_complex",
                "[0][1]join=inputs=2:channel_layout=stereo:map=0.0-FL|1.0-FR",
            ])
            .args(["-c:a", "flac", "-sample_fmt", "s16"])
            .arg(&input)
            .status()
            .unwrap();
        assert!(status.success());

        // Untagged split -> ch1, ch2.
        let mut opts = SplitOptions {
            input: input.clone(),
            output_dir: None,
            format: None,
            bitrate_kbps: 192,
            mixdown: false,
            dry_run: false,
            force: false,
            quiet: true,
        };
        let outs = run_split_command(&opts).unwrap();
        assert_eq!(
            outs,
            vec![dir.join("stereo - ch1.flac"), dir.join("stereo - ch2.flac")]
        );

        // --force overwrites existing stem instead of creating (2).
        std::fs::write(&outs[0], b"sentinel").unwrap();
        opts.force = true;
        let forced = run_split_command(&opts).unwrap();
        assert_eq!(forced, outs);
        assert_eq!(probe(&forced[0]).unwrap().total_channels, 1);

        // --force must still refuse to overwrite the input when sanitized base == input.
        let long_stem = "a".repeat(180);
        let long_input = dir.join(format!("{long_stem}.flac"));
        std::fs::copy(&input, &long_input).unwrap();
        let long_probe = probe(&long_input).unwrap();
        let jobs = plan_jobs(
            &SplitOptions {
                input: long_input.clone(),
                output_dir: None,
                format: None,
                bitrate_kbps: 192,
                mixdown: false,
                dry_run: true,
                force: true,
                quiet: true,
            },
            &long_probe,
            OutputFormat::Flac,
        );
        assert!(jobs.iter().all(|j| j.output != long_input));

        // Untagged --mixdown keeps stereo separation (440 Hz left, 880 Hz right).
        opts.mixdown = true;
        let mix = run_split_command(&opts).unwrap();
        assert_eq!(mix, vec![dir.join("stereo - Mixdown.flac")]);
        assert!(band_db(&mix[0], 0, 440) > band_db(&mix[0], 0, 880) + 15.0);
        assert!(band_db(&mix[0], 1, 880) > band_db(&mix[0], 1, 440) + 15.0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn mixed_depth_mka_keeps_per_track_depth_and_reencodes_lossy() {
        if check_tool_in_path("ffmpeg").is_err() || check_tool_in_path("ffprobe").is_err() {
            eprintln!("skipping: ffmpeg/ffprobe not on PATH");
            return;
        }
        let dir = std::env::temp_dir().join(format!("pwr-split-mixed-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mixed = dir.join("mixed.mka");
        let status = Command::new("ffmpeg")
            .args(["-v", "error", "-nostdin", "-y"])
            .args(["-f", "lavfi", "-i", "sine=440:d=0.2:sample_rate=48000"])
            .args(["-f", "lavfi", "-i", "sine=880:d=0.2:sample_rate=48000"])
            .args(["-map", "0:a", "-map", "1:a"])
            .args(["-c:a:0", "flac", "-sample_fmt:a:0", "s16"])
            .args(["-c:a:1", "pcm_s24le"])
            .args(["-metadata:s:a:0", "title=Sixteen"])
            .args(["-metadata:s:a:1", "title=TwentyFour"])
            .arg(&mixed)
            .status()
            .unwrap();
        assert!(status.success());

        let outs = run_split_command(&SplitOptions {
            input: mixed,
            output_dir: None,
            format: Some(OutputFormat::Wav),
            bitrate_kbps: 192,
            mixdown: false,
            dry_run: false,
            force: false,
            quiet: true,
        })
        .unwrap();
        assert_eq!(probe(&outs[0]).unwrap().depth, Depth::S16);
        assert_eq!(probe(&outs[1]).unwrap().depth, Depth::S24);

        // Lossy `.mka` tracks must re-encode (never `-c:a copy`), so `--bitrate` is honored.
        let opus_mka = dir.join("lossy.mka");
        let status = Command::new("ffmpeg")
            .args(["-v", "error", "-nostdin", "-y"])
            .args(["-f", "lavfi", "-i", "sine=440:d=0.2:sample_rate=48000"])
            .args(["-f", "lavfi", "-i", "sine=880:d=0.2:sample_rate=48000"])
            .args([
                "-map", "0:a", "-map", "1:a", "-c:a", "libopus", "-b:a", "192k",
            ])
            .arg(&opus_mka)
            .status()
            .unwrap();
        assert!(status.success());
        let p = probe(&opus_mka).unwrap();
        let jobs = plan_jobs(
            &SplitOptions {
                input: opus_mka,
                output_dir: None,
                format: Some(OutputFormat::Opus),
                bitrate_kbps: 64,
                mixdown: false,
                dry_run: true,
                force: false,
                quiet: true,
            },
            &p,
            OutputFormat::Opus,
        );
        let is_copy = |j: &Job| j.args.windows(2).any(|w| w == ["-c:a", "copy"]);
        assert!(!jobs.iter().any(is_copy));
        assert!(
            jobs.iter()
                .all(|j| j.args.windows(2).any(|w| w == ["-b:a", "64k"]))
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

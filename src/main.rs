mod audio;
mod config;
mod ctl_cmd;
mod enrich_cmd;
mod enrichment;
mod index;
mod ipc;
mod mpris;
mod pipewire;
mod recorder;
mod split_cmd;
mod tagger;

rust_i18n::i18n!("locales", fallback = "en");

use std::path::{Path, PathBuf};

use anyhow::Result;
use clap::{Parser, Subcommand, ValueEnum};

use crate::audio::negotiate_pcm_spec;
use crate::config::{
    Config, ConfigFormat, IpcConfig, MultiStreamLayout, OutputFormat, expand_path,
    normalize_language, pick_language,
};
use crate::index::RecordedIndex;
use crate::mpris::{
    find_active_player_bus, list_mpris_players, mpris_short_name, query_player_snapshot,
    resolve_bus_pid,
};
use crate::pipewire::{
    CAPTURE_SINK_ROLE, PwGraphSnapshot, evaluate_bit_exact_status, find_matching_node,
    find_matching_node_for_player,
};
use crate::tagger::check_format_requirements;

#[derive(Parser, Debug)]
#[command(
    name = "pipewire-recorder",
    version,
    about = "Automatic PipeWire stream recorder with MPRIS metadata, cover art, completeness validation, and deduplication"
)]
struct Cli {
    /// Explicit path to config.yaml or config.json
    #[arg(long, global = true)]
    config: Option<PathBuf>,

    /// Override output directory from config
    #[arg(long, global = true)]
    output_dir: Option<String>,

    /// Override target MPRIS player name (e.g. firefox, vlc, amberol)
    #[arg(long, global = true)]
    player: Option<String>,

    /// Override target PipeWire stream matcher (app name, binary, node.name, or serial)
    #[arg(long, global = true)]
    pipewire_target: Option<String>,

    /// Override MPRIS2 auto-follow mode (`--auto-follow` or `--auto-follow=false`)
    #[arg(
        long,
        global = true,
        num_args = 0..=1,
        default_missing_value = "true",
        require_equals = true
    )]
    auto_follow: Option<bool>,

    /// Override virtual PipeWire capture sink + playback loopback (`--virtual-sink` or `--virtual-sink=false`)
    #[arg(
        long,
        global = true,
        num_args = 0..=1,
        default_missing_value = "true",
        require_equals = true
    )]
    virtual_sink: Option<bool>,

    /// Override 100% unity volume enforcement (`--enforce-unity-volume=true|false`)
    #[arg(
        long,
        global = true,
        num_args = 0..=1,
        default_missing_value = "true",
        require_equals = true
    )]
    enforce_unity_volume: Option<bool>,

    /// Override strict bit-exact mode (`--strict-bit-exact` or `--strict-bit-exact=false`)
    #[arg(
        long,
        global = true,
        num_args = 0..=1,
        default_missing_value = "true",
        require_equals = true
    )]
    strict_bit_exact: Option<bool>,

    /// Override how close to the end of a track a jump back counts as the track ending, in ms (0 = off)
    #[arg(long, global = true)]
    track_end_grace_ms: Option<u64>,

    /// Override `audio.pre_roll_ms`: recent audio kept to recover late-announced intros, in ms (0 = off, max 5000)
    #[arg(long, global = true)]
    pre_roll_ms: Option<u64>,

    /// Override `audio.spool_dir`, the directory for temporary raw PCM spool files
    #[arg(long, global = true)]
    spool_dir: Option<String>,

    /// Override `audio.spool_threshold_mib`: auto takes spill to disk above this size (0 = only manual takes)
    #[arg(long, global = true)]
    spool_threshold_mib: Option<u64>,

    /// One-shot override for external metadata enrichment (`--enrichment` or `--enrichment=false`)
    #[arg(
        long,
        global = true,
        num_args = 0..=1,
        default_missing_value = "true",
        require_equals = true
    )]
    enrichment: Option<bool>,

    /// One-shot override for MusicBrainz + Cover Art Archive lookups (`--musicbrainz=false`)
    #[arg(
        long,
        global = true,
        num_args = 0..=1,
        default_missing_value = "true",
        require_equals = true
    )]
    musicbrainz: Option<bool>,

    /// One-shot override for LRCLIB lyrics lookups (`--lrclib=false`)
    #[arg(
        long,
        global = true,
        num_args = 0..=1,
        default_missing_value = "true",
        require_equals = true
    )]
    lrclib: Option<bool>,

    /// One-shot override for the Deezer/iTunes fallback lookups (`--deezer-itunes`)
    #[arg(
        long,
        global = true,
        num_args = 0..=1,
        default_missing_value = "true",
        require_equals = true
    )]
    deezer_itunes: Option<bool>,

    /// Override days before checked tracks are re-queried by enrich (0 = never expire automatically)
    #[arg(long, global = true)]
    recheck_after_days: Option<u64>,

    /// Override audio output format for this invocation (flac, mp3, opus, ogg, m4a, wav)
    #[arg(long, global = true, value_enum)]
    output_format: Option<OutputFormat>,

    /// Override language for messages shown to the user (en, de); defaults to config.language or LC_ALL/LC_MESSAGES/LANG
    #[arg(long, global = true)]
    language: Option<String>,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliConfigFormat {
    Yaml,
    Json,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum EnrichmentAction {
    On,
    Off,
    Toggle,
    Status,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Start the background recorder daemon (default)
    Run {
        /// Enable NDJSON IPC protocol on stdout/stdin (logs go to stderr)
        #[arg(long)]
        ipc: bool,
        /// Start with recording paused (can be enabled later via IPC)
        #[arg(long)]
        paused: bool,
        /// Disable the Unix domain socket IPC server for this run
        #[arg(long, conflicts_with = "socket")]
        no_socket: bool,
        /// Override the Unix domain socket path for this run
        #[arg(long)]
        socket: Option<PathBuf>,
    },
    /// Control a running pipewire-recorder daemon via its Unix domain socket
    Ctl {
        /// Explicit Unix domain socket path (defaults to config ipc.socket_path or $XDG_RUNTIME_DIR/pipewire-recorder.sock)
        #[arg(long, global = true)]
        socket: Option<PathBuf>,
        #[command(subcommand)]
        action: ctl_cmd::CtlAction,
    },
    /// Record one or more PipeWire targets directly into a single file (Ctrl+C or --duration to stop)
    Record {
        /// PipeWire target matcher (repeatable; defaults to manual.default_targets or stream.pipewire_target)
        #[arg(long = "target")]
        targets: Vec<String>,
        /// Multi-stream output layout (separate-channels, multi-track, mix-down)
        #[arg(long, value_enum)]
        layout: Option<MultiStreamLayout>,
        /// Optional title metadata for the recording
        #[arg(long)]
        title: Option<String>,
        /// Optional explicit output file path (defaults to output_dir)
        #[arg(long)]
        output: Option<PathBuf>,
        /// Optional automatic stop duration in seconds
        #[arg(long)]
        duration: Option<u64>,
    },
    /// Show or persistently toggle external metadata enrichment in the active config file
    Enrichment {
        /// Action to perform (on, off, toggle, or status)
        #[arg(value_enum, default_value_t = EnrichmentAction::Status)]
        action: EnrichmentAction,
    },
    /// Retroactively enrich and re-tag already recorded FLAC files in place (no re-encoding)
    #[command(alias = "retag")]
    Enrich {
        /// Optional file or directory to process (defaults to all files in recorded_index.json)
        #[arg(long)]
        path: Option<PathBuf>,
        /// Preview planned tag/cover/lyrics/ReplayGain updates without modifying files
        #[arg(long)]
        dry_run: bool,
        /// Re-query tracks for missing fields even if already checked in the index
        #[arg(long)]
        recheck: bool,
        /// Overwrite existing tags/covers/ReplayGain values
        #[arg(long)]
        force: bool,
        /// Add or recalculate ReplayGain tags locally (works offline)
        #[arg(long)]
        replay_gain: bool,
        /// Fetch and embed lyrics (and optional .lrc sidecar) via LRCLIB
        #[arg(long)]
        lyrics: bool,
        /// Fetch or upgrade cover art when missing or higher resolution is available
        #[arg(long)]
        cover: bool,
        /// Fetch missing metadata tags (date, genre, ISRC, track totals, MusicBrainz IDs)
        #[arg(long)]
        metadata: bool,
        /// Process at most N tracks in this run
        #[arg(long)]
        limit: Option<usize>,
    },
    /// Split a multi-channel (FLAC/WAV) or multi-track (.mka) recording into one file per source, or mix it down to stereo
    Split {
        /// Recording to split (never modified)
        input: PathBuf,
        /// Output format (defaults to wav for .wav input, otherwise flac); write next to the input unless --output-dir is given
        #[arg(long, value_enum)]
        format: Option<OutputFormat>,
        /// Bitrate in kbps for lossy formats (defaults to audio.bitrate_kbps)
        #[arg(long)]
        bitrate: Option<u32>,
        /// Write a single stereo mixdown of all sources instead of per-source files
        #[arg(long)]
        mixdown: bool,
        /// Print detected sources and planned output paths without writing anything
        #[arg(long)]
        dry_run: bool,
        /// Overwrite existing output files instead of adding a " (n)" suffix
        #[arg(long)]
        force: bool,
    },
    /// Show or persist the audio output format (flac, mp3, opus, ogg, m4a, wav) in config
    Format {
        /// New output format to persist in the active config file (omit to print current setting)
        #[arg(value_enum)]
        format: Option<OutputFormat>,
        /// Optional target bitrate in kbps for lossy formats (clamped to codec limits), persisted in config
        #[arg(long)]
        bitrate: Option<u32>,
    },
    /// List active MPRIS players and PipeWire Stream/Output/Audio nodes
    ListStreams,
    /// Write a default configuration file to ~/.config/pipewire-recorder/
    InitConfig {
        /// File format to generate
        #[arg(long, value_enum, default_value_t = CliConfigFormat::Yaml)]
        format: CliConfigFormat,
        /// Target file path (defaults to ~/.config/pipewire-recorder/config.{yaml,json})
        #[arg(long)]
        output: Option<PathBuf>,
        /// Overwrite existing file
        #[arg(long)]
        force: bool,
    },
    /// Show loaded configuration, active stream match status, and index statistics
    Status,
    /// List recorded tracks from the deduplication index
    List,
    /// Remove stale entries from recorded_index.json where files no longer exist on disk
    VerifyIndex,
}

#[tokio::main]
async fn main() -> Result<()> {
    let max_level = match std::env::var("RUST_LOG")
        .unwrap_or_default()
        .to_ascii_lowercase()
        .as_str()
    {
        "trace" => tracing::Level::TRACE,
        "debug" => tracing::Level::DEBUG,
        "warn" | "warning" => tracing::Level::WARN,
        "error" => tracing::Level::ERROR,
        _ => tracing::Level::INFO,
    };
    let cli = Cli::parse();

    let logs_to_stderr = matches!(
        cli.command,
        Some(Commands::Run { ipc: true, .. }) | Some(Commands::Ctl { .. })
    );
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(max_level)
        .with_target(false);
    if logs_to_stderr {
        subscriber.with_writer(std::io::stderr).init();
    } else {
        subscriber.init();
    }

    match &cli.command {
        Some(Commands::InitConfig {
            format,
            output,
            force,
        }) => {
            let fmt = match format {
                CliConfigFormat::Yaml => ConfigFormat::Yaml,
                CliConfigFormat::Json => ConfigFormat::Json,
            };
            let target_path = match output {
                Some(p) => p.clone(),
                None => {
                    let ext = match fmt {
                        ConfigFormat::Yaml => "yaml",
                        ConfigFormat::Json => "json",
                    };
                    Config::default_config_dir().join(format!("config.{ext}"))
                }
            };
            Config::write_default_config(&target_path, fmt, *force)?;
            println!("Wrote default config to {}", target_path.display());
            return Ok(());
        }
        Some(Commands::ListStreams) => return cmd_list_streams().await,
        Some(Commands::Ctl { socket, action }) => {
            let socket_path = match socket {
                Some(path) => expand_path(path.to_string_lossy().as_ref()),
                None => match Config::load_existing_if_present(cli.config.as_deref())? {
                    Some((cfg, _)) => cfg.ipc.effective_socket_path(),
                    None => IpcConfig::default().effective_socket_path(),
                },
            };
            return ctl_cmd::run_ctl_command(
                &socket_path,
                action.clone(),
                cli.player.as_deref(),
                cli.pipewire_target.as_deref(),
            )
            .await;
        }
        _ => {}
    }

    let (mut cfg, cfg_path) = Config::load_or_init(cli.config.as_deref())?;
    if let Some(out) = &cli.output_dir {
        cfg.output_dir = out.clone();
    }
    if let Some(lang) = cli.language {
        cfg.language = normalize_language(Some(&lang)).map(str::to_owned);
    }
    rust_i18n::set_locale(&pick_language(cfg.language.as_deref()));
    if let Some(player) = cli.player {
        cfg.stream.mpris_player = player;
    }
    if let Some(pw) = cli.pipewire_target {
        cfg.stream.pipewire_target = pw;
    }
    if let Some(af) = cli.auto_follow {
        cfg.stream.auto_follow.enabled = af;
    }
    if let Some(vs) = cli.virtual_sink {
        cfg.stream.virtual_sink.enabled = vs;
    }
    if let Some(unity) = cli.enforce_unity_volume {
        cfg.stream.enforce_unity_volume = unity;
    }
    if let Some(strict) = cli.strict_bit_exact {
        cfg.stream.bit_exact.strict = strict;
    }
    if let Some(grace) = cli.track_end_grace_ms {
        cfg.completeness.track_end_grace_ms = grace;
    }
    if let Some(ms) = cli.pre_roll_ms {
        cfg.audio.pre_roll_ms = ms.min(recorder::MAX_PRE_ROLL_MS);
    }
    if let Some(dir) = cli.spool_dir {
        cfg.audio.spool_dir = Some(dir);
    }
    if let Some(mib) = cli.spool_threshold_mib {
        cfg.audio.spool_threshold_mib = mib;
    }
    if let Some(enr) = cli.enrichment {
        cfg.enrichment.enabled = enr;
    }
    if let Some(mb) = cli.musicbrainz {
        cfg.enrichment.musicbrainz = mb;
    }
    if let Some(lrc) = cli.lrclib {
        cfg.enrichment.lrclib = lrc;
    }
    if let Some(dz) = cli.deezer_itunes {
        cfg.enrichment.deezer_itunes = dz;
    }
    if let Some(days) = cli.recheck_after_days {
        cfg.enrichment.recheck_after_days = days;
    }
    if let Some(fmt) = cli.output_format {
        cfg.audio.format = fmt;
    }

    match cli.command.unwrap_or(Commands::Run {
        ipc: false,
        paused: false,
        no_socket: false,
        socket: None,
    }) {
        Commands::Run {
            ipc,
            paused,
            no_socket,
            socket,
        } => {
            if no_socket {
                cfg.ipc.enable_socket = false;
            }
            if let Some(path) = socket {
                cfg.ipc.enable_socket = true;
                cfg.ipc.socket_path = Some(path.to_string_lossy().into_owned());
            }
            check_format_requirements(cfg.audio.format)?;
            if ipc {
                recorder::run_daemon_ipc(cfg, cfg_path, !paused).await
            } else {
                // IPC mode may start without a target and receive one via `set_target` / `set_auto_follow`.
                cfg.validate_run_target(&cfg_path)?;
                recorder::run_daemon(cfg, cfg_path, !paused).await
            }
        }
        Commands::Record {
            targets,
            layout,
            title,
            output,
            duration,
        } => recorder::run_manual_record_cli(cfg, targets, layout, title, output, duration).await,
        Commands::Enrichment { action } => cmd_enrichment(&cfg, &cfg_path, action),
        Commands::Enrich {
            path,
            dry_run,
            recheck,
            force,
            replay_gain,
            lyrics,
            cover,
            metadata,
            limit,
        } => {
            let opts = enrich_cmd::EnrichOptions {
                path,
                dry_run,
                recheck,
                force,
                replay_gain,
                lyrics,
                cover,
                metadata,
                limit,
            };
            let summary = enrich_cmd::run_enrich_command(&cfg, &opts).await?;
            if summary.failed > 0 {
                anyhow::bail!("enrich completed with {} failed file(s)", summary.failed);
            }
            Ok(())
        }
        Commands::Split {
            input,
            format,
            bitrate,
            mixdown,
            dry_run,
            force,
        } => {
            let opts = split_cmd::SplitOptions {
                input,
                output_dir: cli.output_dir.is_some().then(|| cfg.resolved_output_dir()),
                format: format.or(cli.output_format),
                bitrate_kbps: bitrate.unwrap_or(cfg.audio.bitrate_kbps),
                mixdown,
                dry_run,
                force,
                quiet: false,
            };
            split_cmd::run_split_command(&opts).map(|_| ())
        }
        Commands::Format { format, bitrate } => cmd_format(&cfg, &cfg_path, format, bitrate),
        Commands::ListStreams | Commands::InitConfig { .. } | Commands::Ctl { .. } => {
            unreachable!()
        }
        Commands::Status => cmd_status(&cfg, &cfg_path).await,
        Commands::List => cmd_list(&cfg),
        Commands::VerifyIndex => cmd_verify_index(&cfg),
    }
}

fn format_enrichment_providers(cfg: &Config) -> String {
    let mut providers = Vec::new();
    if cfg.enrichment.musicbrainz {
        providers.push("musicbrainz");
    }
    if cfg.enrichment.lrclib {
        providers.push("lrclib");
    }
    if cfg.enrichment.deezer_itunes {
        providers.push("deezer/itunes");
    }
    if providers.is_empty() {
        "none".to_string()
    } else {
        providers.join(", ")
    }
}

fn cmd_enrichment(cfg: &Config, cfg_path: &Path, action: EnrichmentAction) -> Result<()> {
    let new_state = match action {
        EnrichmentAction::Status => {
            println!(
                "Metadata enrichment : {} (providers: {})",
                if cfg.enrichment.enabled {
                    "enabled"
                } else {
                    "disabled"
                },
                format_enrichment_providers(cfg)
            );
            println!("Config path         : {}", cfg_path.display());
            return Ok(());
        }
        EnrichmentAction::On => Config::persist_enrichment_enabled(cfg_path, Some(true))?,
        EnrichmentAction::Off => Config::persist_enrichment_enabled(cfg_path, Some(false))?,
        EnrichmentAction::Toggle => Config::persist_enrichment_enabled(cfg_path, None)?,
    };

    println!(
        "Metadata enrichment {} (persisted to {})",
        if new_state { "enabled" } else { "disabled" },
        cfg_path.display()
    );
    Ok(())
}

fn cmd_format(
    cfg: &Config,
    cfg_path: &Path,
    new_format: Option<OutputFormat>,
    new_bitrate: Option<u32>,
) -> Result<()> {
    if new_format.is_none() && new_bitrate.is_none() {
        println!("Output format : {}", cfg.audio.format);
        match cfg.audio.format {
            OutputFormat::Flac => {
                println!("Compression   : level {}", cfg.audio.flac_compression_level);
            }
            OutputFormat::Wav => {
                println!(
                    "Encoding      : Lossless PCM/Float (bit_depth: {})",
                    cfg.stream.bit_depth
                );
            }
            OutputFormat::Mp3 | OutputFormat::Opus | OutputFormat::Ogg | OutputFormat::M4a => {
                println!("Bitrate       : {} kbps", cfg.audio.bitrate_kbps);
            }
        }
        println!("Config path   : {}", cfg_path.display());
        return Ok(());
    }

    let saved = Config::persist_audio_format(cfg_path, new_format, new_bitrate)?;
    println!(
        "Saved output format '{}' (bitrate: {} kbps) to {}",
        saved.format,
        saved.bitrate_kbps,
        cfg_path.display()
    );
    if let Err(err) = check_format_requirements(saved.format) {
        eprintln!("Warning: {err}");
    }
    Ok(())
}

async fn cmd_list_streams() -> Result<()> {
    println!("=== Active MPRIS Players (D-Bus) ===");
    match zbus::Connection::session().await {
        Ok(conn) => {
            let players = list_mpris_players(&conn).await?;
            if players.is_empty() {
                println!("  (none active)");
            } else {
                for bus in players {
                    let short = bus.strip_prefix("org.mpris.MediaPlayer2.").unwrap_or(&bus);
                    let status = match query_player_snapshot(&conn, &bus).await {
                        Ok(snap) => {
                            let track = snap
                                .metadata
                                .as_ref()
                                .map(|m| format!("{} - {}", m.primary_artist(), m.title))
                                .unwrap_or_else(|| "no track".to_string());
                            format!("{:?} | {}", snap.status, track)
                        }
                        Err(_) => "unreachable".to_string(),
                    };
                    println!("  - mpris_player: \"{short}\" ({bus}) -> {status}");
                }
            }
        }
        Err(err) => {
            println!("  (unable to connect to session D-Bus: {err})");
        }
    }

    println!("\n=== Active PipeWire Audio Targets (pw-dump) ===");
    match PwGraphSnapshot::fetch_once().await {
        Ok(pw_snap) => {
            if pw_snap.nodes.is_empty() {
                println!("  (none active)");
            } else {
                for node in &pw_snap.nodes {
                    println!(
                        "  - serial: {:<5} id: {:<4} state: {:<9} fmt: {:<22} class: {:<20} app: {:<18} binary: {:<14} node: {:<18} media: {:<16} vol: {}",
                        node.serial,
                        node.id,
                        node.state.as_str(),
                        node.display_format(),
                        node.media_class,
                        node.app_name,
                        node.binary_name,
                        node.node_name,
                        node.media_name,
                        node.display_volume()
                    );
                }
            }

            let virtual_sinks: Vec<_> = pw_snap
                .sinks
                .iter()
                .filter(|s| s.recorder_role.as_deref() == Some(CAPTURE_SINK_ROLE))
                .collect();
            if !virtual_sinks.is_empty() || !pw_snap.loopbacks.is_empty() {
                println!("\n=== Active PipeWire Recorder Virtual Sink / Loopback ===");
                for sink in virtual_sinks {
                    println!(
                        "  - capture sink  : serial: {:<5} id: {:<4} node: {:<28} desc: \"{}\" vol: {}",
                        sink.serial,
                        sink.id,
                        sink.node_name,
                        sink.description,
                        sink.display_volume()
                    );
                }
                for lb in &pw_snap.loopbacks {
                    println!(
                        "  - playback mixer: serial: {:<5} id: {:<4} node: {:<28} app: \"{}\" vol: {}",
                        lb.serial,
                        lb.id,
                        lb.node_name,
                        lb.app_name,
                        lb.display_volume()
                    );
                }
            }
        }
        Err(err) => {
            println!("  (unable to query pw-dump: {err})");
        }
    }

    Ok(())
}

async fn cmd_status(cfg: &Config, cfg_path: &Path) -> Result<()> {
    let index_path = cfg.resolved_index_path();
    let index = RecordedIndex::load(&index_path)?;

    println!("Config path         : {}", cfg_path.display());
    println!(
        "Output directory    : {}",
        cfg.resolved_output_dir().display()
    );
    println!("Path template       : {}", cfg.path_template);
    println!(
        "Index path          : {} ({} tracks)",
        index_path.display(),
        index.entries.len()
    );
    println!("Target MPRIS player : {}", cfg.stream.mpris_player);
    println!("Target PW stream    : {}", cfg.stream.pipewire_target);
    if cfg.stream.auto_follow.enabled {
        let allow = if cfg.stream.auto_follow.allowlist.is_empty() {
            "any".to_string()
        } else {
            format!("[{}]", cfg.stream.auto_follow.allowlist.join(", "))
        };
        let deny = if cfg.stream.auto_follow.denylist.is_empty() {
            "none".to_string()
        } else {
            format!("[{}]", cfg.stream.auto_follow.denylist.join(", "))
        };
        println!("Auto-follow MPRIS2  : enabled (allowlist={allow}, denylist={deny})");
    } else {
        println!("Auto-follow MPRIS2  : disabled");
    }
    if cfg.manual.default_targets.is_empty() {
        println!(
            "Manual defaults     : (fallback to stream.pipewire_target, layout={})",
            cfg.manual.layout
        );
    } else {
        println!(
            "Manual defaults     : [{}] (layout={})",
            cfg.manual.default_targets.join(", "),
            cfg.manual.layout
        );
    }
    match cfg.audio.format {
        OutputFormat::Flac => println!(
            "Output format       : flac (compression level {}, verify={})",
            cfg.audio.flac_compression_level, cfg.stream.bit_exact.verify_flac
        ),
        OutputFormat::Wav => println!(
            "Output format       : wav (lossless PCM/Float, bit_depth={})",
            cfg.stream.bit_depth
        ),
        fmt => println!(
            "Output format       : {} ({} kbps)",
            fmt, cfg.audio.bitrate_kbps
        ),
    }
    println!(
        "Capture format      : rate={}, channels={}, bit_depth={}",
        cfg.stream.sample_rate, cfg.stream.channels, cfg.stream.bit_depth
    );
    println!(
        "Bit-exact options   : audit={}, strict={}, match_clock_rate={}, verify_flac={}",
        cfg.stream.bit_exact.audit,
        cfg.stream.bit_exact.strict,
        cfg.stream.bit_exact.match_clock_rate,
        cfg.stream.bit_exact.verify_flac
    );
    println!("ReplayGain tags     : {}", cfg.audio.add_replay_gain);
    println!("Trim silence        : {}", cfg.audio.trim_silence);
    println!("Enforce 100% volume : {}", cfg.stream.enforce_unity_volume);
    if cfg.completeness.track_end_grace_ms == 0 {
        println!("Track end grace     : 0 ms (disabled)");
    } else {
        println!(
            "Track end grace     : {} ms",
            cfg.completeness.track_end_grace_ms
        );
    }
    let sd = &cfg.completeness.silence_detection;
    if sd.enabled {
        println!(
            "Silence detection   : enabled (threshold={:.1} dBFS, no_stream={} ms, leading={} ms, mid_track={} ms, min_audible={:.0}%)",
            sd.effective_threshold_db(),
            sd.no_stream_timeout_ms,
            sd.max_leading_silence_ms,
            sd.max_mid_track_silence_ms,
            sd.effective_min_audible_ratio() * 100.0,
        );
    } else {
        println!("Silence detection   : disabled");
    }
    let effective_lang = pick_language(cfg.language.as_deref());
    match normalize_language(cfg.language.as_deref()) {
        Some(configured) if configured == effective_lang => {
            println!("Language            : {effective_lang}");
        }
        Some(configured) => {
            println!("Language            : {effective_lang} (configured: {configured})");
        }
        None => {
            println!("Language            : {effective_lang} (auto)");
        }
    }
    println!(
        "Metadata enrichment : {} (providers: {})",
        if cfg.enrichment.enabled {
            "enabled"
        } else {
            "disabled"
        },
        format_enrichment_providers(cfg)
    );
    if cfg.stream.virtual_sink.enabled {
        println!(
            "Virtual sink        : enabled (sink=\"{}\", playback=\"{}\", auto_route={})",
            cfg.stream.virtual_sink.sink_name,
            cfg.stream.virtual_sink.playback_name,
            cfg.stream.virtual_sink.auto_route
        );
    } else {
        println!("Virtual sink        : disabled");
    }
    if cfg.ipc.enable_socket {
        println!(
            "IPC Unix socket     : enabled ({})",
            cfg.ipc.effective_socket_path().display()
        );
    } else {
        println!("IPC Unix socket     : disabled");
    }

    let mut matched_bus: Option<String> = None;
    let mut matched_pid: Option<u32> = None;
    if let Ok(conn) = zbus::Connection::session().await {
        let found = if cfg.stream.auto_follow.enabled {
            let (candidates, _) =
                recorder::discover_auto_follow_candidates(&conn, &cfg.stream.auto_follow).await?;
            recorder::select_auto_follow_player(
                &candidates,
                &cfg.stream.auto_follow,
                recorder::AutoFollowState::default(),
            )
        } else {
            find_active_player_bus(&conn, &cfg.stream.mpris_player).await?
        };
        match found {
            Some(bus) => {
                matched_pid = resolve_bus_pid(&conn, &bus).await.ok();
                println!("Matched MPRIS bus   : {bus}");
                matched_bus = Some(bus);
            }
            None => println!("Matched MPRIS bus   : (not currently running)"),
        }
    } else {
        println!("Matched MPRIS bus   : (no D-Bus session available)");
    }

    let pw_snap = PwGraphSnapshot::fetch_once().await;
    if let Ok(ref pw_snap) = pw_snap {
        println!("PipeWire clock      : {}", pw_snap.clock.display_summary());
        let matched_node = if cfg.stream.auto_follow.enabled {
            matched_bus.as_deref().and_then(|bus| {
                let short = mpris_short_name(bus).unwrap_or(bus);
                find_matching_node_for_player(&pw_snap.nodes, short, matched_pid).cloned()
            })
        } else {
            find_matching_node(&pw_snap.nodes, &cfg.stream.pipewire_target)
        };
        match matched_node {
            Some(node) => {
                println!(
                    "Matched PW stream   : id={} serial={} app=\"{}\" state={} fmt=\"{}\" vol={}",
                    node.id,
                    node.serial,
                    node.app_name,
                    node.state,
                    node.display_format(),
                    node.display_volume()
                );
                let spec = negotiate_pcm_spec(cfg, Some(&node), Some(&pw_snap.clock));
                println!(
                    "Negotiated capture  : {} Hz / {}ch / {} ({}-bit)",
                    spec.sample_rate,
                    spec.channels,
                    spec.format,
                    spec.bit_depth()
                );
                if cfg.stream.bit_exact.audit || cfg.stream.bit_exact.strict {
                    let (status, detail) = evaluate_bit_exact_status(&node, &spec, &pw_snap.clock);
                    match detail {
                        Some(hint) => println!("Bit-exact audit     : {status} — {hint}"),
                        None => println!("Bit-exact audit     : {status}"),
                    }
                } else {
                    println!("Bit-exact audit     : disabled");
                }
            }
            None => println!("Matched PW stream   : (no active PipeWire stream found)"),
        }
    } else {
        println!("PipeWire clock      : (pw-dump unavailable)");
        println!("Matched PW stream   : (pw-dump unavailable)");
    }

    if cfg.stream.virtual_sink.enabled {
        match pw_snap {
            Ok(ref pw_snap) => {
                match pw_snap.find_sink_by_name(&cfg.stream.virtual_sink.sink_name) {
                    Some(sink) => println!(
                        "Active virtual sink : id={} serial={} node=\"{}\" vol={}",
                        sink.id,
                        sink.serial,
                        sink.node_name,
                        sink.display_volume()
                    ),
                    None => println!("Active virtual sink : (not currently active)"),
                }
                let expected_node = cfg.stream.virtual_sink.playback_node_name();
                if let Some(lb) = pw_snap.find_loopback_by_name(&expected_node) {
                    println!(
                        "Loopback playback   : id={} serial={} mixer=\"{}\" vol={}",
                        lb.id,
                        lb.serial,
                        lb.app_name,
                        lb.display_volume()
                    );
                } else {
                    println!("Loopback playback   : (not currently active)");
                }
            }
            Err(_) => println!("Active virtual sink : (pw-dump unavailable)"),
        }
    }

    Ok(())
}

fn cmd_list(cfg: &Config) -> Result<()> {
    let index_path = cfg.resolved_index_path();
    let index = RecordedIndex::load(&index_path)?;
    if index.entries.is_empty() {
        println!("No recorded tracks in {}", index_path.display());
        return Ok(());
    }
    for (i, entry) in index.entries.iter().enumerate() {
        println!(
            "{:4}. {} - {} [{}] ({}s) -> {}",
            i + 1,
            entry.artist,
            entry.title,
            entry.album,
            entry.duration_ms / 1000,
            entry.file_path.display()
        );
    }
    Ok(())
}

fn cmd_verify_index(cfg: &Config) -> Result<()> {
    let index_path = cfg.resolved_index_path();
    let mut index = RecordedIndex::load(&index_path)?;
    let removed = index.prune_missing();
    index.save(&index_path)?;
    println!(
        "Pruned {removed} missing/duplicate entries; {} entries remain in {}",
        index.entries.len(),
        index_path.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn cli_definition_and_format_flags_parse_cleanly() {
        Cli::command().debug_assert();

        let init = Cli::try_parse_from(["pipewire-recorder", "init-config", "--format", "json"])
            .expect("init-config --format json");
        assert!(matches!(
            init.command,
            Some(Commands::InitConfig {
                format: CliConfigFormat::Json,
                ..
            })
        ));
        assert!(init.output_format.is_none());

        let run = Cli::try_parse_from(["pipewire-recorder", "--output-format", "opus", "run"])
            .expect("--output-format opus run");
        assert_eq!(run.output_format, Some(OutputFormat::Opus));

        let fmt = Cli::try_parse_from(["pipewire-recorder", "format", "mp3", "--bitrate", "192"])
            .expect("format mp3 --bitrate 192");
        assert!(matches!(
            fmt.command,
            Some(Commands::Format {
                format: Some(OutputFormat::Mp3),
                bitrate: Some(192),
            })
        ));

        let enr_run = Cli::try_parse_from(["pipewire-recorder", "--enrichment", "run"])
            .expect("--enrichment run");
        assert_eq!(enr_run.enrichment, Some(true));
        assert!(matches!(enr_run.command, Some(Commands::Run { .. })));

        let enr_false = Cli::try_parse_from(["pipewire-recorder", "--enrichment=false", "run"])
            .expect("--enrichment=false run");
        assert_eq!(enr_false.enrichment, Some(false));

        let providers = Cli::try_parse_from([
            "pipewire-recorder",
            "--musicbrainz=false",
            "--lrclib=true",
            "--deezer-itunes",
            "--recheck-after-days",
            "14",
            "run",
        ])
        .expect("provider overrides");
        assert_eq!(providers.musicbrainz, Some(false));
        assert_eq!(providers.lrclib, Some(true));
        assert_eq!(providers.deezer_itunes, Some(true));
        assert_eq!(providers.recheck_after_days, Some(14));
        assert!(matches!(enr_false.command, Some(Commands::Run { .. })));

        let vs_run = Cli::try_parse_from(["pipewire-recorder", "--virtual-sink", "run"])
            .expect("--virtual-sink run");
        assert_eq!(vs_run.virtual_sink, Some(true));
        assert!(matches!(vs_run.command, Some(Commands::Run { .. })));

        let af_on = Cli::try_parse_from(["pipewire-recorder", "--auto-follow", "run"])
            .expect("--auto-follow run");
        assert_eq!(af_on.auto_follow, Some(true));
        assert!(matches!(af_on.command, Some(Commands::Run { .. })));

        let af_off = Cli::try_parse_from(["pipewire-recorder", "--auto-follow=false", "status"])
            .expect("--auto-follow=false status");
        assert_eq!(af_off.auto_follow, Some(false));

        let strict_on = Cli::try_parse_from(["pipewire-recorder", "--strict-bit-exact", "run"])
            .expect("--strict-bit-exact run");
        assert_eq!(strict_on.strict_bit_exact, Some(true));

        let strict_off =
            Cli::try_parse_from(["pipewire-recorder", "--strict-bit-exact=false", "status"])
                .expect("--strict-bit-exact=false status");
        assert_eq!(strict_off.strict_bit_exact, Some(false));

        let enr_toggle = Cli::try_parse_from(["pipewire-recorder", "enrichment", "toggle"])
            .expect("enrichment toggle");
        assert!(matches!(
            enr_toggle.command,
            Some(Commands::Enrichment {
                action: EnrichmentAction::Toggle
            })
        ));

        let enrich = Cli::try_parse_from([
            "pipewire-recorder",
            "retag",
            "--path",
            "/tmp/music",
            "--dry-run",
            "--recheck",
            "--force",
            "--lyrics",
            "--cover",
            "--limit",
            "5",
        ])
        .expect("retag alias with flags");
        assert!(matches!(
            enrich.command,
            Some(Commands::Enrich {
                path: Some(_),
                dry_run: true,
                recheck: true,
                force: true,
                lyrics: true,
                cover: true,
                metadata: false,
                replay_gain: false,
                limit: Some(5),
            })
        ));

        let split = Cli::try_parse_from([
            "pipewire-recorder",
            "split",
            "/tmp/session.flac",
            "--mixdown",
            "--format",
            "opus",
            "--bitrate",
            "192",
            "--dry-run",
            "--output-dir",
            "/tmp/stems",
        ])
        .expect("split with flags");
        assert_eq!(split.output_dir.as_deref(), Some("/tmp/stems"));
        assert!(matches!(
            split.command,
            Some(Commands::Split {
                format: Some(OutputFormat::Opus),
                bitrate: Some(192),
                mixdown: true,
                dry_run: true,
                force: false,
                ..
            })
        ));

        let split_global_fmt = Cli::try_parse_from([
            "pipewire-recorder",
            "split",
            "/tmp/session.flac",
            "--output-format",
            "mp3",
        ])
        .expect("split with global --output-format");
        assert_eq!(split_global_fmt.output_format, Some(OutputFormat::Mp3));
        assert!(matches!(
            split_global_fmt.command,
            Some(Commands::Split { format: None, .. })
        ));

        let record_multi = Cli::try_parse_from([
            "pipewire-recorder",
            "record",
            "--target",
            "alsa_output.pci-0000_00_1f.3.analog-stereo",
            "--target",
            "alsa_input.usb-microphone",
            "--layout",
            "separate-channels",
            "--title",
            "Session Notes",
            "--output",
            "/tmp/session.flac",
            "--duration",
            "60",
        ])
        .expect("record multi-stream flags");
        assert!(matches!(
            record_multi.command,
            Some(Commands::Record {
                ref targets,
                layout: Some(MultiStreamLayout::SeparateChannels),
                ref title,
                ref output,
                duration: Some(60),
            }) if targets == &vec![
                "alsa_output.pci-0000_00_1f.3.analog-stereo".to_string(),
                "alsa_input.usb-microphone".to_string(),
            ] && title.as_deref() == Some("Session Notes")
              && output.as_deref() == Some(Path::new("/tmp/session.flac"))
        ));

        let record_mka =
            Cli::try_parse_from(["pipewire-recorder", "record", "--layout", "multi-track"])
                .expect("record --layout multi-track");
        assert!(matches!(
            record_mka.command,
            Some(Commands::Record {
                ref targets,
                layout: Some(MultiStreamLayout::MultiTrack),
                title: None,
                output: None,
                duration: None,
            }) if targets.is_empty()
        ));

        let record_mix =
            Cli::try_parse_from(["pipewire-recorder", "record", "--layout", "mix-down"])
                .expect("record --layout mix-down");
        assert!(matches!(
            record_mix.command,
            Some(Commands::Record {
                layout: Some(MultiStreamLayout::MixDown),
                ..
            })
        ));
    }

    #[test]
    fn cli_run_socket_and_ctl_subcommands_parse_cleanly() {
        Cli::command().debug_assert();

        let run_no_sock = Cli::try_parse_from(["pipewire-recorder", "run", "--no-socket"])
            .expect("run --no-socket");
        assert!(matches!(
            run_no_sock.command,
            Some(Commands::Run {
                no_socket: true,
                socket: None,
                ..
            })
        ));

        let run_sock = Cli::try_parse_from([
            "pipewire-recorder",
            "run",
            "--ipc",
            "--paused",
            "--socket",
            "/tmp/custom.sock",
        ])
        .expect("run --socket");
        assert!(matches!(
            run_sock.command,
            Some(Commands::Run {
                ipc: true,
                paused: true,
                no_socket: false,
                socket: Some(ref p),
            }) if p == Path::new("/tmp/custom.sock")
        ));

        // --no-socket and --socket conflict
        assert!(
            Cli::try_parse_from([
                "pipewire-recorder",
                "run",
                "--no-socket",
                "--socket",
                "/tmp/a.sock"
            ])
            .is_err()
        );

        let ctl_status =
            Cli::try_parse_from(["pipewire-recorder", "ctl", "status"]).expect("ctl status");
        assert!(matches!(
            ctl_status.command,
            Some(Commands::Ctl {
                socket: None,
                action: ctl_cmd::CtlAction::Status { json: false },
            })
        ));

        let ctl_status_json = Cli::try_parse_from([
            "pipewire-recorder",
            "ctl",
            "--socket",
            "/tmp/test.sock",
            "status",
            "--json",
        ])
        .expect("ctl --socket status --json");
        assert!(matches!(
            ctl_status_json.command,
            Some(Commands::Ctl {
                socket: Some(ref p),
                action: ctl_cmd::CtlAction::Status { json: true },
            }) if p == Path::new("/tmp/test.sock")
        ));

        // --socket also works after the ctl action
        let ctl_pause = Cli::try_parse_from([
            "pipewire-recorder",
            "ctl",
            "pause",
            "--socket",
            "/tmp/after.sock",
        ])
        .expect("ctl pause --socket");
        assert!(matches!(
            ctl_pause.command,
            Some(Commands::Ctl {
                socket: Some(ref p),
                action: ctl_cmd::CtlAction::Pause,
            }) if p == Path::new("/tmp/after.sock")
        ));

        for (subcmd, expected) in [
            ("resume", ctl_cmd::CtlAction::Resume),
            ("toggle", ctl_cmd::CtlAction::Toggle),
            ("stop-manual", ctl_cmd::CtlAction::StopManual),
            ("cancel-manual", ctl_cmd::CtlAction::CancelManual),
            ("subscribe", ctl_cmd::CtlAction::Subscribe),
            ("attach", ctl_cmd::CtlAction::Attach),
        ] {
            let parsed = Cli::try_parse_from(["pipewire-recorder", "ctl", subcmd])
                .unwrap_or_else(|e| panic!("ctl {subcmd} failed: {e}"));
            assert!(matches!(
                parsed.command,
                Some(Commands::Ctl {
                    socket: None,
                    ref action,
                }) if *action == expected
            ));
        }

        let toggle_manual = Cli::try_parse_from([
            "pipewire-recorder",
            "ctl",
            "toggle-manual",
            "--target",
            "alsa_output.pci",
            "--target",
            "alsa_input.usb",
            "--layout",
            "multi-track",
            "--title",
            "Meeting",
        ])
        .expect("ctl toggle-manual");
        assert!(matches!(
            toggle_manual.command,
            Some(Commands::Ctl {
                action: ctl_cmd::CtlAction::ToggleManual {
                    ref targets,
                    layout: Some(MultiStreamLayout::MultiTrack),
                    ref title,
                },
                ..
            }) if targets == &vec!["alsa_output.pci".to_string(), "alsa_input.usb".to_string()]
                && title.as_deref() == Some("Meeting")
        ));

        let start_manual = Cli::try_parse_from([
            "pipewire-recorder",
            "ctl",
            "start-manual",
            "--target",
            "mic",
            "--layout",
            "mix-down",
            "--title",
            "Voice Memo",
        ])
        .expect("ctl start-manual");
        assert!(matches!(
            start_manual.command,
            Some(Commands::Ctl {
                action: ctl_cmd::CtlAction::StartManual {
                    ref targets,
                    layout: Some(MultiStreamLayout::MixDown),
                    ref title,
                },
                ..
            }) if targets == &vec!["mic".to_string()] && title.as_deref() == Some("Voice Memo")
        ));

        let set_target = Cli::try_parse_from([
            "pipewire-recorder",
            "ctl",
            "set-target",
            "--player",
            "firefox",
            "--pipewire-target",
            "firefox",
        ])
        .expect("ctl set-target");
        assert_eq!(set_target.player.as_deref(), Some("firefox"));
        assert_eq!(set_target.pipewire_target.as_deref(), Some("firefox"));
        assert!(matches!(
            set_target.command,
            Some(Commands::Ctl {
                action: ctl_cmd::CtlAction::SetTarget,
                ..
            })
        ));
    }
}

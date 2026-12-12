use std::future::Future;
use std::io::ErrorKind;
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use clap::Subcommand;
use serde_json::Value;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::mpsc;

use crate::config::{MultiStreamLayout, current_uid};
use crate::ipc::IpcCommand;

const INITIAL_CACHE_WAIT: Duration = Duration::from_millis(250);
const CTL_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum CtlAction {
    /// Show live status from the running daemon
    Status {
        /// Output the raw Snapshot JSON event
        #[arg(long)]
        json: bool,
    },
    /// Pause automatic recording
    Pause,
    /// Resume automatic recording
    Resume,
    /// Toggle automatic recording between enabled and paused
    Toggle,
    /// Toggle manual recording (starts if idle, stops and saves if active)
    ToggleManual {
        /// PipeWire target matcher (repeatable; defaults to manual.default_targets or stream.pipewire_target)
        #[arg(long = "target")]
        targets: Vec<String>,
        /// Multi-stream output layout (separate-channels, multi-track, mix-down)
        #[arg(long, value_enum)]
        layout: Option<MultiStreamLayout>,
        /// Optional title metadata for the recording
        #[arg(long)]
        title: Option<String>,
    },
    /// Start a manual recording
    StartManual {
        /// PipeWire target matcher (repeatable; defaults to manual.default_targets or stream.pipewire_target)
        #[arg(long = "target")]
        targets: Vec<String>,
        /// Multi-stream output layout (separate-channels, multi-track, mix-down)
        #[arg(long, value_enum)]
        layout: Option<MultiStreamLayout>,
        /// Optional title metadata for the recording
        #[arg(long)]
        title: Option<String>,
    },
    /// Stop and save the active manual recording
    StopManual,
    /// Cancel and discard the active manual recording
    CancelManual,
    /// Switch target MPRIS player and PipeWire stream live (pass --player and --pipewire-target)
    SetTarget,
    /// Stream live NDJSON events from the daemon to stdout
    Subscribe,
    /// Bidirectional NDJSON bridge (socket <-> stdout/stdin) for external clients such as corona-plugins
    Attach,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CtlRequest {
    Status {
        json: bool,
    },
    Pause,
    Resume,
    Toggle,
    ToggleManual {
        targets: Vec<String>,
        layout: Option<MultiStreamLayout>,
        title: Option<String>,
    },
    StartManual {
        targets: Vec<String>,
        layout: Option<MultiStreamLayout>,
        title: Option<String>,
    },
    StopManual,
    CancelManual,
    SetTarget {
        mpris_player: String,
        pipewire_target: String,
    },
    Subscribe,
    Attach,
}

impl CtlRequest {
    pub fn from_action(
        action: CtlAction,
        player: Option<String>,
        pipewire_target: Option<String>,
    ) -> Result<Self> {
        Ok(match action {
            CtlAction::Status { json } => Self::Status { json },
            CtlAction::Pause => Self::Pause,
            CtlAction::Resume => Self::Resume,
            CtlAction::Toggle => Self::Toggle,
            CtlAction::ToggleManual {
                targets,
                layout,
                title,
            } => Self::ToggleManual {
                targets,
                layout,
                title,
            },
            CtlAction::StartManual {
                targets,
                layout,
                title,
            } => Self::StartManual {
                targets,
                layout,
                title,
            },
            CtlAction::StopManual => Self::StopManual,
            CtlAction::CancelManual => Self::CancelManual,
            CtlAction::SetTarget => {
                let mpris_player = player
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                let pipewire_target = pipewire_target
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                match (mpris_player, pipewire_target) {
                    (Some(mpris_player), Some(pipewire_target)) => Self::SetTarget {
                        mpris_player,
                        pipewire_target,
                    },
                    _ => bail!(
                        "ctl set-target requires both --player <MPRIS> and --pipewire-target <PW>"
                    ),
                }
            }
            CtlAction::Subscribe => Self::Subscribe,
            CtlAction::Attach => Self::Attach,
        })
    }
}

pub async fn run_ctl_command(socket_path: &Path, request: CtlRequest) -> Result<()> {
    let mut stdout = tokio::io::stdout();
    if matches!(request, CtlRequest::Attach) {
        let stream = connect_socket(socket_path).await?;
        let (read_half, write_half) = stream.into_split();
        // Read stdin on a detached OS thread rather than `tokio::io::stdin()` (whose
        // `spawn_blocking` read cannot be cancelled and would block `Runtime::drop()` on
        // daemon exit or SIGTERM/SIGINT while stdin remains open).
        let (stdin_tx, stdin_rx) = mpsc::channel::<std::io::Result<String>>(32);
        std::thread::spawn(move || {
            use std::io::BufRead;
            let stdin = std::io::stdin();
            let mut reader = std::io::BufReader::new(stdin.lock());
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) => break,
                    Ok(_) => {
                        if stdin_tx
                            .blocking_send(Ok(std::mem::take(&mut line)))
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(err) => {
                        let _ = stdin_tx.blocking_send(Err(err));
                        break;
                    }
                }
            }
        });
        return run_attach_channel(
            BufReader::new(read_half),
            write_half,
            stdin_rx,
            &mut stdout,
            wait_for_termination_signal(),
        )
        .await;
    }

    run_ctl_with_io(
        socket_path,
        request,
        &b""[..],
        &mut stdout,
        wait_for_termination_signal(),
    )
    .await
}

async fn connect_socket(socket_path: &Path) -> Result<UnixStream> {
    let stream = UnixStream::connect(socket_path).await.with_context(|| {
        format!(
            "could not connect to pipewire-recorder daemon at {} (is `pipewire-recorder run` running?)",
            socket_path.display()
        )
    })?;
    #[cfg(unix)]
    {
        let expected_uid = current_uid();
        let cred = stream.peer_cred().with_context(|| {
            format!(
                "failed verifying peer credentials on IPC socket {}",
                socket_path.display()
            )
        })?;
        if cred.uid() != expected_uid {
            bail!(
                "refusing IPC connection to {}: daemon UID {} does not match current UID {}",
                socket_path.display(),
                cred.uid(),
                expected_uid
            );
        }
    }
    Ok(stream)
}

async fn send_command(writer: &mut OwnedWriteHalf, cmd: &IpcCommand) -> Result<()> {
    let mut line = serde_json::to_string(cmd).context("failed to serialize IPC command")?;
    line.push('\n');
    writer
        .write_all(line.as_bytes())
        .await
        .context("failed to send command to daemon socket")?;
    writer
        .flush()
        .await
        .context("failed to flush command to daemon socket")?;
    Ok(())
}

enum ReadEvent {
    Event(String, Value),
    Eof,
    Timeout,
}

/// Cancel-safe line reader: the caller owns `buf` so any partial line buffered before a timeout
/// is preserved on the next call.
async fn read_event_until(
    reader: &mut BufReader<OwnedReadHalf>,
    buf: &mut String,
    deadline: Instant,
) -> Result<ReadEvent> {
    loop {
        let now = Instant::now();
        if now >= deadline {
            return Ok(ReadEvent::Timeout);
        }
        let remaining = deadline - now;
        match tokio::time::timeout(remaining, reader.read_line(buf)).await {
            Err(_) => return Ok(ReadEvent::Timeout),
            Ok(Err(err)) => return Err(err).context("failed reading from daemon socket"),
            Ok(Ok(0)) => {
                if buf.trim().is_empty() {
                    buf.clear();
                    return Ok(ReadEvent::Eof);
                }
                let raw = std::mem::take(buf);
                let trimmed = raw.trim();
                let val: Value = serde_json::from_str(trimmed)
                    .with_context(|| format!("invalid JSON event from daemon: {trimmed}"))?;
                return Ok(ReadEvent::Event(trimmed.to_string(), val));
            }
            Ok(Ok(_)) => {
                let raw = std::mem::take(buf);
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let val: Value = serde_json::from_str(trimmed)
                    .with_context(|| format!("invalid JSON event from daemon: {trimmed}"))?;
                return Ok(ReadEvent::Event(trimmed.to_string(), val));
            }
        }
    }
}

/// Reads the initial `Snapshot` pushed by the Unix socket hub upon connect, falling back to an
/// explicit `get_snapshot` request if none was cached yet. Skips unrelated non-snapshot events
/// (including background broadcast errors).
async fn read_initial_snapshot(
    reader: &mut BufReader<OwnedReadHalf>,
    buf: &mut String,
    writer: &mut OwnedWriteHalf,
) -> Result<(String, Value)> {
    let total_deadline = Instant::now() + CTL_TIMEOUT;
    let cache_deadline = Instant::now() + INITIAL_CACHE_WAIT;
    let mut requested_snapshot = false;

    loop {
        let step_deadline = if requested_snapshot {
            total_deadline
        } else {
            cache_deadline.min(total_deadline)
        };
        match read_event_until(reader, buf, step_deadline).await? {
            ReadEvent::Event(raw, val) => {
                if val.get("type").and_then(Value::as_str) == Some("snapshot") {
                    return Ok((raw, val));
                }
            }
            ReadEvent::Eof => bail!("daemon closed IPC socket before sending snapshot"),
            ReadEvent::Timeout => {
                if !requested_snapshot && Instant::now() < total_deadline {
                    send_command(writer, &IpcCommand::GetSnapshot).await?;
                    requested_snapshot = true;
                } else {
                    bail!("timed out waiting for snapshot from daemon");
                }
            }
        }
    }
}

async fn wait_for_confirming_snapshot(
    reader: &mut BufReader<OwnedReadHalf>,
    buf: &mut String,
    predicate: impl Fn(&Value) -> bool,
) -> Result<(String, Value)> {
    let deadline = Instant::now() + CTL_TIMEOUT;
    loop {
        match read_event_until(reader, buf, deadline).await? {
            ReadEvent::Event(raw, val) => match val.get("type").and_then(Value::as_str) {
                Some("error") => {
                    let msg = val
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("daemon returned an error");
                    bail!("{msg}");
                }
                Some("snapshot") if predicate(&val) => return Ok((raw, val)),
                _ => continue,
            },
            ReadEvent::Eof => bail!("daemon closed IPC socket before confirming command"),
            ReadEvent::Timeout => bail!("timed out waiting for confirmation from daemon"),
        }
    }
}

fn is_clean_socket_eof(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        ErrorKind::BrokenPipe | ErrorKind::ConnectionReset
    )
}

async fn write_line_allowing_broken_pipe<W: AsyncWrite + Unpin>(
    writer: &mut W,
    bytes: &[u8],
) -> Result<bool> {
    match writer.write_all(bytes).await {
        Ok(()) => {}
        Err(err) if err.kind() == ErrorKind::BrokenPipe => return Ok(false),
        Err(err) => return Err(err).context("failed writing output"),
    }
    match writer.flush().await {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == ErrorKind::BrokenPipe => Ok(false),
        Err(err) => Err(err).context("failed flushing output"),
    }
}

pub async fn run_ctl_with_io<R, W, F>(
    socket_path: &Path,
    request: CtlRequest,
    stdin: R,
    stdout: &mut W,
    cancel: F,
) -> Result<()>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
    F: Future<Output = ()>,
{
    let stream = connect_socket(socket_path).await?;
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut line_buf = String::new();

    match request {
        CtlRequest::Status { json } => {
            let (raw, val) =
                read_initial_snapshot(&mut reader, &mut line_buf, &mut write_half).await?;
            let out = if json {
                format!("{raw}\n")
            } else {
                format_human_status(&val)
            };
            let _ = write_line_allowing_broken_pipe(stdout, out.as_bytes()).await?;
            Ok(())
        }
        CtlRequest::Pause => {
            let _ = read_initial_snapshot(&mut reader, &mut line_buf, &mut write_half).await?;
            send_command(&mut write_half, &IpcCommand::SetEnabled { enabled: false }).await?;
            send_command(&mut write_half, &IpcCommand::GetSnapshot).await?;
            let _ = wait_for_confirming_snapshot(&mut reader, &mut line_buf, |v| {
                v.get("recording_enabled").and_then(Value::as_bool) == Some(false)
            })
            .await?;
            let _ = write_line_allowing_broken_pipe(stdout, b"Recording paused\n").await?;
            Ok(())
        }
        CtlRequest::Resume => {
            let _ = read_initial_snapshot(&mut reader, &mut line_buf, &mut write_half).await?;
            send_command(&mut write_half, &IpcCommand::SetEnabled { enabled: true }).await?;
            send_command(&mut write_half, &IpcCommand::GetSnapshot).await?;
            let _ = wait_for_confirming_snapshot(&mut reader, &mut line_buf, |v| {
                v.get("recording_enabled").and_then(Value::as_bool) == Some(true)
            })
            .await?;
            let _ = write_line_allowing_broken_pipe(stdout, b"Recording resumed\n").await?;
            Ok(())
        }
        CtlRequest::Toggle => {
            let (_raw, initial) =
                read_initial_snapshot(&mut reader, &mut line_buf, &mut write_half).await?;
            let current = initial
                .get("recording_enabled")
                .and_then(Value::as_bool)
                .ok_or_else(|| anyhow!("snapshot missing recording_enabled field"))?;
            let next = !current;
            send_command(&mut write_half, &IpcCommand::SetEnabled { enabled: next }).await?;
            send_command(&mut write_half, &IpcCommand::GetSnapshot).await?;
            let _ = wait_for_confirming_snapshot(&mut reader, &mut line_buf, |v| {
                v.get("recording_enabled").and_then(Value::as_bool) == Some(next)
            })
            .await?;
            let msg = if next {
                "Recording resumed\n"
            } else {
                "Recording paused\n"
            };
            let _ = write_line_allowing_broken_pipe(stdout, msg.as_bytes()).await?;
            Ok(())
        }
        CtlRequest::StartManual {
            targets,
            layout,
            title,
        } => {
            let _ = read_initial_snapshot(&mut reader, &mut line_buf, &mut write_half).await?;
            send_command(
                &mut write_half,
                &IpcCommand::StartManualRecording {
                    targets,
                    layout,
                    title,
                },
            )
            .await?;
            send_command(&mut write_half, &IpcCommand::GetSnapshot).await?;
            let _ = wait_for_confirming_snapshot(&mut reader, &mut line_buf, |v| {
                v.get("manual_recording").and_then(Value::as_bool) == Some(true)
            })
            .await?;
            let _ = write_line_allowing_broken_pipe(stdout, b"Manual recording started\n").await?;
            Ok(())
        }
        CtlRequest::StopManual => {
            let (_raw, initial) =
                read_initial_snapshot(&mut reader, &mut line_buf, &mut write_half).await?;
            let was_manual = initial
                .get("manual_recording")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            send_command(&mut write_half, &IpcCommand::StopManualRecording).await?;
            send_command(&mut write_half, &IpcCommand::GetSnapshot).await?;
            let _ = wait_for_confirming_snapshot(&mut reader, &mut line_buf, |v| {
                v.get("manual_recording").and_then(Value::as_bool) == Some(false)
            })
            .await?;
            let msg = if was_manual {
                "Manual recording stopped\n"
            } else {
                "No manual recording active\n"
            };
            let _ = write_line_allowing_broken_pipe(stdout, msg.as_bytes()).await?;
            Ok(())
        }
        CtlRequest::CancelManual => {
            let (_raw, initial) =
                read_initial_snapshot(&mut reader, &mut line_buf, &mut write_half).await?;
            let was_manual = initial
                .get("manual_recording")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            send_command(&mut write_half, &IpcCommand::CancelManualRecording).await?;
            send_command(&mut write_half, &IpcCommand::GetSnapshot).await?;
            let _ = wait_for_confirming_snapshot(&mut reader, &mut line_buf, |v| {
                v.get("manual_recording").and_then(Value::as_bool) == Some(false)
            })
            .await?;
            let msg = if was_manual {
                "Manual recording cancelled\n"
            } else {
                "No manual recording active\n"
            };
            let _ = write_line_allowing_broken_pipe(stdout, msg.as_bytes()).await?;
            Ok(())
        }
        CtlRequest::ToggleManual {
            targets,
            layout,
            title,
        } => {
            let (_raw, initial) =
                read_initial_snapshot(&mut reader, &mut line_buf, &mut write_half).await?;
            let was_manual = initial
                .get("manual_recording")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let expected = !was_manual;
            let cmd = if was_manual {
                IpcCommand::StopManualRecording
            } else {
                IpcCommand::StartManualRecording {
                    targets,
                    layout,
                    title,
                }
            };
            send_command(&mut write_half, &cmd).await?;
            send_command(&mut write_half, &IpcCommand::GetSnapshot).await?;
            let _ = wait_for_confirming_snapshot(&mut reader, &mut line_buf, |v| {
                v.get("manual_recording").and_then(Value::as_bool) == Some(expected)
            })
            .await?;
            let msg = if expected {
                "Manual recording started\n"
            } else {
                "Manual recording stopped\n"
            };
            let _ = write_line_allowing_broken_pipe(stdout, msg.as_bytes()).await?;
            Ok(())
        }
        CtlRequest::SetTarget {
            mpris_player,
            pipewire_target,
        } => {
            let _ = read_initial_snapshot(&mut reader, &mut line_buf, &mut write_half).await?;
            send_command(
                &mut write_half,
                &IpcCommand::SetTarget {
                    mpris_player: mpris_player.clone(),
                    pipewire_target: pipewire_target.clone(),
                },
            )
            .await?;
            send_command(&mut write_half, &IpcCommand::GetSnapshot).await?;
            let _ = wait_for_confirming_snapshot(&mut reader, &mut line_buf, |v| {
                v.get("mpris_player").and_then(Value::as_str) == Some(mpris_player.as_str())
                    && v.get("pipewire_target").and_then(Value::as_str)
                        == Some(pipewire_target.as_str())
            })
            .await?;
            let msg = format!("Target updated: mpris={mpris_player}, pipewire={pipewire_target}\n");
            let _ = write_line_allowing_broken_pipe(stdout, msg.as_bytes()).await?;
            Ok(())
        }
        CtlRequest::Subscribe => run_subscribe(reader, stdout, cancel).await,
        CtlRequest::Attach => run_attach(reader, write_half, stdin, stdout, cancel).await,
    }
}

async fn run_subscribe<W, F>(
    mut reader: BufReader<OwnedReadHalf>,
    stdout: &mut W,
    cancel: F,
) -> Result<()>
where
    W: AsyncWrite + Unpin,
    F: Future<Output = ()>,
{
    tokio::pin!(cancel);
    let mut line = String::new();
    loop {
        line.clear();
        tokio::select! {
            biased;
            _ = &mut cancel => return Ok(()),
            res = reader.read_line(&mut line) => {
                match res {
                    Ok(0) => return Ok(()),
                    Ok(_) => {
                        if !write_line_allowing_broken_pipe(stdout, line.as_bytes()).await? {
                            return Ok(());
                        }
                    }
                    Err(err) if is_clean_socket_eof(&err) => return Ok(()),
                    Err(err) => return Err(err).context("failed reading event from daemon socket"),
                }
            }
        }
    }
}

/// Bidirectional NDJSON bridge reading stdin lines from a channel (so production callers can read
/// OS stdin on a detached thread without blocking Tokio's `Runtime::drop()`).
/// Cleanly disconnects and exits on stdin EOF, socket EOF, BrokenPipe/ConnectionReset, or signal
/// without ever sending a `shutdown` command to the daemon.
async fn run_attach_channel<W, F>(
    mut sock_reader: BufReader<OwnedReadHalf>,
    mut sock_writer: OwnedWriteHalf,
    mut stdin_rx: mpsc::Receiver<std::io::Result<String>>,
    stdout: &mut W,
    cancel: F,
) -> Result<()>
where
    W: AsyncWrite + Unpin,
    F: Future<Output = ()>,
{
    let sock_to_stdout = async {
        let mut line = String::new();
        loop {
            line.clear();
            match sock_reader.read_line(&mut line).await {
                Ok(0) => return Ok::<(), anyhow::Error>(()),
                Ok(_) => {
                    if !write_line_allowing_broken_pipe(stdout, line.as_bytes()).await? {
                        return Ok(());
                    }
                }
                Err(err) if is_clean_socket_eof(&err) => return Ok(()),
                Err(err) => return Err(err).context("failed reading from daemon socket"),
            }
        }
    };

    let stdin_to_sock = async {
        while let Some(res) = stdin_rx.recv().await {
            let line = res.context("failed reading command from stdin")?;
            if let Err(err) = sock_writer.write_all(line.as_bytes()).await {
                if is_clean_socket_eof(&err) {
                    return Ok(());
                }
                return Err(err).context("failed writing command to daemon socket");
            }
            if let Err(err) = sock_writer.flush().await {
                if is_clean_socket_eof(&err) {
                    return Ok(());
                }
                return Err(err).context("failed flushing command to daemon socket");
            }
        }
        Ok(())
    };

    tokio::pin!(cancel);
    tokio::select! {
        biased;
        _ = &mut cancel => Ok(()),
        res = sock_to_stdout => res,
        res = stdin_to_sock => res,
    }
}

async fn run_attach<R, W, F>(
    sock_reader: BufReader<OwnedReadHalf>,
    sock_writer: OwnedWriteHalf,
    mut stdin: R,
    stdout: &mut W,
    cancel: F,
) -> Result<()>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
    F: Future<Output = ()>,
{
    let (stdin_tx, stdin_rx) = mpsc::channel::<std::io::Result<String>>(32);
    let feed = async {
        let mut line = String::new();
        loop {
            line.clear();
            match stdin.read_line(&mut line).await {
                Ok(0) => break,
                Ok(_) => {
                    if stdin_tx.send(Ok(std::mem::take(&mut line))).await.is_err() {
                        break;
                    }
                }
                Err(err) => {
                    let _ = stdin_tx.send(Err(err)).await;
                    break;
                }
            }
        }
        drop(stdin_tx);
    };
    let bridge = run_attach_channel(sock_reader, sock_writer, stdin_rx, stdout, cancel);
    tokio::pin!(feed);
    tokio::pin!(bridge);
    tokio::select! {
        res = &mut bridge => res,
        _ = &mut feed => bridge.await,
    }
}

pub fn format_human_status(snap: &Value) -> String {
    let mut out = String::new();
    let enabled = snap
        .get("recording_enabled")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let manual = snap
        .get("manual_recording")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let capturing = snap
        .get("capturing")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let state = if manual {
        "manual recording"
    } else if !enabled {
        "paused"
    } else if capturing {
        "recording"
    } else {
        "idle (armed)"
    };
    out.push_str(&format!("State          : {state}\n"));
    out.push_str(&format!(
        "Auto recording : {}\n",
        if enabled { "enabled" } else { "paused" }
    ));
    out.push_str(&format!(
        "Capturing      : {}\n",
        if capturing { "yes" } else { "no" }
    ));

    let player_cfg = snap
        .get("mpris_player")
        .and_then(Value::as_str)
        .unwrap_or("");
    let pw_cfg = snap
        .get("pipewire_target")
        .and_then(Value::as_str)
        .unwrap_or("");
    out.push_str(&format!(
        "Target         : mpris={} / pipewire={}\n",
        if player_cfg.is_empty() {
            "(unset)"
        } else {
            player_cfg
        },
        if pw_cfg.is_empty() { "(unset)" } else { pw_cfg }
    ));

    let format = snap
        .get("output_format")
        .and_then(Value::as_str)
        .unwrap_or("flac");
    let bitrate = snap.get("bitrate_kbps").and_then(Value::as_u64);
    match (format, bitrate) {
        ("flac" | "wav", _) => out.push_str(&format!("Format         : {format}\n")),
        (_, Some(kbps)) => out.push_str(&format!("Format         : {format} ({kbps} kbps)\n")),
        _ => out.push_str(&format!("Format         : {format}\n")),
    }

    if let Some(dir) = snap.get("output_dir").and_then(Value::as_str) {
        out.push_str(&format!("Output dir     : {dir}\n"));
    }

    if let Some(count) = snap.get("index_count").and_then(Value::as_u64) {
        out.push_str(&format!("Indexed tracks : {count}\n"));
    }

    if let Some(player) = snap.get("player").filter(|v| !v.is_null()) {
        let bus = player.get("bus").and_then(Value::as_str).unwrap_or("");
        let st = player
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        out.push_str(&format!("Player         : {st} ({bus})\n"));
    }

    if let Some(node) = snap.get("pw_node").filter(|v| !v.is_null()) {
        let name = node
            .get("app_name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .or_else(|| node.get("node_name").and_then(Value::as_str))
            .unwrap_or("node");
        let st = node
            .get("state")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        out.push_str(&format!("PipeWire node  : {name} ({st})\n"));
    }

    if let Some(track) = snap.get("track").filter(|v| !v.is_null()) {
        let artist = track.get("artist").and_then(Value::as_str).unwrap_or("");
        let title = track.get("title").and_then(Value::as_str).unwrap_or("");
        let st = track
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        let cap_s = track
            .get("captured_ms")
            .and_then(Value::as_u64)
            .unwrap_or(0)
            / 1000;
        let dur_s = track
            .get("duration_ms")
            .and_then(Value::as_u64)
            .unwrap_or(0)
            / 1000;
        let label = if artist.is_empty() {
            title.to_string()
        } else {
            format!("{artist} - {title}")
        };
        let time_part = if dur_s > 0 {
            format!("{cap_s}s/{dur_s}s")
        } else {
            format!("{cap_s}s")
        };
        if let Some(reason) = track.get("reason").and_then(Value::as_str) {
            out.push_str(&format!(
                "Active track   : {label} [{st}, {time_part}] ({reason})\n"
            ));
        } else {
            out.push_str(&format!("Active track   : {label} [{st}, {time_part}]\n"));
        }
    }

    out
}

async fn wait_for_termination_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::OutputFormat;
    use crate::ipc::{
        IPC_CAPABILITIES, IncomingIpc, IpcEvent, IpcVirtualSinkState, spawn_ipc_server,
    };

    fn make_snapshot(
        recording_enabled: bool,
        manual_recording: bool,
        mpris_player: &str,
        pipewire_target: &str,
    ) -> IpcEvent {
        IpcEvent::Snapshot {
            capabilities: IPC_CAPABILITIES.iter().map(|s| (*s).to_string()).collect(),
            recording_enabled,
            manual_recording,
            manual_targets: Vec::new(),
            manual_layout: MultiStreamLayout::SeparateChannels,
            capturing: manual_recording,
            output_dir: "/tmp/recordings".to_string(),
            output_format: OutputFormat::Flac,
            bitrate_kbps: 320,
            mpris_player: mpris_player.to_string(),
            pipewire_target: pipewire_target.to_string(),
            enforce_unity_volume: true,
            bit_exact_strict: false,
            bit_exact_status: None,
            bit_exact_detail: None,
            silence_detection_enabled: true,
            track_end_grace_ms: 3000,
            pre_roll_ms: 0,
            spool_dir: None,
            spool_threshold_mib: 64,
            language: "en".to_string(),
            enrichment_enabled: false,
            musicbrainz: true,
            lrclib: true,
            deezer_itunes: false,
            player: None,
            pw_node: None,
            virtual_sink: IpcVirtualSinkState {
                enabled: false,
                active: false,
                sink_name: "cap".to_string(),
                playback_name: "play".to_string(),
                playback_node_name: "cap.playback".to_string(),
                routed: false,
            },
            track: None,
            index_count: 7,
        }
    }

    #[tokio::test]
    async fn ctl_end_to_end_status_toggle_manual_set_target_and_error() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("daemon.sock");
        let (emitter, mut cmd_rx, _handle) = spawn_ipc_server(false, Some(sock_path.clone()))
            .await
            .unwrap();

        // In-process mock daemon loop handling commands over the real Unix socket
        let daemon_emitter = emitter.clone();
        let daemon = tokio::spawn(async move {
            let mut enabled = true;
            let mut manual = false;
            let mut mpris = "vlc".to_string();
            let mut pw = "vlc".to_string();

            daemon_emitter.emit(make_snapshot(enabled, manual, &mpris, &pw));

            while let Some(incoming) = cmd_rx.recv().await {
                let IncomingIpc::Command { cmd, reply_tx, .. } = incoming else {
                    continue;
                };
                let cmd_emitter = daemon_emitter.scoped_for_client(reply_tx);
                match cmd {
                    IpcCommand::SetEnabled { enabled: next } => {
                        enabled = next;
                        daemon_emitter.emit(make_snapshot(enabled, manual, &mpris, &pw));
                    }
                    IpcCommand::StartManualRecording { targets, .. } => {
                        if targets.iter().any(|t| t == "missing") {
                            cmd_emitter.emit_error("target 'missing' not active");
                        } else {
                            manual = true;
                            daemon_emitter.emit(make_snapshot(enabled, manual, &mpris, &pw));
                        }
                    }
                    IpcCommand::StopManualRecording | IpcCommand::CancelManualRecording => {
                        manual = false;
                        daemon_emitter.emit(make_snapshot(enabled, manual, &mpris, &pw));
                    }
                    IpcCommand::ToggleManualRecording { .. } => {
                        manual = !manual;
                        daemon_emitter.emit(make_snapshot(enabled, manual, &mpris, &pw));
                    }
                    IpcCommand::SetTarget {
                        mpris_player,
                        pipewire_target,
                    } => {
                        mpris = mpris_player;
                        pw = pipewire_target;
                        daemon_emitter.emit(make_snapshot(enabled, manual, &mpris, &pw));
                    }
                    IpcCommand::GetSnapshot => {
                        daemon_emitter.emit(make_snapshot(enabled, manual, &mpris, &pw));
                    }
                    IpcCommand::Shutdown => break,
                    _ => {}
                }
            }
        });

        // 1. status --json
        let mut out = Vec::new();
        run_ctl_with_io(
            &sock_path,
            CtlRequest::Status { json: true },
            &b""[..],
            &mut out,
            std::future::pending(),
        )
        .await
        .unwrap();
        let val: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(val["type"], "snapshot");
        assert_eq!(val["recording_enabled"], true);
        assert_eq!(val["index_count"], 7);

        // 2. status (human-readable)
        out.clear();
        run_ctl_with_io(
            &sock_path,
            CtlRequest::Status { json: false },
            &b""[..],
            &mut out,
            std::future::pending(),
        )
        .await
        .unwrap();
        let human = String::from_utf8(out.clone()).unwrap();
        assert!(human.contains("Auto recording : enabled"));
        assert!(human.contains("mpris=vlc / pipewire=vlc"));

        // 3. toggle -> pauses recording
        out.clear();
        run_ctl_with_io(
            &sock_path,
            CtlRequest::Toggle,
            &b""[..],
            &mut out,
            std::future::pending(),
        )
        .await
        .unwrap();
        assert_eq!(
            String::from_utf8(out.clone()).unwrap(),
            "Recording paused\n"
        );

        // 4. pause again (no-op still confirms cleanly via GetSnapshot)
        out.clear();
        run_ctl_with_io(
            &sock_path,
            CtlRequest::Pause,
            &b""[..],
            &mut out,
            std::future::pending(),
        )
        .await
        .unwrap();
        assert_eq!(
            String::from_utf8(out.clone()).unwrap(),
            "Recording paused\n"
        );

        // 5. resume -> enables recording
        out.clear();
        run_ctl_with_io(
            &sock_path,
            CtlRequest::Resume,
            &b""[..],
            &mut out,
            std::future::pending(),
        )
        .await
        .unwrap();
        assert_eq!(
            String::from_utf8(out.clone()).unwrap(),
            "Recording resumed\n"
        );

        // 6. start-manual error propagates as Err
        out.clear();
        let err = run_ctl_with_io(
            &sock_path,
            CtlRequest::StartManual {
                targets: vec!["missing".to_string()],
                layout: None,
                title: None,
            },
            &b""[..],
            &mut out,
            std::future::pending(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("target 'missing' not active"));

        // 7. toggle-manual on & off
        out.clear();
        run_ctl_with_io(
            &sock_path,
            CtlRequest::ToggleManual {
                targets: vec!["mic".to_string()],
                layout: Some(MultiStreamLayout::MixDown),
                title: Some("Note".to_string()),
            },
            &b""[..],
            &mut out,
            std::future::pending(),
        )
        .await
        .unwrap();
        assert_eq!(
            String::from_utf8(out.clone()).unwrap(),
            "Manual recording started\n"
        );

        out.clear();
        run_ctl_with_io(
            &sock_path,
            CtlRequest::CancelManual,
            &b""[..],
            &mut out,
            std::future::pending(),
        )
        .await
        .unwrap();
        assert_eq!(
            String::from_utf8(out.clone()).unwrap(),
            "Manual recording cancelled\n"
        );

        // 8. set-target updates live
        out.clear();
        run_ctl_with_io(
            &sock_path,
            CtlRequest::SetTarget {
                mpris_player: "firefox".to_string(),
                pipewire_target: "firefox".to_string(),
            },
            &b""[..],
            &mut out,
            std::future::pending(),
        )
        .await
        .unwrap();
        assert_eq!(
            String::from_utf8(out.clone()).unwrap(),
            "Target updated: mpris=firefox, pipewire=firefox\n"
        );

        daemon.abort();
    }

    #[tokio::test]
    async fn ctl_attach_bridges_bidirectionally_and_does_not_shutdown_daemon_on_stdin_eof() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("attach.sock");
        let (emitter, mut cmd_rx, _handle) = spawn_ipc_server(false, Some(sock_path.clone()))
            .await
            .unwrap();
        emitter.emit(make_snapshot(true, false, "vlc", "vlc"));

        // Use duplex pipes for stdin and stdout
        let (mut stdin_writer, stdin_reader) = tokio::io::duplex(1024);
        let (stdout_writer, stdout_reader) = tokio::io::duplex(4096);
        let mut stdout_lines = BufReader::new(stdout_reader);

        let sock_clone = sock_path.clone();
        let attach_task = tokio::spawn(async move {
            let mut stdout_w = stdout_writer;
            run_ctl_with_io(
                &sock_clone,
                CtlRequest::Attach,
                BufReader::new(stdin_reader),
                &mut stdout_w,
                std::future::pending(),
            )
            .await
        });

        // 1. Client receives initial cached snapshot via stdout
        let mut first_line = String::new();
        tokio::time::timeout(
            Duration::from_secs(2),
            stdout_lines.read_line(&mut first_line),
        )
        .await
        .unwrap()
        .unwrap();
        let first_val: Value = serde_json::from_str(first_line.trim()).unwrap();
        assert_eq!(first_val["type"], "snapshot");
        assert_eq!(first_val["recording_enabled"], true);

        // 2. Client writes command to stdin -> daemon receives it
        stdin_writer
            .write_all(b"{\"cmd\":\"set_enabled\",\"enabled\":false}\n")
            .await
            .unwrap();
        stdin_writer.flush().await.unwrap();
        let received = tokio::time::timeout(Duration::from_secs(2), cmd_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            received,
            IncomingIpc::Command {
                cmd: IpcCommand::SetEnabled { enabled: false },
                ..
            }
        ));

        // 3. Daemon emits updated snapshot -> client receives it via stdout
        emitter.emit(make_snapshot(false, false, "vlc", "vlc"));
        let mut second_line = String::new();
        tokio::time::timeout(
            Duration::from_secs(2),
            stdout_lines.read_line(&mut second_line),
        )
        .await
        .unwrap()
        .unwrap();
        let second_val: Value = serde_json::from_str(second_line.trim()).unwrap();
        assert_eq!(second_val["recording_enabled"], false);

        // 4. Close stdin (EOF) -> attach exits cleanly and daemon receives ClientDisconnected (NEVER Shutdown)!
        drop(stdin_writer);
        tokio::time::timeout(Duration::from_secs(2), attach_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        let disc = tokio::time::timeout(Duration::from_secs(2), cmd_rx.recv())
            .await
            .expect("attach EOF should trigger ClientDisconnected")
            .unwrap();
        assert!(matches!(disc, IncomingIpc::ClientDisconnected { .. }));
        assert!(
            cmd_rx.try_recv().is_err(),
            "ctl attach EOF must never send shutdown to daemon"
        );
    }

    #[tokio::test]
    async fn ctl_attach_exits_immediately_on_daemon_shutdown_while_stdin_stays_open() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("attach-exit.sock");
        let (emitter, _cmd_rx, handle) = spawn_ipc_server(false, Some(sock_path.clone()))
            .await
            .unwrap();
        emitter.emit(make_snapshot(true, false, "vlc", "vlc"));

        let stream = connect_socket(&sock_path).await.unwrap();
        let (read_half, write_half) = stream.into_split();
        // Keep `_stdin_tx` open forever (simulating an open stdin pipe that never sends EOF)
        let (_stdin_tx, stdin_rx) = mpsc::channel::<std::io::Result<String>>(8);
        let (stdout_writer, stdout_reader) = tokio::io::duplex(4096);
        let mut stdout_lines = BufReader::new(stdout_reader);

        let attach_task = tokio::spawn(async move {
            let mut stdout_w = stdout_writer;
            run_attach_channel(
                BufReader::new(read_half),
                write_half,
                stdin_rx,
                &mut stdout_w,
                std::future::pending(),
            )
            .await
        });

        // Wait for initial snapshot so attach is actively running
        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(2), stdout_lines.read_line(&mut line))
            .await
            .unwrap()
            .unwrap();

        // Shut down daemon while `_stdin_tx` stays open -> attach_task MUST exit promptly!
        drop(handle);
        tokio::time::timeout(Duration::from_secs(2), attach_task)
            .await
            .expect("ctl attach must not hang when daemon closes socket while stdin is open")
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn ctl_status_ignores_unrelated_broadcast_errors_before_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("ignore-err.sock");
        let (emitter, mut cmd_rx, _handle) = spawn_ipc_server(false, Some(sock_path.clone()))
            .await
            .unwrap();

        let daemon_emitter = emitter.clone();
        let daemon = tokio::spawn(async move {
            while let Some(incoming) = cmd_rx.recv().await {
                if let IncomingIpc::Command {
                    cmd: IpcCommand::GetSnapshot,
                    ..
                } = incoming
                {
                    daemon_emitter.emit_error("unrelated background error");
                    daemon_emitter.emit(make_snapshot(true, false, "vlc", "vlc"));
                }
            }
        });

        let mut out = Vec::new();
        run_ctl_with_io(
            &sock_path,
            CtlRequest::Status { json: true },
            &b""[..],
            &mut out,
            std::future::pending(),
        )
        .await
        .expect("status should ignore unrelated broadcast errors and return snapshot");
        let val: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(val["type"], "snapshot");
        daemon.abort();
    }

    #[tokio::test]
    async fn ctl_subscribe_streams_live_events_until_cancelled() {
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("subscribe.sock");
        let (emitter, _cmd_rx, _handle) = spawn_ipc_server(false, Some(sock_path.clone()))
            .await
            .unwrap();
        emitter.emit(make_snapshot(true, false, "vlc", "vlc"));

        let (stdout_writer, stdout_reader) = tokio::io::duplex(4096);
        let mut stdout_lines = BufReader::new(stdout_reader);
        let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel::<()>();

        let sock_clone = sock_path.clone();
        let sub_task = tokio::spawn(async move {
            let mut stdout_w = stdout_writer;
            run_ctl_with_io(
                &sock_clone,
                CtlRequest::Subscribe,
                &b""[..],
                &mut stdout_w,
                async {
                    let _ = cancel_rx.await;
                },
            )
            .await
        });

        let mut line1 = String::new();
        tokio::time::timeout(Duration::from_secs(2), stdout_lines.read_line(&mut line1))
            .await
            .unwrap()
            .unwrap();
        let v1: Value = serde_json::from_str(line1.trim()).unwrap();
        assert_eq!(v1["type"], "snapshot");
        assert_eq!(v1["recording_enabled"], true);

        emitter.emit(make_snapshot(false, false, "vlc", "vlc"));
        let mut line2 = String::new();
        tokio::time::timeout(Duration::from_secs(2), stdout_lines.read_line(&mut line2))
            .await
            .unwrap()
            .unwrap();
        let v2: Value = serde_json::from_str(line2.trim()).unwrap();
        assert_eq!(v2["type"], "snapshot");
        assert_eq!(v2["recording_enabled"], false);

        let _ = cancel_tx.send(());
        tokio::time::timeout(Duration::from_secs(2), sub_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn ctl_attach_fails_immediately_when_no_daemon_listening() {
        let dir = tempfile::tempdir().unwrap();
        let missing_sock = dir.path().join("missing.sock");
        let mut out = Vec::new();
        let err = run_ctl_with_io(
            &missing_sock,
            CtlRequest::Attach,
            &b""[..],
            &mut out,
            std::future::pending(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("could not connect"));
    }

    #[test]
    fn ctl_set_target_requires_both_player_and_pipewire_target() {
        assert!(CtlRequest::from_action(CtlAction::SetTarget, None, None).is_err());
        assert!(CtlRequest::from_action(CtlAction::SetTarget, Some("vlc".into()), None).is_err());
        assert!(CtlRequest::from_action(CtlAction::SetTarget, None, Some("vlc".into())).is_err());
        assert!(
            CtlRequest::from_action(CtlAction::SetTarget, Some("  ".into()), Some("vlc".into()))
                .is_err()
        );
        assert_eq!(
            CtlRequest::from_action(
                CtlAction::SetTarget,
                Some("firefox".into()),
                Some("firefox-pw".into())
            )
            .unwrap(),
            CtlRequest::SetTarget {
                mpris_player: "firefox".into(),
                pipewire_target: "firefox-pw".into(),
            }
        );
    }
}

# `pipewire-recorder`

Automatic background daemon for Linux / PipeWire that captures isolated audio streams from any MPRIS2-compatible media player, encodes complete tracks losslessly to **FLAC**, and embeds full Vorbis metadata tags and cover art.

## Features

- **Isolated PipeWire capture**: Captures only the targeted application's `Stream/Output/Audio` node — no desktop notifications, voice chat, or browser audio mixed in.
- **Optional virtual capture sink + playback loopback**: Lets you lower or mute the listening volume of your target player independently in your desktop mixer while recording remains bit-exact at 100%.
- **Gapless track transitions**: Keeps `pw-record` running across track boundaries and swaps the in-memory PCM buffer on the exact track change so song intros are never clipped.
- **Strict completeness validation**: Saves only tracks that started near `0:00`, played through to full length without seeking/scrubbing, playback speed changes (`Rate != 1.0`), or mid-track pauses (`allow_pause: false`), and stayed at unity volume. Advertisements are discarded automatically.
- **Two-stage deduplication**: Checks both a persistent JSON index (`~/.local/share/pipewire-recorder/recorded_index.json`) and whether the target file still exists on disk. If you manually delete a file, playing the track again will re-record it. With FLAC output, a bit-exact verified take with a higher sample rate or bit depth (and neither lower) replaces the existing copy, which is then deleted; manual recordings are never replaced.
- **Configurable output formats + tags + cover art + ReplayGain**: Defaults to lossless **FLAC**, with CLI-switchable & config-persisted support for `flac`, `mp3`, `opus`, `ogg`, `m4a`, and `wav` — embedding metadata tags (`TITLE`, `ARTIST`, `ALBUM`, `ALBUMARTIST` with artist fallback, `TRACKNUMBER`, `DISCNUMBER`, `DATE`, `GENRE`, `COMPOSER`, `LYRICIST`, `LYRICS`, `BPM`, `COMMENT`, `SOURCE_URL`, `TRACK_ID`), cover art (JPEG/PNG, WebP conversion via `ffmpeg`, and `data:` URIs), and optional bit-exact FLAC ReplayGain tags (`audio.add_replay_gain: true`).
- **Optional external metadata enrichment (disabled by default)**: Toggleable via CLI (`pipewire-recorder enrichment on|off|toggle`) and persisted in `config.yaml`/`config.json`. Fetches missing release dates, genres, track/disc totals, ISRCs, labels, MusicBrainz IDs, synced/plain lyrics (`.lrc` sidecar optional), and high-resolution cover art asynchronously via MusicBrainz + Cover Art Archive, LRCLIB, and optional public Deezer/iTunes search APIs.
- **YAML or JSON configuration**: Auto-generates defaults at `~/.config/pipewire-recorder/config.yaml` (also supports `config.json`).
- **Multi-player support & optional Auto-Follow MPRIS2 mode**: Works with any MPRIS2 player (Firefox, Chromium, VLC, Amberol, MPD, etc.). Either set a fixed target via config/CLI/IPC, or enable `stream.auto_follow.enabled: true` to automatically follow whichever allowed MPRIS2 player starts playing and match its PipeWire audio stream via D-Bus PID / process tree / name matching.
- **NDJSON IPC & Unix socket control (`run --ipc`, `ctl`)**: Structured JSON event stream over stdio (`run --ipc`) and an optional multi-client Unix domain socket (`$XDG_RUNTIME_DIR/pipewire-recorder.sock`, enabled by default), with a `pipewire-recorder ctl` CLI for keybindings, status-bar scripts, and desktop shell plugins (such as Corona).

---

## Requirements

Runtime tools expected in `PATH` (automatically bundled when installed via the Nix flake):

- **PipeWire**: `pw-record`, `pw-dump`, `pw-loopback`, `pw-metadata`, `pw-cli`
- **WirePlumber**: `wpctl`
- **FLAC**: `flac`, `metaflac` (default format)
- **Other output formats (`mp3`, `opus`, `ogg`, `m4a`)**: `ffmpeg`
- **HTTP cover art**: `curl`
- **WebP cover art (optional)**: `ffmpeg` (only needed to convert WebP artwork to PNG)

---

## Installation

### Prebuilt Binaries (GitHub Releases)

Download the latest release binary or tarball for `linux-x86_64` or `linux-aarch64` from the [GitHub Releases](https://github.com/jojowaldi/pipewire-recorder/releases) page, verify against `SHA256SUMS.txt`, and place `pipewire-recorder` on your `PATH`.

### Build from Source

```bash
cargo build --release
# Binary will be at target/release/pipewire-recorder
```

### Nix Flake / Home Manager / NixOS

Add the flake as an input:

```nix
# flake.nix
inputs.pipewire-recorder = {
  url = "github:jojowaldi/pipewire-recorder";
};
```

#### Option 1: Home Manager background service (`systemd --user`)

```nix
imports = [ inputs.pipewire-recorder.homeModules.default ];

services.pipewire-recorder = {
  enable = true;
  configFormat = "yaml"; # or "json"
  settings = {
    output_dir = "~/Music/Recordings";
    stream = {
      mpris_player = "vlc"; # required, see `pipewire-recorder list-streams`
      pipewire_target = "vlc"; # required
      enforce_unity_volume = true;
      virtual_sink = {
        enabled = true;
        playback_name = "PipeWire Recorder Playback";
      };
    };
  };
};
```

#### Option 2: Package-only (e.g. managed by a desktop shell plugin like Corona)

If you use a frontend/plugin that spawns and manages `pipewire-recorder run --ipc` directly, install only the package (without the `systemd` user service so only one instance runs):

```nix
home.packages = [
  inputs.pipewire-recorder.packages.${pkgs.stdenv.hostPlatform.system}.default
];
```

#### Option 3: NixOS module

```nix
imports = [ inputs.pipewire-recorder.nixosModules.default ];

services.pipewire-recorder.enable = true;
```

---

## Audio Quality, Volume & EasyEffects

`pipewire-recorder` captures the raw PCM stream **1:1 unmodified** (no normalization, no DSP, `trim_silence: false` by default). To keep recordings truly bit-exact, understand how volume works at each layer:

1. **System / master volume (headphones, speakers, hardware sink)**  
   → **No effect on recording.** Master volume is applied at the final output sink, downstream from where `pipewire-recorder` taps the application stream.

2. **EasyEffects / PipeWire filter sinks**  
   → **No effect on recording.** `pw-record --target <node-serial>` taps the application's `Stream/Output/Audio` node directly at the source — **before** audio enters `easyeffects_sink` or other virtual filters. You can keep using EQs and effects while listening without affecting recorded files.

3. **Application stream volume & player-internal normalization (important!)**
   - **Per-app mixer (`channelVolumes` on the PipeWire node) & the player's in-app volume slider (MPRIS `Volume`)**:  
     These scale the PCM samples *before* they leave the application's output ports.  
     With `stream.enforce_unity_volume: true` (the default), the daemon resets both the PipeWire node volume (`wpctl set-volume <id> 1.0`) and MPRIS `Volume` to `1.0` (100%) at track start and immediately discards the take (`VolumeAttenuated`) if the app stream is attenuated or muted mid-track.
   - **Independent listening volume (`stream.virtual_sink.enabled: true`)**:  
     If you want to turn the player down or mute it independently of other apps (e.g. chat, browser) while still recording 1:1 at 100%, enable the built-in **virtual capture sink + playback loopback** described below.
   - **Player-internal normalization**:  
     Disable any volume normalization / loudness setting inside the player. When enabled, the player scales its PCM output before PipeWire ever receives the audio.

---

## Independent Listening Volume (Virtual Capture Sink + Loopback)

Because PipeWire applies `channelVolumes` directly inside an application's `Stream/Output/Audio` node, turning down the player in your desktop mixer would normally attenuate (or invalidate) the recording.

With **`stream.virtual_sink.enabled: true`**, `pipewire-recorder` decouples capture from listening volume automatically via `pw-loopback` + `pw-metadata`:

```text
[Player: Stream/Output/Audio (stays at 100%)]
   │
   ├──▶ pw-record --target <player-serial>            (1:1 bit-exact capture at 100%)
   │
   └──▶ [pipewire_recorder_capture (virtual sink)]
           │
           ▼
        [PipeWire Recorder Playback (loopback stream)] ◀── adjust volume / mute HERE!
           │
           ▼
        [Default Sink / EasyEffects / Headphones]
```

### Enabling in `config.yaml`

```yaml
stream:
  mpris_player: "vlc"
  pipewire_target: "vlc"
  enforce_unity_volume: true
  virtual_sink:
    enabled: true
    sink_name: "pipewire_recorder_capture"
    sink_description: "PipeWire Recorder Capture (100%)"
    playback_name: "PipeWire Recorder Playback"
    playback_target: null   # null = system default (follows EasyEffects / Bluetooth switches)
    auto_route: true        # automatically routes the player to the virtual sink via pw-metadata
```

Or via CLI flag:

```bash
pipewire-recorder --virtual-sink run
```

### Usage & Notes

- **Control listening volume / mute**: Adjust **`PipeWire Recorder Playback`** in your desktop audio mixer (`pavucontrol`, Corona, Waybar, GNOME/KDE mixer, hardware mixer like `deej`). Other apps, EasyEffects, and the 100% recording remain unaffected.
- **Keep the player itself at 100%**: Leave the player's internal volume slider at 100% and disable any normalization setting in the player.
- **Never hijacks default sink**: The virtual sink is created with `priority.session = 0` and `priority.driver = 0` so WirePlumber will never promote it to the system default output device.
- **Clean teardown on exit**: Stopping the daemon (`Ctrl+C`, `SIGTERM`, or IPC `shutdown`) clears the `target.object` metadata override and stops `pw-loopback`, returning the player seamlessly to your default audio output.
- **EasyEffects compatibility (important when `virtual_sink` is enabled)**:  
  If **EasyEffects** has *"Process All Outputs"* enabled, it automatically pulls every app stream — including the target player — straight back onto `easyeffects_sink`, bypassing `PipeWire Recorder Playback`.  
  **Fix:** Add the player's application name to the **EasyEffects blocklist** (*Output → Blocklist*, or in `~/.config/easyeffects/db/easyeffectsrc` under `[StreamOutputs]` set `blocklist=<app>,<App>` and restart EasyEffects). EasyEffects will still process **`PipeWire Recorder Playback`**, so you keep all EQs/effects while listening while capture stays bit-exact.
- **Check status**: Run `pipewire-recorder status` or `pipewire-recorder list-streams` to inspect the active virtual sink and loopback playback node.

---

## Configuration (`~/.config/pipewire-recorder/`)

On first run, `pipewire-recorder` automatically creates `~/.config/pipewire-recorder/config.yaml` if no config file exists. JSON is also supported (search order: `config.yaml` → `config.yml` → `config.json`, or pass `--config <path>` explicitly).

See [config.example.yaml](./config.example.yaml) and [config.example.json](./config.example.json).

### Selecting the Player / Stream (required unless Auto-Follow is enabled)

There is no default player: `run` refuses to start until either `stream.mpris_player` and `stream.pipewire_target` are set (or passed via `--player` / `--pipewire-target`) **or** `stream.auto_follow.enabled` is `true` (or `--auto-follow`). `run --ipc` may start without a target and receive one via `set_target` or `set_auto_follow`.

1. Start your player and begin playback.
2. List all detected MPRIS players and PipeWire audio streams:
   ```bash
   pipewire-recorder list-streams
   ```
3. Configure a fixed target in `config.yaml`, e.g. for Firefox or VLC:
   ```yaml
   stream:
     mpris_player: "firefox"
     pipewire_target: "firefox"
   ```
4. **Or** enable **Auto-Follow MPRIS2 mode** so `pipewire-recorder` automatically tracks whichever allowed MPRIS2 player starts playing and resolves its PipeWire stream via D-Bus PID / process-tree / name matching:
   ```yaml
   stream:
     auto_follow:
       enabled: true
       allowlist: [] # empty = any non-denylisted player; e.g. ["firefox", "vlc"]
       denylist: ["playerctld", "kdeconnect"]
   ```
   Active recordings are never disrupted while the followed player is still playing; when it pauses, stops, or exits, auto-follow hands off automatically to the next playing allowed player. Manual recordings take full priority and pause auto-follow switching until stopped or cancelled.

### Output Directory & Path Template

```yaml
output_dir: "~/Music/Recordings"
path_template: "{artist}/{album}/{track_number} - {title}.flac"
```

Supported placeholders: `{artist}`, `{album}`, `{album_artist}`, `{track_number}`, `{disc_number}`, `{title}`, `{year}`, `{ext}`. When using the default `.flac` template with another `audio.format`, the file extension is automatically adjusted.

### Pre-Roll (late `Playing` announcements)

Some players announce a new track a few hundred ms after its audio has started. With `audio.pre_roll_ms` (e.g. `1500`, max `5000`, default `0` = off) the daemon keeps that much recent audio while `pw-record` is attached and prepends the missed part (up to the reported start position) to the new track. Recoverable audio also counts toward `completeness.max_start_offset_ms`: a track announced 3 s in with 1.5 s of pre-roll is treated as starting ~1.5 s late and is not skipped. Only audio captured after the previous track's predicted end (from its last known position and length) is ever prepended, so a stale position report at a track change cannot pull in the end of the previous track.

### PCM Spooling

```yaml
audio:
  spool_dir: null          # null = $XDG_CACHE_HOME/pipewire-recorder/spool (temp dir if unset)
  spool_threshold_mib: 64  # auto takes move from RAM to a spool file above this size; 0 = only manual takes spool
```

Manual takes always buffer raw PCM in an unlinked temp file in `spool_dir`, so they have no length limit and a crash leaves no file behind. Encoders read the buffer in 64 KiB chunks (format conversion and mixdown included), so RAM stays flat while saving long takes.

### Unix Domain Socket IPC

```yaml
ipc:
  enable_socket: true  # listen on a Unix domain socket in both `run` and `run --ipc`
  socket_path: null    # null = $XDG_RUNTIME_DIR/pipewire-recorder.sock (fallback /tmp/pipewire-recorder-<uid>/pipewire-recorder.sock)
```

The socket is created with mode `0600`, detects stale vs. active daemons on startup, and is unlinked cleanly on shutdown. Multiple clients (`ctl`, status bars, desktop shell plugins) can connect concurrently; disconnecting a socket client never stops the daemon.

---

## CLI Reference

```bash
pipewire-recorder run                  # Run the background recorder daemon (default, with Unix socket IPC)
pipewire-recorder run --paused         # Start with automatic recording paused (resume via `ctl resume`)
pipewire-recorder run --no-socket      # Disable the Unix domain socket IPC server for this run
pipewire-recorder run --socket /path   # Listen on a custom Unix domain socket path
pipewire-recorder run --ipc            # Run with NDJSON IPC on stdout/stdin (logs go to stderr)
pipewire-recorder run --ipc --paused   # Start in IPC mode with recording initially paused
pipewire-recorder ctl status           # Query live state from the running daemon (`--json` for raw Snapshot JSON)
pipewire-recorder ctl pause            # Pause automatic recording
pipewire-recorder ctl resume           # Resume automatic recording
pipewire-recorder ctl toggle           # Toggle automatic recording enabled/paused
pipewire-recorder ctl toggle-manual    # Start or stop/save manual recording (--target, --layout, --title)
pipewire-recorder ctl start-manual     # Start manual recording (--target, --layout, --title)
pipewire-recorder ctl stop-manual      # Stop and save active manual recording
pipewire-recorder ctl cancel-manual    # Cancel and discard active manual recording
pipewire-recorder ctl set-target --player firefox --pipewire-target firefox  # Switch target live
pipewire-recorder ctl subscribe        # Stream live NDJSON events from the daemon to stdout
pipewire-recorder ctl attach           # Bidirectional NDJSON bridge (socket <-> stdio; exits cleanly on EOF)
pipewire-recorder format               # Show active audio output format & bitrate/compression
pipewire-recorder format mp3 --bitrate 320  # Persist audio output format (flac|mp3|opus|ogg|m4a|wav) in config
pipewire-recorder enrichment status    # Show external metadata enrichment state (disabled by default)
pipewire-recorder enrichment on        # Persistently enable external metadata enrichment in config
pipewire-recorder enrichment off       # Persistently disable external metadata enrichment in config
pipewire-recorder enrichment toggle    # Toggle external metadata enrichment in config
pipewire-recorder enrich --dry-run     # Preview retroactive enrichment for indexed FLAC recordings
pipewire-recorder enrich --recheck     # Re-query indexed tracks for missing fields regardless of cached checks
pipewire-recorder enrich --replay-gain # Add ReplayGain tags offline to already recorded FLAC files
pipewire-recorder enrich --path ~/Music --lyrics --cover --limit 25  # Re-tag a directory losslessly
pipewire-recorder split session.flac   # One lossless file per source of a multi-channel/multi-track recording
pipewire-recorder split session.mka --output-dir ./stems --format wav  # Stems into another directory/format
pipewire-recorder split session.flac --mixdown --format opus --bitrate 192  # Stereo mixdown of all sources
pipewire-recorder split session.flac --dry-run  # Show detected sources & planned output paths only
pipewire-recorder list-streams         # List active MPRIS players & PipeWire output streams
pipewire-recorder init-config          # Write a default config file (--format yaml|json)
pipewire-recorder status               # Show loaded config, matched streams & index stats
pipewire-recorder list                 # List all recorded tracks in the index
pipewire-recorder verify-index         # Prune entries whose FLAC files no longer exist on disk
```

### Splitting multi-stream recordings

`split` reads the `STREAM_LAYOUT` tag written into multi-channel FLAC/WAV recordings (Vorbis comment, or the WAV `ICMT` comment) and the track titles of multi-track `.mka` recordings, and writes `<name> - <source>.<ext>` next to the input (or into `--output-dir`). Files without a (matching) layout tag are split into one mono file per channel (`ch1`, `ch2`, ...). `--mixdown` instead writes a single stereo `<name> - Mixdown.<ext>`: all sources are summed without normalization, mono sources go to both sides, and multi-channel sources send their odd channels (1st, 3rd, ...) left and even ones right. Output defaults to FLAC (WAV for WAV input or sources over 8 channels) at the input's bit depth; base tags are kept, the channel-layout and ReplayGain tags are dropped, embedded cover art is not copied. `.mka` tracks already in the target lossless codec (e.g. FLAC tracks split to FLAC) are stream-copied (`-c:a copy`) without re-encoding. The input is never modified; existing outputs get a ` (n)` suffix unless `--force` is passed. Each output is written to a hidden `.tmp-split-*` file first; leftovers older than an hour (e.g. from an interrupted split) are removed from the output directory by the next split and by the daemon's startup sweep. Requires `ffmpeg` and `ffprobe`.

### Global Override Flags

| Flag | Description |
|---|---|
| `--config <PATH>` | Explicit path to `config.yaml` or `config.json` |
| `--output-dir <DIR>` | Override `output_dir` |
| `--player <NAME>` | Override `stream.mpris_player` |
| `--pipewire-target <TARGET>` | Override `stream.pipewire_target` |
| `--auto-follow[=true\|false]` | Override `stream.auto_follow.enabled` |
| `--virtual-sink[=true\|false]` | Override `stream.virtual_sink.enabled` |
| `--enforce-unity-volume[=true\|false]` | Override `stream.enforce_unity_volume` |
| `--track-end-grace-ms <MS>` | Override `completeness.track_end_grace_ms` (0 = off) |
| `--pre-roll-ms <MS>` | Override `audio.pre_roll_ms` (0 = off, clamped to 5000) |
| `--spool-dir <PATH>` | Override `audio.spool_dir` |
| `--spool-threshold-mib <N>` | Override `audio.spool_threshold_mib` (0 = only manual takes spool) |
| `--output-format <FMT>` | One-shot override for `audio.format` (`flac`, `mp3`, `opus`, `ogg`, `m4a`, `wav`) |
| `--enrichment[=true\|false]` | One-shot override for `enrichment.enabled` |
| `--musicbrainz[=true\|false]` | One-shot override for `enrichment.musicbrainz` (MusicBrainz + Cover Art Archive) |
| `--lrclib[=true\|false]` | One-shot override for `enrichment.lrclib` (lyrics) |
| `--deezer-itunes[=true\|false]` | One-shot override for `enrichment.deezer_itunes` (Deezer, then iTunes, as fallback for missing date, genre, ISRC, BPM, track totals and cover art) |
| `--recheck-after-days <DAYS>` | Override `enrichment.recheck_after_days` (days before checked tracks are re-queried by `enrich`; `0` = never expire automatically) |
| `--language <LANG>` | Override `language` for skip reasons and errors (`en`, `de`); defaults to `config.language`, then `LC_ALL`, `LC_MESSAGES` or `LANG` |

---

## NDJSON IPC Protocol (`run --ipc` & Unix Socket)

When started with `pipewire-recorder run --ipc`, diagnostic logs are directed to `stderr` and `stdout`/`stdin` speak newline-delimited JSON (one JSON object per line). Closing `stdin` triggers a clean shutdown automatically.

When `ipc.enable_socket` is `true` (the default, for both `run` and `run --ipc`), the exact same NDJSON protocol is also served over `$XDG_RUNTIME_DIR/pipewire-recorder.sock` (override with `ipc.socket_path` or `--socket <PATH>`). Newly connected socket clients immediately receive the latest cached `snapshot` event, and disconnecting a socket client leaves the daemon running. Use `pipewire-recorder ctl attach` to attach an external stdio-speaking frontend (such as `corona-plugins`) to an already-running `systemd --user` daemon.

### Events (`stdout`, daemon → client)

- `{"type":"snapshot", ...}` — Full state snapshot emitted on startup, state changes, and once per second while recording (`capabilities`, `recording_enabled`, `capturing`, `output_dir`, `output_format`, `bitrate_kbps`, `mpris_player`, `pipewire_target`, `auto_follow_enabled`, `auto_follow_allowlist`, `active_mpris_player`, `enforce_unity_volume`, `track_end_grace_ms`, `pre_roll_ms`, `spool_dir` (`null` = default dir), `spool_threshold_mib`, `language`, `enrichment_enabled`, `musicbrainz`, `lrclib`, `deezer_itunes`, `player`, `pw_node`, `virtual_sink`, `track`, `index_count`). `active_mpris_player` is the short bus name of the player currently followed when `auto_follow_enabled` is `true` (or `null`). `track.spool_bytes` is the raw PCM size captured so far for the active recording (disk spool for manual takes; RAM for auto takes until they pass `audio.spool_threshold_mib`, then disk). It is set whenever `track` is present; when idle, `track` itself is `null`.
- `{"type":"track_saved","entry":{...},"index_count":42}` — Emitted after a complete track is encoded, tagged, and indexed.
- `{"type":"recent_tracks","entries":[...],"total":42}` — Most recently recorded tracks (newest first).

Entries in `track_saved` and `recent_tracks` look like `{"track_id":"...","title":"...","artist":"...","album":"...","file_path":"/abs/path.flac","recorded_at_unix":1700000000,"duration_ms":180000,"sources":["System Output","USB Microphone"]}`. `sources` (source names in channel/track order) is present only for multi-stream manual recordings whose sources stay separate (separate channels or multi-track `.mka`), i.e. the ones `split_recording` applies to; it is omitted for single-source, automatic and mixed-down recordings, and for entries saved before this field existed.
- `{"type":"streams","mpris_players":[...],"pipewire_nodes":[...]}` — Active MPRIS players and PipeWire output streams.
- `{"type":"index_verified","removed":2,"remaining":40}` — Result of `verify_index`.
- `{"type":"recording_split","source_path":"/home/me/Music/Recordings/Manual Recordings/session.flac","outputs":["/home/me/Music/Recordings/Manual Recordings/session - System Output.flac","/home/me/Music/Recordings/Manual Recordings/session - USB Microphone.flac"]}` — Result of `split_recording`. `source_path` is the canonicalized input path (symlinks resolved, so it can differ from the `file_path` that was sent); `outputs` lists the written files in source order (one `"<name> - Mixdown.<ext>"` entry with `mixdown`).
- `{"type":"error","message":"..."}` — Runtime error notification.
- `{"type":"audio_levels","peak_dbfs":-12.4,"peak_hold_dbfs":-3.2,"rms_dbfs":-18.7,"clipping":false,"channels":[{"index":0,"peak_dbfs":-12.4,"peak_hold_dbfs":-3.2,"rms_dbfs":-18.7,"clipping":false}],"sources":[{"name":"USB Microphone","peak_dbfs":-9.1,"peak_hold_dbfs":-3.2,"rms_dbfs":-15.2,"clipping":false,"silent":false}]}` — Live level meter, only after `set_level_meter` opted in and only while capturing. Levels are dBFS over the last interval, clamped to `-120..0`; `peak_hold_dbfs` is the highest peak of the last 1.5 s, then drops to the current peak; `clipping` is set at `>= -0.1 dBFS` and held for 1.5 s; `sources` is filled for multi-stream captures only (`silent` uses `completeness.silence_detection.threshold_db`). One frame with all levels at `-120` is sent when capture stops, is replaced by another capture, or delivers no audio for at least two intervals (minimum 500 ms, checked once per second); it keeps the capture's `sources` names with `silent: true`. Advertised as `"level_meter"` in `snapshot.capabilities`.

`snapshot.capabilities` lists optional features this daemon supports: `"bit_exact"`, `"silence_detection"`, `"multi_stream"`, `"split_recording"`, `"level_meter"`, `"disk_spool"`, `"auto_follow"`, `"unix_socket"`. Clients should only offer `split_recording` when `"split_recording"` is present; `"disk_spool"` means manual takes spool PCM to disk, falling back to RAM if the spool file cannot be created; `"auto_follow"` means `set_auto_follow` and the `auto_follow_*` / `active_mpris_player` snapshot fields are supported; `"unix_socket"` advertises multi-client Unix domain socket IPC support.

### Commands (`stdin`, client → daemon)

- `{"cmd":"set_enabled","enabled":true|false}` — Pause or resume recording without stopping the virtual sink.
- `{"cmd":"set_virtual_sink","enabled":true|false}` — Toggle and persist the virtual capture sink and auto-routing at runtime.
- `{"cmd":"set_enforce_unity_volume","enabled":true|false}` — Toggle and persist 100% unity volume enforcement at runtime.
- `{"cmd":"set_output_format","format":"opus","bitrate_kbps":192}` — Switch and persist audio output format (`flac`, `mp3`, `opus`, `ogg`, `m4a`, `wav`) and optional bitrate.
- `{"cmd":"set_enrichment","enabled":true|false}` — Toggle and persist external metadata enrichment (`enrichment.enabled`).
- `{"cmd":"set_enrichment_providers","musicbrainz":true,"lrclib":true,"deezer_itunes":false}` — Toggle and persist individual enrichment providers; left-out fields stay unchanged.
- `{"cmd":"set_target","mpris_player":"vlc","pipewire_target":"vlc"}` — Switch and persist target player and PipeWire stream live.
- `{"cmd":"set_auto_follow","enabled":true,"allowlist":["firefox","vlc"]}` — Toggle and persist MPRIS2 auto-follow mode live; omitting `allowlist` keeps the currently configured allowlist unchanged, and `allowlist: []` allows any non-denylisted player.
- `{"cmd":"set_track_end_grace","track_end_grace_ms":3000}` — Update and persist `completeness.track_end_grace_ms` live (0 disables it).
- `{"cmd":"set_pre_roll","pre_roll_ms":1500}` — Update and persist `audio.pre_roll_ms` live (clamped to 0..=5000; 0 disables pre-roll and frees its buffer).
- `{"cmd":"set_output_dir","output_dir":"~/Music/Recordings"}` — Update and persist `output_dir` live.
- `{"cmd":"set_spool","spool_dir":"/abs/path","threshold_mib":64}` — Update and persist `audio.spool_dir` / `audio.spool_threshold_mib`; applies to the next take. Both fields are optional (left out = unchanged); `"spool_dir":null` resets to the default directory. `spool_dir` must be absolute and is created if missing; otherwise an `error` event is emitted and the old directory is kept.
- `{"cmd":"set_language","language":"de"}` — Update and persist `language` live (`null` resets to system locale).
- `{"cmd":"get_recent","limit":20}` — Request recent recorded entries from the index.
- `{"cmd":"list_streams"}` — Request active MPRIS players and PipeWire output streams.
- `{"cmd":"verify_index"}` — Prune missing files from `recorded_index.json`.
- `{"cmd":"split_recording","file_path":"/home/me/Music/Recordings/Manual Recordings/session.flac","mixdown":false}` — Same as `pipewire-recorder split <file_path>` (or `split --mixdown` with `"mixdown":true`; `mixdown` is optional, default `false`): writes next to the input in the default format (FLAC; WAV for WAV input or sources over 8 channels), never overwrites (existing names get a ` (n)` suffix), never modifies the input. `file_path` must be an absolute path to an existing regular file inside the configured `output_dir` (checked after canonicalization, so `..` or symlinks leading outside are rejected). Runs in the background, one split at a time (further requests queue); answered with one `recording_split` event, or on any failure (invalid path, no `ffmpeg`/`ffprobe`, encoder error) with one `{"type":"error","message":"could not split \"<file_path>\": <reason>"}` (localized per `language`; `<file_path>` is the string that was sent).
- `{"cmd":"set_level_meter","enabled":true,"interval_ms":80}` — Start/stop `audio_levels` events for this session (not persisted; off by default). `interval_ms` is optional (default `80`, clamped to `50..=1000`).
- `{"cmd":"get_snapshot"}` — Request an immediate fresh `snapshot` event on demand.
- `{"cmd":"shutdown"}` — Gracefully stop capture, restore stream routing, stop loopback, and exit.

---

## License

MIT

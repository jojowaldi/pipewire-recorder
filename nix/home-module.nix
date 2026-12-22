self:
{
  config,
  lib,
  pkgs,
  ...
}:

let
  inherit (pkgs.stdenv.hostPlatform) system;
  cfg = config.services.pipewire-recorder;
  format =
    if cfg.configFormat == "json" then
      pkgs.formats.json { }
    else
      pkgs.formats.yaml { };
  configFileName = "pipewire-recorder/config.${cfg.configFormat}";
in
{
  options.services.pipewire-recorder = {
    enable = lib.mkEnableOption "PipeWire background media stream recorder";

    package = lib.mkOption {
      type = lib.types.package;
      default = self.packages.${system}.pipewire-recorder;
      description = "The pipewire-recorder package to use.";
    };

    configFormat = lib.mkOption {
      type = lib.types.enum [
        "yaml"
        "json"
      ];
      default = "yaml";
      description = "Configuration file format written to ~/.config/pipewire-recorder/config.{yaml,json}.";
    };

    settings = lib.mkOption {
      default = { };
      description = "Configuration written to ~/.config/pipewire-recorder/config.{yaml,json}.";
      type = lib.types.submodule {
        freeformType = format.type;
        options = {
          output_dir = lib.mkOption {
            type = lib.types.str;
            default = "~/Music/Recordings";
            description = "Target directory where recorded FLAC tracks are stored.";
          };
          path_template = lib.mkOption {
            type = lib.types.str;
            default = "{artist}/{album}/{track_number} - {title}.flac";
            description = "Output file path template relative to output_dir.";
          };
          index_path = lib.mkOption {
            type = lib.types.str;
            default = "~/.local/share/pipewire-recorder/recorded_index.json";
            description = "Path to the persistent deduplication index JSON file.";
          };
          language = lib.mkOption {
            type = lib.types.nullOr lib.types.str;
            default = null;
            description = "Language for user-facing messages (en, de); null auto-detects from LC_ALL/LC_MESSAGES/LANG.";
          };

          stream = {
            mpris_player = lib.mkOption {
              type = lib.types.str;
              default = "";
              example = "vlc";
              description = "Target MPRIS2 player name or bus name prefix (e.g. firefox, vlc, amberol). Required unless stream.auto_follow.enabled is true.";
            };
            pipewire_target = lib.mkOption {
              type = lib.types.str;
              default = "";
              example = "vlc";
              description = "PipeWire Stream/Output/Audio matcher (application.name, binary, node.name, media.name, or serial/id). Required unless stream.auto_follow.enabled is true.";
            };
            auto_follow = {
              enabled = lib.mkOption {
                type = lib.types.bool;
                default = false;
                description = "Automatically follow whichever allowed MPRIS2 player starts playing and resolve its PipeWire stream via D-Bus PID / name matching.";
              };
              allowlist = lib.mkOption {
                type = lib.types.listOf lib.types.str;
                default = [ ];
                description = "Allowed MPRIS2 players (short name, base name, or bus prefix). Empty allows any non-denylisted player.";
              };
              denylist = lib.mkOption {
                type = lib.types.listOf lib.types.str;
                default = [
                  "playerctld"
                  "kdeconnect"
                ];
                description = "MPRIS2 players to never auto-follow (always excluded even when allowlist is empty).";
              };
            };
            sample_rate = lib.mkOption {
              type = lib.types.either (lib.types.enum [ "auto" ]) lib.types.ints.positive;
              default = "auto";
              description = "PCM capture sample rate in Hz, or \"auto\" to follow the source stream's native rate.";
            };
            channels = lib.mkOption {
              type = lib.types.either (lib.types.enum [ "auto" ]) lib.types.ints.positive;
              default = "auto";
              description = "Number of audio channels to capture, or \"auto\" to follow the source stream's native channel count.";
            };
            bit_depth = lib.mkOption {
              type = lib.types.enum [
                "auto"
                "16"
                "24"
                "32"
                "f32"
              ];
              default = "auto";
              description = "Capture bit depth (\"auto\" follows the source stream's native format; \"16\", \"24\", \"32\", or \"f32\").";
            };
            bit_exact = {
              audit = lib.mkOption {
                type = lib.types.bool;
                default = true;
                description = "Detect and report PipeWire graph clock resampling or bit-depth/channel conversion.";
              };
              strict = lib.mkOption {
                type = lib.types.bool;
                default = false;
                description = "Discard automatic takes when bit-exact audit status is not verified.";
              };
              match_clock_rate = lib.mkOption {
                type = lib.types.bool;
                default = false;
                description = "Opt-in: temporarily set PipeWire clock.force-rate via pw-metadata to match the source sample rate (restored on idle/shutdown).";
              };
              verify_flac = lib.mkOption {
                type = lib.types.bool;
                default = true;
                description = "Pass --verify to flac to verify encoded frames against the input PCM.";
              };
            };
            enforce_unity_volume = lib.mkOption {
              type = lib.types.bool;
              default = true;
              description = "Enforce 1.0 (100%) MPRIS and PipeWire stream volume for bit-exact recording; discard if attenuated.";
            };

            virtual_sink = {
              enabled = lib.mkOption {
                type = lib.types.bool;
                default = false;
                description = "Spawn a virtual PipeWire capture sink + controllable playback loopback so you can attenuate or mute listening volume independently while capturing 100% bit-exact audio.";
              };
              sink_name = lib.mkOption {
                type = lib.types.str;
                default = "pipewire_recorder_capture";
                description = "Internal PipeWire node.name for the virtual capture Audio/Sink.";
              };
              sink_description = lib.mkOption {
                type = lib.types.str;
                default = "PipeWire Recorder Capture (100%)";
                description = "Human-readable description for the virtual capture Audio/Sink.";
              };
              playback_name = lib.mkOption {
                type = lib.types.str;
                default = "PipeWire Recorder Playback";
                description = "Mixer label of the loopback playback stream where you control listening volume/mute.";
              };
              playback_target = lib.mkOption {
                type = lib.types.nullOr lib.types.str;
                default = null;
                description = "Optional PipeWire target sink (node.name or object.serial) for the loopback playback stream (null follows default sink / EasyEffects).";
              };
              auto_route = lib.mkOption {
                type = lib.types.bool;
                default = true;
                description = "Automatically route the target app's PipeWire stream to the virtual capture sink via pw-metadata.";
              };
            };
          };

          completeness = {
            max_start_offset_ms = lib.mkOption {
              type = lib.types.ints.unsigned;
              default = 2500;
              description = "Maximum allowed playback start position (ms) to accept a track recording.";
            };
            track_end_grace_ms = lib.mkOption {
              type = lib.types.ints.unsigned;
              default = 3000;
              description = "A jump back to the start reported this close to the end of a track counts as the track ending, not as a seek (0 disables it).";
            };
            duration_tolerance_ms = lib.mkOption {
              type = lib.types.ints.unsigned;
              default = 3000;
              description = "Maximum allowed deviation (ms) from expected track length.";
            };
            min_completion_ratio = lib.mkOption {
              type = lib.types.float;
              default = 0.97;
              description = "Minimum captured duration ratio (0.0-1.0) required to save a track.";
            };
            allow_pause = lib.mkOption {
              type = lib.types.bool;
              default = false;
              description = "Whether mid-track pausing keeps the take valid (false ensures splice-free captures).";
            };
            silence_detection = {
              enabled = lib.mkOption {
                type = lib.types.bool;
                default = true;
                description = "Detect silent audio streams (remote playback device / muted stream) and discard silent automatic takes.";
              };
              threshold_db = lib.mkOption {
                type = lib.types.float;
                default = -80.0;
                description = "Amplitude threshold in dBFS below which audio frames are treated as silence.";
              };
              no_stream_timeout_ms = lib.mkOption {
                type = lib.types.ints.unsigned;
                default = 5000;
                description = "Timeout (ms) when MPRIS is Playing with 0 ms audio and a missing/suspended PipeWire node (0 disables it).";
              };
              max_leading_silence_ms = lib.mkOption {
                type = lib.types.ints.unsigned;
                default = 10000;
                description = "Maximum continuous silence (ms) from track start before aborting an automatic take (0 disables it).";
              };
              max_mid_track_silence_ms = lib.mkOption {
                type = lib.types.ints.unsigned;
                default = 15000;
                description = "Maximum continuous silence (ms) mid-track before aborting an automatic take (0 disables it).";
              };
              min_audible_ratio = lib.mkOption {
                type = lib.types.float;
                default = 0.05;
                description = "Minimum fraction of audible frames (0.0-1.0) required at finalization to save an automatic take.";
              };
            };
          };

          audio = {
            format = lib.mkOption {
              type = lib.types.enum [
                "flac"
                "mp3"
                "opus"
                "ogg"
                "m4a"
                "wav"
              ];
              default = "flac";
              description = "Audio output format (flac, mp3, opus, ogg, m4a, wav).";
            };
            flac_compression_level = lib.mkOption {
              type = lib.types.ints.between 0 8;
              default = 5;
              description = "FLAC compression level (0-8).";
            };
            bitrate_kbps = lib.mkOption {
              type = lib.types.ints.positive;
              default = 320;
              description = "Target bitrate in kbps for lossy output formats (mp3, opus, ogg, m4a).";
            };
            add_replay_gain = lib.mkOption {
              type = lib.types.bool;
              default = true;
              description = "Write REPLAYGAIN_TRACK_GAIN / REPLAYGAIN_TRACK_PEAK tags via metaflac without altering PCM samples.";
            };
            trim_silence = lib.mkOption {
              type = lib.types.bool;
              default = false;
              description = "Trim leading/trailing digital silence (false keeps 1:1 untouched stream frames).";
            };
            silence_threshold_db = lib.mkOption {
              type = lib.types.float;
              default = -60.0;
              description = "Threshold in dBFS used when trim_silence is enabled.";
            };
            max_trim_ms = lib.mkOption {
              type = lib.types.ints.unsigned;
              default = 1500;
              description = "Maximum milliseconds trimmed from start/end when trim_silence is enabled.";
            };
            idle_timeout_secs = lib.mkOption {
              type = lib.types.ints.unsigned;
              default = 15;
              description = "Seconds to keep pw-record alive while playback is paused/stopped.";
            };
            pre_roll_ms = lib.mkOption {
              type = lib.types.ints.unsigned;
              default = 0;
              description = "Recent capture audio (ms, max 5000) prepended to a track whose player reports Playing late (0 = disabled).";
            };
            spool_dir = lib.mkOption {
              type = lib.types.nullOr lib.types.str;
              default = null;
              description = "Directory for temporary raw PCM spool files (null = $XDG_CACHE_HOME/pipewire-recorder/spool).";
            };
            spool_threshold_mib = lib.mkOption {
              type = lib.types.ints.unsigned;
              default = 64;
              description = "Auto takes move from RAM to a spool file once they exceed this many MiB (0 = only manual takes spool).";
            };
          };

          enrichment = {
            enabled = lib.mkOption {
              type = lib.types.bool;
              default = false;
              description = "Enable asynchronous external metadata enrichment (disabled by default).";
            };
            musicbrainz = lib.mkOption {
              type = lib.types.bool;
              default = true;
              description = "Query MusicBrainz and Cover Art Archive for missing release metadata and cover art.";
            };
            lrclib = lib.mkOption {
              type = lib.types.bool;
              default = true;
              description = "Query LRCLIB for plain and synced lyrics.";
            };
            deezer_itunes = lib.mkOption {
              type = lib.types.bool;
              default = false;
              description = "Enable public Deezer / iTunes catalog search API fallback.";
            };
            prefer_high_res_cover = lib.mkOption {
              type = lib.types.bool;
              default = true;
              description = "Prefer higher-resolution cover art from enrichment providers when available.";
            };
            write_lrc_sidecar = lib.mkOption {
              type = lib.types.bool;
              default = false;
              description = "Write a .lrc sidecar file next to the audio file when synced lyrics are found.";
            };
            timeout_secs = lib.mkOption {
              type = lib.types.ints.positive;
              default = 10;
              description = "HTTP timeout in seconds per enrichment provider request.";
            };
            recheck_after_days = lib.mkOption {
              type = lib.types.ints.unsigned;
              default = 30;
              description = "Re-query previously checked tracks in enrich after this many days (0 disables automatic expiry).";
            };
          };

          manual = {
            default_targets = lib.mkOption {
              type = lib.types.listOf lib.types.str;
              default = [ ];
              description = "Optional default PipeWire targets for multi-stream manual recording (empty falls back to stream.pipewire_target).";
            };
            layout = lib.mkOption {
              type = lib.types.enum [
                "separate_channels"
                "multi_track"
                "mix_down"
              ];
              default = "separate_channels";
              description = "Multi-stream manual recording layout (separate_channels, multi_track, or mix_down).";
            };
          };

          ipc = {
            enable_socket = lib.mkOption {
              type = lib.types.bool;
              default = true;
              description = "Listen on a Unix domain socket for NDJSON IPC (`pipewire-recorder ctl` and desktop shell plugins).";
            };
            socket_path = lib.mkOption {
              type = lib.types.nullOr lib.types.str;
              default = null;
              description = "Custom Unix domain socket path (null defaults to $XDG_RUNTIME_DIR/pipewire-recorder.sock, fallback /tmp/pipewire-recorder-<uid>/pipewire-recorder.sock).";
            };
          };
        };
      };
    };
  };

  config = lib.mkIf cfg.enable {
    home.packages = [ cfg.package ];

    xdg.configFile.${configFileName} = {
      source = format.generate "pipewire-recorder-config.${cfg.configFormat}" cfg.settings;
    };

    systemd.user.services.pipewire-recorder = {
      Unit = {
        Description = "PipeWire Media Stream Recorder";
        After = [
          "pipewire.service"
          "wireplumber.service"
          "dbus.service"
        ];
        X-RestartTriggers = [
          "${config.xdg.configFile.${configFileName}.source}"
          "${cfg.package}"
        ];
      };

      Service = {
        ExecStart = "${lib.getExe cfg.package} --config ${config.xdg.configHome}/${configFileName} run";
        Restart = "on-failure";
        RestartSec = 5;
        # SIGTERM only the recorder, so it can pause the player before pw-loopback goes
        KillMode = "mixed";
      };

      Install.WantedBy = [ "default.target" ];
    };
  };
}

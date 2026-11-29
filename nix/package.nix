{
  lib,
  rustPlatform,
  makeWrapper,
  pkg-config,
  pipewire,
  wireplumber,
  flac,
  ffmpeg-headless,
  curl,
}:

rustPlatform.buildRustPackage {
  pname = "pipewire-recorder";
  version = "0.1.0";

  src = ./..;

  cargoLock.lockFile = ../Cargo.lock;

  nativeBuildInputs = [
    makeWrapper
    pkg-config
  ];

  nativeCheckInputs = [
    flac
    ffmpeg-headless
    curl
  ];

  postFixup = ''
    wrapProgram $out/bin/pipewire-recorder --prefix PATH : ${
      lib.makeBinPath [
        pipewire
        wireplumber
        flac
        ffmpeg-headless
        curl
      ]
    }
  '';

  meta = with lib; {
    description = "Background PipeWire stream recorder with MPRIS metadata, cover art, completeness validation, and deduplication";
    license = licenses.mit;
    platforms = platforms.linux;
    mainProgram = "pipewire-recorder";
  };
}

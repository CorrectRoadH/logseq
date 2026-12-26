{
  lib,
  stdenv,
  fetchurl,
  autoPatchelfHook,
  copyDesktopItems,
  makeDesktopItem,
  makeWrapper,
  unzip,
  wrapGAppsHook3,

  alsa-lib,
  at-spi2-core,
  cairo,
  cups,
  dbus,
  expat,
  glib,
  gtk3,
  libaio,
  libgbm,
  libGL,
  libnotify,
  libpulseaudio,
  libsecret,
  libva,
  libx11,
  libxcb,
  libxcomposite,
  libxdamage,
  libxext,
  libxfixes,
  libxkbcommon,
  libxrandr,
  nspr,
  nss,
  pango,
  pipewire,
  systemd,
  vulkan-loader,
  wayland,
  xdg-utils,

  version,
  source,
}:

stdenv.mkDerivation {
  pname = "logseq";
  inherit version;

  src = fetchurl { inherit (source) url hash; };

  # The zip has no top-level directory. Unpacking it into its own one keeps the
  # build's env-vars file, and with it gcc and the zip, out of the closure.
  sourceRoot = "logseq";
  unpackPhase = ''
    runHook preUnpack
    unzip -q $src -d $sourceRoot
    runHook postUnpack
  '';

  nativeBuildInputs = [
    autoPatchelfHook
    copyDesktopItems
    makeWrapper
    unzip
    wrapGAppsHook3
  ];

  buildInputs = [
    alsa-lib
    at-spi2-core
    cairo
    cups
    dbus
    expat
    glib
    gtk3
    libaio # zvec diskann plugin
    libgbm
    libsecret # keytar
    libx11
    libxcb
    libxcomposite
    libxdamage
    libxext
    libxfixes
    libxkbcommon
    libxrandr
    nspr
    nss
    pango
    stdenv.cc.cc.lib
    systemd # libudev
  ];

  # Opened with dlopen, some of them from the bundled .so files, so they have to
  # be on the rpath of every ELF file and not only of the executables.
  appendRunpaths = [
    (lib.makeLibraryPath [
      libGL
      libnotify
      libpulseaudio
      libva
      pipewire
      vulkan-loader
      wayland
    ])
  ];

  dontConfigure = true;
  dontBuild = true;
  dontStrip = true;
  dontWrapGApps = true;

  installPhase = ''
    runHook preInstall

    mkdir -p $out/opt/logseq
    cp -r . $out/opt/logseq
    install -Dm644 ${./logseq.png} $out/share/icons/hicolor/512x512/apps/logseq.png

    runHook postInstall
  '';

  # Same command names as the nixpkgs package: logseq-app is the desktop app and
  # logseq is the CLI. APPIMAGE stays unset, which keeps the self-updater off.
  # wrapGAppsHook3 turns makeWrapper into the binary wrapper, which cannot expand
  # the Wayland flags, hence makeShellWrapper.
  preFixup = ''
    makeShellWrapper $out/opt/logseq/logseq $out/bin/logseq-app \
      "''${gappsWrapperArgs[@]}" \
      --unset APPIMAGE \
      --suffix PATH : ${lib.makeBinPath [ xdg-utils ]} \
      --add-flags "\''${NIXOS_OZONE_WL:+\''${WAYLAND_DISPLAY:+--ozone-platform-hint=auto --enable-features=WaylandWindowDecorations --enable-wayland-ime=true}}"

    makeShellWrapper $out/opt/logseq/logseq $out/bin/logseq \
      --set ELECTRON_RUN_AS_NODE 1 \
      --add-flags $out/opt/logseq/resources/app.asar/js/logseq-cli.js
  '';

  # Electron looks for a desktop file named after the app when it registers the
  # logseq:// handler, so the name has to stay "Logseq".
  desktopItems = [
    (makeDesktopItem {
      name = "Logseq";
      desktopName = "Logseq";
      exec = "logseq-app %U";
      icon = "logseq";
      comment = "A privacy-first, open-source platform for knowledge management and collaboration.";
      startupWMClass = "Logseq";
      mimeTypes = [ "x-scheme-handler/logseq" ];
      categories = [ "Office" ];
    })
  ];

  meta = {
    description = "Privacy-first, open-source platform for knowledge management and collaboration";
    homepage = "https://github.com/logseq/logseq";
    license = lib.licenses.agpl3Only;
    sourceProvenance = [ lib.sourceTypes.binaryNativeCode ];
    mainProgram = "logseq-app";
    platforms = [
      "x86_64-linux"
      "aarch64-linux"
    ];
  };
}

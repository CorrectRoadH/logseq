# Install on NixOS

Every release of this fork carries `logseq-nixos.tar.gz`, a flake that installs that release's Linux build on x86_64 and aarch64. Flakes have to be enabled (`nix.settings.experimental-features = [ "nix-command" "flakes" ];`). Replace `TAG` below with the release you want.

Try it, or install it for one user:

```bash
nix run https://github.com/CorrectRoadH/logseq/releases/download/TAG/logseq-nixos.tar.gz
nix profile install https://github.com/CorrectRoadH/logseq/releases/download/TAG/logseq-nixos.tar.gz
```

Install it from a NixOS configuration:

```nix
{
  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.11";
  inputs.logseq.url = "https://github.com/CorrectRoadH/logseq/releases/download/TAG/logseq-nixos.tar.gz";

  outputs = { nixpkgs, logseq, ... }: {
    nixosConfigurations.HOSTNAME = nixpkgs.lib.nixosSystem {
      modules = [
        ./configuration.nix
        ({ pkgs, ... }: {
          environment.systemPackages = [
            logseq.packages.${pkgs.stdenv.hostPlatform.system}.default
          ];
        })
      ];
    };
  };
}
```

To upgrade, change the tag in the URL. Avoid `releases/latest/download/` as a flake input: the file behind that URL changes with each release and then no longer matches `flake.lock`.

The package installs two commands, named as in nixpkgs: `logseq-app` starts the desktop app and `logseq` is the CLI. The app does not update itself on NixOS.

## Making a release

Run the `Release-Linux-NixOS` workflow with a new tag, or publish a release on GitHub and let the workflow add the files to it. Tags are versions such as `2.0.5` or `2.0.5-1`.

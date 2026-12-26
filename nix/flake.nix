{
  # Published with every release as logseq-nixos.tar.gz. The release workflow
  # adds sources.json (version, download URLs and hashes), so this directory
  # only evaluates after nix/make-release-flake.sh has packed it.
  description = "Logseq desktop app and CLI, repackaged from the release build";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.11";

  outputs =
    { self, nixpkgs }:
    let
      sources = builtins.fromJSON (builtins.readFile ./sources.json);
      forAllSystems = nixpkgs.lib.genAttrs (builtins.attrNames sources.systems);
    in
    {
      packages = forAllSystems (system: rec {
        logseq = nixpkgs.legacyPackages.${system}.callPackage ./package.nix {
          inherit (sources) version;
          source = sources.systems.${system};
        };
        default = logseq;
      });
    };
}

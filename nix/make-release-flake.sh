#!/usr/bin/env bash
# Packs the flake that a release ships for NixOS users.
#
# usage: make-release-flake.sh VERSION DOWNLOAD_URL ZIP_DIR OUTPUT_TAR_GZ
#
# DOWNLOAD_URL is the release's download directory. ZIP_DIR holds the release's
# Logseq-linux-{x86_64,arm64}-VERSION.zip files.
set -euo pipefail

version=$1
download_url=$2
zip_dir=$3
output=$4

nix_dir=$(cd "$(dirname "$0")" && pwd)
work_dir=$(mktemp -d)
trap 'rm -rf "$work_dir"' EXIT

sri() {
  local digest
  digest=$(openssl dgst -sha256 -binary "$1" | base64) && echo "sha256-$digest"
}

x64_zip="Logseq-linux-x86_64-$version.zip"
arm64_zip="Logseq-linux-arm64-$version.zip"
x64_hash=$(sri "$zip_dir/$x64_zip")
arm64_hash=$(sri "$zip_dir/$arm64_zip")

mkdir "$work_dir/logseq-nixos"
cp "$nix_dir/flake.nix" "$nix_dir/flake.lock" "$nix_dir/package.nix" \
  "$nix_dir/../resources/icons/logseq.png" "$work_dir/logseq-nixos/"

jq -n \
  --arg version "$version" \
  --arg x64_url "$download_url/$x64_zip" --arg x64_hash "$x64_hash" \
  --arg arm64_url "$download_url/$arm64_zip" --arg arm64_hash "$arm64_hash" \
  '{
    version: $version,
    systems: {
      "x86_64-linux": {url: $x64_url, hash: $x64_hash},
      "aarch64-linux": {url: $arm64_url, hash: $arm64_hash}
    }
  }' > "$work_dir/logseq-nixos/sources.json"

tar -czf "$output" -C "$work_dir" logseq-nixos

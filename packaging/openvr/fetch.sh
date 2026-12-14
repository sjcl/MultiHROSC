#!/usr/bin/env bash
# Valve の openvr_api (SteamVR との同時起動の登録に使う) を取得し、チェックサムを確かめて置く。
#   fetch.sh <windows|linux> <出力先ディレクトリ>
# ライセンス (BSD-3-Clause) を LICENSE-openvr.txt として一緒に置く。
set -euo pipefail

VERSION=v2.18.4
BASE="https://raw.githubusercontent.com/ValveSoftware/openvr/$VERSION"

platform=$1
out=$2
case "$platform" in
  windows)
    file=bin/win64/openvr_api.dll
    sha256=5d2ab20db40a68d5042ae52b1caaeabe55e9df09ffe9445ae07e1a3969ef7135
    ;;
  linux)
    file=bin/linux64/libopenvr_api.so
    sha256=d7092e7f9767fc6365fc3e1e45c1a08e96a5189df90cfc717ab54e088549c359
    ;;
  *)
    echo "unknown platform: $platform" >&2
    exit 2
    ;;
esac
license_sha256=f56ff606104d4ef18e617921a75c73ad73b5a1a1d70c69590c29de16919e04ad

mkdir -p "$out"
name=$(basename "$file")
curl -fsSL --retry 3 -o "$out/$name" "$BASE/$file"
curl -fsSL --retry 3 -o "$out/LICENSE-openvr.txt" "$BASE/LICENSE"
echo "$sha256  $out/$name" | sha256sum -c -
echo "$license_sha256  $out/LICENSE-openvr.txt" | sha256sum -c -

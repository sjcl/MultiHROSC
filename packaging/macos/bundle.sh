#!/usr/bin/env bash
# macOS 用の MultiHROSC.app を作る。
#   bundle.sh <version> <実行ファイル> <出力先ディレクトリ>
# 実行ファイルは universal (lipo 済み) を想定。macOS 上では ad-hoc 署名する。
set -euo pipefail

version=$1
binary=$2
out=$3
here=$(cd "$(dirname "$0")" && pwd)

app="$out/MultiHROSC.app"
rm -rf "$app"
mkdir -p "$app/Contents/MacOS" "$app/Contents/Resources"
sed "s/@VERSION@/$version/g" "$here/Info.plist" > "$app/Contents/Info.plist"
printf 'APPL????' > "$app/Contents/PkgInfo"
cp "$binary" "$app/Contents/MacOS/MultiHROSC"
chmod +x "$app/Contents/MacOS/MultiHROSC"

if command -v plutil >/dev/null; then
  plutil -lint "$app/Contents/Info.plist"
fi
if command -v codesign >/dev/null; then
  # 署名が無いと Apple Silicon では起動できない。開発者 ID は無いので ad-hoc 署名にする。
  codesign --force --sign - --timestamp=none "$app"
  codesign --verify --strict --verbose=2 "$app"
fi
echo "$app"

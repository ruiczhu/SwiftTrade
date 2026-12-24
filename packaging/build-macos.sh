#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
dest="$PWD/dist"
mkdir -p "$dest" "$work/image"
.venv/bin/python -m PyInstaller --windowed --onedir --noconfirm --name SwiftTrade \
  --icon "$PWD/packaging/SwiftTrade.icns" --osx-bundle-identifier io.github.ruiczhu.SwiftTrade \
  --add-data "$PWD/manual_trade.html:." --collect-data webview --hidden-import webview.platforms.cocoa \
  --hidden-import keyring.backends.macOS --collect-submodules websockets --collect-submodules python_socks \
  --specpath "$work" --workpath "$work/build" --distpath "$work/output" "$PWD/manual_trade.py"
mv "$work/output/SwiftTrade.app" "$work/image/"
app="$work/image/SwiftTrade.app"
/usr/libexec/PlistBuddy -c 'Set :CFBundleShortVersionString 0.10.0' "$app/Contents/Info.plist"
codesign --force --sign - "$app"
codesign --verify --deep --strict "$app"
ln -s /Applications "$work/image/Applications"
dmg="$dest/SwiftTrade-0.10.0-dev-macOS-$(uname -m).dmg"
hdiutil create -ov -volname SwiftTrade -srcfolder "$work/image" -format UDZO "$dmg"
hdiutil verify "$dmg"

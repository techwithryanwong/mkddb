#!/usr/bin/env bash
# Build and package mkadmin + mkddb for desktop distribution.
# Usage: scripts/package-mkadmin.sh [--out DIR]
# Env: GOOS / GOARCH override the target platform (defaults to host).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="${GOOS:-$ROOT/dist}"
while [ $# -gt 0 ]; do
  case "$1" in
    --out) OUT="$2"; shift 2 ;;
    -h|--help) sed -n '2,6p' "$0"; exit 0 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

OS="${GOOS:-$(go env GOOS)}"
ARCH="${GOARCH:-$(go env GOARCH)}"
NAME="mkadmin-${OS}-${ARCH}"
STAGE="$(mktemp -d)"
trap 'rm -rf "$STAGE"' EXIT
mkdir -p "$OUT" "$STAGE/$NAME"

echo "building mkadmin + mkddb for ${OS}/${ARCH}..."
(cd "$ROOT" && CGO_ENABLED=0 GOOS="$OS" GOARCH="$ARCH" go build -trimpath -o "$STAGE/$NAME/mkadmin" ./cmd/mkadmin)
(cd "$ROOT" && CGO_ENABLED=0 GOOS="$OS" GOARCH="$ARCH" go build -trimpath -o "$STAGE/$NAME/mkddb" ./cmd/mkddb)
cp "$ROOT/ADMIN.md" "$ROOT/ONBOARDING.md" "$ROOT/install.md" "$STAGE/$NAME/"

# Launcher for desktop mode (local DB directory by default, or pass --dsn / flags).
cat > "$STAGE/$NAME/mkadmin-desktop" <<'SH'
#!/usr/bin/env bash
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "$DIR/mkadmin" desktop "$@"
SH
chmod +x "$STAGE/$NAME/mkadmin-desktop"

if [ "$OS" = "linux" ]; then
  cat > "$STAGE/$NAME/mkadmin.desktop" <<DESK
[Desktop Entry]
Type=Application
Name=mkddb admin
Comment=Desktop management UI for mkddb
Exec=mkadmin-desktop %U
Terminal=false
Categories=Development;Database;
DESK
fi

if [ "$OS" = "darwin" ]; then
  APP="$STAGE/$NAME/mkadmin.app"
  mkdir -p "$APP/Contents/MacOS" "$APP/Contents/Resources"
  cp "$STAGE/$NAME/mkadmin" "$APP/Contents/MacOS/mkadmin"
  cat > "$APP/Contents/Info.plist" <<'PLIST'
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>CFBundleName</key><string>mkadmin</string>
  <key>CFBundleDisplayName</key><string>mkddb admin</string>
  <key>CFBundleIdentifier</key><string>local.mkddb.mkadmin</string>
  <key>CFBundleVersion</key><string>0.2.0</string>
  <key>CFBundlePackageType</key><string>APPL</string>
  <key>CFBundleExecutable</key><string>mkadmin-launcher</string>
  <key>LSMinimumSystemVersion</key><string>11.0</string>
  <key>NSHighResolutionCapable</key><true/>
</dict></plist>
PLIST
  cat > "$APP/Contents/MacOS/mkadmin-launcher" <<'SH'
#!/usr/bin/env bash
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "$DIR/mkadmin" desktop "$@"
SH
  chmod +x "$APP/Contents/MacOS/mkadmin-launcher"
fi

ARCHIVE="$OUT/${NAME}.tar.gz"
tar -C "$STAGE" -czf "$ARCHIVE" "$NAME"
echo "wrote $ARCHIVE"

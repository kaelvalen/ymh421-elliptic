#!/usr/bin/env bash
# Elliptic++ veri setinin projede kullanılan 4 CSV dosyasını data/raw/ altına indirir ve SHA-256 ile doğrular.
# Kaynak: https://github.com/git-disl/EllipticPlusPlus (Git LFS)
set -euo pipefail

cd "$(dirname "$0")/.."
DEST=data/raw
BASE="https://media.githubusercontent.com/media/git-disl/EllipticPlusPlus/main"
mkdir -p "$DEST"

# dosya | repo içi yol | sha256 (Git LFS oid)
FILES=(
  "txs_features.csv|Transactions%20Dataset|2db326ec8ddb68f1d810c1834e1ff62e0a8300378f0984a1e3b2ca82a439821b"
  "txs_classes.csv|Transactions%20Dataset|013a11742969071a906878ded0319571df0657f9b7133e5c6cdb36217bf0d240"
  "txs_edgelist.csv|Transactions%20Dataset|a35053ba68a98e4382cae2ba65b9d9e36b23b6439e02dff084971b1b72a5156e"
  "wallets_features.csv|Actors%20Dataset|317daca2810c355ddfdb8c0dab34cf11d1aa90567fe975090c7e5a901386eb77"
)

sha() { if command -v sha256sum >/dev/null; then sha256sum "$1" | cut -d' ' -f1; else shasum -a 256 "$1" | cut -d' ' -f1; fi; }

for entry in "${FILES[@]}"; do
  IFS='|' read -r name folder hash <<< "$entry"
  out="$DEST/$name"
  if [[ -f "$out" && "$(sha "$out")" == "$hash" ]]; then
    echo "[OK] $name (zaten var)"; continue
  fi
  echo "[..] $name indiriliyor"
  curl -L --fail --retry 3 --progress-bar -o "$out" "$BASE/$folder/$name"
  if [[ "$(sha "$out")" != "$hash" ]]; then
    echo "[HATA] $name: SHA-256 uyuşmuyor. GitHub LFS kotası dolmuş olabilir; README'deki Google Drive bağlantısını kullanın." >&2
    exit 1
  fi
  echo "[OK] $name"
done
echo "Tamam: $(du -sh "$DEST" | cut -f1) -> $DEST"

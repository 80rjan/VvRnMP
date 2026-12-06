#!/usr/bin/env bash
# Downloads Binance spot trades (one zip per symbol and day) into ./data
#   ./download_data.sh                       # default day and symbols
#   ./download_data.sh 2026-10-15 BTCUSDT ETHUSDT
set -euo pipefail
cd "$(dirname "$0")"

DATE="${1:-2026-10-15}"
shift || true
SYMBOLS=("$@")
[ ${#SYMBOLS[@]} -eq 0 ] && SYMBOLS=(BTCUSDT ETHUSDT SOLUSDT BNBUSDT XRPUSDT)

mkdir -p data
for s in "${SYMBOLS[@]}"; do
  f="data/${s}-trades-${DATE}.zip"
  if [ -f "$f" ]; then
    echo "already have $f"
    continue
  fi
  echo "downloading $f"
  curl -fSL -o "$f" "https://data.binance.vision/data/spot/daily/trades/${s}/${s}-trades-${DATE}.zip"
done
ls -lh data

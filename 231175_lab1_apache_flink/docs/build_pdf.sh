#!/usr/bin/env bash
# Builds docs/dokumentacija.pdf from dokumentacija.md (pandoc + headless Chrome).
set -euo pipefail
cd "$(dirname "$0")"
CHROME="${CHROME:-/Applications/Google Chrome.app/Contents/MacOS/Google Chrome}"
pandoc dokumentacija.md -s --css style.css --metadata lang=mk -o dokumentacija.html
"$CHROME" --headless=new --disable-gpu --no-pdf-header-footer \
  --print-to-pdf="$PWD/dokumentacija.pdf" "file://$PWD/dokumentacija.html" 2>/dev/null
rm dokumentacija.html
ls -l dokumentacija.pdf

#!/usr/bin/env bash
# Builds docs/SUNUM_REHBERI.pdf and docs/PRESENTATION_GUIDE.pdf from the Markdown guides.
# Run from Git Bash on Windows (Edge prints the PDF); the HTML step runs in the WSL conda env `bda`.
# Usage: bash report/build_pdfs.sh
set -euo pipefail
HERE=$(cd "$(dirname "$0")/.." && pwd)
cd "$HERE"
WIN=$(cd "$HERE" && pwd -W)                      # C:/Users/.../YZV411E_code
WSL_PATH="/mnt/$(echo "${WIN:0:1}" | tr 'A-Z' 'a-z')${WIN:2}"
MSYS_NO_PATHCONV=1 wsl -e bash -lc "cd '$WSL_PATH' && ~/miniforge3/envs/bda/bin/python report/build_guides.py"
EDGE="/c/Program Files (x86)/Microsoft/Edge/Application/msedge.exe"
PROFILE=$(cd "$(mktemp -d)" && pwd -W)                 # own profile: works while Edge is open
for n in ${NAMES:-SUNUM_REHBERI PRESENTATION_GUIDE}; do
  rm -f "docs/$n.pdf"
  "$EDGE" --headless --disable-gpu --no-pdf-header-footer --user-data-dir="$PROFILE" --print-to-pdf="$WIN/docs/$n.pdf" "file:///$WIN/docs/build/$n.html" 2>/dev/null
  for i in $(seq 1 60); do [ -s "docs/$n.pdf" ] && break; sleep 1; done   # Edge may return before the file is written
  [ -s "docs/$n.pdf" ] && echo "wrote docs/$n.pdf" || { echo "no PDF for $n"; exit 1; }
done

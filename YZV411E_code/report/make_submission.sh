#!/usr/bin/env bash
# Rebuilds tables/figures from the metrics, compiles the report, checks the page limit and zips the submission.
# Output: report/YZV411E_progress_report.zip (PDF + .tex + generated/ tables and figure; compiles on Overleaf too)
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
source /opt/anaconda3/etc/profile.d/conda.sh && conda activate bda
python make_assets.py > /dev/null
tectonic -X compile progress_report.tex
pages=$(pdfinfo progress_report.pdf | awk '/^Pages/ {print $2}')
echo "pages: $pages"
[ "$pages" -le 2 ] || { echo "ERROR: more than 2 pages"; exit 1; }
rm -f YZV411E_progress_report.zip
zip -q YZV411E_progress_report.zip progress_report.pdf progress_report.tex generated/*.tex generated/*.pdf
unzip -l YZV411E_progress_report.zip

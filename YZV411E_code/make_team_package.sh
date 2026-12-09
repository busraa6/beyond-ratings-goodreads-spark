#!/usr/bin/env bash
# Builds the files to share with the team (run from Odevler/Project/):
#   share/YZV411E_code.zip       code, report sources, results (no raw data, no logs, no personal notes)
#   share/YZV411E_overleaf.zip   report sources only, ready to upload to Overleaf (New Project -> Upload Project)
#   share/progress_report.pdf, share/team_brief.pdf
set -euo pipefail
cd "$(dirname "$0")"
rm -rf share && mkdir -p share
cp report/progress_report.pdf share/
cp team_brief/team_brief.pdf share/
zip -q -r share/YZV411E_code.zip \
  src/*.py src/*.sh \
  report/progress_report.tex report/progress_report.pdf report/make_assets.py report/make_submission.sh \
  report/generated/numbers.tex report/generated/tab_models.tex report/generated/tab_scaling.tex \
  report/generated/tab_settings.tex report/generated/fig_adds.pdf \
  results/metrics.jsonl results/eda_interactions \
  team_brief/team_brief.tex team_brief/team_brief.pdf \
  Goodreads_Proje_Ozeti.md KURULUM.md environment.yml make_team_package.sh \
  -x '*/__pycache__/*' '*.DS_Store'
(cd report && zip -q -r ../share/YZV411E_overleaf.zip progress_report.tex \
  generated/numbers.tex generated/tab_models.tex generated/tab_scaling.tex generated/tab_settings.tex generated/fig_adds.pdf)
unzip -l share/YZV411E_code.zip | tail -1
unzip -l share/YZV411E_overleaf.zip
ls -la share

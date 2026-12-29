#!/usr/bin/env bash
# Pushes run_kaggle.py with one PROFILE as its own Kaggle notebook busraas6/beyond-ratings-<profile>.
# Usage (WSL):  bash kaggle/push.sh analysis|curve|repeats|bound|cores|graph|graph2|series|explain|full
# Needs the busraas6 token at ~/.kaggle2/access_token and the code dataset busraa6/beyond-ratings-code up to date.
# Results afterwards:  KAGGLE_API_TOKEN=$(cat ~/.kaggle2/access_token) kaggle kernels output busraas6/beyond-ratings-<profile> -p <folder>
set -euo pipefail
P=${1:?profile: analysis, curve, repeats or full}
case $P in full|analysis|curve|repeats|bound|cores|graph|graph2|series|explain|explain2|same10|same25|same100) ;; *) echo "unknown profile: $P"; exit 1 ;; esac
HERE=$(cd "$(dirname "$0")" && pwd)
D=$(mktemp -d)
sed "s/^PROFILE = \"full\"$/PROFILE = \"$P\"/" "$HERE/run_kaggle.py" > "$D/run_kaggle.py"
grep -q "^PROFILE = \"$P\"$" "$D/run_kaggle.py" || { echo "could not set PROFILE"; exit 1; }
cat > "$D/kernel-metadata.json" <<EOF
{
  "id": "busraas6/beyond-ratings-$P",
  "title": "Beyond Ratings $P",
  "code_file": "run_kaggle.py",
  "language": "python",
  "kernel_type": "script",
  "is_private": true,
  "enable_gpu": false,
  "enable_tpu": false,
  "enable_internet": false,
  "dataset_sources": ["busraas6/goodreads-als-full", "busraa6/goodreads-als-splits",
                      "busraa6/beyond-ratings-code", "busraas6/spark-wheels"],
  "competition_sources": [],
  "kernel_sources": []
}
EOF
KAGGLE_API_TOKEN=$(cat ~/.kaggle2/access_token) "${KAGGLE:-kaggle}" kernels push -p "$D"
rm -rf "$D"

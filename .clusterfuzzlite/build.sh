#!/bin/bash -eu
# ClusterFuzzLite build: install the project's runtime dependencies and copy the
# fuzz targets into $OUT. Atheris comes from the base image.
cd $SRC/Glinet_discord_bot
pip install --no-cache-dir -r requirements.lock.txt

for target in fuzz/fuzz_*.py; do
  name=$(basename "$target" .py)
  cp "$target" "$OUT/$name.py"
  # The wrappers import fuzz.targets, so ship the shared module alongside them.
  cp fuzz/targets.py "$OUT/" 2>/dev/null || true
done
cp -r app bot.py web_admin.py "$OUT/" 2>/dev/null || true
cp fuzz/targets.py "$OUT/targets.py"

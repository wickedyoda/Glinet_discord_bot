#!/bin/bash -eu
# ClusterFuzzLite build: install the project's runtime dependencies and publish the
# fuzz targets into $OUT as executables. ClusterFuzzLite only treats a file in $OUT
# as a target when it is executable and starts with a shebang, so each wrapper is
# copied without its .py suffix and marked executable.
cd $SRC/Glinet_discord_bot
pip install --no-cache-dir -r requirements.lock.txt >/dev/null
pip install --no-cache-dir atheris >/dev/null

# The targets import the project modules, so ship the source next to them.
cp -r app bot.py web_admin.py "$OUT/"
cp fuzz/targets.py "$OUT/targets.py"

for target in fuzz/fuzz_*.py; do
  name=$(basename "$target" .py)
  {
    printf '#!/usr/bin/python3\n'
    cat "$target"
  } > "$OUT/$name"
  chmod +x "$OUT/$name"
done

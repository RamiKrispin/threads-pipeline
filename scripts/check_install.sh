#!/usr/bin/env bash
# Installs the pipeline in a temporary private folder and starts it the way macOS does, with an
# almost empty environment. There is no token, so it has to stop before contacting Threads.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

THREADS_PIPELINE_HOME="$(mktemp -d)/private folder"
export THREADS_PIPELINE_HOME
trap 'rm -rf "$(dirname "$THREADS_PIPELINE_HOME")"' EXIT

bash scripts/install.sh
program="$THREADS_PIPELINE_HOME/app/bin/threads-pipeline"
minimal=(env -i "HOME=$HOME" PATH=/usr/bin:/bin)

if "${minimal[@]}" "$program" record --if-due 2>/dev/null; then
    echo "It should have asked for the setup." >&2
    exit 1
fi
"${minimal[@]}" "$THREADS_PIPELINE_HOME/app/bin/python" -c "
import sys
from pathlib import Path
from threads_pipeline.home import Home
home = Home.find()
if home.root != Path(sys.argv[1]).resolve():
    raise SystemExit('The installed copy uses another private folder.')
home.create()
home.save_account('100')
print('It finds its own private folder: yes')
from importlib.resources import files
package = files('threads_pipeline')
if not (package / 'compose.yaml').is_file() or not list((package / 'migrations').iterdir()):
    raise SystemExit('The files of the database are not in the installed copy.')
print('It has the files of the database: yes')
" "$THREADS_PIPELINE_HOME"
message="$("${minimal[@]}" "$program" record --if-due 2>&1 || true)"
echo "$message" | grep -q "There is no token" || { echo "Unexpected: $message" >&2; exit 1; }
echo "Without a token it stops: yes"
for file in COMMIT docker/Dockerfile src/threads_pipeline/jobs.py uv.lock; do
    [ -f "$THREADS_PIPELINE_HOME/app/source/$file" ] || { echo "No $file for the containers" >&2; exit 1; }
done
echo "It has the code for the containers: yes"
"${minimal[@]}" "$program" schedule show | plutil -lint -

#!/usr/bin/env bash
# Rehearses a move to another Mac with your own readings. It copies them to a temporary folder,
# builds a second database from the copy and from the latest backup, and compares both with yours.
# It only reads your private folder and your database, never uses the token and never contacts
# Threads. The copy and the second database are removed at the end.
#
#   bash scripts/rehearse_move.sh        uses the folder threads-pipeline-data next to the repository
#   THREADS_PIPELINE_HOME=/some/folder bash scripts/rehearse_move.sh
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
repository="$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")"
uv sync --locked --quiet
uv run --no-sync python scripts/rehearse_move.py \
    "${THREADS_PIPELINE_HOME:-$(dirname "$repository")/threads-pipeline-data}"

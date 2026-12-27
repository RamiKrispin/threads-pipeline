#!/usr/bin/env bash
# Installs a copy of the pipeline in the private folder, so that the daily job never depends on
# this checkout. Run it again to update. It turns nothing on and does not contact Threads.
#
#   bash scripts/install.sh        uses the folder threads-pipeline-data next to this repository
#   THREADS_PIPELINE_HOME=/some/folder bash scripts/install.sh
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
umask 077

# The main checkout, also when this runs from a worktree inside it.
repository="$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")"
home="${THREADS_PIPELINE_HOME:-$(dirname "$repository")/threads-pipeline-data}"
if [ -n "$(git status --porcelain -- src docker README.md pyproject.toml uv.lock)" ]; then
    echo "Commit the changes in src, docker, README.md, pyproject.toml and uv.lock first." >&2
    exit 1
fi
mkdir -p "$home"
home="$(cd "$home" && pwd -P)"
if git -C "$home" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    echo "The private folder $home is inside a Git repository. Choose another one." >&2
    exit 1
fi

UV_PROJECT_ENVIRONMENT="$home/app" uv sync --quiet --locked --no-dev --no-editable \
    --managed-python --reinstall-package threads-pipeline
git rev-parse HEAD > "$home/app/COMMIT"

# The same code for the containers of Dagster, which are built from this folder.
rm -rf "$home/app/source"
mkdir "$home/app/source"
git archive HEAD src docker README.md pyproject.toml uv.lock | tar -x -C "$home/app/source"
cp "$home/app/COMMIT" "$home/app/source/COMMIT"

echo "Installed $(git rev-parse --short HEAD) in $home/app"
echo "Next: $home/app/bin/threads-pipeline setup"

#!/usr/bin/env bash
# Tests step 1 (Start recording) and saves the results to test-results/step-1.txt.
# It uses a simulated account. It needs no token, never contacts Threads, and does not touch your
# private folder or schedule. The first run downloads the libraries.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
unset THREADS_API_KEY THREADS_PIPELINE_HOME VIRTUAL_ENV

results="test-results/step-1.txt"
mkdir -p test-results
failed=0

run() {
    local name="$1"
    shift
    printf '\n=== %s\n' "$name"
    if "$@" 2>&1; then
        printf -- '--- PASS: %s\n' "$name"
    else
        printf -- '--- FAIL: %s\n' "$name"
        failed=$((failed + 1))
    fi
}

all_checks() {
    echo "Threads pipeline, step 1 (Start recording)"
    echo "Date:   $(date '+%Y-%m-%d %H:%M:%S %Z')"
    echo "Commit: $(git rev-parse --short HEAD) on $(git branch --show-current)"
    echo "Uncommitted changes: $(git status --porcelain -- . | wc -l | tr -d ' ')"

    run "Install" uv sync --locked --quiet
    echo "Python: $(uv run --no-sync python --version 2>&1)"
    run "Recording, account check and token safety" \
        uv run --no-sync pytest -v --no-header --color=no tests/test_record.py
    run "Daily schedule, catch-up and 31 simulated days" \
        uv run --no-sync pytest -v --no-header --color=no tests/test_days.py
    run "Setup and status" uv run --no-sync pytest -v --no-header --color=no tests/test_setup.py
    run "Installed copy, started like macOS does" bash scripts/check_install.sh
    run "Code style" uv run --no-sync ruff check --quiet .
    run "Formatting" uv run --no-sync ruff format --check --quiet .
    run "Types" uv run --no-sync mypy --no-color-output

    echo
    if [ "$failed" -eq 0 ]; then
        echo "RESULT: ALL PASSED"
    else
        echo "RESULT: $failed FAILED"
    fi
    return "$failed"
}

all_checks | tee "$results"
status=${PIPESTATUS[0]}
echo
echo "Saved to $PWD/$results"
exit "$status"

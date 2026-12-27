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

names=()
pids=()
output="$(mktemp -d)"
trap 'rm -rf "$output"' EXIT

# The checks don't depend on each other, so they run side by side. The results keep this order.
start() {
    names+=("$1")
    shift
    "$@" >"$output/${#names[@]}" 2>&1 &
    pids+=("$!")
}

show_results() {
    local i
    for i in "${!names[@]}"; do
        printf '\n=== %s\n' "${names[$i]}"
        if wait "${pids[$i]}"; then status=PASS; else status=FAIL; failed=$((failed + 1)); fi
        cat "$output/$((i + 1))"
        printf -- '--- %s: %s\n' "$status" "${names[$i]}"
    done
}

all_checks() {
    echo "Threads pipeline, step 1 (Start recording)"
    echo "Date:   $(date '+%Y-%m-%d %H:%M:%S %Z')"
    echo "Commit: $(git rev-parse --short HEAD) on $(git branch --show-current)"
    echo "Uncommitted changes: $(git status --porcelain -- . | wc -l | tr -d ' ')"

    if ! uv sync --locked --quiet; then
        echo "RESULT: THE LIBRARIES COULD NOT BE INSTALLED"
        return 1
    fi
    echo "Python: $(uv run --no-sync python --version 2>&1)"
    start "Recording, account check and token safety" \
        uv run --no-sync pytest -v --no-header --color=no tests/test_record.py
    start "Daily schedule, catch-up and 31 simulated days" \
        uv run --no-sync pytest -v --no-header --color=no tests/test_days.py
    start "Setup and status" uv run --no-sync pytest -v --no-header --color=no tests/test_setup.py
    start "Installed copy, started like macOS does" bash scripts/check_install.sh
    start "Code style" uv run --no-sync ruff check --quiet .
    start "Formatting" uv run --no-sync ruff format --check --quiet .
    start "Types" uv run --no-sync mypy --no-color-output
    show_results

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

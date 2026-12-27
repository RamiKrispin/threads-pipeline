#!/usr/bin/env bash
# Tests step 1 (Start recording) and saves the results to test-results/step-1.txt.
# It uses a simulated account. It needs no token, never contacts Threads, and does not touch your
# private folder or schedule. The first run downloads the libraries.
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
step="1" title="Start recording"
define_checks() {
    start "Recording, account check and token safety" tests tests/test_record.py
    start "Daily schedule, catch-up and 31 simulated days" tests tests/test_days.py
    start "Setup and status" tests tests/test_setup.py
}
source scripts/checks.sh

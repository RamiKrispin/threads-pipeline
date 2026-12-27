#!/usr/bin/env bash
# Tests step 4 (quality checks and robustness) and saves the results to test-results/step-4.txt.
# It needs Docker Desktop. It uses a simulated account, mail server and heartbeat service, and
# containers and databases of its own, which it removes. Nothing is sent. It does not touch your
# private folder, your token, your schedule or your own containers.
# The first run downloads the libraries and builds the containers, which takes a few minutes.
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
step="4" title="Quality checks and robustness"
define_checks() {
    start "Planned failures: caught, reported and recovered from" tests tests/test_failures.py
    start "Quality checks, alerts and the heartbeat" tests tests/test_health.py
    start "Checking and renewing the token" tests tests/test_tokens.py
    start "Backups and restoring them" tests tests/test_backups.py
    start "Step 3 still works" tests tests/test_switch.py tests/test_jobs.py tests/test_new_posts.py
    start "Step 2 still works" tests tests/test_database.py tests/test_kpis.py
    start "Step 1 still works" tests tests/test_record.py tests/test_days.py tests/test_setup.py
}
source scripts/checks.sh

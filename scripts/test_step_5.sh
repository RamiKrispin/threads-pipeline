#!/usr/bin/env bash
# Tests step 5 (ready to rely on) and saves the results to test-results/step-5.txt.
# It needs Docker Desktop. It uses a simulated account, and containers and databases of its own,
# which it removes. Nothing is sent. It does not touch your private folder, your token, your
# schedule or your own containers.
# The first run downloads the libraries and builds the containers, which takes a few minutes.
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
step="5" title="Ready to rely on"
define_checks() {
    start "Moving to another Mac, and what the review found" tests tests/test_move.py
    start "Step 4 still works" tests tests/test_failures.py tests/test_health.py \
        tests/test_tokens.py tests/test_backups.py
    start "Step 3 still works" tests tests/test_switch.py tests/test_jobs.py tests/test_new_posts.py
    start "Step 2 still works" tests tests/test_database.py tests/test_kpis.py
    start "Step 1 still works" tests tests/test_record.py tests/test_days.py tests/test_setup.py
}
source scripts/checks.sh

#!/usr/bin/env bash
# Tests step 3 (Dagster in containers) and saves the results to test-results/step-3.txt.
# It needs Docker Desktop. It uses a simulated account, and containers and databases of its own,
# which it removes. It does not touch your private folder, your schedule or your own containers.
# The first run downloads the libraries and builds the containers, which takes a few minutes.
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
step="3" title="Dagster in containers"
define_checks() {
    start "The switch to Dagster and back, in real containers" tests tests/test_switch.py
    start "Jobs, retries, catch-up and privacy" tests tests/test_jobs.py
    start "More frequent readings of new posts" tests tests/test_new_posts.py
    start "Step 2 still works" tests tests/test_database.py tests/test_kpis.py
    start "Step 1 still works" tests tests/test_record.py tests/test_days.py tests/test_setup.py
}
source scripts/checks.sh

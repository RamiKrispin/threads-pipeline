#!/usr/bin/env bash
# Tests step 2 (Database and KPIs) and saves the results to test-results/step-2.txt.
# It needs Docker Desktop. It uses a simulated account and temporary databases, which it removes. It
# does not touch your private folder, your schedule or your own database. The first run downloads
# the libraries and Postgres.
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
step="2" title="Database and KPIs"
define_checks() {
    start "Loading, duplicates, bad rows, rebuilding and notebooks" tests tests/test_database.py
    start "KPIs match the SDK" tests tests/test_kpis.py
    start "Step 1 still works" tests tests/test_record.py tests/test_days.py tests/test_setup.py
}
source scripts/checks.sh

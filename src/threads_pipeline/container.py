"""Starts a program inside its container: python -m threads_pipeline.container <program>."""

from __future__ import annotations

import os
import sys
from pathlib import Path

PASSWORD_FILE = Path("/run/secrets/database_password")
PROGRAMS = {
    "code": "dagster api grpc --host 0.0.0.0 --port 4000 -m threads_pipeline.definitions",
    "code-check": "dagster api grpc-health-check --port 4000",
    # Read-only, because any website that is open in a browser on this computer could send it
    # commands, such as turning off the recording.
    "web": "dagster-webserver --read-only --host 0.0.0.0 --port 3000 "
    "--workspace /dagster/workspace.yaml",
    "daemon": "dagster-daemon run --workspace /dagster/workspace.yaml",
    "daemon-check": "dagster-daemon liveness-check",
}


def close_stopped_runs() -> int:
    """Runs only live in the container with the code. When it starts, none can be alive, so those
    that seem to run were cut off. Marked as failed, they are started again when due."""
    import dagster as dg

    instance = dg.DagsterInstance.get()
    alive = ("STARTING", "STARTED", "CANCELING")
    cut_off = instance.get_runs(
        dg.RunsFilter(statuses=[dg.DagsterRunStatus(status) for status in alive])
    )
    for run in cut_off:
        instance.report_run_failed(run, "The container stopped during this run.")
    return len(cut_off)


def main(program: str) -> None:
    os.umask(0o077)  # everything saved is readable only by you
    os.environ["DATABASE_PASSWORD"] = PASSWORD_FILE.read_text("utf-8").strip()
    if program == "code":
        print(f"{close_stopped_runs()} runs were cut off.", flush=True)
    command = PROGRAMS[program].split()
    os.execvp(command[0], command)  # noqa: S606 - fixed programs, no shell


if __name__ == "__main__":
    main(sys.argv[1])

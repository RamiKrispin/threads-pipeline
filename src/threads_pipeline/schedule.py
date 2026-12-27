"""The daily schedule on macOS, for recording without Docker. Dagster replaces it.

macOS starts the recorder once an hour and when you sign in. The recorder then stops at once,
without contacting Threads, unless the reading of the day is still missing. That gives the
catch-up after sleep, downtime or a failure.
"""

from __future__ import annotations

import os
import plistlib
import subprocess
import sys
from pathlib import Path

from .home import HOME_VARIABLE, Home, Settings, SetupError, write_safely

LABEL = "threads-pipeline.recorder"


def agent_file() -> Path:
    return Path("~/Library/LaunchAgents").expanduser() / f"{LABEL}.plist"


def agent(home: Home, settings: Settings) -> str:
    """The job as macOS reads it. It holds no token."""
    job = {
        "Label": LABEL,
        "ProgramArguments": [str(home.app / "bin" / "threads-pipeline"), "record", "--if-due"],
        "EnvironmentVariables": {HOME_VARIABLE: str(home.root)},
        # Only the minute is given, so this is every hour. Unlike a fixed interval, macOS starts a
        # job that was missed during sleep as soon as the Mac wakes up.
        "StartCalendarInterval": {"Minute": settings.daily_at.minute},
        "RunAtLoad": True,
        "Umask": 0o077,
        "StandardOutPath": "/dev/null",  # the recorder writes its own log
        "StandardErrorPath": str(home.logs / "schedule-errors.log"),
    }
    return plistlib.dumps(job).decode()


def turn_on(home: Home, settings: Settings) -> None:
    if Path(sys.prefix).resolve() != home.app.resolve():
        raise SetupError(
            f"The schedule only runs the installed copy. Use {home.app}/bin/threads-pipeline"
        )
    if not settings.account_id:
        raise SetupError("No account is confirmed yet. Run: threads-pipeline setup")
    home.token()
    agent_file().parent.mkdir(parents=True, exist_ok=True)
    _launchctl("bootout", f"{_domain()}/{LABEL}")  # fails when it was off, which is fine
    write_safely(agent_file(), agent(home, settings))
    result = _launchctl("bootstrap", _domain(), str(agent_file()))
    if result.returncode != 0:
        agent_file().unlink(missing_ok=True)
        raise SetupError(f"macOS refused the schedule: {result.stderr.strip()}")


def turn_off() -> None:
    _launchctl("bootout", f"{_domain()}/{LABEL}")
    agent_file().unlink(missing_ok=True)


def is_on() -> bool:
    return _launchctl("print", f"{_domain()}/{LABEL}").returncode == 0


def _domain() -> str:
    return f"gui/{os.getuid()}"


def _launchctl(*arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - fixed program, no shell
        ["/bin/launchctl", *arguments], capture_output=True, text=True, check=False
    )

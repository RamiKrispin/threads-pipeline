"""The command line: setup, record, status and schedule."""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
import traceback
from collections.abc import Callable
from datetime import UTC, datetime
from getpass import getpass
from logging.handlers import RotatingFileHandler
from pathlib import Path

import httpx
from pydantic import SecretStr
from threads_analytics import ThreadsClient, ThreadsError

from . import schedule
from .home import HOME_VARIABLE, Home, SetupError
from .recorder import AlreadyRunningError, only_one, record
from .runs import OVERDUE_AFTER, finished_runs, interrupted_runs, is_due, last_slot, missed_days

TOKEN_VARIABLE = "THREADS_API_KEY"  # noqa: S105 - a variable name, not a token


def utc_now() -> datetime:
    return datetime.now(UTC)


def main(
    arguments: list[str] | None = None,
    *,
    clock: Callable[[], datetime] = utc_now,
    http_transport: httpx.BaseTransport | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    """Run one command. Returns 0 when all went well."""
    os.umask(0o077)  # everything saved is readable only by you
    options = _parser().parse_args(arguments)
    try:
        home = Home.find(options.home)
        if options.command == "setup":
            return _setup(home, options, http_transport)
        if options.command == "record":
            return _record(home, options, clock, http_transport, sleep)
        if options.command == "schedule":
            return _schedule(home, options.action)
        return _status(home, clock())
    except (SetupError, ThreadsError) as err:
        print(err, file=sys.stderr)
        return 1


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="threads-pipeline", description=__doc__)
    parser.add_argument(
        "--home", help=f"the private folder. Default: ${HOME_VARIABLE}, or where this is installed"
    )
    commands = parser.add_subparsers(dest="command", required=True)
    setup = commands.add_parser("setup", help="save the token and confirm the account")
    setup.add_argument(
        "--from-env", action="store_true", help=f"take the token from ${TOKEN_VARIABLE}"
    )
    setup.add_argument("--new-token", action="store_true", help="replace the saved token")
    recording = commands.add_parser("record", help="take a reading now")
    recording.add_argument(
        "--if-due", action="store_true", help="only when the reading of the day is missing"
    )
    commands.add_parser("status", help="show the last reading and missed days")
    turn = commands.add_parser("schedule", help="turn daily recording on or off")
    turn.add_argument("action", choices=["on", "off", "show"])
    return parser


def _setup(
    home: Home, options: argparse.Namespace, http_transport: httpx.BaseTransport | None
) -> int:
    home.create()
    settings = home.settings()
    replace = options.new_token or options.from_env or not home.token_file.exists()
    if not replace:
        token = home.token()
    elif options.from_env:
        token = SecretStr(os.environ.get(TOKEN_VARIABLE, ""))
    else:
        token = SecretStr(getpass("Threads access token (it stays hidden): "))
    # The token is checked before it replaces one that works.
    with ThreadsClient(token, http_transport=http_transport) as client:
        account = client.me()
    if settings.account_id and account.id != settings.account_id:
        raise SetupError(
            "This token belongs to another account than the one in settings.toml. Nothing changed."
        )
    if not settings.account_id:
        name = f"@{account.username}" if account.username else f"account {account.id}"
        if input(f"Record {name}? [y/N] ").strip().lower() not in ("y", "yes"):
            print("Nothing was saved.")
            return 1
        home.save_account(account.id)
    if replace:
        home.save_token(token)
    print(f"Ready. The private folder is {home.root}")
    return 0


def _record(
    home: Home,
    options: argparse.Namespace,
    clock: Callable[[], datetime],
    http_transport: httpx.BaseTransport | None,
    sleep: Callable[[float], None],
) -> int:
    settings = home.settings()
    home.create()
    log = _log(home)
    try:
        with only_one(home):
            if options.if_due and not is_due(home.raw, clock(), settings):
                return 0
            result = record(
                home,
                settings,
                scheduled=options.if_due,
                clock=clock,
                http_transport=http_transport,
                sleep=sleep,
            )
        counts = result.info["counts"]
        level = logging.INFO if result.complete else logging.ERROR
        log.log(
            level,
            "%s: %s posts, %s post readings, %s account days, %s failures, %s warnings, %s",
            "Complete" if result.complete else "INCOMPLETE",
            counts["posts"],
            counts["post_readings"],
            counts["account_days"],
            len(result.info["failures"]),
            len(result.info["warnings"]),
            result.info["run_id"],
        )
        return 0 if result.complete else 1
    except AlreadyRunningError as err:
        log.warning("%s", err)
        return 1
    except (SetupError, ThreadsError) as err:
        # Meta's own message may name the account, so the log gets only the kind of error.
        detail = str(err) if isinstance(err, SetupError) else "nothing was saved"
        log.error("Failed: %s, %s", type(err).__name__, detail)
        return 1
    except Exception as err:
        # The message of an unexpected error could hold private values, so only the place is kept.
        place = traceback.extract_tb(err.__traceback__)[-1]
        log.error(
            "Failed: %s at %s:%s", type(err).__name__, Path(place.filename).name, place.lineno
        )
        return 1
    finally:
        for handler in list(log.handlers):
            log.removeHandler(handler)
            handler.close()


def _log(home: Home) -> logging.Logger:
    log = logging.getLogger("threads_pipeline")
    log.setLevel(logging.INFO)
    log.propagate = False
    file = RotatingFileHandler(
        home.logs / "recorder.log", maxBytes=1_000_000, backupCount=3, encoding="utf-8"
    )
    file.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    log.handlers = [file, logging.StreamHandler()]
    return log


def _schedule(home: Home, action: str) -> int:
    if action == "on":
        settings = home.settings()
        schedule.turn_on(home, settings)
        print(f"Daily recording is on, at {settings.daily_at:%H:%M}.")
        print("If today's reading is missing, it is being taken now. Check it with: status")
    elif action == "off":
        schedule.turn_off()
        print("Daily recording is off. Everything recorded so far is kept.")
    else:
        print(schedule.agent(home, home.settings()))
    return 0


def _status(home: Home, now: datetime) -> int:
    settings = home.settings()
    runs = list(finished_runs(home.raw))
    complete = [run for run in runs if run.complete]
    last = complete[-1] if complete else None
    overdue = last is None or now - last.started_at > OVERDUE_AFTER

    def shown(moment: datetime) -> str:
        return f"{moment.astimezone(settings.zone):%Y-%m-%d %H:%M %Z}"

    print(f"Private folder:   {home.root}")
    print(f"Daily recording:  {'on' if schedule.is_on() else 'off'}, at {settings.daily_at:%H:%M}")
    print(f"Last complete:    {shown(last.started_at) if last else 'none yet'}")
    if last and (end := last.info.get("token_expires_at")):
        ends = datetime.fromisoformat(end)
        print(f"Token ends:       {shown(ends)}, in {(ends - now).days} days")
    since = last_slot(now, settings)
    today = [run for run in runs if run.started_at >= since]
    if today and not any(run.complete for run in today):
        failures = len(today[-1].info["failures"])
        print(f"Latest reading:   incomplete, {failures} parts failed. See {today[-1].folder}")
    missed = missed_days(home.raw, now, settings)
    print(f"Readings:         {len(complete)} complete, {len(runs) - len(complete)} incomplete")
    print(f"Missed days:      {', '.join(map(str, missed)) or 'none'}")
    if interrupted := interrupted_runs(home.raw):
        print(f"Interrupted:      {len(interrupted)}")
    if overdue:
        print("OVERDUE: there is no complete reading from the last 26 hours.")
    return 1 if overdue else 0


if __name__ == "__main__":
    raise SystemExit(main())

"""The commands: setup, record, status, token, alerts, schedule, dagster, load, import-notebooks and
database."""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from collections.abc import Callable
from datetime import UTC, datetime
from getpass import getpass
from logging.handlers import RotatingFileHandler
from pathlib import Path

import httpx
from pydantic import SecretStr
from threads_analytics import ThreadsClient, ThreadsError

from . import alerts, backups, loader, schedule, switch
from .database import Database, migrate
from .home import HOME_VARIABLE, Home, SetupError, write_safely
from .new_posts import State
from .notebooks import NOTEBOOK_FOLDER, import_notebooks
from .recorder import AlreadyRunningError, describe, only_one, record
from .runs import OVERDUE_AFTER, finished_runs, interrupted_runs, is_due, last_slot, missed_days
from .tokens import Tokens, TokenState

TOKEN_VARIABLE = "THREADS_API_KEY"  # noqa: S105 - a variable name, not a token


def utc_now() -> datetime:
    return datetime.now(UTC)


def main(
    arguments: list[str] | None = None,
    *,
    clock: Callable[[], datetime] = utc_now,
    http_transport: httpx.BaseTransport | None = None,
    sleep: Callable[[float], None] = time.sleep,
    database: Database | None = None,
) -> int:
    """Run one command. Returns 0 when all went well."""
    os.umask(0o077)  # everything saved is readable only by you
    options = _parser().parse_args(arguments)
    try:
        home = Home.find(options.home)
        if options.command == "setup":
            return _setup(home, options, http_transport)
        if options.command == "record" and options.if_due:  # the macOS schedule, without Docker
            return _record(home, options, clock, http_transport, sleep)
        settings = home.settings()
        home.create()
        database = database or Database.of(home, settings)
        if options.command in ("record", "token") and database.dagster_is_on():
            # The lock of a reading does not reach from the Mac into the containers.
            return database.run_with_dagster(options.command, getattr(options, "action", None))
        if options.command == "record":
            return _record(home, options, clock, http_transport, sleep)
        if options.command == "schedule":
            return _schedule(home, database, options.action)
        if options.command == "dagster":
            return _dagster(home, database, options.action, clock, sleep)
        if options.command == "status":
            return _status(home, database, clock())
        if options.command == "database":
            return _database(home, database, options, clock)
        if options.command == "token":
            return _token(Tokens(home, settings, clock, http_transport, sleep), options.action)
        if options.command == "alerts":
            return _alerts(home, options.action, http_transport)
        if options.command == "import-notebooks":
            folder = import_notebooks(home, settings, options.folder, clock())
            print(f"Saved in {folder}" if folder else "These files were imported before.")
        return _load(home, database, clock)
    except (SetupError, ThreadsError, AlreadyRunningError) as err:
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
    commands.add_parser("load", help="add new readings to the database and calculate the KPIs")
    notebooks = commands.add_parser(
        "import-notebooks", help="save and load the readings of the ThreadLens notebooks"
    )
    notebooks.add_argument(
        "folder", nargs="?", type=Path, default=NOTEBOOK_FOLDER, help=f"default: {NOTEBOOK_FOLDER}"
    )
    data = commands.add_parser("database", help="start, stop, check or rebuild the database")
    data.add_argument("action", choices=["start", "stop", "status", "rebuild", "backup", "restore"])
    data.add_argument("file", nargs="?", type=Path, help="for restore. Default: the latest backup")
    token = commands.add_parser("token", help="ask Threads about the token, or renew it")
    token.add_argument("action", choices=["check", "renew"])
    alert = commands.add_parser("alerts", help="choose where alerts go, or send a test")
    alert.add_argument("action", choices=["setup", "test"])
    dagster = commands.add_parser(
        "dagster", help="let Dagster record instead of the macOS schedule, or go back"
    )
    dagster.add_argument("action", choices=["on", "off"])
    turn = commands.add_parser("schedule", help="turn the macOS schedule on or off")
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
    except Exception as err:
        log.error("Failed: %s", describe(err))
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


def _dagster(
    home: Home,
    database: Database,
    action: str,
    clock: Callable[[], datetime],
    sleep: Callable[[float], None],
) -> int:
    if action == "on":
        print("Building and starting the containers. The first time takes a few minutes.")
        switch.to_dagster(home, database, clock=clock, sleep=sleep, say=print)
        print("Dagster records now, and the macOS schedule is off.")
        print(f"See the runs at http://127.0.0.1:{database.web_port}")
        print("Docker Desktop has to start when you sign in. Turn that on in its settings.")
    else:
        switch.to_macos(home, database)
        print("The macOS schedule records now, and Dagster has stopped. The database still runs.")
    return 0


def _schedule(home: Home, database: Database, action: str) -> int:
    if action == "on":
        if database.dagster_is_on():
            raise SetupError("Dagster records already. To go back, run: dagster off")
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


def _token(tokens: Tokens, action: str) -> int:
    state = tokens.renew() if action == "renew" else tokens.check()
    print("The token was renewed." if action == "renew" else "The token works.")
    if state.expires_at:
        print(f"It ends on {state.expires_at.astimezone(tokens.settings.zone):%Y-%m-%d %H:%M %Z}.")
    if state.failed:
        print(f"The last renewal failed: {state.failed}", file=sys.stderr)
    return 1 if state.failed else 0


def _alerts(home: Home, action: str, http_transport: httpx.BaseTransport | None) -> int:
    if action == "setup":
        return _alerts_setup(home, http_transport)
    settings = home.settings()
    if not (settings.telegram_chat or settings.alert_email or settings.heartbeat_url):
        raise SetupError("Alerts go nowhere yet. Run: threads-pipeline alerts setup")
    results = alerts.send(
        home, settings, "Threads pipeline: test", "Alerts arrive here.\n", http_transport
    )
    if settings.heartbeat_url:
        answered = alerts.send_heartbeat(settings, http_transport)
        results["heartbeat"] = None if answered else "the service did not answer"
    for destination, error in results.items():
        if error:
            print(f"Not sent by {destination}: {error}", file=sys.stderr)
        else:
            print(f"Sent by {destination}.")
    return 1 if any(results.values()) else 0


def _alerts_setup(home: Home, http_transport: httpx.BaseTransport | None) -> int:
    settings = home.settings()

    def ask(question: str, now: str) -> str:
        answer = input(f"{question} [{now or 'none'}]: ").strip()
        return "" if answer == "-" else answer or now

    print("Press Enter to keep what is there, or type a minus sign to remove it.")
    chat = settings.telegram_chat
    text = getpass("Token of your Telegram bot (it stays hidden): ").strip()
    if text == "-":
        chat = ""
    elif text:
        token = SecretStr(text)
        try:
            name = alerts.bot_name(token, http_transport)
            print(f"Open your bot at https://t.me/{name}, press Start and send it any message.")
            print("Waiting up to 3 minutes for your message...", flush=True)
            found = alerts.find_chat(token, http_transport)
        except httpx.HTTPError as err:
            raise SetupError(f"Telegram can't be reached: {type(err).__name__}") from None
        except alerts.TelegramError as err:
            raise SetupError(f"Nothing was changed: {err}") from None
        except KeyboardInterrupt:
            raise SetupError("Nothing was changed.") from None
        if found is None:
            raise SetupError(f"Nothing was changed: no message reached @{name}. Try again.")
        chat, person = found
        if input(f"Send alerts to {person}? [y/N] ").strip().lower() not in ("y", "yes"):
            print("Nothing was changed.")
            return 1
        write_safely(home.telegram_token_file, text)
    email = ask("Send alerts to this email address", settings.alert_email)
    server = ask("Mail server that sends them", settings.mail_server) if email else ""
    heartbeat = ask("Address of the heartbeat service", settings.heartbeat_url)
    home.change_settings(
        telegram_chat=chat,
        alert_email=email,
        mail_server=server or settings.mail_server,
        heartbeat_url=heartbeat,
    )
    if not chat:
        home.telegram_token_file.unlink(missing_ok=True)
    if email and (password := getpass("Mail password (it stays hidden): ")):
        write_safely(home.mail_password_file, password.strip())
    print("Saved. To try it, run: threads-pipeline alerts test")
    return 0


def _database(
    home: Home, database: Database, options: argparse.Namespace, clock: Callable[[], datetime]
) -> int:
    action = options.action
    if options.file and action != "restore":
        raise SetupError("A file is only for: database restore")
    if action == "start":
        database.start()
        with database.connect(write=True) as connection:
            migrate(connection)
        print(f"The database is running on port {database.port}, only for this computer.")
    elif action == "stop":
        if database.dagster_is_on():
            raise SetupError("Dagster needs the database. First run: dagster off")
        database.stop()
        print("The database has stopped. Its data is kept.")
    elif action == "backup":
        print(f"Saved and tested: {backups.take(home, database, clock())}")
    elif action == "restore":
        if database.dagster_is_on():
            raise SetupError("Dagster uses the database. First run: dagster off")
        account_id = home.settings().account_id
        file, report = backups.restore(home, database, options.file, account_id, clock())
        print(f"Restored {file.name}. The database from before is kept as threads_before_restore.")
        return _show(report)
    elif action == "rebuild":
        with database.connect(write=True) as connection:
            report = loader.rebuild(connection, home, home.settings().account_id, clock())
        return _show(report)
    else:
        with database.connect() as connection:
            found = loader.status(connection, home)
        print(f"Readings:         {found.runs} loaded, {found.not_loaded} not loaded")
        print(f"Latest:           {found.latest or 'none yet'}")
        print(f"Posts:            {found.posts}, with {found.post_readings} readings")
        print(f"Rows set aside:   {found.set_aside}")
        print(f"KPIs calculated:  {found.refreshed_at or 'not yet'}")
        return 1 if found.not_loaded else 0
    return 0


def _load(home: Home, database: Database, clock: Callable[[], datetime]) -> int:
    with database.connect(write=True) as connection:
        report = loader.load_new(connection, home, home.settings().account_id, clock())
    return _show(report)


def _show(report: loader.Report) -> int:
    print(
        f"{report.runs} readings loaded: {report.saved} rows saved, "
        f"{report.duplicates} already there, {report.set_aside} set aside."
    )
    if report.set_aside:
        print("See the table readings.rows_set_aside for the reasons.")
    for problem in report.problems:
        print(f"NOT LOADED {problem}", file=sys.stderr)
    return 1 if report.problems or report.set_aside else 0


def _status(home: Home, database: Database, now: datetime) -> int:
    settings = home.settings()
    runs = list(finished_runs(home.raw))
    complete = [run for run in runs if run.complete]
    last = complete[-1] if complete else None
    overdue = last is None or now - last.started_at > OVERDUE_AFTER

    def shown(moment: datetime) -> str:
        return f"{moment.astimezone(settings.zone):%Y-%m-%d %H:%M %Z}"

    print(f"Private folder:   {home.root}")
    recorders = [
        name
        for name, on in (
            ("Dagster", database.dagster_is_on()),
            ("the macOS schedule", schedule.is_on()),
        )
        if on
    ]
    print(f"Recorded by:      {' and '.join(recorders) or 'nothing. RECORDING IS OFF'}")
    print(f"Daily reading at: {settings.daily_at:%H:%M}")
    print(f"Last complete:    {shown(last.started_at) if last else 'none yet'}")
    known = TokenState.load(home).expires_at
    if known is None and last and (end := last.info.get("token_expires_at")):
        known = datetime.fromisoformat(end)
    if ends := known:
        print(f"Token ends:       {shown(ends)}, in {(ends - now).days} days")
    since = last_slot(now, settings)
    today = [run for run in runs if run.started_at >= since]
    if today and not any(run.complete for run in today):
        failures = len(today[-1].info["failures"])
        print(f"Latest reading:   incomplete, {failures} parts failed. See {today[-1].folder}")
    missed = missed_days(home.raw, now, settings)
    print(f"Readings:         {len(complete)} complete, {len(runs) - len(complete)} incomplete")
    print(f"Missed days:      {', '.join(map(str, missed)) or 'none'}")
    if searched_at := State.load(home).searched_at:
        print(f"New posts:        last looked for {shown(searched_at)}")
    interrupted = interrupted_runs(home.raw) + interrupted_runs(home.new_posts, by_day=True)
    if interrupted:
        print(f"Interrupted:      {len(interrupted)}")
    chosen = {
        "Telegram": settings.telegram_chat,
        "email": settings.alert_email,
        "the heartbeat service": settings.heartbeat_url,
    }
    print(f"Alerts go to:     {', '.join(n for n, on in chosen.items() if on) or 'nowhere yet'}")
    saved = backups.all_backups(home)
    print(f"Last backup:      {shown(backups.taken_at(saved[-1])) if saved else 'none yet'}")
    if overdue:
        print("OVERDUE: there is no complete reading from the last 26 hours.")
    problems = [problem for problem in alerts.load(home).values() if not problem.ended_at]
    for problem in problems:
        print(f"PROBLEM since {shown(problem.since)}: {problem.text}")
    return 1 if overdue or problems else 0


if __name__ == "__main__":
    raise SystemExit(main())

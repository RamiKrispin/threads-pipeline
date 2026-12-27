"""The checks that run every hour. Each gives a finding, and those that failed become alerts.

Single rows are checked when they are loaded: bad ones are set aside and never reach a KPI. These
checks look at the whole, and at what did not happen.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import httpx
from threads_analytics import ThreadsError

from . import backups, loader
from .alerts import Finding
from .database import Connection, Database, has_tables
from .home import Home, Settings, SetupError
from .new_posts import MAX_TRIES, State
from .recorder import TEMPORARY, WrongAccountError
from .rows import ACCOUNT_METRICS, POST_METRICS
from .runs import MAX_ATTEMPTS, OVERDUE_AFTER, finished_runs, last_slot
from .tokens import REJECTED, Tokens

WARN_BEFORE = timedelta(days=14)
"""Before the token ends."""
NO_CONTACT = timedelta(hours=2)
"""Dagster looks for new posts every 15 minutes."""
LOADED_WITHIN = timedelta(hours=1)
KPIS_WITHIN = timedelta(hours=3)
REPLACE_IT = "Create a new one and run: threads-pipeline setup --new-token"


@dataclass(frozen=True)
class Check:
    asset: str
    """What it is shown with in Dagster."""
    description: str
    alert: bool = True
    """False for values that are kept and flagged, but need no action."""


CHECKS = {
    "right_account": Check("daily_reading", "The token belongs to the confirmed account."),
    "token": Check("daily_reading", "The token works for at least 14 more days."),
    "up_to_date": Check(
        "daily_reading", "A complete daily reading in 26 hours, and contact in the last 2."
    ),
    "all_posts_read": Check("daily_reading", "Nothing is left unread after three tries."),
    "everything_loaded": Check("loaded_readings", "Every saved reading is in the database."),
    "valid_values": Check(
        "loaded_readings", "No bad rows or values in a day, and no stat that disappeared."
    ),
    "totals_do_not_fall": Check(
        "loaded_readings", "Views and replies of a post don't go down.", alert=False
    ),
    "no_unusual_jumps": Check(
        "loaded_readings", "Views of a day and followers are in their usual range.", alert=False
    ),
    "kpis_up_to_date": Check("kpis", "Calculated in the last 3 hours."),
    "likes_left_out": Check("kpis", "The unreliable likes of posts are in no KPI."),
    "backup": Check("backup", "A backup that was tested, in the last 26 hours."),
}


def examine(
    home: Home,
    database: Database,
    *,
    clock: Callable[[], datetime],
    http_transport: httpx.BaseTransport | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> list[Finding]:
    """One finding for each of CHECKS."""
    settings = home.settings()
    tokens = Tokens(home, settings, clock, http_transport, sleep)
    found = [
        *_token(tokens),
        _up_to_date(home, settings, clock()),
        *_in_database(home, database, settings, clock()),
        _backup(home, clock()),
    ]
    assert {finding.check for finding in found} == set(CHECKS)  # noqa: S101
    return found


def _token(tokens: Tokens) -> list[Finding]:
    try:
        state = tokens.check()
    except WrongAccountError:
        text = f"The token belongs to another account, so nothing is recorded. {REPLACE_IT}"
        return [Finding("right_account", False, text), Finding("token", None)]
    except REJECTED:
        text = f"Threads rejects the token, so nothing is recorded. {REPLACE_IT}"
        return [Finding("right_account", None), Finding("token", False, text)]
    except SetupError:
        text = "The saved token can't be used. To see why, run: threads-pipeline token check"
        return [Finding("right_account", None), Finding("token", False, text)]
    except ThreadsError as err:
        reason = f"Threads could not be asked: {type(err).__name__}"
        return [Finding(check, None, reason) for check in ("right_account", "token")]
    now, problems = tokens.clock(), []
    for what, end in (("token", state.expires_at), ("permissions", state.access_ends_at)):
        if end is not None and end - now <= WARN_BEFORE:
            verb = "ends" if what == "token" else "end"
            problems.append(f"The {what} {verb} in {max((end - now).days, 0)} days. {REPLACE_IT}")
    if state.failed:
        problems.append(f"The token still works, but could not be renewed: {state.failed}.")
    details = {"ends": state.expires_at.isoformat() if state.expires_at else "not known"}
    return [
        Finding("right_account", True),
        Finding("token", not problems, " ".join(problems), details),
    ]


def _up_to_date(home: Home, settings: Settings, now: datetime) -> Finding:
    problems = []
    if not any(run.complete for run in finished_runs(home.raw, now - OVERDUE_AFTER)):
        problems.append("There is no complete daily reading from the last 26 hours.")
    searched_at = State.load(home).searched_at
    if searched_at is None or now - searched_at > NO_CONTACT:
        problems.append("Threads could not be read for more than 2 hours.")
    return Finding("up_to_date", not problems, " ".join(problems))


def _backup(home: Home, now: datetime) -> Finding:
    found = backups.all_backups(home)
    good = bool(found) and now - backups.taken_at(found[-1]) <= OVERDUE_AFTER
    text = "" if good else "There is no tested backup from the last 26 hours."
    return Finding("backup", good, text, {"backups": len(found)})


def _in_database(
    home: Home, database: Database, settings: Settings, now: datetime
) -> list[Finding]:
    names = [
        name
        for name, check in CHECKS.items()
        if check.asset in ("loaded_readings", "kpis") or name == "all_posts_read"
    ]
    try:
        with database.connect() as connection:
            if has_tables(connection):
                return [
                    _all_posts_read(connection, home, settings, now),
                    _everything_loaded(connection, home, now),
                    _valid_values(connection, now),
                    _flags(connection, now, "totals_do_not_fall", ["total fell"]),
                    _flags(connection, now, "no_unusual_jumps", ["unusual day", "unusual change"]),
                    _kpis_up_to_date(connection, now),
                    _likes_left_out(connection),
                ]
        text = "The database is empty."
    except SetupError:
        text = "The database can't be read."
    return [Finding(name, False if name == "everything_loaded" else None, text) for name in names]


def _all_posts_read(
    connection: Connection, home: Home, settings: Settings, now: datetime
) -> Finding:
    problems = []
    today = list(finished_runs(home.raw, last_slot(now, settings)))
    if len(today) >= MAX_ATTEMPTS and not any(run.complete for run in today):
        parts = len(today[-1].info["failures"])
        problems.append(
            f"The reading of the day is incomplete after {len(today)} tries: {parts} parts failed."
        )
    unread = connection.execute(
        """
        select failed.post_id
        from (
            select account_id, failure ->> 'post_id' as post_id, max(started_at) as last_try
            from readings.runs
            cross join lateral json_array_elements(failures) as failure
            where started_at > %s and source in ('recorder', 'new_posts')
                and failure ->> 'post_id' is not null and failure ->> 'error' <> all(%s)
            group by account_id, failure ->> 'post_id'
            having count(distinct run_id) >= %s
        ) as failed
        where not exists (
            select from readings.post_readings as later
            where later.account_id = failed.account_id and later.post_id = failed.post_id
                and later.observed_at >= failed.last_try and later.views_status = 'ok'
        )
        order by post_id
        """,
        [now - timedelta(days=1), sorted(TEMPORARY), MAX_TRIES],
    ).fetchall()
    if unread:
        problems.append(f"{len(unread)} posts could not be read, in three tries or more.")
    posts = ", ".join(row["post_id"] for row in unread)
    return Finding("all_posts_read", not problems, " ".join(problems), {"posts": posts or "none"})


def _everything_loaded(connection: Connection, home: Home, now: datetime) -> Finding:
    loaded = {row["run_id"] for row in connection.execute("select run_id from readings.runs")}
    waiting = [
        run.folder.name
        for run in loader.saved_runs(home, skip=loaded)
        if run.folder.name not in loaded and now - run.started_at > LOADED_WITHIN
    ]
    text = f"{len(waiting)} saved readings are not in the database. To see why, run: "
    return Finding(
        "everything_loaded",
        not waiting,
        f"{text}threads-pipeline load" if waiting else "",
        {"not_loaded": ", ".join(waiting[:20]) or "none"},
    )


_TABLES = {
    "post_readings": POST_METRICS,
    "account_days": ACCOUNT_METRICS,
    "followers": ("followers",),
}


def _valid_values(connection: Connection, now: datetime) -> Finding:
    since = now - timedelta(days=1)
    problems = []
    row = connection.execute(
        "select count(*) as rows from readings.rows_set_aside join readings.runs using (run_id) "
        "where started_at > %s",
        [since],
    ).fetchone()
    if row and row["rows"]:
        problems.append(
            f"{row['rows']} rows were set aside. The table readings.rows_set_aside has the reasons."
        )
    invalid, gone = [], []
    for table, metrics in _TABLES.items():
        for metric in metrics:
            status = f"{metric}_status"  # both names are from this file
            found = connection.execute(
                f"select count(*) filter (where observed_at > %(since)s and {status} = 'invalid') "  # noqa: S608
                "as invalid, "
                f"count(*) filter (where observed_at > %(since)s and {status} = 'missing') "
                "as missing, "
                f"count(*) filter (where observed_at > %(since)s and {status} = 'ok') as ok, "
                f"count(*) filter (where observed_at <= %(since)s and {status} = 'ok') as before "
                f"from readings.{table} where observed_at > %(earlier)s",
                {"since": since, "earlier": since - timedelta(days=7)},
            ).fetchone()
            assert found  # noqa: S101 - a count always has one row
            if found["invalid"]:
                invalid.append(f"{table}.{metric}")
            if found["missing"] and not found["ok"] and found["before"]:
                gone.append(f"{table}.{metric}")
    if invalid:
        problems.append(f"Threads sent values that can't be right: {', '.join(invalid)}.")
    if gone:
        problems.append(f"Threads no longer sends: {', '.join(gone)}. They are saved as missing.")
    return Finding("valid_values", not problems, " ".join(problems))


def _flags(connection: Connection, now: datetime, check: str, flags: list[str]) -> Finding:
    """Two days, because the views of a day are first read some hours after its end."""
    row = connection.execute(
        "select count(*) as flagged from readings.flags where at > %s and flag = any(%s)",
        [now - timedelta(days=2), flags],
    ).fetchone()
    number = row["flagged"] if row else 0
    text = f"{number} values in 2 days. They are kept and listed in readings.flags."
    return Finding(check, not number, text if number else "", {"flagged": number})


def _kpis_up_to_date(connection: Connection, now: datetime) -> Finding:
    row = connection.execute("select max(refreshed_at) as at from kpis.refreshes").fetchone()
    at: Any = row["at"] if row else None
    good = at is not None and now - at <= KPIS_WITHIN
    text = "" if good else "The KPIs were not calculated in the last 3 hours."
    return Finding("kpis_up_to_date", good, text)


def _likes_left_out(connection: Connection) -> Finding:
    row = connection.execute(
        "select count(*) as wrong from kpis.post_readings join readings.post_readings "
        "using (account_id, post_id, observed_at) where likes_from = 'api' and not likes_reliable"
    ).fetchone()
    wrong = row["wrong"] if row else 0
    text = f"{wrong} KPIs of posts include likes that are far too low." if wrong else ""
    return Finding("likes_left_out", not wrong, text)

"""Loads saved readings into the database. A reading is loaded whole, once, or not at all."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Container, Iterator
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import psycopg
from psycopg import sql

from . import kpis
from .database import Connection, drop_everything, has_tables, migrate
from .home import Home, SetupError
from .notebooks import imported_runs
from .rows import POSTS, READINGS, BadRowError, Table, checked
from .runs import Run, finished_runs

FORMATS = (1,)
"""The versions of the saved files that this code can read."""

_DETAILS = (
    "published_at",
    "media_type",
    "permalink",
    "shortcode",
    "topic_tag",
    "is_quote_post",
    "has_replies",
    "link_attachment_url",
    "root_id",
    "replied_to_id",
)


class UnusableRunError(Exception):
    """A saved reading can't be loaded. The files stay as they are."""


@dataclass
class Report:
    """What a load did."""

    runs: int = 0
    saved: int = 0
    """New rows with stats. Posts are not counted, because known ones are updated."""
    duplicates: int = 0
    """Rows that were already there, exactly the same."""
    set_aside: int = 0
    problems: list[str] = field(default_factory=list)
    """Readings that could not be loaded."""


def saved_runs(home: Home, skip: Container[str] = ()) -> Iterator[Run]:
    """Everything the database is built from: daily readings, those of new posts, and imports."""
    yield from finished_runs(home.raw, skip=skip)
    yield from finished_runs(home.new_posts, by_day=True, skip=skip)
    yield from imported_runs(home)


def load_new(
    connection: Connection,
    home: Home,
    account_id: str,
    now: datetime,
    *,
    only_new: bool = False,
) -> Report:
    """Load the readings that are not in the database yet, and calculate the KPIs again.

    With `only_new` it is quick enough to run after every reading: it does not check that the
    files of loaded readings are unchanged, and leaves the KPIs as they are.
    """
    if not account_id:
        raise SetupError("No account is confirmed yet. Run: threads-pipeline setup")
    migrate(connection)
    loaded = _loaded(connection)
    report = Report()
    for run in saved_runs(home, skip=loaded if only_new else ()):
        checksum = run.info.get("sha256", {}).get("readings.json")
        if run.folder.name in loaded:
            if loaded[run.folder.name] != checksum:
                report.problems.append(f"{run.folder.name}: changed after it was loaded")
            continue
        try:
            with connection.transaction():
                _load(connection, run, account_id, report)
        except UnusableRunError as err:
            report.problems.append(f"{run.folder.name}: {err}")
        except (psycopg.DataError, psycopg.IntegrityError) as err:
            # A row that the checks let through. Only its kind is shown, not its values.
            report.problems.append(f"{run.folder.name}: {type(err).__name__} in the database")
    if not only_new:
        with connection.transaction():
            kpis.refresh(connection, now)
    return report


def rebuild(connection: Connection, home: Home, account_id: str, now: datetime) -> Report:
    """Build the database again from the saved readings.

    It is one transaction, so others see the old content until the new one is complete, and a
    failure changes nothing. It refuses to drop a reading that can't be loaded again.
    """
    with connection.transaction():
        before = _loaded(connection)
        drop_everything(connection)
        report = load_new(connection, home, account_id, now)
        if lost := sorted(set(before) - set(_loaded(connection))):
            raise SetupError(
                "Nothing was changed: these readings are in the database, but can't be loaded "
                f"from the private folder: {', '.join(lost)}"
            )
    return report


def _loaded(connection: Connection) -> dict[str, str]:
    if not has_tables(connection):
        return {}
    rows = connection.execute("select run_id, readings_sha256 from readings.runs")
    return {row["run_id"]: row["readings_sha256"] for row in rows}


def _read(run: Run, account_id: str) -> tuple[dict[str, Any], str]:
    """The rows of a reading, once its files are proven to be complete and unchanged."""
    if run.info.get("format") not in FORMATS:
        raise UnusableRunError(f"format {run.info.get('format')} is not known")
    if run.info.get("account_id") != account_id:
        raise UnusableRunError("it belongs to another account")
    try:
        content = (run.folder / "readings.json").read_bytes()
    except OSError:
        raise UnusableRunError("readings.json can't be read") from None
    checksum = hashlib.sha256(content).hexdigest()
    if checksum != run.info.get("sha256", {}).get("readings.json"):
        raise UnusableRunError("readings.json does not match its checksum")
    rows: dict[str, Any] = json.loads(content)
    if missing := [t.name for t in (POSTS, *READINGS) if not isinstance(rows.get(t.name), list)]:
        raise UnusableRunError(f"no {', '.join(missing)} in readings.json")
    return rows, checksum


def _load(connection: Connection, run: Run, account_id: str, total: Report) -> None:
    readings, checksum = _read(run, account_id)
    run_id, info = run.folder.name, run.info
    report = Report()
    connection.execute(
        "insert into readings.runs (run_id, source, account_id, started_at, finished_at, "
        "planned_for, complete, requests_sent, token_expires_at, failures, warnings, versions, "
        "readings_sha256) values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        [
            run_id,
            info.get("source", "recorder"),
            account_id,
            info["started_at"],
            info["finished_at"],
            info.get("planned_for"),
            run.complete,
            info.get("requests_sent"),
            info.get("token_expires_at"),
            *(json.dumps(info.get(name)) for name in ("failures", "warnings", "versions")),
            checksum,
        ],
    )

    def set_aside(table: Table, number: int, row: Any, reason: str) -> None:
        connection.execute(
            "insert into readings.rows_set_aside values (%s, %s, %s, %s, %s)",
            [run_id, table.name, number, reason, json.dumps(row)],
        )
        report.set_aside += 1

    for number, row in enumerate(readings[POSTS.name], 1):
        try:
            clean = checked(POSTS, row, account_id)
        except BadRowError as err:
            set_aside(POSTS, number, row, str(err))
            continue
        _save_post(connection, clean, row, run)
    posts = {
        found["post_id"]
        for found in connection.execute(
            "select post_id from readings.posts where account_id = %s", [account_id]
        )
    }
    for table in READINGS:
        for number, row in enumerate(readings[table.name], 1):
            try:
                clean = checked(table, row, account_id)
                if table.name == "post_readings" and clean["post_id"] not in posts:
                    raise BadRowError("the post is not known")
                new = _save_reading(connection, table, clean, run_id)
            except BadRowError as err:
                set_aside(table, number, row, str(err))
                continue
            report.saved += new
            report.duplicates += not new
    total.runs += 1
    total.saved += report.saved
    total.duplicates += report.duplicates
    total.set_aside += report.set_aside


def _save_post(
    connection: Connection, clean: dict[str, Any], row: dict[str, Any], run: Run
) -> None:
    """Add a post or update it. The result does not depend on the order of loading."""
    from_list = run.info.get("source") != "notebooks"
    values = {
        **clean,
        "details_seen_at": run.info["started_at"] if from_list else None,
        "first_seen_at": row.get("first_seen_at", run.info["started_at"]),
        "last_seen_at": row.get("last_seen_at", run.info["started_at"]),
    }
    newest = sql.SQL(", ").join(
        sql.SQL(
            "{0} = case when excluded.details_seen_at >= "
            "coalesce(posts.details_seen_at, '-infinity') then excluded.{0} else posts.{0} end"
        ).format(sql.Identifier(name))
        for name in _DETAILS
    )
    connection.execute(
        sql.SQL(
            "insert into readings.posts as posts ({}) values ({}) "
            "on conflict (account_id, post_id) do update set {}, "
            "details_seen_at = greatest(posts.details_seen_at, excluded.details_seen_at), "
            "first_seen_at = least(posts.first_seen_at, excluded.first_seen_at), "
            "last_seen_at = greatest(posts.last_seen_at, excluded.last_seen_at)"
        ).format(_names(values), _places(values), newest),
        list(values.values()),
    )


def _save_reading(connection: Connection, table: Table, clean: dict[str, Any], run_id: str) -> bool:
    """Add a row. False when the same row is there already."""
    name = sql.Identifier("readings", table.name)
    values = {**clean, "run_id": run_id}
    added = connection.execute(
        sql.SQL("insert into {} ({}) values ({}) on conflict do nothing").format(
            name, _names(values), _places(values)
        ),
        list(values.values()),
    )
    if added.rowcount:
        return True
    saved = connection.execute(
        sql.SQL("select {} from {} where {}").format(
            _names(clean),
            name,
            sql.SQL(" and ").join(
                sql.SQL("{} = %s").format(sql.Identifier(column)) for column in table.key
            ),
        ),
        [clean[column] for column in table.key],
    ).fetchone()
    if saved != clean:
        raise BadRowError("another row with the same key has other values")
    return False


def _names(values: dict[str, Any]) -> sql.Composed:
    return sql.SQL(", ").join(map(sql.Identifier, values))


def _places(values: dict[str, Any]) -> sql.Composed:
    return sql.SQL(", ").join([sql.Placeholder()] * len(values))


@dataclass(frozen=True)
class Status:
    runs: int
    not_loaded: int
    latest: datetime | None
    posts: int
    post_readings: int
    set_aside: int
    refreshed_at: datetime | None


def status(connection: Connection, home: Home) -> Status:
    on_disk = {run.folder.name for run in saved_runs(home)}
    if not has_tables(connection):
        return Status(0, len(on_disk), None, 0, 0, 0, None)
    loaded = _loaded(connection)
    row = connection.execute(
        "select (select max(started_at) from readings.runs where source = 'recorder') as latest, "
        "(select count(*) from readings.posts) as posts, "
        "(select count(*) from readings.post_readings) as post_readings, "
        "(select count(*) from readings.rows_set_aside) as set_aside, "
        "(select max(refreshed_at) from kpis.refreshes) as refreshed_at"
    ).fetchone()
    assert row is not None  # noqa: S101 - a select without a table always has one row
    return Status(runs=len(loaded), not_loaded=len(on_disk - set(loaded)), **row)

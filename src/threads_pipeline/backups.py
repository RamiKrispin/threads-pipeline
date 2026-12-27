"""Backs up the database every night, and proves that each backup can be restored.

A backup gets its final name only after it was restored into a temporary database with the same
content. The saved readings are not in it: they are files in the private folder already.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, time, timedelta
from pathlib import Path
from typing import Any

from psycopg import sql

from . import loader
from .database import Connection, Database, has_tables
from .home import Home, Settings, SetupError, sync_folder
from .runs import last_slot

AT = time(3, 15)
KEEP_DAYS = 14
KEEP_MONTHS = 12
_NAME = "%Y%m%dT%H%M%SZ"
_TEST, _RESTORED, _BEFORE = "restore_test", "threads_restored", "threads_before_restore"


def all_backups(home: Home) -> list[Path]:
    """Those that were tested, oldest first."""
    return sorted(home.backups.glob("*.dump"))


def taken_at(backup: Path) -> datetime:
    return datetime.strptime(backup.stem, _NAME).replace(tzinfo=UTC)


def is_due(home: Home, now: datetime, settings: Settings) -> bool:
    """Also catches up when the Mac was off during the night."""
    backups = all_backups(home)
    since = last_slot(now, replace(settings, daily_at=AT))
    return not backups or taken_at(backups[-1]) < since


def take(home: Home, database: Database, now: datetime) -> Path:
    """Save the database, test the result and remove backups that are no longer needed."""
    home.create()
    for unfinished in home.backups.glob("*.partial"):
        unfinished.unlink()
    final = home.backups / f"{now.astimezone(UTC):{_NAME}}.dump"
    partial = final.with_suffix(".partial")
    # Nobody else can write until the content is counted and saved, so that both are the same.
    with database.connect(write=True) as connection:
        if not has_tables(connection):
            raise SetupError("The database is empty, so there is nothing to back up.")
        expected = contents(connection)
        database.dump(partial)
    _new_database(database, _TEST)
    try:
        database.restore(partial, _TEST)
        with database.connect(_TEST) as connection:
            if contents(connection) != expected:
                raise SetupError("The backup has other content than the database. It is not kept.")
    finally:
        _drop_database(database, _TEST)
    partial.rename(final)
    sync_folder(home.backups)
    _remove_old(home, now)
    return final


def contents(connection: Connection) -> dict[str, Any]:
    """For every table, the number of rows and a checksum of them in any order."""
    tables = connection.execute(
        "select table_schema, table_name from information_schema.tables "
        "where table_schema in ('readings', 'kpis') and table_type = 'BASE TABLE'"
    ).fetchall()
    found = {}
    for schema, name in (table.values() for table in tables):
        found[f"{schema}.{name}"] = connection.execute(
            sql.SQL(
                "select count(*) as rows, sum(hashtextextended(t::text, 0)::numeric) as checksum "
                "from {} as t"
            ).format(sql.Identifier(schema, name))
        ).fetchone()
    return found


def restore(
    home: Home, database: Database, backup: Path | None, account_id: str, now: datetime
) -> tuple[Path, loader.Report]:
    """Put a backup in place of the database, and add the saved readings that are newer.

    The database as it was is kept as `threads_before_restore`, until the next restore.
    """
    chosen = backup or next(reversed(all_backups(home)), None)
    if chosen is None or not chosen.is_file():
        raise SetupError(f"There is no backup in {home.backups}." if not backup else f"No {backup}")
    _new_database(database, _RESTORED)
    try:
        database.restore(chosen, _RESTORED)
        with database.connect(_RESTORED, write=True) as connection:
            report = loader.load_new(connection, home, account_id, now)
    except BaseException:
        _drop_database(database, _RESTORED)
        raise
    with database.connect("postgres") as connection:
        exists = connection.execute("select from pg_database where datname = 'threads'").fetchone()
        if exists is not None:
            _drop_database(database, _BEFORE)
            connection.execute(
                "select pg_terminate_backend(pid) from pg_stat_activity where datname = 'threads'"
            )
        with connection.transaction():  # both names change, or none
            if exists is not None:
                connection.execute(f"alter database threads rename to {_BEFORE}")
            connection.execute(f"alter database {_RESTORED} rename to threads")
    return chosen, report


def _new_database(database: Database, name: str) -> None:
    _drop_database(database, name)
    with database.connect("postgres") as connection:
        connection.execute(sql.SQL("create database {}").format(sql.Identifier(name)))


def _drop_database(database: Database, name: str) -> None:
    with database.connect("postgres") as connection:
        connection.execute(
            sql.SQL("drop database if exists {} with (force)").format(sql.Identifier(name))
        )


def _remove_old(home: Home, now: datetime) -> None:
    """Keep every backup of the last 14 days, and the first one of each of the last 12 months."""
    first_of_month: dict[tuple[int, int], Path] = {}
    for backup in all_backups(home):
        taken = taken_at(backup)
        first_of_month.setdefault((taken.year, taken.month), backup)
    monthly = set(list(first_of_month.values())[-KEEP_MONTHS:])
    for backup in all_backups(home):
        if now - taken_at(backup) > timedelta(days=KEEP_DAYS) and backup not in monthly:
            backup.unlink()

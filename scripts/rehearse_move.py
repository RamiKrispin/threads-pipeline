"""Rehearses a move to another Mac with a copy of the private folder. See rehearse_move.sh."""

from __future__ import annotations

import argparse
import os
import shutil
import socket
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

from psycopg import sql

from threads_pipeline import backups, loader
from threads_pipeline.database import Connection, Database
from threads_pipeline.home import Home, SetupError

COPIED = ("raw", "new_posts", "imports", "backups")
"""With settings.toml. The secrets stay where they are: a rehearsal never contacts Threads."""
_OWN_TIMES = ("loaded_at", "applied_at", "refreshed_at")
"""When a database did something. These differ between two databases with the same readings."""

Contents = dict[str, tuple[int, Any]]


def contents(connection: Connection) -> Contents:
    """For every table, the number of rows and a checksum of them in any order."""
    tables = connection.execute(
        "select table_schema, table_name from information_schema.tables where table_schema in "
        "('readings', 'kpis') and table_type = 'BASE TABLE' order by table_schema desc, table_name"
    ).fetchall()
    found = {}
    for schema, name in (table.values() for table in tables):
        row = connection.execute(
            sql.SQL(
                "select count(*) as rows, "
                "sum(hashtextextended((to_jsonb(t) - %s::text[])::text, 0)::numeric) as checksum "
                "from {} as t"
            ).format(sql.Identifier(schema, name)),
            [list(_OWN_TIMES)],
        ).fetchone()
        assert row  # noqa: S101 - a count always has one row
        found[f"{schema}.{name}"] = (row["rows"], row["checksum"])
    return found


def rehearse(home: Home, live: Database, folder: Path, say: Callable[[str], None]) -> bool:
    """Build the database twice from a copy in `folder`, and compare. True when all is the same."""
    with live.connect() as connection:
        connection.execute("set default_transaction_read_only = on")
        with connection.transaction():
            connection.execute("set transaction isolation level repeatable read")
            expected = contents(connection)
            runs = {row["run_id"] for row in connection.execute("select run_id from readings.runs")}
            row = connection.execute("select max(refreshed_at) as at from kpis.refreshes")
            now = next(row)["at"]
    if not runs or now is None:
        raise SetupError("The database is empty, so there is nothing to rehearse.")

    copy = Home(folder / "private folder")
    copy.root.mkdir(mode=0o700)
    for name in COPIED:
        shutil.copytree(
            home.root / name, copy.root / name, ignore=shutil.ignore_patterns("*.part*")
        )
    shutil.copy(home.settings_file, copy.settings_file)
    copy.create()
    for run in list(loader.saved_runs(copy)):
        if run.folder.name not in runs:  # saved after the live database was read
            shutil.rmtree(run.folder)
    account_id = copy.settings().account_id

    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        port = free.getsockname()[1]
    new = Database(copy, port, project=f"threads-pipeline-rehearsal-{os.getpid()}")
    try:
        new.start()
        with new.connect(write=True) as connection:
            report = loader.load_new(connection, copy, account_id, now)
        with new.connect() as connection:
            rebuilt = contents(connection)
        good = not report.problems
        for problem in report.problems:
            say(f"NOT LOADED {problem}")

        say("1. Built from the saved readings, compared with the live database:")
        good &= _compare(expected, rebuilt, say, schema="readings.")
        backup, _ = backups.restore(copy, new, None, account_id, now)
        with new.connect() as connection:
            restored = contents(connection)
        say(f"2. Restored from the backup {backup.name}, compared with 1:")
        good &= _compare(rebuilt, restored, say)
    finally:
        new._compose("down", "--volumes")
    return good


def _compare(
    expected: Contents, found: Contents, say: Callable[[str], None], schema: str = ""
) -> bool:
    good = True
    for name in sorted(expected.keys() | found.keys()):
        if name.startswith(schema):
            same = expected.get(name) == found.get(name)
            good &= same
            rows = found.get(name, (0, None))[0]
            say(f"   {'same     ' if same else 'DIFFERENT'} {rows:>7} rows  {name}")
    return good


def main() -> int:
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("home", help="the private folder")
    try:
        home = Home.find(parser.parse_args().home)
        with tempfile.TemporaryDirectory(prefix="threads-pipeline-rehearsal-") as folder:
            live = Database.of(home, home.settings())
            good = rehearse(home, live, Path(folder), print)
    except SetupError as err:
        print(err)
        good = False
    print(f"RESULT: {'THE MOVE WORKS' if good else 'THE MOVE DOES NOT WORK'}")
    return 0 if good else 1


if __name__ == "__main__":
    raise SystemExit(main())

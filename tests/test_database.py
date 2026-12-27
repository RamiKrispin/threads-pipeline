"""Loading, duplicates, bad rows, rebuilding and the import of the notebooks."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, LiteralString

import psycopg
import pytest
from conftest import Command, saved
from fake_threads import ACCOUNT, FakeThreads, error

from threads_pipeline import database as database_module
from threads_pipeline.database import Database, migrate
from threads_pipeline.home import Home, SetupError
from threads_pipeline.runs import Run, is_due, missed_days

POST = "18000000000000079"
"""A post that every reading of these tests has."""


def query(database: Database, text: LiteralString, *values: Any) -> list[dict[str, Any]]:
    with database.connect() as connection:
        return connection.execute(text, values).fetchall()


def number(database: Database, text: LiteralString, *values: Any) -> Any:
    [row] = query(database, text, *values)
    [value] = row.values()
    return value


def contents(database: Database) -> dict[str, list[str]]:
    """Every row of every table, without the times at which the database was built."""
    result = {}
    with database.connect() as connection:
        tables = connection.execute(
            "select table_schema, table_name from information_schema.tables "
            "where table_schema in ('readings', 'kpis') and table_type = 'BASE TABLE'"
        ).fetchall()
        for schema, name in (t.values() for t in tables):
            if name != "migrations":
                rows = connection.execute(
                    psycopg.sql.SQL("select * from {}").format(psycopg.sql.Identifier(schema, name))
                ).fetchall()
                for row in rows:
                    row.pop("loaded_at", None)
                result[f"{schema}.{name}"] = sorted(map(str, rows))
    return result


def record_days(command: Command, api: FakeThreads, days: int) -> None:
    for _ in range(days):
        command("record")
        api.now += timedelta(days=1)


def change(run: Run, edit: Callable[[dict[str, Any]], None], file: str = "readings.json") -> None:
    """Change a saved reading and its checksum, as if Threads had answered differently."""
    path = run.folder / file
    content = json.loads(path.read_text())
    edit(content)
    path.write_text(json.dumps(content))
    if file == "readings.json":
        info = json.loads((run.folder / "run.json").read_text())
        info["sha256"][file] = hashlib.sha256(path.read_bytes()).hexdigest()
        (run.folder / "run.json").write_text(json.dumps(info))


def test_loading_twice_adds_nothing(command: Command, api: FakeThreads, database: Database) -> None:
    record_days(command, api, 3)
    assert command("load") == 0
    before = contents(database)
    assert len(before["readings.runs"]) == 3
    assert command("load") == 0
    assert command("database", "status") == 0
    after = contents(database)
    del before["kpis.refreshes"], after["kpis.refreshes"]
    assert after == before


def test_every_saved_row_is_in_the_database(
    command: Command, api: FakeThreads, home: Home, database: Database
) -> None:
    record_days(command, api, 3)
    command("load")
    for table in (
        "post_readings",
        "account_days",
        "account_views_by_day",
        "link_clicks",
        "followers",
        "demographic_breakdowns",
        "demographics",
    ):
        expected = sum(run.info["counts"][table] for run in saved(home))
        assert len(contents(database)[f"readings.{table}"]) == expected > 0, table


def test_rebuilding_gives_the_same_database(
    command: Command, api: FakeThreads, database: Database, tmp_path: Path
) -> None:
    record_days(command, api, 4)
    command("import-notebooks", notebooks(tmp_path))
    before = contents(database)
    assert before["kpis.post_growth"]
    assert command("database", "rebuild") == 0
    assert contents(database) == before


def test_the_order_of_loading_does_not_matter(
    command: Command, api: FakeThreads, home: Home, database: Database, tmp_path: Path
) -> None:
    """A copied reading may arrive after newer ones."""
    record_days(command, api, 3)
    first = saved(home)[0].folder
    first.rename(tmp_path / first.name)
    command("import-notebooks", notebooks(tmp_path))
    (tmp_path / first.name).rename(first)
    assert command("load") == 0
    late = contents(database)
    command("database", "rebuild")
    assert contents(database) == late


def test_rebuilding_never_loses_a_reading(
    command: Command, api: FakeThreads, home: Home, database: Database, tmp_path: Path
) -> None:
    record_days(command, api, 2)
    command("load")
    before = contents(database)
    folder = saved(home)[0].folder
    folder.rename(tmp_path / "gone")
    assert command("database", "rebuild") == 1
    assert contents(database) == before


def test_missing_and_zero_stay_different(
    command: Command, api: FakeThreads, database: Database
) -> None:
    api.stats[POST] = {"shares": None, "quotes": 0, "replies": -4}
    command("record")
    assert command("load") == 0
    [row] = query(database, "select * from readings.post_readings where post_id = %s", POST)
    assert (row["shares"], row["shares_status"]) == (None, "missing")
    assert (row["quotes"], row["quotes_status"]) == (0, "ok")
    assert (row["replies"], row["replies_status"]) == (None, "invalid")
    assert row["likes_reliable"] is False


def test_bad_rows_are_set_aside_and_the_rest_is_loaded(
    command: Command, api: FakeThreads, home: Home, database: Database
) -> None:
    command("record")
    [run] = saved(home)

    def spoil(rows: dict[str, Any]) -> None:
        readings = [r for r in rows["post_readings"] if not r["post_id"].endswith("0")]
        readings[0]["views"] = -1
        readings[1]["views"] = None  # but its status is ok
        readings[2]["views"] = 10**30
        readings[3]["post_id"] = "5"  # not in the list of posts
        readings[4]["account_id"] = "999"
        readings[5]["observed_at"] = "2026-03-01T15:30:00"  # no time zone
        del readings[6]["quotes"]
        rows["post_readings"].append({**readings[7], "views": 12345})  # the same key twice
        rows["post_readings"].append(readings[8])  # an exact copy
        rows["account_days"][0]["until"] = rows["account_days"][0]["since"]
        rows["demographics"][0]["group_name"] = "A\0"
        rows["posts"][0]["published_at"] = "yesterday"

    counts = run.info["counts"]
    change(run, spoil)
    assert command("load") == 1
    aside = query(database, "select * from readings.rows_set_aside order by table_name, row_number")
    reasons = [(row["table_name"], row["reason"]) for row in aside]
    assert reasons.count(("posts", "wrong value: published_at")) == 1
    assert ("account_days", "the period is not one whole Pacific day") in reasons
    assert ("demographics", "wrong value: group_name") in reasons
    readings = [reason for table, reason in reasons if table == "post_readings"]
    assert sorted(readings) == sorted(
        [
            "views does not match its status",
            "views does not match its status",
            "wrong value: views",
            "the post is not known",  # number 3
            "the post is not known",  # the post whose own row was set aside
            "another account",
            "wrong value: observed_at",
            "no field 'quotes'",
            "another row with the same key has other values",
        ]
    )
    stored = number(database, "select count(*) from readings.post_readings")
    assert stored == counts["post_readings"] + 2 - 1 - len(readings)
    assert all(json.loads(row["row_json"]) for row in aside)


def test_the_database_itself_rejects_duplicates_and_wrong_values(
    command: Command, database: Database
) -> None:
    command("record")
    command("load")
    with database.connect() as connection:
        with pytest.raises(psycopg.errors.UniqueViolation):
            connection.execute(
                "insert into readings.followers select * from readings.followers limit 1"
            )
        with pytest.raises(psycopg.errors.CheckViolation):
            connection.execute("update readings.post_readings set views = null")
        with pytest.raises(psycopg.errors.CheckViolation):
            connection.execute("update readings.followers set followers = -1")


def test_damaged_readings_are_named_and_the_others_loaded(
    command: Command,
    api: FakeThreads,
    home: Home,
    database: Database,
    capsys: pytest.CaptureFixture[str],
) -> None:
    record_days(command, api, 5)
    runs = saved(home)
    (runs[0].folder / "readings.json").write_text("{}")
    change(runs[1], lambda info: info.update(format=2), "run.json")
    change(runs[2], lambda info: info.update(account_id="999"), "run.json")
    change(runs[3], lambda rows: rows.pop("followers"))
    capsys.readouterr()
    assert command("load") == 1
    shown = capsys.readouterr().err
    for run, reason in zip(
        runs, ("checksum", "format 2", "another account", "no followers"), strict=False
    ):
        assert any(run.folder.name in line and reason in line for line in shown.splitlines())
    assert number(database, "select count(*) from readings.runs") == 1
    assert command("database", "status") == 1


def test_a_loaded_reading_that_changes_is_reported(
    command: Command, home: Home, capsys: pytest.CaptureFixture[str]
) -> None:
    command("record")
    command("load")
    change(saved(home)[0], lambda rows: rows["followers"][0].update(followers=1))
    assert command("load") == 1
    assert "changed after it was loaded" in capsys.readouterr().err


def test_an_interrupted_load_is_complete_after_the_next(
    command: Command, api: FakeThreads, database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    record_days(command, api, 2)

    def power_cut(*_: Any) -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr("threads_pipeline.loader._save_reading", power_cut)
        with pytest.raises(KeyboardInterrupt):
            command("load")
    assert number(database, "select count(*) from readings.runs") == 0
    assert command("load") == 0
    after = contents(database)
    command("database", "rebuild")
    assert contents(database) == after


def test_an_incomplete_reading_is_loaded_as_incomplete(
    command: Command, api: FakeThreads, database: Database
) -> None:
    api.failures[f"{POST}/insights"] = error(500, 2)
    assert command("record") == 1
    assert command("load") == 0
    [run] = query(database, "select complete, failures from readings.runs")
    assert run["complete"] is False
    assert run["failures"][0]["post_id"] == POST


def test_only_one_command_writes_at_a_time(command: Command, database: Database) -> None:
    command("record")
    with database.connect(write=True):
        assert command("load") == 1
    assert command("load") == 0


def test_a_later_version_adds_its_changes_once(
    command: Command, database: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    command("record")
    command("load")
    package = Path(database_module.__file__).parent
    (tmp_path / "migrations").mkdir()
    for file in (package / "migrations").iterdir():
        (tmp_path / "migrations" / file.name).write_bytes(file.read_bytes())
    later = tmp_path / "migrations" / "0002_later.sql"
    later.write_text("alter table readings.posts add column note text;")
    with monkeypatch.context() as patch:
        patch.setattr(database_module, "files", lambda _: tmp_path)
        with database.connect(write=True) as connection:
            assert migrate(connection) == ["0002_later.sql"]
            assert migrate(connection) == []
            assert connection.execute("select count(note) from readings.posts").fetchone()
            later.write_text("select 1;")
            with pytest.raises(SetupError, match="changed after it was applied"):
                migrate(connection)
    assert command("load") == 1  # the older code does not touch it
    assert command("database", "rebuild") == 0


def test_the_password_and_port_stay_private(database: Database, home: Home) -> None:
    assert database.home.database_password_file.stat().st_mode & 0o077 == 0
    assert home.settings().database_port == 55432
    (home.root / "secrets" / "database_password").write_text("wrong")
    with pytest.raises(SetupError, match="can't be reached"), database.connect():
        pass


# The notebooks

NOTEBOOK_POST = "17000000000000001"


def notebooks(folder: Path, later: bool = False) -> Path:
    folder = folder / "threadlens"
    folder.mkdir(exist_ok=True)
    first, day_one = "2026-02-20 10:00:00+00:00", "2026-02-21 10:10:00+00:00"
    one, two = NOTEBOOK_POST, "17000000000000002"
    readings = [
        f"{ACCOUNT},{one},{one},1,{first},{day_one},100,3,2,1,0,",
        f"{ACCOUNT},{two},{one},2,{first},{day_one},50,1,0,0,0,0",
        f"999,1,1,1,{first},{day_one},1,1,1,1,1,1",
    ]
    if later:
        readings.append(f"{ACCOUNT},{one},{one},1,{first},2026-02-22 10:10:00+00:00,200,3,2,1,0,1")
    header = (
        "account_id,post_id,root_id,part,published,read_at,"
        "views,likes,replies,reposts,quotes,shares"
    )
    (folder / "post_readings.csv").write_text("\n".join([header, *readings]) + "\n")
    (folder / "followers.csv").write_text(f"account_id,date,followers\n{ACCOUNT},2026-02-21,480\n")
    (folder / "demographics.csv").write_text(
        "account_id,date,group,followers,share %,breakdown\n"
        f"{ACCOUNT},2026-02-21,United States,240,50.0,country\n"
        f'{ACCOUNT},2026-02-21,"Austin, Texas",24,5.0,city\n'
        f"{ACCOUNT},2026-02-21,Women,120,25.0,gender\n"
    )
    return folder


def test_import_of_the_notebooks(
    command: Command, database: Database, home: Home, tmp_path: Path
) -> None:
    source = notebooks(tmp_path)
    assert command("import-notebooks", source) == 0
    assert command("import-notebooks", source) == 0
    readings = query(database, "select * from readings.post_readings order by views desc")
    assert [r["views"] for r in readings] == [100, 50]
    assert (readings[0]["shares"], readings[0]["shares_status"]) == (None, "missing")
    [followers] = query(database, "select * from readings.followers")
    assert followers["observed_at"] == datetime(2026, 2, 21, 18, tzinfo=UTC)  # noon in Chicago
    assert followers["time_is_exact"] is False
    groups = query(database, "select group_code, share from readings.demographics order by share")
    shares = {group["group_code"]: group["share"] for group in groups}
    assert shares == {"Austin, Texas": 0.05, "F": 0.25, "US": 0.5}
    [day] = query(
        database, "select * from kpis.post_milestones where label = '24 h' and views = 100"
    )
    assert day["status"] == "measured"
    for path in home.imports.rglob("*"):
        assert path.stat().st_mode & 0o077 == 0, path


def test_a_later_import_adds_only_what_is_new(
    command: Command, database: Database, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    command("import-notebooks", notebooks(tmp_path))
    capsys.readouterr()
    assert command("import-notebooks", notebooks(tmp_path, later=True)) == 0
    assert "1 rows saved, 9 already there" in capsys.readouterr().out
    assert number(database, "select count(*) from readings.post_readings") == 3


def test_an_import_is_not_a_reading_of_the_day(
    command: Command, api: FakeThreads, home: Home, tmp_path: Path
) -> None:
    command("import-notebooks", notebooks(tmp_path))
    assert is_due(home.raw, api.now, home.settings())
    assert missed_days(home.raw, api.now + timedelta(days=3), home.settings()) == []


def test_the_recorder_knows_more_about_a_post_than_the_notebooks(
    command: Command, api: FakeThreads, database: Database, tmp_path: Path
) -> None:
    source = notebooks(tmp_path)
    file = source / "post_readings.csv"
    published = str(next(p["timestamp"] for p in api.posts() if p["id"] == POST))
    file.write_text(
        file.read_text()
        .replace(NOTEBOOK_POST, POST)
        .replace("2026-02-20 10:00:00+00:00", published)
    )
    command("import-notebooks", source)
    api.now += timedelta(days=2)
    command("record")
    command("load")
    [post] = query(database, "select * from readings.posts where post_id = %s", POST)
    assert post["media_type"] == "TEXT_POST"
    assert post["first_seen_at"].date() == date(2026, 2, 21)
    assert post["last_seen_at"] == api.now


@pytest.mark.parametrize("problem", ["no files", "no column"])
def test_other_files_are_refused(
    problem: str, command: Command, home: Home, tmp_path: Path
) -> None:
    if problem == "no column":
        (tmp_path / "followers.csv").write_text("date,count\n2026-02-21,1\n")
    assert command("import-notebooks", tmp_path) == 1
    assert list(home.imports.iterdir()) == []


def test_a_wrong_cell_is_set_aside(command: Command, database: Database, tmp_path: Path) -> None:
    source = notebooks(tmp_path)
    (source / "followers.csv").write_text(
        f"account_id,date,followers\n{ACCOUNT},2026-02-21,many\n{ACCOUNT},21/2/2026,480\n"
    )
    assert command("import-notebooks", source) == 1
    assert number(database, "select count(*) from readings.rows_set_aside") == 2
    assert number(database, "select count(*) from readings.followers") == 0


def test_a_database_of_step_2_gets_the_new_columns(
    command: Command, database: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The rows that are there stay, also in a database that is upgraded and not rebuilt."""
    package = Path(database_module.__file__).parent
    (tmp_path / "migrations").mkdir()
    first = "0001_tables.sql"
    (tmp_path / "migrations" / first).write_bytes((package / "migrations" / first).read_bytes())
    with monkeypatch.context() as patch:
        patch.setattr(database_module, "files", lambda _: tmp_path)
        with database.connect(write=True) as connection:
            assert migrate(connection) == [first]
            connection.execute(
                "insert into readings.runs (run_id, source, account_id, started_at, finished_at, "
                "complete, failures, warnings, versions, readings_sha256) values "
                "('old', 'recorder', %s, now(), now(), true, '[]', '[]', '{}', '')",
                [ACCOUNT],
            )
    command("record")
    command("load")
    assert number(database, "select count(*) from readings.runs") == 2
    assert number(database, "select count(planned_for) from readings.post_readings") == 0

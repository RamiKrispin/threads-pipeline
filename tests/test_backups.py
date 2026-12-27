"""Backups of a real database, and restoring them."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pytest
from conftest import Command
from fake_threads import FakeThreads

from threads_pipeline import backups
from threads_pipeline.database import Database, drop_everything
from threads_pipeline.home import Home


def contents(database: Database) -> dict[str, object]:
    with database.connect() as connection:
        return backups.contents(connection)


def names(database: Database) -> set[str]:
    with database.connect("postgres") as connection:
        return {row["datname"] for row in connection.execute("select datname from pg_database")}


def test_a_backup_is_tested_and_can_be_restored(
    command: Command, api: FakeThreads, home: Home, database: Database
) -> None:
    command("record")
    command("load")
    before = contents(database)
    assert command("database", "backup") == 0
    [backup] = backups.all_backups(home)
    assert backup.stat().st_mode & 0o077 == 0
    assert "restore_test" not in names(database)
    with database.connect(write=True) as connection:
        drop_everything(connection)
    assert command("database", "restore") == 0
    after = contents(database)
    del before["kpis.refreshes"], after["kpis.refreshes"]
    assert after == before
    assert "threads_before_restore" in names(database)


def test_a_restore_adds_newer_readings(
    command: Command, api: FakeThreads, home: Home, database: Database
) -> None:
    command("record")
    command("load")
    command("database", "backup")
    api.now += timedelta(days=1)
    command("record")
    command("load")
    before = contents(database)
    assert command("database", "restore", backups.all_backups(home)[0]) == 0
    after = contents(database)
    assert after["readings.post_readings"] == before["readings.post_readings"]


def test_a_restore_needs_no_saved_readings(
    command: Command, home: Home, database: Database
) -> None:
    command("record")
    command("load")
    command("database", "backup")
    before = contents(database)
    home.raw.rename(home.root / "lost")
    home.raw.mkdir()
    assert command("database", "restore") == 0
    assert contents(database)["readings.post_readings"] == before["readings.post_readings"]


def test_a_damaged_backup_changes_nothing(command: Command, home: Home, database: Database) -> None:
    command("record")
    command("load")
    command("database", "backup")
    before = contents(database)
    [backup] = backups.all_backups(home)
    backup.write_bytes(backup.read_bytes()[: backup.stat().st_size // 2])
    assert command("database", "restore") == 1
    assert contents(database) == before
    assert "threads_restored" not in names(database)


def test_a_backup_that_fails_its_test_is_not_kept(
    command: Command, home: Home, database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    command("record")
    command("load")
    dump = Database.dump

    def damaged(self: Database, file: Path) -> None:
        dump(self, file)
        with self.connect() as connection:  # as if a row were not in the file
            connection.execute("delete from kpis.posts where true")
        dump(self, file)

    monkeypatch.setattr(Database, "dump", damaged)
    assert command("database", "backup") == 1
    assert backups.all_backups(home) == []


def test_nothing_to_back_up(command: Command, home: Home, database: Database) -> None:
    assert command("database", "backup") == 1
    assert command("database", "restore") == 1


def test_when_a_backup_is_due(home: Home, api: FakeThreads) -> None:
    settings = home.settings()
    assert backups.is_due(home, api.now, settings)
    (home.backups / f"{api.now:%Y%m%dT%H%M%SZ}.dump").touch()
    assert not backups.is_due(home, api.now + timedelta(hours=17), settings)  # 02:30 in Chicago
    assert backups.is_due(home, api.now + timedelta(hours=18), settings)


def test_old_backups_are_removed(home: Home, api: FakeThreads) -> None:
    for age in range(500):
        (home.backups / f"{api.now - timedelta(days=age):%Y%m%dT%H%M%SZ}.dump").touch()
    backups._remove_old(home, api.now)
    kept = [backups.taken_at(file) for file in backups.all_backups(home)]
    assert len([taken for taken in kept if api.now - taken <= timedelta(days=14)]) == 15
    older = [taken for taken in kept if api.now - taken > timedelta(days=14)]
    assert {taken.day for taken in older} == {1}
    assert len(older) == 11  # and the first one of this month is among the recent ones


def test_a_file_is_only_for_a_restore(command: Command, tmp_path: Path) -> None:
    assert command("database", "backup", tmp_path) == 1

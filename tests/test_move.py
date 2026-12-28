"""Moving to another Mac, as in docs/move-to-another-mac.md, and what the review of step 5 found.

The containers, their image and their volume belong to the test and are removed at the end.
"""

from __future__ import annotations

import json
import re
import subprocess
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import pytest
from conftest import Command, Dagster, saved
from fake_threads import FakeThreads
from rehearse_move import contents, rehearse

from threads_pipeline import cli, jobs, schedule
from threads_pipeline.database import Database
from threads_pipeline.home import Home, SetupError
from threads_pipeline.recorder import only_one

GUIDE = Path(__file__).parents[1] / "docs" / "move-to-another-mac.md"


@pytest.fixture
def recorded(command: Command, api: FakeThreads) -> None:
    """A Mac that has recorded for two days, with a backup of the first one."""
    api.now = datetime.now(UTC) - timedelta(days=1)
    assert command("record") == 0
    assert command("load") == 0
    assert command("database", "backup") == 0
    api.now = datetime.now(UTC)
    assert command("record") == 0
    assert command("load") == 0


def pack(root: Path) -> Path:
    """With the command of the guide."""
    guide = GUIDE.read_text()
    [line] = re.findall(r"^ *(\(umask 077; tar .*\))$", guide, re.MULTILINE)
    assert "threads-pipeline-data" in line
    archive = root.parent / "moved.tgz"
    line = line.replace("~/Desktop/threads-pipeline-data.tgz", f"'{archive}'")
    line = line.replace("-C .. ", f"-C '{root.parent}' ").replace(
        "threads-pipeline-data", root.name
    )
    subprocess.run(["/bin/bash", "-c", line], check=True)
    return archive


def test_moving_to_another_mac(
    recorded: None,
    home: Home,
    database: Database,
    containers: Database,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with database.connect() as connection:
        before = contents(connection)
    (home.root / "app").mkdir()
    (home.root / "app" / "large").touch()
    archive = pack(home.root)
    assert archive.stat().st_mode & 0o077 == 0

    # The new Mac has the folder, but no containers and no database.
    new = containers.home
    subprocess.run(["/bin/rm", "-r", str(new.root)], check=True)
    new.root.mkdir()
    subprocess.run(
        ["/usr/bin/tar", "-xzpf", str(archive), "--strip-components", "1", "-C", str(new.root)],
        check=True,
    )
    assert not new.app.exists()
    for path in new.root.rglob("*"):
        assert path.stat().st_mode & 0o077 == 0, path

    def command(*arguments: str) -> int:
        return cli.main(["--home", str(new.root), *arguments], database=containers)

    assert command("database", "start") == 0
    assert command("load") == 0
    with containers.connect() as connection:
        after = contents(connection)
    readings = {name for name in before if name.startswith("readings.")}
    assert {name: after[name] for name in readings} == {name: before[name] for name in readings}
    assert before["readings.post_readings"][0] > 0

    schedule_is = ["off"]
    monkeypatch.setattr(schedule, "is_on", lambda: schedule_is[-1] == "on")
    monkeypatch.setattr(schedule, "turn_off", lambda: schedule_is.append("off"))
    assert command("dagster", "on") == 0, capsys.readouterr().err
    assert command("status") == 0
    shown = capsys.readouterr().out
    assert "Recorded by:      Dagster" in shown
    assert "Missed days:      none" in shown

    # While Dagster runs, these commands run in its container, where the lock of a reading works.
    count = len(saved(new))
    assert command("token", "check") == 0
    assert command("record") == 0
    assert len(saved(new)) == count + 1
    assert saved(new)[-1].info["versions"]["pipeline_commit"] == "test"

    # Another website can't turn the recording off through the web page.
    answer = ask_dagster(containers, "{ version }")
    assert "version" in answer["data"]
    answer = ask_dagster(containers, 'mutation { deletePipelineRun(runId: "none") { __typename } }')
    assert answer["data"]["deletePipelineRun"]["__typename"] == "UnauthorizedError"


def ask_dagster(database: Database, query: str) -> Any:
    """The way another website could: a plain request, which a browser sends without asking."""
    address = f"http://127.0.0.1:{database.web_port}/graphql?{urlencode({'query': query})}"
    headers = ("-H", "Content-Type: text/plain", "-H", "Origin: https://example.org")
    asked = ["/usr/bin/curl", "--silent", "--max-time", "20", "--data", "", *headers, address]
    return json.loads(subprocess.run(asked, check=True, capture_output=True).stdout)


def test_a_rehearsal_only_reads(recorded: None, home: Home, database: Database) -> None:
    files = {path: path.stat().st_mtime_ns for path in home.root.rglob("*")}
    said: list[str] = []
    folder = home.root.parent / "rehearsal"
    folder.mkdir()
    assert rehearse(home, database, folder, said.append), said
    assert {path: path.stat().st_mtime_ns for path in home.root.rglob("*")} == files
    assert not list(folder.rglob("token*"))
    assert any("readings.post_readings" in line for line in said)


def test_a_rehearsal_finds_a_lost_reading(recorded: None, home: Home, database: Database) -> None:
    lost = saved(home)[-1].folder
    lost.rename(home.root / lost.name)
    said: list[str] = []
    folder = home.root.parent / "rehearsal"
    folder.mkdir()
    assert not rehearse(home, database, folder, said.append)
    assert any("DIFFERENT" in line and "readings.runs" in line for line in said)


def test_a_second_private_folder_can_not_take_over_the_containers(
    server: Database, tmp_path: Path
) -> None:
    other = Home(tmp_path / "other")
    other.create()
    second = Database(other, server.port, server.project)
    for action in (second.start, second.stop, second.stop_dagster, second.start_dagster):
        with pytest.raises(SetupError, match=r"belong to the private folder|code for"):
            action()
    assert not other.database_password_file.exists()
    server.start()  # its own folder still can


def test_a_command_during_a_reading_says_so(
    home: Home, run: Callable[..., int], capsys: pytest.CaptureFixture[str]
) -> None:
    with only_one(home):
        assert run("token", "renew") == 1
        assert run("record") == 1
    assert "Another reading is under way" in capsys.readouterr().err


def test_all_old_runs_are_removed(dagster: Dagster, monkeypatch: pytest.MonkeyPatch) -> None:
    """Not only the first of them, because new posts can start more than 1,000 runs a day."""
    for _ in range(3):
        dagster.run("old_runs")
    monkeypatch.setattr(jobs, "KEEP_RUNS", timedelta(seconds=-60))
    monkeypatch.setattr(jobs, "REMOVE_AT_ONCE", 1)
    dagster.run("old_runs")
    assert len(dagster.instance.get_runs()) == 1  # the one that removed the others

"""The switch from the macOS schedule to Dagster, in real containers with a simulated account.

The containers, their image and their volume belong to the test and are removed at the end.
"""

from __future__ import annotations

import os
import subprocess
import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from conftest import free_port, saved
from fake_threads import ACCOUNT, TOKEN
from pydantic import SecretStr

from threads_pipeline import cli, schedule, switch
from threads_pipeline.database import Database, time_zone
from threads_pipeline.home import Home, SetupError
from threads_pipeline.new_posts import State
from threads_pipeline.recorder import only_one
from threads_pipeline.runs import finished_runs

TESTS = Path(__file__).parent
dagster_is_on = Database.dagster_is_on


@pytest.fixture
def macos(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """What was asked of the macOS schedule, which is on at the start."""
    asked = ["on"]
    monkeypatch.setattr(schedule, "turn_on", lambda *_: asked.append("on"))
    monkeypatch.setattr(schedule, "turn_off", lambda: asked.append("off"))
    monkeypatch.setattr(schedule, "is_on", lambda: asked[-1] == "on")
    return asked


@pytest.fixture
def containers(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Database]:
    monkeypatch.setattr(Database, "dagster_is_on", dagster_is_on)
    monkeypatch.setenv("TESTS_FOLDER", str(TESTS))
    home = Home(tmp_path / "private folder")
    home.create()
    home.save_account(ACCOUNT)
    home.save_token(SecretStr(TOKEN))
    source = tmp_path / "source"
    source.mkdir()
    subprocess.run(
        [
            "/bin/cp",
            "-R",
            *("src", "docker", "README.md", "pyproject.toml", "uv.lock"),
            str(source),
        ],
        cwd=TESTS.parent,
        check=True,
    )
    (source / "COMMIT").write_text("test")
    # install.sh makes every file in the private folder readable only by you, also these.
    subprocess.run(["/bin/chmod", "-R", "go=", str(source)], check=True)
    database = Database(
        home,
        free_port(),
        project=f"threads-pipeline-test-switch-{os.getpid()}",
        web_port=free_port(),
        source=source,
        more_files=(TESTS / "in_container" / "compose.yaml",),
    )
    try:
        yield database
    finally:
        database._compose("down", "--volumes", "--rmi", "local", "--timeout", "3")


def wait_until(done: Callable[[], bool], seconds: int = 120) -> None:
    end = time.monotonic() + seconds
    while not done():
        assert time.monotonic() < end, "It took too long"
        time.sleep(1)


def test_the_switch_and_back(
    containers: Database,
    macos: list[str],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    home = containers.home
    monkeypatch.setattr(switch, "WAIT", 120)

    def command(*arguments: str) -> int:
        return cli.main(["--home", str(home.root), *arguments], database=containers)

    assert command("dagster", "on") == 0, capsys.readouterr().err
    assert macos == ["on", "off"]
    [daily] = saved(home)
    assert daily.complete
    assert daily.info["versions"]["pipeline_commit"] == "test"
    assert State.load(home).searched_at
    for path in home.root.rglob("*"):
        assert path.stat().st_mode & 0o077 == 0, path
        assert path.stat().st_uid == os.getuid(), path
    clock = containers._compose("exec", "-T", "code", "date", "+%z").strip()
    assert clock == datetime.now().astimezone().strftime("%z"), time_zone()
    assert " /data " not in containers._compose("exec", "-T", "web", "cat", "/proc/mounts")

    assert command("status") == 0
    assert command("schedule", "on") == 1  # not both
    assert command("database", "stop") == 1
    shown = capsys.readouterr()
    assert "Recorded by:      Dagster" in shown.out
    assert "Dagster needs the database" in shown.err

    # The containers are killed, as in a power cut. Then Dagster goes on by itself.
    containers._compose("kill", "code", "daemon")
    home.new_posts_file.unlink()
    before = len(list(finished_runs(home.new_posts, by_day=True)))
    containers._compose("start", "code", "daemon")
    wait_until(lambda: len(list(finished_runs(home.new_posts, by_day=True))) > before)
    assert len(saved(home)) == 1

    assert command("dagster", "off") == 0
    assert macos == ["on", "off", "on"]
    assert not containers.dagster_is_on()
    assert command("database", "status") in (0, 1)  # the database still runs


@pytest.fixture
def simulated(monkeypatch: pytest.MonkeyPatch) -> dict[str, str | None]:
    """The switch without containers. `problem` is what is not proven yet."""
    state: dict[str, str | None] = {"problem": None}
    monkeypatch.setattr(Database, "start_dagster", lambda _: None)
    monkeypatch.setattr(switch, "_not_proven", lambda *_: state["problem"])
    return state


def to_dagster(home: Home, sleep: Callable[[float], None] = lambda _: None) -> None:
    switch.to_dagster(
        home, Database(home, 1), clock=lambda: datetime.now(UTC), sleep=sleep, say=lambda _: None
    )


def test_without_proof_the_macos_schedule_stays_on(
    home: Home, macos: list[str], simulated: dict[str, str | None]
) -> None:
    simulated["problem"] = "it has not read Threads yet"
    with pytest.raises(SetupError, match="Nothing was switched"):
        to_dagster(home)
    assert macos == ["on"]


def test_containers_that_do_not_start_change_nothing(
    home: Home, macos: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(_: Database) -> None:
        raise SetupError("Docker could not do this.")

    monkeypatch.setattr(Database, "start_dagster", broken)
    with pytest.raises(SetupError, match="Docker"):
        to_dagster(home)
    assert macos == ["on"]


def test_a_reading_of_the_macos_schedule_is_not_cut_off(
    home: Home, macos: list[str], simulated: dict[str, str | None]
) -> None:
    lock = only_one(home)
    lock.__enter__()
    waited = []

    def sleep(seconds: float) -> None:
        assert macos == ["on"]
        waited.append(seconds)
        if len(waited) == 3:
            lock.__exit__(None, None, None)

    to_dagster(home, sleep)
    assert len(waited) == 3
    assert macos == ["on", "off"]


def test_what_counts_as_proof(home: Home) -> None:
    now = datetime.now(UTC)
    database = Database(home, 1)
    assert switch._not_proven(home, database, now, now) == "it has not read Threads yet"
    State(now - timedelta(minutes=1)).save(home)
    assert switch._not_proven(home, database, now, now) == "it has not read Threads yet"
    State(now + timedelta(minutes=1)).save(home)
    assert switch._not_proven(home, database, now, now) == "there is no complete reading of the day"


def test_going_back_starts_macos_before_dagster_stops(
    home: Home, macos: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(Database, "stop_dagster", lambda _: macos.append("dagster stopped"))
    switch.to_macos(home, Database(home, 1))
    assert macos == ["on", "on", "dagster stopped"]

from __future__ import annotations

import json
import os
import shutil
import socket
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from fake_threads import ACCOUNT, TOKEN, FakeThreads
from pydantic import SecretStr

from threads_pipeline import cli, schedule
from threads_pipeline.database import Database, drop_everything
from threads_pipeline.home import Home
from threads_pipeline.runs import Run, finished_runs

Command = Callable[..., int]


@pytest.fixture(autouse=True)
def isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    """Tests can't use the real token, the network or the schedule of this Mac."""
    monkeypatch.delenv("THREADS_API_KEY", raising=False)
    monkeypatch.delenv("THREADS_PIPELINE_HOME", raising=False)

    def refuse(*_: Any) -> None:
        raise AssertionError("A test tried to leave the simulation")

    monkeypatch.setattr(socket.socket, "connect", refuse)
    monkeypatch.setattr(schedule, "_launchctl", refuse)
    monkeypatch.setattr(Database, "dagster_is_on", lambda _: False)


@pytest.fixture
def api() -> FakeThreads:
    return FakeThreads()


@pytest.fixture
def home(tmp_path: Path) -> Home:
    """A private folder that is ready to record."""
    home = Home(tmp_path / "private")
    home.create()
    home.save_account(ACCOUNT)
    home.save_token(SecretStr(TOKEN))
    text = home.settings_file.read_text().replace('time_zone = ""', 'time_zone = "America/Chicago"')
    home.settings_file.write_text(text)
    return home


@pytest.fixture
def run(api: FakeThreads, home: Home) -> Command:
    """Runs a command against the simulated account."""

    def run(*arguments: str) -> int:
        return cli.main(
            ["--home", str(home.root), *arguments],
            clock=api.clock,
            http_transport=api.http,
            sleep=lambda _: None,
        )

    return run


def free_port() -> int:
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        port: int = free.getsockname()[1]
        return port


@pytest.fixture(scope="session")
def server(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Database]:
    """A real Postgres in its own container and volume, which are removed at the end."""
    home = Home(tmp_path_factory.mktemp("server") / "private")
    home.create()
    server = Database(home, free_port(), project=f"threads-pipeline-test-{os.getpid()}")
    try:
        server.start()
        yield server
    finally:
        server._compose("down", "--volumes")


@pytest.fixture
def database(server: Database, home: Home) -> Database:
    """An empty database that belongs to the private folder of the test."""
    with server.connect(write=True) as connection:
        drop_everything(connection)
    shutil.copy(server.home.database_password_file, home.database_password_file)
    return Database(home, server.port, server.project)


@pytest.fixture
def command(api: FakeThreads, home: Home, database: Database) -> Command:
    """Runs a command against the simulated account and the test database."""

    def command(*arguments: str | Path) -> int:
        return cli.main(
            ["--home", str(home.root), *map(str, arguments)],
            clock=api.clock,
            http_transport=api.http,
            sleep=lambda _: None,
            database=database,
        )

    return command


def saved(home: Home) -> list[Run]:
    return list(finished_runs(home.raw))


def readings(run: Run) -> dict[str, Any]:
    result: dict[str, Any] = json.loads((run.folder / "readings.json").read_text())
    return result

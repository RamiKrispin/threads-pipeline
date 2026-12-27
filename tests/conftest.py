from __future__ import annotations

import json
import socket
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from fake_threads import ACCOUNT, TOKEN, FakeThreads
from pydantic import SecretStr

from threads_pipeline import cli, schedule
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


def saved(home: Home) -> list[Run]:
    return list(finished_runs(home.raw))


def readings(run: Run) -> dict[str, Any]:
    result: dict[str, Any] = json.loads((run.folder / "readings.json").read_text())
    return result

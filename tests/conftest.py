from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import dagster as dg
import pytest
from fake_threads import ACCOUNT, HEARTBEAT_HOST, TOKEN, FakeThreads
from pydantic import SecretStr

from threads_pipeline import cli, jobs, schedule
from threads_pipeline.database import Database, drop_everything
from threads_pipeline.home import Home
from threads_pipeline.jobs import Pipeline
from threads_pipeline.runs import Run, finished_runs

Command = Callable[..., int]
TESTS = Path(__file__).parent
dagster_is_on = Database.dagster_is_on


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


@pytest.fixture
def pipeline(api: FakeThreads, home: Home, database: Database) -> Pipeline:
    return Pipeline(home, database, api.clock, api.http, lambda _: None)


@pytest.fixture
def instance() -> Iterator[dg.DagsterInstance]:
    with dg.DagsterInstance.ephemeral() as instance:
        yield instance


class Dagster:
    def __init__(self, pipeline: Pipeline, instance: dg.DagsterInstance) -> None:
        self.defs = jobs.definitions(pipeline)
        self.pipeline, self.instance = pipeline, instance

    def run(self, job: str) -> dg.ExecuteInProcessResult:
        return self.defs.resolve_job_def(job).execute_in_process(
            instance=self.instance, raise_on_error=False
        )

    def check(self, sensor: dg.SensorDefinition) -> dg.RunRequest | str:
        """What the sensor asks for, or why it does nothing."""
        context = dg.build_sensor_context(
            instance=self.instance, resources={"pipeline": self.pipeline}
        )
        result: Any = sensor(context)
        return result if isinstance(result, dg.RunRequest) else str(result.skip_message)

    def number(self, table: str) -> int:
        with self.pipeline.database.connect() as connection:
            row = connection.execute(f"select count(*) as n from {table}").fetchone()  # noqa: S608
            assert row
            return int(row["n"])


@pytest.fixture
def dagster(pipeline: Pipeline, instance: dg.DagsterInstance) -> Dagster:
    return Dagster(pipeline, instance)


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


class Mail:
    """The mail server. What arrives is in `sent`, as subject and text."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, str]] = []
        self.down = False

    def __call__(self, *_: Any, **__: Any) -> Mail:
        if self.down:
            raise OSError("no network")
        return self

    def __enter__(self) -> Mail:
        return self

    def __exit__(self, *_: object) -> None:
        pass

    def login(self, user: str, password: str) -> None:
        assert (user, password) == ("me@example.com", "mail-password")

    def send_message(self, message: Any) -> None:
        assert message["To"] == "me@example.com"
        self.sent.append((message["Subject"], message.get_content()))


@pytest.fixture
def mail(home: Home, monkeypatch: pytest.MonkeyPatch) -> Mail:
    """Alerts go to a simulated mail server and heartbeat service."""
    home.change_settings(
        alert_email="me@example.com", heartbeat_url=f"https://{HEARTBEAT_HOST}/example"
    )
    home.mail_password_file.touch(0o600)
    home.mail_password_file.write_text("mail-password")
    mail = Mail()
    monkeypatch.setattr("smtplib.SMTP_SSL", mail)
    return mail


def saved(home: Home) -> list[Run]:
    return list(finished_runs(home.raw))


def readings(run: Run) -> dict[str, Any]:
    result: dict[str, Any] = json.loads((run.folder / "readings.json").read_text())
    return result

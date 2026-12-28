"""The containers, the connection to Postgres, and the versions of its tables."""

from __future__ import annotations

import hashlib
import os
import secrets
import shutil
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from importlib.resources import as_file, files
from pathlib import Path
from typing import IO, Any

import psycopg
from psycopg import sql
from psycopg.rows import DictRow, dict_row

from .home import Home, Settings, SetupError, write_safely

Connection = psycopg.Connection[DictRow]

DAGSTER = ("code", "web", "daemon")
"""The containers of Dagster: the jobs, the web page, and what starts the jobs."""
_ONE_WRITER = 7_204_110_001
"""The number of the lock that a writing command holds. It only has to be unique in the database."""

_FOLDER_OF_CONTAINER = (
    '{{range .Mounts}}{{if eq .Destination "/run/secrets/database_password"}}{{.Source}}'
    "{{end}}{{end}}"
)
"""Asks Docker which private folder a container uses."""


@dataclass(frozen=True)
class Database:
    home: Home
    port: int
    project: str = "threads-pipeline"
    """Docker puts it in the names of the containers and the volume."""
    host: str = "127.0.0.1"
    web_port: int = 55433
    source: Path | None = None
    """The code for the containers of Dagster. Default: what install.sh put in the app folder."""
    more_files: tuple[Path, ...] = ()
    """More files for Docker Compose, which the tests use."""

    @classmethod
    def of(cls, home: Home, settings: Settings) -> Database:
        return cls(home, settings.database_port, web_port=settings.web_port)

    def start(self) -> None:
        """Start the container and wait until it answers. It also starts again with Docker."""
        self._refuse_another_folder()
        if not self.home.database_password_file.exists():
            write_safely(self.home.database_password_file, secrets.token_urlsafe(32))
        self._compose("up", "--detach", "--wait", "postgres")

    def stop(self) -> None:
        """Stop the container. The data stays in Docker's volume."""
        self._refuse_another_folder()
        self._compose("stop", "postgres")

    def start_dagster(self) -> None:
        """Build the containers of Dagster, start them and wait until they answer."""
        if not (self.source or self.home.source).is_dir():
            raise SetupError("The code for the containers is missing. Run: bash scripts/install.sh")
        self.start()
        with self.connect() as connection:
            found = connection.execute("select from pg_database where datname = 'dagster'")
            if not found.fetchall():
                connection.execute("create database dagster")
        # Always new containers, so that a corrected setting or token is used at once.
        self._compose("up", "--detach", "--wait", "--build", "--force-recreate", *DAGSTER)

    def stop_dagster(self) -> None:
        self._refuse_another_folder()
        self._compose("stop", *DAGSTER)

    def dagster_is_on(self) -> bool:
        """False as well when Docker is not running, because then nothing is recorded."""
        try:
            self._refuse_another_folder()
            running = self._compose("ps", "--services", "--status", "running")
        except SetupError:
            return False
        return set(DAGSTER) <= set(running.split())

    def run_with_dagster(self, *arguments: str | None) -> int:
        """Run a command of this program in the container with the jobs, and show what it says."""
        program = ["exec", "-T", "code", "python", "-m", "threads_pipeline.cli"]
        with self._command(*program, *filter(None, arguments)) as (command, environment):
            return subprocess.run(  # noqa: S603 - fixed arguments, no shell
                command, env=environment, stdin=subprocess.DEVNULL
            ).returncode

    def _refuse_another_folder(self) -> None:
        """The containers have fixed names, so a second private folder would take them over."""
        shown = subprocess.run(  # noqa: S603 - fixed arguments, no shell
            [_docker(), "inspect", f"{self.project}-postgres-1", "--format", _FOLDER_OF_CONTAINER],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
        )
        source = shown.stdout.strip().removeprefix("/host_mnt")
        if shown.returncode != 0 or not source:
            return  # there are no containers yet
        if os.path.realpath(source) != os.path.realpath(self.home.database_password_file):
            raise SetupError(
                f"The containers belong to the private folder {Path(source).parents[1]}, "
                f"not to {self.home.root}. Nothing was changed. If you moved the folder, remove "
                f"the containers, which keeps the data: docker compose -p {self.project} down"
            )

    def dump(self, file: Path) -> None:
        """Copy the whole database to a file, in the format of `pg_restore`."""
        with file.open("wb") as output:
            self._postgres_tool("pg_dump", "--format=custom", "--dbname=threads", output=output)
            os.fsync(output.fileno())

    def restore(self, file: Path, name: str) -> None:
        """Fill the empty database `name` from a file."""
        with file.open("rb") as content:
            self._postgres_tool(
                "pg_restore", "--exit-on-error", "--no-owner", f"--dbname={name}", content=content
            )

    def _postgres_tool(
        self,
        *command: str,
        content: IO[bytes] | None = None,
        output: IO[bytes] | None = None,
    ) -> None:
        """The image of Dagster has these programs. From the Mac, those of Postgres are used."""
        if self.host == "127.0.0.1":
            arguments = [command[0], "--username=threads", *command[1:]]
            self._compose("exec", "-T", "postgres", *arguments, content=content, output=output)
            return
        done = subprocess.run(  # noqa: S603 - fixed programs, no shell
            [
                command[0],
                f"--host={self.host}",
                f"--port={self.port}",
                "--username=threads",
                *command[1:],
            ],
            env={**os.environ, "PGPASSWORD": self.home.database_password_file.read_text("utf-8")},
            stdin=content if content is not None else subprocess.DEVNULL,
            stdout=output if output is not None else subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,  # it could show rows
        )
        if done.returncode != 0:
            raise SetupError(f"{command[0]} failed.")

    def _compose(
        self,
        *arguments: str,
        content: IO[bytes] | None = None,
        output: IO[bytes] | None = None,
    ) -> str:
        with self._command(*arguments) as (command, environment):
            done = subprocess.run(  # noqa: S603 - fixed arguments, no shell
                command,
                env=environment,
                stdin=content if content is not None else subprocess.DEVNULL,
                stdout=output if output is not None else subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
        if done.returncode != 0:
            raise SetupError(
                f"Docker could not do this. Is it running?\n{done.stderr.strip()[-3000:]}"
            )
        return done.stdout or ""

    @contextmanager
    def _command(self, *arguments: str) -> Iterator[tuple[list[str], dict[str, str]]]:
        """A command of Docker Compose for these containers, and its environment."""
        environment = {
            **os.environ,
            "DATABASE_PORT": str(self.port),
            "DATABASE_PASSWORD_FILE": str(self.home.database_password_file),
            "WEB_PORT": str(self.web_port),
            "PRIVATE_FOLDER": str(self.home.root),
            "SOURCE_FOLDER": str(self.source or self.home.source),
            "RUN_AS": f"{os.getuid()}:{os.getgid()}",
            "TIME_ZONE": time_zone(),
        }
        with as_file(files("threads_pipeline") / "compose.yaml") as file:
            chosen = [part for f in (file, *self.more_files) for part in ("-f", str(f))]
            yield [_docker(), "compose", *chosen, "-p", self.project, *arguments], environment

    @contextmanager
    def connect(self, name: str = "threads", *, write: bool = False) -> Iterator[Connection]:
        """A connection with times in UTC. Only one that writes can be open at a time."""
        if not self.home.database_password_file.is_file():
            raise SetupError("There is no database yet. Run: threads-pipeline database start")
        try:
            connection = psycopg.connect(
                host=self.host,
                port=self.port,
                user="threads",
                dbname=name,
                password=self.home.database_password_file.read_text("utf-8"),
                options="-c timezone=UTC",
                connect_timeout=10,
                autocommit=True,
                row_factory=dict_row,
            )
        except psycopg.OperationalError as err:
            raise SetupError(
                f"The database can't be reached. Run: threads-pipeline database start\n{err}"
            ) from None
        with connection:
            if write:
                got = connection.execute(
                    "select pg_try_advisory_lock(%s) as locked", [_ONE_WRITER]
                ).fetchone()
                if not got or not got["locked"]:
                    raise SetupError("Another command is writing to the database. Try again later.")
            yield connection


def _docker() -> str:
    docker = shutil.which("docker") or shutil.which("docker", path="/usr/local/bin")
    if docker is None:
        raise SetupError("Docker was not found. Install Docker Desktop and open it once.")
    return docker


def time_zone() -> str:
    """The time zone of this computer, such as America/Chicago. Containers would use UTC."""
    if chosen := os.environ.get("TZ"):
        return chosen
    _, found, name = os.path.realpath("/etc/localtime").partition("zoneinfo/")
    return name if found else "UTC"


def migrate(connection: Connection) -> list[str]:
    """Bring the tables to the version of this code. Returns the files that were applied.

    Never change a file in `migrations` that has been used: add the next one.
    """
    folder = files("threads_pipeline") / "migrations"
    steps = sorted((f for f in folder.iterdir() if f.name.endswith(".sql")), key=lambda f: f.name)
    applied = []
    with connection.transaction():
        connection.execute("create schema if not exists readings")
        connection.execute("create schema if not exists kpis")
        connection.execute(
            "create table if not exists readings.migrations ("
            "name text primary key, sha256 text not null, "
            "applied_at timestamptz not null default now())"
        )
        done = {
            row["name"]: row["sha256"]
            for row in connection.execute("select name, sha256 from readings.migrations")
        }
        if unknown := sorted(set(done) - {step.name for step in steps}):
            raise SetupError(
                f"The database was changed by a newer version ({', '.join(unknown)}). "
                "Install that version, or run: threads-pipeline database rebuild"
            )
        for step in steps:
            content = step.read_bytes()
            checksum = hashlib.sha256(content).hexdigest()
            if step.name not in done:
                connection.execute(content)
                connection.execute(
                    "insert into readings.migrations (name, sha256) values (%s, %s)",
                    [step.name, checksum],
                )
                applied.append(step.name)
            elif done[step.name] != checksum:
                raise SetupError(
                    f"{step.name} changed after it was applied. "
                    "Run: threads-pipeline database rebuild"
                )
    return applied


def has_tables(connection: Connection) -> bool:
    row = connection.execute("select to_regclass('readings.runs') as found").fetchone()
    return row is not None and row["found"] is not None


def drop_everything(connection: Connection) -> None:
    connection.execute("drop schema if exists readings, kpis cascade")


def replace_rows(
    connection: Connection, schema: str, name: str, rows: list[dict[str, Any]]
) -> None:
    """Replace the content of a table. Every row has the same columns."""
    table = sql.Identifier(schema, name)
    connection.execute(sql.SQL("delete from {}").format(table))
    if not rows:
        return
    columns = list(rows[0])
    command = sql.SQL("copy {} ({}) from stdin").format(
        table, sql.SQL(", ").join(map(sql.Identifier, columns))
    )
    with connection.cursor() as cursor, cursor.copy(command) as copy:
        for row in rows:
            copy.write_row([row[column] for column in columns])

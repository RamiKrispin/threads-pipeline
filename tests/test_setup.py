from __future__ import annotations

import plistlib
import subprocess
from datetime import timedelta
from pathlib import Path

import pytest
from conftest import Command
from fake_threads import ACCOUNT, TOKEN, FakeThreads

from threads_pipeline import cli, schedule
from threads_pipeline.home import Home, SetupError


def answer(monkeypatch: pytest.MonkeyPatch, token: str = TOKEN, confirm: str = "y") -> None:
    monkeypatch.setattr(cli, "getpass", lambda _: token)
    monkeypatch.setattr("builtins.input", lambda _: confirm)


def test_setup_from_nothing(
    tmp_path: Path, api: FakeThreads, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = Home(tmp_path / "new")
    command = ["--home", str(home.root), "setup"]
    answer(monkeypatch, confirm="n")
    assert cli.main(command, http_transport=api.http) == 1
    assert not home.token_file.exists()
    answer(monkeypatch)
    assert cli.main(command, http_transport=api.http) == 0
    assert home.settings().account_id == ACCOUNT
    assert home.token().get_secret_value() == TOKEN
    assert home.token_file.stat().st_mode & 0o777 == 0o600


def test_setup_from_the_environment(
    tmp_path: Path, api: FakeThreads, monkeypatch: pytest.MonkeyPatch
) -> None:
    answer(monkeypatch, token="not used")
    monkeypatch.setenv("THREADS_API_KEY", TOKEN)
    command = ["--home", str(tmp_path / "new"), "setup", "--from-env"]
    assert cli.main(command, http_transport=api.http) == 0
    assert Home(tmp_path / "new").token().get_secret_value() == TOKEN


@pytest.mark.parametrize("problem", ["rejected token", "another account"])
def test_a_bad_new_token_never_replaces_the_old_one(
    problem: str, run: Command, api: FakeThreads, home: Home, monkeypatch: pytest.MonkeyPatch
) -> None:
    answer(monkeypatch, token="THbad" if problem == "rejected token" else TOKEN + " ")
    api.account = ACCOUNT if problem == "rejected token" else "999"
    assert run("setup", "--new-token") == 1
    assert home.token_file.read_text() == TOKEN


def test_folder_inside_a_repository_is_refused(tmp_path: Path) -> None:
    (tmp_path / ".git").mkdir()
    with pytest.raises(SetupError, match="inside a Git repository"):
        Home.find(str(tmp_path / "data"))


def test_an_installed_copy_finds_its_own_folder_before_setup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "app").mkdir()
    monkeypatch.setattr("sys.prefix", str(tmp_path / "app"))
    with pytest.raises(SetupError, match="Which private folder"):
        Home.find()
    (tmp_path / "app" / "COMMIT").touch()
    assert Home.find().root == tmp_path.resolve()


def test_token_that_others_can_read_is_refused(run: Command, home: Home, api: FakeThreads) -> None:
    home.token_file.chmod(0o644)
    assert run("record") == 1
    assert api.requests == []


@pytest.mark.parametrize(
    "line", ['daily_at = "9:00"', "post_days = 0", 'time_zone = "Mars/Base"', "colour = 1"]
)
def test_wrong_settings_are_named(line: str, home: Home) -> None:
    name = line.split(" ")[0]
    kept = [x for x in home.settings_file.read_text().splitlines() if not x.startswith(name)]
    home.settings_file.write_text("\n".join([*kept, line]))
    with pytest.raises(SetupError, match="is not valid"):
        home.settings()


def test_status(
    run: Command,
    api: FakeThreads,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(schedule, "is_on", lambda: False)
    assert run("status") == 1
    assert "none yet" in capsys.readouterr().out
    run("record")
    assert run("status") == 0
    api.now += timedelta(hours=27)
    assert run("status") == 1
    assert "OVERDUE" in capsys.readouterr().out


def test_the_job_for_macos(home: Home, tmp_path: Path) -> None:
    file = tmp_path / "job.plist"
    file.write_text(schedule.agent(home, home.settings()))
    subprocess.run(["/usr/bin/plutil", "-lint", str(file)], check=True)
    job = plistlib.loads(file.read_bytes())
    assert job["ProgramArguments"][1:] == ["record", "--if-due"]
    assert job["StartCalendarInterval"] == {"Minute": 0}
    assert job["RunAtLoad"] is True
    assert TOKEN not in file.read_text()


def test_only_the_installed_copy_can_be_scheduled(run: Command) -> None:
    assert run("schedule", "on") == 1


def test_schedule_on_and_off(home: Home, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []

    def launchctl(*arguments: str) -> subprocess.CompletedProcess[str]:
        calls.append(arguments[0])
        return subprocess.CompletedProcess(arguments, 0, "", "")

    monkeypatch.setattr(schedule, "_launchctl", launchctl)
    monkeypatch.setattr(schedule, "agent_file", lambda: tmp_path / "agents" / "job.plist")
    monkeypatch.setattr("sys.prefix", str(home.app))
    schedule.turn_on(home, home.settings())
    assert (tmp_path / "agents" / "job.plist").is_file()
    schedule.turn_off()
    assert not (tmp_path / "agents" / "job.plist").exists()
    assert calls == ["bootout", "bootstrap", "bootout"]

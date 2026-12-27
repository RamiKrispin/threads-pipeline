"""Each planned failure is caught, reported and recovered from.

The first tests simulate the failure in this program. The last one uses real containers.
"""

from __future__ import annotations

import json
from datetime import timedelta

import pytest
from conftest import Command, Dagster, Mail, saved, wait_until
from fake_threads import BOT, CHAT, HEARTBEAT_HOST, TOKEN, USERNAME, FakeThreads

from threads_pipeline import alerts, backups, jobs
from threads_pipeline.container import PASSWORD_FILE
from threads_pipeline.database import Database, migrate
from threads_pipeline.home import Home, write_safely
from threads_pipeline.runs import finished_runs, interrupted_runs

EVERYTHING = ("daily", "new_posts", "hourly_kpis", "nightly_backup")


@pytest.fixture
def working(dagster: Dagster, api: FakeThreads, mail: Mail) -> Dagster:
    """The pipeline after a good day, with alerts on."""
    run_all(dagster, api)
    assert dagster.run("health").success
    assert len(api.heartbeats) == 1
    return dagster


def run_all(dagster: Dagster, api: FakeThreads) -> None:
    for job in EVERYTHING:
        dagster.run(job)
        api.now += timedelta(minutes=1)


def open_problems(home: Home) -> set[str]:
    return {check for check, problem in alerts.load(home).items() if not problem.ended_at}


def test_no_network(working: Dagster, home: Home, api: FakeThreads, mail: Mail) -> None:
    api.fail_after, mail.down = 0, True
    api.now += timedelta(days=2)
    run_all(working, api)
    assert working.run("health").success  # the checks themselves go on
    assert "up_to_date" in open_problems(home)
    assert len(api.heartbeats) == 1  # the heartbeat stopped, so the outside service alerts
    assert mail.sent == []

    api.fail_after, mail.down = None, False
    run_all(working, api)
    working.run("health")
    assert open_problems(home) == set()
    assert len(api.heartbeats) == 2
    assert len([run for run in saved(home) if run.complete]) == 2


def test_an_expired_token(
    working: Dagster, home: Home, api: FakeThreads, mail: Mail, run: Command
) -> None:
    api.tokens = set()
    api.now += timedelta(days=1)
    run_all(working, api)
    working.run("health")
    [(subject, text)] = mail.sent
    assert "setup --new-token" in text
    assert TOKEN[:12] not in subject + text
    assert USERNAME not in subject + text
    assert len(api.heartbeats) == 2  # the pipeline runs, and the email arrived

    api.tokens = {TOKEN}  # as if a new one was made
    run_all(working, api)
    working.run("health")
    assert open_problems(home) == set()
    assert "token" in mail.sent[-1][1]
    assert mail.sent[-1][0].endswith("all is well again")


def test_a_token_for_another_account(
    working: Dagster, home: Home, api: FakeThreads, mail: Mail
) -> None:
    api.account = "999"
    api.now += timedelta(days=1)
    before = len(saved(home))
    run_all(working, api)
    working.run("health")
    assert len(saved(home)) == before  # nothing of the other account was saved
    assert "another account" in mail.sent[0][1]
    api.account = "100"
    run_all(working, api)
    working.run("health")
    assert open_problems(home) == set()


def test_a_stop_in_the_middle_of_a_reading(
    working: Dagster, home: Home, api: FakeThreads, monkeypatch: pytest.MonkeyPatch
) -> None:
    api.now += timedelta(days=1)
    with monkeypatch.context() as power, pytest.raises(KeyboardInterrupt):
        power.setattr(
            "threads_pipeline.recorder._read_account_days",
            lambda *_: (_ for _ in ()).throw(KeyboardInterrupt),
        )
        from threads_pipeline.recorder import record

        record(home, home.settings(), scheduled=True, clock=api.clock, http_transport=api.http)
    assert len(interrupted_runs(home.raw)) == 1  # what was read is kept
    run_all(working, api)
    working.run("health")
    assert open_problems(home) == set()
    assert working.number("readings.runs where source = 'recorder'") == 2


def test_an_error_in_the_checks_stops_the_heartbeat(
    working: Dagster, api: FakeThreads, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(*_: object, **__: object) -> None:
        raise RuntimeError(TOKEN)

    monkeypatch.setattr("threads_pipeline.health.examine", broken)
    assert not working.run("health").success
    assert len(api.heartbeats) == 1


def test_a_missed_backup_is_taken_later(dagster: Dagster, home: Home, api: FakeThreads) -> None:
    assert "nothing to back up" in str(dagster.check(jobs.backup_is_due))
    dagster.run("daily")
    assert not isinstance(dagster.check(jobs.backup_is_due), str)
    dagster.run("nightly_backup")
    assert "last night" in str(dagster.check(jobs.backup_is_due))
    api.now += timedelta(days=3)  # the Mac was off
    assert not isinstance(dagster.check(jobs.backup_is_due), str)


def test_failures_in_real_containers(containers: Database) -> None:
    """A power cut during a reading, an expired token and a broken network, without help."""
    home = containers.home
    home.change_settings(
        telegram_chat=CHAT,
        alert_email="me@example.com",
        heartbeat_url=f"https://{HEARTBEAT_HOST}/example",
    )
    write_safely(home.telegram_token_file, BOT)
    home.mail_password_file.touch(0o600)
    home.mail_password_file.write_text("mail-password")
    simulation, sent = home.root / "simulation", home.root / "sent"

    def run(job: str) -> None:
        containers._compose(
            *("exec", "-T", "code", "sh", "-c"),
            f"DATABASE_PASSWORD=$(cat {PASSWORD_FILE}) "
            f"dagster job execute -m threads_pipeline.definitions -j {job}",
        )

    # The daily reading starts by itself and is cut off.
    simulation.write_text("slow")
    containers.start()
    with containers.connect(write=True) as connection:
        migrate(connection)
    containers.start_dagster()
    wait_until(lambda: any(home.raw.glob("*/*/*.partial/responses.jsonl")))
    containers._compose("kill", "code", "daemon")
    assert saved(home) == []
    assert interrupted_runs(home.raw)
    simulation.write_text("")
    containers._compose("start", "code", "daemon")
    wait_until(lambda: bool(saved(home)))
    [reading] = saved(home)
    assert reading.complete
    wait_until(lambda: bool(backups.all_backups(home)))  # also by itself, and tested
    wait_until(lambda: any(finished_runs(home.new_posts, by_day=True)))

    run("hourly_kpis")
    run("health")
    assert open_problems(home) == set()
    assert sent.read_text() == "heartbeat\n"

    simulation.write_text("expired")
    run("health")
    assert open_problems(home) == {"token"}
    assert "mail: Threads pipeline: 1 problem: - Threads rejects the token" in sent.read_text()
    assert "telegram: Threads pipeline: 1 problem\n\n- Threads rejects" in sent.read_text()

    simulation.write_text("no network")
    known = sent.read_text()
    run("health")
    assert open_problems(home) == {"token"}
    assert sent.read_text() == known

    simulation.write_text("")
    run("health")
    assert open_problems(home) == set()
    assert "all is well again" in sent.read_text()
    assert TOKEN not in sent.read_text() + json.dumps(home.alerts_file.read_text())

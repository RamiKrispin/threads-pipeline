"""The hourly checks, the alerts and the heartbeat, with a real database."""

from __future__ import annotations

from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pytest
from conftest import Command, Dagster, Mail, saved
from fake_threads import BOT, CHAT, TOKEN, FakeThreads, error
from test_database import POST, change

from threads_pipeline import alerts, jobs
from threads_pipeline.alerts import Finding
from threads_pipeline.database import Database
from threads_pipeline.health import CHECKS, examine
from threads_pipeline.home import Home, SetupError, write_safely


@pytest.fixture
def failed(home: Home, database: Database, api: FakeThreads) -> Callable[[], dict[str, str]]:
    """The checks that fail now, with their text."""

    def failed() -> dict[str, str]:
        found = examine(
            home, database, clock=api.clock, http_transport=api.http, sleep=lambda _: None
        )
        return {finding.check: finding.text for finding in found if finding.passed is False}

    return failed


Failed = Callable[[], dict[str, str]]


@pytest.fixture
def healthy(dagster: Dagster, api: FakeThreads) -> Dagster:
    """Everything has run once."""
    for job in ("daily", "new_posts", "hourly_kpis", "nightly_backup"):
        assert dagster.run(job).success, job
        api.now += timedelta(minutes=1)
    return dagster


def test_a_healthy_pipeline(healthy: Dagster, failed: Failed, mail: Mail, api: FakeThreads) -> None:
    assert failed() == {}
    result = healthy.run("health")
    assert result.success
    evaluations = result.get_asset_check_evaluations()
    assert {e.check_name for e in evaluations if e.passed} == set(CHECKS)
    assert mail.sent == []
    assert api.heartbeats == [api.now]


def test_other_jobs_leave_the_checks_to_their_own_job(healthy: Dagster) -> None:
    assert healthy.run("hourly_kpis").get_asset_check_evaluations() == []


def test_the_checks_wait_after_a_start(monkeypatch: pytest.MonkeyPatch) -> None:
    assert not jobs.has_settled()
    monkeypatch.setattr(jobs, "SETTLE", timedelta())
    assert jobs.has_settled()


def test_what_is_late(healthy: Dagster, failed: Failed, api: FakeThreads) -> None:
    api.now += timedelta(hours=2, minutes=30)
    assert "2 hours" in failed()["up_to_date"]
    api.now += timedelta(hours=24)
    late = failed()
    assert set(late) == {"up_to_date", "backup", "kpis_up_to_date"}
    assert "26 hours" in late["up_to_date"]


def test_the_end_of_the_token(healthy: Dagster, failed: Failed, api: FakeThreads) -> None:
    api.token_ends = api.now + timedelta(days=15)
    assert failed() == {}
    api.token_ends = api.now + timedelta(days=13, hours=1)
    assert "ends in 13 days" in failed()["token"]


def test_a_renewal_that_failed(healthy: Dagster, failed: Failed, api: FakeThreads) -> None:
    text = healthy.pipeline.home.settings_file.read_text()
    healthy.pipeline.home.settings_file.write_text(
        text.replace("renew_token = false", "renew_token = true")
    )
    api.token_ends, api.renewed = api.now + timedelta(days=25), None
    assert "could not be renewed" in failed()["token"]


def test_bad_rows_and_readings_that_are_not_loaded(
    command: Command, api: FakeThreads, home: Home, failed: Failed
) -> None:
    command("record")
    api.now += timedelta(hours=2)
    command("load")

    def spoil(rows: dict[str, Any]) -> None:
        rows["followers"][0]["followers"] = -1

    command("record")
    change(saved(home)[-1], spoil)
    command("load")
    assert "1 rows were set aside" in failed()["valid_values"]
    command("record")
    assert "everything_loaded" not in failed()  # it gets an hour
    api.now += timedelta(minutes=61)
    assert "1 saved readings" in failed()["everything_loaded"]


def test_a_change_in_the_answers_of_threads(
    command: Command, api: FakeThreads, failed: Failed
) -> None:
    command("record")
    command("load")
    assert "valid_values" not in failed()
    api.now += timedelta(days=1, hours=1)
    api.followers = None
    api.stats[POST] = {"views": -5}
    command("record")
    command("load")
    text = failed()["valid_values"]
    assert "no longer sends: followers.followers" in text
    assert "can't be right: post_readings.views" in text


def test_totals_that_fall_are_kept_and_flagged(
    command: Command, api: FakeThreads, database: Database, failed: Failed
) -> None:
    for views in (900, 400, 500):
        api.stats[POST] = {"views": views}
        command("record")
        api.now += timedelta(hours=1)
    command("load")
    assert "1 values" in failed()["totals_do_not_fall"]
    with database.connect() as connection:
        [flag] = connection.execute("select * from readings.flags").fetchall()
    assert (flag["post_id"], flag["metric"], flag["expected"], flag["value"]) == (
        POST,
        "views",
        900,
        400,
    )


def test_unusual_days_and_followers(
    command: Command, api: FakeThreads, home: Home, database: Database, failed: Failed
) -> None:
    home.settings_file.write_text(
        home.settings_file.read_text().replace("account_days = 7", "account_days = 20")
    )
    command("record")

    def viral(rows: dict[str, Any]) -> None:
        for row in rows["account_days"]:
            row["views"] = 5000 if row["pacific_date"] == "2026-02-28" else 100

    change(saved(home)[0], viral)
    api.now += timedelta(hours=1)
    api.followers = 800
    command("record")

    def followers_only(rows: dict[str, Any]) -> None:
        rows["account_days"] = []

    change(saved(home)[1], followers_only)
    command("load")
    assert "2 values" in failed()["no_unusual_jumps"]
    with database.connect() as connection:
        flags = {
            row["flag"]: row["value"]
            for row in connection.execute("select flag, value from readings.flags")
        }
    assert flags == {"unusual day": 5000, "unusual change": 800}


def test_flags_are_not_sent(healthy: Dagster, mail: Mail, api: FakeThreads) -> None:
    api.stats[POST] = {"views": 0}
    api.now += timedelta(hours=1)
    healthy.run("new_posts")
    result = healthy.run("health")
    flagged = [e for e in result.get_asset_check_evaluations() if not e.passed]
    assert [(e.check_name, e.severity.value) for e in flagged] == [("totals_do_not_fall", "WARN")]
    assert mail.sent == []


def test_posts_that_could_not_be_read(healthy: Dagster, failed: Failed, api: FakeThreads) -> None:
    api.failures[f"{POST}/insights"] = error(400, 100)
    for _ in range(3):
        assert "all_posts_read" not in failed()
        api.now += timedelta(minutes=15)
        healthy.run("new_posts")
        healthy.run("hourly_kpis")
    assert "1 posts could not be read" in failed()["all_posts_read"]
    api.failures = {}
    api.now += timedelta(hours=2)
    healthy.run("new_posts")
    assert "all_posts_read" not in failed()


def test_an_incomplete_day(command: Command, api: FakeThreads, failed: Failed) -> None:
    api.failures["/me/threads"] = error(500, 2)
    for _ in range(3):
        command("record")
        api.now += timedelta(seconds=5)
    command("load")
    assert "incomplete after 3 tries" in failed()["all_posts_read"]


def test_a_database_that_can_not_be_read(home: Home, api: FakeThreads) -> None:
    found = examine(
        home, Database(home, 1), clock=api.clock, http_transport=api.http, sleep=lambda _: None
    )
    results = {finding.check: finding.passed for finding in found}
    assert results["everything_loaded"] is False
    assert results["valid_values"] is None


# Alerts


def test_a_problem_is_sent_once_then_daily_and_when_it_is_over(
    home: Home, mail: Mail, api: FakeThreads
) -> None:
    def report(passed: bool | None) -> bool:
        return alerts.report(
            home, home.settings(), [Finding("backup", passed, "No backup.")], api.now
        )

    for hours, passed, expected in (
        (0, False, 1),
        (1, False, 1),
        (1, None, 1),  # it could not be checked, so nothing changes
        (22, False, 2),
        (1, True, 3),
        (1, True, 3),
    ):
        api.now += timedelta(hours=hours)
        assert report(passed)
        assert len(mail.sent) == expected, (hours, passed)
    assert mail.sent[0][0] == "Threads pipeline: 1 problem"
    assert "No backup. (since March 01, 09:30)" in mail.sent[0][1]
    assert mail.sent[2][0] == "Threads pipeline: all is well again"
    log = (home.logs / "alerts.log").read_text().splitlines()
    assert [line.split()[1] for line in log] == ["PROBLEM", "OVER"]


def test_mail_that_can_not_be_sent_is_sent_later(home: Home, mail: Mail, api: FakeThreads) -> None:
    problem = [Finding("backup", False, "No backup.")]
    mail.down = True
    assert not alerts.report(home, home.settings(), problem, api.now)
    mail.down = False
    assert alerts.report(home, home.settings(), problem, api.now)
    mail.down = True
    alerts.report(home, home.settings(), [Finding("backup", True)], api.now)
    mail.down = False
    alerts.report(home, home.settings(), [], api.now)
    assert [subject.split(": ")[1] for subject, _ in mail.sent] == [
        "1 problem",
        "all is well again",
    ]


def test_without_email_the_heartbeat_stops_instead(
    healthy: Dagster, home: Home, mail: Mail, api: FakeThreads
) -> None:
    home.change_settings(alert_email="")
    api.now += timedelta(hours=3)
    assert healthy.run("health").success
    assert api.heartbeats == []
    healthy.run("new_posts")
    healthy.run("hourly_kpis")
    healthy.run("health")
    assert len(api.heartbeats) == 1
    assert mail.sent == []


Answers = Callable[..., None]


@pytest.fixture
def answers(monkeypatch: pytest.MonkeyPatch) -> Answers:
    """What is typed, first at the questions and then at the hidden ones."""

    def answers(shown: list[str], hidden: list[str]) -> None:
        typed, secret = iter(shown), iter(hidden)
        monkeypatch.setattr("builtins.input", lambda _: next(typed))
        monkeypatch.setattr("threads_pipeline.cli.getpass", lambda _: next(secret))

    return answers


def test_choosing_email_and_a_heartbeat(
    run: Command, home: Home, api: FakeThreads, mail: Mail, answers: Answers
) -> None:
    text = home.settings_file.read_text()
    old = text[: text.index("# `threads-pipeline alerts")]  # a file from before step 4
    home.settings_file.write_text(old)
    assert run("alerts", "test") == 1
    answers(["me@example.com", "", "https://heartbeat.example/example"], ["", "mail-password"])
    assert run("alerts", "setup") == 0
    assert home.settings_file.read_text().startswith(old.rstrip())
    assert home.mail_password_file.stat().st_mode & 0o777 == 0o600
    assert run("alerts", "test") == 0
    assert len(mail.sent) == len(api.heartbeats) == 1
    assert api.telegrams == []
    mail.down = True
    assert run("alerts", "test") == 1


def test_choosing_telegram(
    run: Command,
    home: Home,
    api: FakeThreads,
    answers: Answers,
    capfd: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level("DEBUG")
    api.empty_answers = 3  # the message comes while the setup waits
    answers(["y", "", ""], [BOT])
    assert run("alerts", "setup") == 0
    assert "https://t.me/example_bot" in capfd.readouterr().out
    assert home.settings().telegram_chat == CHAT
    assert home.telegram_token_file.stat().st_mode & 0o777 == 0o600
    assert run("alerts", "test") == 0
    assert api.telegrams == ["Threads pipeline: test\n\nAlerts arrive here.\n"]
    api.telegram_down = True
    assert run("alerts", "test") == 1
    shown = "".join(capfd.readouterr()) + caplog.text + home.settings_file.read_text()
    assert "api.telegram.org" in shown  # httpx logged the address, but without the token
    assert BOT not in shown
    assert BOT.split(":")[1] not in shown
    answers(["", ""], ["-"])
    assert run("alerts", "setup") == 0
    assert home.settings().telegram_chat == ""
    assert not home.telegram_token_file.exists()


@pytest.mark.parametrize("problem", ["wrong token", "no token", "no message", "not me", "offline"])
def test_a_telegram_setup_that_fails_changes_nothing(
    problem: str, run: Command, home: Home, api: FakeThreads, answers: Answers
) -> None:
    before = home.settings_file.read_text()
    bot = {"wrong token": "1:wrong", "no token": "hello/there"}.get(problem, BOT)
    api.empty_answers = 1000 if problem == "no message" else 0
    api.telegram_down = problem == "offline"
    answers(["n"], [bot])
    assert run("alerts", "setup") == 1
    assert home.settings_file.read_text() == before
    assert not home.telegram_token_file.exists()


def test_a_problem_is_sent_by_telegram(healthy: Dagster, home: Home, api: FakeThreads) -> None:
    home.change_settings(telegram_chat=CHAT)
    write_safely(home.telegram_token_file, BOT)
    api.tokens, api.telegram_down = set(), True
    healthy.run("health")
    assert api.telegrams == []
    log = (home.logs / "alerts.log").read_text()
    assert "Not sent by Telegram: ConnectError" in log
    api.telegram_down = False
    healthy.run("health")  # it is tried again
    healthy.run("health")  # but not repeated
    [text] = api.telegrams
    assert text.startswith("Threads pipeline: 1 problem\n\n- Threads rejects the token")
    assert TOKEN[:12] not in text
    api.tokens = {TOKEN}
    healthy.run("health")
    assert "all is well again" in api.telegrams[-1]


def test_one_of_two_destinations_is_enough(home: Home, mail: Mail, api: FakeThreads) -> None:
    home.change_settings(telegram_chat=CHAT)
    write_safely(home.telegram_token_file, BOT)
    mail.down = True
    problem = [Finding("backup", False, "No backup.")]
    assert alerts.report(home, home.settings(), problem, api.now, api.http)
    assert len(api.telegrams) == 1
    assert mail.sent == []


@pytest.mark.parametrize(
    "values", [{"alert_email": "a@b, c@d"}, {"heartbeat_url": "http://example.com/x"}]
)
def test_a_wrong_destination_changes_nothing(values: dict[str, str], home: Home) -> None:
    before = home.settings_file.read_text()
    with pytest.raises(SetupError, match="Nothing was changed"):
        home.change_settings(**values)
    assert home.settings_file.read_text() == before


def test_status_shows_open_problems(
    healthy: Dagster,
    command: Command,
    api: FakeThreads,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr("threads_pipeline.schedule.is_on", lambda: False)
    api.tokens = set()
    healthy.run("health")
    assert command("status") == 1
    shown = capsys.readouterr().out
    assert "PROBLEM since 2026-03-01 09:34 CST: Threads rejects the token" in shown
    assert "Last backup:      2026-03-01" in shown
    assert TOKEN[:12] not in shown

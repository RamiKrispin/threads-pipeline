"""The jobs of Dagster, with the simulated account and a real database."""

from __future__ import annotations

import logging
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import dagster as dg
import pytest
from conftest import readings, saved
from fake_threads import TOKEN, USERNAME, FakeThreads, error

from threads_pipeline import jobs
from threads_pipeline.container import close_stopped_runs
from threads_pipeline.database import Database
from threads_pipeline.home import Home
from threads_pipeline.jobs import Pipeline
from threads_pipeline.recorder import only_one, record
from threads_pipeline.runs import finished_runs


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


def test_everything_starts_by_itself(dagster: Dagster) -> None:
    dg.Definitions.validate_loadable(dagster.defs)
    repository = dagster.defs.get_repository_def()
    assert {s.name for s in repository.sensor_defs} == {"daily_is_due", "new_posts_are_due"}
    assert all(s.default_status.value == "RUNNING" for s in repository.sensor_defs)
    assert {s.job_name for s in repository.schedule_defs} == {"hourly_kpis", "old_runs"}
    assert all(s.default_status.value == "RUNNING" for s in repository.schedule_defs)


def test_the_daily_job_records_loads_and_calculates(dagster: Dagster, home: Home) -> None:
    assert isinstance(dagster.check(jobs.daily_is_due), dg.RunRequest)
    assert dagster.run("daily").success
    [run] = saved(home)
    assert run.complete
    assert run.info["planned_for"] == "2026-03-01T15:00:00+00:00"
    assert dagster.number("readings.post_readings") == run.info["counts"]["post_readings"]
    assert dagster.number("kpis.posts") > 0
    assert "is there" in str(dagster.check(jobs.daily_is_due))


def test_a_second_daily_run_changes_nothing(dagster: Dagster, home: Home, api: FakeThreads) -> None:
    dagster.run("daily")
    sent = len(api.requests)
    assert dagster.run("daily").success
    assert len(saved(home)) == 1
    assert len(api.requests) == sent


def test_new_posts_are_loaded_with_their_plan(dagster: Dagster, home: Home) -> None:
    assert isinstance(dagster.check(jobs.new_posts_are_due), dg.RunRequest)
    assert dagster.run("new_posts").success
    [run] = finished_runs(home.new_posts, by_day=True)
    expected = readings(run)["post_readings"]
    with dagster.pipeline.database.connect() as connection:
        rows = connection.execute(
            "select r.planned_for, source from readings.post_readings as r join "
            "readings.runs using (run_id)"
        ).fetchall()
    assert len(rows) == len(expected) > 0
    assert {row["source"] for row in rows} == {"new_posts"}
    assert {row["planned_for"].isoformat() for row in rows} == {r["planned_for"] for r in expected}
    assert dagster.run("hourly_kpis").success
    assert dagster.number("kpis.posts") == len(rows)
    assert dagster.check(jobs.new_posts_are_due) == "No post is due."


def test_a_failed_reading_waits_and_is_then_taken(
    dagster: Dagster, home: Home, api: FakeThreads, monkeypatch: pytest.MonkeyPatch
) -> None:
    api.fail_after = 0
    assert not dagster.run("daily").success
    assert "Next try after" in str(dagster.check(jobs.daily_is_due))
    api.fail_after = None
    monkeypatch.setitem(jobs.AFTER_FAILURE, "daily", timedelta())
    assert isinstance(dagster.check(jobs.daily_is_due), dg.RunRequest)
    assert dagster.run("daily").success
    assert len(saved(home)) == 1


def test_an_incomplete_reading_fails_but_is_loaded_later(
    dagster: Dagster, api: FakeThreads
) -> None:
    api.failures["/me/threads"] = error(500, 2)
    assert not dagster.run("daily").success
    api.failures = {}
    assert dagster.run("new_posts").success
    assert dagster.number("readings.runs") == 2


def test_31_days_with_downtime(
    dagster: Dagster, home: Home, api: FakeThreads, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Dagster asks every hour here. The Mac is off for two days."""
    ran = []
    start = api.now
    for hour in range(31 * 24):
        api.now = start + timedelta(hours=hour)
        if not 100 <= hour < 148 and isinstance(dagster.check(jobs.daily_is_due), dg.RunRequest):
            ran.append(hour)
            with only_one(home):  # the reading itself is tested elsewhere
                record(
                    home,
                    home.settings(),
                    scheduled=True,
                    clock=api.clock,
                    http_transport=api.http,
                    sleep=lambda _: None,
                )
    assert ran[:7] == [0, 24, 48, 72, 96, 148, 167]  # the clock changed on March 8
    assert len(ran) == 31  # 32 due times, of which 1 was missed


def test_a_run_under_way_is_not_started_twice(
    dagster: Dagster, instance: dg.DagsterInstance
) -> None:
    job = dagster.defs.resolve_job_def("daily")
    instance.create_run_for_job(job, status=dg.DagsterRunStatus.STARTED)
    assert dagster.check(jobs.daily_is_due) == "A run is under way."


def test_a_run_cut_off_by_a_restart_is_closed(
    dagster: Dagster, instance: dg.DagsterInstance, monkeypatch: pytest.MonkeyPatch
) -> None:
    job = dagster.defs.resolve_job_def("daily")
    run = instance.create_run_for_job(job, status=dg.DagsterRunStatus.STARTED)
    monkeypatch.setattr(dg.DagsterInstance, "get", lambda: instance)
    assert close_stopped_runs() == 1
    closed = instance.get_run_by_id(run.run_id)
    assert closed and closed.status == dg.DagsterRunStatus.FAILURE


def test_old_runs_are_removed(
    dagster: Dagster, instance: dg.DagsterInstance, monkeypatch: pytest.MonkeyPatch
) -> None:
    dagster.run("hourly_kpis")
    assert dagster.run("old_runs").success
    assert len(instance.get_runs()) == 2
    monkeypatch.setattr(jobs, "KEEP_RUNS", timedelta(seconds=-60))
    assert dagster.run("old_runs").success
    assert len(instance.get_runs()) == 1  # the one that removed the others


def test_nothing_private_reaches_dagster(
    dagster: Dagster,
    api: FakeThreads,
    instance: dg.DagsterInstance,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    capfd: pytest.CaptureFixture[str],
) -> None:
    caplog.set_level(logging.DEBUG)

    def broken(*_: Any) -> None:
        raise RuntimeError(f"{USERNAME} {TOKEN}")

    api.failures["/me"] = error(400, 100, f"{USERNAME} used access_token={TOKEN}")
    assert not dagster.run("daily").success
    assert not dagster.run("new_posts").success
    api.failures = {}
    monkeypatch.setattr("threads_pipeline.recorder._read_posts", broken)
    assert not dagster.run("daily").success
    events = "".join(
        str(record.event_log_entry)
        for run in instance.get_runs()
        for record in instance.get_records_for_run(run.run_id).records
    )
    shown = events + caplog.text + "".join(capfd.readouterr())
    assert "RuntimeError at" in shown
    assert TOKEN[:12] not in shown
    assert USERNAME not in shown


def test_the_clock_of_the_jobs_is_in_utc() -> None:
    assert abs(jobs._utc_now() - datetime.now(UTC)) < timedelta(seconds=5)

"""What Dagster runs. Every step is a function of the other modules, which work without Dagster.

| Job | When |
|---|---|
| `daily` | When the reading of the day is missing, checked every minute |
| `new_posts` | When a new post is due, or every 15 minutes to look for new ones |
| `hourly_kpis` | Every hour. Also loads what an incomplete reading left |
| `nightly_backup` | When there is no backup since 03:15 |
| `health` | Every hour. Runs the checks, renews the token and sends the alerts |
| `old_runs` | Every night. Removes Dagster's own logs after 30 days, never a reading |

A run that is started twice does no harm: each step checks again whether there is work.
"""

# No `from __future__ import annotations` here: Dagster reads the types when it loads the steps.
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import dagster as dg
import httpx
from dagster._core.definitions.unresolved_asset_job_definition import (
    UnresolvedAssetJobDefinition,
)

from . import alerts, backups, loader
from . import health as checks
from . import kpis as kpi_tables
from .database import Database, has_tables, migrate
from .home import Home
from .new_posts import State, record_new_posts
from .recorder import Result, describe, only_one, record
from .runs import is_due

EVERY = 60
"""Seconds between two checks for work."""
AFTER_FAILURE = {
    "daily": timedelta(hours=1),
    "new_posts": timedelta(minutes=14),
    "nightly_backup": timedelta(hours=1),
}
"""How long to wait before trying again. An incomplete daily reading is repeated twice a day."""
_STARTED = datetime.now(UTC)
"""Failures before the container started don't count: something was probably corrected."""
STUCK_AFTER = timedelta(hours=1)
KEEP_RUNS = timedelta(days=30)
REMOVE_AT_ONCE = 500
SETTLE = timedelta(minutes=15)
"""After a start, the jobs first catch up. Checking earlier would report what is being solved."""
_FINISHED = [
    dg.DagsterRunStatus.SUCCESS,
    dg.DagsterRunStatus.FAILURE,
    dg.DagsterRunStatus.CANCELED,
]


def _utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class Pipeline:
    """What the steps work with. The tests replace the clock and the connection to Threads."""

    home: Home
    database: Database
    clock: Callable[[], datetime] = _utc_now
    http_transport: httpx.BaseTransport | None = None
    sleep: Callable[[float], None] = time.sleep

    @classmethod
    def in_container(cls) -> "Pipeline":
        home = Home.find()
        return cls(home, Database(home, port=5432, host="postgres"))

    def has_readings(self) -> bool:
        with self.database.connect() as connection:
            return has_tables(connection)


@contextmanager
def _private_errors(*, retry: bool) -> Iterator[None]:
    """Dagster saves and shows errors, so only what may be logged reaches it."""
    try:
        yield
    except dg.Failure:
        raise
    except Exception as err:
        raise dg.Failure(describe(err), allow_retries=retry) from None


def _summary(result: Result) -> dict[str, int | str]:
    info = result.info
    return {
        "run_id": info["run_id"],
        "requests": info["requests_sent"],
        "failures": len(info["failures"]),
        "unusual_values": len(info["warnings"]),
        **{name: count for name, count in info["counts"].items() if count},
    }


@dg.asset(group_name="readings", description="The reading of the day, saved in raw/.")
def daily_reading(
    context: dg.AssetExecutionContext, pipeline: dg.ResourceParam[Pipeline]
) -> dg.MaterializeResult[None]:
    # Trying again is up to the sensor, because the attempts of a day are limited.
    with _private_errors(retry=False):
        home, settings = pipeline.home, pipeline.home.settings()
        home.create()
        with only_one(home, wait=600, sleep=pipeline.sleep):
            if not is_due(home.raw, pipeline.clock(), settings):
                context.log.info("The reading of the day is there already.")
                return dg.MaterializeResult(metadata={"new": False})
            result = record(
                home,
                settings,
                scheduled=True,
                clock=pipeline.clock,
                http_transport=pipeline.http_transport,
                sleep=pipeline.sleep,
            )
        summary = _summary(result)
        if not result.complete:
            raise dg.Failure(
                "The reading is incomplete. What was read is saved.",
                metadata=summary,
                allow_retries=False,
            )
        return dg.MaterializeResult(metadata={"new": True, **summary})


@dg.asset(group_name="readings", description="Stats of posts up to 7 days old, in new_posts/.")
def new_post_readings(
    context: dg.AssetExecutionContext, pipeline: dg.ResourceParam[Pipeline]
) -> dg.MaterializeResult[None]:
    with _private_errors(retry=False):
        home, settings = pipeline.home, pipeline.home.settings()
        home.create()
        with only_one(home, wait=600, sleep=pipeline.sleep):
            result = record_new_posts(
                home,
                settings,
                clock=pipeline.clock,
                http_transport=pipeline.http_transport,
                sleep=pipeline.sleep,
            )
        if result is None:
            context.log.info("No post was due.")
            return dg.MaterializeResult(metadata={"new": False})
        summary = _summary(result)
        if not result.info["counts"]["post_readings"]:
            raise dg.Failure("No post could be read.", metadata=summary, allow_retries=False)
        if not result.complete:
            context.log.warning("Some posts could not be read. They are tried again.")
        return dg.MaterializeResult(metadata={"new": True, **summary})


_try_again = dg.RetryPolicy(max_retries=5, delay=20)
"""Mostly for when another command is writing to the database."""


@dg.asset(
    group_name="database",
    deps=[daily_reading, new_post_readings],
    retry_policy=_try_again,
    description="Every saved reading, as rows in the tables of the schema readings.",
)
def loaded_readings(
    context: dg.AssetExecutionContext, pipeline: dg.ResourceParam[Pipeline]
) -> dg.MaterializeResult[None]:
    with _private_errors(retry=True):
        account_id = pipeline.home.settings().account_id
        with pipeline.database.connect(write=True) as connection:
            report = loader.load_new(
                connection, pipeline.home, account_id, pipeline.clock(), only_new=True
            )
        for problem in report.problems:
            context.log.error(f"NOT LOADED {problem}")
        if report.set_aside:
            context.log.error("Rows were set aside. See readings.rows_set_aside for the reasons.")
        return dg.MaterializeResult(
            metadata={
                "readings": report.runs,
                "rows": report.saved,
                "rows_set_aside": report.set_aside,
                "not_loaded": len(report.problems),
            }
        )


@dg.asset(
    group_name="database",
    deps=[loaded_readings],
    retry_policy=_try_again,
    description="The tables of the schema kpis, calculated by the SDK.",
)
def kpis(pipeline: dg.ResourceParam[Pipeline]) -> dg.MaterializeResult[None]:
    with (
        _private_errors(retry=True),
        pipeline.database.connect(write=True) as connection,
        connection.transaction(),
    ):
        migrate(connection)
        kpi_tables.refresh(connection, pipeline.clock())
    return dg.MaterializeResult()


@dg.asset(
    group_name="database",
    deps=[loaded_readings],
    retry_policy=_try_again,
    description="A copy of the database in backups/, restored once to prove that it works.",
)
def backup(pipeline: dg.ResourceParam[Pipeline]) -> dg.MaterializeResult[None]:
    with _private_errors(retry=True):
        file = backups.take(pipeline.home, pipeline.database, pipeline.clock())
        kept = len(backups.all_backups(pipeline.home))
    return dg.MaterializeResult(
        metadata={"file": file.name, "bytes": file.stat().st_size, "backups": kept}
    )


@dg.multi_asset_check(
    specs=[
        dg.AssetCheckSpec(name, asset=check.asset, description=check.description)
        for name, check in checks.CHECKS.items()
    ]
)
def health_checks(
    context: dg.AssetCheckExecutionContext, pipeline: dg.ResourceParam[Pipeline]
) -> Iterator[dg.AssetCheckResult]:
    """The alerts are sent here, so that a failure of a later step can't stop them."""
    with _private_errors(retry=False):
        home, settings = pipeline.home, pipeline.home.settings()
        home.create()
        found = checks.examine(
            home,
            pipeline.database,
            clock=pipeline.clock,
            http_transport=pipeline.http_transport,
            sleep=pipeline.sleep,
        )
        important = [finding for finding in found if checks.CHECKS[finding.check].alert]
        if not alerts.report(home, settings, important, pipeline.clock(), pipeline.http_transport):
            context.log.warning("There are problems that were not sent.")
        elif settings.heartbeat_url and not alerts.send_heartbeat(
            settings, pipeline.http_transport
        ):
            context.log.warning("The heartbeat service did not answer.")
    for finding in found:
        certain = finding.passed is False and checks.CHECKS[finding.check].alert
        yield dg.AssetCheckResult(
            check_name=finding.check,
            asset_key=checks.CHECKS[finding.check].asset,
            passed=finding.passed is True,
            severity=dg.AssetCheckSeverity.ERROR if certain else dg.AssetCheckSeverity.WARN,
            description=finding.text or ("Not checked." if finding.passed is None else None),
            metadata=finding.details,
        )


@dg.op
def remove_old_runs(context: dg.OpExecutionContext) -> None:
    old = dg.RunsFilter(statuses=_FINISHED, created_before=datetime.now(UTC) - KEEP_RUNS)
    removed = 0
    while found := context.instance.get_run_records(old, limit=REMOVE_AT_ONCE):
        for old_run in found:
            context.instance.delete_run(old_run.dagster_run.run_id)
        removed += len(found)
    context.log.info(f"{removed} runs removed.")


@dg.job(description="Removes Dagster's own logs after 30 days. Readings are kept.")
def old_runs() -> None:
    remove_old_runs()


_limit = {"dagster/max_runtime": "1800"}


def _job(name: str, *assets: dg.AssetsDefinition) -> UnresolvedAssetJobDefinition:
    """Without the checks, which run together in the job `health`."""
    chosen = dg.AssetSelection.assets(*assets).without_checks()
    return dg.define_asset_job(name, chosen, tags=_limit)


daily = _job("daily", daily_reading, loaded_readings, kpis)
new_posts = _job("new_posts", new_post_readings, loaded_readings)
# Loads as well, because a job stops before loading when its reading is incomplete.
hourly_kpis = _job("hourly_kpis", loaded_readings, kpis)
nightly_backup = _job("nightly_backup", backup)
health = dg.define_asset_job("health", dg.AssetSelection.checks(health_checks), tags=_limit)


def _should_wait(context: dg.SensorEvaluationContext, job: str) -> str | None:
    """Because a run is under way, or because the last one failed a short time ago."""
    records = context.instance.get_run_records(dg.RunsFilter(job_name=job), limit=1)
    if not records:
        return None
    last, now = records[0], datetime.now(UTC)
    if not last.dagster_run.is_finished:
        return "A run is under way." if now - last.create_timestamp < STUCK_AFTER else None
    if last.dagster_run.status == dg.DagsterRunStatus.FAILURE and last.create_timestamp > _STARTED:
        again = last.create_timestamp + AFTER_FAILURE[job]
        if now < again:
            return f"The last run failed. Next try after {again:%H:%M} UTC."
    return None


@dg.sensor(job=daily, minimum_interval_seconds=EVERY, default_status=dg.DefaultSensorStatus.RUNNING)
def daily_is_due(
    context: dg.SensorEvaluationContext, pipeline: dg.ResourceParam[Pipeline]
) -> dg.RunRequest | dg.SkipReason:
    """Also catches up: after the Mac was off, the reading is due until it is taken."""
    if not is_due(pipeline.home.raw, pipeline.clock(), pipeline.home.settings()):
        return dg.SkipReason("The reading of the day is there, or was tried three times.")
    if wait := _should_wait(context, "daily"):
        return dg.SkipReason(wait)
    return dg.RunRequest()


@dg.sensor(
    job=new_posts, minimum_interval_seconds=EVERY, default_status=dg.DefaultSensorStatus.RUNNING
)
def new_posts_are_due(
    context: dg.SensorEvaluationContext, pipeline: dg.ResourceParam[Pipeline]
) -> dg.RunRequest | dg.SkipReason:
    if State.load(pipeline.home).reason(pipeline.clock()) is None:
        return dg.SkipReason("No post is due.")
    if wait := _should_wait(context, "new_posts"):
        return dg.SkipReason(wait)
    return dg.RunRequest()


@dg.sensor(
    job=nightly_backup,
    minimum_interval_seconds=EVERY,
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def backup_is_due(
    context: dg.SensorEvaluationContext, pipeline: dg.ResourceParam[Pipeline]
) -> dg.RunRequest | dg.SkipReason:
    if not backups.is_due(pipeline.home, pipeline.clock(), pipeline.home.settings()):
        return dg.SkipReason("There is a backup of last night.")
    if not pipeline.has_readings():
        return dg.SkipReason("There is nothing to back up yet.")
    if wait := _should_wait(context, "nightly_backup"):
        return dg.SkipReason(wait)
    return dg.RunRequest()


def has_settled() -> bool:
    return datetime.now(UTC) - _STARTED >= SETTLE


def definitions(pipeline: Pipeline) -> dg.Definitions:
    running = dg.DefaultScheduleStatus.RUNNING
    return dg.Definitions(
        assets=[daily_reading, new_post_readings, loaded_readings, kpis, backup],
        asset_checks=[health_checks],
        jobs=[daily, new_posts, hourly_kpis, nightly_backup, health, old_runs],
        sensors=[daily_is_due, new_posts_are_due, backup_is_due],
        schedules=[
            dg.ScheduleDefinition(
                job=hourly_kpis, cron_schedule="7 * * * *", default_status=running
            ),
            dg.ScheduleDefinition(
                job=health,
                cron_schedule="22 * * * *",
                default_status=running,
                should_execute=lambda _: has_settled(),
            ),
            dg.ScheduleDefinition(job=old_runs, cron_schedule="37 3 * * *", default_status=running),
        ],
        resources={"pipeline": pipeline},
        executor=dg.in_process_executor,  # the steps are small and wait for each other
    )

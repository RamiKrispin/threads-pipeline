"""Takes one reading: followers, posts of the last days with their stats, and account stats."""

from __future__ import annotations

import fcntl
import os
import time
import traceback
import warnings
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from datetime import time as clock_time
from pathlib import Path
from typing import Any

import httpx
from pydantic import SecretStr
from threads_analytics import (
    AuthenticationError,
    FollowerCount,
    NetworkError,
    Post,
    RateLimitError,
    RequestBudgetError,
    ThreadsClient,
    ThreadsError,
    TokenError,
    UnreliableMetricWarning,
)

from .capture import CapturingTransport
from .home import Home, Settings, SetupError
from .rows import PACIFIC
from .runs import RunWriter, last_slot, versions

FORMAT = 1
"""Version of the saved files. Raise it when their content changes."""
MAX_REQUESTS = 5_000
"""Per reading. Meta allows at least 48,000 in 24 hours."""
FOLLOWERS_FOR_DEMOGRAPHICS = 100
BREAKDOWNS = ("country", "city", "age", "gender")

TABLES = (
    "followers",
    "posts",
    "post_readings",
    "account_days",
    "account_views_by_day",
    "link_clicks",
    "demographic_breakdowns",
    "demographics",
)
"""Every reading has all of them. Those that were not read are empty."""

_STOPS_EVERYTHING = (AuthenticationError, TokenError, RateLimitError, RequestBudgetError)
TEMPORARY = {kind.__name__ for kind in (*_STOPS_EVERYTHING, NetworkError)} | {"NotRead"}
"""Failures that say nothing about the post itself."""


class WrongAccountError(SetupError):
    """The token belongs to another account."""


class AlreadyRunningError(Exception):
    """Another reading is under way."""


@dataclass
class Reading:
    """What has been read so far, and what could not be read."""

    rows: dict[str, list[dict[str, Any]]] = field(
        default_factory=lambda: {name: [] for name in TABLES}
    )
    failures: list[dict[str, Any]] = field(default_factory=list)
    """Requests that failed. The reading is then incomplete."""
    warnings: list[str] = field(default_factory=list)
    """Unusual values that were saved as they are."""
    stopped: bool = False

    def failed(self, what: str, error: str, message: str, **more: Any) -> None:
        self.failures.append({"what": what, "error": error, "message": message, **more})

    @contextmanager
    def part(self, what: str) -> Iterator[None]:
        """One part of the reading. If it fails, the others still go on when they can work."""
        try:
            yield
        except ThreadsError as err:
            self.failed(what, type(err).__name__, str(err))
            self.stopped |= isinstance(err, _STOPS_EVERYTHING)


@dataclass(frozen=True)
class Result:
    folder: Path
    complete: bool
    info: dict[str, Any]


@contextmanager
def only_one(
    home: Home, *, wait: int = 0, sleep: Callable[[float], None] = time.sleep
) -> Iterator[None]:
    """Hold the lock during a reading. The system releases it if the program stops for any reason.

    `wait` is how many seconds to wait for a reading that is under way.
    """
    handle = os.open(home.lock_file, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        while True:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if wait <= 0:
                    raise AlreadyRunningError(
                        "Another reading is under way. Nothing was done."
                    ) from None
            sleep(5)
            wait -= 5
        yield
    finally:
        os.close(handle)


def describe(err: Exception) -> str:
    """What may be logged. Other messages could name the account or hold private values."""
    if isinstance(err, SetupError | AlreadyRunningError):
        return f"{type(err).__name__}, {err}"
    if isinstance(err, ThreadsError):
        return f"{type(err).__name__}, nothing was saved"
    place = traceback.extract_tb(err.__traceback__)[-1]
    return f"{type(err).__name__} at {Path(place.filename).name}:{place.lineno}"


@contextmanager
def open_account(
    home: Home,
    settings: Settings,
    clock: Callable[[], datetime],
    http_transport: httpx.BaseTransport | None,
    sleep: Callable[[float], None],
    token: SecretStr | None = None,
) -> Iterator[tuple[ThreadsClient, CapturingTransport]]:
    """A connection to Threads, once the token is proven to belong to the confirmed account."""
    if not settings.account_id:
        raise SetupError("No account is confirmed yet. Run: threads-pipeline setup")
    token = token or home.token()
    capture = CapturingTransport(token, clock, http_transport)
    client = ThreadsClient(
        token,
        http_transport=capture,
        clock=clock,
        sleep=sleep,
        max_requests=MAX_REQUESTS,
    )
    try:
        with client, warnings.catch_warnings():
            warnings.simplefilter("ignore", UnreliableMetricWarning)  # saved as likes_reliable
            if client.me().id != settings.account_id:
                raise WrongAccountError(
                    "The token belongs to another account than the one in settings.toml. "
                    "Nothing was saved."
                )
            yield client, capture
    finally:
        capture.close()


def record(
    home: Home,
    settings: Settings,
    *,
    scheduled: bool,
    clock: Callable[[], datetime],
    http_transport: httpx.BaseTransport | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> Result:
    """Take one reading and save it. The caller holds the lock."""
    started_at = clock()
    with open_account(home, settings, clock, http_transport, sleep) as (client, capture):
        writer = RunWriter(home.raw, started_at)
        try:
            capture.save = writer.add_response
            reading = Reading()
            # What Threads can't give again later comes first.
            _read_followers(client, reading)
            _read_posts(client, reading, started_at, settings)
            _read_account_days(client, reading, started_at, settings)
            token_expires_at = _token_end(client)
            info = {
                "format": FORMAT,
                "run_id": writer.run_id,
                "account_id": settings.account_id,
                "started_at": started_at,
                "finished_at": clock(),
                "planned_for": last_slot(started_at, settings) if scheduled else None,
                "complete": not reading.failures,
                "counts": {name: len(rows) for name, rows in reading.rows.items()},
                "failures": reading.failures,
                "warnings": reading.warnings,
                "requests_sent": client.requests_sent,
                "token_expires_at": token_expires_at,
                "versions": versions(),
            }
            header = {key: info[key] for key in ("format", "run_id", "account_id")}
            folder = writer.finish({**header, **reading.rows}, info)
            return Result(folder, not reading.failures, info)
        finally:
            writer.close()


def _read_followers(client: ThreadsClient, reading: Reading) -> None:
    followers: FollowerCount | None = None
    with reading.part("followers"):
        followers = client.follower_count()
        reading.rows["followers"] += followers.to_rows()
        if followers.followers.value is None:
            status = followers.followers.status.value
            reading.failed("followers", "NoValue", f"The number of followers is {status}.")
    if followers is None:
        reading.failed("demographics", "NotRead", "The number of followers is needed first.")
        return
    count = followers.followers.value
    if count is not None and count < FOLLOWERS_FOR_DEMOGRAPHICS:
        reading.rows["demographic_breakdowns"] += [
            {
                "account_id": followers.account_id,
                "observed_at": followers.observed_at,
                "breakdown": breakdown,
                "status": "not_applicable",
                "covered_share": None,
            }
            for breakdown in BREAKDOWNS
        ]
        return
    for breakdown in BREAKDOWNS:
        if reading.stopped:
            reading.failed(f"demographics {breakdown}", "NotRead", "Reading stopped before this.")
            continue
        with reading.part(f"demographics {breakdown}"):
            result = client.follower_demographics(breakdown, followers=followers)
            reading.rows["demographics"] += result.to_rows()
            reading.rows["demographic_breakdowns"].append(
                {
                    "account_id": result.account_id,
                    "observed_at": result.observed_at,
                    "breakdown": breakdown,
                    "status": result.status.value,
                    "covered_share": result.covered_share,
                }
            )
            if not result.groups:
                reading.warnings.append(f"demographics {breakdown}: no groups")


def _read_posts(client: ThreadsClient, reading: Reading, now: datetime, settings: Settings) -> None:
    if reading.stopped:
        reading.failed("posts", "NotRead", "Reading stopped before this.")
        return
    posts: list[Post] = []
    with reading.part("list of posts"):
        for page in client.iter_post_pages(since=now - timedelta(days=settings.post_days)):
            posts += page.posts
            for record in page.invalid:
                reading.failed("post", "InvalidRecord", record.reason, post_id=record.id)
    add_posts(reading, posts, settings)
    if reading.stopped:
        for post in posts:
            reading.failed("post stats", "NotRead", "Reading stopped before this.", post_id=post.id)
        return
    read_stats(client, reading, posts)


def add_posts(reading: Reading, posts: list[Post], settings: Settings) -> None:
    for post in posts:
        for row in post.to_rows():
            del row["text"], row["username"]
            reading.rows["posts"].append({"account_id": settings.account_id, **row})


def read_stats(client: ThreadsClient, reading: Reading, posts: list[Post]) -> None:
    batch = client.post_insights_many(posts)
    reposts = {post.id for post in posts if post.is_repost}
    for stats in batch.insights:
        reading.rows["post_readings"] += stats.to_rows()
        if stats.post_id in reposts:
            continue
        unusual = {name: m.status.value for name, m in stats.metrics.items() if m.value is None}
        if len(unusual) == len(stats.metrics):
            reading.failed("post stats", "NoValues", "No stat has a value.", post_id=stats.post_id)
        elif unusual:
            listed = ", ".join(f"{name} {status}" for name, status in unusual.items())
            reading.warnings.append(f"post {stats.post_id}: {listed}")
    for failure in batch.failures:
        error = failure.error if failure.attempted else "NotRead"
        reading.failed("post stats", error, failure.message, post_id=failure.post_id)
        reading.stopped |= failure.error in {kind.__name__ for kind in _STOPS_EVERYTHING}


def _read_account_days(
    client: ThreadsClient, reading: Reading, now: datetime, settings: Settings
) -> None:
    """One request per day that is over, so that the totals of different days can be added."""
    today = now.astimezone(PACIFIC).date()
    for age in range(1, settings.account_days + 1):
        day = today - timedelta(days=age)
        if reading.stopped:
            reading.failed(f"account stats {day}", "NotRead", "Reading stopped before this.")
            continue
        with reading.part(f"account stats {day}"):
            stats = client.account_insights(
                since=datetime.combine(day, clock_time(), PACIFIC),
                until=datetime.combine(day + timedelta(days=1), clock_time(), PACIFIC),
            )
            for row in stats.to_rows():
                reading.rows["account_days"].append({"pacific_date": day, **row})
            reading.rows["account_views_by_day"] += stats.daily_rows()
            reading.rows["link_clicks"] += stats.link_rows()
            unusual = {n: m.status.value for n, m in stats.metrics.items() if m.value is None}
            if unusual:
                listed = ", ".join(f"{name} {status}" for name, status in unusual.items())
                reading.warnings.append(f"account stats {day}: {listed}")


def _token_end(client: ThreadsClient) -> datetime | None:
    """Only informative, so a failure here does not make the reading incomplete."""
    try:
        return client.token_info().expires_at
    except ThreadsError:
        return None

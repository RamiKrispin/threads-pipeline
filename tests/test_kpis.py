"""The KPI tables against the SDK, which gets the same answers straight from the account."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from datetime import time as clock_time
from typing import Any
from zoneinfo import ZoneInfo

import pytest
from conftest import Command
from fake_threads import ACCOUNT, TOKEN, FakeThreads
from test_database import query
from threads_analytics import (
    AccountInsights,
    Demographics,
    FollowerCount,
    Post,
    PostInsights,
    ThreadsClient,
    account_rates,
    compare_periods,
    compare_with_typical,
    daily_views,
    demographics_change,
    follower_growth,
    growth_series,
    post_kpis,
    post_milestones,
    posts_per_week,
)

from threads_pipeline.database import Database

PACIFIC = ZoneInfo("America/Los_Angeles")
DAYS = 16

pytestmark = pytest.mark.filterwarnings("ignore::threads_analytics.UnreliableMetricWarning")


class Direct:
    """What the SDK returns at the same moments, without the pipeline in between."""

    def __init__(self) -> None:
        self.posts: dict[str, Post] = {}
        self.readings: dict[str, list[PostInsights]] = {}
        self.days: dict[date, AccountInsights] = {}
        self.followers: list[FollowerCount] = []
        self.countries: list[Demographics] = []

    def read(self, api: FakeThreads) -> None:
        with ThreadsClient(TOKEN, http_transport=api.http, clock=api.clock) as client:
            posts = [
                post
                for page in client.iter_post_pages(since=api.now - timedelta(days=30))
                for post in page.posts
            ]
            self.posts |= {post.id: post for post in posts}
            for reading in client.post_insights_many(posts).insights:
                self.readings.setdefault(reading.post_id, []).append(reading)
            self.followers.append(client.follower_count())
            self.countries.append(client.follower_demographics("country"))
            today = api.now.astimezone(PACIFIC).date()
            for age in range(1, 8):
                day = today - timedelta(days=age)
                self.days[day] = self.period(client, day, 1)

    @staticmethod
    def period(client: ThreadsClient, day: date, days: int) -> AccountInsights:
        return client.account_insights(
            since=datetime.combine(day, clock_time(), PACIFIC),
            until=datetime.combine(day + timedelta(days=days), clock_time(), PACIFIC),
        )

    @property
    def own(self) -> list[Post]:
        """Oldest first, without reposts."""
        posts = sorted(self.posts.values(), key=lambda post: (post.published_at, post.id))
        return [post for post in posts if not post.is_repost]


@pytest.fixture
def direct(command: Command, api: FakeThreads) -> Direct:
    """16 days of readings, across a clock change, with values that rise, fall and are missing."""
    direct = Direct()
    api.same_every_day = False
    for day in range(DAYS):
        api.followers = 500 + 7 * day - (40 if day == 5 else 0)
        api.stats["18000000000000079"] = {"views": 900 - day, "quotes": None if day == 3 else day}
        assert command("record") == 0
        direct.read(api)
        api.now += timedelta(days=1)
    assert command("load") == 0
    return direct


def same(found: list[dict[str, Any]], expected: list[dict[str, Any]]) -> None:
    """The same rows with exactly the same values, in any order."""
    assert found
    assert sorted(map(_text, found)) == sorted(map(_text, expected))


def _text(row: dict[str, Any]) -> str:
    return str(
        sorted(
            (k, v.astimezone(UTC).isoformat() if isinstance(v, datetime) else v)
            for k, v in row.items()
        )
    )


def test_kpis_match_the_sdk(direct: Direct, api: FakeThreads, database: Database) -> None:
    own, readings = direct.own, direct.readings

    same(
        query(database, "select * from kpis.post_readings"),
        [row for p in own for r in readings[p.id] for row in post_kpis(r, post=p).to_rows()],
    )
    same(
        query(database, "select * from kpis.post_growth"),
        [row for p in own for g in growth_series(readings[p.id]) for row in g.to_rows()],
    )

    milestones = {p.id: post_milestones(p, readings[p.id], now=api.now) for p in own}
    same(
        query(database, "select * from kpis.post_milestones"),
        [{"account_id": ACCOUNT, **row} for m in milestones.values() for row in m.to_rows()],
    )
    statuses = {row["status"] for m in milestones.values() for row in m.to_rows()}
    assert statuses == {"measured", "missed", "not_yet"}

    latest = {p.id: post_kpis(readings[p.id][-1], post=p) for p in own}
    names = ("views_after_24h", "engagements_after_24h")
    shares = ("first_24h_share_of_views", "first_24h_share_of_engagements")
    same(
        query(database, "select * from kpis.posts"),
        [
            {
                **latest[p.id].to_rows()[0],
                **{name: getattr(milestones[p.id], name) for name in names + shares},
            }
            for p in own
        ],
    )
    same(
        query(database, "select * from kpis.post_comparisons"),
        [
            row
            for n, p in enumerate(own)
            for row in compare_with_typical(
                latest[p.id], [latest[other.id] for other in own[max(0, n - 20) : n]]
            ).to_rows()
        ],
    )
    same(
        query(database, "select week_start, posts from kpis.posts_per_week"),
        [row for week in posts_per_week(direct.posts.values()) for row in week.to_rows()],
    )

    averages = {day.pacific_date: day.average_7_days for day in daily_views(*direct.days.values())}
    assert any(averages.values())
    same(
        query(database, "select * from kpis.account_days"),
        [
            {"pacific_date": day, "average_7_days": averages[day], **account_rates(i).to_rows()[0]}
            for day, i in direct.days.items()
        ],
    )

    same(
        query(database, "select * from kpis.follower_growth"),
        [
            row
            for a, b in zip(direct.followers, direct.followers[1:], strict=False)
            for row in follower_growth(a, b).to_rows()
        ],
    )
    pairs = zip(direct.countries, direct.countries[1:], strict=False)
    same(
        query(database, "select * from kpis.demographic_changes where breakdown = 'country'"),
        [
            {"observed_from": a.observed_at, "observed_to": b.observed_at, **c.to_rows()[0]}
            for a, b in pairs
            for c in demographics_change(a, b)
        ],
    )


def test_weeks_match_the_sdk(direct: Direct, api: FakeThreads, database: Database) -> None:
    """The totals of seven days, against the SDK's comparison of the same two weeks."""

    def week(monday: date) -> AccountInsights:
        days = [direct.days[monday + timedelta(days=n)] for n in range(7)]
        first = days[0]
        totals = {
            name: metric.model_copy(update={"value": sum(day.count(name) or 0 for day in days)})
            for name, metric in first.metrics.items()
        }
        return first.model_copy(update={"until": days[-1].until, "metrics": totals})

    monday = date(2026, 3, 9)
    expected = compare_periods(week(monday), week(monday - timedelta(days=7))).to_rows()
    same(
        query(database, "select * from kpis.account_weeks where week_start = %s", monday),
        [{"week_start": monday, **row} for row in expected],
    )
    assert all(row["change"] > 0 for row in expected if row["metric"] != "clicks")


def test_a_day_that_was_not_read_leaves_a_gap(
    command: Command, api: FakeThreads, database: Database
) -> None:
    """Nothing is estimated: a week without all seven days has no totals."""
    command("record")
    api.now += timedelta(days=16)
    command("record")
    command("load")
    assert query(database, "select * from kpis.account_weeks") == []
    [growth] = query(database, "select * from kpis.follower_growth")
    assert growth["hours"] == 16 * 24


def test_the_latest_reading_of_a_day_counts_once(
    command: Command, api: FakeThreads, database: Database
) -> None:
    command("record")
    api.now += timedelta(hours=3)
    command("record")
    command("load")
    assert len(query(database, "select * from readings.account_days")) == 14
    assert len(query(database, "select * from kpis.account_days")) == 7

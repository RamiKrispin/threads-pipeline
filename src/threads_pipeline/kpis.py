"""Calculates the KPI tables with the SDK, from what is in the database.

Every table is calculated again each time, so it always matches the readings and the SDK version.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from datetime import date, datetime, timedelta
from itertools import pairwise
from typing import Any

from threads_analytics import (
    AccountInsights,
    MetricStatus,
    MetricValue,
    Post,
    PostInsights,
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

from . import rows
from .database import Connection, replace_rows
from .runs import versions

COMPARE_WITH = 20
"""A post is compared with this many posts published before it."""

KpiRows = dict[str, list[dict[str, Any]]]


def refresh(connection: Connection, now: datetime) -> None:
    """Replace all KPI tables. The caller holds the transaction, so others never see half."""
    accounts = connection.execute("select distinct account_id from readings.runs").fetchall()
    tables: KpiRows = defaultdict(list)
    for account in accounts:
        account_id = account["account_id"]
        for part in (
            _posts(connection, account_id, now),
            _account(connection, account_id),
            _followers(connection, account_id),
        ):
            for name, found in part.items():
                tables[name] += found
    sdk = versions()
    tables["refreshes"] = [
        {"refreshed_at": now, "sdk": sdk["sdk"], "sdk_commit": sdk["sdk_commit"]}
    ]
    for name in (
        "refreshes",
        "post_readings",
        "posts",
        "post_comparisons",
        "post_growth",
        "post_milestones",
        "posts_per_week",
        "account_days",
        "account_weeks",
        "follower_growth",
        "demographic_changes",
    ):
        replace_rows(connection, "kpis", name, tables[name])


def _posts(connection: Connection, account_id: str, now: datetime) -> KpiRows:
    posts = [
        rows.post(row)
        for row in connection.execute(
            "select * from readings.posts where account_id = %s order by published_at, post_id",
            [account_id],
        )
    ]
    readings: dict[str, list[PostInsights]] = defaultdict(list)
    for row in connection.execute(
        "select * from readings.post_readings where account_id = %s order by post_id, observed_at",
        [account_id],
    ):
        readings[row["post_id"]].append(rows.post_insights(row))

    result: KpiRows = defaultdict(list)
    own = [post for post in posts if not post.is_repost and post.id in readings]
    latest = {post.id: post_kpis(readings[post.id][-1], post=post) for post in own}
    originals: list[Post] = []  # without your replies, which continue a thread
    for post in own:
        history = readings[post.id]
        milestones = post_milestones(post, history, now=now)
        result["post_readings"] += _flat(post_kpis(reading, post=post) for reading in history)
        result["posts"].append(
            {
                **latest[post.id].to_rows()[0],
                **{
                    name: getattr(milestones, name)
                    for name in (
                        "views_after_24h",
                        "engagements_after_24h",
                        "first_24h_share_of_views",
                        "first_24h_share_of_engagements",
                    )
                },
            }
        )
        result["post_growth"] += _flat(growth_series(history))
        result["post_milestones"] += [
            {"account_id": account_id, **row} for row in milestones.to_rows()
        ]
        if post.root_id in (None, post.id):
            others = [latest[other.id] for other in originals[-COMPARE_WITH:]]
            result["post_comparisons"] += compare_with_typical(latest[post.id], others).to_rows()
            originals.append(post)
    result["posts_per_week"] = [
        {"account_id": account_id, **row}
        for week in posts_per_week(post for post in posts if post.root_id in (None, post.id))
        for row in week.to_rows()
    ]
    return result


def _account(connection: Connection, account_id: str) -> KpiRows:
    """Per day from its latest reading, and per week when all seven days were read."""
    views = {
        (row["pacific_date"], row["observed_at"]): row
        for row in connection.execute(
            "select * from readings.account_views_by_day where account_id = %s", [account_id]
        )
    }
    days: dict[date, AccountInsights] = {}
    for row in connection.execute(
        "select * from readings.latest_account_days where account_id = %s order by pacific_date",
        [account_id],
    ):
        day_views = views.get((row["pacific_date"], row["observed_at"]))
        days[row["pacific_date"]] = rows.account_insights(row, [day_views] if day_views else [])
    averages = {day.pacific_date: day.average_7_days for day in daily_views(*days.values())}
    result: KpiRows = {
        "account_days": [
            {"pacific_date": day, **row, "average_7_days": averages.get(day)}
            for day, insights in days.items()
            for row in account_rates(insights).to_rows()
        ],
        "account_weeks": [],
    }
    weeks: dict[date, AccountInsights] = {}
    for monday in (day for day in days if day.weekday() == 0):
        week = [days.get(monday + timedelta(days=n)) for n in range(7)]
        whole = [day for day in week if day is not None]
        if len(whole) == 7:
            weeks[monday] = _added_up(whole)
    for monday, current in weeks.items():
        if (previous := weeks.get(monday - timedelta(days=7))) is not None:
            changes = compare_periods(current, previous).to_rows()
            result["account_weeks"] += [{"week_start": monday, **row} for row in changes]
    return result


def _added_up(days: list[AccountInsights]) -> AccountInsights:
    """The totals of days in a row, which don't overlap. A total is missing if a day's is."""
    metrics = {}
    for name in days[0].metrics:
        counts = [count for day in days if (count := day.count(name)) is not None]
        metrics[name] = (
            MetricValue(value=sum(counts), status=MetricStatus.OK)
            if len(counts) == len(days)
            else MetricValue(status=MetricStatus.MISSING)
        )
    return AccountInsights(
        account_id=days[0].account_id,
        observed_at=max(day.observed_at for day in days),
        since=days[0].since,
        until=days[-1].until,
        metrics=metrics,
    )


def _followers(connection: Connection, account_id: str) -> KpiRows:
    """Changes between readings. Those with only a day are left out: their hours are not known."""
    counts = [
        rows.follower_count(row)
        for row in connection.execute(
            "select * from readings.followers where account_id = %s and time_is_exact "
            "order by observed_at",
            [account_id],
        )
    ]
    result: KpiRows = {
        "follower_growth": [
            row for a, b in pairwise(counts) for row in follower_growth(a, b).to_rows()
        ],
        "demographic_changes": [],
    }
    groups: dict[str, dict[datetime, list[rows.Row]]] = defaultdict(lambda: defaultdict(list))
    for row in connection.execute(
        "select groups.* from readings.demographics as groups "
        "join readings.demographic_breakdowns as breakdowns "
        "using (account_id, breakdown, observed_at) "
        "where account_id = %s and time_is_exact order by breakdown, observed_at, group_code",
        [account_id],
    ):
        groups[row["breakdown"]][row["observed_at"]].append(row)
    for by_time in groups.values():
        for earlier, later in pairwise(map(rows.demographics, by_time.values())):
            result["demographic_changes"] += [
                {
                    "observed_from": earlier.observed_at,
                    "observed_to": later.observed_at,
                    **change,
                }
                for change in _flat(demographics_change(earlier, later))
            ]
    return result


def _flat(results: Iterable[Any]) -> list[dict[str, Any]]:
    return [row for result in results for row in result.to_rows()]

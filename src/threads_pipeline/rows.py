"""Turns saved rows into the SDK's results and back.

Loading uses this to check every row, and the KPIs use it to read the database.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from pydantic import ValidationError
from threads_analytics import (
    AccountInsights,
    DailyCount,
    Demographics,
    FollowerCount,
    FollowerGroup,
    LinkClicks,
    MetricStatus,
    MetricValue,
    Post,
    PostInsights,
)

Row = Mapping[str, Any]

PACIFIC = ZoneInfo("America/Los_Angeles")
"""Meta's days start at midnight Pacific time."""
POST_METRICS = ("views", "likes", "replies", "reposts", "quotes", "shares")
ACCOUNT_METRICS = ("views", "likes", "replies", "reposts", "quotes", "clicks")
_LARGEST = 2**63 - 1


class BadRowError(ValueError):
    """The row can't be used. The message names the fields, not their values."""


# From rows to the SDK


def count(row: Row, name: str) -> MetricValue:
    try:
        return MetricValue(value=row[name], status=row[f"{name}_status"])
    except ValidationError:
        raise BadRowError(f"{name} does not match its status") from None


def post(row: Row) -> Post:
    fields = {name: row.get(name) for name in Post.model_fields if name not in ("id", "text")}
    return Post.model_validate({**fields, "id": row["post_id"], "username": None})


def post_insights(row: Row) -> PostInsights:
    return PostInsights(
        account_id=row["account_id"],
        post_id=row["post_id"],
        observed_at=row["observed_at"],
        metrics={name: count(row, name) for name in POST_METRICS},
    )


def daily_count(row: Row) -> DailyCount:
    return DailyCount(end_time=row["end_time"], views=count(row, "views"))


def account_insights(row: Row, views_by_day: Iterable[Row] = ()) -> AccountInsights:
    return AccountInsights(
        account_id=row["account_id"],
        observed_at=row["observed_at"],
        since=row["since"],
        until=row["until"],
        metrics={name: count(row, name) for name in ACCOUNT_METRICS},
        views_by_day=tuple(daily_count(day) for day in views_by_day),
    )


def follower_count(row: Row) -> FollowerCount:
    return FollowerCount(
        account_id=row["account_id"],
        observed_at=row["observed_at"],
        followers=count(row, "followers"),
    )


def demographics(groups: list[Row]) -> Demographics:
    """The groups of one reading. The total is left out: each group already has its share."""
    first = groups[0]
    return Demographics(
        account_id=first["account_id"],
        observed_at=first["observed_at"],
        breakdown=first["breakdown"],
        status=MetricStatus.OK,
        groups=tuple(
            FollowerGroup(
                code=row["group_code"],
                name=row["group_name"],
                followers=row["followers"],
                share=row["share"],
            )
            for row in groups
        ),
        followers=MetricValue(status=MetricStatus.MISSING),
    )


# Checking saved rows


def _post(row: Row) -> dict[str, Any]:
    clean = post(row).to_rows()[0]
    del clean["text"], clean["username"]
    return {"account_id": row["account_id"], **clean}


def _post_reading(row: Row) -> dict[str, Any]:
    """Only the frequent readings of new posts have a planned time and a number of missed ones."""
    planned_for, missed = row.get("planned_for"), row.get("missed_before")
    if missed is not None and (type(missed) is not int or missed < 0):
        raise BadRowError("wrong value: missed_before")
    return {
        **post_insights(row).to_rows()[0],
        "planned_for": _moment({**row, "observed_at": planned_for}) if planned_for else None,
        "missed_before": missed,
    }


def _account_day(row: Row) -> dict[str, Any]:
    insights = account_insights(row)
    day = insights.since.astimezone(PACIFIC).date()
    if day.isoformat() != row["pacific_date"]:
        raise BadRowError("pacific_date does not match since")
    midnights = [
        datetime.combine(day + timedelta(days=n), time(), PACIFIC).timestamp() for n in (0, 1)
    ]
    if [insights.since.timestamp(), insights.until.timestamp()] != midnights:
        raise BadRowError("the period is not one whole Pacific day")
    return {"pacific_date": day, **insights.to_rows()[0]}


def _views_of_day(row: Row) -> dict[str, Any]:
    day = daily_count(row)
    if day.pacific_date.isoformat() != row["pacific_date"]:
        raise BadRowError("pacific_date does not match end_time")
    return {
        "account_id": row["account_id"],
        "pacific_date": day.pacific_date,
        "observed_at": _moment(row),
        "end_time": day.end_time,
        "views": day.views.value,
        "views_status": day.views.status.value,
    }


def _link(row: Row) -> dict[str, Any]:
    period = AccountInsights(
        account_id=row["account_id"],
        observed_at=row["observed_at"],
        since=row["since"],
        until=row["until"],
        metrics={},
        clicks_by_link=(LinkClicks(url=row["url"], clicks=count(row, "clicks")),),
    )
    return period.link_rows()[0]


def _followers(row: Row) -> dict[str, Any]:
    return {**follower_count(row).to_rows()[0], "time_is_exact": row.get("time_is_exact", True)}


def _breakdown(row: Row) -> dict[str, Any]:
    share = row["covered_share"]
    if share is not None and not isinstance(share, int | float):
        raise BadRowError("covered_share is not a number")
    return {
        "account_id": row["account_id"],
        "breakdown": str(row["breakdown"]),
        "observed_at": _moment(row),
        "time_is_exact": row.get("time_is_exact", True),
        "status": MetricStatus(row["status"]).value,
        "covered_share": share,
    }


def _group(row: Row) -> dict[str, Any]:
    return demographics([row]).to_rows()[0]


def _moment(row: Row) -> datetime:
    """The time of the reading, checked together with the account."""
    missing = MetricValue(status=MetricStatus.MISSING)
    return FollowerCount(
        account_id=row["account_id"], observed_at=row["observed_at"], followers=missing
    ).observed_at


@dataclass(frozen=True)
class Table:
    name: str
    key: tuple[str, ...]
    convert: Callable[[Row], dict[str, Any]]


POSTS = Table("posts", ("account_id", "post_id"), _post)
READINGS = (
    Table("post_readings", ("account_id", "post_id", "observed_at"), _post_reading),
    Table("account_days", ("account_id", "pacific_date", "observed_at"), _account_day),
    Table("account_views_by_day", ("account_id", "pacific_date", "observed_at"), _views_of_day),
    Table("link_clicks", ("account_id", "since", "until", "url", "observed_at"), _link),
    Table("followers", ("account_id", "observed_at"), _followers),
    Table("demographic_breakdowns", ("account_id", "breakdown", "observed_at"), _breakdown),
    Table("demographics", ("account_id", "breakdown", "observed_at", "group_code"), _group),
)


def checked(table: Table, row: Any, account_id: str) -> dict[str, Any]:
    """The row with typed values, ready for the database. Raises BadRowError."""
    if not isinstance(row, dict):
        raise BadRowError("not a row")
    try:
        clean = table.convert(row)
    except BadRowError:
        raise
    except ValidationError as err:
        fields = sorted({".".join(map(str, e["loc"])) or "row" for e in err.errors()})
        raise BadRowError(f"wrong value: {', '.join(fields)}") from None
    except KeyError as err:
        raise BadRowError(f"no field {err}") from None
    except ValueError:
        raise BadRowError("wrong value") from None
    if clean["account_id"] != account_id:
        raise BadRowError("another account")
    for name, value in clean.items():
        if (
            (isinstance(value, int) and value > _LARGEST)
            or (isinstance(value, float) and not math.isfinite(value))
            or (isinstance(value, str) and "\0" in value)
        ):
            raise BadRowError(f"wrong value: {name}")
    return clean

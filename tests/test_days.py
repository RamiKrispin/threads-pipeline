from __future__ import annotations

import os
import time
from datetime import UTC, date, datetime, timedelta

import pytest
from conftest import Command, saved
from fake_threads import FakeThreads, error

from threads_pipeline.home import Home
from threads_pipeline.runs import is_due, last_slot, missed_days


def at(text: str) -> datetime:
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


def test_due_time_follows_the_clock_change(home: Home) -> None:
    settings = home.settings()  # 09:00 in Chicago
    assert last_slot(at("2026-03-07 15:00"), settings) == at("2026-03-07 15:00")
    assert last_slot(at("2026-03-08 13:59"), settings) == at("2026-03-07 15:00")
    assert last_slot(at("2026-03-08 14:00"), settings) == at("2026-03-08 14:00")


def test_empty_time_zone_uses_the_computer(home: Home, monkeypatch: pytest.MonkeyPatch) -> None:
    text = home.settings_file.read_text().replace("America/Chicago", "")
    home.settings_file.write_text(text)
    old = os.environ.get("TZ")
    monkeypatch.setenv("TZ", "Asia/Tokyo")
    time.tzset()
    try:
        assert last_slot(at("2026-03-07 15:00"), home.settings()) == at("2026-03-07 00:00")
    finally:
        monkeypatch.setenv("TZ", old) if old else monkeypatch.delenv("TZ")
        time.tzset()


def test_not_due_sends_no_request(run: Command, api: FakeThreads, home: Home) -> None:
    assert run("record", "--if-due") == 0
    sent = len(api.requests)
    api.now += timedelta(hours=1)
    assert run("record", "--if-due") == 0
    assert len(api.requests) == sent
    assert saved(home)[0].info["planned_for"] == "2026-03-01T15:00:00+00:00"


def test_failures_are_repeated_three_times_a_day(
    run: Command, api: FakeThreads, home: Home
) -> None:
    api.failures["/me/threads"] = error(500, 2)
    for _ in range(6):
        run("record", "--if-due")
        api.now += timedelta(hours=1)
    assert len(saved(home)) == 3
    api.failures = {}
    api.now += timedelta(days=1)
    assert is_due(home.raw, api.now, home.settings())
    assert run("record", "--if-due") == 0


def test_31_days_with_downtime(run: Command, api: FakeThreads, home: Home) -> None:
    """The Mac is off for two days, asleep one morning, and without network one morning."""
    start = api.now
    off = (at("2026-03-10 12:00"), at("2026-03-12 20:00"))
    asleep = (at("2026-03-20 05:00"), at("2026-03-20 18:00"))
    offline = (at("2026-03-25 05:00"), at("2026-03-25 17:00"))
    while api.now < start + timedelta(days=31):
        if not any(begin <= api.now < end for begin, end in (off, asleep)):
            api.fail_after = 0 if offline[0] <= api.now < offline[1] else None
            run("record", "--if-due")
        api.now += timedelta(hours=1)
    runs = saved(home)
    assert missed_days(home.raw, api.now, home.settings()) == [date(2026, 3, 10), date(2026, 3, 11)]
    assert len(runs) == 30  # 32 due times, of which 2 were missed
    assert all(r.complete for r in runs)
    late = {r.started_at.date(): r.started_at for r in runs}
    assert late[date(2026, 3, 20)] == at("2026-03-20 18:30")
    assert late[date(2026, 3, 25)] == at("2026-03-25 17:30")

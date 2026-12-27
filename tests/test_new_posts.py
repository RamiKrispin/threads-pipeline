"""The more frequent readings of new posts: when they are planned, missed and tried again."""

from __future__ import annotations

import os
from collections import defaultdict
from collections.abc import Callable
from datetime import datetime, timedelta

import pytest
from conftest import readings
from fake_threads import START, TOKEN, FakeThreads, error
from threads_analytics import MILESTONES, ServerError, ThreadsError

from threads_pipeline.home import Home
from threads_pipeline.new_posts import LATEST, SLOTS, State, record_new_posts, slot_at
from threads_pipeline.recorder import Result
from threads_pipeline.runs import Run, finished_runs, is_due

Look = Callable[[], Result | None]


@pytest.fixture
def look(api: FakeThreads, home: Home) -> Look:
    def look() -> Result | None:
        return record_new_posts(
            home, home.settings(), clock=api.clock, http_transport=api.http, sleep=lambda _: None
        )

    return look


def runs(home: Home) -> list[Run]:
    return list(finished_runs(home.new_posts, by_day=True))


def hours(value: float) -> timedelta:
    return timedelta(hours=value)


def test_the_plan() -> None:
    assert len(SLOTS) == 129
    assert list(SLOTS) == sorted(set(SLOTS))
    assert slot_at(START, START + timedelta(minutes=14)) is None
    assert slot_at(START, START + timedelta(minutes=29)) == 0
    assert SLOTS[slot_at(START, START + hours(49)) or 0] == hours(48)
    assert slot_at(START, START + LATEST) == len(SLOTS) - 1
    assert slot_at(START, START + LATEST + timedelta(seconds=1)) is None


def test_every_age_of_the_sdk_is_planned() -> None:
    assert {hours(m.hours) for m in MILESTONES} <= set(SLOTS)


def simulate(
    api: FakeThreads, look: Look, days: float, off: list[tuple[datetime, datetime]]
) -> None:
    """A check every 5 minutes while the Mac is on. Dagster checks more often."""
    end = api.now + timedelta(days=days)
    while api.now < end:
        if not any(begin <= api.now < until for begin, until in off):
            look()
        api.now += timedelta(minutes=5)


def test_nine_days_with_downtime(api: FakeThreads, home: Home, look: Look) -> None:
    """The Mac is off for five hours. Each post has every planned reading, except those."""
    api.now += timedelta(minutes=2)
    off = (START + hours(30), START + hours(35))
    simulate(api, look, 9, [off])
    planned = defaultdict(list)
    for run in runs(home):
        assert run.complete
        for row in readings(run)["post_readings"]:
            late = datetime.fromisoformat(row["observed_at"]) - datetime.fromisoformat(
                row["planned_for"]
            )
            assert timedelta() <= late < hours(6)
            planned[row["post_id"]].append(row)
    # Published at 24 hours, so 6 hours old when the Mac went off and 11 when it came back.
    number = (START + hours(24) - api.first_post) // hours(12)
    during = planned[str(18000000000000000 + number)]
    gaps = [(row["planned_for"], row["missed_before"]) for row in during if row["missed_before"]]
    assert gaps == [((START + hours(35)).isoformat(), 20)]  # 6 hours to 10:45
    assert len(during) + 20 == len(SLOTS)
    # Published after the Mac came back: nothing is missing.
    later = planned[str(18000000000000000 + number + 1)]
    assert [row["missed_before"] for row in later] == [0] * len(SLOTS)


def test_nothing_due_sends_no_request(api: FakeThreads, home: Home, look: Look) -> None:
    assert look() is not None
    sent, saved = len(api.requests), len(runs(home))
    api.now += timedelta(minutes=5)
    assert look() is None
    assert len(api.requests) == sent
    api.now += timedelta(minutes=20)
    look()
    assert len(api.requests) > sent
    assert len(runs(home)) >= saved


def test_the_first_look_does_not_count_missed_readings(home: Home, look: Look) -> None:
    look()
    rows = readings(runs(home)[0])["post_readings"]
    assert len(rows) > 10
    assert all(row["missed_before"] is None for row in rows)
    assert not any(row["post_id"].endswith("0") for row in rows)  # reposts have no stats


def test_it_is_not_a_reading_of_the_day(api: FakeThreads, home: Home, look: Look) -> None:
    look()
    assert is_due(home.raw, api.now, home.settings())


def test_a_failing_post_is_tried_three_times(api: FakeThreads, home: Home, look: Look) -> None:
    look()
    post = max(State.load(home).posts)
    api.failures[f"{post}/insights"] = error(400, 100)
    api.now = State.load(home).posts[post].published_at + hours(20)
    tries = 0
    for _ in range(9):
        before = len(api.requests)
        look()
        tries += any(post in r.url.path for r in api.requests[before:])
        api.now += timedelta(minutes=1)
    assert tries == 3
    api.failures = {}
    api.now += timedelta(minutes=10)
    look()
    [row] = [r for r in readings(runs(home)[-1])["post_readings"] if r["post_id"] == post]
    assert row["missed_before"] > 0


def test_a_deleted_post_is_not_asked_for(api: FakeThreads, home: Home, look: Look) -> None:
    look()
    post = max(State.load(home).posts)
    api.first_post += timedelta(days=400)  # the list is empty
    api.now += timedelta(hours=12)
    sent = len(api.requests)
    for _ in range(5):
        assert look() is None
        api.now += timedelta(minutes=1)
    assert not any(post in r.url.path for r in api.requests[sent:])
    assert len(api.requests) - sent == 3 * 2  # the account and the list


def test_a_stop_before_the_end_loses_nothing(
    api: FakeThreads, home: Home, look: Look, monkeypatch: pytest.MonkeyPatch
) -> None:
    def power_cut(*_: object) -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(State, "save", power_cut)
        with pytest.raises(KeyboardInterrupt):
            look()
    assert look() is not None
    assert len(runs(home)) == 2


def test_no_network_changes_nothing(api: FakeThreads, home: Home, look: Look) -> None:
    api.fail_after = 0
    with pytest.raises(ThreadsError):
        look()
    api.fail_after, api.failures = None, {"/me/threads": error(500, 2)}
    with pytest.raises(ServerError):
        look()
    assert runs(home) == []
    assert State.load(home) == State()


def test_a_damaged_plan_starts_again(home: Home, look: Look) -> None:
    look()
    home.new_posts_file.write_text('{"posts": 1')
    assert look() is not None


def test_nothing_private_is_saved(home: Home, look: Look) -> None:
    old = os.umask(0o077)  # the command line and the container set it at their start
    try:
        look()
    finally:
        os.umask(old)
    text = "".join(p.read_text() for p in home.new_posts.rglob("*") if p.is_file())
    assert TOKEN[:12] not in text and "SECRET" not in text and "example_author" not in text
    for path in home.root.rglob("*"):
        assert path.stat().st_mode & 0o077 == 0, path

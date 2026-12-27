from __future__ import annotations

import hashlib
import json
from datetime import timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote, quote_plus

import httpx
import pytest
from conftest import Command, readings, saved
from fake_threads import ACCOUNT, TOKEN, USERNAME, FakeThreads, error

from threads_pipeline.home import Home
from threads_pipeline.recorder import only_one
from threads_pipeline.runs import interrupted_runs


def newest_post(api: FakeThreads) -> str:
    return next(str(p["id"]) for p in api.posts() if p["media_type"] == "TEXT_POST")


def test_complete_reading(run: Command, api: FakeThreads, home: Home) -> None:
    assert run("record") == 0
    [only] = saved(home)
    rows = readings(only)
    listed = [p for p in api.posts() if api.now - api.published(int(p["id"]) % 10**6) <= month()]
    assert only.complete
    assert only.info["failures"] == []
    assert {row["post_id"] for row in rows["posts"]} == {p["id"] for p in listed}
    assert {row["post_id"] for row in rows["post_readings"]} == {p["id"] for p in listed}
    assert rows["followers"][0]["followers"] == 500
    assert {row["breakdown"] for row in rows["demographics"]} == {
        "country",
        "city",
        "age",
        "gender",
    }
    assert len({row["pacific_date"] for row in rows["account_days"]}) == 7
    assert len(rows["account_views_by_day"]) == 7  # the extra day Meta sends is not counted
    assert all(row["views"] == 70 for row in rows["account_days"])
    assert all(
        row["account_id"] == ACCOUNT for name in ("posts", "account_days") for row in rows[name]
    )


def month() -> timedelta:
    return timedelta(days=30)


def test_account_days_are_whole_pacific_days_across_the_clock_change(
    run: Command, api: FakeThreads, home: Home
) -> None:
    api.now = api.now.replace(month=3, day=10)  # the clock changed on March 8, 2026
    assert run("record") == 0
    days = {row["pacific_date"]: row for row in readings(saved(home)[0])["account_days"]}
    assert days["2026-03-08"]["since"] == "2026-03-08T08:00:00+00:00"
    assert days["2026-03-08"]["until"] == "2026-03-09T07:00:00+00:00"


def test_missing_is_not_zero_and_likes_are_marked(
    run: Command, api: FakeThreads, home: Home
) -> None:
    post = newest_post(api)
    api.stats[post] = {"shares": None, "quotes": 0, "replies": -4}
    assert run("record") == 0
    [only] = saved(home)
    row = next(r for r in readings(only)["post_readings"] if r["post_id"] == post)
    assert (row["shares"], row["shares_status"]) == (None, "missing")
    assert (row["quotes"], row["quotes_status"]) == (0, "ok")
    assert (row["replies"], row["replies_status"]) == (None, "invalid")
    assert row["likes_reliable"] is False
    assert only.info["warnings"] == [f"post {post}: replies invalid, shares missing"]


def test_reposts_have_no_stats(run: Command, home: Home) -> None:
    assert run("record") == 0
    rows = [r for r in readings(saved(home)[0])["post_readings"] if r["post_id"].endswith("0")]
    assert rows
    assert all(r["views"] is None and r["views_status"] == "not_applicable" for r in rows)


def test_one_failed_post_is_listed_and_the_rest_is_saved(
    run: Command, api: FakeThreads, home: Home
) -> None:
    post = newest_post(api)
    api.failures[f"{post}/insights"] = error(500, 2)
    assert run("record") == 1
    [only] = saved(home)
    assert not only.complete
    assert [(f["post_id"], f["error"]) for f in only.info["failures"]] == [(post, "ServerError")]
    assert only.info["counts"]["post_readings"] == only.info["counts"]["posts"] - 1
    assert only.info["counts"]["account_days"] == 7


def test_unreadable_post_and_empty_stats_make_it_incomplete(
    run: Command, api: FakeThreads, home: Home
) -> None:
    post = newest_post(api)
    api.stats[post] = dict.fromkeys(("views", "likes", "replies", "reposts", "quotes", "shares"))
    listing = {"data": [{"id": post, "timestamp": "2026-03-01T03:30:00+0000"}, {"id": "7"}]}
    api.failures["/me/threads"] = httpx.Response(200, json=listing)
    assert run("record") == 1
    assert [f["error"] for f in saved(home)[0].info["failures"]] == ["InvalidRecord", "NoValues"]


def test_revoked_token_halfway_stops_and_lists_the_rest(
    run: Command, api: FakeThreads, home: Home
) -> None:
    api.failures[f"{newest_post(api)}/insights"] = error(401, 190)
    assert run("record") == 1
    [only] = saved(home)
    assert only.info["counts"]["followers"] == 1
    failed = {f["what"] for f in only.info["failures"]}
    assert len([w for w in failed if w.startswith("account stats")]) == 7


def test_few_followers_have_no_demographics(run: Command, api: FakeThreads, home: Home) -> None:
    api.followers = 40
    assert run("record") == 0
    rows = readings(saved(home)[0])
    assert rows["demographics"] == []
    assert {r["status"] for r in rows["demographic_breakdowns"]} == {"not_applicable"}


def test_missing_follower_count_is_incomplete(run: Command, api: FakeThreads, home: Home) -> None:
    api.followers = None
    assert run("record") == 1
    assert saved(home)[0].info["failures"][0]["error"] == "NoValue"


def test_another_account_saves_nothing(run: Command, api: FakeThreads, home: Home) -> None:
    api.account = "999"
    assert run("record") == 1
    assert list(home.raw.iterdir()) == []


def test_no_network_saves_nothing(run: Command, api: FakeThreads, home: Home) -> None:
    api.fail_after = 0
    assert run("record") == 1
    assert list(home.raw.iterdir()) == []


def test_interrupted_reading_keeps_its_answers_and_is_taken_again(
    run: Command, api: FakeThreads, home: Home, monkeypatch: pytest.MonkeyPatch
) -> None:
    def power_cut(*_: Any) -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr("threads_pipeline.recorder._read_account_days", power_cut)
        with pytest.raises(KeyboardInterrupt):
            run("record", "--if-due")
    [partial] = interrupted_runs(home.raw)
    answers = [json.loads(line) for line in (partial / "responses.jsonl").read_text().splitlines()]
    assert len(answers) > 60
    assert saved(home) == []
    assert run("record", "--if-due") == 0
    assert saved(home)[0].complete


def test_only_one_reading_at_a_time(
    run: Command, api: FakeThreads, home: Home, capsys: pytest.CaptureFixture[str]
) -> None:
    with only_one(home):
        assert run("record") == 1
    assert "Another reading is under way" in capsys.readouterr().err
    assert api.requests == []


def test_checksums_and_permissions(run: Command, home: Home) -> None:
    run("record")
    [only] = saved(home)
    for name, checksum in only.info["sha256"].items():
        assert hashlib.sha256((only.folder / name).read_bytes()).hexdigest() == checksum
    for path in home.root.rglob("*"):
        assert path.stat().st_mode & 0o077 == 0, path
    assert only.info["versions"]["sdk_commit"]


def files(home: Home) -> list[Path]:
    return [p for p in home.root.rglob("*") if p.is_file() and p != home.token_file]


def test_token_names_and_text_are_never_saved_or_logged(
    run: Command, api: FakeThreads, home: Home, capsys: pytest.CaptureFixture[str]
) -> None:
    api.failures["/insights"] = error(400, 100, f"{USERNAME} used access_token={TOKEN}")
    run("record")
    api.failures = {"/me": error(400, 100, f"{USERNAME} used {TOKEN}")}
    run("record")
    api.failures = {}
    run("record")
    run_files = "".join(p.read_text() for p in files(home))
    shown = "".join(capsys.readouterr())
    log = (home.logs / "recorder.log").read_text()
    for form in (TOKEN, quote(TOKEN, safe=""), quote_plus(TOKEN), TOKEN[:12]):
        assert form not in run_files + shown
    assert "SECRET post text" not in run_files + shown
    assert "graph.threads.com" not in run_files + shown
    assert USERNAME not in log + shown
    assert "INCOMPLETE" in log


def test_unexpected_error_logs_only_its_place(
    run: Command, home: Home, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(*_: Any) -> None:
        raise RuntimeError(f"private {TOKEN}")

    monkeypatch.setattr("threads_pipeline.recorder._read_posts", broken)
    assert run("record") == 1
    log = (home.logs / "recorder.log").read_text()
    assert "RuntimeError at test_record.py" in log
    assert "private" not in log

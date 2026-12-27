"""Reads new posts more often: when each reading is due, and which were missed.

Readings are planned from the time a post was published. `new_posts.json` in the private folder
holds what was read last. Without that file, every post is read once and the plan goes on.
"""

from __future__ import annotations

import json
import time
from bisect import bisect_right
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

import httpx
from threads_analytics import Post

from .home import Home, Settings, write_safely
from .recorder import (
    FORMAT,
    TEMPORARY,
    Reading,
    Result,
    add_posts,
    open_account,
    read_stats,
)
from .runs import RunWriter, to_json, versions

SLOTS = tuple(
    [timedelta(minutes=15 * n) for n in range(1, 97)]  # every 15 minutes on day one
    + [timedelta(hours=h) for h in range(26, 51, 2)]  # every 2 hours to hour 50
    + [timedelta(hours=h) for h in range(54, 169, 6)]  # every 6 hours to day 7
)
"""The ages at which a post is read. After that, the daily reading is enough."""
LATEST = SLOTS[-1] + timedelta(hours=6)
"""The SDK accepts a reading for 7 days until 6 hours later."""
SEARCH_EVERY = timedelta(minutes=14)
"""A little under 15 minutes, because the check itself and the start of a run take time."""
MAX_TRIES = 3
"""Per planned reading, for a post that can't be read. A deleted post would fail forever."""


def slot_at(published_at: datetime, now: datetime) -> int | None:
    """The latest planned reading that is due, as a position in SLOTS."""
    age = now - published_at
    return None if age < SLOTS[0] or age > LATEST else bisect_right(SLOTS, age) - 1


@dataclass
class Tracked:
    """What is known about one post."""

    published_at: datetime
    from_start: bool
    """False for a post that was there before the first search: its earlier readings were never
    planned, so they are not counted as missed."""
    read: int | None = None
    """The planned reading that was taken last."""
    tried: int | None = None
    tries: int = 0

    def due(self, now: datetime) -> int | None:
        slot = slot_at(self.published_at, now)
        if slot is None or (self.read is not None and slot <= self.read):
            return None
        return None if self.tried == slot and self.tries >= MAX_TRIES else slot

    def missed_before(self, slot: int) -> int | None:
        if self.read is None:
            return slot if self.from_start else None
        return slot - self.read - 1

    def failed(self, slot: int) -> None:
        self.tries = self.tries + 1 if self.tried == slot else 1
        self.tried = slot


@dataclass
class State:
    searched_at: datetime | None = None
    posts: dict[str, Tracked] = field(default_factory=dict)

    @classmethod
    def load(cls, home: Home) -> State:
        try:
            saved = json.loads(home.new_posts_file.read_text("utf-8"))
            return cls(
                datetime.fromisoformat(saved["searched_at"]),
                {
                    post_id: Tracked(
                        **{**post, "published_at": datetime.fromisoformat(post["published_at"])}
                    )
                    for post_id, post in saved["posts"].items()
                },
            )
        except (OSError, ValueError, KeyError, TypeError):
            return cls()

    def save(self, home: Home) -> None:
        posts = {post_id: vars(post) for post_id, post in self.posts.items()}
        write_safely(
            home.new_posts_file, to_json({"searched_at": self.searched_at, "posts": posts})
        )

    def reason(self, now: datetime) -> str | None:
        """Why Threads has to be asked now. None when nothing is due."""
        if due := sum(post.due(now) is not None for post in self.posts.values()):
            return f"{due} posts are due"
        if self.searched_at is None or not timedelta() <= now - self.searched_at < SEARCH_EVERY:
            return "time to look for new posts"
        return None

    def update(self, posts: list[Post], now: datetime) -> None:
        for post in posts:
            if post.id not in self.posts:
                self.posts[post.id] = Tracked(post.published_at, self.searched_at is not None)
        self.posts = {
            post_id: post
            for post_id, post in self.posts.items()
            if now - post.published_at <= LATEST
        }
        self.searched_at = now


def record_new_posts(
    home: Home,
    settings: Settings,
    *,
    clock: Callable[[], datetime],
    http_transport: httpx.BaseTransport | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> Result | None:
    """Look for new posts and read those that are due. The caller holds the lock.

    None means that no post was due, so nothing was saved.
    """
    state, now = State.load(home), clock()
    if state.reason(now) is None:
        return None
    with open_account(home, settings, clock, http_transport, sleep) as (client, capture):
        answers: list[dict[str, Any]] = []
        capture.save = answers.append
        reading = Reading()
        listed: list[Post] = []
        for page in client.iter_post_pages(since=now - LATEST):
            listed += page.posts
            for record in page.invalid:
                reading.failed("post", "InvalidRecord", record.reason, post_id=record.id)
        own = [post for post in listed if not post.is_repost]  # reposts have no stats
        state.update(own, now)
        due = {i: slot for i, post in state.posts.items() if (slot := post.due(now)) is not None}
        found = [post for post in own if post.id in due]  # newest first, as Threads lists them
        for post_id in due.keys() - {post.id for post in found}:
            state.posts[post_id].failed(due[post_id])  # not in the list, so perhaps deleted
        if not found:
            state.save(home)
            return None

        writer = RunWriter(home.new_posts, now, by_day=True)
        try:
            for answer in answers:
                writer.add_response(answer)
            capture.save = writer.add_response
            add_posts(reading, found, settings)
            read_stats(client, reading, found)
            for row in reading.rows["post_readings"]:
                post = state.posts[row["post_id"]]
                slot = due[row["post_id"]]
                row["planned_for"] = post.published_at + SLOTS[slot]
                row["missed_before"] = post.missed_before(slot)
                post.read = slot
            for failure in reading.failures:
                unread = failure.get("post_id")
                if unread not in due or failure["error"] in TEMPORARY:
                    continue
                if state.posts[unread].read != due[unread]:
                    state.posts[unread].failed(due[unread])
            info = {
                "format": FORMAT,
                "run_id": writer.run_id,
                "source": "new_posts",
                "account_id": settings.account_id,
                "started_at": now,
                "finished_at": clock(),
                "complete": not reading.failures,
                "counts": {name: len(rows) for name, rows in reading.rows.items()},
                "failures": reading.failures,
                "warnings": reading.warnings,
                "requests_sent": client.requests_sent,
                "versions": versions(),
            }
            header = {key: info[key] for key in ("format", "run_id", "account_id")}
            folder = writer.finish({**header, **reading.rows}, info)
        finally:
            writer.close()
        state.save(home)  # after the reading, so a stop in between repeats it instead of losing it
        return Result(folder, not reading.failures, info)

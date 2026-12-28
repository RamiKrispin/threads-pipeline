"""A simulated Threads account. All data is made up, and nothing touches the network."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlencode

import httpx

ACCOUNT = "100"
USERNAME = "example_author"
TOKEN = "THfake/made+up=token&1234567890"
"""Includes characters that change when they are put in a URL."""
HEARTBEAT_HOST = "heartbeat.example"
TELEGRAM_HOST = "api.telegram.org"
BOT = "123456:made-up_BOT-token"
CHAT = "4242"
START = datetime(2026, 3, 1, 15, 30, tzinfo=UTC)


def error(status: int, code: int, message: str = "Example") -> httpx.Response:
    return httpx.Response(status, json={"error": {"message": message, "code": code}})


class FakeThreads:
    """One post every 12 hours, whose stats grow with its age."""

    def __init__(self) -> None:
        self.now = START
        self.account = ACCOUNT
        self.followers: int | None = 500
        self.stats: dict[str, dict[str, Any]] = {}
        """Stats by post ID that replace the made-up ones. None leaves one out."""
        self.failures: dict[str, httpx.Response | Exception] = {}
        """Answers by the end of the path, such as `123/insights`."""
        self.same_every_day = True
        """False makes the account stats higher on each day of the month."""
        self.fail_after: int | None = None
        """The network breaks after this many requests."""
        self.requests: list[httpx.Request] = []
        self.first_post = START - timedelta(days=40)
        self.tokens = {TOKEN}
        """Those that work."""
        self.token_issued = START - timedelta(days=2)
        self.token_ends = START + timedelta(days=60)
        self.renewed: str | None = "THfake/renewed+token&0987654321"
        """What a renewal gives. None makes Threads refuse it."""
        self.heartbeats: list[datetime] = []
        self.telegrams: list[str] = []
        """The messages that arrived in the chat with the bot."""
        self.telegram_down = False
        self.empty_answers = 0
        """How often Telegram has no message for the bot yet."""

    @property
    def http(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    def clock(self) -> datetime:
        return self.now

    def posts(self) -> list[dict[str, Any]]:
        """Newest first. Every tenth post is a repost."""
        count = (self.now - self.first_post) // timedelta(hours=12)
        return [
            {
                "id": str(18000000000000000 + number),
                "timestamp": f"{self.published(number):%Y-%m-%dT%H:%M:%S}+0000",
                "media_type": "REPOST_FACADE" if number % 10 == 0 else "TEXT_POST",
                "username": USERNAME,
                "text": f"SECRET post text {number}",
                "shortcode": f"P{number}",
            }
            for number in range(count, 0, -1)
        ]

    def published(self, number: int) -> datetime:
        return self.first_post + timedelta(hours=12 * number)

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.host == HEARTBEAT_HOST:
            if self.fail_after is not None:
                raise httpx.ConnectError("no network")
            assert not request.url.query and not request.content  # it says nothing but "I ran"
            self.heartbeats.append(self.now)
            return httpx.Response(200)
        if request.url.host == TELEGRAM_HOST:
            return self._telegram(request)
        self.requests.append(request)
        assert request.url.host == "graph.threads.com"
        if self.fail_after is not None and len(self.requests) > self.fail_after:
            raise httpx.ConnectError("no network")
        params, path = request.url.params, request.url.path
        for ending, answer in self.failures.items():
            if path.endswith(ending):
                if isinstance(answer, Exception):
                    raise answer
                return answer
        if params.get("access_token") not in self.tokens:
            return error(401, 190, "Invalid token")
        if path.endswith("/me"):
            return httpx.Response(200, json={"id": self.account, "username": USERNAME})
        if path.endswith("/debug_token"):
            data = {
                "is_valid": True,
                "issued_at": int(self.token_issued.timestamp()),
                "expires_at": int(self.token_ends.timestamp()),
            }
            return httpx.Response(200, json={"data": data})
        if path.endswith("/refresh_access_token"):
            if self.renewed is None:
                return error(400, 100, "Can't be renewed")
            self.tokens.add(self.renewed)
            self.token_issued, self.token_ends = self.now, self.now + timedelta(days=60)
            return httpx.Response(
                200, json={"access_token": self.renewed, "expires_in": 60 * 24 * 3600}
            )
        if path.endswith("/me/threads"):
            return self._list(params)
        if path.endswith("/threads_insights"):
            return self._account(params)
        return self._post(path.split("/")[-2], params)

    def _telegram(self, request: httpx.Request) -> httpx.Response:
        if self.telegram_down or self.fail_after is not None:
            raise httpx.ConnectError("no network")
        _, bot, method = request.url.path.split("/")
        if bot != f"bot{BOT}":
            return httpx.Response(401, json={"ok": False, "description": "Unauthorized"})
        if method == "getMe":
            return httpx.Response(200, json={"ok": True, "result": {"username": "example_bot"}})
        if method == "getUpdates":
            offset = json.loads(request.content).get("offset", 0)
            if self.empty_answers:
                self.empty_answers -= 1
                other = [] if offset else [{"update_id": 1, "poll": {}}]
                return httpx.Response(200, json={"ok": True, "result": other})
            chat = {"id": int(CHAT), "type": "private", "first_name": "Example"}
            group = {"id": -5, "type": "group"}
            updates = [
                {"update_id": 2, "message": {"chat": chat}},
                {"update_id": 3, "message": {"chat": group}},
            ]
            return httpx.Response(200, json={"ok": True, "result": updates})
        values = json.loads(request.content)
        assert method == "sendMessage" and values["chat_id"] == CHAT
        self.telegrams.append(values["text"])
        return httpx.Response(200, json={"ok": True, "result": {}})

    def _list(self, params: httpx.QueryParams) -> httpx.Response:
        since, start = float(params["since"]), int(params.get("after", "0"))
        chosen = [
            post
            for post in self.posts()
            if datetime.fromisoformat(post["timestamp"]).timestamp() >= since
        ]
        end = start + int(params["limit"])
        body: dict[str, Any] = {"data": chosen[start:end]}
        if end < len(chosen):
            link = urlencode({"access_token": TOKEN, "after": end})
            body["paging"] = {
                "cursors": {"after": str(end)},
                "next": f"https://graph.threads.com/v1.0/100/threads?{link}",
            }
        return httpx.Response(200, json=body)

    def _post(self, post_id: str, params: httpx.QueryParams) -> httpx.Response:
        if int(post_id) % 10 == 0:
            return httpx.Response(200, json={"data": []})
        age = (self.now - self.published(int(post_id) - 18000000000000000)) // timedelta(hours=1)
        stats: dict[str, Any] = dict.fromkeys(params["metric"].split(","), age)
        stats.update(self.stats.get(post_id, {}))
        data = [
            {"name": name, "period": "lifetime", "values": [{"value": value}]}
            for name, value in stats.items()
            if value is not None
        ]
        return httpx.Response(200, json={"data": data})

    def _account(self, params: httpx.QueryParams) -> httpx.Response:
        data: list[dict[str, Any]] = []
        extra = 0
        if not self.same_every_day and "since" in params:
            extra = datetime.fromtimestamp(int(params["since"]), UTC).day
        for name in params["metric"].split(","):
            if name == "followers_count":
                if self.followers is not None:
                    data.append({"name": name, "total_value": {"value": self.followers}})
            elif name == "follower_demographics":
                results = [{"dimension_values": ["A"], "value": 300}]
                parts = [{"dimension_keys": [params["breakdown"]], "results": results}]
                data.append({"name": name, "total_value": {"breakdowns": parts}})
            elif name == "views":
                day = datetime.fromtimestamp(int(params["since"]), UTC)
                values = [
                    {
                        "value": 70 + extra,
                        "end_time": f"{day + timedelta(days=n):%Y-%m-%dT%H:%M:%S}+0000",
                    }
                    for n in (-1, 0)  # like the live API, also the day before
                ]
                data.append({"name": name, "values": values})
            elif name == "clicks":
                links = [{"value": 3, "link_url": "https://example.com/a"}]
                data.append({"name": name, "link_total_values": links})
            else:
                data.append({"name": name, "total_value": {"value": 5 + extra}})
        return httpx.Response(200, json={"data": data})

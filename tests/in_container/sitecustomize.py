"""Python runs this at every start in the container of the tests. It replaces the connection to
Threads with the simulated account, so nothing leaves the computer."""

import sys
from datetime import UTC, datetime

import httpx

sys.path.insert(0, "/tests")
from fake_threads import FakeThreads


def simulated(*_: object, **__: object) -> httpx.MockTransport:
    api = FakeThreads()

    def handle(request: httpx.Request) -> httpx.Response:
        api.now = datetime.now(UTC)
        return api.handle(request)

    return httpx.MockTransport(handle)


httpx.HTTPTransport = simulated  # type: ignore[misc, assignment]

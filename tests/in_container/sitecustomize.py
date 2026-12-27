"""Python runs this at every start in the container of the tests. It replaces the connections to
Threads, Telegram, the mail server and the heartbeat service, so nothing leaves the computer.

The file `simulation` in the private folder says what goes wrong: `no network`, `expired` or
`slow`. What would be sent is added to the file `sent`.
"""

import smtplib
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx

sys.path.insert(0, "/tests")
from fake_threads import HEARTBEAT_HOST, TELEGRAM_HOST, FakeThreads

DATA = Path("/data")


def problem() -> str:
    file = DATA / "simulation"
    return file.read_text() if file.exists() else ""


def sent(what: str) -> None:
    with (DATA / "sent").open("a") as file:
        file.write(f"{what}\n")


def simulated(*_: object, **__: object) -> httpx.MockTransport:
    api = FakeThreads()

    def handle(request: httpx.Request) -> httpx.Response:
        api.now = datetime.now(UTC)
        if problem() == "no network":
            raise httpx.ConnectError("no network")
        if request.url.host == HEARTBEAT_HOST:
            sent("heartbeat")
            return httpx.Response(200)
        if request.url.host == TELEGRAM_HOST:
            answer = api.handle(request)
            for text in api.telegrams:
                sent(f"telegram: {text}")
            api.telegrams = []
            return answer
        api.tokens = set() if problem() == "expired" else api.tokens
        api.token_issued, api.token_ends = api.now.replace(year=2020), api.now.replace(year=2099)
        if problem() == "slow" and request.url.path.endswith("/insights"):
            time.sleep(0.5)
        return api.handle(request)

    return httpx.MockTransport(handle)


class SimulatedMail(smtplib.SMTP):
    def __init__(self, *_: Any, **__: Any) -> None:
        if problem() == "no network":
            raise OSError("no network")

    def __enter__(self) -> "SimulatedMail":
        return self

    def __exit__(self, *_: object) -> None:
        pass

    def login(self, *_: Any, **__: Any) -> Any:
        pass

    def send_message(self, msg: Any, *_: Any, **__: Any) -> Any:
        sent(f"mail: {msg['Subject']}: {msg.get_content()}")


httpx.HTTPTransport = simulated  # type: ignore[misc, assignment]
smtplib.SMTP_SSL = smtplib.SMTP = SimulatedMail  # type: ignore[misc, assignment]

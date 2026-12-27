"""Tells you about problems: once when one starts, once a day while it lasts, and when it ends.

- Every problem is written to `logs/alerts.log`, and `status` shows those that are open.
- With `telegram_chat` or `alert_email` in the settings, they are also sent there.
- With `heartbeat_url`, an outside service is asked every hour while all is well. It alerts you
  when that stops: the Mac is off, Docker has stopped, or a problem could not be sent.

No message contains a stat, the token or the name of the account.
"""

from __future__ import annotations

import json
import re
import smtplib
import ssl
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from email.message import EmailMessage
from typing import Any

import certifi
import httpx
from pydantic import SecretStr

from .home import Home, Settings, SetupError, write_safely
from .runs import to_json

REMIND_EVERY = timedelta(days=1)


@dataclass(frozen=True)
class Finding:
    """The result of one check."""

    check: str
    passed: bool | None
    """None when it could not be checked now. A problem that is open then stays open."""
    text: str = ""
    """What is wrong and what to do, without private values."""
    details: dict[str, Any] = field(default_factory=dict)
    """More for the web page of Dagster, which only answers on this computer."""


@dataclass
class Problem:
    text: str
    since: datetime
    sent_at: datetime | None = None
    ended_at: datetime | None = None
    """Set when it is over, until that was sent as well."""


def load(home: Home) -> dict[str, Problem]:
    """The problems that are open, by check."""
    try:
        saved = json.loads(home.alerts_file.read_text("utf-8"))
        return {
            check: Problem(
                problem["text"],
                datetime.fromisoformat(problem["since"]),
                _moment(problem["sent_at"]),
                _moment(problem["ended_at"]),
            )
            for check, problem in saved.items()
        }
    except (OSError, ValueError, TypeError, AttributeError, KeyError):
        return {}


def _moment(saved: str | None) -> datetime | None:
    return datetime.fromisoformat(saved) if saved else None


def report(
    home: Home,
    settings: Settings,
    findings: Iterable[Finding],
    now: datetime,
    http_transport: httpx.BaseTransport | None = None,
) -> bool:
    """Send what is new. True when no open problem is still untold."""
    problems = load(home)
    for finding in findings:
        known = problems.get(finding.check)
        if finding.passed is False:
            if known is None or known.ended_at:
                # One that comes back before its end was sent goes on as the same problem.
                since, sent_at = (known.since, known.sent_at) if known else (now, None)
                problems[finding.check] = Problem(finding.text, since, sent_at)
                _log(home, now, f"PROBLEM {finding.check}: {finding.text}")
            else:
                known.text = finding.text
        elif finding.passed and known and not known.ended_at:
            _log(home, now, f"OVER {finding.check}")
            if known.sent_at:
                known.ended_at = now
            else:
                del problems[finding.check]

    def is_due(problem: Problem) -> bool:
        return problem.sent_at is None or now - problem.sent_at >= REMIND_EVERY

    is_open = {check: p for check, p in problems.items() if not p.ended_at}
    over = [check for check, p in problems.items() if p.ended_at]
    if over or any(map(is_due, is_open.values())):
        subject, body = _subject(is_open), _body(settings, is_open, over)
        results = send(home, settings, subject, body, http_transport)
        for destination, error in results.items():
            if error:
                _log(home, now, f"Not sent by {destination}: {error}")
        if None in results.values():  # one of them is enough
            for problem in is_open.values():
                problem.sent_at = now
            for check in over:
                del problems[check]
    write_safely(
        home.alerts_file, to_json({check: vars(problem) for check, problem in problems.items()})
    )
    return all(problem.sent_at for problem in is_open.values())


def _subject(is_open: dict[str, Problem]) -> str:
    number = len(is_open)
    if not number:
        return "Threads pipeline: all is well again"
    return f"Threads pipeline: {number} problem{'s' if number > 1 else ''}"


def _body(settings: Settings, is_open: dict[str, Problem], over: list[str]) -> str:
    lines = [
        f"- {problem.text} (since {problem.since.astimezone(settings.zone):%B %d, %H:%M})"
        for problem in is_open.values()
    ]
    if over:
        lines += ["", f"Over: {', '.join(check.replace('_', ' ') for check in over)}"]
    lines += ["", f"The runs, on the Mac: http://127.0.0.1:{settings.web_port}"]
    return "\n".join(lines).strip() + "\n"


def send(
    home: Home,
    settings: Settings,
    subject: str,
    body: str,
    http_transport: httpx.BaseTransport | None = None,
) -> dict[str, str | None]:
    """Send a message to every destination that was chosen. Each has None, or what went wrong."""
    results: dict[str, str | None] = {}
    if settings.telegram_chat:
        try:
            token = home.secret(home.telegram_token_file)
            message = {"chat_id": settings.telegram_chat, "text": f"{subject}\n\n{body}"}
            ask_telegram(token, "sendMessage", message, http_transport)
            results["Telegram"] = None
        except (httpx.HTTPError, TelegramError, SetupError) as err:
            results["Telegram"] = _reason(err)
    if settings.alert_email:
        try:
            send_mail(home, settings, subject, body)
            results["email"] = None
        except (OSError, smtplib.SMTPException, SetupError) as err:
            results["email"] = _reason(err)
    return results


def _reason(err: Exception) -> str:
    """Other messages could contain an address or a token."""
    return str(err) if isinstance(err, TelegramError) else type(err).__name__


class TelegramError(Exception):
    """Telegram refused a request. The message holds only the number of the error."""


class _TelegramTransport(httpx.BaseTransport):
    """Adds the token below httpx's own logging and errors, because it is part of the address."""

    def __init__(self, token: SecretStr, inner: httpx.BaseTransport | None) -> None:
        self._token = token
        self._inner = inner if inner is not None else httpx.HTTPTransport()

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        path = f"/bot{self._token.get_secret_value()}{request.url.path}"
        url = request.url.copy_with(path=path)
        content = request.read()
        return self._inner.handle_request(
            httpx.Request(request.method, url, headers=request.headers, content=content)
        )

    def close(self) -> None:
        self._inner.close()


def ask_telegram(
    token: SecretStr,
    method: str,
    values: dict[str, Any],
    http_transport: httpx.BaseTransport | None = None,
) -> Any:
    """Use one method of the Telegram Bot API, and return its result."""
    if not re.fullmatch(r"[0-9]+:[A-Za-z0-9_-]+", token.get_secret_value()):
        raise TelegramError("the token of the bot does not look like 123456:ABC")
    with httpx.Client(transport=_TelegramTransport(token, http_transport), timeout=20) as client:
        response = client.post(f"https://api.telegram.org/{method}", json=values)
    try:
        answer = response.json()
    except ValueError:
        answer = {}
    if not response.is_success or answer.get("ok") is not True:
        raise TelegramError(f"Telegram answered with error {response.status_code}")
    return answer.get("result")


def bot_name(token: SecretStr, http_transport: httpx.BaseTransport | None = None) -> str:
    return str(ask_telegram(token, "getMe", {}, http_transport)["username"])


def find_chat(
    token: SecretStr, http_transport: httpx.BaseTransport | None = None
) -> tuple[str, str] | None:
    """Wait up to three minutes for a message to the bot. The number and name of who sent it.

    A message of the last 24 hours also counts, because Telegram keeps it that long.
    """
    values = {"timeout": 10}  # Telegram answers as soon as there is a message
    for _ in range(18):
        updates = ask_telegram(token, "getUpdates", values, http_transport)
        for update in reversed(updates):
            chat = update.get("message", {}).get("chat", {})
            if chat.get("type") == "private":
                return str(chat["id"]), str(chat.get("first_name") or chat["id"])
        if updates:
            values["offset"] = updates[-1]["update_id"] + 1
    return None


def send_mail(home: Home, settings: Settings, subject: str, body: str) -> None:
    message = EmailMessage()
    message["Subject"] = subject
    message["To"] = settings.alert_email
    user = settings.mail_user or settings.alert_email
    message["From"] = user if "@" in user else settings.alert_email
    message.set_content(body)
    password = home.secret(home.mail_password_file)
    encryption = ssl.create_default_context(cafile=certifi.where())
    where = settings.mail_server, settings.mail_port
    server: smtplib.SMTP
    if settings.mail_port == 465:
        server = smtplib.SMTP_SSL(*where, timeout=30, context=encryption)
    else:
        server = smtplib.SMTP(*where, timeout=30)
    with server:
        if settings.mail_port != 465:
            server.starttls(context=encryption)  # raises when the server has no encryption
        server.login(user, password.get_secret_value())
        server.send_message(message)


def send_heartbeat(settings: Settings, http_transport: httpx.BaseTransport | None = None) -> bool:
    """Only the address is asked. Nothing else is sent."""
    if not settings.heartbeat_url:
        return False
    try:
        transport = http_transport or httpx.HTTPTransport()
        with httpx.Client(transport=transport, timeout=20) as client:
            return client.get(settings.heartbeat_url).is_success
    except httpx.HTTPError:
        return False


def _log(home: Home, now: datetime, line: str) -> None:
    with (home.logs / "alerts.log").open("a", encoding="utf-8") as file:
        file.write(f"{now.isoformat(timespec='seconds')} {line}\n")

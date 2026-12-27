"""Checks the token and renews it. A token that works is never lost.

A renewal goes in this order, so that a stop at any point can be continued by the next check:

1. Threads gives a new token, which is saved in `secrets/token.new`.
2. The new token has to work and belong to the same account. If not, it is removed.
3. The old token goes to `secrets/token.previous`, and the new one takes its place.
4. After a day without a problem, the old one is removed. Until then, it is the way back.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager, suppress
from dataclasses import dataclass
from datetime import datetime, timedelta

import httpx
from pydantic import SecretStr
from threads_analytics import (
    AuthenticationError,
    NetworkError,
    RateLimitError,
    ServerError,
    ThreadsClient,
    ThreadsError,
    TokenError,
    TokenInfo,
)

from .home import Home, Settings, SetupError, write_safely
from .recorder import AlreadyRunningError, WrongAccountError, only_one, open_account
from .runs import to_json

RENEW_BEFORE = timedelta(days=30)
TRY_EVERY = timedelta(days=1)
KEEP_PREVIOUS = timedelta(days=1)
PASSES_BY_ITSELF = (NetworkError, RateLimitError, ServerError, AlreadyRunningError)
"""Problems that say nothing about the token."""
REJECTED = (AuthenticationError, TokenError, WrongAccountError)


class RenewalError(SetupError):
    """The token was not renewed. The one in use stays."""


@dataclass
class TokenState:
    """What the last check found. Saved without the token."""

    checked_at: datetime | None = None
    expires_at: datetime | None = None
    access_ends_at: datetime | None = None
    """When the permissions end. For a private profile, only you can extend them."""
    renewed_at: datetime | None = None
    tried_at: datetime | None = None
    failed: str | None = None
    """Why the last renewal did not work."""

    @classmethod
    def load(cls, home: Home) -> TokenState:
        try:
            saved = json.loads(home.token_state_file.read_text("utf-8"))
            failed = saved.pop("failed")
            moments = {
                name: datetime.fromisoformat(value) for name, value in saved.items() if value
            }
            return cls(**moments, failed=failed)
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            return cls()

    def save(self, home: Home) -> None:
        write_safely(home.token_state_file, to_json(vars(self)))


@dataclass(frozen=True)
class Tokens:
    """The token of a private folder, and how to reach Threads with it."""

    home: Home
    settings: Settings
    clock: Callable[[], datetime]
    http_transport: httpx.BaseTransport | None = None
    sleep: Callable[[float], None] = time.sleep

    def check(self) -> TokenState:
        """Ask Threads about the token, and renew it when that is on and due.

        Raises one of REJECTED when no token works, and another ThreadsError when Threads
        can't be asked now.
        """
        if self.home.new_token_file.exists():
            with suppress(RenewalError, *PASSES_BY_ITSELF), self._no_reading():
                self._finish(TokenState.load(self.home))
        state = TokenState.load(self.home)
        try:
            self._ask(self.home.token(), state)
        except REJECTED:
            if not self.home.previous_token_file.exists():
                raise
            self._go_back(state)
        now = self.clock()
        if self.settings.renew_token and _is_due(state, now):
            # Saved in `failed`, which becomes an alert. The token still works.
            with suppress(RenewalError, *PASSES_BY_ITSELF):
                self.renew()
            state = TokenState.load(self.home)
        elif state.renewed_at and now - state.renewed_at >= KEEP_PREVIOUS:
            self.home.previous_token_file.unlink(missing_ok=True)
        return state

    def renew(self) -> TokenState:
        """Replace the token by one that is valid for another 60 days."""
        with self._no_reading():
            state = TokenState.load(self.home)
            try:
                if not self.home.new_token_file.exists():
                    with self._client(self.home.token()) as client:
                        _refuse_too_early(client.token_info(), self.clock())
                        renewed = client.refresh_token()
                    # At once, because Threads may not give it again.
                    write_safely(self.home.new_token_file, renewed.token.get_secret_value())
                self._finish(state)
            except PASSES_BY_ITSELF:
                raise  # tried again at the next check
            except (ThreadsError, SetupError) as err:
                reason = str(err) if isinstance(err, RenewalError) else type(err).__name__
                state.tried_at, state.failed = self.clock(), reason
                state.save(self.home)
                raise RenewalError(f"The token was not renewed: {reason}") from None
            return state

    def _finish(self, state: TokenState) -> None:
        """Use the token in `token.new` if it works. Also continues after a stop."""
        if not self.home.new_token_file.exists():
            return  # another program finished it
        new, old = self.home.secret(self.home.new_token_file), self.home.token()
        if new != old:
            try:
                self._ask(new, state)
            except REJECTED:
                self.home.new_token_file.unlink()
                state.tried_at, state.failed = self.clock(), "the new token does not work"
                state.save(self.home)
                raise RenewalError(state.failed) from None
            write_safely(self.home.previous_token_file, old.get_secret_value())
            write_safely(self.home.token_file, new.get_secret_value())
        else:
            self._ask(new, state)
        state.renewed_at = state.tried_at = self.clock()
        state.failed = None
        state.save(self.home)
        self.home.new_token_file.unlink()

    def _go_back(self, state: TokenState) -> None:
        """Use the token from before the renewal again. Raises when that does not work either."""
        previous = self.home.secret(self.home.previous_token_file)
        self._ask(previous, state)
        write_safely(self.home.token_file, previous.get_secret_value())
        self.home.previous_token_file.unlink()
        state.renewed_at, state.tried_at = None, self.clock()
        state.failed = "the renewed token stopped working, so the one before is used again"
        state.save(self.home)

    def _ask(self, token: SecretStr, state: TokenState) -> None:
        with self._client(token) as client:
            try:
                info = client.token_info()
            except AuthenticationError:
                raise
            except ThreadsError:
                return  # it works, so only its end date stays as it was
        if not info.is_valid:
            raise TokenError("Threads says that the token is not valid.")
        state.checked_at = self.clock()
        state.expires_at = info.expires_at
        state.access_ends_at = info.data_access_expires_at
        state.save(self.home)

    @contextmanager
    def _client(self, token: SecretStr) -> Iterator[ThreadsClient]:
        """Raises WrongAccountError when the token belongs to another account."""
        with open_account(
            self.home, self.settings, self.clock, self.http_transport, self.sleep, token
        ) as (client, _):
            yield client

    def _no_reading(self) -> AbstractContextManager[None]:
        return only_one(self.home, wait=600, sleep=self.sleep)


def _is_due(state: TokenState, now: datetime) -> bool:
    if state.expires_at is None or not now < state.expires_at <= now + RENEW_BEFORE:
        return False
    return state.tried_at is None or now - state.tried_at >= TRY_EVERY


def _refuse_too_early(info: TokenInfo, now: datetime) -> None:
    if info.is_short_lived:
        raise RenewalError("it is a token of an hour or two, not of 60 days")
    if info.refreshable_from and info.refreshable_from > now:
        raise RenewalError("Threads renews a token once it is 24 hours old")

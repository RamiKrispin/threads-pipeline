"""Checking and renewing the token. Only the simulated account is asked."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pytest
from conftest import Command
from fake_threads import TOKEN, FakeThreads, error

from threads_pipeline import tokens as tokens_module
from threads_pipeline.home import Home, write_safely
from threads_pipeline.tokens import RenewalError, Tokens, TokenState

RENEWED = str(FakeThreads().renewed)


def tokens(home: Home, api: FakeThreads, *, renew: bool = True) -> Tokens:
    text = home.settings_file.read_text()
    home.settings_file.write_text(
        text.replace("renew_token = false", f"renew_token = {str(renew).lower()}")
    )
    return Tokens(home, home.settings(), api.clock, api.http, lambda _: None)


def in_use(home: Home) -> str:
    return home.token().get_secret_value()


def renewals(api: FakeThreads) -> int:
    return sum(r.url.path.endswith("/refresh_access_token") for r in api.requests)


def test_a_check_saves_the_end_date_but_not_the_token(home: Home, api: FakeThreads) -> None:
    assert tokens(home, api).check().expires_at == api.token_ends
    assert TokenState.load(home).expires_at == api.token_ends
    assert TOKEN not in home.token_state_file.read_text()
    assert renewals(api) == 0  # 60 days left


def test_renewal_is_off_until_it_is_turned_on(home: Home, api: FakeThreads) -> None:
    assert home.settings().renew_token is False
    api.token_ends = api.now + timedelta(days=5)
    tokens(home, api, renew=False).check()
    assert renewals(api) == 0


def test_the_token_is_renewed_and_the_old_one_is_kept_for_a_day(
    home: Home, api: FakeThreads
) -> None:
    api.token_ends = api.now + timedelta(days=30)
    state = tokens(home, api).check()
    assert in_use(home) == RENEWED
    assert home.previous_token_file.read_text() == TOKEN
    assert state.expires_at == api.now + timedelta(days=60)
    assert not home.new_token_file.exists()
    for file in (home.token_file, home.previous_token_file):
        assert file.stat().st_mode & 0o777 == 0o600
    api.now += timedelta(hours=25)
    tokens(home, api).check()
    assert not home.previous_token_file.exists()
    assert renewals(api) == 1


def test_a_refused_renewal_keeps_the_token_and_waits_a_day(home: Home, api: FakeThreads) -> None:
    api.token_ends = api.now + timedelta(days=20)
    api.renewed = None
    assert tokens(home, api).check().failed == "InvalidRequestError"
    tokens(home, api).check()
    assert in_use(home) == TOKEN
    assert renewals(api) == 1
    api.renewed = RENEWED
    api.now += timedelta(days=1)
    assert tokens(home, api).check().failed is None
    assert in_use(home) == RENEWED


def test_a_problem_that_passes_is_no_failed_renewal(home: Home, api: FakeThreads) -> None:
    api.token_ends = api.now + timedelta(days=20)
    api.failures["/refresh_access_token"] = error(500, 2)
    assert tokens(home, api).check().failed is None
    api.failures = {}
    tokens(home, api).check()
    assert in_use(home) == RENEWED


@pytest.mark.parametrize("problem", ["does not work", "another account"])
def test_a_new_token_that_is_wrong_is_not_used(
    problem: str, home: Home, api: FakeThreads, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_safely(home.new_token_file, RENEWED)
    if problem == "another account":
        api.tokens.add(RENEWED)
        handle = api.handle

        def other(request):  # type: ignore[no-untyped-def]
            api.account = "999" if request.url.params["access_token"] == RENEWED else "100"
            return handle(request)

        monkeypatch.setattr(api, "handle", other)
    assert tokens(home, api).check().failed == "the new token does not work"
    assert in_use(home) == TOKEN
    assert not home.new_token_file.exists()


@pytest.mark.parametrize("stop_before", ["token.new", "token.previous", "token", "token.json"])
def test_a_stop_during_a_renewal_never_loses_the_token(
    stop_before: str, home: Home, api: FakeThreads, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The power fails just before each file is written. The next check goes on."""
    api.token_ends = api.now + timedelta(days=20)

    def write(path: Path, text: str) -> None:
        if path.name == stop_before:
            raise KeyboardInterrupt
        write_safely(path, text)

    with monkeypatch.context() as power, pytest.raises(KeyboardInterrupt):
        power.setattr(tokens_module, "write_safely", write)
        tokens(home, api).renew()
    assert in_use(home) in api.tokens
    api.token_issued, api.token_ends = api.now - timedelta(days=40), api.now + timedelta(days=20)
    tokens(home, api).check()
    assert in_use(home) == RENEWED
    assert not home.new_token_file.exists()
    assert tokens(home, api).check().failed is None


def test_a_renewed_token_that_stops_working_is_replaced_by_the_old_one(
    home: Home, api: FakeThreads
) -> None:
    tokens(home, api).renew()
    api.tokens.remove(RENEWED)
    state = tokens(home, api).check()
    assert in_use(home) == TOKEN
    assert state.failed and "used again" in state.failed


@pytest.mark.parametrize("problem", ["too new", "of an hour"])
def test_threads_is_not_asked_to_renew_too_early(
    problem: str, home: Home, api: FakeThreads
) -> None:
    api.token_issued = api.now - timedelta(hours=1)
    if problem == "of an hour":
        api.token_ends = api.now + timedelta(hours=1)
    with pytest.raises(RenewalError):
        tokens(home, api).renew()
    assert renewals(api) == 0


def test_the_commands(
    run: Command, home: Home, api: FakeThreads, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run("token", "check") == 0
    assert run("token", "renew") == 0
    assert in_use(home) == RENEWED
    api.tokens = set()
    assert run("token", "check") == 1
    shown = "".join(capsys.readouterr())
    assert "It ends on 2026-04-30" in shown
    assert RENEWED[:12] not in shown
    assert TOKEN[:12] not in shown


def test_a_new_token_by_hand_forgets_the_renewal(home: Home, api: FakeThreads) -> None:
    write_safely(home.new_token_file, "old")
    tokens(home, api, renew=False)
    home.save_token(home.token())
    assert not home.new_token_file.exists()

"""Moves the recording from the macOS schedule to Dagster and back, without a gap.

The new one is started and proven to work before the old one is turned off. Both look in the same
folder for the reading of the day, so running side by side for some minutes does no harm.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from . import loader, schedule
from .database import Database
from .home import Home, SetupError
from .new_posts import State
from .recorder import only_one
from .runs import has_reading_of_the_day

WAIT = 15 * 60
"""Seconds that Dagster gets to take its first readings. A daily reading takes a few minutes."""


def to_dagster(
    home: Home,
    database: Database,
    *,
    clock: Callable[[], datetime],
    sleep: Callable[[float], None],
    say: Callable[[str], None],
) -> None:
    if not home.settings().account_id:
        raise SetupError("No account is confirmed yet. Run: threads-pipeline setup")
    home.token()
    started = clock()
    database.start_dagster()
    say("The containers run. Waiting until Dagster has read Threads and loaded the readings.")
    for left in range(WAIT, -1, -5):
        missing = _not_proven(home, database, started, clock())
        if missing is None:
            break
        if not left:
            raise SetupError(
                f"Dagster did not prove that it works: {missing}. Nothing was switched: the "
                f"macOS schedule is still {'on' if schedule.is_on() else 'off'}. "
                f"See http://127.0.0.1:{database.web_port}, then run this again. "
                "To stop Dagster, run: dagster off"
            )
        sleep(5)
    # Not in the middle of a reading, which would be cut off.
    with only_one(home, wait=WAIT, sleep=sleep):
        schedule.turn_off()


def _not_proven(home: Home, database: Database, started: datetime, now: datetime) -> str | None:
    searched_at = State.load(home).searched_at
    if searched_at is None or searched_at < started:
        return "it has not read Threads yet"
    if not has_reading_of_the_day(home.raw, now, home.settings()):
        return "there is no complete reading of the day"
    with database.connect() as connection:
        if waiting := loader.status(connection, home).not_loaded:
            return f"{waiting} readings are not in the database"
    return None


def to_macos(home: Home, database: Database) -> None:
    schedule.turn_on(home, home.settings())
    database.stop_dagster()

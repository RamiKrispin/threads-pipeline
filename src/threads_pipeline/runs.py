"""Saved readings: where each one is, whether it is complete, and when the next is due.

A reading is a folder with three files:

- `responses.jsonl`: every answer from Threads, saved as it arrives
- `readings.json`: the same stats as rows, for loading into a database
- `run.json`: what was read, what failed and the checksums. It is written last

The folder is called `<run>.partial` until all three are saved.
"""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import sys
from collections.abc import Container, Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta, tzinfo
from importlib.metadata import distribution, version
from pathlib import Path
from typing import Any

from .home import Settings, sync_folder, write_safely

MAX_ATTEMPTS = 3
"""Incomplete readings per day before waiting for the next day."""
OVERDUE_AFTER = timedelta(hours=26)
_TIME_FORMAT = "%Y%m%dT%H%M%SZ"


@dataclass(frozen=True)
class Run:
    """A finished reading, complete or not."""

    folder: Path
    started_at: datetime
    complete: bool
    info: dict[str, Any]


class RunWriter:
    """Saves one reading."""

    def __init__(self, raw: Path, started_at: datetime, *, by_day: bool = False) -> None:
        self.run_id = f"{started_at.astimezone(UTC).strftime(_TIME_FORMAT)}-{secrets.token_hex(3)}"
        folder = "%Y/%m/%d" if by_day else "%Y/%m"
        self.final = raw / started_at.astimezone(UTC).strftime(folder) / self.run_id
        self.partial = self.final.with_name(f"{self.run_id}.partial")
        self.partial.mkdir(mode=0o700, parents=True)
        self._responses = (self.partial / "responses.jsonl").open("x", encoding="utf-8")

    def add_response(self, response: dict[str, Any]) -> None:
        self._responses.write(to_json(response) + "\n")
        self._responses.flush()
        os.fsync(self._responses.fileno())

    def finish(self, readings: dict[str, Any], info: dict[str, Any]) -> Path:
        self.close()
        write_safely(self.partial / "readings.json", to_json(readings))
        checksums = {
            name: hashlib.sha256((self.partial / name).read_bytes()).hexdigest()
            for name in ("responses.jsonl", "readings.json")
        }
        write_safely(self.partial / "run.json", to_json({**info, "sha256": checksums}))
        self.partial.rename(self.final)
        sync_folder(self.final.parent)
        return self.final

    def close(self) -> None:
        self._responses.close()


def to_json(value: Any) -> str:
    def convert(item: Any) -> str:
        if isinstance(item, datetime | date):
            return item.isoformat()
        raise TypeError(f"{type(item).__name__} can't be saved")

    return json.dumps(value, default=convert, ensure_ascii=False, separators=(",", ":"))


def finished_runs(
    raw: Path, since: datetime | None = None, *, by_day: bool = False, skip: Container[str] = ()
) -> Iterator[Run]:
    """Finished readings, oldest first, without those named in `skip`."""
    for folder in sorted(raw.glob(_folders(by_day)), key=lambda path: path.name):
        if folder.suffix == ".partial" or folder.name in skip:
            continue
        if not (folder / "run.json").is_file():
            continue
        started_at = _started_at(folder)
        if since is not None and started_at < since:
            continue
        info = json.loads((folder / "run.json").read_text("utf-8"))
        yield Run(folder, started_at, info["complete"] is True, info)


def _folders(by_day: bool) -> str:
    return "*/*/*/*" if by_day else "*/*/*"


def interrupted_runs(raw: Path, *, by_day: bool = False) -> list[Path]:
    """Readings that stopped halfway. What they read is still in responses.jsonl."""
    return sorted(raw.glob(f"{_folders(by_day)}.partial"))


def _started_at(folder: Path) -> datetime:
    return datetime.strptime(folder.name.split("-")[0], _TIME_FORMAT).replace(tzinfo=UTC)


def last_slot(now: datetime, settings: Settings) -> datetime:
    """The most recent moment a daily reading was due."""
    today = now.astimezone(settings.zone).date()
    slot = slot_on(today, settings.daily_at, settings.zone)
    if slot > now:
        slot = slot_on(today - timedelta(days=1), settings.daily_at, settings.zone)
    return slot


def slot_on(day: date, at: time, zone: tzinfo | None) -> datetime:
    local = datetime.combine(day, at, zone)
    return local.astimezone(UTC)  # without a zone, this uses the computer's


def is_due(raw: Path, now: datetime, settings: Settings) -> bool:
    """True when the last daily reading is still missing and trying again makes sense."""
    since = last_slot(now, settings)
    runs = list(finished_runs(raw, since))
    return not any(run.complete for run in runs) and len(runs) < MAX_ATTEMPTS


def has_reading_of_the_day(raw: Path, now: datetime, settings: Settings) -> bool:
    return any(run.complete for run in finished_runs(raw, last_slot(now, settings)))


def missed_days(raw: Path, now: datetime, settings: Settings) -> list[date]:
    """Days without a complete reading, from the first one until the last that is over."""
    complete = [run.started_at for run in finished_runs(raw) if run.complete]
    if not complete:
        return []
    recorded = {_day_of(started_at, settings) for started_at in complete}
    day, today = min(recorded), _day_of(now, settings)
    missed = []
    while day < today:
        if day not in recorded:
            missed.append(day)
        day += timedelta(days=1)
    return missed


def _day_of(moment: datetime, settings: Settings) -> date:
    return last_slot(moment, settings).astimezone(settings.zone).date()


def versions() -> dict[str, str | None]:
    """The exact code that is running."""
    origin = json.loads(distribution("threads-analytics").read_text("direct_url.json") or "{}")
    commit = Path(sys.prefix) / "COMMIT"
    return {
        "pipeline": version("threads-pipeline"),
        "pipeline_commit": commit.read_text("utf-8").strip() if commit.is_file() else None,
        "sdk": version("threads-analytics"),
        "sdk_commit": origin.get("vcs_info", {}).get("commit_id"),
    }

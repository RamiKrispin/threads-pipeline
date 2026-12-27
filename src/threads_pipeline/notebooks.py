"""Imports the readings that the ThreadLens notebooks saved as CSV files.

The files are copied to `imports/<run>/` in the private folder together with `readings.json` and
`run.json`, the same as a reading of the recorder. The database can then be rebuilt without them.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
from collections.abc import Iterator
from datetime import UTC, date, datetime, time, tzinfo
from pathlib import Path
from typing import Any

from threads_analytics.names import COUNTRIES, GENDERS

from .home import Home, Settings, SetupError, sync_folder, write_safely
from .rows import POST_METRICS
from .runs import Run, to_json, versions

NOTEBOOK_FOLDER = Path("~/.threadlens")
FILES = {
    "post_readings.csv": {
        "account_id",
        "post_id",
        "root_id",
        "published",
        "read_at",
        *POST_METRICS,
    },
    "followers.csv": {"account_id", "date", "followers"},
    "demographics.csv": {"account_id", "date", "group", "followers", "share %", "breakdown"},
}
"""The files and the columns they need."""
_CODES = {
    "country": {name: code for code, name in COUNTRIES.items()},
    "gender": {name: code for code, name in GENDERS.items()},
}
"""The notebooks saved names, but Meta and the recorder use codes."""


def imported_runs(home: Home) -> Iterator[Run]:
    for folder in sorted(home.imports.glob("*")):
        if (folder / "run.json").is_file():
            info = json.loads((folder / "run.json").read_text("utf-8"))
            yield Run(folder, datetime.fromisoformat(info["started_at"]), True, info)


def import_notebooks(home: Home, settings: Settings, source: Path, now: datetime) -> Path | None:
    """Copy the notebook files into the private folder. None when these were imported before."""
    if not settings.account_id:
        raise SetupError("No account is confirmed yet. Run: threads-pipeline setup")
    source = source.expanduser()
    contents = {name: (source / name).read_bytes() for name in FILES if (source / name).is_file()}
    if not contents:
        raise SetupError(f"There are no readings of the notebooks in {source}.")
    checksums = {name: hashlib.sha256(content).hexdigest() for name, content in contents.items()}
    whole = hashlib.sha256(json.dumps(checksums, sort_keys=True).encode()).hexdigest()
    run_id = f"notebooks-{whole[:12]}"
    final = home.imports / run_id
    if final.exists():
        return None
    tables = {name: _table(name, content) for name, content in contents.items()}
    readings = {
        "format": 1,
        "run_id": run_id,
        "account_id": settings.account_id,
        **_readings(tables, settings.account_id, settings.zone),
    }
    text = to_json(readings)
    checksums["readings.json"] = hashlib.sha256(text.encode()).hexdigest()
    info = {
        "format": 1,
        "run_id": run_id,
        "source": "notebooks",
        "account_id": settings.account_id,
        "started_at": now,
        "finished_at": now,
        "complete": True,
        "failures": [],
        "warnings": [],
        "versions": versions(),
        "sha256": checksums,
    }
    partial = home.imports / f".{run_id}.partial"
    partial.mkdir(mode=0o700, parents=True, exist_ok=True)
    for name, content in contents.items():
        write_safely(partial / name, content.decode("utf-8"))
    write_safely(partial / "readings.json", text)
    write_safely(partial / "run.json", to_json(info))
    partial.rename(final)
    sync_folder(home.imports)
    return final


def _table(name: str, content: bytes) -> list[dict[str, str]]:
    reader = csv.DictReader(io.StringIO(content.decode("utf-8"), newline=""))
    if missing := FILES[name] - set(reader.fieldnames or ()):
        raise SetupError(f"{name} has no column {', '.join(sorted(missing))}. Nothing was saved.")
    return list(reader)


def _readings(
    tables: dict[str, list[dict[str, str]]], account_id: str, zone: tzinfo | None
) -> dict[str, list[dict[str, Any]]]:
    """The rows as the recorder writes them. Values that are wrong stay as they are, so that
    loading sets them aside. Rows of other accounts are left out."""
    mine = {
        name: [row for row in table if row["account_id"] == account_id]
        for name, table in tables.items()
    }
    result: dict[str, list[dict[str, Any]]] = {
        name: []
        for name in (
            "posts",
            "post_readings",
            "account_days",
            "account_views_by_day",
            "link_clicks",
            "followers",
            "demographic_breakdowns",
            "demographics",
        )
    }
    posts: dict[str, dict[str, Any]] = {}
    for row in mine.get("post_readings.csv", []):
        seen = row["read_at"]
        post = posts.setdefault(
            row["post_id"],
            {
                "account_id": account_id,
                "post_id": row["post_id"],
                "published_at": row["published"],
                "root_id": row["root_id"] if row["root_id"] != row["post_id"] else None,
                "first_seen_at": seen,
                "last_seen_at": seen,
            },
        )
        post["first_seen_at"] = min(post["first_seen_at"], seen)  # all in UTC, same format
        post["last_seen_at"] = max(post["last_seen_at"], seen)
        result["post_readings"].append(
            {
                "account_id": account_id,
                "post_id": row["post_id"],
                "observed_at": seen,
                **_counts(row, POST_METRICS),
            }
        )
    result["posts"] = list(posts.values())
    for row in mine.get("followers.csv", []):
        result["followers"].append(
            {
                "account_id": account_id,
                "observed_at": _noon(row["date"], zone),
                "time_is_exact": False,
                **_counts(row, ("followers",)),
            }
        )
    breakdowns: dict[tuple[str, str], dict[str, Any]] = {}
    for row in mine.get("demographics.csv", []):
        kind, moment = row["breakdown"], _noon(row["date"], zone)
        breakdowns[kind, moment] = {
            "account_id": account_id,
            "breakdown": kind,
            "observed_at": moment,
            "time_is_exact": False,
            "status": "ok",
            "covered_share": None,
        }
        result["demographics"].append(
            {
                "account_id": account_id,
                "observed_at": moment,
                "breakdown": kind,
                "group_code": _CODES.get(kind, {}).get(row["group"], row["group"]),
                "group_name": row["group"],
                "followers": _number(row["followers"]),
                "share": _share(row["share %"]),
            }
        )
    result["demographic_breakdowns"] = list(breakdowns.values())
    return result


def _counts(row: dict[str, str], names: tuple[str, ...]) -> dict[str, Any]:
    counts: dict[str, Any] = {}
    for name in names:
        counts[name] = _number(row[name])
        counts[f"{name}_status"] = "missing" if counts[name] is None else "ok"
    return counts


def _number(text: str) -> int | str | None:
    """An empty cell is a missing value, never zero."""
    if text == "":
        return None
    return int(text) if re.fullmatch(r"[0-9]+", text) else text


def _share(text: str) -> float | str | None:
    if text == "":
        return None
    try:
        return round(float(text) / 100, 6)
    except ValueError:
        return text


def _noon(day: str, zone: tzinfo | None) -> str:
    """The notebooks saved only the day, on the clock of the computer. Noon stands for it."""
    try:
        moment = datetime.combine(date.fromisoformat(day), time(12), zone)
    except ValueError:
        return day
    return moment.astimezone(UTC).isoformat()

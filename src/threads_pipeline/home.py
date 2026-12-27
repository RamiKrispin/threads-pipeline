"""The private folder: settings, token, readings and logs. It is never inside a repository."""

from __future__ import annotations

import json
import os
import re
import sys
import tempfile
import tomllib
from dataclasses import dataclass
from datetime import time, tzinfo
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import SecretStr

HOME_VARIABLE = "THREADS_PIPELINE_HOME"

SETTINGS_TEMPLATE = """\
# Settings of the Threads pipeline. The token is not here: it is in secrets/token.

# The ID of the only account that may be recorded. `threads-pipeline setup` fills it in.
account_id = ""

# When the daily reading is due. If the Mac is off or asleep then, it is taken as soon as possible.
daily_at = "09:00"

# The time zone of daily_at, such as "America/Chicago". Empty means the time zone of this Mac.
time_zone = ""

# Posts are read every day until they are this many days old.
post_days = 30

# Account stats are read again for this many past days, because Meta may revise them.
account_days = 7

# The database answers on this port, only on this computer.
database_port = 55432

# The web page of Dagster answers on this port, only on this computer.
web_port = 55433

# `threads-pipeline alerts setup` fills in the next six. Without Telegram and email, alerts are
# only in logs/alerts.log and in `status`.
# The number of your Telegram chat with your own bot. The bot's token is in secrets/telegram_token.
telegram_chat = ""

# Alerts by email. Empty means none.
alert_email = ""

# The mail server that sends them, and the user that signs in to it. Empty means alert_email.
# The password is in secrets/mail_password.
mail_server = "smtp.gmail.com"
mail_port = 465
mail_user = ""

# An address of an outside service that is asked every hour while all is well. When that stops,
# also because the Mac is off, the service alerts you. Empty means none.
heartbeat_url = ""

# Renew the token by itself, from 30 days before it ends.
renew_token = false
"""


class SetupError(Exception):
    """Something has to be set up or corrected first. The message says what, without the token."""


@dataclass(frozen=True)
class Settings:
    account_id: str
    daily_at: time
    zone: tzinfo | None
    """None means the time zone of the computer."""
    post_days: int
    account_days: int
    database_port: int
    web_port: int
    telegram_chat: str = ""
    alert_email: str = ""
    mail_server: str = "smtp.gmail.com"
    mail_port: int = 465
    mail_user: str = ""
    heartbeat_url: str = ""
    renew_token: bool = False


@dataclass(frozen=True)
class Home:
    root: Path

    @classmethod
    def find(cls, chosen: str | None = None) -> Home:
        """The folder given, else the variable, else the one this copy is installed in."""
        given = chosen or os.environ.get(HOME_VARIABLE)
        installed = Path(sys.prefix).parent  # install.sh leaves a COMMIT file in the app folder
        if given:
            root = Path(given)
        elif Path(sys.prefix).name == "app" and (Path(sys.prefix) / "COMMIT").is_file():
            root = installed
        else:
            raise SetupError(
                "Which private folder? Use the copy that scripts/install.sh installed in it, "
                f"or give the folder with --home or {HOME_VARIABLE}."
            )
        root = root.expanduser().resolve()
        if any((folder / ".git").exists() for folder in (root, *root.parents)):
            raise SetupError(f"The private folder {root} is inside a Git repository. Move it out.")
        return cls(root)

    @property
    def app(self) -> Path:
        return self.root / "app"

    @property
    def settings_file(self) -> Path:
        return self.root / "settings.toml"

    @property
    def token_file(self) -> Path:
        return self.root / "secrets" / "token"

    @property
    def new_token_file(self) -> Path:
        """A renewed token that is not proven to work yet."""
        return self.root / "secrets" / "token.new"

    @property
    def previous_token_file(self) -> Path:
        """The token before the last renewal, kept for a day as a way back."""
        return self.root / "secrets" / "token.previous"

    @property
    def token_state_file(self) -> Path:
        """What is known about the token, without the token."""
        return self.root / "token.json"

    @property
    def telegram_token_file(self) -> Path:
        return self.root / "secrets" / "telegram_token"

    @property
    def mail_password_file(self) -> Path:
        return self.root / "secrets" / "mail_password"

    @property
    def alerts_file(self) -> Path:
        """The problems that are open now."""
        return self.root / "alerts.json"

    @property
    def backups(self) -> Path:
        return self.root / "backups"

    @property
    def raw(self) -> Path:
        return self.root / "raw"

    @property
    def new_posts(self) -> Path:
        """The more frequent readings of new posts. They never count as a reading of the day."""
        return self.root / "new_posts"

    @property
    def new_posts_file(self) -> Path:
        return self.root / "new_posts.json"

    @property
    def source(self) -> Path:
        """The code that install.sh put next to the installed copy, for building the containers."""
        return self.app / "source"

    @property
    def logs(self) -> Path:
        return self.root / "logs"

    @property
    def imports(self) -> Path:
        """Readings that did not come from the recorder."""
        return self.root / "imports"

    @property
    def database_password_file(self) -> Path:
        return self.root / "secrets" / "database_password"

    @property
    def lock_file(self) -> Path:
        return self.root / "recorder.lock"

    def create(self) -> None:
        """Create what is missing. Nothing that exists is replaced."""
        for folder in (
            self.root,
            self.token_file.parent,
            self.raw,
            self.new_posts,
            self.imports,
            self.logs,
            self.backups,
        ):
            folder.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.root.chmod(0o700)
        if not self.settings_file.exists():
            write_safely(self.settings_file, SETTINGS_TEMPLATE)

    def settings(self) -> Settings:
        if not self.settings_file.is_file():
            raise SetupError(f"There is no {self.settings_file}. Run: threads-pipeline setup")
        try:
            return _read_settings(tomllib.loads(self.settings_file.read_text("utf-8")))
        except (ValueError, ZoneInfoNotFoundError) as err:
            raise SetupError(f"{self.settings_file} is not valid: {err}") from None

    def save_account(self, account_id: str) -> None:
        self.change_settings(account_id=account_id)

    def change_settings(self, **values: str) -> None:
        """Change text settings and keep the rest of the file, with its comments."""
        text = self.settings_file.read_text("utf-8")
        for name, value in values.items():
            line = f"{name} = {json.dumps(value, ensure_ascii=False)}"
            escaped = line.replace("\\", "\\\\")
            text, found = re.subn(rf"(?m)^{name}\s*=.*$", escaped, text)
            if found > 1:
                raise SetupError(f"{self.settings_file} has more than one line with {name}.")
            if not found:  # a file from before this setting existed
                text = f"{text.rstrip()}\n\n{line}\n"
        try:
            _read_settings(tomllib.loads(text))
        except (ValueError, ZoneInfoNotFoundError) as err:
            raise SetupError(f"Nothing was changed: {err}") from None
        write_safely(self.settings_file, text)

    def token(self) -> SecretStr:
        return self.secret(self.token_file)

    def secret(self, file: Path) -> SecretStr:
        if not file.is_file():
            raise SetupError(
                f"There is no {file.name} in {file.parent}. Run: threads-pipeline setup"
            )
        if file.stat().st_mode & 0o077:
            raise SetupError(f'Others can read the {file.name}. Run: chmod 600 "{file}"')
        return SecretStr(file.read_text("utf-8").strip())

    def save_token(self, token: SecretStr) -> None:
        """Use this token from now on, and forget what belonged to the one before."""
        for file in (self.new_token_file, self.previous_token_file, self.token_state_file):
            file.unlink(missing_ok=True)
        write_safely(self.token_file, token.get_secret_value())


def _read_settings(values: dict[str, object]) -> Settings:
    known = {
        "account_id",
        "daily_at",
        "time_zone",
        "post_days",
        "account_days",
        "database_port",
        "web_port",
        "telegram_chat",
        "alert_email",
        "mail_server",
        "mail_port",
        "mail_user",
        "heartbeat_url",
        "renew_token",
    }
    unknown = set(values) - known
    if unknown:
        raise ValueError(f"unknown setting {', '.join(sorted(unknown))}")

    def text(name: str, default: str) -> str:
        value = values.get(name, default)
        if not isinstance(value, str):
            raise ValueError(f"{name} must be text in quotes")
        return value

    def number(name: str, default: int, most: int, least: int = 1) -> int:
        value = values.get(name, default)
        if type(value) is not int or not least <= value <= most:
            raise ValueError(f"{name} must be a whole number from {least} to {most}")
        return value

    account_id, daily_at = text("account_id", ""), text("daily_at", "09:00")
    if not re.fullmatch(r"[0-9]*", account_id):
        raise ValueError("account_id must contain digits only")
    if not re.fullmatch(r"([01][0-9]|2[0-3]):[0-5][0-9]", daily_at):
        raise ValueError('daily_at must look like "09:00"')
    zone = text("time_zone", "")
    alert_email, heartbeat_url = text("alert_email", ""), text("heartbeat_url", "")
    telegram_chat = text("telegram_chat", "")
    if not re.fullmatch(r"-?[0-9]*", telegram_chat):
        raise ValueError("telegram_chat must be the number of a chat")
    if alert_email and not re.fullmatch(r"[^@\s,;<>]+@[^@\s,;<>]+", alert_email):
        raise ValueError("alert_email must be one email address")
    if heartbeat_url and not re.fullmatch(r"https://[^/\s]+/\S*", heartbeat_url):
        raise ValueError("heartbeat_url must start with https://")
    renew_token = values.get("renew_token", False)
    if not isinstance(renew_token, bool):
        raise ValueError("renew_token must be true or false")
    return Settings(
        account_id=account_id,
        daily_at=time.fromisoformat(daily_at),
        zone=ZoneInfo(zone) if zone else None,
        post_days=number("post_days", 30, 365),
        account_days=number("account_days", 7, 90),
        database_port=number("database_port", 55432, 65535, least=1024),
        web_port=number("web_port", 55433, 65535, least=1024),
        telegram_chat=telegram_chat,
        alert_email=alert_email,
        mail_server=text("mail_server", "smtp.gmail.com"),
        mail_port=number("mail_port", 465, 65535),
        mail_user=text("mail_user", ""),
        heartbeat_url=heartbeat_url,
        renew_token=renew_token,
    )


def write_safely(path: Path, text: str) -> None:
    """Replace a file in one step, readable only by you. A crash leaves the old or the new one."""
    handle, name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")  # mode 600
    temporary = Path(name)
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as file:
            file.write(text)
            file.flush()
            os.fsync(file.fileno())
        temporary.replace(path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise
    sync_folder(path.parent)


def sync_folder(folder: Path) -> None:
    """Make a new or renamed file in a folder survive a power cut."""
    handle = os.open(folder, os.O_RDONLY)
    try:
        os.fsync(handle)
    finally:
        os.close(handle)

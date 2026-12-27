"""Keeps a copy of what Threads answered, without the token, paging links, names or post text."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import datetime
from typing import Any

import httpx
from pydantic import SecretStr
from threads_analytics.auth import redact

_NEVER_SAVED = {"paging", "text", "username", "access_token"}
"""Paging links contain the token. The others are private and not needed for the stats."""
_TOKEN_PARAMETERS = {"access_token", "input_token"}

Save = Callable[[dict[str, Any]], None]


class CapturingTransport(httpx.BaseTransport):
    """Passes requests on and hands a cleaned copy of every answer to `save`.

    Nothing is copied until `save` is set, which happens once the account is confirmed.
    """

    def __init__(
        self,
        token: SecretStr,
        clock: Callable[[], datetime],
        inner: httpx.BaseTransport | None = None,
    ) -> None:
        self._token = token
        self._clock = clock
        self._inner = inner if inner is not None else httpx.HTTPTransport()
        self.save: Save | None = None

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        response = self._inner.handle_request(request)
        content = response.read()
        response.close()
        path = request.url.path
        if self.save is not None and not path.endswith(("/me", "/debug_token")):
            params = {k: v for k, v in request.url.params.items() if k not in _TOKEN_PARAMETERS}
            self.save(
                {
                    "at": self._clock().isoformat(),
                    "path": path,
                    "params": params,
                    "status": response.status_code,
                    "body": self._clean(content),
                }
            )
        # The content is already decompressed, so the headers about its encoding must go.
        kept = {k: v for k, v in response.headers.items() if k in ("content-type", "retry-after")}
        return httpx.Response(response.status_code, headers=kept, content=content)

    def _clean(self, content: bytes) -> Any:
        try:
            body = json.loads(content)
        except ValueError:
            return {"not_json": True, "bytes": len(content)}
        return self._without_secrets(body)

    def _without_secrets(self, value: Any) -> Any:
        if isinstance(value, dict):
            return {
                redact(key, self._token): self._without_secrets(item)
                for key, item in value.items()
                if key not in _NEVER_SAVED
            }
        if isinstance(value, list):
            return [self._without_secrets(item) for item in value]
        return redact(value, self._token) if isinstance(value, str) else value

    def close(self) -> None:
        self._inner.close()

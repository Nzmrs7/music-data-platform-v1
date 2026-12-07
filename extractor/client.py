"""ListenBrainz API client.

ListenBrainz specifics handled here (everything else comes from the shared ApiClient):
- no key needed for public statistics; an optional user token raises rate limits
- every request must send a User-Agent naming the app and a contact address
- rate limits are advertised on every response via X-RateLimit-Remaining and
  X-RateLimit-Reset-In; we pause proactively when the window is used up, and on
  429 we wait exactly Reset-In instead of guessing
- 204 means "statistics not calculated yet": an empty result, not an error
- errors come back as {"code": ..., "error": "..."}
"""

from __future__ import annotations

import logging
from typing import Any

import requests

from .http import ApiClient, ApiError

log = logging.getLogger(__name__)

API_BASE = "https://api.listenbrainz.org"
APP_NAME = "music-data-platform/0.1"


class ListenBrainzClient(ApiClient):
    base_url = API_BASE

    def __init__(self, contact: str, token: str | None = None, **kwargs) -> None:
        kwargs.setdefault("min_interval", 1.0)  # ListenBrainz asks for at most ~1 call/second
        super().__init__(user_agent=f"{APP_NAME} ( {contact} )", **kwargs)
        self._token = token

    def _auth_headers(self) -> dict[str, str]:
        return {"Authorization": f"Token {self._token}"} if self._token else {}

    def _retry_after(self, resp: requests.Response) -> float | None:
        try:
            return float(resp.headers["X-RateLimit-Reset-In"]) + 1.0
        except (KeyError, TypeError, ValueError):
            return super()._retry_after(resp)

    def _handle_response(self, resp: requests.Response, url: str) -> Any:
        if resp.headers.get("X-RateLimit-Remaining") == "0":
            wait = self._retry_after(resp)
            if wait:
                log.info("Rate-limit window used up; pausing %.1fs before the next call", wait)
                self.pause_for(wait)
        if resp.status_code == 204:
            return {}  # statistics not calculated yet
        if resp.status_code not in (200, 429) and resp.status_code < 500:
            try:
                message = resp.json().get("error", resp.text)
            except (ValueError, AttributeError):
                message = resp.text
            raise ApiError(resp.status_code, url, message)
        return super()._handle_response(resp, url)

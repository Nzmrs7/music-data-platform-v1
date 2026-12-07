"""Shared HTTP behaviour: throttling, retries and error classification.

A source-specific subclass only says how to authenticate, how its API reports errors,
and how it signals rate limits. Everything operational lives here once:
- client-side throttling: a minimum gap between requests, plus an optional
  "not before" pause a subclass can set from the server's rate-limit headers
- retries: 429 waits as long as the server asks; 5xx and network errors use
  exponential backoff with jitter, up to max_retries
- every other 4xx fails fast, because retrying won't change the answer
- a 200 whose body isn't JSON is retried, then reported with a snippet of the body
"""

from __future__ import annotations

import logging
import random
import time
from collections.abc import Callable
from typing import Any

import requests

log = logging.getLogger(__name__)

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class ApiError(RuntimeError):
    def __init__(self, status: int, url: str, message: str) -> None:
        super().__init__(f"HTTP {status} for {url}: {message[:200]}")
        self.status = status


class RetryableError(Exception):
    """Raised by response handlers to request a retry; `delay` overrides backoff."""

    def __init__(self, error: ApiError, delay: float | None = None) -> None:
        super().__init__(str(error))
        self.error = error
        self.delay = delay


class ApiClient:
    base_url: str = ""

    def __init__(
        self,
        user_agent: str,
        session: requests.Session | None = None,
        max_retries: int = 5,
        backoff_base: float = 1.0,
        backoff_cap: float = 60.0,
        min_interval: float = 0.1,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._user_agent = user_agent
        self._session = session or requests.Session()
        self._max_retries = max_retries
        self._backoff_base = backoff_base
        self._backoff_cap = backoff_cap
        self._min_interval = min_interval
        self._sleep = sleep
        self._clock = clock
        self._last_request_at: float | None = None
        self._not_before = 0.0
        self.request_count = 0

    # ---- hooks for subclasses -------------------------------------------------

    def _auth_headers(self) -> dict[str, str]:
        return {}

    def _retry_after(self, resp: requests.Response) -> float | None:
        """Seconds the server asked us to wait, or None to use exponential backoff."""
        try:
            return float(resp.headers["Retry-After"]) + 1.0
        except (KeyError, TypeError, ValueError):
            return None

    def _handle_response(self, resp: requests.Response, url: str) -> Any:
        """Return the parsed body, or raise ApiError / RetryableError."""
        if resp.status_code == 200:
            try:
                return resp.json()
            except ValueError:
                # A 200 that isn't JSON is usually a proxy, maintenance or bot-protection
                # page, not the API. Retry (it may be transient), and if it persists,
                # fail with enough of the body to diagnose it.
                content_type = resp.headers.get("Content-Type", "unknown")
                snippet = " ".join(resp.text[:300].split()) or "<empty body>"
                raise RetryableError(
                    ApiError(200, url, f"non-JSON response ({content_type}): {snippet}")
                ) from None
        error = ApiError(resp.status_code, url, resp.text)
        if resp.status_code in RETRYABLE_STATUS:
            delay = self._retry_after(resp) if resp.status_code == 429 else None
            raise RetryableError(error, delay)
        raise error

    def pause_for(self, seconds: float) -> None:
        """Hold the next request back until `seconds` from now (used for rate limits)."""
        self._not_before = max(self._not_before, self._clock() + seconds)

    # ---- request loop ---------------------------------------------------------

    def get(self, path_or_url: str, params: dict[str, Any] | None = None) -> Any:
        url = path_or_url if path_or_url.startswith("http") else f"{self.base_url}{path_or_url}"
        attempt = 0
        while True:
            self._throttle()
            self.request_count += 1
            try:
                resp = self._session.get(
                    url,
                    params=params,
                    headers={"User-Agent": self._user_agent, **self._auth_headers()},
                    timeout=30,
                )
                return self._handle_response(resp, url)
            except (RetryableError, requests.ConnectionError, requests.Timeout) as exc:
                attempt += 1
                if attempt > self._max_retries:
                    if isinstance(exc, RetryableError):
                        raise exc.error from None
                    raise
                delay = getattr(exc, "delay", None) or self._backoff(attempt)
                log.warning("%s; retry %d/%d in %.1fs", exc, attempt, self._max_retries, delay)
                self._sleep(delay)

    # ---- helpers --------------------------------------------------------------

    def _throttle(self) -> None:
        now = self._clock()
        wait = self._not_before - now
        if self._last_request_at is not None:
            wait = max(wait, self._min_interval - (now - self._last_request_at))
        if wait > 0:
            self._sleep(wait)
        self._last_request_at = self._clock()

    def _backoff(self, attempt: int) -> float:
        delay = min(self._backoff_cap, self._backoff_base * 2 ** (attempt - 1))
        return delay * random.uniform(0.5, 1.0)  # jitter avoids synchronised retries

from __future__ import annotations

import json
import math
import time
from collections import Counter
from contextlib import closing, suppress
from email.utils import parsedate_to_datetime
from http.client import HTTPException
from threading import Condition, Lock
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from urllib3 import PoolManager, Timeout
from urllib3.exceptions import HTTPError as PoolError


BASE_URL = "https://external-api.kalshi.com/trade-api/v2"
HTTP_WORKERS = 5
RETRY_STATUSES = {408, 425, 429, 500, 502, 503, 504}
USER_AGENT = "kalshi-soccer/0.1 (public market research)"
DEFAULT_TRANSPORT = "stdlib"


class ApiError(RuntimeError):
    def __init__(self, path: str, status: int, details: str, retry_after: str = ""):
        summary = f"{path}: HTTP {status}"
        super().__init__(f"{summary} {details}" if details else summary)
        self.status = status
        self.retry_after = retry_after


def _response_error(path: str, status: int, response) -> ApiError:
    details = ""
    if status not in RETRY_STATUSES:
        # The response body is optional diagnostic context. Preserve the status if it is cut short.
        with suppress(OSError, HTTPException, PoolError, ValueError):
            details = response.read(512).decode(errors="replace")
    return ApiError(path, status, details, (response.headers or {}).get("Retry-After", ""))


def _retry_after_seconds(value: str) -> float:
    value = value.strip()
    if value.isascii() and value.isdecimal():
        seconds = float(value)
        return seconds if math.isfinite(seconds) else 0
    with suppress(ValueError, OverflowError):
        deadline = parsedate_to_datetime(value)
        if deadline.tzinfo is not None:
            return max(0, deadline.timestamp() - time.time())
    return 0


class Kalshi:
    def __init__(self, requests_per_second: float = 6, transport: str = DEFAULT_TRANSPORT):
        if not math.isfinite(requests_per_second) or requests_per_second <= 0:
            raise ValueError("Request rate must be positive")
        if transport not in {"stdlib", "pooled"}:
            raise ValueError(f"Unknown HTTP transport: {transport}")
        self.spacing = 1 / requests_per_second
        self.rate_limit = Condition()
        self.next_request = 0.0
        self.requests = 0
        self.pool = (
            PoolManager(num_pools=1, maxsize=HTTP_WORKERS, block=True)
            if transport == "pooled"
            else None
        )
        self.metrics_lock = Lock()
        self.counters = Counter()

    def close(self):
        if self.pool is not None:
            self.pool.clear()

    def metrics(self) -> dict:
        with self.metrics_lock:
            return dict(self.counters)

    def _count(self, **values):
        with self.metrics_lock:
            self.counters.update(values)

    def _request(self, url: str, path: str):
        if self.pool is None:
            request = Request(url, headers={"User-Agent": USER_AGENT})
            try:
                with urlopen(request, timeout=30) as response:
                    return json.load(response)
            except HTTPError as exc:
                with closing(exc):
                    raise _response_error(path, exc.code, exc) from exc
        response = self.pool.request(
            "GET",
            url,
            headers={"User-Agent": USER_AGENT},
            timeout=Timeout(connect=30, read=30),
            retries=False,
            redirect=False,
            preload_content=False,
        )
        try:
            if not 200 <= response.status < 300:
                raise _response_error(path, response.status, response)
            return json.loads(response.read())
        finally:
            # Drop partially consumed error responses before returning the pool slot.
            if not response.isclosed():
                response.close()
            response.release_conn()

    def get(self, path: str, params: dict | None = None) -> dict:
        url = f"{BASE_URL}{path}"
        if params:
            url += f"?{urlencode(params)}"
        for attempt in range(5):
            waiting = time.monotonic()
            with self.rate_limit:
                now = time.monotonic()
                while now < self.next_request:
                    self.rate_limit.wait(self.next_request - now)
                    now = time.monotonic()
                self.next_request = now + self.spacing
                self.requests += 1
            self._count(requests=1, limiter_wait_seconds=time.monotonic() - waiting)
            started = time.monotonic()
            try:
                try:
                    body = self._request(url, path)
                finally:
                    self._count(request_seconds=time.monotonic() - started)
                if not isinstance(body, dict):
                    raise ValueError(f"{path}: response is not an object")
                return body
            except ApiError as exc:
                if exc.status in RETRY_STATUSES and (attempt < 4 or exc.status == 429):
                    delay = max(2**attempt, _retry_after_seconds(exc.retry_after))
                    with self.rate_limit:
                        self.next_request = max(
                            self.next_request,
                            time.monotonic() + delay,
                        )
                if exc.status == 429:
                    self._count(http_429=1)
                if exc.status not in RETRY_STATUSES or attempt == 4:
                    raise
                self._count(retries=1)
            except (OSError, HTTPException, PoolError) as exc:
                if attempt == 4:
                    raise OSError(f"{path}: {exc}") from exc
                self._count(retries=1, retry_sleep_seconds=2**attempt)
                time.sleep(2**attempt)
        raise AssertionError("unreachable retry loop")

    def pages(self, path: str, key: str, **params):
        seen = set()
        while True:
            body = self.get(path, params)
            if not isinstance(body.get(key), list):
                raise ValueError(f"{path}: missing {key} array")
            yield body
            cursor = response_cursor(body)
            if cursor is None:
                return
            if cursor in seen:
                raise ValueError(f"{path}: cursor repeated")
            seen.add(cursor)
            params["cursor"] = cursor


def response_cursor(body: dict) -> str | None:
    cursor = body.get("cursor")
    if cursor is None or cursor == "":
        return None
    if not isinstance(cursor, str):
        raise ValueError("Invalid response cursor")
    return cursor

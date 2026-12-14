"""JSON over HTTP with back-off on rate limits and server errors, shared by discovery and the spike."""

import email.utils
import http.client
import json
import random
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import UTC, datetime

UA = "oddsfox-research/0.1"
RPC = "https://polygon.drpc.org"
RPC_ATTEMPTS = 3  # rounds for calls that return no result; transport errors retry in _request
MAX_WAIT = 120  # seconds; longest single sleep between attempts, Retry-After included


def _backoff(attempt: int) -> float:
    """Capped exponential (1, 2, 4 ... 120 s), with jitter so parallel workers do not retry together."""
    return min(MAX_WAIT, 2 ** (attempt - 1)) * random.uniform(0.5, 1.0)


def _retry_after(value: str, attempt: int) -> float:
    """Retry-After given as seconds or as an HTTP-date, capped at MAX_WAIT; backoff if unusable."""
    try:
        try:
            seconds = float(value)
        except ValueError:
            seconds = (email.utils.parsedate_to_datetime(value) - datetime.now(UTC)).total_seconds()
    except (TypeError, ValueError):
        return _backoff(attempt)
    return min(MAX_WAIT, max(0.0, seconds))


def _request(url: str, body=None, attempts: int = 10):
    """GET, or POST JSON when body is given. Retries 429, 5xx, network errors and non-JSON 200s.

    A retry prints only the host: URLs carry wallets and cursors.
    """
    host = urllib.parse.urlsplit(url).hostname
    headers = {"User-Agent": UA, "Accept": "application/json"}
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    for attempt in range(1, attempts + 1):
        try:
            with urllib.request.urlopen(
                urllib.request.Request(url, data, headers), timeout=60
            ) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            if (e.code != 429 and e.code < 500) or attempt == attempts:
                raise
            why, wait = f"HTTP {e.code}", _retry_after(e.headers.get("Retry-After") or "", attempt)
        except (OSError, http.client.HTTPException, ValueError) as e:  # ValueError: bad JSON body
            if attempt == attempts:
                raise
            why, wait = type(e).__name__, _backoff(attempt)
        print(
            f"retry {host} attempt {attempt}/{attempts} after {why}: waiting {wait:.0f}s",
            file=sys.stderr,
            flush=True,
        )
        time.sleep(wait)


def rpc_batch(calls: list[tuple[str, list]]) -> list:
    """JSON-RPC batch. Returns results in call order.

    Raises if a call still has no result after retries. A transport outage is never returned as
    a missing value, so it cannot pass for a balance mismatch.
    """
    results: list = [None] * len(calls)
    pending = list(range(len(calls)))
    for attempt in range(RPC_ATTEMPTS):
        body = [
            {"jsonrpc": "2.0", "id": i, "method": calls[i][0], "params": calls[i][1]}
            for i in pending
        ]
        resp = _request(RPC, body)
        by_id = {r["id"]: r.get("result") for r in resp if isinstance(r, dict) and "id" in r}
        for i in pending:
            results[i] = by_id.get(i)
        pending = [i for i in pending if results[i] is None]
        if not pending:
            return results
        time.sleep(2**attempt)
    raise RuntimeError(f"{len(pending)} RPC calls had no result: {calls[pending[0]][0]}")

"""JSON over HTTP with back-off on rate limits and server errors, shared by discovery and the spike."""

import http.client
import json
import time
import urllib.error
import urllib.request

UA = "oddsfox-research/0.1"


def _request(url: str, body=None, attempts: int = 6):
    """GET, or POST JSON when body is given. Backs off on 429, 5xx and network errors."""
    headers = {"User-Agent": UA, "Accept": "application/json"}
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    for attempt in range(attempts):
        try:
            with urllib.request.urlopen(
                urllib.request.Request(url, data, headers), timeout=60
            ) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if (e.code != 429 and e.code < 500) or attempt == attempts - 1:
                raise
            wait = float(e.headers.get("Retry-After") or 2**attempt)
        except (OSError, http.client.HTTPException):  # also reads cut off after the response starts
            if attempt == attempts - 1:
                raise
            wait = 2**attempt
        time.sleep(wait)

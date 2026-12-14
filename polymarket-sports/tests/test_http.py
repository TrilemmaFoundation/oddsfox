"""HTTP retry policy: backoff caps, Retry-After handling, retries on bad JSON, host-only logging."""

import io
import urllib.error
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime

import pytest

from polymarket_sports import http as H


class FakeResponse(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def test_retry_after_seconds_are_capped():
    assert H._retry_after("5", 1) == 5.0
    assert H._retry_after("1000", 1) == H.MAX_WAIT


def test_retry_after_http_date_is_read_and_capped():
    soon = format_datetime(datetime.now(UTC) + timedelta(seconds=30), usegmt=True)
    assert 25 <= H._retry_after(soon, 1) <= 30
    later = format_datetime(datetime.now(UTC) + timedelta(hours=5), usegmt=True)
    assert H._retry_after(later, 1) == H.MAX_WAIT


def test_unusable_retry_after_falls_back_to_backoff():
    assert 0.5 <= H._retry_after("soon-ish", 1) <= 1.0


def test_backoff_is_capped_and_jittered(monkeypatch):
    drawn = []
    monkeypatch.setattr(H.random, "uniform", lambda a, b: drawn.append((a, b)) or 0.5)
    assert H._backoff(20) == H.MAX_WAIT * 0.5
    assert drawn == [(0.5, 1.0)]


def http_error(code, retry_after=None):
    headers = {} if retry_after is None else {"Retry-After": retry_after}
    return urllib.error.HTTPError("https://x.test/a", code, "err", headers, None)


def test_429_and_5xx_are_retried_and_retry_after_sets_the_wait(monkeypatch):
    replies = iter([http_error(429, "7"), http_error(503), FakeResponse(b'{"ok": 2}')])

    def urlopen(*a, **k):
        r = next(replies)
        if isinstance(r, Exception):
            raise r
        return r

    sleeps = []
    monkeypatch.setattr(H.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(H.time, "sleep", sleeps.append)
    assert H._request("https://x.test/a") == {"ok": 2}
    assert sleeps[0] == 7.0 and len(sleeps) == 2


def test_attempt_cap_raises_the_last_error(monkeypatch):
    calls = []

    def urlopen(*a, **k):
        calls.append(1)
        raise http_error(429)

    monkeypatch.setattr(H.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(H.time, "sleep", lambda _s: None)
    with pytest.raises(urllib.error.HTTPError):
        H._request("https://x.test/a", attempts=3)
    assert len(calls) == 3


def test_non_json_200_is_retried_and_only_the_host_is_logged(monkeypatch, capsys):
    replies = iter([FakeResponse(b"<html>oops</html>"), FakeResponse(b'{"ok": 1}')])
    monkeypatch.setattr(H.urllib.request, "urlopen", lambda *a, **k: next(replies))
    monkeypatch.setattr(H.time, "sleep", lambda _s: None)
    assert H._request("https://data.test/trades?cursor=secret0xabc") == {"ok": 1}
    err = capsys.readouterr().err
    assert "data.test" in err and "attempt 1/10" in err
    assert "secret" not in err and "0xabc" not in err


def test_client_error_is_raised_without_retry(monkeypatch):
    calls = []

    def urlopen(*a, **k):
        calls.append(1)
        raise urllib.error.HTTPError("https://x.test", 404, "gone", None, None)

    monkeypatch.setattr(H.urllib.request, "urlopen", urlopen)
    with pytest.raises(urllib.error.HTTPError):
        H._request("https://x.test/a")
    assert len(calls) == 1

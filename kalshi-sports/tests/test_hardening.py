from __future__ import annotations

import json
import subprocess
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from decimal import Decimal
from http.client import IncompleteRead
from io import BytesIO, StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from time import monotonic
from unittest.mock import Mock, patch
from urllib.error import HTTPError

from kalshi_soccer.api import ApiError, Kalshi
from kalshi_soccer.cli import build, main, publication_issues
from kalshi_soccer.config import competition, timestamp
from kalshi_soccer.history import Window, fetch_page, ingest, prepare_plan
from kalshi_soccer.observability import Progress, show_progress
from kalshi_soccer.warehouse import (
    GOLD_MODELS,
    Bronze,
    bronze_record,
    connect,
    exclusive_writer,
    initialize,
    state,
)
from scripts import benchmark_backfill
from test_pipeline import EVENT, MARKET, MIDNIGHT, TICKER, TRADE


def window(dataset, ticker, start=MIDNIGHT - 60, end=MIDNIGHT, volume="29.83"):
    endpoint = (
        "/historical/trades"
        if dataset == "trades"
        else f"/historical/markets/{ticker}/candlesticks"
    )
    return Window(dataset, ticker, endpoint, start, end, Decimal(volume))


class FetchTests(unittest.TestCase):
    def test_bad_page_leaves_prior_cursor_and_commits_healthy_sibling(self):
        class Api:
            requests = 0

            def get(self, path, params):
                if params["ticker"] == "bad":
                    return {
                        "trades": [
                            {**TRADE, "ticker": "bad", "trade_id": "valid-too"},
                            {**TRADE, "ticker": "bad", "yes_price_dollars": "invalid"},
                        ],
                        "cursor": "later",
                    }
                return {"trades": [{**TRADE, "ticker": "good"}]}

        with TemporaryDirectory() as temp:
            root = Path(temp)
            initialize(root)
            prepare_plan(root, "full", [window("trades", k) for k in ("bad", "good")], {})
            with connect(root) as db:
                db.execute("update ops.fetches set cursor='previous' where ticker='bad'")
            with redirect_stdout(StringIO()):
                ingest(root, Api(), "full", Bronze(root), prefetch_batches=1)
            with connect(root) as db:
                self.assertEqual(
                    db.execute("""
                        select ticker,status,cursor,attempts,rows_loaded
                        from ops.fetches order by ticker
                    """).fetchall(),
                    [("bad", "failed", "previous", 1, 0), ("good", "complete", None, 1, 1)],
                )
                self.assertEqual(
                    db.execute("select ticker from bronze.trades").fetchall(),
                    [("good",)],
                )

    def test_numeric_fields_match_silver_precision_and_nullable_fallbacks(self):
        api = Mock()
        for field, value in (
            ("yes_price_dollars", "0.01234"),
            ("yes_price_dollars", "0._1"),
            ("yes_price_dollars", "0.１"),
            ("no_price_dollars", "1.01"),
            ("count_fp", None),
            ("count_fp", "0"),
            ("count_fp", "12345678901234567890123.00"),
            ("is_block_trade", "invalid"),
        ):
            with self.subTest(field=field, value=value):
                api.get.return_value = {"trades": [{**TRADE, field: value}]}
                with self.assertRaisesRegex(ValueError, field):
                    fetch_page(api, window("trades", TICKER), None)
        api.get.return_value = {"trades": [{**TRADE, "yes_price_dollars": "0.012300"}]}
        self.assertEqual(len(fetch_page(api, window("trades", TICKER), None)[0]), 1)
        for extra, error in (
            ({"volume_fp": "-1.0"}, "volume"),
            ({"open_interest_fp": "Infinity"}, "open_interest"),
            ({"yes_bid": {"open_dollars": "0.00239"}}, "yes_bid.open"),
            ({"price": {"low_dollars": "0.8", "high_dollars": "0.7"}}, "price.low"),
        ):
            with self.subTest(extra=extra):
                api.get.return_value = {
                    "ticker": TICKER, "candlesticks": [{"end_period_ts": MIDNIGHT, **extra}],
                }
                with self.assertRaisesRegex(ValueError, error):
                    fetch_page(api, window("candles", TICKER), None)
        api.get.return_value = {
            "ticker": TICKER,
            "candlesticks": [{"end_period_ts": MIDNIGHT, "price": {
                "open_dollars": None, "open": "0.0023", "close_dollars": None,
            }, "volume_fp": None, "volume": "0.01"}],
        }
        self.assertEqual(len(fetch_page(api, window("candles", TICKER), None)[0]), 1)

    def test_rejects_bad_candle_timestamp_and_false_nonstring_cursor(self):
        api = Kalshi()
        self.addCleanup(api.close)
        for value in (None, True, str(MIDNIGHT)):
            with (
                self.subTest(period_end=value),
                patch.object(
                    api,
                    "get",
                    return_value={
                        "ticker": TICKER,
                        "candlesticks": [{"end_period_ts": value}],
                    },
                ),
            ):
                with self.assertRaisesRegex(ValueError, "Invalid candle period end"):
                    fetch_page(api, window("candles", TICKER), None)
        for value in (False, 0, [], {}):
            with (
                self.subTest(cursor=value),
                patch.object(api, "get", return_value={"trades": [], "cursor": value}),
            ):
                with self.assertRaisesRegex(ValueError, "Invalid response cursor"):
                    fetch_page(api, window("trades", TICKER), None)

    def test_candle_redirect_between_data_tiers_preserves_work_key(self):
        api = Kalshi()
        self.addCleanup(api.close)
        requested = window("candles", TICKER)
        with patch.object(
            api,
            "get",
            side_effect=[
                ApiError(requested.endpoint, 404, "archived tier missed"),
                {"ticker": TICKER, "candlesticks": [{"end_period_ts": MIDNIGHT}]},
            ],
        ) as get:
            records, cursor = fetch_page(api, requested, None)
        self.assertIsNone(cursor)
        self.assertEqual(records[0]["work_key"], requested.key)
        live = f"/series/KXWCGAME/markets/{TICKER}/candlesticks"
        self.assertEqual(records[0]["endpoint"], live)
        self.assertEqual(get.call_args.args[0], live)

    def test_pooled_http_rate_limits_and_does_not_redirect_or_retry_underneath(self):
        api = Kalshi(10, "pooled")
        self.addCleanup(api.close)
        with (
            patch.object(api.pool, "request") as request,
        ):
            first, second = request.side_effect = [
                Mock(status=429, headers={"Retry-After": "1"}),
                Mock(status=200, headers={}),
            ]
            first.read.return_value = b"rate limited"
            second.read.return_value = b'{"ok": true}'
            first.isclosed.return_value = False
            second.isclosed.return_value = True
            self.assertEqual(api.get("/test"), {"ok": True})
        self.assertEqual(request.call_count, 2)
        for call in request.call_args_list:
            self.assertFalse(call.kwargs["retries"])
            self.assertFalse(call.kwargs["redirect"])
        first.close.assert_called_once()
        first.release_conn.assert_called_once()
        second.release_conn.assert_called_once()
        self.assertEqual(api.metrics()["http_429"], 1)
        self.assertEqual(api.metrics()["retries"], 1)

    def test_error_status_survives_truncated_body(self):
        for transport, request_path in (
            ("stdlib", "kalshi_soccer.api.urlopen"),
            ("pooled", None),
        ):
            api = Kalshi(10, transport)
            self.addCleanup(api.close)

            class TruncatedBody(BytesIO):
                def read(self, *args):
                    raise IncompleteRead(b"partial")

            def response(status):
                headers = {"Retry-After": "2"}
                body = TruncatedBody()
                if request_path:
                    return HTTPError("https://example.test/", status, "response", headers, body)
                return Mock(status=status, headers=headers, read=body.read)

            for status in (429, 404):
                broken = response(status)
                success = (
                    BytesIO(b'{"trades": []}')
                    if request_path
                    else Mock(status=200, read=Mock(return_value=b'{"trades": []}'))
                )
                request = (
                    patch(request_path, side_effect=[broken, success])
                    if request_path
                    else patch.object(api.pool, "request", side_effect=[broken, success])
                )
                with (
                    self.subTest(transport=transport, status=status),
                    request as get,
                ):
                    if status == 429:
                        self.assertEqual(api.get("/test"), {"trades": []})
                        self.assertEqual(get.call_count, 2)
                        self.assertEqual(api.metrics()["http_429"], 1)
                    else:
                        with self.assertRaises(ApiError) as exc:
                            api.get("/test")
                        self.assertEqual(exc.exception.status, 404)
                        self.assertEqual(get.call_count, 1)

    def test_retries_truncated_success_response(self):
        api = Kalshi()
        partial = Mock()
        partial.__enter__ = Mock(return_value=partial)
        partial.__exit__ = Mock(return_value=False)
        partial.read.side_effect = IncompleteRead(b'{"trades":')
        with (
            patch("kalshi_soccer.api.urlopen", side_effect=[partial, BytesIO(b'{"trades": []}')]),
            patch("kalshi_soccer.api.time.sleep"),
        ):
            self.assertEqual(api.get("/test"), {"trades": []})
        self.assertEqual(api.metrics()["retries"], 1)

    def test_waiting_worker_observes_new_rate_limit_cooldown(self):
        api = Kalshi(10)
        waiting = Event()
        sent = Event()
        deadlines = []
        requests = []

        def wait(delay):
            waiting.set()
            return real_wait(delay)

        def request(url, path):
            if path == "/limited" and not sent.is_set():
                sent.set()
                if not waiting.wait(2):
                    raise AssertionError("Second worker never waited for a slot")
                deadlines.append(monotonic() + 1)
                raise ApiError(path, 429, "", "1")
            requests.append(monotonic())
            return {}

        real_wait = api.rate_limit.wait
        with (
            patch.object(api.rate_limit, "wait", side_effect=wait),
            patch.object(api, "_request", side_effect=request),
            ThreadPoolExecutor(2) as pool,
        ):
            a = pool.submit(api.get, "/limited")
            self.assertTrue(sent.wait(2))
            b = pool.submit(api.get, "/waiting")
            self.assertEqual(a.result(timeout=3), {})
            self.assertEqual(b.result(timeout=3), {})
        self.assertEqual(len(requests), 2)
        self.assertGreaterEqual(min(requests), deadlines[0])
        self.assertEqual(api.metrics()["http_429"], 1)

    def test_retry_after_accepts_http_date_and_falls_back_for_bad_headers(self):
        now = timestamp("2026-12-05T21:00:00Z")
        for header, seconds in (
            ("Sat, 05 Dec 2026 21:01:30 GMT", 90),
            ("Sat, 05 Dec 2026 21:00:00 GMT", 1),
            (" 2 ", 2),
            ("invalid", 1),
            ("", 1),
        ):
            with self.subTest(header=header):
                api = Kalshi()
                with (
                    patch("kalshi_soccer.api.time.time", return_value=now),
                    patch("kalshi_soccer.api.time.monotonic", return_value=100),
                    patch.object(api.rate_limit, "wait", side_effect=RuntimeError("waiting")) as wait,
                    patch.object(api, "_request", side_effect=ApiError("/test", 429, "", header)),
                ):
                    with self.assertRaisesRegex(RuntimeError, "^waiting$"):
                        api.get("/test")
                wait.assert_called_once_with(seconds)

    def test_prefetch_does_not_advance_cursor_before_checkpoint_and_restart_matches_serial(self):
        class Api:
            requests = 0

            def __init__(self):
                self.b_fetched = Event()
                self.a_checkpointed = Event()

            def get(self, path, params):
                ticker = params["ticker"]
                if ticker == "b":
                    self.b_fetched.set()
                if ticker == "a" and "cursor" in params:
                    if not self.a_checkpointed.is_set():
                        raise AssertionError("Page requested before its checkpoint")
                return {
                    "trades": [{**TRADE, "ticker": ticker, "trade_id": f"{ticker}-one"}],
                    "cursor": "next" if ticker == "a" and "cursor" not in params else "",
                }

            def checkpoint(self, db, stats):
                if db.execute("select cursor from ops.fetches where ticker='a'").fetchone()[0]:
                    self.a_checkpointed.set()

        with TemporaryDirectory() as temp, patch("kalshi_soccer.history.BATCH_WINDOWS", 1):
            scratch = Path(temp)
            roots = [scratch / "crash", scratch / "serial"]
            expected = []
            for root in roots:
                root.mkdir()
                initialize(root)
                prepare_plan(root, "full", [window("trades", k) for k in ("a", "b")], {})
                bronze = Bronze(root)
                if root == roots[0]:
                    api = Api()
                    write = bronze.write

                    def interrupt(records):
                        self.assertTrue(
                            api.b_fetched.wait(5), "Independent window did not prefetch"
                        )
                        write(records)
                        raise RuntimeError("after dlt, before checkpoint")

                    with patch.object(bronze, "write", side_effect=interrupt):
                        with self.assertRaisesRegex(RuntimeError, "after dlt"):
                            ingest(root, api, "full", bronze, prefetch_batches=1)
                    with connect(root) as db:
                        self.assertEqual(
                            db.execute(
                                "select distinct status, cursor, attempts from ops.fetches"
                            ).fetchall(),
                            [("pending", None, 0)],
                        )
                api = Api()
                with redirect_stdout(StringIO()):
                    ingest(
                        root,
                        api,
                        "full",
                        bronze,
                        prefetch_batches=int(root == roots[0]),
                        on_checkpoint=api.checkpoint,
                    )
                with connect(root) as db:
                    expected.append(
                        (
                            db.execute("""
                            select ticker, status, rows_loaded, cursor from ops.fetches order by 1
                        """).fetchall(),
                            db.execute("""
                            select distinct entity_id, ticker, payload from bronze.trades order by 1
                        """).fetchall(),
                        )
                    )
            self.assertEqual(expected[0], expected[1])
            self.assertEqual([x[1] for x in expected[0][0]], ["complete", "complete"])


class BenchmarkTests(unittest.TestCase):
    def test_canonical_fingerprint_includes_source_endpoint(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            initialize(root)
            record = bronze_record(TRADE, "one", TICKER, "/historical/trades")
            Bronze(root).write({"trades": [record]})
            api = Mock()
            api.metrics.return_value = {}
            archived = benchmark_backfill.results(root, api, 1, {}, [])["canonical"]
            with connect(root) as db:
                db.execute("update bronze.trades set endpoint='/markets/trades'")
            live = benchmark_backfill.results(root, api, 1, {}, [])["canonical"]
            self.assertNotEqual(live, archived)

    def test_report_cannot_overwrite_warehouse_via_symlink(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            initialize(root)
            destination = root / "report.json"
            destination.symlink_to(root / "kalshi.duckdb")
            with (
                patch.object(
                    sys,
                    "argv",
                    [
                        "benchmark",
                        "--scratch",
                        str(root),
                        "--output",
                        str(destination),
                    ],
                ),
                patch.object(benchmark_backfill, "compare") as compare,
                self.assertRaises(SystemExit) as exc,
            ):
                benchmark_backfill.main()
            self.assertEqual(exc.exception.code, 2)
            compare.assert_not_called()
            with connect(root, read_only=True) as db:
                self.assertEqual(db.execute("select count(*) from ops.fetches").fetchone(), (0,))


class StatusTests(unittest.TestCase):
    def test_progress_reader_uses_last_commit_even_during_write(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            initialize(root)
            stdout = StringIO()
            with redirect_stdout(stdout):
                self.assertEqual(show_progress(root), 1)
            self.assertIn("status --details", stdout.getvalue())
            prepare_plan(root, "full", [window("trades", TICKER)], {})
            progress = Progress(root)
            with exclusive_writer(root), connect(root) as db:
                progress.write(db, "backfill")
                snapshot = (root / "progress.json").read_text()
                db.execute("begin")
                db.execute("update ops.fetches set rows_loaded=19,status='complete'")
                command = (
                    "import sys; from pathlib import Path; "
                    "from kalshi_soccer.observability import show_progress; "
                    "raise SystemExit(show_progress(Path(sys.argv[1])))"
                )
                for _ in range(3):
                    result = subprocess.run(
                        [sys.executable, "-c", command, str(root)],
                        capture_output=True,
                        text=True,
                        check=True,
                    )
                    self.assertEqual(json.loads(result.stdout), json.loads(snapshot))
                with patch("kalshi_soccer.cli.data_directory", return_value=root):
                    self.assertEqual(main(["status", "--details"]), 1)
                db.execute("commit")
                progress.write(db, "backfill")
            self.assertEqual(
                json.loads((root / "progress.json").read_text())["coverage"][0]["committed_rows"],
                19,
            )
            with patch.object(Path, "replace", side_effect=OSError("snapshot unavailable")):
                with connect(root) as db:
                    progress.write(db, "complete")
            self.assertEqual(
                json.loads((root / "progress.json").read_text())["phase"],
                "backfill",
            )


class DbtHardeningTests(unittest.TestCase):
    def setUp(self):
        scratch = TemporaryDirectory(prefix="kalshi-hardening-sql-")
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        initialize(self.root)
        self.bronze = Bronze(self.root)
        self.fixture = competition()["fixtures"][-1]
        self.other_event = "KXWCTOTAL-26JUL19ESPARG"
        self.other = f"{self.other_event}-OTHER"
        self.bronze.write(
            {
                "fixtures": [
                    bronze_record(
                        self.fixture, self.fixture["fixture_id"], self.fixture["fixture_id"], "FIFA"
                    ),
                ],
                "events": [
                    bronze_record({"event_ticker": event}, event, event, "/events")
                    for event in (EVENT, self.other_event)
                ],
                "series": [
                    bronze_record(
                        {"ticker": ticker, "fee_type": "quadratic", "fee_multiplier": "1"},
                        ticker, ticker, "/series",
                    )
                    for ticker in ("KXWCGAME", "KXWCTOTAL")
                ],
                "markets": [
                    bronze_record(MARKET, TICKER, TICKER, "/historical/markets"),
                    bronze_record(
                        {**MARKET, "ticker": self.other, "event_ticker": self.other_event},
                        self.other,
                        self.other,
                        "/historical/markets",
                    ),
                ],
            }
        )
        with connect(self.root) as db:
            db.execute(
                """
                insert into ops.event_scope values
                (?, 'KXWCGAME', 'included', 'fixture', 'test'),
                (?, 'KXWCTOTAL', 'included', 'fixture', 'test')
            """,
                [EVENT, self.other_event],
            )
            db.execute(
                "insert into ops.fixture_links values (?, ?, true), (?, ?, false)",
                [
                    EVENT,
                    self.fixture["fixture_id"],
                    self.other_event,
                    self.fixture["fixture_id"],
                ],
            )

    def test_pilot_scopes_history_and_keeps_stable_gold_after_real_dbt_failure(self):
        pt = window("trades", TICKER)
        pc = window("candles", TICKER, MIDNIGHT, MIDNIGHT + 60)
        broad = window("trades", TICKER, MIDNIGHT - 120)
        ot = window("trades", self.other)
        oc = window("candles", self.other, MIDNIGHT, MIDNIGHT + 60)
        wide = window("candles", TICKER, MIDNIGHT - 7200, MIDNIGHT + 7200)
        prepare_plan(self.root, "pilot", [pt, pc], {})
        prepare_plan(self.root, "full", [broad, pc, ot, oc, wide], {})
        with connect(self.root) as db:
            db.execute("update ops.fetches set status='complete',rows_loaded=1")
        records = {"trades": [], "candles": []}
        for item, trade_id, extra in [
            (pt, "pilot", {}),
            (pt, "at-end", {"created_time": "2026-07-19T00:00:00Z"}),
            (broad, "other-key", {}),
            (ot, "unrelated-ticker", {}),
        ]:
            row = {**TRADE, "ticker": item.ticker, "trade_id": trade_id, **extra}
            records["trades"].append(
                bronze_record(row, trade_id, item.ticker, item.endpoint, item.key)
            )
        for item, end in [(pc, MIDNIGHT), (pc, MIDNIGHT + 60), (oc, MIDNIGHT + 60)]:
            payload = {
                "end_period_ts": end,
                "price": {
                    "open_dollars": "0.0012",
                    "open": "0.12",
                    "close_dollars": None,
                    "close": "0.4512",
                },
                "volume_fp": "2.31",
                "volume": "9.50",
                "open_interest": "10.21",
            }
            records["candles"].append(
                bronze_record(
                    payload, f"{item.ticker}|1|{end}", item.ticker, item.endpoint, item.key
                )
            )
        for end, payload in (
            (MIDNIGHT - 3660, {"price": {"open_dollars": "0.1234", "high_dollars": "0.5000"}}),
            (MIDNIGHT - 3600, {"price": {"low_dollars": "0.0123"}, "volume_fp": "0.01"}),
            (MIDNIGHT + 3660, {"volume_fp": None, "open_interest_fp": "3.25"}),
            (MIDNIGHT + 3720, {"open_interest_fp": None}),
        ):
            records["candles"].append(bronze_record(
                {"end_period_ts": end, **payload},
                f"{TICKER}|1|{end}", TICKER, wide.endpoint, wide.key,
            ))
        self.bronze.write(records)
        build(self.root, "full", 1)
        build(self.root, "pilot", 1)
        with connect(self.root) as db:
            self.assertEqual(
                db.execute("select trade_id from pilot_silver.trades").fetchall(),
                [("pilot",)],
            )
            self.assertEqual(
                db.execute("""
                    select market_ticker, epoch(period_end)::bigint, price_open, price_close,
                           volume, open_interest, price_high from pilot_silver.candles
                """).fetchall(),
                [
                    (
                        TICKER,
                        MIDNIGHT + 60,
                        Decimal("0.0012"),
                        Decimal("0.4512"),
                        Decimal("2.31"),
                        Decimal("10.21"),
                        None,
                    )
                ],
            )
            self.assertEqual(
                db.execute(
                    "select distinct market_ticker from pilot_gold.world_cup_coverage"
                ).fetchall(),
                [(TICKER,)],
            )
            self.assertEqual(db.execute("select count(*) from silver.trades").fetchone(), (4,))
            self.assertEqual(db.execute("""
                with direct as (
                    select market_ticker, date_trunc('day', period_end - interval '1 minute') as bucket_start,
                           first(price_open order by period_end) filter (where price_open is not null),
                           max(price_high), min(price_low),
                           last(price_close order by period_end) filter (where price_close is not null),
                           sum(volume),
                           last(open_interest order by period_end) filter (where open_interest is not null),
                           count(*)
                    from silver.candles group by 1, 2
                )
                (select * from direct except all select * from gold.market_price_daily)
                union all
                (select * from gold.market_price_daily except all select * from direct)
            """).fetchall(), [])
        build(self.root, "full", 1)
        with connect(self.root) as db:
            published = state(db, "gold_slot")
            original = {
                model: db.execute(f"select * from gold.{model}").fetchall() for model in GOLD_MODELS
            }
        self.bronze.write(
            {
                "trades": [
                    bronze_record(
                        {**TRADE, "yes_price_dollars": "invalid", "trade_id": "invalid"},
                        "invalid",
                        TICKER,
                        broad.endpoint,
                        broad.key,
                    )
                ]
            }
        )
        with self.assertRaises(subprocess.CalledProcessError):
            build(self.root, "full", 1)
        with connect(self.root) as db:
            self.assertEqual(state(db, "gold_slot"), published)
            for model, prior in original.items():
                self.assertCountEqual(db.execute(f"select * from gold.{model}").fetchall(), prior)
            state(db, "competition", "repair-test")
            db.execute(
                "insert into ops.consumed_cursors values ('full', ?, 'restart-token'), ('full', ?, 'other-token')",
                [broad.key, ot.key],
            )
        client = Mock(requests=0)
        client.metrics.return_value = {}
        cutoffs = {"market_settled_ts": "2026-08-01T00:00:00Z",
                   "trades_created_ts": "2026-08-01T00:00:00Z"}
        client.get.side_effect = [
            cutoffs, {"trades": [{**TRADE, "trade_id": key} for key in ("other-key", "invalid")]},
            cutoffs,
        ]
        with (
            patch("kalshi_soccer.cli.data_directory", return_value=self.root),
            patch("kalshi_soccer.cli.Kalshi", return_value=client),
            patch("kalshi_soccer.cli.competition", return_value={
                "id": "repair-test", "fixture_count": 1, "reviewed_gaps": {},
            }),
            patch("kalshi_soccer.cli.windows_for_market", side_effect=lambda market, *_, **_kw:
                  [broad, pc, wide] if market["ticker"] == TICKER else [ot, oc]),
        ):
            self.assertEqual(main(["backfill", "--replay-window", broad.key]), 0)
        self.assertEqual(client.get.call_count, 3)
        self.assertEqual(client.get.call_args_list[1].args[0], broad.endpoint)
        self.assertNotIn("cursor", client.get.call_args_list[1].args[1])
        with connect(self.root) as db:
            self.assertNotEqual(state(db, "gold_slot"), published)
            self.assertEqual(publication_issues(db, 1), [])
            self.assertEqual(
                db.execute("select yes_price_dollars from silver.trades where trade_id='invalid'").fetchone(),
                (Decimal("0.0123"),),
            )
            self.assertEqual(
                db.execute("select count(*) from bronze.trades where entity_id='invalid'").fetchone(),
                (2,),
            )
            self.assertEqual(
                db.execute("select work_key, cursor from ops.consumed_cursors").fetchall(),
                [(ot.key, "other-token")],
            )

    def test_confirmed_empty_pilot_does_not_require_a_history_table(self):
        prepare_plan(
            self.root,
            "pilot",
            [window("candles", TICKER), window("trades", TICKER)],
            {},
        )
        with connect(self.root) as db:
            db.execute("update ops.fetches set status='empty'")
        build(self.root, "pilot", 1)
        with connect(self.root) as db:
            self.assertEqual(
                db.execute("select count(*) from pilot_silver.trades").fetchone(), (0,)
            )
            self.assertEqual(
                db.execute("select count(*) from pilot_silver.candles").fetchone(), (0,)
            )
            self.assertEqual(
                db.execute("select count(*) from pilot_gold.fetch_coverage").fetchone(), (2,)
            )


if __name__ == "__main__":
    unittest.main()

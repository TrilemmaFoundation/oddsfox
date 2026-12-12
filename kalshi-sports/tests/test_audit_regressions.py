from contextlib import redirect_stdout
from decimal import Decimal
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import duckdb

from kalshi_soccer.cli import publication_issues
from kalshi_soccer.config import competition
from kalshi_soccer.discovery import cached_markets, discover
from kalshi_soccer.history import Window, ingest, prepare_plan
from kalshi_soccer.warehouse import Bronze, connect, initialize, state
from test_pipeline import EVENT, MARKET, MIDNIGHT, TICKER, TRADE


class CatalogApi:
    def __init__(self, market, fixture):
        self.market = market
        self.fixture = fixture

    def get(self, path, params=None):
        if path == "/search/filters_by_sport":
            return {"filters_by_sports": {"Soccer": {"competitions": ["FIFA World Cup"]}}}
        if path == "/series":
            return {"series": [{"ticker": "KXWCGAME", "title": "World Cup"}]}
        raise AssertionError(path)

    def pages(self, path, key, **params):
        if path == "/events":
            yield {
                "events": [{"event_ticker": EVENT, "series_ticker": "KXWCGAME"}],
                "milestones": [
                    {
                        "id": "final",
                        "start_date": self.fixture["kickoff_utc"],
                        "related_event_tickers": [EVENT],
                    }
                ],
            }
        elif path == "/historical/markets":
            yield {"markets": [self.market]}
        elif path == "/markets":
            yield {"markets": []}
        else:
            raise AssertionError(path)


class HistoryApi:
    requests = 0

    def __init__(self, pages):
        self.pages = pages
        self.cursors = []

    def get(self, path, params):
        if path.endswith("/candlesticks"):
            return {"ticker": TICKER, "candlesticks": [{"end_period_ts": MIDNIGHT}]}
        cursor = params.get("cursor")
        self.cursors.append(cursor)
        trade_id, next_cursor = self.pages[cursor]
        trades = [{**TRADE, "trade_id": trade_id}] if trade_id else []
        return {"trades": trades, "cursor": next_cursor}


class AuditRegressions(unittest.TestCase):
    def setUp(self):
        scratch = TemporaryDirectory(prefix="kalshi-audit-regression-")
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        initialize(self.root)
        self.bronze = Bronze(self.root)
        self.trade = Window(
            "trades", TICKER, "/markets/trades", MIDNIGHT - 60, MIDNIGHT, Decimal("29.83")
        )
        self.candle = Window(
            "candles",
            TICKER,
            f"/historical/markets/{TICKER}/candlesticks",
            MIDNIGHT - 60,
            MIDNIGHT,
            Decimal("29.83"),
        )
        self.fixture = competition()["fixtures"][-1]
        self.config = {**competition(), "fixtures": [self.fixture], "extra_series": []}

    def discover(self, market):
        with redirect_stdout(StringIO()):
            return discover(self.root, CatalogApi(market, self.fixture), self.config, self.bronze)

    def test_failed_catalog_validation_keeps_the_previous_snapshot_active(self):
        original = self.discover({**MARKET, "updated_time": "2026-07-19T21:20:00Z"})
        with connect(self.root) as db:
            prior_snapshot = state(db, "catalog_run")
        later_ticker = f"{EVENT}-NEXT"
        next_market = {**MARKET, "ticker": later_ticker}
        with self.assertRaises(duckdb.ConversionException):
            self.discover({**next_market, "updated_time": ""})
        with connect(self.root) as db:
            self.assertEqual(state(db, "catalog_run"), prior_snapshot)
        self.assertEqual(cached_markets(self.root), original)

        refreshed = self.discover({**next_market, "updated_time": "2026-07-19T21:21:00Z"})
        self.assertEqual(list(refreshed), [later_ticker])
        self.assertEqual(cached_markets(self.root), refreshed)

    def test_invalid_planning_metadata_never_activates(self):
        self.discover(MARKET)
        with connect(self.root) as db:
            prior = state(db, "catalog_run")
        for invalid in (
            {"created_time": "invalid"},
            {"created_time": "2026-W28-5T01:02:03Z"},
            {"close_time": "invalid"},
            {"close_time": None, "settlement_ts": None},
            {"close_time": "2026-07-14T01:00:00Z", "settlement_ts": None},
            {"volume_fp": "NaN"},
            {"volume_fp": "0.001"},
            {"settlement_value_dollars": "invalid"},
        ):
            with self.subTest(invalid=invalid):
                with self.assertRaisesRegex(ValueError, TICKER):
                    self.discover({**MARKET, **invalid})
                self.assertEqual(cached_markets(self.root), {TICKER: MARKET})
                with connect(self.root) as db:
                    self.assertEqual(state(db, "catalog_run"), prior)

    def test_invalid_replay_rolls_back_plan_changes(self):
        prepare_plan(self.root, "full", [self.trade, self.candle], {})
        with connect(self.root) as db:
            db.execute("update ops.fetches set status = 'complete', rows_loaded = 5")
        with self.assertRaisesRegex(ValueError, "completed active window"):
            prepare_plan(
                self.root, "full", [self.trade], {}, replay_window=self.candle.key
            )
        with connect(self.root) as db:
            self.assertEqual(
                db.execute("""
                    select count(*) from ops.fetches
                    where active and status = 'complete' and rows_loaded = 5
                """).fetchone(),
                (2,),
            )

    def test_reviewed_gap_supersedes_an_empty_window_and_preserves_a_complete_one(self):
        self.discover(MARKET)
        windows = [self.trade, self.candle]
        prepare_plan(self.root, "full", windows, {})
        with redirect_stdout(StringIO()):
            ingest(self.root, HistoryApi({None: (None, "")}), "full", self.bronze)
        with connect(self.root) as db:
            self.assertIn("entirely empty history", "\n".join(publication_issues(db, 1)))
            self.assertEqual(
                db.execute("select status from ops.fetches where dataset='trades'").fetchone(),
                ("empty",),
            )

        reason = "Confirmed empty archive response despite the reported volume"
        prepare_plan(
            self.root, "full", windows, {self.trade.key: reason, self.candle.key: "unused"}
        )
        with connect(self.root) as db:
            self.assertEqual(publication_issues(db, 1), [])
            self.assertEqual(
                db.execute(
                    "select dataset, status, rows_loaded, detail from ops.fetches order by 1"
                ).fetchall(),
                [("candles", "complete", 1, None), ("trades", "gap", 0, reason)],
            )

    def test_removing_review_of_empty_archived_window_allows_fresh_pagination(self):
        trade = Window(
            self.trade.dataset,
            self.trade.ticker,
            "/historical/trades",
            self.trade.start_ts,
            self.trade.end_ts,
            self.trade.volume,
        )
        prepare_plan(self.root, "full", [trade], {})
        with redirect_stdout(StringIO()):
            empty = HistoryApi(
                {None: (None, "first"), "first": (None, "second"), "second": (None, "")}
            )
            ingest(self.root, empty, "full", self.bronze)
        with connect(self.root) as db:
            self.assertEqual(db.execute("select status from ops.fetches").fetchone(), ("empty",))
            self.assertEqual(
                db.execute("select count(*) from ops.consumed_cursors").fetchone(), (2,)
            )

        prepare_plan(self.root, "full", [trade], {trade.key: "Reviewed empty response"})
        with connect(self.root) as db:
            self.assertEqual(db.execute("select status from ops.fetches").fetchone(), ("gap",))
        prepare_plan(self.root, "full", [trade], {})
        available = HistoryApi(
            {None: ("one", "first"), "first": ("two", "second"), "second": ("three", "")}
        )
        with redirect_stdout(StringIO()):
            ingest(self.root, available, "full", self.bronze)
        self.assertEqual(available.cursors, [None, "first", "second"])
        with connect(self.root) as db:
            self.assertEqual(
                db.execute("select status, cursor, rows_loaded from ops.fetches").fetchone(),
                ("complete", None, 3),
            )

    def test_live_trade_window_replays_when_resume_returns_its_first_page(self):
        prepare_plan(self.root, "full", [self.trade], {})
        initial = HistoryApi({None: ("one", "old-first"), "old-first": ("two", "old-second")})

        def pause(_, stats):
            if stats["batches"] == 2:
                raise RuntimeError("pause after checkpoint")

        with (
            redirect_stdout(StringIO()),
            self.assertRaisesRegex(RuntimeError, "pause after checkpoint"),
        ):
            ingest(self.root, initial, "full", self.bronze, on_checkpoint=pause)

        prepare_plan(self.root, "full", [self.trade], {})
        resumed = HistoryApi(
            {
                "old-second": ("one", "old-first"),
                None: ("one", "fresh-first"),
                "fresh-first": ("two", "fresh-second"),
                "fresh-second": ("three", ""),
            }
        )
        with redirect_stdout(StringIO()):
            ingest(self.root, resumed, "full", self.bronze, prefetch_batches=1)
        self.assertEqual(resumed.cursors, ["old-second", None, "fresh-first", "fresh-second"])
        with connect(self.root) as db:
            self.assertEqual(
                db.execute("select status, cursor, rows_loaded from ops.fetches").fetchone(),
                ("complete", None, 3),
            )
            self.assertEqual(
                db.execute("select entity_id from bronze.trades order by 1").fetchall(),
                [("one",), ("one",), ("three",), ("two",), ("two",)],
            )

    def test_live_trade_cursor_cycle_fails_after_one_replay_without_landing_rejected_pages(self):
        prepare_plan(self.root, "full", [self.trade], {})
        cycling = HistoryApi({None: ("one", "same"), "same": ("uncommitted", "same")})
        with redirect_stdout(StringIO()):
            ingest(self.root, cycling, "full", self.bronze)
        self.assertEqual(cycling.cursors, [None, "same", None, "same"])
        with connect(self.root) as db:
            status, cursor, rows, detail = db.execute(
                "select status, cursor, rows_loaded, detail from ops.fetches"
            ).fetchone()
            self.assertEqual((status, cursor, rows), ("failed", "same", 1))
            self.assertIn("Repeated cursor", detail)
            self.assertEqual(
                db.execute("select entity_id from bronze.trades").fetchall(),
                [("one",), ("one",)],
            )

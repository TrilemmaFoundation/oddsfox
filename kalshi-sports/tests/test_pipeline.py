from __future__ import annotations

import os
import tempfile
import unittest
from contextlib import closing, redirect_stdout
from contextvars import copy_context
from io import StringIO
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError

from dbt.adapters.duckdb.credentials import DuckDBCredentials
from dbt.adapters.duckdb.environments.local import LocalEnvironment
from dbt.config.profile import Profile, read_profile
from dbt.config.renderer import ProfileRenderer
from dbt_common.context import set_invocation_context

from kalshi_soccer.api import ApiError, Kalshi
from kalshi_soccer.cli import DBT, build, main
from kalshi_soccer.config import competition, timestamp
from kalshi_soccer.discovery import cached_markets, classify_event, event_stem, fixture_map
from kalshi_soccer.history import Window, fetch_page, ingest, prepare_plan, windows_for_market
from kalshi_soccer.warehouse import Bronze, bronze_record, connect, initialize, state


TICKER = "KXWCGAME-26JUL19ESPARG-TIE"
EVENT = "KXWCGAME-26JUL19ESPARG"
MIDNIGHT = timestamp("2026-07-19T00:00:00Z")
MARKET = {
    "ticker": TICKER,
    "event_ticker": EVENT,
    "result": "yes",
    "status": "finalized",
    "yes_sub_title": "Reg Time: Tie",
    "settlement_value_dollars": "1.0000",
    "volume_fp": "29.83",
    "created_time": "2026-07-15T21:55:37Z",
    "open_time": "2026-07-15T22:00:00Z",
    "close_time": "2026-07-19T21:18:52Z",
    "settlement_ts": "2026-07-19T21:19:24Z",
}
TRADE = {
    "trade_id": "trade-1",
    "ticker": TICKER,
    "count_fp": "29.83",
    "created_time": "2026-07-18T23:59:59.999999Z",
    "yes_price_dollars": "0.0123",
    "no_price_dollars": "0.9877",
    "taker_side": "yes",
    "is_block_trade": False,
}


class FakeApi:
    def __init__(self):
        self.requests = 0

    def get(self, path, params):
        self.requests += 1
        if path.endswith("/candlesticks"):
            return {
                "ticker": TICKER,
                "candlesticks": [
                    {
                        "end_period_ts": MIDNIGHT,
                        "price": {"open": "0.0123", "close": "0.0190"},
                        "volume": "29.83",
                        "open_interest": "25.37",
                    },
                    {
                        "end_period_ts": MIDNIGHT + 60,
                        "price": {},
                        "volume": "0.00",
                        "open_interest": "28.11",
                    },
                ],
            }
        if params.get("cursor") == "expired":
            raise ApiError(path, 400, "invalid cursor")
        return {"trades": [TRADE], "cursor": "second" if not params.get("cursor") else ""}


class PipelineTests(unittest.TestCase):
    def test_fixture_reference_rejects_repeated_row(self):
        with tempfile.TemporaryDirectory(prefix="kalshi-fixture-test-") as temp:
            reference = Path(temp)
            (reference / "world_cup_2026.json").write_text(
                '{"fixtures_csv":"fixtures.csv","fixture_count":1}'
            )
            (reference / "fixtures.csv").write_text("fixture_id,match_number\na,1\na,1\n")
            with patch("kalshi_soccer.config.REFERENCE", reference):
                with self.assertRaisesRegex(ValueError, "unique and complete"):
                    competition()

    def test_fixture_link_and_competition_scope(self):
        config = competition()
        fixture = next(row for row in config["fixtures"] if row["match_number"] == "69")
        moneyline = "KXWCGAME-26JUN27DZAAUT"
        milestones = {
            "m": {"start_date": fixture["kickoff_utc"], "related_event_tickers": [moneyline]}
        }
        stems, links = fixture_map(milestones, {moneyline}, config)
        self.assertEqual(stems[event_stem(moneyline)], fixture["fixture_id"])
        self.assertEqual(links[moneyline], {fixture["fixture_id"]})
        media = {"event_ticker": "KXWCADS-26JUL19", "series_ticker": "KXWCADS"}
        self.assertEqual(classify_event(media, config, links[moneyline])[0], "excluded")

    def test_trade_overlap_uses_independent_cutoff_and_candle_window_limit(self):
        cutoffs = {
            "market_settled_ts": "2026-07-20T00:00:00Z",
            "trades_created_ts": "2026-07-19T00:00:00Z",
        }
        windows = list(windows_for_market(MARKET, cutoffs))
        candles = [w for w in windows if w.dataset == "candles"]
        trades = [w for w in windows if w.dataset == "trades"]
        self.assertTrue(all(w.end_ts - w.start_ts <= 3 * 86400 for w in candles))
        self.assertTrue(all(w.endpoint.startswith("/historical/") for w in candles))
        self.assertTrue(
            any(w.endpoint == "/markets/trades" and w.start_ts == MIDNIGHT - 60 for w in trades)
        )
        self.assertTrue(
            any(w.endpoint == "/historical/trades" and w.end_ts == MIDNIGHT + 60 for w in trades)
        )

    def test_trade_boundaries_and_same_cursor(self):
        api = FakeApi()
        requested = Window("trades", TICKER, "/historical/trades", MIDNIGHT, MIDNIGHT + 60, 0)
        rows, cursor = fetch_page(api, requested, None)
        self.assertEqual((rows, cursor), ([], "second"))
        with patch.object(api, "get", return_value={"trades": [], "cursor": "same"}):
            with self.assertRaisesRegex(ValueError, "Repeated cursor"):
                fetch_page(api, requested, "same")

    def test_rate_limit_retries(self):
        api = Kalshi(10)
        error = HTTPError("https://example.test/", 429, "limited", {"Retry-After": "2"}, None)
        with patch(
            "kalshi_soccer.api.urlopen", side_effect=[error, RuntimeError("reached retry")]
        ) as opens:
            with patch.object(api.rate_limit, "wait", wraps=api.rate_limit.wait) as wait:
                with self.assertRaisesRegex(RuntimeError, "reached retry"):
                    api.get("/test")
        self.assertEqual(opens.call_count, 2)
        self.assertGreaterEqual(wait.call_args.args[0], 1)

    def test_catalog_pagination_rejects_repeated_cursor(self):
        api = Kalshi()
        with patch.object(api, "get", return_value={"events": [], "cursor": "repeat"}):
            with self.assertRaisesRegex(ValueError, "cursor repeated"):
                list(api.pages("/events", "events"))

    def test_pending_dlt_package_does_not_skip_new_batch(self):
        with tempfile.TemporaryDirectory(prefix="kalshi-dlt-recovery-") as temp:
            root = Path(temp)
            initialize(root)
            old = bronze_record(TRADE, "old", TICKER, "/historical/trades", "previous-window")
            new = bronze_record(TRADE, "new", TICKER, "/historical/trades", "current-window")
            Bronze(root).pipeline.extract([old], table_name="trades")

            resumed = Bronze(root)
            self.assertTrue(resumed.pipeline.has_pending_data)
            resumed.write({"trades": [new]})
            self.assertFalse(resumed.pipeline.has_pending_data)
            with resumed.pipeline.sql_client() as client:
                settings = client.execute_sql("""
                    select current_setting('threads'), current_setting('memory_limit'),
                           current_setting('temp_directory'), current_setting('TimeZone')
                """)
                self.assertEqual(settings, [(4, "14.9 GiB", str(root / "spill"), "UTC")])
            with connect(root) as db:
                records = db.execute("select entity_id from bronze.trades order by 1").fetchall()
                self.assertEqual(records, [("new",), ("old",)])

    def test_dbt_can_open_a_new_handle_after_spilling(self):
        with tempfile.TemporaryDirectory(prefix="kalshi-dbt-spill-") as temp:
            root = Path(temp)
            spill = root / "spill"
            profile = read_profile(str(DBT))["kalshi_soccer"]
            settings = profile["outputs"]["local"]["settings"]
            settings.update(memory_limit="96MB", threads=1)
            context = copy_context()
            context.run(set_invocation_context, {
                **os.environ,
                "KALSHI_DUCKDB_PATH": str(root / "kalshi.duckdb"),
                "KALSHI_DUCKDB_SPILL": str(spill),
                "KALSHI_GOLD_SLOT": "gold_a",
            })
            _, rendered = context.run(
                Profile.render_profile, profile, "kalshi_soccer", None, ProfileRenderer()
            )
            with closing(LocalEnvironment(DuckDBCredentials.from_dict(rendered))) as adapter:
                with closing(adapter.handle()) as first:
                    first.cursor().execute("""
                        select repeat(md5(n::varchar), 5) as payload
                        from range(1000000) t(n) order by payload
                    """)
                    self.assertTrue(list(spill.glob("*.tmp")), "Expected the first query to spill")
                    with closing(adapter.handle()) as second:
                        self.assertEqual(second.cursor().execute("select 42").fetchall(), [(42,)])

    def test_cli_prefetch_defaults_and_override(self):
        config = {
            "id": "test",
            "fixture_count": 1,
            "reviewed_gaps": {},
            "pilot": [
                {"ticker": TICKER, "start": "2026-07-18T23:59:00Z", "end": "2026-07-19T00:01:00Z"}
            ],
        }
        cutoffs = {
            "market_settled_ts": "2026-07-20T00:00:00Z",
            "trades_created_ts": "2026-07-20T00:00:00Z",
        }

        def response(path, params=None):
            if path == "/historical/cutoff":
                return cutoffs
            return {"ticker": TICKER, "trades": [], "cursor": "", "candlesticks": []}

        with tempfile.TemporaryDirectory(prefix="kalshi-prefetch-default-") as temp:
            root = Path(temp)
            initialize(root)
            with connect(root) as db:
                state(db, "competition", config["id"])
            with (
                redirect_stdout(StringIO()),
                patch("kalshi_soccer.cli.data_directory", return_value=root),
                patch("kalshi_soccer.cli.competition", return_value=config),
                patch("kalshi_soccer.cli.cached_markets", return_value={TICKER: MARKET}),
                patch("kalshi_soccer.cli.Kalshi") as kalshi,
                patch("kalshi_soccer.cli.build"),
                patch("kalshi_soccer.cli.ingest", wraps=ingest) as load_history,
            ):
                kalshi.return_value.get.side_effect = response
                kalshi.return_value.metrics.return_value = {}
                kalshi.return_value.requests = 0
                for args, expected in (
                    (["backfill"], 1),
                    (["--prefetch-batches", "0", "backfill"], 0),
                    (["pilot"], 0),
                    (["--prefetch-batches", "1", "pilot"], 1),
                ):
                    with self.subTest(args=args):
                        load_history.reset_mock()
                        self.assertEqual(main(args), 0)
                        load_history.assert_called_once()
                        self.assertEqual(load_history.call_args.kwargs["prefetch_batches"], expected)

    def test_restart_expired_cursor_and_failed_publication(self):
        with tempfile.TemporaryDirectory(prefix="kalshi-pipeline-test-") as temp:
            root = Path(temp)
            initialize(root)
            bronze = Bronze(root)
            fixture = competition()["fixtures"][-1]
            bronze.write(
                {
                    "fixtures": [
                        bronze_record(fixture, fixture["fixture_id"], fixture["fixture_id"], "FIFA")
                    ],
                    "events": [bronze_record({"event_ticker": EVENT}, EVENT, EVENT, "/events")],
                    "series": [
                        bronze_record(
                            {"ticker": "KXWCGAME", "fee_type": "quadratic_with_maker_fees",
                             "fee_multiplier": "1"},
                            "KXWCGAME", "KXWCGAME", "/series",
                        )
                    ],
                    "markets": [bronze_record(MARKET, TICKER, TICKER, "/historical/markets")],
                }
            )
            trades = Window("trades", TICKER, "/historical/trades", MIDNIGHT - 60, MIDNIGHT, 29.83)
            candles = Window(
                "candles",
                TICKER,
                f"/historical/markets/{TICKER}/candlesticks",
                MIDNIGHT,
                MIDNIGHT + 60,
                29.83,
            )
            prepare_plan(root, "full", [trades, candles], {})
            with connect(root) as db:
                db.execute(
                    "insert into ops.event_scope values (?, 'KXWCGAME', 'included', 'fixture', 'test')",
                    [EVENT],
                )
                db.execute(
                    "insert into ops.fixture_links values (?, ?, true)",
                    [EVENT, fixture["fixture_id"]],
                )
                db.execute("update ops.fetches set cursor = 'expired' where dataset = 'trades'")
            # A failed catalog refresh may leave staged Bronze rows behind. Legacy untagged
            # rows are still the committed catalog until a refresh publishes a snapshot.
            staged_market = {**MARKET, "updated_time": "2026-07-20T00:00:00Z", "result": "no"}
            staged_fixture = {**fixture, "home_goals": "7"}
            bronze.write(
                {
                    "fixtures": [
                        bronze_record(
                            staged_fixture,
                            fixture["fixture_id"],
                            fixture["fixture_id"],
                            "FIFA",
                            "staged",
                        )
                    ],
                    "markets": [
                        bronze_record(
                            staged_market, TICKER, TICKER, "/historical/markets", "staged"
                        ),
                        bronze_record(
                            MARKET, "staged-only", "staged-only", "/historical/markets", "staged"
                        ),
                    ],
                }
            )
            self.assertEqual(cached_markets(root), {TICKER: MARKET})

            real_write = bronze.write

            def crash_after_commit(records):
                real_write(records)
                raise RuntimeError("test interruption after commit")

            with (
                redirect_stdout(StringIO()),
                patch.object(bronze, "write", side_effect=crash_after_commit),
            ):
                with self.assertRaisesRegex(RuntimeError, "test interruption"):
                    ingest(root, FakeApi(), "full", bronze)
            with redirect_stdout(StringIO()):
                ingest(root, FakeApi(), "full", bronze)
            prepare_plan(root, "full", [trades, candles], {})
            with connect(root) as db:
                self.assertEqual(
                    db.execute("select distinct status from ops.fetches").fetchall(),
                    [("complete",)],
                )
            with patch.dict(os.environ, {"DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}):
                build(root, "full", 1)
            with connect(root) as db:
                self.assertEqual(db.execute("select count(*) from silver.trades").fetchone()[0], 1)
                self.assertEqual(
                    db.execute("select yes_price_dollars from silver.trades")
                    .fetchone()[0]
                    .as_tuple()
                    .exponent,
                    -4,
                )
                dates = db.execute(
                    "select bucket_start::date::varchar from gold.market_price_daily order by 1"
                ).fetchall()
                self.assertEqual(dates, [("2026-07-18",), ("2026-07-19",)])
                result = db.execute("""
                    select fifa_home_goals, fifa_away_goals, fifa_result_resolution,
                           kalshi_result, settlement_value_dollars from gold.fixture_markets
                """).fetchone()
                self.assertEqual(result, (1, 0, "extra_time", "yes", 1))
                self.assertEqual(state(db, "gold_slot"), "gold_a")
                db.execute("update ops.fetches set status = 'failed' where dataset = 'trades'")
            with self.assertRaisesRegex(RuntimeError, "Gold publication blocked"):
                build(root, "full", 1)
            with connect(root) as db:
                self.assertEqual(state(db, "gold_slot"), "gold_a")
                self.assertEqual(
                    db.execute("select count(*) from gold.market_outcomes").fetchone()[0], 1
                )
                db.execute("update ops.fetches set status = 'complete' where dataset = 'trades'")
                state(db, "catalog_run", "staged")
            with self.assertRaisesRegex(RuntimeError, "previous catalog snapshot"):
                build(root, "full", 1)
            with connect(root) as db:
                state(db, "catalog_run", "")
            with (
                patch("kalshi_soccer.cli.data_directory", return_value=root),
                patch(
                    "kalshi_soccer.cli.Kalshi",
                    side_effect=AssertionError("offline rebuild used Kalshi"),
                ),
                patch("kalshi_soccer.cli.competition", return_value={"fixture_count": 1}),
            ):
                self.assertEqual(main(["rebuild"]), 0)
            with connect(root) as db:
                self.assertEqual(state(db, "gold_slot"), "gold_b")
                self.assertEqual(db.execute("select count(*) from silver.trades").fetchone()[0], 1)


if __name__ == "__main__":
    unittest.main()

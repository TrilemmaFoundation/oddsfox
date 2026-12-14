"""Trade backfill: market selection, settlement valuation, coverage, resumable paging and the CLI."""

import csv
import gzip
import json
import os
from decimal import Decimal
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest

from polymarket_sports import cli
from polymarket_sports import trades as T
from polymarket_sports.fees import load_periods

REPO = Path(__file__).resolve().parents[1]
DATA = REPO / "data"
REF = REPO / "data_reference"
COND = "0x" + "c1" * 32
OTHER = "0x" + "c2" * 32
WALLET = "0x" + "11" * 20
PROFILE = {"name": "trader", "pseudonym": "Quiet-Pine", "bio": "sports", "profileImage": "x.png"}
CENT = Decimal("0.01")


# Fixtures and builders


def raw_trade(cond, i, size=10.0, price=0.5, token="111", side="BUY"):
    """A Data API trade row. The profile fields are there so tests can see them dropped."""
    return {
        "transaction_hash": f"0x{i:064x}",
        "proxy_wallet": WALLET,
        "token_id": token,
        "condition_id": cond,
        "side": side,
        "size": size,
        "price": price,
        "timestamp": 1_750_000_000 + i,
        "outcome_index": i % 2,
        "title": "not kept",
        **PROFILE,
    }


def projected(rows):
    return [{k: r[k] for k in T.FIELDS} for r in rows]


def paginate(rows, per_page):
    """Cursor pages. Page i is reached by cursor 'c{i}', and the last page has has_more false."""
    chunks = [rows[i : i + per_page] for i in range(0, len(rows), per_page)] or [[]]
    last = len(chunks) - 1
    return [
        {
            "data": chunk,
            "pagination": {"has_more": i < last, "next_cursor": f"c{i + 1}" if i < last else None},
        }
        for i, chunk in enumerate(chunks)
    ]


VOLUMES: dict[str, str] = {}  # condition -> volume of the rows served, as Gamma would report it


class FakeDataAPI:
    """Stands in for trades._request. Serves each condition's pages by cursor and records requests."""

    def __init__(self):
        self.feeds: dict[str, list[dict]] = {}
        self.requests: list[tuple[str, int]] = []
        self.crash_on: tuple[str, int] | None = None  # raises once, on this (condition, page index)
        self.forbid = False  # set when no HTTP call is allowed

    def serve(self, cond, rows, per_page):
        self.feeds[cond] = paginate(rows, per_page)
        VOLUMES[cond] = str(sum(Decimal(str(r["size"])) for r in rows))
        return rows

    def __call__(self, url):
        assert not self.forbid, f"unexpected HTTP call: {url}"
        # A feed that never ends (a missing cursor check) must fail, not hang.
        assert len(self.requests) < 100, "runaway paging"
        q = parse_qs(urlparse(url).query)
        assert q["taker_only"] == ["true"] and q["limit"] == [str(T.PAGE)]
        cond = q["condition"][0]
        cursor = q.get("cursor", [None])[0]
        index = 0 if cursor is None else int(cursor[1:])
        self.requests.append((cond, index))
        if self.crash_on == (cond, index):
            self.crash_on = None
            raise RuntimeError("injected crash")
        return self.feeds[cond][index]


@pytest.fixture
def api(monkeypatch):
    VOLUMES.clear()
    fake = FakeDataAPI()
    monkeypatch.setattr(T, "_request", fake)
    return fake


@pytest.fixture
def trades_dir(tmp_path, monkeypatch):
    path = tmp_path / "trades"
    monkeypatch.setattr(T, "TRADES_DIR", path)
    return path


def run_backfill(cond, workers=1):
    return T.backfill([{"condition_id": cond, "volume": VOLUMES.get(cond, "0")}], workers=workers)


def market(prices=("1", "0"), fee=None, volume="100"):
    """Valuation inputs for one binary market: token 111 is first, token 222 second."""
    return {
        "token_ids": ["111", "222"],
        "outcome_prices": list(prices),
        "fee_type": "sports_fees_v2",
        "fee_schedule": fee,
        "volume": volume,
    }


def trade(side, token, size, price):
    return {"token_id": token, "side": side, "size": size, "price": price, "timestamp": 1780000000}


# One period at 0.03 for every time, so unit tests do not depend on the real periods file.
PERIODS = {
    "fee_types": {
        "sports_fees_v2": [
            {
                "effective_at": "2000-01-01T00:00:00Z",
                "effective_by": "2000-01-01T00:00:00Z",
                "rate": 0.03,
                "exponent": 1,
                "exchange": "V2",
            }
        ]
    }
}


def summarize(rows, mkt):
    return T.summarize(rows, mkt, periods=PERIODS)


def gmarket(slug, cond=COND, clob=("111", "222"), volume="100", prices=("1", "0")):
    """A Gamma market dict. clob is a list (JSON-encoded here) or a raw string, or None to omit it."""
    m = {
        "slug": slug,
        "conditionId": cond,
        "outcomePrices": json.dumps(list(prices)),
        "volume": volume,
        "feeType": "sports_fees_v2",
        "feeSchedule": {"rate": 0.03, "exponent": 1, "takerOnly": True, "rebateRate": 0.25},
        "umaResolutionStatus": "resolved",
        "sportsMarketType": "moneyline",
    }
    if clob is not None:
        m["clobTokenIds"] = clob if isinstance(clob, str) else json.dumps(list(clob))
    return m


def gevent(slug, markets):
    return {"slug": slug, "markets": markets}


# in_scope_markets


def test_only_included_events_contribute_markets():
    events = [
        gevent("inc", [gmarket("inc-a")]),
        gevent("gap", [gmarket("gap-a", cond="0x" + "a1" * 32)]),
        gevent("excl", [gmarket("excl-a", cond="0x" + "a2" * 32)]),
        gevent("unlisted", [gmarket("unlisted-a", cond="0x" + "a3" * 32)]),
        gevent("inc-empty", None),
    ]
    scope = [
        {"event_slug": "inc", "status": "included"},
        {"event_slug": "gap", "status": "gap"},
        {"event_slug": "excl", "status": "excluded"},
        {"event_slug": "inc-empty", "status": "included"},
    ]
    assert [m["market_slug"] for m in T.in_scope_markets(events, scope)] == ["inc-a"]


def test_condition_ids_are_lower_cased_and_token_ids_are_strings():
    events = [gevent("inc", [gmarket("m", cond="0xABCdef", clob=[111, 222], prices=("0", "1"))])]
    [m] = T.in_scope_markets(events, [{"event_slug": "inc", "status": "included"}])
    assert m["condition_id"] == "0xabcdef"
    assert m["token_ids"] == ["111", "222"]
    assert m["outcome_prices"] == ["0", "1"]
    assert (m["event_slug"], m["market_slug"], m["volume"]) == ("inc", "m", "100")
    assert (m["fee_type"], m["sports_market_type"]) == ("sports_fees_v2", "moneyline")
    assert m["fee_schedule"]["rate"] == 0.03


@pytest.mark.parametrize(
    ("clob", "volume"),
    [(None, "0"), (None, 0), (None, None), ("", "0"), ("", 0.0)],
)
def test_market_with_no_token_ids_and_zero_volume_is_skipped(clob, volume):
    events = [gevent("inc", [gmarket("dead", clob=clob, volume=volume), gmarket("live")])]
    markets = T.in_scope_markets(events, [{"event_slug": "inc", "status": "included"}])
    assert [m["market_slug"] for m in markets] == ["live"]


@pytest.mark.parametrize(("clob", "volume"), [(None, "12.5"), ("", "0.5"), (None, 3.0)])
def test_market_with_no_token_ids_but_volume_raises(clob, volume):
    events = [gevent("inc", [gmarket("ghost", clob=clob, volume=volume)])]
    with pytest.raises(ValueError, match="ghost has volume but no clobTokenIds"):
        T.in_scope_markets(events, [{"event_slug": "inc", "status": "included"}])


def test_empty_token_list_with_volume_raises():
    events = [gevent("inc", [gmarket("ghost", clob="[]", volume="500")])]
    with pytest.raises(ValueError):
        T.in_scope_markets(events, [{"event_slug": "inc", "status": "included"}])


# summarize: valuation at settlement


@pytest.mark.parametrize(
    ("side", "token", "price", "cost", "payout", "pnl"),
    [
        ("BUY", "111", "0.40", "4", "10", "6"),  # bought the winner
        ("BUY", "222", "0.60", "6", "0", "-6"),  # bought the loser
        ("SELL", "111", "0.40", "6", "0", "-6"),  # sold the winner: cost 1 - 0.40 each
        ("SELL", "222", "0.60", "4", "10", "6"),  # sold the loser: cost 1 - 0.60 each
    ],
)
def test_settlement_valuation_by_side_and_winner(side, token, price, cost, payout, pnl):
    out = summarize([trade(side, token, "10", price)], market(prices=("1", "0")))
    assert out["taker_cost"] == Decimal(cost)
    assert out["taker_payout"] == Decimal(payout)
    assert out["taker_pnl"] == Decimal(pnl)


@pytest.mark.parametrize(("token", "pnl"), [("111", "-4"), ("222", "6")])
def test_outcome_prices_align_with_token_ids_by_position(token, pnl):
    # The second token wins here, so only a BUY of 222 pays out.
    out = summarize([trade("BUY", token, "10", "0.40")], market(prices=("0", "1")))
    assert out["taker_pnl"] == Decimal(pnl)


@pytest.mark.parametrize(("side", "pnl"), [("BUY", "1"), ("SELL", "-1")])
def test_half_half_settlement_pays_half_a_dollar_per_share(side, pnl):
    out = summarize([trade(side, "111", "10", "0.40")], market(prices=("0.5", "0.5")))
    assert out["taker_pnl"] == Decimal(pnl)


def test_break_even_is_exactly_zero():
    rows = [trade("BUY", "111", "100", "0.3"), trade("SELL", "222", "100", "0.7")]
    out = summarize(rows, market(prices=("0.3", "0.7")))
    assert out["taker_cost"] == Decimal("60")
    assert out["taker_payout"] == Decimal("60")
    assert out["taker_pnl"] == 0


def test_float_size_and_price_totals_have_no_binary_drift():
    # 22.0 x 0.21 is 4.62 in decimal; the float product is not exact.
    rows = [
        {"token_id": "111", "side": "BUY", "size": 22.0, "price": 0.21, "timestamp": 1780000000}
    ] * 3
    out = summarize(rows, market())
    assert out["taker_cost"] == Decimal("13.86")
    assert out["contracts"] == Decimal("66")


def test_ten_float_tenths_sum_exactly():
    rows = [
        {"token_id": "111", "side": "BUY", "size": 0.1, "price": 0.1, "timestamp": 1780000000}
    ] * 10
    out = summarize(rows, market())
    assert out["taker_cost"] == Decimal("0.10")
    assert out["taker_payout"] == Decimal("1.0")
    assert out["contracts"] == Decimal("1.0")


def test_float_outcome_prices_do_not_drift():
    out = summarize([trade("BUY", "111", "10", "0.1")], market(prices=(0.1, 0.9)))
    assert out["taker_payout"] == Decimal("1")


def test_summary_counts_trades_and_totals_the_formula_fee_per_trade():
    rows = [trade("BUY", "111", "100", "0.5"), trade("SELL", "222", "100", "0.2")]
    out = summarize(rows, market(fee={"rate": 0.03, "exponent": 1}))
    assert out["trades"] == 2
    assert out["contracts"] == Decimal("200")
    assert out["platform_fee"] == Decimal("1.23")  # 0.75 for the BUY, 0.48 for the SELL


def test_no_rows_sums_to_zero():
    out = summarize([], market())
    assert (out["trades"], out["contracts"], out["taker_cost"], out["taker_pnl"]) == (0, 0, 0, 0)


def test_token_id_given_as_an_int_matches_the_string_token():
    out = summarize(
        [{"token_id": 111, "side": "BUY", "size": "10", "price": "0.4", "timestamp": 1780000000}],
        market(),
    )
    assert out["taker_payout"] == Decimal("10")


def test_unknown_side_is_rejected():
    with pytest.raises(ValueError, match="unknown side 'buy'"):
        summarize([trade("buy", "111", "10", "0.4")], market())


def test_token_outside_the_market_is_rejected():
    with pytest.raises(KeyError):
        summarize([trade("BUY", "999", "10", "0.4")], market())


# coverage


def test_coverage_sums_sizes_against_volume():
    out = T.coverage([{"size": "10"}, {"size": 20.5}], {"volume": "30.5"})
    assert out["contracts"] == Decimal("30.5")
    assert out["ratio"] == 1
    assert out["passes"] is True


@pytest.mark.parametrize(
    ("contracts", "passes"),
    [("1000.1", True), ("999.9", True), ("1000.11", False), ("999.89", False)],
)
def test_coverage_tolerance_is_inclusive_at_a_hundredth_of_a_percent(contracts, passes):
    out = T.coverage([{"size": contracts}], {"volume": "1000"})
    assert out["passes"] is passes


def test_coverage_of_float_tenths_is_exact():
    out = T.coverage([{"size": 0.1}] * 10, {"volume": 1.0})
    assert out["contracts"] == 1
    assert out["ratio"] == 1
    assert out["passes"] is True


def test_coverage_at_zero_volume_with_no_rows():
    out = T.coverage([], {"volume": "0"})
    assert out["contracts"] == 0
    assert out["ratio"] is None
    assert out["passes"] is True  # the same gate as backfill: nothing traded, nothing to disagree


def test_coverage_at_zero_volume_with_rows_does_not_pass():
    out = T.coverage([{"size": "5"}], {"volume": 0})
    assert out["contracts"] == Decimal("5")
    assert out["ratio"] is None
    assert out["passes"] is False


# backfill: output shape and resumable paging


def test_writes_one_row_per_trade_with_only_the_nine_fields(api, trades_dir):
    rows = api.serve(COND, [raw_trade(COND, i) for i in range(5)], per_page=2)
    run_backfill(COND)
    loaded = T.load_trades(COND)
    assert loaded == projected(rows)
    assert all(set(r) == set(T.FIELDS) for r in loaded)
    assert len(T.FIELDS) == 9


@pytest.mark.parametrize("k", [1, 2, 4])  # first, middle and last page of a 5-page feed
def test_crash_after_page_k_then_rerun_yields_the_full_feed(api, trades_dir, k):
    rows = api.serve(COND, [raw_trade(COND, i) for i in range(15)], per_page=3)
    api.crash_on = (COND, k)  # the fetch of page k + 1 (0-based index k) raises
    with pytest.raises(RuntimeError, match="injected crash"):
        run_backfill(COND)
    assert not (trades_dir / f"{COND}.ndjson.gz").exists()

    api.requests.clear()
    run_backfill(COND)
    assert api.requests[0] == (COND, k)  # resumes from the checkpointed cursor
    assert T.load_trades(COND) == projected(rows)


def test_crash_after_part_write_but_before_state_write_is_truncated_on_rerun(
    api, trades_dir, monkeypatch
):
    rows = api.serve(COND, [raw_trade(COND, i) for i in range(15)], per_page=3)
    real_write = T._write_json
    writes = []

    def crash_on_third_checkpoint(path, obj):
        writes.append(path)
        if len(writes) == 3:
            raise RuntimeError("injected crash")
        real_write(path, obj)

    monkeypatch.setattr(T, "_write_json", crash_on_third_checkpoint)
    with pytest.raises(RuntimeError, match="injected crash"):
        run_backfill(COND)
    state = json.loads((trades_dir / f"{COND}.state.json").read_text())
    assert (state["pages"], state["cursor"]) == (2, "c2")
    # Page 3 reached .part but not the checkpoint, so its bytes lie past part_bytes.
    assert (trades_dir / f"{COND}.part").stat().st_size > state["part_bytes"]

    monkeypatch.setattr(T, "_write_json", real_write)
    api.requests.clear()
    run_backfill(COND)
    assert api.requests[0] == (COND, 2)
    assert T.load_trades(COND) == projected(rows)


def test_failed_final_rename_keeps_the_checkpoint_and_finishes_on_rerun(
    api, trades_dir, monkeypatch
):
    rows = api.serve(COND, [raw_trade(COND, i) for i in range(4)], per_page=2)
    real_replace = os.replace

    def fail_final_rename(src, dst):
        if str(dst).endswith(".ndjson.gz"):
            raise OSError("injected failure at the final rename")
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", fail_final_rename)
    with pytest.raises(OSError, match="final rename"):
        run_backfill(COND)
    assert not (trades_dir / f"{COND}.ndjson.gz").exists()
    assert (trades_dir / f"{COND}.part").exists()
    assert (trades_dir / f"{COND}.state.json").exists()

    monkeypatch.setattr(os, "replace", real_replace)
    api.requests.clear()
    run_backfill(COND)
    assert api.requests == []  # every page was checkpointed, so nothing is refetched
    assert T.load_trades(COND) == projected(rows)


def test_finished_condition_is_skipped_on_rerun_without_http(api, trades_dir):
    api.serve(COND, [raw_trade(COND, i) for i in range(4)], per_page=2)
    assert run_backfill(COND)[0]["cached"] is False
    final = trades_dir / f"{COND}.ndjson.gz"
    before = final.read_bytes()
    # A crash after the final rename can leave checkpoint files behind; the rerun clears them.
    (trades_dir / f"{COND}.part").write_bytes(b"stale")
    (trades_dir / f"{COND}.state.json").write_text("{}")

    api.forbid = True
    [again] = run_backfill(COND)
    assert again["cached"] is True
    assert final.read_bytes() == before
    assert not (trades_dir / f"{COND}.part").exists()
    assert not (trades_dir / f"{COND}.state.json").exists()


def test_zero_trade_condition_writes_a_valid_empty_file(api, trades_dir):
    api.serve(COND, [], per_page=2)
    [res] = run_backfill(COND)
    assert (res["cached"], res["pages"]) == (False, 1)
    assert T.load_trades(COND) == []
    with gzip.open(trades_dir / f"{COND}.ndjson.gz", "rb") as f:
        assert f.read() == b""
    assert not (trades_dir / f"{COND}.part").exists()


@pytest.mark.parametrize(
    "pagination",
    [
        {"has_more": True},
        {"has_more": True, "next_cursor": None},
        {"has_more": True, "next_cursor": ""},
    ],
)
def test_has_more_without_a_cursor_fails_and_writes_no_final_file(api, trades_dir, pagination):
    api.feeds[COND] = [{"data": [raw_trade(COND, 0)], "pagination": pagination}]
    with pytest.raises(RuntimeError, match="without next_cursor"):
        run_backfill(COND)
    assert not (trades_dir / f"{COND}.ndjson.gz").exists()


@pytest.mark.parametrize(
    "next_cursors",
    [["c1", "c1"], ["c1", "c2", "c1"]],
    ids=["self-loop", "two-cursor-cycle"],
)
def test_repeated_cursor_fails_and_writes_no_final_file(api, trades_dir, next_cursors):
    api.feeds[COND] = [
        {"data": [raw_trade(COND, i)], "pagination": {"has_more": True, "next_cursor": c}}
        for i, c in enumerate(next_cursors)
    ]
    with pytest.raises(RuntimeError, match="repeated"):
        run_backfill(COND)
    assert not (trades_dir / f"{COND}.ndjson.gz").exists()


def test_part_shorter_than_its_checkpoint_refuses_to_resume(api, trades_dir):
    trades_dir.mkdir()
    (trades_dir / f"{COND}.part").write_bytes(b"x" * 10)
    checkpoint = {"cursor": "c1", "part_bytes": 100, "pages": 1, "complete": False}
    (trades_dir / f"{COND}.state.json").write_text(json.dumps(checkpoint))
    with pytest.raises(RuntimeError, match="shorter than its checkpoint"):
        run_backfill(COND)
    assert api.requests == []
    assert (trades_dir / f"{COND}.part").read_bytes() == b"x" * 10


def test_conditions_are_written_to_their_own_files(api, trades_dir):
    a = api.serve(COND, [raw_trade(COND, i) for i in range(3)], per_page=2)
    b = api.serve(OTHER, [raw_trade(OTHER, i, size=7) for i in range(4)], per_page=3)
    results = T.backfill(
        [
            {"condition_id": COND, "volume": VOLUMES[COND]},
            {"condition_id": OTHER, "volume": VOLUMES[OTHER]},
        ]
    )
    assert [r["condition_id"] for r in results] == [COND, OTHER]
    assert T.load_trades(COND) == projected(a)
    assert T.load_trades(OTHER) == projected(b)


# The backfill command (cli.py)


@pytest.fixture
def cli_scope(tmp_path, monkeypatch, trades_dir):
    """Point the backfill command at a temp manifest, scope snapshot and catalogue cache."""
    manifest, scope_csv, cache = (
        tmp_path / "manifest.json",
        tmp_path / "scope.csv",
        tmp_path / "gamma_events.json",
    )
    monkeypatch.setattr(cli, "MANIFEST", manifest)
    monkeypatch.setattr(cli, "SCOPE_CSV", scope_csv)
    monkeypatch.setattr(cli, "CACHE", cache)

    def write(events, scope, pilot=()):
        manifest.write_text(json.dumps({"pilot": list(pilot)}))
        with scope_csv.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=["event_slug", "status"])
            w.writeheader()
            w.writerows({"event_slug": s, "status": st} for s, st in scope)
        cache.write_text(json.dumps(events))

    return write


def test_backfill_command_prints_a_row_per_market_and_exits_zero(api, cli_scope, capsys):
    cli_scope(
        [
            gevent("inc-a", [gmarket("mkt-a", COND, volume="15")]),
            gevent("inc-b", [gmarket("mkt-b", OTHER, volume="7")]),
        ],
        [("inc-a", "included"), ("inc-b", "included")],
    )
    api.serve(COND, [raw_trade(COND, i, size=s) for i, s in enumerate([10, 5])], per_page=1)
    api.serve(OTHER, [raw_trade(OTHER, 0, size=7)], per_page=500)
    assert cli.main(["backfill"]) == 0
    out = capsys.readouterr().out
    assert "mkt-a" in out and "mkt-b" in out
    assert out.count(" pass") == 2 and "FAIL" not in out


def test_backfill_command_exits_one_when_a_market_misses_its_volume(
    api, cli_scope, trades_dir, capsys
):
    cli_scope([gevent("inc-a", [gmarket("mkt-a", COND, volume="100")])], [("inc-a", "included")])
    api.serve(COND, [raw_trade(COND, 0, size=15)], per_page=500)
    assert cli.main(["backfill"]) == 1
    assert "FAIL" in capsys.readouterr().err
    assert (trades_dir / f"{COND}.failed.ndjson.gz").exists()
    assert not (trades_dir / f"{COND}.ndjson.gz").exists()


def test_backfill_pilot_runs_only_the_manifest_pilot_markets(api, cli_scope):
    cli_scope(
        [
            gevent("inc-a", [gmarket("mkt-a", COND, volume="15")]),
            gevent("inc-b", [gmarket("mkt-b", OTHER, volume="7")]),
        ],
        [("inc-a", "included"), ("inc-b", "included")],
        pilot=["mkt-b"],
    )
    api.serve(OTHER, [raw_trade(OTHER, 0, size=7)], per_page=500)
    assert cli.main(["backfill", "--pilot"]) == 0
    assert {cond for cond, _ in api.requests} == {OTHER}


def test_backfill_pilot_slug_outside_scope_is_an_error_before_any_fetch(api, cli_scope):
    cli_scope(
        [gevent("inc-a", [gmarket("mkt-a", COND)])],
        [("inc-a", "included")],
        pilot=["not-in-scope"],
    )
    with pytest.raises(SystemExit, match="pilot markets not in scope"):
        cli.main(["backfill", "--pilot"])
    assert api.requests == []


# Local regression on the real Senegal-Iraq data, skipped when the files are not present


def test_senegal_iraq_local_totals_match_the_spike(monkeypatch):
    catalog = DATA / "catalog" / "gamma_events.json"
    if not catalog.exists():
        pytest.skip("data/catalog/gamma_events.json is not present")
    with (REF / "world_cup_2026_scope.csv").open(newline="") as f:
        scope = list(csv.DictReader(f))
    events = json.loads(catalog.read_text())
    markets = [
        m
        for m in T.in_scope_markets(events, scope)
        if m["event_slug"] == "fifwc-sen-irq-2026-06-26"
    ]
    trades_dir = DATA / "trades"
    if not all((trades_dir / f"{m['condition_id']}.ndjson.gz").exists() for m in markets):
        pytest.skip("data/trades has no backfilled files for the Senegal-Iraq markets")
    assert len(markets) == 3
    monkeypatch.setattr(T, "TRADES_DIR", trades_dir)

    total = {
        "trades": 0,
        "contracts": Decimal(0),
        "taker_cost": Decimal(0),
        "taker_pnl": Decimal(0),
        "platform_fee": Decimal(0),
        "platform_fee_high": Decimal(0),
    }
    for m in markets:
        out = T.summarize(T.load_trades(m["condition_id"]), m, periods=load_periods())
        for key in total:
            total[key] += out[key]

    assert total["trades"] == 16011
    assert total["contracts"].quantize(CENT) == Decimal("5879645.19")
    assert total["taker_cost"].quantize(CENT) == Decimal("3004680.90")
    assert total["taker_pnl"].quantize(CENT) == Decimal("167947.06")
    assert total["platform_fee"].quantize(CENT) == Decimal("15699.48")  # all in the 0.03 period
    # The markets were created on 2026-04-06 and trade from then, so about ten early trades fall in the
    # V1 to V2 cutover span, where a V1 netted or min-base candidate may apply: the high bound is above.
    assert total["platform_fee_high"].quantize(CENT) == Decimal("15701.10")


# Review round: gate, duplicates, fail fast, page cap, integrity, CLI memory


def test_volume_mismatch_is_kept_as_failed_and_a_rerun_refetches(api, trades_dir):
    api.serve(COND, [raw_trade(COND, i) for i in range(4)], per_page=2)  # sums to 40
    VOLUMES[COND] = "1000"
    [res] = run_backfill(COND)
    assert res["passes"] is False
    assert not (trades_dir / f"{COND}.ndjson.gz").exists()
    assert (trades_dir / f"{COND}.failed.ndjson.gz").exists()
    assert not (trades_dir / f"{COND}.part").exists()
    api.requests.clear()
    VOLUMES[COND] = "40"
    [res] = run_backfill(COND)
    assert api.requests and res["cached"] is False and res["passes"] is True


def test_zero_rows_for_a_market_with_volume_does_not_finalise(api, trades_dir):
    api.serve(COND, [], per_page=500)
    VOLUMES[COND] = "500"
    [res] = run_backfill(COND)
    assert res["passes"] is False
    assert not (trades_dir / f"{COND}.ndjson.gz").exists()


def test_exact_duplicate_rows_are_counted_and_kept(api, trades_dir):
    row = raw_trade(COND, 0)
    api.serve(COND, [row, dict(row)], per_page=500)
    [res] = run_backfill(COND)
    assert res["rows"] == 2 and res["duplicates"] == 1 and res["passes"] is True


def test_a_volume_miss_does_not_stop_the_other_markets(api, trades_dir):
    api.serve(COND, [raw_trade(COND, 0)], per_page=500)
    api.serve(OTHER, [raw_trade(OTHER, 0)], per_page=500)
    markets = [{"condition_id": COND, "volume": "999"}, {"condition_id": OTHER, "volume": "10"}]
    assert [r["passes"] for r in T.backfill(markets, workers=1)] == [False, True]


def test_first_failed_condition_cancels_the_queued_ones(api, trades_dir, monkeypatch):
    monkeypatch.setattr(T, "MAX_PAGES", 0)  # the first condition errors before any request
    api.serve(COND, [raw_trade(COND, 0)], per_page=500)
    api.serve(OTHER, [raw_trade(OTHER, 0)], per_page=500)
    markets = [{"condition_id": COND, "volume": "10"}, {"condition_id": OTHER, "volume": "10"}]
    with pytest.raises(T.BackfillError):
        T.backfill(markets, workers=1)
    assert not api.requests


def test_page_cap_stops_a_runaway_feed(api, trades_dir, monkeypatch):
    monkeypatch.setattr(T, "MAX_PAGES", 2)
    api.serve(COND, [raw_trade(COND, i) for i in range(6)], per_page=2)  # three pages
    with pytest.raises(T.BackfillError, match="more than 2 pages"):
        run_backfill(COND)


def test_backfill_command_does_not_load_trade_rows(api, cli_scope, monkeypatch, capsys):
    cli_scope([gevent("inc-a", [gmarket("mkt-a", COND, volume="10")])], [("inc-a", "included")])
    api.serve(COND, [raw_trade(COND, 0)], per_page=500)
    monkeypatch.setattr(T, "load_trades", lambda cond: pytest.fail("backfill loaded rows"))
    assert cli.main(["backfill"]) == 0


def test_included_scope_row_without_a_cached_event_raises():
    with pytest.raises(ValueError, match="no cached event"):
        T.in_scope_markets([], [{"event_slug": "ghost", "status": "included"}])


def test_duplicate_condition_ids_in_scope_raise():
    events = [gevent("a", [gmarket("m1")]), gevent("b", [gmarket("m2")])]
    scope = [{"event_slug": "a", "status": "included"}, {"event_slug": "b", "status": "included"}]
    with pytest.raises(ValueError, match="duplicate condition"):
        T.in_scope_markets(events, scope)


def test_fee_type_without_a_usable_schedule_raises():
    m = gmarket("m1")
    m["feeSchedule"] = None
    with pytest.raises(ValueError, match="feeSchedule"):
        T.in_scope_markets([gevent("a", [m])], [{"event_slug": "a", "status": "included"}])


def test_backfill_raises_the_real_error_not_a_queued_conditions_not_started(monkeypatch):
    def fail_first(cond, volume):
        if cond == COND:
            raise RuntimeError("boom")
        raise AssertionError("a queued condition must not run after the failure")

    monkeypatch.setattr(T, "_backfill_condition", fail_first)
    with pytest.raises(RuntimeError, match="boom"):
        T.backfill(
            [{"condition_id": COND, "volume": "1"}, {"condition_id": OTHER, "volume": "1"}],
            workers=1,
        )


def test_fee_sample_fails_up_front_for_a_fee_type_with_no_measured_periods(api, cli_scope, capsys):
    market = gmarket("mkt-a", COND, volume="10")
    market["feeType"] = "mystery_fees"  # not in the periods file
    cli_scope([gevent("inc-a", [market])], [("inc-a", "included")])
    assert cli.main(["fee-sample", "--n", "5"]) == 1
    err = capsys.readouterr().err
    assert "no measured periods" in err and "mystery_fees" in err
    assert api.requests == []  # nothing fetched or sampled


# No volume key (no reference) versus an explicit zero volume


def test_absent_volume_key_is_no_reference_and_explicit_zero_stays_zero():
    absent = gmarket("absent")
    del absent["volume"]
    events = [gevent("inc", [absent, gmarket("zero", cond=OTHER, volume="0")])]
    scope = [{"event_slug": "inc", "status": "included"}]
    volumes = {m["market_slug"]: m["volume"] for m in T.in_scope_markets(events, scope)}
    assert volumes == {"absent": None, "zero": "0"}


def test_market_without_volume_is_finalised_unchecked(api, trades_dir):
    api.serve(COND, [raw_trade(COND, i) for i in range(3)], per_page=2)
    [res] = T.backfill([{"condition_id": COND, "volume": None}], workers=1)
    assert res["passes"] is True and res["volume"] is None and res["ratio"] is None
    assert (trades_dir / f"{COND}.ndjson.gz").exists()
    assert not (trades_dir / f"{COND}.failed.ndjson.gz").exists()


def test_backfill_command_reports_no_reference_not_fail(api, cli_scope, capsys):
    absent = gmarket("mkt-a", COND)
    del absent["volume"]
    cli_scope([gevent("inc-a", [absent])], [("inc-a", "included")])
    api.serve(COND, [raw_trade(COND, 0, size=15)], per_page=500)
    assert cli.main(["backfill"]) == 0
    out = capsys.readouterr().out
    assert "no reference" in out and "FAIL" not in out

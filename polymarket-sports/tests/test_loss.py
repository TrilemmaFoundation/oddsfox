"""Polymarket loss edition: valuation, fees, exclusions, segments, traders, dbt gates and export.

The warehouse is synthetic and built through the real dbt build in a temporary directory, so these
tests need no network and no local data/. Expected values are hand-worked or come from an
independent model that uses fees.schedule_at. The local Senegal-Iraq check is skipped without data/.
"""

from __future__ import annotations

import csv
import gzip
import hashlib
import json
import re
import shutil
import unittest
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from polymarket_sports.discovery import ROOT, SCOPE_COLUMNS
from polymarket_sports.export import (
    MIN_DAILY_TRADES,
    _daily_periods,
    _guard,
    _small_trade_counts,
    _tests_passed,
    export_edition,
)
from polymarket_sports.fees import fee_range, load_periods, platform_fee, schedule_at
from polymarket_sports.warehouse import BUILD_MARKER, build_warehouse, competition, connect

MANIFEST = ROOT / "data_reference" / "world_cup_2026.json"
FIXTURES = ROOT.parent / "kalshi-sports" / "data_reference" / "fifa_2026_fixtures.csv"
CONTEXT = ROOT / "data_reference" / "fifa_world_cup_2026_polymarket_external_context.json"
NOW = datetime(2026, 12, 14, 10, 0, tzinfo=UTC)
ZERO = Decimal(0)
CENT = Decimal("0.01")
TOLERANCE = Decimal("0.000000001")
ADDRESS = re.compile(r"0x[0-9a-fA-F]{40}")  # also the start of a 0x + 64-hex transaction hash

# Synthetic fee periods, in the shape of data_reference/polymarket_fee_periods.json.
CUTOVER_END = "2026-05-28T20:34:17Z"  # every market had moved to V2 by this bracket end
PERIODS = {
    "fee_types": {
        "sports_fees_v2": [
            {
                "effective_at": "2026-04-01T00:00:00Z",
                "effective_by": "2026-04-01T00:00:00Z",
                "rate": 0,
                "exponent": 1,
                "exchange": "V1",
            },
            {
                "effective_at": "2026-05-01T00:00:00Z",
                "effective_by": "2026-05-01T01:00:00Z",
                "rate": 0.03,
                "exponent": 1,
                "exchange": "V2",
            },
            {
                "effective_at": "2026-06-20T00:00:00Z",
                "effective_by": "2026-06-20T01:00:00Z",
                "rate": 0.05,
                "exponent": 1,
                "exchange": "V2",
            },
        ],
        "cohort_fees": [  # the measured cohorts, with the same instants (see the periods file)
            {
                "effective_at": "2025-07-02T22:46:41Z",
                "effective_by": "2025-07-02T22:46:41Z",
                "rate": 0,
                "exponent": 1,
                "exchange": "V1",
                "neg_risk": True,
                "market_created_before": "2026-04-06T22:18:47Z",
                "effective_until": CUTOVER_END,
            },
            {
                "effective_at": "2026-04-06T22:18:47Z",
                "effective_by": "2026-04-06T22:18:47Z",
                "rate": 0.06,
                "exponent": 1,
                "base": "p(1-p)",
                "exchange": "V1",
                "neg_risk": True,
                "side": "BUY",
                "fee_in_shares": True,
                "market_created_from": "2026-04-06T22:18:47Z",
                "effective_until": CUTOVER_END,
            },
            {
                "effective_at": "2026-04-06T22:18:47Z",
                "effective_by": "2026-04-06T22:18:47Z",
                "rate": 0.1,
                "exponent": 1,
                "base": "min(p,1-p)",
                "exchange": "V1",
                "neg_risk": True,
                "side": "SELL",
                "market_created_from": "2026-04-06T22:18:47Z",
                "effective_until": CUTOVER_END,
            },
            {
                "effective_at": "2025-11-07T21:32:33Z",
                "effective_by": "2025-11-07T21:32:33Z",
                "rate": 0,
                "exponent": 1,
                "exchange": "V1",
                "neg_risk": False,
                "market_created_before": "2026-04-23T00:00:00Z",
                "effective_until": CUTOVER_END,
            },
            {
                "effective_at": "2026-04-23T00:00:00Z",
                "effective_by": "2026-04-23T17:08:00Z",
                "rate": 0.06,
                "exponent": 1,
                "base": "p(1-p)",
                "exchange": "V1",
                "neg_risk": False,
                "side": "BUY",
                "fee_in_shares": True,
                "market_created_from": "2026-04-23T00:00:00Z",
                "effective_until": CUTOVER_END,
            },
            {
                "effective_at": "2026-04-23T00:00:00Z",
                "effective_by": "2026-04-24T16:35:32Z",
                "rate": 0.1,
                "exponent": 1,
                "base": "min(p,1-p)",
                "exchange": "V1",
                "neg_risk": False,
                "side": "SELL",
                "market_created_from": "2026-04-23T00:00:00Z",
                "effective_until": CUTOVER_END,
            },
            {
                "effective_at": "2026-04-12T22:17:39Z",
                "effective_by": "2026-05-28T20:34:17Z",
                "rate": 0.03,
                "exponent": 1,
                "exchange": "V2",
            },
            {
                "effective_at": "2026-07-10T02:30:41Z",
                "effective_by": "2026-07-10T03:29:41Z",
                "rate": 0.05,
                "exponent": 1,
                "exchange": "V2",
            },
        ],
        "sports_fees_v3": [
            {
                "effective_at": "2026-07-11T10:09:58Z",
                "effective_by": "2026-07-11T10:09:58Z",
                "rate": 0.05,
                "exponent": 2,
                "exchange": "V2",
            },
        ],
    },
}

# key -> (event slug, slug suffix, sportsMarketType, feeType, uma status, outcome prices)
MARKETS = {
    "mex_ml": (
        "fifwc-mex-rsa-2026-06-11",
        "mex",
        "moneyline",
        "sports_fees_v2",
        "resolved",
        ["1", "0"],
    ),
    "mex_draw": (
        "fifwc-mex-rsa-2026-06-11",
        "draw",
        "moneyline",
        "sports_fees_v2",
        "resolved",
        ["0.5", "0.5"],
    ),
    "rsa_ml": (
        "fifwc-mex-rsa-2026-06-11",
        "rsa",
        "moneyline",
        "sports_fees_v2",
        "resolved",
        ["0", "1"],
    ),
    "mex_tot": (
        "fifwc-mex-rsa-2026-06-11",
        "totals-2pt5",
        "totals",
        "sports_fees_v2",
        "resolved",
        ["0", "1"],
    ),
    "civ_ml": (
        "fifwc-civ-ecu-2026-06-14",
        "civ",
        "moneyline",
        "sports_fees_v2",
        "resolved",
        ["1", "0"],
    ),
    "ecu_ml": (
        "fifwc-civ-ecu-2026-06-14",
        "ecu",
        "moneyline",
        "sports_fees_v2",
        "resolved",
        ["0", "1"],
    ),
    "esp_ml": (
        "fifwc-esp-arg-2026-07-19",
        "esp",
        "moneyline",
        "sports_fees_v2",
        "resolved",
        ["1", "0"],
    ),
    "arg_ml": (
        "fifwc-esp-arg-2026-07-19",
        "arg",
        "moneyline",
        "sports_fees_v2",
        "resolved",
        ["0", "1"],
    ),
    "esp_failed": (
        "fifwc-esp-arg-2026-07-19",
        "failed",
        "totals",
        "sports_fees_v2",
        "resolved",
        ["0", "1"],
    ),
    "spain": ("world-cup-winner", "spain", None, "sports_fees_v2", "resolved", ["0.37", "0.63"]),
    "spain_prop": (
        "world-cup-winner",
        "proposed",
        None,
        "sports_fees_v2",
        "proposed",
        ["0.6", "0.4"],
    ),
    "spain_none": ("world-cup-winner", "no-tokens", None, None, None, []),
    "zero_vol": ("world-cup-winner", "zero", None, "sports_fees_v2", "resolved", ["1", "0"]),
    "zero_feed": ("world-cup-winner", "zerofeed", None, "sports_fees_v2", "resolved", ["1", "0"]),
    "novol": ("world-cup-winner", "novol", None, "sports_fees_v2", "resolved", []),
    "golden": ("world-cup-golden-boot", "winner", None, "sports_fees_v3", "resolved", ["0", "1"]),
    "assists": (
        "world-cup-assists-leader",
        "player",
        None,
        "sports_fees_v3",
        "resolved",
        ["1", "0"],
    ),
    "politics": (
        "world-cup-top-scorer-nation",
        "nation",
        None,
        "politics_fees",
        "resolved",
        ["1", "0"],
    ),
    "coh_neg_new": (
        "world-cup-winner",
        "cohort-neg-new",
        None,
        "cohort_fees",
        "resolved",
        ["1", "0"],
    ),
    "coh_neg_old": (
        "world-cup-winner",
        "cohort-neg-old",
        None,
        "cohort_fees",
        "resolved",
        ["1", "0"],
    ),
    "coh_non_new": (
        "world-cup-winner",
        "cohort-non-new",
        None,
        "cohort_fees",
        "resolved",
        ["1", "0"],
    ),
    "coh_non_old": (
        "world-cup-winner",
        "cohort-non-old",
        None,
        "cohort_fees",
        "resolved",
        ["1", "0"],
    ),
}
# Gamma's negRisk and createdAt for the fee cohort markets (other markets: negRisk false, no createdAt)
MARKET_COHORT = {
    "coh_neg_new": {"negRisk": True, "createdAt": "2026-04-10T00:00:00Z"},
    "coh_neg_old": {"negRisk": True, "createdAt": "2026-03-01T00:00:00Z"},
    "coh_non_new": {"negRisk": False, "createdAt": "2026-04-25T00:00:00Z"},
    "coh_non_old": {"negRisk": False, "createdAt": "2026-03-01T00:00:00Z"},
}
EVENTS = {  # slug -> (title, scope, match number or None)
    "fifwc-mex-rsa-2026-06-11": ("Mexico vs. South Africa", "fixture", 1),
    "fifwc-civ-ecu-2026-06-14": ("Ivory Coast vs. Ecuador", "fixture", 9),
    "fifwc-esp-arg-2026-07-19": ("Spain vs. Argentina", "fixture", 104),
    "world-cup-winner": ("World Cup winner", "tournament", None),
    "world-cup-golden-boot": ("Golden boot", "tournament", None),
    "world-cup-assists-leader": ("Assists leader", "tournament", None),
    "world-cup-top-scorer-nation": ("Top scorer nation", "tournament", None),
}
NO_VOLUME = {"ecu_ml", "novol"}  # Gamma has no volume key: no reference, trades still valued
FILE_ONLY = {"zero_vol"}  # a trade file with no rows, for a market with reported volume 0
FAILED_FEED = {"esp_failed"}  # its trade file is kept as .failed, and silver still loads it

# Hand-worked trades: (name, market, token index, side, price, size, UTC time, taker name).
HAND = [
    ("buy_win", "mex_ml", 0, "BUY", "0.30", "100", "2026-06-01T12:00:00Z", "WC"),
    ("sell_loss", "mex_ml", 0, "SELL", "0.40", "10", "2026-06-01T13:00:00Z", "WA"),
    ("buy_loss", "rsa_ml", 0, "BUY", "0.50", "10", "2026-06-02T12:00:00Z", "WB"),
    ("sell_win", "rsa_ml", 0, "SELL", "0.40", "10", "2026-06-02T13:00:00Z", "WB"),
    ("draw_breakeven", "mex_draw", 0, "BUY", "0.50", "20", "2026-06-03T12:00:00Z", "WD"),
    ("window_low_zero", "mex_ml", 0, "BUY", "0.30", "100", "2026-05-01T00:30:00Z", "WC"),
    ("window_0.03_0.05", "mex_ml", 0, "BUY", "0.50", "10", "2026-06-20T00:30:00Z", "WC"),
    ("window_big", "mex_ml", 0, "BUY", "0.50", "1000", "2026-06-20T00:45:00Z", "WC"),
    ("before_kickoff", "mex_ml", 0, "BUY", "0.50", "2", "2026-06-11T18:59:59Z", "WE"),
    ("at_kickoff", "mex_ml", 0, "BUY", "0.50", "2", "2026-06-11T19:00:00Z", "WE"),
    ("edge_0.05", "civ_ml", 0, "BUY", "0.05", "1", "2026-06-06T10:00:00Z", "WE"),
    ("edge_0.06", "civ_ml", 0, "BUY", "0.06", "1", "2026-06-06T10:01:00Z", "WE"),
    ("edge_0.94", "civ_ml", 0, "BUY", "0.94", "1", "2026-06-06T10:02:00Z", "WE"),
    ("edge_0.95", "civ_ml", 0, "BUY", "0.95", "1", "2026-06-06T10:03:00Z", "WE"),
    # SELL at 0.95 is a taker buy at 0.05, and SELL at 0.94 a taker buy at 0.06: the bucket edges.
    ("sell_edge_95", "civ_ml", 0, "SELL", "0.95", "1", "2026-06-06T10:04:00Z", "WE"),
    ("sell_edge_94", "civ_ml", 0, "SELL", "0.94", "1", "2026-06-06T10:05:00Z", "WE"),
    ("v3_exponent_two", "golden", 0, "BUY", "0.40", "100", "2026-07-15T12:00:00Z", "WG"),
    ("before_first_v2", "mex_ml", 0, "BUY", "0.30", "1", "2026-03-01T12:00:00Z", "WF"),
    ("before_first_v3", "golden", 0, "BUY", "0.40", "1", "2026-07-10T14:34:00Z", "WG"),
    ("scalar_buy_loss", "spain", 0, "BUY", "0.50", "10", "2026-05-01T12:00:00Z", "WH"),
    ("scalar_sell_even", "spain", 0, "SELL", "0.37", "10", "2026-05-02T12:00:00Z", "WI"),
    ("politics_a", "politics", 0, "BUY", "0.50", "1", "2026-06-05T12:00:00Z", "WJ"),
    ("politics_b", "politics", 0, "BUY", "0.50", "1", "2026-06-05T13:00:00Z", "WJ"),
    ("unresolved", "spain_prop", 0, "BUY", "0.60", "1", "2026-06-07T12:00:00Z", "WK"),
    ("esp_feed", "esp_failed", 0, "BUY", "0.50", "1", "2026-07-18T12:00:00Z", "WM"),
    ("zero_feed_trade", "zero_feed", 0, "BUY", "0.50", "1", "2026-06-08T12:00:00Z", "WN"),
    # Four trades on a market with no volume key: a team with fewer than 10 trades is dropped.
    ("ecu_0", "ecu_ml", 0, "BUY", "0.40", "10", "2026-06-06T11:00:00Z", "WO"),
    ("ecu_1", "ecu_ml", 0, "BUY", "0.40", "10", "2026-06-06T11:01:00Z", "WO"),
    ("ecu_2", "ecu_ml", 0, "BUY", "0.40", "10", "2026-06-06T11:02:00Z", "WO"),
    ("ecu_3", "ecu_ml", 0, "BUY", "0.40", "10", "2026-06-06T11:03:00Z", "WO"),
]
# Fee cohorts and boundaries, with exact expected fees (see ValuationTests.test_cohort_fees).
# Netted BUY: 97 net shares at 0.5 is 100 gross, so the fee is 0.06 x 100 x 0.25 = 1.5 (= 3 x 0.5).
COHORT = [
    ("coh_netted_buy", "coh_neg_new", 0, "BUY", "0.5", "97", "2026-04-07T12:00:00Z", "XA"),
    ("coh_sell_min_base", "coh_neg_new", 0, "SELL", "0.8", "50", "2026-04-20T12:00:00Z", "XB"),
    ("coh_v1_zero_and_v2", "coh_non_old", 0, "BUY", "0.5", "100", "2026-05-01T12:00:00Z", "XC"),
    ("coh_v2_after_v1_ends", "coh_neg_old", 0, "BUY", "0.5", "100", "2026-06-01T12:00:00Z", "XD"),
    ("coh_v2_start", "coh_neg_old", 0, "BUY", "0.5", "100", "2026-04-12T22:17:39Z", "XE"),
    ("coh_sell_before_until", "coh_non_new", 0, "SELL", "0.8", "100", "2026-05-28T20:34:16Z", "XF"),
    ("coh_sell_at_until", "coh_non_new", 0, "SELL", "0.8", "100", "2026-05-28T20:34:17Z", "XG"),
    ("coh_july_start", "coh_non_old", 0, "BUY", "0.5", "100", "2026-07-10T02:30:41Z", "XH"),
    ("coh_july_end", "coh_non_old", 0, "BUY", "0.5", "100", "2026-07-10T03:29:41Z", "XI"),
]
HAND += COHORT

BULK_MARKETS = ["mex_ml", "rsa_ml", "civ_ml", "esp_ml", "mex_tot", "spain"]
BULK_PRICES = [
    "0.03",
    "0.08",
    "0.15",
    "0.25",
    "0.35",
    "0.45",
    "0.55",
    "0.65",
    "0.75",
    "0.85",
    "0.93",
    "0.97",
]  # one price per bucket: 12 buckets, 10 bulk trades each
SIZE_COSTS = [5, 50, 500, 5000, 20000, 40000, 75000, 150000]  # one cost per size bucket
SMALL = [("golden", "small_g", 4), ("assists", "small_a", 5)]  # other = 1 + 4 + 5 = 10: kept
SMALL_FOLDED = [("golden", "small_g", 1), ("assists", "small_a", 1)]  # other = 1 + 1 + 1 = 3
MATCH_OF = {
    "fifwc-mex-rsa-2026-06-11": 1,
    "fifwc-civ-ecu-2026-06-14": 9,
    "fifwc-esp-arg-2026-07-19": 104,
}
EXCLUDED_TRADES = 5  # politics_a, politics_b, unresolved, before_first_v2, before_first_v3


def utc(iso: str) -> datetime:
    return datetime.fromisoformat(iso.replace("Z", "+00:00"))


def kickoffs() -> dict[int, datetime]:
    with FIXTURES.open(newline="") as records:
        return {int(r["match_number"]): utc(r["kickoff_utc"]) for r in csv.DictReader(records)}


def condition_id(key: str) -> str:
    return "0x" + hashlib.sha256(f"cond:{key}".encode()).hexdigest()


def token_id(key: str, index: int) -> str:
    return str(10**60 + 2 * sorted(MARKETS).index(key) + index)


def taker_address(name: str) -> str:
    return "0x" + hashlib.sha256(f"taker:{name}".encode()).hexdigest()[:40]


def make_trades(small=SMALL) -> list[dict]:
    kickoff = kickoffs()
    raw = [
        dict(name=n, market=m, index=i, side=s, price=p, size=z, when=w, taker=k)
        for n, m, i, s, p, z, w, k in HAND
    ]
    for k in range(120):  # bulk: every price and size bucket and both kickoff phases get 10+
        market = BULK_MARKETS[k % len(BULK_MARKETS)]
        price = BULK_PRICES[k % len(BULK_PRICES)]
        size = (Decimal(SIZE_COSTS[k % len(SIZE_COSTS)]) / Decimal(price)).quantize(CENT)
        if market == "spain":
            when = datetime(2026, 5, 10, tzinfo=UTC) + timedelta(minutes=k)
        else:
            kick = kickoff[MATCH_OF[MARKETS[market][0]]]
            pre = (k // len(BULK_PRICES)) % 2 == 0
            when = (
                kick - timedelta(days=1, minutes=k) if pre else kick + timedelta(days=1, minutes=k)
            )
        raw.append(
            dict(
                name=f"bulk{k}",
                market=market,
                index=k % 2,
                side="BUY",
                price=price,
                size=f"{size}",
                when=when.strftime("%Y-%m-%dT%H:%M:%SZ"),
                taker=f"bulk{k % 40}",
            )
        )
    for market, prefix, count in small:
        for k in range(count):
            raw.append(
                dict(
                    name=f"{prefix}{k}",
                    market=market,
                    index=0,
                    side="BUY",
                    price="0.4",
                    size="10",
                    when=f"2026-07-16T12:{k:02d}:00Z",
                    taker=f"{prefix}{k}",
                )
            )
    for serial, t in enumerate(raw, start=1):
        t["serial"] = serial
        t["condition"] = condition_id(t["market"])
        t["token"] = token_id(t["market"], t["index"])
        t["taker_address"] = taker_address(t["taker"])
        t["epoch"] = int(utc(t["when"]).timestamp())
        t["size_d"] = Decimal(t["size"])
        t["price_d"] = Decimal(t["price"])
    return raw


def volumes_of(trades: list[dict]) -> dict[str, Decimal]:
    """Gamma's reported volume per market: the feed's sum, with three deliberate differences."""
    volumes: dict[str, Decimal] = defaultdict(Decimal)
    for t in trades:
        volumes[t["market"]] += t["size_d"]
    volumes["esp_failed"] = Decimal(2)  # feed 1 against reported 2: a volume mismatch of one
    volumes["zero_feed"] = Decimal(0)  # feed 1 against reported 0: a mismatch
    return volumes


TRADES = make_trades()
TRADE = {t["name"]: t for t in TRADES}
VOLUME = volumes_of(TRADES)


def gamma_market(key: str, volumes: dict) -> dict:
    event, suffix, kind, fee, uma, prices = MARKETS[key]
    tokens = [token_id(key, i) for i in range(len(prices))]
    market = {
        "conditionId": condition_id(key),
        "slug": f"{event}-{suffix}",
        "clobTokenIds": json.dumps(tokens),
        "outcomePrices": json.dumps(prices),
        "feeType": fee,
        "sportsMarketType": kind,
        "umaResolutionStatus": uma,
        "negRisk": False,
    }
    if key not in NO_VOLUME:
        market["volume"] = str(volumes[key])
    market.update(MARKET_COHORT.get(key, {}))
    return market


def write_inputs(root: Path, trades: list[dict], volumes: dict) -> dict[str, Path]:
    catalog = root / "catalog.json"
    catalog.write_text(
        json.dumps(
            [
                {
                    "slug": slug,
                    "title": title,
                    "markets": [
                        gamma_market(k, volumes) for k, v in MARKETS.items() if v[0] == slug
                    ],
                }
                for slug, (title, _scope, _match) in EVENTS.items()
            ]
        )
    )
    scope = root / "scope.csv"
    with scope.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=SCOPE_COLUMNS)
        writer.writeheader()
        for slug, (_title, kind, match) in EVENTS.items():
            writer.writerow(
                {
                    **{c: "" for c in SCOPE_COLUMNS},
                    "event_slug": slug,
                    "status": "included",
                    "scope": kind,
                    "match_number": match or "",
                }
            )
    periods = root / "periods.json"
    periods.write_text(json.dumps(PERIODS))
    trades_dir = root / "trades"
    trades_dir.mkdir()
    for key in MARKETS:
        rows_ = [t for t in trades if t["market"] == key]
        if key in FAILED_FEED:
            _write(trades_dir / f"{condition_id(key)}.failed.ndjson.gz", rows_)
        elif rows_ or key in FILE_ONLY:
            _write(trades_dir / f"{condition_id(key)}.ndjson.gz", rows_)
    # rsa_ml has a final file, so this stale .failed file must not load (final wins).
    _write(trades_dir / f"{condition_id('rsa_ml')}.failed.ndjson.gz", [_stale()])
    return {"catalog": catalog, "scope": scope, "periods": periods, "trades": trades_dir}


def _stale() -> dict:
    return {
        "serial": 900000,
        "condition": condition_id("rsa_ml"),
        "token": token_id("rsa_ml", 0),
        "taker_address": taker_address("stale"),
        "side": "BUY",
        "size_d": Decimal(7),
        "price_d": Decimal("0.5"),
        "epoch": int(utc("2026-06-02T12:00:00Z").timestamp()),
        "index": 0,
    }


def _write(path: Path, rows_: list[dict]):
    with gzip.open(path, "wt") as f:
        for t in rows_:
            f.write(
                json.dumps(
                    {
                        "transaction_hash": "0x"
                        + hashlib.sha256(f"tx{t['serial']}".encode()).hexdigest(),
                        "proxy_wallet": t["taker_address"],
                        "token_id": t["token"],
                        "condition_id": t["condition"],
                        "side": t["side"],
                        "size": float(t["size_d"]),
                        "price": float(t["price_d"]),
                        "timestamp": t["epoch"],
                        "outcome_index": t.get("index", 0),
                    }
                )
                + "\n"
            )


def rows(root: Path, sql: str) -> list[dict]:
    with connect(root, read_only=True) as db:
        cursor = db.execute(sql)
        names = [column[0] for column in cursor.description]
        return [dict(zip(names, row)) for row in cursor.fetchall()]


def gold_rows(root: Path) -> list[dict]:
    out = rows(root, "select *, cast(epoch(traded_at) as bigint) as traded_s from gold.trade_pnl")
    for row in out:
        row["traded_at"] = datetime.fromtimestamp(row["traded_s"], UTC)
    return out


def hand_row(gold: list[dict], name: str) -> dict:
    t = TRADE[name]
    found = [
        r
        for r in gold
        if r["condition_id"] == t["condition"]
        and r["traded_s"] == t["epoch"]
        and r["contracts"] == t["size_d"]
    ]
    assert len(found) == 1, name
    return found[0]


def cohort_of(key: str) -> tuple[bool, datetime | None]:
    """The fee cohort query fields of a market: its negRisk flag and createdAt."""
    extra = MARKET_COHORT.get(key, {})
    created = extra.get("createdAt")
    return extra.get("negRisk", False), utc(created) if created else None


def model_row(t: dict, periods: dict) -> dict:
    """Cost, payout, P&L and both fee bounds of one trade, from the docs and fees.schedule_at."""
    _event, _suffix, _kind, fee_type, _uma, prices = MARKETS[t["market"]]
    value = Decimal(prices[t["index"]])
    price = t["price_d"]
    if t["side"] == "BUY":
        cost, payout, restated = t["size_d"] * price, t["size_d"] * value, price
    else:
        cost, payout, restated = t["size_d"] * (1 - price), t["size_d"] * (1 - value), 1 - price
    neg_risk, created = cohort_of(t["market"])
    candidates = schedule_at(
        fee_type, utc(t["when"]), periods, neg_risk=neg_risk, side=t["side"], created_at=created
    )
    low, high = fee_range(candidates, t["size_d"], price)
    return {
        "cost": cost,
        "payout": payout,
        "pnl": payout - cost,
        "restated": restated,
        "losing": payout < cost,
        "fee_low": low,
        "fee_high": high,
    }


def close(actual, expected) -> bool:
    return abs(Decimal(str(actual)) - Decimal(str(expected))) <= TOLERANCE


def failed_dbt_tests(root: Path) -> set[str]:
    results = json.loads((root / "dbt-target" / "run_results.json").read_text())["results"]
    return {
        r["unique_id"]
        for r in results
        if r["unique_id"].startswith("test.") and r["status"] in ("fail", "error")
    }


def money(value) -> Decimal:
    return Decimal(str(value)).quantize(CENT, rounding=ROUND_HALF_UP)


class SyntheticWarehouse(unittest.TestCase):
    """One synthetic warehouse built through dbt, shared by the class. Guards copy it."""

    small = SMALL  # the series fold this fixture builds; subclasses may change it

    @classmethod
    def setUpClass(cls):
        scratch = TemporaryDirectory(prefix="polymarket-loss-template-")
        cls.addClassCleanup(scratch.cleanup)
        cls.template = Path(scratch.name) / "root"
        cls.template.mkdir()
        cls.trades = make_trades(cls.small)
        inputs = write_inputs(cls.template, cls.trades, volumes_of(cls.trades))
        build_warehouse(
            cls.template,
            catalog=inputs["catalog"],
            scope=inputs["scope"],
            trades=inputs["trades"],
            periods=inputs["periods"],
            manifest=MANIFEST,
        )
        cls.periods = load_periods(inputs["periods"])
        cls.gold = gold_rows(cls.template)

    def copy(self) -> Path:
        scratch = TemporaryDirectory(prefix="polymarket-loss-copy-")
        self.addCleanup(scratch.cleanup)
        root = Path(scratch.name) / "root"
        shutil.copytree(self.template, root, symlinks=True)
        return root

    def export(self, root: Path, context_dir: Path | None = None) -> Path:
        with connect(root, read_only=True) as db:
            if context_dir is None:
                return export_edition(db, root, competition(MANIFEST), now=NOW)
            with patch("polymarket_sports.export.REFERENCE", context_dir):
                return export_edition(db, root, competition(MANIFEST), now=NOW)


class ValuationTests(SyntheticWarehouse):
    def test_dbt_build_passes_every_model_and_test(self):
        self.assertEqual(failed_dbt_tests(self.template), set())

    def test_buy_sell_scalar_and_break_even(self):
        win = hand_row(self.gold, "buy_win")  # buys 100 at 0.30 on a winning token
        self.assertEqual(
            (win["taker_cost"], win["taker_payout"], win["taker_pnl"]),
            (Decimal("30"), Decimal("100"), Decimal("70")),
        )
        self.assertFalse(win["is_losing"])
        sell = hand_row(self.gold, "sell_loss")  # sells 10 at 0.40: the taker pays 0.60 each
        self.assertEqual(
            (sell["taker_price"], sell["taker_cost"], sell["taker_payout"]),
            (Decimal("0.6"), Decimal("6"), Decimal("0")),
        )
        self.assertTrue(sell["is_losing"])
        self.assertEqual(hand_row(self.gold, "sell_win")["taker_pnl"], Decimal("4"))
        draw = hand_row(self.gold, "draw_breakeven")  # 0.5 settlement, 20 at 0.50: exact zero
        self.assertEqual((draw["taker_cost"], draw["taker_pnl"]), (Decimal("10"), Decimal("0")))
        self.assertFalse(draw["is_losing"])
        self.assertEqual(draw["size_bucket"], "10_100")  # a cost of exactly 10 is not under 10
        scalar = hand_row(self.gold, "scalar_buy_loss")  # 10 at 0.50 settling at 0.37
        self.assertEqual(scalar["taker_pnl"], Decimal("-1.3"))
        self.assertTrue(scalar["is_losing"])
        even = hand_row(self.gold, "scalar_sell_even")  # sells at 0.37 against 0.37: break even
        self.assertEqual(even["taker_pnl"], Decimal("0"))
        self.assertFalse(even["is_losing"])

    def test_sell_price_buckets_use_the_restated_taker_price(self):
        # SELL at 0.95 buys the other side at 0.05, so it falls in 01-05, not 95-99.
        edge = hand_row(self.gold, "sell_edge_95")
        self.assertEqual((edge["taker_price"], edge["price_bucket"]), (Decimal("0.05"), "01-05"))
        edge = hand_row(self.gold, "sell_edge_94")  # 0.94 becomes 0.06, in 06-10
        self.assertEqual((edge["taker_price"], edge["price_bucket"]), (Decimal("0.06"), "06-10"))

    def test_fee_formula_and_change_windows(self):
        flat = hand_row(self.gold, "buy_win")  # 0.03 in force: 0.03 x 100 x 0.21
        self.assertEqual(
            (flat["taker_fee_low"], flat["taker_fee_high"]), (Decimal("0.63"), Decimal("0.63"))
        )
        self.assertEqual(flat["fee_candidates"], 1)  # 0.03 certain; no other candidate
        start = hand_row(self.gold, "window_low_zero")  # inside the window that starts 0.03
        self.assertEqual(
            (start["taker_fee_low"], start["taker_fee_high"]), (Decimal("0"), Decimal("0.63"))
        )
        self.assertEqual(start["fee_candidates"], 2)  # 0 (V1) certain and 0.03 possible
        change = hand_row(self.gold, "window_0.03_0.05")  # the window that moves 0.03 to 0.05
        self.assertEqual(
            (change["taker_fee_low"], change["taker_fee_high"]),
            (Decimal("0.075"), Decimal("0.125")),
        )
        big = hand_row(self.gold, "window_big")  # 1000 at 0.50: a wide low-high spread of 5
        self.assertEqual(
            (big["taker_fee_low"], big["taker_fee_high"]), (Decimal("7.5"), Decimal("12.5"))
        )
        v3 = hand_row(self.gold, "v3_exponent_two")  # 0.05 x 100 x 0.24 squared
        self.assertEqual(
            (v3["taker_fee_low"], v3["taker_fee_high"]), (Decimal("0.288"), Decimal("0.288"))
        )

    def test_every_valued_row_matches_the_independent_model(self):
        index = {(t["condition"], t["epoch"], t["size_d"]): t for t in self.trades}
        for row in self.gold:
            t = index[(row["condition_id"], row["traded_s"], row["contracts"])]
            model = model_row(t, self.periods)
            for field, value in (
                ("taker_cost", model["cost"]),
                ("taker_payout", model["payout"]),
                ("taker_pnl", model["pnl"]),
                ("taker_fee_low", model["fee_low"]),
                ("taker_fee_high", model["fee_high"]),
            ):
                self.assertTrue(close(row[field], value), (t["name"], field))
            self.assertEqual(row["is_losing"], model["losing"], t["name"])
            self.assertEqual(row["taker_price"], model["restated"], t["name"])

    def test_fees_agree_with_fees_schedule_at(self):
        index = {(t["condition"], t["epoch"], t["size_d"]): t for t in self.trades}
        for row in self.gold:
            t = index[(row["condition_id"], row["traded_s"], row["contracts"])]
            neg_risk, created = cohort_of(t["market"])
            candidates = schedule_at(
                row["fee_type"],
                row["traded_at"],
                self.periods,
                neg_risk=neg_risk,
                side=t["side"],
                created_at=created,
            )
            fees = [platform_fee(t["size_d"], t["price_d"], c) for c in candidates]
            self.assertTrue(close(row["taker_fee_low"], min(fees)), t["name"])
            self.assertTrue(close(row["taker_fee_high"], max(fees)), t["name"])

    def test_cohort_fees_and_boundaries_are_exact(self):
        # Hand-worked from the rule: the candidates per trade, then the least and greatest fee.
        cases = {
            "coh_netted_buy": ("1.5", "1.5"),  # 97 net at 0.5 = 100 gross; 0.06 x 100 x 0.25
            "coh_sell_min_base": ("0.24", "1.0"),  # V2 0.03 x 0.16; V1 0.10 x min(0.8, 0.2)
            "coh_v1_zero_and_v2": ("0", "0.75"),  # V1 zero cohort still possible; V2 0.03
            "coh_v2_after_v1_ends": ("0.75", "0.75"),  # V1 ended; only V2 0.03
            "coh_v2_start": ("0", "0.75"),  # V2 0.03 may start at this instant
            "coh_sell_before_until": (
                "0.48",
                "2.0",
            ),  # V1 SELL still possible one second before end
            "coh_sell_at_until": ("0.48", "0.48"),  # V1 ended at the instant
            "coh_july_start": ("0.75", "1.25"),  # 0.05 may start: 0.03 or 0.05
            "coh_july_end": ("1.25", "1.25"),  # 0.05 certainly in force at effective_by
        }
        for name, (low, high) in cases.items():
            row = hand_row(self.gold, name)
            self.assertTrue(close(row["taker_fee_low"], Decimal(low)), name)
            self.assertTrue(close(row["taker_fee_high"], Decimal(high)), name)
        netted = hand_row(self.gold, "coh_netted_buy")
        self.assertEqual(
            (netted["contracts"], netted["taker_cost"]), (Decimal(97), Decimal("48.5"))
        )

    def test_kickoff_boundary_and_bucket_edges(self):
        self.assertEqual(hand_row(self.gold, "before_kickoff")["phase"], "pre_match")
        self.assertEqual(hand_row(self.gold, "at_kickoff")["phase"], "in_play")
        for name, bucket in (
            ("edge_0.05", "01-05"),
            ("edge_0.06", "06-10"),
            ("edge_0.94", "91-94"),
            ("edge_0.95", "95-99"),
        ):
            self.assertEqual(hand_row(self.gold, name)["price_bucket"], bucket, name)

    def test_exclusions_and_every_trade_is_accounted_for(self):
        exclusions = {
            r["reason"]: r for r in rows(self.template, "select * from gold.valuation_exclusions")
        }
        self.assertNotIn("failed_download", exclusions)  # failed files are loaded, not excluded
        self.assertNotIn("no_token_match", exclusions)  # every trade joins its market's tokens
        unresolved = exclusions["unresolved"]  # spain_prop (proposed) and spain_none (no status)
        self.assertEqual((unresolved["markets"], unresolved["trades"]), (2, 1))
        no_fee = exclusions["no_fee_period"]  # politics_fees has no measured period
        self.assertEqual((no_fee["markets"], no_fee["trades"]), (1, 2))
        before = exclusions["before_first_fee_period"]
        self.assertEqual((before["markets"], before["trades"]), (2, 2))
        self.assertEqual(before["contracts"], Decimal(2))
        silver = rows(
            self.template, "select count(*) as n, sum(contracts) as c from silver.trades"
        )[0]
        self.assertEqual(silver["n"], len(self.trades))
        self.assertEqual(silver["c"], sum(t["size_d"] for t in self.trades))
        self.assertEqual(len(self.gold), len(self.trades) - EXCLUDED_TRADES)

    def test_download_status_compares_the_feed_with_gamma(self):
        status = {
            r["market_slug"]: r["download_status"]
            for r in rows(self.template, "select market_slug, download_status from silver.markets")
        }
        self.assertEqual(status["fifwc-mex-rsa-2026-06-11-mex"], "matched")
        self.assertEqual(status["fifwc-esp-arg-2026-07-19-failed"], "volume_mismatch")
        self.assertEqual(status["world-cup-winner-zerofeed"], "volume_mismatch")  # reported 0
        self.assertEqual(status["world-cup-winner-zero"], "matched")  # reported 0, no rows
        self.assertEqual(status["fifwc-civ-ecu-2026-06-14-ecu"], "no_reported_volume")
        self.assertEqual(status["world-cup-winner-novol"], "no_reported_volume")  # no file either
        self.assertEqual(status["world-cup-winner-no-tokens"], "none")
        feed = rows(
            self.template,
            "select count(*) as n from silver.trades t join silver.markets m using (condition_id) "
            "where m.market_slug = 'fifwc-esp-arg-2026-07-19-failed'",
        )[0]["n"]
        self.assertEqual(feed, 1)  # the failed file is loaded: its one row is valued
        neg_risk = rows(
            self.template, "select count(*) as n from silver.markets where neg_risk is not false"
        )[0]["n"]
        self.assertEqual(neg_risk, 2)  # the two negRisk cohort markets; the others are false

    def test_a_final_file_wins_over_a_stale_failed_file(self):
        manifest = rows(
            self.template,
            "select trade_files.status, count(*) as files from raw.trade_files "
            f"where condition_id = '{condition_id('rsa_ml')}' group by 1",
        )
        self.assertEqual(manifest, [{"status": "final", "files": 1}])
        loaded = rows(
            self.template,
            "select count(*) as n from silver.trades t join silver.markets m using (condition_id) "
            "where m.market_slug = 'fifwc-mex-rsa-2026-06-11-rsa'",
        )[0]["n"]
        self.assertEqual(loaded, sum(1 for t in self.trades if t["market"] == "rsa_ml"))

    def test_mismatch_and_no_reference_are_disclosed_in_gold(self):
        summary = rows(self.template, "select * from gold.loss_summary")[0]
        self.assertEqual(summary["mismatch_markets"], 2)  # esp_failed (1 short), zero_feed (1 over)
        self.assertEqual(summary["mismatch_abs_gap"], Decimal(2))
        self.assertEqual(summary["mismatch_net_gap"], Decimal(0))
        ecu = [t for t in self.trades if t["market"] == "ecu_ml"]
        self.assertEqual(summary["no_reference_markets"], 2)  # ecu_ml and novol
        self.assertEqual(summary["no_reference_trades"], len(ecu))
        self.assertEqual(summary["no_reference_contracts"], sum(t["size_d"] for t in ecu))

    def test_coverage_counts_only_markets_with_a_reported_volume(self):
        summary = rows(self.template, "select * from gold.loss_summary")[0]
        ecu = condition_id("ecu_ml")
        referenced = sum(r["contracts"] for r in self.gold if r["condition_id"] != ecu)
        reported = sum(VOLUME[key] for key in MARKETS if key not in NO_VOLUME)
        self.assertEqual(summary["referenced_contracts"], referenced)
        self.assertAlmostEqual(
            float(summary["coverage_ratio"]), float(referenced / reported), places=6
        )

    def test_row_count_reconciles_gold_with_silver_exactly(self):
        # The dbt test loss_trade_pnl_row_count runs in the build; here the same totals in Python.
        silver = rows(self.template, "select count(*) as n, sum(contracts) as c from silver.trades")
        exclusions = rows(
            self.template,
            "select sum(t.contracts) as c, count(*) as n from gold.valuation_reasons r "
            "join silver.trades t using (trade_id) where r.reason <> 'valued'",
        )[0]
        valued = rows(
            self.template, "select count(*) as n, sum(contracts) as c from gold.trade_pnl"
        )
        self.assertEqual(valued[0]["n"] + exclusions["n"], silver[0]["n"])
        self.assertEqual(valued[0]["c"] + exclusions["c"], silver[0]["c"])

    def test_small_series_fold_into_other_and_small_teams_and_matches_drop(self):
        segments = rows(self.template, "select * from gold.loss_by_segment")
        series = {r["bucket"] for r in segments if r["dimension"] == "series"}
        self.assertNotIn("world-cup-golden-boot", series)
        self.assertNotIn("world-cup-assists-leader", series)
        other = next(r for r in segments if r["dimension"] == "series" and r["bucket"] == "other")
        self.assertEqual(other["trades"], 1 + 4 + 5)  # golden: 1 hand + 4; assists: 5. Kept.
        self.assertEqual(other["label"], "Other")
        teams = {r["bucket"] for r in segments if r["dimension"] == "team"}
        self.assertEqual(teams, {"MEX", "RSA", "CIV", "ESP"})  # ECU has 4 trades: dropped
        self.assertNotIn("other", teams)  # team and match are dropped, never folded
        matches = {r["bucket"] for r in segments if r["dimension"] == "match"}
        self.assertEqual(matches, {"1", "9", "104"})

    def test_traders_count_wallets_and_losers_after_the_low_fee(self):
        net = defaultdict(lambda: ZERO)
        for row in rows(
            self.template,
            "select t.taker_wallet, p.taker_pnl, p.taker_fee_low "
            "from gold.trade_pnl p join silver.trades t using (trade_id)",
        ):
            net[row["taker_wallet"]] += row["taker_pnl"] - row["taker_fee_low"]
        counts = rows(self.template, "select * from gold.loss_traders")[0]
        self.assertEqual(counts["taker_wallets"], len(net))
        self.assertEqual(counts["losing_taker_wallets"], sum(1 for v in net.values() if v < 0))
        # Hand-worked: WB buys a loser (-5 - 0.075) and sells a winner (+4 - 0.072), so it loses.
        self.assertLess(net[taker_address("WB")], 0)
        self.assertGreater(net[taker_address("WC")], 0)


class SeriesFoldDropTests(SyntheticWarehouse):
    """A folded series under 10 trades is dropped from the breakdown, with a note."""

    small = SMALL_FOLDED

    def test_other_under_ten_trades_is_dropped_and_said_so(self):
        segments = rows(self.template, "select * from gold.loss_by_segment")
        self.assertFalse(
            [r for r in segments if r["dimension"] == "series" and r["bucket"] == "other"]
        )
        with connect(self.template, read_only=True) as db:
            trades_in_series = db.execute(
                "select sum(trades) from gold.loss_by_segment where dimension = 'series'"
            ).fetchone()[0]
            total = db.execute("select trades from gold.loss_summary").fetchone()[0]
        self.assertEqual(total - trades_in_series, 3)
        text = " ".join(json.loads(self.export(self.copy()).read_text())["limitations"])
        self.assertIn(
            "Series with fewer than 10 trades are left out of the series breakdown: "
            "fewer than 10 trades in total.",
            text,
        )


class ExportTests(SyntheticWarehouse):
    def edition(self, root: Path) -> dict:
        return json.loads(self.export(root).read_text())

    def test_edition_matches_the_polymarket_contract(self):
        root = self.copy()
        path = self.export(root)
        self.assertEqual(
            path,
            root
            / "editions"
            / "fifa_world_cup_2026_polymarket"
            / "fifa_world_cup_2026_polymarket-2026-12-14.json",
        )
        self.assertEqual(
            path.with_suffix(".sha256").read_text(),
            hashlib.sha256(path.read_bytes()).hexdigest() + "\n",
        )
        self.assertEqual(path.stat().st_mode & 0o777, 0o644)
        self.assertEqual(path.with_suffix(".sha256").stat().st_mode & 0o777, 0o644)
        edition = json.loads(path.read_text())
        self.assertEqual(
            set(edition),
            {
                "schema_version",
                "venue",
                "edition_id",
                "generated_at",
                "competition",
                "data",
                "fees",
                "traders",
                "summary",
                "segments",
                "size_stats",
                "daily",
                "external_context",
                "limitations",
            },
        )
        self.assertEqual(edition["venue"], "polymarket")
        self.assertEqual(
            set(edition["fees"]),
            {"model", "schedules", "builder_fee_share", "source_url", "source_title"},
        )
        self.assertEqual(edition["fees"]["model"], "polymarket")
        self.assertEqual(
            edition["fees"]["builder_fee_share"], {"estimate": 0.022329, "sample_trades": 20000}
        )
        self.assertEqual(
            set(edition["traders"]),
            {"taker_wallets", "losing_taker_wallets", "losing_share", "basis"},
        )
        self.assertIsNone(edition["external_context"]["people"])
        self.assertEqual(
            set(edition["segments"]),
            {
                "market_class",
                "stage",
                "phase",
                "price_bucket",
                "size_bucket",
                "series",
                "match",
                "team",
            },
        )

    def test_fee_bounds_and_after_fee_identities(self):
        edition = self.edition(self.copy())
        summary = edition["summary"]
        self.assertLess(summary["taker_fees_low"], summary["taker_fees_high"])  # window trades
        measures = [summary] + [r for rs in edition["segments"].values() for r in rs]
        for m in measures:
            self.assertLessEqual(m["taker_fees_low"], m["taker_fees_high"])
            self.assertAlmostEqual(m["taker_payout"] - m["taker_cost"], m["taker_pnl"], delta=0.02)
            self.assertAlmostEqual(m["maker_pnl"], -m["taker_pnl"], delta=0.02)
            # Kalshi convention: the low after-fee figure uses the high fee, and the reverse.
            self.assertAlmostEqual(
                m["taker_pnl_after_fees_low"], m["taker_pnl"] - m["taker_fees_high"], delta=0.02
            )
            self.assertAlmostEqual(
                m["taker_pnl_after_fees_high"], m["taker_pnl"] - m["taker_fees_low"], delta=0.02
            )
        for day in edition["daily"]:
            self.assertLessEqual(day["taker_fees_low"], day["taker_fees_high"])
        self.assertEqual(edition["daily"][-1]["cum_taker_pnl"], summary["taker_pnl"])

    def test_size_stats_return_is_taker_pnl_less_the_low_fee(self):
        edition = self.edition(self.copy())
        cost = defaultdict(lambda: ZERO)
        net_low = defaultdict(lambda: ZERO)  # taker_pnl less the low fee: the reported return
        net_high = defaultdict(lambda: ZERO)  # taker_pnl less the high fee: what a wrong one gives
        for row in self.gold:
            if row["taker_cost"] > 0:
                bucket = row["size_bucket"]
                cost[bucket] += row["taker_cost"]
                net_low[bucket] += row["taker_pnl"] - row["taker_fee_low"]
                net_high[bucket] += row["taker_pnl"] - row["taker_fee_high"]
        exposed = False
        for size_row in edition["size_stats"]["rows"]:
            bucket = size_row["bucket"]
            expected = float(net_low[bucket] / cost[bucket])
            self.assertAlmostEqual(size_row["return"], expected, delta=1e-6, msg=bucket)
            if abs(net_low[bucket] - net_high[bucket]) / cost[bucket] > Decimal("0.0001"):
                exposed = True  # the fixture spread is large enough to expose the wrong fee
        self.assertTrue(exposed)

    def test_schedules_traders_and_losing_share(self):
        edition = self.edition(self.copy())
        schedules = {(s["fee_type"], s["rate"]): s for s in edition["fees"]["schedules"]}
        self.assertEqual(schedules[("sports_fees_v2", 0.05)]["exponent"], 1.0)
        self.assertEqual(schedules[("sports_fees_v3", 0.05)]["exponent"], 2.0)
        self.assertEqual(schedules[("sports_fees_v3", 0.05)]["markets"], 2)
        traders = edition["traders"]
        self.assertAlmostEqual(
            traders["losing_share"],
            traders["losing_taker_wallets"] / traders["taker_wallets"],
            places=6,
        )

    def test_exclusions_and_reference_gaps_are_disclosed_with_counts(self):
        text = " ".join(self.edition(self.copy())["limitations"])
        self.assertNotIn("failed the volume check", text)
        self.assertIn("whose settlement is not final", text)
        self.assertIn("whose fee type has no measured fee period", text)
        # Two trades is under 10: the count is not printed.
        self.assertIn(
            "Not valued: fewer than 10 trades (2.00 contracts) in 2 markets, "
            "before the first measured fee period of their fee type.",
            text,
        )
        self.assertNotIn("2 trades", text)
        # Unresolved: spain_prop and spain_none markets, one trade (under 10, so not printed).
        self.assertIn("Not valued: 2 markets (", text)
        self.assertIn("; fewer than 10 trades), whose settlement is not final", text)
        # Computed at export: unmatched markets (esp_failed, zero_feed, ecu_ml) hold six trades.
        self.assertIn("account for fewer than 10 trades that are valued (", text)
        # Neg-risk cohort: one market (coh_neg_new) with a V1 fee-bearing candidate, two trades.
        self.assertIn(
            "with a V1 fee-bearing period as a candidate: 1 markets and fewer than 10 trades", text
        )
        self.assertIn("Volume mismatch: 2 markets have a trade feed more than 0.01% away", text)
        self.assertIn("2.00 contracts out in absolute terms and 0.00 net.", text)
        self.assertIn(
            "No reported volume: 2 markets have no volume in Gamma. Their trades are valued and "
            "included in the totals, but not in coverage_ratio: fewer than 10 trades (40.00 "
            "contracts).",
            text,
        )

    def test_no_wallet_address_or_transaction_hash_in_the_edition(self):
        text = self.export(self.copy()).read_text()
        self.assertIsNone(ADDRESS.search(text))
        self.assertNotIn(taker_address("WC")[2:], text)

    def test_size_stats_have_one_row_per_size_bucket(self):
        self.assertEqual(len(self.edition(self.copy())["size_stats"]["rows"]), 8)


class GuardTests(SyntheticWarehouse):
    def refused(self, root: Path, pattern: str, context_dir: Path | None = None):
        with self.assertRaisesRegex(RuntimeError, pattern):
            self.export(root, context_dir)

    def test_scope_row_with_status_gap_refuses(self):
        root = self.copy()
        with connect(root) as db:
            db.execute("update raw.scope set status = 'gap' where event_slug = 'world-cup-winner'")
        self.refused(root, "1 scope rows have status gap")

    def test_coverage_below_threshold_refuses(self):
        root = self.copy()
        with connect(root) as db:
            db.execute("update gold.loss_summary set coverage_ratio = 0.998")
        self.refused(root, r"coverage ratio 0\.998\d* is below 0\.999")

    def test_segment_row_under_ten_trades_refuses(self):
        root = self.copy()
        with connect(root) as db:
            db.execute(
                "update gold.loss_by_segment set trades = 3 "
                "where dimension = 'phase' and bucket = 'in_play'"
            )
        self.refused(root, "segment rows have fewer than 10 trades")

    def test_failing_dbt_test_refuses(self):
        root = self.copy()
        path = root / "dbt-target" / "run_results.json"
        data = json.loads(path.read_text())
        data["results"].append(
            {"unique_id": "test.polymarket_sports.loss_daily_reconciles", "status": "fail"}
        )
        path.write_text(json.dumps(data))
        self.refused(root, "failing dbt tests")

    def test_volume_mismatch_gap_above_a_tenth_of_a_percent_refuses(self):
        root = self.copy()
        with connect(root) as db:
            db.execute("update gold.loss_summary set mismatch_gap_ratio = 0.002")
        self.refused(root, r"volume mismatch gap ratio 0\.002\d* is above 0\.001")

    def test_volume_key_without_a_trade_file_refuses(self):
        root = self.copy()
        with connect(root) as db:
            db.execute(
                "update silver.markets set download_status = 'none' "
                "where market_slug = 'fifwc-mex-rsa-2026-06-11-mex'"
            )
        self.refused(root, "1 included markets have a reported volume but no trade file")

    def test_missing_build_marker_refuses(self):
        root = self.copy()
        (root / BUILD_MARKER).unlink()
        self.refused(root, "no build marker")

    def test_stale_build_marker_refuses(self):
        root = self.copy()
        marker = root / BUILD_MARKER
        data = json.loads(marker.read_text())
        data["build_id"] = "an-earlier-build"
        marker.write_text(json.dumps(data))
        self.refused(root, "build marker is stale")

    def test_missing_dbt_run_results_refuses(self):
        root = self.copy()
        (root / "dbt-target" / "run_results.json").unlink()
        self.refused(root, "no dbt run results")

    def test_missing_external_context_refuses(self):
        scratch = TemporaryDirectory(prefix="polymarket-context-missing-")
        self.addCleanup(scratch.cleanup)
        self.refused(self.copy(), "missing external context file", Path(scratch.name))

    def test_wallet_address_in_the_external_context_refuses(self):
        self._refuse_context(taker_address("leak"))

    def test_transaction_hash_in_the_external_context_refuses(self):
        self._refuse_context("0x" + hashlib.sha256(b"leak").hexdigest())  # 0x + 64 hex

    def _refuse_context(self, text: str):
        scratch = TemporaryDirectory(prefix="polymarket-context-leak-")
        self.addCleanup(scratch.cleanup)
        context = json.loads(CONTEXT.read_text())
        context["limitations"].append("Leaked " + text)
        (Path(scratch.name) / CONTEXT.name).write_text(json.dumps(context))
        self.refused(self.copy(), "wallet address or transaction hash", Path(scratch.name))

    def test_daily_row_under_ten_trades_refuses(self):
        summary = {"trades": 50, "coverage_ratio": Decimal(1), "mismatch_gap_ratio": Decimal(0)}
        daily = [
            {"period_start": "2026-06-01", "date": "2026-06-02", "trades": MIN_DAILY_TRADES - 1}
        ]
        with self.assertRaisesRegex(RuntimeError, "1 daily rows have fewer than 10 trades"):
            _guard(summary, 0, [], daily)


class UnitTests(unittest.TestCase):
    """Gates and helpers that need no warehouse."""

    def test_tests_passed_refuses_missing_results_zero_tests_and_failures(self):
        with TemporaryDirectory() as scratch:
            root = Path(scratch)
            with self.assertRaisesRegex(RuntimeError, "no dbt run results"):
                _tests_passed(root)
            target = root / "dbt-target"
            target.mkdir()
            results = target / "run_results.json"
            results.write_text(
                json.dumps({"results": [{"unique_id": "model.a", "status": "success"}]})
            )
            with self.assertRaisesRegex(RuntimeError, "ran no tests"):
                _tests_passed(root)
            results.write_text(json.dumps({"results": [{"unique_id": "test.a", "status": "fail"}]}))
            with self.assertRaisesRegex(RuntimeError, "failing dbt tests: test.a"):
                _tests_passed(root)
            results.write_text(json.dumps({"results": [{"unique_id": "test.a", "status": "pass"}]}))
            _tests_passed(root)  # passes silently

    def test_daily_periods_merge_forward_and_a_short_tail_merges_back(self):
        def day(d, trades):
            return {
                "date": d,
                "trades": trades,
                "taker_cost": Decimal(trades),
                "taker_pnl": Decimal(1),
                "taker_fees_low": Decimal("0.5"),
                "taker_fees_high": Decimal("0.6"),
                "cum_taker_pnl": Decimal(d[-1]),
                "cum_taker_fees_low": Decimal(d[-1]),
                "cum_taker_fees_high": Decimal(d[-1]),
            }

        days = [day(f"2026-06-0{i}", n) for i, n in zip(range(1, 6), [4, 3, 5, 12, 2])]
        first, second = _daily_periods(days)
        self.assertEqual(
            (first["period_start"], first["date"], first["trades"]),
            ("2026-06-01", "2026-06-03", 12),
        )  # 4 + 3 + 5: merged forward
        self.assertEqual(
            (second["period_start"], second["date"], second["trades"]),
            ("2026-06-04", "2026-06-05", 14),
        )  # 12, and the short tail 2 merged back
        self.assertEqual(second["taker_pnl"], Decimal(2))  # one P&L unit on each of its two days
        self.assertEqual(second["cum_taker_pnl"], Decimal(5))  # the running total at the last day
        (only,) = _daily_periods([day("2026-06-01", 3), day("2026-06-02", 4)])
        self.assertEqual(
            (only["period_start"], only["date"], only["trades"]), ("2026-06-01", "2026-06-02", 7)
        )  # all short: one period, not dropped

    def test_notes_never_print_a_trade_count_under_ten(self):
        _small_trade_counts(["Not valued: fewer than 10 trades (1.00 contracts)."])
        _small_trade_counts(["Not valued: 10 trades (1.00 contracts)."])
        with self.assertRaisesRegex(RuntimeError, "prints 3 trades"):
            _small_trade_counts(["Not valued: 3 trades (1.00 contracts)."])
        with self.assertRaisesRegex(RuntimeError, "prints 4 trades"):
            _small_trade_counts(["Not valued: 4 trades"])


class LocalSenegalIraqTests(unittest.TestCase):
    """Local only: skipped unless the real trade files and a built warehouse exist."""

    def test_senegal_iraq_event_in_gold(self):
        data = ROOT / "data"
        if not (data / "trades").exists():
            self.skipTest("no local trade files under data/trades")
        if not (data / "polymarket.duckdb").exists():
            self.skipTest("no built warehouse; run polymarket-sports build")
        row = rows(
            data,
            "select count(*) as trades, sum(contracts) as contracts, "
            "sum(taker_cost) as cost, sum(taker_pnl) as pnl, sum(taker_fee_low) as fee, "
            "sum(taker_fee_high) as fee_high "
            "from gold.trade_pnl where event_slug = 'fifwc-sen-irq-2026-06-26'",
        )[0]
        self.assertEqual(row["trades"], 16011)
        self.assertEqual(money(row["contracts"]), Decimal("5879645.19"))
        self.assertEqual(money(row["cost"]), Decimal("3004680.90"))
        self.assertEqual(money(row["pnl"]), Decimal("167947.06"))
        self.assertEqual(money(row["fee"]), Decimal("15699.48"))
        self.assertEqual(money(row["fee_high"]), Decimal("15701.10"))  # cutover-span trades only


if __name__ == "__main__":
    unittest.main()

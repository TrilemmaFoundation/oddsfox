"""Loss edition: trade P&L, fees, segment aggregates, dbt gates, and the export contract.

Every warehouse is synthetic and lives in a temporary directory, built through the real dbt
full build. Expected values come from docs/loss-edition-v1.md, modelled in Python here rather
than copied from the SQL.
"""

from __future__ import annotations

import hashlib
import json
import math
import shutil
import statistics
import subprocess
import unittest
from collections import defaultdict
from contextlib import redirect_stderr, redirect_stdout
from datetime import UTC, datetime, timedelta
from decimal import ROUND_CEILING, ROUND_HALF_UP, Decimal
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from kalshi_soccer.cli import build, main
from kalshi_soccer.config import REFERENCE, competition, timestamp
from kalshi_soccer.export import export_loss_edition
from kalshi_soccer.history import Window, prepare_plan
from kalshi_soccer.warehouse import Bronze, bronze_record, connect, initialize, state


ZERO = Decimal(0)
CENT = Decimal("0.01")
SHARE = Decimal("0.000001")
TOLERANCE = Decimal("0.000000001")  # DECIMAL(18,12) fee columns and float shares
NOW = datetime(2026, 12, 12, 10, 0, tzinfo=UTC)
EDITION = "fifa_world_cup_2026-2026-12-12"
TAKER_RATE = Decimal("0.07")  # dbt_project.yml kalshi_taker_fee_rate
MAKER_RATE = Decimal("0.0175")  # dbt_project.yml kalshi_maker_fee_rate
ALIASES = {  # dbt_project.yml kalshi_team_name_aliases: Kalshi display name -> FIFA name
    "Ivory Coast": "Côte d'Ivoire",
    "Cape Verde": "Cabo Verde",
    "Turkiye": "Türkiye",
    "Curacao": "Curaçao",
}
PRICE_EDGES = [(5, "01-05"), (10, "06-10"), (20, "11-20"), (30, "21-30"), (40, "31-40"),
               (50, "41-50"), (60, "51-60"), (70, "61-70"), (80, "71-80"), (90, "81-90"),
               (94, "91-94")]
SIZE_EDGES = [(10, "lt_10"), (100, "10_100"), (1000, "100_1k"), (10000, "1k_10k"),
              (25000, "10k_25k"), (50000, "25k_50k"), (100000, "50k_100k")]
SIZE_LABELS = {
    "lt_10": "Under $10", "10_100": "$10 to $100", "100_1k": "$100 to $1,000",
    "1k_10k": "$1,000 to $10,000", "10k_25k": "$10,000 to $25,000",
    "25k_50k": "$25,000 to $50,000", "50k_100k": "$50,000 to $100,000",
    "ge_100k": "$100,000 and over",
}

COMPETITION = competition()
FIXTURES = {int(row["match_number"]): row for row in COMPETITION["fixtures"]}
FEE_CHANGES = json.loads((REFERENCE / "kalshi_fee_changes.json").read_text())
CHANGE = next(c for c in FEE_CHANGES["changes"] if c["series_ticker"] == "KXWCGAME")
EFFECTIVE = datetime.fromisoformat(CHANGE["effective_at"])
ONE_MICRO = timedelta(microseconds=1)

SERIES = {
    "KXWCGAME": {"title": "World Cup game", "fee_type": "quadratic_with_maker_fees",
                 "fee_multiplier": "1"},
    "KXWCTOTAL": {"title": "Total goals", "fee_type": "quadratic", "fee_multiplier": "0.5"},
    "KXWCWINNER": {"title": "Tournament winner", "fee_type": "quadratic_with_maker_fees",
                   "fee_multiplier": "1"},
}
ML1 = "KXWCGAME-26JUN11MEXRSA"  # fixture 1, moneyline
ML9 = "KXWCGAME-26JUN14CIVECU"  # fixture 9, moneyline, alias team
ML104 = "KXWCGAME-26JUL19ESPARG"  # fixture 104, moneyline, stage Final
PROP1 = "KXWCTOTAL-26JUN11MEXRSA"  # fixture 1, match prop (not moneyline)
WINNER = "KXWCWINNER-26"  # tournament event, scalar settlement
EVENTS = {  # event -> (series, scope, match number, is_moneyline)
    ML1: ("KXWCGAME", "fixture", 1, True),
    PROP1: ("KXWCTOTAL", "fixture", 1, False),
    ML9: ("KXWCGAME", "fixture", 9, True),
    ML104: ("KXWCGAME", "fixture", 104, True),
    WINNER: ("KXWCWINNER", "tournament", None, None),
}
MEX, RSA, TIE = f"{ML1}-MEX", f"{ML1}-RSA", f"{ML1}-TIE"
O25 = f"{PROP1}-O25"
CIV, ECU, ESP = f"{ML9}-CIV", f"{ML9}-ECU", f"{ML104}-ESP"
WIN_ESP = f"{WINNER}-ESP"
MARKETS = {  # ticker -> (event, yes option, settlement value)
    MEX: (ML1, "Reg Time: Mexico", "1.0000"),
    RSA: (ML1, "Reg Time: South Africa", "0.0000"),
    TIE: (ML1, "Tie", "0.0000"),  # never traded: contributes only reported volume
    O25: (PROP1, "Over 2.5 goals", "0.0000"),
    CIV: (ML9, "Ivory Coast", "1.0000"),
    ECU: (ML9, "Ecuador", "0.0000"),
    ESP: (ML104, "Reg Time: Spain", "1.0000"),
    WIN_ESP: (WINNER, "Spain", "0.3700"),  # scalar
}
UNTRADED = TIE
TRADED_MARKETS = [m for m in MARKETS if m != UNTRADED]
MATCH_FIXTURES = (1, 9, 104)


def iso(when: datetime) -> str:
    return when.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


TRADES: list[dict] = []


def trade(ticker, created, count, yes, side):
    TRADES.append({
        "trade_id": f"trade-{len(TRADES) + 1:03d}", "ticker": ticker, "created": created,
        "count": Decimal(count), "yes": Decimal(yes), "side": side,
    })


# Hand-worked trades.
KICKOFF_1 = datetime.fromisoformat(FIXTURES[1]["kickoff_utc"])
# 100 @ 0.30 before the change: taker fee 0.07 x 100 x 0.21 = 1.47.
trade(MEX, "2026-06-01T12:00:00Z", "100.00", "0.3000", "yes")
trade(MEX, "2026-06-01T13:00:00Z", "10.00", "0.3000", "no")  # loses 7.00
trade(MEX, "2026-06-01T15:00:00Z", "100.00", "0.5000", "yes")  # 0.07 x 100 x 0.25 = 1.75 exactly
trade(MEX, iso(EFFECTIVE - ONE_MICRO), "40.00", "0.3000", "yes")  # just before effective_at
trade(MEX, iso(EFFECTIVE), "40.00", "0.3000", "yes")  # exactly at effective_at
trade(MEX, "2026-06-02T23:59:59.999999Z", "1.00", "0.5000", "yes")  # UTC day boundary
trade(MEX, "2026-06-03T00:00:00Z", "1.00", "0.5000", "no")
trade(MEX, iso(KICKOFF_1 - ONE_MICRO), "2.00", "0.5000", "no")  # pre-match
trade(MEX, iso(KICKOFF_1), "2.00", "0.5000", "yes")  # in play exactly at kickoff
# Size buckets on South Africa at 0.50: cost is half the count.
for index, count in enumerate(["19.98", "20.00", "199.98", "200.00", "1999.98", "2000.00",
                               "19999.98", "20000.00", "49999.98", "50000.00",
                               "99999.98", "100000.00", "199999.98", "200000.00"]):
    trade(RSA, f"2026-06-04T10:{index:02d}:00Z", count, "0.5000", "yes")
# 10.50 @ 0.33 on a 0.5-multiplier series: raw high fee 0.08125425 rounds up to 0.09, not 0.08.
trade(O25, "2026-06-10T12:00:00Z", "10.50", "0.3300", "yes")
trade(O25, "2026-06-11T20:00:00Z", "1.00", "0.4000", "no")  # in play
# Price edges on the Ivory Coast moneyline (count 1).
PRICE_EDGE_TRADES = ["0.0010", "0.0050", "0.0500", "0.0550", "0.1000", "0.1001", "0.9400",
                     "0.9401", "0.9950", "0.9990"]
for index, yes in enumerate(PRICE_EDGE_TRADES):
    trade(CIV, f"2026-06-06T10:{index:02d}:00Z", "1.00", yes, "yes")
trade(CIV, "2026-06-06T11:00:00Z", "1.00", "0.0050", "no")  # taker pays 0.9950
trade(CIV, "2026-06-06T11:01:00Z", "1.00", "0.9950", "no")  # taker pays 0.0050
trade(ECU, "2026-06-15T10:00:00Z", "5.00", "0.2000", "no")  # in play, Ecuador
trade(ESP, "2026-07-19T19:00:00Z", "3.00", "0.6000", "yes")  # in play at kickoff
trade(ESP, "2026-07-18T12:00:00Z", "2.00", "0.6000", "no")  # pre-match
# Scalar tournament market settling at 0.37: yes loses, no wins, and both breakeven trades.
trade(WIN_ESP, "2026-05-01T12:00:00Z", "10.00", "0.5000", "yes")
trade(WIN_ESP, "2026-05-01T13:00:00Z", "10.00", "0.5000", "no")
trade(WIN_ESP, "2026-05-02T12:00:00Z", "10.00", "0.3700", "yes")
trade(WIN_ESP, "2026-05-02T13:00:00Z", "10.00", "0.3700", "no")

# Bulk trades so every segment row has at least 10 trades (the export refuses smaller rows).
# 120 trades cycle over the 7 traded markets, 12 price buckets and 8 size buckets.
BULK_PRICES = [Decimal(p) for p in ("0.0300", "0.0800", "0.1500", "0.2500", "0.3500", "0.4500",
                                    "0.5500", "0.6500", "0.7500", "0.8500", "0.9300", "0.9700")]
SIZE_TARGETS = [Decimal(v) for v in (5, 50, 500, 5000, 20000, 40000, 75000, 150000)]
BULK_MARKETS = [MEX, RSA, CIV, ECU, ESP, O25, WIN_ESP]
for rnd in range(10):
    for slot, price in enumerate(BULK_PRICES):
        k = rnd * len(BULK_PRICES) + slot
        ticker = BULK_MARKETS[k % len(BULK_MARKETS)]
        count = (SIZE_TARGETS[k % len(SIZE_TARGETS)] / price).quantize(Decimal("0.01"))
        if ticker == WIN_ESP:
            created = datetime(2026, 5, 10, tzinfo=UTC) + timedelta(minutes=k)
        else:
            kickoff = datetime.fromisoformat(FIXTURES[EVENTS[MARKETS[ticker][0]][2]]["kickoff_utc"])
            if rnd % 2 == 0:
                created = kickoff - timedelta(days=1, minutes=k)  # pre-match
            else:
                created = kickoff + timedelta(days=1, minutes=k)  # in play
        trade(ticker, iso(created), f"{count:.2f}", f"{price:.4f}", "yes")

# Balance the traded total to 999 * PAD, so an untraded market of PAD contracts makes coverage
# exactly 999/1000 and the refusal variant can use PAD + 1.
TRADED = sum((item["count"] for item in TRADES), ZERO)
PAD = int(TRADED // 999) + 1
trade(MEX, "2026-06-01T14:00:00Z", f"{999 * PAD - TRADED:.2f}", "0.5000", "yes")
TRADED = sum((item["count"] for item in TRADES), ZERO)
assert TRADED == 999 * PAD, "balancing trade must make the traded total a multiple of 999"
assert len({(i["ticker"], datetime.fromisoformat(i["created"])) for i in TRADES}) == len(TRADES)

VOLUMES = {ticker: ZERO for ticker in MARKETS}
for item in TRADES:
    VOLUMES[item["ticker"]] += item["count"]
VOLUMES[UNTRADED] = Decimal(PAD)


# ---- independent model of docs/loss-edition-v1.md ---------------------------------------------

def fee_regime(series: str, when: datetime):
    if series == CHANGE["series_ticker"]:
        if when >= EFFECTIVE:
            return CHANGE["fee_type"], Decimal(str(CHANGE["fee_multiplier"]))
        return "quadratic", Decimal(SERIES[series]["fee_multiplier"])
    return SERIES[series]["fee_type"], Decimal(SERIES[series]["fee_multiplier"])


def price_bucket(price: Decimal) -> str:
    cents = price * 100
    for limit, name in PRICE_EDGES:
        if cents <= limit:
            return name
    return "95-99"


def size_bucket(cost: Decimal) -> str:
    for limit, name in SIZE_EDGES:
        if cost < limit:
            return name
    return "ge_100k"


def ceil_cent(value: Decimal) -> Decimal:
    return (value * 100).to_integral_value(rounding=ROUND_CEILING) / 100


def team_for(yes_option: str, fixture: dict):
    name = ALIASES.get(yes_option.removeprefix("Reg Time: "), yes_option.removeprefix("Reg Time: "))
    if name == fixture["home_team"]:
        return fixture["home_code"], fixture["home_team"]
    if name == fixture["away_team"]:
        return fixture["away_code"], fixture["away_team"]
    return None, None


def model_row(item: dict) -> dict:
    event, yes_option, settlement = MARKETS[item["ticker"]]
    series, scope, match_number, is_moneyline = EVENTS[event]
    fixture = FIXTURES.get(match_number)
    when = datetime.fromisoformat(item["created"])
    yes, count, side = item["yes"], item["count"], item["side"]
    price = yes if side == "yes" else 1 - yes
    settle = Decimal(settlement)
    value = settle if side == "yes" else 1 - settle
    cost, payout = count * price, count * value
    fee_type, multiplier = fee_regime(series, when)

    def fee(rate, rounded):
        raw = rate * multiplier * count * yes * (1 - yes)
        return ceil_cent(raw) if rounded else raw

    maker = fee_type == "quadratic_with_maker_fees"
    if scope == "tournament":
        market_class, stage, phase, team_code, match_label = "future", "tournament", "future", None, None
    else:
        kickoff = datetime.fromisoformat(fixture["kickoff_utc"])
        market_class = "moneyline" if is_moneyline else "match_prop"
        stage = fixture["stage"]
        phase = "pre_match" if when < kickoff else "in_play"
        team_code, _team_name = team_for(yes_option, fixture)
        match_label = f"{fixture['home_team']} v {fixture['away_team']}"
    return {
        "trade_id": item["trade_id"], "key": (item["ticker"], when), "ticker": item["ticker"],
        "series": series, "market_class": market_class, "stage": stage, "phase": phase,
        "price_bucket": price_bucket(price), "size_bucket": size_bucket(cost),
        "trade_date": when.astimezone(UTC).date(), "match_number": match_number,
        "match_label": match_label, "team_code": team_code,
        "contracts": count, "cost": cost, "payout": payout, "pnl": payout - cost,
        "losing": payout < cost,
        "taker_fee_low": fee(TAKER_RATE, False), "taker_fee_high": fee(TAKER_RATE, True),
        "maker_fee_low": fee(MAKER_RATE, False) if maker else ZERO,
        "maker_fee_high": fee(MAKER_RATE, True) if maker else ZERO,
    }


MODEL = [model_row(item) for item in TRADES]
MODEL_BY_KEY = {row["key"]: row for row in MODEL}


def aggregate(rows: list[dict]) -> dict:
    pnl = sum((r["pnl"] for r in rows), ZERO)
    maker_pnl = -pnl
    fees = {k: sum((r[k] for r in rows), ZERO) for k in (
        "taker_fee_low", "taker_fee_high", "maker_fee_low", "maker_fee_high")}
    losing = [r for r in rows if r["losing"]]
    contracts = sum((r["contracts"] for r in rows), ZERO)
    cost = sum((r["cost"] for r in rows), ZERO)
    return {
        "trades": len(rows), "contracts": contracts, "taker_cost": cost,
        "taker_payout": sum((r["payout"] for r in rows), ZERO), "taker_pnl": pnl,
        "maker_pnl": maker_pnl, "losing_trades": len(losing),
        "losing_trade_share": Decimal(len(losing)) / len(rows),
        "losing_contract_share": sum((r["contracts"] for r in losing), ZERO) / contracts,
        "losing_cost_share": sum((r["cost"] for r in losing), ZERO) / cost,
        "taker_fees_low": fees["taker_fee_low"], "taker_fees_high": fees["taker_fee_high"],
        "maker_fees_low": fees["maker_fee_low"], "maker_fees_high": fees["maker_fee_high"],
        "taker_pnl_after_fees_low": pnl - fees["taker_fee_high"],
        "taker_pnl_after_fees_high": pnl - fees["taker_fee_low"],
        "maker_pnl_after_fees_low": maker_pnl - fees["maker_fee_high"],
        "maker_pnl_after_fees_high": maker_pnl - fees["maker_fee_low"],
    }


SEGMENT_KEYS = {
    "market_class": lambda r: r["market_class"],
    "stage": lambda r: r["stage"],
    "phase": lambda r: r["phase"],
    "price_bucket": lambda r: r["price_bucket"],
    "size_bucket": lambda r: r["size_bucket"],
    "series": lambda r: r["series"],
    "match": lambda r: None if r["match_number"] is None else str(r["match_number"]),
    "team": lambda r: r["team_code"],
}
FULL_COVERAGE = ("market_class", "stage", "phase", "price_bucket", "size_bucket", "series")


def expected_segments(rows: list[dict]) -> dict:
    out = {}
    for dimension, key in SEGMENT_KEYS.items():
        groups = defaultdict(list)
        for row in rows:
            if key(row) is not None:
                groups[key(row)].append(row)
        out[dimension] = {bucket: aggregate(members) for bucket, members in groups.items()}
    return out


def expected_daily(rows: list[dict]) -> list[dict]:
    by_date = defaultdict(list)
    for row in rows:
        by_date[row["trade_date"]].append(row)
    out, running = [], defaultdict(lambda: ZERO)
    for date in sorted(by_date):
        agg = aggregate(by_date[date])
        for measure in ("taker_pnl", "taker_fees_low", "taker_fees_high"):
            running[measure] += agg[measure]
        out.append({
            "date": date, "trades": agg["trades"], "taker_cost": agg["taker_cost"],
            "taker_pnl": agg["taker_pnl"], "taker_fees_low": agg["taker_fees_low"],
            "taker_fees_high": agg["taker_fees_high"],
            "cum_taker_pnl": running["taker_pnl"],
            "cum_taker_fees_low": running["taker_fees_low"],
            "cum_taker_fees_high": running["taker_fees_high"],
        })
    return out


MIN_PERIOD_TRADES = 10


def expected_periods(rows: list[dict]) -> list[dict]:
    """Export daily rows: days under 10 trades merge forward, a short tail merges backward."""
    money = ("taker_cost", "taker_pnl", "taker_fees_low", "taker_fees_high")
    cumulative = ("cum_taker_pnl", "cum_taker_fees_low", "cum_taker_fees_high")
    periods, current = [], None
    for day in expected_daily(rows):
        if current is None:
            current = {"period_start": day["date"], "trades": 0, **{k: ZERO for k in money}}
        current["date"] = day["date"]
        current["trades"] += day["trades"]
        for key in money:
            current[key] += day[key]
        for key in cumulative:
            current[key] = day[key]
        if current["trades"] >= MIN_PERIOD_TRADES:
            periods.append(current)
            current = None
    if current is not None:
        if periods:
            tail = periods[-1]
            tail["date"] = current["date"]
            tail["trades"] += current["trades"]
            for key in money:
                tail[key] += current[key]
            for key in cumulative:
                tail[key] = current[key]
        else:
            periods.append(current)
    return periods


def q(value, unit: Decimal) -> float:
    return float(Decimal(value).quantize(unit, rounding=ROUND_HALF_UP))


def close(actual, expected, tolerance=TOLERANCE) -> bool:
    return abs(Decimal(str(actual)) - Decimal(str(expected))) <= tolerance


SIZE_NAMES = [name for _, name in SIZE_EDGES] + ["ge_100k"]
SIZE_FLOATS = ("return", "std_error", "price_mix_return", "over_return", "over_std_error",
               "under_return", "gap", "gap_std_error")
SIZE_CORRELATIONS = {  # size_stats key -> gold.loss_size_stats column
    "bucket_rank": "corr_bucket_rank", "trade_size_return": "corr_size_return",
    "trade_size_win": "corr_size_win",
}


def cluster_of(row: dict) -> str:
    return f"m{row['match_number']}" if row["match_number"] is not None else MARKETS[row["ticker"]][0]


def ratio(members: list[tuple[str, Decimal, Decimal]]) -> dict:
    """Return, cluster count and cluster-robust standard error of (cluster, cost, net) trades."""
    clusters = defaultdict(lambda: [ZERO, ZERO])
    for cluster, cost, net in members:
        clusters[cluster][0] += cost
        clusters[cluster][1] += net
    cost = sum((c for c, _ in clusters.values()), ZERO)
    net = sum((n for _, n in clusters.values()), ZERO)
    count = len(clusters)
    ret = net / cost
    std_error = None
    if count >= 2:
        spread = sum(((n - ret * c) ** 2 for c, n in clusters.values()), ZERO)
        std_error = (Decimal(count) / (count - 1) * spread).sqrt() / cost
    return {"clusters": count, "cost": cost, "return": ret, "std_error": std_error}


def min_rank(values: list) -> list[int]:
    return [1 + sum(1 for other in values if other < value) for value in values]


def gap_stats(over: list, under: list) -> dict:
    """Over return minus under return, with the cluster-robust error of that difference."""
    if not under:
        return {"under_return": None, "gap": None, "gap_std_error": None}
    sums = defaultdict(lambda: [ZERO, ZERO, ZERO, ZERO])  # over cost, over net, under cost, under net
    for offset, members in ((0, over), (2, under)):
        for cluster, cost, net in members:
            sums[cluster][offset] += cost
            sums[cluster][offset + 1] += net
    over_cost, over_net, under_cost, under_net = (sum(v[i] for v in sums.values()) for i in range(4))
    over_ret, under_ret = over_net / over_cost, under_net / under_cost
    spread = sum((((on - over_ret * oc) / over_cost - (un - under_ret * uc) / under_cost) ** 2
                  for oc, on, uc, un in sums.values()), ZERO)
    count = len(sums)
    return {"under_return": under_ret, "gap": over_ret - under_ret,
            "gap_std_error": (Decimal(count) / (count - 1) * spread).sqrt() if count >= 2 else None}


def expected_size_stats(rows: list[dict]) -> dict:
    trades = [r for r in rows if r["cost"] > 0]

    def member(r: dict):
        return cluster_of(r), r["cost"], r["pnl"] - r["taker_fee_low"]

    price_return = {}
    for bucket in {r["price_bucket"] for r in trades}:
        members = [member(r) for r in trades if r["price_bucket"] == bucket]
        price_return[bucket] = (sum((n for _, _, n in members), ZERO)
                                / sum((c for _, c, _ in members), ZERO))
    out = []
    for name in SIZE_NAMES:
        own = [r for r in trades if r["size_bucket"] == name]
        if not own:
            continue
        wide = [r for r in trades if SIZE_NAMES.index(r["size_bucket"]) >= SIZE_NAMES.index(name)]
        below = [r for r in trades if SIZE_NAMES.index(r["size_bucket"]) < SIZE_NAMES.index(name)]
        mine, over = ratio([member(r) for r in own]), ratio([member(r) for r in wide])
        out.append({
            "bucket": name, "label": SIZE_LABELS[name], "sort": SIZE_NAMES.index(name) + 1,
            "clusters": mine["clusters"], "return": mine["return"],
            "std_error": mine["std_error"],
            "price_mix_return": sum((r["cost"] * price_return[r["price_bucket"]] for r in own),
                                    ZERO) / mine["cost"],
            "over_clusters": over["clusters"], "over_return": over["return"],
            "over_std_error": over["std_error"],
            **gap_stats([member(r) for r in wide], [member(r) for r in below]),
        })
    log_cost = [math.log10(float(r["cost"])) for r in trades]
    net_ratio = [float((r["pnl"] - r["taker_fee_low"]) / r["cost"]) for r in trades]
    win = [0.0 if r["losing"] else 1.0 for r in trades]
    return {
        "clusters": len({cluster_of(r) for r in trades}),
        "correlations": {
            "bucket_rank": statistics.correlation(
                min_rank([row["sort"] for row in out]), min_rank([row["return"] for row in out])
            ) if len(out) >= 2 else None,
            "trade_size_return": statistics.correlation(log_cost, net_ratio),
            "trade_size_win": statistics.correlation(log_cost, win),
        },
        "rows": out,
    }


def rounded_share(value):
    return None if value is None else q(value, SHARE)


# ---- warehouse construction -------------------------------------------------------------------

def market_payload(ticker: str, overrides: dict) -> dict:
    event, yes_option, settlement = MARKETS[ticker]
    payload = {
        "ticker": ticker, "event_ticker": event, "yes_sub_title": yes_option,
        "market_type": "binary", "status": "finalized",
        "result": "yes" if settlement == "1.0000" else "no",
        "settlement_value_dollars": settlement, "volume_fp": f"{VOLUMES[ticker]:.2f}",
        "updated_time": "2026-07-25T00:00:00Z",
    }
    return {**payload, **overrides.get(ticker, {})}


def trade_payload(item: dict, overrides: dict) -> dict:
    payload = {
        "trade_id": item["trade_id"], "ticker": item["ticker"],
        "count_fp": f"{item['count']:.2f}", "created_time": item["created"],
        "yes_price_dollars": f"{item['yes']:.4f}",
        "no_price_dollars": f"{1 - item['yes']:.4f}",
        "taker_side": item["side"], "is_block_trade": False,
    }
    return {**payload, **overrides.get(item["trade_id"], {})}


def seed_and_build(root: Path, *, market_overrides=None, trade_overrides=None, extra_links=()):
    """Write a synthetic warehouse, run the real full build (which publishes), return root."""
    market_overrides = market_overrides or {}
    trade_overrides = trade_overrides or {}
    root.mkdir(parents=True, exist_ok=True)
    initialize(root)
    Bronze(root).write({
        "fixtures": [
            bronze_record(FIXTURES[n], FIXTURES[n]["fixture_id"], FIXTURES[n]["fixture_id"], "FIFA")
            for n in MATCH_FIXTURES
        ],
        "events": [
            bronze_record({"event_ticker": e, "series_ticker": s, "title": e}, e, e, "/events")
            for e, (s, *_rest) in EVENTS.items()
        ],
        "series": [bronze_record({"ticker": s, **v}, s, s, "/series") for s, v in SERIES.items()],
        "markets": [
            bronze_record(market_payload(t, market_overrides), t, t, "/historical/markets")
            for t in MARKETS
        ],
        "trades": [
            bronze_record(trade_payload(item, trade_overrides), item["trade_id"], item["ticker"],
                          "/historical/trades")
            for item in TRADES
        ],
        # One candle keeps bronze.candles present. The loss models do not read it.
        "candles": [bronze_record({"end_period_ts": 1783900000, "volume": "0",
                                   "open_interest": "0"},
                                  f"{MEX}|1|1783900000", MEX,
                                  f"/historical/markets/{MEX}/candlesticks")],
    })
    links = [
        (event, FIXTURES[n]["fixture_id"], is_ml)
        for event, (_series, scope, n, is_ml) in EVENTS.items() if scope == "fixture"
    ]
    with connect(root) as db:
        db.executemany(
            "insert into ops.event_scope values (?, ?, ?, ?, ?)",
            [(e, s, "included", scope, "test") for e, (s, scope, _n, _m) in EVENTS.items()],
        )
        db.executemany("insert into ops.fixture_links values (?, ?, ?)", links + list(extra_links))
    start, end = timestamp("2026-04-01T00:00:00Z"), timestamp("2026-08-01T00:00:00Z")
    windows = []
    for ticker in MARKETS:
        volume = Decimal(market_payload(ticker, market_overrides)["volume_fp"])
        windows.append(Window("trades", ticker, "/historical/trades", start, end, volume))
        windows.append(Window(
            "candles", ticker, f"/historical/markets/{ticker}/candlesticks", start, end, volume
        ))
    prepare_plan(root, "full", windows, {})
    with connect(root) as db:
        db.execute("update ops.fetches set status = 'complete', rows_loaded = 1")
    build(root, "full", len(MATCH_FIXTURES))
    with connect(root) as db:
        db.execute("checkpoint")
    return root


def copy_warehouse(test: unittest.TestCase, source: Path) -> Path:
    scratch = TemporaryDirectory(prefix="kalshi-loss-copy-")
    test.addCleanup(scratch.cleanup)
    root = Path(scratch.name)
    for path in source.glob("kalshi.duckdb*"):
        shutil.copy2(path, root / path.name)
    return root


def rows(root: Path, sql: str, params=()) -> list[dict]:
    with connect(root, read_only=True) as db:
        cursor = db.execute(sql, list(params))
        names = [column[0] for column in cursor.description]
        return [dict(zip(names, row)) for row in cursor.fetchall()]


def gold_slot(root: Path):
    with connect(root, read_only=True) as db:
        return state(db, "gold_slot")


def failed_dbt_tests(root: Path) -> set[str]:
    results = json.loads((root / "dbt-target" / "run_results.json").read_text())["results"]
    return {
        result["unique_id"].split(".")[2]
        for result in results
        if result["unique_id"].startswith("test.") and result["status"] in ("fail", "error")
    }


class TemplateTests(unittest.TestCase):
    """Builds the synthetic warehouse once per class. Each test works on a copy."""

    @classmethod
    def setUpClass(cls):
        scratch = TemporaryDirectory(prefix="kalshi-loss-template-")
        cls.addClassCleanup(scratch.cleanup)
        cls.template = seed_and_build(Path(scratch.name))

    def copy(self) -> Path:
        return copy_warehouse(self, self.template)


def normalise(value) -> str:
    if value is None:
        return ""
    return str(Decimal(str(value)).quantize(Decimal("0.00000001"), rounding=ROUND_HALF_UP))


def signature_db(row: dict) -> tuple:
    return (
        row["market_ticker"], str(row["trade_date"]), row["market_class"], row["stage"],
        row["phase"], row["price_bucket"], row["size_bucket"], row["team_code"] or "",
        *(normalise(row[k]) for k in ("contracts", "taker_cost", "taker_payout", "taker_pnl",
                                      "taker_fee_low", "taker_fee_high", "maker_fee_low",
                                      "maker_fee_high")),
        bool(row["is_losing"]),
    )


def signature_model(row: dict) -> tuple:
    return (
        row["key"][0], str(row["trade_date"]), row["market_class"], row["stage"], row["phase"],
        row["price_bucket"], row["size_bucket"], row["team_code"] or "",
        *(normalise(row[k]) for k in ("contracts", "cost", "payout", "pnl", "taker_fee_low",
                                      "taker_fee_high", "maker_fee_low", "maker_fee_high")),
        row["losing"],
    )


class LossModelTests(TemplateTests):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.gold = rows(cls.template, "select * from gold.trade_pnl")

    def one(self, ticker: str, day: str, cost: str, payout: str | None = None) -> dict:
        """The single gold.trade_pnl row for a hand-picked trade."""
        found = [
            r for r in self.gold
            if r["market_ticker"] == ticker and str(r["trade_date"]) == day
            and r["taker_cost"] == Decimal(cost)
            and (payout is None or r["taker_payout"] == Decimal(payout))
        ]
        self.assertEqual(len(found), 1, (ticker, day, cost, payout))
        return found[0]

    def test_trade_pnl_yes_no_and_scalar_settlement(self):
        # Hand-worked values, not from the model.
        win = self.one(MEX, "2026-06-01", "30", "100")
        self.assertEqual(win["taker_pnl"], Decimal("70.000000"))
        loss = self.one(MEX, "2026-06-01", "7", "0")
        self.assertEqual((loss["taker_payout"], loss["taker_pnl"]),
                         (Decimal("0.000000"), Decimal("-7.000000")))
        # Scalar 0.37: 10 yes at 0.50 pays 3.70 on 5.00 cost; 10 no at 0.50 pays 6.30.
        self.assertEqual(self.one(WIN_ESP, "2026-05-01", "5", "3.7")["taker_pnl"],
                         Decimal("-1.300000"))
        self.assertEqual(self.one(WIN_ESP, "2026-05-01", "5", "6.3")["taker_pnl"],
                         Decimal("1.300000"))

    def test_exact_breakeven_is_not_losing(self):
        for cost in ("3.7", "6.3"):
            row = self.one(WIN_ESP, "2026-05-02", cost, cost)
            with self.subTest(cost=cost):
                self.assertEqual(row["taker_pnl"], Decimal("0.000000"))
                self.assertFalse(row["is_losing"])
        self.assertTrue(self.one(WIN_ESP, "2026-05-01", "5", "3.7")["is_losing"])

    def test_fee_hand_worked_examples(self):
        # 100 @ 0.30 before the change: 0.07 x 100 x 0.21 = 1.47, exact, so no cent is added.
        first = self.one(MEX, "2026-06-01", "30", "100")
        self.assertEqual(first["taker_fee_low"], Decimal("1.470000000000"))
        self.assertEqual(first["taker_fee_high"], Decimal("1.470000000000"))
        # 100 @ 0.50: 0.07 x 100 x 0.25 = 1.75 exactly, so high equals low.
        half = self.one(MEX, "2026-06-01", "50", "100")
        self.assertEqual(half["taker_fee_low"], Decimal("1.750000000000"))
        self.assertEqual(half["taker_fee_high"], Decimal("1.750000000000"))
        # 40 @ 0.30 at the change: taker 0.588 -> 0.59; maker 0.0175 x 40 x 0.21 = 0.147 -> 0.15.
        at_change = [
            r for r in self.gold
            if r["market_ticker"] == MEX and str(r["trade_date"]) == "2026-06-05"
            and r["taker_cost"] == Decimal("12") and r["maker_fee_high"] > 0
        ]
        self.assertEqual(len(at_change), 1)
        self.assertEqual(at_change[0]["taker_fee_low"], Decimal("0.588000000000"))
        self.assertEqual(at_change[0]["taker_fee_high"], Decimal("0.590000000000"))
        self.assertEqual(at_change[0]["maker_fee_low"], Decimal("0.147000000000"))
        self.assertEqual(at_change[0]["maker_fee_high"], Decimal("0.150000000000"))
        # 10.50 @ 0.33 on a 0.5-multiplier series: raw 0.08125425, so high rounds up to 0.09.
        fractional = self.one(O25, "2026-06-10", "3.465")
        self.assertEqual(fractional["taker_fee_low"], Decimal("0.081254250000"))
        self.assertEqual(fractional["taker_fee_high"], Decimal("0.090000000000"))
        # Maker on a series with no effective-dated change: 0.0175 x 10 x 0.25 = 0.04375 -> 0.05.
        maker_only = self.one(WIN_ESP, "2026-05-01", "5", "3.7")
        self.assertEqual(maker_only["maker_fee_low"], Decimal("0.043750000000"))
        self.assertEqual(maker_only["maker_fee_high"], Decimal("0.050000000000"))

    def test_maker_fees_only_at_or_after_effective_at_for_maker_series(self):
        pair = [
            r for r in self.gold
            if r["market_ticker"] == MEX and str(r["trade_date"]) == "2026-06-05"
            and r["taker_cost"] == Decimal("12")
        ]
        # Just before effective_at is quadratic (no maker fee); exactly at it is maker-bearing.
        self.assertEqual(sorted(r["maker_fee_high"] for r in pair), [0, Decimal("0.150000000000")])
        self.assertEqual(self.one(O25, "2026-06-10", "3.465")["maker_fee_high"], 0)

    def test_one_row_per_trade_and_every_row_matches_the_model(self):
        self.assertEqual(
            rows(self.template, "select count(*) as n from silver.trades")[0]["n"], len(TRADES)
        )
        self.assertEqual(len(self.gold), len(TRADES))
        self.assertEqual(
            sorted(signature_db(r) for r in self.gold),
            sorted(signature_model(r) for r in MODEL),
        )

    def test_price_bucket_edges_use_taker_side_price(self):
        # Count 1 per trade, so taker cost equals the taker's price. Ivory Coast, 2026-06-06.
        actual = sorted(
            (r["taker_cost"], r["price_bucket"]) for r in self.gold
            if r["market_ticker"] == CIV and str(r["trade_date"]) == "2026-06-06"
        )
        expected = sorted([
            (Decimal("0.0010"), "01-05"),  # sub-cent
            (Decimal("0.0050"), "01-05"),
            (Decimal("0.0500"), "01-05"),  # exactly 5 cents
            (Decimal("0.0550"), "06-10"),  # 5.5 cents
            (Decimal("0.1000"), "06-10"),
            (Decimal("0.1001"), "11-20"),
            (Decimal("0.9400"), "91-94"),
            (Decimal("0.9401"), "95-99"),
            (Decimal("0.9950"), "95-99"),  # over 99 cents
            (Decimal("0.9990"), "95-99"),
            (Decimal("0.9950"), "95-99"),  # taker side no at no-price 0.9950 (yes price 0.0050)
            (Decimal("0.0050"), "01-05"),  # taker side no at no-price 0.0050 (yes price 0.9950)
        ])
        self.assertEqual(actual, expected)

    def test_size_bucket_edges_use_taker_cost(self):
        actual = sorted(
            (r["taker_cost"], r["size_bucket"]) for r in self.gold
            if r["market_ticker"] == RSA and str(r["trade_date"]) == "2026-06-04"
        )
        expected = sorted([
            (Decimal("9.99"), "lt_10"),
            (Decimal("10.00"), "10_100"),
            (Decimal("99.99"), "10_100"),
            (Decimal("100.00"), "100_1k"),
            (Decimal("999.99"), "100_1k"),
            (Decimal("1000.00"), "1k_10k"),
            (Decimal("9999.99"), "1k_10k"),
            (Decimal("10000.00"), "10k_25k"),
            (Decimal("24999.99"), "10k_25k"),
            (Decimal("25000.00"), "25k_50k"),
            (Decimal("49999.99"), "25k_50k"),
            (Decimal("50000.00"), "50k_100k"),
            (Decimal("99999.99"), "50k_100k"),
            (Decimal("100000.00"), "ge_100k"),
        ])
        self.assertEqual(actual, expected)

    def test_phase_switches_to_in_play_exactly_at_kickoff(self):
        # Two trades of 2 @ 0.50 cost 1.00 each; the no side pays 0 and the yes side pays 2.
        phases = sorted(
            (r["taker_payout"], r["phase"]) for r in self.gold
            if r["market_ticker"] == MEX and str(r["trade_date"]) == "2026-06-11"
        )
        self.assertEqual(phases, [(Decimal("0.000000"), "pre_match"),
                                  (Decimal("2.000000"), "in_play")])
        self.assertEqual(self.one(WIN_ESP, "2026-05-01", "5", "3.7")["phase"], "future")

    def test_team_resolves_for_every_moneyline_trade(self):
        self.assertTrue(all(r["team_code"] == "CIV" for r in self.gold
                            if r["market_ticker"] == CIV))
        self.assertTrue(all(r["team_code"] == "ECU" for r in self.gold
                            if r["market_ticker"] == ECU))
        self.assertTrue(all(r["team_code"] is None for r in self.gold
                            if r["market_ticker"] in (O25, WIN_ESP)))
        self.assertFalse(any(r["market_class"] == "moneyline" and r["team_code"] is None
                             for r in self.gold))

    def test_summary_equals_independent_python_sum(self):
        summary = rows(self.template, "select * from gold.loss_summary")[0]
        expected = aggregate(MODEL)
        for key, value in expected.items():
            with self.subTest(measure=key):
                if key.endswith("_share"):
                    self.assertAlmostEqual(float(summary[key]), float(value), places=9)
                else:
                    self.assertTrue(close(summary[key], value), (summary[key], value))
        self.assertEqual(summary["markets"], len(MARKETS))
        self.assertEqual(summary["unfinalized_markets"], 0)
        self.assertEqual(summary["null_settlement_markets"], 0)
        self.assertTrue(close(summary["reported_contracts"], 1000 * PAD))
        self.assertEqual(float(summary["coverage_ratio"]), 0.999)
        self.assertEqual(summary["fee_series"], 3)
        self.assertEqual(summary["maker_fee_series"], 2)

    def test_every_segment_row_matches_independent_group_sum(self):
        expected = expected_segments(MODEL)
        seen = defaultdict(set)
        for row in rows(self.template, "select * from gold.loss_by_segment"):
            dimension, bucket = row["dimension"], row["bucket"]
            seen[dimension].add(bucket)
            with self.subTest(dimension=dimension, bucket=bucket):
                want = expected[dimension][bucket]
                for key in ("trades", "contracts", "taker_cost", "taker_payout", "taker_pnl",
                            "maker_pnl", "losing_trades", "taker_fees_low", "taker_fees_high",
                            "maker_fees_low", "maker_fees_high", "taker_pnl_after_fees_high"):
                    self.assertTrue(close(row[key], want[key]), key)
                self.assertAlmostEqual(float(row["losing_trade_share"]),
                                       float(want["losing_trade_share"]), places=9)
                self.assertGreaterEqual(int(row["trades"]), 10)
                if dimension == "series":
                    self.assertEqual(row["label"], SERIES[bucket]["title"])
                if dimension == "size_bucket":
                    self.assertEqual(row["label"], SIZE_LABELS[bucket])
                if dimension == "team":
                    self.assertEqual(row["label"], {
                        "MEX": "Mexico", "RSA": "South Africa", "CIV": "Côte d'Ivoire",
                        "ECU": "Ecuador", "ESP": "Spain",
                    }[bucket])
        for dimension, buckets in expected.items():
            self.assertEqual(seen[dimension], set(buckets), dimension)

    def test_full_coverage_dimensions_reconcile_to_summary(self):
        summary = rows(self.template, "select * from gold.loss_summary")[0]
        segment_rows = rows(self.template, "select * from gold.loss_by_segment")
        measures = ("trades", "contracts", "taker_cost", "taker_payout", "taker_pnl", "maker_pnl",
                    "losing_trades", "taker_fees_low", "taker_fees_high", "maker_fees_low",
                    "maker_fees_high")
        for dimension in FULL_COVERAGE:
            members = [r for r in segment_rows if r["dimension"] == dimension]
            for measure in measures:
                with self.subTest(dimension=dimension, measure=measure):
                    total = sum((Decimal(str(r[measure])) for r in members), ZERO)
                    self.assertTrue(close(total, summary[measure]))

    def test_match_and_team_are_fixture_only_and_partial(self):
        segment_rows = rows(self.template, "select * from gold.loss_by_segment")
        match_trades = sum(r["trades"] for r in segment_rows if r["dimension"] == "match")
        team_trades = sum(r["trades"] for r in segment_rows if r["dimension"] == "team")
        self.assertEqual(match_trades, sum(1 for r in MODEL if r["match_number"] is not None))
        self.assertEqual(team_trades, sum(1 for r in MODEL if r["team_code"] is not None))
        self.assertLess(team_trades, len(MODEL))

    def test_series_match_and_team_sort_biggest_loss_first(self):
        segment_rows = rows(self.template, "select * from gold.loss_by_segment")
        for dimension in ("series", "match", "team"):
            members = sorted(
                (r for r in segment_rows if r["dimension"] == dimension), key=lambda r: r["sort"]
            )
            with self.subTest(dimension=dimension):
                self.assertEqual([int(r["sort"]) for r in members],
                                 list(range(1, len(members) + 1)))
                pnl = [Decimal(str(r["taker_pnl"])) for r in members]
                self.assertEqual(pnl, sorted(pnl))
        series = sorted(
            (r for r in segment_rows if r["dimension"] == "series"), key=lambda r: r["sort"]
        )
        self.assertEqual(series[0]["bucket"], "KXWCTOTAL")
        self.assertTrue(close(series[0]["taker_pnl"], Decimal("-621113.0662")))
        self.assertGreater(Decimal(str(series[-1]["taker_pnl"])), 0)  # takers win in the last series

    def test_ordered_dimensions_sort_in_contract_order(self):
        segment_rows = rows(self.template, "select * from gold.loss_by_segment")

        def order(dimension):
            members = sorted(
                (r for r in segment_rows if r["dimension"] == dimension), key=lambda r: r["sort"]
            )
            return [r["bucket"] for r in members]

        self.assertEqual(order("market_class"), ["moneyline", "match_prop", "future"])
        self.assertEqual(order("phase"), ["future", "pre_match", "in_play"])
        self.assertEqual(order("price_bucket"), [bucket for _, bucket in PRICE_EDGES] + ["95-99"])
        self.assertEqual(order("size_bucket"), [bucket for _, bucket in SIZE_EDGES] + ["ge_100k"])

    def test_daily_groups_by_utc_trade_date_and_accumulates(self):
        expected = expected_daily(MODEL)
        actual = rows(self.template, "select * from gold.loss_daily order by date")
        self.assertEqual([r["date"] for r in actual], [e["date"] for e in expected])
        dates = [r["date"] for r in actual]
        self.assertIn(datetime(2026, 6, 2).date(), dates)
        self.assertIn(datetime(2026, 6, 3).date(), dates)
        for got, want in zip(actual, expected):
            for key, value in want.items():
                if key != "date":
                    with self.subTest(date=want["date"], measure=key):
                        self.assertTrue(close(got[key], value))

    def test_daily_reconciles_to_summary(self):
        summary = rows(self.template, "select * from gold.loss_summary")[0]
        last = rows(self.template, "select * from gold.loss_daily order by date desc limit 1")[0]
        total = rows(self.template, "select sum(taker_pnl) as s, sum(trades) as n from gold.loss_daily")[0]
        self.assertTrue(close(total["s"], summary["taker_pnl"]))
        self.assertEqual(int(total["n"]), summary["trades"])
        self.assertTrue(close(last["cum_taker_pnl"], summary["taker_pnl"]))
        self.assertTrue(close(last["cum_taker_fees_high"], summary["taker_fees_high"]))

    def test_size_stats_table_matches_independent_model(self):
        want = expected_size_stats(MODEL)
        got = rows(self.template, "select * from gold.loss_size_stats order by sort")
        self.assertEqual([r["bucket"] for r in got], [r["bucket"] for r in want["rows"]])
        for row, expected in zip(got, want["rows"]):
            with self.subTest(bucket=expected["bucket"]):
                self.assertEqual(row["label"], expected["label"])
                self.assertEqual(int(row["sort"]), expected["sort"])
                self.assertEqual(int(row["clusters"]), expected["clusters"])
                self.assertEqual(int(row["over_clusters"]), expected["over_clusters"])
                for key in SIZE_FLOATS:
                    if expected[key] is None:
                        self.assertIsNone(row[key], key)
                    else:
                        self.assertAlmostEqual(float(row[key]), float(expected[key]), places=9,
                                               msg=key)
                self.assertEqual(int(row["total_clusters"]), want["clusters"])
                for key, column in SIZE_CORRELATIONS.items():
                    self.assertAlmostEqual(float(row[column]), want["correlations"][key],
                                           places=9, msg=column)

    def test_each_market_nets_to_zero_between_taker_and_maker(self):
        nets = rows(self.template, """
            select market_ticker, sum(taker_pnl) + sum(maker_pnl) as net
            from gold.trade_pnl group by market_ticker
        """)
        self.assertEqual(len(nets), len(TRADED_MARKETS))
        self.assertTrue(all(close(r["net"], 0) for r in nets))


class LossGateTests(unittest.TestCase):
    """dbt tests in dbt/tests/loss_* must stop publication on bad data."""

    def assert_refused(self, root: Path, **variant):
        with self.assertRaises(subprocess.CalledProcessError):
            seed_and_build(root, **variant)
        self.assertIsNone(gold_slot(root))

    def test_null_settlement_on_a_traded_market_fails_the_build(self):
        scratch = TemporaryDirectory(prefix="kalshi-loss-null-")
        self.addCleanup(scratch.cleanup)
        root = Path(scratch.name)
        self.assert_refused(root, market_overrides={RSA: {"settlement_value_dollars": None}})
        self.assertIn("loss_no_null_settlement", failed_dbt_tests(root))

    def test_event_linked_to_two_fixtures_fails_the_build(self):
        # Fan-out: fixture_events gets two rows for ML1, so trade_pnl would double. The build must
        # refuse through a dbt test (the fixture_events uniqueness test or the row count test).
        scratch = TemporaryDirectory(prefix="kalshi-loss-fanout-")
        self.addCleanup(scratch.cleanup)
        root = Path(scratch.name)
        self.assert_refused(root, extra_links=((ML1, FIXTURES[9]["fixture_id"], False),))
        self.assertTrue(
            failed_dbt_tests(root) & {"loss_trade_pnl_row_count", "unique_fixture_events_event_ticker"},
            failed_dbt_tests(root),
        )

    def test_yes_plus_no_not_equal_to_one_fails_the_build(self):
        scratch = TemporaryDirectory(prefix="kalshi-loss-yesno-")
        self.addCleanup(scratch.cleanup)
        bad = TRADES[0]["trade_id"]
        self.assert_refused(Path(scratch.name), trade_overrides={bad: {"no_price_dollars": "0.6000"}})

    def test_missing_taker_side_fails_the_build_instead_of_becoming_no(self):
        scratch = TemporaryDirectory(prefix="kalshi-loss-side-")
        self.addCleanup(scratch.cleanup)
        bad = TRADES[0]["trade_id"]
        self.assert_refused(Path(scratch.name), trade_overrides={bad: {"taker_side": None}})

    def test_unresolvable_moneyline_team_fails_the_build(self):
        scratch = TemporaryDirectory(prefix="kalshi-loss-team-")
        self.addCleanup(scratch.cleanup)
        self.assert_refused(Path(scratch.name),
                            market_overrides={RSA: {"yes_sub_title": "Reg Time: Narnia"}})


class LossExportTests(TemplateTests):
    def export(self, root: Path, now: datetime = NOW) -> Path:
        with connect(root, read_only=True) as db:
            return export_loss_edition(db, root, COMPETITION, now=now)

    def edition(self, root: Path) -> dict:
        return json.loads(self.export(root).read_bytes())

    def context_dir(self, overrides=None, *, write_context=True) -> TemporaryDirectory:
        """Reference dir with the real fee-change file and a valid context, with overrides."""
        scratch = TemporaryDirectory(prefix="kalshi-loss-reference-")
        self.addCleanup(scratch.cleanup)
        Path(scratch.name, "kalshi_fee_changes.json").write_text(
            (REFERENCE / "kalshi_fee_changes.json").read_text()
        )
        if write_context:
            context = {
                "people": None, "notes": [], "limitations": ["Test limitation."],
                "fees_source": {"url": "https://example.test/fees", "title": "Test fees"},
                **(overrides or {}),
            }
            Path(scratch.name, f"{COMPETITION['id']}_external_context.json").write_text(
                json.dumps(context)
            )
        return scratch

    def test_writes_json_and_sha256_of_the_exact_bytes_without_temp_leftovers(self):
        root = self.copy()
        path = self.export(root)
        self.assertEqual(path, root / "exports" / "fifa_world_cup_2026" / f"{EDITION}.json")
        body = path.read_bytes()
        digest = (path.parent / f"{EDITION}.sha256").read_text()
        self.assertEqual(digest, hashlib.sha256(body).hexdigest() + "\n")
        self.assertEqual(sorted(p.name for p in path.parent.iterdir()),
                         sorted([f"{EDITION}.json", f"{EDITION}.sha256"]))

    def test_json_is_utf8_sorted_two_space_indent_with_trailing_newline(self):
        text = self.export(self.copy()).read_bytes().decode("utf-8")
        canonical = json.dumps(json.loads(text), sort_keys=True, indent=2, ensure_ascii=False) + "\n"
        self.assertEqual(text, canonical)
        self.assertIn("Côte d'Ivoire", text)

    def test_schema_matches_the_contract(self):
        edition = self.edition(self.copy())
        self.assertEqual(set(edition), {
            "schema_version", "edition_id", "generated_at", "competition", "data", "fees",
            "summary", "segments", "size_stats", "daily", "external_context", "limitations",
        })
        self.assertEqual(edition["schema_version"], 1)
        self.assertEqual(edition["edition_id"], EDITION)
        self.assertEqual(edition["generated_at"], "2026-12-12T10:00:00Z")
        self.assertEqual(edition["competition"],
                         {"id": COMPETITION["id"], "name": COMPETITION["name"],
                          "year": COMPETITION["year"]})
        self.assertEqual(set(edition["data"]), {
            "source", "first_trade_at", "last_trade_at", "markets", "trades", "contracts",
            "reported_contracts", "coverage_ratio",
        })
        self.assertEqual(set(edition["fees"]), {
            "taker_rate", "maker_rate", "maker_fee_series", "fee_series", "source_url",
            "source_title", "fee_changes_source_url",
        })
        measures = {
            "trades", "contracts", "taker_cost", "taker_payout", "taker_pnl", "maker_pnl",
            "losing_trades", "losing_trade_share", "losing_contract_share", "losing_cost_share",
            "taker_fees_low", "taker_fees_high", "maker_fees_low", "maker_fees_high",
            "taker_pnl_after_fees_low", "taker_pnl_after_fees_high",
            "maker_pnl_after_fees_low", "maker_pnl_after_fees_high",
        }
        self.assertEqual(set(edition["summary"]), measures)
        self.assertEqual(set(edition["segments"]), {
            "market_class", "stage", "phase", "price_bucket", "size_bucket", "series", "match",
            "team",
        })
        for dimension, members in edition["segments"].items():
            self.assertTrue(members, dimension)
            for member in members:
                self.assertEqual(set(member), {"bucket", "label", "sort"} | measures, dimension)
                self.assertGreaterEqual(member["trades"], 10, dimension)
        self.assertEqual(set(edition["daily"][0]), {
            "period_start", "date", "trades", "taker_cost", "taker_pnl", "taker_fees_low",
            "taker_fees_high", "cum_taker_pnl", "cum_taker_fees_low", "cum_taker_fees_high",
        })
        dates = [d["date"] for d in edition["daily"]]
        self.assertEqual(dates, sorted(dates))
        self.assertEqual(set(edition["external_context"]), {"people", "notes"})
        self.assertEqual(edition["fees"]["fee_changes_source_url"], FEE_CHANGES["source_url"])
        self.assertEqual(edition["fees"]["taker_rate"], 0.07)
        self.assertEqual(edition["fees"]["maker_rate"], 0.0175)
        self.assertEqual(edition["fees"]["fee_series"], 3)
        self.assertEqual(edition["fees"]["maker_fee_series"], 2)

    def test_data_window_is_the_only_timestamp_pair(self):
        edition = self.edition(self.copy())
        created = [datetime.fromisoformat(item["created"]) for item in TRADES]
        self.assertEqual(edition["data"]["first_trade_at"], min(created).astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"))
        self.assertEqual(edition["data"]["last_trade_at"], max(created).astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"))

    def test_no_trade_level_fields_or_identifiers_anywhere(self):
        edition = self.edition(self.copy())
        forbidden_keys = {
            "trade_id", "traded_at", "trade_date", "yes_price", "no_price", "yes_price_dollars",
            "no_price_dollars", "taker_price", "count_fp", "created_time", "ticker",
            "market_ticker", "taker_outcome_side", "taker_side",
        }
        trade_ids = {item["trade_id"] for item in TRADES}
        found_keys, found_strings = set(), set()

        def walk(node):
            if isinstance(node, dict):
                found_keys.update(node)
                for value in node.values():
                    walk(value)
            elif isinstance(node, list):
                for value in node:
                    walk(value)
            elif isinstance(node, str):
                found_strings.add(node)

        walk(edition)
        self.assertFalse(found_keys & forbidden_keys, found_keys & forbidden_keys)
        self.assertFalse(found_strings & trade_ids)
        self.assertFalse(found_strings & set(MARKETS))

    def test_summary_and_daily_equal_independent_sums_rounded_half_up(self):
        edition = self.edition(self.copy())
        for key, value in aggregate(MODEL).items():
            with self.subTest(measure=key):
                if key.endswith("_share"):
                    self.assertEqual(edition["summary"][key], q(value, SHARE))
                elif key in ("trades", "losing_trades"):
                    self.assertEqual(edition["summary"][key], int(value))
                else:
                    self.assertEqual(edition["summary"][key], q(value, CENT))
        self.assertEqual(edition["data"]["trades"], len(TRADES))
        self.assertEqual(edition["data"]["markets"], len(MARKETS))
        self.assertEqual(edition["data"]["reported_contracts"], float(1000 * PAD))
        self.assertEqual(edition["data"]["coverage_ratio"], 0.999)
        want_periods = expected_periods(MODEL)
        self.assertEqual(len(edition["daily"]), len(want_periods))
        for day, want in zip(edition["daily"], want_periods):
            with self.subTest(period_start=want["period_start"]):
                self.assertEqual(day["period_start"], want["period_start"].isoformat())
                self.assertEqual(day["date"], want["date"].isoformat())
                self.assertEqual(day["trades"], want["trades"])
                for key in ("taker_cost", "taker_pnl", "taker_fees_low", "taker_fees_high",
                            "cum_taker_pnl", "cum_taker_fees_low", "cum_taker_fees_high"):
                    self.assertEqual(day[key], q(want[key], CENT), key)

    def test_daily_periods_merge_sparse_days_forward_and_tail_backward(self):
        daily = self.edition(self.copy())["daily"]
        self.assertTrue(all(d["trades"] >= MIN_PERIOD_TRADES for d in daily))
        # Sparse 2026-05-01 and 05-02 merge forward into 05-10.
        self.assertEqual((daily[0]["period_start"], daily[0]["date"], daily[0]["trades"]),
                         ("2026-05-01", "2026-05-10", 21))
        # The short tail (07-18 to 07-20) merges backward into the period before it.
        self.assertEqual((daily[-1]["period_start"], daily[-1]["date"], daily[-1]["trades"]),
                         ("2026-07-18", "2026-07-20", 19))
        for previous, current in zip(daily, daily[1:]):
            self.assertLess(previous["date"], current["period_start"])

    def test_daily_row_under_ten_trades_refuses_the_export(self):
        root = self.copy()
        slot = gold_slot(root)
        with connect(root) as db:
            # Stands in for a published daily table whose days hold no trades at all.
            db.execute(f"update {slot}.loss_daily set trades = 0")
        with self.assertRaisesRegex(RuntimeError, "daily rows have fewer than 10 trades"):
            self.export(root)
        self.assertFalse((root / "exports").exists())

    def test_notes_are_cited_objects_and_people_is_null_when_the_file_says_so(self):
        edition = self.edition(self.copy())
        self.assertIsNone(edition["external_context"]["people"])
        self.assertTrue(edition["external_context"]["notes"])
        for note in edition["external_context"]["notes"]:
            self.assertEqual(set(note), {"text", "source_title", "source_url"})

    def test_people_average_is_negated_after_fee_high_pnl_per_trader_half_up(self):
        root = self.copy()
        slot = gold_slot(root)
        with connect(root) as db:
            # -1.00 after fees over 8 traders is 0.125, which rounds half up to 0.13.
            db.execute(f"update {slot}.loss_summary set taker_pnl_after_fees_high = -1.00")
        people = {"traders": 8, "scope": "Test group", "source_title": "Test source",
                  "source_url": "https://example.test/source", "published": "2026-07-19"}
        scratch = self.context_dir({"people": people})
        with patch("kalshi_soccer.export.REFERENCE", Path(scratch.name)):
            edition = self.edition(root)
        self.assertEqual(edition["external_context"]["people"],
                         {**people, "avg_net_taker_loss_per_trader": 0.13})

    def test_people_traders_must_be_a_positive_integer(self):
        for traders in (0, 2.5):
            root = self.copy()
            people = {"traders": traders, "scope": "x", "source_title": "x",
                      "source_url": "https://example.test/x", "published": "2026-07-19"}
            scratch = self.context_dir({"people": people})
            with self.subTest(traders=traders), patch(
                "kalshi_soccer.export.REFERENCE", Path(scratch.name)
            ):
                with self.assertRaises((RuntimeError, ValueError)):
                    self.export(root)
                self.assertFalse((root / "exports").exists())

    def test_missing_external_context_file_refuses_the_export(self):
        root = self.copy()
        scratch = self.context_dir(write_context=False)
        with patch("kalshi_soccer.export.REFERENCE", Path(scratch.name)):
            with self.assertRaises(RuntimeError):
                self.export(root)
        self.assertFalse((root / "exports").exists())

    def test_note_that_is_not_an_object_refuses_the_export(self):
        root = self.copy()
        scratch = self.context_dir({"notes": ["a bare string"]})
        with patch("kalshi_soccer.export.REFERENCE", Path(scratch.name)):
            # The export raises ValueError for malformed context; either refusal is acceptable.
            with self.assertRaises((RuntimeError, ValueError)):
                self.export(root)
        self.assertFalse((root / "exports").exists())

    def test_size_stats_export_matches_independent_model_rounded(self):
        want = expected_size_stats(MODEL)
        block = self.edition(self.copy())["size_stats"]
        self.assertEqual(set(block), {"clusters", "correlations", "rows"})
        self.assertEqual(block["clusters"], want["clusters"])
        self.assertEqual(block["correlations"],
                         {key: rounded_share(value) for key, value in want["correlations"].items()})
        self.assertEqual(len(block["rows"]), len(want["rows"]))
        for got, expected in zip(block["rows"], want["rows"]):
            with self.subTest(bucket=expected["bucket"]):
                self.assertEqual(set(got), {"bucket", "label", "sort", "clusters", "return",
                                            "std_error", "price_mix_return", "over_clusters",
                                            "over_return", "over_std_error", "under_return",
                                            "gap", "gap_std_error"})
                for key in ("bucket", "label", "sort", "clusters", "over_clusters"):
                    self.assertEqual(got[key], expected[key], key)
                for key in SIZE_FLOATS:
                    self.assertEqual(got[key], rounded_share(expected[key]), key)

    def test_money_rounds_half_up_not_to_even(self):
        root = self.copy()
        slot = gold_slot(root)
        with connect(root) as db:
            db.execute(f"update {slot}.loss_summary set taker_cost = 10.005")
        self.assertEqual(self.edition(root)["summary"]["taker_cost"], 10.01)

    def test_failed_fetch_window_blocks_export(self):
        root = self.copy()
        slot = gold_slot(root)
        with connect(root) as db:
            # Gold publication refuses failed windows, so this stands in for a window that failed
            # after the published copy was made.
            db.execute(
                f"update {slot}.fetch_coverage set status = 'failed' "
                "where dataset = 'trades' and market_ticker = ?",
                [MEX],
            )
        with self.assertRaisesRegex(RuntimeError, "1 fetch windows failed"):
            self.export(root)
        self.assertFalse((root / "exports").exists())

    def test_segment_row_under_ten_trades_refuses_and_names_the_row(self):
        root = self.copy()
        slot = gold_slot(root)
        with connect(root) as db:
            # Stands in for a published price bucket that holds only 9 trades.
            db.execute(
                f"update {slot}.loss_by_segment set trades = 9 "
                "where dimension = 'price_bucket' and bucket = '91-94'"
            )
        with self.assertRaises(RuntimeError) as caught:
            self.export(root)
        self.assertIn("price_bucket", str(caught.exception))
        self.assertIn("91-94", str(caught.exception))
        self.assertFalse((root / "exports").exists())

    def test_missing_size_stats_row_refuses(self):
        root = self.copy()
        slot = gold_slot(root)
        with connect(root) as db:
            db.execute(f"delete from {slot}.loss_size_stats where bucket = 'ge_100k'")
        with self.assertRaisesRegex(RuntimeError, "loss_size_stats has 7 rows for 8 size buckets"):
            self.export(root)
        self.assertFalse((root / "exports").exists())

    def test_main_export_writes_under_the_competition_directory(self):
        root = self.copy()
        with patch("kalshi_soccer.cli.data_directory", return_value=root), redirect_stdout(StringIO()):
            self.assertEqual(main(["export"]), 0)
        exports = sorted(p.suffix for p in (root / "exports" / "fifa_world_cup_2026").iterdir())
        self.assertEqual(exports, [".json", ".sha256"])


class LossGuardTests(unittest.TestCase):
    """Variant warehouses that each break one export guard."""

    @classmethod
    def setUpClass(cls):
        scratch = TemporaryDirectory(prefix="kalshi-loss-guards-")
        cls.addClassCleanup(scratch.cleanup)
        base = Path(scratch.name)
        cls.unfinalized = seed_and_build(base / "unfinalized",
                                         market_overrides={UNTRADED: {"status": "active"}})
        cls.null_settlement = seed_and_build(
            base / "null", market_overrides={UNTRADED: {"settlement_value_dollars": None}}
        )
        cls.low_coverage = seed_and_build(
            base / "coverage", market_overrides={UNTRADED: {"volume_fp": f"{PAD + 1:.2f}"}}
        )

    def copy_of(self, source: Path) -> Path:
        return copy_warehouse(self, source)

    def assert_export_refused(self, root: Path, pattern: str):
        with connect(root, read_only=True) as db:
            with self.assertRaisesRegex(RuntimeError, pattern):
                export_loss_edition(db, root, COMPETITION, now=NOW)
        self.assertFalse((root / "exports").exists())

    def test_unfinalized_market_in_scope_refuses(self):
        self.assert_export_refused(self.copy_of(self.unfinalized),
                                   "1 markets in scope are not finalized")

    def test_null_settlement_value_refuses(self):
        self.assert_export_refused(self.copy_of(self.null_settlement),
                                   "1 markets lack a settlement value")

    def test_coverage_below_0999_refuses(self):
        root = self.copy_of(self.low_coverage)
        self.assertLess(
            float(rows(root, "select coverage_ratio from gold.loss_summary")[0]["coverage_ratio"]),
            0.999,
        )
        self.assert_export_refused(root, r"coverage ratio .* is below 0\.999")

    def test_main_refuses_and_writes_nothing(self):
        root = self.copy_of(self.unfinalized)
        with (
            patch("kalshi_soccer.cli.data_directory", return_value=root),
            redirect_stdout(StringIO()),
            redirect_stderr(StringIO()) as errors,
        ):
            self.assertEqual(main(["export"]), 1)
        self.assertIn("export failed: Loss export refused", errors.getvalue())
        self.assertFalse((root / "exports").exists())


if __name__ == "__main__":
    unittest.main()

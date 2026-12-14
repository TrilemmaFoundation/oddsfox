"""Local only: gold fee bounds equal fees.schedule_at + platform_fee on a slice of the real warehouse.

Skipped without data/polymarket.duckdb. The full proof (every trade before 2026-05-29, every trade on
2026-07-10, and 200,000 of the rest) is a script run outside the repository.
"""

from datetime import UTC
from decimal import Decimal

import pytest

from polymarket_sports.discovery import ROOT
from polymarket_sports.fees import fee_range, load_periods, schedule_at

DB = ROOT / "data" / "polymarket.duckdb"
SLICE = {
    "before 2026-05-29": "t.traded_at < timestamptz '2026-05-29 00:00:00+00'",
    "2026-07-10": (
        "t.traded_at >= timestamptz '2026-07-10 00:00:00+00' "
        "and t.traded_at < timestamptz '2026-07-11 00:00:00+00'"
    ),
    "rest": (
        "not (t.traded_at < timestamptz '2026-05-29 00:00:00+00') "
        "and not (t.traded_at >= timestamptz '2026-07-10 00:00:00+00' "
        "and t.traded_at < timestamptz '2026-07-11 00:00:00+00')"
    ),
}


@pytest.mark.parametrize("name", sorted(SLICE))
def test_gold_fee_bounds_equal_schedule_at_and_platform_fee(name):
    duckdb = pytest.importorskip("duckdb")
    if not DB.exists():
        pytest.skip("no built warehouse; run polymarket-sports build")
    db = duckdb.connect(str(DB), read_only=True)
    rows = db.execute(
        "select t.side, t.price, t.contracts, t.traded_at, m.fee_type, m.neg_risk, m.created_at, "
        "p.taker_fee_low, p.taker_fee_high "
        "from gold.trade_pnl p join silver.trades t using (trade_id) "
        "join silver.markets m on m.condition_id = t.condition_id "
        f"where ({SLICE[name]}) and hash(t.trade_id) % 1000 = 0"
    ).fetchall()
    assert rows, "the slice is empty"
    periods = load_periods()
    for side, price, size, traded_at, fee_type, neg, created, low, high in rows:
        cohort = created.astimezone(UTC) if created is not None else None
        candidates = schedule_at(
            fee_type, traded_at.astimezone(UTC), periods, neg_risk=neg, side=side, created_at=cohort
        )
        py_low, py_high = fee_range(candidates, Decimal(str(size)), Decimal(str(price)))
        assert abs(py_low - Decimal(str(low))) <= Decimal("1e-9")
        assert abs(py_high - Decimal(str(high))) <= Decimal("1e-9")

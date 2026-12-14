"""Taker fee formula and taker-fill parsing from OrderFilled logs, on synthetic receipts only."""

import json
from datetime import UTC, datetime
from decimal import Decimal

import urllib.error

import pytest

from polymarket_sports import fees as F
from polymarket_sports import ledger as L
from polymarket_sports.fees import platform_fee, taker_fills

USER = "0x" + "11" * 20
COUNTERPARTY = "0x" + "33" * 20
TOKEN = 123456789
SCHEDULE = {"rate": 0.03, "exponent": 1}


def addr_topic(a: str) -> str:
    return "0x" + "0" * 24 + a[2:]


def word(n: int) -> str:
    return format(n, "064x")


def fill_log(
    *,
    maker_amount,
    taker_amount,
    side=0,
    token=TOKEN,
    fee=0,
    builder=0,
    user=USER,
    counterparty=L.EXCHANGE_V2,
    emitter=L.EXCHANGE_V2,
):
    """OrderFilled log. Topics are [signature, order hash, owner, counterparty]; data words are
    side, token, maker_amount, taker_amount, fee, builder, metadata."""
    data = [side, token, maker_amount, taker_amount, fee, builder, 0]
    return {
        "address": emitter,
        "topics": [
            L.TOPIC_ORDER_FILLED_V2,
            "0x" + "ab" * 32,
            addr_topic(user),
            addr_topic(counterparty),
        ],
        "data": "0x" + "".join(word(x) for x in data),
    }


def receipt(*logs, status="0x1"):
    return {"status": status, "logs": list(logs)}


# platform_fee: rate x size x (p(1-p))^exponent


def test_platform_fee_matches_formula_by_hand():
    # 0.03 x 100 x (0.5 x 0.5)^1
    assert platform_fee(Decimal(100), Decimal("0.5"), SCHEDULE) == Decimal("0.75")
    # 0.04 x 100 x (0.2 x 0.8)^2
    assert platform_fee(Decimal(100), Decimal("0.2"), {"rate": 0.04, "exponent": 2}) == Decimal(
        "0.1024"
    )


@pytest.mark.parametrize("exponent", [1, 2, 0.5])
@pytest.mark.parametrize("price", [Decimal("0.1"), Decimal("0.27"), Decimal("0.9")])
def test_platform_fee_is_symmetric_in_price(price, exponent):
    schedule = {"rate": 0.03, "exponent": exponent}
    fee = platform_fee(Decimal(22), price, schedule)
    assert fee > 0
    assert fee == platform_fee(Decimal(22), 1 - price, schedule)


def test_platform_fee_is_zero_at_rate_zero():
    assert platform_fee(Decimal(100), Decimal("0.5"), {"rate": 0, "exponent": 1}) == 0


@pytest.mark.parametrize("schedule", [None, {}])
def test_platform_fee_without_a_schedule_is_zero(schedule):
    assert platform_fee(Decimal(100), Decimal("0.5"), schedule) == 0


@pytest.mark.parametrize("price", [Decimal(0), Decimal(1)])
def test_platform_fee_is_zero_at_certain_prices(price):
    assert platform_fee(Decimal(100), price, SCHEDULE) == 0


def test_platform_fee_decimal_inputs_keep_their_decimal_value():
    # 0.03 x 22.0 x (0.21 x 0.79): exact in Decimal, where binary floats would drift.
    assert platform_fee(Decimal("22.0"), Decimal("0.21"), SCHEDULE) == Decimal("0.109494")


# taker_fills: OrderFilled logs from an exchange, where the counterparty is also an exchange


def test_buy_fill_takes_taker_amount_as_shares_and_maker_amount_as_cash():
    # On a BUY the user gives maker_amount (cash) and receives taker_amount (shares).
    rec = receipt(fill_log(side=0, maker_amount=4_620_000, taker_amount=22_000_000, fee=12_345))
    assert taker_fills(rec, {str(TOKEN)}) == [
        (USER, str(TOKEN), "BUY", 22_000_000, 4_620_000, 12_345, False)
    ]


def test_sell_fill_takes_maker_amount_as_shares_and_taker_amount_as_cash():
    # On a SELL the user gives shares (maker_amount) and receives cash (taker_amount).
    rec = receipt(fill_log(side=1, maker_amount=22_000_000, taker_amount=4_620_000))
    assert taker_fills(rec, {str(TOKEN)}) == [
        (USER, str(TOKEN), "SELL", 22_000_000, 4_620_000, 0, False)
    ]


def test_maker_fill_is_not_a_taker_fill():
    rec = receipt(fill_log(maker_amount=1, taker_amount=2, counterparty=COUNTERPARTY))
    assert taker_fills(rec, {str(TOKEN)}) == []


def test_log_not_emitted_by_an_exchange_is_ignored():
    rec = receipt(fill_log(maker_amount=1, taker_amount=2, emitter=COUNTERPARTY))
    assert taker_fills(rec, {str(TOKEN)}) == []


@pytest.mark.parametrize("emitter", sorted(L.EXCHANGES))
@pytest.mark.parametrize("counterparty", sorted(L.EXCHANGES))
def test_either_exchange_contract_makes_a_taker_fill(emitter, counterparty):
    rec = receipt(
        fill_log(maker_amount=1, taker_amount=2, emitter=emitter, counterparty=counterparty)
    )
    assert len(taker_fills(rec, {str(TOKEN)})) == 1


def test_fills_on_tokens_outside_the_given_set_are_ignored():
    rec = receipt(fill_log(maker_amount=1, taker_amount=2, token=TOKEN + 1))
    assert taker_fills(rec, {str(TOKEN)}) == []


def test_token_ids_above_float_precision_round_trip_exactly():
    big = 2**200 + 7
    rec = receipt(fill_log(maker_amount=1, taker_amount=2, token=big))
    [(_, token, *_)] = taker_fills(rec, {str(big)})
    assert token == str(big)


def test_reverted_transaction_has_no_fills():
    rec = receipt(fill_log(maker_amount=1, taker_amount=2), status="0x0")
    assert taker_fills(rec, {str(TOKEN)}) == []


@pytest.mark.parametrize(("builder", "routed"), [(0, False), (1, True), (int("cd" * 32, 16), True)])
def test_builder_flag_follows_word_five(builder, routed):
    rec = receipt(fill_log(maker_amount=1, taker_amount=2, builder=builder))
    [fill] = taker_fills(rec, {str(TOKEN)})
    assert fill[-1] is routed


def test_wallet_is_lower_cased_and_mixed_logs_keep_their_order():
    # A four-topic log with another signature, sent by an exchange to an exchange, is not a fill.
    other_event = {
        "address": L.EXCHANGE_V2,
        "topics": ["0x" + "ee" * 32, addr_topic(USER), addr_topic(USER), addr_topic(L.EXCHANGE_V2)],
        "data": "0x" + word(5),
    }
    rec = receipt(
        other_event,
        fill_log(side=0, maker_amount=1, taker_amount=2, user="0x" + "AB" * 20),
        fill_log(maker_amount=1, taker_amount=3, counterparty=COUNTERPARTY),
        fill_log(side=1, maker_amount=4, taker_amount=5),
    )
    fills = taker_fills(rec, {str(TOKEN)})
    assert [(f[0], f[2]) for f in fills] == [("0x" + "ab" * 20, "BUY"), (USER, "SELL")]


def test_erc20_transfer_log_in_a_receipt_is_ignored():
    transfer = {
        "address": L.COLLATERAL_V2,
        "topics": [L.TOPIC_ERC20_TRANSFER, addr_topic(USER), addr_topic(L.EXCHANGE_V2)],
        "data": "0x" + word(5),
    }
    rec = receipt(transfer, fill_log(maker_amount=1, taker_amount=2))
    assert len(taker_fills(rec, {str(TOKEN)})) == 1


def test_anonymous_log_in_a_receipt_is_ignored():
    anonymous = {"address": COUNTERPARTY, "topics": [], "data": "0x"}
    rec = receipt(anonymous, fill_log(maker_amount=1, taker_amount=2))
    assert len(taker_fills(rec, {str(TOKEN)})) == 1


# Review round: zero exponent, unchecked fee types, unmatched rows by version, receipt fetch policy
def test_zero_exponent_gives_the_flat_rate_without_a_zero_power_error():
    schedule = {"rate": 0.03, "exponent": 0}
    assert platform_fee(Decimal(10), Decimal("0.5"), schedule) == Decimal("0.3")
    assert platform_fee(Decimal(10), Decimal(0), schedule) == Decimal("0.3")


def test_fee_type_with_no_checked_fills_is_reported():
    market = {"fee_type": "sports_fees_v3", "token_ids": ["1"], "fee_schedule": None}
    report = F.fee_check({}, [], [market], periods=F.load_periods())
    assert report["unchecked_fee_types"] == ["sports_fees_v3"]


def test_unmatched_rows_are_counted_by_exchange_version():
    def row(ts):
        return {
            "transaction_hash": "0xaa",
            "proxy_wallet": "0x1",
            "token_id": "1",
            "side": "BUY",
            "size": 1,
            "price": 0.5,
            "timestamp": ts,
        }

    market = {
        "fee_type": "sports_fees_v2",
        "token_ids": ["1"],
        "fee_schedule": None,
        "market_slug": "m",
    }
    sample = {"0xaa": {"status": "0x1", "logs": []}}
    report = F.fee_check(
        sample, [row(1751000000), row(1790000000)], [market], periods=F.load_periods()
    )
    assert report["rows_without_fill_by_version"] == {"V1": 1, "V2": 1}
    assert report["rows_without_fill"] == 2


def test_receipt_fetch_does_not_retry_a_client_error(monkeypatch, tmp_path):
    calls = []

    def bad_request(_calls):
        calls.append(1)
        raise urllib.error.HTTPError("https://rpc.test", 400, "bad", None, None)

    monkeypatch.setattr(F, "RECEIPTS", tmp_path)
    monkeypatch.setattr(F, "SPIKE_RECEIPTS", tmp_path / "none")
    monkeypatch.setattr(F, "rpc_batch", bad_request)
    with pytest.raises(urllib.error.HTTPError):
        F.get_receipts(["0x" + "ab" * 32])
    assert len(calls) == 1


def test_receipt_fetch_retries_429_then_writes_without_a_temp_file(monkeypatch, tmp_path):
    tx = "0x" + "cd" * 32
    calls = []

    def flaky(_calls):
        calls.append(1)
        if len(calls) == 1:
            raise urllib.error.HTTPError("https://rpc.test", 429, "slow", None, None)
        return [{"status": "0x1", "logs": []}]

    monkeypatch.setattr(F, "RECEIPTS", tmp_path)
    monkeypatch.setattr(F, "SPIKE_RECEIPTS", tmp_path / "none")
    monkeypatch.setattr(F, "rpc_batch", flaky)
    monkeypatch.setattr(F.time, "sleep", lambda _s: None)
    assert F.get_receipts([tx])[tx] == {"status": "0x1", "logs": []}
    assert len(calls) == 2
    assert [p.name for p in tmp_path.iterdir()] == [f"{tx}.json"]


# Review round 2: periods, sampling, V1 decoding, fee_check regimes


def period_table(fee_type="ft"):
    return {
        "fee_types": {
            fee_type: [
                {
                    "effective_at": "2025-01-01T00:00:00Z",
                    "effective_by": "2025-01-01T00:00:00Z",
                    "rate": 0,
                    "exponent": 1,
                    "exchange": "V1",
                },
                {
                    "effective_at": "2026-01-01T00:00:00Z",
                    "effective_by": "2026-01-02T00:00:00Z",
                    "rate": 0.03,
                    "exponent": 1,
                    "exchange": "V2",
                },
                {
                    "effective_at": "2026-02-01T00:00:00Z",
                    "effective_by": "2026-02-02T00:00:00Z",
                    "rate": 0.05,
                    "exponent": 1,
                    "exchange": "V2",
                },
            ]
        }
    }


@pytest.mark.parametrize(
    ("when", "expected"),
    [
        ("2025-01-01T00:00:00", [0]),  # at the zero period's effective_by: certainly in force
        ("2025-06-01T00:00:00", [0]),
        ("2026-01-01T00:00:00", [0, 0.03]),  # at the 0.03 period's start: may not be in force yet
        ("2026-01-01T12:00:00", [0, 0.03]),  # inside its window
        ("2026-01-02T00:00:00", [0.03]),  # at its effective_by: certainly in force
        ("2026-02-01T12:00:00", [0.03, 0.05]),
        ("2026-02-02T00:00:00", [0.05]),
        ("2026-03-01T00:00:00", [0.05]),  # after the last period
    ],
)
def test_schedule_at_table(when, expected):
    t = datetime.fromisoformat(when).replace(tzinfo=UTC)
    candidates = F.schedule_at("ft", t, period_table())
    assert sorted(float(c["rate"]) for c in candidates) == expected


def test_schedule_at_before_the_first_period_raises_a_named_error():
    t = datetime(2024, 12, 31, tzinfo=UTC)
    with pytest.raises(F.NoFeePeriod):
        F.schedule_at("ft", t, period_table())


def test_schedule_at_unmeasured_fee_type_raises_a_named_error():
    t = datetime(2026, 3, 1, tzinfo=UTC)
    with pytest.raises(F.NoFeePeriod, match="no measured periods for politics_fees"):
        F.schedule_at("politics_fees", t, period_table())


def test_schedule_at_keeps_only_the_fills_exchange_version():
    t = datetime(2026, 1, 1, 12, tzinfo=UTC)
    (v2,) = F.schedule_at("ft", t, period_table(), "V2")
    assert v2["rate"] == Decimal("0.03")
    (v1,) = F.schedule_at("ft", t, period_table(), "V1")
    assert v1["rate"] == Decimal(0)


def _table(*periods):
    return {"fee_types": {"ft": list(periods)}}


def _p(effective_at, effective_by=None, rate=0.03, exponent=1, **extra):
    return {
        "effective_at": effective_at,
        "effective_by": effective_by or effective_at,
        "rate": rate,
        "exponent": exponent,
        "exchange": "V2",
        **extra,
    }


def test_schedule_at_effective_until_is_exclusive_and_ends_the_period():
    table = _table(_p("2026-01-01T00:00:00Z", rate=0.04, effective_until="2026-03-01T00:00:00Z"))
    before = datetime(2026, 2, 28, 23, 59, 59, tzinfo=UTC)
    at_end = datetime(2026, 3, 1, tzinfo=UTC)
    assert [c["rate"] for c in F.schedule_at("ft", before, table)] == [Decimal("0.04")]
    with pytest.raises(F.NoFeePeriod):
        F.schedule_at("ft", at_end, table)


def test_schedule_at_equal_start_in_two_groups_gives_both_candidates():
    # Two groups (neg-risk and not) starting at one instant do not supersede each other.
    table = _table(
        _p("2026-01-01T00:00:00Z", rate=0.1, neg_risk=True),
        _p("2026-01-01T00:00:00Z", rate=0.2, neg_risk=False),
    )
    t = datetime(2026, 1, 2, tzinfo=UTC)
    assert sorted(c["rate"] for c in F.schedule_at("ft", t, table)) == [
        Decimal("0.1"),
        Decimal("0.2"),
    ]
    (only,) = F.schedule_at("ft", t, table, neg_risk=True)
    assert only["rate"] == Decimal("0.1")


def test_schedule_at_cohort_and_side_filters_follow_the_market_and_fill():
    table = _table(
        _p(
            "2026-01-01T00:00:00Z",
            rate=0.06,
            side="BUY",
            market_created_from="2026-04-06T00:00:00Z",
        ),
        _p(
            "2026-01-01T00:00:00Z",
            rate=0.1,
            side="SELL",
            market_created_from="2026-04-06T00:00:00Z",
        ),
        _p("2026-01-01T00:00:00Z", rate=0.0, market_created_before="2026-04-06T00:00:00Z"),
    )
    t = datetime(2026, 5, 1, tzinfo=UTC)
    new = datetime(2026, 4, 7, tzinfo=UTC)
    old = datetime(2026, 3, 1, tzinfo=UTC)
    buy = F.schedule_at("ft", t, table, side="BUY", created_at=new)
    assert [c["rate"] for c in buy] == [Decimal("0.06")]
    sell = F.schedule_at("ft", t, table, side="SELL", created_at=new)
    assert [c["rate"] for c in sell] == [Decimal("0.1")]
    old_buy = F.schedule_at("ft", t, table, side="BUY", created_at=old)
    assert [c["rate"] for c in old_buy] == [Decimal(0)]  # only the zero cohort applies


def test_schedule_at_boundaries_are_inclusive_at_start_and_effective_by_exclusive_for_the_window():
    table = _table(_p("2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z", rate=0.04))
    at_start = datetime(2026, 1, 1, tzinfo=UTC)
    one_second_before_by = datetime(2026, 1, 1, 23, 59, 59, tzinfo=UTC)
    at_by = datetime(2026, 1, 2, tzinfo=UTC)
    assert len(F.schedule_at("ft", at_start, table)) == 1  # possibly in force
    assert len(F.schedule_at("ft", one_second_before_by, table)) == 1
    assert [c["rate"] for c in F.schedule_at("ft", at_by, table)] == [Decimal("0.04")]


def test_fee_range_is_the_least_and_greatest_candidate_fee_not_a_range_of_rates():
    # Rate 0.05 with exponent 2 gives 0.003125 at p = 0.5, rate 0.04 with exponent 1 gives 0.01:
    # the least fee comes from the greater rate's competitor, so min-by-rate would be wrong.
    candidates = [
        {"rate": Decimal("0.05"), "exponent": Decimal(2), "base": "p(1-p)", "fee_in_shares": False},
        {"rate": Decimal("0.04"), "exponent": Decimal(1), "base": "p(1-p)", "fee_in_shares": False},
    ]
    low, high = F.fee_range(candidates, Decimal(10), Decimal("0.5"))
    assert low == Decimal("0.03125")
    assert high == Decimal("0.1")


def test_sell_fee_uses_the_min_base_of_the_pre_v2_schedule():
    schedule = {"rate": Decimal("0.1"), "exponent": Decimal(1), "base": "min(p,1-p)"}
    assert F.platform_fee(Decimal(50), Decimal("0.8"), schedule) == Decimal("1.0")  # 0.1 x 50 x 0.2


def test_netted_buy_fee_is_the_withheld_shares_at_the_fill_price():
    # Net size 94 at p = 0.5 with rate 0.06: gross = 94 / (1 - 0.03), fee = 0.06 x gross x 0.25.
    schedule = {
        "rate": Decimal("0.06"),
        "exponent": Decimal(1),
        "base": "p(1-p)",
        "fee_in_shares": True,
    }
    gross = Decimal(94) / Decimal("0.97")
    fee = F.platform_fee(Decimal(94), Decimal("0.5"), schedule)
    assert abs(fee - Decimal("0.06") * gross * Decimal("0.25")) < Decimal("1e-20")
    assert abs(fee - (gross - 94) * Decimal("0.5")) < Decimal("1e-20")  # the same fee in shares


def test_load_periods_rejects_two_periods_of_one_group_starting_together(tmp_path):
    bad = _table(_p("2026-01-01T00:00:00Z", rate=0.03), _p("2026-01-01T00:00:00Z", rate=0.05))
    path = tmp_path / "periods.json"
    path.write_text(json.dumps(bad))
    with pytest.raises(ValueError, match="start together"):
        F.load_periods(path)


def test_periods_file_with_overlapping_windows_is_rejected(tmp_path):
    bad = period_table()
    bad["fee_types"]["ft"][0]["effective_by"] = "2026-06-01T00:00:00Z"  # runs into the 0.03 start
    path = tmp_path / "periods.json"
    path.write_text(json.dumps(bad))
    with pytest.raises(ValueError, match="overlapping"):
        F.load_periods(path)


def test_periods_file_with_start_after_end_is_rejected(tmp_path):
    bad = period_table()
    bad["fee_types"]["ft"][1]["effective_by"] = "2025-12-01T00:00:00Z"
    path = tmp_path / "periods.json"
    path.write_text(json.dumps(bad))
    with pytest.raises(ValueError, match="after effective_by"):
        F.load_periods(path)


def test_allocation_draws_every_fee_type_when_strata_outnumber_n():
    sizes = {("sports_fees_v2", f"c{i}", "2026-05"): 10 for i in range(50)}
    sizes[("sports_fees_v3", "c99", "2026-07")] = 10
    take = F._allocate(sizes, 4, seed=1)
    assert sum(take.values()) == 4
    assert sum(c for (ft, _, _), c in take.items() if ft == "sports_fees_v3") >= 1


def v1_log(*, w0, w1, w2, w3, fee=0, user=USER, exchange=L.EXCHANGE_V1_NEG_RISK, counterparty=None):
    """V1 OrderFilled. Taker-order summary: the user is maker in topic 2, the exchange is topic 3."""
    data = [w0, w1, w2, w3, fee]
    return {
        "address": exchange,
        "topics": [
            L.TOPIC_ORDER_FILLED_V1,
            "0x" + "ab" * 32,
            addr_topic(user),
            addr_topic(counterparty or exchange),
        ],
        "data": "0x" + "".join(word(x) for x in data),
    }


def test_v1_non_neg_risk_taker_fill_decodes_as_v1():
    # The pre-V2 non-neg-risk exchange: same layout as the neg-risk one, taker summary names itself.
    token_ids = {str(TOKEN)}
    buy = receipt(v1_log(w0=0, w1=TOKEN, w2=5_000_000, w3=10_000_000, exchange=F.EXCHANGE_V1))
    sell = receipt(v1_log(w0=TOKEN, w1=0, w2=10_000_000, w3=5_000_000, exchange=F.EXCHANGE_V1))
    assert F._taker_fills(buy, token_ids) == [
        ("V1", (USER, str(TOKEN), "BUY", 10_000_000, 5_000_000, 0, False))
    ]
    assert F._taker_fills(sell, token_ids) == [
        ("V1", (USER, str(TOKEN), "SELL", 10_000_000, 5_000_000, 0, False))
    ]


def test_v1_non_neg_risk_maker_log_is_not_a_taker_fill():
    maker = receipt(
        v1_log(
            w0=0,
            w1=TOKEN,
            w2=5_000_000,
            w3=10_000_000,
            exchange=F.EXCHANGE_V1,
            counterparty=COUNTERPARTY,
        )
    )
    assert F._taker_fills(maker, {str(TOKEN)}) == []


def test_v1_buy_and_sell_decode_and_match_the_v2_control():
    token_ids = {str(TOKEN)}
    buy = receipt(v1_log(w0=0, w1=TOKEN, w2=5_000_000, w3=10_000_000))
    sell = receipt(v1_log(w0=TOKEN, w1=0, w2=10_000_000, w3=5_000_000))
    control = receipt(fill_log(maker_amount=5_000_000, taker_amount=10_000_000, side=0))
    assert F._taker_fills(buy, token_ids) == [
        ("V1", (USER, str(TOKEN), "BUY", 10_000_000, 5_000_000, 0, False))
    ]
    assert F._taker_fills(sell, token_ids) == [
        ("V1", (USER, str(TOKEN), "SELL", 10_000_000, 5_000_000, 0, False))
    ]
    assert F._taker_fills(control, token_ids) == [
        ("V2", (USER, str(TOKEN), "BUY", 10_000_000, 5_000_000, 0, False))
    ]


def check_market():
    return {
        "fee_type": "sports_fees_v2",
        "token_ids": [str(TOKEN)],
        "market_slug": "m",
        "fee_schedule": None,
    }


def check_row(ts, size="10", price=0.5):
    return {
        "transaction_hash": TX,
        "proxy_wallet": USER,
        "token_id": str(TOKEN),
        "side": "BUY",
        "size": size,
        "price": price,
        "timestamp": ts,
    }


TX = "0x" + "aa" * 32
MAY = 1780000000  # 2026-05-28: the 0.03 period is certainly in force
WINDOW = int(datetime(2026, 7, 10, 3, 10, tzinfo=UTC).timestamp())  # inside the 0.05 window


def run_check(log_receipt, ts=MAY, **row_kw):
    return F.fee_check(
        {TX: log_receipt}, [check_row(ts, **row_kw)], [check_market()], periods=period_table_real()
    )


def period_table_real():
    return F.load_periods()


def v2_fill(fee_raw, cash=5_000_000, builder=0):
    return receipt(
        fill_log(maker_amount=cash, taker_amount=10_000_000, side=0, fee=fee_raw, builder=builder)
    )


def test_fee_check_passes_when_the_chain_fee_matches_the_regime():
    # 0.03 x 10 shares x 0.5 x 0.5 = 0.075 USD
    report = run_check(v2_fill(75_000))
    cell = report["by_cell"][("sports_fees_v2", "2026-05")]
    assert cell["pass"] is True and cell["ratio"] == 1


def test_fee_check_fails_when_the_chain_fee_is_another_regime():
    report = run_check(v2_fill(125_000))  # 0.05 charged where 0.03 is in force
    assert report["by_cell"][("sports_fees_v2", "2026-05")]["pass"] is False


@pytest.mark.parametrize(("fee_raw", "passes"), [(75_068, True), (75_083, False)])
def test_fee_check_band_edge_is_one_tenth_of_a_percent(fee_raw, passes):
    report = run_check(v2_fill(fee_raw))
    assert report["by_cell"][("sports_fees_v2", "2026-05")]["pass"] is passes


def test_fee_check_window_fill_passes_inside_the_low_high_band():
    report = run_check(v2_fill(100_000), ts=WINDOW)  # 0.04 charged inside the 0.03 to 0.05 window
    cell = report["by_cell"][("sports_fees_v2", "2026-07")]
    assert cell["pass"] is True and cell["window_fills"] == 1
    assert report["window"]["fills"] == 1 and report["window"]["pass"] is True


def test_fee_check_routed_fill_is_excluded_from_the_checked_cells():
    report = run_check(v2_fill(80_000, builder=1))  # residual 5,000 raw = 0.005 USD
    assert report["by_cell"] == {}
    assert report["builder"]["fills"] == 1 and report["builder"]["negative"] == 0


def test_fee_check_counts_a_negative_builder_residual():
    report = run_check(v2_fill(70_000, builder=1))  # chain below the formula
    assert report["builder"]["negative"] == 1


@pytest.mark.parametrize(("fee_raw", "negative"), [(74_990, 0), (74_900, 1)])
def test_builder_residual_allows_the_1e5_usd_floor_only(fee_raw, negative):
    # formula 75,000 raw: 74,990 is the 1e-5 USD floor of the chain fee, 74,900 is a real deficit
    report = run_check(v2_fill(fee_raw, builder=1))
    assert report["builder"]["negative"] == negative


def test_fee_check_zero_fee_v1_fill_matches_the_zero_period():
    log_receipt = receipt(v1_log(w0=0, w1=TOKEN, w2=5_000_000, w3=10_000_000))
    report = run_check(log_receipt, ts=1752000000)  # 2025-07-08, V1 era
    cell = report["by_cell"][("sports_fees_v2", "2025-07")]
    assert cell["pass"] is True and cell["ratio"] is None


def test_fee_check_flags_cash_that_disagrees_with_the_row_price():
    report = run_check(v2_fill(75_000, cash=5_100_000))  # 0.51 a share on a 0.50 row
    assert report["price_mismatch"] == 1


def test_fee_check_fee_type_needs_thirty_fills_to_pass():
    report = run_check(v2_fill(75_000))
    assert report["by_fee_type"]["sports_fees_v2"]["pass"] is False


def test_fee_check_lists_orderfilled_logs_from_undecoded_emitters():
    undecoded = {
        "address": "0x" + "55" * 20,
        "topics": [
            L.TOPIC_ORDER_FILLED_V1,
            "0x" + "ab" * 32,
            addr_topic(USER),
            addr_topic(COUNTERPARTY),
        ],
        "data": "0x" + "".join(word(x) for x in [0, TOKEN, 5_000_000, 10_000_000, 0]),
    }
    report = F.fee_check(
        {TX: receipt(undecoded)}, [], [check_market()], periods=period_table_real()
    )
    assert report["undecoded_orderfilled"] == {undecoded["address"]: 1}


def test_v1_exchanges_are_decoded_not_listed_as_undecoded():
    log_receipt = receipt(
        v1_log(w0=0, w1=TOKEN, w2=5_000_000, w3=10_000_000, exchange=F.EXCHANGE_V1)
    )
    report = F.fee_check({TX: log_receipt}, [], [check_market()], periods=period_table_real())
    assert report["undecoded_orderfilled"] == {}


# Pre-V2 non-neg-risk exchange: BUY fees withheld from shares, SELL fees in cash, per market cohort


def family_periods():
    zero_neg = {
        "effective_at": "2025-01-01T00:00:00Z",
        "effective_by": "2025-01-01T00:00:00Z",
        "rate": 0,
        "exponent": 1,
        "exchange": "V1",
        "neg_risk": True,
    }
    zero_cohort = {
        "effective_at": "2025-01-01T00:00:00Z",
        "effective_by": "2025-01-01T00:00:00Z",
        "rate": 0,
        "exponent": 1,
        "exchange": "V1",
        "neg_risk": False,
        "market_created_before": "2026-04-23T00:00:00Z",
    }
    buy = {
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
    }
    sell = {
        "effective_at": "2026-04-23T00:00:00Z",
        "effective_by": "2026-04-24T16:35:32Z",
        "rate": 0.1,
        "exponent": 1,
        "base": "min(p,1-p)",
        "exchange": "V1",
        "neg_risk": False,
        "side": "SELL",
        "market_created_from": "2026-04-23T00:00:00Z",
    }
    return {"fee_types": {"ft": [zero_neg, zero_cohort, buy, sell]}}


def at(s):
    return datetime.fromisoformat(s).replace(tzinfo=UTC)


def test_min_base_fee_is_on_the_smaller_side():
    schedule = {"rate": 0.1, "exponent": 1, "base": "min(p,1-p)"}
    assert platform_fee(Decimal(10), Decimal("0.2"), schedule) == Decimal("0.2")
    assert platform_fee(Decimal(10), Decimal("0.8"), schedule) == Decimal("0.2")


@pytest.mark.parametrize(
    ("side", "created", "when", "rate", "base", "in_shares"),
    [
        ("BUY", "2026-04-25T00:00:00Z", "2026-04-25T12:00:00", 0.06, "p(1-p)", True),
        ("SELL", "2026-04-25T00:00:00Z", "2026-04-25T12:00:00", 0.1, "min(p,1-p)", False),
        ("BUY", "2026-03-01T00:00:00Z", "2026-04-25T12:00:00", 0, "p(1-p)", False),
        ("BUY", "2026-04-25T00:00:00Z", "2026-04-23T12:00:00", 0.06, "p(1-p)", True),
    ],
)
def test_schedule_at_selects_by_side_and_market_cohort(side, created, when, rate, base, in_shares):
    # Cohort and side pick the period. The last case is inside the netted buy's start window.
    [low] = F.schedule_at(
        "ft", at(when), family_periods(), "V1", neg_risk=False, side=side, created_at=at(created)
    )
    assert float(low["rate"]) == rate
    assert low["base"] == base and low["fee_in_shares"] is in_shares


def test_schedule_at_zero_neg_risk_family_is_not_the_non_neg_cohort():
    [low] = F.schedule_at(
        "ft",
        at("2026-04-25T12:00:00"),
        family_periods(),
        "V1",
        neg_risk=True,
        side="BUY",
        created_at=at("2026-04-25T00:00:00Z"),
    )
    assert low["rate"] == 0


def test_netted_buy_on_non_neg_exchange_is_matched_on_price_and_charged_in_shares():
    # Gross 10 shares at 0.5: the Data API size is 10 x (1 - 0.06 x 0.5) = 9.7. The fee in USD is
    # 0.06 x 10 x 0.25 = 0.15, which is the withheld 0.3 shares at 0.5.
    ts = int(datetime(2026, 4, 25, 12, tzinfo=UTC).timestamp())
    log_receipt = receipt(
        v1_log(w0=0, w1=TOKEN, w2=5_000_000, w3=10_000_000, exchange=F.EXCHANGE_V1)
    )
    market = check_market() | {"neg_risk": False, "created_at": "2026-04-24T00:00:00Z"}
    row = check_row(ts) | {"size": "9.7"}
    report = F.fee_check({TX: log_receipt}, [row], [market], periods=F.load_periods())
    assert report["unmatched_fills"] == 0 and report["price_mismatch"] == 0
    [rec] = report["records"]
    assert (
        rec["netted"] is True
        and rec["chain"] == Decimal("0.15")
        and rec["formula"] == Decimal("0.15")
    )
    assert report["by_cell"][("sports_fees_v2", "2026-04")]["pass"] is True


def test_netted_buy_on_neg_risk_market_created_in_cohort_is_matched():
    # Same deduction on a neg-risk market created on 2026-04-06 or later is the fee cohort.
    ts = int(datetime(2026, 4, 25, 12, tzinfo=UTC).timestamp())
    log_receipt = receipt(
        v1_log(w0=0, w1=TOKEN, w2=5_000_000, w3=10_000_000, exchange=L.EXCHANGE_V1_NEG_RISK)
    )
    market = check_market() | {"neg_risk": True, "created_at": "2026-04-24T00:00:00Z"}
    row = check_row(ts) | {"size": "9.7"}
    report = F.fee_check({TX: log_receipt}, [row], [market], periods=F.load_periods())
    assert report["unmatched_fills"] == 0
    [rec] = report["records"]
    assert rec["netted"] is True and rec["chain"] == rec["formula"] == Decimal("0.15")


def test_netted_buy_on_neg_risk_market_created_before_cohort_fails_the_formula():
    # Before the cohort the neg-risk exchange charges nothing, so the shortfall is matched but its
    # chain fee (0.15) has no formula counterpart (0): the gate reports the mismatch.
    ts = int(datetime(2026, 4, 25, 12, tzinfo=UTC).timestamp())
    log_receipt = receipt(
        v1_log(w0=0, w1=TOKEN, w2=5_000_000, w3=10_000_000, exchange=L.EXCHANGE_V1_NEG_RISK)
    )
    market = check_market() | {"neg_risk": True, "created_at": "2025-12-05T00:00:00Z"}
    row = check_row(ts) | {"size": "9.7"}
    report = F.fee_check({TX: log_receipt}, [row], [market], periods=F.load_periods())
    [rec] = report["records"]
    assert rec["chain"] == Decimal("0.15") and rec["formula"] == 0


def test_real_neg_risk_periods_split_at_the_fee_cohort():
    periods = F.load_periods()
    before = at("2026-04-07T12:00:00")
    created_old = at("2025-12-05T00:00:00")
    created_new = at("2026-04-06T22:18:47")
    [low] = F.schedule_at(
        "sports_fees_v2", before, periods, "V1", neg_risk=True, side="BUY", created_at=created_old
    )
    assert low["rate"] == 0
    [low] = F.schedule_at(
        "sports_fees_v2", before, periods, "V1", neg_risk=True, side="BUY", created_at=created_new
    )
    assert low["rate"] == Decimal("0.06") and low["fee_in_shares"] is True
    [low] = F.schedule_at(
        "sports_fees_v2", before, periods, "V1", neg_risk=True, side="SELL", created_at=created_new
    )
    assert low["rate"] == Decimal("0.1") and low["base"] == "min(p,1-p)"


def test_real_v3_period_starts_at_its_first_trade():
    periods = F.load_periods()
    [low] = F.schedule_at("sports_fees_v3", at("2026-07-10T14:34:31"), periods)
    assert low["rate"] == Decimal("0.05")
    with pytest.raises(F.NoFeePeriod):
        F.schedule_at("sports_fees_v3", at("2026-07-10T14:34:30"), periods)


def test_real_politics_period_starts_at_its_first_trade():
    periods = F.load_periods()
    [low] = F.schedule_at("politics_fees", at("2026-04-29T16:45:44"), periods, "V2")
    assert low["rate"] == Decimal("0.04")
    with pytest.raises(F.NoFeePeriod):
        F.schedule_at("politics_fees", at("2026-04-29T16:45:43"), periods, "V2")

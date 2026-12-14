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
        ("2025-01-01T00:00:00", (0, 0)),  # at the zero period's start
        ("2025-06-01T00:00:00", (0, 0)),
        ("2026-01-01T00:00:00", (0, 0.03)),  # at the 0.03 period's start: may not be in force yet
        ("2026-01-01T12:00:00", (0, 0.03)),  # inside its window
        ("2026-01-02T00:00:00", (0.03, 0.03)),  # at its effective_by: certainly in force
        ("2026-02-01T12:00:00", (0.03, 0.05)),
        ("2026-02-02T00:00:00", (0.05, 0.05)),
        ("2026-03-01T00:00:00", (0.05, 0.05)),  # after the last period
    ],
)
def test_schedule_at_table(when, expected):
    t = datetime.fromisoformat(when).replace(tzinfo=UTC)
    low, high = F.schedule_at("ft", t, period_table())
    assert (float(low["rate"]), float(high["rate"])) == expected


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
    low, high = F.schedule_at("ft", t, period_table(), "V2")
    assert (low["rate"], high["rate"]) == (Decimal("0.03"), Decimal("0.03"))
    low, high = F.schedule_at("ft", t, period_table(), "V1")
    assert (low["rate"], high["rate"]) == (Decimal(0), Decimal(0))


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


def v1_log(*, w0, w1, w2, w3, fee=0, user=USER):
    """V1 OrderFilled, taker-order summary: the user is maker in topic 2, the exchange is topic 3."""
    data = [w0, w1, w2, w3, fee]
    return {
        "address": L.EXCHANGE_V1_NEG_RISK,
        "topics": [
            L.TOPIC_ORDER_FILLED_V1,
            "0x" + "ab" * 32,
            addr_topic(user),
            addr_topic(L.EXCHANGE_V1_NEG_RISK),
        ],
        "data": "0x" + "".join(word(x) for x in data),
    }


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
        "address": "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e",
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

"""Ledger checks: hardcoded topics match their signatures, cash netting, forwards, and closure."""

import pytest

from polymarket_sports import ledger as L

from keccak_ref import topic

USER = "0x" + "11" * 20
OTHER = "0x" + "22" * 20
OUR_TOKEN, FOREIGN_TOKEN = 111, 222
OUR_COND, FOREIGN_COND = 0x86160E86, 0x2AFE86F9
RELAY = next(iter(L.RELAYS))


def w(n: int) -> str:
    return format(n, "064x")


def t_addr(a: str) -> str:
    return "0x" + "0" * 24 + a[2:]


def test_transfer_and_fill_topics_match_signatures():
    assert L.TOPIC_TRANSFER_SINGLE == topic(
        "TransferSingle(address,address,address,uint256,uint256)"
    )
    assert L.TOPIC_TRANSFER_BATCH == topic(
        "TransferBatch(address,address,address,uint256[],uint256[])"
    )
    assert L.TOPIC_ERC20_TRANSFER == topic("Transfer(address,address,uint256)")
    assert L.TOPIC_ORDER_FILLED_V2 == topic(
        "OrderFilled(bytes32,address,address,uint8,uint256,uint256,uint256,uint256,bytes32,bytes32)"
    )


def test_standard_topics_match_signatures():
    assert L.TOPIC_CTF_REDEEM == topic(
        "PayoutRedemption(address,address,bytes32,bytes32,uint256[],uint256)"
    )
    assert L.TOPIC_CTF_SPLIT == topic(
        "PositionSplit(address,address,bytes32,bytes32,uint256[],uint256)"
    )
    assert L.TOPIC_CTF_MERGE == topic(
        "PositionsMerge(address,address,bytes32,bytes32,uint256[],uint256)"
    )
    assert L.TOPIC_ADAPTER_REDEEM == topic("PayoutRedemption(address,bytes32,uint256[],uint256)")
    assert L.TOPIC_ADAPTER_SPLIT == topic("PositionSplit(address,bytes32,uint256)")
    assert L.TOPIC_ADAPTER_MERGE == topic("PositionsMerge(address,bytes32,uint256)")


def relay_redeem(cond: int, payout: int) -> dict:
    # Relay redeem layout: topics [sig, user, condition]; data [offset, payout, len, amounts...].
    data = "0x" + w(64) + w(payout) + w(2) + w(0) + w(0)
    return {"address": RELAY, "topics": [L.TOPIC_RELAY_REDEEM, t_addr(USER), w(cond)], "data": data}


def adapter_redeem(user: str, cond: int, payout: int) -> dict:
    # Adapter redeem layout: topics [sig, user, condition]; data [offset, payout, len].
    return {
        "address": L.NEG_RISK_ADAPTER,
        "topics": [L.TOPIC_ADAPTER_REDEEM, t_addr(user), w(cond)],
        "data": "0x" + w(0) + w(payout) + w(0),
    }


def adapter_split(user: str, cond: int, amount: int) -> dict:
    return {
        "address": L.NEG_RISK_ADAPTER,
        "topics": [L.TOPIC_ADAPTER_SPLIT, t_addr(user), w(cond)],
        "data": "0x" + w(amount),
    }


def collateral_mint(to: str, amount: int) -> dict:
    return collateral_transfer(L.ZERO, to, amount)


def collateral_transfer(frm: str, to: str, amount: int) -> dict:
    return {
        "address": L.COLLATERAL_V2,
        "topics": [L.TOPIC_ERC20_TRANSFER, t_addr(frm), t_addr(to)],
        "data": "0x" + w(amount),
    }


def share_burn(frm: str, token: int, amount: int) -> dict:
    return share_move(L.NEG_RISK_ADAPTER, frm, L.ZERO, token, amount)


def share_mint(to: str, token: int, amount: int) -> dict:
    return share_move(L.NEG_RISK_ADAPTER, L.ZERO, to, token, amount)


def share_move(operator: str, frm: str, to: str, token: int, amount: int) -> dict:
    return {
        "address": L.CTF,
        "topics": [L.TOPIC_TRANSFER_SINGLE, t_addr(operator), t_addr(frm), t_addr(to)],
        "data": "0x" + w(token) + w(amount),
    }


def fill(
    maker: str,
    taker: str,
    token: int,
    maker_amount: int,
    taker_amount: int,
    fee: int,
    side: int = 0,
    emitter: str = L.EXCHANGE_V2,
) -> dict:
    # OrderFilled data: side, token, maker_amount, taker_amount, fee, then unused words.
    words = (side, token, maker_amount, taker_amount, fee, 0, 0)
    return {
        "address": emitter,
        "topics": [L.TOPIC_ORDER_FILLED_V2, "0x" + "ab" * 32, t_addr(maker), t_addr(taker)],
        "data": "0x" + "".join(w(x) for x in words),
    }


def flows_of(*txs: tuple[str, list[dict]]) -> L.Ledger:
    """Ledger over (tx_hash, logs) pairs, for our token and condition."""
    token_ids, conds = frozenset({OUR_TOKEN}), frozenset({OUR_COND})
    return L.build_ledger((h, L.tx_flows(logs, token_ids, conds)) for h, logs in txs)


def test_batched_redeem_keeps_only_our_condition_cash():
    # One tx pays USER 10 for our condition and 5 for a foreign one, as a single 15 mint.
    logs = [
        relay_redeem(OUR_COND, 10 * L.ONE),
        relay_redeem(FOREIGN_COND, 5 * L.ONE),
        collateral_mint(USER, 15 * L.ONE),
        share_burn(USER, FOREIGN_TOKEN, 5 * L.ONE),
    ]
    led = flows_of(("0xtx", logs))
    assert led.collateral[USER] == 10 * L.ONE
    assert not led.unplaced


def test_foreign_fill_raises():
    # The cash of a fill on another token runs through the exchange and cannot be split.
    logs = [
        collateral_mint(USER, 3 * L.ONE),
        fill(USER, OTHER, FOREIGN_TOKEN, 3 * L.ONE, 5 * L.ONE, 0),
    ]
    with pytest.raises(ValueError, match="outside the event"):
        flows_of(("0xtx", logs))


def test_forward_of_cash_does_not_change_pnl():
    # USER redeems 10 from protocol, then forwards it to OTHER in the same tx.
    payouts = {OUR_TOKEN: L.ONE}
    redeem = [collateral_mint(USER, 10 * L.ONE)]
    forward = redeem + [collateral_transfer(USER, OTHER, 10 * L.ONE)]
    alone = flows_of(("0xa", redeem))
    moved = flows_of(("0xb", forward))
    assert L.wallet_pnl(moved, payouts) == L.wallet_pnl(alone, payouts) == {USER: 10 * L.ONE}
    assert moved.forwards == [("0xb", USER, OTHER, 10 * L.ONE)]


def test_netting_does_not_debit_address_whose_collateral_did_not_move():
    # The adapter pays USER 5 for a foreign condition, but the 5 was minted into OTHER and never
    # passed through USER. OTHER must not be debited; the cash is reported as unplaced.
    logs = [adapter_redeem(USER, FOREIGN_COND, 5 * L.ONE), collateral_mint(OTHER, 5 * L.ONE)]
    led = flows_of(("0xtx", logs))
    assert led.collateral.get(USER, 0) == 0
    assert led.collateral[OTHER] == 5 * L.ONE
    assert led.unplaced == [("0xtx", 5 * L.ONE)]


def test_netting_follows_wrap_to_the_mint_recipient():
    # USER receives the payout in USDC.e, wraps it to pUSD (sent to the collateral token), and the
    # mint lands on OTHER. The wrapped cash is netted from OTHER, the wallet that received it.
    logs = [
        adapter_redeem(USER, FOREIGN_COND, 5 * L.ONE),
        collateral_transfer(L.WRAPPED_COLLATERAL, USER, 5 * L.ONE),
        collateral_transfer(USER, L.COLLATERAL_V2, 5 * L.ONE),
        collateral_mint(OTHER, 5 * L.ONE),
    ]
    led = flows_of(("0xtx", logs))
    assert led.collateral.get(USER, 0) == 0
    assert led.collateral[OTHER] == 0
    assert not led.unplaced


def test_netting_owner_offset_debits_only_the_owner():
    # USER receives 5 of foreign cash, then pays 8 to the adapter for its own condition. The 5 is
    # netted from USER, not from unrelated OTHER, which received an unrelated mint of 10.
    logs = [
        adapter_redeem(USER, FOREIGN_COND, 5 * L.ONE),
        collateral_transfer(L.WRAPPED_COLLATERAL, USER, 5 * L.ONE),
        collateral_transfer(USER, L.NEG_RISK_ADAPTER, 8 * L.ONE),
        collateral_mint(OTHER, 10 * L.ONE),
    ]
    led = flows_of(("0xtx", logs))
    assert led.collateral[USER] == -8 * L.ONE
    assert led.collateral[OTHER] == 10 * L.ONE
    assert not led.unplaced


def test_unplaced_cash_is_reported_not_debited():
    # No wallet received the cash, so nothing is netted and the full amount is reported.
    led = flows_of(("0xtx", [adapter_redeem(USER, FOREIGN_COND, 3 * L.ONE)]))
    assert led.netted == 0
    assert led.unplaced == [("0xtx", 3 * L.ONE)]


def _fill_legs(maker_pays: int, leg_value: int) -> list[dict]:
    """One direct fill between USER (maker) and OTHER, settled by a single collateral leg."""
    return [
        fill(USER, OTHER, OUR_TOKEN, 4 * L.ONE, 6 * L.ONE, 0),
        collateral_transfer(OTHER, USER, leg_value),
    ]


def test_direct_fill_uses_the_side_amount_for_unequal_prices():
    # Side 0: the maker pays maker_amount (4), not taker_amount (6). The 4 settles the fill.
    led = flows_of(
        (
            "0xtx",
            [
                fill(USER, OTHER, OUR_TOKEN, 4 * L.ONE, 6 * L.ONE, 0),
                collateral_transfer(OTHER, USER, 4 * L.ONE),
            ],
        )
    )
    assert led.settlement_anomalies == 0
    assert led.collateral[USER] == 4 * L.ONE and not led.forwards

    # Side 1: the maker sells and receives taker_amount (6). A 6 leg settles it.
    sell = [
        fill(USER, OTHER, OUR_TOKEN, 4 * L.ONE, 6 * L.ONE, 0),
        collateral_transfer(OTHER, USER, 6 * L.ONE),
    ]
    sell[0] = {
        **sell[0],
        "data": "0x" + "".join(w(x) for x in (1, OUR_TOKEN, 4 * L.ONE, 6 * L.ONE, 0, 0, 0)),
    }
    led = flows_of(("0xtx", sell))
    assert led.settlement_anomalies == 0 and led.collateral[USER] == 6 * L.ONE


def test_fee_form_cash_minus_fee_settles_and_cash_plus_fee_does_not():
    # The leg is cash minus fee (seen in the data). Cash plus fee is not an accepted form.
    minus = [
        fill(USER, OTHER, OUR_TOKEN, 4 * L.ONE, 6 * L.ONE, 1 * L.ONE // 10),
        collateral_transfer(OTHER, USER, 39 * L.ONE // 10),
    ]
    assert flows_of(("0xa", minus)).settlement_anomalies == 0
    plus = [
        fill(USER, OTHER, OUR_TOKEN, 4 * L.ONE, 6 * L.ONE, 1 * L.ONE // 10),
        collateral_transfer(OTHER, USER, 41 * L.ONE // 10),
    ]
    assert flows_of(("0xb", plus)).settlement_anomalies == 1


def test_double_use_of_one_leg_is_an_anomaly():
    # Two identical fills share one leg. The leg settles one fill; the other has no settlement.
    logs = [
        fill(USER, OTHER, OUR_TOKEN, 4 * L.ONE, 6 * L.ONE, 0),
        fill(USER, OTHER, OUR_TOKEN, 4 * L.ONE, 6 * L.ONE, 0),
        collateral_transfer(OTHER, USER, 4 * L.ONE),
    ]
    led = flows_of(("0xtx", logs))
    assert led.settlement_anomalies == 1
    assert led.collateral[USER] == 4 * L.ONE
    assert not led.forwards


def test_exchange_routed_fill_settles_through_the_exchange():
    # Maker and taker are wallets, and the exchange sits between them. Both legs are protocol
    # legs, so the fill is settled by route and counts in P&L.
    logs = [
        fill(USER, OTHER, OUR_TOKEN, 4 * L.ONE, 6 * L.ONE, 0),
        collateral_transfer(USER, L.EXCHANGE_V2, 4 * L.ONE),
        collateral_transfer(L.EXCHANGE_V2, OTHER, 4 * L.ONE),
    ]
    led = flows_of(("0xtx", logs))
    assert led.settlement_anomalies == 0
    assert led.collateral[USER] == -4 * L.ONE


def test_side1_fill_routed_through_exchange_settles_on_taker_amount():
    # Side 1: the maker sells shares (maker_amount) and the taker pays taker_amount. The payer is
    # the taker (OTHER), so the 6 leg from OTHER settles it. A side-blind payer (the maker, paying
    # maker_amount 4) would find no leg and report an anomaly.
    logs = [
        fill(USER, OTHER, OUR_TOKEN, 4 * L.ONE, 6 * L.ONE, 0, side=1),
        collateral_transfer(OTHER, L.EXCHANGE_V2, 6 * L.ONE),
    ]
    led = flows_of(("0xtx", logs))
    assert led.settlement_anomalies == 0
    assert led.collateral[OTHER] == -6 * L.ONE


def test_neg_risk_taker_fill_settles_on_payers_direct_fills():
    # USER buys 4 directly from OTHER, and the same buy is matched on NegRisk with the exchange as
    # taker. The NegRisk fill's cash (4) equals USER's direct payments, so it needs no leg.
    logs = [
        fill(USER, OTHER, OUR_TOKEN, 4 * L.ONE, 6 * L.ONE, 0),
        collateral_transfer(USER, OTHER, 4 * L.ONE),
        fill(
            USER,
            L.NEG_RISK_EXCHANGE,
            OUR_TOKEN,
            4 * L.ONE,
            6 * L.ONE,
            0,
            emitter=L.NEG_RISK_EXCHANGE,
        ),
    ]
    led = flows_of(("0xtx", logs))
    assert led.settlement_anomalies == 0
    assert led.collateral[USER] == -4 * L.ONE


def test_neg_risk_taker_fills_consume_the_direct_sum_once():
    # One direct payment of 4 cannot fund two NegRisk fills of 4: the second is an anomaly.
    nr = fill(
        USER, L.NEG_RISK_EXCHANGE, OUR_TOKEN, 4 * L.ONE, 6 * L.ONE, 0, emitter=L.NEG_RISK_EXCHANGE
    )
    logs = [
        fill(USER, OTHER, OUR_TOKEN, 4 * L.ONE, 6 * L.ONE, 0),
        collateral_transfer(USER, OTHER, 4 * L.ONE),
        nr,
        nr,
    ]
    assert flows_of(("0xtx", logs)).settlement_anomalies == 1


def test_neg_risk_taker_fill_with_unequal_sum_stays_anomaly():
    # The NegRisk fill's cash (5) does not equal USER's direct payments (4): it stays an anomaly.
    logs = [
        fill(USER, OTHER, OUR_TOKEN, 4 * L.ONE, 6 * L.ONE, 0),
        collateral_transfer(USER, OTHER, 4 * L.ONE),
        fill(
            USER,
            L.NEG_RISK_EXCHANGE,
            OUR_TOKEN,
            5 * L.ONE,
            6 * L.ONE,
            0,
            emitter=L.NEG_RISK_EXCHANGE,
        ),
    ]
    led = flows_of(("0xtx", logs))
    assert led.settlement_anomalies == 1
    assert led.collateral[USER] == -4 * L.ONE


def test_transfer_batch_moves_are_parsed_per_id():
    # TransferBatch data: offset_ids, offset_values, then length-prefixed id and value arrays.
    data_words = [0x40, 0xA0, 2, OUR_TOKEN, FOREIGN_TOKEN, 2, 5, 7]
    log = {
        "address": L.CTF,
        "topics": [L.TOPIC_TRANSFER_BATCH, t_addr(L.NEG_RISK_ADAPTER), t_addr(USER), t_addr(OTHER)],
        "data": "0x" + "".join(w(x) for x in data_words),
    }
    assert L.erc1155_moves(log) == [(OUR_TOKEN, 5, USER, OTHER), (FOREIGN_TOKEN, 7, USER, OTHER)]


def test_foreign_share_move_keeps_cash_and_shares():
    # USER moves a foreign share with no foreign cash. Mixed handling must keep its cash and its
    # event shares together, so supply and P&L stay consistent.
    logs = [
        collateral_mint(USER, 3 * L.ONE),
        share_mint(USER, OUR_TOKEN, 2 * L.ONE),
        share_mint(USER, FOREIGN_TOKEN, 1 * L.ONE),
        share_move(L.NEG_RISK_ADAPTER, USER, OTHER, FOREIGN_TOKEN, 1 * L.ONE),
    ]
    led = flows_of(("0xtx", logs))
    assert led.collateral[USER] == 3 * L.ONE
    assert led.shares[(USER, OUR_TOKEN)] == 2 * L.ONE
    assert L.supply_check(led, [OUR_TOKEN])[OUR_TOKEN]["residual"] == 0


def test_closure_holds_on_small_event():
    # USER splits 10 of our condition, sells 4 shares to OTHER for 4 with a 0.5 fee, and forwards 1.
    # Shares are sent with each leg, so supply is conserved and the books must close to zero.
    payouts = {OUR_TOKEN: L.ONE, FOREIGN_TOKEN: 0}
    txs = [
        (
            "0x1",
            [
                collateral_mint(USER, 10 * L.ONE),
                collateral_transfer(USER, L.NEG_RISK_ADAPTER, 10 * L.ONE),
                adapter_split(USER, OUR_COND, 10 * L.ONE),
                share_mint(USER, OUR_TOKEN, 10 * L.ONE),
            ],
        ),
        (
            "0x2",
            [
                fill(OTHER, USER, OUR_TOKEN, 4 * L.ONE, 4 * L.ONE, L.ONE // 2),
                collateral_transfer(OTHER, USER, 4 * L.ONE),
                collateral_transfer(USER, L.FEE_RECEIVER, L.ONE // 2),
                share_move(L.EXCHANGE_V2, USER, OTHER, OUR_TOKEN, 4 * L.ONE),
            ],
        ),
        ("0x3", [collateral_transfer(USER, OTHER, 1 * L.ONE)]),
    ]
    led = flows_of(*txs)
    assert led.forwards == [("0x3", USER, OTHER, 1 * L.ONE)]
    assert led.fees == L.ONE // 2 == led.collateral[L.FEE_RECEIVER]
    assert L.wallet_pnl(led, payouts)[USER] == 95 * L.ONE // 10  # 10 - 10 + 4 - 0.5 + 6 shares
    assert L.closure_residual(led, payouts) == 0

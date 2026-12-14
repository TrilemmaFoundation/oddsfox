"""Pure flow ledger for one Polymarket event: receipt logs -> per-wallet deltas -> P&L.

No network and no file I/O. Accounting is by flows: each CTF ERC-1155 or collateral ERC-20
transfer moves balance from one address to another. A wallet is any address outside PROTOCOL.
Collateral is trading cash only when it moves to or from a protocol address, or when it settles a
fill between the two parties of that fill. Other wallet-to-wallet moves are forwards: kept out of
P&L and reported apart. All amounts are raw ints (1_000_000 == $1 or one share); convert to
Decimal only for display.
"""

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field

ZERO = "0x" + "0" * 40
CTF = "0x4d97dcd97ec945f40cf65f87097ace5ea0476045"
EXCHANGE_V2 = "0xe111180000d2663c0091e4f400237545b87b996b"
NEG_RISK_EXCHANGE = "0xe2222d279d744050d28e00520010520000310f59"
# Pre-V2 neg-risk exchange. Found as the emitter of topic 0xd0a08e8c in 2,161 cached receipts;
# its taker logs are the 939 unfilled winner-market rows. Not in EXCHANGES: that set drives cash.
EXCHANGE_V1_NEG_RISK = "0xc5d563a36ae78145c45a50134d48a1215220f80a"
# Discovered from a neg-risk conversion receipt: the adapter holds and moves CTF tokens and collateral.
NEG_RISK_ADAPTER = "0xd91e80cf2e7be2e162c6513ced06f1dd0da35296"
# Discovered from the same receipts: ERC-20 wrapper for neg-risk collateral, 1:1 with USD.
WRAPPED_COLLATERAL = "0x3a3bd7bb9528e159577f7c2e685cc81a765002e2"
COLLATERAL_V2 = "0xc011a7e12a19f7b1f670d46f03b03f3342e82dfb"
USDC_E = "0x2791bca1f2de4661ed88a30c99a7a9449aa84174"
# Discovered: recipient of the fee-charged event emitted by the neg-risk exchange.
FEE_RECEIVER = "0x115f48dc2a731aa16251c6d6e1befc42f92accc9"
# Discovered: holds the NO token of every outcome with zero collateral. The Data API rejects it
# as a user ("protocol contract address"), so it is treated as protocol, not a wallet.
PROTOCOL_HOLDER = "0xa5ef39c3d3e10d0b270233af41cac69796b12966"
# Discovered: USDC.e reserve behind pUSD. Every pUSD mint brings USDC.e in and every burn sends it
# out, so its net inflow equals the net pUSD supply. It is backing, not a trader.
PUSD_RESERVE = "0xc417fd8e9661c0d2120b64a04bb3278c17e99db1"
# Discovered: relays (hash prefixes 53b3, fa8f, 3b30, d1cd). They move a user's shares through the
# adapter and emit split/merge/redeem events that name the user, not themselves, in topic 1.
RELAYS = frozenset(
    {
        "0xada2005600dec949baf300f4c6120000bdb6eaab",
        "0xada100db00ca00073811820692005400218fce1f",
        "0xa1200000d0002264c9a1698e001292d00e1b00af",
        "0xf3cfb6a6ebfeb51876289eb235719eb1c65252b0",
    }
)

EXCHANGES = frozenset({EXCHANGE_V2, NEG_RISK_EXCHANGE})
COLLATERAL_TOKENS = frozenset({COLLATERAL_V2, USDC_E, WRAPPED_COLLATERAL})
PROTOCOL = frozenset(
    {
        ZERO,
        CTF,
        NEG_RISK_ADAPTER,
        WRAPPED_COLLATERAL,
        FEE_RECEIVER,
        PROTOCOL_HOLDER,
        PUSD_RESERVE,
        *EXCHANGES,
        *COLLATERAL_TOKENS,
    }
)

ONE = 1_000_000  # raw units per dollar and per share (6 decimals)

TOPIC_TRANSFER_SINGLE = "0xc3d58168c5ae7397731d063d5bbf3d657854427343f4c083240f7aacaa2d0f62"
TOPIC_TRANSFER_BATCH = "0x4a39dc06d4c0dbc64b70af90fd698a233a518aa5d07e595d983b8c0526c8f7fb"
TOPIC_ERC20_TRANSFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
TOPIC_ORDER_FILLED_V2 = "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee"
# keccak of OrderFilled(bytes32,address,address,uint256,uint256,uint256,uint256,uint256), checked
# with tests/keccak_ref.py. Five data words: makerAsset, takerAsset, maker amount, taker amount, fee.
TOPIC_ORDER_FILLED_V1 = "0xd0a08e8c493f9c94f29311604c9de1b4e8c8d4c06bd0c789af57f2d65bfec0f6"
# Split, merge and redeem events. Standard CTF signatures, then adapter signatures (keccak-checked in
# tests/test_ledger.py), then two relay redeems and one relay merge seen only as raw topics on the
# relays: their layout matches the adapter event of the same kind.
TOPIC_CTF_REDEEM = "0x2682012a4a4f1973119f1c9b90745d1bd91fa2bab387344f044cb3586864d18d"
TOPIC_CTF_SPLIT = "0x2e6bb91f8cbcda0c93623c54d0403a43514fabc40084ec96b6d5379a74786298"
TOPIC_CTF_MERGE = "0x6f13ca62553fcc2bcd2372180a43949c1e4cebba603901ede2f4e14f36b282ca"
TOPIC_ADAPTER_REDEEM = "0x9140a6a270ef945260c03894b3c6b3b2695e9d5101feef0ff24fec960cfd3224"
TOPIC_ADAPTER_SPLIT = "0xbbed930dbfb7907ae2d60ddf78345610214f26419a0128df39b6cc3d9e5df9b0"
TOPIC_ADAPTER_MERGE = "0xba33ac50d8894676597e6e35dc09cff59854708b642cd069d21eb9c7ca072a04"
TOPIC_RELAY_REDEEM = "0x1daec0b1f629de29b749a189499f43104a80df46a9f34d9ccf73aa59b85fc0c0"
TOPIC_RELAY_REDEEM_WORD0 = "0x74a51ebefec30281ec6849b727ec7916f9b1a3e5e148d6771d98315215b38b96"
TOPIC_RELAY_MERGE = "0x08c15f31e413dbd9bbd3b4c01b191db840e1657ab4f8d1d7d448a9a5083ba255"


def _words(data: str) -> list[int]:
    """Split 0x-prefixed ABI data into 32-byte big-endian ints."""
    h = data[2:]
    return [int(h[i : i + 64], 16) for i in range(0, len(h), 64)]


def _addr(topic: str) -> str:
    """Address from a 32-byte indexed topic."""
    return "0x" + topic[-40:].lower()


def erc1155_moves(log: dict) -> list[tuple[int, int, str, str]]:
    """(token_id, value, from, to) for each id moved by a TransferSingle or TransferBatch log.

    ABI layout: TransferSingle data = [id, value]. TransferBatch data = [offset_ids,
    offset_values, n, ids..., m, values...], with offsets in bytes.
    """
    topics = log["topics"]
    frm, to = _addr(topics[2]), _addr(topics[3])
    w = _words(log["data"])
    if topics[0] == TOPIC_TRANSFER_SINGLE:
        return [(w[0], w[1], frm, to)]
    ids_at, vals_at = w[0] // 32, w[1] // 32
    ids = w[ids_at + 1 : ids_at + 1 + w[ids_at]]
    vals = w[vals_at + 1 : vals_at + 1 + w[vals_at]]
    return [(i, v, frm, to) for i, v in zip(ids, vals, strict=True)]


def order_filled_token_and_fee(log: dict) -> tuple[int, int]:
    """(token_id, fee) from a V2 OrderFilled log.

    Data words: 0 side (0 = maker buys), 1 token_id, 2 maker_amount, 3 taker_amount,
    4 fee, 5-6 unused in the spike sample (zero). Fee is charged in collateral raw units and is
    already netted out of the collateral Transfer to the paid party, so it is not added twice.
    """
    w = _words(log["data"])
    return w[1], w[4]


CASH_SOURCES = frozenset({CTF, NEG_RISK_ADAPTER, *RELAYS})
CASH_TOPICS = frozenset(
    {
        TOPIC_CTF_REDEEM,
        TOPIC_CTF_SPLIT,
        TOPIC_CTF_MERGE,
        TOPIC_ADAPTER_REDEEM,
        TOPIC_ADAPTER_SPLIT,
        TOPIC_ADAPTER_MERGE,
        TOPIC_RELAY_REDEEM,
        TOPIC_RELAY_REDEEM_WORD0,
        TOPIC_RELAY_MERGE,
    }
)


def user_cash(log: dict) -> tuple[str, int, int] | None:
    """(user, condition_id, collateral delta) for a split, merge or redeem log, else None.

    The user is topic 1. A CTF or adapter event can name a contract there when the user went
    through a relay; the caller drops those rows, since the relay's own event names the user.
    Redeem payout is data word 2 for CTF, word 1 for adapter and relay redeems (word 0 for the
    second relay form). Split cash is negative: the user pays collateral.
    """
    topic0 = log["topics"][0]
    if topic0 not in CASH_TOPICS:
        return None
    t, w = log["topics"], _words(log["data"])
    user = _addr(t[1])
    if topic0 == TOPIC_CTF_REDEEM:
        return user, w[0], w[2]
    if topic0 == TOPIC_CTF_SPLIT:
        return user, int(t[3], 16), -w[2]
    if topic0 == TOPIC_CTF_MERGE:
        return user, int(t[3], 16), w[2]
    cond = int(t[2], 16)
    if topic0 in (TOPIC_ADAPTER_REDEEM, TOPIC_RELAY_REDEEM):
        return user, cond, w[1]
    if topic0 == TOPIC_RELAY_REDEEM_WORD0:
        return user, cond, w[0]
    if topic0 == TOPIC_ADAPTER_SPLIT:
        return user, cond, -w[0]
    return user, cond, w[0]  # adapter and relay merge


@dataclass
class TxFlows:
    """Deltas from one receipt, restricted to the event's token IDs."""

    shares: dict[tuple[str, int], int] = field(default_factory=lambda: defaultdict(int))
    # Counted collateral legs: protocol-facing legs and wallet legs that settle a fill.
    legs: list[tuple[str, str, int]] = field(default_factory=list)
    # Wallet-to-wallet collateral that settles no fill: (from, to, value). Kept out of P&L.
    forwards: list[tuple[str, str, int]] = field(default_factory=list)
    # Per user: split/merge/redeem cash for conditions outside the event. Netted from collateral.
    foreign_cash: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    fees: int = 0
    # Fills with cash that found no settling leg on their route. Must be 0 for the gate.
    settlement_anomalies: int = 0
    # Direct fills where more than one unconsumed leg matched. Informational.
    ambiguous_fills: int = 0

    @property
    def collateral(self) -> dict[str, int]:
        """Per-address deltas of the counted legs."""
        out: dict[str, int] = defaultdict(int)
        for frm, to, value in self.legs:
            out[frm] -= value
            out[to] += value
        return out


def _settle_fills(
    fills: list[tuple[str, str, int, int]], legs: list[tuple[str, str, int]]
) -> tuple[set[int], int, int]:
    """Match each fill to the collateral leg that settled it. Returns (leg indices, anomalies, ambiguous).

    fills: (payer, payee, cash, fee). The payer is the party that pays collateral: the maker on a
    buy (side 0, cash = maker_amount), the taker on a sell (side 1, cash = taker_amount).
    Accepted leg amounts are the fee forms seen in the data. Direct legs: cash, or cash minus fee
    (the receiver nets the fee). Routed legs: those two plus cash plus fee (the payer pays it on
    top). Each leg settles at most one fill; exact matches are preferred over fee forms.

    Passes, in order: direct (no exchange party, one unconsumed leg between the two parties);
    routed (one unconsumed leg from the payer to any other address, or to the payee from any
    address; money through an operator is not traced hop by hop, so this checks the endpoint
    wallet's leg); neg-risk taker (the NegRisk exchange is the taker of a maker buy, and the cash
    equals the sum of that payer's direct fills, which already paid for it; no leg of its own).
    The direct pass runs first so a routed match cannot take a direct fill's leg.
    """
    used: set[int] = set()
    ambiguous = 0
    paid: dict[str, int] = defaultdict(int)  # cash of direct-settled fills, by payer

    def take(cands: list[int], cash: int) -> None:
        nonlocal ambiguous
        exact = [i for i in cands if legs[i][2] == cash]
        used.add((exact or cands)[0])
        ambiguous += len(cands) > 1

    rest = []
    for payer, payee, cash, fee in fills:
        if cash == 0:
            continue
        if EXCHANGES.isdisjoint({payer, payee}):
            direct = [
                i
                for i, (a, b, v) in enumerate(legs)
                if i not in used and {a, b} == {payer, payee} and v in (cash, cash - fee)
            ]
            if direct:
                take(direct, cash)
                paid[payer] += cash
                continue
        rest.append((payer, payee, cash, fee))

    pending = []
    for payer, payee, cash, fee in rest:
        routed = [
            i
            for i, (a, b, v) in enumerate(legs)
            if i not in used
            and v in (cash, cash - fee, cash + fee)
            and ((a == payer and payer not in EXCHANGES) or (b == payee and payee not in EXCHANGES))
        ]
        if routed:
            take(routed, cash)
        else:
            pending.append((payer, payee, cash))

    anomalies = 0
    for payer, payee, cash in pending:
        if payee == NEG_RISK_EXCHANGE and payer not in EXCHANGES and cash == paid[payer] and cash:
            paid[payer] = 0  # the direct fills fund this fill once
        else:
            anomalies += 1
    return used, anomalies, ambiguous


def tx_flows(
    logs: Iterable[dict], token_ids: frozenset[int], conditions: frozenset[int]
) -> TxFlows:
    """Decode one successful receipt's logs into TxFlows.

    Share deltas count every CTF move of an event token (mints from ZERO and burns to ZERO
    included). Collateral legs to or from a protocol address count, and so do wallet legs that
    settle a fill; other wallet-to-wallet legs are forwards. Split, merge and redeem cash for
    conditions outside `conditions` is recorded per user, to be netted out. A fill on a token
    outside the event raises: its cash runs through the exchange and cannot be split.
    """
    logs = list(logs)
    out = TxFlows()
    fills = []  # (payer, payee, cash, fee) for fills on the event's tokens
    for log in logs:
        if log["address"].lower() in EXCHANGES and log["topics"][0] == TOPIC_ORDER_FILLED_V2:
            token, fee = order_filled_token_and_fee(log)
            if token not in token_ids:
                raise ValueError("fill on a token outside the event: its cash cannot be split")
            w = _words(log["data"])
            side = w[0]
            cash = w[2] if side == 0 else w[3]
            maker, taker = _addr(log["topics"][2]), _addr(log["topics"][3])
            fills.append((maker if side == 0 else taker, taker if side == 0 else maker, cash, fee))
            out.fees += fee
    legs = []  # (from, to, value) for each collateral Transfer
    for log in logs:
        addr = log["address"].lower()
        topic0 = log["topics"][0]
        ev = user_cash(log) if addr in CASH_SOURCES else None
        if ev and ev[1] not in conditions and ev[0] not in PROTOCOL and ev[0] not in RELAYS:
            out.foreign_cash[ev[0]] += ev[2]
        if addr == CTF and topic0 in (TOPIC_TRANSFER_SINGLE, TOPIC_TRANSFER_BATCH):
            for token, value, frm, to in erc1155_moves(log):
                if token in token_ids:
                    out.shares[(frm, token)] -= value
                    out.shares[(to, token)] += value
        elif addr in COLLATERAL_TOKENS and topic0 == TOPIC_ERC20_TRANSFER:
            if len(log["topics"]) != 3:
                continue
            value = _words(log["data"])[0]
            if value == 0:
                continue  # zero-value transfers would create spurious wallet entries
            legs.append((_addr(log["topics"][1]), _addr(log["topics"][2]), value))
    settled, out.settlement_anomalies, out.ambiguous_fills = _settle_fills(fills, legs)
    for i, (frm, to, value) in enumerate(legs):
        if frm in PROTOCOL or to in PROTOCOL or i in settled:
            out.legs.append((frm, to, value))
        else:
            out.forwards.append((frm, to, value))
    return out


def net_foreign_cash(
    legs: list[tuple[str, str, int]], foreign: dict[str, int]
) -> tuple[dict[str, int], int]:
    """Net other conditions' cash out of wallet collateral in one tx. Returns (netted, unplaced).

    netted is signed, the same sign as the cash. unplaced is the absolute cash left over. Each
    user's cash is placed by the first rule that fits, and the rules never debit a wallet that
    did not receive the cash:
      1. The user's own net collateral covers the cash in the same direction.
      2. Wrap: the user sent at least that much to a collateral token (USDC.e to pUSD), and
         exactly one wallet received a ZERO-sourced mint of that size. The mint recipient is
         debited. A payout that never went through the user is not netted from anyone.
      3. Owner-offset: the user received the cash and also paid out for its own condition in the
         same tx. Debit up to the user's gross inflow of that sign.
    """
    collateral: dict[str, int] = defaultdict(int)
    minted: dict[str, int] = defaultdict(int)
    for frm, to, value in legs:
        collateral[frm] -= value
        collateral[to] += value
        if frm == ZERO and to not in PROTOCOL:
            minted[to] += value
    netted: dict[str, int] = defaultdict(int)
    unplaced = 0
    for user, cash in sorted(foreign.items()):
        if cash == 0:
            continue
        sign = 1 if cash > 0 else -1
        rest = abs(cash)

        def take(addr: str, amount: int) -> None:
            netted[addr] += sign * amount

        own = sign * (collateral[user] - netted[user])
        sent_to_token = sum(v for f, t, v in legs if f == user and t in COLLATERAL_TOKENS)
        mint_cands = [w for w, v in minted.items() if w != user and sign * (v - netted[w]) >= rest]
        if own >= rest:
            take(user, rest)
            rest = 0
        elif sign > 0 and sent_to_token >= rest and len(mint_cands) == 1:
            take(mint_cands[0], rest)
            rest = 0
        elif sent_to_token < rest:
            inflow = (
                sum(v for f, t, v in legs if t == user)
                if sign > 0
                else sum(v for f, t, v in legs if f == user)
            )
            room = max(0, inflow - sign * netted[user])
            amount = min(rest, room)
            if amount:
                take(user, amount)
                rest -= amount
        unplaced += rest
    return {a: v for a, v in netted.items() if v}, unplaced


@dataclass
class Ledger:
    """Accumulated flows over many transactions. Protocol addresses are kept for checks."""

    shares: dict[tuple[str, int], int] = field(default_factory=lambda: defaultdict(int))
    collateral: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    fees: int = 0
    # Foreign-condition cash netted out of wallets (signed sum). Out of scope, so the protocol
    # side of the bookkeeping check is adjusted by the same amount.
    netted: int = 0
    # (tx_hash, absolute cash) that no wallet could take. It stays in P&L and fails the gate.
    unplaced: list[tuple[str, int]] = field(default_factory=list)
    # (tx_hash, from, to, value) for wallet-to-wallet collateral moves outside P&L.
    forwards: list[tuple[str, str, str, int]] = field(default_factory=list)
    settlement_anomalies: int = 0
    # Anomalies in txs that also move wallet collateral outside P&L (forwards). Must be 0.
    anomaly_with_forward: int = 0
    ambiguous_fills: int = 0


def build_ledger(txs: Iterable[tuple[str, TxFlows]]) -> Ledger:
    """Sum per-tx flows, netting each tx's foreign-condition cash from wallets that received it."""
    led = Ledger()
    for tx_hash, flows in txs:
        for (addr, token), delta in flows.shares.items():
            led.shares[(addr, token)] += delta
        for addr, delta in flows.collateral.items():
            led.collateral[addr] += delta
        netted, unplaced = net_foreign_cash(flows.legs, flows.foreign_cash)
        for addr, amount in netted.items():
            led.collateral[addr] -= amount
        led.netted += sum(netted.values())
        if unplaced:
            led.unplaced.append((tx_hash, unplaced))
        led.forwards += [(tx_hash, frm, to, v) for frm, to, v in flows.forwards]
        led.fees += flows.fees
        led.settlement_anomalies += flows.settlement_anomalies
        if flows.forwards:
            led.anomaly_with_forward += flows.settlement_anomalies
        led.ambiguous_fills += flows.ambiguous_fills
    return led


def wallet_shares(led: Ledger) -> dict[tuple[str, int], int]:
    """Final share balance per (wallet, token), protocol addresses removed."""
    return {k: v for k, v in led.shares.items() if k[0] not in PROTOCOL and v != 0}


def wallet_pnl(led: Ledger, payouts: dict[int, int]) -> dict[str, int]:
    """P&L per wallet in raw units: collateral delta + sum(final shares * payout per share).

    payouts maps token_id to payout per share in raw units (1_000_000 for a winner, 0 for a loser).
    Share balances are raw too, so a balance times a payout is divided by 1_000_000 to stay raw.
    """
    pnl: dict[str, int] = defaultdict(int)
    for addr, delta in led.collateral.items():
        if addr not in PROTOCOL:
            pnl[addr] += delta
    for (addr, token), bal in wallet_shares(led).items():
        pnl[addr] += bal * payouts[token] // ONE
    for addr in {a for a, _ in led.shares if a not in PROTOCOL}:
        pnl.setdefault(addr, 0)
    return dict(pnl)


def supply_check(led: Ledger, token_ids: Iterable[int]) -> dict[int, dict[str, int]]:
    """Per token: double-entry residual (must be 0) and net supply change (mints - burns).

    Mints debit the ZERO address and burns credit it, so net supply = -shares[(ZERO, token)].
    """
    out = {}
    for t in token_ids:
        residual = sum(v for (_, tok), v in led.shares.items() if tok == t)
        out[t] = {"residual": residual, "net_supply": -led.shares.get((ZERO, t), 0)}
    return out


def closure_residual(led: Ledger, payouts: dict[int, int]) -> int:
    """Sum of wallet P&L + fees + protocol net value + netted out-of-scope cash. Zero when closed.

    Protocol net value is collateral plus shares at payout, over every PROTOCOL address except the
    fee receiver, whose inflow is the fees. The netted cash was paid out by protocol contracts for
    other conditions, so it is added back to close the books with that cash out of scope. With
    double-entry flows the residual equals fees minus fee receiver inflow.
    """
    wallets = sum(wallet_pnl(led, payouts).values())
    protocol = sum(led.collateral.get(p, 0) for p in PROTOCOL if p != FEE_RECEIVER)
    protocol += sum(v * payouts[t] // ONE for (a, t), v in led.shares.items() if a in PROTOCOL)
    return wallets + led.fees + protocol + led.netted

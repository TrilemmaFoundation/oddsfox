"""Polymarket taker fees: the feeSchedule formula checked against the OrderFilled fees on chain.

Receipts are cached under data/receipts/. The spike's Senegal-Iraq receipts under
data/spike/receipts/ are read as well, so they are not fetched twice. Fee rates change over time,
so the check reads effective-dated periods from data_reference/polymarket_fee_periods.json.
"""

import hashlib
import heapq
import http.client
import json
import os
import random
import time
import urllib.error
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from . import ledger as L
from .discovery import ROOT
from .http import rpc_batch

RECEIPTS = ROOT / "data" / "receipts"
SPIKE_RECEIPTS = ROOT / "data" / "spike" / "receipts"
PERIODS = ROOT / "data_reference" / "polymarket_fee_periods.json"
RPC_BATCH = 10  # drpc free plan rejects JSON-RPC batches above 10 requests
RPC_WORKERS = 2  # drpc free tier returns 429 at 4 concurrent batches
# shortcut: each round is _request's own 10 backoff attempts (about 5 min), so a dead RPC stops
# after about 15 min; a rerun resumes from the cache. Upgrade if outages outlast that.
RPC_ROUNDS = 3
# First V2 fill seen in the pilot; every V1 fill precedes it. Used only to label unmatched rows.
V2_LIVE_AT = datetime(2026, 4, 28, 12, 30, 6, tzinfo=UTC)
FEE_TOLERANCE = Decimal("0.001")
# A cell with fewer no-builder fills is listed but not gated; a fee type needs this many to pass.
MIN_CELL_FILLS = 30
PRICE_TOLERANCE = Decimal("0.000001")  # cash / shares must equal the trade price to this
# On builder-routed fills the recorded chain fee is floored to 1e-5 USD, so residual = chain -
# formula can be up to 1e-5 below zero, plus row-price rounding. Anything lower is a formula error.
BUILDER_FLOOR = Decimal("0.00002")
# Pre-V2 non-neg-risk CTF exchange. Same OrderFilled layout as the V1 neg-risk exchange: checked
# against receipts and trade rows in tests and in data_reference/polymarket_fee_sample.json.
EXCHANGE_V1 = "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e"
V1_EXCHANGES = frozenset({EXCHANGE_V1, L.EXCHANGE_V1_NEG_RISK})
DECODED = L.EXCHANGES | V1_EXCHANGES  # emitters whose OrderFilled logs are read
ONE = Decimal(L.ONE)


class NoFeePeriod(ValueError):
    """No measured period covers this fee type or time. The check fails rather than guess a rate."""


# Fee base per period: rate x size x base^exponent. p(1-p) is the V2 and neg-risk base; the pre-V2
# non-neg-risk SELL fee is on min(p, 1-p).
BASES = {"p(1-p)": lambda p: p * (1 - p), "min(p,1-p)": lambda p: min(p, 1 - p)}


def platform_fee(size: Decimal, price: Decimal, schedule: dict | None) -> Decimal:
    """Taker fee in USD for one fill, from one candidate schedule.

    size is the Data API size. Without fee_in_shares it is the gross shares and the fee is
    rate x size x base^exponent (base defaults to p(1-p)). With fee_in_shares the fee is withheld
    from the shares of a BUY, so size is the net shares received: gross = size / (1 - rate x (1-p)),
    and the fee is rate x gross x p(1-p), the USD value of the withheld shares.
    """
    if not schedule:
        return Decimal(0)
    rate, exponent = Decimal(str(schedule["rate"])), Decimal(str(schedule["exponent"]))
    if schedule.get("fee_in_shares"):
        if exponent != 1 or schedule.get("base", "p(1-p)") != "p(1-p)":
            raise ValueError("fee_in_shares is defined for exponent 1 on base p(1-p) only")
        gross = size / (1 - rate * (1 - price))
        return rate * gross * price * (1 - price)
    base = BASES[schedule.get("base", "p(1-p)")](price)
    return rate * size * (base**exponent if exponent else Decimal(1))  # 0 ** 0 is an error


def fee_range(candidates: list[dict], size: Decimal, price: Decimal) -> tuple[Decimal, Decimal]:
    """(low, high) fee in USD for one fill: the least and greatest candidate fee, computed per
    candidate. Not the range of rates: candidates differ in base, exponent and fee_in_shares."""
    fees = [platform_fee(size, price, c) for c in candidates]
    return min(fees), max(fees)


def _bound(p: dict, key: str) -> datetime:
    return datetime.fromisoformat(p[key])


def _group(p: dict) -> tuple:
    """Periods of one group form one timeline: same family, side and market-creation cohort."""
    return (
        p.get("neg_risk"),
        p.get("side"),
        p.get("market_created_from"),
        p.get("market_created_before"),
    )


def load_periods(path: Path = PERIODS) -> dict:
    """The periods file, checked: no period starts after it ends, and within each group the periods
    are in order and do not overlap."""
    periods = json.loads(path.read_text())
    for fee_type, entries in periods["fee_types"].items():
        for p in entries:
            if _bound(p, "effective_at") > _bound(p, "effective_by"):
                raise ValueError(
                    f"{fee_type}: effective_at after effective_by ({p['effective_at']})"
                )
            if p.get("effective_until") and _bound(p, "effective_until") <= _bound(
                p, "effective_at"
            ):
                raise ValueError(f"{fee_type}: effective_until not after effective_at")
        groups = defaultdict(list)
        for p in entries:
            groups[_group(p)].append(p)
        for group in groups.values():
            for a, b in zip(group, group[1:], strict=False):
                if _bound(b, "effective_at") <= _bound(a, "effective_at"):
                    raise ValueError(f"{fee_type}: two periods of one group start together")
                if _bound(b, "effective_at") < _bound(a, "effective_by"):
                    raise ValueError(
                        f"{fee_type}: periods out of order or overlapping at {b['effective_at']}"
                    )
    return periods


def _applies(p: dict, version, neg_risk, side, created_at, traded_at) -> bool:
    """Whether period p can describe a fill at traded_at. A query field left None matches every
    period. A period with effective_until is not in force at or after that instant."""
    if version not in (None, p["exchange"]):
        return False
    if p.get("effective_until") and traded_at >= _bound(p, "effective_until"):
        return False
    if neg_risk is not None and p.get("neg_risk") not in (None, neg_risk):
        return False
    if side is not None and p.get("side") not in (None, side):
        return False
    if created_at is not None:
        if p.get("market_created_from") and created_at < _bound(p, "market_created_from"):
            return False
        if p.get("market_created_before") and created_at >= _bound(p, "market_created_before"):
            return False
    return True


def schedule_at(
    fee_type: str,
    traded_at: datetime,
    periods: dict,
    version: str | None = None,
    neg_risk: bool | None = None,
    side: str | None = None,
    created_at: datetime | None = None,
) -> list[dict]:
    """Candidate schedules that may be in force for a fill at traded_at, each as
    {rate, exponent, base, fee_in_shares}. Use fee_range for the USD bounds of one fill.

    A period is in force from some instant in [effective_at, effective_by), and certainly from
    effective_by on (both bounds are inclusive at effective_at, exclusive at effective_by). A period
    with effective_until is not in force at or after it. Each group of periods (neg_risk, side,
    market cohort) is a timeline: the latest period certainly in force, and every later period whose
    start may already have passed, are candidates. Earlier periods are superseded.
    version ("V1" or "V2") keeps only the periods measured on that exchange. neg_risk (the market's
    negRisk flag), side ("BUY" or "SELL") and created_at (the market's createdAt) keep only the
    periods of that family, side and market cohort; a query field left None matches all of them.
    Raises NoFeePeriod if no period can be in force.
    """
    if fee_type not in periods["fee_types"]:
        raise NoFeePeriod(f"no measured periods for {fee_type}")
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for p in periods["fee_types"][fee_type]:
        if _applies(p, version, neg_risk, side, created_at, traded_at):
            groups[_group(p)].append(p)
    active = []
    for entries in groups.values():
        entries.sort(key=lambda p: _bound(p, "effective_at"))
        certain = [p for p in entries if _bound(p, "effective_by") <= traded_at]
        possible = [
            p for p in entries if _bound(p, "effective_at") <= traded_at < _bound(p, "effective_by")
        ]
        active += certain[-1:] + possible
    if not active:
        raise NoFeePeriod(
            f"no {fee_type} period in force at {traded_at.isoformat()} ({version or 'any exchange'})"
        )

    return [
        {
            "rate": Decimal(str(p["rate"])),
            "exponent": Decimal(str(p["exponent"])),
            "base": p.get("base", "p(1-p)"),
            "fee_in_shares": bool(p.get("fee_in_shares", False)),
        }
        for p in active
    ]


def _taker_fills(receipt: dict, token_ids: set[str]) -> list[tuple[str, tuple]]:
    """(exchange version, fill) for each taker fill; fill is (wallet, token, side, shares, cash,
    fee, builder) in raw units.

    A taker fill is an OrderFilled log whose topic 3 is an exchange address, the taker-order
    summary. Topic 2 is the user. The user gives maker_amount and receives taker_amount.
    V2: word 0 is the user's side (0 = BUY), word 1 the token, word 4 the fee. Word 5 is the
    builder code: nonzero on the fills routed through a builder in the sampled receipts, zero on
    the others. V1 (either V1 exchange): no side word; the user gives USDC (asset 0) on a BUY, so
    the token is word 1 on a BUY and word 0 on a SELL. V1 has no builder field.
    """
    if receipt["status"] != "0x1":
        return []
    out = []
    for lg in receipt["logs"]:
        if len(lg["topics"]) != 4:  # OrderFilled has one signature and three indexed fields
            continue
        topic, emitter = lg["topics"][0], lg["address"].lower()
        taker = L._addr(lg["topics"][3])
        if topic == L.TOPIC_ORDER_FILLED_V2 and emitter in L.EXCHANGES and taker in L.EXCHANGES:
            version = "V2"
        elif topic == L.TOPIC_ORDER_FILLED_V1 and emitter in V1_EXCHANGES and taker == emitter:
            version = "V1"
        else:
            continue
        w = L._words(lg["data"])
        side = "BUY" if w[0] == 0 else "SELL"
        if version == "V2":
            token, builder = str(w[1]), w[5] != 0
        else:
            token, builder = (str(w[1]) if side == "BUY" else str(w[0])), False
        if token not in token_ids:
            continue
        shares, cash = (w[3], w[2]) if side == "BUY" else (w[2], w[3])
        out.append((version, (L._addr(lg["topics"][2]), token, side, shares, cash, w[4], builder)))
    return out


def _undecoded_emitters(receipt: dict) -> list[str]:
    """Emitters of OrderFilled-shaped logs that are not decoded, such as the V1 non-neg-risk
    exchange. Counted so that unmatched rows can be explained."""
    return [
        lg["address"].lower()
        for lg in receipt["logs"]
        if len(lg["topics"]) == 4
        and lg["topics"][0] in (L.TOPIC_ORDER_FILLED_V1, L.TOPIC_ORDER_FILLED_V2)
        and lg["address"].lower() not in DECODED
    ]


def taker_fills(receipt: dict, token_ids: set[str]) -> list[tuple]:
    """Taker fills in a receipt, as (wallet, token, side, shares, cash, fee, builder) in raw units."""
    return [fill for _, fill in _taker_fills(receipt, token_ids)]


def _cached_receipt(tx: str) -> dict | None:
    for folder in (RECEIPTS, SPIKE_RECEIPTS):
        path = folder / f"{tx}.json"
        if path.exists():
            receipt = json.loads(path.read_text())
            if receipt is not None:
                return receipt
    return None


def _retryable(e: Exception) -> bool:
    """Transport errors and 429/5xx responses. Other HTTP errors and missing results do not retry."""
    if isinstance(e, urllib.error.HTTPError):
        return e.code == 429 or e.code >= 500
    return isinstance(e, (OSError, http.client.HTTPException))


def get_receipts(txs: list[str]) -> dict[str, dict]:
    """Receipts for the given hashes, from cache or the RPC in batches of RPC_BATCH.

    Each receipt is written by its worker through a temp file and an atomic rename, so a run that
    stops part way resumes from the cache. A batch retries transport errors and 429/5xx. A failure
    or Ctrl-C cancels the batches not yet started.
    """
    RECEIPTS.mkdir(parents=True, exist_ok=True)
    out = {}
    missing = []
    for tx in txs:
        receipt = _cached_receipt(tx)
        if receipt is None:
            missing.append(tx)
        else:
            out[tx] = receipt
    chunks = [missing[i : i + RPC_BATCH] for i in range(0, len(missing), RPC_BATCH)]

    def fetch(chunk: list[str]) -> list:
        calls = [("eth_getTransactionReceipt", [tx]) for tx in chunk]
        for attempt in range(1, RPC_ROUNDS + 1):
            try:
                results = rpc_batch(calls)
                break
            except Exception as e:
                if attempt == RPC_ROUNDS or not _retryable(e):
                    raise
                time.sleep(min(2**attempt, 120) * random.uniform(0.5, 1.0))
        for tx, receipt in zip(chunk, results, strict=True):
            path = RECEIPTS / f"{tx}.json"
            tmp = path.with_name(path.name + ".tmp")
            tmp.write_text(json.dumps(receipt))
            os.replace(tmp, path)
        return results

    pool = ThreadPoolExecutor(RPC_WORKERS)
    try:
        futures = [pool.submit(fetch, chunk) for chunk in chunks]
        for f in as_completed(futures):
            f.result()
    except BaseException:
        pool.shutdown(wait=False, cancel_futures=True)
        raise
    pool.shutdown()
    for chunk, f in zip(chunks, futures, strict=True):
        out.update(zip(chunk, f.result(), strict=True))
    return out


def _month(ts: int) -> str:
    return datetime.fromtimestamp(ts, UTC).strftime("%Y-%m")


def _round_robin(caps: dict, n: int) -> dict:
    """One draw per key per round, in key order, until n draws are made or every key is full."""
    take = dict.fromkeys(caps, 0)
    total = 0
    while total < n and any(take[k] < caps[k] for k in caps):
        for k in caps:
            if total == n:
                break
            if take[k] < caps[k]:
                take[k] += 1
                total += 1
    return take


def _allocate(sizes: dict[tuple, int], n: int, seed: int) -> dict[tuple, int]:
    """Draws per stratum (fee type, condition, month).

    n is split over fee types first, in equal rounds capped by each fee type's availability, so a
    fee type with few strata is never crowded out by one with many. Within a fee type, strata are
    drawn round-robin in a seeded shuffled order.
    """
    by_type: dict[str, list[tuple]] = defaultdict(list)
    for key in sorted(sizes):
        by_type[key[0]].append(key)
    caps = {t: sum(sizes[k] for k in keys) for t, keys in by_type.items()}
    quota = _round_robin(caps, n)
    rng = random.Random(seed)
    take: dict[tuple, int] = {}
    for t, keys in by_type.items():
        rng.shuffle(keys)
        take |= _round_robin({k: sizes[k] for k in keys}, quota[t])
    return take


def _pick(txs: set[str], count: int, seed: int) -> list[str]:
    """The count txs with the smallest keyed hash: a fixed pseudo-random draw from the stratum."""
    return heapq.nsmallest(
        count, txs, key=lambda tx: hashlib.sha256(f"{seed}:{tx}".encode()).digest()
    )


def sample_markets(markets: list[dict], n: int, seed: int, rows_of) -> dict:
    """Receipts for up to n transactions, drawn over fee type x market x month strata.

    rows_of(condition_id) yields that market's trade rows. Each market is read twice, so only one
    market's transactions are in memory at a time. Same seed, same sample. Fee types share n
    equally (see _allocate). This is a stratified draw: its dollar totals are sample figures, not
    population estimates.
    """

    def by_month(m: dict) -> dict[str, set[str]]:
        months: dict[str, set[str]] = defaultdict(set)
        for r in rows_of(m["condition_id"]):
            months[_month(r["timestamp"])].add(r["transaction_hash"].lower())
        return months

    sizes = {}
    for m in markets:
        for month, txs in by_month(m).items():
            sizes[(str(m["fee_type"]), m["condition_id"], month)] = len(txs)
    take: dict[str, dict[str, int]] = defaultdict(dict)
    for (_, cond, month), count in _allocate(sizes, n, seed).items():
        if count:
            take[cond][month] = count
    chosen: list[str] = []
    for m in markets:
        if m["condition_id"] in take:
            months = by_month(m)
            for month, count in take[m["condition_id"]].items():
                chosen += _pick(months[month], count, seed)
    return get_receipts(list(dict.fromkeys(chosen)))


def sample_receipts(trade_rows: list[dict], markets: list[dict], n: int, seed: int) -> dict:
    """sample_markets over rows already in memory."""
    by_cond: dict[str, list[dict]] = defaultdict(list)
    for r in trade_rows:
        by_cond[r["condition_id"]].append(r)
    return sample_markets(markets, n, seed, lambda cond: by_cond[cond])


def _tally() -> dict:
    return {
        "fills": 0,
        "unmatched": 0,
        "formula": Decimal(0),
        "formula_high": Decimal(0),
        "chain": Decimal(0),
        "window_fills": 0,
    }


def _finish(s: dict, min_fills: int = 1) -> dict:
    """Ratios and pass. Pass: at least min_fills fills, and the chain fee lies within the [low, high]
    band to FEE_TOLERANCE. Outside a change window low == high, so this is
    |formula / chain - 1| <= FEE_TOLERANCE.
    """
    chain = s["chain"]
    s["ratio"] = s["formula"] / chain if chain else None
    s["ratio_high"] = s["formula_high"] / chain if chain else None
    s["pass"] = s["fills"] >= min_fills and (
        s["formula"] <= chain * (1 + FEE_TOLERANCE)
        and s["formula_high"] >= chain * (1 - FEE_TOLERANCE)
    )
    return s


def fee_check(sample: dict[str, dict], rows, markets: list[dict], *, periods: dict) -> dict:
    """Formula fee against on-chain taker fees, per fee type, per fee type x month, and builder share.

    `rows` is read once and may be a generator. Each taker fill is matched to a trade row on
    (tx, wallet, token, side, shares), and its cash / shares must equal the row's price. A V1 BUY on
    an exchange is matched on price instead, since its row size is net of the fee.
    Markets should carry "neg_risk" (Gamma negRisk) and "created_at" (Gamma createdAt); without them
    the periods of those families are not told apart. The formula uses the periods measured on the
    fill's exchange version, at the row's time. Builder-routed
    fills are kept apart: residual = chain fee - formula fee, which must be >= 0. All figures are
    over the sampled transactions, unweighted.
    """
    by_token = {t: m for m in markets for t in m["token_ids"]}
    wanted: dict[tuple, list[dict]] = defaultdict(list)
    for r in rows:
        tx = r["transaction_hash"].lower()
        if tx in sample:
            key = (tx, r["proxy_wallet"].lower(), str(r["token_id"]), r["side"])
            wanted[key].append(r)
    by_type: dict[str, dict] = defaultdict(_tally)
    by_cell: dict[tuple[str, str], dict] = defaultdict(_tally)
    window = _tally()  # fills inside a change window, gated as one line against the low-high band
    records = []
    undecoded: dict[str, int] = defaultdict(int)
    builder = {"fills": 0, "extra": Decimal(0), "negative": 0}
    fills_total = unmatched_total = price_mismatch = 0
    chain_total = Decimal(0)
    for tx, receipt in sample.items():
        for emitter in _undecoded_emitters(receipt):
            undecoded[emitter] += 1
        for version, (wallet, token, side, shares, cash, fee_raw, routed) in _taker_fills(
            receipt, set(by_token)
        ):
            fills_total += 1
            market = by_token[token]
            gross, fee_word = Decimal(shares) / ONE, Decimal(fee_raw) / ONE
            candidates = wanted.get((tx, wallet, token, side), [])
            row = next(
                (r for r in candidates if round(Decimal(str(r["size"])) * ONE) == shares), None
            )
            # Fee-bearing V1 BUY: the fee is withheld from the shares, so the Data API size is the
            # gross shares less the deduction. Such a fill is matched on price.
            netted = row is None and version == "V1" and side == "BUY"
            if netted:
                row = next(
                    (
                        r
                        for r in candidates
                        if Decimal(str(r["size"])) * ONE < shares
                        and abs(Decimal(cash) / shares - Decimal(str(r["price"])))
                        <= PRICE_TOLERANCE
                    ),
                    None,
                )
            if row is None:
                unmatched_total += 1
                by_type[market["fee_type"]]["unmatched"] += 1
                chain_total += fee_word
                continue
            candidates.remove(row)
            traded = datetime.fromtimestamp(row["timestamp"], UTC)
            size, price = Decimal(str(row["size"])), Decimal(str(row["price"]))
            if shares == 0 or abs(Decimal(cash) / shares - price) > PRICE_TOLERANCE:
                price_mismatch += 1
            # Cash-equivalent fee: the withheld shares at the fill price, else the fee word.
            chain = (gross - size) * price if netted else fee_word
            chain_total += chain
            created = market.get("created_at")
            candidates = schedule_at(
                market["fee_type"],
                traded,
                periods,
                version,
                neg_risk=market.get("neg_risk"),
                side=side,
                created_at=datetime.fromisoformat(created) if created else None,
            )
            # The Data API size: net for a netted BUY, which its fee_in_shares candidate expects.
            formula, formula_high = fee_range(candidates, size, price)
            in_window = len(candidates) > 1
            month = traded.strftime("%Y-%m")
            records.append(
                {
                    "fee_type": market["fee_type"],
                    "market": market["market_slug"],
                    "month": month,
                    "version": version,
                    "routed": routed,
                    "netted": netted,
                    "traded_at": traded.isoformat(),
                    "size": size,
                    "price": price,
                    "chain": chain,
                    "formula": formula,
                }
            )
            if routed:
                residual = chain - formula
                builder["fills"] += 1
                builder["extra"] += residual
                builder["negative"] += residual < -BUILDER_FLOOR
                continue
            for s in (by_type[market["fee_type"]], by_cell[(market["fee_type"], month)]):
                s["fills"] += 1
                s["formula"] += formula
                s["formula_high"] += formula_high
                s["chain"] += chain
                s["window_fills"] += in_window
            if in_window:
                window["fills"] += 1
                window["formula"] += formula
                window["formula_high"] += formula_high
                window["chain"] += chain
    no_fill = {"V1": 0, "V2": 0}
    for v in wanted.values():
        for r in v:
            no_fill["V1" if datetime.fromtimestamp(r["timestamp"], UTC) < V2_LIVE_AT else "V2"] += 1
    by_type = {k: _finish(v, MIN_CELL_FILLS) for k, v in by_type.items()}
    by_cell = {k: _finish(v) for k, v in by_cell.items()}
    window = _finish(window)
    unchecked = sorted(
        str(ft)
        for ft in {m["fee_type"] for m in markets}
        if by_type.get(ft, {}).get("fills", 0) == 0
    )
    return {
        "txs": len(sample),
        "fills": fills_total,
        "unmatched_fills": unmatched_total,
        "price_mismatch": price_mismatch,
        "rows_without_fill": sum(no_fill.values()),
        "rows_without_fill_by_version": no_fill,
        "unchecked_fee_types": unchecked,
        "undecoded_orderfilled": dict(undecoded),
        "by_fee_type": by_type,
        "by_cell": by_cell,
        "window": window,
        "records": records,
        "builder": {
            "fills": builder["fills"],
            "extra": builder["extra"],
            "negative": builder["negative"],
            "share": builder["extra"] / chain_total if chain_total else None,
        },
        "chain_taker_total": chain_total,
    }

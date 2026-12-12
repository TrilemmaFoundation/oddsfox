"""Phase 1 spike: per-wallet P&L for one Polymarket neg-risk event, checked against the chain.

Run from polymarket-sports/: uv run python scripts/spike.py
Every cache lives under data/spike/ (git-ignored). Console output shows wallets as a short
sha256 hash only; full addresses appear only in data/spike/reconciliation.csv and holes.csv.
"""

import csv
import hashlib
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path

from polymarket_sports import ledger as L

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data" / "spike"
BALANCE = DATA / "balance"
EVENT_SLUG = "fifwc-sen-irq-2026-06-26"
UA = "oddsfox-research/0.1"
GAMMA = "https://gamma-api.polymarket.com"
DATA_API = "https://data-api.polymarket.com/v2"
RPC = "https://polygon.drpc.org"
RPC_BATCH = 10  # drpc free plan rejects JSON-RPC batches above 10 requests
RPC_ATTEMPTS = 3  # rounds for calls that return no result; transport errors retry in _request
RPC_WORKERS = 2  # drpc free tier returns 429 at 4 concurrent batches
ACTIVITY_WORKERS = 4
NON_TRADE_TYPES = "SPLIT,MERGE,REDEEM,CONVERSION"
BALANCE_OF = "0x00fdd58e"  # ERC-1155 balanceOf(address,uint256)
# Multicall3 is deployed at this address on Polygon. aggregate3 batches balanceOf reads into
# one eth_call, which keeps the free RPC under its rate limit.
MULTICALL3 = "0xcA11bde05977b3631167028862bE2a173976CA11"
AGGREGATE3 = "0x82ad56cb"  # aggregate3((address,bool,bytes)[])
MULTICALL_BATCH = 100  # balanceOf reads per aggregate3 call
ONE = 1_000_000
TOLERANCE_USD = Decimal("0.01")
# Documented exceptions, keyed by wallet hash. Only a listed hash with |diff| < $5 qualifies.
ACCEPTED_EXCEPTIONS = {
    "ac441f29bf": "unexplained -$2.87 vs Data API; on-chain consistent (no hole, anomaly, forward); fee convention ruled out",
}


def whash(addr: str) -> str:
    """Short display id for a wallet."""
    return hashlib.sha256(addr.encode()).hexdigest()[:10]


def _request(url: str, body=None, attempts: int = 6):
    """GET, or POST JSON when body is given. Backs off on 429, 5xx and network errors."""
    headers = {"User-Agent": UA, "Accept": "application/json"}
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    for attempt in range(attempts):
        try:
            with urllib.request.urlopen(
                urllib.request.Request(url, data, headers), timeout=60
            ) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if (e.code != 429 and e.code < 500) or attempt == attempts - 1:
                raise
            wait = float(e.headers.get("Retry-After") or 2**attempt)
        except (urllib.error.URLError, TimeoutError):
            if attempt == attempts - 1:
                raise
            wait = 2**attempt
        time.sleep(wait)


def api_get(path: str, params: dict) -> dict:
    """One Data API page, cached on disk. The key covers path and every param, cursor included."""
    key = hashlib.sha256(json.dumps([path, params], sort_keys=True).encode()).hexdigest()
    f = DATA / "api" / f"{key}.json"
    if f.exists():
        return json.loads(f.read_text())
    page = _request(f"{DATA_API}{path}?{urllib.parse.urlencode(params)}")
    f.parent.mkdir(parents=True, exist_ok=True)
    f.write_text(json.dumps(page))
    return page


def api_rows(path: str, params: dict) -> list[dict]:
    """All rows of a cursor-paged Data API feed."""
    rows, cursor = [], None
    while True:
        page = api_get(path, {**params, **({"cursor": cursor} if cursor else {})})
        rows += page["data"]
        cursor = page["pagination"]["next_cursor"]
        if not page["pagination"]["has_more"]:
            return rows
        if not cursor:
            raise RuntimeError(f"{path}: has_more without next_cursor; the feed would be truncated")


def load_markets() -> tuple[list[str], dict[int, int]]:
    """Conditions and payout per share (raw) for each of the event's outcome tokens."""
    f = DATA / "gamma_event.json"
    if not f.exists():
        f.write_text(json.dumps(_request(f"{GAMMA}/events?slug={EVENT_SLUG}")))
    event = json.loads(f.read_text())[0]
    conds, payouts = [], {}
    for m in event["markets"]:
        conds.append(m["conditionId"].lower())
        for tok, price in zip(json.loads(m["clobTokenIds"]), json.loads(m["outcomePrices"])):
            payout = round(float(price) * ONE)
            assert payout in (0, ONE), "outcomePrices must be final (0 or 1)"
            payouts[int(tok)] = payout
    return conds, payouts


def rpc_batch(calls: list[tuple[str, list]]) -> list:
    """JSON-RPC batch. Returns results in call order.

    Raises if a call still has no result after retries. A transport outage is never returned as
    a missing value, so it cannot pass for a balance mismatch.
    """
    results: list = [None] * len(calls)
    pending = list(range(len(calls)))
    for attempt in range(RPC_ATTEMPTS):
        body = [
            {"jsonrpc": "2.0", "id": i, "method": calls[i][0], "params": calls[i][1]}
            for i in pending
        ]
        resp = _request(RPC, body)
        by_id = {r["id"]: r.get("result") for r in resp if isinstance(r, dict) and "id" in r}
        for i in pending:
            results[i] = by_id.get(i)
        pending = [i for i in pending if results[i] is None]
        if not pending:
            return results
        time.sleep(2**attempt)
    raise RuntimeError(f"{len(pending)} RPC calls had no result: {calls[pending[0]][0]}")


def fetch_receipts(txs: set[str]) -> tuple[int, float]:
    """Fetch receipts not yet on disk. Returns (count, seconds)."""
    receipts_dir = DATA / "receipts"
    receipts_dir.mkdir(parents=True, exist_ok=True)
    pending = sorted(t for t in txs if not (receipts_dir / f"{t}.json").exists())
    t0 = time.monotonic()
    for i in range(0, len(pending), RPC_BATCH):
        chunk = pending[i : i + RPC_BATCH]
        results = rpc_batch([("eth_getTransactionReceipt", [h]) for h in chunk])
        for h, rc in zip(chunk, results):
            (receipts_dir / f"{h}.json").write_text(json.dumps(rc))
    return len(pending), time.monotonic() - t0


def build(
    txs: set[str], token_ids: frozenset[int], conditions: frozenset[int]
) -> tuple[L.Ledger, int]:
    """Ledger over all txs. Returns (ledger, count of reverted txs that were skipped)."""
    flows, reverted = [], 0
    for h in sorted(txs):
        rc = json.loads((DATA / "receipts" / f"{h}.json").read_text())
        if rc["status"] != "0x1":
            reverted += 1
            continue
        flows.append((h, L.tx_flows(rc["logs"], token_ids, conditions)))
    return L.build_ledger(flows), reverted


def complete(wallets: set[str], conds: list[str], txs: set[str]) -> int:
    """Add every tx in each wallet's full event activity (all types). Returns new tx count."""
    before = len(txs)
    for w in sorted(wallets):
        try:
            rows = api_rows("/activity", {"user": w, "condition": ",".join(conds), "limit": 500})
        except urllib.error.HTTPError as e:  # API refuses some addresses (e.g. protocol contracts)
            print(f"  skip {whash(w)}: HTTP {e.code}")
            continue
        txs.update(r["transaction_hash"].lower() for r in rows)
    return len(txs) - before


def _balance_file(w: str, t: int) -> Path:
    return BALANCE / f"{hashlib.sha256(f'{w}:{t}'.encode()).hexdigest()}.json"


def _aggregate3_calldata(calls: list[tuple[str, str]]) -> str:
    """ABI calldata for Multicall3.aggregate3 over (target, calldata) pairs, allowFailure set."""

    def word(n: int) -> str:
        return format(n, "064x")

    tuples = []
    for target, data in calls:
        raw = data[2:]
        padded = raw.ljust(-(-len(raw) // 64) * 64, "0")
        # Call3 = (target, allowFailure, bytes): static words, then the bytes offset and body.
        tuples.append(word(int(target, 16)) + word(1) + word(0x60) + word(len(raw) // 2) + padded)
    offsets, pos = [], 32 * len(tuples)
    for t in tuples:
        offsets.append(word(pos))
        pos += len(t) // 2
    body = word(0x20) + word(len(tuples)) + "".join(offsets) + "".join(tuples)
    return AGGREGATE3 + body


def _decode_aggregate3(hexdata: str) -> list[tuple[bool, bytes]]:
    """(success, returndata) per call from an aggregate3 result."""
    b = bytes.fromhex(hexdata[2:])

    def word(at: int) -> int:
        return int.from_bytes(b[at : at + 32], "big")

    base = word(0) + 0  # offset of the returned array
    n = word(base)
    out = []
    for i in range(n):
        el = base + 32 + word(base + 32 + 32 * i)  # element offsets are relative to the array body
        ok = bool(word(el))
        bytes_at = el + word(el + 32)
        size = word(bytes_at)
        out.append((ok, b[bytes_at + 32 : bytes_at + 32 + size]))
    return out


def balance_of(pairs: list[tuple[str, int]]) -> dict[tuple[str, int], int]:
    """Live CTF balanceOf per (wallet, token). Each result is cached, so reruns are offline."""
    BALANCE.mkdir(parents=True, exist_ok=True)
    todo = [p for p in pairs if not _balance_file(*p).exists()]
    groups = [todo[i : i + MULTICALL_BATCH] for i in range(0, len(todo), MULTICALL_BATCH)]
    calls = [
        (
            "eth_call",
            [
                {
                    "to": MULTICALL3,
                    "data": _aggregate3_calldata(
                        [
                            (L.CTF, BALANCE_OF + w[2:].rjust(64, "0") + format(t, "064x"))
                            for w, t in g
                        ]
                    ),
                },
                "latest",
            ],
        )
        for g in groups
    ]
    requests = [calls[i : i + RPC_BATCH] for i in range(0, len(calls), RPC_BATCH)]
    with ThreadPoolExecutor(RPC_WORKERS) as ex:
        for k, results in enumerate(ex.map(rpc_batch, requests)):
            for j, hexres in enumerate(results):
                group = groups[k * RPC_BATCH + j]
                for (w, t), (ok, ret) in zip(group, _decode_aggregate3(hexres)):
                    if not ok or len(ret) != 32:
                        raise RuntimeError("balanceOf call failed inside Multicall3")
                    _balance_file(w, t).write_text(json.dumps("0x" + ret.hex()))
    return {p: int(json.loads(_balance_file(*p).read_text()), 16) for p in pairs}


def balance_checks(led: L.Ledger, wallets: Iterable[str], token_ids: list[int]) -> dict:
    """Live balanceOf vs reconstructed balance for every (wallet, token) pair."""
    pairs = [(w, t) for w in sorted(wallets) for t in token_ids]
    live = balance_of(pairs)
    mismatches = [
        (w, t, led.shares.get((w, t), 0), live[(w, t)])
        for w, t in pairs
        if live[(w, t)] != led.shares.get((w, t), 0)
    ]
    return {"pairs": len(pairs), "mismatches": mismatches}


def holder_check(led: L.Ledger, conds: list[str]) -> dict:
    """Top holders per outcome token from /holders vs reconstructed balances.

    unledgered: holders with a positive balance and no ledger entry for that token. They can
    only be holes, because the ledger never saw a transfer into them.
    """
    checked, bad, unledgered = 0, [], []
    for c in conds:
        page = api_get("/holders", {"condition": c, "include_pnl": "true", "limit": 100})
        for group in page["data"]:
            t = int(group["token_id"])
            for h in group["holders"]:
                w = h["proxy_wallet"].lower()
                checked += 1
                raw = round(h["amount"] * ONE)
                if (w, t) not in led.shares and raw > 0:
                    unledgered.append((w, t, raw))
                recon = led.shares.get((w, t), 0)
                if abs(raw - recon) > 1:
                    bad.append((w, t, recon, h["amount"]))
    return {"checked": checked, "mismatches": bad, "unledgered": unledgered}


def scan_receipts(txs: set[str]) -> tuple[int, int]:
    """Receipt-level checks over successful txs. Returns (decode failures, unknown cash sources).

    A decode failure is a CTF TransferSingle or TransferBatch we cannot parse. An unknown cash
    source is a split, merge or redeem log from an address outside CASH_SOURCES, which the
    ledger would miss. Both must be zero before a missing transfer can be called a hole.
    """
    decode_failures = unknown = 0
    for h in txs:
        rc = json.loads((DATA / "receipts" / f"{h}.json").read_text())
        if rc["status"] != "0x1":
            continue
        for lg in rc["logs"]:
            addr = lg["address"].lower()
            t0 = lg["topics"][0]
            if addr == L.CTF and t0 in (L.TOPIC_TRANSFER_SINGLE, L.TOPIC_TRANSFER_BATCH):
                try:
                    L.erc1155_moves(lg)
                except (ValueError, IndexError):
                    decode_failures += 1
            if t0 in L.CASH_TOPICS and addr not in L.CASH_SOURCES:
                unknown += 1
    return decode_failures, unknown


def api_event_pnl(wallet: str, conds: list[str]) -> tuple[Decimal, int]:
    """Data API P&L for the event: total_pnl summed once per token across OPEN and CLOSED."""
    by_token: dict[str, dict] = {}
    dupes = 0
    for status in ("OPEN", "CLOSED"):
        params = {
            "user": wallet,
            "condition": ",".join(conds),
            "status": status,
            "filter_amount": 0,
            "limit": 500,
        }
        for row in api_rows("/positions", params):
            prev = by_token.get(row["token_id"])
            if prev is not None:
                dupes += 1
                assert prev["total_pnl"] == row["total_pnl"], "OPEN/CLOSED rows disagree"
                continue
            by_token[row["token_id"]] = row
    total = sum(Decimal(str(r["total_pnl"])) for r in by_token.values())
    return total, dupes


# The 20 wallets of the baseline reconciliation, as whash() prefixes with their categories. Frozen:
# the sample used to be ranked by our own P&L, so each ledger fix changed the wallets under test.
SAMPLE = {
    "40d612aaaf": "loser",
    "2838465b62": "loser",
    "1e43f5c7fe": "loser",
    "37d3fb567f": "loser",
    "ba67561273": "most_fills",
    "ac441f29bf": "most_fills",
    "2c7929a06f": "small",
    "f12f899a6a": "small",
    "b0fc3be4a1": "small",
    "55a391b8cd": "small",
    "4f3af7ebca": "small",
    "ccc360c9b1": "small",
    "9fb7d69f1c": "small",
    "b955d91245": "split_merge",
    "98622bbea3": "split_merge",
    "2fab505390": "split_merge",
    "0919a87f54": "winner",
    "06ac88dd9b": "winner",
    "ae628f7079": "winner",
    "4f4edd59ce": "winner",
}


def select_sample(users: Iterable[str]) -> dict[str, str]:
    """Wallet -> category for the frozen sample. Every sampled wallet must be a trade user."""
    sample = {w: SAMPLE[whash(w)] for w in users if whash(w) in SAMPLE}
    assert len(sample) == len(SAMPLE), "a sampled wallet is missing from the trade feed"
    return sample


def main() -> None:
    t_start = time.monotonic()
    DATA.mkdir(parents=True, exist_ok=True)
    conds, payouts = load_markets()
    token_ids = frozenset(payouts)
    conditions = frozenset(int(c, 16) for c in conds)
    tok_list = sorted(token_ids)
    conds_str = ",".join(conds)

    # Discovery: trade txs (maker and taker rows) plus non-trade activity per trade wallet.
    trades = []
    for c in conds:
        trades += api_rows("/trades", {"condition": c, "limit": 500, "taker_only": "false"})
    trade_txs = {r["transaction_hash"].lower() for r in trades}
    trade_wallets = sorted({r["proxy_wallet"].lower() for r in trades})
    trade_set = set(trade_wallets)
    with ThreadPoolExecutor(ACTIVITY_WORKERS) as ex:
        acts = list(
            ex.map(
                lambda w: (
                    w,
                    api_rows(
                        "/activity",
                        {
                            "user": w,
                            "condition": conds_str,
                            "type": NON_TRADE_TYPES,
                            "limit": 500,
                        },
                    ),
                ),
                trade_wallets,
            )
        )
    nontrade_txs: set[str] = set()
    for w, rows in acts:
        for r in rows:
            nontrade_txs.add(r["transaction_hash"].lower())
    txs = trade_txs | nontrade_txs
    print(
        f"discovery: trades={len(trades)} trade_txs={len(trade_txs)} "
        f"wallets={len(trade_wallets)} nontrade_txs={len(nontrade_txs - trade_txs)}"
    )

    fetched, secs = fetch_receipts(txs)
    led, reverted = build(txs, token_ids, conditions)

    # Check (b): no negative reconstructed balance. Repaired with each wallet's full activity.
    neg_wallets = {w for (w, _), b in L.wallet_shares(led).items() if b < 0}
    rounds = 0
    while neg_wallets and rounds < 2:
        rounds += 1
        added = complete(neg_wallets, conds, txs)
        print(f"check b: {len(neg_wallets)} wallets negative; round {rounds} added {added} txs")
        fetched2, secs2 = fetch_receipts(txs)
        fetched, secs = fetched + fetched2, secs + secs2
        led, reverted = build(txs, token_ids, conditions)
        neg_wallets = {w for (w, _), b in L.wallet_shares(led).items() if b < 0}
        if not added:
            break

    # Population: addresses the trades feed knows as users. Other addresses found in receipts
    # (intermediaries, vaults) have no Data API positions, so they are not reconciled.
    pnl = L.wallet_pnl(led, payouts)
    users = {w: v for w, v in pnl.items() if w in trade_set}
    sample = select_sample(users)

    # Check (c): sampled wallets vs live balanceOf, with full-activity repair for failures.
    bal = balance_checks(led, sample, tok_list)
    bad_c = {w for w, _, _, _ in bal["mismatches"]}
    if bad_c:
        added = complete(bad_c, conds, txs)
        fetched2, secs2 = fetch_receipts(txs)
        fetched, secs = fetched + fetched2, secs + secs2
        led, reverted = build(txs, token_ids, conditions)
        pnl = L.wallet_pnl(led, payouts)
        users = {w: v for w, v in pnl.items() if w in trade_set}
        bal = balance_checks(led, sample, tok_list)
        print(f"check c: {len(bad_c)} sampled wallets mismatched; added {added} txs")

    # Share holes: every non-protocol address with share activity, every token, vs live
    # balanceOf. Holders from the Data API with no ledger entry are holes too. The count is a
    # lower bound, since the ledger only sees wallets that appear in receipts we fetched.
    population = {w for (w, _) in led.shares if w not in L.PROTOCOL} | set(sample)
    pop_bal = balance_checks(led, population, tok_list)
    holders = holder_check(led, conds)
    holes: dict[str, int] = defaultdict(int)  # wallet -> payout value of unexplained shares (raw)
    hole_tokens: dict[str, int] = defaultdict(int)
    hole_rows = []
    for w, t, recon, live in pop_bal["mismatches"]:
        stake = abs(live - recon) * payouts[t] // ONE
        holes[w] += stake
        hole_tokens[w] += 1
        hole_rows.append((w, t, "ledger_vs_balanceOf", stake))
    unledgered_wallets = set()
    for w, t, raw in holders["unledgered"]:
        stake = raw * payouts[t] // ONE
        holes[w] += stake
        hole_tokens[w] += 1
        unledgered_wallets.add(w)
        hole_rows.append((w, t, "holder_api_no_ledger_entry", stake))
    sample_holes = {w for w in sample if w in holes}
    with (DATA / "holes.csv").open("w", newline="") as f:
        out = csv.writer(f)
        out.writerow(["wallet", "wallet_hash", "token", "source", "payout_usd_at_stake", "sampled"])
        for w, t, source, stake in sorted(hole_rows, key=lambda r: -r[3]):
            out.writerow([w, whash(w), t, source, Decimal(stake) / ONE, w in sample])
    hole_usd = Decimal(sum(holes.values())) / ONE
    print(
        f"share holes (lower bound): {len(holes)} wallets unreconciled (missing ERC-1155 "
        f"transfers), payout value at stake ${hole_usd:.2f}; {len(unledgered_wallets)} of them "
        f"are holders with no ledger entry"
    )
    print(
        "  hole wallets (hash): "
        + ", ".join(whash(w) for w in sorted(holes, key=lambda w: (-holes[w], w)))
    )

    # Reconciliation against the Data API, one line per sampled wallet.
    rows, max_diff, dupes_total, informational = [], Decimal(0), 0, 0
    for w in sorted(sample, key=lambda w: (sample[w], w)):
        ours = Decimal(pnl.get(w, 0)) / ONE
        api, dupes = api_event_pnl(w, conds)
        dupes_total += dupes
        diff = ours - api
        informational += abs(diff) <= TOLERANCE_USD
        if w in sample_holes:
            status = "unreconciled"
        else:
            max_diff = max(max_diff, abs(diff))
            if abs(diff) <= max(Decimal("0.01") * abs(api), Decimal(1)):
                status = "ok"
            elif whash(w) in ACCEPTED_EXCEPTIONS and abs(diff) < 5:
                status = "accepted_exception"
            else:
                status = "FAIL"
        rows.append((w, sample[w], ours, api, diff, status))

    print(
        f"\n{'wallet':<12}{'category':<14}{'ours_usd':>14}{'api_usd':>14}{'diff_usd':>14}  status"
    )
    for w, cat, ours, api, diff, status in rows:
        print(f"{whash(w):<12}{cat:<14}{ours:>14.4f}{api:>14.4f}{diff:>14.4f}  {status}")
    n_unrec = sum(1 for r in rows if r[5] == "unreconciled")
    n_reconciled = len(rows) - n_unrec
    print(
        f"\nunreconciled: missing ERC-1155 transfers: {n_unrec} sampled wallets "
        f"{[whash(r[0]) for r in rows if r[5] == 'unreconciled']}"
    )
    print(f"informational: {informational} of {len(rows)} sampled wallets within $0.01")
    accepted = {r[0]: r for r in rows if r[5] == "accepted_exception"}
    for w, cat, ours, api, diff, status in accepted.values():
        print(f"accepted exception {whash(w)}: {ACCEPTED_EXCEPTIONS[whash(w)]} (diff ${diff:.4f})")

    with (DATA / "reconciliation.csv").open("w", newline="") as f:
        out = csv.writer(f)
        out.writerow(
            ["wallet", "wallet_hash", "category", "ours_usd", "api_usd", "diff_usd", "status"]
        )
        for w, cat, ours, api, diff, status in rows:
            out.writerow([w, whash(w), cat, ours, api, diff, status])

    # Final-ledger checks. Supply is computed here, after every repair pass.
    supply = L.supply_check(led, tok_list)
    supply_ok = all(s["residual"] == 0 for s in supply.values())
    decode_failures, unknown_cash = scan_receipts(txs)
    holders_checked = holders["checked"]
    closure = Decimal(L.closure_residual(led, payouts)) / ONE  # bookkeeping only, not gated
    fee_inflow = led.collateral.get(L.FEE_RECEIVER, 0)
    unplaced_usd = Decimal(sum(c for _, c in led.unplaced)) / ONE

    gate = {
        "fees_paid_equal_fee_receiver_inflow": led.fees == fee_inflow,
        "reconciled_sample_at_least_15_of_20": n_reconciled >= 15,
        "reconciled_within_tolerance": all(r[5] != "FAIL" for r in rows),
        "unplaced_cash_zero": not led.unplaced,
        "settlement_anomalies_zero": led.settlement_anomalies == 0,
        "anomaly_with_forward_zero": led.anomaly_with_forward == 0,
        "unknown_cash_source_zero": unknown_cash == 0,
        "decode_failures_zero": decode_failures == 0,
    }
    verdict = "PASS" if all(gate.values()) else "FAIL"
    print(
        f"checks: b negative_wallets={len(neg_wallets)}  c sample_mismatched_pairs="
        f"{len(bal['mismatches'])}/{bal['pairs']}  d holders_mismatches="
        f"{len(holders['mismatches'])}/{holders_checked}"
    )
    print(f"bookkeeping (not gated): closure residual = ${closure:.4f}")
    print(f"gate: {gate}")
    print(f"verdict: {verdict}")

    wall = time.monotonic() - t_start
    forwards_usd = Decimal(sum(v for *_, v in led.forwards)) / ONE
    summary = {
        "event_slug": EVENT_SLUG,
        "conditions": conds,
        "wallets": len(users),
        "losing_wallets": sum(1 for v in users.values() if v < 0),
        "net_pnl_usd_sum": str(Decimal(sum(users.values())) / ONE),
        "non_user_counterparties": len(pnl) - len(users),
        "non_user_counterparty_pnl_usd": str(
            Decimal(sum(pnl.values()) - sum(users.values())) / ONE
        ),
        "fee_total_usd": str(Decimal(led.fees) / ONE),
        "fee_receiver_collateral_usd": str(Decimal(fee_inflow) / ONE),
        "wallet_to_wallet_forwards": {
            "count": len(led.forwards),
            "txs": len({h for h, *_ in led.forwards}),
            "usd_moved": str(forwards_usd),
        },
        "unplaced_foreign_cash": {"txs": len(led.unplaced), "usd": str(unplaced_usd)},
        "settlement": {
            "anomalies": led.settlement_anomalies,
            "ambiguous_direct_fills": led.ambiguous_fills,
            "anomalies_with_forward": led.anomaly_with_forward,
        },
        "accepted_exceptions": {
            whash(w): {"reason": ACCEPTED_EXCEPTIONS[whash(w)], "diff_usd": str(diff)}
            for w, cat, ours, api, diff, status in accepted.values()
        },
        "cash_sources": {
            "decode_failures": decode_failures,
            "unknown_cash_source_logs": unknown_cash,
        },
        "bookkeeping_not_gated": {
            "closure_residual_usd": str(closure),
            "netted_out_of_scope_usd": str(Decimal(led.netted) / ONE),
        },
        "txs": {
            "trade_txs": len(trade_txs),
            "added_beyond_trades": len(txs) - len(trade_txs),
            "total": len(txs),
            "reverted_skipped": reverted,
        },
        "checks": {
            "bookkeeping_a_supply_residual_zero_not_gated": supply_ok,
            "b_negative_wallets": len(neg_wallets),
            "c_sample_balance_mismatches": len(bal["mismatches"]),
            "c_sample_pairs": bal["pairs"],
            "d_holders_checked": holders_checked,
            "d_holders_mismatches": len(holders["mismatches"]),
        },
        "share_holes": {
            "lower_bound": True,
            "population_wallets": len(population),
            "population_pairs_checked": pop_bal["pairs"],
            "hole_wallets": len(holes),
            "hole_wallets_from_holder_api_only": len(unledgered_wallets - population),
            "hole_payout_usd_at_stake": str(hole_usd),
            "sample_hole_wallets": len(sample_holes),
        },
        "reconciliation": {
            "sample": len(rows),
            "reconciled": n_reconciled,
            "unreconciled_missing_erc1155": n_unrec,
            "within_0_01_usd_informational": informational,
            "max_abs_diff_reconciled_usd": str(max_diff),
            "duplicate_position_rows": dupes_total,
        },
        "gate": {**gate, "verdict": verdict},
        "throughput": {
            "receipts_fetched": fetched,
            "receipt_fetch_secs": round(secs, 2),
            "wall_secs": round(wall, 2),
        },
        "discovered": {
            "neg_risk_adapter": L.NEG_RISK_ADAPTER,
            "wrapped_collateral": L.WRAPPED_COLLATERAL,
            "fee_receiver": L.FEE_RECEIVER,
            "pusd_reserve": L.PUSD_RESERVE,
        },
    }
    (DATA / "summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps({k: summary[k] for k in ("txs", "checks", "throughput")}, indent=2))


if __name__ == "__main__":
    main()

"""Taker trades per in-scope market from the Data API, backfilled resumably and valued at settlement.

Each condition pages `/trades?taker_only=true` by cursor. Every page is appended to a `.part` file,
and then a state file holds the next cursor and the `.part` length. A resume truncates `.part` to
that length, so a crash neither duplicates nor drops a page. Before a condition is finalised, its
rows are checked against the Gamma volume. A file that fails is kept as `<condition>.failed.ndjson.gz`
and is not final. Silver loads it anyway and the edition discloses the mismatch. A market with no
Gamma volume key is finalised unchecked. Finished files are gzipped to `<condition>.ndjson.gz`
with an atomic rename.
"""

import gzip
import hashlib
import json
import os
import shutil
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from .discovery import ROOT
from .fees import fee_range, schedule_at
from .http import _request

TRADES_DIR = ROOT / "data" / "trades"
DATA_API = "https://data-api.polymarket.com/v2"
PAGE = 500
MAX_PAGES = 5000  # 2.5M rows per market; a market this large needs the cap raised on purpose
FIELDS = (
    "transaction_hash",
    "proxy_wallet",
    "token_id",
    "condition_id",
    "side",
    "size",
    "price",
    "timestamp",
    "outcome_index",
)
COVERAGE_TOLERANCE = Decimal("0.0001")  # 0.01%: a dropped 500-row page in a large market is caught
_STOP = threading.Event()  # set on the first failure so queued and paging work stops promptly


class BackfillError(RuntimeError):
    """A condition that cannot be finalised. Its rows, if kept, are under the .failed name."""


class BackfillStopped(BackfillError):
    """Not finished because another condition failed first. Never the reason a run failed."""


def _decimal(volume) -> Decimal | None:
    return None if volume is None else Decimal(str(volume))


def _usable_schedule(s) -> bool:
    return isinstance(s, dict) and s.get("rate") is not None and s.get("exponent") is not None


def in_scope_markets(events: list[dict], scope_rows: list[dict]) -> list[dict]:
    """One dict per market of an included event, with what valuation and fees need."""
    status = {r["event_slug"]: r["status"] for r in scope_rows}
    cached = {e["slug"] for e in events}
    missing = sorted(s for s, st in status.items() if st == "included" and s not in cached)
    if missing:
        raise ValueError(
            f"{len(missing)} included scope rows have no cached event, e.g. {missing[0]}"
        )
    markets = []
    for event in events:
        if status.get(event["slug"]) != "included":
            continue
        for m in event.get("markets") or []:
            token_ids = [str(t) for t in json.loads(m.get("clobTokenIds") or "[]")]
            if not token_ids:
                # Never listed for trading: no tokens, no trades. Fail if it somehow has volume.
                if float(m.get("volume") or 0) != 0:
                    raise ValueError(f"{m['slug']} has volume but no clobTokenIds")
                continue
            if m.get("feeType") and not _usable_schedule(m.get("feeSchedule")):
                raise ValueError(
                    f"{m['slug']} has feeType {m['feeType']} but no usable feeSchedule"
                )
            markets.append(
                {
                    "condition_id": m["conditionId"].lower(),
                    "event_slug": event["slug"],
                    "market_slug": m["slug"],
                    "token_ids": token_ids,
                    "outcome_prices": json.loads(m["outcomePrices"]),
                    "fee_type": m.get("feeType"),
                    "fee_schedule": m.get("feeSchedule"),
                    "volume": m.get("volume"),  # None: Gamma has no volume key, so no reference
                    "uma_status": m.get("umaResolutionStatus"),
                    "sports_market_type": m.get("sportsMarketType"),
                    "neg_risk": m.get("negRisk"),  # fee cohort: the market's negRisk flag
                    "created_at": m.get("createdAt"),  # fee cohort: the market's createdAt
                }
            )
    conds = [m["condition_id"] for m in markets]
    if len(set(conds)) != len(conds):
        raise ValueError(f"{len(conds) - len(set(conds))} duplicate condition ids in scope")
    return markets


def _write_json(path: Path, obj) -> None:
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("w") as f:
        f.write(json.dumps(obj))
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def _gzip_to(src: Path, dst: Path) -> None:
    """Gzip src into dst and fsync it, so the rename that follows cannot publish a short file."""
    with src.open("rb") as s, dst.open("wb") as raw:
        with gzip.GzipFile(fileobj=raw, mode="wb") as g:
            shutil.copyfileobj(s, g)
        raw.flush()
        os.fsync(raw.fileno())


def _scan(path: Path, gz: bool) -> dict:
    """Row count, contracts and exact duplicate rows in a trades file, streamed line by line."""
    rows, contracts, dupes = 0, Decimal(0), 0
    seen: set[bytes] = set()
    with gzip.open(path, "rb") if gz else path.open("rb") as f:
        for line in f:
            digest = hashlib.blake2b(line, digest_size=16).digest()
            dupes += digest in seen
            seen.add(digest)
            rows += 1
            contracts += Decimal(str(json.loads(line)["size"]))
    return {"rows": rows, "contracts": contracts, "duplicates": dupes}


def _coverage(contracts: Decimal, volume: Decimal) -> dict:
    ratio = contracts / volume if volume else None
    passes = abs(ratio - 1) <= COVERAGE_TOLERANCE if volume else False
    return {"contracts": contracts, "volume": volume, "ratio": ratio, "passes": passes}


def _gate(stats: dict, volume: Decimal | None) -> bool:
    """Whether rows may be finalised: they agree with the Gamma volume. Zero volume passes only
    with no rows, since there is nothing to agree with. No volume (None) cannot be checked, so the
    rows stand and the edition discloses the market as having no reported volume."""
    if volume is None:
        return True
    if not volume:
        return stats["rows"] == 0
    return abs(stats["contracts"] / volume - 1) <= COVERAGE_TOLERANCE


def _result(cond: str, stats: dict, volume: Decimal, **extra) -> dict:
    return {
        "condition_id": cond,
        **stats,
        **_coverage(stats["contracts"], volume),
        "passes": _gate(stats, volume),
        **extra,
    }


def _failed(cond: str) -> Path:
    return TRADES_DIR / f"{cond}.failed.ndjson.gz"


def _backfill_condition(cond: str, volume: Decimal) -> dict:
    final = TRADES_DIR / f"{cond}.ndjson.gz"
    part = TRADES_DIR / f"{cond}.part"
    state_file = TRADES_DIR / f"{cond}.state.json"
    if final.exists():
        stats = _scan(final, gz=True)
        if _gate(stats, volume):
            part.unlink(missing_ok=True)
            state_file.unlink(missing_ok=True)
            return _result(cond, stats, volume, cached=True, pages=None, seconds=0.0)
        os.replace(final, _failed(cond))  # finalised without passing the gate: refetch it
    state = (
        json.loads(state_file.read_text())
        if state_file.exists()
        else {"cursor": None, "part_bytes": 0, "pages": 0, "complete": False}
    )
    t0 = time.monotonic()
    with part.open("a+b") as f:
        if f.seek(0, os.SEEK_END) < state["part_bytes"]:
            raise RuntimeError(f"{part} is shorter than its checkpoint; delete it and rerun")
        f.truncate(state["part_bytes"])
        f.seek(0, os.SEEK_END)
        seen: set[str] = set()
        while not state["complete"]:
            if _STOP.is_set():
                raise BackfillStopped(f"{cond}: stopped; a rerun resumes from the checkpoint")
            if state["pages"] >= MAX_PAGES:
                raise BackfillError(f"{cond}: more than {MAX_PAGES} pages; raise MAX_PAGES if real")
            params = {"condition": cond, "taker_only": "true", "limit": PAGE}
            if state["cursor"]:
                params["cursor"] = state["cursor"]
            page = _request(f"{DATA_API}/trades?{urllib.parse.urlencode(params)}")
            for row in page["data"]:
                f.write((json.dumps({k: row[k] for k in FIELDS}) + "\n").encode())
            f.flush()
            os.fsync(f.fileno())
            state["pages"] += 1
            pagination = page["pagination"]
            if pagination["has_more"]:
                nxt = pagination.get("next_cursor")
                if not nxt:
                    raise RuntimeError(f"{cond}: has_more without next_cursor; feed would truncate")
                if nxt == state["cursor"] or nxt in seen:
                    raise RuntimeError(f"{cond}: cursor {nxt[:16]}... repeated; feed is looping")
                seen.add(nxt)
                state["cursor"] = nxt
            else:
                state["cursor"] = None
                state["complete"] = True
            state["part_bytes"] = f.tell()
            _write_json(state_file, state)
    stats = _scan(part, gz=False)
    if not _gate(stats, volume):
        tmp = TRADES_DIR / f"{cond}.failed.ndjson.gz.tmp"
        _gzip_to(part, tmp)
        os.replace(tmp, _failed(cond))
        part.unlink()
        state_file.unlink()
        # Not an error: the run goes on and the market is listed as FAIL; a rerun refetches it.
        return _result(
            cond, stats, volume, cached=False, pages=state["pages"], seconds=time.monotonic() - t0
        )
    tmp = TRADES_DIR / f"{cond}.ndjson.gz.tmp"
    _gzip_to(part, tmp)
    os.replace(tmp, final)
    part.unlink()
    state_file.unlink()
    return _result(
        cond, stats, volume, cached=False, pages=state["pages"], seconds=time.monotonic() - t0
    )


def _guarded(cond: str, volume: Decimal) -> dict:
    # The worker sets the flag itself: waiting for the main thread lets it start the next condition.
    if _STOP.is_set():
        raise BackfillStopped(f"{cond}: not started, the run was stopped")
    try:
        return _backfill_condition(cond, volume)
    except BaseException:
        _STOP.set()
        raise


def backfill(markets: list[dict], workers: int = 4) -> list[dict]:
    """Backfill every market's taker trades; results come back in market order.

    The first failed condition stops the run: queued conditions are cancelled and paging stops at
    the next page. Ctrl-C does the same. Finished conditions are re-checked and skipped.
    """
    TRADES_DIR.mkdir(parents=True, exist_ok=True)
    _STOP.clear()
    pool = ThreadPoolExecutor(max_workers=workers)
    try:
        futures = [pool.submit(_guarded, m["condition_id"], _decimal(m["volume"])) for m in markets]
        for f in as_completed(futures):
            err = f.exception()
            if err is not None and not isinstance(err, BackfillStopped):
                raise err  # the first real error, not a queued condition's "not started"
    except BaseException:
        _STOP.set()
        pool.shutdown(wait=False, cancel_futures=True)
        raise
    pool.shutdown()
    return [f.result() for f in futures]


def load_trades(cond: str) -> list[dict]:
    with gzip.open(TRADES_DIR / f"{cond}.ndjson.gz", "rt") as f:
        return [json.loads(line) for line in f]


def coverage(rows: list[dict], market: dict) -> dict:
    """Σ size of the rows against the market's reported volume. passes is the same gate as backfill."""
    contracts = sum((Decimal(str(r["size"])) for r in rows), Decimal(0))
    volume = Decimal(str(market["volume"]))
    return {
        **_coverage(contracts, volume),
        "passes": _gate({"rows": len(rows), "contracts": contracts}, volume),
    }


def summarize(rows: list[dict], market: dict, *, periods: dict) -> dict:
    """Taker cost, payout and P&L at settlement, plus the formula fee, in USD.

    A BUY costs size x price and pays size x value. A SELL is valued as buying the complement:
    it costs size x (1 - price) and pays size x (1 - value). Values come from outcomePrices.
    The fee bounds are the least and greatest candidate fee of each row (fee_range), from the
    candidates of schedule_at for its family, side and cohort. Cost and contracts use
    the Data API size; a netted BUY's withheld shares appear only in the fee.
    """
    values = {
        t: Decimal(str(p))
        for t, p in zip(market["token_ids"], market["outcome_prices"], strict=True)
    }
    out = {
        "trades": 0,
        "contracts": Decimal(0),
        "taker_cost": Decimal(0),
        "taker_payout": Decimal(0),
        "platform_fee": Decimal(0),
        "platform_fee_high": Decimal(0),
    }
    for r in rows:
        size, price = Decimal(str(r["size"])), Decimal(str(r["price"]))
        value = values[str(r["token_id"])]
        if r["side"] == "BUY":
            cost, payout = size * price, size * value
        elif r["side"] == "SELL":
            cost, payout = size * (1 - price), size * (1 - value)
        else:
            raise ValueError(f"unknown side {r['side']!r}")
        traded = datetime.fromtimestamp(r["timestamp"], UTC)
        created = market.get("created_at")
        candidates = schedule_at(
            market["fee_type"],
            traded,
            periods,
            neg_risk=market.get("neg_risk"),
            side=r["side"],
            created_at=datetime.fromisoformat(created) if created else None,
        )
        low, high = fee_range(candidates, size, price)
        out["trades"] += 1
        out["contracts"] += size
        out["taker_cost"] += cost
        out["taker_payout"] += payout
        out["platform_fee"] += low
        out["platform_fee_high"] += high
    out["taker_pnl"] = out["taker_payout"] - out["taker_cost"]
    return out
